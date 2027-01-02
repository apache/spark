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

import org.apache.spark.{SparkArithmeticException, SparkConf, SparkException, SparkNumberFormatException, SparkRuntimeException, SparkThrowable}
import org.apache.spark.sql.catalyst.expressions.{BindReferences, GenericInternalRow}
import org.apache.spark.sql.catalyst.plans.logical.{Assignment, UpdateTable}
import org.apache.spark.sql.catalyst.util.ArrayData
import org.apache.spark.sql.connector.catalog.{InMemoryRowLevelOperationTableCatalog, InMemoryTableCatalog}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

/** Tests assignments to parts of columns and variables in `SET VAR`, `UPDATE` and `MERGE`. */
class AssignmentTargetSuite extends QueryTest with SharedSparkSession {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.sql.catalog.cat", classOf[InMemoryRowLevelOperationTableCatalog].getName)
    .set(SQLConf.ASSIGNMENT_TARGETS_ENABLED.key, "true")

  private def checkTargetError(
      statement: String,
      condition: String,
      parameters: Map[String, String],
      args: Map[String, Any] = Map.empty): Unit = {
    withClue(s"$statement: ") {
      val e = intercept[AnalysisException](spark.sql(statement, args))
      assert(e.getCondition === condition)
      parameters.foreach { case (name, value) =>
        assert(e.getMessageParameters.get(name) === value)
      }
    }
  }

  /** Checks the text that the error points to. */
  private def checkContext(statement: String, condition: String, fragment: String): Unit =
    withClue(s"$statement: ") {
      val e = intercept[AnalysisException](spark.sql(statement))
      assert(e.getCondition === condition)
      assert(e.getQueryContext.map(_.fragment()).toSeq === Seq(fragment))
    }

  private def checkCondition(statement: String, condition: String): Unit =
    checkTargetError(statement, condition, Map.empty)

  /** Checks an error that can also be raised when the statement runs. */
  private def checkFailure(
      statement: String,
      condition: String,
      parameters: (String, String)*): Unit = {
    withClue(s"$statement: ") {
      val e = intercept[Exception](sql(statement))
      val errors = Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null)
        .collect { case t: SparkThrowable => t }.toSeq
      val error = errors.find(_.getCondition == condition)
      assert(error.isDefined, errors.map(_.getCondition))
      parameters.foreach { case (name, value) =>
        assert(error.get.getMessageParameters.get(name) === value)
      }
    }
  }

  private def checkUnsupportedTarget(
      statement: String,
      target: String): Unit = {
    checkTargetError(
      statement, "UNSUPPORTED_FEATURE.ASSIGNMENT_TARGET", Map("target" -> target))
  }

  private def checkInvalidDefault(statement: String, target: String): Unit =
    checkTargetError(statement, "INVALID_DEFAULT_ASSIGNMENT_TARGET", Map("target" -> target))

  private def checkInvalidUnset(statement: String, target: String): Unit =
    checkTargetError(statement, "INVALID_UNSET_ASSIGNMENT_TARGET", Map("target" -> target))

  private def checkDuplicate(statement: String, nameList: String): Unit =
    checkTargetError(statement, "DUPLICATE_ASSIGNMENTS", Map("nameList" -> nameList))

  private def checkOverlap(statement: String, target1: String, target2: String): Unit =
    checkTargetError(
      statement, "OVERLAPPING_ASSIGNMENTS", Map("target1" -> target1, "target2" -> target2))

  // By default, tests try the single-pass analyzer first, and fall back to the fixed-point one.
  private def withAnalyzer(singlePass: Boolean)(body: => Unit): Unit =
    withSQLConf(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass.toString,
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false")(body)

  /** Runs the test once with each analyzer. */
  private def testSet(name: String)(body: => Unit): Unit = {
    Seq("fixed-point" -> false, "single-pass" -> true).foreach { case (analyzer, singlePass) =>
      test(s"$name ($analyzer)") {
        withSessionVariable(
            "s", "p", "i", "arr", "sa", "m", "nn", "d", "session", "a", "b", "x", "t", "mi", "cfg",
            "default") {
          sql("DECLARE VARIABLE s DEFAULT " +
            "named_struct('a', 1, 'b', 'one', 'c', named_struct('x', 10, 'y', 20))")
          sql("DECLARE VARIABLE p STRUCT<a INT, b INT>")
          sql("DECLARE VARIABLE i INT DEFAULT 0")
          sql("DECLARE VARIABLE arr ARRAY<INT> DEFAULT array(1, 2)")
          sql("DECLARE VARIABLE sa DEFAULT array(named_struct('f', 1))")
          sql("DECLARE VARIABLE m MAP<STRING, INT> DEFAULT map('a', 1)")
          withAnalyzer(singlePass)(body)
        }
      }
    }
  }

  // The single-pass analyzer does not support DEFAULT in SET.
  private def testSetFixedPoint(name: String)(body: => Unit): Unit = test(name) {
    withSessionVariable("s", "i") {
      sql("DECLARE VARIABLE s DEFAULT " +
        "named_struct('a', 1, 'b', 'one', 'c', named_struct('x', 10, 'y', 20))")
      sql("DECLARE VARIABLE i INT DEFAULT 0")
      withAnalyzer(singlePass = false)(body)
    }
  }

  // The single-pass analyzer does not support the deserializer that reads the rows.
  private def checkQuery(query: String, expected: Row): Unit =
    withAnalyzer(singlePass = false) {
      checkAnswer(sql(query), expected)
    }

  private def declare(variable: String): Unit =
    withAnalyzer(singlePass = false) {
      sql(s"DECLARE OR REPLACE VARIABLE $variable")
    }

  private def checkS(a: Any, b: Any, c: Any): Unit =
    checkQuery("SELECT s", Row(Row(a, b, c)))

  testSet("SET VAR assigns to struct fields") {
    sql("SET VAR s.a = 5")
    checkS(5, "one", Row(10, 20))
    sql("SET VAR s.c.x = 11, s['b'] = 'two'")
    checkS(5, "two", Row(11, 20))
    sql("SET VAR s['c'].y = 21, s.c['X'] = 12, s.A = '7'")
    checkS(7, "two", Row(12, 21))
    sql("SET VAR session.s.a = 2, system.session.s.c.x = 3, i = s.a")
    checkS(2, "two", Row(3, 21))
    checkQuery("SELECT i", Row(7))
    sql("SET VAR s.a = s.c.x, s.c.x = s.a")
    checkS(3, "two", Row(2, 21))
    sql("SET VAR s.b = NULL, s.c = named_struct('y', 1, 'x', 2)")
    checkS(3, null, Row(1, 2))
    sql("SET VAR s.c = NULL")
    checkS(3, null, null)
    sql("SET VAR s.c.y = 1.9")
    checkS(3, null, Row(null, 1))
    checkQuery("SELECT typeof(s)", Row("struct<a:int,b:string,c:struct<x:int,y:int>>"))
  }

  testSet("SET VAR creates a NULL struct when a field is assigned") {
    sql("SET VAR p.a = 1")
    checkQuery("SELECT p", Row(Row(1, null)))
    sql("SET VAR p = NULL")
    sql("SET VAR p.a = NULL")
    checkQuery("SELECT p, p IS NULL", Row(Row(null, null), false))
  }

  testSet("SET VAR computes all values before the first assignment") {
    sql("SET VAR i = 1, s.a = i")
    checkS(0, "one", Row(10, 20))
    checkQuery("SELECT i", Row(1))
    sql("SET VAR i = i + 1, s.a = i + 10, s.c.x = s.a")
    checkS(11, "one", Row(0, 20))
    checkQuery("SELECT i", Row(2))
    // The names of the values are `s`, `a` and `i`.
    sql("SET VAR s['c'].x = '5', p.a = 6, i = s.a")
    checkS(11, "one", Row(5, 20))
    checkQuery("SELECT i", Row(11))
    sql("SET VAR s['a'] = 1, s['b'] = 'two', i = s.a + 1")
    checkS(1, "two", Row(5, 20))
    checkQuery("SELECT i", Row(12))
    // A value that is only a name.
    declare("a INT DEFAULT 100")
    declare("b INT DEFAULT 200")
    declare("x INT")
    declare("t DEFAULT named_struct('a', 7)")
    sql("SET VAR x = s.a, b = a")
    checkQuery("SELECT x, b", Row(1, 100))
    sql("SET VAR b = s.a, a = s.c.x, x = b")
    checkQuery("SELECT a, b, x", Row(5, 1, 100))
    sql("SET VAR x = s.a, b = t.a, i = a")
    checkQuery("SELECT x, b, i", Row(1, 7, 5))
    sql("SET VAR x = s.a, b = a + identifier('a'), i = a + 1")
    checkQuery("SELECT x, b, i", Row(1, 10, 6))
    sql("SET VAR x = s.a, a = 50, arr = transform(array(1, 2), e -> e + a + x)")
    checkQuery("SELECT x, a, arr", Row(1, 50, Seq(7, 8)))
    // The aliases in a query can be referenced as in any other query.
    sql("SET VAR (i, s.a) = (SELECT 3 AS i, i + 1)")
    checkS(4, "two", Row(5, 20))
    checkQuery("SELECT i", Row(3))
  }

  // The single-pass analyzer does not support generators.
  testSetFixedPoint("SET VAR computes all values before the first assignment of a generator") {
    sql("SET VAR i = explode(array(7)), s.a = i")
    checkS(0, "one", Row(10, 20))
    checkQuery("SELECT i", Row(7))
    sql("SET VAR s.a = explode(array(8)), i = s.a")
    checkS(8, "one", Row(10, 20))
    checkQuery("SELECT i", Row(0))
    sql("SET VAR i = explode(array(9)), s.c.x = element_at(transform(array(1), e -> e + i), 1)")
    checkS(8, "one", Row(1, 20))
    checkQuery("SELECT i", Row(9))
    sql("SET VAR s.a = explode(CAST(array() AS ARRAY<INT>))")
    checkS(null, "one", Row(1, 20))
  }

  testSet("SET VAR checks NOT NULL fields") {
    declare("nn STRUCT<a INT NOT NULL, b INT>")
    def checkNotNull(statement: String): Unit = withClue(s"$statement: ") {
      val e = intercept[SparkRuntimeException](sql(statement))
      assert(e.getCondition === "NOT_NULL_ASSERT_VIOLATION")
    }
    checkNotNull("SET VAR nn = named_struct('a', CAST(NULL AS INT), 'b', 1)")
    checkNotNull("SET VAR nn.b = 1")
    checkNotNull("SET VAR (nn.b) = (SELECT 1)")
    checkNotNull("SET VAR (nn.b) = (SELECT max(id) FROM range(3))")
    checkQuery("SELECT nn", Row(null))
    sql("SET VAR nn.a = 1")
    checkQuery("SELECT nn", Row(Row(1, null)))
    checkNotNull("SET VAR nn.a = NULL")
    checkQuery("SELECT nn", Row(Row(1, null)))
  }

  testSet("SET VAR casts with the ANSI store assignment rules in every mode") {
    Seq("true", "false").foreach { ansi =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
        val e = intercept[SparkNumberFormatException](sql("SET VAR s.a = 'abc'"))
        assert(e.getCondition === "CAST_INVALID_INPUT")
        assert(intercept[SparkArithmeticException](sql("SET VAR s.a = 3000000000"))
          .getCondition === "CAST_OVERFLOW")
        checkCondition("SET VAR s.c = named_struct('x', 1)",
          "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION")
      }
    }
    checkS(1, "one", Row(10, 20))
  }

  testSet("SET VAR with a query") {
    sql("SET VAR (s.a, i, s.c.y) = (SELECT 5, 6, 7)")
    checkS(5, "one", Row(10, 7))
    checkQuery("SELECT i", Row(6))
    sql("SET VAR (s.a) = (SELECT max(id) FROM range(4))")
    checkS(3, "one", Row(10, 7))
    sql("SET VAR (s.a) = (SELECT id FROM range(1))")
    checkS(0, "one", Row(10, 7))

    // A query without rows assigns NULL to the targets only.
    Seq("true", "false").foreach { crossJoin =>
      withSQLConf(SQLConf.CROSS_JOINS_ENABLED.key -> crossJoin) {
        sql("SET VAR s.a = 1, i = 1, p = NULL")
        sql("SET VAR (s.a, i, p.a) = (SELECT 1, 2, 3 WHERE false)")
        checkS(null, "one", Row(10, 7))
        checkQuery("SELECT i, p", Row(null, Row(null, null)))
      }
    }

    val tooManyRows = intercept[SparkException] {
      sql("SET VAR (s.a) = (SELECT id FROM range(5))")
    }
    assert(tooManyRows.getCondition === "ROW_SUBQUERY_TOO_MANY_ROWS")
    checkTargetError("SET VAR (s.a, i) = (SELECT 1)", "ASSIGNMENT_ARITY_MISMATCH",
      Map("numTarget" -> "2", "numExpr" -> "1"))
    checkTargetError("SET VAR (s.a, s.b) = (SELECT 1)", "ASSIGNMENT_ARITY_MISMATCH",
      Map("numTarget" -> "2", "numExpr" -> "1"))
    checkDuplicate("SET VAR (s.a, s.a) = (SELECT 1, 2)", "`s`.`a`, `s`.`a`")
    checkOverlap("SET VAR (s, s.a) = (SELECT NULL, 1)", "`s`", "`s`.`a`")
    checkS(null, "one", Row(10, 7))
  }

  testSet("SET VAR with a query keeps the other fields of any type") {
    Seq(
      "STRING" -> "'x'",
      "STRING COLLATE UTF8_LCASE" -> "'x' COLLATE UTF8_LCASE",
      "CHAR(3)" -> "'x  '",
      "VARCHAR(3)" -> "'x'",
      "BINARY" -> "X'01'",
      "DECIMAL(10, 2)" -> "1.50BD",
      "DATE" -> "DATE'2026-01-02'",
      "TIME" -> "TIME'10:11:12'",
      "TIMESTAMP_NTZ" -> "TIMESTAMP_NTZ'2026-01-02 03:04:05'",
      "INTERVAL" -> "make_interval(1, 2)",
      "INTERVAL DAY TO SECOND" -> "INTERVAL '1 02:03:04' DAY TO SECOND",
      "VARIANT" -> "parse_json('[1]')",
      "MAP<STRING, INT>" -> "map('k', 1)",
      "STRUCT<f INT NOT NULL>" -> "named_struct('f', 1)"
    ).foreach { case (dataType, value) => withClue(s"$dataType: ") {
      declare(s"d STRUCT<v $dataType, w $dataType>")
      sql(s"SET VAR d.w = $value")
      sql(s"SET VAR (d.v) = (SELECT $value FROM range(1))")
      checkQuery(s"SELECT to_json(named_struct('c', CAST(d.v AS STRING))) = " +
        s"to_json(named_struct('c', CAST(d.w AS STRING))), d.v IS NULL", Row(true, false))
      sql(s"SET VAR (d.v) = (SELECT $value WHERE false)")
      checkQuery("SELECT d.v IS NULL, d.w IS NULL", Row(true, false))
    } }
  }

  testSet("SET VAR with a target that cannot be resolved") {
    checkTargetError("SET VAR nosuch.a = 1", "UNRESOLVED_VARIABLE",
      Map("variableName" -> "`nosuch`.`a`"))
    checkCondition("SET VAR nosuch[0] = 1", "UNRESOLVED_VARIABLE")
    checkCondition("SET VAR nosuch['k'] = UNSET", "UNRESOLVED_VARIABLE")
    checkCondition("SET VAR s.z = 1", "FIELD_NOT_FOUND")
    checkCondition("SET VAR s['z'] = 1", "FIELD_NOT_FOUND")
    checkCondition("SET VAR s.z[0] = 1", "FIELD_NOT_FOUND")
    checkCondition("SET VAR i.x = 1", "INVALID_EXTRACT_BASE_FIELD_TYPE")
    checkCondition("SET VAR i[0] = 1", "INVALID_EXTRACT_BASE_FIELD_TYPE")
    checkCondition("SET VAR s.a.x = 1", "INVALID_EXTRACT_BASE_FIELD_TYPE")
    Seq("concat('a')", "i", "0", "NULL").foreach { subscript =>
      checkCondition(s"SET VAR s[$subscript] = 1", "INVALID_EXTRACT_FIELD_TYPE")
    }
    checkCondition("SET VAR sa.f = 5", "INVALID_EXTRACT_FIELD")
    checkCondition("SET VAR sa['f'] = 5", "INVALID_EXTRACT_FIELD")
    checkCondition("SET VAR sa.z = 5", "FIELD_NOT_FOUND")
    checkContext("SET VAR i = 1, s.z = 1", "FIELD_NOT_FOUND", "s.z")
    checkContext("SET VAR s['c'].z = 1", "FIELD_NOT_FOUND", "s['c'].z")
    checkContext("SET VAR sa.f = 1", "INVALID_EXTRACT_FIELD", "sa.f")
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      checkCondition("SET VAR s.A = 7", "FIELD_NOT_FOUND")
    }
    declare("d DEFAULT named_struct('a', 1, 'A', 2)")
    checkCondition("SET VAR d.a = 3", "AMBIGUOUS_REFERENCE_TO_FIELDS")
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      sql("SET VAR d.A = 3")
      checkQuery("SELECT d", Row(Row(1, 3)))
    }
  }

  testSet("SET VAR with duplicate and overlapping targets") {
    checkDuplicate("SET VAR i = 1, i = 2", "`i`, `i`")
    checkDuplicate("SET VAR i = 1, session.I = 2", "`i`, `session`.`I`")
    checkDuplicate("SET VAR s.a = 1, s['A'] = 2", "`s`.`a`, `s`['A']")
    checkDuplicate("SET VAR s.a = 1, s.a = 2, s = NULL", "`s`.`a`, `s`.`a`")
    checkOverlap("SET VAR s = NULL, s.a = 1, s.c.x = 2", "`s`", "`s`.`a`")
    checkOverlap("SET VAR s.a = 1, s = NULL", "`s`.`a`", "`s`")
    checkOverlap("SET VAR s.c = NULL, i = 1, s.c.x = 1", "`s`.`c`", "`s`.`c`.`x`")
    // The pair (1, 4) is before the pair (2, 3).
    checkOverlap("SET VAR s.c = NULL, i = 1, i = 2, s.c.x = 1", "`s`.`c`", "`s`.`c`.`x`")
    checkS(1, "one", Row(10, 20))
  }

  testSet("SET VAR with UNSET for something else than a map key") {
    checkInvalidUnset("SET VAR i = UNSET", "`i`")
    checkInvalidUnset("SET VAR m = UNSET", "`m`")
    checkInvalidUnset("SET VAR s['a'] = UNSET", "`s`['a']")
    checkInvalidUnset("SET VAR p.a = 1, s.c.x = UNSET, s.c.x = 1", "`s`.`c`.`x`")
    checkCondition("SET VAR s.a = UNSET, nosuch = 1", "UNRESOLVED_VARIABLE")
  }

  private def checkVariable(name: String, expected: Any): Unit =
    checkQuery(s"SELECT $name", Row(expected))

  testSet("SET VAR assigns to map values") {
    sql("SET VAR m['b'] = 2")
    checkVariable("m", Map("a" -> 1, "b" -> 2))
    sql("SET VAR m.a = m['b'], m['b'] = m.a, m[concat('c', 'd')] = -1")
    checkVariable("m", Map("a" -> 2, "b" -> 1, "cd" -> -1))
    sql("SET VAR m['a'] = NULL")
    checkVariable("m", Map("a" -> null, "b" -> 1, "cd" -> -1))
    sql("SET VAR m = NULL")
    sql("SET VAR m['x'] = '7'")
    checkVariable("m", Map("x" -> 7))
    sql("SET VAR (m['y'], i) = (SELECT 8, 9)")
    checkVariable("m", Map("x" -> 7, "y" -> 8))
    sql("SET VAR (m['y']) = (SELECT 1 WHERE false)")
    checkVariable("m", Map("x" -> 7, "y" -> null))
    sql("BEGIN SET m['y'] = 1; END")
    checkVariable("m", Map("x" -> 7, "y" -> 1))

    checkFailure("SET VAR m[NULL] = 1", "NULL_MAP_KEY")
    checkFailure("SET VAR m[CAST(NULL AS STRING)] = UNSET", "NULL_MAP_KEY")
    checkFailure("SET VAR m['x'] = 'abc'", "CAST_INVALID_INPUT")
    checkVariable("m", Map("x" -> 7, "y" -> 1))
  }

  testSet("SET VAR casts map keys to the key type") {
    declare("mi MAP<INT, STRING> DEFAULT map(1, 'a')")
    sql("SET VAR mi['1'] = 'b', mi[2L] = 'c'")
    checkVariable("mi", Map(1 -> "b", 2 -> "c"))
    checkFailure("SET VAR mi['x'] = 'y'", "CAST_INVALID_INPUT")
    checkFailure("SET VAR mi[3000000000] = 'y'", "CAST_OVERFLOW")
    checkFailure("SET VAR mi[array(1)] = 'y'", "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION")
    checkCondition("SET VAR mi.x = 'y'", "INVALID_EXTRACT_FIELD")
    checkDuplicate("SET VAR mi[1] = 'x', mi['1'] = 'y'", "`mi`[1], `mi`['1']")

    // The keys are compared after the cast. A key that exists keeps its spelling.
    declare("d MAP<STRING COLLATE UTF8_LCASE, INT> DEFAULT map('a' COLLATE UTF8_LCASE, 1)")
    sql("SET VAR d['A'] = 2")
    checkVariable("d", Map("a" -> 2))
    checkDuplicate("SET VAR d['b'] = 1, d['B'] = 2", "`d`['b'], `d`['B']")
    sql("SET VAR d['A'] = UNSET")
    checkVariable("d", Map.empty)

    // Equal keys name one part, which is created once.
    declare("d MAP<STRING COLLATE UTF8_LCASE, STRUCT<f: INT NOT NULL, g: INT NOT NULL>>")
    sql("SET VAR d['a'].f = 1, d['b'].g = 4, d['A'].g = 2, d['B'].f = 3")
    checkVariable("d", Map("a" -> Row(1, 2), "b" -> Row(3, 4)))

    declare("x MAP<DOUBLE, INT> DEFAULT map(0D, 1)")
    sql("SET VAR x[-0.0D] = 2, x[double('NaN')] = 3")
    sql("SET VAR x[double('NaN')] = 4")
    checkQuery("SELECT x[0D], x[double('NaN')], size(x)", Row(2, 4, 2))
  }

  testSet("SET VAR assigns to array elements") {
    sql("SET VAR arr[0] = 5")
    checkVariable("arr", Seq(5, 2))
    sql("SET VAR arr[0] = arr[1], arr[1] = arr[0], i = 1")
    checkVariable("arr", Seq(2, 5))
    sql("SET VAR arr[i + 1] = i, i = 7")
    checkVariable("arr", Seq(2, 5, 1))
    sql("SET VAR arr[size(arr) + 1] = '-9'")
    checkVariable("arr", Seq(2, 5, 1, null, -9))
    sql("SET VAR arr = NULL")
    sql("SET VAR arr[1L] = 3")
    checkVariable("arr", Seq(null, 3))
    sql("SET VAR (arr[0Y], arr[2S]) = (SELECT 1, 2)")
    checkVariable("arr", Seq(1, 3, 2))
    // Parameter markers are replaced before the statement is parsed.
    spark.sql("SET VAR arr[:i] = 4", Map("i" -> 0))
    checkVariable("arr", Seq(4, 3, 2))

    checkFailure("SET VAR arr[-1] = 0", "INVALID_ARRAY_INDEX",
      "indexValue" -> "-1", "arraySize" -> "3")
    checkFailure("SET VAR (arr[-1]) = (SELECT 1)", "INVALID_ARRAY_INDEX")
    checkFailure("SET VAR arr[NULL] = 0", "NULL_ARRAY_INDEX", "arrayTarget" -> "`arr`")
    checkFailure("SET VAR session.arr[CAST(NULL AS INT)] = 0",
      "NULL_ARRAY_INDEX", "arrayTarget" -> "`session`.`arr`")
    checkFailure("SET VAR arr[2147483632] = 0", "COLLECTION_SIZE_LIMIT_EXCEEDED.ASSIGNMENT",
      "numberOfElements" -> "2147483633", "maxRoundedArrayLength" -> "2147483632")
    checkFailure("SET VAR arr[9223372036854775807] = 0",
      "COLLECTION_SIZE_LIMIT_EXCEEDED.ASSIGNMENT", "numberOfElements" -> "9223372036854775808")
    Seq("1.0", "1D", "'1'", "DATE'2020-01-01'", "true").foreach { index =>
      checkCondition(s"SET VAR arr[$index] = 0", "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE")
    }
    checkVariable("arr", Seq(4, 3, 2))

    declare("d ARRAY<STRUCT<f: INT NOT NULL, g: INT>>")
    sql("SET VAR d[1].f = 2")
    checkVariable("d", Seq(null, Row(2, null)))
    checkFailure("SET VAR d[0].g = 1", "NOT_NULL_ASSERT_VIOLATION",
      "walkedTypePath" -> "\nd\nelement\nf\n")
    checkFailure("SET VAR d[1].f = NULL", "NOT_NULL_ASSERT_VIOLATION")
  }

  testSet("SET VAR assigns to parts of parts") {
    declare("cfg STRUCT<stages: ARRAY<STRUCT<name: STRING, opts: MAP<STRING, INT>>>, n: INT>")
    sql("SET VAR cfg.stages[1].opts['jobs'] = 4, cfg.n = 1")
    checkVariable("cfg", Row(Seq(null, Row(null, Map("jobs" -> 4))), 1))
    sql("SET VAR cfg.stages[0].name = 'a', cfg.stages[1].opts.mem = 5, " +
      "cfg.stages[1].opts['jobs'] = UNSET, cfg.stages[1].name = 'b'")
    checkVariable("cfg", Row(Seq(Row("a", null), Row("b", Map("mem" -> 5))), 1))

    checkFailure("SET VAR cfg.stages[-1].opts['k'] = 1", "INVALID_ARRAY_INDEX", "arraySize" -> "2")
    checkFailure("SET VAR cfg.stages[NULL].name = 'x'",
      "NULL_ARRAY_INDEX", "arrayTarget" -> "`cfg`.`stages`")
    checkFailure("SET VAR cfg.stages[0].opts[NULL] = 1", "NULL_MAP_KEY")
    checkDuplicate("SET VAR cfg.stages[0].name = 'x', cfg['stages'][0L]['NAME'] = 'y'",
      "`cfg`.`stages`[0].`name`, `cfg`['stages'][0L]['NAME']")
    checkOverlap("SET VAR cfg.stages[0].name = 'x', cfg.stages[0] = NULL",
      "`cfg`.`stages`[0].`name`", "`cfg`.`stages`[0]")
  }

  testSet("SET VAR removes map keys") {
    sql("SET VAR m['b'] = 2")
    sql("SET VAR m['a'] = UNSET, i = m['a'] + 10")
    checkVariable("m", Map("b" -> 2))
    checkVariable("i", 11)
    sql("SET VAR m.nosuch = UNSET")
    checkVariable("m", Map("b" -> 2))
    sql("BEGIN SET m['b'] = UNSET; END")
    checkVariable("m", Map.empty)
    sql("SET VAR m = NULL")
    sql("SET VAR m['b'] = UNSET")
    checkVariable("m", null)

    // Nothing is created to remove a key.
    declare("cfg ARRAY<MAP<STRING, INT>> DEFAULT array(NULL, map('k', 1))")
    sql("SET VAR cfg[0]['k'] = UNSET, cfg[5]['k'] = UNSET, cfg[9223372036854775807]['k'] = UNSET")
    checkVariable("cfg", Seq(null, Map("k" -> 1)))
    checkFailure("SET VAR cfg[-1]['k'] = UNSET", "INVALID_ARRAY_INDEX", "arraySize" -> "2")
    checkFailure("SET VAR cfg[NULL]['k'] = UNSET", "NULL_ARRAY_INDEX")
    checkInvalidUnset("SET VAR cfg[1] = UNSET", "`cfg`[1]")

    sql("SET VAR m = map('a', 1, 'b', 2)")
    sql("SET VAR m['a'] = UNSET, i = max(3)")
    checkVariable("m", Map("b" -> 2))
    checkVariable("i", 3)
    declare("default INT DEFAULT 42")
    sql("SET VAR m['b'] = UNSET, i = default + 1")
    checkVariable("i", 43)
  }

  testSetFixedPoint("SET VAR removes map keys next to window functions and generators") {
    withSessionVariable("m") {
      sql("DECLARE VARIABLE m DEFAULT map('a', 1, 'b', 2, 'c', 3)")
      sql("SET VAR m['a'] = UNSET, i = row_number() OVER (ORDER BY 1)")
      checkAnswer(sql("SELECT m, i"), Row(Map("b" -> 2, "c" -> 3), 1))
      sql("SET VAR i = explode(array(7)), m['b'] = UNSET")
      checkAnswer(sql("SELECT m, i"), Row(Map("c" -> 3), 7))
      checkInvalidDefault("SET VAR m['a'] = DEFAULT", "`m`['a']")
      checkInvalidDefault("SET VAR m['a'] = UNSET, s.a = DEFAULT", "`s`.`a`")
    }
  }

  testSet("the subscripts of SET VAR are constant") {
    checkTargetError("SET VAR i = 1, m[raise_error('x')] = 5", "ASSIGNMENT_SUBSCRIPT_NOT_CONSTANT",
      Map("target" -> "`m`[raise_error('x')]", "sqlExpr" -> "raise_error('x')"))
    checkTargetError("SET VAR arr[CAST(rand() AS INT)] = 5",
      "INVALID_NON_DETERMINISTIC_EXPRESSIONS", Map("sqlExprs" -> "CAST(rand() AS INT)"))
    checkTargetError("SET VAR m[current_date()] = 5",
      "INVALID_NON_DETERMINISTIC_EXPRESSIONS", Map("sqlExprs" -> "current_date()"))
    checkTargetError("SET VAR arr[(SELECT 1)] = 5",
      "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.ASSIGNMENT_TARGET",
      Map("target" -> "`arr`[(SELECT 1)]"))
    checkCondition("SET VAR arr[nosuch] = 5", "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION")
    checkCondition("SET VAR (arr[id]) = (SELECT id FROM range(1))",
      "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION")
    checkVariable("arr", Seq(1, 2))
  }

  testSet("SET VAR with functions in subscripts") {
    sql("SET VAR i = NULL, m[left('bcd', 1)] = 2, m[ifnull(NULL, 'c')] = 3, arr[nvl(i, 1)] = 7")
    checkVariable("m", Map("a" -> 1, "b" -> 2, "c" -> 3))
    // The subscript reads the value that `i` has before the statement, which is 0.
    checkVariable("arr", Seq(7, 2))
    checkDuplicate("SET VAR arr[0] = 1, arr[try_add(-1, 1)] = 2", "`arr`[0], `arr`[try_add(-1, 1)]")
    checkTargetError("SET VAR arr[size(filter(arr, x -> x > 1))] = 1",
      "ASSIGNMENT_SUBSCRIPT_NOT_CONSTANT",
      Map("target" -> "`arr`[size(filter(arr, x -> x > 1))]"))
    checkTargetError("SET VAR arr['1'] = 1", "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      Map("sqlExpr" -> "\"`arr`['1']\""))
    // These are replaced by functions with common expressions.
    sql("SET VAR i = 1, arr[nullif(1, 0)] = 3, m[nullif('n', 'x')] = 4, " +
      "arr[if(i BETWEEN 5 AND 9, 1, 0)] = 8")
    checkVariable("arr", Seq(8, 3))
    sql("SET VAR arr[nullif(i, 0)] = 2, m[nullif('n', 'x')] = UNSET")
    checkVariable("arr", Seq(8, 2))
    checkVariable("m", Map("a" -> 1, "b" -> 2, "c" -> 3))
    checkDuplicate(
      "SET VAR arr[nullif(1, 0)] = 1, arr[1] = 2", "`arr`[nullif(1, 0)], `arr`[1]")
    // The replacement of `extract` is another function that is replaced.
    withSQLConf(SQLConf.TIME_TYPE_ENABLED.key -> "true") {
      sql("SET VAR arr[extract(HOUR FROM TIME'01:00:00')] = 9")
      checkVariable("arr", Seq(8, 9))
    }
    // The errors show the target as it is written, and not the value of the variable.
    declare("x MAP<STRING, MAP<INTERVAL, INT>> DEFAULT map('a', map())")
    checkTargetError("SET VAR x['a'][make_interval(1)] = 1",
      "DATATYPE_MISMATCH.INVALID_ORDERING_TYPE",
      Map("sqlExpr" -> "\"`x`['a'][make_interval(1)]\""))
    checkTargetError("SET VAR m['a'].b = 3", "INVALID_EXTRACT_BASE_FIELD_TYPE",
      Map("base" -> "\"`m`['a']\""))
    declare("x MAP<INTERVAL, INT>")
    checkCondition("SET VAR x[make_interval(1)] = 1", "DATATYPE_MISMATCH.INVALID_ORDERING_TYPE")
    checkCondition("SET VAR x[make_interval(1)] = UNSET", "DATATYPE_MISMATCH.INVALID_ORDERING_TYPE")
  }

  testSet("SET VAR with keys and indexes of more types") {
    sql("SET VAR m.`x y` = 1, m['A'] = 9")
    checkVariable("m", Map("a" -> 1, "x y" -> 1, "A" -> 9))
    declare("mi MAP<INT, STRING>")
    sql("SET VAR mi[1.7] = 'z'")
    checkVariable("mi", Map(1 -> "z"))
    checkDuplicate("SET VAR mi[1] = 'a', mi[1.7] = 'b'", "`mi`[1], `mi`[1.7]")
    declare("x MAP<STRING COLLATE UTF8_LCASE_RTRIM, INT> DEFAULT map('a', 1)")
    sql("SET VAR x['A  '] = 2")
    checkVariable("x", Map("a" -> 2))
    declare("d MAP<DOUBLE, INT>")
    checkCondition("SET VAR d[double('NaN')] = 3, d[double('NaN')] = 4", "DUPLICATE_ASSIGNMENTS")
    declare("a ARRAY<ARRAY<INT>> DEFAULT array(array(1), array(2))")
    sql("SET VAR a[1][2] = 9, a[3][0] = 7")
    checkVariable("a", Seq(Seq(1), Seq(2, null, 9), null, Seq(7)))
    sql("SET VAR arr[999999] = 1")
    checkQuery("SELECT size(arr), arr[999998] IS NULL, arr[999999]", Row(1000000, true, 1))
    // The index of a missing element can be larger than an INT.
    declare("b ARRAY<ARRAY<MAP<STRING, INT>>> DEFAULT array(array(map('a', 1), map('a', 2)))")
    checkFailure("SET VAR b[4294967296L][-1]['a'] = UNSET", "INVALID_ARRAY_INDEX",
      "indexValue" -> "-1", "arraySize" -> "0")
    checkFailure("SET VAR b[0][-1]['a'] = UNSET", "INVALID_ARRAY_INDEX",
      "indexValue" -> "-1", "arraySize" -> "2")
  }

  test("SET VAR with parameters in EXECUTE IMMEDIATE") {
    withSessionVariable("arr") {
      declare("arr DEFAULT array(1, 2)")
      sql("EXECUTE IMMEDIATE 'SET VAR arr[?] = ?' USING 1, 99")
      checkVariable("arr", Seq(1, 99))
      sql("EXECUTE IMMEDIATE 'SET VAR arr[:x] = 1, arr[:y] = 2' USING 1 AS x, 0 AS y")
      checkVariable("arr", Seq(2, 1))
      checkCondition("EXECUTE IMMEDIATE 'SET VAR arr[:x] = 1, arr[:y] = 2' USING 0 AS x, 0 AS y",
        "DUPLICATE_ASSIGNMENTS")
    }
  }

  testSet("SET VAR with a query that returns no row or too many") {
    checkFailure("SET VAR (arr[0]) = (SELECT c FROM VALUES (1), (2) AS v(c))",
      "ROW_SUBQUERY_TOO_MANY_ROWS")
    checkVariable("arr", Seq(1, 2))
    sql("SET VAR (m['new'], arr[3], p.a) = (SELECT 1, 2, 3 WHERE false)")
    checkQuery("SELECT m, arr, p",
      Row(Map("a" -> 1, "new" -> null), Seq(1, 2, null, null), Row(null, null)))
  }

  testSet("the subscripts of SET VAR do not depend on the context") {
    Seq("uuid()", "current_timestamp()", "CAST(now() AS STRING)", "current_user()",
      "session_user()", "current_timezone()", "current_schema()", "current_catalog()")
      .foreach { key =>
        checkTargetError(s"SET VAR m[$key] = 1",
          "INVALID_NON_DETERMINISTIC_EXPRESSIONS", Map("sqlExprs" -> key))
      }
    checkCondition("SET VAR arr[CAST(rand(7) * 0 AS INT)] = 1, arr[0] = 2, arr[0] = 3",
      "INVALID_NON_DETERMINISTIC_EXPRESSIONS")
    checkCondition("SET VAR arr[(SELECT 0)] = 1, m[uuid()] = 2",
      "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.ASSIGNMENT_TARGET")
    // The values can depend on it.
    sql("SET VAR arr[0] = CAST(rand() * 0 AS INT), m['u'] = length(current_user()) * 0")
    checkVariable("arr", Seq(0, 2))
    checkVariable("m", Map("a" -> 1, "u" -> 0))
  }

  // The single-pass analyzer does not support Scala UDFs.
  testSetFixedPoint("a subscript of SET VAR with a UDF is not constant") {
    withUserDefinedFunction("udf_id" -> true) {
      spark.udf.register("udf_id", (i: Int) => i)
      withSessionVariable("arr") {
        sql("DECLARE VARIABLE arr ARRAY<INT> DEFAULT array(1, 2)")
        checkTargetError("SET VAR arr[udf_id(0)] = 1, arr[1] = 2",
          "ASSIGNMENT_SUBSCRIPT_NOT_CONSTANT",
          Map("target" -> "`arr`[udf_id(0)]", "sqlExpr" -> "udf_id(0)"))
        checkCondition("SET VAR arr[udf_id(i) + 1] = 1", "ASSIGNMENT_SUBSCRIPT_NOT_CONSTANT")
        checkCondition("SET VAR arr[udf_id(CAST(rand() * 0 AS INT))] = 1",
          "INVALID_NON_DETERMINISTIC_EXPRESSIONS")
        checkAnswer(sql("SELECT arr"), Row(Seq(1, 2)))
      }
    }
  }

  testSet("subscripts of SET VAR with and without ANSI mode") {
    declare("x ARRAY<INT>")
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      checkFailure("SET VAR arr[1 DIV 0] = 1", "DIVIDE_BY_ZERO")
      checkFailure("SET VAR arr[0] = arr[10]", "INVALID_ARRAY_INDEX")
      checkFailure("SET VAR x[size(x)] = 1", "NULL_ARRAY_INDEX")
    }
    withSQLConf(
        SQLConf.ANSI_ENABLED.key -> "false", SQLConf.LEGACY_SIZE_OF_NULL.key -> "true") {
      checkFailure("SET VAR arr[1 DIV 0] = 1", "NULL_ARRAY_INDEX")
      checkFailure("SET VAR x[size(x)] = 1", "INVALID_ARRAY_INDEX")
      checkFailure("SET VAR arr[-1] = 0", "INVALID_ARRAY_INDEX")
      checkFailure("SET VAR m[NULL] = 0", "NULL_MAP_KEY")
      checkFailure("SET VAR arr[0] = 'abc'", "CAST_INVALID_INPUT")
      sql("SET VAR arr[0] = arr[10], arr[3] = 4")
    }
    checkVariable("arr", Seq(null, 2, null, 4))
  }

  testSet("SET VAR with map keys of complex types") {
    declare("x MAP<STRUCT<k: INT>, STRING> DEFAULT map(named_struct('k', 1), 'v1')")
    sql("SET VAR x[named_struct('k', 1)] = 'v2', x[named_struct('k', 2)] = 'v3'")
    checkVariable("x", Map(Row(1) -> "v2", Row(2) -> "v3"))
    declare("d MAP<ARRAY<INT>, INT> DEFAULT map(array(1), 1)")
    sql("SET VAR d[array(1)] = UNSET, d[array(1, 2)] = 3")
    checkVariable("d", Map(Seq(1, 2) -> 3))
  }

  testSet("SET VAR does not assign to a part of a VARIANT") {
    declare("d VARIANT DEFAULT parse_json('{\"a\": 1}')")
    checkCondition("SET VAR d.a = 2", "INVALID_EXTRACT_BASE_FIELD_TYPE")
    checkCondition("SET VAR d['a'] = 2", "INVALID_EXTRACT_BASE_FIELD_TYPE")
  }

  testSet("the values of subscripts of SET VAR are compared") {
    sql("SET VAR i = 1")
    checkDuplicate("SET VAR arr[i] = 1, arr[1L] = 2", "`arr`[i], `arr`[1L]")
    checkDuplicate("SET VAR m.a = 1, m['a'] = UNSET", "`m`.`a`, `m`['a']")
    checkOverlap("SET VAR arr[0] = 1, arr = NULL", "`arr`[0]", "`arr`")
    // The value of a subscript is checked last.
    checkDuplicate("SET VAR arr[-1] = 0, arr[0] = 1, arr[0] = 2", "`arr`[0], `arr`[0]")
    checkCondition(
      "SET VAR arr[-1] = 0, arr['a'] = 1", "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE")
    sql("SET VAR arr[i] = 7, arr[i + 1] = 8")
    checkVariable("arr", Seq(1, 7, 8))
  }

  testSet("SET VAR takes the longest name of a variable") {
    declare("session DEFAULT named_struct('i', 0, 'k', 0)")
    sql("SET VAR session.i = 5")
    checkQuery("SELECT i, system.session.session.i", Row(5, 0))
    sql("SET VAR session.k = 1")
    checkQuery("SELECT system.session.session.k", Row(1))
  }

  testSet("SET in a script assigns to fields of local variables") {
    checkQuery(
        """
          |BEGIN
          |  lbl: BEGIN
          |    DECLARE s STRUCT<a INT, b INT> DEFAULT named_struct('a', 1, 'b', 2);
          |    SET s.a = 10;
          |    SET lbl.s.b = s.a + 1, session.s.a = 99;
          |    SET (s.a, i) = (SELECT 12, 13);
          |    SELECT s, session.s.a, i;
          |  END;
          |END
          |""".stripMargin,
      Row(Row(12, 11), 99, 13))
  }

  // The single-pass analyzer does not support the conditions of loops.
  testSetFixedPoint("SET in a script with subscripts") {
    checkQuery(
      """
        |BEGIN
        |  DECLARE arr ARRAY<INT>;
        |  DECLARE ts ARRAY<TIMESTAMP>;
        |  DECLARE m MAP<STRING, INT> DEFAULT map();
        |  DECLARE i INT DEFAULT 0;
        |  WHILE i < 3 DO
        |    SET arr[i] = i * 10, ts[i] = current_timestamp(), i = i + 1;
        |  END WHILE;
        |  FOR r AS SELECT * FROM VALUES ('x', 1), ('y', 2) AS t(k, v) DO
        |    SET m[r.k] = r.v;
        |  END FOR;
        |  SELECT arr, size(ts), forall(ts, t -> t IS NOT NULL), m, i;
        |END
        |""".stripMargin,
      Row(Seq(0, 10, 20), 3, true, Map("x" -> 1, "y" -> 2), 3))
    // The values of the subscripts are compared each time the statement runs.
    checkDuplicate(
      """
        |BEGIN
        |  DECLARE arr ARRAY<INT> DEFAULT array(0, 0, 0);
        |  DECLARE i INT DEFAULT 0;
        |  WHILE i < 3 DO
        |    SET arr[i] = 1, arr[2 - i] = 2;
        |    SET i = i + 1;
        |  END WHILE;
        |END
        |""".stripMargin, "`arr`[i], `arr`[2 - i]")
    // A statement that fails does not assign anything.
    Seq(
      "SQLSTATE '22004'" -> "arr[k] = 1",
      "SQLSTATE '22003'" -> "arr[-1] = 1",
      "SQLSTATE '42701'" -> "arr = NULL, arr[0] = 1",
      "DUPLICATE_ASSIGNMENTS" -> "arr[0] = 1, arr[0] = 2",
      "SQLEXCEPTION" -> "arr[0] = 9, m[k] = 1").foreach { case (error, assignments) =>
      checkQuery(
        s"""
           |BEGIN
           |  DECLARE arr ARRAY<INT> DEFAULT array(1, 2);
           |  DECLARE m MAP<STRING, INT> DEFAULT map();
           |  DECLARE k INT;
           |  DECLARE EXIT HANDLER FOR $error BEGIN SELECT 'caught', arr, m; END;
           |  SET $assignments;
           |  SELECT 'not caught', arr, m;
           |END
           |""".stripMargin, Row("caught", Seq(1, 2), Map.empty))
    }
  }

  testSetFixedPoint("SET VAR with DEFAULT") {
    checkInvalidDefault("SET VAR s.c.x = DEFAULT", "`s`.`c`.`x`")
    checkInvalidDefault("SET VAR s['a'] = DEFAULT", "`s`['a']")
    checkInvalidDefault("SET VAR (i, s.a) = (SELECT 1, DEFAULT)", "`s`.`a`")
    checkInvalidDefault("SET VAR (s.a) = (VALUES (DEFAULT))", "`s`.`a`")
    checkCondition("SET VAR s.a = DEFAULT + 1", "DEFAULT_PLACEMENT_INVALID")
    checkOverlap("SET VAR s = DEFAULT, s.a = 1", "`s`", "`s`.`a`")
    // The first target that does not accept its value is reported, before duplicates.
    checkInvalidDefault("SET VAR i = 1, i = 2, s.a = DEFAULT", "`s`.`a`")
    checkInvalidDefault("SET VAR s.a = DEFAULT, s.b = UNSET", "`s`.`a`")
    checkInvalidUnset("SET VAR s.b = UNSET, s.a = DEFAULT", "`s`.`b`")
    checkCondition("SET VAR s.a = DEFAULT + 1, i = UNSET", "DEFAULT_PLACEMENT_INVALID")
    checkInvalidUnset("SET VAR i = UNSET, s.a = DEFAULT + 1", "`i`")
    // The name of the first value is `default`.
    checkCondition("SET VAR s = DEFAULT, i = default.a", "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION")
    checkCondition("SET VAR s.a = DEFAULT, s.z = 1", "FIELD_NOT_FOUND")

    sql("SET VAR s.a = 9, i = 3")
    sql("SET VAR (s, i) = (SELECT DEFAULT, 7)")
    checkS(1, "one", Row(10, 20))
    checkAnswer(sql("SELECT i"), Row(7))
    sql("SET VAR i = DEFAULT, s.a = 4")
    checkS(4, "one", Row(10, 20))
    checkAnswer(sql("SELECT i"), Row(0))

    withSessionVariable("default") {
      sql("DECLARE VARIABLE default INT DEFAULT 42")
      sql("SET VAR s.a = default")
      checkS(42, "one", Row(10, 20))
    }
  }

  test("EXECUTE IMMEDIATE INTO and FETCH INTO report the duplicate pair") {
    withSessionVariable("i") {
      sql("DECLARE VARIABLE i INT")
      checkDuplicate("EXECUTE IMMEDIATE 'SELECT 1, 2' INTO i, session.i", "`i`, `session`.`i`")
      withSQLConf(SQLConf.SQL_SCRIPTING_CURSOR_ENABLED.key -> "true") {
        checkDuplicate(
          "BEGIN DECLARE c CURSOR FOR SELECT 1, 2; OPEN c; FETCH c INTO i, session.i; END",
          "`i`, `session`.`i`")
      }
    }
  }

  test("SET without VAR outside a script does not assign to a part of a variable") {
    withSessionVariable("s", "arr") {
      sql("DECLARE VARIABLE s STRUCT<a: INT> DEFAULT named_struct('a', 1)")
      sql("DECLARE VARIABLE arr ARRAY<INT> DEFAULT array(1, 2)")
      try {
        sql("SET s.a = 5")
        assert(spark.conf.get("s.a") === "5")
      } finally {
        spark.conf.unset("s.a")
      }
      val e = intercept[AnalysisException](sql("SET arr[0] = 5"))
      assert(e.getCondition === "INVALID_SET_SYNTAX")
      checkAnswer(sql("SELECT s, arr"), Row(Row(1), Seq(1, 2)))
    }
  }

  private val tableColumns =
    "(id INT, n INT, arr ARRAY<INT>, m MAP<STRING, INT>, sa ARRAY<STRUCT<f: INT>>, " +
      "s STRUCT<a: INT, b: STRING, c: STRUCT<x: INT, y: INT>>)"

  private def withTargetTable(body: => Unit): Unit = withTable("cat.t") {
    sql(s"CREATE TABLE cat.t $tableColumns")
    sql("INSERT INTO cat.t VALUES (1, 0, array(1, 2), map('a', 1), array(named_struct('f', 1)), " +
      "named_struct('a', 1, 'b', 'one', 'c', named_struct('x', 10, 'y', 20))), " +
      "(2, NULL, NULL, NULL, NULL, NULL)")
    body
  }

  private def merge(assignments: String): String =
    s"MERGE INTO cat.t AS t USING (SELECT 1 AS id, 5 AS v) AS u ON t.id = u.id " +
      s"WHEN MATCHED THEN UPDATE SET $assignments"

  private def mergeNotMatchedBySource(assignments: String): String =
    s"MERGE INTO cat.t AS t USING (SELECT 1 AS id, 5 AS v) AS u ON t.id = u.id " +
      s"WHEN NOT MATCHED BY SOURCE THEN UPDATE SET $assignments"

  private def update(assignments: String): String = s"UPDATE cat.t AS t SET $assignments"

  private def withEvolution(merge: String): String =
    merge.replace("MERGE INTO", "MERGE WITH SCHEMA EVOLUTION INTO")

  private def checkTable(s1: Row, s2: Row): Unit =
    checkAnswer(sql("SELECT id, s FROM cat.t"), Seq(Row(1, s1), Row(2, s2)))

  test("UPDATE and MERGE assign to struct fields") {
    withTargetTable {
      sql(update("s.a = s.c.x, t.s['c'].X = s.a WHERE id = 1"))
      checkTable(Row(10, "one", Row(1, 20)), null)
      sql(update("s['b'] = 'uno'"))
      checkTable(Row(10, "uno", Row(1, 20)), Row(null, "uno", null))
      sql(merge("t.s['a'] = u.v, s.c['y'] = u.v + 1"))
      checkTable(Row(5, "uno", Row(1, 6)), Row(null, "uno", null))
      sql(mergeNotMatchedBySource("t.s['c'].x = t.id"))
      checkTable(Row(5, "uno", Row(1, 6)), Row(null, "uno", Row(2, null)))
    }
  }

  test("the checks of UPDATE and MERGE targets") {
    withTargetTable {
      Seq[String => String](update, merge, mergeNotMatchedBySource).foreach { statement =>
        checkDuplicate(statement("n = 1, t.n = 2"), "`n`, `t`.`n`")
        checkDuplicate(statement("t.s.a = 1, s['A'] = 2"), "`t`.`s`.`a`, `s`['A']")
        checkOverlap(statement("s = NULL, t.s.a = 1"), "`s`", "`t`.`s`.`a`")
        checkOverlap(statement("s.c.x = 1, n = 1, s.c = NULL"), "`s`.`c`.`x`", "`s`.`c`")
        checkInvalidDefault(statement("n = DEFAULT, t.s.a = DEFAULT"), "`t`.`s`.`a`")
        checkInvalidDefault(statement("n = 1, n = 2, s['a'] = DEFAULT"), "`s`['a']")
        checkInvalidUnset(statement("s.a = UNSET, s.b = DEFAULT"), "`s`.`a`")
        checkInvalidUnset(statement("t.n = UNSET"), "`t`.`n`")
        checkCondition(statement("s.a = DEFAULT + 1"), "DEFAULT_PLACEMENT_INVALID")

        checkCondition(statement("nosuch[0] = 1"), "UNRESOLVED_COLUMN.WITH_SUGGESTION")
        checkCondition(
          statement("s.a = DEFAULT, nosuch.a = 1, s.z = 1"), "UNRESOLVED_COLUMN.WITH_SUGGESTION")
        checkCondition(statement("s.z = 1, nosuch = 1"), "FIELD_NOT_FOUND")
        // These names are functions if there is no such column.
        checkCondition(statement("user = 'x'"), "UNRESOLVED_COLUMN.WITH_SUGGESTION")
        checkCondition(statement("current_date['a'] = 1"), "UNRESOLVED_COLUMN.WITH_SUGGESTION")
        checkCondition(
          statement("s.a = nosuch, s.a = 1"), "UNRESOLVED_COLUMN.WITH_SUGGESTION")
        checkCondition(statement("s['z'] = 1"), "FIELD_NOT_FOUND")
        checkCondition(statement("s[concat('a')] = 1"), "INVALID_EXTRACT_FIELD_TYPE")
        checkCondition(statement("n.x = 1"), "INVALID_EXTRACT_BASE_FIELD_TYPE")
        checkCondition(statement("n[0] = 1"), "INVALID_EXTRACT_BASE_FIELD_TYPE")
        checkCondition(statement("sa.f = 1"), "INVALID_EXTRACT_FIELD")
        checkCondition(statement("sa['f'] = 1"), "INVALID_EXTRACT_FIELD")
        checkCondition(statement("sa.z = 1"), "FIELD_NOT_FOUND")
        checkContext(statement("n = 1, s['z'] = 1"), "FIELD_NOT_FOUND", "s['z']")
        checkContext(statement("t.sa.f = 1"), "INVALID_EXTRACT_FIELD", "t.sa.f = 1")
        checkCondition(statement("arr.f = 1"), "INVALID_EXTRACT_FIELD")

        checkTargetError(statement("t.arr[t.n] = 1, arr[0] = 2"), "OVERLAPPING_ASSIGNMENTS",
          Map("target1" -> "`t`.`arr`[t.n]", "target2" -> "`arr`[0]"))
        checkOverlap(statement("arr[n] = 1, arr[n] = 2"), "`arr`[n]", "`arr`[n]")
        checkDuplicate(statement("m.a = 1, m['a'] = UNSET"), "`m`.`a`, `m`['a']")
        checkInvalidUnset(statement("arr[0] = UNSET"), "`arr`[0]")
        checkInvalidDefault(statement("m['a'] = DEFAULT"), "`m`['a']")
        checkTargetError(statement("arr[(SELECT 1)] = 5"),
          "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.ASSIGNMENT_TARGET",
          Map("target" -> "`arr`[(SELECT 1)]"))
        checkTargetError(statement("arr[CAST(rand() AS INT)] = t.n"),
          "INVALID_NON_DETERMINISTIC_EXPRESSIONS", Map("sqlExprs" -> "CAST(rand() AS INT)"))
        checkCondition(statement("arr[1.0] = 5"), "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE")
        checkCondition(
          statement("arr[CAST(t.id AS STRING)] = 5"), "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE")
        checkCondition(statement("arr[nosuch] = 5"), "UNRESOLVED_COLUMN.WITH_SUGGESTION")
      }
      checkTable(Row(1, "one", Row(10, 20)), null)
    }
  }

  test("UPDATE and MERGE assign to map values and array elements") {
    withTargetTable {
      def check(columns: String, row1: Row, row2: Row): Unit =
        checkAnswer(sql(s"SELECT $columns FROM cat.t ORDER BY id"), Seq(row1, row2))

      sql(update("arr[id] = id * 10, m['b'] = id, sa[0].f = NULL, s.c.x = id"))
      check("arr, m, sa, s.c",
        Row(Seq(1, 10), Map("a" -> 1, "b" -> 1), Seq(Row(null)), Row(1, 20)),
        Row(Seq(null, null, 20), Map("b" -> 2), Seq(Row(null)), Row(2, null)))
      sql(update("m[concat('k', id)] = m['b'], arr[0] = arr[id], n = 3"))
      check("arr, m, n",
        Row(Seq(10, 10), Map("a" -> 1, "b" -> 1, "k1" -> 1), 3),
        Row(Seq(20, null, 20), Map("b" -> 2, "k2" -> 2), 3))
      checkOverlap(update("m['b'] = UNSET, m[concat('k', id)] = UNSET"),
        "`m`['b']", "`m`[concat('k', id)]")
      sql(update("m['b'] = UNSET, m['nosuch'] = UNSET"))
      sql(update("m[concat('k', id + 1)] = UNSET"))
      check("m", Row(Map("a" -> 1, "k1" -> 1)), Row(Map("k2" -> 2)))

      sql(merge("t.arr[u.v - 3] = u.v, m.a = UNSET, t.sa[u.id].f = t.id"))
      check("arr, m, sa",
        Row(Seq(10, 10, 5), Map("k1" -> 1), Seq(Row(null), Row(1))),
        Row(Seq(20, null, 20), Map("k2" -> 2), Seq(Row(null))))
      sql(mergeNotMatchedBySource("t.m['k2'] = t.id + 5, arr[t.id] = 0"))
      check("arr, m",
        Row(Seq(10, 10, 5), Map("k1" -> 1)), Row(Seq(20, null, 0), Map("k2" -> 7)))
      checkCondition(
        mergeNotMatchedBySource("arr[u.v] = 1"), "UNRESOLVED_COLUMN.WITH_SUGGESTION")
    }
  }

  test("UPDATE and MERGE with variables, parameters, functions and subqueries") {
    withTargetTable {
      def check(columns: String, expected: Row): Unit =
        checkAnswer(sql(s"SELECT $columns FROM cat.t WHERE id % 10 = 1"), expected)

      withSessionVariable("v0", "v1") {
        sql("DECLARE VARIABLE v0 INT DEFAULT 0")
        sql("DECLARE VARIABLE v1 INT DEFAULT 1")
        sql(update("arr[v0] = 5, arr[v1] = 6, m['u'] = 5, m['a'] = UNSET"))
        check("arr, m", Row(Seq(5, 6), Map("u" -> 5)))
        sql(merge("t.arr[v1 + u.id] = 7, n = 2"))
        check("arr, n", Row(Seq(5, 6, 7), 2))
        sql(mergeNotMatchedBySource("arr[v0] = 8"))
        checkAnswer(sql("SELECT arr FROM cat.t WHERE id = 2"), Row(Seq(8, 6)))
        checkDuplicate(update("arr[v0] = 5, arr[v1 - 1] = 6"), "`arr`[v0], `arr`[v1 - 1]")
      }
      checkDuplicate("EXECUTE IMMEDIATE 'UPDATE cat.t SET arr[:p] = 1, arr[:q] = 2' " +
        "USING 0 AS p, 0 AS q", "`arr`[0], `arr`[0]")
      spark.sql(update("arr[:p] = 1, arr[:q] = 2"), Map("p" -> 0, "q" -> 1))
      check("arr", Row(Seq(1, 2, 7)))

      withUserDefinedFunction("udf_id" -> true) {
        spark.udf.register("udf_id", (i: Int) => i)
        sql(update("arr[udf_id(0)] = 9"))
        check("arr", Row(Seq(9, 2, 7)))
        checkOverlap(update("arr[udf_id(0)] = 1, arr[1] = 2"), "`arr`[udf_id(0)]", "`arr`[1]")
      }
      checkDuplicate(update("m[nvl(NULL, 'x')] = 1, m.x = 2"), "`m`[nvl(NULL, 'x')], `m`.`x`")
      sql(update("arr[nullif(1, 0)] = 3, arr[0] = 8"))
      check("arr", Row(Seq(8, 3, 7)))
      // These read a column twice.
      sql(update("arr[nullif(t.id, 5)] = 2, n = 1"))
      sql(merge("arr[if(t.id BETWEEN 0 AND 1, 0, t.id)] = 9"))
      check("arr", Row(Seq(9, 2, 7)))
      checkCondition(
        update("m[current_user()] = 1"), "INVALID_NON_DETERMINISTIC_EXPRESSIONS")
      checkCondition(update("arr[id + hour(current_timestamp()) * 0] = 1"),
        "INVALID_NON_DETERMINISTIC_EXPRESSIONS")

      sql(update("arr[1] = (SELECT max(id) FROM range(8)), " +
        "m['c'] = (SELECT max(r.id) FROM range(5) AS r WHERE r.id <= t.id), n = 1"))
      check("arr, m, n", Row(Seq(9, 7, 7), Map("u" -> 5, "c" -> 1), 1))
      // A subscript reads the previous value of a column.
      sql(update("arr[id] = 0, id = id + 10 WHERE id = 1"))
      check("id, arr", Row(11, Seq(9, 0, 7)))

      checkFailure("MERGE INTO cat.t AS t " +
        "USING (SELECT * FROM VALUES (11, 0), (11, 1) AS v(id, pos)) AS u " +
        "ON t.id = u.id WHEN MATCHED THEN UPDATE SET arr[u.pos] = 1", "MERGE_CARDINALITY_VIOLATION")
      sql("MERGE INTO cat.t AS t " +
        "USING (SELECT * FROM VALUES (11, 'c'), (2, NULL) AS v(id, k)) AS u " +
        "ON t.id = u.id WHEN MATCHED AND u.k IS NOT NULL THEN UPDATE SET t.m[u.k] = UNSET, " +
        "t.arr[size(t.arr)] = u.id")
      check("arr, m", Row(Seq(9, 0, 7, 11), Map("u" -> 5)))
    }
  }

  test("UPDATE of parts of columns follows the store assignment policy") {
    withTable("cat.t") {
      sql("CREATE TABLE cat.t (id INT, arr ARRAY<INT>, mi MAP<INT, INT>, " +
        "mc MAP<STRING COLLATE UTF8_LCASE, INT>, v VARIANT, unset INT)")
      sql("INSERT INTO cat.t VALUES (1, array(1), map(1, 1), map('a', 1), parse_json('1'), 5)")
      val targets = Seq("id", "arr[0]", "mi[1]")
      withSQLConf(SQLConf.STORE_ASSIGNMENT_POLICY.key -> "ANSI") {
        (targets.map(target => s"$target = 3000000000") :+ "mi[3000000000 + id] = 1")
          .foreach { assignment =>
            checkFailure(s"UPDATE cat.t SET $assignment", "CAST_OVERFLOW_IN_TABLE_INSERT")
          }
      }
      withSQLConf(SQLConf.STORE_ASSIGNMENT_POLICY.key -> "LEGACY") {
        // As for a whole column, Spark does not align assignments with this policy.
        targets.foreach { target =>
          checkCondition(s"UPDATE cat.t SET $target = '5'", "_LEGACY_ERROR_TEMP_1000")
        }
      }
      sql("UPDATE cat.t SET mc['A'] = 2, mc['b'] = 3")
      checkAnswer(sql("SELECT mc FROM cat.t"), Row(Map("a" -> 2, "b" -> 3)))
      sql("UPDATE cat.t SET mc['a'] = unset, mc['b'] = `unset`")
      checkAnswer(sql("SELECT mc FROM cat.t"), Row(Map("b" -> 5)))
      checkDuplicate("UPDATE cat.t SET mc['x'] = 2, mc['X'] = 3", "`mc`['x'], `mc`['X']")
      checkCondition("UPDATE cat.t SET v.a = 2", "INVALID_EXTRACT_BASE_FIELD_TYPE")
      checkCondition("UPDATE cat.t SET v['a'] = 2", "INVALID_EXTRACT_BASE_FIELD_TYPE")
    }
  }

  test("UPDATE and MERGE of parts of columns with the STRICT store assignment policy") {
    withTable("cat.t") {
      sql("CREATE TABLE cat.t (id INT, arr ARRAY<INT>, mi MAP<INT, INT>)")
      sql("INSERT INTO cat.t VALUES (1, array(1), map(1, 1))")
      withSQLConf(SQLConf.STORE_ASSIGNMENT_POLICY.key -> "STRICT") {
        Seq("id = 5L", "arr[0] = 5L", "mi[1] = 5L", "mi['1'] = 5", "id = '5'", "arr[0] = '5'")
          .foreach { assignment =>
            Seq(update(assignment), merge(assignment)).foreach { statement =>
              checkCondition(statement,
                "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST")
            }
          }
        sql(update("arr[1L] = 5, mi[2Y] = 6S"))
        sql(merge("arr[0] = u.v, mi[u.id] = UNSET"))
      }
      checkAnswer(sql("SELECT * FROM cat.t"), Row(1, Seq(5, 5), Map(2 -> 6)))
    }
  }

  test("UPDATE with subscripts with and without ANSI mode") {
    withTable("cat.t") {
      sql("CREATE TABLE cat.t (id INT, arr ARRAY<INT>)")
      sql("INSERT INTO cat.t VALUES (1, NULL), (2, array())")
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        checkFailure(update("arr[size(arr)] = 1 WHERE id = 1"), "NULL_ARRAY_INDEX")
        checkFailure(update("arr[2] = arr[0] WHERE id = 2"), "INVALID_ARRAY_INDEX")
      }
      withSQLConf(
          SQLConf.ANSI_ENABLED.key -> "false", SQLConf.LEGACY_SIZE_OF_NULL.key -> "true") {
        checkFailure(update("arr[size(arr)] = 1 WHERE id = 1"), "INVALID_ARRAY_INDEX")
        sql(update("arr[2] = arr[0] WHERE id = 2"))
      }
      checkAnswer(sql("SELECT * FROM cat.t"), Seq(Row(1, null), Row(2, Seq(null, null, null))))
    }
  }

  test("invalid subscripts in UPDATE and MERGE") {
    withTargetTable {
      // The value of a constant is checked even if no row is changed.
      Seq("UPDATE cat.t AS t SET %s WHERE false",
        "MERGE INTO cat.t AS t USING (SELECT 99 AS id) AS u ON t.id = u.id " +
          "WHEN MATCHED THEN UPDATE SET %s").foreach { statement =>
        checkFailure(statement.format("arr[-1] = 0"), "INVALID_ARRAY_INDEX",
          "indexValue" -> "-1", "arraySize" -> "an unknown number of")
        checkFailure(statement.format("t.arr[NULL] = 0"),
          "NULL_ARRAY_INDEX", "arrayTarget" -> "`t`.`arr`")
        checkFailure(statement.format("m[NULL] = 0"), "NULL_MAP_KEY")
        checkFailure(
          statement.format("arr[2147483632] = 0"), "COLLECTION_SIZE_LIMIT_EXCEEDED.ASSIGNMENT")
        sql(statement.format("arr[t.id - 2] = 0"))
      }
      checkFailure(update("arr[id - 2] = 0"), "INVALID_ARRAY_INDEX",
        "indexValue" -> "-1", "arraySize" -> "2")
      checkFailure(update("arr[n] = 0"), "NULL_ARRAY_INDEX", "arrayTarget" -> "`arr`")
      checkFailure(update("m[s.b] = 0"), "NULL_MAP_KEY")
      checkAnswer(sql("SELECT arr, m FROM cat.t"), Seq(
        Row(Seq(1, 2), Map("a" -> 1)), Row(null, null)))
    }
  }

  test("UPDATE checks the types of parts of columns") {
    withTable("cat.t") {
      sql("CREATE TABLE cat.t (id INT, c MAP<CHAR(3), VARCHAR(2)>, " +
        "d ARRAY<STRUCT<f: INT NOT NULL, g: INT>>, k CHAR(3))")
      sql("INSERT INTO cat.t VALUES " +
        "(1, map('a', 'x'), array(named_struct('f', 1, 'g', 1)), 'a')")
      sql("UPDATE cat.t SET c['b'] = 'y', d[1].f = 2")
      sql("UPDATE cat.t SET c[k] = 'z'")
      checkAnswer(sql("SELECT c, d FROM cat.t"),
        Row(Map("a  " -> "z", "b  " -> "y"), Seq(Row(1, 1), Row(2, null))))
      checkFailure("UPDATE cat.t SET c['b'] = 'long'", "EXCEED_LIMIT_LENGTH")
      checkFailure("UPDATE cat.t SET c['long'] = 'y'", "EXCEED_LIMIT_LENGTH")
      checkFailure("UPDATE cat.t SET d[3].g = 2", "NOT_NULL_ASSERT_VIOLATION")
      checkFailure("UPDATE cat.t SET d[0].f = NULL", "NOT_NULL_ASSERT_VIOLATION")
      // The error is the same as for a whole column.
      Seq("id = 'abc'", "d[0].f = 'abc'", "c[array(1)] = 'x'").foreach { assignment =>
        checkCondition(s"UPDATE cat.t SET $assignment",
          "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST")
      }
    }
  }

  test("UPDATE and MERGE of columns that contain CHAR and VARCHAR") {
    Seq("", "TBLPROPERTIES ('supports-deltas' = 'true')").foreach { properties =>
      withTable("cat.t") {
        sql("CREATE TABLE cat.t (pk INT NOT NULL, id INT, c MAP<CHAR(3), VARCHAR(3)>, " +
          s"a ARRAY<CHAR(3)>, s STRUCT<l: ARRAY<VARCHAR(3)>, x: CHAR(2)>) $properties")
        sql("INSERT INTO cat.t VALUES (1, 1, map('a', 'x'), array('b'), " +
          "named_struct('l', array('y'), 'x', 'z'))")
        // The subscripts read the columns that are assigned.
        sql(update("c[coalesce(c['zz'], 'x')] = 'z', a[size(a)] = 'c', s.l[length(s.x) - 1] = 'w'"))
        sql(update("c[map_keys(c)[0]] = a[1]"))
        sql(merge("c[if(t.id = 1, c['x  '], 'q')] = u.v, a[size(a)] = c['x  ']"))
        checkAnswer(sql("SELECT c, a, s FROM cat.t"), Row(
          Map("a  " -> "c  ", "x  " -> "z", "z  " -> "5"),
          Seq("b  ", "c  ", "z  "), Row(Seq("y", "w"), "z ")))
      }
    }
  }

  test("UPDATE and MERGE find CHAR keys that are stored without padding") {
    Seq("", "TBLPROPERTIES ('supports-deltas' = 'true')").foreach { properties =>
      withTable("cat.t") {
        sql("CREATE TABLE cat.t (pk INT NOT NULL, id INT, c MAP<CHAR(3), INT>, " +
          s"s STRUCT<m: MAP<CHAR(3), INT>, f: INT NOT NULL>) $properties")
        withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
          sql("INSERT INTO cat.t VALUES " +
            "(1, 1, map('a', 1, 'b', 2, 'c', 3), named_struct('m', map('a', 1), 'f', 1))")
        }
        sql(update("c['a'] = 10, c['b'] = UNSET, s.m['a'] = 20"))
        sql(merge("c['c'] = UNSET, s.m['b'] = u.v"))
        checkAnswer(sql("SELECT c, s FROM cat.t"),
          Row(Map("a  " -> 10), Row(Map("a  " -> 20, "b  " -> 5), 1)))
      }
    }
  }

  test("UPDATE and MERGE of CHAR columns that contain NOT NULL fields") {
    Seq(true, false).foreach { ignoreNestedNotNull =>
      withSQLConf(
          SQLConf.LEGACY_CHAR_VARCHAR_IGNORE_NESTED_NOT_NULL.key -> ignoreNestedNotNull.toString) {
        withTable("cat.t") {
          sql("CREATE TABLE cat.t (id INT, s STRUCT<x: CHAR(2), f: INT NOT NULL>, " +
            "l ARRAY<STRUCT<x: CHAR(2), f: INT NOT NULL>>, " +
            "c MAP<CHAR(2), STRUCT<x: CHAR(2), f: INT NOT NULL>>)")
          sql("INSERT INTO cat.t VALUES (1, named_struct('x', 'a', 'f', 1), " +
            "array(named_struct('x', 'b', 'f', 2)), map('k', named_struct('x', 'c', 'f', 3)))")
          sql(update("s.x = 'w', l[0].x = 'x', c['k'].x = 'y'"))
          sql(merge("s.f = u.v, l[0].f = 6, c['k'].f = 7, c['n'] = named_struct('x', 'z', 'f', 8)"))
          checkAnswer(sql("SELECT s, l, c FROM cat.t"), Row(Row("w ", 5), Seq(Row("x ", 6)),
            Map("k " -> Row("y ", 7), "n " -> Row("z ", 8))))
          checkFailure(update("s.f = NULL"), "NOT_NULL_ASSERT_VIOLATION")
          checkFailure(update("l[1].x = 'q'"), "NOT_NULL_ASSERT_VIOLATION")
          // The whole value of a part is checked as well.
          Seq("l[0]", "c['k']").foreach { target =>
            val assignment = s"$target = named_struct('x', 'w', 'f', IF(id > 0, NULL, 1))"
            checkFailure(update(assignment), "NOT_NULL_ASSERT_VIOLATION")
            checkFailure(merge(assignment.replace("id", "t.id")), "NOT_NULL_ASSERT_VIOLATION")
          }
        }
      }
    }
  }

  test("assignments for a table that Spark does not rewrite check NOT NULL fields") {
    withSQLConf("spark.sql.catalog.plain" -> classOf[InMemoryTableCatalog].getName) {
      withTable("plain.t") {
        Seq("CHAR(2)", "STRING").foreach { charType =>
          sql("CREATE OR REPLACE TABLE plain.t (id INT, " +
            s"l ARRAY<STRUCT<x: $charType, f: INT NOT NULL>>)")
          def assign(value: String): Any = {
            val statement = s"UPDATE plain.t SET l[0] = named_struct('x', 'w', 'f', $value)"
            val plan = spark.sessionState.sqlParser.parsePlan(statement)
            val updateTable = spark.sessionState.executePlan(plan).analyzed.collectFirst {
              case u: UpdateTable => u
            }.get
            assert(!updateTable.rewritable)
            val Seq(Assignment(_, newValue)) = updateTable.assignments
            val columns = updateTable.table.output
            BindReferences.bindReference(newValue, columns)
              .eval(new GenericInternalRow(columns.length))
          }
          assert(assign("1").asInstanceOf[ArrayData].getStruct(0, 2).getInt(1) === 1)
          val error = intercept[SparkRuntimeException](assign("id"))
          assert(error.getCondition === "NOT_NULL_ASSERT_VIOLATION")
        }
      }
    }
  }

  test("UPDATE and MERGE check the constraints of a table") {
    withTable("cat.t") {
      sql("CREATE TABLE cat.t (id INT, arr ARRAY<INT>, m MAP<STRING, INT>, s STRUCT<a: INT>, " +
        "CONSTRAINT c1 CHECK (arr[0] > 0), CONSTRAINT c2 CHECK (m['a'] > 0), " +
        "CONSTRAINT c3 CHECK (s.a > 0))")
      sql("INSERT INTO cat.t VALUES (1, array(1), map('a', 1), named_struct('a', 1))")
      Seq("arr[0]" -> "c1", "m['a']" -> "c2", "s.a" -> "c3").foreach { case (target, constraint) =>
        Seq(update(s"$target = -1"), merge(s"$target = -u.v")).foreach { statement =>
          checkFailure(
            statement, "CHECK_CONSTRAINT_VIOLATION", "constraintName" -> constraint)
        }
      }
      sql(update("arr[0] = 2, arr[1] = -1, m['a'] = 3, m['b'] = -1, s.a = 4"))
      checkAnswer(sql("SELECT * FROM cat.t"),
        Row(1, Seq(2, -1), Map("a" -> 3, "b" -> -1), Row(4)))
    }
  }

  test("a metadata column in a subscript is not assigned") {
    withTargetTable {
      sql(update("arr[coalesce(t.index, 0)] = 9 WHERE id = 1"))
      checkAnswer(sql("SELECT arr[0] FROM cat.t WHERE id = 1"), Row(9))
    }
  }

  test("MERGE with the DataFrame API assigns to struct fields") {
    import testImplicits._
    def mergeUpdate(keys: String*)(configure: MergeIntoWriter[Row] => MergeIntoWriter[Row]): Unit =
      configure(Seq((1, 5)).toDF("k", "v").mergeInto("cat.t", $"cat.t.id" === $"k"))
        .whenMatched().update(keys.map(_ -> functions.lit(77)).toMap).merge()
    def check(condition: String, keys: String*): Unit =
      Seq[MergeIntoWriter[Row] => MergeIntoWriter[Row]](identity, _.withSchemaEvolution())
        .foreach { configure =>
          val e = intercept[AnalysisException](mergeUpdate(keys: _*)(configure))
          assert(e.getCondition === condition, keys)
        }
    withTargetTable {
      mergeUpdate("s['a']", "s['c'].x")(identity)
      checkTable(Row(77, "one", Row(77, 20)), null)
      mergeUpdate("s['c']['y']", "s.b")(_.withSchemaEvolution())
      checkTable(Row(77, "77", Row(77, 77)), null)
      check("UNRESOLVED_COLUMN.WITH_SUGGESTION", "nosuch['a']")
      check("FIELD_NOT_FOUND", "s['z']")
      check("DUPLICATE_ASSIGNMENTS", "s.a", "s['a']")
      check("OVERLAPPING_ASSIGNMENTS", "s.c", "s['c'].x")
      intercept[AnalysisException](mergeUpdate("upper(s.b)")(identity))
    }
  }

  test("UPDATE and MERGE with a field of a VOID column") {
    withTable("cat.t") {
      sql("CREATE TABLE cat.t (id INT, v VOID)")
      Seq[String => String](update, merge, a => withEvolution(merge(a))).foreach { statement =>
        checkCondition(statement("v.x = 1"), "INVALID_EXTRACT_BASE_FIELD_TYPE")
        checkCondition(statement("t.v.x.y = 1"), "INVALID_EXTRACT_BASE_FIELD_TYPE")
      }
    }
  }

  test("UPDATE of a table that accepts any schema") {
    withTable("cat.t") {
      sql("CREATE TABLE cat.t (id INT, s STRUCT<a: INT>, m MAP<STRING, INT>) " +
        "TBLPROPERTIES ('accept-any-schema' = 'true')")
      // The table can have its own rules for a new column, but not for a part of one.
      checkCondition("UPDATE cat.t SET nosuch = 1", "UNRESOLVED_COLUMN.WITH_SUGGESTION")
      checkCondition("UPDATE cat.t SET user = 'x'", "UNRESOLVED_COLUMN.WITH_SUGGESTION")
      checkCondition("UPDATE cat.t SET nosuch[0] = 1", "UNRESOLVED_COLUMN.WITH_SUGGESTION")
      checkCondition("UPDATE cat.t SET nosuch = UNSET", "UNRESOLVED_COLUMN.WITH_SUGGESTION")
      checkDuplicate("UPDATE cat.t SET s.a = 1, s['a'] = 2", "`s`.`a`, `s`['a']")
      checkCondition("UPDATE cat.t SET m['a'] = nosuch", "UNRESOLVED_COLUMN.WITH_SUGGESTION")
      checkUnsupportedTarget("UPDATE cat.t SET m['a'] = 1", "`m`['a']")
      checkUnsupportedTarget("UPDATE cat.t SET m['a'] = UNSET", "`m`['a']")
    }
  }

  test("the targets are checked for each MERGE action on its own") {
    withTargetTable {
      sql("MERGE INTO cat.t AS t USING (SELECT id FROM range(3)) AS u ON t.id = u.id " +
        "WHEN MATCHED AND t.id = 1 THEN UPDATE SET t.s.a = 7 " +
        "WHEN MATCHED THEN UPDATE SET t.s.a = 8 " +
        "WHEN NOT MATCHED THEN INSERT (id, n) VALUES (u.id, DEFAULT)")
      checkAnswer(
        sql("SELECT id, s.a FROM cat.t"), Seq(Row(0, null), Row(1, 7), Row(2, 8)))
    }
  }

  test("a source column that is named default is not the keyword") {
    withTargetTable {
      sql("MERGE INTO cat.t AS t USING (SELECT 1 AS id, 5 AS default) AS u ON t.id = u.id " +
        "WHEN MATCHED THEN UPDATE SET t.s.a = default")
      checkTable(Row(5, "one", Row(10, 20)), null)
    }
  }

  test("MERGE WITH SCHEMA EVOLUTION assigns only to columns and to fields with dots") {
    withTable("cat.t") {
      sql(s"CREATE TABLE cat.t $tableColumns")
      sql("INSERT INTO cat.t (id, s) VALUES (1, NULL)")
      def checkUnsupported(assignments: String, target: String): Unit = checkTargetError(
        withEvolution(merge(assignments)),
        "UNSUPPORTED_FEATURE.ASSIGNMENT_TARGET_WITH_SCHEMA_EVOLUTION",
        Map("target" -> target))
      checkUnsupported("t.arr[0] = u.v", "`t`.`arr`[0]")
      checkUnsupported("t.s['a'] = u.v", "`t`.`s`['a']")
      checkUnsupported("t.m.a = u.v", "`t`.`m`.`a`")
      checkUnsupported("t.m.a = UNSET", "`t`.`m`.`a`")
      checkInvalidUnset(withEvolution(merge("t.n = UNSET")), "`t`.`n`")
      checkInvalidUnset(withEvolution(merge("s.a = UNSET, s.b = DEFAULT")), "`s`.`a`")
      checkInvalidDefault(withEvolution(merge("s.a = DEFAULT, n = UNSET")), "`s`.`a`")
      checkCondition(withEvolution(merge("nosuch = UNSET")), "UNRESOLVED_COLUMN.WITH_SUGGESTION")
      checkDuplicate(withEvolution(merge("t.s.a = 1, s.a = 2")), "`t`.`s`.`a`, `s`.`a`")
      checkCondition(
        withEvolution(merge("t.s.a = nosuch, s.a = 2")), "UNRESOLVED_COLUMN.WITH_SUGGESTION")
      checkInvalidDefault(withEvolution(merge("t.s.a = DEFAULT")), "`t`.`s`.`a`")

      sql(withEvolution(merge("t.s.a = u.v")))
      checkAnswer(sql("SELECT s FROM cat.t"), Row(Row(5, null, null)))
      sql(withEvolution(
        "MERGE INTO cat.t AS t USING (SELECT 1 AS id, named_struct('a', 6, 'd', 7) AS s) AS u " +
          "ON t.id = u.id WHEN MATCHED THEN UPDATE SET s.d = u.s.d, s.a = u.s.a"))
      checkAnswer(sql("SELECT s.a, s.d FROM cat.t"), Row(6, 7))
    }
  }

  test("without the feature, targets and errors are unchanged") {
    withSQLConf(SQLConf.ASSIGNMENT_TARGETS_ENABLED.key -> "false") {
      withSessionVariable("s", "i") {
        sql("DECLARE VARIABLE s DEFAULT named_struct('a', 1)")
        sql("DECLARE VARIABLE i INT")
        checkCondition("SET VAR s.a = 1", "UNRESOLVED_VARIABLE")
        checkDuplicate("SET VAR i = 1, i = 2", "`i`")
      }
      withTargetTable {
        val invalid = "DATATYPE_MISMATCH.INVALID_ROW_LEVEL_OPERATION_ASSIGNMENTS"
        checkCondition(update("s.a = 1, s.a = 2"), invalid)
        checkCondition(update("s = NULL, s.a = 1"), invalid)
        checkCondition(update("m.a = 1"), invalid)
        checkCondition(update("s.a = DEFAULT"), "UNRESOLVED_COLUMN.WITH_SUGGESTION")
      }
    }
  }

  test("SPARK-63557: without the feature, SET VAR computes all values before it assigns") {
    withSQLConf(SQLConf.ASSIGNMENT_TARGETS_ENABLED.key -> "false") {
      Seq(false, true).foreach { singlePass =>
        withSessionVariable("a", "b") {
          sql("DECLARE VARIABLE a INT DEFAULT 10")
          sql("DECLARE VARIABLE b INT DEFAULT 20")
          withAnalyzer(singlePass) {
            sql("SET VAR a = 1, b = a")
            checkQuery("SELECT a, b", Row(1, 10))
            sql("SET VAR a = b, b = a")
            checkQuery("SELECT a, b", Row(10, 1))
            sql("SET VAR a = b + 1, b = a + 1")
            checkQuery("SELECT a, b", Row(2, 11))
          }
        }
      }
    }
  }

  test("without the feature, unset is an ordinary name") {
    withSQLConf(SQLConf.ASSIGNMENT_TARGETS_ENABLED.key -> "false") {
      withSessionVariable("unset", "x") {
        sql("DECLARE VARIABLE unset INT DEFAULT 5")
        sql("DECLARE VARIABLE x INT")
        sql("SET VAR x = unset")
        checkAnswer(sql("SELECT x"), Row(5))
      }
    }
  }
}
