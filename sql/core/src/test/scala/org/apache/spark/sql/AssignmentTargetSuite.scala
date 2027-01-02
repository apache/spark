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

import org.apache.spark.{SparkArithmeticException, SparkConf, SparkException, SparkNumberFormatException, SparkRuntimeException}
import org.apache.spark.sql.connector.catalog.InMemoryRowLevelOperationTableCatalog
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

  private def checkUnsupportedTarget(
      statement: String,
      target: String,
      args: Map[String, Any] = Map.empty): Unit = {
    checkTargetError(
      statement, "UNSUPPORTED_FEATURE.ASSIGNMENT_TARGET", Map("target" -> target), args)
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
            "s", "p", "i", "arr", "sa", "m", "nn", "d", "session", "a", "b", "x", "t") {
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

  testSet("SET VAR does not support parts of maps and arrays yet") {
    checkUnsupportedTarget("SET VAR arr[0] = 5", "`arr`[0]")
    checkUnsupportedTarget("SET VAR sa[0].f = 5", "`sa`[0].`f`")
    checkUnsupportedTarget("SET VAR (m['a']) = (SELECT 5)", "`m`['a']")
    checkUnsupportedTarget("SET VAR m.a = 1", "`m`.`a`")
    checkUnsupportedTarget("SET VAR m.a = UNSET", "`m`.`a`")
    // Parameter markers are replaced before the statement is parsed.
    checkUnsupportedTarget("SET VAR arr[:i] = 5", "`arr`[0]", Map("i" -> 0))
    checkUnsupportedTarget("BEGIN SET m['a'] = UNSET; END", "`m`['a']")
    checkQuery("SELECT arr, m", Row(Seq(1, 2), Map("a" -> 1)))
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

        checkUnsupportedTarget(statement("t.arr[t.n] = 5"), "`t`.`arr`[t.n]")
        checkUnsupportedTarget(statement("sa[0].f = 5"), "`sa`[0].`f`")
        checkUnsupportedTarget(statement("m.a = 5"), "`m`.`a`")
        checkUnsupportedTarget(statement("m['a'] = UNSET"), "`m`['a']")
      }
      checkUnsupportedTarget(merge("t.arr[u.v] = u.v"), "`t`.`arr`[u.v]")
      checkTable(Row(1, "one", Row(10, 20)), null)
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
      sql("CREATE TABLE cat.t (id INT, s STRUCT<a: INT>) " +
        "TBLPROPERTIES ('accept-any-schema' = 'true')")
      // The table can have its own rules for a new column, but not for a part of one.
      checkCondition("UPDATE cat.t SET nosuch = 1", "UNRESOLVED_COLUMN.WITH_SUGGESTION")
      checkCondition("UPDATE cat.t SET user = 'x'", "UNRESOLVED_COLUMN.WITH_SUGGESTION")
      checkCondition("UPDATE cat.t SET nosuch[0] = 1", "UNRESOLVED_COLUMN.WITH_SUGGESTION")
      checkCondition("UPDATE cat.t SET nosuch = UNSET", "UNRESOLVED_COLUMN.WITH_SUGGESTION")
      checkDuplicate("UPDATE cat.t SET s.a = 1, s['a'] = 2", "`s`.`a`, `s`['a']")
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
