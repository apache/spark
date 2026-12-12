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

package org.apache.spark.sql.catalyst.parser

import java.util.Locale
import java.util.regex.Pattern

import scala.jdk.CollectionConverters._

import org.antlr.v4.runtime.{CharStreams, Lexer}
import org.antlr.v4.runtime.atn.LexerATNSimulator

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.analysis.{
  OptionalReferences,
  PosParameter,
  UnresolvedAttribute,
  UnresolvedFunction
}
import org.apache.spark.sql.catalyst.expressions.{
  Cast,
  Expression,
  InSubquery,
  LambdaFunction,
  SubqueryExpression,
  UnresolvedNamedLambdaVariable
}
import org.apache.spark.sql.catalyst.plans.PlanTest
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, SetVariable}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.IntegerType

/**
 * Tests the parsing of optional references: a `?` after the name of a column or variable
 * reference.
 */
class OptionalReferencesParserSuite extends PlanTest {

  private def withOptionalReferences(enabled: Boolean)(f: => Unit): Unit = {
    withSQLConf(SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> enabled.toString)(f)
  }

  /** Parses `sqlText` like the body of a SQL function, which can have optional references. */
  private def parseExpression(sqlText: String): Expression =
    CatalystSqlParser.parseExpressionWithOptionalReferences(sqlText)

  private def parsePlan(sqlText: String, optionalReferences: Boolean): LogicalPlan = {
    var plan: LogicalPlan = null
    withOptionalReferences(optionalReferences) {
      plan = CatalystSqlParser.parsePlan(sqlText)
    }
    plan
  }

  /** Returns the positional parameters of `plan` and of the plans of its subqueries. */
  private def positionalParameters(plan: LogicalPlan): Seq[PosParameter] = {
    plan
      .flatMap(_.expressions.flatMap(_.flatMap {
        case parameter: PosParameter => Seq(parameter)
        case subquery: SubqueryExpression => positionalParameters(subquery.plan)
        case _ => Nil
      }))
      .distinct
  }

  private def assertMultipartName(
      expression: Expression,
      expectedNameParts: Seq[String],
      expectedOptional: Boolean): Unit = expression match {
    case unresolvedAttribute: UnresolvedAttribute =>
      assert(unresolvedAttribute.nameParts == expectedNameParts)
      assert(OptionalReferences.isOptional(unresolvedAttribute) == expectedOptional)
    case unresolvedNamedLambdaVariable: UnresolvedNamedLambdaVariable =>
      assert(unresolvedNamedLambdaVariable.nameParts == expectedNameParts)
      assert(OptionalReferences.isOptional(unresolvedNamedLambdaVariable) == expectedOptional)
    case other =>
      fail(s"Expected an unresolved multipart name, but got $other")
  }

  /** Removes the whitespace before each `?` that follows a word in `sqlText`. */
  private def withoutWhitespaceBeforeMarkers(sqlText: String): String =
    sqlText.replaceAll("(?<=\\w) +\\?", "?")

  /** Returns the expected query context of the first occurrence of `fragment` in `sqlText`. */
  private def expectedContext(sqlText: String, fragment: String): ExpectedContext = {
    val start = sqlText.indexOf(fragment)
    assert(start >= 0, s"`$fragment` does not occur in `$sqlText`")
    ExpectedContext(fragment = fragment, start = start, stop = start + fragment.length - 1)
  }

  /**
   * Checks that `parse` fails with the syntax error that the parser raises for an unexpected
   * token, at the `?` at `position` of `sqlText`.
   */
  private def checkUnexpectedMarker(sqlText: String, position: Int)(parse: String => Any): Unit = {
    assert(sqlText.charAt(position) == '?')
    val exception = intercept[ParseException](parse(sqlText))
    // The hint depends on whether the parser can recover at the `?`.
    checkError(
      exception = exception,
      condition = "PARSE_SYNTAX_ERROR",
      sqlState = Some("42601"),
      parameters = Map("error" -> Pattern.quote("'?'"), "hint" -> "(: extra input '\\?')?"),
      matchPVals = true)
    // `checkError` does not check the position of a syntax error.
    assert(exception.start.line.contains(1))
    assert(exception.start.startPosition.contains(position))
  }

  /** Like [[checkUnexpectedMarker]], at the first `?` of `sqlText`. */
  private def checkUnexpectedFirstMarker(sqlText: String)(parse: String => Any): Unit =
    checkUnexpectedMarker(sqlText, sqlText.indexOf('?'))(parse)

  test("a ? after the last part of a name marks the name as optional") {
    withOptionalReferences(enabled = true) {
      assertMultipartName(parseExpression("x?"), Seq("x"), expectedOptional = true)
      assertMultipartName(parseExpression("x"), Seq("x"), expectedOptional = false)
      assertMultipartName(parseExpression("t.x?"), Seq("t", "x"), expectedOptional = true)
      assertMultipartName(parseExpression("a.b.c?"), Seq("a", "b", "c"), expectedOptional = true)
      assertMultipartName(parseExpression("`a.b`?"), Seq("a.b"), expectedOptional = true)
      assertMultipartName(parseExpression("(t.x?)"), Seq("t", "x"), expectedOptional = true)
    }
  }

  test("? is a syntax error after a name part that is not the last one") {
    withOptionalReferences(enabled = true) {
      Seq("t?.x", "t?.x?", "a.b?.c", "a?.b.c", "(t?).x", "((t?)).x", "t? /* comment */ . x")
        .foreach(checkUnexpectedFirstMarker(_)(parseExpression))
    }
  }

  test("? is a syntax error before an extraction from the reference") {
    withOptionalReferences(enabled = true) {
      Seq("x?[0]", "x?['k']", "t.x?[0]", "(x?)[0]", "x?:a", "x?:a.b", "(x?):a", "x?[0]:a")
        .foreach(checkUnexpectedFirstMarker(_)(parseExpression))
      checkUnexpectedMarker("SELECT x?[0] FROM t", position = 8)(CatalystSqlParser.parsePlan)
    }
  }

  test("a ? after whitespace or a comment is a positional parameter marker") {
    withOptionalReferences(enabled = true) {
      checkUnexpectedMarker("x ?", position = 2)(parseExpression)
      checkUnexpectedMarker("s /* comment */ ?.x", position = 16)(parseExpression)
      checkUnexpectedMarker("SELECT a, b ? FROM t", position = 12)(CatalystSqlParser.parsePlan)
      // Whitespace and comments elsewhere in a reference are insignificant.
      assertMultipartName(parseExpression("s . x?"), Seq("s", "x"), expectedOptional = true)
      assertMultipartName(
        parseExpression("s /* comment */ . x?"), Seq("s", "x"), expectedOptional = true)
    }
  }

  test("? is a syntax error after an IDENTIFIER clause") {
    withOptionalReferences(enabled = true) {
      // As without optional references: a `?` after a `)` is a positional parameter marker.
      Seq(
        "IDENTIFIER('t.c')?",
        "IDENTIFIER('t')?.c",
        "s.IDENTIFIER('x')?",
        "IDENTIFIER(name)?",
        "IDENTIFIER('t' || '.c')?",
        "s.IDENTIFIER('x' || 'y')?"
      ).foreach(checkUnexpectedFirstMarker(_)(parseExpression))
      checkUnexpectedFirstMarker("IDENTIFIER('abs')?(1)")(parseExpression)
    }
    withSQLConf(
      SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true",
      SQLConf.LEGACY_IDENTIFIER_CLAUSE_ONLY.key -> "true") {
      checkUnexpectedFirstMarker("IDENTIFIER('t.c')?")(parseExpression)
    }
  }

  test("? is a syntax error after a field of an expression that is not a name") {
    withOptionalReferences(enabled = true) {
      Seq("array(named_struct('a', 1))[0].a?", "named_struct('a', 1).a?", "f(x).y?")
        .foreach(checkUnexpectedFirstMarker(_)(parseExpression))
    }
  }

  test("a ? before :: is an optional reference that is cast") {
    withOptionalReferences(enabled = true) {
      Seq("x?::INT", "x? ::INT", "(x?)::INT", "CAST(x? AS INT)").foreach { sqlText =>
        parseExpression(sqlText) match {
          case cast: Cast =>
            assert(cast.dataType == IntegerType)
            assertMultipartName(cast.child, Seq("x"), expectedOptional = true)
          case other =>
            fail(s"Expected a Cast, but got $other")
        }
      }
      parseExpression("?::INT") match {
        case cast: Cast =>
          assert(cast.child.isInstanceOf[PosParameter])
        case other =>
          fail(s"Expected a Cast, but got $other")
      }
    }
  }

  test("a ? after a name in a lambda function marks the name as optional") {
    withOptionalReferences(enabled = true) {
      parseExpression("transform(a, x -> x + y?)") match {
        case unresolvedFunction: UnresolvedFunction =>
          unresolvedFunction.arguments(1) match {
            case lambdaFunction: LambdaFunction =>
              // The names of the body are lambda variables until the analysis resolves them, and
              // keep the marker.
              val names = lambdaFunction.function.collect {
                case variable: UnresolvedNamedLambdaVariable => variable
              }
              assert(names.map(_.nameParts) == Seq(Seq("x"), Seq("y")))
              assertMultipartName(names.head, Seq("x"), expectedOptional = false)
              assertMultipartName(names(1), Seq("y"), expectedOptional = true)
            case other =>
              fail(s"Expected a LambdaFunction, but got $other")
          }
        case other =>
          fail(s"Expected an UnresolvedFunction, but got $other")
      }
    }
  }

  test("? is a syntax error while optional references are disabled") {
    withOptionalReferences(enabled = false) {
      Seq(
        "x?" -> 1,
        "s.x?" -> 3,
        "s?.x" -> 1,
        "array(1)[0].x?" -> 13,
        "IDENTIFIER('x')?" -> 15,
        "IDENTIFIER(name)?" -> 16
      ).foreach {
        case (sqlText, position) =>
          checkUnexpectedMarker(sqlText, position)(parseExpression)
      }
      assertMultipartName(parseExpression("s.x"), Seq("s", "x"), expectedOptional = false)
    }
  }

  test("optional references are disabled by default") {
    assert(!SQLConf.get.optionalReferencesEnabled)
    checkUnexpectedMarker("x?", position = 1)(parseExpression)
  }

  test("only SQL statements and SQL function bodies have optional references") {
    withOptionalReferences(enabled = true) {
      // The expression text of an API, such as `Dataset.selectExpr`, is parsed on its own.
      checkUnexpectedMarker("x?", position = 1)(CatalystSqlParser.parseExpression)
      assertMultipartName(parseExpression("x?"), Seq("x"), expectedOptional = true)
      Seq[String => LogicalPlan](CatalystSqlParser.parsePlan, CatalystSqlParser.parseQuery)
        .foreach { parse =>
          val Seq(name) = parse("SELECT x? FROM t").expressions
          assertMultipartName(name, Seq("x"), expectedOptional = true)
        }
    }
  }

  test("a ? after STRUCT<> is marked as the statement is lexed") {
    // See the `STRUCT<>` statements of the test that a valid statement keeps its meaning.
    val plan = parsePlan("SELECT CAST(NULL AS STRUCT<>), x? >> 1, ?", optionalReferences = true)
    assert(plan.expressions.exists(_.exists {
      case a: UnresolvedAttribute => OptionalReferences.isOptional(a)
      case _ => false
    }))
    assert(positionalParameters(plan).size == 1)
  }

  test("? is a syntax error after anything other than a reference") {
    withOptionalReferences(enabled = true) {
      Seq(
        "abs(1)?" -> 6,
        "(x)?" -> 3,
        "1 ?" -> 2,
        "a[0]?" -> 4,
        "x??" -> 2,
        "x? ?" -> 3
      ).foreach {
        case (sqlText, position) =>
          checkUnexpectedMarker(sqlText, position)(parseExpression)
      }
      checkUnexpectedFirstMarker("t.*?")(parseExpression)
      // The name of a lambda parameter is not a reference, so the error is at the arrow.
      checkError(
        exception = intercept[ParseException](parseExpression("x? -> x")),
        condition = "PARSE_SYNTAX_ERROR",
        sqlState = "42601",
        parameters = Map("error" -> "'->'", "hint" -> ""))
    }
  }

  test("? is a syntax error after a column name that is a regular expression") {
    withSQLConf(
      SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true",
      SQLConf.SUPPORT_QUOTED_REGEX_COLUMN_NAME.key -> "true") {
      checkUnexpectedMarker("SELECT `(a)+`? FROM t", position = 13)(CatalystSqlParser.parsePlan)
      checkUnexpectedMarker("SELECT t.`(a)+`? FROM t", position = 15)(CatalystSqlParser.parsePlan)
      checkUnexpectedMarker("SELECT t?.`(a)+` FROM t", position = 8)(CatalystSqlParser.parsePlan)
      // Also when the qualifier is written in parentheses, which a regular expression allows.
      checkUnexpectedMarker("SELECT (t?).`(a)+` FROM t", position = 9)(CatalystSqlParser.parsePlan)
      checkUnexpectedMarker("SELECT ((t?)).`(a)+` FROM t", position = 10)(
        CatalystSqlParser.parsePlan)
      assert(CatalystSqlParser.parsePlan("SELECT (t).`(a)+` FROM t") ==
        CatalystSqlParser.parsePlan("SELECT t.`(a)+` FROM t"))
    }
  }

  test("a ? that is a positional parameter marker stays one") {
    withOptionalReferences(enabled = true) {
      Seq(
        "SELECT DISTINCT ? FROM t" -> 1,
        "SELECT ALL ? FROM t" -> 1,
        "SELECT NOT ? FROM t" -> 1,
        "SELECT CASE ? WHEN ? THEN ? ELSE ? END" -> 4,
        "SELECT trim(BOTH ? FROM s) FROM t" -> 1,
        "SELECT a FROM t WHERE b = ? AND c IN (?, ?) LIMIT ?" -> 4,
        "SELECT a? FROM t WHERE b? = ?" -> 1,
        "SELECT ?, a? FROM t" -> 1,
        "SELECT a FROM t WHERE b = ? AND c? IS NULL" -> 1,
        // A `?` directly after a keyword is a positional parameter marker where no reference to a
        // column with the name of the keyword can be.
        "SELECT a FROM t WHERE b=? AND c IN(?,?) LIMIT?" -> 4,
        "SELECT CASE? WHEN? THEN? ELSE? END" -> 4,
        "SELECT a? FROM t WHERE b BETWEEN? AND? OR c LIKE? LIMIT? OFFSET?" -> 5,
        // Where such a reference can be, the grammar prefers the keyword: `SELECT `distinct`?`
        // is an optional reference.
        "SELECT DISTINCT? FROM t" -> 1,
        "SELECT ALL? FROM t" -> 1,
        "SELECT NOT? FROM t" -> 1,
        "SELECT trim(BOTH? FROM s) FROM t" -> 1,
        "SELECT a?, count(DISTINCT?) FROM t" -> 1,
        // Where the grammar would prefer the reference, the keyword is in
        // `SqlBaseLexer.KEYWORDS_BEFORE_PARAMETER_MARKERS`, see the next test.
        "SELECT a? FROM t WHERE b IN (SELECT?) AND c IN (VALUES?, ?)" -> 3,
        "SELECT a?, first(DISTINCT?) FROM t WHERE NOT HAVING?" -> 2
      ).foreach {
        case (sqlText, expectedPositionalParameters) =>
          val plan = parsePlan(sqlText, optionalReferences = true)
          assert(positionalParameters(plan).length == expectedPositionalParameters, sqlText)
      }
    }
  }

  test("each keyword that keeps a ? after it a positional parameter marker") {
    // For each keyword of `SqlBaseLexer.KEYWORDS_BEFORE_PARAMETER_MARKERS`, a statement that is
    // valid without optional references, and whose `?` directly after the keyword would be an
    // optional reference to a column with the name of the keyword if the keyword were not in it.
    val statements = Map(
      "ALL" -> "SELECT last(ALL ?) FROM t",
      "AND" -> "SELECT NOT AND ? FROM t",
      "BETWEEN" -> "SELECT NOT BETWEEN ? AND ? FROM t",
      "DISTINCT" -> "SELECT first(DISTINCT ?) FROM t",
      "DIV" -> "SELECT NOT DIV ? FROM t",
      "ELSE" -> "SELECT CASE WHEN a THEN NOT ELSE ? END FROM t",
      "FROM" -> "SELECT EXTRACT(ALL FROM ?) FROM t",
      "HAVING" -> "SELECT count(*) FROM t WHERE NOT HAVING ?",
      "ILIKE" -> "SELECT NOT ILIKE ? FROM t",
      "LIKE" -> "SELECT NOT LIKE ? FROM t",
      "LIMIT" -> "SELECT a FROM t WHERE NOT LIMIT ?",
      "OFFSET" -> "SELECT a FROM t WHERE NOT OFFSET ?",
      "OR" -> "SELECT NOT OR ? FROM t",
      "QUALIFY" -> "SELECT a FROM t WHERE NOT QUALIFY ?",
      "RLIKE" -> "SELECT NOT RLIKE ? FROM t",
      "SELECT" -> "SELECT a FROM t WHERE a IN (SELECT ?)",
      "THEN" -> "SELECT CASE WHEN WHEN THEN THEN ? END FROM t",
      "USING" -> "EXECUTE IMMEDIATE NOT USING ?",
      "VALUES" -> "SELECT a FROM t WHERE a IN (VALUES ?, ?)",
      "WHEN" -> "SELECT CASE WHEN WHEN ? THEN ? END FROM t",
      "WHERE" -> "SELECT * FROM t JOIN u ON NOT WHERE ?")
    assert(
      SqlBaseLexer.KEYWORDS_BEFORE_PARAMETER_MARKERS.asScala
        .map(keyword => SqlBaseLexer.VOCABULARY.getSymbolicName(keyword)).toSet
        == statements.keySet)
    statements.values.toSeq.sorted
      .flatMap(sqlText => Seq(sqlText, withoutWhitespaceBeforeMarkers(sqlText)))
      .foreach { sqlText =>
        val plan = parsePlan(sqlText, optionalReferences = true)
        comparePlans(plan, parsePlan(sqlText, optionalReferences = false), checkAnalysis = false)
        assert(positionalParameters(plan).length == sqlText.count(_ == '?'), sqlText)
      }

    // A column with the name of such a keyword is quoted to be optional, and the last part of a
    // qualified name is not such a keyword.
    withOptionalReferences(enabled = true) {
      statements.keys.toSeq.sorted.map(_.toLowerCase(Locale.ROOT)).foreach { name =>
        assertMultipartName(parseExpression(s"`$name`?"), Seq(name), expectedOptional = true)
        assertMultipartName(
          parseExpression(s"t.$name?"), Seq("t", name), expectedOptional = true)
      }
    }
  }

  test("a statement that is valid without optional references keeps its meaning") {
    // Each `?` follows a keyword that is also a valid name of a column, so it could mark an
    // optional reference to that column.
    Seq(
      "SELECT a FROM t WHERE a IN (SELECT ?)",
      "SELECT a FROM t WHERE a NOT IN (SELECT ? + 1)",
      "SELECT a FROM t WHERE (a, b) IN (SELECT ?, ?)",
      "SELECT a FROM t WHERE a IN (VALUES ?, ?)",
      "SELECT a FROM t WHERE a = (SELECT ?, ?)",
      "SELECT first(DISTINCT ?), last(ALL ?), any_value(DISTINCT ?) FROM t",
      "SELECT trim(FROM ?) FROM t",
      "SELECT json_array(ALL ?, ?) FROM t",
      "SELECT NOT LIKE ? FROM t",
      "SELECT CASE WHEN WHEN ? THEN ? END FROM t",
      "SELECT count(DISTINCT ?) FROM t",
      "SELECT EXTRACT(ALL FROM ?) FROM t",
      "SELECT NOT LIKE ? AND NOT DIV ? FROM t",
      "SELECT a FROM t WHERE NOT LIMIT ?",
      "SELECT a FROM t WHERE NOT OFFSET ?",
      "SELECT ALL WHERE ?",
      "SELECT DISTINCT HAVING ?",
      "SELECT a FROM t GROUP BY a HAVING NOT QUALIFY ?",
      // The parser changes the state of the lexer at `STRUCT<>`, so that a later `>>` is a shift
      // operator, and the tokens after it must not be lexed before the parse gets to them.
      "SELECT CAST(null AS STRUCT<>), 2 >> 1",
      "SELECT CAST(null AS STRUCT<>), CAST(null AS STRUCT<>), 4 >> 2",
      "SELECT CAST(null AS STRUCT<>), 8 >>> 2",
      "SELECT CAST(null AS STRUCT<>), CAST(null AS MAP<STRING, ARRAY<INT>>), 2 >> 1",
      "SELECT CAST(null AS STRUCT<>), x >> ?",
      "SELECT ARRAY(1 <> 2)",
      "SELECT CAST(null AS MAP<STRING, ARRAY<INT>>)"
    ).flatMap(sqlText => Seq(sqlText, withoutWhitespaceBeforeMarkers(sqlText))).foreach {
      sqlText =>
        val plan = parsePlan(sqlText, optionalReferences = true)
        comparePlans(plan, parsePlan(sqlText, optionalReferences = false), checkAnalysis = false)
        assert(positionalParameters(plan).length == sqlText.count(_ == '?'), sqlText)
    }

    // Parameter markers in string literals are only supported when they are substituted.
    Seq(
      "SELECT INTERVAL ? DAY",
      "SELECT 'a' ? 'b'",
      "SELECT 'a'?'b'",
      "SELECT \"a\"?'b'",
      "SELECT trim(FROM ?) FROM t WHERE a IN (SELECT ?)",
      "SELECT CAST(null AS STRUCT<>) AS s, ? >> 1"
    ).flatMap(sqlText => Seq(sqlText, withoutWhitespaceBeforeMarkers(sqlText))).foreach {
      sqlText =>
        val parameters = List.fill(sqlText.count(_ == '?'))("'1'")
        def substitute(enabled: Boolean): String = {
          var substituted: String = null
          withOptionalReferences(enabled) {
            substituted = new SubstituteParamsParser()
              .substitute(sqlText, positionalParams = parameters)
              ._1
          }
          substituted
        }
        assert(substitute(enabled = true) == substitute(enabled = false), sqlText)
    }
  }

  test("a ? after SELECT or VALUES in an IN subquery is a positional parameter marker") {
    withOptionalReferences(enabled = true) {
      // The optional reference `b?` makes these statements invalid without optional references.
      Seq(
        "SELECT b? FROM t WHERE a IN (SELECT ?)" -> 1,
        "SELECT b? FROM t WHERE a NOT IN (SELECT ? + 1)" -> 1,
        "SELECT b? FROM t WHERE (a, b) IN (SELECT ?, ?)" -> 2,
        "SELECT b? FROM t WHERE a IN (VALUES ?, ?)" -> 2
      ).flatMap {
        case (sqlText, markers) =>
          Seq(sqlText, withoutWhitespaceBeforeMarkers(sqlText)).map(_ -> markers)
      }.foreach {
        case (sqlText, expectedPositionalParameters) =>
          val subqueries = CatalystSqlParser
            .parsePlan(sqlText)
            .flatMap(_.expressions.flatMap(_.collect { case in: InSubquery => in.query.plan }))
          assert(subqueries.length == 1, sqlText)
          assert(
            positionalParameters(subqueries.head).length == expectedPositionalParameters,
            sqlText
          )
      }
      // A quoted name is a reference.
      val plan = CatalystSqlParser.parsePlan("SELECT a FROM t WHERE a IN (`select`?)")
      assert(plan.flatMap(_.expressions.flatMap(_.collect { case in: InSubquery => in })).isEmpty)
    }
  }

  test("a ? directly after a quoted keyword or the keyword of a qualified name is optional") {
    withOptionalReferences(enabled = true) {
      val plan = parsePlan("SELECT count(`distinct`?), `limit`? FROM t", optionalReferences = true)
      assert(positionalParameters(plan).isEmpty)
      assertMultipartName(
        parseExpression("t . limit?"), Seq("t", "limit"), expectedOptional = true)
    }
  }

  test("optional references in a statement that a rule for free text accepts without them") {
    withOptionalReferences(enabled = true) {
      // Without optional references, `SET .*?` is the only rule that parses these statements.
      Seq(
        "SET VAR v = a?",
        "SET VARIABLE v = (SELECT max(a?) FROM t)",
        "SET VAR (v, w) = (SELECT a?, b FROM t)"
      ).foreach { sqlText =>
        assert(CatalystSqlParser.parsePlan(sqlText).isInstanceOf[SetVariable], sqlText)
      }

      // The parameter markers of such a statement are substituted.
      val substitutor = new SubstituteParamsParser()
      assert(
        substitutor.substitute("SET VAR v = coalesce(a?, ?)", positionalParams = List("1"))
          ._1 == "SET VAR v = coalesce(a?, 1)"
      )
      // As before, a `?` in free text is not a parameter marker.
      assert(
        substitutor.substitute("SET spark.a.b=c?d", positionalParams = List("1"))._1 ==
        "SET spark.a.b=c?d"
      )
    }
  }

  test("optional references in a query that is parsed without its end") {
    withSQLConf(
      SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true",
      SQLConf.LEGACY_PARSE_QUERY_WITHOUT_EOF.key -> "true") {
      // A `?` that makes a reference optional does not end a query that is parsed without its end.
      val sqlText = "SELECT a, b? FROM t WHERE c? IS NULL"
      val plan = CatalystSqlParser.parseQuery(sqlText)
      comparePlans(plan, CatalystSqlParser.parsePlan(sqlText), checkAnalysis = false)
      val optionalNames = plan.flatMap(_.expressions.flatMap(_.collect {
        case attribute: UnresolvedAttribute
            if OptionalReferences.isOptional(attribute) =>
          attribute.name
      }))
      assert(optionalNames.toSet == Set("b", "c"))
    }
  }

  test("statements with optional references are split like other statements") {
    withOptionalReferences(enabled = true) {
      val result =
        SqlStatementSplitter.split("BEGIN SELECT a? FROM t; SELECT 1; END; SELECT b?; SELECT ?")
      assert(
        result.completeStatements.map(_.statement) ==
        Seq("BEGIN SELECT a? FROM t; SELECT 1; END", "SELECT b?")
      )
      assert(result.partialStatement == "SELECT ?")
      // Without optional references, this is the start of an interval literal.
      assert(
        SqlStatementSplitter.split("SELECT interval?;").completeStatements.map(_.statement) ==
        Seq("SELECT interval?")
      )
    }
  }

  test("optional references are not supported in statements that modify table data") {
    withOptionalReferences(enabled = true) {
      Seq(
        ("UPDATE t SET a = b? WHERE c = 1", "UPDATE", "b?"),
        ("UPDATE t SET a = 1 WHERE t.c? = 1", "UPDATE", "t.c?"),
        ("DELETE FROM t WHERE c? = 1", "DELETE", "c?"),
        ("DELETE FROM t WHERE c IN (SELECT d? FROM s)", "DELETE", "d?"),
        (
          "MERGE INTO t USING s ON t.a = s.a WHEN MATCHED THEN UPDATE SET t.b = s.b?",
          "MERGE",
          "s.b?"
        ),
        (
          "MERGE INTO t USING (SELECT a? FROM s) s ON t.a = s.a WHEN MATCHED THEN DELETE",
          "MERGE",
          "a?"
        ),
        ("INSERT INTO t REPLACE WHERE c? = 1 SELECT * FROM s", "INSERT ... REPLACE", "c?"),
        ("INSERT INTO t AS t REPLACE ON t.c? = s.c SELECT * FROM s", "INSERT ... REPLACE", "t.c?"),
        // The common table expressions of the statement.
        ("WITH s AS (SELECT c? FROM u) DELETE FROM t WHERE c IN (SELECT c FROM s)", "DELETE", "c?"),
        ("WITH s AS (SELECT c? FROM u) UPDATE t SET a = (SELECT max(c) FROM s)", "UPDATE", "c?"),
        (
          "WITH s AS (SELECT a? FROM u) MERGE INTO t USING s ON t.a = s.a WHEN MATCHED THEN DELETE",
          "MERGE",
          "a?"
        )
      ).foreach {
        case (sqlText, statement, fragment) =>
          checkError(
            exception = intercept[ParseException](CatalystSqlParser.parsePlan(sqlText)),
            condition = "OPTIONAL_REFERENCE_NOT_SUPPORTED.IN_DML",
            sqlState = Some("0A000"),
            parameters = Map("context" -> statement),
            context = expectedContext(sqlText, fragment)
          )
      }
    }
  }

  test("optional references are not supported in expressions that define table objects") {
    withOptionalReferences(enabled = true) {
      Seq(
        ("CREATE TABLE t (a INT, b INT GENERATED ALWAYS AS (a? + 1))", "GENERATED ALWAYS AS"),
        ("CREATE TABLE t (a INT, b INT DEFAULT a?)", "DEFAULT"),
        ("ALTER TABLE t ALTER COLUMN b SET DEFAULT a?", "DEFAULT"),
        ("ALTER TABLE t ADD CONSTRAINT c CHECK (a? > 0)", "CHECK"),
        ("CREATE TABLE t (a INT, CONSTRAINT c CHECK (a? > 0))", "CHECK"),
        ("CREATE TABLE t (a INT CHECK (a? > 0))", "CHECK"),
        ("CREATE TABLE t (b INT) USING parquet OPTIONS (compression = a?)", "OPTIONS")
      ).foreach {
        case (sqlText, clause) =>
          checkError(
            exception = intercept[ParseException](CatalystSqlParser.parsePlan(sqlText)),
            condition = "OPTIONAL_REFERENCE_NOT_SUPPORTED.IN_DDL",
            sqlState = Some("0A000"),
            parameters = Map("context" -> clause),
            context = expectedContext(sqlText, "a?")
          )
      }
      // A qualified name.
      val sqlText = "CREATE TABLE t (a INT, CONSTRAINT c CHECK (t.a? > 0))"
      checkError(
        exception = intercept[ParseException](CatalystSqlParser.parsePlan(sqlText)),
        condition = "OPTIONAL_REFERENCE_NOT_SUPPORTED.IN_DDL",
        sqlState = Some("0A000"),
        parameters = Map("context" -> "CHECK"),
        context = expectedContext(sqlText, "t.a?")
      )
    }
  }

  test("optional references are allowed in the arguments of CALL") {
    // The arguments of a procedure are values, like the arguments of a function in a query.
    val plan = parsePlan("CALL cat.ns.p(a?, x => t.b?)", optionalReferences = true)
    val optionalReferences = plan.expressions.flatMap(_.collect {
      case reference: UnresolvedAttribute if OptionalReferences.isOptional(reference) => reference
    })
    assert(optionalReferences.map(_.nameParts) == Seq(Seq("a"), Seq("t", "b")), plan)
  }

  test("optional references are allowed in queries that read data") {
    withOptionalReferences(enabled = true) {
      Seq(
        "SELECT a?, t.b?, db.t.c?, system.session.v? FROM t",
        "INSERT INTO t SELECT a? FROM s",
        "INSERT INTO t VALUES (a?)",
        "INSERT INTO t REPLACE WHERE c = 1 SELECT a? FROM s",
        "WITH cte AS (SELECT a? FROM t) SELECT * FROM cte",
        "WITH cte AS (SELECT a? FROM s) INSERT INTO t SELECT * FROM cte",
        "SELECT * FROM VALUES (a?) AS v(c)",
        "CREATE TABLE t2 AS SELECT a? FROM t",
        "DECLARE OR REPLACE VARIABLE v INT DEFAULT a?"
      ).foreach { sqlText =>
        CatalystSqlParser.parsePlan(sqlText)
      }
    }
  }

  test("the lexer caches its start state and how it lexes a ? with optional references " +
      "on and off") {
    // ANTLR does not cache a lexer state or a transition that a predicate decides, so a predicate
    // that the start state reaches would make every token rebuild that state, and one after a `?`
    // would make every `?` take the uncached path.
    Seq(true, false).foreach { enabled =>
      val lexer = new SqlBaseLexer(CharStreams.fromString("SELECT a?, b FROM t WHERE c = ?"))
      lexer.optional_references_enabled = enabled
      val tokenTypes = lexer.getAllTokens.asScala.map(_.getType)
      assert(
        tokenTypes.count(_ == SqlBaseLexer.QUESTION_WITH_OPTIONAL_REFERENCES) ==
          (if (enabled) 1 else 0),
        s"enabled = $enabled")
      val startState = lexer.getInterpreter.getDFA(Lexer.DEFAULT_MODE).s0
      assert(startState != null, s"enabled = $enabled")
      assert(
        startState.edges != null &&
          startState.edges('?' - LexerATNSimulator.MIN_DFA_EDGE) != null,
        s"enabled = $enabled")
    }
  }

  test("a positional parameter marker of a DECLARE CURSOR query stays in the text") {
    withOptionalReferences(enabled = true) {
      // The marker of the cursor query is bound when the cursor is opened.
      val script = "BEGIN DECLARE c CURSOR FOR SELECT first(DISTINCT ?) FROM t; SELECT :x; END"
      val substitution = new SubstituteParamsParser().substitute(script, Map("x" -> "3"))
      assert(substitution._1 == script.replace(":x", "3"))
    }
  }

  test("a ? after a named parameter marker is a positional parameter marker") {
    Seq(true, false).foreach { enabled =>
      withOptionalReferences(enabled) {
        // As without optional references, the two markers are the parts of a string literal,
        // which then is not valid.
        val parseException = intercept[ParseException](parseExpression(":p?"))
        assert(parseException.getCondition == "UNEXPECTED_USE_OF_PARAMETER_MARKER")
        Seq("SELECT :x?", "SELECT :x ?", "UPDATE t SET a = :x? WHERE c = 1").foreach { sqlText =>
          val substitutionException = intercept[AnalysisException] {
            new SubstituteParamsParser().substitute(sqlText, Map("x" -> "1"))
          }
          assert(
            substitutionException.getCondition == "INVALID_QUERY_MIXED_QUERY_PARAMETERS",
            sqlText)
        }
      }
    }
  }
}
