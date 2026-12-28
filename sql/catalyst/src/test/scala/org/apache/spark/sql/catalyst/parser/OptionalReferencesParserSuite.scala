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

import scala.jdk.CollectionConverters._

import org.antlr.v4.runtime.{CharStreams, Lexer, Token}
import org.antlr.v4.runtime.atn.LexerATNSimulator

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.analysis.{
  ExpressionWithUnresolvedIdentifier,
  NamedParameter,
  OptionalReferences,
  PosParameter,
  UnresolvedAttribute,
  UnresolvedExtractValue,
  UnresolvedFunction
}
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Cast,
  Expression,
  InSubquery,
  LambdaFunction,
  Literal,
  SemiStructuredExtract,
  SubqueryExpression,
  UnresolvedNamedLambdaVariable
}
import org.apache.spark.sql.catalyst.plans.PlanTest
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, SetVariable}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.IntegerType

/**
 * Tests the parsing of optional references: a `?` after an identifier of a column, field, or
 * variable reference, or after a named parameter marker.
 */
class OptionalReferencesParserSuite extends PlanTest {

  private def withOptionalReferences(enabled: Boolean)(f: => Unit): Unit = {
    withSQLConf(SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> enabled.toString)(f)
  }

  private def parseExpression(sqlText: String): Expression =
    CatalystSqlParser.parseExpression(sqlText)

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

  /** Returns the expression that an `ExpressionWithUnresolvedIdentifier` builds for `nameParts`. */
  private def buildIdentifierExpression(
      expression: Expression,
      nameParts: Seq[String]): Expression = expression match {
    case expressionWithUnresolvedIdentifier: ExpressionWithUnresolvedIdentifier =>
      expressionWithUnresolvedIdentifier
        .exprBuilder(nameParts, expressionWithUnresolvedIdentifier.otherExprs)
    case other =>
      other
  }

  private def assertMultipartName(
      expression: Expression,
      expectedNameParts: Seq[String],
      expectedOptionalNamePartIndices: Set[Int]): Unit = expression match {
    case unresolvedAttribute: UnresolvedAttribute =>
      assert(unresolvedAttribute.nameParts == expectedNameParts)
      assert(
        OptionalReferences.optionalNamePartIndices(unresolvedAttribute) ==
        expectedOptionalNamePartIndices
      )
    case unresolvedNamedLambdaVariable: UnresolvedNamedLambdaVariable =>
      assert(unresolvedNamedLambdaVariable.nameParts == expectedNameParts)
      assert(
        OptionalReferences.optionalNamePartIndices(unresolvedNamedLambdaVariable) ==
        expectedOptionalNamePartIndices
      )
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
    assert(exception.getCondition == "PARSE_SYNTAX_ERROR")
    assert(exception.getMessageParameters.get("error") == "'?'")
    assert(exception.getQueryContext.isEmpty)
    assert(exception.start.line.contains(1))
    assert(exception.start.startPosition.contains(position))
    assert(exception.getMessage.contains(sqlText))
  }

  test("a ? after an identifier marks that name part as optional") {
    withOptionalReferences(enabled = true) {
      assertMultipartName(parseExpression("x?"), Seq("x"), Set(0))
      assertMultipartName(parseExpression("x"), Seq("x"), Set.empty)
      assertMultipartName(parseExpression("s?.x"), Seq("s", "x"), Set(0))
      assertMultipartName(parseExpression("s.x?"), Seq("s", "x"), Set(1))
      assertMultipartName(parseExpression("s?.x?"), Seq("s", "x"), Set(0, 1))
      assertMultipartName(parseExpression("a.b?.c"), Seq("a", "b", "c"), Set(1))
      assertMultipartName(parseExpression("a?.b?.c?"), Seq("a", "b", "c"), Set(0, 1, 2))
      assertMultipartName(parseExpression("`a.b`?"), Seq("a.b"), Set(0))
    }
  }

  test("a ? after whitespace or a comment is a positional parameter marker") {
    withOptionalReferences(enabled = true) {
      checkUnexpectedMarker("x ?", position = 2)(parseExpression)
      checkUnexpectedMarker("s /* comment */ ?.x", position = 16)(parseExpression)
      checkUnexpectedMarker("SELECT a, b ? FROM t", position = 12)(CatalystSqlParser.parsePlan)
      // Whitespace and comments elsewhere in a reference are insignificant.
      assertMultipartName(parseExpression("s . x?"), Seq("s", "x"), Set(1))
      assertMultipartName(parseExpression("s? /* comment */ . x"), Seq("s", "x"), Set(0))
    }
  }

  test("a ? after an IDENTIFIER clause marks its last name part as optional") {
    withOptionalReferences(enabled = true) {
      // A string literal is resolved by the parser.
      assertMultipartName(parseExpression("IDENTIFIER('t.c')?"), Seq("t", "c"), Set(1))
      assertMultipartName(parseExpression("IDENTIFIER('t')?.c"), Seq("t", "c"), Set(0))
      assertMultipartName(parseExpression("s.IDENTIFIER('x')?"), Seq("s", "x"), Set(1))
      // Any other expression is resolved by the analyzer.
      Seq("IDENTIFIER(name)?", "IDENTIFIER('t' || '.c')?").foreach { sqlText =>
        val identifierClause = parseExpression(sqlText)
        assert(identifierClause.isInstanceOf[ExpressionWithUnresolvedIdentifier])
        assert(OptionalReferences.hasOptionalMarker(identifierClause))
        assertMultipartName(
          buildIdentifierExpression(identifierClause, Seq("t", "c")),
          Seq("t", "c"),
          Set(1)
        )
      }
      val identifierClause = parseExpression("IDENTIFIER(name)")
      assert(!OptionalReferences.hasOptionalMarker(identifierClause))
      assertMultipartName(
        buildIdentifierExpression(identifierClause, Seq("c")),
        Seq("c"),
        Set.empty
      )
    }
  }

  test("a ? after an IDENTIFIER clause with the legacy IDENTIFIER clause") {
    withSQLConf(
      SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true",
      SQLConf.LEGACY_IDENTIFIER_CLAUSE_ONLY.key -> "true") {
      assertMultipartName(
        buildIdentifierExpression(parseExpression("IDENTIFIER('t.c')?"), Seq("t", "c")),
        Seq("t", "c"),
        Set(1)
      )
    }
  }

  test("? is a syntax error after an IDENTIFIER clause that is not a column name") {
    withOptionalReferences(enabled = true) {
      // Like without the `?`, a field name can only be a string literal.
      checkUnexpectedMarker("s.IDENTIFIER('x' || 'y')?", position = 24)(parseExpression)
      // A function name is not a reference.
      intercept[ParseException](parseExpression("IDENTIFIER('abs')?(1)"))
    }
  }

  test("a ? after a field of another expression marks the extraction as optional") {
    withOptionalReferences(enabled = true) {
      parseExpression("array(named_struct('a', 1))[0].b?") match {
        case unresolvedExtractValue: UnresolvedExtractValue =>
          assert(unresolvedExtractValue.extraction == Literal("b"))
          assert(OptionalReferences.isOptional(unresolvedExtractValue))
        case other =>
          fail(s"Expected an UnresolvedExtractValue, but got $other")
      }
      parseExpression("array(named_struct('a', 1))[0].b") match {
        case unresolvedExtractValue: UnresolvedExtractValue =>
          assert(!OptionalReferences.isOptional(unresolvedExtractValue))
        case other =>
          fail(s"Expected an UnresolvedExtractValue, but got $other")
      }
    }
  }

  test("a ? before :: is an optional reference that is cast") {
    withOptionalReferences(enabled = true) {
      Seq("x?::INT", "x? ::INT", "(x?)::INT", "CAST(x? AS INT)").foreach { sqlText =>
        parseExpression(sqlText) match {
          case cast: Cast =>
            assert(cast.dataType == IntegerType)
            assertMultipartName(cast.child, Seq("x"), Set(0))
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

  test("a ? before a semi-structured extraction path is an optional reference") {
    withOptionalReferences(enabled = true) {
      parseExpression("v?:a") match {
        case Alias(semiStructuredExtract: SemiStructuredExtract, "a") =>
          assertMultipartName(semiStructuredExtract.child, Seq("v"), Set(0))
        case other =>
          fail(s"Expected an aliased SemiStructuredExtract, but got $other")
      }
    }
  }

  test("lambda variables keep their optional name parts") {
    withOptionalReferences(enabled = true) {
      parseExpression("transform(a, x -> x.f?)") match {
        case unresolvedFunction: UnresolvedFunction =>
          unresolvedFunction.arguments(1) match {
            case lambdaFunction: LambdaFunction =>
              assertMultipartName(lambdaFunction.function, Seq("x", "f"), Set(1))
            case other =>
              fail(s"Expected a LambdaFunction, but got $other")
          }
        case other =>
          fail(s"Expected an UnresolvedFunction, but got $other")
      }
    }
  }

  test("optional named parameter markers") {
    withOptionalReferences(enabled = true) {
      Seq(":p?" -> true, ":p" -> false).foreach {
        case (sqlText, optional) =>
          parseExpression(sqlText) match {
            case namedParameter: NamedParameter =>
              assert(namedParameter.name == "p")
              assert(OptionalReferences.isOptional(namedParameter) == optional)
            case other =>
              fail(s"Expected a NamedParameter, but got $other")
          }
      }
      assert(parseExpression("?").isInstanceOf[PosParameter])
      // A `?` after whitespace is a positional parameter marker, as without optional references.
      val exception = intercept[ParseException](parseExpression(":p ?"))
      assert(exception.getCondition == "UNEXPECTED_USE_OF_PARAMETER_MARKER")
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
      assertMultipartName(parseExpression("s.x"), Seq("s", "x"), Set.empty)
    }
  }

  test("optional references are disabled by default") {
    assert(!SQLConf.get.optionalReferencesEnabled)
    checkUnexpectedMarker("x?", position = 1)(parseExpression)
  }

  test("a ? after STRUCT<> is marked as the statement is lexed") {
    // See the `STRUCT<>` statements of the test that a valid statement keeps its meaning.
    val plan = parsePlan("SELECT CAST(NULL AS STRUCT<>), x? >> 1, ?", optionalReferences = true)
    assert(plan.expressions.exists(_.exists {
      case a: UnresolvedAttribute => OptionalReferences.optionalNamePartIndices(a) == Set(0)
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
      Seq("t.*?", "x? -> x").foreach { sqlText =>
        intercept[ParseException](parseExpression(sqlText))
      }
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

    // A column with the name of such a keyword is quoted to be optional, and the name of a field
    // or of a named parameter marker is not such a keyword.
    withOptionalReferences(enabled = true) {
      statements.keys.toSeq.sorted.map(_.toLowerCase(Locale.ROOT)).foreach { name =>
        assertMultipartName(parseExpression(s"`$name`?"), Seq(name), Set(0))
        assertMultipartName(parseExpression(s"s.$name?"), Seq("s", name), Set(1))
        parseExpression(s":$name?") match {
          case namedParameter: NamedParameter =>
            assert(namedParameter.name == name)
            assert(OptionalReferences.isOptional(namedParameter))
          case other =>
            fail(s"Expected a NamedParameter, but got $other")
        }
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
              .sqlText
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

  test("a ? directly after a quoted keyword or a keyword that names a field is optional") {
    withOptionalReferences(enabled = true) {
      val plan = parsePlan("SELECT count(`distinct`?), `limit`? FROM t", optionalReferences = true)
      assert(positionalParameters(plan).isEmpty)
      assertMultipartName(parseExpression("s . limit?"), Seq("s", "limit"), Set(1))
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
      def substitute(sqlText: String, namedParameters: Map[String, String]): String =
        substitutor.substitute(sqlText, namedParameters).sqlText
      assert(substitute("SET VAR v = :p?", Map("p" -> "1")) == "SET VAR v = 1")
      // An unbound optional marker stays, so that the analysis resolves it to NULL.
      assert(substitute("SET VAR v = :p?", Map("q" -> "1")) == "SET VAR v = :p?")
      assert(
        substitutor.substitute("SET VAR v = coalesce(a?, ?)", positionalParams = List("1"))
          .sqlText == "SET VAR v = coalesce(a?, 1)"
      )
      // As before, a `?` in free text is not a parameter marker.
      assert(
        substitutor.substitute("SET spark.a.b=c?d", positionalParams = List("1")).sqlText ==
        "SET spark.a.b=c?d"
      )
    }
  }

  test("optional references in a query that is parsed without its end") {
    withSQLConf(
      SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true",
      SQLConf.LEGACY_PARSE_QUERY_WITHOUT_EOF.key -> "true") {
      // The rule for a query stops before a `?` that is not a parameter marker.
      val sqlText = "SELECT a, b? FROM t WHERE c? IS NULL"
      val plan = CatalystSqlParser.parseQuery(sqlText)
      comparePlans(plan, CatalystSqlParser.parsePlan(sqlText), checkAnalysis = false)
      val optionalNames = plan.flatMap(_.expressions.flatMap(_.collect {
        case attribute: UnresolvedAttribute
            if OptionalReferences.optionalNamePartIndices(attribute).nonEmpty =>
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

  test("optional named parameter markers are not supported in statements that modify data") {
    withOptionalReferences(enabled = true) {
      val sqlText = "UPDATE t SET a = :v? WHERE c = 1"
      Seq[() => Any](
        // Without parameter values, the marker is parsed as a named parameter.
        () => CatalystSqlParser.parsePlan(sqlText),
        // With parameter values, the marker is substituted before the statement is parsed.
        () => new SubstituteParamsParser().substitute(sqlText, Map("v" -> "1"))
      ).foreach { parse =>
        checkError(
          exception = intercept[ParseException](parse()),
          condition = "OPTIONAL_REFERENCE_NOT_SUPPORTED.IN_DML",
          sqlState = Some("0A000"),
          parameters = Map("context" -> "UPDATE"),
          context = expectedContext(sqlText, ":v?")
        )
      }
    }
  }

  test("optional named parameter markers are not supported in partition specifications") {
    withOptionalReferences(enabled = true) {
      Seq(
        "TRUNCATE TABLE t PARTITION (p = :v?)",
        "ALTER TABLE t DROP PARTITION (p = :v?)",
        "INSERT INTO t PARTITION (p = :v?) SELECT a FROM s"
      ).foreach { sqlText =>
        Seq[() => Any](
          () => CatalystSqlParser.parsePlan(sqlText),
          () => new SubstituteParamsParser().substitute(sqlText, Map("v" -> "1"))
        ).foreach { parse =>
          checkError(
            exception = intercept[ParseException](parse()),
            condition = "OPTIONAL_REFERENCE_NOT_SUPPORTED.IN_PARTITION_SPEC",
            sqlState = Some("0A000"),
            parameters = Map("context" -> "PARTITION"),
            context = expectedContext(sqlText, ":v?")
          )
        }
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
      // An optional field of an expression and an optional IDENTIFIER clause.
      Seq(
        ("CREATE TABLE t (a ARRAY<STRUCT<b: INT>>, CONSTRAINT c CHECK (a[0].b? > 0))", "CHECK",
          "a[0].b?"),
        ("CREATE TABLE t (a INT, b INT GENERATED ALWAYS AS (IDENTIFIER('a' || '')? + 1))",
          "GENERATED ALWAYS AS", "IDENTIFIER('a' || '')?")
      ).foreach {
        case (sqlText, clause, fragment) =>
          checkError(
            exception = intercept[ParseException](CatalystSqlParser.parsePlan(sqlText)),
            condition = "OPTIONAL_REFERENCE_NOT_SUPPORTED.IN_DDL",
            sqlState = Some("0A000"),
            parameters = Map("context" -> clause),
            context = expectedContext(sqlText, fragment)
          )
      }
    }
  }

  test("optional references are allowed in the arguments of CALL") {
    // The arguments of a procedure are values, like the arguments of a function in a query.
    val plan = parsePlan("CALL cat.ns.p(a?, x => :b?)", optionalReferences = true)
    val optionalReferences = plan.expressions.flatMap(_.collect {
      case reference if OptionalReferences.hasOptionalMarker(reference) => reference
    })
    assert(optionalReferences.length == 2, plan)
    assert(optionalReferences.head.isInstanceOf[UnresolvedAttribute], plan)
    assert(optionalReferences(1).isInstanceOf[NamedParameter], plan)
  }

  test("optional references are allowed in queries that read data") {
    withOptionalReferences(enabled = true) {
      Seq(
        "SELECT a?, t.b?, s?.c FROM t",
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

  test("a positional parameter marker of a DECLARE CURSOR query stays in the text") {
    withOptionalReferences(enabled = true) {
      // The marker of the cursor query is bound when the cursor is opened.
      val script = "BEGIN DECLARE c CURSOR FOR SELECT first(DISTINCT ?) FROM t; SELECT :x; END"
      val substitution = new SubstituteParamsParser().substitute(script, Map("x" -> "3"))
      assert(substitution.sqlText == script.replace(":x", "3"))
    }
  }

  test("unbound optional named parameter markers stay in the text") {
    withOptionalReferences(enabled = true) {
      val substitutor = new SubstituteParamsParser()
      def substitute(sqlText: String, namedParameters: Map[String, String]): String =
        substitutor.substitute(sqlText, namedParameters).sqlText

      // An unbound optional marker stays, so that the analysis resolves it to the NULL of a missing
      // reference, as it does without parameter values.
      assert(substitute("SELECT :x?, :y?", Map("x" -> "1")) == "SELECT 1, :y?")
      // A `?` after whitespace is a positional parameter marker, which a named one cannot be
      // mixed with.
      val mixed = intercept[AnalysisException](substitute("SELECT :x ?", Map("x" -> "1")))
      assert(mixed.getCondition == "INVALID_QUERY_MIXED_QUERY_PARAMETERS")
      val unbound = "SELECT :x? WHERE :x? IS NULL"
      assert(substitute(unbound, Map("y" -> "1")) == unbound)
      assert(substitute("SELECT :x?::INT", Map("x" -> "'5'")) == "SELECT '5'::INT")
      // A keyword or an identifier right after the `?` stays separate from the value.
      assert(substitute("SELECT :x?AND true", Map("x" -> "false")) == "SELECT false AND true")
      assert(substitute("SELECT :x?AS c, :y?_c", Map("x" -> "1")) == "SELECT 1 AS c, :y?_c")

      val sqlText = "SELECT :y?, :y"
      checkError(
        exception = intercept[AnalysisException](substitute(sqlText, Map.empty)),
        condition = "UNBOUND_SQL_PARAMETER",
        parameters = Map("name" -> "y"),
        context = ExpectedContext(fragment = ":y", start = 12, stop = 13)
      )
    }
    // The name of a parameter can be a double-quoted identifier.
    withSQLConf(
      SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true",
      SQLConf.ANSI_ENABLED.key -> "true",
      SQLConf.DOUBLE_QUOTED_IDENTIFIERS.key -> "true") {
      val substituted = new SubstituteParamsParser().substitute("SELECT :\"x\"?", Map("x" -> "1"))
      assert(substituted.sqlText == "SELECT 1")
    }
  }

  test(
    "a ? after a named parameter marker is a positional parameter marker while optional " +
    "references are disabled"
  ) {
    withOptionalReferences(enabled = false) {
      // As before, the two markers are the parts of a string literal, which then is not valid.
      val parseException = intercept[ParseException](parseExpression(":p?"))
      assert(parseException.getCondition == "UNEXPECTED_USE_OF_PARAMETER_MARKER")
      val substitutionException = intercept[AnalysisException] {
        new SubstituteParamsParser().substitute("SELECT :x?", Map("x" -> "1"))
      }
      assert(substitutionException.getCondition == "INVALID_QUERY_MIXED_QUERY_PARAMETERS")
    }
  }

  test("SPARK-63057: the lexer caches the start states and their edges on first characters") {
    // ANTLR does not cache the start state of a lexer mode, or an edge into a lexer DFA state, when
    // a semantic predicate can be reached from that state without consuming another character, and
    // then every token that goes through it recomputes it, which makes lexing much slower. So a
    // rule of any mode must not reach a semantic predicate before its second character, and the
    // lexer sets the type of a QUESTION_WITH_OPTIONAL_REFERENCES token in an action of QUESTION
    // instead of with a semantic predicate after the `?`. This test checks it for every ASCII
    // character, the characters that ANTLR caches edges on, in each mode, so it covers every first
    // character of every rule that ANTLR caches an edge on. It is here because
    // QUESTION_WITH_OPTIONAL_REFERENCES once broke it. It reads the DFA fields of the ANTLR
    // runtime.
    assert(
      SqlBaseLexer.modeNames.toSeq == Seq("DEFAULT_MODE", "DOLLAR_QUOTED_STRING_MODE"),
      "A new lexer mode: add an input that enters it to the lexer input below and to the inputs " +
      "of each character")
    // Each token of `lexer` with the mode of the lexer before it, the mode that it is lexed in.
    def tokensWithModes(lexer: SqlBaseLexer): Seq[(Int, Token)] =
      Iterator.continually((lexer._mode, lexer.nextToken()))
        .takeWhile(_._2.getType != Token.EOF).toSeq
    val lexer = new SqlBaseLexer(new UpperCaseCharStream(CharStreams.fromString(
      "SELECT a?, $$x$$ FROM t WHERE b = ? AND c =? AND f(d?) AND e?b AND g? = h AND (?)")))
    withOptionalReferences(enabled = true) {
      AbstractParser.configureLexer(lexer, SQLConf.get)
    }
    val tokens = tokensWithModes(lexer)
    assert(tokens.map(_._1).toSet == SqlBaseLexer.modeNames.indices.toSet)
    // The first `?` caches the edge on `?` unless an earlier SqlBaseLexer did (the DFAs are
    // static), so the last `?`s go through the cached edge, and check that such a `?` is still
    // an optional reference. The characters after the `?`s differ, and both types are followed by
    // a space and by another character: the action of QUESTION runs when `_input` is already past
    // the `?`, so the type must not depend on them.
    val questionTypes = Set(SqlBaseLexer.QUESTION, SqlBaseLexer.QUESTION_WITH_OPTIONAL_REFERENCES)
    assert(tokens.map(_._2.getType).filter(questionTypes.contains) == Seq(
      SqlBaseLexer.QUESTION_WITH_OPTIONAL_REFERENCES,
      SqlBaseLexer.QUESTION,
      SqlBaseLexer.QUESTION,
      SqlBaseLexer.QUESTION_WITH_OPTIONAL_REFERENCES,
      SqlBaseLexer.QUESTION_WITH_OPTIONAL_REFERENCES,
      SqlBaseLexer.QUESTION_WITH_OPTIONAL_REFERENCES,
      SqlBaseLexer.QUESTION))
    val dfas = lexer.getInterpreter.decisionToDFA
    SqlBaseLexer.modeNames.indices.foreach { mode =>
      assert(dfas(mode).s0 != null,
        s"The start state of ${SqlBaseLexer.modeNames(mode)} is not cached: can a rule of the " +
        "mode reach a semantic predicate before it consumes a character?")
    }
    // Every ASCII character at the start of a token of each mode, as the lexer sees it (upper
    // cased): the input, the index of the token and the mode that it is lexed in.
    def inputsOf(c: Char): Seq[(String, Int, Int)] = Seq(
      (s"$c", 0, Lexer.DEFAULT_MODE),
      (s"$$$$$c$$$$", 2, SqlBaseLexer.DOLLAR_QUOTED_STRING_MODE))
    assert(inputsOf(' ').map(_._3).toSet == SqlBaseLexer.modeNames.indices.toSet)
    (LexerATNSimulator.MIN_DFA_EDGE to LexerATNSimulator.MAX_DFA_EDGE).foreach { code =>
      val name = s"character $code (${Character.getName(code)})"
      inputsOf(code.toChar).foreach { case (text, index, mode) =>
        val input = new UpperCaseCharStream(CharStreams.fromString(text))
        val charLexer = new SqlBaseLexer(input)
        charLexer.removeErrorListeners()
        val lexedMode = tokensWithModes(charLexer).collectFirst {
          case (lexedMode, token) if token.getStartIndex == index => lexedMode
        }
        val modeName = SqlBaseLexer.modeNames(mode)
        assert(lexedMode.contains(mode), s"The token at $index of the input of the $name is " +
          s"lexed in ${lexedMode.map(SqlBaseLexer.modeNames(_))}, not in $modeName")
        input.seek(index)
        val seen = input.LA(1)
        val seenName = if (seen == code) "" else s", seen as character $seen,"
        val edges = dfas(mode).s0.edges
        assert(edges != null, s"No edge of the start state of $modeName is cached")
        assert(edges(seen - LexerATNSimulator.MIN_DFA_EDGE) != null,
          s"The edge of the start state of $modeName on the $name$seenName is not cached: can " +
          "a rule that can start with it reach a semantic predicate right after it?")
      }
    }
  }
}
