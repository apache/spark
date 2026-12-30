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

import org.antlr.v4.runtime.CommonToken

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.sql.catalyst.trees.{CurrentOrigin, Origin, SQLQueryContext}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.IntegerType
import org.apache.spark.util.Utils

/**
 * Test suite for the new parameter substitution architecture.
 * Tests the unified parameter handling components.
 */
class ParameterSubstitutionSuite extends SparkFunSuite with SQLConfHelper {

  test("ParameterHandler - basic named parameter substitution") {
    val context = NamedParameterContext(Map("param1" -> Literal(42)))
    val ParameterSubstitution(result, _, _) =
      ParameterHandler.substituteParameters("SELECT :param1", context)
    assert(result === "SELECT 42")
  }

  test("ParameterHandler - adjacent named parameter substitution") {
    val context = NamedParameterContext(Map(
      "first" -> Literal("first"),
      "second" -> Literal("second"),
      "third" -> Literal("third")))
    val cases = Seq(
      "SELECT :first:second" -> "SELECT 'first' 'second'",
      "SELECT :first :second" -> "SELECT 'first' 'second'",
      "SELECT :first\n:second" -> "SELECT 'first'\n'second'",
      "SELECT :first/**/:second" -> "SELECT 'first'/**/'second'",
      "SELECT :first:second:third" -> "SELECT 'first' 'second' 'third'")

    cases.foreach { case (sql, expected) =>
      val ParameterSubstitution(result, _, mapper) =
        ParameterHandler.substituteParameters(sql, context)
      assert(result === expected)
      assert(mapper.mapToOriginal(result.indexOf("'second'")) === sql.indexOf(":second"))
    }
  }

  test("ParameterHandler - adjacent marker must be bound after a string parameter") {
    val sql = "SELECT :first:second"
    checkError(
      exception = intercept[AnalysisException] {
        ParameterHandler.substituteParameters(
          sql, NamedParameterContext(Map("first" -> Literal("first"))))
      },
      condition = "UNBOUND_SQL_PARAMETER",
      parameters = Map("name" -> "second"),
      context = ExpectedContext(fragment = ":second", start = 13, stop = 19))
  }

  test("ParameterHandler - extraction paths are not parameter markers") {
    val context = NamedParameterContext(Map(
      "json" -> Literal("{\"a\":{\"b\":1}}"),
      "array" -> Literal("[1]"),
      "value" -> Literal("{\"field\":1}")))
    val ParameterSubstitution(result, _, _) = ParameterHandler.substituteParameters(
      "SELECT :json:a.b, :array:[0], parse_json(:value):field, v:field FROM t", context)
    assert(result ===
      "SELECT '{\"a\":{\"b\":1}}':a.b, '[1]':[0], " +
        "parse_json('{\"field\":1}'):field, v:field FROM t")

    val ParameterSubstitution(variantResult, _, _) = new SubstituteParamsParser().substitute(
      "SELECT :variant:a", Map("variant" -> "PARSE_JSON('{\"a\":1}')"))
    assert(variantResult === "SELECT PARSE_JSON('{\"a\":1}'):a")
  }

  test("ParameterHandler - basic positional parameter substitution") {
    val context = PositionalParameterContext(Seq(Literal(42)))
    val ParameterSubstitution(result, _, _) =
      ParameterHandler.substituteParameters("SELECT ?", context)
    assert(result === "SELECT 42")
  }

  test("ParameterHandler - equal typed NULLs can have different deferred positions") {
    val value = Literal.create(null, IntegerType)
    val params = HybridParameterContext(Seq(value, value), Seq("a", "b"))
    val context = AnalyzeParameterContext(params, Set(1))
    assert(ParameterHandler.substituteParameters("SELECT ?, ?", context).sqlText ===
      s"SELECT ${value.sql}, ?")
    assert(ParameterHandler.substituteParameters("SELECT :b, :a, :b", context).sqlText ===
      s"SELECT :b, ${value.sql}, :b")
  }

  test("ParameterHandler - auto rule detection") {
    val context = NamedParameterContext(Map("param1" -> Literal(42)))

    // Regular statement
    val ParameterSubstitution(result1, _, _) =
      ParameterHandler.substituteParameters("SELECT :param1", context)
    assert(result1 === "SELECT 42")

    // SQL scripting block
    val ParameterSubstitution(result2, _, _) =
      ParameterHandler.substituteParameters("BEGIN SELECT :param1; END", context)
    assert(result2.contains("SELECT 42"))
  }

  test("ParameterHandler - mixed parameter detection during substitution") {

    // Test that named parameters work
    val ParameterSubstitution(result1, _, _) =
      ParameterHandler.substituteParameters("SELECT :param1",
      NamedParameterContext(Map("param1" -> Literal("value"))))
    assert(result1.contains("'value'"))

    // Test that positional parameters work
    val ParameterSubstitution(result2, _, _) = ParameterHandler.substituteParameters("SELECT ?",
      PositionalParameterContext(List(Literal(42))))
    assert(result2.contains("42"))

    // Test that no parameters works
    val ParameterSubstitution(result3, _, _) = ParameterHandler.substituteParameters("SELECT 1",
      NamedParameterContext(Map.empty))
    assert(result3 == "SELECT 1")
  }

  test("ParameterHandler - named parameters direct") {

    val ParameterSubstitution(result, _, _) =
      ParameterHandler.substituteNamedParameters("SELECT :param1",
      Map("param1" -> Literal(42)))
    assert(result === "SELECT 42")
  }

  test("ParameterHandler - positional parameters direct") {

    val ParameterSubstitution(result, _, _) =
      ParameterHandler.substitutePositionalParameters("SELECT ?", Seq(Literal(42)))
    assert(result === "SELECT 42")
  }

  test("ParameterHandler - empty parameters") {

    val ParameterSubstitution(result1, _, _) =
      ParameterHandler.substituteNamedParameters("SELECT 1", Map.empty)
    assert(result1 === "SELECT 1")

    val ParameterSubstitution(result2, _, _) =
      ParameterHandler.substitutePositionalParameters("SELECT 1", Seq.empty)
    assert(result2 === "SELECT 1")
  }

  test("Integration - complex parameter substitution") {
    import org.apache.spark.sql.types._

    val arrayData = Array(1, 2, 3)
    val mapData = Map("status" -> "active")

    val context = NamedParameterContext(Map(
      "id" -> Literal(42),
      "name" -> Literal("John"),
      "ids" -> Literal.create(arrayData, ArrayType(IntegerType)),
      "metadata" -> Literal.create(mapData, MapType(StringType, StringType))
    ))

    val sql = "SELECT :id, :name WHERE id IN (SELECT explode(:ids)) AND meta = :metadata"
    val ParameterSubstitution(result, _, _) = ParameterHandler.substituteParameters(sql, context)

    assert(result.contains("42"))
    assert(result.contains("'John'"))
    assert(result.contains("ARRAY(1, 2, 3)"))
    assert(result.contains("MAP("))
    assert(result.contains("'status', 'active'"))
  }

  test("Error handling - mixed parameters validation") {

    // Mixed parameters should be detected during substitution itself
    intercept[Exception] {
      ParameterHandler.substituteParameters("SELECT :named, ?",
        NamedParameterContext(Map("named" -> Literal("value"))))
    }
  }

  test("ParameterHandler - named parameter with emoji in SQL") {
    val emoji = new String(Character.toChars(0x1F4AA)) // supplementary char (2 UTF-16 code units)
    val context = NamedParameterContext(Map("team" -> Literal("abc")))
    val sql = s"SELECT '${emoji}' AS a FROM T WHERE :team IS NULL"
    val ParameterSubstitution(result, _, mapper) =
      ParameterHandler.substituteParameters(sql, context)
    assert(result === s"SELECT '${emoji}' AS a FROM T WHERE 'abc' IS NULL")
    val whereStart = result.codePointCount(0, result.indexOf("WHERE"))
    val whereStop = result.codePointCount(0, result.length) - 1
    assert(mapper.originalFragment(whereStart, whereStop) === "WHERE :team IS NULL")
  }

  test("ParameterHandler - positional parameter with emoji in SQL") {
    val emoji = new String(Character.toChars(0x1F4AA))
    val context = PositionalParameterContext(Seq(Literal("abc")))
    val sql = s"SELECT '${emoji}' AS a FROM T WHERE ? IS NULL"
    val ParameterSubstitution(result, _, _) = ParameterHandler.substituteParameters(sql, context)
    assert(result === s"SELECT '${emoji}' AS a FROM T WHERE 'abc' IS NULL")
  }

  test("ParameterHandler - multiple params with emoji in SQL and replacement values") {
    val flexed = new String(Character.toChars(0x1F4AA))
    val tada = new String(Character.toChars(0x1F389))
    val context = NamedParameterContext(Map(
      "p1" -> Literal(tada),
      "p2" -> Literal(42)
    ))
    val sql = s"SELECT '${flexed}', :p1, '${flexed}', :p2"
    val ParameterSubstitution(result, _, _) = ParameterHandler.substituteParameters(sql, context)
    assert(result === s"SELECT '${flexed}', '${tada}', '${flexed}', 42")
  }

  test("ParameterHandler - positional params with multiple emojis") {
    val flexed = new String(Character.toChars(0x1F4AA))
    val tada = new String(Character.toChars(0x1F389))
    val context = PositionalParameterContext(Seq(Literal(tada), Literal(99)))
    val sql = s"SELECT '${flexed}', ?, '${flexed}${flexed}', ?"
    val ParameterSubstitution(result, _, _) = ParameterHandler.substituteParameters(sql, context)
    assert(result === s"SELECT '${flexed}', '${tada}', '${flexed}${flexed}', 99")
  }

  test("whole-text origin stopIndex after substitution is a code-point offset") {
    val emoji = new String(Character.toChars(0x1F600))
    val original = s"SELECT '$emoji' AS a, :p AS b"
    val ParameterSubstitution(substituted, _, mapper) = ParameterHandler.substituteParameters(
      original, NamedParameterContext(Map("p" -> Literal(1))))
    val origin = Origin(
      sqlText = Some(substituted),
      startIndex = Some(0),
      stopIndex = Some(substituted.codePointCount(0, substituted.length) - 1),
      positionMapper = Some(mapper))
    val ctx = origin.context.asInstanceOf[SQLQueryContext]
    assert(ctx.isValid)
    assert(ctx.fragment === original)
    assert(ctx.startIndex === 0)
    assert(ctx.stopIndex === original.codePointCount(0, original.length) - 1)
  }

  test("origin range inside a shorter or longer replacement maps to the parameter marker") {
    Seq("longParameter" -> "x", "p" -> "a much longer value").foreach { case (name, value) =>
      val marker = s":$name"
      val original = s"SELECT $marker"
      val ParameterSubstitution(substituted, _, mapper) =
        ParameterHandler.substituteParameters(
          original,
          NamedParameterContext(Map(name -> Literal(value))))
      val replacementStart = "SELECT ".length
      val origin = Origin(
        sqlText = Some(substituted),
        startIndex = Some(replacementStart),
        stopIndex = Some(substituted.length - 1),
        positionMapper = Some(mapper))
      val context = origin.context.asInstanceOf[SQLQueryContext]
      assert(context.fragment === marker)
      assert(context.startIndex === original.indexOf(marker))
      assert(context.stopIndex === original.length - 1)
    }
  }

  test("PositionMapper maps line and column in Unicode and multiline SQL") {
    val emoji = new String(Character.toChars(0x1F600))
    val marker = ":longParameter"
    val replacement = "'first\nsecond'"
    val original = s"SELECT '$emoji'\nFROM $marker, missing"
    val substituted = s"SELECT '$emoji'\nFROM $replacement, missing"
    val markerStart = original.codePointCount(0, original.indexOf(marker))
    val mapper = PositionMapper(
      original,
      substituted,
      List(
        Substitution(ParameterLocation(markerStart, markerStart + marker.length), replacement)))
    val missingCharIndex = substituted.indexOf("missing")
    val missingStart = substituted.codePointCount(0, missingCharIndex)
    val substitutedLineStart = substituted.lastIndexOf('\n', missingCharIndex - 1) + 1
    val substitutedLine = substituted.substring(0, substitutedLineStart).count(_ == '\n') + 1
    val substitutedPosition = substituted.codePointCount(substitutedLineStart, missingCharIndex)
    val linePrefix = original.substring(original.indexOf("FROM"), original.indexOf("missing"))
    val expectedPosition = linePrefix.codePointCount(0, linePrefix.length)
    assert(mapper.mapToOriginalLineAndPosition(missingStart) === (2, expectedPosition))
    assert(
      mapper.mapLineAndPositionToOriginal(substitutedLine, substitutedPosition) ===
        (2, expectedPosition))
  }

  test("ParseErrorListener maps positions through the parameter mapper") {
    val original = "SELECT 'prefix':longParameter, missing"
    Seq[Any](1, "a much longer value").foreach { value =>
      val ParameterSubstitution(substituted, _, mapper) =
        ParameterHandler.substituteParameters(
          original,
          NamedParameterContext(Map("longParameter" -> Literal(value))))
      val substitutedStart = substituted.indexOf("missing")
      val token = new CommonToken(0)
      token.setStartIndex(substitutedStart)
      token.setStopIndex(substitutedStart + "missing".length - 1)
      token.setLine(1)
      token.setCharPositionInLine(substitutedStart)

      val exception = CurrentOrigin.withOrigin(Origin(positionMapper = Some(mapper))) {
        intercept[ParseException] {
          ParseErrorListener.syntaxError(
            null,
            token,
            1,
            substitutedStart,
            "test syntax error",
            null)
        }
      }
      assert(mapper.mapToOriginal(substitutedStart) === original.indexOf("missing"))
      assert(exception.line === Some(1))
      assert(exception.startPosition === Some(original.indexOf("missing")))
      val context = exception.getQueryContext.head.asInstanceOf[SQLQueryContext]
      assert(context.fragment === "missing")
    }
  }

  test("ParseErrorListener keeps the origin context when no value was substituted") {
    val sql = "SELECT 1 FRUM t"
    val origin = Origin(
      sqlText = Some(sql),
      startIndex = Some(0),
      stopIndex = Some(sql.length - 1),
      positionMapper = Some(PositionMapper.identity(sql)))
    val token = new CommonToken(0)
    token.setStartIndex(sql.indexOf("FRUM"))
    token.setStopIndex(sql.indexOf("FRUM") + "FRUM".length - 1)
    token.setLine(1)
    token.setCharPositionInLine(sql.indexOf("FRUM"))

    val exception = CurrentOrigin.withOrigin(origin) {
      intercept[ParseException] {
        ParseErrorListener.syntaxError(null, token, 1, sql.indexOf("FRUM"), "test error", null)
      }
    }
    val context = exception.getQueryContext.head.asInstanceOf[SQLQueryContext]
    assert(context.fragment === sql)
  }

  test("a nested parse maps its origin to the original SQL and drops the outer mapper") {
    val original = "SELECT :p, * FROM IDENTIFIER(:t)"
    val ParameterSubstitution(substituted, _, mapper) =
      ParameterHandler.substituteParameters(
        original,
        NamedParameterContext(Map(
          "p" -> Literal("a much longer value"),
          "t" -> Literal("a b"))))
    // The IDENTIFIER clause starts after a value that is longer than its marker, so its indexes
    // in the substituted text are not the indexes of the clause in the original SQL.
    assert(substituted.indexOf("IDENTIFIER") != original.indexOf("IDENTIFIER"))
    val origin = Origin(
      line = Some(1),
      startPosition = Some(original.indexOf("IDENTIFIER")),
      sqlText = Some(substituted),
      startIndex = Some(substituted.indexOf("IDENTIFIER")),
      stopIndex = Some(substituted.length - 1),
      positionMapper = Some(mapper))

    val exception = CurrentOrigin.withOrigin(origin) {
      intercept[ParseException] {
        CatalystSqlParser.parseMultipartIdentifier("a b")
      }
    }
    val context = exception.getQueryContext.head.asInstanceOf[SQLQueryContext]
    assert(context.sqlText === Some(original))
    assert(context.fragment === "IDENTIFIER(:t)")
  }

  test("parameter substitution parse errors are not mapped through another statement's mapper") {
    val callSql = "CALL cat.p(:a)"
    val callSubstituted = "CALL cat.p(12345)"
    val callMapper = PositionMapper(
      callSql,
      callSubstituted,
      List(Substitution(ParameterLocation(11, 13), "12345")))
    val callOrigin = Origin(
      line = Some(1),
      startPosition = Some(0),
      sqlText = Some(callSubstituted),
      startIndex = Some(0),
      stopIndex = Some(callSubstituted.length - 1),
      positionMapper = Some(callMapper))
    val inner = "SELECT :x FRM t"

    val exception = CurrentOrigin.withOrigin(callOrigin) {
      intercept[ParseException] {
        new SubstituteParamsParser().substitute(inner, Map("x" -> "1"))
      }
    }
    // The error is at `t` of the inner statement. It must not move through the CALL mapper.
    assert(exception.line === Some(1))
    assert(exception.startPosition === Some(inner.length - 1))
    // The context is the enclosing CALL statement as written, not the marker `:a`.
    val context = exception.getQueryContext.head.asInstanceOf[SQLQueryContext]
    assert(context.sqlText === Some(callSql))
    assert(context.fragment === callSql)
  }

  test("Origin.sqlTextSlice returns the SQL as written for a parameterized statement") {
    val marker = ":longParameter"
    val original = s"SELECT $marker, 1"
    val ParameterSubstitution(substituted, _, mapper) =
      ParameterHandler.substituteParameters(
        original,
        NamedParameterContext(Map("longParameter" -> Literal("a much longer value"))))
    val origin = Origin(
      sqlText = Some(substituted),
      startIndex = Some(0),
      stopIndex = Some(substituted.length - 1),
      positionMapper = Some(mapper))
    assert(origin.sqlTextSlice === Some(original))

    // A range that lies inside the replacement covers the whole marker.
    val insideStart = substituted.indexOf("longer")
    val inside = origin.copy(startIndex = Some(insideStart), stopIndex = Some(insideStart + 5))
    assert(inside.sqlTextSlice === Some(marker))

    // Without a mapper, the slice is the code-point range of the origin's own text.
    val plain = origin.copy(positionMapper = None)
    assert(plain.sqlTextSlice === Some(substituted))
  }

  test("PositionMapper keeps its lookup state out of the serialized form") {
    val original = "SELECT :a,\n  :b,\n  missing"
    val ParameterSubstitution(substituted, _, mapper) =
      ParameterHandler.substituteParameters(
        original,
        NamedParameterContext(Map("a" -> Literal("x\ny"), "b" -> Literal(12345678))))
    val beforeLookups = Utils.serialize(mapper)
    val missingStart = substituted.indexOf("missing")
    val missingStop = missingStart + "missing".length - 1
    val substitutedLine = substituted.substring(0, missingStart).count(_ == '\n') + 1
    val substitutedPosition = missingStart - (substituted.lastIndexOf('\n', missingStart) + 1)

    def lookups(m: PositionMapper): Seq[Any] = Seq(
      m.mapToOriginal(missingStart),
      m.mapStopToOriginal(missingStop),
      m.mapToOriginalLineAndPosition(missingStart),
      m.mapLineAndPositionToOriginal(substitutedLine, substitutedPosition),
      m.originalFragment(0, substituted.length - 1))
    val expected = lookups(mapper)
    assert(expected.last === original)
    assert(expected(2) === ((3, 2)))

    // The line index exists now, and must not travel with the mapper.
    val afterLookups = Utils.serialize(mapper)
    assert(afterLookups.length === beforeLookups.length)
    val copy = Utils.deserialize[PositionMapper](afterLookups)
    assert(lookups(copy) === expected)
  }

  test("parse error inside a replacement underlines the marker in the original SQL") {
    val original = "SELECT :a, CAST(1 AS DECIMAL(:second))"
    val marker = ":second"
    val ParameterSubstitution(substituted, _, mapper) =
      ParameterHandler.substituteParameters(
        original,
        NamedParameterContext(Map("a" -> Literal("abc\ndef"), "second" -> Literal("not_int"))))
    val withoutOuterContext = Origin(positionMapper = Some(mapper))
    val withOuterContext = withoutOuterContext.copy(
      sqlText = Some(substituted),
      startIndex = Some(0),
      stopIndex = Some(substituted.codePointCount(0, substituted.length) - 1))
    Seq(withoutOuterContext, withOuterContext).foreach { origin =>
      val exception = CurrentOrigin.withOrigin(origin) {
        intercept[ParseException] {
          CatalystSqlParser.parsePlan(substituted)
        }
      }
      assert(exception.line === Some(1))
      assert(exception.startPosition === Some(original.indexOf(marker)))
      val context = exception.getQueryContext.head.asInstanceOf[SQLQueryContext]
      assert(context.sqlText === Some(original))
      assert(context.fragment === marker)
      assert(exception.getMessage.contains(
        s"$original\n${" " * original.indexOf(marker)}${"^" * marker.length}\n"))
    }
  }

  test("PositionMapper maps past a supplementary replacement in code points") {
    val emoji = new String(Character.toChars(0x1F600))
    val original = "SELECT :p AS a, DATE 'bad'"
    val ParameterSubstitution(substituted, _, mapper) = ParameterHandler.substituteParameters(
      original, NamedParameterContext(Map("p" -> Literal(emoji))))
    val dateInSubstituted = substituted.codePointCount(0, substituted.indexOf("DATE"))
    assert(mapper.mapToOriginal(dateInSubstituted) === original.indexOf("DATE"))
  }

  test("PositionMapper accounts for quote-adjacent separator spaces") {
    val original = "SELECT 'prefix':hello, missing"
    val ParameterSubstitution(substituted, _, mapper) =
      ParameterHandler.substituteParameters(
        original,
        NamedParameterContext(Map("hello" -> Literal("value"))))
    assert(substituted === "SELECT 'prefix' 'value', missing")
    val missingStart = substituted.indexOf("missing")
    assert(mapper.mapToOriginal(missingStart) === original.indexOf("missing"))
    assert(mapper.originalFragment(0, substituted.length - 1) === original)
  }

  test("Large parameter set") {

    val largeParamMap = (1 to 100).map(i => s"param$i" -> Literal(i)).toMap
    val context = NamedParameterContext(largeParamMap)
    val paramRefs = (1 to 100).map(i => s":param$i").mkString(", ")
    val sql = s"SELECT $paramRefs"

    val ParameterSubstitution(result, _, _) = ParameterHandler.substituteParameters(sql, context)

    assert(result.contains("1, 2, 3"))
    assert(result.contains("98, 99, 100"))
  }

  test("SubstituteParamsParser - no parameter marker without a ':' or '?' token") {
    val substitutor = new SubstituteParamsParser()
    Seq(
      "SELECT TIMESTAMP'2024-01-01 10:20:30' AS ts",
      "SELECT * FROM t WHERE path = 's3://bucket/a?b=1' OR path = 'dbfs:/mnt/x'",
      "SELECT 1 -- what?: nothing\n",
      "SELECT 1 /* a:b ? c */ + 2",
      "SELECT a::INT, CAST(b AS STRING)::DATE FROM t",
      "SELECT `a:b`, `c?` FROM t",
      "SELECT * FROM parquet.`s3://bucket/a?b=1`",
      // Not valid: a parse would fail here, but the parse after the substitution reports it.
      "SELECT $$ :p ? $$",
      "SELECT ':' +").foreach { sql =>
      Seq(
        () => substitutor.substitute(sql),
        () => substitutor.substitute(sql, namedParams = Map("p" -> "1")),
        () => substitutor.substitute(sql, positionalParams = List("1"),
          expectationType = ParameterExpectation.Positional)).foreach { substitute =>
        assert(substitute() === ParameterSubstitution(sql, 0, PositionMapper.identity(sql)), sql)
      }
    }
    checkError(
      exception = intercept[ParseException](CatalystSqlParser.parsePlan("SELECT ':' +")),
      condition = "PARSE_SYNTAX_ERROR",
      parameters = Map("error" -> "end of input", "hint" -> ""))
  }

  test("SubstituteParamsParser - parses a statement with a ':' or '?' token") {
    val substitutor = new SubstituteParamsParser()
    Seq(
      ("SELECT :p, ':q' FROM t", Map("p" -> "1"), Nil) -> "SELECT 1, ':q' FROM t",
      ("SELECT ?, '?' FROM t", Map.empty[String, String], List("1")) -> "SELECT 1, '?' FROM t",
      ("SELECT /*+ REPARTITION(:n) */ v:a, :p FROM t", Map("n" -> "2", "p" -> "3"), Nil) ->
        "SELECT /*+ REPARTITION(2) */ v:a, 3 FROM t",
      ("SELECT v:a FROM t", Map.empty[String, String], Nil) -> "SELECT v:a FROM t"
    ).foreach { case ((sql, named, positional), expected) =>
      assert(substitutor.substitute(sql, named, positional).sqlText === expected, sql)
    }

    // The lexer splits `>>` while a complex type is open, and only the parser closes `STRUCT<>`,
    // so the pre-parse must lex lazily, as the parse does.
    Seq(
      "SELECT CAST(NULL AS STRUCT<>) AS s, :p >> 1" -> "SELECT CAST(NULL AS STRUCT<>) AS s, 8 >> 1",
      "SELECT CAST(NULL AS STRUCT<>) AS s, 8 >> 1, :p" ->
        "SELECT CAST(NULL AS STRUCT<>) AS s, 8 >> 1, 8",
      "SELECT CAST(NULL AS STRUCT<>) AS s, 8 >>> 1 FROM t WHERE c = :p" ->
        "SELECT CAST(NULL AS STRUCT<>) AS s, 8 >>> 1 FROM t WHERE c = 8"
    ).foreach { case (sql, expected) =>
      assert(substitutor.substitute(sql, Map("p" -> "8")).sqlText === expected, sql)
      CatalystSqlParser.parsePlan(expected)
    }

    // A statement with a marker is parsed and checked as before, also without values.
    Seq("SELECT :p +", "SELECT ? +").foreach { sql =>
      checkError(
        exception = intercept[ParseException](substitutor.substitute(sql)),
        condition = "PARSE_SYNTAX_ERROR",
        parameters = Map("error" -> "end of input", "hint" -> ""))
    }
    checkError(
      exception = intercept[AnalysisException] {
        substitutor.substitute("SELECT CAST(1 AS DECIMAL(:p, 2)), 'x:y'")
      },
      condition = "UNBOUND_SQL_PARAMETER",
      parameters = Map("name" -> "p"),
      context = ExpectedContext(":p", 25, 26))
    checkError(
      exception = intercept[AnalysisException] {
        substitutor.substitute("SELECT :a, ?", expectationType = ParameterExpectation.Unknown)
      },
      condition = "INVALID_QUERY_MIXED_QUERY_PARAMETERS",
      parameters = Map.empty)
    // An unclosed comment is reported by the substitution, as before.
    checkError(
      exception = intercept[ParseException](substitutor.substitute("SELECT 1 /* a:b")),
      condition = "UNCLOSED_BRACKETED_COMMENT",
      parameters = Map.empty)
  }

  test("SubstituteParamsParser - a statement whose first ':' or '?' token is early") {
    val substitutor = new SubstituteParamsParser()
    // The marker check stops at the first such token; the full path then handles the rest of the
    // statement as before, including later markers, VARIANT paths and literals.
    Seq(
      ("SELECT :p, v:a, 'x?y' FROM t WHERE c = :q", Map("p" -> "1", "q" -> "2")) ->
        "SELECT 1, v:a, 'x?y' FROM t WHERE c = 2",
      ("SELECT :p, CAST(NULL AS STRUCT<>) AS s, 8 >> 1", Map("p" -> "1")) ->
        "SELECT 1, CAST(NULL AS STRUCT<>) AS s, 8 >> 1"
    ).foreach { case ((sql, named), expected) =>
      assert(substitutor.substitute(sql, named).sqlText === expected, sql)
    }
    checkError(
      exception = intercept[AnalysisException] {
        substitutor.substitute("SELECT ?, 'a:b', :a",
          expectationType = ParameterExpectation.Unknown)
      },
      condition = "INVALID_QUERY_MIXED_QUERY_PARAMETERS",
      parameters = Map.empty)
    // An unclosed comment after an early marker is still reported.
    checkError(
      exception = intercept[ParseException](substitutor.substitute("SELECT :p /* a?b")),
      condition = "UNCLOSED_BRACKETED_COMMENT",
      parameters = Map.empty)
  }

  test("SubstituteParamsParser - a positional marker lexed as an optional reference marker") {
    // With optional references, the lexer creates a QUESTION_WITH_OPTIONAL_REFERENCES token for a
    // `?` directly after a keyword such as CASE, which the grammar reads as a positional marker.
    withSQLConf(SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true") {
      val substitution = new SubstituteParamsParser()
        .substitute("SELECT CASE? WHEN 1 THEN 2 END", positionalParams = List("1"))
      assert(substitution.consumedPositionalParams == 1)
    }
  }
}
