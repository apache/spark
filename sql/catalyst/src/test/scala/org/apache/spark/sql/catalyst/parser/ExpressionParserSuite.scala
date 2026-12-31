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

import java.sql.{Date, Timestamp}
import java.time.{Duration, LocalDateTime, LocalTime, Period, ZoneOffset}
import java.util.concurrent.TimeUnit

import scala.jdk.CollectionConverters._
import scala.language.implicitConversions

import org.antlr.v4.runtime.{CharStreams, Token}
import org.codehaus.janino.util.ClassFile
import org.codehaus.janino.util.ClassFile.CodeAttribute

import org.apache.spark.{SparkException, SparkThrowable}
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.analysis.{UnresolvedAttribute, _}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AnyValue, First, Last}
import org.apache.spark.sql.catalyst.expressions.codegen.CodeGenerator
import org.apache.spark.sql.catalyst.plans.logical.{OneRowRelation, Project}
import org.apache.spark.sql.catalyst.util.{DateTimeTestUtils, IntervalUtils}
import org.apache.spark.sql.catalyst.util.DateTimeConstants._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.SQLConf.TimestampTypes
import org.apache.spark.sql.types._
import org.apache.spark.sql.types.{DayTimeIntervalType => DT, YearMonthIntervalType => YM}
import org.apache.spark.unsafe.types.{CalendarInterval, UTF8String}
import org.apache.spark.util.Utils

/**
 * Test basic expression parsing.
 * If the type of an expression is supported it should be tested here.
 *
 * Please note that some of the expressions test don't have to be sound expressions, only their
 * structure needs to be valid. Unsound expressions should be caught by the Analyzer or
 * CheckAnalysis classes.
 */
class ExpressionParserSuite extends AnalysisTest {
  import org.apache.spark.sql.catalyst.dsl.expressions._
  import org.apache.spark.sql.catalyst.dsl.plans._

  implicit def stringToUTF8Str(str: String): UTF8String = UTF8String.fromString(str)

  val defaultParser = CatalystSqlParser

  def assertEqual(
      sqlCommand: String,
      e: Expression,
      parser: ParserInterface = defaultParser): Unit = {
    compareExpressions(parser.parseExpression(sqlCommand), e)
  }

  private def parseException(sqlText: String): SparkThrowable = {
    super.parseException(defaultParser.parseExpression)(sqlText)
  }

  def assertEval(
      sqlCommand: String,
      expect: Any,
      parser: ParserInterface = defaultParser): Unit = {
    assert(parser.parseExpression(sqlCommand).eval() === expect)
  }

  test("star expressions") {
    // Global Star
    assertEqual("*", UnresolvedStar(None))

    // Targeted Star
    assertEqual("a.b.*", UnresolvedStar(Option(Seq("a", "b"))))
  }

  // NamedExpression (Alias/Multialias)
  test("named expressions") {
    // No Alias
    val r0 = $"a"
    assertEqual("a", r0)

    // Single Alias.
    val r1 = $"a" as "b"
    assertEqual("a as b", r1)
    assertEqual("a b", r1)

    // Multi-Alias
    assertEqual("a as (b, c)", MultiAlias($"a", Seq("b", "c")))
    assertEqual("a() (b, c)", MultiAlias($"a".function(), Seq("b", "c")))

    // Numeric literals without a space between the literal qualifier and the alias, should not be
    // interpreted as such. An unresolved reference should be returned instead.
    // TODO add the JIRA-ticket number.
    assertEqual("1SL", $"1SL")

    // Aliased star is allowed.
    assertEqual("a.* b", UnresolvedStar(Option(Seq("a"))) as "b")
  }

  test("binary logical expressions") {
    // And
    assertEqual("a and b", $"a" && $"b")

    // Or
    assertEqual("a or b", $"a" || $"b")

    // Combination And/Or check precedence
    assertEqual("a and b or c and d", ($"a" && $"b") || ($"c" && $"d"))
    assertEqual("a or b or c and d", $"a" || $"b" || ($"c" && $"d"))

    // Multiple AND/OR get converted into a balanced tree
    assertEqual("a or b or c or d or e or f", (($"a" || $"b") || $"c") || (($"d" || $"e") || $"f"))
    assertEqual("a and b and c and d and e and f", (($"a" && $"b") && $"c")
      && (($"d" && $"e") && $"f"))
  }

  test("SPARK-62157: OBJECT constructor forms") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      assertEqual("object('a', 1)",
        UnresolvedFunction("object", Seq(Literal("a"), Literal(1)), isDistinct = false))
      assertEqual("object()", UnresolvedFunction("object", Nil, isDistinct = false))
      assertEqual("object(1 AS a, 2 AS b)",
        UnresolvedFunction(Seq("system", "builtin", "object"),
          Seq(Literal("a"), Literal(1), Literal("b"), Literal(2)), isDistinct = false))
      Seq("object(1 AS a, 2)", "object('a', 1 AS b)", "object(1 AS (a, b))",
        "object(* AS a)").foreach(parseException)
    }
  }

  test("SPARK-62157: the resolver, not the parser, handles a star in a call of object") {
    Seq("true", "false").foreach { enabled =>
      withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> enabled) {
        assertEqual("object(*)",
          UnresolvedFunction("object", Seq(UnresolvedStar(None)), isDistinct = false))
      }
    }
  }

  test("long binary logical expressions") {
    def testVeryBinaryExpression(op: String, clazz: Class[_]): Unit = {
      val sql = (1 to 1000).map(x => s"$x == $x").mkString(op)
      val e = defaultParser.parseExpression(sql)
      assert(e.collect { case _: EqualTo => true }.size === 1000)
      assert(e.collect { case x if clazz.isInstance(x) => true }.size === 999)
    }
    testVeryBinaryExpression(" AND ", classOf[And])
    testVeryBinaryExpression(" OR ", classOf[Or])
  }

  test("not expressions") {
    assertEqual("not a", !$"a")
    assertEqual("!a", !$"a")
    assertEqual("not true > true", Not(GreaterThan(true, true)))
  }

  test("exists expression") {
    assertEqual(
      "exists (select 1 from b where b.x = a.x)",
      Exists(table("b").where($"b.x" === $"a.x").select(1)))
  }

  test("comparison expressions") {
    assertEqual("a = b", $"a" === $"b")
    assertEqual("a == b", $"a" === $"b")
    assertEqual("a <=> b", $"a" <=> $"b")
    assertEqual("a <> b", $"a" =!= $"b")
    assertEqual("a != b", $"a" =!= $"b")
    assertEqual("a < b", $"a" < $"b")
    assertEqual("a <= b", $"a" <= $"b")
    assertEqual("a !> b", $"a" <= $"b")
    assertEqual("a > b", $"a" > $"b")
    assertEqual("a >= b", $"a" >= $"b")
    assertEqual("a !< b", $"a" >= $"b")
  }

  test("between expressions") {
    assertEqual("a between b and c",
      UnresolvedFunction("between", Seq($"a", $"b", $"c"), isDistinct = false))
    assertEqual("a not between b and c",
      !UnresolvedFunction("between", Seq($"a", $"b", $"c"), isDistinct = false))
  }

  test("in expressions") {
    assertEqual("a in (b, c, d)", $"a" in ($"b", $"c", $"d"))
    assertEqual("a not in (b, c, d)", !($"a" in ($"b", $"c", $"d")))
  }

  test("in sub-query") {
    assertEqual(
      "a in (select b from c)",
      InSubquery(Seq($"a"), ListQuery(table("c").select($"b"))))

    assertEqual(
      "(a, b, c) in (select d, e, f from g)",
      InSubquery(Seq($"a", $"b", $"c"), ListQuery(table("g").select($"d", $"e", $"f"))))

    assertEqual(
      "(a, b) in (select c from d)",
      InSubquery(Seq($"a", $"b"), ListQuery(table("d").select($"c"))))

    assertEqual(
      "(a) in (select b from c)",
      InSubquery(Seq($"a"), ListQuery(table("c").select($"b"))))
  }

  test("like expressions") {
    assertEqual("a like 'pattern%'", $"a" like "pattern%")
    assertEqual("a not like 'pattern%'", !($"a" like "pattern%"))
    assertEqual("a rlike 'pattern%'", $"a" rlike "pattern%")
    assertEqual("a not rlike 'pattern%'", !($"a" rlike "pattern%"))
    assertEqual("a regexp 'pattern%'", $"a" rlike "pattern%")
    assertEqual("a not regexp 'pattern%'", !($"a" rlike "pattern%"))
  }

  test("like escape expressions") {
    assertEqual("a like 'pattern%' escape '#'", $"a".like("pattern%", '#'))
    assertEqual("a like 'pattern%' escape '\"'", $"a".like("pattern%", '\"'))

    checkError(
      exception = parseException("a like 'pattern%' escape '##'"),
      condition = "INVALID_ESC",
      parameters = Map("invalidEscape" -> "'##'"),
      context = ExpectedContext(
        fragment = "like 'pattern%' escape '##'",
        start = 2,
        stop = 28))

    checkError(
      exception = parseException("a like 'pattern%' escape ''"),
      condition = "INVALID_ESC",
      parameters = Map("invalidEscape" -> "''"),
      context = ExpectedContext(
        fragment = "like 'pattern%' escape ''",
        start = 2,
        stop = 26))

    assertEqual("a not like 'pattern%' escape '#'", !($"a".like("pattern%", '#')))
    assertEqual("a not like 'pattern%' escape '\"'", !($"a".like("pattern%", '\"')))

    checkError(
      exception = parseException("a not like 'pattern%' escape '\"/'"),
      condition = "INVALID_ESC",
      parameters = Map("invalidEscape" -> "'\"/'"),
      context = ExpectedContext(
        fragment = "not like 'pattern%' escape '\"/'",
        start = 2,
        stop = 32))

    checkError(
      exception = parseException("a not like 'pattern%' escape ''"),
      condition = "INVALID_ESC",
      parameters = Map("invalidEscape" -> "''"),
      context = ExpectedContext(
        fragment = "not like 'pattern%' escape ''",
        start = 2,
        stop = 30))
  }

  test("like expressions with ESCAPED_STRING_LITERALS = true") {
    withSQLConf(SQLConf.ESCAPED_STRING_LITERALS.key -> "true") {
      val parser = new CatalystSqlParser()
      assertEqual("a rlike '^\\x20[\\x20-\\x23]+$'", $"a" rlike "^\\x20[\\x20-\\x23]+$", parser)
      assertEqual("a rlike 'pattern\\\\'", $"a" rlike "pattern\\\\", parser)
      assertEqual("a rlike 'pattern\\t\\n'", $"a" rlike "pattern\\t\\n", parser)
    }
  }

  test("(NOT) LIKE (ANY | SOME | ALL) expressions") {
    Seq("any", "some").foreach { quantifier =>
      assertEqual(s"a like $quantifier ('foo%', 'b%')", $"a" likeAny("foo%", "b%"))
      assertEqual(s"a not like $quantifier ('foo%', 'b%')", $"a" notLikeAny("foo%", "b%"))
      assertEqual(s"not (a like $quantifier ('foo%', 'b%'))", !($"a" likeAny("foo%", "b%")))
    }
    assertEqual("a like all ('foo%', 'b%')", $"a" likeAll("foo%", "b%"))
    assertEqual("a not like all ('foo%', 'b%')", $"a" notLikeAll("foo%", "b%"))
    assertEqual("not (a like all ('foo%', 'b%'))", !($"a" likeAll("foo%", "b%")))

    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      assertEqual(
        "a like any (cast('foo%' as char(4)), cast('b%' as varchar(2)))",
        $"a" likeAny("foo%", "b%"))
      assertEqual(
        "a like all (cast('foo%' as varchar(4)), cast('b%' as char(2)))",
        $"a" likeAll("foo%", "b%"))
    }

    Seq("any", "some", "all").foreach { quantifier =>
      checkError(
        exception = parseException(s"a like $quantifier()"),
        condition = "INVALID_SQL_SYNTAX.EMPTY_QUANTIFIED_PATTERN",
        parameters = Map.empty,
        context = ExpectedContext(
          fragment = s"like $quantifier()",
          start = 2,
          stop = 8 + quantifier.length))
    }
  }

  test("is null expressions") {
    assertEqual("a is null", $"a".isNull)
    assertEqual("a is not null", $"a".isNotNull)
    assertEqual("a = b is null", ($"a" === $"b").isNull)
    assertEqual("a = b is not null", ($"a" === $"b").isNotNull)
  }

  test("is distinct expressions") {
    assertEqual("a is distinct from b", !($"a" <=> $"b"))
    assertEqual("a is not distinct from b", $"a" <=> $"b")
  }

  test("binary arithmetic expressions") {
    // Simple operations
    assertEqual("a * b", $"a" * $"b")
    assertEqual("a / b", $"a" / $"b")
    assertEqual("a DIV b", $"a" div $"b")
    assertEqual("a % b", $"a" % $"b")
    assertEqual("a + b", $"a" + $"b")
    assertEqual("a - b", $"a" - $"b")
    assertEqual("a & b", $"a" & $"b")
    assertEqual("a ^ b", $"a" ^ $"b")
    assertEqual("a | b", $"a" | $"b")

    // Check precedences
    assertEqual(
      "a * t | b ^ c & d - e + f % g DIV h / i * k",
      $"a" * $"t" | ($"b" ^ ($"c" & ($"d" - $"e" + (($"f" % $"g" div $"h") / $"i" * $"k")))))
  }

  test("unary arithmetic expressions") {
    assertEqual("+a", +$"a")
    assertEqual("-a", -$"a")
    assertEqual("~a", ~$"a")
    assertEqual("-+~~a", -( +(~(~$"a"))))
  }

  test("JSON_VALUE expressions") {
    import org.apache.spark.sql.catalyst.expressions.JsonValueBehavior
    // Bare form (no clause) is an ordinary function call, routed through function resolution; the
    // registered `json_value` built-in reconstructs the JsonValue when nothing shadows it.
    assertEqual(
      "json_value(a, '$.b')",
      UnresolvedFunction("json_value", Seq($"a", Literal("$.b")), isDistinct = false))
    // RETURNING.
    assertEqual(
      "json_value(a, '$.b' RETURNING INT)",
      JsonValue($"a", "$.b", IntegerType, JsonValueBehavior.Null, JsonValueBehavior.Null,
        None, None))
    // ERROR ON EMPTY / ERROR ON ERROR.
    assertEqual(
      "json_value(a, '$.b' ERROR ON EMPTY ERROR ON ERROR)",
      JsonValue($"a", "$.b", StringType, JsonValueBehavior.Error, JsonValueBehavior.Error,
        None, None))
    // DEFAULT ON EMPTY / DEFAULT ON ERROR carry expressions.
    assertEqual(
      "json_value(a, '$.b' DEFAULT 'x' ON EMPTY DEFAULT 'y' ON ERROR)",
      JsonValue($"a", "$.b", StringType, JsonValueBehavior.Default, JsonValueBehavior.Default,
        Some(Literal("x")), Some(Literal("y"))))
  }

  test("JSON_EXISTS expressions") {
    import org.apache.spark.sql.catalyst.expressions.JsonExistsBehavior
    // Bare form (no clause) is an ordinary function call, routed through function resolution.
    assertEqual(
      "json_exists(a, '$.b')",
      UnresolvedFunction("json_exists", Seq($"a", Literal("$.b")), isDistinct = false))
    assertEqual(
      "json_exists(a, '$.b' TRUE ON ERROR)", JsonExists($"a", "$.b", JsonExistsBehavior.True))
    assertEqual(
      "json_exists(a, '$.b' FALSE ON ERROR)", JsonExists($"a", "$.b", JsonExistsBehavior.False))
    assertEqual(
      "json_exists(a, '$.b' UNKNOWN ON ERROR)",
      JsonExists($"a", "$.b", JsonExistsBehavior.Unknown))
    assertEqual(
      "json_exists(a, '$.b' ERROR ON ERROR)", JsonExists($"a", "$.b", JsonExistsBehavior.Error))
  }

  test("JSON_QUERY expressions") {
    import org.apache.spark.sql.catalyst.expressions.{JsonQueryBehavior, JsonQueryQuotes,
      JsonQueryWrapper}
    // Bare form (no clause) is an ordinary function call, routed through function resolution.
    assertEqual(
      "json_query(a, '$.b')",
      UnresolvedFunction("json_query", Seq($"a", Literal("$.b")), isDistinct = false))
    // WITH ARRAY WRAPPER defaults to UNCONDITIONAL; the ARRAY word is optional.
    assertEqual(
      "json_query(a, '$.b' WITH ARRAY WRAPPER)",
      JsonQuery($"a", "$.b", StringType, JsonQueryWrapper.Unconditional, JsonQueryQuotes.Keep,
        JsonQueryBehavior.Null, JsonQueryBehavior.Null))
    assertEqual(
      "json_query(a, '$.b' WITH CONDITIONAL WRAPPER)",
      JsonQuery($"a", "$.b", StringType, JsonQueryWrapper.Conditional, JsonQueryQuotes.Keep,
        JsonQueryBehavior.Null, JsonQueryBehavior.Null))
    // WITHOUT ARRAY WRAPPER with OMIT QUOTES.
    assertEqual(
      "json_query(a, '$.b' WITHOUT ARRAY WRAPPER OMIT QUOTES)",
      JsonQuery($"a", "$.b", StringType, JsonQueryWrapper.Without, JsonQueryQuotes.Omit,
        JsonQueryBehavior.Null, JsonQueryBehavior.Null))
    // EMPTY ARRAY ON EMPTY / EMPTY OBJECT ON ERROR, plus RETURNING STRING.
    assertEqual(
      "json_query(a, '$.b' RETURNING STRING EMPTY ARRAY ON EMPTY EMPTY OBJECT ON ERROR)",
      JsonQuery($"a", "$.b", StringType, JsonQueryWrapper.Without, JsonQueryQuotes.Keep,
        JsonQueryBehavior.EmptyArray, JsonQueryBehavior.EmptyObject))
    // The ARRAY word is optional in every wrapper spelling, and WITH alone means UNCONDITIONAL.
    Seq("WITH WRAPPER", "WITH UNCONDITIONAL WRAPPER").foreach { spelling =>
      assertEqual(
        s"json_query(a, '$$.b' $spelling)",
        JsonQuery($"a", "$.b", StringType, JsonQueryWrapper.Unconditional, JsonQueryQuotes.Keep,
          JsonQueryBehavior.Null, JsonQueryBehavior.Null))
    }
    assertEqual(
      "json_query(a, '$.b' WITHOUT WRAPPER)",
      JsonQuery($"a", "$.b", StringType, JsonQueryWrapper.Without, JsonQueryQuotes.Keep,
        JsonQueryBehavior.Null, JsonQueryBehavior.Null))
    // Explicit NULL ON EMPTY / NULL ON ERROR (same as the omitted default) and KEEP QUOTES.
    assertEqual(
      "json_query(a, '$.b' KEEP QUOTES NULL ON EMPTY NULL ON ERROR)",
      JsonQuery($"a", "$.b", StringType, JsonQueryWrapper.Without, JsonQueryQuotes.Keep,
        JsonQueryBehavior.Null, JsonQueryBehavior.Null))
  }

  test("cast expressions") {
    // Note that DataType parsing is tested elsewhere.
    assertEqual("cast(a as int)", $"a".cast(IntegerType))
    assertEqual("cast(a as timestamp)", $"a".cast(TimestampType))
    assertEqual("cast(a as array<int>)", $"a".cast(ArrayType(IntegerType)))
    assertEqual("cast(cast(a as int) as long)", $"a".cast(IntegerType).cast(LongType))
  }

  test("SPARK-62155: CAST to OBJECT and OBJECT in the lexer") {
    val y = SqlObjectType(Array(StructField("y", IntegerType)))
    val nested = SqlObjectType(Array(StructField("o", y)))
    def hasShiftRight(sql: String): Unit = {
      assert(defaultParser.parseExpression(sql).exists(_.isInstanceOf[ShiftRight]), sql)
    }
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      assertEqual("cast(a as object<y int>)", $"a".cast(y))
      assertEqual("a::object<y: int>", $"a".cast(y))
      assertEqual("try_cast(a as object<o object<y int>>)",
        Cast($"a", nested, evalMode = EvalMode.TRY))
      // Nested '>>' and '>>>' close OBJECT types, also with comments before '<'.
      assertEqual("cast(a as object /* c */ <o object -- c\n <y int>>)", $"a".cast(nested))
      assertEqual("cast(a as object<o array<object<y int>>>)",
        $"a".cast(SqlObjectType(Array(StructField("o", ArrayType(y))))))
      // OBJECT<>, EMPTY OBJECT and OBJECT as an identifier leave '>>' a shift operator, except for
      // an identifier compared with '<' when no '>' comparison follows it before the '>>'.
      hasShiftRight("cast(a as object<>) is null or 2 >> 1 = 1")
      hasShiftRight("cast(a as object<o object<>>) is null or 2 >> 1 = 1")
      assertEqual("object >> 1", ShiftRight($"object", Literal(1)))
      assertEqual("object > 1 or 2 >> 1 = 1",
        $"object" > 1 || ShiftRight(Literal(2), Literal(1)) === 1)
      assertEqual("object.object >> 1", ShiftRight($"object.object", Literal(1)))
      hasShiftRight("json_query(a, '$.b' EMPTY OBJECT ON EMPTY) is null or 2 >> 1 = 1")
      hasShiftRight("object <= 1 or 2 >> 1 = 1")
      hasShiftRight("object <=> 1 or 2 >> 1 = 1")
      hasShiftRight("object << 1 or 2 >> 1 = 1")
      hasShiftRight("object < 1 and x > 2 or 3 >> 1 = 1")
      // A '<' inside a comment after OBJECT, or one with other tokens between it and OBJECT, is
      // not the token after OBJECT.
      Seq(
        "select object /* a /* b */ < c */ , 2 >> 1 from t",
        "select object -- c \\\n<- arrow\n, 2 >> 1 from t",
        "select object -- c\r, 2\n< 3, 4 >> 1 from t").foreach { sql =>
        val plan = defaultParser.parsePlan(sql)
        assert(plan.expressions.exists(_.exists(_.isInstanceOf[ShiftRight])), sql)
      }
    }
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "false") {
      checkError(
        exception = intercept[SparkException](
          defaultParser.parseExpression("cast(a as object<y int>)")),
        condition = "FEATURE_NOT_ENABLED",
        parameters = Map(
          "featureName" -> "OBJECT type",
          "configKey" -> "spark.sql.objectType.enabled",
          "configValue" -> "true"))
      assertEqual("object >> 1", ShiftRight($"object", Literal(1)))
    }
  }

  test("SPARK-62172: CAST to OBJECT with ADD FIELDS") {
    val to = SqlObjectType(Array(StructField("a", IntegerType), StructField("b", IntegerType)))
    val modifier = Some(CastModifier.ADD_FIELDS)
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      assertEqual("cast(x as object<a int, b int> add fields)",
        Cast($"x", to, modifier = modifier))
      assertEqual("try_cast(x as object<a int, b int> add fields)",
        Cast($"x", to, evalMode = EvalMode.TRY, modifier = modifier))
      assertEqual("cast(x as object<a int, b int>)", Cast($"x", to))
      // The text of the expression has the modifier, too.
      Seq("CAST", "TRY_CAST").foreach { name =>
        val text = s"$name(x AS OBJECT<a: INT, b: INT> ADD FIELDS)"
        assert(defaultParser.parseExpression(text).sql == text)
      }
      // ADD and FIELDS are still names.
      assertEqual("cast(add as int) + fields", $"add".cast(IntegerType) + $"fields")

      Seq(
        "struct<a: int>" -> "\"STRUCT<a: INT>\"",
        "array<object<a int>>" -> "\"ARRAY<OBJECT<a: INT>>\"",
        "int" -> "\"INT\"",
        "varchar(3)" -> "\"VARCHAR(3)\"").foreach { case (target, targetType) =>
        Seq("cast", "try_cast").foreach { name =>
          val text = s"$name(x as $target add fields)"
          checkError(
            exception = parseException(text),
            condition = "INVALID_SQL_SYNTAX.CAST_MODIFIER_WITHOUT_OBJECT",
            parameters = Map("modifier" -> "ADD FIELDS", "targetType" -> targetType),
            context = ExpectedContext(text, 0, text.length - 1))
        }
      }
      Seq(
        "cast(x as object<a int> add)",
        "cast(x as object<a int> fields)",
        "cast(x as object<a int> add fields add fields)",
        "cast(x as object<a int add fields>)",
        // The attributes need a type.
        "cast(x as object<a, b> add fields)",
        "x :: object<a int> add fields").foreach { text =>
        assert(parseException(text).getCondition.startsWith("PARSE_SYNTAX_ERROR"), text)
      }
    }
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "false") {
      val e = intercept[SparkException](
        defaultParser.parseExpression("cast(x as object<a int> add fields)"))
      assert(e.getCondition == "FEATURE_NOT_ENABLED")
    }
  }

  test("SPARK-62173: CAST to OBJECT with RENAME FIELDS") {
    val to = SqlObjectType(Array(StructField("a", IntegerType), StructField("b", IntegerType)))
    val modifier = Some(CastModifier.RENAME_FIELDS)
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      assertEqual("cast(x as object<a int, b int> rename fields)",
        Cast($"x", to, modifier = modifier))
      assertEqual("try_cast(x as object<a int, b int> rename fields)",
        Cast($"x", to, evalMode = EvalMode.TRY, modifier = modifier))
      // The text of the expression has the modifier, too.
      Seq("CAST", "TRY_CAST").foreach { name =>
        val text = s"$name(x AS OBJECT<a: INT, b: INT> RENAME FIELDS)"
        assert(defaultParser.parseExpression(text).sql == text)
      }
      // RENAME is still a name.
      assertEqual("cast(rename as int) + fields", $"rename".cast(IntegerType) + $"fields")

      Seq(
        "struct<a: int>" -> "\"STRUCT<a: INT>\"",
        "array<object<a int>>" -> "\"ARRAY<OBJECT<a: INT>>\"",
        "int" -> "\"INT\"").foreach { case (target, targetType) =>
        Seq("cast", "try_cast").foreach { name =>
          val text = s"$name(x as $target rename fields)"
          checkError(
            exception = parseException(text),
            condition = "INVALID_SQL_SYNTAX.CAST_MODIFIER_WITHOUT_OBJECT",
            parameters = Map("modifier" -> "RENAME FIELDS", "targetType" -> targetType),
            context = ExpectedContext(text, 0, text.length - 1))
        }
      }
      // A cast has at most one modifier. The error is at the second one.
      Seq("add fields rename fields" -> "'rename'", "rename fields add fields" -> "'add'",
        "rename fields rename fields" -> "'rename'").foreach { case (modifiers, token) =>
        checkError(
          exception = parseException(s"cast(x as object<a int> $modifiers)"),
          condition = "PARSE_SYNTAX_ERROR",
          parameters = Map("error" -> token, "hint" -> ": missing ')'"))
      }
      Seq(
        "cast(x as object<a int> rename)",
        "cast(x as object<a int> add rename fields)",
        "cast(x as object<a int rename fields>)",
        // The attributes need a type.
        "cast(x as object<a, b> rename fields)",
        "x :: object<a int> rename fields").foreach { text =>
        assert(parseException(text).getCondition.startsWith("PARSE_SYNTAX_ERROR"), text)
      }
    }
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "false") {
      val e = intercept[SparkException](
        defaultParser.parseExpression("cast(x as object<a int> rename fields)"))
      assert(e.getCondition == "FEATURE_NOT_ENABLED")
    }
  }

  test("SPARK-62172: the JIT compiler accepts the method that parses primary expressions") {
    // This reads the class file, so an agent that changes the loaded class does not matter.
    val classFile = Utils.tryWithResource(
      classOf[SqlBaseParser].getResourceAsStream("SqlBaseParser.class"))(new ClassFile(_))
    // The method without an argument only calls the one with the precedence.
    val size = classFile.methodInfos.asScala.filter(_.getName == "primaryExpression")
      .flatMap(_.getAttributes.collect { case code: CodeAttribute => code.code.length }).max
    val limit = CodeGenerator.DEFAULT_JVM_HUGE_METHOD_LIMIT
    assert(size <= limit,
      s"The generated method SqlBaseParser.primaryExpression has $size bytes of bytecode. " +
        s"HotSpot never compiles a method with more than $limit bytes, so all parsing is slower. " +
        "Move alternatives of `primaryExpression` in SqlBaseParser.g4 to their own rule.")
  }

  test("SPARK-62155: a leading OBJECT lexes the same whenever the lexer is configured") {
    def tokenTypes(configureFirst: Boolean): Seq[Int] = {
      val lexer = new SqlBaseLexer(
        new UpperCaseCharStream(CharStreams.fromString("object < 1 or 2 >> 1 = 1")))
      if (configureFirst) AbstractParser.configureLexer(lexer, SQLConf.get)
      val first = lexer.nextToken().getType
      if (!configureFirst) AbstractParser.configureLexer(lexer, SQLConf.get)
      first +: Iterator.continually(lexer.nextToken().getType).takeWhile(_ != Token.EOF).toSeq
    }
    Seq("true", "false").foreach { enabled =>
      withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> enabled) {
        val types = tokenTypes(configureFirst = true)
        assert(types === tokenTypes(configureFirst = false))
        assert(types.contains(SqlBaseLexer.SHIFT_RIGHT) === (enabled == "false"))
      }
    }
  }

  test("SPARK-62155: preserve shift parsing with OBJECT types disabled") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "false") {
      assertEqual("object < 1 or 2 >> 1 = 1",
        $"object" < 1 || ShiftRight(Literal(2), Literal(1)) === 1)
    }
  }

  test("SPARK-57164: CAST / TRY_CAST to nanos timestamp types") {
    import org.apache.spark.sql.catalyst.util.TimestampNanosTestUtils.foreachNanosPrecision
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      foreachNanosPrecision { p =>
        Seq(
          s"TIMESTAMP_NTZ($p)" -> TimestampNTZNanosType(p),
          s"TIMESTAMP_LTZ($p)" -> TimestampLTZNanosType(p),
          s"TIMESTAMP($p) WITHOUT TIME ZONE" -> TimestampNTZNanosType(p),
          s"TIMESTAMP($p) WITH LOCAL TIME ZONE" -> TimestampLTZNanosType(p)).foreach {
          case (spelling, expected) =>
            assertEqual(s"cast(a as $spelling)", $"a".cast(expected))
            assertEqual(s"try_cast(a as $spelling)",
              Cast($"a", expected, evalMode = EvalMode.TRY))
        }
      }
    }
    // With the preview flag off, a nanos data type in a cast target is rejected.
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "false") {
      Seq("cast(a as TIMESTAMP_NTZ(9))", "try_cast(a as TIMESTAMP_LTZ(7))").foreach { sql =>
        checkError(
          exception = intercept[SparkException](defaultParser.parseExpression(sql)),
          condition = "FEATURE_NOT_ENABLED",
          parameters = Map(
            "featureName" -> "Nanosecond-precision timestamp types",
            "configKey" -> "spark.sql.timestampNanosTypes.enabled",
            "configValue" -> "true"))
      }
    }
  }

  test("function expressions") {
    assertEqual("foo()", $"foo".function())
    assertEqual("foo.bar()",
      UnresolvedFunction(FunctionIdentifier("bar", Some("foo")), Seq.empty, isDistinct = false))
    assertEqual("foo(*)", $"foo".function(star()))
    assertEqual("count(*)", $"count".function(1))
    assertEqual("foo(a, b)", $"foo".function($"a", $"b"))
    assertEqual("foo(all a, b)", $"foo".function($"a", $"b"))
    assertEqual("foo(distinct a, b)", $"foo".distinctFunction($"a", $"b"))
    assertEqual("grouping(distinct a, b)", $"grouping".distinctFunction($"a", $"b"))
    assertEqual("`select`(all a, b)", $"select".function($"a", $"b"))
    checkError(
      exception = parseException("foo(a x)"),
      condition = "PARSE_SYNTAX_ERROR",
      parameters = Map("error" -> "'x'", "hint" -> ": extra input 'x'"))
  }

  test("function expressions with named arguments") {
    assertEqual("encode(value => 'abc', charset => 'utf-8')",
      $"encode".function(NamedArgumentExpression("value", Literal("abc")),
      NamedArgumentExpression("charset", Literal("utf-8"))))
    assertEqual("encode('abc', charset => 'utf-8')",
      $"encode".function(Literal("abc"), NamedArgumentExpression("charset", Literal("utf-8"))))
    assertEqual("encode(charset => 'utf-8', 'abc')",
      $"encode".function(NamedArgumentExpression("charset", Literal("utf-8")), Literal("abc")))
    assertEqual("encode('abc', charset => 'utf' || '-8')",
      $"encode".function(Literal("abc"), NamedArgumentExpression("charset",
        Concat(Literal("utf") :: Literal("-8") :: Nil))))
    val unresolvedAlias = Project(Seq(UnresolvedAlias(Literal("1"))), OneRowRelation())
    assertEqual("encode(value => ((select '1')), charset => 'utf-8')",
      $"encode".function(NamedArgumentExpression("value", ScalarSubquery(plan = unresolvedAlias)),
        NamedArgumentExpression("charset", Literal("utf-8"))))
  }

  private def lv(s: Symbol) = UnresolvedNamedLambdaVariable(Seq(s.name))

  test("lambda functions") {
    assertEqual("x -> x + 1", LambdaFunction(lv(Symbol("x")) + 1, Seq(lv(Symbol("x")))))
    assertEqual("(x, y) -> x + y", LambdaFunction(lv(Symbol("x")) + lv(Symbol("y")),
      Seq(lv(Symbol("x")), lv(Symbol("y")))))
  }

  test("window function expressions") {
    val func = $"foo".function(star())
    def windowed(
        partitioning: Seq[Expression] = Seq.empty,
        ordering: Seq[SortOrder] = Seq.empty,
        frame: WindowFrame = UnspecifiedFrame): Expression = {
      WindowExpression(func, WindowSpecDefinition(partitioning, ordering, frame))
    }

    // Basic window testing.
    assertEqual("foo(*) over w1", UnresolvedWindowExpression(func, WindowSpecReference("w1")))
    assertEqual("foo(*) over ()", windowed())
    assertEqual("foo(*) over (partition by a, b)", windowed(Seq($"a", $"b")))
    assertEqual("foo(*) over (distribute by a, b)", windowed(Seq($"a", $"b")))
    assertEqual("foo(*) over (cluster by a, b)", windowed(Seq($"a", $"b")))
    assertEqual("foo(*) over (order by a desc, b asc)",
      windowed(Seq.empty, Seq($"a".desc, $"b".asc)))
    assertEqual("foo(*) over (sort by a desc, b asc)",
      windowed(Seq.empty, Seq($"a".desc, $"b".asc)))
    assertEqual("foo(*) over (partition by a, b order by c)",
      windowed(Seq($"a", $"b"), Seq($"c".asc)))
    assertEqual("foo(*) over (distribute by a, b sort by c)",
      windowed(Seq($"a", $"b"), Seq($"c".asc)))

    // Test use of expressions in window functions.
    assertEqual(
      "sum(product + 1) over (partition by ((product) + (1)) order by 2)",
      WindowExpression($"sum".function($"product" + 1),
        WindowSpecDefinition(Seq($"product" + 1), Seq(Literal(2).asc), UnspecifiedFrame)))
    assertEqual(
      "sum(product + 1) over (partition by ((product / 2) + 1) order by 2)",
      WindowExpression($"sum".function($"product" + 1),
        WindowSpecDefinition(Seq($"product" / 2 + 1), Seq(Literal(2).asc), UnspecifiedFrame)))
  }

  test("range/rows window function expressions") {
    val func = $"foo".function(star())
    def windowed(
        partitioning: Seq[Expression] = Seq.empty,
        ordering: Seq[SortOrder] = Seq.empty,
        frame: WindowFrame = UnspecifiedFrame): Expression = {
      WindowExpression(func, WindowSpecDefinition(partitioning, ordering, frame))
    }

    val frameTypes = Seq(("rows", RowFrame), ("range", RangeFrame))
    val boundaries = Seq(
      // No between combinations
      ("unbounded preceding", UnboundedPreceding, CurrentRow),
      ("2147483648 preceding", -Literal(2147483648L), CurrentRow),
      ("10 preceding", -Literal(10), CurrentRow),
      ("3 + 1 preceding", -Add(Literal(3), Literal(1)), CurrentRow),
      ("0 preceding", -Literal(0), CurrentRow),
      ("current row", CurrentRow, CurrentRow),
      ("0 following", Literal(0), CurrentRow),
      ("3 + 1 following", Add(Literal(3), Literal(1)), CurrentRow),
      ("10 following", Literal(10), CurrentRow),
      ("2147483649 following", Literal(2147483649L), CurrentRow),
      ("unbounded following", UnboundedFollowing, CurrentRow), // Will fail during analysis

      // Between combinations
      ("between unbounded preceding and 5 following",
        UnboundedPreceding, Literal(5)),
      ("between unbounded preceding and 3 + 1 following",
        UnboundedPreceding, Add(Literal(3), Literal(1))),
      ("between unbounded preceding and 2147483649 following",
        UnboundedPreceding, Literal(2147483649L)),
      ("between unbounded preceding and current row", UnboundedPreceding, CurrentRow),
      ("between 2147483648 preceding and current row", -Literal(2147483648L), CurrentRow),
      ("between 10 preceding and current row", -Literal(10), CurrentRow),
      ("between 3 + 1 preceding and current row", -Add(Literal(3), Literal(1)), CurrentRow),
      ("between 0 preceding and current row", -Literal(0), CurrentRow),
      ("between current row and current row", CurrentRow, CurrentRow),
      ("between current row and 0 following", CurrentRow, Literal(0)),
      ("between current row and 5 following", CurrentRow, Literal(5)),
      ("between current row and 3 + 1 following", CurrentRow, Add(Literal(3), Literal(1))),
      ("between current row and 2147483649 following", CurrentRow, Literal(2147483649L)),
      ("between current row and unbounded following", CurrentRow, UnboundedFollowing),
      ("between 2147483648 preceding and unbounded following",
        -Literal(2147483648L), UnboundedFollowing),
      ("between 10 preceding and unbounded following",
        -Literal(10), UnboundedFollowing),
      ("between 3 + 1 preceding and unbounded following",
        -Add(Literal(3), Literal(1)), UnboundedFollowing),
      ("between 0 preceding and unbounded following", -Literal(0), UnboundedFollowing),

      // Between partial and full range
      ("between 10 preceding and 5 following", -Literal(10), Literal(5)),
      ("between unbounded preceding and unbounded following",
        UnboundedPreceding, UnboundedFollowing)
    )
    frameTypes.foreach {
      case (frameTypeSql, frameType) =>
        boundaries.foreach {
          case (boundarySql, begin, end) =>
            val query = s"foo(*) over (partition by a order by b $frameTypeSql $boundarySql)"
            val expr = windowed(Seq($"a"), Seq($"b".asc),
              SpecifiedWindowFrame(frameType, begin, end))
            assertEqual(query, expr)
        }
    }

    // We cannot use an arbitrary expression.
    checkError(
      exception = parseException("foo(*) over (partition by a order by b rows exp(b) preceding)"),
      condition = "INVALID_SQL_SYNTAX.INVALID_WINDOW_FRAME_BOUND",
      parameters = Map.empty,
      context = ExpectedContext(
        fragment = "exp(b) preceding",
        start = 44,
        stop = 59))
  }

  test("row constructor") {
    // Note that '(a)' will be interpreted as a nested expression.
    assertEqual("(a, b)", CreateStruct(Seq($"a", $"b")))
    assertEqual("(a, b, c)", CreateStruct(Seq($"a", $"b", $"c")))
    assertEqual("(a as b, b as c)", CreateStruct(Seq($"a" as "b", $"b" as "c")))
  }

  test("row value comparisons compare field by field") {
    // These expect the default field-by-field semantics.
    withSQLConf(SQLConf.LEGACY_ROW_VALUE_COMPARISON_AS_STRUCT.key -> "false") {
      def internal(name: String, fields: Expression*): Expression =
        UnresolvedFunction(Seq(name), fields, isDistinct = false, isInternal = true)
      def ordering(name: String, fields: Expression*): Expression = internal(name, fields: _*)
      // `=` and `<>` are compared once their fields are resolved, keeping both rows.
      def eq(fields: Expression*): Expression = internal("row_value_eq", fields: _*)
      def ne(fields: Expression*): Expression = internal("row_value_ne", fields: _*)
      assertEqual("(a, b) = (x, y)", eq($"a", $"b", $"x", $"y"))
      assertEqual("(a, b) == (x, y)", eq($"a", $"b", $"x", $"y"))
      assertEqual("(a, b) <> (x, y)", ne($"a", $"b", $"x", $"y"))
      assertEqual("(a, b) != (x, y)", ne($"a", $"b", $"x", $"y"))
      assertEqual("(a, b, c) = (x, y, z)", eq($"a", $"b", $"c", $"x", $"y", $"z"))
      assertEqual("(a, b) < (x, y)", ordering("row_value_lt", $"a", $"b", $"x", $"y"))
      assertEqual("(a, b) <= (x, y)", ordering("row_value_le", $"a", $"b", $"x", $"y"))
      assertEqual("(a, b) > (x, y)", ordering("row_value_gt", $"a", $"b", $"x", $"y"))
      assertEqual("(a, b) >= (x, y)", ordering("row_value_ge", $"a", $"b", $"x", $"y"))
      assertEqual("(a, b, c) < (x, y, z)",
        ordering("row_value_lt", $"a", $"b", $"c", $"x", $"y", $"z"))
      // Aliases and redundant parentheses do not hide a row value constructor.
      assertEqual("(a AS p, b AS q) = (x, y)", eq($"a", $"b", $"x", $"y"))
      assertEqual("((a, b)) = (((x, y)))", eq($"a", $"b", $"x", $"y"))
      // The inner fields of a nested row value are compared as structs.
      assertEqual("((a, b), c) = ((x, y), z)",
        eq(CreateStruct(Seq($"a", $"b")), $"c", CreateStruct(Seq($"x", $"y")), $"z"))

      // Null-safe equality, different degrees and STRUCT-typed values compare structs.
      assertEqual("(a, b) <=> (x, y)",
        CreateStruct(Seq($"a", $"b")) <=> CreateStruct(Seq($"x", $"y")))
      assertEqual("(a, b) = (x, y, z)",
        CreateStruct(Seq($"a", $"b")) === CreateStruct(Seq($"x", $"y", $"z")))
      // A star field is expanded before the degrees are compared.
      val starRow = CreateStruct(Seq(UnresolvedStar(Some(Seq("t"))), $"c"))
      def compareRows(symbol: String, left: Expression, right: Expression): Expression =
        UnresolvedFunction(Seq("row_values_compare"), Seq(Literal(symbol), left, right),
          isDistinct = false, isInternal = true)
      assertEqual("(t.*, c) = (x, y)", compareRows("=", starRow, CreateStruct(Seq($"x", $"y"))))
      assertEqual("(x, y) <> (t.*, c)", compareRows("<>", CreateStruct(Seq($"x", $"y")), starRow))
      assertEqual("(t.*, c) < (x, y, z)",
        compareRows("<", starRow, CreateStruct(Seq($"x", $"y", $"z"))))
      assertEqual("(t.*, c) <= (x, y)", compareRows("<=", starRow, CreateStruct(Seq($"x", $"y"))))
      assertEqual("(t.*, c) > (x, y)", compareRows(">", starRow, CreateStruct(Seq($"x", $"y"))))
      assertEqual("(t.*, c) <=> (x, y)", starRow <=> CreateStruct(Seq($"x", $"y")))
      // A star written with an alias is a star field too, and stays inside its row.
      val aliasedStarRow = CreateStruct(Seq(UnresolvedStar(Some(Seq("t"))) as "x", $"c"))
      assertEqual("(t.* AS x, c) < (x, y)",
        compareRows("<", aliasedStarRow, CreateStruct(Seq($"x", $"y"))))
      assertEqual("(t.* AS x, c) = (x, y)",
        compareRows("=", aliasedStarRow, CreateStruct(Seq($"x", $"y"))))
      assertEqual("(a AS p, b) < (x, y)", ordering("row_value_lt", $"a", $"b", $"x", $"y"))
      assertEqual("s = (x, y)", $"s" === CreateStruct(Seq($"x", $"y")))
      assertEqual("struct(a, b) < struct(x, y)",
        CreateStruct(Seq($"a", $"b")) < CreateStruct(Seq($"x", $"y")))
      assertEqual("(a, b) between (x, y) and (p, q)", UnresolvedFunction("between",
        Seq(CreateStruct(Seq($"a", $"b")), CreateStruct(Seq($"x", $"y")),
          CreateStruct(Seq($"p", $"q"))), isDistinct = false))
      assertEqual("(a, b) in ((x, y))",
        CreateStruct(Seq($"a", $"b")).in(CreateStruct(Seq($"x", $"y"))))

      withSQLConf(SQLConf.LEGACY_ROW_VALUE_COMPARISON_AS_STRUCT.key -> "true") {
        assertEqual("(a, b) = (x, y)",
          CreateStruct(Seq($"a", $"b")) === CreateStruct(Seq($"x", $"y")))
        assertEqual("(a, b) < (x, y)",
          CreateStruct(Seq($"a", $"b")) < CreateStruct(Seq($"x", $"y")))
        assertEqual("(t.*, c) = (x, y)", starRow === CreateStruct(Seq($"x", $"y")))
      }
    }
  }

  test("row value IS [NOT] NULL checks every field") {
    // These expect the default field-by-field semantics.
    withSQLConf(SQLConf.LEGACY_ROW_VALUE_COMPARISON_AS_STRUCT.key -> "false") {
      // Tested once the fields are resolved, keeping the row.
      def isNull(fields: Expression*): Expression = UnresolvedFunction(
        Seq("row_value_fields_is_null"), fields, isDistinct = false, isInternal = true)
      def isNotNull(fields: Expression*): Expression = UnresolvedFunction(
        Seq("row_value_fields_is_not_null"), fields, isDistinct = false, isInternal = true)
      assertEqual("(a, b) is null", isNull($"a", $"b"))
      assertEqual("(a, b) is not null", isNotNull($"a", $"b"))
      assertEqual("(a, b, c) is null", isNull($"a", $"b", $"c"))
      assertEqual("((a, b)) is not null", isNotNull($"a", $"b"))
      assertEqual("(a AS p, b) is null", isNull($"a", $"b"))
      assertEqual("not ((a, b) is null)", !isNull($"a", $"b"))
      assertEqual("((a, b), c) is null", isNull(CreateStruct(Seq($"a", $"b")), $"c"))
      assertEqual("s is null", $"s".isNull)
      val starRow = CreateStruct(Seq(UnresolvedStar(Some(Seq("t"))), $"c"))
      assertEqual("(t.*, c) is not null", UnresolvedFunction(Seq("row_value_is_not_null"),
        Seq(starRow), isDistinct = false, isInternal = true))
      assertEqual("(t.*, c) is null", UnresolvedFunction(Seq("row_value_is_null"),
        Seq(starRow), isDistinct = false, isInternal = true))
      assertEqual("(t.* AS x, c) is null", UnresolvedFunction(Seq("row_value_is_null"),
        Seq(CreateStruct(Seq(UnresolvedStar(Some(Seq("t"))) as "x", $"c"))),
        isDistinct = false, isInternal = true))
      assertEqual("struct(a, b) is null", CreateStruct(Seq($"a", $"b")).isNull)

      withSQLConf(SQLConf.LEGACY_ROW_VALUE_COMPARISON_AS_STRUCT.key -> "true") {
        assertEqual("(t.*, c) is null", starRow.isNull)
        assertEqual("(a, b) is null", CreateStruct(Seq($"a", $"b")).isNull)
        assertEqual("(a, b) is not null", CreateStruct(Seq($"a", $"b")).isNotNull)
      }
    }
  }

  test("scalar sub-query") {
    assertEqual(
      "(select max(val) from tbl) > current",
      ScalarSubquery(table("tbl").select($"max".function($"val"))) > $"current")
    assertEqual(
      "a = (select b from s)",
      $"a" === ScalarSubquery(table("s").select($"b")))
  }

  test("case when") {
    assertEqual("case a when 1 then b when 2 then c else d end",
      CaseKeyWhen($"a", Seq(1, $"b", 2, $"c", $"d")))
    assertEqual("case (a or b) when true then c when false then d else e end",
      CaseKeyWhen($"a" || $"b", Seq(true, $"c", false, $"d", $"e")))
    assertEqual("case 'a'='a' when true then 1 end",
      CaseKeyWhen("a" ===  "a", Seq(true, 1)))
    assertEqual("case when a = 1 then b when a = 2 then c else d end",
      CaseWhen(Seq(($"a" === 1, $"b".expr), ($"a" === 2, $"c".expr)), $"d"))
    assertEqual("case when (1) + case when a > b then c else d end then f else g end",
      CaseWhen(Seq((Literal(1)
        + CaseWhen(Seq(($"a" > $"b", $"c".expr)), $"d".expr), $"f".expr)), $"g"))
  }

  test("SPARK-62715: simple CASE does not mark a literal operand") {
    val operand = defaultParser.parseExpression("CASE TRUE WHEN a > 0 THEN 1 END") match {
      case CaseWhen(Seq((EqualTo(e, _), _)), _) => e
    }
    assert(operand eq Literal.TrueLiteral)
    assert(operand.getTagValue(CaseWhen.SIMPLE_CASE_OPERAND).isEmpty)
  }

  test("dereference") {
    assertEqual("a.b", UnresolvedAttribute("a.b"))
    assertEqual("`select`.b", UnresolvedAttribute("select.b"))
    assertEqual("(a + b).b", ($"a" + $"b").getField("b")) // This will fail analysis.
    assertEqual(
      "struct(a, b).b",
      namedStruct(Literal("a"), $"a", Literal("b"), $"b").getField("b"))
  }

  test("reference") {
    // Regular
    assertEqual("a", $"a")

    // Starting with a digit.
    assertEqual("1a", $"1a")

    // Quoted using a keyword.
    assertEqual("`select`", $"select")

    // Unquoted using an unreserved keyword.
    assertEqual("columns", $"columns")
  }

  test("subscript") {
    assertEqual("a[b]", $"a".getItem($"b"))
    assertEqual("a[1 + 1]", $"a".getItem(Literal(1) + 1))
    assertEqual("`c`.a[b]", UnresolvedAttribute("c.a").getItem($"b"))
  }

  test("semi-structured extract paths") {
    Seq(false, true).foreach { legacy =>
      withSQLConf(SQLConf.LEGACY_VARIANT_PATH_BACKSLASH_AS_LITERAL.key -> legacy.toString) {
        Seq("['']", """[""]""").foreach { path =>
          assertEqual(s"c:$path", Alias(SemiStructuredExtract($"c", "$" + path, legacy), "")())
        }
        // The legacy mode keeps the names of the JSON path parser, which read `['*']` as a
        // wildcard and skipped the whitespace before a key.
        val starAlias = if (legacy) "a" else "*"
        assertEqual("c:a['*']",
          Alias(SemiStructuredExtract($"c", "$.a['*']", legacy), starAlias)())
        assertEqual("c:a['*'][0]",
          Alias(SemiStructuredExtract($"c", "$.a['*'][0]", legacy), starAlias)())
        assertEqual("c:a['*']['b']",
          Alias(SemiStructuredExtract($"c", "$.a['*']['b']", legacy), "b")())
        if (legacy) {
          assertEqual("c:['*']", SemiStructuredExtract($"c", "$['*']", legacy))
        } else {
          assertEqual("c:['*']", Alias(SemiStructuredExtract($"c", "$['*']", legacy), "*")())
        }
        assertEqual("c:a[*]", Alias(SemiStructuredExtract($"c", "$.a[*]", legacy), "a")())
        assertEqual("c:a[*].b[0]",
          Alias(SemiStructuredExtract($"c", "$.a[*].b[0]", legacy), "b")())
        assertEqual("c:a[*][*]['b']",
          Alias(SemiStructuredExtract($"c", "$.a[*][*]['b']", legacy), "b")())
        assertEqual("c:[*]", SemiStructuredExtract($"c", "$[*]", legacy))
        assertEqual("c:[*].b", Alias(SemiStructuredExtract($"c", "$[*].b", legacy), "b")())
        val spaceAlias = if (legacy) "key" else " key"
        assertEqual("c:[' key']",
          Alias(SemiStructuredExtract($"c", "$[' key']", legacy), spaceAlias)())
        val alias = if (legacy) """a\nb""" else "a\nb"
        assertEqual("""c:['a\nb']""",
          Alias(SemiStructuredExtract($"c", """$['a\nb']""", legacy), alias)())
      }
    }
  }

  test("invalid semi-structured extract paths") {
    Seq("[2147483648]", "['a''b']").foreach { field =>
      val query = s"c:$field"
      checkError(
        exception = parseException(query),
        condition = "PARSE_SYNTAX_ERROR",
        parameters = Map("error" -> s"'$field'", "hint" -> ""),
        queryContext = Array(ExpectedContext(query, 0, query.length - 1)))
    }
  }

  test("parenthesis") {
    assertEqual("(a)", $"a")
    assertEqual("r * (a + b)", $"r" * ($"a" + $"b"))
  }

  test("type constructors") {
    def checkTimestampNTZAndLTZ(): Unit = {
      // Timestamp with local time zone
      assertEqual("tImEstAmp_LTZ '2016-03-11 20:54:00.000'",
        Literal(Timestamp.valueOf("2016-03-11 20:54:00.000")))
      checkError(
        exception = parseException("timestamP_LTZ '2016-33-11 20:54:00.000'"),
        condition = "INVALID_TYPED_LITERAL",
        sqlState = "42604",
        parameters = Map(
          "valueType" -> "\"TIMESTAMP_LTZ\"",
          "value" -> "'2016-33-11 20:54:00.000'"
        ),
        context = ExpectedContext(
          fragment = "timestamP_LTZ '2016-33-11 20:54:00.000'",
          start = 0,
          stop = 38))

      // Timestamp without time zone
      assertEqual("tImEstAmp_Ntz '2016-03-11 20:54:00.000'",
        Literal(LocalDateTime.parse("2016-03-11T20:54:00.000")))
      checkError(
        exception = parseException("tImEstAmp_Ntz '2016-33-11 20:54:00.000'"),
        condition = "INVALID_TYPED_LITERAL",
        sqlState = "42604",
        parameters = Map(
          "valueType" -> "\"TIMESTAMP_NTZ\"",
          "value" -> "'2016-33-11 20:54:00.000'"
        ),
        context = ExpectedContext(
          fragment = "tImEstAmp_Ntz '2016-33-11 20:54:00.000'",
          start = 0,
          stop = 38))
    }

    // Dates.
    assertEqual("dAte '2016-03-11'", Literal(Date.valueOf("2016-03-11")))
    checkError(
      exception = parseException("DAtE 'mar 11 2016'"),
      condition = "INVALID_TYPED_LITERAL",
      sqlState = "42604",
      parameters = Map("valueType" -> "\"DATE\"", "value" -> "'mar 11 2016'"),
      context = ExpectedContext(
        fragment = "DAtE 'mar 11 2016'",
        start = 0,
        stop = 17))

    // Timestamps.
    assertEqual("tImEstAmp '2016-03-11 20:54:00.000'",
      Literal(Timestamp.valueOf("2016-03-11 20:54:00.000")))
    checkError(
      exception = parseException("timestamP '2016-33-11 20:54:00.000'"),
      condition = "INVALID_TYPED_LITERAL",
      sqlState = "42604",
      parameters = Map("valueType" -> "\"TIMESTAMP\"", "value" -> "'2016-33-11 20:54:00.000'"),
      context = ExpectedContext(
        fragment = "timestamP '2016-33-11 20:54:00.000'",
        start = 0,
        stop = 34))

    checkTimestampNTZAndLTZ()
    withSQLConf(SQLConf.TIMESTAMP_TYPE.key -> TimestampTypes.TIMESTAMP_NTZ.toString) {
      assertEqual("tImEstAmp '2016-03-11 20:54:00.000'",
        Literal(LocalDateTime.parse("2016-03-11T20:54:00.000")))

      checkError(
        exception = parseException("timestamP '2016-33-11 20:54:00.000'"),
        condition = "INVALID_TYPED_LITERAL",
        sqlState = "42604",
        parameters = Map("valueType" -> "\"TIMESTAMP\"", "value" -> "'2016-33-11 20:54:00.000'"),
        context = ExpectedContext(
          fragment = "timestamP '2016-33-11 20:54:00.000'",
          start = 0,
          stop = 34))

      // If the timestamp string contains time zone, return a timestamp with local time zone literal
      assertEqual("tImEstAmp '1970-01-01 00:00:00.000 +01:00'",
        Literal(-3600000000L, TimestampType))

      // The behavior of TIMESTAMP_NTZ and TIMESTAMP_LTZ is independent of SQLConf.TIMESTAMP_TYPE
      checkTimestampNTZAndLTZ()
    }
    // Interval.
    val ymIntervalLiteral = Literal.create(Period.of(1, 2, 0), YearMonthIntervalType())
    assertEqual("InterVal 'interval 1 year 2 month'", ymIntervalLiteral)
    assertEqual("INTERVAL '1 year 2 month'", ymIntervalLiteral)
    checkError(
      exception = parseException("Interval 'interval 1 yearsss 2 monthsss'"),
      condition = "INVALID_TYPED_LITERAL",
      parameters = Map(
        "valueType" -> "\"INTERVAL\"",
        "value" -> "'interval 1 yearsss 2 monthsss'"
      ),
      context = ExpectedContext(
        fragment = "Interval 'interval 1 yearsss 2 monthsss'",
        start = 0,
        stop = 39))

    assertEqual("-interval '1 year 2 month'", UnaryMinus(ymIntervalLiteral))
    val dtIntervalLiteral = Literal.create(
      Duration.ofDays(1).plusHours(2).plusMinutes(3).plusSeconds(4).plusMillis(5).plusNanos(6000))
    assertEqual("InterVal 'interval 1 day 2 hour 3 minute 4.005006 second'", dtIntervalLiteral)
    assertEqual("INTERVAL '1 day 2 hour 3 minute 4.005006 second'", dtIntervalLiteral)
    checkError(
      exception = parseException("Interval 'interval 1 daysss 2 hoursss'"),
      condition = "INVALID_TYPED_LITERAL",
      parameters = Map(
        "valueType" -> "\"INTERVAL\"",
        "value" -> "'interval 1 daysss 2 hoursss'"
      ),
      context = ExpectedContext(
        fragment = "Interval 'interval 1 daysss 2 hoursss'",
        start = 0,
        stop = 37))

    assertEqual("-interval '1 day 2 hour 3 minute 4.005006 second'", UnaryMinus(dtIntervalLiteral))
    checkError(
      exception = parseException("INTERVAL '1 year 2 second'"),
      condition = "INVALID_INTERVAL_FORMAT.MIXED_YEAR_MONTH_AND_DAY_TIME_FIELDS",
      sqlState = "22006",
      parameters = Map("input" -> "1 year 2 second"),
      context = ExpectedContext(
        fragment = "INTERVAL '1 year 2 second'",
        start = 0,
        stop = 25))

    withSQLConf(SQLConf.LEGACY_INTERVAL_ENABLED.key -> "true") {
      val intervalLiteral = Literal(IntervalUtils.stringToInterval("interval 3 month 1 hour"))
      assertEqual("InterVal 'interval 3 month 1 hour'", intervalLiteral)
      assertEqual("INTERVAL '3 month 1 hour'", intervalLiteral)
      checkError(
        exception = parseException("Interval 'interval 3 monthsss 1 hoursss'"),
        condition = "INVALID_TYPED_LITERAL",
        parameters = Map(
          "valueType" -> "\"INTERVAL\"",
          "value" -> "'interval 3 monthsss 1 hoursss'"
        ),
        context = ExpectedContext(
          fragment = "Interval 'interval 3 monthsss 1 hoursss'",
          start = 0,
          stop = 39))
      assertEqual(
        "-interval '3 month 1 hour'",
        UnaryMinus(Literal(IntervalUtils.stringToInterval("interval 3 month 1 hour"))))
      val intervalStrWithAllUnits = "1 year 3 months 2 weeks 2 days 1 hour 3 minutes 2 seconds " +
        "100 millisecond 200 microseconds"
      assertEqual(
        s"interval '$intervalStrWithAllUnits'",
        Literal(IntervalUtils.stringToInterval(intervalStrWithAllUnits)))
    }

    // Binary.
    assertEqual("X'A'", Literal(Array(0x0a).map(_.toByte)))
    assertEqual("x'A10C'", Literal(Array(0xa1, 0x0c).map(_.toByte)))
    checkError(
      exception = parseException("x'A1OC'"),
      condition = "INVALID_TYPED_LITERAL",
      sqlState = "42604",
      parameters = Map(
        "valueType" -> "\"X\"",
        "value" -> "'A1OC'"
      ),
      context = ExpectedContext(
        fragment = "x'A1OC'",
        start = 0,
        stop = 6))

    val supportedTypes =
      """"DATE", "TIMESTAMP_NTZ", "TIMESTAMP_LTZ", "TIMESTAMP", "INTERVAL", "X", "TIME""""
    for ((enabled, expected) <- Seq(
        "false" -> supportedTypes,
        "true" -> (supportedTypes + ", \"UUID\""))) {
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> enabled) {
        checkError(
          exception = parseException("GEO '(10,-6)'"),
          condition = "UNSUPPORTED_TYPED_LITERAL",
          parameters = Map(
            "unsupportedType" -> "\"GEO\"",
            "supportedTypes" -> expected),
          context = ExpectedContext(
            fragment = "GEO '(10,-6)'",
            start = 0,
            stop = 12))
      }
    }
  }

  test("SPARK-59182: typed literals trim C0 control characters, spaces and DEL") {
    import org.apache.spark.sql.catalyst.util.TimestampNanosTestUtils._

    val localDateTime = LocalDateTime.of(2016, 3, 11, 20, 54)
    val localDateTimeWithNanos = localDateTime.withNano(123456789)
    withSQLConf(
      SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true",
      SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      Seq(
        ("DATE", "2016-03-11", Literal(Date.valueOf("2016-03-11"))),
        ("DATE", "epoch", Literal(0, DateType)),
        ("TIME", "20:54:00", Literal(LocalTime.of(20, 54))),
        ("TIME", "08:54:00 PM", Literal(LocalTime.of(20, 54))),
        ("TIME", "20:54:00.123456789",
          Literal.create(LocalTime.of(20, 54, 0, 123456789), TimeType(9))),
        ("TIMESTAMP", "2016-03-11 20:54:00", Literal(localDateTime.toInstant(ZoneOffset.UTC))),
        ("TIMESTAMP", "epoch", Literal(0L, TimestampType)),
        ("TIMESTAMP_LTZ", "2016-03-11 20:54:00",
          Literal(localDateTime.toInstant(ZoneOffset.UTC))),
        ("TIMESTAMP_LTZ", "2016-03-11 20:54:00.123456789",
          Literal(
            instantToNanosVal(localDateTimeWithNanos.toInstant(ZoneOffset.UTC)),
            TimestampLTZNanosType(9))),
        ("TIMESTAMP_NTZ", "2016-03-11 20:54:00", Literal(localDateTime)),
        ("TIMESTAMP_NTZ", "2016-03-11 20:54:00.123456789",
          Literal(localDateTimeToNanosVal(localDateTimeWithNanos), TimestampNTZNanosType(9))),
        ("TIMESTAMP_NTZ", "epoch", Literal(0L, TimestampNTZType)),
        ("INTERVAL", "1 year", Literal.create(Period.ofYears(1), YM(YM.YEAR))),
        ("INTERVAL", "1 year 2 month", Literal(Period.of(1, 2, 0))),
        ("INTERVAL", "1 day 2 hour", Literal.create(Duration.ofHours(26), DT(DT.DAY, DT.HOUR)))
      ).foreach { case (valueType, value, expected) =>
        Seq("\u0001 " + value + "\u0001", "\u007F" + value + "\u007F").foreach { input =>
          assertEqual(valueType + " '" + input + "'", expected)
        }
      }
    }
    checkError(
      exception = parseException("INTERVAL '1 year 2 second\u007F'"),
      condition = "INVALID_INTERVAL_FORMAT.MIXED_YEAR_MONTH_AND_DAY_TIME_FIELDS",
      sqlState = "22006",
      parameters = Map("input" -> "1 year 2 second\u007F"),
      context = ExpectedContext(
        fragment = "INTERVAL '1 year 2 second\u007F'",
        start = 0,
        stop = 26))
  }

  test("SPARK-59182: INTERVAL typed literals with units separated by U+001C to U+001F") {
    Seq("\u001C", "\u001D", "\u001E", "\u001F").foreach { separator =>
      assertEqual("INTERVAL '2 month" + separator + "1 year'", Literal(Period.of(1, 2, 0)))
      Seq("", "\u007F").foreach { padding =>
        val value = "2 second" + separator + "1 year" + padding
        checkError(
          exception = parseException(s"INTERVAL '$value'"),
          condition = "INVALID_INTERVAL_FORMAT.MIXED_YEAR_MONTH_AND_DAY_TIME_FIELDS",
          sqlState = "22006",
          parameters = Map("input" -> value),
          context = ExpectedContext(
            fragment = s"INTERVAL '$value'",
            start = 0,
            stop = value.length + 10))
      }
    }
  }

  test("SPARK-59182: INTERVAL literals with units trim C0 control characters, spaces and DEL") {
    Seq(" ", "\u0001", "\u007F").foreach { padding =>
      def pad(value: String): String = padding + value + padding
      Seq(
        s"INTERVAL '${pad("1")}' YEAR" -> Literal.create(Period.ofYears(1), YM(YM.YEAR)),
        s"INTERVAL -'${pad("1")}' YEAR" -> Literal.create(Period.ofYears(-1), YM(YM.YEAR)),
        s"INTERVAL -'${pad("-1")}' YEAR" -> Literal.create(Period.ofYears(1), YM(YM.YEAR)),
        s"INTERVAL '${pad("1")}' YEAR '${pad("2")}' MONTH" -> Literal(Period.of(1, 2, 0)),
        s"INTERVAL '${pad("1")}' DAY" -> Literal.create(Duration.ofDays(1), DT(DT.DAY)),
        s"INTERVAL -'${pad("1-2")}' YEAR TO MONTH" -> Literal(Period.of(-1, -2, 0))
      ).foreach { case (sqlText, expected) =>
        assertEqual(sqlText, expected)
      }
      Seq("false", "true").foreach { legacyFromDayTimeString =>
        withSQLConf(SQLConf.LEGACY_FROM_DAYTIME_STRING.key -> legacyFromDayTimeString) {
          assertEqual(
            s"INTERVAL '${pad("1 02:03:04")}' DAY TO SECOND",
            Literal(Duration.ofSeconds(93784)))
          assertEqual(
            s"INTERVAL -'${pad("1 02:03:04")}' DAY TO SECOND",
            Literal(Duration.ofSeconds(-93784)))
        }
      }
    }
  }

  test("literals") {
    def testDecimal(value: String): Unit = {
      assertEqual(value, Literal(BigDecimal(value).underlying))
    }

    // NULL
    assertEqual("null", Literal(null))

    // Boolean
    assertEqual("trUe", Literal(true))
    assertEqual("False", Literal(false))

    // Integral should have the narrowest possible type
    assertEqual("787324", Literal(787324))
    assertEqual("7873247234798249234", Literal(7873247234798249234L))
    testDecimal("78732472347982492793712334")

    // Decimal
    testDecimal("7873247234798249279371.2334")

    // SPARK-29956: Scientific Decimal is parsed as Double by default.
    assertEqual("9.0e1", Literal(90.toDouble))
    assertEqual(".9e+2", Literal(90.toDouble))
    assertEqual("0.9e+2", Literal(90.toDouble))

    // Scientific Decimal with suffix BD should still be parsed as Decimal
    assertEqual("900e-1BD", Literal(BigDecimal("900e-1").underlying()))
    assertEqual("900.0E-1BD", Literal(BigDecimal("900.0E-1").underlying()))
    assertEqual("9.e+1BD", Literal(BigDecimal("9.e+1").underlying()))
    checkError(
      exception = parseException(".e3"),
      condition = "PARSE_SYNTAX_ERROR",
      parameters = Map("error" -> "'.'", "hint" -> ""))

    // Tiny Int Literal
    assertEqual("10Y", Literal(10.toByte))
    checkError(
      exception = parseException("1000Y"),
      condition = "INVALID_NUMERIC_LITERAL_RANGE",
      parameters = Map(
        "rawStrippedQualifier" -> "1000",
        "minValue" -> Byte.MinValue.toString,
        "maxValue" -> Byte.MaxValue.toString,
        "typeName" -> "tinyint"),
      context = ExpectedContext(
        fragment = "1000Y",
        start = 0,
        stop = 4))

    // Small Int Literal
    assertEqual("10S", Literal(10.toShort))
    checkError(
      exception = parseException("40000S"),
      condition = "INVALID_NUMERIC_LITERAL_RANGE",
      parameters = Map(
        "rawStrippedQualifier" -> "40000",
        "minValue" -> Short.MinValue.toString,
        "maxValue" -> Short.MaxValue.toString,
        "typeName" -> "smallint"),
      context = ExpectedContext(
        fragment = "40000S",
        start = 0,
        stop = 5))

    // Long Int Literal
    assertEqual("10L", Literal(10L))
    checkError(
      exception = parseException("78732472347982492793712334L"),
      condition = "INVALID_NUMERIC_LITERAL_RANGE",
      parameters = Map(
        "rawStrippedQualifier" -> "78732472347982492793712334",
        "minValue" -> Long.MinValue.toString,
        "maxValue" -> Long.MaxValue.toString,
        "typeName" -> "bigint"),
      context = ExpectedContext(
        fragment = "78732472347982492793712334L",
        start = 0,
        stop = 26))

    // Double Literal
    assertEqual("10.0D", Literal(10.0D))
    checkError(
      exception = parseException("-1.8E308D"),
      condition = "INVALID_NUMERIC_LITERAL_RANGE",
      parameters = Map(
        "rawStrippedQualifier" -> "-1.8E308",
        "minValue" -> BigDecimal(Double.MinValue).toString,
        "maxValue" -> BigDecimal(Double.MaxValue).toString,
        "typeName" -> "double"),
      context = ExpectedContext(
        fragment = "-1.8E308D",
        start = 0,
        stop = 8))
    checkError(
      exception = parseException("1.8E308D"),
      condition = "INVALID_NUMERIC_LITERAL_RANGE",
      parameters = Map(
        "rawStrippedQualifier" -> "1.8E308",
        "minValue" -> BigDecimal(Double.MinValue).toString,
        "maxValue" -> BigDecimal(Double.MaxValue).toString,
        "typeName" -> "double"),
      context = ExpectedContext(
        fragment = "1.8E308D",
        start = 0,
        stop = 7))

    // BigDecimal Literal
    assertEqual("90912830918230182310293801923652346786BD",
      Literal(BigDecimal("90912830918230182310293801923652346786").underlying()))
    assertEqual("123.0E-28BD", Literal(BigDecimal("123.0E-28").underlying()))
    assertEqual("123.08BD", Literal(BigDecimal("123.08").underlying()))
    checkError(
      exception = parseException("1.20E-38BD"),
      condition = "DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION",
      parameters = Map(
        "precision" -> "40",
        "maxPrecision" -> "38"),
      context = ExpectedContext(
        fragment = "1.20E-38BD",
        start = 0,
        stop = 9))
  }

  test("SPARK-30252: Decimal should set zero scale rather than negative scale by default") {
    assertEqual("123.0BD", Literal(Decimal(BigDecimal("123.0")), DecimalType(4, 1)))
    assertEqual("123BD", Literal(Decimal(BigDecimal("123")), DecimalType(3, 0)))
    assertEqual("123E10BD", Literal(Decimal(BigDecimal("123E10")), DecimalType(13, 0)))
    assertEqual("123E+10BD", Literal(Decimal(BigDecimal("123E+10")), DecimalType(13, 0)))
    assertEqual("123E-10BD", Literal(Decimal(BigDecimal("123E-10")), DecimalType(10, 10)))
    assertEqual("1.23E10BD", Literal(Decimal(BigDecimal("1.23E10")), DecimalType(11, 0)))
    assertEqual("-1.23E10BD", Literal(Decimal(BigDecimal("-1.23E10")), DecimalType(11, 0)))
  }

  test("SPARK-29956: scientific decimal should be parsed as Decimal in legacy mode") {
    def testDecimal(value: String, parser: ParserInterface): Unit = {
      assertEqual(value, Literal(BigDecimal(value).underlying), parser)
    }
    withSQLConf(SQLConf.LEGACY_EXPONENT_LITERAL_AS_DECIMAL_ENABLED.key -> "true") {
      val parser = new CatalystSqlParser()
      testDecimal("9e1", parser)
      testDecimal("9e-1", parser)
      testDecimal("-9e1", parser)
      testDecimal("9.0e1", parser)
      testDecimal(".9e+2", parser)
      testDecimal("0.9e+2", parser)
    }
  }

  test("strings") {
    Seq(true, false).foreach { escape =>
      withSQLConf(SQLConf.ESCAPED_STRING_LITERALS.key -> escape.toString) {
        val parser = new CatalystSqlParser()

        // tests that have same result whatever the conf is
        // Single Strings.
        assertEqual("\"hello\"", "hello", parser)
        assertEqual("'hello'", "hello", parser)

        // Multi-Strings.
        assertEqual("\"hello\" 'world'", "helloworld", parser)
        assertEqual("'hello' \" \" 'world'", "hello world", parser)

        // 'LIKE' string literals. Notice that an escaped '%' is the same as an escaped '\' and a
        // regular '%'; to get the correct result you need to add another escaped '\'.
        // TODO figure out if we shouldn't change the ParseUtils.unescapeSQLString method?
        assertEqual("'pattern%'", "pattern%", parser)
        assertEqual("'no-pattern\\%'", "no-pattern\\%", parser)

        // tests that have different result regarding the conf
        if (escape) {
          // When SQLConf.ESCAPED_STRING_LITERALS is enabled, string literal parsing falls back to
          // Spark 1.6 behavior.

          // 'LIKE' string literals.
          assertEqual("'pattern\\\\%'", "pattern\\\\%", parser)
          assertEqual("'pattern\\\\\\%'", "pattern\\\\\\%", parser)

          // Escaped characters.
          // Unescape string literal "'\\0'" for ASCII NUL (X'00') doesn't work
          // when ESCAPED_STRING_LITERALS is enabled.
          // It is parsed literally.
          assertEqual("'\\0'", "\\0", parser)

          // Note: Single quote follows 1.6 parsing behavior
          // when ESCAPED_STRING_LITERALS is enabled.
          checkError(
            exception = parseException("'\''"),
            condition = "PARSE_SYNTAX_ERROR",
            parameters = Map("error" -> "'''", "hint" -> ": extra input '''"))

          // The unescape special characters (e.g., "\\t") for 2.0+ don't work
          // when ESCAPED_STRING_LITERALS is enabled. They are parsed literally.
          assertEqual("'\\\"'", "\\\"", parser) // Double quote
          assertEqual("'\\b'", "\\b", parser) // Backspace
          assertEqual("'\\n'", "\\n", parser) // Newline
          assertEqual("'\\r'", "\\r", parser) // Carriage return
          assertEqual("'\\t'", "\\t", parser) // Tab character

          // The unescape Octals for 2.0+ don't work when ESCAPED_STRING_LITERALS is enabled.
          // They are parsed literally.
          assertEqual("'\\110\\145\\154\\154\\157\\041'", "\\110\\145\\154\\154\\157\\041", parser)
          // The unescape Unicode for 2.0+ doesn't work when ESCAPED_STRING_LITERALS is enabled.
          // They are parsed literally.
          assertEqual("'\\u0057\\u006F\\u0072\\u006C\\u0064\\u0020\\u003A\\u0029'",
            "\\u0057\\u006F\\u0072\\u006C\\u0064\\u0020\\u003A\\u0029", parser)
        } else {
          // Default behavior

          // 'LIKE' string literals.
          assertEqual("'pattern\\\\%'", "pattern\\%", parser)
          assertEqual("'pattern\\\\\\%'", "pattern\\\\%", parser)

          // Escaped characters.
          // See: http://dev.mysql.com/doc/refman/5.7/en/string-literals.html
          assertEqual("'\\0'", "\u0000", parser) // ASCII NUL (X'00')
          assertEqual("'\\''", "\'", parser) // Single quote
          assertEqual("'\\\"'", "\"", parser) // Double quote
          assertEqual("'\\b'", "\b", parser) // Backspace
          assertEqual("'\\n'", "\n", parser) // Newline
          assertEqual("'\\r'", "\r", parser) // Carriage return
          assertEqual("'\\t'", "\t", parser) // Tab character
          assertEqual("'\\Z'", "\u001A", parser) // ASCII 26 - CTRL + Z (EOF on windows)

          // Octals
          assertEqual("'\\110\\145\\154\\154\\157\\041'", "Hello!", parser)

          // Unicode
          assertEqual("'\\u0057\\u006F\\u0072\\u006C\\u0064\\u0020\\u003A\\u0029'", "World :)",
            parser)
        }

      }
    }
  }

  val ymIntervalUnits = Seq("year", "month")
  val dtIntervalUnits = Seq("week", "day", "hour", "minute", "second", "millisecond", "microsecond")

  def ymIntervalLiteral(u: String, s: String): Literal = {
    val period = u match {
      case "year" => Period.ofYears(Integer.parseInt(s))
      case "month" => Period.ofMonths(Integer.parseInt(s))
    }
    Literal.create(period, YearMonthIntervalType(YM.stringToField(u)))
  }

  def dtIntervalLiteral(u: String, s: String): Literal = {
    val value = if (u == "second") {
      (BigDecimal(s) * NANOS_PER_SECOND).toLong
    } else {
      java.lang.Long.parseLong(s)
    }
    val (duration, field) = u match {
      case "week" => (Duration.ofDays(value * 7), DT.DAY)
      case "day" => (Duration.ofDays(value), DT.DAY)
      case "hour" => (Duration.ofHours(value), DT.HOUR)
      case "minute" => (Duration.ofMinutes(value), DT.MINUTE)
      case "second" => (Duration.ofNanos(value), DT.SECOND)
      case "millisecond" => (Duration.ofMillis(value), DT.SECOND)
      case "microsecond" => (Duration.ofNanos(value * NANOS_PER_MICROS), DT.SECOND)
    }
    Literal.create(duration, DayTimeIntervalType(field))
  }

  def legacyIntervalLiteral(u: String, s: String): Literal = {
    Literal(IntervalUtils.stringToInterval(s + " " + u.toString))
  }

  test("intervals") {
    def checkIntervals(intervalValue: String, expected: Literal): Unit = {
      Seq(
        "" -> expected,
        "-" -> UnaryMinus(expected)
      ).foreach { case (sign, expectedLiteral) =>
        assertEqual(s"${sign}interval $intervalValue", expectedLiteral)
      }
    }

    // Single Intervals.
    val forms = Seq("", "s")
    val values = Seq("0", "10", "-7", "21")

    ymIntervalUnits.foreach { unit =>
      forms.foreach { form =>
        values.foreach { value =>
          val expected = ymIntervalLiteral(unit, value)
          checkIntervals(s"$value $unit$form", expected)
          checkIntervals(s"'$value' $unit$form", expected)
        }
      }
    }

    dtIntervalUnits.foreach { unit =>
      forms.foreach { form =>
        values.foreach { value =>
          val expected = dtIntervalLiteral(unit, value)
          checkIntervals(s"$value $unit$form", expected)
          checkIntervals(s"'$value' $unit$form", expected)
        }
      }
    }

    // Hive nanosecond notation.
    checkIntervals("13.123456789 seconds", dtIntervalLiteral("second", "13.123456789"))

    withSQLConf(SQLConf.LEGACY_INTERVAL_ENABLED.key -> "true") {
      (ymIntervalUnits ++ dtIntervalUnits).foreach { unit =>
        forms.foreach { form =>
          values.foreach { value =>
            val expected = legacyIntervalLiteral(unit, value)
            checkIntervals(s"$value $unit$form", expected)
            checkIntervals(s"'$value' $unit$form", expected)
          }
        }
      }
      checkIntervals(
        "-13.123456789 second",
        Literal(new CalendarInterval(
          0,
          0,
          DateTimeTestUtils.secFrac(-13, -123, -456))))
      checkIntervals(
        "13.123456 second",
        Literal(new CalendarInterval(
          0,
          0,
          DateTimeTestUtils.secFrac(13, 123, 456))))
      checkIntervals("1.001 second",
        Literal(IntervalUtils.stringToInterval("1 second 1 millisecond")))
    }

    withSQLConf(SQLConf.LEGACY_INTERVAL_ENABLED.key -> "true") {
      // Year-Month intervals.
      val yearMonthValues = Seq("123-10", "496-0", "-2-3", "-123-0", "\t -1-2\t")
      yearMonthValues.foreach { value =>
        val result = Literal(IntervalUtils.fromYearMonthString(value))
        checkIntervals(s"'$value' year to month", result)
      }

      // Day-Time intervals.
      val datTimeValues = Seq(
        "99 11:22:33.123456789",
        "-99 11:22:33.123456789",
        "10 9:8:7.123456789",
        "1 0:0:0",
        "-1 0:0:0",
        "1 0:0:1",
        "\t 1 0:0:1 ")
      datTimeValues.foreach { value =>
        val result = Literal(IntervalUtils.fromDayTimeString(value))
        checkIntervals(s"'$value' day to second", result)
      }

      // Hour-Time intervals.
      val hourTimeValues = Seq(
        "11:22:33.123456789",
        "9:8:7.123456789",
        "-19:18:17.123456789",
        "0:0:0",
        "0:0:1")
      hourTimeValues.foreach { value =>
        val result = Literal(IntervalUtils.fromDayTimeString(
          value, DayTimeIntervalType.HOUR, DayTimeIntervalType.SECOND))
        checkIntervals(s"'$value' hour to second", result)
      }
    }

    // Unknown FROM TO intervals
    checkError(
      exception = parseException("interval '10' month to second"),
      condition = "INVALID_INTERVAL_FORMAT.UNSUPPORTED_FROM_TO_EXPRESSION",
      parameters = Map("input" -> "10", "from" -> "month", "to" -> "second"),
      context = ExpectedContext(
        fragment = "'10' month to second",
        start = 9,
        stop = 28))

    // Composed intervals.
    checkIntervals(
      "10 years 3 months", Literal.create(Period.of(10, 3, 0), YearMonthIntervalType()))
    checkIntervals(
      "8 days 2 hours 3 minutes 21 seconds",
      Literal.create(Duration.ofDays(8).plusHours(2).plusMinutes(3).plusSeconds(21)))

    Seq(true, false).foreach { legacyEnabled =>
      withSQLConf(SQLConf.LEGACY_INTERVAL_ENABLED.key -> legacyEnabled.toString) {
        val intervalStr = "3 monThs 4 dayS 22 sEcond 1 millisecond"
        if (legacyEnabled) {
          checkIntervals(intervalStr, Literal(new CalendarInterval(3, 4, 22001000L)))
        } else {
          checkError(
            exception = parseException(s"interval $intervalStr"),
            condition = "INVALID_INTERVAL_FORMAT.MIXED_YEAR_MONTH_AND_DAY_TIME_FIELDS",
            sqlState = "22006",
            parameters = Map("input" -> "3 monThs 4 dayS 22 sEcond 1 millisecond"),
            context = ExpectedContext(
              fragment = s"interval $intervalStr",
              start = 0,
              stop = 47))
        }
      }
    }
  }

  test("composed expressions") {
    assertEqual("1 + r.r As q", (Literal(1) + UnresolvedAttribute("r.r")).as("q"))
    assertEqual("1 - f('o', o(bar))", Literal(1) - $"f".function("o", $"o".function($"bar")))
    checkError(
      exception = parseException("1 - f('o', o(bar)) hello * world"),
      condition = "PARSE_SYNTAX_ERROR",
      parameters = Map("error" -> "'*'", "hint" -> ""))
  }

  test("SPARK-17364, fully qualified column name which starts with number") {
    assertEqual("123_", UnresolvedAttribute("123_"))
    assertEqual("1a.123_", UnresolvedAttribute("1a.123_"))
    // ".123" should not be treated as token of type DECIMAL_VALUE
    assertEqual("a.123A", UnresolvedAttribute("a.123A"))
    // ".123E3" should not be treated as token of type SCIENTIFIC_DECIMAL_VALUE
    assertEqual("a.123E3_column", UnresolvedAttribute("a.123E3_column"))
    // ".123D" should not be treated as token of type DOUBLE_LITERAL
    assertEqual("a.123D_column", UnresolvedAttribute("a.123D_column"))
    // ".123BD" should not be treated as token of type BIGDECIMAL_LITERAL
    assertEqual("a.123BD_column", UnresolvedAttribute("a.123BD_column"))
  }

  test("SPARK-17832 function identifier contains backtick") {
    val complexName = FunctionIdentifier("`ba`r", Some("`fo`o"))
    assertEqual(complexName.quotedString, UnresolvedAttribute(Seq("`fo`o", "`ba`r")))
    checkError(
      exception = parseException(complexName.unquotedString),
      condition = "PARSE_SYNTAX_ERROR",
      parameters = Map("error" -> "'.'", "hint" -> ""))

    // Function identifier contains continuous backticks should be treated correctly.
    val complexName2 = FunctionIdentifier("ba``r", Some("fo``o"))
    assertEqual(complexName2.quotedString, UnresolvedAttribute(Seq("fo``o", "ba``r")))
  }

  test("SPARK-19526: Support ignore nulls keywords for first and last") {
    assertEqual("first(a ignore nulls)", First($"a", true).toAggregateExpression())
    assertEqual("first(a)", First($"a", false).toAggregateExpression())
    assertEqual("last(a ignore nulls)", Last($"a", true).toAggregateExpression())
    assertEqual("last(a)", Last($"a", false).toAggregateExpression())
  }

  test("SPARK-51241: Add test cases with ignore nulls for ANY_VALUE") {
    assertEqual("any_value(a ignore nulls)", AnyValue($"a", true).toAggregateExpression())
    assertEqual("any_value(a)", AnyValue($"a", false).toAggregateExpression())
  }

  test("timestamp literals") {
    DateTimeTestUtils.outstandingZoneIds.foreach { zid =>
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> zid.getId) {
        def toMicros(time: LocalDateTime): Long = {
          val seconds = time.atZone(zid).toInstant.getEpochSecond
          TimeUnit.SECONDS.toMicros(seconds)
        }
        assertEval(
          sqlCommand = "TIMESTAMP '2019-01-14 20:54:00.000'",
          expect = toMicros(LocalDateTime.of(2019, 1, 14, 20, 54)))
        assertEval(
          sqlCommand = "Timestamp '2000-01-01T00:55:00'",
          expect = toMicros(LocalDateTime.of(2000, 1, 1, 0, 55)))
        // Parsing of the string does not depend on the SQL config because the string contains
        // time zone offset already.
        assertEval(
          sqlCommand = "TIMESTAMP '2019-01-16 20:50:00.567000+01:00'",
          expect = 1547668200567000L)
      }
    }
  }

  test("SPARK-57250: nanosecond timestamp typed literals") {
    import org.apache.spark.sql.catalyst.util.TimestampNanosTestUtils._

    // Expected NTZ / LTZ nanos literals from readable components. The session time zone is fixed
    // to UTC below so the wall-clock fields of the LTZ literal map to the same instant.
    def ntz(p: Int, y: Int, mo: Int, d: Int, h: Int, mi: Int, s: Int, nanoOfSec: Int): Literal =
      Literal(localDateTimeToNanosVal(timestampNTZ(y, mo, d, h, mi, s, nanoOfSec)),
        TimestampNTZNanosType(p))
    def ltz(p: Int, y: Int, mo: Int, d: Int, h: Int, mi: Int, s: Int, nanoOfSec: Int): Literal =
      Literal(instantToNanosVal(timestampLTZ(y, mo, d, h, mi, s, nanoOfSec)),
        TimestampLTZNanosType(p))

    withSQLConf(
      SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true",
      SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      // Precision is derived from the number of fractional digits (ANSI SQL Subclause 5.3 SR 27).
      assertEqual("TIMESTAMP_NTZ '2020-01-01 00:00:00.1234567'",
        ntz(7, 2020, 1, 1, 0, 0, 0, 123456700))
      assertEqual("TIMESTAMP_NTZ '2020-01-01 00:00:00.12345678'",
        ntz(8, 2020, 1, 1, 0, 0, 0, 123456780))
      assertEqual("TIMESTAMP_NTZ '2020-01-01 00:00:00.123456789'",
        ntz(9, 2020, 1, 1, 0, 0, 0, 123456789))

      // TIMESTAMP_LTZ: value interpreted in the session time zone (UTC here).
      assertEqual("TIMESTAMP_LTZ '2020-01-01 00:00:00.123456789'",
        ltz(9, 2020, 1, 1, 0, 0, 0, 123456789))

      // TIMESTAMP_LTZ with an explicit zone offset in the literal: the offset takes precedence
      // over the session timezone. '2020-01-01 00:00:00.123456789+05:00' is the instant
      // 2019-12-31 19:00:00.123456789 UTC.
      assertEqual("TIMESTAMP_LTZ '2020-01-01 00:00:00.123456789+05:00'",
        Literal(
          instantToNanosVal(timestampLTZ(2020, 1, 1, 0, 0, 0, 123456789, ZoneOffset.of("+05:00"))),
          TimestampLTZNanosType(9)))

      // Bare TIMESTAMP keyword resolves to LTZ nanos by default (TIMESTAMP_TYPE = LTZ).
      assertEqual("TIMESTAMP '2020-01-01 00:00:00.123456789'",
        ltz(9, 2020, 1, 1, 0, 0, 0, 123456789))

      // Under the NTZ default, bare TIMESTAMP resolves to NTZ nanos, unless the string carries a
      // time-zone offset, which flips it to LTZ nanos.
      withSQLConf(SQLConf.TIMESTAMP_TYPE.key -> TimestampTypes.TIMESTAMP_NTZ.toString) {
        assertEqual("TIMESTAMP '2020-01-01 00:00:00.123456789'",
          ntz(9, 2020, 1, 1, 0, 0, 0, 123456789))
        assertEqual("TIMESTAMP '2020-01-01 00:00:00.123456789+00:00'",
          ltz(9, 2020, 1, 1, 0, 0, 0, 123456789))
      }

      // Boundary values: nanosWithinMicro 0 and 999; pre-epoch (1582) and the max year (9999).
      assertEqual("TIMESTAMP_NTZ '1970-01-01 00:00:00.000000000'",
        ntz(9, 1970, 1, 1, 0, 0, 0, 0))
      assertEqual("TIMESTAMP_NTZ '1970-01-01 00:00:00.000000999'",
        ntz(9, 1970, 1, 1, 0, 0, 0, 999))
      assertEqual("TIMESTAMP_NTZ '1582-10-15 23:59:59.123456789'",
        ntz(9, 1582, 10, 15, 23, 59, 59, 123456789))
      assertEqual("TIMESTAMP_NTZ '9999-12-31 23:59:59.999999999'",
        ntz(9, 9999, 12, 31, 23, 59, 59, 999999999))

      // Exactly 6 fractional digits stays a microsecond literal.
      assertEqual("TIMESTAMP_NTZ '2020-01-01 00:00:00.123456'",
        Literal(LocalDateTime.parse("2020-01-01T00:00:00.123456")))

      // More than 9 fractional digits is rejected.
      checkError(
        exception = parseException("TIMESTAMP_NTZ '2020-01-01 00:00:00.1234567890'"),
        condition = "INVALID_TIMESTAMP_LITERAL_PRECISION",
        parameters = Map("value" -> "'2020-01-01 00:00:00.1234567890'"),
        context = ExpectedContext(
          fragment = "TIMESTAMP_NTZ '2020-01-01 00:00:00.1234567890'",
          start = 0,
          stop = 45))

      // Special values have no fractional part, so nanosLiteralOpt returns None and the
      // existing special-value path handles them, producing plain microsecond literals.
      assertEqual("TIMESTAMP_NTZ 'epoch'", Literal(0L, TimestampNTZType))
    }

    // With the preview flag off, 7-9 digit literals narrow to microseconds (legacy behavior).
    withSQLConf(
      SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "false",
      SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      assertEqual("TIMESTAMP_NTZ '2020-01-01 00:00:00.123456789'",
        Literal(LocalDateTime.parse("2020-01-01T00:00:00.123456")))

      // More than 9 fractional digits is NOT rejected when the flag is off; the strict
      // INVALID_TIMESTAMP_LITERAL_PRECISION validation is intentionally flag-gated, so the
      // literal silently narrows to microseconds via the legacy fall-through path.
      assertEqual("TIMESTAMP_NTZ '2020-01-01 00:00:00.1234567890'",
        Literal(LocalDateTime.parse("2020-01-01T00:00:00.123456")))
    }
  }

  test("date literals") {
    DateTimeTestUtils.outstandingTimezonesIds.foreach { timeZone =>
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> timeZone) {
        assertEval("DATE '2019-01-14'", 17910)
        assertEval("DATE '2019-01'", 17897)
        assertEval("DATE '2019'", 17897)
      }
    }
  }

  test("current date/timestamp/time braceless expressions") {
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true",
      SQLConf.ENFORCE_RESERVED_KEYWORDS.key -> "true") {
      assertEqual("current_date", CurrentDate())
      assertEqual("current_timestamp", CurrentTimestamp())
      assertEqual("current_time", CurrentTime())
      assertEqual("localtime", CurrentTime())
    }

    def testNonAnsiBehavior(): Unit = {
      assertEqual("current_date", UnresolvedAttribute.quoted("current_date"))
      assertEqual("current_timestamp", UnresolvedAttribute.quoted("current_timestamp"))
      assertEqual("current_time", UnresolvedAttribute.quoted("current_time"))
      assertEqual("localtime", UnresolvedAttribute.quoted("localtime"))
    }
    withSQLConf(
      SQLConf.ANSI_ENABLED.key -> "false",
      SQLConf.ENFORCE_RESERVED_KEYWORDS.key -> "true") {
      testNonAnsiBehavior()
    }
    withSQLConf(
      SQLConf.ANSI_ENABLED.key -> "true",
      SQLConf.ENFORCE_RESERVED_KEYWORDS.key -> "false") {
      testNonAnsiBehavior()
    }
  }

  test("SPARK-36736: (NOT) ILIKE (ANY | SOME | ALL) expressions") {
    Seq("any", "some").foreach { quantifier =>
      assertEqual(s"a ilike $quantifier ('FOO%', 'b%')", lower($"a") likeAny("foo%", "b%"))
      assertEqual(s"a not ilike $quantifier ('foo%', 'B%')", lower($"a") notLikeAny("foo%", "b%"))
      assertEqual(s"not (a ilike $quantifier ('FOO%', 'B%'))", !(lower($"a") likeAny("foo%", "b%")))
    }
    assertEqual("a ilike all ('Foo%', 'b%')", lower($"a") likeAll("foo%", "b%"))
    assertEqual("a not ilike all ('foo%', 'B%')", lower($"a") notLikeAll("foo%", "b%"))
    assertEqual("not (a ilike all ('foO%', 'b%'))", !(lower($"a") likeAll("foo%", "b%")))

    Seq("any", "some", "all").foreach { quantifier =>
      checkError(
        exception = parseException(s"a ilike $quantifier()"),
        condition = "INVALID_SQL_SYNTAX.EMPTY_QUANTIFIED_PATTERN",
        parameters = Map.empty,
        context = ExpectedContext(
          fragment = s"ilike $quantifier()",
          start = 2,
          stop = 9 + quantifier.length))
    }
  }

  test("time literals") {
    assertEqual("tIme '12:13:14'", Literal(LocalTime.parse("12:13:14")))
    assertEqual("TIME'23:59:59.999999'", Literal(LocalTime.parse("23:59:59.999999")))

    // ANSI SQL: the literal precision is the number of fractional-second digits. 7-9 digits
    // produce a nanosecond-precision TIME literal; <= 6 digits keep the default precision (6).
    assertEqual(
      "TIME '12:34:56.1234567'",
      Literal.create(LocalTime.parse("12:34:56.123456700"), TimeType(7)))
    assertEqual(
      "TIME '12:34:56.12345678'",
      Literal.create(LocalTime.parse("12:34:56.123456780"), TimeType(8)))
    assertEqual(
      "TIME '23:59:59.999999999'",
      Literal.create(LocalTime.parse("23:59:59.999999999"), TimeType(9)))

    checkError(
      exception = parseException("time '12-13.14'"),
      condition = "INVALID_TYPED_LITERAL",
      sqlState = "42604",
      parameters = Map("valueType" -> "\"TIME\"", "value" -> "'12-13.14'"),
      context = ExpectedContext(
        fragment = "time '12-13.14'",
        start = 0,
        stop = 14))

    // More than 9 fractional-second digits is rejected.
    checkError(
      exception = parseException("TIME '12:34:56.1234567890'"),
      condition = "INVALID_TIME_LITERAL_PRECISION",
      sqlState = "22023",
      parameters = Map("value" -> "'12:34:56.1234567890'"),
      context = ExpectedContext(
        fragment = "TIME '12:34:56.1234567890'",
        start = 0,
        stop = 25))
  }

  test("collate expression origin") {
    val sql = "a COLLATE utf8_lcase"
    val parsed = defaultParser.parseExpression(sql)
    val collation = parsed.collect { case u: UnresolvedCollation => u }
    assert(collation.length == 1)
    val origin = collation.head.origin
    assert(origin.startIndex.isDefined)
    assert(origin.stopIndex.isDefined)
    assert(sql.substring(origin.startIndex.get, origin.stopIndex.get + 1) == "utf8_lcase")
  }
}
