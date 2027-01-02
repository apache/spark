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

package org.apache.spark.sql.catalyst.expressions

import java.nio.charset.StandardCharsets

import org.apache.spark.{SparkFunSuite, SparkRuntimeException}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.expressions.Cast._
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenContext
import org.apache.spark.sql.catalyst.expressions.codegen.GenerateUnsafeProjection
import org.apache.spark.sql.catalyst.optimizer.{ConstantFolding, LikeSimplification}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{IntegerType, StringType}
import org.apache.spark.unsafe.types.UTF8String

/**
 * Unit tests for regular expression (regexp) related SQL expressions.
 */
class RegexpExpressionsSuite extends SparkFunSuite with ExpressionEvalHelper {

  /**
   * Check if a given expression evaluates to an expected output, in case the input is
   * a literal and in case the input is in the form of a row.
   * @tparam A type of input
   * @param mkExpr the expression to test for a given input
   * @param input value that will be used to create the expression, as literal and in the form
   *        of a row
   * @param expected the expected output of the expression
   * @param inputToExpression an implicit conversion from the input type to its corresponding
   *        sql expression
   */
  def checkLiteralRow[A](mkExpr: Expression => Expression, input: A, expected: Any)
    (implicit inputToExpression: A => Expression): Unit = {
    checkEvaluation(mkExpr(input), expected) // check literal input

    val regex = $"a".string.at(0)
    checkEvaluation(mkExpr(regex), expected, create_row(input)) // check row input
  }

  test("LIKE ALL") {
    checkEvaluation(Literal.create(null, StringType).likeAll("%foo%", "%oo"), null)
    checkEvaluation(Literal.create("foo", StringType).likeAll("%foo%", "%oo"), true)
    checkEvaluation(Literal.create("foo", StringType).likeAll("%foo%", "%bar%"), false)
    checkEvaluation(Literal.create("foo", StringType)
      .likeAll("%foo%", Literal.create(null, StringType)), null)
    checkEvaluation(Literal.create("foo", StringType)
      .likeAll(Literal.create(null, StringType), "%foo%"), null)
    checkEvaluation(Literal.create("foo", StringType)
      .likeAll("%feo%", Literal.create(null, StringType)), false)
    checkEvaluation(Literal.create("foo", StringType)
      .likeAll(Literal.create(null, StringType), "%feo%"), false)
    checkEvaluation(Literal.create("foo", StringType).notLikeAll("tee", "%yoo%"), true)
    checkEvaluation(Literal.create("foo", StringType).notLikeAll("%oo%", "%yoo%"), false)
    checkEvaluation(Literal.create("foo", StringType)
      .notLikeAll("%foo%", Literal.create(null, StringType)), false)
    checkEvaluation(Literal.create("foo", StringType)
      .notLikeAll(Literal.create(null, StringType), "%foo%"), false)
    checkEvaluation(Literal.create("foo", StringType)
      .notLikeAll("%yoo%", Literal.create(null, StringType)), null)
    checkEvaluation(Literal.create("foo", StringType)
      .notLikeAll(Literal.create(null, StringType), "%yoo%"), null)
  }

  test("LIKE ANY") {
    checkEvaluation(Literal.create(null, StringType).likeAny("%foo%", "%oo"), null)
    checkEvaluation(Literal.create("foo", StringType).likeAny("%foo%", "%oo"), true)
    checkEvaluation(Literal.create("foo", StringType).likeAny("%foo%", "%bar%"), true)
    checkEvaluation(Literal.create("foo", StringType).likeAny("%fee%", "%bar%"), false)
    checkEvaluation(Literal.create("foo", StringType)
      .likeAny("%foo%", Literal.create(null, StringType)), true)
    checkEvaluation(Literal.create("foo", StringType)
      .likeAny(Literal.create(null, StringType), "%foo%"), true)
    checkEvaluation(Literal.create("foo", StringType)
      .likeAny("%feo%", Literal.create(null, StringType)), null)
    checkEvaluation(Literal.create("foo", StringType)
      .likeAny(Literal.create(null, StringType), "%feo%"), null)
    checkEvaluation(Literal.create("foo", StringType).notLikeAny("tee", "%yoo%"), true)
    checkEvaluation(Literal.create("foo", StringType).notLikeAny("%oo%", "%yoo%"), true)
    checkEvaluation(Literal.create("foo", StringType).notLikeAny("%foo%", "%oo"), false)
    checkEvaluation(Literal.create("foo", StringType)
      .notLikeAny("%foo%", Literal.create(null, StringType)), null)
    checkEvaluation(Literal.create("foo", StringType)
      .notLikeAny(Literal.create(null, StringType), "%foo%"), null)
    checkEvaluation(Literal.create("foo", StringType)
      .notLikeAny("%yoo%", Literal.create(null, StringType)), true)
    checkEvaluation(Literal.create("foo", StringType)
      .notLikeAny(Literal.create(null, StringType), "%yoo%"), true)
  }

  test("LIKE Pattern") {

    // null handling
    checkLiteralRow(Literal.create(null, StringType).like(_), "a", null)
    checkEvaluation(Literal.create("a", StringType).like(Literal.create(null, StringType)), null)
    checkEvaluation(Literal.create(null, StringType).like(Literal.create(null, StringType)), null)
    checkEvaluation(
      Literal.create("a", StringType).like(NonFoldableLiteral.create("a", StringType)), true)
    checkEvaluation(
      Literal.create("a", StringType).like(NonFoldableLiteral.create(null, StringType)), null)
    checkEvaluation(
      Literal.create(null, StringType).like(NonFoldableLiteral.create("a", StringType)), null)
    checkEvaluation(
      Literal.create(null, StringType).like(NonFoldableLiteral.create(null, StringType)), null)

    // simple patterns
    checkLiteralRow("abdef" like _, "abdef", true)
    checkLiteralRow("a_%b" like _, "a\\__b", true)
    checkLiteralRow("addb" like _, "a_%b", true)
    checkLiteralRow("addb" like _, "a\\__b", false)
    checkLiteralRow("addb" like _, "a%\\%b", false)
    checkLiteralRow("a_%b" like _, "a%\\%b", true)
    checkLiteralRow("addb" like _, "a%", true)
    checkLiteralRow("addb" like _, "**", false)
    checkLiteralRow("abc" like _, "a%", true)
    checkLiteralRow("abc"  like _, "b%", false)
    checkLiteralRow("abc"  like _, "bc%", false)
    checkLiteralRow("a\nb" like _, "a_b", true)
    checkLiteralRow("ab" like _, "a%b", true)
    checkLiteralRow("a\nb" like _, "a%b", true)

    // empty input
    checkLiteralRow("" like _, "", true)
    checkLiteralRow("a" like _, "", false)
    checkLiteralRow("" like _, "a", false)

    // SI-17647 double-escaping backslash
    checkLiteralRow("""\\\\""" like _, """%\\%""", true)
    checkLiteralRow("""%%""" like _, """%%""", true)
    checkLiteralRow("""\__""" like _, """\\\__""", true)
    checkLiteralRow("""\\\__""" like _, """%\\%\%""", false)
    checkLiteralRow("""_\\\%""" like _, """%\\""", false)

    // unicode
    // scalastyle:off nonascii
    checkLiteralRow("a\u20ACa" like _, "_\u20AC_", true)
    checkLiteralRow("a€a" like _, "_€_", true)
    checkLiteralRow("a€a" like _, "_\u20AC_", true)
    checkLiteralRow("a\u20ACa" like _, "_€_", true)
    // scalastyle:on nonascii

    // multi-byte UTF-8 characters
    // scalastyle:off nonascii
    checkLiteralRow("😀😇🥑" like _, "%🥑", true)
    checkLiteralRow("😀😇🥑" like _, "😀%", true)
    checkLiteralRow("😀😇🥑" like _, "😀_🥑", true)
    checkLiteralRow("😀" like _, "😀", true)
    checkLiteralRow("😀" like _, "_", true)
    checkLiteralRow("😀😇🥑" like _, "___", true)
    checkLiteralRow("😀😇🥑" like _, "__", false)
    checkLiteralRow("😀😇🥑" like _, "____", false)
    checkLiteralRow("a😀b" like _, "a_b", true)
    checkLiteralRow("😀😇🥑" like _, "😀😇🥑", true)
    checkLiteralRow("😀😇🥑" like _, "😀😇🥒", false)
    checkLiteralRow("😀🥑" like _, "😀%🥑", true)
    checkLiteralRow("😀abc🥑" like _, "😀%🥑", true)
    checkLiteralRow("😀😇🥑" like _, "😀%🥑", true)
    checkLiteralRow("🥑" like _, "😀%🥑", false)
    // scalastyle:on nonascii

    // invalid escaping
    checkError(
      exception = intercept[AnalysisException] {
        evaluateWithoutCodegen("""a""" like """\a""")
      },
      condition = "INVALID_FORMAT.ESC_IN_THE_MIDDLE",
      parameters = Map("format" -> """'\\a'""", "char" -> "'a'"))
    checkError(
      exception = intercept[AnalysisException] {
        evaluateWithoutCodegen("""a""" like """a\""")
      },
      condition = "INVALID_FORMAT.ESC_AT_THE_END",
      parameters = Map("format" -> """'a\\'"""))

    // case
    checkLiteralRow("A" like _, "a%", false)
    checkLiteralRow("a" like _, "A%", false)
    checkLiteralRow("AaA" like _, "_a_", true)

    // example
    checkLiteralRow("""%SystemDrive%\Users\John""" like _, """\%SystemDrive\%\\Users%""", true)
  }

  Seq('/', '#', '\"').foreach { escapeChar =>
    test(s"LIKE Pattern ESCAPE '$escapeChar'") {
      // null handling
      checkLiteralRow(Literal.create(null, StringType).like(_, escapeChar), "a", null)
      checkEvaluation(
        Literal.create("a", StringType).like(Literal.create(null, StringType), escapeChar), null)
      checkEvaluation(
        Literal.create(null, StringType).like(Literal.create(null, StringType), escapeChar), null)
      checkEvaluation(Literal.create("a", StringType).like(
        NonFoldableLiteral.create("a", StringType), escapeChar), true)
      checkEvaluation(Literal.create("a", StringType).like(
        NonFoldableLiteral.create(null, StringType), escapeChar), null)
      checkEvaluation(Literal.create(null, StringType).like(
        NonFoldableLiteral.create("a", StringType), escapeChar), null)
      checkEvaluation(Literal.create(null, StringType).like(
        NonFoldableLiteral.create(null, StringType), escapeChar), null)

      // simple patterns
      checkLiteralRow("abdef" like(_, escapeChar), "abdef", true)
      checkLiteralRow("a_%b" like(_, escapeChar), s"a${escapeChar}__b", true)
      checkLiteralRow("addb" like(_, escapeChar), "a_%b", true)
      checkLiteralRow("addb" like(_, escapeChar), s"a${escapeChar}__b", false)
      checkLiteralRow("addb" like(_, escapeChar), s"a%$escapeChar%b", false)
      checkLiteralRow("a_%b" like(_, escapeChar), s"a%$escapeChar%b", true)
      checkLiteralRow("addb" like(_, escapeChar), "a%", true)
      checkLiteralRow("addb" like(_, escapeChar), "**", false)
      checkLiteralRow("abc" like(_, escapeChar), "a%", true)
      checkLiteralRow("abc"  like(_, escapeChar), "b%", false)
      checkLiteralRow("abc"  like(_, escapeChar), "bc%", false)
      checkLiteralRow("a\nb" like(_, escapeChar), "a_b", true)
      checkLiteralRow("ab" like(_, escapeChar), "a%b", true)
      checkLiteralRow("a\nb" like(_, escapeChar), "a%b", true)

      // empty input
      checkLiteralRow("" like(_, escapeChar), "", true)
      checkLiteralRow("a" like(_, escapeChar), "", false)
      checkLiteralRow("" like(_, escapeChar), "a", false)

      // SI-17647 double-escaping backslash
      checkLiteralRow(s"""$escapeChar$escapeChar$escapeChar$escapeChar""" like(_, escapeChar),
        s"""%$escapeChar$escapeChar%""", true)
      checkLiteralRow("""%%""" like(_, escapeChar), """%%""", true)
      checkLiteralRow(s"""${escapeChar}__""" like(_, escapeChar),
        s"""$escapeChar$escapeChar${escapeChar}__""", true)
      checkLiteralRow(s"""$escapeChar$escapeChar${escapeChar}__""" like(_, escapeChar),
        s"""%$escapeChar$escapeChar%$escapeChar%""", false)
      checkLiteralRow(s"""_$escapeChar$escapeChar$escapeChar%""" like(_, escapeChar),
        s"""%$escapeChar${escapeChar}""", false)

      // unicode
      // scalastyle:off nonascii
      checkLiteralRow("a\u20ACa" like(_, escapeChar), "_\u20AC_", true)
      checkLiteralRow("a€a" like(_, escapeChar), "_€_", true)
      checkLiteralRow("a€a" like(_, escapeChar), "_\u20AC_", true)
      checkLiteralRow("a\u20ACa" like(_, escapeChar), "_€_", true)
      // scalastyle:on nonascii

      // invalid escaping
      checkError(
        exception = intercept[AnalysisException] {
          evaluateWithoutCodegen("""a""" like(s"""${escapeChar}a""", escapeChar))
        },
        condition = "INVALID_FORMAT.ESC_IN_THE_MIDDLE",
        parameters = Map("format" -> s"'${escapeChar}a'", "char" -> "'a'"))

      // case
      checkLiteralRow("A" like(_, escapeChar), "a%", false)
      checkLiteralRow("a" like(_, escapeChar), "A%", false)
      checkLiteralRow("AaA" like(_, escapeChar), "_a_", true)

      // example
      checkLiteralRow(s"""%SystemDrive%${escapeChar}Users${escapeChar}John""" like(_, escapeChar),
        s"""$escapeChar%SystemDrive$escapeChar%$escapeChar${escapeChar}Users%""", true)
    }
  }

  test("SPARK-59354: LIKE with a foldable pattern checks the UTF-8 byte length of the input") {
    val str = $"s".string.at(0)
    // Checks a foldable pattern, which has byte-length bounds, against the expected result and
    // against the same pattern when it is not foldable, which has none. `LikeSimplification`
    // would replace some of the patterns with a comparison of bytes.
    def checkLike(input: Any, pattern: String, expected: Any, escapeChar: Char = '\\'): Unit = {
      val row = create_row(input match {
        case bytes: Array[Byte] => UTF8String.fromBytes(bytes)
        case other => other
      })
      withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> LikeSimplification.ruleName) {
        checkEvaluation(Like(str, Literal.create(pattern, StringType), escapeChar), expected, row)
      }
      val dynamic = Like(str, NonFoldableLiteral.create(pattern, StringType), escapeChar)
      assert(evaluateWithoutCodegen(dynamic, row) == expected)
    }
    def cp(codePoint: Int): String = new String(Character.toChars(codePoint))
    val twoBytes = cp(0xE9)
    val threeBytes = cp(0x20AC)
    val fourBytes = cp(0x1F600)

    // 'a_b' matches 3 to 6 bytes.
    checkLike("ab", "a_b", false)
    checkLike("axb", "a_b", true)
    checkLike(s"a${twoBytes}b", "a_b", true)
    checkLike(s"a${threeBytes}b", "a_b", true)
    checkLike(s"a${fourBytes}b", "a_b", true)
    checkLike(s"a${fourBytes}xb", "a_b", false)
    checkLike("axxb", "a_b", false)
    checkLike("a" * 50 + "b" * 50, "a_b", false)
    // '__' matches 2 to 8 bytes, but only 2 code points.
    checkLike("a", "__", false)
    checkLike("ab", "__", true)
    checkLike(fourBytes, "__", false)
    checkLike(fourBytes * 2, "__", true)
    checkLike(fourBytes * 2 + "a", "__", false)
    // A literal matches its own UTF-8 encoding: '_' + 3 bytes matches 4 to 7 bytes.
    checkLike(threeBytes, s"_$threeBytes", false)
    checkLike(s"a$threeBytes", s"_$threeBytes", true)
    checkLike(s"$fourBytes$threeBytes", s"_$threeBytes", true)
    checkLike(s"ab$threeBytes", s"_$threeBytes", false)
    checkLike(fourBytes, fourBytes, true)
    checkLike("abcd", fourBytes, false)
    checkLike(s"$twoBytes$twoBytes", s"$twoBytes$twoBytes", true)
    checkLike(s"$twoBytes$twoBytes", s"$twoBytes", false)

    // A '%' removes the upper bound but keeps the lower one: 'a%b_' matches at least 3 bytes.
    checkLike("ab", "a%b_", false)
    checkLike("abx", "a%b_", true)
    checkLike("a" + "x" * 100 + "bx", "a%b_", true)
    checkLike("a" + fourBytes * 100 + "b" + fourBytes, "a%b_", true)
    checkLike("prefix", "prefix_0123456789%", false)
    checkLike("prefix_012345678", "prefix_0123456789%", false)
    checkLike("prefix_0123456789", "prefix_0123456789%", true)
    checkLike("prefix.0123456789xyz", "prefix_0123456789%", true)

    // Empty input and empty pattern.
    checkLike("", "", true)
    checkLike("a", "", false)
    checkLike("", "_", false)
    checkLike("", "%", true)
    checkLike("", "%%", true)
    checkLike("a" * 100, "%", true)

    // An escaped wildcard is a literal, and does not remove the upper bound.
    checkLike("_", "\\_", true)
    checkLike("a", "\\_", false)
    checkLike("__", "\\_", false)
    checkLike("%", "\\%", true)
    checkLike("", "\\%", false)
    checkLike("%%", "\\%", false)
    checkLike("\\", "\\\\", true)
    checkLike("\\\\", "\\\\", false)
    checkLike("a_%\\b", "a\\_\\%\\\\_", true)
    checkLike("a_%\\bc", "a\\_\\%\\\\_", false)
    // A custom escape character, including a wildcard.
    checkLike("_", "/_", true, '/')
    checkLike("__", "/_", false, '/')
    checkLike("/a", "//_", true, '/')
    checkLike("_", "__", true, '_')
    checkLike("a", "__", false, '_')
    checkLike("__", "__", false, '_')
    checkLike("a%", "a_%", true, '_')
    checkLike("a%b", "a_%", false, '_')
    checkLike("ab", "a%", true, '_')
    checkLike("%", "%%", true, '%')
    checkLike("%%", "%%", false, '%')
    checkLike("_x", "%_x", true, '%')
    checkLike("ax", "%_x", false, '%')
    checkLike("_xx", "%_x", false, '%')
    val nul = 0.toChar
    checkLike("abc", s"a${nul}_c", false, nul)
    checkLike("a_c", s"a${nul}_c", true, nul)
    checkLike("abbc", "a_c", false, nul)

    // U+FFFD also matches the invalid bytes that decode to it.
    val replacement = 0xFFFD.toChar.toString
    checkLike(Array(0xFF.toByte), replacement, true)
    checkLike(Array(0xF0, 0x90, 0x80).map(_.toByte), replacement, true)
    checkLike(Array(0xEF, 0xBF, 0xBD).map(_.toByte), replacement, true)
    checkLike(Array(0xFF, 0xFF).map(_.toByte), replacement, false)
    checkLike(Array('a', 0xFF, 'b').map(_.toByte), s"a${replacement}b", true)
    checkLike(Array('a', 0xFF, 'b').map(_.toByte), "a_b", true)
    checkLike(Array(0xFF.toByte), "_", true)
    checkLike("ab", replacement, false)

    // Null input and null pattern.
    checkEvaluation(Like(str, Literal("a_b"), '\\'), null, create_row(null))
    checkEvaluation(Like(str, Literal.create(null, StringType), '\\'), null, create_row("abc"))

    // A pattern that is not foldable.
    val dynamic = Like(str, $"p".string.at(1), '\\')
    checkEvaluation(dynamic, true, create_row("axb", "a_b"))
    checkEvaluation(dynamic, false, create_row("axxb", "a_b"))
    checkEvaluation(dynamic, false, create_row("ab", "a_b"))
    checkEvaluation(dynamic, null, create_row("ab", null))

    // A nondeterministic input is evaluated once.
    Seq(0L, 1L, 2L, 3L, 5L, 8L, 13L).foreach { seed =>
      val digits = Cast(Floor(Multiply(Rand(seed), Literal(1000.0))), StringType)
      val value = evaluateWithoutCodegen(digits).toString
      checkEvaluation(Like(digits, Literal("__"), '\\'), value.length == 2)
      checkEvaluation(Like(digits, Literal("_%"), '\\'), true)
    }
  }

  test("SPARK-59354: LIKE with an invalid escape fails regardless of the input length") {
    val str = $"s".string.at(0)
    Seq("", "a" * 100).foreach { input =>
      checkErrorInExpression[AnalysisException](
        Like(str, Literal("a\\"), '\\'), create_row(input), "INVALID_FORMAT.ESC_AT_THE_END",
        Map("format" -> """'a\\'"""))
      checkErrorInExpression[AnalysisException](
        Like(str, Literal("_\\a"), '\\'), create_row(input), "INVALID_FORMAT.ESC_IN_THE_MIDDLE",
        Map("format" -> """'_\\a'""", "char" -> "'a'"))
      checkErrorInExpression[AnalysisException](
        Like(str, Literal("a_"), '_'), create_row(input), "INVALID_FORMAT.ESC_AT_THE_END",
        Map("format" -> "'a_'"))
      checkErrorInExpression[AnalysisException](
        Like(str, Literal("_a"), '_'), create_row(input), "INVALID_FORMAT.ESC_IN_THE_MIDDLE",
        Map("format" -> "'_a'", "char" -> "'a'"))
    }
  }

  test("SPARK-59354: LIKE generates only the byte-length checks that a pattern needs") {
    val str = $"s".string.at(0)
    def genCode(pattern: Expression): String =
      Like(str, pattern, '\\').genCode(new CodegenContext).code.toString
    val bounded = genCode(Literal("a_b"))
    assert(bounded.contains(".numBytes() >= 3") && bounded.contains(".numBytes() <= 6"))
    val noUpperBound = genCode(Literal("a_b%"))
    assert(noUpperBound.contains(".numBytes() >= 3") && !noUpperBound.contains("<="))
    val empty = genCode(Literal(""))
    assert(empty.contains(".numBytes() <= 0") && !empty.contains(">="))
    Seq(genCode(Literal("%")), genCode($"p".string.at(1))).foreach { code =>
      assert(!code.contains("numBytes()") && code.contains(".matches()"))
    }
  }

  test("RLIKE Regular Expression") {
    checkLiteralRow(Literal.create(null, StringType) rlike _, "abdef", null)
    checkEvaluation("abdef" rlike Literal.create(null, StringType), null)
    checkEvaluation(Literal.create(null, StringType) rlike Literal.create(null, StringType), null)
    checkEvaluation("abdef" rlike NonFoldableLiteral.create("abdef", StringType), true)
    checkEvaluation("abdef" rlike NonFoldableLiteral.create(null, StringType), null)
    checkEvaluation(
      Literal.create(null, StringType) rlike NonFoldableLiteral.create("abdef", StringType), null)
    checkEvaluation(
      Literal.create(null, StringType) rlike NonFoldableLiteral.create(null, StringType), null)

    checkLiteralRow("abdef" rlike _, "abdef", true)
    checkLiteralRow("abbbbc" rlike _, "a.*c", true)

    checkLiteralRow("fofo" rlike _, "^fo", true)
    checkLiteralRow("fo\no" rlike _, "^fo\no$", true)
    checkLiteralRow("Bn" rlike _, "^Ba*n", true)
    checkLiteralRow("afofo" rlike _, "fo", true)
    checkLiteralRow("afofo" rlike _, "^fo", false)
    checkLiteralRow("Baan" rlike _, "^Ba?n", false)
    checkLiteralRow("axe" rlike _, "pi|apa", false)
    checkLiteralRow("pip" rlike _, "^(pi)*$", false)

    checkLiteralRow("abc"  rlike _, "^ab", true)
    checkLiteralRow("abc"  rlike _, "^bc", false)
    checkLiteralRow("abc"  rlike _, "^ab", true)
    checkLiteralRow("abc"  rlike _, "^bc", false)
    checkError(
      exception = intercept[SparkRuntimeException] {
        evaluateWithoutCodegen("abbbbc" rlike "**")
      },
      condition = "INVALID_PARAMETER_VALUE.PATTERN",
      parameters = Map(
        "parameter" -> toSQLId("regexp"),
        "functionName" -> toSQLId("rlike"),
        "value" -> "'**'")
    )
    checkError(
      exception = intercept[SparkRuntimeException] {
        val regex = $"a".string.at(0)
        evaluateWithoutCodegen("abbbbc" rlike regex, create_row("**"))
      },
      condition = "INVALID_PARAMETER_VALUE.PATTERN",
      parameters = Map(
        "parameter" -> toSQLId("regexp"),
        "functionName" -> toSQLId("rlike"),
        "value" -> "'**'")
    )
  }

  test("RegexReplace") {
    val row1 = create_row("100-200", "(\\d+)", "num")
    val row2 = create_row("100-200", "(\\d+)", "###")
    val row3 = create_row("100-200", "(-)", "###")
    val row4 = create_row(null, "(\\d+)", "###")
    val row5 = create_row("100-200", null, "###")
    val row6 = create_row("100-200", "(-)", null)
    val row7 = create_row("", "^$", "<empty string>")

    val s = $"s".string.at(0)
    val p = $"p".string.at(1)
    val r = $"r".string.at(2)

    val expr = RegExpReplace(s, p, r)
    checkEvaluation(expr, "num-num", row1)
    checkEvaluation(expr, "###-###", row2)
    checkEvaluation(expr, "100###200", row3)
    checkEvaluation(expr, null, row4)
    checkEvaluation(expr, null, row5)
    checkEvaluation(expr, null, row6)
    checkEvaluation(expr, "<empty string>", row7)
    // test position
    val exprWithPos = RegExpReplace(s, p, r, 4)
    checkEvaluation(exprWithPos, "100-num", row1)
    checkEvaluation(exprWithPos, "100-###", row2)
    checkEvaluation(exprWithPos, "100###200", row3)
    checkEvaluation(exprWithPos, null, row4)
    checkEvaluation(exprWithPos, null, row5)
    checkEvaluation(exprWithPos, null, row6)
    checkEvaluation(exprWithPos, "", row7)
    val exprWithLargePos = RegExpReplace(s, p, r, 7)
    checkEvaluation(exprWithLargePos, "100-20num", row1)
    checkEvaluation(exprWithLargePos, "100-20###", row2)
    val exprWithExceedLength = RegExpReplace(s, p, r, 8)
    checkEvaluation(exprWithExceedLength, "100-200", row1)
    checkEvaluation(exprWithExceedLength, "100-200", row2)

    val nonNullExpr = RegExpReplace(Literal("100-200"), Literal("(\\d+)"), Literal("num"))
    checkEvaluation(nonNullExpr, "num-num", row1)

    // A replacement that references a non-existent group makes the replace fail.
    checkErrorInExpression[SparkRuntimeException](
      expr,
      create_row("100-200", "(\\d+)", "$2"),
      "INVALID_REGEXP_REPLACE",
      Map(
        "source" -> "100-200",
        "pattern" -> "(\\d+)",
        "replacement" -> "$2",
        "position" -> "1"))

    // Test escaping of arguments
    GenerateUnsafeProjection.generate(
      RegExpReplace(Literal("\"quote"), Literal("\"quote"), Literal("\"quote")) :: Nil)
  }

  test("SPARK-57932: regexp_replace position is a code-point position for supplementary chars") {
    // scalastyle:off nonascii
    checkEvaluation(
      RegExpReplace(Literal("😀aXa"), Literal("a"), Literal("Z"), Literal(3)),
      "😀aXZ")
    checkEvaluation(
      RegExpReplace(Literal("😀😀"), Literal("😀"),
        Literal("Z"), Literal(3)),
      "😀😀")
    // Position beyond the string length: nothing is replaced.
    checkEvaluation(
      RegExpReplace(Literal("😀a"), Literal("a"), Literal("Z"), Literal(4)),
      "😀a")
    // Position at the last code-point.
    checkEvaluation(
      RegExpReplace(Literal("a😀b"), Literal("b"), Literal("Z"), Literal(3)),
      "a😀Z")
    // scalastyle:on nonascii
  }

  private def fromHex(hex: String): UTF8String =
    UTF8String.fromBytes(hex.grouped(2).map(Integer.parseInt(_, 16).toByte).toArray)

  test("regexp_replace keeps invalid UTF-8 bytes outside the matches") {
    val s = $"s".string.at(0)
    def check(source: String, regexp: String, rep: String, expected: String, pos: Int = 1): Unit =
      checkEvaluation(
        RegExpReplace(s, Literal(regexp), Literal(rep), Literal(pos)),
        fromHex(expected),
        create_row(fromHex(source)))

    // Invalid bytes before, between and after the matches.
    check("E92020" + "61E820" + "62FF", "\\s+", " ", "E920" + "61E820" + "62FF")
    check("4A6F73E9202050E972657A", "\\s+", " ", "4A6F73E92050E972657A")
    check("4A6F73E82050E872657A", "\\s+", " ", "4A6F73E82050E872657A")
    // No match.
    check("4A6F73E9", "x", "y", "4A6F73E9")
    // Position out of range, and a position after invalid bytes.
    check("4A6F73E9", "J", "y", "4A6F73E9", pos = 6)
    check("E96161", "a", "b", "E96162", pos = 3)
    // Truncated multi-byte sequences next to a match.
    check("61E9802D62", "-", "_", "61E9805F62")
    check("2DE980", "-", "_", "5FE980")
    check("F09F982D", "-", "_", "F09F985F")
    // An encoded surrogate, which the UTF-8 decoder reads as one ill-formed subsequence.
    check("EDA0802D", "-", "_", "EDA0805F")
    check("2DEDA0", "-", "_", "5FEDA0")
    // A valid supplementary character, an encoded U+FFFD and an invalid byte.
    check("F09F9880EFBFBDE92D", "-", "_", "F09F9880EFBFBDE95F")
    // Valid UTF-8 with an encoded U+FFFD next to a match.
    check("EFBFBD2D61", "-", "_", "EFBFBD5F61")
    // Invalid bytes inside a match are replaced with the replacement text; each ill-formed
    // subsequence matches as one U+FFFD.
    check("61E962", "a.b", "X", "58")
    check("E98061", "^.a$", "X", "58")
    check("E961", "\\x{FFFD}", "?", "3F61")
    // Group references keep the bytes they capture, including from a lookbehind.
    check("61E962", "a(.)b", "[$1]", "5BE95D")
    check("61E962", "a(?<x>.)b", "${x}", "E9")
    check("61E962", "a(.)b", "\\$1$10", "2431E930")
    // With ten groups, $10 references the tenth group, and $11 references group 1 followed by a
    // literal 1.
    check("616263646566676869E9", "(a)(b)(c)(d)(e)(f)(g)(h)(i)(.)", "[$10]", "5BE95D")
    check("616263646566676869E9", "(a)(b)(c)(d)(e)(f)(g)(h)(i)(.)", "[$11]", "5B61315D")
    check("E961", "(?<=(.))a", "$1", "E9E9")
    check("E961", "(x)?a", "[$1]", "E95B5D")
    // A match boundary can split a surrogate pair, e.g. after an empty match. As for valid UTF-8
    // input, the two chars of a split pair rejoin when they end up next to each other, in order,
    // and otherwise each becomes '?'.
    check("F09F9880E9", "(?=.)", "", "F09F9880E9")
    check("F09F9880E9", "^|(.)", "$1", "F09F9880E9")
    check("F09F988061", "^|.", "X", "583F5858")
    check("F09F9880E9", "^|.", "X", "583F5858")
    check("F09F9880E9", "^|(.)", "[$1]", "5B5D3F5B3F5D5BE95D")
    check("F09F9880E9", "", "-", "2D3F2D3F2DE92D")
    check("E9F09F9880E8", "", "-", "2DE92D3F2D3F2DE82D")
    check("F09F988061", "(?=.)", "-", "2D3F2D3F2D61")
    check("F09F9880E9", "(?=.)", "-", "2D3F2D3F2DE9")
    // A complete supplementary character next to invalid bytes and empty matches.
    check("F09F9880E9", "(?=\\x{FFFD})", "-", "F09F98802DE9")
    check("E9F09F9880", "\\b|$", "-", "E9F09F98802D")

    // An invalid replacement fails as for valid UTF-8 input, with the decoded input as the source.
    Seq("$3", "${nosuch}", "\\").foreach { rep =>
      checkErrorInExpression[SparkRuntimeException](
        RegExpReplace(s, Literal("a(.)b"), Literal(rep)),
        create_row(fromHex("61E962")),
        "INVALID_REGEXP_REPLACE",
        Map(
          "source" -> fromHex("61E962").toString,
          "pattern" -> "a(.)b",
          "replacement" -> rep,
          "position" -> "1"))
    }
  }

  test("regexp_replace maps every ill-formed UTF-8 subsequence to its own bytes") {
    // Prefixes every code point with a 0x01 marker. Splitting the result at the markers must
    // give the input split into the bytes of each code point of the decoded input.
    val alphabet = Seq(0x41, 0x80, 0x8F, 0x90, 0x9F, 0xA0, 0xBF, 0xC0, 0xC2, 0xDF, 0xE0, 0xE1,
      0xED, 0xEF, 0xF0, 0xF4, 0xF5, 0xFF).map(_.toByte)
    def sequences(length: Int): Iterator[Seq[Byte]] = if (length == 0) {
      Iterator(Seq.empty)
    } else {
      sequences(length - 1).flatMap(prefix => alphabet.map(prefix :+ _))
    }
    val expr = RegExpReplace($"s".string.at(0), Literal("(?s)."), Literal("\u0001$0"))
    (1 to 4).iterator.flatMap(sequences).foreach { input =>
      val source = UTF8String.fromBytes(input.toArray)
      val result = expr.eval(create_row(source)).asInstanceOf[UTF8String].getBytes
      val pieces = new String(result, StandardCharsets.ISO_8859_1).split("\u0001", -1).drop(1)
        .map(_.getBytes(StandardCharsets.ISO_8859_1))
      val codePoints = source.toString.codePoints().toArray.map(Character.toString)
      val clue = input.map("%02X".format(_)).mkString
      assert(pieces.flatten.toSeq == input, clue)
      assert(pieces.map(new String(_, StandardCharsets.UTF_8)).toSeq == codePoints.toSeq, clue)
    }
  }

  test("split and the regexp_extract functions keep invalid UTF-8 bytes in the text they return") {
    val s = $"s".string.at(0)
    def check(expr: Expression, source: String, expected: Any): Unit =
      checkEvaluation(expr, expected, create_row(fromHex(source)))
    def split(regex: String, limit: Int): Expression =
      StringSplit(s, Literal(regex), Literal(limit))

    // Two distinct values whose pieces differ only in invalid bytes give distinct pieces.
    check(split("\\s+", -1), "4A6F73E9202050E972657A",
      Seq("4A6F73E9", "50E972657A").map(fromHex))
    check(split("\\s+", -1), "4A6F73E82050E872657A",
      Seq("4A6F73E8", "50E872657A").map(fromHex))
    // The pieces are those of String.split on the decoded string: with a positive limit, with
    // trailing empty pieces, with no leading empty piece for a zero-width match at the start, and
    // with no match.
    check(split(",", 2), "E92CE82CFF", Seq("E9", "E82CFF").map(fromHex))
    check(split(",", 1), "E92CE8", Seq(fromHex("E92CE8")))
    check(split(",", 0), "E92C2C", Seq("E9", "", "").map(fromHex))
    check(split("(?=\\x{FFFD})", -1), "E961E8", Seq("E961", "E8").map(fromHex))
    check(split(",", -1), "E9E8", Seq(fromHex("E9E8")))
    // A piece boundary that splits a surrogate pair makes each of its chars '?', as for valid
    // UTF-8 input.
    check(split("(?=.)", -1), "F09F9880E9", Seq("3F", "3F", "E9").map(fromHex))
    check(split("(?=.)", -1), "F09F988061", Seq("3F", "3F", "61").map(fromHex))

    check(RegExpExtract(s, Literal("a(.)b"), Literal(1)), "61E962", fromHex("E9"))
    // Groups with ill-formed input followed by a supplementary character or more ill-formed input.
    check(RegExpExtract(s, Literal("a(.)b"), Literal(1)), "61E962F09F9880E980FF", fromHex("E9"))
    check(RegExpExtract(s, Literal("a(.)b(..)"), Literal(2)), "61E962F09F9880E980FF",
      fromHex("F09F9880E980"))
    check(RegExpExtract(s, Literal("(\\S+)"), Literal(1)), "4A6F73E9202050E972657A",
      fromHex("4A6F73E9"))
    check(RegExpExtract(s, Literal("(.)(.)"), Literal(2)), "E961", fromHex("61"))
    check(RegExpExtract(s, Literal("(x)?a"), Literal(1)), "E961", fromHex(""))
    check(RegExpExtractAll(s, Literal("a(.)b"), Literal(1)), "61E96261E862",
      Seq("E9", "E8").map(fromHex))
    // A group that starts inside a surrogate pair makes its first char '?', as for valid UTF-8
    // input.
    check(RegExpExtractAll(s, Literal("(?=(.+))"), Literal(1)), "F09F9880E9",
      Seq("F09F9880E9", "3FE9", "E9").map(fromHex))
    check(RegExpExtractAll(s, Literal("(?=(.+))"), Literal(1)), "F09F988061",
      Seq("F09F988061", "3F61", "61").map(fromHex))
    // The NullIf that regexp_substr is replaced with needs its common expression inlined to be
    // evaluated outside of a query.
    withSQLConf(SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> "true") {
      check(RegExpSubStr(s, Literal("\\S+")), "4A6F73E92050E8", fromHex("4A6F73E9"))
    }
  }

  test("SPARK-22570: RegExpReplace should not create a lot of global variables") {
    val ctx = new CodegenContext
    RegExpReplace(Literal("100"), Literal("(\\d+)"), Literal("num")).genCode(ctx)
    // four global variables (lastRegex, pattern, lastReplacement, and lastReplacementInUTF8)
    // are always required, which are allocated in type-based global array
    assert(ctx.inlinedMutableStates.length == 0)
    assert(ctx.mutableStateInitCode.length == 4)
  }

  test("RegexExtract") {
    val row1 = create_row("100-200", "(\\d+)-(\\d+)", 1)
    val row2 = create_row("100-200", "(\\d+)-(\\d+)", 2)
    val row3 = create_row("100-200", "(\\d+).*", 1)
    val row4 = create_row("100-200", "([a-z])", 1)
    val row5 = create_row(null, "([a-z])", 1)
    val row6 = create_row("100-200", null, 1)
    val row7 = create_row("100-200", "([a-z])", null)

    val s = $"s".string.at(0)
    val p = $"p".string.at(1)
    val r = $"r".int.at(2)

    val expr = RegExpExtract(s, p, r)
    checkEvaluation(expr, "100", row1)
    checkEvaluation(expr, "200", row2)
    checkEvaluation(expr, "100", row3)
    checkEvaluation(expr, "", row4) // will not match anything, empty string get
    checkEvaluation(expr, null, row5)
    checkEvaluation(expr, null, row6)
    checkEvaluation(expr, null, row7)

    val expr1 = new RegExpExtract(s, p)
    checkEvaluation(expr1, "100", row1)

    val nonNullExpr = RegExpExtract(Literal("100-200"), Literal("(\\d+)-(\\d+)"), Literal(1))
    checkEvaluation(nonNullExpr, "100", row1)

    // invalid group index
    val row8 = create_row("100-200", "(\\d+)-(\\d+)", 3)
    val row9 = create_row("100-200", "(\\d+).*", 2)
    val row10 = create_row("100-200", "\\d+", 1)
    val row11 = create_row("100-200", "(\\d+)-(\\d+)", -1)
    val row12 = create_row("100-200", "\\d+", -1)

    checkErrorInExpression[SparkRuntimeException](
      expr,
      row8,
      "INVALID_PARAMETER_VALUE.REGEX_GROUP_INDEX",
      Map("parameter" -> "`idx`",
        "functionName" -> "`regexp_extract`",
        "groupCount" -> "2",
        "groupIndex" -> "3"
      )
    )
    checkErrorInExpression[SparkRuntimeException](
      expr,
      row9,
      "INVALID_PARAMETER_VALUE.REGEX_GROUP_INDEX",
      Map("parameter" -> "`idx`",
        "functionName" -> "`regexp_extract`",
        "groupCount" -> "1",
        "groupIndex" -> "2"
      )
    )
    checkErrorInExpression[SparkRuntimeException](
      expr,
      row10,
      "INVALID_PARAMETER_VALUE.REGEX_GROUP_INDEX",
      Map("parameter" -> "`idx`",
        "functionName" -> "`regexp_extract`",
        "groupCount" -> "0",
        "groupIndex" -> "1"
      )
    )
    checkErrorInExpression[SparkRuntimeException](
      expr,
      row11,
      "INVALID_PARAMETER_VALUE.REGEX_GROUP_INDEX",
      Map("parameter" -> "`idx`",
        "functionName" -> "`regexp_extract`",
        "groupCount" -> "2",
        "groupIndex" -> "-1"
      )
    )
    checkErrorInExpression[SparkRuntimeException](
      expr,
      row12,
      "INVALID_PARAMETER_VALUE.REGEX_GROUP_INDEX",
      Map("parameter" -> "`idx`",
        "functionName" -> "`regexp_extract`",
        "groupCount" -> "0",
        "groupIndex" -> "-1"
      )
    )
    // Test escaping of arguments
    GenerateUnsafeProjection.generate(
      RegExpExtract(Literal("\"quote"), Literal("\"quote"), Literal(1)) :: Nil)
  }

  test("RegexExtractAll") {
    val row1 = create_row("100-200,300-400,500-600", "(\\d+)-(\\d+)", 0)
    val row2 = create_row("100-200,300-400,500-600", "(\\d+)-(\\d+)", 1)
    val row3 = create_row("100-200,300-400,500-600", "(\\d+)-(\\d+)", 2)
    val row4 = create_row("100-200,300-400,500-600", "(\\d+).*", 1)
    val row5 = create_row("100-200,300-400,500-600", "([a-z])", 1)
    val row6 = create_row(null, "([a-z])", 1)
    val row7 = create_row("100-200,300-400,500-600", null, 1)
    val row8 = create_row("100-200,300-400,500-600", "([a-z])", null)

    val s = $"s".string.at(0)
    val p = $"p".string.at(1)
    val r = $"r".int.at(2)

    val expr = RegExpExtractAll(s, p, r)
    checkEvaluation(expr, Seq("100-200", "300-400", "500-600"), row1)
    checkEvaluation(expr, Seq("100", "300", "500"), row2)
    checkEvaluation(expr, Seq("200", "400", "600"), row3)
    checkEvaluation(expr, Seq("100"), row4)
    checkEvaluation(expr, Seq(), row5)
    checkEvaluation(expr, null, row6)
    checkEvaluation(expr, null, row7)
    checkEvaluation(expr, null, row8)

    val expr1 = new RegExpExtractAll(s, p)
    checkEvaluation(expr1, Seq("100", "300", "500"), row2)

    val nonNullExpr = RegExpExtractAll(Literal("100-200,300-400,500-600"),
      Literal("(\\d+)-(\\d+)"), Literal(1))
    checkEvaluation(nonNullExpr, Seq("100", "300", "500"), row2)

    // invalid group index
    val row9 = create_row("100-200,300-400,500-600", "(\\d+)-(\\d+)", 3)
    val row10 = create_row("100-200,300-400,500-600", "(\\d+).*", 2)
    val row11 = create_row("100-200,300-400,500-600", "\\d+", 1)
    val row12 = create_row("100-200,300-400,500-600", "(\\d+)-(\\d+)", -1)
    val row13 = create_row("100-200,300-400,500-600", "\\d+", -1)

    checkErrorInExpression[SparkRuntimeException](
      expr,
      row9,
      "INVALID_PARAMETER_VALUE.REGEX_GROUP_INDEX",
      Map("parameter" -> "`idx`",
        "functionName" -> "`regexp_extract_all`",
        "groupCount" -> "2",
        "groupIndex" -> "3"
      )
    )
    checkErrorInExpression[SparkRuntimeException](
      expr,
      row10,
      "INVALID_PARAMETER_VALUE.REGEX_GROUP_INDEX",
      Map("parameter" -> "`idx`",
        "functionName"-> "`regexp_extract_all`",
        "groupCount" -> "1",
        "groupIndex" -> "2"
      )
    )
    checkErrorInExpression[SparkRuntimeException](
      expr,
      row11,
      "INVALID_PARAMETER_VALUE.REGEX_GROUP_INDEX",
      Map("parameter" -> "`idx`",
        "functionName" -> "`regexp_extract_all`",
        "groupCount" -> "0",
        "groupIndex" -> "1"
      )
    )
    checkErrorInExpression[SparkRuntimeException](
      expr,
      row12,
      "INVALID_PARAMETER_VALUE.REGEX_GROUP_INDEX",
      Map("parameter" -> "`idx`",
        "functionName" -> "`regexp_extract_all`",
        "groupCount" -> "2",
        "groupIndex" -> "-1"
      )
    )
    checkErrorInExpression[SparkRuntimeException](
      expr,
      row13,
      "INVALID_PARAMETER_VALUE.REGEX_GROUP_INDEX",
      Map("parameter" -> "`idx`",
        "functionName" -> "`regexp_extract_all`",
        "groupCount" -> "0",
        "groupIndex" -> "-1"
      )
    )
  }

  test("SPLIT") {
    val s1 = $"a".string.at(0)
    val s2 = $"b".string.at(1)
    val row1 = create_row("aa2bb3cc", "[1-9]+")
    val row2 = create_row(null, "[1-9]+")
    val row3 = create_row("aa2bb3cc", null)

    checkEvaluation(
      StringSplit(Literal("aa2bb3cc"), Literal("[1-9]+"), -1), Seq("aa", "bb", "cc"), row1)
    checkEvaluation(
      StringSplit(Literal("aa2bb3cc"), Literal("[1-9]+"), 2), Seq("aa", "bb3cc"), row1)
    // limit = 0 should behave just like limit = -1
    checkEvaluation(
      StringSplit(Literal("aacbbcddc"), Literal("c"), 0), Seq("aa", "bb", "dd", ""), row1)
    checkEvaluation(
      StringSplit(Literal("aacbbcddc"), Literal("c"), -1), Seq("aa", "bb", "dd", ""), row1)
    checkEvaluation(
      StringSplit(s1, s2, -1), Seq("aa", "bb", "cc"), row1)
    checkEvaluation(StringSplit(s1, s2, -1), null, row2)
    checkEvaluation(StringSplit(s1, s2, -1), null, row3)
    // Empty regex
    checkEvaluation(
      StringSplit(Literal("hello"), Literal(""), 0), Seq("h", "e", "l", "l", "o"), row1)
    checkEvaluation(
      StringSplit(Literal("hello"), Literal(""), -1), Seq("h", "e", "l", "l", "o"), row1)
    checkEvaluation(
      StringSplit(Literal("hello"), Literal(""), 5), Seq("h", "e", "l", "l", "o"), row1)
    checkEvaluation(
      StringSplit(Literal("hello"), Literal(""), 3), Seq("h", "e", "llo"), row1)
    checkEvaluation(
      StringSplit(Literal("hello"), Literal(""), 100), Seq("h", "e", "l", "l", "o"), row1)
    checkEvaluation(
      StringSplit(Literal(""), Literal(""), -1), Seq(""), row1)
    checkEvaluation(
      StringSplit(Literal(""), Literal(""), 0), Seq(""), row1)

    // Test escaping of arguments
    GenerateUnsafeProjection.generate(
      StringSplit(Literal("\"quote"), Literal("\"quote"), Literal(-1)) :: Nil)
  }

  test("SPARK-30759: cache initialization for literal patterns") {
    val expr = "A" like Literal.create("a", StringType)
    expr.eval()
    val cache = expr.getClass.getSuperclass
      .getDeclaredFields.filter(_.getName.endsWith("cache")).head
    cache.setAccessible(true)
    assert(cache.get(expr).asInstanceOf[java.util.regex.Pattern].pattern().contains("a"))
  }

  test("SPARK-34814: LikeSimplification should handle NULL") {
    withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
      ConstantFolding.getClass.getName.stripSuffix("$")) {
      checkEvaluation(Literal.create("foo", StringType)
        .likeAll("%foo%", Literal.create(null, StringType)), null)
    }
  }

  test("RegExpInStr") {
    val expr = new RegExpInStr($"s".string.at(0), $"p".string.at(1))
    checkEvaluation(expr, 1, create_row("100-200", "(\\d+)-(\\d+)"))
    checkEvaluation(expr, 1, create_row("100-200", "(\\d+).*"))
    // will not match anything, empty string get
    checkEvaluation(expr, 0, create_row("100-200", "([a-z])"))
    checkEvaluation(expr, null, create_row(null, "([a-z])"))
    checkEvaluation(expr, null, create_row("100-200", null))

    // Test escaping of arguments
    GenerateUnsafeProjection.generate(
      new RegExpInStr(Literal("\"quote"), Literal("\"quote")) :: Nil)
  }

  test("SPARK-57932: regexp_instr returns a code-point position for supplementary characters") {
    // scalastyle:off nonascii
    checkEvaluation(RegExpInStr(Literal("😀ab"), Literal("ab"), Literal(0)), 2)
    checkEvaluation(RegExpInStr(Literal("a😀b"), Literal("b"), Literal(0)), 3)
    checkEvaluation(
      RegExpInStr(Literal("😀😁xy"), Literal("xy"), Literal(0)), 3)
    // A match made up entirely of supplementary characters.
    checkEvaluation(RegExpInStr(Literal("😀😁😂"), Literal("😁"), Literal(0)), 2)
    // scalastyle:on nonascii
  }

  test("SPARK-39758: invalid regexp pattern") {
    val s = $"s".string.at(0)
    val p = $"p".string.at(1)
    val r = $"r".int.at(2)
    checkErrorInExpression[SparkRuntimeException](
      RegExpExtract(s, p, r),
      create_row("1a 2b 14m", "(?l)", 0),
      "INVALID_PARAMETER_VALUE.PATTERN",
      Map("parameter" -> "`regexp`", "functionName" -> "`regexp_extract`", "value" -> "'(?l)'")
    )
    checkErrorInExpression[SparkRuntimeException](
      RegExpExtractAll(s, p, r),
      create_row("abc", "] [", 0),
      "INVALID_PARAMETER_VALUE.PATTERN",
      Map("parameter" -> "`regexp`", "functionName" -> "`regexp_extract_all`", "value" -> "'] ['")
    )
    checkErrorInExpression[SparkRuntimeException](
      RegExpInStr(s, p, r),
      create_row("abc", ", (", 0),
      "INVALID_PARAMETER_VALUE.PATTERN",
      Map("parameter" -> "`regexp`", "functionName" -> "`regexp_instr`", "value" -> "', ('")
    )
  }

  test("RegExpReplace: fails analysis if pos is not a constant") {
    val s = $"s".string.at(0)
    val p = $"p".string.at(1)
    val r = $"r".string.at(2)
    val posExpr = AttributeReference("b", IntegerType)()
    val expr = RegExpReplace(s, p, r, posExpr)

    assert(expr.checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "NON_FOLDABLE_INPUT",
        messageParameters = Map(
          "inputName" -> toSQLId("position"),
          "inputType" -> toSQLType(posExpr.dataType),
          "inputExpr" -> toSQLExpr(posExpr)
        )
      )
    )
  }

  test("RegExpReplace and RegExpExtractBase are stateful and produce fresh copies") {
    val s = Literal("hello world")
    val p = Literal("(\\w+)")
    val r = Literal("X")

    val replace = RegExpReplace(s, p, r)
    assert(replace.stateful, "RegExpReplace.stateful should be true")
    val replaceCopy = replace.freshCopyIfContainsStatefulExpression()
    assert(replaceCopy ne replace,
      "freshCopyIfContainsStatefulExpression should return a new instance for RegExpReplace")

    val extract = RegExpExtract(s, p, Literal(1))
    assert(extract.stateful, "RegExpExtract.stateful should be true")
    val extractCopy = extract.freshCopyIfContainsStatefulExpression()
    assert(extractCopy ne extract,
      "freshCopyIfContainsStatefulExpression should return a new instance for RegExpExtract")

    val extractAll = RegExpExtractAll(s, p, Literal(1))
    assert(extractAll.stateful, "RegExpExtractAll.stateful should be true")
    val extractAllCopy = extractAll.freshCopyIfContainsStatefulExpression()
    assert(extractAllCopy ne extractAll,
      "freshCopyIfContainsStatefulExpression should return a new instance for RegExpExtractAll")
  }

  test("SPARK-60632: LIKE and RLIKE expensive heuristic looks at the pattern") {
    val str = $"s".string.at(0)
    val pattern = $"p".string.at(1)

    // The subject string is irrelevant; a constant pattern is checked. Two or more repeating
    // quantifiers that can backtrack make an RLIKE expensive, and three or more when it is
    // anchored at the start.
    // scalastyle:off SingleSpaceBetweenRParenAndLCurlyBrace
    Seq("^1", "magic", "a.b", "^a.*b", "2024-.*", "\\d{2,}", "a{3}b*", "(?i)^abc.*",
      "a\\+b\\*", "[+*{]x+", "\\p{Lu}+", "\\x{41}.*", "\\Q.*+\\E.*", "[a-z&&[^b]]+x",
      "\\(?x.*a", "[]a]*x",
      // Possessive quantifiers and small ranges.
      "a*+b", "a?+b?+", "a{3}+b", ".*+a.*+b", "a{1,9}b{1,9}", "(ab){3}.*",
      ".{0,9}a.{0,9}a.{0,9}x",
      // A quantifier that ends the pattern or an alternative, and alternatives on their own.
      "a.*b.*", "a{2,}b+", "\\d+\\s*", "a+?b.*", "(foo.*bar.*)", "a.*b.*|x", "a.*b|a.*c",
      "foo.*bar|baz.*qux", "colou?r.*x", "(.*)\\1", ".*.{1000}",
      // Groups that hold a `|`, a long fixed repetition and a backreference on their own.
      ".*(k1|k2|k3|k4|k5|k6|k7|k8).*", ".{1000}x", "\\d{4}-\\d{2}-\\d{2}.*", "(\\w)\\1x",
      "^(\\w+)\\s\\1.*", ".*" + "(a|aa)" * 4 + "x",
      // Anchored.
      "^.*a.*b", "\\A.*a.*b", "(?i)^.*a.*b", "^v[0-9]+_.*", "^(a|b).*c.*").foreach { p =>
      assert(!RLike(str, Literal(p)).expensive, p)
    }
    Seq(".*a.*b", "^.*a.*a.*b", "\\b.*a.*b", "a.*b.*$", ".{0,50}a.{0,50}b", "^a|.*b.*c",
      "(?m)^.*a.*b", ".{0,9}a.{0,9}a.{0,9}a.{0,9}a.{0,9}a.{0,9}x", ".{0,9}a.{0,9}a.{0,8}a.*b",
      "a?" * 24 + "b", "(a.*b.*)c", "x|a.*b.*c",
      // Groups that hold a `|`, which multiply like `?`.
      "(a|a)" * 24 + "b", "(a|)" * 24 + "b", "(?:a|aa)" * 24 + "b", "(\\w|\\d)" * 24 + "x",
      ".*" + "(a|aa)" * 5 + "x", ".*" + "a?" * 5 + "x",
      // An anchor that a quantifier makes optional.
      "^?.*a.*b", "\\A?.*a.*b", "^{0,1}.*a.*b",
      // A backreference, and a long repetition next to a quantifier.
      "(.*)\\1x", "(.+)\\1\\1x", "(?<g>.*)\\k<g>x", ".*.{1000}x", ".*.{1000}+x",
      ".*.{1000,1005}x",
      // A repeated group that holds a quantifier or an alternation.
      "(a+)+b", "^(a+)+b", "^(.*?,){11}P", "(.*a){3}x", "^((.*a)b){2}", "(a{1,9}){6}b",
      "(a|aa){20}b", "^(\\d|\\w){24}x", "(a?a?){16}b", "^(.?.?){16}x",
      "^(.*?,)\\Q\\E{11}P",
      // COMMENTS mode.
      "(?x) ^ (.*?,) {11} P", "(?x)(.*a) {3}x",
      // A `[` that does not open a class, and a `]` that does not close one.
      "\\c[.*a.*b", "(?x)a # [\n.*a.*b", "^[](]a|.*b.*c").foreach { p =>
      assert(RLike(str, Literal(p)).expensive, p)
    }
    // scalastyle:on SingleSpaceBetweenRParenAndLCurlyBrace
    // Three or more `%` that are not at the end make a LIKE expensive, since it must match the
    // whole input.
    Seq("1_", "%magic%", "%a%b", "%a%b%", "%a\\%b%", "a_b_c", "%a\\\\%b").foreach { p =>
      assert(!Like(str, Literal(p), '\\').expensive, p)
    }
    assert(!Like(str, Literal("%a#%b#%c%"), '#').expensive)
    Seq("%a%b%c%", "%a%a%a%b", "%(.*)%|%x").foreach { p =>
      assert(Like(str, Literal(p), '\\').expensive, p)
    }
    // A pattern with an invalid escape is expensive rather than failing the optimizer.
    assert(Like(str, Literal("a\\b"), '\\').expensive)

    // A foldable pattern that is not yet a literal.
    assert(!RLike(str, Concat(Seq(Literal("^"), Literal("a.*")))).expensive)
    assert(RLike(str, Concat(Seq(Literal(".*a"), Literal(".*b")))).expensive)
    assert(!RLike(str, Literal.create(null, StringType)).expensive)
    // A foldable pattern that fails to evaluate is expensive rather than failing the optimizer.
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      assert(RLike(str, Cast(Divide(Literal(1), Literal(0)), StringType)).expensive)
    }

    // A non-foldable pattern is compiled for every row.
    assert(RLike(str, pattern).expensive)
    assert(Like(str, pattern, '\\').expensive)

    // An expensive subject wins over a cheap pattern.
    val udf = ScalaUDF((s: String) => s, StringType, Seq(str), Seq(None))
    assert(RLike(udf, Literal("^1")).expensive)
    assert(Like(udf, Literal("1_"), '\\').expensive)
  }

  test("SPARK-61552: LIKE and RLIKE with a foldable pattern that fails to evaluate") {
    // `ConstantFolding` leaves such a pattern in a conditional branch. Only a row that evaluates
    // the pattern should fail, also in generated code.
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val str = $"s".string.at(0)
      val pattern = Cast(Divide(Literal(1.0), Literal(0.0)), StringType)
      Seq(Like(str, pattern, '\\'), RLike(str, pattern)).foreach { e =>
        val expr = If(IsNull(str), Literal(true), e)
        checkEvaluation(expr, true, create_row(null))
        checkExceptionInExpression[ArithmeticException](expr, create_row("x"), "DIVIDE_BY_ZERO")
      }
    }
  }
}
