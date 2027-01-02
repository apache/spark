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

import java.math.{BigDecimal => JavaBigDecimal}
import java.util.IllegalFormatConversionException

import org.apache.spark.{SparkFunSuite, SparkIllegalArgumentException, SparkRuntimeException}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.{DataTypeMismatch, InvalidFormat}
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.expressions.Cast._
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, GenerateUnsafeProjection}
import org.apache.spark.sql.catalyst.optimizer.ConstantFolding
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, OneRowRelation, Project}
import org.apache.spark.sql.catalyst.util.CharsetProvider
import org.apache.spark.sql.catalyst.util.CollationFactory
import org.apache.spark.sql.catalyst.util.ToNumberParser
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.errors.QueryExecutionErrors.toSQLId
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.types.StringTypeWithCollation
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

class StringExpressionsSuite extends SparkFunSuite with ExpressionEvalHelper {

  test("concat") {
    def testConcat(inputs: String*): Unit = {
      val expected = if (inputs.contains(null)) null else inputs.mkString
      checkEvaluation(Concat(inputs.map(Literal.create(_, StringType))), expected)
    }

    testConcat()
    testConcat(null)
    testConcat("")
    testConcat("ab")
    testConcat("a", "b")
    testConcat("a", "b", "C")
    testConcat("a", null, "C")
    testConcat("a", null, null)
    testConcat(null, null, null)

    // scalastyle:off
    // non ascii characters are not allowed in the code, so we disable the scalastyle here.
    testConcat("数据", null, "砖头")
    // scalastyle:on
  }

  test("SPARK-22498: Concat should not generate codes beyond 64KB") {
    val N = 5000
    val strs = (1 to N).map(x => s"s$x")
    checkEvaluation(Concat(strs.map(Literal.create(_, StringType))), strs.mkString)
  }

  test("SPARK-22771 Check Concat.checkInputDataTypes results") {
    assert(Concat(Seq.empty[Expression]).checkInputDataTypes().isSuccess)
    assert(Concat(Literal.create("a") :: Literal.create("b") :: Nil)
      .checkInputDataTypes().isSuccess)
    assert(Concat(Literal.create("a".getBytes) :: Literal.create("b".getBytes) :: Nil)
      .checkInputDataTypes().isSuccess)
    assert(Concat(Literal.create(1) :: Literal.create(2) :: Nil).checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(0),
          "requiredType" -> "(\"STRING\" or \"BINARY\" or \"ARRAY\")",
          "inputSql" -> "\"1\"",
          "inputType" -> "\"INT\""
        )
      )
    )
    assert(Concat(Literal.create("a") :: Literal.create("b".getBytes) :: Nil)
      .checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "DATA_DIFF_TYPES",
        messageParameters = Map(
          "functionName" -> "`concat`",
          "dataType" -> "(\"STRING\" or \"BINARY\")"
        )
      )
    )
  }

  test("concat_ws") {
    def testConcatWs(expected: String, sep: String, inputs: Any*): Unit = {
      val inputExprs = inputs.map {
        case s: Seq[_] => Literal.create(s, ArrayType(StringType))
        case null => Literal.create(null, StringType)
        case s: String => Literal.create(s, StringType)
      }
      val sepExpr = Literal.create(sep, StringType)
      checkEvaluation(ConcatWs(sepExpr +: inputExprs), expected)
    }

    // scalastyle:off
    // non ascii characters are not allowed in the code, so we disable the scalastyle here.
    testConcatWs(null, null)
    testConcatWs(null, null, "a", "b")
    testConcatWs("", "")
    testConcatWs("ab", "哈哈", "ab")
    testConcatWs("a哈哈b", "哈哈", "a", "b")
    testConcatWs("a哈哈b", "哈哈", "a", null, "b")
    testConcatWs("a哈哈b哈哈c", "哈哈", null, "a", null, "b", "c")

    testConcatWs("ab", "哈哈", Seq("ab"))
    testConcatWs("a哈哈b", "哈哈", Seq("a", "b"))
    testConcatWs("a哈哈b哈哈c哈哈d", "哈哈", Seq("a", null, "b"), null, "c", Seq(null, "d"))
    testConcatWs("a哈哈b哈哈c", "哈哈", Seq("a", null, "b"), null, "c", Seq.empty[String])
    testConcatWs("a哈哈b哈哈c", "哈哈", Seq("a", null, "b"), null, "c", Seq[String](null))
    // scalastyle:on
  }

  test("SPARK-22549: ConcatWs should not generate codes beyond 64KB") {
    val N = 5000
    val sepExpr = Literal.create("#", StringType)
    val strings1 = (1 to N).map(x => s"s$x")
    val inputsExpr1 = strings1.map(Literal.create(_, StringType))
    checkEvaluation(ConcatWs(sepExpr +: inputsExpr1), strings1.mkString("#"))

    val strings2 = (1 to N).map(x => Seq(s"s$x"))
    val inputsExpr2 = strings2.map(Literal.create(_, ArrayType(StringType)))
    checkEvaluation(
      ConcatWs(sepExpr +: inputsExpr2), strings2.map(s => s(0)).mkString("#"))
  }

  test("elt") {
    def testElt(result: String, n: java.lang.Integer, args: String*): Unit = {
      checkEvaluation(
        Elt(Literal.create(n, IntegerType) +: args.map(Literal.create(_, StringType))),
        result)
    }

    testElt("hello", 1, "hello", "world")
    testElt(null, 1, null, "world")
    testElt(null, null, "hello", "world")

    // Invalid ranges
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
      // ANSI will throw SparkArrayIndexOutOfBoundsException with invalid index
      testElt(null, 3, "hello", "world")
      testElt(null, 0, "hello", "world")
      testElt(null, -1, "hello", "world")
    }

    // type checking
    checkError(
      exception = intercept[AnalysisException] {
        Elt(Seq.empty).checkInputDataTypes()
      },
      condition = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
      sqlState = "42605",
      parameters = Map(
        "functionName" -> "`elt`",
        "expectedNum" -> "> 1",
        "actualNum" -> "0",
        "docroot" -> QueryCompilationErrors.sqlFunctionsDocumentationRoot)
    )
    checkError(
      exception = intercept[AnalysisException] {
        Elt(Seq(Literal(1))).checkInputDataTypes()
      },
      condition = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
      sqlState = "42605",
      parameters = Map(
        "functionName" -> "`elt`",
        "expectedNum" -> "> 1",
        "actualNum" -> "1",
        "docroot" -> QueryCompilationErrors.sqlFunctionsDocumentationRoot)
    )
    assert(Elt(Seq(Literal(1), Literal("A"))).checkInputDataTypes().isSuccess)
    assert(Elt(Seq(Literal(1), Literal(2))).checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> (ordinalNumber(1) + "..."),
          "requiredType" -> "\"STRING\" or \"BINARY\"",
          "inputSql" -> "\"2\"",
          "inputType" -> "\"INT\""
        )
      )
    )
  }

  test("SPARK-22550: Elt should not generate codes beyond 64KB") {
    val N = 10000
    val strings = (1 to N).map(x => s"s$x")
    val args = Literal.create(N, IntegerType) +: strings.map(Literal.create(_, StringType))
    checkEvaluation(Elt(args), s"s$N")
  }

  test("StringComparison") {
    val row = create_row("abc", null)
    val c1 = $"a".string.at(0)
    val c2 = $"a".string.at(1)

    checkEvaluation(c1 contains "b", true, row)
    checkEvaluation(c1 contains "x", false, row)
    checkEvaluation(c2 contains "b", null, row)
    checkEvaluation(c1 contains Literal.create(null, StringType), null, row)

    checkEvaluation(c1 startsWith "a", true, row)
    checkEvaluation(c1 startsWith "b", false, row)
    checkEvaluation(c2 startsWith "a", null, row)
    checkEvaluation(c1 startsWith Literal.create(null, StringType), null, row)

    checkEvaluation(c1 endsWith "c", true, row)
    checkEvaluation(c1 endsWith "b", false, row)
    checkEvaluation(c2 endsWith "b", null, row)
    checkEvaluation(c1 endsWith Literal.create(null, StringType), null, row)

    // Test escaping of arguments
    GenerateUnsafeProjection.generate(Contains(Literal("\"quote"), Literal("\"quote")) :: Nil)
    GenerateUnsafeProjection.generate(EndsWith(Literal("\"quote"), Literal("\"quote")) :: Nil)
    GenerateUnsafeProjection.generate(StartsWith(Literal("\"quote"), Literal("\"quote")) :: Nil)
  }

  test("Substring") {
    val row = create_row("example", "example".toArray.map(_.toByte))

    val s = $"a".string.at(0)

    // substring from zero position with less-than-full length
    checkEvaluation(
      Substring(s, Literal.create(0, IntegerType), Literal.create(2, IntegerType)), "ex", row)
    checkEvaluation(
      Substring(s, Literal.create(1, IntegerType), Literal.create(2, IntegerType)), "ex", row)

    // substring from zero position with full length
    checkEvaluation(
      Substring(s, Literal.create(0, IntegerType), Literal.create(7, IntegerType)), "example", row)
    checkEvaluation(
      Substring(s, Literal.create(1, IntegerType), Literal.create(7, IntegerType)), "example", row)

    // substring from zero position with greater-than-full length
    checkEvaluation(Substring(s, Literal.create(0, IntegerType), Literal.create(100, IntegerType)),
      "example", row)
    checkEvaluation(Substring(s, Literal.create(1, IntegerType), Literal.create(100, IntegerType)),
      "example", row)

    // substring from nonzero position with less-than-full length
    checkEvaluation(Substring(s, Literal.create(2, IntegerType), Literal.create(2, IntegerType)),
      "xa", row)

    // substring from nonzero position with full length
    checkEvaluation(Substring(s, Literal.create(2, IntegerType), Literal.create(6, IntegerType)),
      "xample", row)

    // substring from nonzero position with greater-than-full length
    checkEvaluation(Substring(s, Literal.create(2, IntegerType), Literal.create(100, IntegerType)),
      "xample", row)

    // zero-length substring (within string bounds)
    checkEvaluation(Substring(s, Literal.create(0, IntegerType), Literal.create(0, IntegerType)),
      "", row)

    // zero-length substring (beyond string bounds)
    checkEvaluation(Substring(s, Literal.create(100, IntegerType), Literal.create(4, IntegerType)),
      "", row)

    // substring(null, _, _) -> null
    checkEvaluation(Substring(s, Literal.create(100, IntegerType), Literal.create(4, IntegerType)),
      null, create_row(null))

    // substring(_, null, _) -> null
    checkEvaluation(Substring(s, Literal.create(null, IntegerType), Literal.create(4, IntegerType)),
      null, row)

    // substring(_, _, null) -> null
    checkEvaluation(
      Substring(s, Literal.create(100, IntegerType), Literal.create(null, IntegerType)),
      null,
      row)

    // 2-arg substring from zero position
    checkEvaluation(
      Substring(s, Literal.create(0, IntegerType), Literal.create(Integer.MAX_VALUE, IntegerType)),
      "example",
      row)
    checkEvaluation(
      Substring(s, Literal.create(1, IntegerType), Literal.create(Integer.MAX_VALUE, IntegerType)),
      "example",
      row)

    // 2-arg substring from nonzero position
    checkEvaluation(
      Substring(s, Literal.create(2, IntegerType), Literal.create(Integer.MAX_VALUE, IntegerType)),
      "xample",
      row)

    // Substring with from negative position with negative length
    checkEvaluation(Substring(s, Literal.create(-1207959552, IntegerType),
      Literal.create(-1207959552, IntegerType)), "", row)

    val s_notNull = $"a".string.notNull.at(0)

    assert(Substring(s, Literal.create(0, IntegerType), Literal.create(2, IntegerType)).nullable)
    assert(
      Substring(s_notNull, Literal.create(0, IntegerType), Literal.create(2, IntegerType)).nullable
        === false)
    assert(Substring(s_notNull,
      Literal.create(null, IntegerType), Literal.create(2, IntegerType)).nullable)
    assert(Substring(s_notNull,
      Literal.create(0, IntegerType), Literal.create(null, IntegerType)).nullable)

    checkEvaluation(s.substr(0, 2), "ex", row)
    checkEvaluation(s.substr(0), "example", row)
    checkEvaluation(s.substring(0, 2), "ex", row)
    checkEvaluation(s.substring(0), "example", row)

    val bytes = Array[Byte](1, 2, 3, 4)
    checkEvaluation(Substring(bytes, 0, 2), Array[Byte](1, 2))
    checkEvaluation(Substring(bytes, 1, 2), Array[Byte](1, 2))
    checkEvaluation(Substring(bytes, 2, 2), Array[Byte](2, 3))
    checkEvaluation(Substring(bytes, 3, 2), Array[Byte](3, 4))
    checkEvaluation(Substring(bytes, 4, 2), Array[Byte](4))
    checkEvaluation(Substring(bytes, 8, 2), Array.empty[Byte])
    checkEvaluation(Substring(bytes, -1, 2), Array[Byte](4))
    checkEvaluation(Substring(bytes, -2, 2), Array[Byte](3, 4))
    checkEvaluation(Substring(bytes, -3, 2), Array[Byte](2, 3))
    checkEvaluation(Substring(bytes, -4, 2), Array[Byte](1, 2))
    checkEvaluation(Substring(bytes, -5, 2), Array[Byte](1))
    checkEvaluation(Substring(bytes, -8, 2), Array.empty[Byte])

    // SPARK-58708: the end offset must be computed without overflowing, so that a binary
    // input behaves like the string input tested above. Before the fix these returned a
    // byte array much longer than the input, zero-padded by `Arrays.copyOfRange`.
    checkEvaluation(Substring(bytes, -1207959552, -1207959552), Array.empty[Byte])
    checkEvaluation(Substring(bytes, -2147483647, Int.MinValue), Array.empty[Byte])
    checkEvaluation(Substring(bytes, Int.MinValue, 2), Array.empty[Byte])
    checkEvaluation(Substring(bytes, 1, Int.MaxValue), Array[Byte](1, 2, 3, 4))
    checkEvaluation(Substring(bytes, Int.MinValue, Int.MaxValue), Array[Byte](1, 2, 3, 4))
  }

  test("SPARK-62933: substring without a length from Int.MinValue keeps the last element") {
    val str = "AB-1234"
    val s = $"a".string.at(0)
    val row = create_row(str)
    val bytes = Literal(Array[Byte](1, 2, 3, 4))
    // The no-length form, and the explicit (Int.MinValue, Int.MaxValue) pair it stands for, run
    // to the end of the input. Both used to drop the last character or byte.
    checkEvaluation(new Substring(s, Literal(Int.MinValue)), str, row)
    checkEvaluation(new Substring(Literal(str), Literal(Int.MinValue)), str)
    // scalastyle:off nonascii
    checkEvaluation(new Substring(Literal("caf\u00e9"), Literal(Int.MinValue)), "caf\u00e9")
    // scalastyle:on nonascii
    checkEvaluation(new Substring(Literal(""), Literal(Int.MinValue)), "")
    checkEvaluation(new Substring(bytes, Literal(Int.MinValue)), Array[Byte](1, 2, 3, 4))
    checkEvaluation(new Substring(Literal(Array.empty[Byte]), Literal(Int.MinValue)),
      Array.empty[Byte])
    checkEvaluation(Substring(s, $"b".int.at(1), $"c".int.at(2)), str,
      create_row(str, Int.MinValue, Int.MaxValue))
    // Neighbouring positions and lengths keep their results.
    checkEvaluation(new Substring(s, Literal(Int.MinValue + 1)), str, row)
    checkEvaluation(Substring(s, Literal(Int.MinValue), Literal(Int.MaxValue - 1)), "AB-12", row)
    checkEvaluation(new Substring(s, Literal(-3)), "234", row)
    checkEvaluation(new Substring(bytes, Literal(Int.MinValue + 1)), Array[Byte](1, 2, 3, 4))
    checkEvaluation(Substring(bytes, Literal(Int.MinValue), Literal(Int.MaxValue - 1)),
      Array[Byte](1, 2))
    checkEvaluation(new Substring(bytes, Literal(-2)), Array[Byte](3, 4))
  }

  test("string substring_index function") {
    checkEvaluation(
      SubstringIndex(Literal("www.apache.org"), Literal("."), Literal(3)), "www.apache.org")
    checkEvaluation(
      SubstringIndex(Literal("www.apache.org"), Literal("."), Literal(2)), "www.apache")
    checkEvaluation(
      SubstringIndex(Literal("www.apache.org"), Literal("."), Literal(1)), "www")
    checkEvaluation(
      SubstringIndex(Literal("www.apache.org"), Literal("."), Literal(0)), "")
    checkEvaluation(
      SubstringIndex(Literal("www.apache.org"), Literal("."), Literal(-3)), "www.apache.org")
    checkEvaluation(
      SubstringIndex(Literal("www.apache.org"), Literal("."), Literal(-2)), "apache.org")
    checkEvaluation(
      SubstringIndex(Literal("www.apache.org"), Literal("."), Literal(-1)), "org")
    // SPARK-58443: negating a count of Integer.MIN_VALUE overflows back to Integer.MIN_VALUE;
    // such a count is always out of range, so the whole string is returned.
    checkEvaluation(
      SubstringIndex(Literal("www.apache.org"), Literal("."), Literal(Int.MinValue)),
      "www.apache.org")
    checkEvaluation(
      SubstringIndex(Literal("www.apache.org"), Literal("."), Literal(Int.MinValue + 1)),
      "www.apache.org")
    checkEvaluation(
      SubstringIndex(Literal(""), Literal("."), Literal(-2)), "")
    checkEvaluation(
      SubstringIndex(Literal.create(null, StringType), Literal("."), Literal(-2)), null)
    checkEvaluation(SubstringIndex(
        Literal("www.apache.org"), Literal.create(null, StringType), Literal(-2)), null)
    // non ascii chars
    // scalastyle:off
    checkEvaluation(
      SubstringIndex(Literal("大千世界大千世界"), Literal( "千"), Literal(2)), "大千世界大")
    // scalastyle:on
    checkEvaluation(
      SubstringIndex(Literal("www||apache||org"), Literal( "||"), Literal(2)), "www||apache")
    checkEvaluation(SubstringIndex(
      Literal("www.apache.org"), Literal("."), Literal.create(null, IntegerType)), null)
  }

  test("split_part keeps invalid UTF-8 bytes in the part it returns") {
    def fromHex(hex: String): UTF8String =
      UTF8String.fromBytes(hex.grouped(2).map(Integer.parseInt(_, 16).toByte).toArray)
    val s = $"s".string.at(0)
    val row = create_row(fromHex("4A6F73E92050E8"))
    checkEvaluation(SplitPart(s, Literal(" "), Literal(1)), fromHex("4A6F73E9"), row)
    checkEvaluation(SplitPart(s, Literal(" "), Literal(2)), fromHex("50E8"), row)
    // The delimiter is a literal string, not a regex.
    checkEvaluation(
      SplitPart(s, Literal("."), Literal(2)), fromHex("E8"), create_row(fromHex("E92EE8")))
  }

  test("translate keeps invalid UTF-8 bytes in the text it copies") {
    def fromHex(hex: String): UTF8String =
      UTF8String.fromBytes(hex.grouped(2).map(Integer.parseInt(_, 16).toByte).toArray)
    val s = $"s".string.at(0)
    val replacementChar = 0xFFFD.toChar.toString
    // Valid input, including an encoded U+FFFD, keeps its result.
    checkEvaluation(StringTranslate(s, Literal("-"), Literal(" ")), fromHex("EFBFBD2061"),
      create_row(fromHex("EFBFBD2D61")))
    // Two values that differ only in their ill-formed bytes keep different results.
    checkEvaluation(StringTranslate(s, Literal("-"), Literal(" ")), fromHex("4A6F73E92050E9"),
      create_row(fromHex("4A6F73E92D50E9")))
    checkEvaluation(StringTranslate(s, Literal("-"), Literal(" ")), fromHex("4A6F73E82050E8"),
      create_row(fromHex("4A6F73E82D50E8")))
    // '-' is mapped to 'b' and 'a' is deleted, between ill-formed bytes.
    checkEvaluation(StringTranslate(s, Literal("-a"), Literal("b")), fromHex("E962E8"),
      create_row(fromHex("E92D61E8")))
    // A mapped U+FFFD is translated, whether it is encoded or decoded from ill-formed bytes.
    checkEvaluation(StringTranslate(s, Literal(replacementChar), Literal("?")), "?A?",
      create_row(fromHex("E941EFBFBD")))
    // A mapped supplementary character (U+1F600, F09F9880) between ill-formed bytes is written
    // once as its translation, without its original bytes, or is deleted.
    val grinning = new String(Character.toChars(0x1F600))
    checkEvaluation(StringTranslate(s, Literal(grinning), Literal("X")), fromHex("E958E8"),
      create_row(fromHex("E9F09F9880E8")))
    checkEvaluation(StringTranslate(s, Literal(grinning), Literal("")), fromHex("E9E8"),
      create_row(fromHex("E9F09F9880E8")))
  }

  test("mask keeps invalid UTF-8 bytes in the text it copies") {
    def fromHex(hex: String): UTF8String =
      UTF8String.fromBytes(hex.grouped(2).map(Integer.parseInt(_, 16).toByte).toArray)
    val s = $"s".string.at(0)
    // Valid input, including an encoded U+FFFD, keeps its result.
    checkEvaluation(new Mask(s), fromHex("EFBFBD58786E"), create_row(fromHex("EFBFBD416131")))
    // The ill-formed bytes, which mask leaves unmasked by default, keep their bytes.
    checkEvaluation(new Mask(s), fromHex("E9"), create_row(fromHex("E9")))
    checkEvaluation(new Mask(s), fromHex("587878E9"), create_row(fromHex("4A6F73E9")))
    // A masked U+FFFD is written as its replacement, whether it is encoded or decoded from
    // ill-formed bytes.
    checkEvaluation(
      new Mask(s, Literal('X'), Literal('x'), Literal('n'), Literal('*')), "*X*",
      create_row(fromHex("E941EFBFBD")))
    // A masked supplementary upper-case letter (U+1D400, F09D9080) between ill-formed bytes is
    // written once as 'X', without its original bytes.
    checkEvaluation(new Mask(s), fromHex("E958E8"), create_row(fromHex("E9F09D9080E8")))
  }

  test("SPARK-40213: ascii for Latin-1 Supplement characters") {
    // scalastyle:off
    checkEvaluation(Ascii(Literal("¥")), 165, create_row("¥"))
    checkEvaluation(Ascii(Literal("®")), 174, create_row("®"))
    checkEvaluation(Ascii(Literal("©")), 169, create_row("©"))
    // scalastyle:on
    (128 until 256).foreach { c =>
      checkEvaluation(Ascii(Chr(Literal(c.toLong))), c, create_row(c.toLong))
    }
  }

  test("ascii for string") {
    val a = $"a".string.at(0)
    checkEvaluation(Ascii(Literal("efg")), 101, create_row("abdef"))
    checkEvaluation(Ascii(a), 97, create_row("abdef"))
    // U+1F600 is a supplementary-plane code point; ascii must return the full code point
    // (128512 via codePointAt), not the leading UTF-16 surrogate (55357 via charAt).
    // scalastyle:off
    checkEvaluation(Ascii(Literal("😀")), 128512, create_row("😀"))
    // scalastyle:on
    checkEvaluation(Ascii(a), 0, create_row(""))
    checkEvaluation(Ascii(a), null, create_row(null))
    checkEvaluation(Ascii(Literal.create(null, StringType)), null, create_row("abdef"))
  }

  test("Mask") {
    val NULL_LITERAL = Literal(null, StringType)
    val inputString1 = Literal("AbCD123-@$#")
    val inputString2 = Literal("abcd-EFGH-8765-4321")
    val firstItem = (
      inputString1,
      Array(
        "XxXXnnn-@$#",
        "QxQQnnn-@$#",
        "QqQQnnn-@$#",
        "QqQQddd-@$#",
        "QqQQddd****",
        "AqCDddd****",
        "AbCDddd****",
        "AbCD123****",
        "AbCD123-@$#"))
    val secondItem = (
      inputString2,
      Array(
        "xxxx-XXXX-nnnn-nnnn",
        "xxxx-QQQQ-nnnn-nnnn",
        "qqqq-QQQQ-nnnn-nnnn",
        "qqqq-QQQQ-dddd-dddd",
        "qqqq*QQQQ*dddd*dddd",
        "qqqq*EFGH*dddd*dddd",
        "abcd*EFGH*dddd*dddd",
        "abcd*EFGH*8765*4321",
        "abcd-EFGH-8765-4321"))

    Seq(firstItem, secondItem).foreach {
      case (input: Literal, expectedList: Array[String]) =>
        checkEvaluation(new Mask(input), expectedList(0))
        checkEvaluation(new Mask(input, Literal('Q')), expectedList(1))
        checkEvaluation(new Mask(input, Literal('Q'), Literal('q')), expectedList(2))
        checkEvaluation(
          new Mask(input, Literal('Q'), Literal('q'), Literal('d')),
          expectedList(3))
        checkEvaluation(
          new Mask(input, Literal('Q'), Literal('q'), Literal('d'), Literal('*')),
          expectedList(4))
        checkEvaluation(
          new Mask(input, NULL_LITERAL, Literal('q'), Literal('d'), Literal('*')),
          expectedList(5))
        checkEvaluation(
          new Mask(input, NULL_LITERAL, NULL_LITERAL, Literal('d'), Literal('*')),
          expectedList(6))
        checkEvaluation(
          new Mask(input, NULL_LITERAL, NULL_LITERAL, NULL_LITERAL, Literal('*')),
          expectedList(7))
        checkEvaluation(
          new Mask(input, NULL_LITERAL, NULL_LITERAL, NULL_LITERAL, NULL_LITERAL),
          expectedList(8))
        assert(
          new Mask(input, NULL_LITERAL, Literal('q'), Literal('d'), Literal('*'))
            .checkInputDataTypes()
            .isSuccess)
        assert(
          new Mask(input, Literal("QQ"), Literal('q'), Literal('d'), Literal('*'))
            .checkInputDataTypes()
            .isFailure)
    }
  }

  test("SPARK-48973: Mask with supplementary characters") {
    def cp(codePoint: Int): String = new String(Character.toChars(codePoint))
    val smile = cp(0x1F642)
    val boldA = cp(0x1D400)
    val boldSmallA = cp(0x1D41A)
    val boldZero = cp(0x1D7CE)

    checkEvaluation(
      new Mask(Literal(smile), Literal('Y'), Literal('y'), Literal('n'), Literal('*')), "*")
    checkEvaluation(new Mask(Literal("ABC"), Literal(smile)), smile * 3)
    checkEvaluation(new Mask(Literal(s"A$boldA 1$boldZero")), "XX nn")
    // Supplementary upper-case, lower-case and digit characters are each classified and
    // replaced like their BMP counterparts.
    checkEvaluation(new Mask(Literal(s"$boldA$boldSmallA$boldZero")), "Xxn")
    // A supplementary replacement applied to a supplementary input.
    checkEvaluation(new Mask(Literal(boldSmallA), Literal('Y'), Literal(smile)), smile)

    // A supplementary character must round-trip intact through the retain path, both when it
    // falls into the otherChar category and when its own category is set to retain.
    checkEvaluation(new Mask(Literal(smile)), smile)
    checkEvaluation(new Mask(Literal(s"a${smile}1")), s"x${smile}n")
    checkEvaluation(new Mask(Literal(boldA), Literal(null, StringType)), boldA)
    checkEvaluation(
      new Mask(Literal(boldZero), Literal('Y'), Literal('y'), Literal(null, StringType)),
      boldZero)
  }

  test("SPARK-42384: Mask with null input") {
    val NULL_LITERAL = Literal(null, StringType)
    checkEvaluation(
      new Mask(NULL_LITERAL, Literal('Q'), Literal('q'), Literal('d')), null)
  }

  test("string for ascii") {
    val a = $"a".long.at(0)
    checkEvaluation(Chr(Literal(48L)), "0", create_row("abdef"))
    checkEvaluation(Chr(a), "a", create_row(97L))
    checkEvaluation(Chr(a), "a", create_row(97L + 256L))
    checkEvaluation(Chr(a), "", create_row(-9L))
    checkEvaluation(Chr(a), Character.MIN_VALUE.toString, create_row(0L))
    checkEvaluation(Chr(a), Character.MIN_VALUE.toString, create_row(256L))
    checkEvaluation(Chr(a), null, create_row(null))
    checkEvaluation(Chr(a), 149.toChar.toString, create_row(149L))
    checkEvaluation(Chr(Literal.create(null, LongType)), null, create_row("abdef"))
  }

  test("base64/unbase64 for string") {
    val a = $"a".string.at(0)
    val b = $"b".binary.at(0)
    val bytes = Array[Byte](1, 2, 3, 4)

    assert(!Base64(Literal(bytes)).nullable)
    assert(Base64(Literal.create(null, BinaryType)).nullable)
    assert(Base64(Literal(bytes).castNullable()).nullable)
    assert(!UnBase64(Literal("AQIDBA==")).nullable)
    assert(UnBase64(Literal.create(null, StringType)).nullable)
    assert(UnBase64(Literal("AQIDBA==").castNullable()).nullable)

    checkEvaluation(Base64(Literal(bytes)), "AQIDBA==", create_row("abdef"))
    checkEvaluation(Base64(UnBase64(Literal("AQIDBA=="))), "AQIDBA==", create_row("abdef"))
    checkEvaluation(Base64(UnBase64(Literal(""))), "", create_row("abdef"))
    checkEvaluation(Base64(UnBase64(Literal.create(null, StringType))), null, create_row("abdef"))

    // failOnError
    checkEvaluation(Base64(UnBase64(a, true)), "AQIDBA==", create_row("AQIDBA=="))

    checkEvaluation(Base64(b), "AQIDBA==", create_row(bytes))
    checkEvaluation(Base64(b), "", create_row(Array.empty[Byte]))
    checkEvaluation(Base64(b), null, create_row(null))
    checkEvaluation(Base64(Literal.create(null, BinaryType)), null, create_row("abdef"))

    checkEvaluation(UnBase64(a), null, create_row(null))
    checkEvaluation(UnBase64(Literal.create(null, StringType)), null, create_row("abdef"))
  }

  test("to_base32/from_base32 for string") {
    // RFC 4648 (section 10) test vectors.
    checkEvaluation(Base32(Literal("".getBytes("UTF-8"))), "")
    checkEvaluation(Base32(Literal("f".getBytes("UTF-8"))), "MY======")
    checkEvaluation(Base32(Literal("fo".getBytes("UTF-8"))), "MZXQ====")
    checkEvaluation(Base32(Literal("foo".getBytes("UTF-8"))), "MZXW6===")
    checkEvaluation(Base32(Literal("foob".getBytes("UTF-8"))), "MZXW6YQ=")
    checkEvaluation(Base32(Literal("fooba".getBytes("UTF-8"))), "MZXW6YTB")
    checkEvaluation(Base32(Literal("foobar".getBytes("UTF-8"))), "MZXW6YTBOI======")

    assert(!Base32(Literal("foo".getBytes("UTF-8"))).nullable)
    assert(Base32(Literal.create(null, BinaryType)).nullable)
    assert(!UnBase32(Literal("MZXW6YTBOI======")).nullable)
    assert(UnBase32(Literal.create(null, StringType)).nullable)

    checkEvaluation(UnBase32(Literal("MZXW6YTBOI======")), "foobar".getBytes("UTF-8"))
    checkEvaluation(UnBase32(Literal("MY======")), "f".getBytes("UTF-8"))

    // Round trip.
    checkEvaluation(Base32(UnBase32(Literal("MZXW6YTBOI======"))), "MZXW6YTBOI======")
    checkEvaluation(Base32(UnBase32(Literal(""))), "")
    checkEvaluation(Base32(UnBase32(Literal.create(null, StringType))), null)
  }

  test("encode/decode for string") {
    val a = $"a".string.at(0)
    val b = $"b".binary.at(0)
    // scalastyle:off
    // non ascii characters are not allowed in the code, so we disable the scalastyle here.
    checkEvaluation(
      StringDecode(Encode(Literal("大千世界"), Literal("UTF-16LE")), Literal("UTF-16LE")), "大千世界")
    checkEvaluation(
      StringDecode(Encode(Literal("大千世界"), Literal("UTF-32")), Literal("UTF-32")), "大千世界")
    checkEvaluation(
      StringDecode(Encode(a, Literal("utf-8")), Literal("utf-8")), "大千世界", create_row("大千世界"))
    checkEvaluation(
      StringDecode(Encode(a, Literal("utf-8")), Literal("utf-8")), "", create_row(""))
    // scalastyle:on
    checkEvaluation(Encode(a, Literal("utf-8")), null, create_row(null))
    checkEvaluation(Encode(Literal.create(null, StringType), Literal("utf-8")), null)
    checkEvaluation(Encode(a, Literal.create(null, StringType)), null, create_row(""))

    checkEvaluation(StringDecode(b, Literal("utf-8")), null, create_row(null))
    checkEvaluation(StringDecode(Literal.create(null, BinaryType), Literal("utf-8")), null)
    checkEvaluation(StringDecode(b, Literal.create(null, StringType)), null, create_row(null))

    // Test escaping of charset
    GenerateUnsafeProjection.generate(Encode(a, Literal("\"quote")).replacement :: Nil)
    GenerateUnsafeProjection.generate(StringDecode(b, Literal("\"quote")).replacement :: Nil)
  }

  test("SPARK-47307: base64 encoding without chunking") {
    val longString = "a".repeat(58)
    val encoded = "YWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYQ=="
    withSQLConf(SQLConf.CHUNK_BASE64_STRING_ENABLED.key -> "false") {
      checkEvaluation(Base64(Literal(longString.getBytes)), encoded)
    }
    val chunkEncoded =
      s"YWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFh\r\nYQ=="
    withSQLConf(SQLConf.CHUNK_BASE64_STRING_ENABLED.key -> "true") {
      checkEvaluation(Base64(Literal(longString.getBytes)), chunkEncoded)
    }

    // check if unbase64 works well for chunked and non-chunked encoded strings
    checkEvaluation(StringDecode(UnBase64(Literal(encoded)), Literal("utf-8")), longString)
    checkEvaluation(StringDecode(UnBase64(Literal(chunkEncoded)), Literal("utf-8")), longString)
  }

  test("initcap unit test") {
    checkEvaluation(InitCap(Literal.create(null, StringType)), null)
    checkEvaluation(InitCap(Literal("a b")), "A B")
    checkEvaluation(InitCap(Literal(" a")), " A")
    checkEvaluation(InitCap(Literal("the test")), "The Test")
    checkEvaluation(InitCap(Literal("sParK")), "Spark")
    // scalastyle:off
    // non ascii characters are not allowed in the code, so we disable the scalastyle here.
    checkEvaluation(InitCap(Literal("世界")), "世界")
    // scalastyle:on
  }

  test("Levenshtein distance threshold") {
    checkEvaluation(Levenshtein(Literal("kitten"), Literal("sitting"), Some(Literal(2))), -1)

    // null inputs, including a null threshold, yield null rather than a distance
    checkEvaluation(
      Levenshtein(Literal.create(null, StringType), Literal("sitting"), Some(Literal(2))), null)
    checkEvaluation(
      Levenshtein(Literal("kitten"), Literal.create(null, StringType), Some(Literal(2))), null)
    checkEvaluation(
      Levenshtein(Literal("kitten"), Literal("sitting"), Some(Literal.create(null, IntegerType))),
      null)

    checkEvaluation(Levenshtein(Literal(""), Literal(""), Some(Literal(0))), 0)
    checkEvaluation(Levenshtein(Literal("aaapppp"), Literal(""), Some(Literal(8))), 7)
    checkEvaluation(Levenshtein(Literal("aaapppp"), Literal(""), Some(Literal(7))), 7)
    checkEvaluation(Levenshtein(Literal("aaapppp"), Literal(""), Some(Literal(6))), -1)

    checkEvaluation(Levenshtein(Literal("elephant"), Literal("hippo"), Some(Literal(7))), 7)
    checkEvaluation(Levenshtein(Literal("elephant"), Literal("hippo"), Some(Literal(6))), -1)
    checkEvaluation(Levenshtein(Literal("hippo"), Literal("elephant"), Some(Literal(7))), 7)
    checkEvaluation(Levenshtein(Literal("hippo"), Literal("elephant"), Some(Literal(6))), -1)

    // empty strings
    checkEvaluation(Levenshtein(Literal(""), Literal(""), Some(Literal(0))), 0)
    checkEvaluation(Levenshtein(Literal("aaapppp"), Literal(""), Some(Literal(8))), 7)
    checkEvaluation(Levenshtein(Literal("aaapppp"), Literal(""), Some(Literal(7))), 7)
    checkEvaluation(Levenshtein(Literal("aaapppp"), Literal(""), Some(Literal(6))), -1)

    // unequal strings, zero threshold
    checkEvaluation(Levenshtein(Literal("b"), Literal("a"), Some(Literal(0))), -1)
    checkEvaluation(Levenshtein(Literal("a"), Literal("b"), Some(Literal(0))), -1)

    // equal strings
    checkEvaluation(Levenshtein(Literal("aa"), Literal("aa"), Some(Literal(0))), 0)
    checkEvaluation(Levenshtein(Literal("aa"), Literal("aa"), Some(Literal(2))), 0)

    // same length
    checkEvaluation(Levenshtein(Literal("aaa"), Literal("bbb"), Some(Literal(2))), -1)
    checkEvaluation(Levenshtein(Literal("aaa"), Literal("bbb"), Some(Literal(3))), 3)

    // big stripe
    checkEvaluation(Levenshtein(Literal("aaaaaa"), Literal("b"), Some(Literal(10))), 6)

    // distance less than threshold
    checkEvaluation(Levenshtein(Literal("aaapppp"), Literal("b"), Some(Literal(8))), 7)
    checkEvaluation(Levenshtein(Literal("a"), Literal("bbb"), Some(Literal(4))), 3)

    // distance equal to threshold
    checkEvaluation(Levenshtein(Literal("aaapppp"), Literal("b"), Some(Literal(7))), 7)
    checkEvaluation(Levenshtein(Literal("a"), Literal("bbb"), Some(Literal(3))), 3)

    // distance greater than threshold
    checkEvaluation(Levenshtein(Literal("a"), Literal("bbb"), Some(Literal(2))), -1)
    checkEvaluation(Levenshtein(Literal("bbb"), Literal("a"), Some(Literal(2))), -1)
    checkEvaluation(Levenshtein(Literal("aaapppp"), Literal("b"), Some(Literal(6))), -1)

    // stripe runs off array, strings not similar
    checkEvaluation(Levenshtein(Literal("a"), Literal("bbb"), Some(Literal(1))), -1)
    checkEvaluation(Levenshtein(Literal("bbb"), Literal("a"), Some(Literal(1))), -1)

    // stripe runs off array, strings are similar
    checkEvaluation(Levenshtein(Literal("12345"), Literal("1234567"), Some(Literal(1))), -1)
    checkEvaluation(Levenshtein(Literal("1234567"), Literal("12345"), Some(Literal(1))), -1)

    // old getLevenshteinDistance test cases
    checkEvaluation(Levenshtein(Literal("frog"), Literal("fog"), Some(Literal(1))), 1)
    checkEvaluation(Levenshtein(Literal("fly"), Literal("ant"), Some(Literal(3))), 3)
    checkEvaluation(Levenshtein(Literal("elephant"), Literal("hippo"), Some(Literal(7))), 7)
    checkEvaluation(Levenshtein(Literal("elephant"), Literal("hippo"), Some(Literal(6))), -1)
    checkEvaluation(Levenshtein(Literal("hippo"), Literal("elephant"), Some(Literal(7))), 7)
    checkEvaluation(Levenshtein(Literal("hippo"), Literal("elephant"), Some(Literal(6))), -1)
    checkEvaluation(Levenshtein(Literal("hippo"), Literal("zzzzzzzz"), Some(Literal(8))), 8)
    checkEvaluation(Levenshtein(Literal("zzzzzzzz"), Literal("hippo"), Some(Literal(8))), 8)
    checkEvaluation(Levenshtein(Literal("hello"), Literal("hallo"), Some(Literal(1))), 1)

    checkEvaluation(Levenshtein(Literal("frog"), Literal("fog"),
      Some(Literal(Integer.MAX_VALUE))), 1)
    checkEvaluation(Levenshtein(Literal("fly"), Literal("ant"),
      Some(Literal(Integer.MAX_VALUE))), 3)
    checkEvaluation(Levenshtein(Literal("elephant"), Literal("hippo"),
      Some(Literal(Integer.MAX_VALUE))), 7)
    checkEvaluation(Levenshtein(Literal("hippo"), Literal("elephant"),
      Some(Literal(Integer.MAX_VALUE))), 7)
    checkEvaluation(Levenshtein(Literal("hippo"), Literal("zzzzzzzz"),
      Some(Literal(Integer.MAX_VALUE))), 8)
    checkEvaluation(Levenshtein(Literal("zzzzzzzz"), Literal("hippo"),
      Some(Literal(Integer.MAX_VALUE))), 8)
    checkEvaluation(Levenshtein(Literal("hello"), Literal("hallo"),
      Some(Literal(Integer.MAX_VALUE))), 1)
    checkEvaluation(Levenshtein(Literal("abc"), Literal("acb"),
      Some(Literal(1))), -1)

    // scalastyle:off
    // non ascii characters are not allowed in the code, so we disable the scalastyle here.
    checkEvaluation(Levenshtein(Literal("千世"), Literal("fog"), Some(Literal(3))), 3)
    checkEvaluation(Levenshtein(Literal("世界千世"), Literal("大a界b"), Some(Literal(4))), 4)
    // scalastyle:on
  }

  test("Levenshtein distance") {
    checkEvaluation(Levenshtein(Literal.create(null, StringType), Literal("")), null)
    checkEvaluation(Levenshtein(Literal(""), Literal.create(null, StringType)), null)
    checkEvaluation(Levenshtein(Literal(""), Literal("")), 0)
    checkEvaluation(Levenshtein(Literal("abc"), Literal("abc")), 0)
    checkEvaluation(Levenshtein(Literal("kitten"), Literal("sitting")), 3)
    checkEvaluation(Levenshtein(Literal("frog"), Literal("fog")), 1)
    // scalastyle:off
    // non ascii characters are not allowed in the code, so we disable the scalastyle here.
    checkEvaluation(Levenshtein(Literal("千世"), Literal("fog")), 3)
    checkEvaluation(Levenshtein(Literal("世界千世"), Literal("大a界b")), 4)
    // scalastyle:on

    // Test escaping of arguments:
    GenerateUnsafeProjection.generate(Levenshtein(Literal("\"quotea"), Literal("\"quoteb")) :: Nil)
  }

  test("Jaro-Winkler similarity") {
    // Identical strings
    checkEvaluation(JaroWinkler(Literal("ABC"), Literal("ABC")), 1.0)
    // Completely different
    checkEvaluation(JaroWinkler(Literal("ABC"), Literal("XYZ")), 0.0)
    // Empty strings
    checkEvaluation(JaroWinkler(Literal(""), Literal("")), 1.0)
    checkEvaluation(JaroWinkler(Literal("ABC"), Literal("")), 0.0)
    checkEvaluation(JaroWinkler(Literal(""), Literal("ABC")), 0.0)
    // Classic example: MARTHA vs MARHTA (well-known reference value)
    checkEvaluation(JaroWinkler(Literal("MARTHA"), Literal("MARHTA")), 0.9611111111111111)
    // Another well-known example
    checkEvaluation(JaroWinkler(Literal("DWAYNE"), Literal("DUANE")), 0.8400000000000001)
    // Symmetry: jaro_winkler(a, b) == jaro_winkler(b, a)
    checkEvaluation(JaroWinkler(Literal("MARHTA"), Literal("MARTHA")), 0.9611111111111111)
    checkEvaluation(JaroWinkler(Literal("sitting"), Literal("kitten")),
      JaroWinkler(Literal("kitten"), Literal("sitting")).eval(null))
    // Strings with very different lengths
    assert(JaroWinkler(Literal("a"), Literal("abcdefgh")).eval(null)
      .asInstanceOf[Double] > 0.0)
    checkEvaluation(JaroWinkler(Literal("abc"), Literal("abcdefgh")),
      JaroWinkler(Literal("abcdefgh"), Literal("abc")).eval(null))
    // Single character strings
    checkEvaluation(JaroWinkler(Literal("a"), Literal("a")), 1.0)
    checkEvaluation(JaroWinkler(Literal("a"), Literal("b")), 0.0)
    // Multi-byte (Japanese) strings
    // scalastyle:off nonascii
    checkEvaluation(JaroWinkler(Literal("東京都"), Literal("東京都")), 1.0)
    checkEvaluation(JaroWinkler(Literal("東京都"), Literal("東京府")),
      JaroWinkler(Literal("東京府"), Literal("東京都")).eval(null))
    assert(JaroWinkler(Literal("東京都"), Literal("東京府")).eval(null)
      .asInstanceOf[Double] > 0.8)
    // scalastyle:on nonascii
    // Null handling
    checkEvaluation(JaroWinkler(Literal.create(null, StringType), Literal("ABC")), null)
    checkEvaluation(JaroWinkler(Literal("ABC"), Literal.create(null, StringType)), null)
  }

  test("soundex unit test") {
    checkEvaluation(SoundEx(Literal("ZIN")), "Z500")
    checkEvaluation(SoundEx(Literal("SU")), "S000")
    checkEvaluation(SoundEx(Literal("")), "")
    checkEvaluation(SoundEx(Literal.create(null, StringType)), null)

    // scalastyle:off
    // non ascii characters are not allowed in the code, so we disable the scalastyle here.
    checkEvaluation(SoundEx(Literal("测试")), "测试")
    checkEvaluation(SoundEx(Literal("Tschüss")), "T220")
    // scalastyle:on
    checkEvaluation(SoundEx(Literal("zZ")), "Z000", create_row("s8"))
    checkEvaluation(SoundEx(Literal("RAGSSEEESSSVEEWE")), "R221")
    checkEvaluation(SoundEx(Literal("Ashcraft")), "A261")
    checkEvaluation(SoundEx(Literal("Aswcraft")), "A261")
    checkEvaluation(SoundEx(Literal("Tymczak")), "T522")
    checkEvaluation(SoundEx(Literal("Pfister")), "P236")
    checkEvaluation(SoundEx(Literal("Miller")), "M460")
    checkEvaluation(SoundEx(Literal("Peterson")), "P362")
    checkEvaluation(SoundEx(Literal("Peters")), "P362")
    checkEvaluation(SoundEx(Literal("Auerbach")), "A612")
    checkEvaluation(SoundEx(Literal("Uhrbach")), "U612")
    checkEvaluation(SoundEx(Literal("Moskowitz")), "M232")
    checkEvaluation(SoundEx(Literal("Moskovitz")), "M213")
    checkEvaluation(SoundEx(Literal("relyheewsgeessg")), "R422")
    checkEvaluation(SoundEx(Literal("!!")), "!!")
  }

  test("replace") {
    checkEvaluation(
      StringReplace(Literal("replace"), Literal("pl"), Literal("123")), "re123ace")
    checkEvaluation(StringReplace(Literal("replace"), Literal("pl"), Literal("")), "reace")
    checkEvaluation(StringReplace(Literal("replace"), Literal(""), Literal("123")), "replace")
    checkEvaluation(StringReplace(Literal.create(null, StringType),
      Literal("pl"), Literal("123")), null)
    checkEvaluation(StringReplace(Literal("replace"),
      Literal.create(null, StringType), Literal("123")), null)
    checkEvaluation(StringReplace(Literal("replace"),
      Literal("pl"), Literal.create(null, StringType)), null)
    // test for multiple replace
    checkEvaluation(StringReplace(Literal("abcabc"), Literal("b"), Literal("12")), "a12ca12c")
    checkEvaluation(StringReplace(Literal("abcdabcd"), Literal("bc"), Literal("")), "adad")
    // scalastyle:off
    // non ascii characters are not allowed in the source code, so we disable the scalastyle.
    checkEvaluation(StringReplace(Literal("花花世界"), Literal("花世"), Literal("ab")), "花ab界")
    // scalastyle:on
  }

  test("overlay for string") {
    checkEvaluation(new Overlay(Literal("Spark SQL"), Literal("_"),
      Literal.create(6, IntegerType)), "Spark_SQL")
    checkEvaluation(new Overlay(Literal("Spark SQL"), Literal("CORE"),
      Literal.create(7, IntegerType)), "Spark CORE")
    checkEvaluation(Overlay(Literal("Spark SQL"), Literal("ANSI "),
      Literal.create(7, IntegerType), Literal.create(0, IntegerType)), "Spark ANSI SQL")
    checkEvaluation(Overlay(Literal("Spark SQL"), Literal("tructured"),
      Literal.create(2, IntegerType), Literal.create(4, IntegerType)), "Structured SQL")
    checkEvaluation(new Overlay(Literal.create(null, StringType), Literal("_"),
      Literal.create(6, IntegerType)), null)
    checkEvaluation(new Overlay(Literal.create(null, StringType), Literal("CORE"),
      Literal.create(7, IntegerType)), null)
    checkEvaluation(Overlay(Literal.create(null, StringType), Literal("ANSI "),
      Literal.create(7, IntegerType), Literal.create(0, IntegerType)), null)
    checkEvaluation(Overlay(Literal.create(null, StringType), Literal("tructured"),
      Literal.create(2, IntegerType), Literal.create(4, IntegerType)), null)
    // scalastyle:off
    // non ascii characters are not allowed in the source code, so we disable the scalastyle.
    checkEvaluation(new Overlay(Literal("Spark的SQL"), Literal("_"),
      Literal.create(6, IntegerType)), "Spark_SQL")
    // scalastyle:on
    // position greater than the length of input string
    checkEvaluation(new Overlay(Literal("Spark SQL"), Literal("_"),
      Literal.create(10, IntegerType)), "Spark SQL_")
    checkEvaluation(Overlay(Literal("Spark SQL"), Literal("_"),
      Literal.create(10, IntegerType), Literal.create(4, IntegerType)), "Spark SQL_")
    // position is zero
    checkEvaluation(new Overlay(Literal("Spark SQL"), Literal("__"),
      Literal.create(0, IntegerType)), "__park SQL")
    checkEvaluation(Overlay(Literal("Spark SQL"), Literal("__"),
      Literal.create(0, IntegerType), Literal.create(4, IntegerType)), "__rk SQL")
    // position is negative
    checkEvaluation(new Overlay(Literal("Spark SQL"), Literal("__"),
      Literal.create(-10, IntegerType)), "__park SQL")
    checkEvaluation(Overlay(Literal("Spark SQL"), Literal("__"),
      Literal.create(-10, IntegerType), Literal.create(4, IntegerType)), "__rk SQL")
    // SPARK-58713: `pos - 1` and `pos + len` must not overflow the int range. Before the
    // fix each of these duplicated the input around the replacement.
    checkEvaluation(Overlay(Literal("Spark SQL"), Literal("_"),
      Literal.create(Int.MaxValue, IntegerType), Literal.create(5, IntegerType)), "Spark SQL_")
    checkEvaluation(new Overlay(Literal("Spark SQL"), Literal("_"),
      Literal.create(Int.MaxValue, IntegerType)), "Spark SQL_")
    checkEvaluation(Overlay(Literal("Spark SQL"), Literal("_"),
      Literal.create(Int.MaxValue - 2, IntegerType), Literal.create(10, IntegerType)),
      "Spark SQL_")
    checkEvaluation(Overlay(Literal("Spark SQL"), Literal("_"),
      Literal.create(Int.MinValue, IntegerType), Literal.create(1, IntegerType)), "_Spark SQL")
    checkEvaluation(new Overlay(Literal("Spark SQL"), Literal("_"),
      Literal.create(Int.MinValue, IntegerType)), "_Spark SQL")
    // SPARK-58713: with a zero length the tail starts at `Int.MinValue` itself. This used to
    // drop the last character and disagree with the binary overload below.
    checkEvaluation(Overlay(Literal("Spark SQL"), Literal("_"),
      Literal.create(Int.MinValue, IntegerType), Literal.create(0, IntegerType)), "_Spark SQL")
    checkEvaluation(Overlay(Literal("Spark SQL"), Literal("_"),
      Literal.create(Int.MinValue + 1, IntegerType), Literal.create(0, IntegerType)), "_Spark SQL")
    // A multi-byte input keeps every character, and an empty input has no tail to keep.
    // scalastyle:off nonascii
    checkEvaluation(Overlay(Literal("caf\u00e9 SQL"), Literal("_"),
      Literal.create(Int.MinValue, IntegerType), Literal.create(0, IntegerType)), "_caf\u00e9 SQL")
    // scalastyle:on nonascii
    checkEvaluation(Overlay(Literal(""), Literal("_"),
      Literal.create(Int.MinValue, IntegerType), Literal.create(0, IntegerType)), "_")
  }

  test("SPARK-58713: overlay position arithmetic is collation-independent") {
    // `Overlay` builds its result from character positions and `substringSQL`, and never
    // consults the collation - `CollationSupport` defines no collation-aware overlay - so
    // the clamped out-of-range positions fixed above produce the same result under every
    // collation. The mixed case of the expected values also shows nothing is case folded.
    Seq("UTF8_BINARY", "UTF8_LCASE", "UNICODE", "UNICODE_CI").foreach { collation =>
      val st = StringType(collation)
      val input = Literal.create("Spark SQL", st)
      val replace = Literal.create("_", st)
      checkEvaluation(Overlay(input, replace,
        Literal.create(Int.MaxValue, IntegerType), Literal.create(5, IntegerType)),
        "Spark SQL_")
      checkEvaluation(new Overlay(input, replace,
        Literal.create(Int.MaxValue, IntegerType)), "Spark SQL_")
      checkEvaluation(Overlay(input, replace,
        Literal.create(Int.MaxValue - 2, IntegerType), Literal.create(10, IntegerType)),
        "Spark SQL_")
      checkEvaluation(Overlay(input, replace,
        Literal.create(Int.MinValue, IntegerType), Literal.create(1, IntegerType)),
        "_Spark SQL")
      checkEvaluation(new Overlay(input, replace,
        Literal.create(Int.MinValue, IntegerType)), "_Spark SQL")
    }
  }

  test("overlay for byte array") {
    val input = Literal(Array[Byte](1, 2, 3, 4, 5, 6, 7, 8, 9))
    checkEvaluation(new Overlay(input, Literal(Array[Byte](-1)),
      Literal.create(6, IntegerType)), Array[Byte](1, 2, 3, 4, 5, -1, 7, 8, 9))
    checkEvaluation(new Overlay(input, Literal(Array[Byte](-1, -1, -1, -1)),
      Literal.create(7, IntegerType)), Array[Byte](1, 2, 3, 4, 5, 6, -1, -1, -1, -1))
    checkEvaluation(Overlay(input, Literal(Array[Byte](-1, -1)), Literal.create(7, IntegerType),
      Literal.create(0, IntegerType)), Array[Byte](1, 2, 3, 4, 5, 6, -1, -1, 7, 8, 9))
    checkEvaluation(Overlay(input, Literal(Array[Byte](-1, -1, -1, -1, -1)),
      Literal.create(2, IntegerType), Literal.create(4, IntegerType)),
      Array[Byte](1, -1, -1, -1, -1, -1, 6, 7, 8, 9))

    val nullInput = Literal.create(null, BinaryType)
    checkEvaluation(new Overlay(nullInput, Literal(Array[Byte](-1)),
      Literal.create(6, IntegerType)), null)
    checkEvaluation(new Overlay(nullInput, Literal(Array[Byte](-1, -1, -1, -1)),
      Literal.create(7, IntegerType)), null)
    checkEvaluation(Overlay(nullInput, Literal(Array[Byte](-1, -1)),
      Literal.create(7, IntegerType), Literal.create(0, IntegerType)), null)
    checkEvaluation(Overlay(nullInput, Literal(Array[Byte](-1, -1, -1, -1, -1)),
      Literal.create(2, IntegerType), Literal.create(4, IntegerType)), null)
    // position greater than the length of input byte array
    checkEvaluation(new Overlay(input, Literal(Array[Byte](-1)),
      Literal.create(10, IntegerType)), Array[Byte](1, 2, 3, 4, 5, 6, 7, 8, 9, -1))
    checkEvaluation(Overlay(input, Literal(Array[Byte](-1)), Literal.create(10, IntegerType),
      Literal.create(4, IntegerType)), Array[Byte](1, 2, 3, 4, 5, 6, 7, 8, 9, -1))
    // position is zero
    checkEvaluation(new Overlay(input, Literal(Array[Byte](-1, -1)),
      Literal.create(0, IntegerType)), Array[Byte](-1, -1, 2, 3, 4, 5, 6, 7, 8, 9))
    checkEvaluation(Overlay(input, Literal(Array[Byte](-1, -1)), Literal.create(0, IntegerType),
      Literal.create(4, IntegerType)), Array[Byte](-1, -1, 4, 5, 6, 7, 8, 9))
    // position is negative
    checkEvaluation(new Overlay(input, Literal(Array[Byte](-1, -1)),
      Literal.create(-10, IntegerType)), Array[Byte](-1, -1, 2, 3, 4, 5, 6, 7, 8, 9))
    checkEvaluation(Overlay(input, Literal(Array[Byte](-1, -1)), Literal.create(-10, IntegerType),
      Literal.create(4, IntegerType)), Array[Byte](-1, -1, 4, 5, 6, 7, 8, 9))
    // SPARK-58713: `pos - 1` and `pos + len` must not overflow the int range. Before the
    // fix each of these duplicated the input around the replacement.
    checkEvaluation(Overlay(input, Literal(Array[Byte](-1)),
      Literal.create(Int.MaxValue, IntegerType), Literal.create(5, IntegerType)),
      Array[Byte](1, 2, 3, 4, 5, 6, 7, 8, 9, -1))
    checkEvaluation(new Overlay(input, Literal(Array[Byte](-1)),
      Literal.create(Int.MaxValue, IntegerType)), Array[Byte](1, 2, 3, 4, 5, 6, 7, 8, 9, -1))
    checkEvaluation(Overlay(input, Literal(Array[Byte](-1)),
      Literal.create(Int.MaxValue - 2, IntegerType), Literal.create(10, IntegerType)),
      Array[Byte](1, 2, 3, 4, 5, 6, 7, 8, 9, -1))
    checkEvaluation(Overlay(input, Literal(Array[Byte](-1)),
      Literal.create(Int.MinValue, IntegerType), Literal.create(1, IntegerType)),
      Array[Byte](-1, 1, 2, 3, 4, 5, 6, 7, 8, 9))
    checkEvaluation(new Overlay(input, Literal(Array[Byte](-1)),
      Literal.create(Int.MinValue, IntegerType)), Array[Byte](-1, 1, 2, 3, 4, 5, 6, 7, 8, 9))
    // SPARK-58713: the zero-length case must agree with the string overload above.
    checkEvaluation(Overlay(input, Literal(Array[Byte](-1)),
      Literal.create(Int.MinValue, IntegerType), Literal.create(0, IntegerType)),
      Array[Byte](-1, 1, 2, 3, 4, 5, 6, 7, 8, 9))
  }

  test("Check Overlay.checkInputDataTypes results") {
    assert(new Overlay(Literal("Spark SQL"), Literal("_"),
      Literal.create(6, IntegerType)).checkInputDataTypes().isSuccess)
    assert(Overlay(Literal("Spark SQL"), Literal("ANSI "), Literal.create(7, IntegerType),
      Literal.create(0, IntegerType)).checkInputDataTypes().isSuccess)
    assert(new Overlay(Literal.create("Spark SQL".getBytes), Literal.create("_".getBytes),
      Literal.create(6, IntegerType)).checkInputDataTypes().isSuccess)
    assert(Overlay(Literal.create("Spark SQL".getBytes), Literal.create("ANSI ".getBytes),
      Literal.create(7, IntegerType), Literal.create(0, IntegerType))
      .checkInputDataTypes().isSuccess)
    assert(new Overlay(Literal.create(1), Literal.create(2), Literal.create(0, IntegerType))
      .checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(0),
          "requiredType" -> "(\"STRING\" or \"BINARY\")",
          "inputSql" -> "\"1\"",
          "inputType" -> "\"INT\""
        )
      )
    )
    assert(Overlay(Literal("Spark SQL"), Literal.create(2), Literal.create(7, IntegerType),
      Literal.create(0, IntegerType)).checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(1),
          "requiredType" -> "(\"STRING\" or \"BINARY\")",
          "inputSql" -> "\"2\"",
          "inputType" -> "\"INT\""
        )
      )
    )
  }

  test("translate") {
    checkEvaluation(
      StringTranslate(Literal("translate"), Literal("rnlt"), Literal("123")), "1a2s3ae")
    checkEvaluation(StringTranslate(Literal("translate"), Literal(""), Literal("123")), "translate")
    checkEvaluation(StringTranslate(Literal("translate"), Literal("rnlt"), Literal("")), "asae")
    // A literal U+0000 in `to` is preserved as a one-character replacement, not deletion.
    checkEvaluation(StringTranslate(Literal("A"), Literal("A"), Literal("\u0000")), "\u0000")
    // Mixed literal U+0000 replacement and deletion: A -> U+0000, B -> X, C and D deleted.
    checkEvaluation(
      StringTranslate(Literal("ABCD"), Literal("ABCD"), Literal("\u0000" + "X")), "\u0000" + "X")
    // test for multiple mapping
    checkEvaluation(StringTranslate(Literal("abcd"), Literal("aba"), Literal("123")), "12cd")
    checkEvaluation(StringTranslate(Literal("abcd"), Literal("aba"), Literal("12")), "12cd")
    // scalastyle:off
    // non ascii characters are not allowed in the source code, so we disable the scalastyle.
    checkEvaluation(StringTranslate(Literal("花花世界"), Literal("花界"), Literal("ab")), "aa世b")
    // test for unicode characters whose code point >= 0x10000
    checkEvaluation(
      StringTranslate(
        Literal("\uD840\uDC0Bxyza\uD867\uDE49c123b\uD842\uDFB7\uD867\uDE3D"),
        Literal("\uD867\uDE3Da\uD842\uDFB7b\uD840\uDC0Bc\uD867\uDE49c"),
        Literal("1\uD83C\uDF3B2\uD83C\uDF37\uD83D\uDC15\uD83D\uDC08\uD83C\uDF38")),
      "\uD83D\uDC15xyz\uD83C\uDF3B\uD83C\uDF38\uD83D\uDC08123\uD83C\uDF3721")
    // scalastyle:on
  }

  test("TRIM") {
    val s = $"a".string.at(0)
    checkEvaluation(StringTrim(Literal(" aa  ")), "aa", create_row(" abdef "))
    checkEvaluation(StringTrim("aa", "a"), "", create_row(" abdef "))
    checkEvaluation(StringTrim(Literal(" aabbtrimccc"), "ab cd"), "trim", create_row("bdef"))
    checkEvaluation(StringTrim(Literal("a<a >@>.,>"), "a.,@<>"), " ", create_row(" abdef "))
    checkEvaluation(StringTrim(s), "abdef", create_row(" abdef "))
    checkEvaluation(StringTrim(s, "abd"), "ef", create_row("abdefa"))
    checkEvaluation(StringTrim(s, "a"), "bdef", create_row("aaabdefaaaa"))
    checkEvaluation(StringTrim(s, "SLSQ"), "park", create_row("SSparkSQLS"))

    // scalastyle:off
    // non ascii characters are not allowed in the source code, so we disable the scalastyle.
    checkEvaluation(StringTrim(s), "花花世界", create_row("  花花世界 "))
    checkEvaluation(StringTrim(s, "花世界"), "", create_row("花花世界花花"))
    checkEvaluation(StringTrim(s, "花 "), "世界", create_row(" 花花世界花花"))
    checkEvaluation(StringTrim(s, "花 "), "世界", create_row(" 花 花 世界 花 花 "))
    checkEvaluation(StringTrim(s, "a花世"), "界", create_row("aa花花世界花花aa"))
    checkEvaluation(StringTrim(s, "a@#( )"), "花花世界花花", create_row("aa()花花世界花花@ #"))
    checkEvaluation(StringTrim(Literal("花trim"), "花 "), "trim", create_row(" abdef "))
    // scalastyle:on
    checkEvaluation(StringTrim(Literal("a"), Literal.create(null, StringType)), null)
    checkEvaluation(StringTrim(Literal.create(null, StringType), Literal("a")), null)

    // Test escaping of arguments
    GenerateUnsafeProjection.generate(StringTrim(Literal("\"quote"), Literal("\"quote")) :: Nil)

    checkEvaluation(StringTrim(Literal("yxTomxx"), Literal("xyz")), "Tom")
    checkEvaluation(StringTrim(Literal("xxxbarxxx"), Literal("x")), "bar")
  }

  test("default trim uses collation-aware space matching") {
    val nbsp = 0xA0.toChar.toString
    val source = nbsp + "abc" + nbsp

    // Case-insensitive ICU collations treat NBSP as equal to ASCII space, so the default
    // (unary) trim removes it, matching the explicit two-argument form with a space trim string.
    for (collationName <- Seq("UNICODE_CI", "UNICODE_CI_AI", "en_CI")) {
      val collationId = CollationFactory.collationNameToId(collationName)
      val src = Literal.create(source, StringType(collationId))
      val space = Literal.create(" ", StringType(collationId))

      checkEvaluation(StringTrimLeft(src), "abc" + nbsp)
      checkEvaluation(StringTrimRight(src), nbsp + "abc")
      checkEvaluation(StringTrim(src), "abc")

      // The unary form matches the explicit two-argument form with a space trim string.
      checkEvaluation(StringTrimLeft(src), StringTrimLeft(src, space).eval())
      checkEvaluation(StringTrimRight(src), StringTrimRight(src, space).eval())
      checkEvaluation(StringTrim(src), StringTrim(src, space).eval())

      // Mixed padding of NBSP and ASCII space is fully trimmed.
      val mixed = Literal.create(nbsp + " abc " + nbsp, StringType(collationId))
      checkEvaluation(StringTrim(mixed), "abc")

      // A string consisting solely of space separators trims to empty.
      val allSpaces = Literal.create(nbsp + " " + nbsp, StringType(collationId))
      checkEvaluation(StringTrimLeft(allSpaces), "")
      checkEvaluation(StringTrimRight(allSpaces), "")
      checkEvaluation(StringTrim(allSpaces), "")
    }

    // Case-sensitive collations keep the existing binary behavior: NBSP is preserved.
    for (collationName <- Seq("UNICODE", "UTF8_BINARY", "UTF8_LCASE")) {
      val collationId = CollationFactory.collationNameToId(collationName)
      val src = Literal.create(source, StringType(collationId))

      checkEvaluation(StringTrimLeft(src), source)
      checkEvaluation(StringTrimRight(src), source)
      checkEvaluation(StringTrim(src), source)
    }
  }

  test("LTRIM") {
    val s = $"a".string.at(0)
    checkEvaluation(StringTrimLeft(Literal(" aa  ")), "aa  ", create_row(" abdef "))
    checkEvaluation(StringTrimLeft(Literal("aa"), "a"), "", create_row(" abdef "))
    checkEvaluation(StringTrimLeft(Literal("aa "), "a "), "", create_row(" abdef "))
    checkEvaluation(StringTrimLeft(Literal("aabbcaaaa"), "ab"), "caaaa", create_row(" abdef "))
    checkEvaluation(StringTrimLeft(s), "abdef ", create_row(" abdef "))
    checkEvaluation(StringTrimLeft(s, "a"), "bdefa", create_row("abdefa"))
    checkEvaluation(StringTrimLeft(s, "a "), "bdefaaaa", create_row(" aaabdefaaaa"))
    checkEvaluation(StringTrimLeft(s, "Spk"), "arkSQLS", create_row("SSparkSQLS"))

    // scalastyle:off
    // non ascii characters are not allowed in the source code, so we disable the scalastyle.
    checkEvaluation(StringTrimLeft(s), "花花世界 ", create_row("  花花世界 "))
    checkEvaluation(StringTrimLeft(s, "花"), "世界花花", create_row("花花世界花花"))
    checkEvaluation(StringTrimLeft(s, "花 世"), "界花花", create_row(" 花花世界花花"))
    checkEvaluation(StringTrimLeft(s, "花"), "a花花世界花花 ", create_row("a花花世界花花 "))
    checkEvaluation(StringTrimLeft(s, "a花界"), "世界花花aa", create_row("aa花花世界花花aa"))
    checkEvaluation(StringTrimLeft(s, "a世界"), "花花世界花花", create_row("花花世界花花"))
    // scalastyle:on
    checkEvaluation(StringTrimLeft(Literal.create(null, StringType), Literal("a")), null)
    checkEvaluation(StringTrimLeft(Literal("a"), Literal.create(null, StringType)), null)

    // Test escaping of arguments
    GenerateUnsafeProjection.generate(
      StringTrimLeft(Literal("\"quote"), Literal("\"quote")) :: Nil)

    checkEvaluation(StringTrimLeft(Literal("zzzytest"), Literal("xyz")), "test")
    checkEvaluation(StringTrimLeft(Literal("zzzytestxyz"), Literal("xyz")), "testxyz")
    checkEvaluation(StringTrimLeft(Literal("xyxXxyLAST WORD"), Literal("xy")), "XxyLAST WORD")
  }

  test("RTRIM") {
    val s = $"a".string.at(0)
    checkEvaluation(StringTrimRight(Literal(" aa  ")), " aa", create_row(" abdef "))
    checkEvaluation(StringTrimRight(Literal("a"), "a"), "", create_row(" abdef "))
    checkEvaluation(StringTrimRight(Literal("ab"), "ab"), "", create_row(" abdef "))
    checkEvaluation(StringTrimRight(Literal("aabbaaaa %"), "a %"), "aabb", create_row("def"))
    checkEvaluation(StringTrimRight(s), " abdef", create_row(" abdef "))
    checkEvaluation(StringTrimRight(s, "a"), "abdef", create_row("abdefa"))
    checkEvaluation(StringTrimRight(s, "abf de"), "", create_row(" aaabdefaaaa"))
    checkEvaluation(StringTrimRight(s, "S*&"), "SSparkSQL", create_row("SSparkSQLS*"))

    // scalastyle:off
    // non ascii characters are not allowed in the source code, so we disable the scalastyle.
    checkEvaluation(StringTrimRight(Literal("a"), "花"), "a", create_row(" abdef "))
    checkEvaluation(StringTrimRight(Literal("花"), "a"), "花", create_row(" abdef "))
    checkEvaluation(StringTrimRight(Literal("花花世界"), "界花世"), "", create_row(" abdef "))
    checkEvaluation(StringTrimRight(s), "  花花世界", create_row("  花花世界 "))
    checkEvaluation(StringTrimRight(s, "花a#"), "花花世界", create_row("花花世界花花###aa花"))
    checkEvaluation(StringTrimRight(s, "花"), "", create_row("花花花花"))
    checkEvaluation(StringTrimRight(s, "花 界b@"), " 花花世", create_row(" 花花世 b界@花花 "))
    // scalastyle:on
    checkEvaluation(StringTrimRight(Literal("a"), Literal.create(null, StringType)), null)
    checkEvaluation(StringTrimRight(Literal.create(null, StringType), Literal("a")), null)

    // Test escaping of arguments
    GenerateUnsafeProjection.generate(
      StringTrimRight(Literal("\"quote"), Literal("\"quote")) :: Nil)

    checkEvaluation(StringTrimRight(Literal("testxxzx"), Literal("xyz")), "test")
    checkEvaluation(StringTrimRight(Literal("xyztestxxzx"), Literal("xyz")), "xyztest")
    checkEvaluation(StringTrimRight(Literal("TURNERyxXxy"), Literal("xy")), "TURNERyxX")
  }

  test("FORMAT") {
    checkEvaluation(FormatString(Literal("aa%d%s"), Literal(123), Literal("a")), "aa123a")
    checkEvaluation(FormatString(Literal("aa")), "aa", create_row(null))
    checkEvaluation(FormatString(Literal("aa%d%s"), Literal(123), Literal("a")), "aa123a")
    checkEvaluation(FormatString(Literal("aa%d%s"), 12, "cc"), "aa12cc")

    checkEvaluation(FormatString(Literal.create(null, StringType), 12, "cc"), null)
    checkEvaluation(
      FormatString(Literal("aa%d%s"), Literal.create(null, IntegerType), "cc"), "aanullcc")
    checkEvaluation(
      FormatString(Literal("aa%d%s"), 12, Literal.create(null, StringType)), "aa12null")

    // Test escaping of arguments
    GenerateUnsafeProjection.generate(FormatString(Literal("\"quote"), Literal("\"quote")) :: Nil)
  }

  test("FormatString with decimal arguments") {
    checkEvaluation(FormatString(Literal("%f"), Literal(Decimal("1.5"))), "1.500000")
    checkEvaluation(FormatString(Literal("%.2f"), Literal(Decimal("1234.5"))), "1234.50")
    checkEvaluation(FormatString(Literal("%,.2f"), Literal(Decimal("1234.5"))), "1,234.50")
    checkEvaluation(FormatString(Literal("%e"), Literal(Decimal("1.5"))), "1.500000e+00")
    checkEvaluation(FormatString(Literal("%g"), Literal(Decimal("1.5"))), "1.50000")

    // %a is not supported for decimals: Formatter accepts it only for float and double.
    checkExceptionInExpression[IllegalFormatConversionException](
      FormatString(Literal("%a"), Literal(Decimal("1.5"))), "a != java.math.BigDecimal")

    // Not routed through a double, so digits beyond double precision survive.
    checkEvaluation(
      FormatString(Literal("%.20f"), Literal(Decimal("0.10000000000000000001"))),
      "0.10000000000000000001")

    // %s is unchanged, because Decimal.toString already delegates to the same BigDecimal string.
    checkEvaluation(FormatString(Literal("%s"), Literal(Decimal(12, 18, 10))), "1.2E-9")

    // %h hashes whatever object reaches Formatter, so it pins the conversion down: this is
    // java.math.BigDecimal.hashCode (31 * unscaledValue + scale, scale sensitive), not
    // Decimal.hashCode, which follows Double hashing and would print 3fc00000 here.
    checkEvaluation(FormatString(Literal("%h"), Literal(Decimal("1.50"))), "122c")

    checkEvaluation(
      FormatString(Literal("%f"), Literal.create(null, DecimalType(10, 2))), "null")

    checkExceptionInExpression[IllegalFormatConversionException](
      FormatString(Literal("%f"), Literal(1)), "f != java.lang.Integer")
  }

  test("FormatString with a decimal-backed UDT argument") {
    // The generated row accessors use the UDT's underlying sqlType, so codegen sees a Decimal
    // just like interpreted evaluation does. Both paths must convert it.
    val udt = new DecimalWrapperUDT
    val arg = Literal.create(udt.serialize(DecimalWrapper(Decimal("1.5"))), udt)
    checkEvaluation(FormatString(Literal("%f"), arg), "1.500000")
    checkEvaluation(FormatString(Literal("%s"), arg), "1.5")
    checkEvaluation(FormatString(Literal("%f"), Literal.create(null, udt)), "null")
  }

  test("FormatString with an object-typed decimal argument") {
    val arg = Literal.fromObject(Decimal("1.5"))
    assert(arg.dataType === ObjectType(classOf[Decimal]))
    checkEvaluation(FormatString(Literal("%f"), arg), "1.500000")
    checkEvaluation(FormatString(Literal("%s"), arg), "1.5")
  }

  test("FormatString with a decimal under a broader object type") {
    val objType = ObjectType(classOf[Object])
    val ref = BoundReference(0, objType, nullable = true)
    checkEvaluation(FormatString(Literal("%f"), ref), "1.500000", create_row(Decimal("1.5")))
    checkEvaluation(FormatString(Literal("%s"), ref), "1.5", create_row(Decimal("1.5")))
    checkEvaluation(FormatString(Literal("%s"), ref), "abc", create_row("abc"))
    checkEvaluation(FormatString(Literal("%f"), ref), "null", create_row(null))
  }

  test("SPARK-22603: FormatString should not generate codes beyond 64KB") {
    val N = 4500
    val args = (1 to N).map(i => Literal.create(i.toString, StringType))
    val format = "%s".repeat(N)
    val expected = (1 to N).map(i => i.toString).mkString
    checkEvaluation(FormatString(Literal(format) +: args: _*), expected)
  }

  test("INSTR") {
    val s1 = $"a".string.at(0)
    val s2 = $"b".string.at(1)
    val s3 = $"c".string.at(2)
    val row1 = create_row("aaads", "aa", "zz")

    checkEvaluation(StringInstr(Literal("aaads"), Literal("aa")), 1, row1)
    checkEvaluation(StringInstr(Literal("aaads"), Literal("de")), 0, row1)
    checkEvaluation(StringInstr(Literal.create(null, StringType), Literal("de")), null, row1)
    checkEvaluation(StringInstr(Literal("aaads"), Literal.create(null, StringType)), null, row1)

    checkEvaluation(StringInstr(s1, s2), 1, row1)
    checkEvaluation(StringInstr(s1, s3), 0, row1)

    // scalastyle:off
    // non ascii characters are not allowed in the source code, so we disable the scalastyle.
    checkEvaluation(StringInstr(s1, s2), 3, create_row("花花世界", "世界"))
    checkEvaluation(StringInstr(s1, s2), 1, create_row("花花世界", "花"))
    checkEvaluation(StringInstr(s1, s2), 0, create_row("花花世界", "小"))
    // scalastyle:on

    // Test escaping of arguments
    GenerateUnsafeProjection.generate(StringInstr(Literal("\"quote"), Literal("\"quote")) :: Nil)

    // Test instr with start and occurrence
    checkEvaluation(StringInstrWithOccurrence(
      Literal("abcabc"), Literal("b"), Literal(3), Literal(1)), 5)
    checkEvaluation(StringInstrWithOccurrence(
      Literal("abcabc"), Literal("b"), Literal(1), Literal(2)), 5)
    checkEvaluation(StringInstrWithOccurrence(
      Literal("abcabc"), Literal("b"), Literal(3), Literal(2)), 0)
    checkEvaluation(StringInstrWithOccurrence(
      Literal("abcabc"), Literal("b"), Literal(-1), Literal(1)), 5)
    checkEvaluation(StringInstrWithOccurrence(
      Literal("abcabc"), Literal("b"), Literal(-1), Literal(2)), 2)
    checkEvaluation(StringInstrWithOccurrence(
      Literal("abcabc"), Literal("a"), Literal(-2), Literal(1)), 4)
    checkEvaluation(StringInstrWithOccurrence(
      Literal("abcabc"), Literal("a"), Literal(-1), Literal(2)), 1)
    checkEvaluation(StringInstrWithOccurrence(
      Literal("abcabc"), Literal("ab"), Literal(-1), Literal(1)), 4)
    checkEvaluation(StringInstrWithOccurrence(
      Literal("abcabc"), Literal("ab"), Literal(-2), Literal(1)), 4)
    checkEvaluation(StringInstrWithOccurrence(
      Literal("abcabc"), Literal("ab"), Literal(-3), Literal(1)), 4)
    checkEvaluation(StringInstrWithOccurrence(
      Literal("abcabc"), Literal("ab"), Literal(-1), Literal(2)), 1)
    checkEvaluation(StringInstrWithOccurrence(
      Literal("abcabc"), Literal("ab"), Literal(-2), Literal(2)), 1)
    checkEvaluation(StringInstrWithOccurrence(
      Literal("abcabc"), Literal("ab"), Literal(-3), Literal(2)), 1)
    checkEvaluation(StringInstrWithOccurrence(
      Literal("abcabc"), Literal("ab"), Literal(-1), Literal(3)), 0)
    checkEvaluation(StringInstrWithOccurrence(
      Literal("abcabc"), Literal("ab"), Literal(-2), Literal(3)), 0)
    checkEvaluation(StringInstrWithOccurrence(
      Literal("abcabc"), Literal("ab"), Literal(-3), Literal(3)), 0)
    // SPARK-58443: negating a start of Integer.MIN_VALUE overflows back to Integer.MIN_VALUE;
    // such a start is always out of range, so no match is reported.
    checkEvaluation(StringInstrWithOccurrence(
      Literal("abcabc"), Literal("abc"), Literal(Int.MinValue), Literal(1)), 0)
    checkEvaluation(StringInstrWithOccurrence(
      Literal("abcabc"), Literal("abc"), Literal(Int.MinValue + 1), Literal(1)), 0)
    checkEvaluation(StringInstrWithOccurrence(
      Literal("abc"), Literal("b"), Literal(0), Literal(1)), 0)
    checkEvaluation(StringInstrWithOccurrence(
      Literal("abc"), Literal("b"), Literal(0), Literal(2)), 0)
    checkEvaluation(StringInstrWithOccurrence(
      Literal("abc"), Literal("b"), Literal(1), Literal(3)), 0)
    checkEvaluation(StringInstrWithOccurrence(
      Literal("abc"), Literal("b"), Literal(-1), Literal(3)), 0)
    checkEvaluation(StringInstrWithOccurrence(
      Literal("abc"), Literal("d"), Literal(1), Literal(1)), 0)

    // NULL
    checkEvaluation(StringInstrWithOccurrence(
      Literal.create(null, StringType), Literal("de"), Literal(1), Literal(1)), null)
    checkEvaluation(StringInstrWithOccurrence(
      Literal("aaads"), Literal.create(null, StringType), Literal(1), Literal(1)), null)
    checkEvaluation(StringInstrWithOccurrence(
      Literal("aaads"), Literal("aa"), Literal.create(null, IntegerType), Literal(1)), null)
    checkEvaluation(StringInstrWithOccurrence(
      Literal("aaads"), Literal("aa"), Literal(1), Literal.create(null, IntegerType)), null)

    // scalastyle:off
    // non ascii characters are not allowed in the source code, so we disable the scalastyle.
    checkEvaluation(StringInstrWithOccurrence(
      s1, s2, Literal(1), Literal(1)), 3, create_row("花花世界", "世界"))
    checkEvaluation(StringInstrWithOccurrence(
      s1, s2, Literal(1), Literal(2)), 0, create_row("花花世界", "世界"))
    checkEvaluation(StringInstrWithOccurrence(
      Literal("你好世界你好"), Literal("你好"), Literal(1), Literal(2)), 5)
    checkEvaluation(StringInstrWithOccurrence(
      Literal("你好世界你好"), Literal("你好"), Literal(-1), Literal(1)), 5)
    checkEvaluation(StringInstrWithOccurrence(
      Literal("你好世界你好"), Literal("你好"), Literal(-1), Literal(2)), 1)
    // scalastyle:on
  }

  test("StringInstrExpressionBuilder") {
    val seq1 = Seq(Literal("abcabc"), Literal("a"), Literal(-1), Literal(2))
    val seq2 = Seq(Literal("abcabc"), Literal("a"), Literal(-1))
    val seq3 = Seq(Literal("abcabc"), Literal("a"))

    val instrExp1 = StringInstrExpressionBuilder.build("instr", seq1)
    val instrExp2 = StringInstrExpressionBuilder.build("instr", seq2)
    val instrExp3 = StringInstrExpressionBuilder.build("instr", seq3)

    assert(instrExp1 == StringInstrWithOccurrence(
      Literal("abcabc"), Literal("a"), Literal(-1), Literal(2)))
    assert(instrExp2 == StringInstrWithOccurrence(
      Literal("abcabc"), Literal("a"), Literal(-1), Literal(1)))
    assert(instrExp3 == StringInstr(Literal("abcabc"), Literal("a")))
  }

  test("LOCATE") {
    val s1 = $"a".string.at(0)
    val s2 = $"b".string.at(1)
    val s3 = $"c".string.at(2)
    val s4 = $"d".int.at(3)
    val row1 = create_row("aaads", "aa", "zz", 2)
    val row2 = create_row(null, "aa", "zz", 1)
    val row3 = create_row("aaads", null, "zz", 1)
    val row4 = create_row(null, null, null, 1)

    checkEvaluation(new StringLocate(Literal("aa"), Literal("aaads")), 1, row1)
    checkEvaluation(StringLocate(Literal("aa"), Literal("aaads"), Literal(0)), 0, row1)
    checkEvaluation(StringLocate(Literal("aa"), Literal("aaads"), Literal(1)), 1, row1)
    checkEvaluation(StringLocate(Literal("aa"), Literal("aaads"), Literal(2)), 2, row1)
    checkEvaluation(StringLocate(Literal("aa"), Literal("aaads"), Literal(3)), 0, row1)
    checkEvaluation(new StringLocate(Literal("de"), Literal("aaads")), 0, row1)
    checkEvaluation(StringLocate(Literal("de"), Literal("aaads"), 2), 0, row1)

    checkEvaluation(new StringLocate(s2, s1), 1, row1)
    checkEvaluation(StringLocate(s2, s1, s4), 2, row1)
    checkEvaluation(new StringLocate(s3, s1), 0, row1)
    checkEvaluation(StringLocate(s3, s1, Literal.create(null, IntegerType)), 0, row1)
    checkEvaluation(new StringLocate(s2, s1), null, row2)
    checkEvaluation(new StringLocate(s2, s1), null, row3)
    checkEvaluation(new StringLocate(s2, s1, Literal.create(null, IntegerType)), 0, row4)
  }

  test("LPAD/RPAD") {
    val s1 = $"a".string.at(0)
    val s2 = $"b".int.at(1)
    val s3 = $"c".string.at(2)
    val row1 = create_row("hi", 5, "??")
    val row2 = create_row("hi", 1, "?")
    val row3 = create_row(null, 1, "?")
    val row4 = create_row("hi", null, "?")
    val row5 = create_row("hi", 1, null)

    checkEvaluation(StringLPad(Literal("hi"), Literal(5), Literal("??")), "???hi", row1)
    checkEvaluation(StringLPad(Literal("hi"), Literal(1), Literal("??")), "h", row1)
    checkEvaluation(StringLPad(s1, s2, s3), "???hi", row1)
    checkEvaluation(StringLPad(s1, s2, s3), "h", row2)
    checkEvaluation(StringLPad(s1, s2, s3), null, row3)
    checkEvaluation(StringLPad(s1, s2, s3), null, row4)
    checkEvaluation(StringLPad(s1, s2, s3), null, row5)
    checkEvaluation(StringLPad(Literal("hi"), Literal(5), Literal(" ")), "   hi")
    checkEvaluation(StringLPad(Literal("hi"), Literal(1), Literal(" ")), "h")

    checkEvaluation(StringRPad(Literal("hi"), Literal(5), Literal("??")), "hi???", row1)
    checkEvaluation(StringRPad(Literal("hi"), Literal(1), Literal("??")), "h", row1)
    checkEvaluation(StringRPad(s1, s2, s3), "hi???", row1)
    checkEvaluation(StringRPad(s1, s2, s3), "h", row2)
    checkEvaluation(StringRPad(s1, s2, s3), null, row3)
    checkEvaluation(StringRPad(s1, s2, s3), null, row4)
    checkEvaluation(StringRPad(s1, s2, s3), null, row5)

    // Test escaping of arguments
    GenerateUnsafeProjection.generate(StringLPad(Literal("\"quote"), s2, Literal("\"quote")) :: Nil)
    GenerateUnsafeProjection.generate(StringRPad(Literal("\"quote"), s2, Literal("\"quote")) :: Nil)
    checkEvaluation(StringRPad(Literal("hi"), Literal(5)), "hi   ")
    checkEvaluation(StringRPad(Literal("hi"), Literal(1)), "h")

    // SPARK-58708: a non-positive length returns the empty value rather than reaching the
    // allocation. The string overloads already did; the binary ones threw
    // NegativeArraySizeException, which is not a SparkThrowable.
    val bin = Literal(Array[Byte](1, 2))
    val binPad = Literal(Array[Byte](3, 4))
    val emptyBinPad = Literal(Array[Byte]())
    Seq(0, -1, -100, Int.MinValue).foreach { len =>
      checkEvaluation(StringLPad(Literal("hi"), Literal(len), Literal("??")), "")
      checkEvaluation(StringRPad(Literal("hi"), Literal(len), Literal("??")), "")
      checkEvaluation(BinaryPad("lpad", bin, Literal(len), binPad), Array.empty[Byte])
      checkEvaluation(BinaryPad("rpad", bin, Literal(len), binPad), Array.empty[Byte])
      checkEvaluation(BinaryPad("lpad", bin, Literal(len), emptyBinPad), Array.empty[Byte])
      checkEvaluation(BinaryPad("rpad", bin, Literal(len), emptyBinPad), Array.empty[Byte])
    }
  }

  test("SPARK-58708: LPAD/RPAD length handling is collation-independent") {
    // `StringLPad` and `StringRPad` call `UTF8String.lpad` and `UTF8String.rpad` directly.
    // Neither dispatches on collation, and `CollationSupport` defines no collation-aware
    // pad, so the collation only reaches the result type. The non-positive lengths fixed
    // above therefore behave identically under every collation.
    Seq("UTF8_BINARY", "UTF8_LCASE", "UNICODE", "UNICODE_CI").foreach { collation =>
      val st = StringType(collation)
      val str = Literal.create("hi", st)
      val pad = Literal.create("??", st)
      Seq(0, -1, -100, Int.MinValue).foreach { len =>
        checkEvaluation(StringLPad(str, Literal(len), pad), "")
        checkEvaluation(StringRPad(str, Literal(len), pad), "")
      }
      // Positive lengths are unaffected too, and the case of the input is preserved even
      // under the case-insensitive collations.
      checkEvaluation(StringLPad(str, Literal(5), pad), "???hi")
      checkEvaluation(StringRPad(str, Literal(5), pad), "hi???")
      val mixed = Literal.create("Hi", st)
      checkEvaluation(StringLPad(mixed, Literal(2), pad), "Hi")
      checkEvaluation(StringRPad(mixed, Literal(1), pad), "H")
    }
  }

  test("PadExpressionBuilderBase") {
    // test if the correct lpad/rpad expression is created given different parameter types
    Seq(true, false).foreach { confVal =>
      SQLConf.get.setConf(SQLConf.LEGACY_LPAD_RPAD_BINARY_TYPE_AS_STRING, confVal)

      val lpadExp1 = LPadExpressionBuilder.build("lpad", Seq(Literal("hi"), Literal(5)))
      val lpadExp2 = LPadExpressionBuilder.build("lpad", Seq(Literal(Array[Byte]()), Literal(5)))
      val lpadExp3 = LPadExpressionBuilder.build("lpad",
        Seq(Literal("hi"), Literal(5), Literal("somepadding")))
      val lpadExp4 = LPadExpressionBuilder.build("lpad",
        Seq(Literal(Array[Byte](1, 2)), Literal(5), Literal("somepadding")))
      val lpadExp5 = LPadExpressionBuilder.build("lpad",
        Seq(Literal(Array[Byte](1, 2)), Literal(5), Literal(Array[Byte](1))))

      val rpadExp1 = RPadExpressionBuilder.build("rpad", Seq(Literal("hi"), Literal(5)))
      val rpadExp2 = RPadExpressionBuilder.build("rpad", Seq(Literal(Array[Byte]()), Literal(5)))
      val rpadExp3 = RPadExpressionBuilder.build("rpad",
        Seq(Literal("hi"), Literal(5), Literal("somepadding")))
      val rpadExp4 = RPadExpressionBuilder.build("rpad",
        Seq(Literal(Array[Byte](1, 2)), Literal(5), Literal("somepadding")))
      val rpadExp5 = RPadExpressionBuilder.build("rpad",
        Seq(Literal(Array[Byte](1, 2)), Literal(5), Literal(Array[Byte](1))))

      assert(lpadExp1 == StringLPad(Literal("hi"), Literal(5), Literal(" ")))
      assert(lpadExp3 == StringLPad(Literal("hi"), Literal(5), Literal("somepadding")))
      assert(lpadExp4 == StringLPad(Literal(Array[Byte](1, 2)), Literal(5), Literal("somepadding")))

      assert(rpadExp1 == StringRPad(Literal("hi"), Literal(5), Literal(" ")))
      assert(rpadExp3 == StringRPad(Literal("hi"), Literal(5), Literal("somepadding")))
      assert(rpadExp4 == StringRPad(Literal(Array[Byte](1, 2)), Literal(5), Literal("somepadding")))

      if (!SQLConf.get.getConf(SQLConf.LEGACY_LPAD_RPAD_BINARY_TYPE_AS_STRING)) {
        assert(lpadExp2 ==
          BinaryPad("lpad", Literal(Array[Byte]()), Literal(5), Literal(Array[Byte](0))))
        assert(lpadExp5 ==
          BinaryPad("lpad", Literal(Array[Byte](1, 2)), Literal(5), Literal(Array[Byte](1))))

        assert(rpadExp2 ==
          BinaryPad("rpad", Literal(Array[Byte]()), Literal(5), Literal(Array[Byte](0))))
        assert(rpadExp5 ==
          BinaryPad("rpad", Literal(Array[Byte](1, 2)), Literal(5), Literal(Array[Byte](1))))
      } else {
        assert(lpadExp2 ==
          StringLPad(Literal(Array[Byte]()), Literal(5), Literal(" ")))
        assert(lpadExp5 ==
          StringLPad(Literal(Array[Byte](1, 2)), Literal(5), Literal(Array[Byte](1))))

        assert(rpadExp2 ==
          StringRPad(Literal(Array[Byte]()), Literal(5), Literal(" ")))
        assert(rpadExp5 ==
          StringRPad(Literal(Array[Byte](1, 2)), Literal(5), Literal(Array[Byte](1))))
      }
    }
  }

  test("REPEAT") {
    val s1 = $"a".string.at(0)
    val s2 = $"b".int.at(1)
    val row1 = create_row("hi", 2)
    val row2 = create_row(null, 1)

    checkEvaluation(StringRepeat(Literal("hi"), Literal(2)), "hihi", row1)
    checkEvaluation(StringRepeat(Literal("hi"), Literal(-1)), "", row1)
    checkEvaluation(StringRepeat(s1, s2), "hihi", row1)
    checkEvaluation(StringRepeat(s1, s2), null, row2)

    // Test escaping of arguments
    GenerateUnsafeProjection.generate(StringRepeat(Literal("\"quote"), Literal(2)) :: Nil)
  }

  test("REVERSE") {
    val s = $"a".string.at(0)
    val row1 = create_row("abccc")
    checkEvaluation(Reverse(Literal("abccc")), "cccba", row1)
    checkEvaluation(Reverse(s), "cccba", row1)
    checkEvaluation(Reverse(Literal.create(null, StringType)), null, row1)
  }

  test("SPACE") {
    val s1 = $"b".int.at(0)
    val row1 = create_row(2)
    val row2 = create_row(null)

    checkEvaluation(StringSpace(Literal(2)), "  ", row1)
    checkEvaluation(StringSpace(Literal(-1)), "", row1)
    checkEvaluation(StringSpace(Literal(0)), "", row1)
    checkEvaluation(StringSpace(s1), "  ", row1)
    checkEvaluation(StringSpace(s1), null, row2)
  }

  test("length for string / binary") {
    val a = $"a".string.at(0)
    val b = $"b".binary.at(0)
    val bytes = Array[Byte](1, 2, 3, 1, 2)
    val string = "abdef"

    // scalastyle:off
    // non ascii characters are not allowed in the source code, so we disable the scalastyle.
    checkEvaluation(Length(Literal("a花花c")), 4, create_row(string))
    checkEvaluation(OctetLength(Literal("a花花c")), 8, create_row(string))
    checkEvaluation(BitLength(Literal("a花花c")), 8 * 8, create_row(string))
    // scalastyle:on
    checkEvaluation(Length(Literal(bytes)), 5, create_row(Array.empty[Byte]))
    checkEvaluation(OctetLength(Literal(bytes)), 5, create_row(Array.empty[Byte]))
    checkEvaluation(BitLength(Literal(bytes)), 5 * 8, create_row(Array.empty[Byte]))

    checkEvaluation(Length(a), 5, create_row(string))
    checkEvaluation(OctetLength(a), 5, create_row(string))
    checkEvaluation(BitLength(a), 5 * 8, create_row(string))
    checkEvaluation(Length(b), 5, create_row(bytes))
    checkEvaluation(OctetLength(b), 5, create_row(bytes))
    checkEvaluation(BitLength(b), 5 * 8, create_row(bytes))

    checkEvaluation(Length(a), 0, create_row(""))
    checkEvaluation(OctetLength(a), 0, create_row(""))
    checkEvaluation(BitLength(a), 0, create_row(""))
    checkEvaluation(Length(b), 0, create_row(Array.empty[Byte]))
    checkEvaluation(OctetLength(b), 0, create_row(Array.empty[Byte]))
    checkEvaluation(BitLength(b), 0, create_row(Array.empty[Byte]))

    checkEvaluation(Length(a), null, create_row(null))
    checkEvaluation(OctetLength(a), null, create_row(null))
    checkEvaluation(BitLength(a), null, create_row(null))
    checkEvaluation(Length(b), null, create_row(null))
    checkEvaluation(OctetLength(b), null, create_row(null))
    checkEvaluation(BitLength(b), null, create_row(null))

    checkEvaluation(Length(Literal.create(null, StringType)), null, create_row(string))
    checkEvaluation(OctetLength(Literal.create(null, StringType)), null, create_row(string))
    checkEvaluation(BitLength(Literal.create(null, StringType)), null, create_row(string))
    checkEvaluation(Length(Literal.create(null, BinaryType)), null, create_row(bytes))
    checkEvaluation(OctetLength(Literal.create(null, BinaryType)), null, create_row(bytes))
    checkEvaluation(BitLength(Literal.create(null, BinaryType)), null, create_row(bytes))
  }

  test("format_number / FormatNumber") {
    checkEvaluation(FormatNumber(Literal(4.asInstanceOf[Byte]), Literal(3)), "4.000")
    checkEvaluation(FormatNumber(Literal(4.asInstanceOf[Short]), Literal(3)), "4.000")
    checkEvaluation(FormatNumber(Literal(4.0f), Literal(3)), "4.000")
    checkEvaluation(FormatNumber(Literal(4), Literal(3)), "4.000")
    checkEvaluation(FormatNumber(Literal(12831273.23481d), Literal(3)), "12,831,273.235")
    checkEvaluation(FormatNumber(Literal(12831273.83421d), Literal(0)), "12,831,274")
    checkEvaluation(FormatNumber(Literal(123123324123L), Literal(3)), "123,123,324,123.000")
    checkEvaluation(FormatNumber(Literal(123123324123L), Literal(-1)), null)
    checkEvaluation(
      FormatNumber(
        Literal(Decimal(123123324123L) * Decimal(123123.21234d)), Literal(4)),
      "15,159,339,180,002,773.2778")
    checkEvaluation(FormatNumber(Literal.create(null, IntegerType), Literal(3)), null)
    assert(FormatNumber(Literal.create(null, NullType), Literal(3)).resolved === false)

    checkEvaluation(FormatNumber(Literal(12332.123456), Literal("##############.###")), "12332.123")
    checkEvaluation(FormatNumber(Literal(12332.123456), Literal("##.###")), "12332.123")
    checkEvaluation(FormatNumber(Literal(4.asInstanceOf[Byte]), Literal("##.####")), "4")
    checkEvaluation(FormatNumber(Literal(4.asInstanceOf[Short]), Literal("##.####")), "4")
    checkEvaluation(FormatNumber(Literal(4.0f), Literal("##.###")), "4")
    checkEvaluation(FormatNumber(Literal(4), Literal("##.###")), "4")
    checkEvaluation(FormatNumber(Literal(12831273.23481d),
      Literal("###,###,###,###,###.###")), "12,831,273.235")
    checkEvaluation(FormatNumber(Literal(12831273.83421d), Literal("")), "12,831,274")
    checkEvaluation(FormatNumber(Literal(123123324123L), Literal("###,###,###,###,###.###")),
      "123,123,324,123")
    checkEvaluation(
      FormatNumber(Literal(Decimal(123123324123L) * Decimal(123123.21234d)),
        Literal("###,###,###,###,###.####")), "15,159,339,180,002,773.2778")
    checkEvaluation(FormatNumber(Literal.create(null, IntegerType), Literal("##.###")), null)
    assert(FormatNumber(Literal.create(null, NullType), Literal("##.###")).resolved === false)

    checkEvaluation(FormatNumber(Literal(12332.123456), Literal("#,###,###,###,###,###,##0")),
      "12,332")
    checkEvaluation(FormatNumber(
      Literal.create(null, IntegerType), Literal.create(null, StringType)), null)
    checkEvaluation(FormatNumber(
      Literal.create(null, IntegerType), Literal.create(null, IntegerType)), null)
  }

  for ((expression, expected) <- Seq(
      (ToNumber(Literal("12"), Literal("99")), Decimal(12)),
      (TryToNumber(Literal("12"), Literal("99")), Decimal(12)),
      (ToCharacter(Literal(Decimal(12)), Literal("99")), "12"))) {
    test(s"number format evaluator copies isolate parser state: ${expression.prettyName}") {
      checkEvaluation(expression, expected)
      val first = expression.freshCopyIfContainsStatefulExpression()
      val second = expression.freshCopyIfContainsStatefulExpression()
      assert(first ne expression)
      assert(second ne first)
      checkEvaluation(first, expected)
      checkEvaluation(second, expected)
      val contexts = Seq(first, second).map { copy =>
        val context = new CodegenContext
        copy.genCode(context)
        context.references.collect { case parser: ToNumberParser => parser }.toSeq
      }
      assert(contexts.forall(_.size == 1))
      assert(contexts.head.head ne contexts.last.head)
      checkEvaluation(expression.withNewChildren(Seq(
        Literal.create(null, expression.children.head.dataType), Literal("99"))), null)
    }

    test(s"number format expressions preserve constant folding: ${expression.prettyName}") {
      val copies = Seq(expression,
        expression.freshCopyIfContainsStatefulExpression(),
        expression.freshCopyIfContainsStatefulExpression())
      copies.foreach { copy =>
        assert(copy.foldable)
        val project = Project(Seq(Alias(copy, "result")()), OneRowRelation())
        val optimized = ConstantFolding(project).asInstanceOf[Project]
        assert(optimized.projectList.head.asInstanceOf[Alias].child ==
          Literal.create(expected, expression.dataType))
      }

      val input = AttributeReference("input", expression.children.head.dataType)()
      val nonFoldable = expression.withNewChildren(Seq(input, Literal("99")))
      val nonFoldableCopies = Seq(nonFoldable,
        nonFoldable.freshCopyIfContainsStatefulExpression(),
        nonFoldable.freshCopyIfContainsStatefulExpression())
      nonFoldableCopies.foreach { copy =>
        assert(!copy.foldable)
        val project = Project(Seq(Alias(copy, "result")()), LocalRelation(input))
        assert(ConstantFolding(project) === project)
      }
    }
  }

  test("ToNumber: positive tests") {
    Seq(
      ("$345", "S$999,099.99") -> Decimal(345),
      ("-$12,345.67", "S$999,099.99") -> Decimal(-12345.67),
      ("454,123", "999,099") -> Decimal(454123),
      ("$045", "S$999,099.99") -> Decimal(45),
      ("454", "099") -> Decimal(454),
      ("454.", "099.99") -> Decimal(454.0),
      ("454.6", "099D99") -> Decimal(454.6),
      ("454.67", "099.00") -> Decimal(454.67),
      ("454", "000") -> Decimal(454),
      ("  454 ", "9099") -> Decimal(454),
      ("454", "099") -> Decimal(454),
      ("454.67", "099.99") -> Decimal(454.67),
      ("$454", "$999") -> Decimal(454),
      ("  454,123 ", "999G099") -> Decimal(454123),
      ("$454,123", "$999G099") -> Decimal(454123),
      ("+$89,1,2,3,45.123", "S$999,0,0,0,99.00000") -> Decimal(8912345.123),
      ("-454", "S999") -> Decimal(-454),
      ("+454", "S999") -> Decimal(454),
      ("454", "999PR") -> Decimal(454),
      (" 454 ", "999PR") -> Decimal(454),
      ("454-", "999MI") -> Decimal(-454),
      ("-$54", "MI$99") -> Decimal(-54),
      // The input string contains more digits than fit in a long integer.
      ("123,456,789,123,456,789,123", "999,999,999,999,999,999,999") ->
        Decimal(new JavaBigDecimal("123456789123456789123"))
    ).foreach { case ((str: String, format: String), expected: Decimal) =>
      val toNumberExpr = ToNumber(Literal(str), Literal(format))
      assert(toNumberExpr.checkInputDataTypes() == TypeCheckResult.TypeCheckSuccess)
      checkEvaluation(toNumberExpr, expected)

      val tryToNumberExpr = TryToNumber(Literal(str), Literal(format))
      assert(tryToNumberExpr.checkInputDataTypes() == TypeCheckResult.TypeCheckSuccess)
      checkEvaluation(tryToNumberExpr, expected)
    }

    for (i <- 0 to 2) {
      for (j <- 3 to 5) {
        for (k <- 6 to 9) {
          Seq(
            (s"$i$j$k", "999") -> Decimal(s"$i$j$k".toInt),
            (s"$i$j$k", "S099.") -> Decimal(s"$i$j$k".toInt),
            (s"$i$j.$k", "99.9") -> Decimal(s"$i$j.$k".toDouble),
            (s"$i,$j,$k", "999,9,0") -> Decimal(s"$i$j$k".toInt)
          ).foreach { case ((str: String, format: String), expected: Decimal) =>
            val toNumberExpr = ToNumber(Literal(str), Literal(format))
            assert(toNumberExpr.checkInputDataTypes() == TypeCheckResult.TypeCheckSuccess)
            checkEvaluation(toNumberExpr, expected)

            val tryToNumberExpr = TryToNumber(Literal(str), Literal(format))
            assert(tryToNumberExpr.checkInputDataTypes() == TypeCheckResult.TypeCheckSuccess)
            checkEvaluation(tryToNumberExpr, expected)
          }
        }
      }
    }
  }

  test("ToNumber: grouping separators match the format group widths") {
    Seq(
      ("1,416", "S9,999,999,999.9999") -> Decimal(1416),
      ("12,345.67", "S9,999,999,999.9999") -> Decimal(12345.67),
      ("123.45", "S9,999,999,999.9999") -> Decimal(123.45),
      ("123", "S9,999,999,999.9999") -> Decimal(123),
      ("123.", "S9,999,999,999.9999") -> Decimal(123),
      (".1234", "S9,999,999,999.9999") -> Decimal(0.1234),
      (".9", "9.9") -> Decimal(0.9),
      ("-.5", "S9,999.9") -> Decimal(-0.5),
      ("-1,234.5  ", "S9,999,999,999.9999") -> Decimal(-1234.5),
      ("  1,234.5  ", "S9,999,999,999.9999") -> Decimal(1234.5),
      ("1,234,567,890.1234", "S9,999,999,999.9999") -> Decimal("1234567890.1234"),
      ("12,34,567.8", "99,99,999.9999") -> Decimal(1234567.8),
      ("1,23,45", "99,99,99") -> Decimal(12345)
    ).foreach { case ((input, format), expected) =>
      for (fmt <- Seq(format, format.replace(',', 'G').replace('.', 'D'))) {
        checkEvaluation(ToNumber(Literal(input), Literal(fmt)), expected)
        checkEvaluation(TryToNumber(Literal(input), Literal(fmt)), expected)
      }
    }
  }

  test("ToNumber: grouping separators reject short non-leading groups") {
    Seq(
      ("1,41,6", "S9,999,999,999.9999"),
      ("12,41.40", "S9,999,999,999.9999"),
      ("1,2,3,4", "S9,999,999,999.9999"),
      ("1,23,456.78", "S9,999,999,999.9999"),
      ("1,234,56.78", "S9,999,999,999.9999"),
      ("1,2,45", "99,99,99"),
      ("1,2,3", "999,999,0"),
      ("+$89,1,2,3,45.123", "S$999,0,0,0,999.00000")
    ).foreach { case (input, format) =>
      for (fmt <- Seq(format, format.replace(',', 'G').replace('.', 'D'))) {
        checkErrorInExpression[SparkIllegalArgumentException](
          ToNumber(Literal(input), Literal(fmt)),
          condition = "INVALID_FORMAT.MISMATCH_INPUT",
          parameters = Map("inputType" -> "\"STRING\"", "input" -> input, "format" -> fmt))
        checkEvaluation(TryToNumber(Literal(input), Literal(fmt)), null)
      }
    }
  }

  test("ToNumber: grouping separators reject empty groups") {
    Seq(
      ("1,,000.00", "S9,999,999,999.9999"),
      ("1,,000", "S9,999,999,999.9999"),
      (",123", "S9,999,999,999.9999"),
      ("123,", "S9,999,999,999.9999"),
      (",123.45", "S9,999,999,999.9999"),
      ("123,.45", "S9,999,999,999.9999"),
      ("1, ,000.00", "S9,999,999,999.9999"),
      (",,123", "S9,999,999,999.9999"),
      ("123,,", "S9,999,999,999.9999"),
      ("1,234,", "S9,999,999,999.9999"),
      (",.1234", "S9,999,999,999.9999"),
      ("-,123", "S9,999,999,999.9999"),
      ("123,-", "9,999MI")
    ).foreach { case (input, format) =>
      for (fmt <- Seq(format, format.replace(',', 'G').replace('.', 'D'))) {
        checkErrorInExpression[SparkIllegalArgumentException](
          ToNumber(Literal(input), Literal(fmt)),
          condition = "INVALID_FORMAT.MISMATCH_INPUT",
          parameters = Map("inputType" -> "\"STRING\"", "input" -> input, "format" -> fmt))
        checkEvaluation(TryToNumber(Literal(input), Literal(fmt)), null)
      }
    }
  }

  test("ToNumber and ToCharacter: negative tests (the format string is invalid)") {
    Seq(
      // The format string must not be empty.
      ("454", "") -> InvalidFormat(
        errorSubClass = "EMPTY",
        messageParameters = Map("format" -> "''")),
      // Make sure the format string does not contain any unrecognized characters.
      ("454", "999@") ->
        InvalidFormat(
          errorSubClass = "UNEXPECTED_TOKEN",
          messageParameters = Map(
            "token" -> "character '@''",
            "format" -> toSQLValue("999@", StringType))
        ),
      ("454", "999M") ->
        InvalidFormat(
          errorSubClass = "UNEXPECTED_TOKEN",
          messageParameters = Map(
            "token" -> "character 'M''",
            "format" -> toSQLValue("999M", StringType)
          )
        ),
      ("454", "999P") ->
        InvalidFormat(
          errorSubClass = "UNEXPECTED_TOKEN",
          messageParameters = Map(
            "token" -> "character 'P''",
            "format" -> toSQLValue("999P", StringType))
        ),
      // Make sure the format string contains at least one digit.
      ("454", "$") -> InvalidFormat(
        errorSubClass = "WRONG_NUM_DIGIT",
        messageParameters = Map("format" -> "'$'")),
      // Make sure the format string contains at most one decimal point.
      ("454", "99.99.99") ->
        InvalidFormat(
          errorSubClass = "WRONG_NUM_TOKEN",
          messageParameters = Map(
            "token" -> ". or D",
            "format" -> toSQLValue("99.99.99", StringType))
        ),
      // Make sure the format string contains at most one dollar sign.
      ("454", "$$99") ->
        InvalidFormat(
          errorSubClass = "WRONG_NUM_TOKEN",
          messageParameters = Map(
            "token" -> "$", "" +
            "format" -> toSQLValue("$$99", StringType))
        ),
      // Make sure the format string contains at most one minus sign at the beginning or end.
      ("$4-4", "$9MI9") ->
        InvalidFormat(
          errorSubClass = "UNEXPECTED_TOKEN",
          messageParameters = Map(
            "token" -> "digit sequence",
            "format" -> toSQLValue("$9MI9", StringType))
        ),
      ("--4", "SMI9") ->
        InvalidFormat(
          errorSubClass = "UNEXPECTED_TOKEN",
          messageParameters = Map(
            "token" -> "digit sequence",
            "format" -> toSQLValue("SMI9", StringType))
        ),
      ("--$54", "SS$99") ->
        InvalidFormat(
          errorSubClass = "WRONG_NUM_TOKEN",
          messageParameters = Map(
            "token" -> "S",
            "format" -> toSQLValue("SS$99", StringType))
        ),
      ("-$54", "MI$99MI") ->
        InvalidFormat(
          errorSubClass = "WRONG_NUM_TOKEN",
          messageParameters = Map(
            "token" -> "MI",
            "format" -> toSQLValue("MI$99MI", StringType))
        ),
      ("$4-4", "$9MI9MI") ->
        InvalidFormat(
          errorSubClass = "WRONG_NUM_TOKEN",
          messageParameters = Map("token" -> "MI",
            "format" -> toSQLValue("$9MI9MI", StringType))
        ),
      // Make sure the format string contains at most one closing angle bracket at the end.
      ("<$45>", "PR$99") ->
        InvalidFormat(
          errorSubClass = "UNEXPECTED_TOKEN",
          messageParameters = Map(
            "token" -> "$",
            "format" -> toSQLValue("PR$99", StringType))
        ),
      ("$4<4>", "$9PR9") ->
        InvalidFormat(
          errorSubClass = "UNEXPECTED_TOKEN",
          messageParameters = Map(
            "token" -> "digit sequence",
            "format" -> toSQLValue("$9PR9", StringType))
        ),
      ("<<454>>", "999PRPR") ->
        InvalidFormat(
          errorSubClass = "WRONG_NUM_TOKEN",
          messageParameters = Map(
            "token" -> "PR",
            "format" -> toSQLValue("999PRPR", StringType))
        ),
      // Make sure that any dollar sign in the format string occurs before any digits.
      ("4$54", "9$99") -> InvalidFormat(
        errorSubClass = "CUR_MUST_BEFORE_DIGIT",
        messageParameters = Map("format" -> toSQLValue("9$99", StringType))),
      // Make sure that any dollar sign in the format string occurs before any decimal point.
      (".$99", ".$99") -> InvalidFormat(
        errorSubClass = "CUR_MUST_BEFORE_DEC",
        messageParameters = Map("format" -> toSQLValue(".$99", StringType))),
      // Thousands separators must have digits in between them.
      (",123", ",099") -> InvalidFormat(
        errorSubClass = "CONT_THOUSANDS_SEPS",
        messageParameters = Map("format" -> toSQLValue(",099", StringType))),
      (",123,456", ",999,099") -> InvalidFormat(
        errorSubClass = "CONT_THOUSANDS_SEPS",
        messageParameters = Map("format" -> toSQLValue(",999,099", StringType))),
      (",,345", "9,,09.99") -> InvalidFormat(
        errorSubClass = "CONT_THOUSANDS_SEPS",
        messageParameters = Map("format" -> toSQLValue("9,,09.99", StringType))),
      (",,345", "9,99,.99") -> InvalidFormat(
        errorSubClass = "CONT_THOUSANDS_SEPS",
        messageParameters = Map("format" -> toSQLValue("9,99,.99", StringType))),
      (",,345", "9,99,") -> InvalidFormat(
        errorSubClass = "CONT_THOUSANDS_SEPS",
        messageParameters = Map("format" -> toSQLValue("9,99,", StringType))),
      (",,345", ",,999,099.99") -> InvalidFormat(
        errorSubClass = "CONT_THOUSANDS_SEPS",
        messageParameters = Map("format" -> toSQLValue(",,999,099.99", StringType))),
      // Thousands separators must not appear after the decimal point.
      ("123.45,6", "099.99,9") -> InvalidFormat(
        errorSubClass = "THOUSANDS_SEPS_MUST_BEFORE_DEC",
        messageParameters = Map("format" -> toSQLValue("099.99,9", StringType)))
    ).foreach { case ((str: String, format: String), invalidFormat: InvalidFormat) =>
      val toNumberResult = ToNumber(Literal(str), Literal(format)).checkInputDataTypes()
      assert(toNumberResult != TypeCheckResult.TypeCheckSuccess,
        s"The format string should have been invalid: $format")
      assert(toNumberResult == invalidFormat)

      val tryToNumberResult = TryToNumber(Literal(str), Literal(format)).checkInputDataTypes()
      assert(tryToNumberResult != TypeCheckResult.TypeCheckSuccess,
        s"The format string should have been invalid: $format")
      assert(tryToNumberResult == invalidFormat)

      val toCharResult = ToCharacter(Decimal(456), Literal(format)).checkInputDataTypes()
      assert(toCharResult != TypeCheckResult.TypeCheckSuccess,
        s"The format string should have been invalid: $format")
      assert(toCharResult == invalidFormat)
    }
  }

  test("ToCharacter: fails analysis if numberFormat is not foldable") {
    val right = AttributeReference("a", StringType)()
    val toCharacterExpr = ToCharacter(Decimal(456), right)
    assert(toCharacterExpr.checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "NON_FOLDABLE_INPUT",
        messageParameters = Map(
          "inputName" -> toSQLId("attributereference"),
          "inputType" -> toSQLType(right.dataType),
          "inputExpr" -> toSQLExpr(right)
        )
      )
    )
  }

  test("SPARK-41452: ToCharacter: null format string") {
    // if null format, to_number should return null
    val toCharacterExpr = ToCharacter(Literal(Decimal(454)), Literal(null, StringType))
    assert(toCharacterExpr.checkInputDataTypes() == TypeCheckResult.TypeCheckSuccess)
    checkEvaluation(toCharacterExpr, null)
  }

  test("ToBinary: fails analysis if fmt is not foldable") {
    val wrongFmt = AttributeReference("invalidFormat", StringType)()
    val toBinaryExpr = ToBinary(Literal("abc"), Some(wrongFmt))
    assert(toBinaryExpr.checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "NON_FOLDABLE_INPUT",
        messageParameters = Map(
          "inputName" -> toSQLId("fmt"),
          "inputType" -> toSQLType(StringTypeWithCollation),
          "inputExpr" -> toSQLExpr(wrongFmt)
        )
      )
    )
  }

  test("ToNumber: negative tests (the input string does not match the format string)") {
    Seq(
      // The input contained more thousands separators than the format string.
      ("45", "0,9"),
      // The input contained more or fewer digits than required.
      ("4", "09"),
      ("454", "09"),
      // The input contained more digits than allowed.
      ("454", "99"),
      // The input string did not contain an expected dollar sign.
      ("45", "$99"),
      // The input string did not contain an expected opening angle bracket.
      ("45>", "99PR"),
      // The input string did not contain an expected closing angle bracket.
      ("<45", "99PR"),
      // The trailing MI did not match against any trailing +.
      ("454+", "999MI"),
      // The trailing PR required exactly one leading < and trailing >.
      ("<454", "999PR"),
      ("454>", "999PR"),
      ("<454 ", "999PR"),
      (" 454>", "999PR"),
      ("<<454>>", "999PR"),
      // At least three digits were required.
      ("45", "S$999,099.99"),
      // Groups of digits with leading zeros are not optional.
      ("$345", "S$099,099.99"),
      // The letter 'D' is allowed in the format string, but not the input string.
      ("4D5", "0D9")
    ).foreach { case (str: String, format: String) =>
      val toNumberExpr = ToNumber(Literal(str), Literal(format))
      assert(toNumberExpr.checkInputDataTypes() == TypeCheckResult.TypeCheckSuccess)

      checkErrorInExpression[SparkIllegalArgumentException](
        toNumberExpr,
        condition = "INVALID_FORMAT.MISMATCH_INPUT",
        parameters = Map(
          "inputType" -> "\"STRING\"",
          "input" -> str,
          "format" -> format))

      val tryToNumberExpr = TryToNumber(Literal(str), Literal(format))
      assert(tryToNumberExpr.checkInputDataTypes() == TypeCheckResult.TypeCheckSuccess)
      checkEvaluation(tryToNumberExpr, null)
    }
  }

  test("ToNumber: fails analysis if numberFormat is not foldable") {
    val right = AttributeReference("a", StringType)()
    val toNumberExpr = ToNumber(Literal("123456"), right)
    assert(toNumberExpr.checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "NON_FOLDABLE_INPUT",
        messageParameters = Map(
          "inputName" -> toSQLId("attributereference"),
          "inputType" -> toSQLType(right.dataType),
          "inputExpr" -> toSQLExpr(right)
        )
      )
    )
  }

  test("SPARK-41118: ToNumber: null format string") {
    // if null format, to_number should return null
    val toNumberExpr = ToNumber(Literal("454"), Literal(null, StringType))
    assert(toNumberExpr.checkInputDataTypes() == TypeCheckResult.TypeCheckSuccess)
    checkEvaluation(toNumberExpr, null)

    val tryToNumberExpr = TryToNumber(Literal("454"), Literal(null, StringType))
    assert(tryToNumberExpr.checkInputDataTypes() == TypeCheckResult.TypeCheckSuccess)
    checkEvaluation(tryToNumberExpr, null)
  }

  test("ToCharacter: positive tests") {
    // Test '0' and '9'
    Seq(
      (Decimal(454),
        "9999") ->
        " 454",
      (Decimal(454),
        "99999") ->
        "  454",
      (Decimal(4),
        "0") ->
        "4",
      (Decimal(45),
        "00") ->
        "45",
      (Decimal(454),
        "000") ->
        "454",
      (Decimal(454),
        "0000") ->
        "0454",
      (Decimal(454),
        "00000") ->
        "00454"
    ).foreach { case ((decimal, format), expected) =>
      val expr: Expression = ToCharacter(Literal(decimal), Literal(format))
      assert(expr.checkInputDataTypes() == TypeCheckResult.TypeCheckSuccess)
      checkEvaluation(expr, expected)
    }

    // Test '.' and 'D'
    Seq(
      (Decimal(0.4542),
        ".00000") ->
        ".45420",
      (Decimal(454.2),
        "000.0") ->
        "454.2",
      (Decimal(454),
        "000.0") ->
        "454.0",
      (Decimal(454.2),
        "000.00") ->
        "454.20",
      (Decimal(454),
        "000.00") ->
        "454.00",
      (Decimal(0.4542),
        ".0000") ->
        ".4542",
      (Decimal(4542),
        "0000.") ->
        "4542 "
    ).foreach { case ((decimal, format), expected) =>
      val format2 = format.replace('.', 'D')
      var expr: Expression = ToCharacter(Literal(decimal), Literal(format))
      assert(expr.checkInputDataTypes() == TypeCheckResult.TypeCheckSuccess)
      checkEvaluation(expr, expected)

      expr = ToCharacter(Literal(decimal), Literal(format2))
      assert(expr.checkInputDataTypes() == TypeCheckResult.TypeCheckSuccess)
      checkEvaluation(expr, expected)
    }

    Seq(
      (Decimal(454.2),
        "0000.00") ->
        "0454.20",
      (Decimal(454),
        "0000.00") ->
        "0454.00",
      (Decimal(4542),
        "00000.") ->
        "04542 ",
      (Decimal(454.2),
        "9999.99") ->
        " 454.20",
      (Decimal(454),
        "9999.99") ->
        " 454.00",
      // There are no digits after the decimal point.
      (Decimal(4542),
        "99999.") ->
        " 4542 "
    ).foreach { case ((decimal, format), expected) =>
      val expr: Expression = ToCharacter(Literal(decimal), Literal(format))
      assert(expr.checkInputDataTypes() == TypeCheckResult.TypeCheckSuccess)
      checkEvaluation(expr, expected)
    }

    // Test ',' and 'G'
    Seq(
      (Decimal(12454),
        "0,0000") ->
        "1,2454",
      (Decimal(12454),
        "00,000") ->
        "12,454",
      (Decimal(124543),
        "000,000") ->
        "124,543",
      (Decimal(12),
        "000,000") ->
        "000,012",
      (Decimal(1245436),
        "0,000,000") ->
        "1,245,436",
      (Decimal(12454367),
        "00,000,000") ->
        "12,454,367"
    ).foreach { case ((decimal, format), expected) =>
      val format2 = format.replace(',', 'G')
      var expr: Expression = ToCharacter(Literal(decimal), Literal(format))
      assert(expr.checkInputDataTypes() == TypeCheckResult.TypeCheckSuccess)
      checkEvaluation(expr, expected)

      expr = ToCharacter(Literal(decimal), Literal(format2))
      assert(expr.checkInputDataTypes() == TypeCheckResult.TypeCheckSuccess)
      checkEvaluation(expr, expected)
    }

    Seq(
      (Decimal(12454),
        "000,000") ->
        "012,454",
      (Decimal(12454),
        "00,0000") ->
        "01,2454",
      (Decimal(12454),
        "000,0000") ->
        "001,2454",
      (Decimal(12454),
        "0000,0000") ->
        "0001,2454",
      (Decimal(12454),
        "00,0000") ->
        "01,2454",
      (Decimal(12454),
        "000,0000") ->
        "001,2454",
      (Decimal(12454),
        "0000,0000") ->
        "0001,2454",
      (Decimal(12454367),
        "000,000,000") ->
        "012,454,367",
      (Decimal(12454),
        "999,999") ->
        " 12,454",
      (Decimal(12454),
        "9,9999") ->
        "1,2454",
      (Decimal(12454),
        "99,9999") ->
        " 1,2454",
      (Decimal(12454),
        "999,9999") ->
        "  1,2454",
      (Decimal(12454),
        "9999,9999") ->
        "   1,2454",
      (Decimal(12454367),
        "999,999,999") ->
        " 12,454,367",
      (Decimal(12454),
        "999,999") ->
        " 12,454"
    ).foreach { case ((decimal, format), expected) =>
      val expr: Expression = ToCharacter(Literal(decimal), Literal(format))
      assert(expr.checkInputDataTypes() == TypeCheckResult.TypeCheckSuccess)
      checkEvaluation(expr, expected)
    }

    // Test '$'
    Seq(
      (Decimal(78.12),
        "$99.99") ->
        "$78.12",
      (Decimal(78.12),
        "$00.00") ->
        "$78.12"
    ).foreach { case ((decimal, format), expected) =>
      val expr: Expression = ToCharacter(Literal(decimal), Literal(format))
      assert(expr.checkInputDataTypes() == TypeCheckResult.TypeCheckSuccess)
      checkEvaluation(expr, expected)
    }

    // Test 'S'
    Seq(
      (Decimal(83028485),
        "S99999999999.9999999") ->
        "   +83028485.0000000",
      (Decimal(0),
        "9999999999999999.999999999999999S") ->
        "               0.000000000000000+",
      (Decimal(unscaled = 43100000000L, precision = 38, scale = 10),
        "9999999999999999.999999999999999S") ->
        "               4.310000000000000+",
      (Decimal(-454.8),
        "99G999.9S") ->
        "   454.8-",
      (Decimal(-454.8),
        "00G000.0S") ->
        "00,454.8-",
      (Decimal(-454),
        "S999") ->
        "-454",
      (Decimal(-454),
        "999S") ->
        "454-",
      (Decimal(-12454.8),
        "99G999D9S") ->
        "12,454.8-",
      (Decimal(-83028485),
        "99999999999.9999999S") ->
        "   83028485.0000000-"
    ).foreach { case ((decimal, format), expected) =>
      val expr: Expression = ToCharacter(Literal(decimal), Literal(format))
      assert(expr.checkInputDataTypes() == TypeCheckResult.TypeCheckSuccess)
      checkEvaluation(expr, expected)
    }

    // Test 'MI'
    Seq(
      (Decimal(4.31),
        "9999999999999999.999999999999999MI") ->
        "               4.310000000000000 ",
      (Decimal(0),
        "9999999999999999.999999999999999MI") ->
        "               0.000000000000000 ",
      (Decimal(unscaled = 43100000000L, precision = 38, scale = 10),
        "9999999999999999.999999999999999MI") ->
        "               4.310000000000000 ",
      (Decimal(-454.8),
        "99G999.9MI") ->
        "   454.8-",
      (Decimal(-454.8),
        "00G000.0MI") ->
        "00,454.8-",
      (Decimal(-454),
        "999MI") ->
        "454-",
      (Decimal(-12454.8),
        "99G999D9MI") ->
        "12,454.8-",
      (Decimal(-4.31),
        "MI9999999999999999.999999999999999") ->
        "               -4.310000000000000"
    ).foreach { case ((decimal, format), expected) =>
      val expr: Expression = ToCharacter(Literal(decimal), Literal(format))
      assert(expr.checkInputDataTypes() == TypeCheckResult.TypeCheckSuccess)
      checkEvaluation(expr, expected)
    }

    // Test 'PR'
    Seq(
      (Decimal(4.31),
        "9999999999999999.999999999999999PR") ->
        "               4.310000000000000  ",
      (Decimal(0),
        "9999999999999999.999999999999999PR") ->
        "               0.000000000000000  ",
      (Decimal(unscaled = 43100000000L, precision = 38, scale = 10),
        "9999999999999999.999999999999999PR") ->
        "               4.310000000000000  ",
      (Decimal(-123),
        "9999999999999999.999PR") ->
        "             <123.000>",
      (Decimal(-123.4),
        "9999999999999999.999PR") ->
        "             <123.400>",
      (Decimal(-454.8),
        "99G999.9PR") ->
        "   <454.8>",
      (Decimal(-454.8),
        "00G000.0PR") ->
        "<00,454.8>",
      (Decimal(-454),
        "999PR") ->
        "<454>",
      (Decimal(-12454.8),
        "99G999D9PR") ->
        "<12,454.8>"
    ).foreach { case ((decimal, format), expected) =>
      val expr: Expression = ToCharacter(Literal(decimal), Literal(format))
      assert(expr.checkInputDataTypes() == TypeCheckResult.TypeCheckSuccess)
      checkEvaluation(expr, expected)
    }

    // Test overflows
    Seq(
      // If there were more digits in the provided input string (before or after the decimal point)
      // than specified in the format string, an overflow takes place.
      (Decimal(454),
        "0") ->
        "#",
      (Decimal(454),
        "00") ->
        "##",
      (Decimal(4.67),
        "9.9") ->
        "#.#",
      (Decimal(4.67),
        "99.9") ->
        "##.#"
    ).foreach { case ((decimal, format), expected) =>
      val expr: Expression = ToCharacter(Literal(decimal), Literal(format))
      assert(expr.checkInputDataTypes() == TypeCheckResult.TypeCheckSuccess)
      checkEvaluation(expr, expected)
    }
  }

  test("ToCharacter: zero value with no digits after the decimal point") {
    def toChar(decimal: Decimal, format: String): Expression = {
      val expr = ToCharacter(Literal(decimal), Literal(format))
      assert(expr.checkInputDataTypes() == TypeCheckResult.TypeCheckSuccess)
      expr
    }
    // (input, format, result, result with the legacy config)
    Seq(
      (Decimal(0), "9", "0", " "),
      (Decimal(0), "999", "  0", "   "),
      (Decimal("0.00"), "999", "  0", "   "),
      (Decimal(0), "9G999", "    0", "     "),
      (Decimal(0), "$999", "$  0", "$   "),
      (Decimal(0), "999S", "  0+", "+   "),
      (Decimal(0), "S999", "  +0", "   +"),
      (Decimal(0), "999MI", "  0 ", "    "),
      (Decimal(0), "999PR", "  0  ", "     "),
      // These formats already rendered the zero, so the legacy config does not change them.
      (Decimal(0), "099", "000", "000"),
      (Decimal(0), "999.", "  0 ", "  0 "),
      (Decimal(0), "999.9", "  0.0", "  0.0")
    ).foreach { case (decimal, format, expected, expectedLegacy) =>
      checkEvaluation(toChar(decimal, format), expected)
      withSQLConf(SQLConf.LEGACY_TO_CHAR_FORMAT_ZERO_AS_BLANK.key -> "true") {
        checkEvaluation(toChar(decimal, format), expectedLegacy)
      }
    }
    val legacyExpr = withSQLConf(SQLConf.LEGACY_TO_CHAR_FORMAT_ZERO_AS_BLANK.key -> "true") {
      toChar(Decimal(0), "999")
    }
    // The config value is captured when the expression is built, not when it is evaluated.
    checkEvaluation(legacyExpr, "   ")
    val rebuilt = legacyExpr.withNewChildren(
      Seq(Literal(Decimal(0), DecimalType(20, 0)), legacyExpr.children(1)))
    assert(rebuilt ne legacyExpr)
    checkEvaluation(rebuilt, "   ")
    val defaultExpr = toChar(Decimal(0), "999")
    assert(!defaultExpr.semanticEquals(legacyExpr))
    assert(defaultExpr.toString == legacyExpr.toString)
  }

  test("find in set") {
    checkEvaluation(
      FindInSet(Literal.create(null, StringType), Literal.create(null, StringType)), null)
    checkEvaluation(FindInSet(Literal("ab"), Literal.create(null, StringType)), null)
    checkEvaluation(FindInSet(Literal.create(null, StringType), Literal("abc,b,ab,c,def")), null)
    checkEvaluation(FindInSet(Literal("ab"), Literal("abc,b,ab,c,def")), 3)
    checkEvaluation(FindInSet(Literal("abf"), Literal("abc,b,ab,c,def")), 0)
    checkEvaluation(FindInSet(Literal("ab,"), Literal("abc,b,ab,c,def")), 0)
  }

  test("ParseUrl") {
    def checkParseUrl(expected: String, urlStr: String, partToExtract: String): Unit = {
      checkEvaluation(ParseUrl(Seq(urlStr, partToExtract)), expected)
    }
    def checkParseUrlWithKey(
        expected: String,
        urlStr: String,
        partToExtract: String,
        key: String): Unit = {
      checkEvaluation(ParseUrl(Seq(urlStr, partToExtract, key)), expected)
    }

    checkParseUrl("spark.apache.org", "http://spark.apache.org/path?query=1", "HOST")
    checkParseUrl("/path", "http://spark.apache.org/path?query=1", "PATH")
    checkParseUrl("query=1", "http://spark.apache.org/path?query=1", "QUERY")
    checkParseUrl("Ref", "http://spark.apache.org/path?query=1#Ref", "REF")
    checkParseUrl("http", "http://spark.apache.org/path?query=1", "PROTOCOL")
    checkParseUrl("/path?query=1", "http://spark.apache.org/path?query=1", "FILE")
    checkParseUrl("spark.apache.org:8080", "http://spark.apache.org:8080/path?query=1", "AUTHORITY")
    checkParseUrl("userinfo", "http://userinfo@spark.apache.org/path?query=1", "USERINFO")
    checkParseUrlWithKey("1", "http://spark.apache.org/path?query=1", "QUERY", "query")

    // Null checking
    checkParseUrl(null, null, "HOST")
    checkParseUrl(null, "http://spark.apache.org/path?query=1", null)
    checkParseUrl(null, null, null)
    checkParseUrl(null, "test", "HOST")
    checkParseUrl(null, "http://spark.apache.org/path?query=1", "NO")
    checkParseUrl(null, "http://spark.apache.org/path?query=1", "USERINFO")
    checkParseUrlWithKey(null, "http://spark.apache.org/path?query=1", "HOST", "query")
    checkParseUrlWithKey(null, "http://spark.apache.org/path?query=1", "QUERY", "quer")
    checkParseUrlWithKey(null, "http://spark.apache.org/path?query=1", "QUERY", null)
    checkParseUrlWithKey(null, "http://spark.apache.org/path?query=1", "QUERY", "")

    // exceptional cases
    intercept[java.util.regex.PatternSyntaxException] {
      evaluateWithoutCodegen(ParseUrl(Seq(Literal("http://spark.apache.org/path?"),
        Literal("QUERY"), Literal("???"))).replacement)
    }

    // arguments checking
    checkError(
      exception = intercept[AnalysisException] {
        ParseUrl(Seq(Literal("1"))).checkInputDataTypes()
      },
      condition = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
      sqlState = "42605",
      parameters = Map(
        "functionName" -> "`parse_url`",
        "expectedNum" -> "[2, 3]",
        "actualNum" -> "1",
        "docroot" -> QueryCompilationErrors.sqlFunctionsDocumentationRoot)
    )
    checkError(
      exception = intercept[AnalysisException] {
        ParseUrl(Seq(Literal("1"), Literal("2"), Literal("3"),
          Literal("4"))).checkInputDataTypes()
      },
      condition = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
      sqlState = "42605",
      parameters = Map(
        "functionName" -> "`parse_url`",
        "expectedNum" -> "[2, 3]",
        "actualNum" -> "4",
        "docroot" -> QueryCompilationErrors.sqlFunctionsDocumentationRoot)
    )
    assert(ParseUrl(Seq(Literal("1"), Literal(2))).checkInputDataTypes() == DataTypeMismatch(
      errorSubClass = "UNEXPECTED_INPUT_TYPE",
      messageParameters = Map(
        "paramIndex" -> ordinalNumber(1),
        "requiredType" -> "\"STRING\"",
        "inputSql" -> "\"2\"",
        "inputType" -> "\"INT\"")))
    assert(ParseUrl(Seq(Literal(1), Literal("2"))).checkInputDataTypes() == DataTypeMismatch(
      errorSubClass = "UNEXPECTED_INPUT_TYPE",
      messageParameters = Map(
        "paramIndex" -> ordinalNumber(0),
        "requiredType" -> "\"STRING\"",
        "inputSql" -> "\"1\"",
        "inputType" -> "\"INT\"")))
    assert(ParseUrl(Seq(Literal("1"), Literal("2"),
      Literal(3))).checkInputDataTypes() == DataTypeMismatch(
      errorSubClass = "UNEXPECTED_INPUT_TYPE",
      messageParameters = Map(
        "paramIndex" -> ordinalNumber(2),
        "requiredType" -> "\"STRING\"",
        "inputSql" -> "\"3\"",
        "inputType" -> "\"INT\"")))

    // Test escaping of arguments
    GenerateUnsafeProjection.generate(
      ParseUrl(Seq(Literal("\"quote"), Literal("\"quote"))).replacement :: Nil)
  }

  test("SPARK-33468: ParseUrl in ANSI mode should fail if input string is not a valid url") {
    val url = "https://a.b.c/index.php?params1=a|b&params2=x"
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
      checkEvaluation(
        ParseUrl(Seq(url, "HOST")), null)
    }
  }

  test("Sentences") {
    val nullString = Literal.create(null, StringType)
    checkEvaluation(Sentences(nullString, nullString, nullString), null)
    checkEvaluation(Sentences(nullString, nullString), null)
    checkEvaluation(Sentences(nullString), null)
    checkEvaluation(Sentences("", nullString, nullString), Seq.empty)
    checkEvaluation(Sentences("", nullString), Seq.empty)
    checkEvaluation(Sentences(""), Seq.empty)

    val answer = Seq(
      Seq("Hi", "there"),
      Seq("The", "price", "was"),
      Seq("But", "not", "now"))

    checkEvaluation(Sentences("Hi there! The price was $1,234.56.... But, not now."), answer)
    checkEvaluation(Sentences("Hi there! The price was $1,234.56.... But, not now.", "en"), answer)
    checkEvaluation(Sentences("Hi there! The price was $1,234.56.... But, not now.", "en", "US"),
      answer)
    checkEvaluation(Sentences("Hi there! The price was $1,234.56.... But, not now.", "XXX", "YYY"),
      answer)

    // Test escaping of arguments
    GenerateUnsafeProjection.generate(
      Sentences(Literal("\"quote"), Literal("\"quote"), Literal("\"quote")).replacement :: Nil)
  }

  test("SPARK-33386: elt ArrayIndexOutOfBoundsException") {
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
        var expr: Expression = Elt(Seq(Literal(4), Literal("123"), Literal("456")))
        if (ansiEnabled) {
          val errMsg = "The index 4 is out of bounds. The array has 2 elements."
          checkExceptionInExpression[Exception](expr, errMsg)
        } else {
          checkEvaluation(expr, null)
        }

        expr = Elt(Seq(Literal(0), Literal("123"), Literal("456")))
        if (ansiEnabled) {
          val errMsg = "The index 0 is out of bounds. The array has 2 elements."
          checkExceptionInExpression[Exception](expr, errMsg)
        } else {
          checkEvaluation(expr, null)
        }

        expr = Elt(Seq(Literal(-1), Literal("123"), Literal("456")))
        if (ansiEnabled) {
          val errMsg = "The index -1 is out of bounds. The array has 2 elements."
          checkExceptionInExpression[Exception](expr, errMsg)
        } else {
          checkEvaluation(expr, null)
        }
      }
    }
  }

  test("SPARK-37508: Support contains string expression") {
    checkEvaluation(Contains(Literal("aa"), Literal.create(null, StringType)), null)
    checkEvaluation(Contains(Literal.create(null, StringType), Literal("aa")), null)
    checkEvaluation(Contains(Literal("Spark SQL"), Literal("Spark")), true)
    checkEvaluation(Contains(Literal("Spark SQL"), Literal("SPARK")), false)
    checkEvaluation(Contains(Literal("Spark SQL"), Literal("SQL")), true)
    checkEvaluation(Contains(Literal("Spark SQL"), Literal("k S")), true)
  }

  test("Elt: checkInputDataTypes") {
    // requires at least two arguments
    val indexExpr1 = Literal(8)
    val expr1 = Elt(Seq(indexExpr1))
    checkError(
      exception = intercept[AnalysisException] {
        expr1.checkInputDataTypes()
      },
      condition = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
      sqlState = "42605",
      parameters = Map(
        "functionName" -> "`elt`",
        "expectedNum" -> "> 1",
        "actualNum" -> "1",
        "docroot" -> QueryCompilationErrors.sqlFunctionsDocumentationRoot)
    )

    // first input to function etl should have IntegerType
    val indexExpr2 = Literal('a')
    val expr2 = Elt(Seq(indexExpr2, Literal('b')))
    assert(expr2.checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(0),
          "requiredType" -> toSQLType(IntegerType),
          "inputSql" -> toSQLExpr(indexExpr2),
          "inputType" -> toSQLType(indexExpr2.dataType)
        )
      )
    )

    // input to function etl should have StringType or BinaryType
    val indexExpr3 = Literal(1)
    val inputExpr3 = Seq(Literal('a'), Literal('b'), Literal(12345))
    val expr3 = Elt(indexExpr3 +: inputExpr3)
    assert(expr3.checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> (ordinalNumber(1) + "..."),
          "requiredType" -> (toSQLType(StringType) + " or " + toSQLType(BinaryType)),
          "inputSql" -> inputExpr3.map(toSQLExpr(_)).mkString(","),
          "inputType" -> inputExpr3.map(expr => toSQLType(expr.dataType)).mkString(",")
        )
      )
    )
  }

  test("SPARK-48712: Check whether input is valid utf-8 string or not before entering fast path") {
    val str = UTF8String.fromBytes(Array[Byte](-1, -2, -3, -4))
    assert(!str.isValid, "please use a string that is not valid UTF-8 for testing")
    val expected = Array[Byte](-17, -65, -67, -17, -65, -67, -17, -65, -67, -17, -65, -67)
    val bytes = Encode.encode(str, UTF8String.fromString("UTF-8"), false, false)
    assert(bytes === expected)
    checkEvaluation(Encode(Literal(str), Literal("UTF-8")), expected)
    checkEvaluation(Encode(Literal(UTF8String.EMPTY_UTF8), Literal("UTF-8")), Array.emptyByteArray)
    checkErrorInExpression[SparkIllegalArgumentException](
      Encode(Literal(UTF8String.EMPTY_UTF8), Literal("UTF-12345")),
      condition = "INVALID_PARAMETER_VALUE.CHARSET",
      parameters = Map(
        "charset" -> "UTF-12345",
        "functionName" -> toSQLId("encode"),
        "parameter" -> toSQLId("charset"),
        "charsets" -> CharsetProvider.VALID_CHARSETS.mkString(", ")))
  }

  test("context independent foldable string expressions") {
    Seq(
      // Basic string literals
      Literal("hello"),
      Literal(""),
      Literal.create(null, StringType),

      // String functions
      Concat(Seq(Literal("hello"), Literal("world"))),
      Upper(Literal("hello")),
      Lower(Literal("WORLD")),
      Substring(Literal("hello"), Literal(1), Literal(3)),

      // String with other types
      Concat(Seq(Literal("count: "), Literal(123))),
      Concat(Seq(Literal("price: "), Literal(Decimal(10.5)))),

      // Pattern matching
      Like(Literal("hello"), Literal("hel%"), '\\'),
      RLike(Literal("hello"), Literal("h.*o")),

      // Nested expressions
      Concat(Seq(
        Upper(Literal("hello")),
        Literal(" "),
        Lower(Literal("WORLD"))
      ))
    ).foreach { expr =>
      assert(expr.foldable, s"Expression $expr should be foldable")
      assert(expr.deterministic, s"Expression $expr should be deterministic")
      if (!expr.references.exists(_.name.contains("RAND")) &&
        !expr.toString.contains("current_")) {
        assert(expr.contextIndependentFoldable,
          s"Expression $expr should be context independent foldable")
      }
    }
  }

  test("StringTranslate and FormatNumber are stateful and produce fresh copies") {
    val src = Literal("aeiou")
    val matching = Literal("aeiou")
    val replace = Literal("12345")
    val translate = StringTranslate(src, matching, replace)
    assert(translate.stateful, "StringTranslate.stateful should be true")
    val translateCopy = translate.freshCopyIfContainsStatefulExpression()
    assert(translateCopy ne translate,
      "freshCopyIfContainsStatefulExpression should return a new instance for StringTranslate")

    val num = Literal(1234567.89)
    val fmt = Literal(2)
    val formatNumber = FormatNumber(num, fmt)
    assert(formatNumber.stateful, "FormatNumber.stateful should be true")
    val formatNumberCopy = formatNumber.freshCopyIfContainsStatefulExpression()
    assert(formatNumberCopy ne formatNumber,
      "freshCopyIfContainsStatefulExpression should return a new instance for FormatNumber")
  }

  test("Normalize") {
    // scalastyle:off nonascii
    checkEvaluation(new Normalize(Literal("A\u030A")), "\u00C5")
    checkEvaluation(Normalize(Literal("A\u030A"), Literal("NFC")), "\u00C5")
    checkEvaluation(Normalize(Literal("\u00C5"), Literal("NFD")), "A\u030A")
    checkEvaluation(Normalize(Literal("\uFB01"), Literal("NFKC")), "fi")
    // scalastyle:on nonascii
    checkEvaluation(Normalize(Literal.create(null, StringType), Literal("NFC")), null)
    checkEvaluation(Normalize(Literal("abc"), Literal.create(null, StringType)), null)
  }

  test("Normalize invalid form") {
    checkErrorInExpression[SparkRuntimeException](
      Normalize(Literal("abc"), Literal("NFE")),
      "INVALID_PARAMETER_VALUE.NORMALIZE_FORM",
      Map(
        "parameter" -> "`form`",
        "functionName" -> "`normalize`",
        "form" -> "'NFE'"))
  }
}

private case class DecimalWrapper(d: Decimal)

private class DecimalWrapperUDT extends UserDefinedType[DecimalWrapper] {
  override def sqlType: DataType = DecimalType(10, 2)

  override def serialize(obj: DecimalWrapper): Any = obj.d

  override def deserialize(datum: Any): DecimalWrapper = datum match {
    case d: Decimal => DecimalWrapper(d)
  }

  override def userClass: Class[DecimalWrapper] = classOf[DecimalWrapper]
}
