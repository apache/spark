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

package org.apache.spark.sql.catalyst.expressions.variant

import java.nio.charset.StandardCharsets
import java.time.{LocalDateTime, Period, ZoneId, ZoneOffset}

import scala.collection.mutable
import scala.reflect.runtime.universe.TypeTag

import org.apache.spark.{SparkConf, SparkFunSuite, SparkRuntimeException}
import org.apache.spark.serializer.JavaSerializer
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.ResolveTimeZone
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.util.{ArrayData, UuidUtils}
import org.apache.spark.sql.catalyst.util.DateTimeConstants._
import org.apache.spark.sql.catalyst.util.DateTimeTestUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.types.variant.{Variant, VariantBuilder}
import org.apache.spark.types.variant.VariantUtil._
import org.apache.spark.unsafe.types.{UTF8String, VariantVal}
import org.apache.spark.util.collection.Utils.createArray

class VariantExpressionSuite extends SparkFunSuite with ExpressionEvalHelper {
  // Zero-extend each byte in the array with the appropriate number of bytes.
  // Used to manually construct variant binary values with a given offset size.
  // E.g. padded(Array(1,2,3), 3) will produce Array(1,0,0,2,0,0,3,0,0).
  private def padded(a: Array[Byte], size: Int): Array[Byte] = {
    a.flatMap { b =>
      val padding = List.fill(size - 1)(0.toByte)
      b :: padding
    }
  }

  test("to_json malformed") {
    def check(
        value: Array[Byte],
        metadata: Array[Byte],
        condition: String = "MALFORMED_VARIANT",
        parameters: Map[String, String] = Map.empty): Unit = {
      checkErrorInExpression[SparkRuntimeException](
        ResolveTimeZone.resolveTimeZones(
          StructsToJson(Map.empty, Literal(new VariantVal(value, metadata)))),
        condition,
        parameters
      )
    }

    val emptyMetadata = Array[Byte](VERSION, 0, 0)
    // INT8 only has 7 byte content.
    check(Array(primitiveHeader(INT8), 0, 0, 0, 0, 0, 0, 0), emptyMetadata)
    // DECIMAL16 only has 15 byte content.
    check(Array(primitiveHeader(DECIMAL16)) ++ createArray[Byte](16, 0.toByte), emptyMetadata)
    // 1e38 has a precision of 39. Even if it still fits into 16 bytes, it is not a valid decimal.
    check(Array[Byte](primitiveHeader(DECIMAL16), 0) ++
      BigDecimal(1e38).toBigInt.toByteArray.reverse, emptyMetadata)
    // Short string content too short.
    check(Array(shortStrHeader(2), 'x'), emptyMetadata)
    // Long string length too short (requires 4 bytes).
    check(Array(primitiveHeader(LONG_STR), 0, 0, 0), emptyMetadata)
    // Long string content too short.
    check(Array(primitiveHeader(LONG_STR), 1, 0, 0, 0), emptyMetadata)
    // Size is 1 but no content.
    check(Array(arrayHeader(false, 1),
      /* size */ 1,
      /* offset list */ 0), emptyMetadata)
    // Requires 4-byte size is but the actual size only has one byte.
    check(Array(arrayHeader(true, 1),
      /* size */ 0,
      /* offset list */ 0), emptyMetadata)
    // Offset out of bound.
    check(Array(arrayHeader(false, 1),
      /* size */ 1,
      /* offset list */ 1, 1), emptyMetadata)
    // Id out of bound.
    check(Array(objectHeader(false, 1, 1),
      /* size */ 1,
      /* id list */ 0,
      /* offset list */ 0, 2,
      /* field data */ primitiveHeader(INT1), 1), emptyMetadata)
    // Variant version is not 1.
    check(Array(primitiveHeader(INT1), 0), Array[Byte](3, 0, 0))
    check(Array(primitiveHeader(INT1), 0), Array[Byte](2, 0, 0))

    // Construct binary values that are over SIZE_LIMIT bytes, but otherwise valid.
    val bigVersion = Array[Byte]((VERSION | (3 << 6)).toByte)
    val a = createArray[Byte](SIZE_LIMIT, 'a'.toByte)
    val hugeMetadata = bigVersion ++ Array[Byte](2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 0, 0, 1) ++
      a ++ Array[Byte]('b')
    val sizeLimitParams = Map("sizeLimit" -> "16 MiB")
    check(Array(primitiveHeader(TRUE)), hugeMetadata, "VARIANT_CONSTRUCTOR_SIZE_LIMIT",
      sizeLimitParams)

    // The keys are 'aaa....' and 'b'. Values are "yyy..." and 'true'.
    val y = createArray[Byte](SIZE_LIMIT, 'y'.toByte)
    val hugeObject = Array[Byte](objectHeader(true, 4, 4)) ++
      /* size */ padded(Array(2), 4) ++
      /* id list */ padded(Array(0, 1), 4) ++
      // Second value starts at offset 5 + (SIZE_LIMIT), which is `5008` little-endian. The last
      // value is 1 byte, so the one-past-the-end value is `6008`
      /* offset list */ Array[Byte](0, 0, 0, 0, 5, 0, 0, 8, 6, 0, 0, 8) ++
      /* field data */ Array[Byte](primitiveHeader(LONG_STR), 0, 0, 0, 1) ++ y ++ Array[Byte](
        primitiveHeader(TRUE)
      )

    val smallMetadata = bigVersion ++ Array[Byte](2, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0) ++
      Array[Byte]('a', 'b')
    check(hugeObject, smallMetadata, "VARIANT_CONSTRUCTOR_SIZE_LIMIT", sizeLimitParams)
    check(hugeObject, hugeMetadata, "VARIANT_CONSTRUCTOR_SIZE_LIMIT", sizeLimitParams)
  }

  // Test valid forms of Variant that our writer would never produce.
  test("to_json valid input") {
    def check(expectedJson: String, value: Array[Byte], metadata: Array[Byte]): Unit = {
      checkEvaluation(
        StructsToJson(Map.empty, Literal(new VariantVal(value, metadata))),
        expectedJson
      )
    }
    // Some valid metadata formats. Check that they aren't rejected.
    // Sorted string bit is set, and can be ignored.
    val emptyMetadata2 = Array[Byte](VERSION | 1 << 4, 0, 0)
    // Bit 5 is not defined in the spec, and can be ignored.
    val emptyMetadata3 = Array[Byte](VERSION | 1 << 5, 0, 0)
    // Can specify 3 bytes per size/offset, even if they aren't needed.
    val header = (VERSION | (2 << 6)).toByte
    val emptyMetadata4 = Array[Byte](header, 0, 0, 0, 0, 0, 0)
    check("true", Array(primitiveHeader(TRUE)), emptyMetadata2)
    check("true", Array(primitiveHeader(TRUE)), emptyMetadata3)
    check("true", Array(primitiveHeader(TRUE)), emptyMetadata4)
  }

  // Test StructsToJson with manually constructed input that uses up to 4 bytes for offsets and
  // sizes.  We never produce 4-byte offsets, since they're only needed for >16 MiB values, which we
  // error out on, but the reader should be able to handle them if some other writer decides to use
  // them for smaller values.
  test("to_json with large offsets and sizes") {
    def check(expectedJson: String, value: Array[Byte], metadata: Array[Byte]): Unit = {
      checkEvaluation(
        StructsToJson(Map.empty, Literal(new VariantVal(value, metadata))),
        expectedJson
      )
    }

    for {
      offsetSize <- 1 to 4
      idSize <- 1 to 4
      metadataSize <- 1 to 4
      largeSize <- Seq(false, true)
    } {
      // Test array
      val version = Array[Byte]((VERSION | ((metadataSize - 1) << 6)).toByte)
      val emptyMetadata = version ++ padded(Array(0, 0), metadataSize)
      // Construct a binary with the given sizes. Regardless, to_json should produce the same
      // result.
      val arrayValue = Array[Byte](arrayHeader(largeSize, offsetSize)) ++
        /* size */ padded(Array(3), if (largeSize) 4 else 1) ++
        /* offset list */ padded(Array(0, 1, 4, 5), offsetSize) ++
        Array[Byte](/* values */ primitiveHeader(FALSE),
            primitiveHeader(INT2), 2, 1, primitiveHeader(NULL))
      check("[false,258,null]", arrayValue, emptyMetadata)

      // Test object
      val metadata = version ++
                     padded(Array(3, 0, 1, 2, 3), metadataSize) ++
                     Array[Byte]('a', 'b', 'c')
      val objectValue = Array[Byte](objectHeader(largeSize, idSize, offsetSize)) ++
        /* size */ padded(Array(3), if (largeSize) 4 else 1) ++
        /* id list */ padded(Array(0, 1, 2), idSize) ++
        /* offset list */ padded(Array(0, 2, 4, 6), offsetSize) ++
        /* field data */ Array[Byte](primitiveHeader(INT1), 1,
            primitiveHeader(INT1), 2, shortStrHeader(1), '3')

      check("""{"a":1,"b":2,"c":"3"}""", objectValue, metadata)
    }
  }

  test("to_json large binary") {
    def check(expectedJson: String, value: Array[Byte], metadata: Array[Byte]): Unit = {
      checkEvaluation(
        StructsToJson(Map.empty, Literal(new VariantVal(value, metadata))),
        expectedJson
      )
    }

    // Create a binary that uses the max 1 << 24 bytes for both metadata and value.
    val bigVersion = Array[Byte]((VERSION | (2 << 6)).toByte)
    // Create a single huge value, followed by a one-byte string. We'll have 1 header byte, plus 12
    // bytes for size and offsets, plus 1 byte for the final value, so the large value is 1 << 24 -
    // 14 bytes, or (-14, -1, -1) as a signed little-endian value.
    val aSize = (1 << 24) - 14
    val a = createArray[Byte](aSize, 'a'.toByte)
    val hugeMetadata = bigVersion ++ Array[Byte](2, 0, 0, 0, 0, 0, -14, -1, -1, -13, -1, -1) ++
      a ++ Array[Byte]('b')
    // Validate metadata in isolation.
    check("true", Array(primitiveHeader(TRUE)), hugeMetadata)

    // The object will contain a large string, and the following bytes:
    // - object header and size: 1+4 bytes
    // - ID list: 6 bytes
    // - offset list: 9 bytes
    // - field headers and string length: 6 bytes
    // In order to get the full binary to 1 << 24, the large string is (1 << 24) - 26 bytes. As a
    // signed little-endian value, this is (-26, -1, -1).
    val ySize = (1 << 24) - 26
    val y = createArray[Byte](ySize, 'y'.toByte)
    val hugeObject = Array[Byte](objectHeader(true, 3, 3)) ++
      /* size */ padded(Array(2), 4) ++
      /* id list */ padded(Array(0, 1), 3) ++
      // Second offset is (-26,-1,-1), plus 5 bytes for string header, so (-21,-1,-1)
      /* offset list */ Array[Byte](0, 0, 0, -21, -1, -1, -20, -1, -1) ++
      /* field data */ Array[Byte](primitiveHeader(LONG_STR), -26, -1, -1, 0) ++ y ++ Array[Byte](
        primitiveHeader(TRUE)
      )
    // Same as hugeObject, but with a short string.
    val smallObject = Array[Byte](objectHeader(false, 1, 1)) ++
      /* size */ Array[Byte](2) ++
      /* id list */ Array[Byte](0, 1) ++
      /* offset list */ Array[Byte](0, 6, 7) ++
      /* field data */ Array[Byte](primitiveHeader(LONG_STR), 1, 0, 0, 0, 'y',
          primitiveHeader(TRUE))
    val smallMetadata = bigVersion ++ Array[Byte](2, 0, 0, 0, 0, 0, 1, 0, 0, 2, 0, 0) ++
      Array[Byte]('a', 'b')

    // Check all combinations of large/small value and metadata.
    val expectedResult1 =
      s"""{"${a.map(_.toChar).mkString}":"${y.map(_.toChar).mkString}","b":true}"""
    check(expectedResult1, hugeObject, hugeMetadata)
    val expectedResult2 =
      s"""{"${a.map(_.toChar).mkString}":"y","b":true}"""
    check(expectedResult2, smallObject, hugeMetadata)
    val expectedResult3 =
      s"""{"a":"${y.map(_.toChar).mkString}","b":true}"""
    check(expectedResult3, hugeObject, smallMetadata)
    val expectedResult4 =
      s"""{"a":"y","b":true}"""
    check(expectedResult4, smallObject, smallMetadata)
  }

  test("is_variant_null invalid input") {
    checkErrorInExpression[SparkRuntimeException](
      IsVariantNull(Literal(new VariantVal(Array(), Array(1, 2, 3)))),
      "MALFORMED_VARIANT"
    )
  }

  private def parseJson(input: String): VariantVal =
    VariantExpressionEvalUtils.parseJson(UTF8String.fromString(input))

  private def variantGet(input: String, path: String, dataType: DataType): VariantGet =
    VariantGet(Literal(parseJson(input)), Literal(path), dataType, failOnError = true)

  private def tryVariantGet(input: String, path: String, dataType: DataType): VariantGet =
    VariantGet(Literal(parseJson(input)), Literal(path), dataType, failOnError = false)

  // String literals can't hold invalid UTF-8, so this builds `prefix<0xFF>suffix` from raw bytes.
  private def withInvalidUtf8(prefix: String, suffix: String): UTF8String = UTF8String.concat(
    UTF8String.fromString(prefix), UTF8String.fromBytes(Array(0xFF.toByte)),
    UTF8String.fromString(suffix))

  private val invalidUtf8Path = withInvalidUtf8("$['a", "']")

  // Malformed (no closing `']`), so errors report the decoded path "$['a" + U+FFFD.
  private val malformedInvalidUtf8Path = withInvalidUtf8("$['a", "")

  private val invalidUtf8PathLiteral = Literal(invalidUtf8Path, StringType)

  private def testVariantGet(input: String, path: Expression, dataType: DataType, output: Any)
      : Unit = {
    val variant = Literal(parseJson(input))
    checkEvaluation(VariantGet(variant, path, dataType, failOnError = true), output)
    checkEvaluation(
      VariantGet(
        VariantGet(variant, path, VariantType, failOnError = true),
        Literal("$"),
        dataType,
        failOnError = true),
      output)
    checkEvaluation(VariantGet(variant, path, dataType, failOnError = false), output)
  }

  private def testVariantGet(input: String, path: String, dataType: DataType, output: Any): Unit = {
    checkEvaluation(variantGet(input, path, dataType), output)
    checkEvaluation(
      VariantGet(variantGet(input, path, VariantType), Literal("$"), dataType, failOnError = true),
      output
    )
    checkEvaluation(tryVariantGet(input, path, dataType), output)
  }

  // If an individual element cannot be cast to the target type, `variant_get` will return an error
  // and `try_variant_get` will only set that element to be null.
  private def testInvalidVariantGet(
      input: String,
      path: String,
      dataType: DataType,
      parameters: Map[String, String] = null,
      tryOutput: Any = null): Unit = {
    checkErrorInExpression[SparkRuntimeException](
      variantGet(input, path, dataType),
      "INVALID_VARIANT_CAST",
      Option(parameters).getOrElse(
        Map("value" -> input, "dataType" -> ("\"" + dataType.sql + "\"")))
    )
    checkEvaluation(tryVariantGet(input, path, dataType), tryOutput)
  }

  test("variant_get cast") {
    // Source type is string.
    testVariantGet("\"true\"", "$", BooleanType, true)
    testVariantGet("\"false\"", "$", BooleanType, false)
    testVariantGet("\" t \"", "$", BooleanType, true)
    testInvalidVariantGet("\"true\"", "$", IntegerType)
    testVariantGet("\"1\"", "$", IntegerType, 1)
    testVariantGet("\"9223372036854775807\"", "$", LongType, 9223372036854775807L)
    testVariantGet("\"-0.0\"", "$", DoubleType, -0.0)
    testVariantGet("\"inf\"", "$", DoubleType, Double.PositiveInfinity)
    testVariantGet("\"-inf\"", "$", DoubleType, Double.NegativeInfinity)
    testVariantGet("\"nan\"", "$", DoubleType, Double.NaN)
    testVariantGet("\"12.34\"", "$", FloatType, 12.34f)
    testVariantGet("\"12.34\"", "$", DecimalType(9, 4), Decimal(12.34))
    testVariantGet("\"1970-01-01\"", "$", DateType, 0)
    testVariantGet("\"1970-03-01\"", "$", DateType, 59)

    // Source type is boolean.
    testVariantGet("true", "$", BooleanType, true)
    testVariantGet("false", "$", BooleanType, false)
    testVariantGet("true", "$", ByteType, 1.toByte)
    testVariantGet("true", "$", DoubleType, 1.0)
    testVariantGet("true", "$", DecimalType(18, 17), Decimal(1))
    testInvalidVariantGet("true", "$", DecimalType(18, 18))
    testVariantGet("false", "$", DecimalType(18, 18), Decimal(0))

    // Source type is integer.
    testVariantGet("1", "$", BooleanType, true)
    testVariantGet("0", "$", BooleanType, false)
    testInvalidVariantGet("1", "$", BinaryType)
    testVariantGet("127", "$", ByteType, 127.toByte)
    testInvalidVariantGet("128", "$", ByteType)
    testVariantGet("-32768", "$", ShortType, (-32768).toShort)
    testInvalidVariantGet("-32769", "$", ShortType)
    testVariantGet("2147483647", "$", IntegerType, 2147483647)
    testInvalidVariantGet("2147483648", "$", IntegerType)
    testVariantGet("9223372036854775807", "$", LongType, 9223372036854775807L)
    testVariantGet("-9223372036854775808", "$", LongType, -9223372036854775808L)
    testVariantGet("2147483647", "$", FloatType, 2147483647.0f)
    testVariantGet("2147483647", "$", DoubleType, 2147483647.0d)
    testVariantGet("1", "$", DecimalType(9, 4), Decimal(1))
    testVariantGet("99999999", "$", DecimalType(38, 30), Decimal(99999999))
    testInvalidVariantGet("100000000", "$", DecimalType(38, 30))
    testInvalidVariantGet("12345", "$", DecimalType(6, 3))
    testVariantGet("-1", "$", TimestampType, -1000000L)
    testVariantGet("9223372036854", "$", TimestampType, 9223372036854000000L)
    testInvalidVariantGet("9223372036855", "$", TimestampType)
    testInvalidVariantGet("0", "$", TimestampNTZType)

    // Source type is double. Always use scientific notation to avoid decimal.
    testVariantGet("1E0", "$", BooleanType, true)
    testVariantGet("0E0", "$", BooleanType, false)
    testVariantGet("-0E0", "$", BooleanType, false)
    testVariantGet("127E0", "$", ByteType, 127.toByte)
    testInvalidVariantGet(
      "128E0",
      "$",
      ByteType,
      Map("value" -> "128.0", "dataType" -> "\"TINYINT\"")
    )
    testVariantGet("-9.223372036854776E18", "$", LongType, Long.MinValue)
    testInvalidVariantGet("-9.223372036854778E18", "$", LongType)
    testVariantGet("1E308", "$", FloatType, Float.PositiveInfinity)
    testVariantGet("12345E-4", "$", DecimalType(5, 2), Decimal(1.23))
    testVariantGet("9999999999E-2", "$", DecimalType(38, 30), Decimal(99999999.99))
    testInvalidVariantGet(
      "100000000E0",
      "$",
      DecimalType(38, 30),
      Map("value" -> "1.0E8", "dataType" -> "\"DECIMAL(38,30)\"")
    )
    testVariantGet("9223372036854.5E0", "$", TimestampType, 9223372036854500352L)
    testInvalidVariantGet(
      "9223372036855E0",
      "$",
      TimestampType,
      Map("value" -> "9.223372036855E12", "dataType" -> "\"TIMESTAMP\"")
    )

    // Source type is decimal.
    testVariantGet("1.0", "$", BooleanType, true)
    testVariantGet("0.0", "$", BooleanType, false)
    testVariantGet("-0.0", "$", BooleanType, false)
    testVariantGet("2147483647.999", "$", IntegerType, 2147483647)
    testInvalidVariantGet("9223372036854775808", "$", LongType)
    testVariantGet("-9223372036854775808.0", "$", LongType, -9223372036854775808L)
    testVariantGet("123.0", "$", DecimalType(6, 3), Decimal(123000, 6, 3))
    testVariantGet("1.14", "$", DecimalType(2, 1), Decimal(11, 2, 1))
    testVariantGet("1.15", "$", DecimalType(2, 1), Decimal(12, 2, 1))
    testVariantGet(
      "0.0000000009999999994",
      "$",
      DecimalType(18, 18),
      Decimal("0.000000000999999999")
    )
    testVariantGet("0.0000000009999999995", "$", DecimalType(18, 18), Decimal("0.000000001"))
    testInvalidVariantGet("9.5", "$", DecimalType(1, 0))
    testVariantGet("9999999999999999999.9999999999999999999", "$", FloatType, 1e19f)
    testVariantGet("9999999999999999999.9999999999999999999", "$", DoubleType, 1e19)
    testVariantGet(
      "9999999999999999999.9999999999999999999",
      "$",
      StringType,
      "9999999999999999999.9999999999999999999"
    )
    // Input doesn't fit into decimal, use double instead, which causes a loss of precision.
    testVariantGet("9999999999999999999.99999999999999999999", "$", StringType, "1.0E19")
    // Input fits into `decimal(38, 38)`.
    testVariantGet(
      "0.99999999999999999999999999999999999999",
      "$",
      DecimalType(38, 38),
      Decimal("0.99999999999999999999999999999999999999")
    )
    testVariantGet("1.10", "$", StringType, "1.1")
    testVariantGet("-1.00", "$", StringType, "-1")
    // Test Decimal(N, 0).
    testVariantGet("-100000000000000000000", "$", StringType, "-100000000000000000000")
    testVariantGet(
      "99999999999999999999000000000000000000",
      "$",
      StringType,
      "99999999999999999999000000000000000000"
    )

    // Source type is null.
    testVariantGet("null", "$", BooleanType, null)
    testVariantGet("null", "$", IntegerType, null)
    testVariantGet("null", "$", DoubleType, null)
    testVariantGet("null", "$", DecimalType(18, 9), null)
    testVariantGet("null", "$", TimestampType, null)
    testVariantGet("null", "$", DateType, null)
  }

  test("SPARK-49985: Disable support for interval types in the variant spec") {
    val emptyMetadata = Array[Byte](VERSION, 0, 0)

    val resolver = ResolveTimeZone
    // int to variant year-month interval
    assert(!resolver.resolveTimeZones(variantGet(2147483647.toString, "$",
      YearMonthIntervalType(0, 1))).resolved)

    // decimal to variant day-time interval
    assert(!resolver.resolveTimeZones(variantGet("9223372036854.775807", "$",
      DayTimeIntervalType(0, 3))).resolved)

    // year-month interval to variant
    assert(!resolver.resolveTimeZones(Cast(Cast(Literal(0), YearMonthIntervalType(0, 0)),
      VariantType)).resolved)

    // day-time interval to variant
    assert(!resolver.resolveTimeZones(Cast(Cast(Literal(0L), DayTimeIntervalType(0, 0)),
      VariantType)).resolved)
  }

  test("variant_get path extraction") {
    // Test case adapted from `JsonExpressionsSuite`.
    val json =
      """
        |{"store":{"fruit":[{"weight":8,"type":"apple"},{"weight":9,"type":"pear"}],
        |"basket":[[1,2,{"b":"y","a":"x"}],[3,4],[5,6]],"book":[{"author":"Nigel Rees",
        |"title":"Sayings of the Century","category":"reference","price":8.95},
        |{"author":"Herman Melville","title":"Moby Dick","category":"fiction","price":8.99,
        |"isbn":"0-553-21311-3"},{"author":"J. R. R. Tolkien","title":"The Lord of the Rings",
        |"category":"fiction","reader":[{"age":25,"name":"bob"},{"age":26,"name":"jack"}],
        |"price":22.99,"isbn":"0-395-19395-8"}],"bicycle":{"price":19.95,"color":"red"}},
        |"email":"amy@only_for_json_udf_test.net","owner":"amy","zip code":"94025",
        |"fb:testid":"1234","":"empty string","?":"Question Mark?", " ":"Whitespace", "\t": "Tab"}
        |""".stripMargin
    testVariantGet(json, "$.store.bicycle", StringType, """{"color":"red","price":19.95}""")
    checkEvaluation(
      VariantGet(
        tryVariantGet(json, "$.store.bicycle", VariantType),
        Literal("$"),
        StringType,
        failOnError = true
      ),
      """{"color":"red","price":19.95}"""
    )
    testVariantGet(json, "$.store.bicycle.color", StringType, "red")
    testVariantGet(json, "$.store.bicycle.price", DoubleType, 19.95)
    testVariantGet(json, "$[\"\"]", StringType, "empty string")
    testVariantGet(json, "$['']", StringType, "empty string")
    testVariantGet(json, "$[\"?\"]", StringType, "Question Mark?")
    testVariantGet(json, "$[\" \"]", StringType, "Whitespace")
    testVariantGet(json, "$[\"\t\"]", StringType, "Tab")
    testVariantGet(json, "$['?']", StringType, "Question Mark?")
    testVariantGet(
      json,
      "$.store.book",
      StringType,
      """[{"author":"Nigel Rees","category":"reference","price":8.95,"title":
        |"Sayings of the Century"},{"author":"Herman Melville","category":"fiction","isbn":
        |"0-553-21311-3","price":8.99,"title":"Moby Dick"},{"author":"J. R. R. Tolkien","category":
        |"fiction","isbn":"0-395-19395-8","price":22.99,"reader":[{"age":25,"name":"bob"},{"age":26,
        |"name":"jack"}],"title":"The Lord of the Rings"}]""".stripMargin.replace("\n", "")
    )
    testVariantGet(
      json,
      "$.store.book[0]",
      StringType,
      """{"author":"Nigel Rees","category":"reference","price":8.95,"title":
        |"Sayings of the Century"}""".stripMargin.replace("\n", "")
    )
    testVariantGet(json, "$.store.book[0].category", StringType, "reference")
    testVariantGet(json, "$.store.book[1].price", DoubleType, 8.99)
    testVariantGet(json, "$.store.book[2].reader[0].name", StringType, "bob")
    testVariantGet(json, "$.store.book[2].reader[1].age", IntegerType, 26)
    testVariantGet(json, "$.store.basket[0][1]", IntegerType, 2)
    testVariantGet(json, "$.store.basket[0][2]", StringType, """{"a":"x","b":"y"}""")
    testVariantGet(json, "$.zip code", IntegerType, 94025)
    testVariantGet(json, "$.fb:testid", IntegerType, 1234)
    testVariantGet(
      json,
      "$.store.fruit",
      DataType.fromDDL("array<struct<weight int, type string>>"),
      Array(Row(8, "apple"), Row(9, "pear"))
    )
    testVariantGet(
      json,
      "$.store.book[0]",
      DataType.fromDDL("struct<author string, title string, category string, price decimal(4, 2)>"),
      Row("Nigel Rees", "Sayings of the Century", "reference", Decimal(8.95))
    )
  }

  test("variant_get negative") {
    testVariantGet("""{"a": 1}""", "$[0]", IntegerType, null)
    testVariantGet("""{"a": 1}""", "$.A", IntegerType, null)
    testVariantGet("[1]", "$.a", IntegerType, null)
    testVariantGet("[1]", "$[1]", IntegerType, null)
    testVariantGet("1", "$.a", IntegerType, null)
    testVariantGet("1", "$[0]", IntegerType, null)
    testInvalidVariantGet(
      """{"a": 1}""",
      "$",
      IntegerType,
      Map("value" -> "{\"a\":1}", "dataType" -> "\"INT\"")
    )
    testInvalidVariantGet("[1]", "$", IntegerType)
  }

  test("variant_get large") {
    val numKeys = 256

    var json = (0 until numKeys).map(_.toString).mkString("[", ",", "]")
    for (i <- 0 until numKeys) {
      testVariantGet(json, "$[" + i + "]", IntegerType, i)
    }
    testVariantGet(json, "$[" + numKeys + "]", IntegerType, null)

    json = (0 until numKeys).map(i => s""""$i": $i""").mkString("{", ",", "}")
    for (i <- 0 until numKeys) {
      testVariantGet(json, "$." + i, IntegerType, i)
    }
    testVariantGet(json, "$." + numKeys, IntegerType, null)
  }

  test("SPARK-58949: object keys use unsigned UTF-8 order") {
    val bmpKey = new String(Character.toChars(65535))
    val supplementaryKey = new String(Character.toChars(0x10000))
    val quote = 34.toChar.toString
    val asciiFields = (0 until 32).map(i => quote + i + quote + ":" + i)
    val objectJson = (asciiFields ++ Seq(
      quote + supplementaryKey + quote + ":99",
      quote + bmpKey + quote + ":98")).mkString("{", ",", "}")

    val variant = VariantBuilder.parseJson(objectJson, false)
    assert(variant.getFieldAtIndex(32).key === bmpKey)
    assert(variant.getFieldAtIndex(33).key === supplementaryKey)
    assert(variant.getFieldByKey(bmpKey).getLong === 98L)
    assert(variant.getFieldByKey(supplementaryKey).getLong === 99L)
    assert(variant.getFieldByKey("missing") === null)

    val nestedJson = "{" + quote + "nested" + quote + ":" + objectJson + "}"
    val nested = VariantBuilder.parseJson(nestedJson, false)
      .getFieldByKey("nested")
    assert(nested.getFieldAtIndex(32).key === bmpKey)
    assert(nested.getFieldByKey(supplementaryKey).getLong === 99L)

    // Reorder the last two field entries to reproduce the UTF-16 order written by older Spark.
    val legacyValue = variant.getValue.clone()
    handleObject[Unit](legacyValue, 0,
      (size, idSize, offsetSize, idStart, offsetStart, _dataStart) => {
        def swap(start: Int, width: Int): Unit = {
          val left = start + (size - 2) * width
          val right = left + width
          val leftValue = readUnsigned(legacyValue, left, width)
          val rightValue = readUnsigned(legacyValue, right, width)
          writeLong(legacyValue, left, rightValue, width)
          writeLong(legacyValue, right, leftValue, width)
        }
        swap(idStart, idSize)
        swap(offsetStart, offsetSize)
      })
    val legacy = new Variant(legacyValue, variant.getMetadata)
    assert(legacy.getFieldAtIndex(32).key === supplementaryKey)
    assert(legacy.getFieldByKey("31").getLong === 31L)
    assert(legacy.getFieldByKey(bmpKey).getLong === 98L)
    assert(legacy.getFieldByKey("missing") === null)

    val expectedSchemaNames = ((0 until 32).map(_.toString).sorted ++
      Seq(supplementaryKey, bmpKey)).toArray
    Seq(variant, legacy).foreach { v =>
      val schema = SchemaOfVariant.schemaOf(v).asInstanceOf[StructType]
      assert(schema.fieldNames === expectedSchemaNames)
    }
  }

  test("variant_get timestamp") {
    DateTimeTestUtils.outstandingZoneIds.foreach { zid =>
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> zid.getId) {
        def toMicros(time: LocalDateTime, zoneId: ZoneId): Long = {
          val instant = time.atZone(zoneId).toInstant
          instant.getEpochSecond * 1000000L + instant.getNano / 1000L
        }

        val input = "\"2026-04-05 5:16:07\""
        val expected = LocalDateTime.of(2026, 4, 5, 5, 16, 7, 0)
        testVariantGet(input, "$", TimestampType, toMicros(expected, zid))
        testVariantGet(input, "$", TimestampNTZType, toMicros(expected, ZoneOffset.UTC))
      }
    }
  }

  test("variant_get overflow") {
    for (ansi <- Seq(false, true)) {
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi.toString) {
        // `variant_get` is not affected by the ANSI flag. It doesn't have the LEGACY mode.
        testInvalidVariantGet(
          """{"a": 2147483648}""",
          "$.a",
          IntegerType,
          Map("value" -> "2147483648", "dataType" -> "\"INT\"")
        )
      }
    }
  }

  test("variant_get nested") {
    testVariantGet("null", "$", DataType.fromDDL("a int"), null)
    testVariantGet("{}", "$", DataType.fromDDL("a int"), Row(null))
    testVariantGet("""{"a": 1}""", "$", DataType.fromDDL("a int"), Row(1))
    testInvalidVariantGet("1", "$", DataType.fromDDL("a int"))
    testVariantGet("""{"a": 1, "b": "2"}""", "$", DataType.fromDDL("a int, b string"), Row(1, "2"))
    testVariantGet("""{"a": 1, "b": "2"}""", "$", DataType.fromDDL("a string, b int"), Row("1", 2))
    testVariantGet("""{"b": "2", "a": 1}""", "$", DataType.fromDDL("a string, b int"), Row("1", 2))
    testVariantGet(
      """{"a": 1, "d": 2, "c": 3}""",
      "$",
      DataType.fromDDL("a int, b int, c int"),
      Row(1, null, 3)
    )
    testInvalidVariantGet(
      """{"a": 1, "b": "2"}""",
      "$",
      DataType.fromDDL("a int, b boolean"),
      Map("value" -> "\"2\"", "dataType" -> "\"BOOLEAN\""),
      Row(1, null)
    )

    testVariantGet("null", "$", DataType.fromDDL("array<int>"), null)
    testVariantGet("[]", "$", DataType.fromDDL("array<int>"), Array())
    testInvalidVariantGet("{}", "$", DataType.fromDDL("array<int>"))
    testVariantGet(
      """[1, 2, 3, null, "4", 5.0]""",
      "$",
      DataType.fromDDL("array<int>"),
      Array(1, 2, 3, null, 4, 5)
    )
    testVariantGet(
      """[1, 2, 3, null, "4", 5.0]""",
      "$",
      DataType.fromDDL("array<string>"),
      Array("1", "2", "3", null, "4", "5")
    )
    testVariantGet(
      """[[1], [2, 3], [4, 5, 6], [7, 8, 9, 10]]""",
      "$",
      DataType.fromDDL("array<array<int>>"),
      Array(Array(1), Array(2, 3), Array(4, 5, 6), Array(7, 8, 9, 10))
    )
    testInvalidVariantGet(
      """[1, 2, 3, "hello"]""",
      "$",
      DataType.fromDDL("array<int>"),
      Map("value" -> "\"hello\"", "dataType" -> "\"INT\""),
      Array(1, 2, 3, null)
    )

    testVariantGet("null", "$", DataType.fromDDL("map<string, int>"), null)
    testVariantGet("{}", "$", DataType.fromDDL("map<string, int>"), Map())
    testInvalidVariantGet("[]", "$", DataType.fromDDL("map<string, int>"))
    testVariantGet(
      """{"a": 1, "b": "2", "c": null}""",
      "$",
      DataType.fromDDL("map<string, int>"),
      Map("a" -> 1, "b" -> 2, "c" -> null)
    )
    testVariantGet(
      """{"a": {}, "b": {"c": "d"}, "e": {"f": "g"}}""",
      "$",
      DataType.fromDDL("map<string, map<string, string>>"),
      Map("a" -> Map(), "b" -> Map("c" -> "d"), "e" -> Map("f" -> "g"))
    )
    testInvalidVariantGet(
      """{"a": 1, "b": "2", "c": {}}""",
      "$",
      DataType.fromDDL("map<string, int>"),
      Map("value" -> "{}", "dataType" -> "\"INT\""),
      Map("a" -> 1, "b" -> 2, "c" -> null)
    )

    testVariantGet(
      """[{"a": 1}, {"b": 2}, null, {}]""",
      "$",
      DataType.fromDDL("array<struct<a int, b int>>"),
      Array(Row(1, null), Row(null, 2), null, Row(null, null))
    )
    testVariantGet(
      """[{"a": 1}, {"b": 2}, null, {}]""",
      "$",
      DataType.fromDDL("array<map<string, int>>"),
      Array(Map("a" -> 1), Map("b" -> 2), null, Map())
    )
  }

  test("variant_get casts values of different types to one target type") {
    // One expression casts all elements and reuses its casts, so each must match the value type.
    testVariantGet("""[1, "2", 3.5, true, null, 4E0, 5, "6"]""", "$", ArrayType(IntegerType),
      Array(1, 2, 3, 1, null, 4, 5, 6))
    testVariantGet("""[1.5, 12.25, 100.125, 7, 8.75]""", "$", ArrayType(DecimalType(10, 2)),
      Array(Decimal("1.50"), Decimal("12.25"), Decimal("100.13"), Decimal("7.00"),
        Decimal("8.75")))
    testVariantGet("""[1, "a", 2.50, true, 1E0, 3]""", "$", ArrayType(StringType),
      Array("1", "a", "2.5", "true", "1.0", "3"))
    // A failed cast does not affect the next value.
    checkEvaluation(tryVariantGet("""["x", 1, "2", "y", 3]""", "$", ArrayType(IntegerType)),
      Array(null, 1, 2, null, 3))
  }

  test("VariantCastArgs builds each scalar cast once") {
    val args = VariantCastArgs(failOnError = false, Some("UTC"), ZoneOffset.UTC,
      allowDuplicateMapKeys = false)
    val cast = args.scalarCast(LongType, IntegerType)
    assert(cast.isDefined)
    assert(args.scalarCast(LongType, IntegerType) eq cast)
    assert(args.scalarCast(LongType, BinaryType).isEmpty)

    // The cache is not serialized, and a deserialized copy builds its own casts.
    val serializer = new JavaSerializer(new SparkConf()).newInstance()
    assert(serializer.serialize(args) ==
      serializer.serialize(VariantCastArgs(failOnError = false, Some("UTC"), ZoneOffset.UTC,
        allowDuplicateMapKeys = false)))
    val copy = serializer.deserialize[VariantCastArgs](serializer.serialize(args))
    assert(copy == args)
    assert(copy.scalarCast(LongType, IntegerType).get.eval(InternalRow(1L)) == 1)
  }

  test("variant_get path") {
    def checkInvalidPath(path: String): Unit = {
      for ((expr, fn) <- Seq(
          variantGet("0", path, IntegerType) -> "`variant_get`",
          tryVariantGet("0", path, IntegerType) -> "`try_variant_get`")) {
        checkErrorInExpression[SparkRuntimeException](
          expr,
          "INVALID_VARIANT_GET_PATH",
          Map("path" -> path, "functionName" -> fn)
        )
      }
    }

    testVariantGet("""{"1": {"2": {"3": [4]}}}""", "$.1.2.3[0]", IntegerType, 4)
    testVariantGet("""{"1": {"2": {"3": [4]}}}""", "$.1.2.3['0']", IntegerType, null)
    // scalastyle:off nonascii
    testVariantGet("""{"你好": {"世界": "hello"}}""", """$['你好']["世界"]""", StringType, "hello")
    // scalastyle:on nonascii
    testVariantGet("[1, 2, 3]", "$[2147483647]", IntegerType, null)
    // scalastyle:off nonascii
    testVariantGet("{\"a\uFFFD\": 1}", invalidUtf8PathLiteral, IntegerType, 1)
    testVariantGet("{\"a\uFFFD\": [1]}", invalidUtf8PathLiteral, ArrayType(IntegerType), Array(1))
    // scalastyle:on nonascii

    testVariantGet("""{"a'b": 1}""", """$['a\'b']""", IntegerType, 1)
    testVariantGet("""{"a']b": 1}""", """$['a\']b']""", IntegerType, 1)
    testVariantGet("""{"a\nb":1,"a\\nb":2}""", """$.a\nb""", IntegerType, 2)
    testVariantGet("""{"a\"b": 2}""", """$['a"b']""", IntegerType, 2)
    testVariantGet("""{"a\\b": 4}""", """$['a\\b']""", IntegerType, 4)
    testVariantGet("""{"a\tb": 5}""", """$['a\tb']""", IntegerType, 5)
    testVariantGet("""{"a\nb": 6}""", """$['a\nb']""", IntegerType, 6)
    testVariantGet("""{"a\bb": 11}""", """$['a\bb']""", IntegerType, 11)
    testVariantGet("""{"a\fb": 12}""", """$['a\fb']""", IntegerType, 12)
    testVariantGet("""{"a\rb": 13}""", """$['a\rb']""", IntegerType, 13)
    testVariantGet("""{"a/b": 14}""", """$['a\/b']""", IntegerType, 14)
    // Split the Unicode escape so Scala does not decode it.
    testVariantGet("{\"a\\" + "u000bb\": 7}", "$['a\\" + "u000bb']", IntegerType, 7)
    testVariantGet("""{"a\"b": 8}""", """$["a\"b"]""", IntegerType, 8)
    testVariantGet("""{"a'b": 9}""", """$["a'b"]""", IntegerType, 9)
    testVariantGet("""{"a\\xb": 15}""", """$['a\xb']""", IntegerType, 15)
    testVariantGet("""{"a\\u12G4b": 17}""", "$['a\\" + "u12G4b']", IntegerType, 17)
    testVariantGet("""{"a\\\"b": 18}""", """$['a\"b']""", IntegerType, 18)
    testVariantGet("""{"a\\'b": 19}""", """$["a\'b"]""", IntegerType, 19)
    testVariantGet(
      "{\"a\\" + "uD83D\\" + "uDE00b\": 20}",
      "$['a\\" + "uD83D\\" + "uDE00b']",
      IntegerType,
      20)
    testVariantGet(
      "{\"\\\\" + "uD800\\" + "uD83D\\" + "uDE00\":21}",
      "$['\\" + "uD800\\" + "uD83D\\" + "uDE00']",
      IntegerType,
      21)
    testVariantGet(
      "{\"a\\" + "uD83D\\" + "uDE00b\": 22}",
      "$['a\\" + "ud83d\\" + "ude00b']",
      IntegerType,
      22)
    testVariantGet(
      "{\"a\\" + "uDBFF\\" + "uDFFFb\": 23}",
      "$['a\\" + "uDBFF\\" + "uDFFFb']",
      IntegerType,
      23)
    Seq("uD800", "uDC00").foreach { escape =>
      val path = "$['\\" + escape + "']"
      testVariantGet("""{"?":1}""", path, IntegerType, null)
      testVariantGet("{\"?\":1,\"\\\\" + escape + "\":2}", path, IntegerType, 2)
    }

    Seq("variant_get" -> true, "try_variant_get" -> false).foreach {
      case (name, failOnError) =>
        checkErrorInExpression[SparkRuntimeException](
          VariantGet(BoundReference(0, VariantType, nullable = true), Literal(".a"),
            IntegerType, failOnError),
          InternalRow(null),
          "INVALID_VARIANT_GET_PATH",
          Map("path" -> ".a", "functionName" -> s"`$name`"))
    }

    checkInvalidPath("")
    checkInvalidPath(".a")
    checkInvalidPath("$1")
    checkInvalidPath("$[-1]")
    checkInvalidPath("$[2147483648]")
    checkInvalidPath("$[4294967296]")
    checkInvalidPath("""$['"]""")

    checkInvalidPath("$[\"\"\"]")
    checkInvalidPath("""$['a\']""")
    checkInvalidPath("""$["a\"]""")

    checkInvalidPath("$[*")
    checkInvalidPath("$*]")
    checkInvalidPath("$[**]")
    checkInvalidPath("$[ * ]")
    checkInvalidPath("$[*]]")
    checkInvalidPath("$.a[*]b")

    // scalastyle:off nonascii
    Seq("variant_get" -> true, "try_variant_get" -> false).foreach {
      case (name, failOnError) =>
        checkErrorInExpression[SparkRuntimeException](
          VariantGet(Literal(parseJson("0")), Literal(malformedInvalidUtf8Path, StringType),
            IntegerType, failOnError),
          "INVALID_VARIANT_GET_PATH",
          Map("path" -> "$['a\uFFFD", "functionName" -> s"`$name`"))
    }
    // scalastyle:on nonascii
  }

  test("variant_get path with [*]") {
    for (legacy <- Seq(false, true)) {
      assert(VariantPathParser.parse("$.a[*][0]['b'][*]", legacy).get.toSeq == Seq(
        ObjectExtraction("a"), ArrayWildcardExtraction, ArrayExtraction(0), ObjectExtraction("b"),
        ArrayWildcardExtraction))
      // `.*` and `['*']` are object keys.
      assert(VariantPathParser.parse("$.*['*']", legacy).get.toSeq ==
        Seq(ObjectExtraction("*"), ObjectExtraction("*")))
    }

    val json = """{"a":[{"b":1},{"c":2},5,{"b":null},{"b":[3,4]}],"s":5,"e":[]}"""
    // A value with no match is skipped, and a variant null is a match.
    testVariantGet(json, "$.a[*]", StringType, """[{"b":1},{"c":2},5,{"b":null},{"b":[3,4]}]""")
    testVariantGet(json, "$.a[*].b", StringType, "[1,null,[3,4]]")
    // One match or none.
    testVariantGet(json, "$.a[*].c", StringType, "[2]")
    testVariantGet(json, "$.a[*].x", StringType, "[]")
    testVariantGet(json, "$.e[*]", StringType, "[]")
    testVariantGet(json, "$.e[*].b", StringType, "[]")
    // No array at the first `[*]`.
    testVariantGet(json, "$[*]", StringType, null)
    testVariantGet(json, "$.s[*]", StringType, null)
    testVariantGet(json, "$.x[*]", StringType, null)
    testVariantGet(json, "$.x[*].b", StringType, null)
    testVariantGet(json, "$.a[9][*]", StringType, null)
    testVariantGet(json, "$.a[0][*]", StringType, null)
    testVariantGet("null", "$[*]", StringType, null)
    // Several `[*]`.
    testVariantGet(json, "$.a[*].b[*]", StringType, "[3,4]")
    testVariantGet("""{"a":[{"b":[1,2]},{"b":[3]},{"c":4},{"b":[]}]}""", "$.a[*].b[*]", StringType,
      "[1,2,3]")
    testVariantGet("[[1,2],[3],4,[[5]]]", "$[*][*]", StringType, "[1,2,3,[5]]")
    testVariantGet("[[1,2],[3],4,[[5]]]", "$[*][*][*]", StringType, "[5]")
    testVariantGet("[[1,2],[3],4,[]]", "$[*][0]", StringType, "[1,3]")
    testVariantGet("[[1,2],[3],4,[]]", "$[*][1]", StringType, "[2]")
    testVariantGet("""[[{"a":1}],[{"b":2}],[{"a":1}]]""", "$[*][0].a", StringType, "[1,1]")
    testVariantGet("""[{"a":[1,2]},{"a":[3]}]""", "$[1].a[*]", StringType, "[3]")
    testVariantGet("""[{"a.b":1},{"*":2}]""", "$[*]['a.b']", StringType, "[1]")
    testVariantGet("""[{"a.b":1},{"*":2}]""", """$[*]["*"]""", StringType, "[2]")
    testVariantGet("""{"*":[1,2]}""", "$.*[*]", StringType, "[1,2]")
    testVariantGet("""[{"a":{"x":1,"y":2}},{"b":{"z":3}},{"a":{"y":4}}]""", "$[*].a", StringType,
      """[{"x":1,"y":2},{"y":4}]""")

    // Casts.
    testVariantGet("[1,2,null]", "$[*]", ArrayType(IntegerType), Array(1, 2, null))
    testVariantGet(json, "$.a[*].c", ArrayType(StringType), Array("2"))
    testVariantGet(json, "$.e[*]", ArrayType(IntegerType), Array())
    testVariantGet(json, "$.s[*]", ArrayType(IntegerType), null)
    checkEvaluation(
      variantGet("""[1,"bad",null]""", "$[*]", VariantType), parseJson("""[1,"bad",null]"""))
    testInvalidVariantGet("""[1,"bad",null]""", "$[*]", ArrayType(IntegerType),
      Map("value" -> "\"bad\"", "dataType" -> "\"INT\""), Array(1, null, null))
    testInvalidVariantGet("""[1,"bad",null]""", "$[*]", IntegerType)
    testInvalidVariantGet("[1]", "$[*]", IntegerType)

    // The matches of several `[*]` can need more space than the input.
    val nested =
      Seq.fill(60000)(Seq.fill(80)("1").mkString("[", ",", "]")).mkString("[", ",", "]")
    Seq(
      variantGet(nested, "$[*][*]", VariantType) -> "variant_get",
      tryVariantGet(nested, "$[*][*]", VariantType) -> "try_variant_get"
    ).foreach { case (expr, name) =>
      checkErrorInExpression[SparkRuntimeException](
        expr,
        "VARIANT_SIZE_LIMIT",
        Map("sizeLimit" -> "16.0 MiB", "functionName" -> s"`$name`"))
    }

    // A constant path that fails to evaluate.
    val failingPath = Cast(Cast(Literal("a"), IntegerType, None, EvalMode.ANSI), StringType)
    assert(!VariantGet(Literal(parseJson("1")), failingPath, StringType, failOnError = true)
      .hasWildcardPath)

    // Non-literal path.
    val path = BoundReference(0, StringType, nullable = true)
    for (failOnError <- Seq(true, false)) {
      checkEvaluation(
        VariantGet(Literal(parseJson(json)), path, StringType, failOnError),
        "[1,null,[3,4]]",
        InternalRow(UTF8String.fromString("$.a[*].b")))
    }
  }

  gridTest("variant_insert, variant_set and variant_array_append reject a path with [*]")(
      Seq(false, true)) { legacy =>
    withSQLConf(SQLConf.LEGACY_VARIANT_PATH_BACKSLASH_AS_LITERAL.key -> legacy.toString) {
      val v = Literal(parseJson("""{"a":[{"b":[1]}],"[*]":2}"""))
      val value = Literal(1)
      val pathStr = "$.a[*].b"
      val row = InternalRow(UTF8String.fromString(pathStr))
      for (path <- Seq(Literal(pathStr), BoundReference(0, StringType, nullable = true))) {
        Seq(
          VariantInsert(v, path, value, failOnError = true) -> "variant_insert",
          VariantInsert(v, path, value, failOnError = false) -> "try_variant_insert",
          VariantSet(v, path, value, Literal(true), failOnError = true) -> "variant_set",
          VariantSet(v, path, value, Literal(true), failOnError = false) -> "try_variant_set",
          VariantArrayAppend(v, path, value, failOnError = true) -> "variant_array_append",
          VariantArrayAppend(v, path, value, failOnError = false) -> "try_variant_array_append"
        ).foreach { case (expr, name) =>
          checkErrorInExpression[SparkRuntimeException](
            ResolveTimeZone.resolveTimeZones(expr),
            row,
            "INVALID_VARIANT_PATH",
            Map("path" -> pathStr, "functionName" -> s"`$name`"))
        }
      }
      // A quoted key named `[*]` is an object key.
      checkEvaluation(
        ResolveTimeZone.resolveTimeZones(
          Cast(VariantDelete(Seq(v, Literal("$['[*]']"))), StringType)),
        """{"a":[{"b":[1]}]}""")
    }
  }

  test("legacy Variant paths treat backslashes literally") {
    val input = """{"a\nb":1,"a\\nb":2}"""
    val path = "$['a\\nb']"

    withSQLConf(SQLConf.LEGACY_VARIANT_PATH_BACKSLASH_AS_LITERAL.key -> "false") {
      testVariantGet(input, path, IntegerType, 1)
    }

    withSQLConf(SQLConf.LEGACY_VARIANT_PATH_BACKSLASH_AS_LITERAL.key -> "true") {
      testVariantGet(input, path, IntegerType, 2)

      val escapedQuote = """$['a\'b']"""
      checkErrorInExpression[SparkRuntimeException](
        variantGet("""{"a'b":1}""", escapedQuote, IntegerType),
        "INVALID_VARIANT_GET_PATH",
        Map("path" -> escapedQuote, "functionName" -> "`variant_get`"))
    }
  }

  gridTest("Variant path functions use the captured parser mode")(Seq(false, true)) { legacy =>
    val conf = SQLConf.LEGACY_VARIANT_PATH_BACKSLASH_AS_LITERAL.key
    val input = Literal(parseJson("""{"a\nb":[1],"a\\nb":[2]}"""))
    val path = "$['a\\nb']"
    withSQLConf(conf -> legacy.toString) {
      Seq(Literal(path), BoundReference(0, StringType, nullable = false)).foreach { pathExpr =>
        val get = VariantGet(input, pathExpr, ArrayType(IntegerType), failOnError = true)
        val cases = Seq(
          VariantDelete(Seq(input, pathExpr)) ->
            (if (legacy) """{"a\nb":[1]}""" else """{"a\\nb":[2]}"""),
          VariantPick(Seq(input, pathExpr)) ->
            (if (legacy) """{"a\\nb":[2]}""" else """{"a\nb":[1]}"""),
          VariantInsert(input, Concat(Seq(pathExpr, Literal("[0]"))), Literal(3)) ->
            (if (legacy) """{"a\nb":[1],"a\\nb":[3,2]}""" else """{"a\nb":[3,1],"a\\nb":[2]}"""),
          VariantSet(input, pathExpr, Literal(3), Literal(true)) ->
            (if (legacy) """{"a\nb":[1],"a\\nb":3}""" else """{"a\nb":3,"a\\nb":[2]}"""),
          VariantArrayAppend(input, pathExpr, Literal(3)) ->
            (if (legacy) """{"a\nb":[1],"a\\nb":[2,3]}""" else """{"a\nb":[1,3],"a\\nb":[2]}"""))
        withSQLConf(conf -> (!legacy).toString) {
          val row = InternalRow(UTF8String.fromString(path))
          checkEvaluation(get, Array(if (legacy) 2 else 1), row)
          cases.foreach { case (expr, expected) =>
            checkEvaluation(
              ResolveTimeZone.resolveTimeZones(Cast(expr, StringType)), expected, row)
          }
        }
      }
    }
  }

  gridTest("Variant diagnostics use the captured parser mode")(Seq(false, true)) { legacy =>
    val conf = SQLConf.LEGACY_VARIANT_PATH_BACKSLASH_AS_LITERAL.key
    val path = """$['a.\nb'].c"""
    val input = Literal(parseJson("""{"a.\nb":5,"a.\\nb":6}"""))
    val expressions = withSQLConf(conf -> legacy.toString) {
      Seq(
        VariantInsert(input, Literal(path), Literal(2)),
        VariantSet(input, Literal(path), Literal(2), Literal(true)),
        VariantArrayAppend(input, Literal(path), Literal(2)))
    }
    withSQLConf(conf -> (!legacy).toString) {
      expressions.foreach { expression =>
        checkErrorInExpression[SparkRuntimeException](
          expression,
          "VARIANT_PATH_TYPE_MISMATCH",
          Map("path" -> path, "failedAt" -> """$['a.\nb']""",
            "functionName" -> s"`${expression.prettyName}`"))
      }
    }
  }

  test("SPARK-58672: validate char/varchar target types in variant_get") {
    def check(dataType: DataType, expected: Boolean): Unit = {
      assert(
        variantGet("""{"a": 1}""", "$", dataType)
          .checkInputDataTypes().isSuccess == expected)
    }

    def targetTypes(stringType: StringType): Seq[DataType] = Seq(
      stringType,
      ArrayType(stringType),
      MapType(stringType, IntegerType),
      MapType(StringType, stringType),
      StructType(Seq(StructField("v", stringType))))

    targetTypes(StringType).foreach { dataType =>
      check(dataType, expected = true)
    }

    Seq(CharType(10), VarcharType(10)).foreach { stringType =>
      targetTypes(stringType).foreach { dataType =>
        check(dataType, expected = false)
      }
    }
  }

  test("cast from variant") {
    // We do not test too many type combinations, as the cast implementation is mostly the same as
    // variant_get.

    def checkCast(input: Any, dataType: DataType, output: Any): Unit = {
      for (mode <- Seq(EvalMode.LEGACY, EvalMode.ANSI, EvalMode.TRY)) {
        checkEvaluation(Cast(Literal(input), dataType, evalMode = mode), output)
      }
    }

    def checkInvalidCast(input: Any, dataType: DataType, tryOutput: Any): Unit = {
      // Casting from variant is not affected by the ANSI flag.
      for (mode <- Seq(EvalMode.LEGACY, EvalMode.ANSI)) {
        checkExceptionInExpression[SparkRuntimeException](
          Cast(Literal(input), dataType, evalMode = mode),
          "INVALID_VARIANT_CAST"
        )
      }
      checkEvaluation(Cast(Literal(input), dataType, evalMode = EvalMode.TRY), tryOutput)
    }

    checkCast(parseJson("1"), StringType, "1")
    // Other to-string casts never produce NULL when the input is not NULL, but variant-to-string
    // cast can produce NULL when the input is a variant null (not NULL).
    checkCast(parseJson("null"), StringType, null)
    checkCast(parseJson("\"1\""), IntegerType, 1)

    checkInvalidCast(parseJson("2147483648"), IntegerType, null)
    checkInvalidCast(parseJson("[2147483648, 1]"), ArrayType(IntegerType), Array(null, 1))

    checkCast(Array(null, parseJson("true")), ArrayType(BooleanType), Array(null, true))
    checkCast(
      Array(null, parseJson("false"), parseJson("null")),
      ArrayType(StringType),
      Array(null, "false", null)
    )
    checkCast(Array(parseJson("[1]")), ArrayType(ArrayType(IntegerType)), Array(Array(1)))
    checkInvalidCast(
      Array(parseJson("\"hello\""), null, parseJson("\"1\"")),
      ArrayType(IntegerType),
      Array(null, null, 1)
    )
  }

  test("SPARK-62948: casts from variant to a map with collated keys apply the dedup policy") {
    val lcaseMap = MapType(StringType("UTF8_LCASE"), IntegerType)
    // The fields of a variant object are sorted by name, so 'A' comes before 'a', which UTF8_LCASE
    // compares equal to it.
    val v = Literal(parseJson("""{"a": 1, "A": 2}"""))
    // Built for each config, as an expression reads the configs once.
    def strict(input: Expression, dataType: DataType): Seq[Expression] = Seq(
      Cast(input, dataType, evalMode = EvalMode.ANSI),
      Cast(input, dataType, evalMode = EvalMode.LEGACY),
      VariantGet(input, Literal("$"), dataType, failOnError = true))
    def nonStrict(input: Expression, dataType: DataType): Seq[Expression] = Seq(
      Cast(input, dataType, evalMode = EvalMode.TRY),
      VariantGet(input, Literal("$"), dataType, failOnError = false))
    def all(input: Expression, dataType: DataType): Seq[Expression] =
      strict(input, dataType) ++ nonStrict(input, dataType)

    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
      strict(v, lcaseMap).foreach { expr =>
        checkErrorInExpression[SparkRuntimeException](
          expr,
          "DUPLICATED_MAP_KEY",
          Map("key" -> "a", "mapKeyDedupPolicy" -> "\"spark.sql.mapKeyDedupPolicy\""))
      }
      nonStrict(v, lcaseMap).foreach(checkEvaluation(_, null))
      // A map nested in an array becomes NULL in its own element.
      val array = Literal(parseJson("""[{"a": 1, "A": 2}, {"b": 3}]"""))
      nonStrict(array, ArrayType(lcaseMap)).foreach(
        checkEvaluation(_, Array(null, Map("b" -> 3))))
      // Field names that stay distinct under the collation keep every entry, and so do keys whose
      // collation has binary equality.
      all(Literal(parseJson("""{"a": 1, "b": 2}""")), lcaseMap).foreach(
        checkEvaluation(_, Map("a" -> 1, "b" -> 2)))
      all(v, MapType(StringType, IntegerType)).foreach(checkEvaluation(_, Map("A" -> 2, "a" -> 1)))
    }
    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "LAST_WIN") {
      // The first key is kept, with the last value.
      all(v, lcaseMap).foreach(checkEvaluation(_, Map("A" -> 1)))
    }
    withSQLConf(
      SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION",
      SQLConf.LEGACY_CAST_MAP_ALLOW_DUPLICATE_KEYS.key -> "true") {
      all(v, lcaseMap).foreach(checkEvaluation(_, Map("A" -> 2, "a" -> 1)))
    }
  }

  test("SPARK-62175: cast from variant preserves OBJECT targets") {
    val nestedObject = SqlObjectType(Array(StructField("y", IntegerType)))
    val objectType = SqlObjectType(
      Array(
        StructField("b", StringType),
        StructField("a", IntegerType),
        StructField("nested", nestedObject),
        StructField("missing", IntegerType)))
    val emptyObject = SqlObjectType(Array.empty)
    val input = parseJson("""{"a":1,"b":"x","nested":{"y":2},"extra":true}""")

    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      for (mode <- Seq(EvalMode.LEGACY, EvalMode.ANSI, EvalMode.TRY)) {
        val cast = Cast(Literal(input), objectType, evalMode = mode)
        assert(cast.checkInputDataTypes().isSuccess)
        assert(cast.dataType === objectType)
        checkEvaluation(cast, Row("x", 1, Row(2), null))
        checkEvaluation(Cast(Literal(parseJson("{}")), emptyObject, evalMode = mode), Row.empty)
        checkEvaluation(Cast(Literal(parseJson("null")), objectType, evalMode = mode), null)
      }
      testVariantGet(
        """{"a":1,"b":"x","nested":{"y":2},"extra":true}""",
        "$",
        objectType,
        Row("x", 1, Row(2), null))
      testInvalidVariantGet(
        """{"a":"bad","b":"x"}""",
        "$",
        objectType,
        Map("value" -> "\"bad\"", "dataType" -> "\"INT\""),
        Row("x", null, null, null))

      val wrappedType = StructType(
        Array(
          StructField("array", ArrayType(objectType)),
          StructField("map", MapType(StringType, objectType)),
          StructField("struct", StructType(Array(StructField("o", objectType))))))
      checkEvaluation(
        Cast(
          Literal(
            parseJson("""{"array":[{"a":3,"b":"z"}],"map":{"k":{"a":4,"b":"w"}},""" +
              """"struct":{"o":{"a":5,"b":"v"}}}""")),
          wrappedType),
        Row(
          Seq(Row("z", 3, null, null)),
          Map("k" -> Row("w", 4, null, null)),
          Row(Row("v", 5, null, null))))

      val incompatible = Literal(parseJson("""{"a":"bad"}"""))
      Seq(EvalMode.LEGACY, EvalMode.ANSI).foreach { mode =>
        checkExceptionInExpression[SparkRuntimeException](
          Cast(incompatible, objectType, evalMode = mode),
          "INVALID_VARIANT_CAST")
      }
      checkEvaluation(
        Cast(incompatible, objectType, evalMode = EvalMode.TRY),
        Row(null, null, null, null))
      checkEvaluation(Cast(Literal(parseJson("[]")), objectType, evalMode = EvalMode.TRY), null)
    }
  }

  test("nested variant to string uses the session time zone") {
    // A variant TIMESTAMP at the epoch.
    val v = Literal(new VariantVal(
      primitiveHeader(TIMESTAMP) +: Array.fill[Byte](8)(0), Array[Byte](VERSION, 0, 0)))
    Seq(
      "UTC" -> "\"1970-01-01 00:00:00+00:00\"",
      "America/Los_Angeles" -> "\"1969-12-31 16:00:00-08:00\"").foreach { case (tz, ts) =>
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> tz) {
        checkEvaluation(Cast(CreateNamedStruct(Seq(Literal("a"), v)), StringType), s"{$ts}")
        checkEvaluation(Cast(CreateArray(Seq(v)), StringType), s"[$ts]")
        checkEvaluation(Cast(CreateMap(Seq(Literal("k"), v)), StringType), s"{k -> $ts}")
        checkEvaluation(ToPrettyString(v), ts)
      }
    }
  }

  test("atomic types that are not produced by parse_json") {
    // Dictionary size is `0` for value 0. An empty dictionary contains one offset `0` for the
    // one-past-the-end position (i.e. the sum of all string lengths).
    val emptyMetadata = Array[Byte](VERSION, 0, 0)

    def checkToJson(value: Array[Byte], expected: String): Unit = {
      val input = Literal(new VariantVal(value, emptyMetadata))
      checkEvaluation(StructsToJson(Map.empty, input), expected)
    }

    def checkToJsonFail(value: Array[Byte], id: Int): Unit = {
      val input = Literal(new VariantVal(value, emptyMetadata))
      checkErrorInExpression[SparkRuntimeException](
        ResolveTimeZone.resolveTimeZones(StructsToJson(Map.empty, input)),
        "UNKNOWN_PRIMITIVE_TYPE_IN_VARIANT", Map("id" -> id.toString)
      )
    }

    def checkCast(value: Array[Byte], dataType: DataType, expected: Any): Unit = {
      val input = Literal(new VariantVal(value, emptyMetadata))
      checkEvaluation(Cast(input, dataType, evalMode = EvalMode.ANSI), expected)
    }

    checkToJson(Array(primitiveHeader(DATE), 0, 0, 0, 0), "\"1970-01-01\"")
    checkToJson(Array(primitiveHeader(DATE), -1, -1, -1, 127), "\"+5881580-07-11\"")
    checkToJson(Array(primitiveHeader(DATE), 0, 0, 0, -128), "\"-5877641-06-23\"")
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      checkCast(Array(primitiveHeader(DATE), 0, 0, 0, 0), TimestampType, 0L)
      checkCast(Array(primitiveHeader(DATE), 1, 0, 0, 0), TimestampType, MICROS_PER_DAY)
    }
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
      checkCast(Array(primitiveHeader(DATE), 0, 0, 0, 0), TimestampType, 8 * MICROS_PER_HOUR)
      checkCast(Array(primitiveHeader(DATE), 1, 0, 0, 0), TimestampType,
        MICROS_PER_DAY + 8 * MICROS_PER_HOUR)
    }

    checkToJsonFail(Array(primitiveHeader(25)), 25)

    def littleEndianLong(value: Long): Array[Byte] =
      BigInt(value).toByteArray.reverse.padTo(8, 0.toByte)

    val time1 = littleEndianLong(0)
    // In America/Los_Angeles timezone, timestamp value `skippedTime` is 2011-03-13 03:00:00.
    // The next second of 2011-03-13 01:59:59 jumps to 2011-03-13 03:00:00.
    val skippedTime = 1300010400000000L
    val time2 = littleEndianLong(skippedTime)
    val time3 = littleEndianLong(skippedTime - 1)
    val time4 = littleEndianLong(Long.MinValue)
    val time5 = littleEndianLong(Long.MaxValue)
    val time6 = littleEndianLong(-62198755200000000L)
    val timestampHeader = Array(primitiveHeader(TIMESTAMP))
    val timestampNtzHeader = Array(primitiveHeader(TIMESTAMP_NTZ))

    for (timeZone <- Seq("UTC", "America/Los_Angeles")) {
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> timeZone) {
        checkToJson(timestampNtzHeader ++ time1, "\"1970-01-01 00:00:00\"")
        checkToJson(timestampNtzHeader ++ time2, "\"2011-03-13 10:00:00\"")
        checkToJson(timestampNtzHeader ++ time3, "\"2011-03-13 09:59:59.999999\"")
        checkToJson(timestampNtzHeader ++ time4, "\"-290308-12-21 19:59:05.224192\"")
        checkToJson(timestampNtzHeader ++ time5, "\"+294247-01-10 04:00:54.775807\"")
        checkToJson(timestampNtzHeader ++ time6, "\"-0001-01-01 00:00:00\"")

        checkCast(timestampNtzHeader ++ time1, DateType, 0)
        checkCast(timestampNtzHeader ++ time2, DateType, 15046)
        checkCast(timestampNtzHeader ++ time3, DateType, 15046)
        checkCast(timestampNtzHeader ++ time4, DateType, -106751992)
        checkCast(timestampNtzHeader ++ time5, DateType, 106751991)
        checkCast(timestampNtzHeader ++ time6, DateType, -719893)
      }
    }

    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      checkToJson(timestampHeader ++ time1, "\"1970-01-01 00:00:00+00:00\"")
      checkToJson(timestampHeader ++ time2, "\"2011-03-13 10:00:00+00:00\"")
      checkToJson(timestampHeader ++ time3, "\"2011-03-13 09:59:59.999999+00:00\"")
      checkToJson(timestampHeader ++ time4, "\"-290308-12-21 19:59:05.224192+00:00\"")
      checkToJson(timestampHeader ++ time5, "\"+294247-01-10 04:00:54.775807+00:00\"")
      checkToJson(timestampHeader ++ time6, "\"-0001-01-01 00:00:00+00:00\"")

      checkCast(timestampHeader ++ time1, DateType, 0)
      checkCast(timestampHeader ++ time2, DateType, 15046)
      checkCast(timestampHeader ++ time3, DateType, 15046)
      checkCast(timestampHeader ++ time4, DateType, -106751992)
      checkCast(timestampHeader ++ time5, DateType, 106751991)
      checkCast(timestampHeader ++ time6, DateType, -719893)
    }

    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
      checkToJson(timestampHeader ++ time1, "\"1969-12-31 16:00:00-08:00\"")
      checkToJson(timestampHeader ++ time2, "\"2011-03-13 03:00:00-07:00\"")
      checkToJson(timestampHeader ++ time3, "\"2011-03-13 01:59:59.999999-08:00\"")
      checkToJson(timestampHeader ++ time4, "\"-290308-12-21 12:06:07.224192-07:52\"")
      checkToJson(timestampHeader ++ time5, "\"+294247-01-09 20:00:54.775807-08:00\"")
      checkToJson(timestampHeader ++ time6, "\"-0002-12-31 16:07:02-07:52\"")

      checkCast(timestampHeader ++ time1, DateType, -1)
      checkCast(timestampHeader ++ time2, DateType, 15046)
      checkCast(timestampHeader ++ time3, DateType, 15046)
      checkCast(timestampHeader ++ time4, DateType, -106751992)
      checkCast(timestampHeader ++ time5, DateType, 106751990)
      checkCast(timestampHeader ++ time6, DateType, -719894)
    }

    checkToJson(Array(primitiveHeader(FLOAT)) ++
      BigInt(java.lang.Float.floatToIntBits(1.23F)).toByteArray.reverse, "1.23")
    checkToJson(Array(primitiveHeader(FLOAT)) ++
      BigInt(java.lang.Float.floatToIntBits(-0.0F)).toByteArray.reverse, "-0.0")
    // Note: 1.23F.toDouble != 1.23.
    checkCast(Array(primitiveHeader(FLOAT)) ++
      BigInt(java.lang.Float.floatToIntBits(1.23F)).toByteArray.reverse, DoubleType, 1.23F.toDouble)

    checkToJson(Array(primitiveHeader(BINARY), 0, 0, 0, 0), "\"\"")
    checkToJson(Array(primitiveHeader(BINARY), 1, 0, 0, 0, 1), "\"AQ==\"")
    checkToJson(Array(primitiveHeader(BINARY), 2, 0, 0, 0, 1, 2), "\"AQI=\"")
    checkToJson(Array(primitiveHeader(BINARY), 3, 0, 0, 0, 1, 2, 3), "\"AQID\"")
    checkCast(Array(primitiveHeader(BINARY), 3, 0, 0, 0, 1, 2, 3), StringType,
      "\u0001\u0002\u0003")
    checkCast(Array(primitiveHeader(BINARY), 5, 0, 0, 0, 72, 101, 108, 108, 111), StringType,
      "Hello")

    // UUID
    checkToJson(Array(primitiveHeader(UUID),
      0, 17, 34, 51, 68, 85, 102, 119, -120, -103, -86, -69, -52, -35, -18, -1),
      "\"00112233-4455-6677-8899-aabbccddeeff\"")
    // A native UUID can be read as a string even when the UUID preview is disabled.
    val uuid = java.util.UUID.fromString("01020304-0506-0708-090a-0b0c0d0e0f10")
    val builder = new VariantBuilder(false)
    builder.appendUuid(uuid)
    val bytes = builder.result().getValue
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
      checkCast(bytes, StringType, "01020304-0506-0708-090a-0b0c0d0e0f10")
    }
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      checkCast(bytes, UuidType, UuidUtils.toBytes(uuid))
      checkEvaluation(Cast(Literal(uuid), VariantType), new VariantVal(bytes, emptyMetadata))
    }
  }

  test("SPARK-48150: ParseJson expression nullability") {
    assert(!ParseJson(Literal("["), failOnError = true).replacement.nullable)
    assert(ParseJson(Literal("["), failOnError = false).replacement.nullable)
    checkEvaluation(
      ParseJson(Literal("["), failOnError = false).replacement,
      null
    )
  }

  test("cast to variant/to_variant_object") {
    def check[T : TypeTag](input: T, expectedJson: String,
                           toVariantObject: Boolean = false): Unit = {
      val expr =
        if (toVariantObject) ToVariantObject(Literal.create(input))
        else Cast(Literal.create(input), VariantType, evalMode = EvalMode.ANSI)
      checkEvaluation(StructsToJson(Map.empty, expr), expectedJson)
    }

    def checkFailure[T: TypeTag](input: T, toVariantObject: Boolean = false): Unit = {
      val expr =
        if (toVariantObject) ToVariantObject(Literal.create(input))
        else Cast(Literal.create(input), VariantType, evalMode = EvalMode.ANSI)
      val resolvedExpr = ResolveTimeZone.resolveTimeZones(expr)
      assert(!resolvedExpr.resolved)
    }

    // cast to variant - success cases
    check(null.asInstanceOf[String], null)
    // The following tests cover all allowed scalar types.
    for (input <- Seq[Any](false, true, 0.toByte, 1.toShort, 2, 3L, 4.0F, 5.0D)) {
      check(input, input.toString)
    }
    for (precision <- Seq(9, 18, 38)) {
      val input = BigDecimal("9".repeat(precision))
      check(Literal.create(input, DecimalType(precision, 0)), input.toString)
    }
    check("", "\"\"")
    check("x".repeat(128), "\"" + "x".repeat(128) + "\"")
    check(Array[Byte](1, 2, 3), "\"AQID\"")
    check(Literal(0, DateType), "\"1970-01-01\"")

    val floatArray = Array.tabulate(25) { i => i.toFloat }
    check(floatArray, floatArray.mkString("[", ",", "]"))

    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      check(Literal(0L, TimestampType), "\"1970-01-01 00:00:00+00:00\"")
      check(Literal(0L, TimestampNTZType), "\"1970-01-01 00:00:00\"")
    }
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
      check(Literal(0L, TimestampType), "\"1969-12-31 16:00:00-08:00\"")
      check(Literal(0L, TimestampNTZType), "\"1970-01-01 00:00:00\"")
    }

    check(Array(null, "a", "b", "c"), """[null,"a","b","c"]""")
    check(Array(parseJson("""{"a": 1,"b": [1, 2, 3]}"""),
      parseJson("""{"c": true,"d": {"e": "str"}}""")),
      """[{"a":1,"b":[1,2,3]},{"c":true,"d":{"e":"str"}}]""")

    // cast to variant - failure cases - struct and map types
    val mp = Map("z" -> 1, "y" -> 2, "x" -> 3)
    val arrayMp = Array(Map("z" -> 1, "y" -> 2, "x" -> 3))
    val arrayArrayMp = Array(Array(Map("z" -> 1, "y" -> 2, "x" -> 3)))
    checkFailure(mp)
    checkFailure(arrayMp)
    checkFailure(arrayArrayMp)
    val struct = Literal.create(create_row(1),
      StructType(Array(StructField("a", IntegerType))))
    checkFailure(struct)
    val arrayStruct = Literal.create(
      Array(create_row(1)),
      ArrayType(StructType(Array(StructField("a", IntegerType)))))
    checkFailure(arrayStruct)

    // to_variant_object - success cases - nested types
    check(Array(1, 2, 3), "[1,2,3]", toVariantObject = true)
    check(mp, """{"x":3,"y":2,"z":1}""", toVariantObject = true)
    check(arrayMp, """[{"x":3,"y":2,"z":1}]""", toVariantObject = true)
    check(arrayArrayMp, """[[{"x":3,"y":2,"z":1}]]""", toVariantObject = true)
    check(struct, """{"a":1}""", toVariantObject = true)
    check(arrayStruct, """[{"a":1}]""", toVariantObject = true)
    val complexStruct = Literal.create(
      Row(
        Seq("123", "true", "f"),
        Map("a" -> "123", "b" -> "true", "c" -> "f"),
        Map("a" -> Row(132)),
        Row(0)),
      StructType.fromDDL("c ARRAY<STRING>,b MAP<STRING, STRING>,d MAP<STRING, STRUCT<i: INT>>," +
        "a STRUCT<i: INT>"))
    check(complexStruct,
      """{"a":{"i":0},"b":{"a":"123","b":"true","c":"f"},"c":["123","true","f"],""" +
      """"d":{"a":{"i":132}}}""",
      toVariantObject = true)

    val nestedObject = SqlObjectType(Array(StructField("x", IntegerType)))
    val objectType = SqlObjectType(
      Array(
        StructField("a", IntegerType),
        StructField("nested", nestedObject),
        StructField("array", ArrayType(nestedObject)),
        StructField("map", MapType(StringType, nestedObject)),
        StructField("struct", StructType(Array(StructField("o", nestedObject)))),
        StructField("n", StringType)))
    val objectValue = Row(1, Row(2), Seq(Row(3), null), Map("k" -> Row(4)), Row(Row(5)), null)
    val objectExpression = ToVariantObject(Literal.create(objectValue, objectType))
    assert(objectExpression.checkInputDataTypes().isSuccess)
    checkEvaluation(
      StructsToJson(Map.empty, objectExpression),
      """{"a":1,"array":[{"x":3},null],"map":{"k":{"x":4}},"n":null,""" +
        """"nested":{"x":2},"struct":{"o":{"x":5}}}""")
    checkEvaluation(
      StructsToJson(
        Map.empty,
        ToVariantObject(Literal.create(Row.empty, SqlObjectType(Array.empty)))),
      "{}")
    checkEvaluation(ToVariantObject(Literal.create(null, objectType)), null)

    // to_variant_object - failure cases - non-nested types or map with non-string key
    checkFailure(1, toVariantObject = true)
    checkFailure(true, toVariantObject = true)
    checkFailure(Literal.create(Literal.create(Period.ofMonths(0))), toVariantObject = true)
    checkFailure(Map(1 -> 1), toVariantObject = true)
  }

  test("SPARK-58672: validate char/varchar input types in to_variant_object") {
    def check(dataType: DataType, expected: Boolean): Unit = {
      assert(
        ToVariantObject(Literal.create(null, dataType))
          .checkInputDataTypes().isSuccess == expected)
    }

    def nestedTypes(stringType: StringType): Seq[DataType] = Seq(
      ArrayType(stringType),
      MapType(stringType, IntegerType),
      MapType(StringType, stringType),
      StructType(Seq(StructField("v", stringType))))

    nestedTypes(StringType).foreach { dataType =>
      check(dataType, expected = true)
    }

    Seq(CharType(10), VarcharType(10)).foreach { stringType =>
      nestedTypes(stringType).foreach { dataType =>
        check(dataType, expected = false)
      }
    }
  }

  test("variant_from_arrays and variant_from_entries") {
    def keysValues(keys: Any, values: Any, valueType: DataType): VariantFromArrays =
      VariantFromArrays(
        Literal.create(keys, ArrayType(StringType)),
        Literal.create(values, ArrayType(valueType)))

    def entriesOf(entries: Any, valueType: DataType,
        containsNull: Boolean = false): VariantFromEntries =
      VariantFromEntries(Literal.create(entries, ArrayType(
        StructType(Seq(StructField("k", StringType), StructField("v", valueType))), containsNull)))

    // Basic object construction; keys are sorted in the resulting variant object.
    checkEvaluation(StructsToJson(Map.empty,
      keysValues(Array("z", "a"), Array(1, 2), IntegerType)), """{"a":2,"z":1}""")
    checkEvaluation(StructsToJson(Map.empty,
      entriesOf(Array(Row("a", 1), Row("b", 2)), IntegerType)), """{"a":1,"b":2}""")

    // Empty input produces an empty object.
    checkEvaluation(StructsToJson(Map.empty,
      keysValues(Array.empty[String], Array.empty[Int], IntegerType)), "{}")

    // Null values are kept as variant null; nested values are converted recursively.
    checkEvaluation(StructsToJson(Map.empty,
      entriesOf(Array(Row("a", 1), Row("b", null)), IntegerType)), """{"a":1,"b":null}""")
    checkEvaluation(StructsToJson(Map.empty,
      keysValues(Array("a"), Array(Array(1, 2, 3)), ArrayType(IntegerType))), """{"a":[1,2,3]}""")
    checkEvaluation(StructsToJson(Map.empty, keysValues(Array("a"), Array(Row(1)),
      StructType(Seq(StructField("i", IntegerType))))), """{"a":{"i":1}}""")

    // A null entry makes the whole result null.
    checkEvaluation(StructsToJson(Map.empty,
      entriesOf(Array(Row("a", 1), null), IntegerType, containsNull = true)), null)

    // A null entry dominates a value-conversion failure in an earlier entry (matches
    // map_from_entries: the null check runs for every entry before any value is converted).
    checkEvaluation(StructsToJson(Map.empty,
      entriesOf(Array(Row("a", Row(1, 2)), null),
        StructType(Seq(StructField("x", IntegerType), StructField("x", IntegerType))),
        containsNull = true)), null)

    // A null array input produces null.
    checkEvaluation(StructsToJson(Map.empty, VariantFromArrays(
      Literal.create(null, ArrayType(StringType)),
      Literal.create(Array(1), ArrayType(IntegerType)))), null)

    // A null key is rejected.
    checkErrorInExpression[SparkRuntimeException](
      keysValues(Array("a", null), Array(1, 2), IntegerType),
      "NULL_MAP_KEY", Map.empty[String, String])

    // Duplicate keys are rejected for both forms.
    checkErrorInExpression[SparkRuntimeException](
      keysValues(Array("a", "a"), Array(1, 2), IntegerType),
      "VARIANT_DUPLICATE_KEY", Map("key" -> "a"))
    checkErrorInExpression[SparkRuntimeException](
      entriesOf(Array(Row("a", 1), Row("a", 2)), IntegerType),
      "VARIANT_DUPLICATE_KEY", Map("key" -> "a"))

    // Mismatched array lengths are rejected.
    checkErrorInExpression[SparkRuntimeException](
      keysValues(Array("a", "b"), Array(1), IntegerType),
      "_LEGACY_ERROR_TEMP_2128", Map.empty[String, String])
  }

  test("schema_of_variant - unknown type") {
    val emptyMetadata = Array[Byte](VERSION, 0, 0)

    def checkErrorInSchemaOf(value: Array[Byte], id: Int): Unit = {
      val input = Literal(new VariantVal(value, emptyMetadata))
      checkErrorInExpression[SparkRuntimeException](
        ResolveTimeZone.resolveTimeZones(SchemaOfVariant(input).replacement),
        "UNKNOWN_PRIMITIVE_TYPE_IN_VARIANT", Map("id" -> id.toString)
      )
    }
    checkErrorInSchemaOf(Array(primitiveHeader(25)), 25)
  }

  test("schema_of_variant - native UUID metadata") {
    val emptyMetadata = Array[Byte](VERSION, 0, 0)

    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
      assert(!VariantGet.checkDataType(UuidType))
      assert(!Cast.canCast(VariantType, UuidType))
      assert(!Cast.canAnsiCast(UuidType, VariantType))
    }
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      assert(VariantGet.checkDataType(UuidType))
    }
    val uuidVal = Array(primitiveHeader(UUID)) ++ createArray[Byte](16, 1.toByte)
    val uuid = Literal(new VariantVal(uuidVal, emptyMetadata))
    checkEvaluation(SchemaOfVariant(uuid), s"UUID")
    // Merge with variantNull retains type.
    val variantNull = Literal(new VariantVal(Array(primitiveHeader(NULL)), emptyMetadata))
    val array = Cast(CreateArray(Seq(uuid, variantNull)), VariantType)
    checkEvaluation(SchemaOfVariant(array), s"ARRAY<UUID>")
    // Merge with another type results in VARIANT.
    val variantString = Literal(new VariantVal(Array(shortStrHeader(1), 'x'), emptyMetadata))
    val array2 = Cast(CreateArray(Seq(uuid, variantString)), VariantType)
    checkEvaluation(SchemaOfVariant(array2), s"ARRAY<VARIANT>")
  }

  test("SPARK-62609: schema_of_variant_agg keeps UUID across buffer serialization") {
    val emptyMetadata = Array[Byte](VERSION, 0, 0)
    val uuidVal = Array(primitiveHeader(UUID)) ++ createArray[Byte](16, 1.toByte)
    val agg = new SchemaOfVariantAgg(Literal(new VariantVal(uuidVal, emptyMetadata)))
    val buffer = agg.update(agg.createAggregationBuffer(), InternalRow.empty)
    val deserialized = agg.deserialize(agg.serialize(buffer))
    Seq(agg.merge(buffer, deserialized), agg.merge(deserialized, buffer)).foreach { merged =>
      assert(agg.eval(merged) === UTF8String.fromString("UUID"))
    }
    assert(buffer === UuidType)
  }

  test("schema_of_variant - schema merge") {
    val nul = Literal(null, StringType)
    val boolean = Literal.default(BooleanType)
    val long = Literal.default(LongType)
    val string = Literal.default(StringType)
    val double = Literal.default(DoubleType)
    val date = Literal.default(DateType)
    val timestamp = Literal.default(TimestampType)
    val timestampNtz = Literal.default(TimestampNTZType)
    val float = Literal.default(FloatType)
    val binary = Literal.default(BinaryType)
    val decimal = Literal(Decimal("123.456"), DecimalType(6, 3))
    val array1 = Literal(Array(0L))
    val array2 = Literal(Array(0.0))
    val struct1 = Literal.default(StructType.fromDDL("a string"))
    val struct2 = Literal.default(StructType.fromDDL("a boolean, b bigint"))
    val inputs = Seq(nul, boolean, long, string, double, date, timestamp, timestampNtz, float,
      binary, decimal, array1, array2, struct1, struct2)

    val results = mutable.HashMap.empty[(Literal, Literal), String]
    for (i <- inputs) {
      val inputType = if (i.value == null) "VOID" else SchemaOfVariant.printSchema(i.dataType)
      results.put((nul, i), inputType)
      results.put((i, i), inputType)
    }
    results.put((long, double), "DOUBLE")
    results.put((long, float), "FLOAT")
    results.put((long, decimal), "DECIMAL(23,3)")
    results.put((double, float), "DOUBLE")
    results.put((double, decimal), "DOUBLE")
    results.put((date, timestamp), "TIMESTAMP")
    results.put((date, timestampNtz), "TIMESTAMP_NTZ")
    results.put((timestamp, timestampNtz), "TIMESTAMP")
    results.put((float, decimal), "DOUBLE")
    results.put((array1, array2), "ARRAY<DOUBLE>")
    results.put((struct1, struct2), "OBJECT<a: VARIANT, b: BIGINT>")

    for (i1 <- inputs) {
      for (i2 <- inputs) {
        val expected = results.getOrElse((i1, i2), results.getOrElse((i2, i1), "VARIANT"))
        val elem1 =
          if (i1.dataType.isInstanceOf[ArrayType] || i1.dataType.isInstanceOf[MapType] ||
            i1.dataType.isInstanceOf[StructType]) {
            ToVariantObject(i1)
          } else Cast(i1, VariantType)
        val elem2 =
          if (i2.dataType.isInstanceOf[ArrayType] || i2.dataType.isInstanceOf[MapType] ||
            i2.dataType.isInstanceOf[StructType]) {
            ToVariantObject(i2)
          } else Cast(i2, VariantType)
        val array = CreateArray(Seq(elem1, elem2))
        checkEvaluation(SchemaOfVariant(Cast(array, VariantType)).replacement, s"ARRAY<$expected>")
      }
    }
  }

  test("is_valid_variant") {
    val emptyMetadata = Array[Byte](VERSION, 0, 0)

    // The row cannot be converted to string because the `VariantVal` may be malformed (toString
    // will throw an exception).
    class NoDisplayGenericInternalRow(values: Array[Any]) extends GenericInternalRow(values) {
      override def toString: String = "NoDisplayGenericInternalRow"
    }

    def valid(value: Array[Byte], metadata: Array[Byte] = emptyMetadata): Unit = {
      val row = new NoDisplayGenericInternalRow(Array(new VariantVal(value, metadata)))
      val v = BoundReference(0, VariantType, nullable = true)
      checkEvaluation(IsValidVariant(v), true, row)
    }

    def invalid(value: Array[Byte], metadata: Array[Byte] = emptyMetadata): Unit = {
      val row = new NoDisplayGenericInternalRow(Array(new VariantVal(value, metadata)))
      val v = BoundReference(0, VariantType, nullable = true)
      checkEvaluation(IsValidVariant(v), false, row)
    }

    // Valid primitives.
    valid(Array(primitiveHeader(NULL)))
    valid(Array(primitiveHeader(TRUE)))
    valid(Array(primitiveHeader(FALSE)))
    valid(Array(primitiveHeader(INT1), 1))
    valid(Array(primitiveHeader(INT2), 1, 0))
    valid(Array(primitiveHeader(INT4), 1, 0, 0, 0))
    valid(Array(primitiveHeader(INT8), 1, 0, 0, 0, 0, 0, 0, 0))
    valid(Array(primitiveHeader(DOUBLE), 0, 0, 0, 0, 0, 0, 0, 0))
    valid(Array(primitiveHeader(DECIMAL4), 0, 1, 0, 0, 0))
    valid(Array(primitiveHeader(FLOAT), 0, 0, 0, 0))
    valid(Array(primitiveHeader(DATE), 0, 0, 0, 0))
    valid(Array(primitiveHeader(TIMESTAMP), 0, 0, 0, 0, 0, 0, 0, 0))
    valid(Array(primitiveHeader(TIMESTAMP_NTZ), 0, 0, 0, 0, 0, 0, 0, 0))
    valid(Array(shortStrHeader(3), 'a', 'b', 'c'))
    valid(Array(primitiveHeader(LONG_STR), 2, 0, 0, 0, 'a', 'b'))
    valid(Array(primitiveHeader(BINARY), 2, 0, 0, 0, 1, 2))
    valid(Array(primitiveHeader(UUID)) ++ createArray[Byte](16, 0.toByte))

    // Malformed primitives: truncated content.
    invalid(Array(primitiveHeader(INT8), 0, 0, 0, 0, 0, 0, 0))
    invalid(Array(primitiveHeader(DECIMAL4)))
    invalid(Array(primitiveHeader(DECIMAL8)))
    invalid(Array(primitiveHeader(DECIMAL16)))
    invalid(Array(primitiveHeader(DECIMAL16)) ++ createArray[Byte](16, 0.toByte))
    invalid(Array(shortStrHeader(2), 'x'))
    invalid(Array(primitiveHeader(LONG_STR), 0, 0, 0))
    invalid(Array(primitiveHeader(LONG_STR), 1, 0, 0, 0))

    // Valid array.
    valid(Array(arrayHeader(false, 1),
      /* size */ 2,
      /* offset list */ 0, 1, 2,
      /* element data */ primitiveHeader(TRUE), primitiveHeader(FALSE)))

    // Valid empty array.
    valid(Array(arrayHeader(false, 1),
      /* size */ 0,
      /* offset list */ 0))

    // Malformed array: size is 1 but no content.
    invalid(Array(arrayHeader(false, 1),
      /* size */ 1,
      /* offset list */ 0))

    // Malformed array: requires 4-byte size but only one byte given.
    invalid(Array(arrayHeader(true, 1),
      /* size */ 0,
      /* offset list */ 0))

    // Malformed array: offset out of bound.
    invalid(Array(arrayHeader(false, 1),
      /* size */ 1,
      /* offset list */ 1, 1))

    // Malformed array: nested element is malformed.
    invalid(Array(arrayHeader(false, 1),
      /* size */ 1,
      /* offset list */ 0, 2,
      /* element data: INT8 with only 1 byte */ primitiveHeader(INT8), 0))

    // Valid object.
    val metadata = Array[Byte](VERSION, 2, 0, 1, 2) ++ Array[Byte]('a', 'b')
    valid(Array(objectHeader(false, 1, 1),
      /* size */ 2,
      /* id list */ 0, 1,
      /* offset list */ 0, 2, 4,
      /* field data */ primitiveHeader(INT1), 1, primitiveHeader(INT1), 2), metadata)

    // Valid empty object.
    valid(Array(objectHeader(false, 1, 1),
      /* size */ 0,
      /* offset list */ 0))

    // Malformed object: id out of bound.
    invalid(Array(objectHeader(false, 1, 1),
      /* size */ 1,
      /* id list */ 0,
      /* offset list */ 0, 2,
      /* field data */ primitiveHeader(INT1), 1))

    // Malformed object: offset out of bound.
    invalid(Array(objectHeader(false, 1, 1),
      /* size */ 1,
      /* id list */ 0,
      /* offset list */ 5, 0,
      /* field data */ primitiveHeader(INT1), 1), metadata)

    // Malformed object: nested value is malformed.
    invalid(Array(objectHeader(false, 1, 1),
      /* size */ 1,
      /* id list */ 0,
      /* offset list */ 0, 2,
      /* field data: INT8 with only 1 byte */ primitiveHeader(INT8), 0), metadata)

    // Malformed containers: the final offset is missing. A container with n children requires
    // n + 1 offsets, so even an empty container requires one.
    invalid(Array(arrayHeader(false, 1),
      /* size */ 0))
    invalid(Array(objectHeader(false, 1, 1),
      /* size */ 0))
    invalid(Array(arrayHeader(false, 4),
      /* size */ 0,
      /* truncated offset list */ 0, 0))
    valid(Array(arrayHeader(false, 4),
      /* size */ 0,
      /* offset list */ 0, 0, 0, 0))
    invalid(Array(arrayHeader(true, 1),
      /* size */ 0, 0, 0, 0))
    valid(Array(arrayHeader(true, 1),
      /* size */ 0, 0, 0, 0,
      /* offset list */ 0))
    invalid(Array(arrayHeader(false, 1),
      /* size */ 1,
      /* offset list */ 0, 2,
      /* element data: empty array without its offset list */ arrayHeader(false, 1), 0))

    // Malformed containers: the final offset points past the end of the value.
    invalid(Array(arrayHeader(false, 1),
      /* size */ 0,
      /* offset list */ 5))
    invalid(Array(objectHeader(false, 1, 1),
      /* size */ 0,
      /* offset list */ 5))

    // Malformed containers: dataStart + final offset overflows an int.
    invalid(Array(arrayHeader(false, 4),
      /* size */ 0,
      /* offset list */ -1, -1, -1, 0x7F))
    invalid(Array(objectHeader(false, 1, 4),
      /* size */ 0,
      /* offset list */ -1, -1, -1, 0x7F))
    invalid(Array(arrayHeader(false, 1),
      /* size */ 1,
      /* offset list */ 0, 6,
      /* element data */ arrayHeader(false, 4), 0, -1, -1, -1, 0x7F))

    // Valid container: the final offset may cover unused bytes within the value.
    valid(Array(arrayHeader(false, 1),
      /* size */ 0,
      /* offset list */ 2,
      /* unused data */ 0, 0))

    // Malformed containers: a child does not end within the data of its container.
    invalid(Array(arrayHeader(false, 1),
      /* size */ 1,
      /* offset list */ 0, 1,
      /* element data: 3-byte INT2 */ primitiveHeader(INT2), 1, 0))
    invalid(Array(objectHeader(false, 1, 1),
      /* size */ 1,
      /* id list */ 0,
      /* offset list */ 0, 1,
      /* field data: 2-byte INT1 */ primitiveHeader(INT1), 1), metadata)
    invalid(Array(arrayHeader(false, 1),
      /* size */ 1,
      /* offset list: the element starts at the final offset */ 1, 1,
      /* element data */ primitiveHeader(TRUE), primitiveHeader(TRUE)))
    invalid(Array(arrayHeader(false, 1),
      /* size */ 1,
      /* offset list */ 0, 1,
      /* element data: 5-byte nested array */
      arrayHeader(false, 1), 1, 0, 1, primitiveHeader(TRUE)))
    invalid(Array(arrayHeader(false, 1),
      /* size */ 1,
      /* offset list */ 0, 2,
      /* element data: 7-byte LONG_STR */ primitiveHeader(LONG_STR), 2, 0, 0, 0, 'a', 'b'))

    // Valid container: unused bytes between children.
    valid(Array(arrayHeader(false, 1),
      /* size */ 2,
      /* offset list */ 0, 2, 3,
      /* element data */ primitiveHeader(TRUE),
      /* unused */ 0,
      primitiveHeader(FALSE)))

    // Valid object: field data is not required to be in the order of the offset list.
    valid(Array(objectHeader(false, 1, 1),
      /* size */ 2,
      /* id list */ 0, 1,
      /* offset list */ 2, 0, 4,
      /* field data */ primitiveHeader(INT1), 2, primitiveHeader(INT1), 1), metadata)

    // Valid value: trailing bytes after the top-level value are ignored.
    valid(Array(arrayHeader(false, 1),
      /* size */ 0,
      /* offset list */ 0,
      /* trailing bytes */ 99))

    // Variants built by `parse_json` are valid.
    Seq(
      "{}",
      "[]",
      """{"a": {}, "b": []}""",
      """[[], {}, [1, [2, {"c": "d"}]]]""",
      """{"a": 1, "b": {"c": [true, null, 1.5]}}""",
      s"""["${"x" * 100}", {"k": "${"y" * 100}"}]"""
    ).foreach { json =>
      val v = parseJson(json)
      valid(v.getValue, v.getMetadata)
    }
    val dedup = VariantExpressionEvalUtils.parseJson(
      UTF8String.fromString("""{"a": 1, "a": {"b": [1, 2]}, "c": 3}"""), allowDuplicateKeys = true)
    valid(dedup.getValue, dedup.getMetadata)

    // Unknown primitive type (type info 17 is not defined).
    invalid(Array(primitiveHeader(17)))

    // Malformed metadata: version is not 1.
    invalid(Array(primitiveHeader(INT1), 0), Array[Byte](3, 0, 0))
    invalid(Array(primitiveHeader(INT1), 0), Array[Byte](2, 0, 0))

    // Malformed metadata: offset > nextOffset for key id 0.
    invalid(Array(objectHeader(false, 1, 1),
      /* size */ 1,
      /* id list */ 0,
      /* offset list */ 0, 2,
      /* field data */ primitiveHeader(INT1), 1),
      Array[Byte](VERSION, 1, 2, 1) ++ Array[Byte]('a', 'b'))

    // Malformed metadata: truncated offset list (declares dict size 1 but is missing nextOffset).
    invalid(Array(objectHeader(false, 1, 1),
      /* size */ 1,
      /* id list */ 0,
      /* offset list */ 0, 2,
      /* field data */ primitiveHeader(INT1), 1),
      Array[Byte](VERSION, 1, 0))

    // Valid metadata formats: extra bits are ignored.
    valid(Array(primitiveHeader(TRUE)), Array[Byte](VERSION | 1 << 4, 0, 0))
    valid(Array(primitiveHeader(TRUE)), Array[Byte](VERSION | 1 << 5, 0, 0))

    // Null input.
    checkEvaluation(IsValidVariant(Literal.create(null, VariantType)), null)
  }

  test("canonicalize_variant") {
    val expression = CanonicalizeVariant(BoundReference(0, VariantType, nullable = true))
    val inputs = Seq(
      "42" -> "42",
      "1.00" -> "1",
      "1.2300" -> "1.23",
      """{"a":1,"b":2}""" -> """{"a":1,"b":2}""",
      """{"b":2,"a":1}""" -> """{"a":1,"b":2}""",
      // scalastyle:off nonascii
      "{\"\u00e9\":1,\"e\":2}" -> "{\"e\":2,\"\u00e9\":1}",
      // scalastyle:on nonascii
      """{"b":[{"d":2.00,"c":1.0},null],"a":[3.00,2,1]}""" ->
        """{"a":[3,2,1],"b":[{"c":1,"d":2},null]}""")

    inputs.foreach { case (input, expected) =>
      checkEvaluation(expression, parseJson(expected), InternalRow(parseJson(input)))
    }

    val literalExpression = CanonicalizeVariant(Literal(parseJson("""{"b":2,"a":1}""")))
    assert(literalExpression.foldable)
    checkEvaluation(literalExpression, parseJson("""{"a":1,"b":2}"""))
  }

  test("canonicalize_variant SQL null and Variant null") {
    val expression = CanonicalizeVariant(BoundReference(0, VariantType, nullable = true))
    checkEvaluation(expression, null, InternalRow(null))
    checkEvaluation(expression, parseJson("null"), InternalRow(parseJson("null")))
    checkEvaluation(CanonicalizeVariant(Literal.create(null, VariantType)), null)
  }

  test("canonicalize_variant input types and nullability") {
    Seq(true, false).foreach { nullable =>
      val expression = CanonicalizeVariant(BoundReference(0, VariantType, nullable))
      assert(expression.checkInputDataTypes().isSuccess)
      assert(expression.dataType === VariantType)
      assert(expression.nullable === nullable)
      assert(expression.nullIntolerant)
    }

    Seq(IntegerType, StringType, ArrayType(VariantType)).foreach { dataType =>
      val expression = CanonicalizeVariant(BoundReference(0, dataType, nullable = true))
      assert(expression.checkInputDataTypes().isFailure)
    }
  }

  // Byte-level builders for the `canonicalize_variant` tests below. Canonical form is defined on
  // the encoded bytes, so these tests build their inputs and expected results byte by byte.
  private val emptyMetadata = Array[Byte](VERSION, 0, 0)
  private val nullValue = Array(primitiveHeader(NULL))
  private val trueValue = Array(primitiveHeader(TRUE))
  private val falseValue = Array(primitiveHeader(FALSE))

  private def bytes(values: Int*): Array[Byte] = values.map(_.toByte).toArray

  private def utf8(value: String): Array[Byte] = value.getBytes(StandardCharsets.UTF_8)

  private def littleEndian(value: BigInt, width: Int): Array[Byte] =
    Array.tabulate(width)(index => ((value >> (8 * index)) & 0xff).toByte)

  private def concatenate(parts: Seq[Array[Byte]]): Array[Byte] =
    parts.iterator.flatMap(_.iterator).toArray

  private def integer(value: Long, typeInfo: Int = INT1, width: Int = 1): Array[Byte] =
    Array(primitiveHeader(typeInfo)) ++ littleEndian(BigInt(value), width)

  private def decimal(
      unscaled: String,
      scale: Int,
      typeInfo: Int,
      width: Int): Array[Byte] = {
    Array(primitiveHeader(typeInfo), scale.toByte) ++ littleEndian(BigInt(unscaled), width)
  }

  private def floating(rawBits: Long, typeInfo: Int, width: Int): Array[Byte] =
    Array(primitiveHeader(typeInfo)) ++ littleEndian(BigInt(rawBits), width)

  private def string(value: Array[Byte], longEncoding: Boolean = false): Array[Byte] = {
    if (longEncoding) {
      Array(primitiveHeader(LONG_STR)) ++ littleEndian(BigInt(value.length), 4) ++ value
    } else {
      Array(shortStrHeader(value.length)) ++ value
    }
  }

  // Metadata binary: header, key count, `keys.size + 1` offsets, then the key bytes.
  private def metadata(
      keys: Seq[Array[Byte]],
      offsetSize: Int = 1,
      flags: Int = 0): Array[Byte] = {
    val offsets = keys.scanLeft(0)((offset, key) => offset + key.length)
    bytes(VERSION | ((offsetSize - 1) << 6) | flags) ++
      littleEndian(BigInt(keys.size), offsetSize) ++
      concatenate(offsets.map(offset => littleEndian(BigInt(offset), offsetSize))) ++
      concatenate(keys)
  }

  private def dictionary(names: String*): Array[Byte] = metadata(names.map(utf8))

  // Array value: header, element count, `elements.size + 1` offsets, then the elements.
  private def array(
      elements: Seq[Array[Byte]],
      offsetSize: Int = 1,
      largeSize: Boolean = false): Array[Byte] = {
    val offsets = elements.scanLeft(0)((offset, element) => offset + element.length)
    Array(arrayHeader(largeSize, offsetSize)) ++
      littleEndian(BigInt(elements.size), if (largeSize) 4 else 1) ++
      concatenate(offsets.map(offset => littleEndian(BigInt(offset), offsetSize))) ++
      concatenate(elements)
  }

  // Object value from (key id, value bytes) pairs in field order. `physicalOrder` stores the values
  // in another order than the field list, which the spec allows.
  private def obj(
      fields: Seq[(Int, Array[Byte])],
      idSize: Int = 1,
      offsetSize: Int = 1,
      largeSize: Boolean = false,
      physicalOrder: Seq[Int] = Seq.empty): Array[Byte] = {
    val order = if (physicalOrder.isEmpty) fields.indices else physicalOrder
    val offsets = new Array[Int](fields.size)
    var dataSize = 0
    order.foreach { fieldIndex =>
      offsets(fieldIndex) = dataSize
      dataSize += fields(fieldIndex)._2.length
    }
    Array(objectHeader(largeSize, idSize, offsetSize)) ++
      littleEndian(BigInt(fields.size), if (largeSize) 4 else 1) ++
      concatenate(fields.map { case (keyId, _) => littleEndian(BigInt(keyId), idSize) }) ++
      concatenate((offsets.toSeq :+ dataSize).map(offset =>
        littleEndian(BigInt(offset), offsetSize))) ++
      concatenate(order.map(fieldIndex => fields(fieldIndex)._2))
  }

  // Evaluate `canonicalize_variant` on `input` and compare the result with the expected bytes.
  // `VariantVal` equality is bytewise, so this pins the canonical encoding and not only the value.
  private def checkCanonical(
      input: Variant,
      expectedValue: Array[Byte],
      expectedMetadata: Array[Byte] = emptyMetadata): Unit = {
    val inputVal = new VariantVal(input.getValue.clone(), input.getMetadata.clone())
    val expected = new VariantVal(expectedValue, expectedMetadata)
    checkEvaluation(
      CanonicalizeVariant(BoundReference(0, VariantType, nullable = true)),
      expected,
      InternalRow(inputVal))
    // The input comes back as the same instance exactly when it is already canonical, and its
    // bytes are never changed.
    val result = VariantExpressionEvalUtils.canonicalizeVariant(inputVal)
    assert((result eq inputVal) == (inputVal == expected))
    assert(VariantExpressionEvalUtils.canonicalizeVariant(expected) eq expected)
    assert(inputVal == new VariantVal(input.getValue, input.getMetadata))
  }

  private def checkCanonicalKeyless(inputValue: Array[Byte], expectedValue: Array[Byte]): Unit =
    checkCanonical(new Variant(inputValue, emptyMetadata), expectedValue)

  // Evaluate `canonicalize_variant` on a variant with the given bytes and expect an error. The
  // variant is passed as an input row and not as a literal: the test helper renders the
  // expression as a string, which prints a literal variant as JSON and fails on these inputs
  // before the expression is evaluated.
  private def checkCanonicalError(
      value: Array[Byte],
      metadata: Array[Byte],
      condition: String,
      parameters: Map[String, String] = Map.empty): Unit = {
    checkErrorInExpression[SparkRuntimeException](
      CanonicalizeVariant(BoundReference(0, VariantType, nullable = true)),
      InternalRow(new VariantVal(value, metadata)), condition, parameters)
  }

  // Pins the exact bytes of a few canonical values independently of the helpers above.
  test("canonicalize_variant pinned canonical bytes") {
    // INT8 1 becomes INT1 1.
    checkCanonicalKeyless(bytes(24, 1, 0, 0, 0, 0, 0, 0, 0), bytes(12, 1))
    // Long string "x" becomes short string "x".
    checkCanonicalKeyless(bytes(64, 1, 0, 0, 0, 120), bytes(5, 120))
    // {"b":2,"a":1}: value is header, 2 fields, ids [0, 1], offsets [0, 2, 4], INT1 1, INT1 2;
    // metadata is header, 2 keys, offsets [0, 1, 2], "ab".
    checkCanonical(VariantBuilder.parseJson("{\"b\":2,\"a\":1}", false),
      bytes(2, 2, 0, 1, 0, 2, 4, 12, 1, 12, 2), bytes(1, 2, 0, 1, 2, 97, 98))
    // Empty object and empty array.
    checkCanonicalKeyless(bytes(2, 0, 0), bytes(2, 0, 0))
    checkCanonicalKeyless(bytes(3, 0, 0), bytes(3, 0, 0))
  }

  test("canonicalize_variant dictionary permutation and object value order") {
    // The spec sorts field ids by key name, not by id, allows the values in any order and allows an
    // unsorted dictionary, so these are four legal encodings of {"a":1,"b":2}.
    val expectedValue = obj(Seq(0 -> integer(1), 1 -> integer(2)))
    Seq(Seq("a", "b"), Seq("b", "a")).foreach { keys =>
      Seq(Seq(0, 1), Seq(1, 0)).foreach { order =>
        val value = obj(Seq(keys.indexOf("a") -> integer(1), keys.indexOf("b") -> integer(2)),
          physicalOrder = order)
        checkCanonical(new Variant(value, dictionary(keys: _*)), expectedValue,
          dictionary("a", "b"))
      }
    }
  }

  test("canonicalize_variant unused dictionary entries and repeated names") {
    // Keys "b", "unused", "a", "a": the objects use ids 2, 3 and 0, so "unused" is dropped and
    // both "a" entries become one key.
    val sourceMetadata = dictionary("b", "unused", "a", "a")
    val sourceValue = array(Seq(
      obj(Seq(2 -> integer(1))), obj(Seq(3 -> integer(2))), obj(Seq(0 -> integer(3)))))
    val expectedValue = array(Seq(
      obj(Seq(0 -> integer(1))), obj(Seq(0 -> integer(2))), obj(Seq(1 -> integer(3)))))
    checkCanonical(new Variant(sourceValue, sourceMetadata), expectedValue, dictionary("a", "b"))
    // A sorted dictionary isolates the duplicate-name check.
    checkCanonical(new Variant(array(Seq(obj(Seq(0 -> integer(1))), obj(Seq(1 -> integer(2))))),
      dictionary("a", "a")),
      array(Seq(obj(Seq(0 -> integer(1))), obj(Seq(0 -> integer(2))))), dictionary("a"))
    // A scalar root keeps no keys at all.
    checkCanonical(new Variant(integer(1), sourceMetadata), integer(1))
    // The empty key is a key like any other.
    val emptyKey = obj(Seq(0 -> nullValue, 1 -> integer(1)))
    checkCanonical(new Variant(emptyKey, dictionary("", "a")), emptyKey, dictionary("", "a"))
  }

  // scalastyle:off nonascii
  test("canonicalize_variant keys are sorted by unsigned UTF-8 bytes") {
    // U+E000 (EE 80 80) sorts before U+10000 (F0 90 80 80) in UTF-8 bytes but after it in UTF-16,
    // the order of String.compareTo that Spark used before SPARK-58949. The first input lists the
    // fields in that old order.
    val bmpKey = utf8("\ue000")
    val supplementaryKey = utf8("\ud800\udc00")
    val expectedMetadata = metadata(Seq(bmpKey, supplementaryKey))
    val expectedValue = obj(Seq(0 -> integer(10), 1 -> integer(20)))
    Seq(Seq(0 -> integer(20), 1 -> integer(10)),
      Seq(1 -> integer(10), 0 -> integer(20))).foreach { fields =>
      checkCanonical(new Variant(obj(fields), metadata(Seq(supplementaryKey, bmpKey))),
        expectedValue, expectedMetadata)
    }
    // A sorted dictionary isolates the legacy field-order check.
    checkCanonical(new Variant(obj(Seq(1 -> integer(20), 0 -> integer(10))), expectedMetadata),
      expectedValue, expectedMetadata)
    // Multi-byte keys keep their bytes: "cafe" < "caf" U+00E9 (C3 A9) < U+4F60 (E4 BD A0).
    checkCanonical(new Variant(obj(Seq(2 -> integer(1), 1 -> integer(2), 0 -> integer(3))),
      dictionary("\u4f60", "caf\u00e9", "cafe")),
      obj(Seq(0 -> integer(1), 1 -> integer(2), 2 -> integer(3))),
      dictionary("cafe", "caf\u00e9", "\u4f60"))
  }
  // scalastyle:on nonascii

  test("canonicalize_variant metadata, id, offset and count widths converge") {
    // Every combination of metadata offset width, id width, offset width and is_large encodes the
    // same value and must end up with the minimal widths.
    val fields = Seq(0 -> trueValue, 1 -> integer(258, INT2, 2), 2 -> nullValue)
    val elements = fields.map(_._2)
    val keys = Seq("a", "b", "c").map(utf8)
    for {
      metadataWidth <- 1 to 4
      idWidth <- 1 to 4
      offsetWidth <- 1 to 4
      largeSize <- Seq(false, true)
    } {
      withClue(s"metadata=$metadataWidth id=$idWidth offset=$offsetWidth large=$largeSize: ") {
        checkCanonical(new Variant(obj(fields, idWidth, offsetWidth, largeSize),
          metadata(keys, metadataWidth)), obj(fields), metadata(keys))
      }
    }
    for {
      metadataWidth <- 1 to 4
      offsetWidth <- 1 to 4
      largeSize <- Seq(false, true)
    } {
      val keylessMetadata = metadata(Seq.empty, metadataWidth)
      checkCanonical(new Variant(array(elements, offsetWidth, largeSize), keylessMetadata),
        array(elements))
      checkCanonical(new Variant(array(Seq.empty, offsetWidth, largeSize), keylessMetadata),
        array(Seq.empty))
      checkCanonical(new Variant(obj(Seq.empty, 4, offsetWidth, largeSize), keylessMetadata),
        obj(Seq.empty))
    }
  }

  test("canonicalize_variant metadata flag bits are cleared") {
    // sorted_strings (bit 4) and the reserved bit 5 are cleared.
    Seq(1 << 4, 1 << 5, (1 << 4) | (1 << 5)).foreach { flags =>
      checkCanonical(new Variant(integer(1), metadata(Seq.empty, flags = flags)), integer(1))
    }
  }

  test("canonicalize_variant reserved container header bits are cleared") {
    // Readers must ignore the reserved header bits (object bit 7, array bits 5 to 7), so values
    // that differ only there are equal and must converge.
    val objectValue = obj(Seq(0 -> integer(1)))
    val objectWithReservedBit = objectValue.clone()
    objectWithReservedBit(0) = (objectWithReservedBit(0) | 0x80).toByte
    checkCanonical(new Variant(objectWithReservedBit, dictionary("a")), objectValue,
      dictionary("a"))
    val arrayValue = array(Seq(integer(1)))
    Seq(0x20, 0x40, 0x80, 0xe0).foreach { reservedBits =>
      val arrayWithReservedBits = arrayValue.clone()
      arrayWithReservedBits(0) = (arrayWithReservedBits(0) | reservedBits).toByte
      checkCanonicalKeyless(arrayWithReservedBits, arrayValue)
    }
  }

  test("canonicalize_variant array elements stored out of order") {
    // [1, 2] with the second element stored first: the spec fixes the offsets, not where the
    // values sit.
    val outOfOrder = bytes(arrayHeader(false, 1), 2, 2, 0, 4) ++ integer(2) ++ integer(1)
    checkCanonicalKeyless(outOfOrder, array(Seq(integer(1), integer(2))))
  }

  test("canonicalize_variant container and metadata width boundaries") {
    // 256 fields or elements need is_large and, with one-byte values, 2-byte offsets; 2-byte ids
    // start at id 256.
    Seq((255, false, 1, 1), (256, true, 1, 2), (257, true, 2, 2)).foreach {
      case (count, largeSize, idWidth, offsetWidth) =>
        val keys = (0 until count).map(index => utf8(f"key$index%03d"))
        val fields = (0 until count).map(index => index -> nullValue)
        val expectedMetadata = metadata(keys, 2)
        val expectedObject = obj(fields, idWidth, offsetWidth, largeSize)
        checkCanonical(new Variant(obj(fields, 4, 4, largeSize = true), metadata(keys, 4)),
          expectedObject, expectedMetadata)
        checkCanonical(new Variant(expectedObject, expectedMetadata), expectedObject,
          expectedMetadata)
        val elements = Seq.fill(count)(nullValue)
        checkCanonicalKeyless(array(elements, 4, largeSize = true),
          array(elements, offsetWidth, largeSize))
    }
    // The id width follows the largest id in the canonical dictionary, not the field count: the
    // object using key 256 needs 2-byte ids inside the array but 1-byte ids on its own.
    val globalKeys = (0 to 256).map(index => utf8(f"key$index%03d"))
    val sourceElements = globalKeys.indices.map { index =>
      obj(Seq(index -> nullValue), 4, 4, largeSize = true)
    }
    val expectedElements = globalKeys.indices.map { index =>
      obj(Seq(index -> nullValue), idSize = if (index <= U8_MAX) 1 else 2)
    }
    checkCanonical(new Variant(array(sourceElements, 4, largeSize = true), metadata(globalKeys, 4)),
      array(expectedElements, 2, largeSize = true), metadata(globalKeys, 2))
    checkCanonical(new Variant(obj(Seq(256 -> integer(1)), 2), metadata(globalKeys, 2)),
      obj(Seq(0 -> integer(1))), metadata(Seq(globalKeys.last)))
    // Offsets of 1, 2 and 3 bytes for metadata, arrays and objects, from one key or one binary
    // value of `size` bytes.
    Seq((255, 1), (256, 2), (65535, 2), (65536, 3)).foreach {
      case (size, expectedWidth) =>
        withClue(s"size=$size width=$expectedWidth: ") {
          val key = Array.fill[Byte](size)('a'.toByte)
          val objectValue = obj(Seq(0 -> nullValue))
          val expectedMetadata = metadata(Seq(key), expectedWidth)
          checkCanonical(new Variant(objectValue, metadata(Seq(key), 4)), objectValue,
            expectedMetadata)
          checkCanonical(new Variant(objectValue, expectedMetadata), objectValue, expectedMetadata)
          val payload = Array(primitiveHeader(BINARY)) ++ littleEndian(BigInt(size - 5), 4) ++
            Array.fill[Byte](size - 5)(7)
          checkCanonicalKeyless(array(Seq(payload), 4), array(Seq(payload), expectedWidth))
          val expectedObject = obj(Seq(0 -> payload), offsetSize = expectedWidth)
          checkCanonical(new Variant(obj(Seq(0 -> payload), offsetSize = 4), dictionary("a")),
            expectedObject, dictionary("a"))
        }
    }
  }

  test("canonicalize_variant integer boundaries choose the smallest encoding") {
    // Each boundary value, fed in every integer width that holds it, ends in the smallest type.
    val boundaries = Seq(
      (Long.MinValue, INT8, 8), (Int.MinValue.toLong - 1, INT8, 8),
      (Int.MinValue.toLong, INT4, 4), (Short.MinValue.toLong - 1, INT4, 4),
      (Short.MinValue.toLong, INT2, 2), (Byte.MinValue.toLong - 1, INT2, 2),
      (Byte.MinValue.toLong, INT1, 1), (-1L, INT1, 1), (0L, INT1, 1), (1L, INT1, 1),
      (Byte.MaxValue.toLong, INT1, 1), (Byte.MaxValue.toLong + 1, INT2, 2),
      (Short.MaxValue.toLong, INT2, 2), (Short.MaxValue.toLong + 1, INT4, 4),
      (Int.MaxValue.toLong, INT4, 4), (Int.MaxValue.toLong + 1, INT8, 8),
      (Long.MaxValue, INT8, 8))
    boundaries.foreach { case (number, expectedType, expectedWidth) =>
      Seq((INT1, 1), (INT2, 2), (INT4, 4), (INT8, 8)).foreach { case (typeInfo, width) =>
        if (width >= expectedWidth) {
          withClue(s"integer=$number width=$width: ") {
            checkCanonicalKeyless(integer(number, typeInfo, width),
              integer(number, expectedType, expectedWidth))
          }
        }
      }
    }
  }

  test("canonicalize_variant decimal normalization") {
    // Trailing zeros are stripped, integral values that fit a long become integers and the rest
    // take the smallest decimal type. Each case is fed in every decimal width that holds it, and
    // again with an unused key, which forces a rebuild also when the input is already canonical.
    val cases = Seq(
      ("0", 30, integer(0)),
      ("100", 2, integer(1)),
      ("-100", 2, integer(-1)),
      ("100000", 2, integer(1000, INT2, 2)),
      ("5", 0, integer(5)),
      ("-5", 0, integer(-5)),
      ("100", 0, integer(100)),
      ("9223372036854775807", 0, integer(Long.MaxValue, INT8, 8)),
      ("-9223372036854775808", 0, integer(Long.MinValue, INT8, 8)),
      ("1200", 3, decimal("12", 1, DECIMAL4, 4)),
      ("-1200", 3, decimal("-12", 1, DECIMAL4, 4)),
      ("999999999", 1, decimal("999999999", 1, DECIMAL4, 4)),
      ("1000000001", 1, decimal("1000000001", 1, DECIMAL8, 8)),
      ("999999999999999999", 1, decimal("999999999999999999", 1, DECIMAL8, 8)),
      ("1000000000000000001", 1, decimal("1000000000000000001", 1, DECIMAL16, 16)),
      ("1", 9, decimal("1", 9, DECIMAL4, 4)),
      ("1", 10, decimal("1", 10, DECIMAL8, 8)),
      ("1", 18, decimal("1", 18, DECIMAL8, 8)),
      ("1", 19, decimal("1", 19, DECIMAL16, 16)),
      ("1", 38, decimal("1", 38, DECIMAL16, 16)),
      ("92233720368547758070", 1, integer(Long.MaxValue, INT8, 8)),
      ("-92233720368547758080", 1, integer(Long.MinValue, INT8, 8)),
      ("92233720368547758080", 1, decimal("9223372036854775808", 0, DECIMAL16, 16)),
      ("-92233720368547758090", 1, decimal("-9223372036854775809", 0, DECIMAL16, 16)),
      ("100000000000000000000", 0, decimal("100000000000000000000", 0, DECIMAL16, 16)))
    cases.foreach { case (unscaled, scale, expected) =>
      Seq((DECIMAL4, 4, MAX_DECIMAL4_PRECISION), (DECIMAL8, 8, MAX_DECIMAL8_PRECISION),
        (DECIMAL16, 16, MAX_DECIMAL16_PRECISION)).foreach {
        case (typeInfo, width, maxPrecision) =>
          if (unscaled.stripPrefix("-").length <= maxPrecision && scale <= maxPrecision) {
            withClue(s"decimal=$unscaled scale=$scale width=$width: ") {
              val input = decimal(unscaled, scale, typeInfo, width)
              checkCanonicalKeyless(input, expected)
              checkCanonical(new Variant(input, dictionary("unused")), expected)
            }
          }
      }
    }
  }

  test("canonicalize_variant float and double normalization") {
    // Raw bits to canonical bits: -0.0 becomes 0.0 and every NaN payload the canonical NaN, while
    // infinities, subnormals and finite values keep their bits. A float never becomes a double.
    // Each case is fed again with an unused key, which forces a rebuild also when the input is
    // already canonical.
    val floatCases = Seq(
      (0x00000000L, 0x00000000L), (0x80000000L, 0x00000000L),
      (0x7fc00000L, 0x7fc00000L), (0x7f800001L, 0x7fc00000L),
      (0x7fffffffL, 0x7fc00000L), (0xffc01234L, 0x7fc00000L),
      (0x7f800000L, 0x7f800000L), (0xff800000L, 0xff800000L),
      (0x00000001L, 0x00000001L), (0x00800000L, 0x00800000L),
      (0x7f7fffffL, 0x7f7fffffL), (0x3f800000L, 0x3f800000L),
      (0xbf800000L, 0xbf800000L))
    floatCases.foreach { case (rawBits, expectedBits) =>
      val input = floating(rawBits, FLOAT, 4)
      val expected = floating(expectedBits, FLOAT, 4)
      checkCanonicalKeyless(input, expected)
      checkCanonical(new Variant(input, dictionary("unused")), expected)
    }
    val doubleCases = Seq(
      (0x0000000000000000L, 0x0000000000000000L),
      (0x8000000000000000L, 0x0000000000000000L),
      (0x7ff8000000000000L, 0x7ff8000000000000L),
      (0x7ff0000000000001L, 0x7ff8000000000000L),
      (0x7fffffffffffffffL, 0x7ff8000000000000L),
      (0xfff8123456789abcL, 0x7ff8000000000000L),
      (0x7ff0000000000000L, 0x7ff0000000000000L),
      (0xfff0000000000000L, 0xfff0000000000000L),
      (0x0000000000000001L, 0x0000000000000001L),
      (0x0010000000000000L, 0x0010000000000000L),
      (0x7fefffffffffffffL, 0x7fefffffffffffffL),
      (0x3ff0000000000000L, 0x3ff0000000000000L),
      (0xbff0000000000000L, 0xbff0000000000000L))
    doubleCases.foreach { case (rawBits, expectedBits) =>
      val input = floating(rawBits, DOUBLE, 8)
      val expected = floating(expectedBits, DOUBLE, 8)
      checkCanonicalKeyless(input, expected)
      checkCanonical(new Variant(input, dictionary("unused")), expected)
    }
  }

  // scalastyle:off nonascii
  test("canonicalize_variant strings choose headers by UTF-8 byte length") {
    // Up to MAX_SHORT_STR_SIZE UTF-8 bytes use the short-string header, longer strings the 4-byte
    // length header. The bytes themselves are kept.
    Seq("", "a", "a" * 63, "a" * 64, "\u00e9" * 31 + "a", "\u00e9" * 32,
      "\ud800\udc00", "prefix\u0000suffix", "caf\u00e9", "\u20ac",
      "\u4f60\u597d").foreach { text =>
      val payload = utf8(text)
      val expected = string(payload, longEncoding = payload.length > MAX_SHORT_STR_SIZE)
      checkCanonicalKeyless(string(payload, longEncoding = true), expected)
      checkCanonicalKeyless(expected, expected)
    }
    val value = obj(Seq(1 -> string(utf8("\u00e9" * 40), longEncoding = true),
      0 -> string(utf8("\ud800\udc00"))))
    checkCanonical(new Variant(value, dictionary("b", "a")),
      obj(Seq(0 -> string(utf8("\u00e9" * 40), longEncoding = true),
        1 -> string(utf8("\ud800\udc00")))), dictionary("a", "b"))
  }
  // scalastyle:on nonascii

  test("canonicalize_variant deeply nested containers") {
    // 500 single-element arrays with 4-byte offsets around DECIMAL4 1.00 become 1- or 2-byte
    // offsets around INT1 1, so every level is rewritten.
    def nest(leaf: Array[Byte], minimalWidths: Boolean): Array[Byte] =
      (0 until 500).foldLeft(leaf) { (child, _) =>
        array(Seq(child), if (!minimalWidths) 4 else if (child.length <= U8_MAX) 1 else 2)
      }
    checkCanonicalKeyless(nest(decimal("100", 2, DECIMAL4, 4), minimalWidths = false),
      nest(integer(1), minimalWidths = true))
  }

  test("canonicalize_variant single-encoding scalar types keep their bytes") {
    // These types have one encoding each. The unused key forces a rebuild, which must copy them.
    val values = Seq(nullValue, trueValue, falseValue,
      Array(primitiveHeader(DATE)) ++ littleEndian(BigInt(-12345), 4),
      Array(primitiveHeader(TIMESTAMP)) ++ littleEndian(BigInt(-123456789L), 8),
      Array(primitiveHeader(TIMESTAMP_NTZ)) ++ littleEndian(BigInt(123456789L), 8),
      Array(primitiveHeader(BINARY)) ++ littleEndian(BigInt(3), 4) ++ bytes(0, 0xff, 1),
      Array(primitiveHeader(UUID)) ++ (0 until 16).map(_.toByte).toArray)
    values.foreach { value =>
      checkCanonicalKeyless(value, value)
      checkCanonical(new Variant(value, dictionary("unused")), value)
    }
  }

  test("canonicalize_variant nested permutations converge to the expected bytes") {
    // {"a":1,"b":[1.2,{"c":"x"}]} with every permutation of a dictionary that also holds an unused
    // key, both physical field orders and all four widths must give one byte string.
    val expectedValue = obj(Seq(0 -> integer(1), 1 -> array(Seq(
      decimal("12", 1, DECIMAL4, 4), obj(Seq(2 -> string(utf8("x"))))))))
    Seq("unused", "a", "b", "c").permutations.zipWithIndex.foreach {
      case (keys, permutationIndex) =>
        Seq(Seq(0, 1), Seq(1, 0)).foreach { order =>
          val width = permutationIndex % 4 + 1
          val largeSize = permutationIndex % 2 == 0
          val child = obj(Seq(keys.indexOf("c") -> string(utf8("x"), longEncoding = true)),
            idSize = width, offsetSize = width, largeSize = largeSize)
          val elements = array(Seq(decimal("1200", 3, DECIMAL16, 16), child), width, largeSize)
          val value = obj(Seq(keys.indexOf("a") -> integer(1, INT8, 8),
            keys.indexOf("b") -> elements), width, width, largeSize, order)
          withClue(s"dictionary=${keys.mkString(",")} order=${order.mkString(",")}: ") {
            checkCanonical(new Variant(value, metadata(keys.map(utf8), width)),
              expectedValue, dictionary("a", "b", "c"))
          }
        }
    }
  }

  test("canonicalize_variant distinct values stay distinct") {
    // Values that differ, including float 1.0 vs double 1.0 and the string "1" vs binary "1", are
    // already canonical and must keep their own bytes.
    val differentValues = Seq(integer(1), integer(2), trueValue, nullValue,
      floating(0x3f800000L, FLOAT, 4), floating(0x3ff0000000000000L, DOUBLE, 8),
      string(utf8("1")), Array(primitiveHeader(BINARY)) ++ bytes(1, 0, 0, 0, 49),
      array(Seq(integer(1), integer(2))), array(Seq(integer(2), integer(1))))
    val differentObjects = Seq("a", "b").map { key =>
      new Variant(obj(Seq(0 -> integer(1))), dictionary(key))
    }
    val inputs = differentValues.map(value => new Variant(value, emptyMetadata)) ++ differentObjects
    val encodings = inputs.map(input => (input.getValue.toSeq, input.getMetadata.toSeq))
    assert(encodings.distinct.size == encodings.size)
    inputs.foreach(input => checkCanonical(input, input.getValue, input.getMetadata))
  }

  test("canonicalize_variant trailing bytes and skipped dictionary bytes") {
    // Bytes after the value or after the dictionary keys are dropped.
    checkCanonicalKeyless(integer(1) ++ bytes(0, 0), integer(1))
    checkCanonical(new Variant(integer(1), emptyMetadata ++ bytes(0, 0)), integer(1))
    // An unused key that is not valid UTF-8 is dropped like any other unused key.
    checkCanonical(new Variant(integer(1), metadata(Seq(bytes(0xff)))), integer(1))
    // The first dictionary offset skips a leading byte, so the key is "a" and not "xa".
    checkCanonical(new Variant(obj(Seq(0 -> integer(1))), bytes(VERSION, 1, 1, 2, 120, 97)),
      obj(Seq(0 -> integer(1))), dictionary("a"))
  }

  test("canonicalize_variant padded and shared payloads become contiguous") {
    // An unused byte after the only element or field.
    val paddedArray = bytes(arrayHeader(false, 1), 1, 0, 3) ++ integer(1) ++ bytes(0)
    checkCanonicalKeyless(paddedArray, array(Seq(integer(1))))
    val paddedObject = bytes(objectHeader(false, 1, 1), 1, 0, 0, 3) ++ integer(1) ++ bytes(0)
    checkCanonical(new Variant(paddedObject, dictionary("a")),
      obj(Seq(0 -> integer(1))), dictionary("a"))
    // Two fields or two elements whose offsets point at one payload each get their own copy.
    val sharedFields = bytes(objectHeader(false, 1, 1), 2, 0, 1, 0, 0, 2) ++ integer(7)
    checkCanonical(new Variant(sharedFields, dictionary("a", "b")),
      obj(Seq(0 -> integer(7), 1 -> integer(7))), dictionary("a", "b"))
    val sharedElements = bytes(arrayHeader(false, 1), 2, 0, 0, 2) ++ integer(7)
    checkCanonicalKeyless(sharedElements, array(Seq(integer(7), integer(7))))
  }

  test("canonicalize_variant containers with a wrong declared data size are rebuilt") {
    // The final offset declares more or fewer data bytes than the children occupy. The rebuild
    // reads every child through its own offset, so it succeeds when those are in bounds.
    val overLongArray = bytes(arrayHeader(false, 1), 1, 0, 100) ++ integer(1)
    val overLongObject = bytes(objectHeader(false, 1, 1), 1, 0, 0, 100) ++ integer(1)
    val shortObject = bytes(objectHeader(false, 1, 1), 1, 0, 0, 1) ++ integer(1)
    val expectedObject = obj(Seq(0 -> integer(1)))
    checkCanonicalKeyless(overLongArray, array(Seq(integer(1))))
    checkCanonicalKeyless(array(Seq(overLongArray)), array(Seq(array(Seq(integer(1))))))
    Seq(overLongObject, shortObject).foreach { input =>
      checkCanonical(new Variant(input, dictionary("a")), expectedObject, dictionary("a"))
      checkCanonical(new Variant(array(Seq(input)), dictionary("a")),
        array(Seq(expectedObject)), dictionary("a"))
    }
  }

  test("canonicalize_variant metadata offset width follows the key count") {
    // 256 keys with 255 key bytes in total: the key count, not the key bytes, needs 2-byte offsets.
    val keys = Array.emptyByteArray +: (1 to 255).map(index => bytes(index))
    val fields = keys.indices.map(index => index -> nullValue)
    val expectedMetadata = metadata(keys, 2)
    val expectedObject = obj(fields, offsetSize = 2, largeSize = true)
    checkCanonical(new Variant(obj(fields, 4, 4, largeSize = true), metadata(keys, 4)),
      expectedObject, expectedMetadata)
    checkCanonical(new Variant(expectedObject, expectedMetadata), expectedObject, expectedMetadata)
  }

  test("canonicalize_variant nested empty containers are kept") {
    val nested = obj(Seq(0 -> array(Seq(obj(Seq.empty), array(Seq.empty)))))
    checkCanonical(new Variant(nested, dictionary("a")), nested, dictionary("a"))
  }

  test("canonicalize_variant keeps strings and keys that are not valid UTF-8") {
    def repeated(length: Int): Array[Byte] = Array.fill[Byte](length)(0xff.toByte)

    // Strings are copied byte for byte and choose their header by byte length.
    Seq(bytes(0xff), bytes(97, 0xff, 98), bytes(0x80), bytes(0xc0, 0xaf), bytes(0xed, 0xa0, 0x80),
      bytes(0xe2, 0x82), repeated(22), repeated(63), repeated(64), repeated(256)).foreach {
      payload =>
        val expected = string(payload, longEncoding = payload.length > MAX_SHORT_STR_SIZE)
        checkCanonicalKeyless(string(payload, longEncoding = true), expected)
        checkCanonicalKeyless(expected, expected)
    }
    // Payloads that would all decode to U+FFFD stay three different strings.
    Seq(bytes(0xfe), bytes(0xff), bytes(0xef, 0xbf, 0xbd)).foreach { payload =>
      checkCanonicalKeyless(
        array(Seq(string(payload, longEncoding = true), integer(1, INT8, 8))),
        array(Seq(string(payload), integer(1))))
    }

    // Keys are ordered by their bytes: F0 61 sorts before F5.
    val firstKey = bytes(0xf0, 97)
    val secondKey = bytes(0xf5)
    checkCanonical(
      new Variant(obj(Seq(1 -> integer(1), 0 -> integer(2)), physicalOrder = Seq(1, 0)),
        metadata(Seq(secondKey, firstKey))),
      obj(Seq(0 -> integer(1), 1 -> integer(2))), metadata(Seq(firstKey, secondKey)))
    Seq(86, 255, 256).foreach { length =>
      val value = obj(Seq(0 -> integer(1)))
      checkCanonical(new Variant(value, metadata(Seq(repeated(length)), 4)), value,
        metadata(Seq(repeated(length)), if (length <= U8_MAX) 1 else 2))
    }
    // Keys that would all decode to U+FFFD stay three different keys, sorted by their bytes.
    val keys = Seq(bytes(0xfe), bytes(0xff), bytes(0xef, 0xbf, 0xbd))
    val expectedMetadata = metadata(Seq(keys(2), keys(0), keys(1)))
    checkCanonical(
      new Variant(array(Seq(obj(Seq(0 -> integer(1))), obj(Seq(1 -> integer(2))),
        obj(Seq(2 -> integer(3))))), metadata(keys)),
      array(Seq(obj(Seq(1 -> integer(1))), obj(Seq(2 -> integer(2))), obj(Seq(0 -> integer(3))))),
      expectedMetadata)
    checkCanonical(
      new Variant(obj(Seq(2 -> integer(3), 0 -> integer(1), 1 -> integer(2)),
        physicalOrder = Seq(1, 2, 0)), metadata(keys)),
      obj(Seq(0 -> integer(3), 1 -> integer(1), 2 -> integer(2))), expectedMetadata)
    // Identical keys share one id across objects.
    checkCanonical(
      new Variant(array(Seq(obj(Seq(0 -> integer(1))), obj(Seq(1 -> integer(2))))),
        metadata(Seq(repeated(1), repeated(1)))),
      array(Seq(obj(Seq(0 -> integer(1))), obj(Seq(0 -> integer(2))))),
      metadata(Seq(repeated(1))))
  }

  test("canonicalize_variant malformed input") {
    val malformed: Seq[(Array[Byte], Array[Byte])] = Seq(
      // Scalars shorter than their header announces.
      bytes(primitiveHeader(INT8), 0) -> emptyMetadata,
      bytes(primitiveHeader(INT8), 1) -> emptyMetadata,
      bytes(shortStrHeader(2), 97) -> emptyMetadata,
      bytes(primitiveHeader(LONG_STR), 2, 0, 0, 0, 97) -> metadata(Seq.empty, 2),
      bytes(primitiveHeader(DECIMAL16), 0) -> emptyMetadata,
      // A length that does not fit in a signed 32-bit integer.
      bytes(primitiveHeader(BINARY), 0xfc, 0xff, 0xff, 0xff) -> emptyMetadata,
      bytes(primitiveHeader(LONG_STR), 0xfc, 0xff, 0xff, 0xff) -> emptyMetadata,
      // Decimal scale 39, and ten digits in a DECIMAL4.
      decimal("1", 39, DECIMAL16, 16) -> emptyMetadata,
      decimal("1000000000", 0, DECIMAL4, 4) -> emptyMetadata,
      // Containers whose child is truncated, uses a key the dictionary lacks, or lies outside the
      // value, and containers whose offset or field count does not fit in a signed 32-bit integer.
      array(Seq(bytes(primitiveHeader(INT8), 0))) -> emptyMetadata,
      obj(Seq(0 -> nullValue)) -> emptyMetadata,
      bytes(arrayHeader(false, 1), 1, 5, 6, 0) -> emptyMetadata,
      bytes(arrayHeader(false, 4), 1, 0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0) -> emptyMetadata,
      bytes(objectHeader(true, 2, 2), 0xff, 0xff, 0xff, 0xff) -> emptyMetadata,
      // Metadata that is truncated, declares a key without offsets or more key bytes than it has,
      // has decreasing offsets, or declares a dictionary larger than itself.
      integer(1) -> bytes(1),
      trueValue -> bytes(VERSION, 1, 0),
      obj(Seq(0 -> nullValue)) -> bytes(1, 1, 0),
      obj(Seq(0 -> nullValue)) -> bytes(1, 1, 0, 2),
      obj(Seq(0 -> nullValue)) -> bytes(1, 1, 0, 2, 97),
      obj(Seq(0 -> nullValue, 1 -> nullValue)) -> bytes(1, 2, 0, 2, 1, 97, 98),
      integer(1) -> bytes(0x41, 0, 4),
      integer(1) -> bytes(0xc1, 0xff, 0xff, 0xff, 0xff)) ++
      // Dictionary offsets [0, 2, 1, 3] decrease and [0, 4, 2, 3] exceed the last offset.
      // [0, 4, 4, 3] would reach the key comparison with an out-of-range slice if the bound were
      // not checked.
      Seq(bytes(VERSION, 3, 0, 2, 1, 3), bytes(VERSION, 3, 0, 4, 2, 3),
        bytes(VERSION, 3, 0, 4, 4, 3)).map { offsets =>
        obj(Seq(0 -> integer(1), 1 -> integer(2), 2 -> integer(3))) -> (offsets ++ utf8("abc"))
      }
    malformed.zipWithIndex.foreach { case ((value, dictionaryBytes), index) =>
      withClue(s"malformed case $index: ") {
        checkCanonicalError(value, dictionaryBytes, "MALFORMED_VARIANT")
      }
    }
  }

  test("canonicalize_variant duplicate keys") {
    // Both fields reference the dictionary key "a".
    checkCanonicalError(obj(Seq(0 -> integer(1), 0 -> integer(2))), dictionary("a"),
      "VARIANT_DUPLICATE_KEY", Map("key" -> "a"))
    // Two dictionary entries with the same name collide as well, whether or not the rebuild has to
    // sort the fields.
    Seq(Seq(0, 2, 1), Seq(1, 0, 2)).foreach { ids =>
      checkCanonicalError(
        obj(ids.zipWithIndex.map { case (id, index) => id -> integer(index + 1) }),
        dictionary("a", "b", "a"), "VARIANT_DUPLICATE_KEY", Map("key" -> "a"))
    }
  }

  test("canonicalize_variant size limit") {
    // Three elements share a 6 MiB string; writing each payload exceeds the 16 MiB limit.
    val payload = Array[Byte](primitiveHeader(LONG_STR), 0, 0, 0x60, 0) ++
      Array.fill[Byte](0x600000)('a'.toByte)
    val value = Array[Byte](arrayHeader(false, 4), 3) ++ Array.fill[Byte](12)(0) ++
      Array[Byte](5, 0, 0x60, 0) ++ payload
    checkErrorInExpression[SparkRuntimeException](
      CanonicalizeVariant(BoundReference(0, VariantType, nullable = true)),
      InternalRow(new VariantVal(value, Array[Byte](VERSION, 0, 0))),
      "VARIANT_CONSTRUCTOR_SIZE_LIMIT",
      Map("sizeLimit" -> "16 MiB"))
  }

  test("canonicalize_variant size limit on nested shared payloads") {
    val nested = (0 until 60).foldLeft(Array[Byte](primitiveHeader(INT1), 1)) { (child, _) =>
      Array[Byte](arrayHeader(false, 4), 2) ++ Array.fill[Byte](8)(0) ++
        Array[Byte](child.length.toByte, (child.length >> 8).toByte, 0, 0) ++ child
    }
    checkErrorInExpression[SparkRuntimeException](
      CanonicalizeVariant(BoundReference(0, VariantType, nullable = true)),
      InternalRow(new VariantVal(nested, Array[Byte](VERSION, 0, 0))),
      "VARIANT_CONSTRUCTOR_SIZE_LIMIT",
      Map("sizeLimit" -> "16 MiB"))
  }

  test("canonicalize_variant unsupported primitive types") {
    // Both 17 and the largest primitive type id are unsupported. A non-minimal metadata width
    // forces a rebuild before the unknown type is read; the error is the same either way.
    for (typeInfo <- Seq(17, TYPE_INFO_MASK); offsetSize <- Seq(1, 2)) {
      val unknown = bytes(primitiveHeader(typeInfo))
      val inputs = Seq(
        ("root", unknown, metadata(Seq.empty, offsetSize)),
        ("array", array(Seq(integer(1), unknown)), metadata(Seq.empty, offsetSize)),
        ("object", obj(Seq(0 -> integer(1), 1 -> unknown)),
          metadata(Seq(utf8("a"), utf8("b")), offsetSize)))
      inputs.foreach { case (name, value, dictionaryBytes) =>
        withClue(s"$name, typeInfo=$typeInfo, offsetSize=$offsetSize: ") {
          checkCanonicalError(value, dictionaryBytes, "UNKNOWN_PRIMITIVE_TYPE_IN_VARIANT",
            Map("id" -> typeInfo.toString))
        }
      }
    }
  }

  test("canonicalize_variant error precedence with two defects") {
    val unknown = bytes(primitiveHeader(17))
    val truncatedInt8 = bytes(primitiveHeader(INT8), 0)
    val unknownType = Map("id" -> "17")
    // The metadata is canonical, so the array is checked in element order and its first defect
    // is reported.
    checkCanonicalError(array(Seq(unknown, truncatedInt8)), emptyMetadata,
      "UNKNOWN_PRIMITIVE_TYPE_IN_VARIANT", unknownType)
    // For the same reason the unknown type is reported before the later field id that the
    // dictionary lacks.
    checkCanonicalError(array(Seq(unknown, obj(Seq(0 -> nullValue)))), emptyMetadata,
      "UNKNOWN_PRIMITIVE_TYPE_IN_VARIANT", unknownType)
    // A non-minimal metadata width forces a rebuild, which checks the field ids of every object
    // before it decodes a scalar, so the missing field id is reported instead.
    checkCanonicalError(array(Seq(unknown, obj(Seq(0 -> nullValue)))), metadata(Seq.empty, 2),
      "MALFORMED_VARIANT")
    // A duplicate key in the first element is reported before the truncated second element.
    checkCanonicalError(
      array(Seq(obj(Seq(0 -> integer(1), 0 -> integer(2))), truncatedInt8)), dictionary("a"),
      "VARIANT_DUPLICATE_KEY", Map("key" -> "a"))
    // Fields are rebuilt in key order ("a" before "b"), so the error of "a" wins.
    checkCanonicalError(obj(Seq(0 -> truncatedInt8, 1 -> unknown)), dictionary("b", "a"),
      "UNKNOWN_PRIMITIVE_TYPE_IN_VARIANT", unknownType)
  }

  test("variant_delete") {
    def checkDelete(input: String, paths: Seq[String], expected: String): Unit = {
      val pathLits: Seq[Expression] = paths.map(p => Literal.create(p, StringType))
      val expr = VariantDelete(Literal(parseJson(input)) +: pathLits)
      checkEvaluation(
        ResolveTimeZone.resolveTimeZones(Cast(expr, StringType)),
        expected)
    }

    checkDelete("""{"a": 1, "b": 2}""", Seq("$.a"), """{"b":2}""")
    checkDelete("""{"a": 1, "b": 2, "c": 3}""", Seq("$.a", "$.c"), """{"b":2}""")
    checkDelete("""{"a": 1}""", Seq("$.missing"), """{"a":1}""")
    checkDelete("[1, 2, 3]", Seq("$[1]"), "[1,3]")
    checkDelete("[1, 2, 3]", Seq("$[10]"), "[1,2,3]")

    // Cascading deletes propagate state across paths.
    checkDelete("[1, 2, 3]", Seq("$[0]", "$[0]", "$[0]"), "[]")
    checkDelete("""{"a":[1,2,3]}""", Seq("$.a[0]", "$.a[0]", "$.a[0]"), """{"a":[]}""")

    checkDelete("""{"a": {"b": 1, "c": 2}}""", Seq("$.a.b"), """{"a":{"c":2}}""")
    checkDelete("""[{"b": 1, "c": 2}]""", Seq("$[0].b"), """[{"c":2}]""")

    // Empty containers are preserved; the parent is never collapsed to NULL.
    checkDelete("""{"a": 1}""", Seq("$.a"), "{}")
    checkDelete("[1]", Seq("$[0]"), "[]")
    checkDelete("""{"a": {"b": 1}}""", Seq("$.a.b"), """{"a":{}}""")
    checkDelete("""{"a": []}""", Seq("$.a[0]"), """{"a":[]}""")

    checkDelete(
      """{"a": {"b": {"c": {"d": 1}}}}""",
      Seq("$.a.b.c.d"),
      """{"a":{"b":{"c":{}}}}""")

    checkDelete("""{"a": [10, 20, 30]}""", Seq("$.a[1]"), """{"a":[10,30]}""")
    checkDelete(
      """{"a": [{"b": 1, "c": 2}, {"b": 3}]}""",
      Seq("$.a[0].b"),
      """{"a":[{"c":2},{"b":3}]}""")

    checkDelete("""{"a": 1, "b": 2}""", Seq("$['a']"), """{"b":2}""")
    checkDelete("""{"a": 1, "b": 2}""", Seq("""$["a"]"""), """{"b":2}""")

    // Pure deep-array nesting: only `ArrayIndexSegment`s, never visits the `OBJECT` branch.
    checkDelete("[[[1, 2, 3]]]", Seq("$[0][0][1]"), "[[[1,3]]]")
    checkDelete("[[10, 20], [30, 40]]", Seq("$[0][1]"), "[[10],[30,40]]")

    // All three key notations (`.k`, `['k']`, `["k"]`) alternating within a single path.
    checkDelete(
      """{"a": {"b": {"c": 1, "d": 2}}}""",
      Seq("""$['a'].b["c"]"""),
      """{"a":{"b":{"d":2}}}""")

    checkDelete("""{"": 1, "a": 2}""", Seq("$['']"), """{"a":2}""")
    checkDelete("""{"?": 1, "a": 2}""", Seq("$['?']"), """{"a":2}""")
    checkDelete(
      """{"key with spaces": 1, "a": 2}""", Seq("$['key with spaces']"), """{"a":2}""")
    checkDelete("""{"fb:testid": 1, "a": 2}""", Seq("$.fb:testid"), """{"a":2}""")
    // scalastyle:off nonascii
    def checkDeleteExpr(input: String, paths: Seq[Expression], expected: String): Unit = {
      val expr = VariantDelete(Literal(parseJson(input)) +: paths)
      checkEvaluation(ResolveTimeZone.resolveTimeZones(Cast(expr, StringType)), expected)
    }
    checkDeleteExpr("{\"a\uFFFD\": 1, \"b\": 2}", Seq(invalidUtf8PathLiteral), """{"b":2}""")
    checkDeleteExpr(
      "{\"a\uFFFD\": 1, \"b\uFFFD\": 2, \"c\uFFFD\": 3, \"d\": 4}",
      Seq(
        invalidUtf8PathLiteral,
        Literal(withInvalidUtf8("$['b", "']"), StringType),
        Literal(withInvalidUtf8("$['c", "']"), StringType)),
      """{"d":4}""")
    // scalastyle:on nonascii

    checkDelete("""{"a": 1, "b": 2}""", Seq(null, "$.a"), """{"b":2}""")

    // After a deletion empties the parent, a subsequent nested path is a silent no-op.
    checkDelete("""{"a": {"b": 1}}""", Seq("$.a", "$.a.b"), "{}")

    // Type mismatches between segment and value are silent no-ops.
    checkDelete("""{"a": 5}""", Seq("$.a.b"), """{"a":5}""")
    checkDelete("[1, 2, 3]", Seq("$.a"), "[1,2,3]")
    checkDelete("""{"a": 1}""", Seq("$[0]"), """{"a":1}""")

    // `[*]` removes the rest of the path from every element of the array. An element that the
    // rest of the path does not match is unchanged.
    checkDelete(
      """{"a": [{"x": 1, "y": 2}, {"y": 3}, 5]}""",
      Seq("$.a[*].x"),
      """{"a":[{"y":2},{"y":3},5]}""")
    checkDelete("[[1, 2], [3], 4, []]", Seq("$[*][0]"), "[[2],[],4,[]]")
    // A path that ends in `[*]` removes every element.
    checkDelete("""{"a": [1, 2], "b": 3}""", Seq("$.a[*]"), """{"a":[],"b":3}""")
    checkDelete("[1, 2]", Seq("$[*]"), "[]")
    // Several `[*]`.
    checkDelete(
      """{"a": [{"b": [{"x": 1, "y": 2}, 5]}, {"b": 6}, {"c": [{"x": 7}]}]}""",
      Seq("$.a[*].b[*].x"),
      """{"a":[{"b":[{"y":2},5]},{"b":6},{"c":[{"x":7}]}]}""")
    checkDelete("[[1, 2], [3], 4]", Seq("$[*][*]"), "[[],[],4]")
    // `[*]` on a value that is not an array, on a missing key or on an empty array is a no-op.
    checkDelete(
      """{"a": 5, "o": {"x": 1}}""",
      Seq("$.a[*]", "$.o[*]", "$.o[*].x", "$.m[*].x"),
      """{"a":5,"o":{"x":1}}""")
    checkDelete("""{"a": []}""", Seq("$.a[*].x"), """{"a":[]}""")
    // A later path sees the result of a path with `[*]`.
    checkDelete(
      """{"a": [{"x": 1, "y": 2}, {"x": 3, "y": 4}]}""",
      Seq("$.a[*].x", "$.a[0]"),
      """{"a":[{"y":4}]}""")
    // A key named `[*]` or `*` is an object key.
    checkDelete("""{"[*]": 1, "*": 2, "a": [3]}""", Seq("$['[*]']", "$.*"), """{"a":[3]}""")
    // Non-literal path.
    checkEvaluation(
      ResolveTimeZone.resolveTimeZones(Cast(
        VariantDelete(Seq(
          Literal(parseJson("""{"a": [{"x": 1, "y": 2}, {"y": 3}]}""")),
          BoundReference(0, StringType, nullable = true))),
        StringType)),
      """{"a":[{"y":2},{"y":3}]}""",
      InternalRow(UTF8String.fromString("$.a[*].x")))
    checkErrorInExpression[SparkRuntimeException](
      ResolveTimeZone.resolveTimeZones(
        VariantDelete(Seq(Literal(parseJson("""{"a": [1]}""")), Literal("$.a[*]b")))),
      "INVALID_VARIANT_PATH",
      Map("path" -> "$.a[*]b", "functionName" -> "`variant_delete`"))

    checkDelete("""{"a": 1, "b": 2}""", Seq[String](null), """{"a":1,"b":2}""")

    // All literal-NULL paths: `flatMap` leaves `pathArgs` empty; input is returned unchanged.
    checkDelete("""{"a": 1, "b": 2}""", Seq(null, null, null), """{"a":1,"b":2}""")

    checkDelete("""{"a": null, "b": 2}""", Seq("$.a"), """{"b":2}""")
    checkDelete("[null, 1, null]", Seq("$[0]"), "[1,null]")

    // Mixed literal + dynamic path exercises both `FoldableVariantPath` and `DynamicVariantPath`
    // arms of `eval` in a single call.
    val mixedLitDyn = VariantDelete(Seq(
      Literal(parseJson("""{"a": 1, "b": 2, "c": 3}""")),
      Literal("$.a"),
      BoundReference(0, StringType, nullable = true)))
    checkEvaluation(
      ResolveTimeZone.resolveTimeZones(Cast(mixedLitDyn, StringType)),
      """{"b":2}""",
      InternalRow(UTF8String.fromString("$.c")))

    checkEvaluation(
      ResolveTimeZone.resolveTimeZones(
        Cast(VariantDelete(Seq(Literal.create(null, VariantType), Literal("$.a"))), StringType)),
      null)

    checkErrorInExpression[SparkRuntimeException](
      ResolveTimeZone.resolveTimeZones(
        VariantDelete(Seq(Literal(parseJson("""{"a": 1}""")), Literal("$")))),
      "INVALID_VARIANT_PATH",
      Map("path" -> "$", "functionName" -> "`variant_delete`"))

    checkErrorInExpression[SparkRuntimeException](
      ResolveTimeZone.resolveTimeZones(
        VariantDelete(Seq(Literal(parseJson("""{"a": 1}""")), Literal(".a")))),
      "INVALID_VARIANT_PATH",
      Map("path" -> ".a", "functionName" -> "`variant_delete`"))

    checkErrorInExpression[SparkRuntimeException](
      ResolveTimeZone.resolveTimeZones(
        VariantDelete(Seq(Literal(parseJson("""{"a": 1}""")), Literal("""$['a\']""")))),
      "INVALID_VARIANT_PATH",
      Map("path" -> """$['a\']""", "functionName" -> "`variant_delete`"))

    checkErrorInExpression[SparkRuntimeException](
      ResolveTimeZone.resolveTimeZones(
        VariantDelete(Seq(Literal(parseJson("""{"a": 1}""")), Literal("""$["a\"]""")))),
      "INVALID_VARIANT_PATH",
      Map("path" -> """$["a\"]""", "functionName" -> "`variant_delete`"))

    for (path <- Seq("$[2147483648]", "$[4294967296]")) {
      checkErrorInExpression[SparkRuntimeException](
        ResolveTimeZone.resolveTimeZones(
          VariantDelete(Seq(Literal(parseJson("[1, 2, 3]")), Literal(path)))),
        "INVALID_VARIANT_PATH",
        Map("path" -> path, "functionName" -> "`variant_delete`"))
    }
    // scalastyle:off nonascii
    checkErrorInExpression[SparkRuntimeException](
      VariantDelete(Seq(
        Literal(parseJson("""{"a": 1}""")), Literal(malformedInvalidUtf8Path, StringType))),
      "INVALID_VARIANT_PATH",
      Map("path" -> "$['a\uFFFD", "functionName" -> "`variant_delete`"))
    // scalastyle:on nonascii

    val noPaths = VariantDelete(Seq(Literal(parseJson("""{"a": 1}"""))))
    intercept[org.apache.spark.sql.AnalysisException] {
      noPaths.checkInputDataTypes()
    }
  }

  test("variant_insert") {
    def checkInsert(input: String, path: String, value: Expression, expected: String): Unit = {
      Seq(true, false).foreach { failOnError =>
        val expr = VariantInsert(
          Literal(parseJson(input)), Literal.create(path, StringType), value, failOnError)
        checkEvaluation(
          ResolveTimeZone.resolveTimeZones(Cast(expr, StringType)),
          expected)
      }
    }

    // A recoverable error: `variant_insert` throws, but `try_variant_insert` returns NULL.
    def checkInsertRecoverableError(
        input: String,
        path: String,
        value: Expression,
        condition: String,
        parameters: Map[String, String]): Unit = {
      checkErrorInExpression[SparkRuntimeException](
        VariantInsert(Literal(parseJson(input)), Literal.create(path, StringType), value),
        condition,
        parameters)
      checkEvaluation(
        VariantInsert(
          Literal(parseJson(input)), Literal.create(path, StringType), value, failOnError = false),
        null)
    }

    // An unrecoverable error (a malformed path or a size overflow): both functions throw, and only
    // the `functionName` in the error message differs.
    def checkInsertUnrecoverableError(
        input: String,
        path: String,
        value: Expression,
        condition: String,
        parameters: String => Map[String, String]): Unit = {
      Seq("variant_insert" -> true, "try_variant_insert" -> false).foreach {
        case (name, failOnError) =>
          checkErrorInExpression[SparkRuntimeException](
            VariantInsert(
              Literal(parseJson(input)), Literal.create(path, StringType), value, failOnError),
            condition,
            parameters(name))
      }
    }

    // Object inserts.
    checkInsert("""{"a": 1}""", "$.b", Literal(2), """{"a":1,"b":2}""")
    checkInsert("{}", "$.a", Literal(1), """{"a":1}""")
    checkInsert("""{"a": {"b": 1}}""", "$.a.c", Literal(3), """{"a":{"b":1,"c":3}}""")

    // Missing intermediate keys are created; the next segment's kind picks the container.
    checkInsert("{}", "$.a.b.c", Literal(99), """{"a":{"b":{"c":99}}}""")
    checkInsert("{}", "$.a[0]", Literal(1), """{"a":[1]}""")

    // Array inserts shift existing elements right.
    checkInsert("""["a","b","c"]""", "$[1]", Literal("z"), """["a","z","b","c"]""")
    checkInsert("""["a","b","c"]""", "$[0]", Literal("z"), """["z","a","b","c"]""")
    checkInsert("""["a","b","c"]""", "$[3]", Literal("z"), """["a","b","c","z"]""")
    checkInsert("""["a","b"]""", "$[5]", Literal("z"), """["a","b",null,null,null,"z"]""")

    // A missing intermediate created as an array is also padded with nulls up to the index.
    checkInsert("""{"a": []}""", "$.a[2].b", Literal(1), """{"a":[null,null,{"b":1}]}""")
    checkInsert("""{"a": [1, 2]}""", "$.a[3].b", Literal(2), """{"a":[1,2,null,{"b":2}]}""")
    checkInsert("{}", "$.a[2]", Literal(1), """{"a":[null,null,1]}""")
    checkInsert("{}", "$.a[2].b", Literal(1), """{"a":[null,null,{"b":1}]}""")

    // Descending through an existing container, then inserting into it.
    checkInsert("""[{"a": 1}]""", "$[0].b", Literal(2), """[{"a":1,"b":2}]""")
    checkInsert("""[{"x": 0}, {"a": 1}]""", "$[1].b", Literal(2), """[{"x":0},{"a":1,"b":2}]""")
    checkInsert("""{"a": [1, 2, 3]}""", "$.a[1]", Literal(9), """{"a":[1,9,2,3]}""")

    // Bracket and dot notations are interchangeable: `['k']`, `["k"]`, and `.k` in one path.
    checkInsert(
      """{"a": {"b": {}}}""", """$['a'].b["c"]""", Literal(1), """{"a":{"b":{"c":1}}}""")

    // Special / edge-case keys.
    checkInsert("""{"a": 1}""", "$['']", Literal(2), """{"":2,"a":1}""")
    checkInsert("""{"a": 1}""", "$['?']", Literal(2), """{"?":2,"a":1}""")
    Seq("uD800", "uDC00").foreach { escape =>
      checkInsert(
        """{"?":1}""", "$['\\" + escape + "']", Literal(2),
        "{\"?\":1,\"\\\\" + escape + "\":2}")
    }
    checkInsert(
      """{"a": 1}""", "$['key with spaces']", Literal(2), """{"a":1,"key with spaces":2}""")
    checkInsert("""{"a": 1}""", "$.fb:testid", Literal(2), """{"a":1,"fb:testid":2}""")
    // scalastyle:off nonascii
    def checkInsertExpr(input: String, path: Expression, value: Expression, expected: String)
        : Unit = {
      Seq(true, false).foreach { failOnError =>
        val expr = VariantInsert(Literal(parseJson(input)), path, value, failOnError)
        checkEvaluation(ResolveTimeZone.resolveTimeZones(Cast(expr, StringType)), expected)
      }
    }
    checkInsertExpr(
      """{"b": 1}""", invalidUtf8PathLiteral, Literal(2), "{\"a\uFFFD\":2,\"b\":1}")
    // scalastyle:on nonascii

    // Insert a variant null (the JSON null literal) vs. a verbatim string vs. structured JSON.
    checkInsert("""{"a": 1}""", "$.b", Literal(parseJson("null")), """{"a":1,"b":null}""")
    checkInsert("{}", "$.a", Literal("""{"x":1}"""), """{"a":"{\"x\":1}"}""")
    checkInsert("{}", "$.a", Literal(parseJson("""{"x":1}""")), """{"a":{"x":1}}""")

    // Values of various castable types exercise the corresponding `castToVariant` branches.
    checkInsert("{}", "$.a", Literal(true), """{"a":true}""")
    checkInsert("{}", "$.a", Literal(7L), """{"a":7}""")
    checkInsert("{}", "$.a", Literal(2.5), """{"a":2.5}""")
    checkInsert(
      "{}", "$.a", Literal.create(Array(1, 2, 3), ArrayType(IntegerType)), """{"a":[1,2,3]}""")

    Seq(true, false).foreach { failOnError =>
      checkEvaluation(
        VariantInsert(Literal.create(null, VariantType), Literal("$.a"), Literal(1), failOnError),
        null)
    }
    checkInsert("""{"a": 1}""", null, Literal(1), null)
    checkInsert("""{"a": 1}""", "$.b", Literal.create(null, VariantType), null)
    checkInsert("""{"a": 1}""", "$.b", Literal.create(null, NullType), null)

    Seq(true, false).foreach { failOnError =>
      val dynamic = VariantInsert(
        Literal(parseJson("""{"a": 1}""")),
        BoundReference(0, StringType, nullable = true),
        Literal(2),
        failOnError)
      checkEvaluation(
        ResolveTimeZone.resolveTimeZones(Cast(dynamic, StringType)),
        """{"a":1,"b":2}""",
        InternalRow(UTF8String.fromString("$.b")))
    }

    // Recoverable errors: `variant_insert` throws; `try_variant_insert` returns NULL. A duplicate
    // key and every shape of path type mismatch are all recoverable.
    checkInsertRecoverableError("""{"a": 1}""", "$.a", Literal(2),
      "VARIANT_DUPLICATE_KEY",
      Map("key" -> "a"))
    checkInsertRecoverableError("""{"a": 1}""", "$.a.b", Literal(2),
      "VARIANT_PATH_TYPE_MISMATCH",
      Map("path" -> "$.a.b", "failedAt" -> "$.a", "functionName" -> "`variant_insert`"))
    checkInsertRecoverableError("""{"a": 1}""", "$[0]", Literal(2),
      "VARIANT_PATH_TYPE_MISMATCH",
      Map("path" -> "$[0]", "failedAt" -> "$", "functionName" -> "`variant_insert`"))
    checkInsertRecoverableError("""{"a": [1, 2]}""", "$.a.b", Literal(2),
      "VARIANT_PATH_TYPE_MISMATCH",
      Map("path" -> "$.a.b", "failedAt" -> "$.a", "functionName" -> "`variant_insert`"))
    checkInsertRecoverableError("""{"a": 5}""", "$.a[0]", Literal(2),
      "VARIANT_PATH_TYPE_MISMATCH",
      Map("path" -> "$.a[0]", "failedAt" -> "$.a", "functionName" -> "`variant_insert`"))
    checkInsertRecoverableError("5", "$.a", Literal(2),
      "VARIANT_PATH_TYPE_MISMATCH",
      Map("path" -> "$.a", "failedAt" -> "$", "functionName" -> "`variant_insert`"))
    checkInsertRecoverableError("""{"a.b": 5}""", """$['a.b'].c""", Literal(2),
      "VARIANT_PATH_TYPE_MISMATCH",
      Map("path" -> "$['a.b'].c", "failedAt" -> "$['a.b']", "functionName" -> "`variant_insert`"))
    checkInsertRecoverableError("""{"a.'b": 5}""", """$["a.'b"].c""", Literal(2),
      "VARIANT_PATH_TYPE_MISMATCH",
      Map("path" -> "$[\"a.'b\"].c", "failedAt" -> "$[\"a.'b\"]",
        "functionName" -> "`variant_insert`"))
    checkInsertRecoverableError("""{"a.'\"b": 5}""", """$['a.\'"b'].c""", Literal(2),
      "VARIANT_PATH_TYPE_MISMATCH",
      Map(
        "path" -> """$['a.\'"b'].c""",
        "failedAt" -> """$["a.'\"b"]""",
        "functionName" -> "`variant_insert`"))
    checkInsertRecoverableError("""{"a.\\nb": 5}""", """$['a.\\nb'].c""", Literal(2),
      "VARIANT_PATH_TYPE_MISMATCH",
      Map(
        "path" -> """$['a.\\nb'].c""",
        "failedAt" -> """$['a.\\nb']""",
        "functionName" -> "`variant_insert`"))
    Seq('\b' -> "\\b", '\f' -> "\\f", '\n' -> "\\n", '\r' -> "\\r", '\t' -> "\\t",
      1.toChar -> ("\\" + "u0001")).foreach { case (control, escape) =>
      val prefix = s"$$['a.${escape}b']"
      checkInsertRecoverableError(s"""{"a.${escape}b":5}""", prefix + ".c", Literal(2),
        "VARIANT_PATH_TYPE_MISMATCH",
        Map("path" -> (prefix + ".c"), "failedAt" -> prefix,
          "functionName" -> "`variant_insert`"))
      assert(VariantPathParser.parse(prefix, legacyPathBackslashAsLiteral = false).get
        .sameElements(Array(ObjectExtraction(s"a.${control}b"))))
    }

    // Structs and maps are rejected at analysis.
    Seq(
      Literal.create(null, MapType(StringType, IntegerType)),
      Literal.create(null, StructType(Seq(StructField("x", IntegerType))))
    ).foreach { v =>
      Seq(true, false).foreach { failOnError =>
        assert(
          VariantInsert(Literal(parseJson("{}")), Literal("$.a"), v, failOnError)
            .checkInputDataTypes().isFailure)
      }
    }

    // Unrecoverable errors: both functions throw.
    checkInsertUnrecoverableError("{}", "$", Literal(1),
      "INVALID_VARIANT_PATH",
      name => Map("path" -> "$", "functionName" -> s"`$name`"))
    checkInsertUnrecoverableError("{}", "abc", Literal(1),
      "INVALID_VARIANT_PATH",
      name => Map("path" -> "abc", "functionName" -> s"`$name`"))
    checkInsertUnrecoverableError("{}", """$['a\']""", Literal(1),
      "INVALID_VARIANT_PATH",
      name => Map("path" -> """$['a\']""", "functionName" -> s"`$name`"))
    checkInsertUnrecoverableError("{}", """$["a\"]""", Literal(1),
      "INVALID_VARIANT_PATH",
      name => Map("path" -> """$["a\"]""", "functionName" -> s"`$name`"))

    Seq("variant_insert" -> true, "try_variant_insert" -> false).foreach {
      case (name, failOnError) =>
        checkErrorInExpression[SparkRuntimeException](
          VariantInsert(BoundReference(0, VariantType, nullable = true),
            Literal.create("abc", StringType), Literal(1), failOnError),
          InternalRow(null),
          "INVALID_VARIANT_PATH",
          Map("path" -> "abc", "functionName" -> s"`$name`"))
        // scalastyle:off nonascii
        checkErrorInExpression[SparkRuntimeException](
          VariantInsert(Literal(parseJson("{}")), Literal(malformedInvalidUtf8Path, StringType),
            Literal(1), failOnError),
          "INVALID_VARIANT_PATH",
          Map("path" -> "$['a\uFFFD", "functionName" -> s"`$name`"))
        // scalastyle:on nonascii
    }

    val tooBig = "x".repeat(16 * 1024 * 1024)
    checkInsertUnrecoverableError("{}", "$.a[2000000000]", Literal(1),
      "VARIANT_SIZE_LIMIT",
      name => Map("sizeLimit" -> "16.0 MiB", "functionName" -> s"`$name`"))
    checkInsertUnrecoverableError("{}", "$.a", Literal(tooBig),
      "VARIANT_SIZE_LIMIT",
      name => Map("sizeLimit" -> "16.0 MiB", "functionName" -> s"`$name`"))
  }

  test("variant_set") {
    def checkSet(
        input: String,
        path: String,
        value: Expression,
        expected: String,
        createIfMissing: Boolean = true): Unit = {
      // On success `variant_set` and `try_variant_set` behave identically.
      Seq(true, false).foreach { failOnError =>
        val expr = VariantSet(
          Literal(parseJson(input)),
          Literal.create(path, StringType),
          value,
          Literal(createIfMissing),
          failOnError)
        checkEvaluation(
          ResolveTimeZone.resolveTimeZones(Cast(expr, StringType)),
          expected)
      }
    }

    // A recoverable error: `variant_set` throws, but `try_variant_set` returns NULL.
    def checkSetRecoverableError(
        input: String,
        path: String,
        value: Expression,
        condition: String,
        parameters: Map[String, String],
        createIfMissing: Boolean = true): Unit = {
      checkErrorInExpression[SparkRuntimeException](
        VariantSet(Literal(parseJson(input)), Literal.create(path, StringType), value,
          Literal(createIfMissing)),
        condition,
        parameters)
      checkEvaluation(
        VariantSet(Literal(parseJson(input)), Literal.create(path, StringType), value,
          Literal(createIfMissing), failOnError = false),
        null)
    }

    // An unrecoverable error (a malformed path or a size overflow): both functions throw, and only
    // the `functionName` in the error message differs.
    def checkSetUnrecoverableError(
        input: String,
        path: String,
        value: Expression,
        condition: String,
        parameters: String => Map[String, String]): Unit = {
      Seq("variant_set" -> true, "try_variant_set" -> false).foreach {
        case (name, failOnError) =>
          checkErrorInExpression[SparkRuntimeException](
            VariantSet(Literal(parseJson(input)), Literal.create(path, StringType), value,
              Literal(true), failOnError),
            condition,
            parameters(name))
      }
    }

    // Object sets: replace an existing key, or add a missing one.
    checkSet("""{"a": 1}""", "$.a", Literal(2), """{"a":2}""")
    checkSet("""{"a": 1}""", "$.b", Literal(3), """{"a":1,"b":3}""")
    checkSet("""{"a": {"b": 1}}""", "$.a.b", Literal(9), """{"a":{"b":9}}""")
    Seq("uD800", "uDC00").foreach { escape =>
      checkSet(
        """{"?":1}""", "$['\\" + escape + "']", Literal(2),
        "{\"?\":1,\"\\\\" + escape + "\":2}")
    }

    // Missing intermediate keys are created when create_if_missing is true.
    checkSet("{}", "$.a.b", Literal(1), """{"a":{"b":1}}""")
    checkSet("{}", "$.a[0]", Literal(1), """{"a":[1]}""")

    // Array sets replace the element at the index (no shifting).
    checkSet("""["a","b","c"]""", "$[1]", Literal("z"), """["a","z","c"]""")
    // N == length appends; N > length pads with variant nulls.
    checkSet("""["a","b","c"]""", "$[3]", Literal("z"), """["a","b","c","z"]""")
    checkSet("""["a","b"]""", "$[5]", Literal("z"), """["a","b",null,null,null,"z"]""")
    checkSet("""{"a": [1, 2, 3]}""", "$.a[1]", Literal(9), """{"a":[1,9,3]}""")

    // Array index as an intermediate segment.
    checkSet("""[{"a": 1}]""", "$[0].b", Literal(2), """[{"a":1,"b":2}]""")
    checkSet("""[{"a": 1}]""", "$[0].a", Literal(9), """[{"a":9}]""")
    checkSet("""{"a": [1, 2]}""", "$.a[3].b", Literal(9), """{"a":[1,2,null,{"b":9}]}""")
    // A missing intermediate array is created and padded with variant nulls up to the index.
    checkSet("{}", "$.a[2]", Literal(1), """{"a":[null,null,1]}""")

    // scalastyle:off nonascii
    // Non-ASCII (multi-byte UTF-8).
    checkSet("""{"你好": 1}""", """$['你好']""", Literal(2), """{"你好":2}""")
    checkSet("""{"a": 1}""", """$['世界']""", Literal(2), """{"a":1,"世界":2}""")
    checkSet("{}", """$['café']['über']""", Literal("naïve"), """{"café":{"über":"naïve"}}""")
    def checkSetExpr(input: String, path: Expression, value: Expression, expected: String)
        : Unit = {
      Seq(true, false).foreach { failOnError =>
        val expr =
          VariantSet(Literal(parseJson(input)), path, value, Literal(true), failOnError)
        checkEvaluation(ResolveTimeZone.resolveTimeZones(Cast(expr, StringType)), expected)
      }
    }
    checkSetExpr("{\"a\uFFFD\": 1}", invalidUtf8PathLiteral, Literal(2), "{\"a\uFFFD\":2}")
    // scalastyle:on nonascii

    // create_if_missing = false.
    checkSet("""{"a": 1, "b": 2}""", "$.a", Literal(99), """{"a":99,"b":2}""", false)
    checkSet("""["a","b"]""", "$[1]", Literal("z"), """["a","z"]""", false)
    checkSet("""{"a": {"b": 1}}""", "$.a.b", Literal(9), """{"a":{"b":9}}""", false)
    checkSet("""{"a": [1, 2]}""", "$.a[1]", Literal(9), """{"a":[1,9]}""", false)
    checkSet("""[{"a": 1}]""", "$[0].a", Literal(9), """[{"a":9}]""", false)
    checkSet("""{"a": {"b": [1, 2]}}""", "$.a.b[0]", Literal(9), """{"a":{"b":[9,2]}}""", false)
    checkSet("""{"a": 1}""", "$.b", Literal(2), """{"a":1}""", false)
    checkSet("""{"a": {"b": 1}}""", "$.a.c", Literal(2), """{"a":{"b":1}}""", false)
    checkSet("""{"a": [1, 2]}""", "$.a[5]", Literal(9), """{"a":[1,2]}""", false)

    // Set a variant null vs. a verbatim string vs. structured JSON.
    checkSet("""{"a": 1}""", "$.a", Literal(parseJson("null")), """{"a":null}""")
    checkSet("{}", "$.a", Literal("""{"x":1}"""), """{"a":"{\"x\":1}"}""")
    checkSet("{}", "$.a", Literal(parseJson("""{"x":1}""")), """{"a":{"x":1}}""")
    checkSet(
      "{}", "$.a", Literal.create(Array(1, 2, 3), ArrayType(IntegerType)), """{"a":[1,2,3]}""")

    Seq(true, false).foreach { failOnError =>
      checkEvaluation(
        VariantSet(Literal.create(null, VariantType), Literal("$.a"), Literal(1), Literal(true),
          failOnError),
        null)
      checkEvaluation(
        VariantSet(Literal(parseJson("""{"a": 1}""")), Literal("$.a"), Literal(2),
          Literal.create(null, BooleanType), failOnError),
        null)
    }
    checkSet("""{"a": 1}""", null, Literal(1), null)
    checkSet("""{"a": 1}""", "$.a", Literal.create(null, VariantType), null)
    checkSet("""{"a": 1}""", "$.a", Literal.create(null, NullType), null)

    Seq(true, false).foreach { failOnError =>
      val dynamicCreate = VariantSet(
        Literal(parseJson("""{"a": 1}""")),
        BoundReference(0, StringType, nullable = true),
        Literal(2),
        Literal(true),
        failOnError)
      checkEvaluation(
        ResolveTimeZone.resolveTimeZones(Cast(dynamicCreate, StringType)),
        """{"a":1,"b":2}""",
        InternalRow(UTF8String.fromString("$.b")))
      val dynamicNoCreate = VariantSet(
        Literal(parseJson("""{"a": 1}""")),
        BoundReference(0, StringType, nullable = true),
        Literal(2),
        Literal(false),
        failOnError)
      checkEvaluation(
        ResolveTimeZone.resolveTimeZones(Cast(dynamicNoCreate, StringType)),
        """{"a":1}""",
        InternalRow(UTF8String.fromString("$.b")))
    }

    // create_if_missing must be a constant, for both variant_set and try_variant_set.
    Seq(true, false).foreach { failOnError =>
      assert(VariantSet(
        Literal(parseJson("""{"a": 1}""")), Literal("$.a"), Literal(2),
        BoundReference(0, BooleanType, nullable = true), failOnError)
        .checkInputDataTypes().isFailure)
    }

    // Recoverable errors: `variant_set` throws; `try_variant_set` returns NULL. Every shape of
    // path type mismatch is recoverable, regardless of create_if_missing.
    Seq(true, false).foreach { create =>
      checkSetRecoverableError("""{"a": 1}""", "$.a.b", Literal(2),
        "VARIANT_PATH_TYPE_MISMATCH",
        Map("path" -> "$.a.b", "failedAt" -> "$.a", "functionName" -> "`variant_set`"),
        create)
    }
    checkSetRecoverableError("5", "$.a", Literal(2),
      "VARIANT_PATH_TYPE_MISMATCH",
      Map("path" -> "$.a", "failedAt" -> "$", "functionName" -> "`variant_set`"))
    // Segment kind not matching the container: array index on an object, object key on an array.
    checkSetRecoverableError("""{"a": 1}""", "$[0]", Literal(2),
      "VARIANT_PATH_TYPE_MISMATCH",
      Map("path" -> "$[0]", "failedAt" -> "$", "functionName" -> "`variant_set`"))
    checkSetRecoverableError("[1, 2]", "$.a", Literal(2),
      "VARIANT_PATH_TYPE_MISMATCH",
      Map("path" -> "$.a", "failedAt" -> "$", "functionName" -> "`variant_set`"))
    // A key that needs bracket notation is rendered with brackets in `failedAt`.
    checkSetRecoverableError("""{"a.b": 5}""", """$['a.b'].c""", Literal(2),
      "VARIANT_PATH_TYPE_MISMATCH",
      Map("path" -> "$['a.b'].c", "failedAt" -> "$['a.b']", "functionName" -> "`variant_set`"))

    // Structs and maps are rejected at analysis; arrays of scalars remain allowed.
    Seq(
      Literal.create(null, MapType(StringType, IntegerType)),
      Literal.create(null, StructType(Seq(StructField("x", IntegerType))))
    ).foreach { v =>
      Seq(true, false).foreach { failOnError =>
        assert(
          VariantSet(Literal(parseJson("{}")), Literal("$.a"), v, Literal(true), failOnError)
            .checkInputDataTypes().isFailure)
      }
    }

    val structVal = ToVariantObject(Literal.create(create_row(1, "x"),
      StructType(Array(StructField("a", IntegerType), StructField("b", StringType)))))
    val mapVal = ToVariantObject(Literal.create(Map("z" -> 1, "y" -> 2, "x" -> 3)))
    Seq(structVal, mapVal).foreach { v =>
      assert(
        VariantSet(Literal(parseJson("{}")), Literal("$.k"), v, Literal(true))
          .checkInputDataTypes().isSuccess)
    }
    checkSet("""{"k": 1}""", "$.k", structVal, """{"k":{"a":1,"b":"x"}}""")
    checkSet("""{"k": 1}""", "$.k", mapVal, """{"k":{"x":3,"y":2,"z":1}}""")
    checkSet("""{"a": {"b": 1}}""", "$.a.b", structVal, """{"a":{"b":{"a":1,"b":"x"}}}""")

    // Unrecoverable errors: both functions throw.
    checkSetUnrecoverableError("{}", "$", Literal(1),
      "INVALID_VARIANT_PATH",
      name => Map("path" -> "$", "functionName" -> s"`$name`"))
    checkSetUnrecoverableError("{}", """$['a\']""", Literal(1),
      "INVALID_VARIANT_PATH",
      name => Map("path" -> """$['a\']""", "functionName" -> s"`$name`"))
    checkSetUnrecoverableError("{}", """$["a\"]""", Literal(1),
      "INVALID_VARIANT_PATH",
      name => Map("path" -> """$["a\"]""", "functionName" -> s"`$name`"))
    val tooBig = "x".repeat(16 * 1024 * 1024)
    checkSetUnrecoverableError("{}", "$.a[2000000000]", Literal(1),
      "VARIANT_SIZE_LIMIT",
      name => Map("sizeLimit" -> "16.0 MiB", "functionName" -> s"`$name`"))
    checkSetUnrecoverableError("{}", "$.a", Literal(tooBig),
      "VARIANT_SIZE_LIMIT",
      name => Map("sizeLimit" -> "16.0 MiB", "functionName" -> s"`$name`"))

    Seq("variant_set" -> true, "try_variant_set" -> false).foreach {
      case (name, failOnError) =>
        checkErrorInExpression[SparkRuntimeException](
          VariantSet(
            BoundReference(0, VariantType, nullable = true),
            Literal.create("$", StringType),
            Literal(1),
            Literal(true),
            failOnError),
          InternalRow(null),
          "INVALID_VARIANT_PATH",
          Map("path" -> "$", "functionName" -> s"`$name`"))
        // scalastyle:off nonascii
        checkErrorInExpression[SparkRuntimeException](
          VariantSet(Literal(parseJson("{}")), Literal(malformedInvalidUtf8Path, StringType),
            Literal(1), Literal(true), failOnError),
          "INVALID_VARIANT_PATH",
          Map("path" -> "$['a\uFFFD", "functionName" -> s"`$name`"))
        // scalastyle:on nonascii
    }
  }

  test("variant_array_append") {
    def checkAppend(input: String, path: String, value: Expression, expected: String): Unit = {
      Seq(true, false).foreach { failOnError =>
        val expr = VariantArrayAppend(
          Literal(parseJson(input)), Literal.create(path, StringType), value, failOnError)
        checkEvaluation(
          ResolveTimeZone.resolveTimeZones(Cast(expr, StringType)),
          expected)
      }
    }

    // A recoverable error: `variant_array_append` throws, but `try_variant_array_append` returns
    // NULL.
    def checkAppendRecoverableError(
        input: String,
        path: String,
        value: Expression,
        condition: String,
        parameters: Map[String, String]): Unit = {
      checkErrorInExpression[SparkRuntimeException](
        VariantArrayAppend(Literal(parseJson(input)), Literal.create(path, StringType), value),
        condition,
        parameters)
      checkEvaluation(
        VariantArrayAppend(Literal(parseJson(input)), Literal.create(path, StringType), value,
          failOnError = false),
        null)
    }

    // An unrecoverable error (a malformed path or a size overflow): both functions throw, and only
    // the `functionName` in the error message differs.
    def checkAppendUnrecoverableError(
        input: String,
        path: String,
        value: Expression,
        condition: String,
        parameters: String => Map[String, String]): Unit = {
      Seq("variant_array_append" -> true, "try_variant_array_append" -> false).foreach {
        case (name, failOnError) =>
          checkErrorInExpression[SparkRuntimeException](
            VariantArrayAppend(Literal(parseJson(input)), Literal.create(path, StringType), value,
              failOnError),
            condition,
            parameters(name))
      }
    }

    // Append to the root array, and to nested arrays reached through object keys / array indices.
    checkAppend("[1, 2, 3]", "$", Literal(4), "[1,2,3,4]")
    checkAppend("[]", "$", Literal("a"), """["a"]""")
    checkAppend("""{"a": [1, 2]}""", "$.a", Literal(3), """{"a":[1,2,3]}""")
    checkAppend("""{"a": [1], "b": 2}""", "$.a", Literal(9), """{"a":[1,9],"b":2}""")
    checkAppend("""{"a": [[0], [1, 2]]}""", "$.a[1]", Literal(9), """{"a":[[0],[1,2,9]]}""")

    // Non-numeric scalar values (boolean, floating point).
    checkAppend("[1]", "$", Literal(true), "[1,true]")
    checkAppend("[1]", "$", Literal(2.5), "[1,2.5]")

    // An array value is cast to a variant and appended as a single element.
    checkAppend("[1]", "$", Literal.create(Array(2, 3), ArrayType(IntegerType)), "[1,[2,3]]")
    checkAppend("[1, 2]", "$", Literal(parseJson("null")), "[1,2,null]")
    // Strings are stored verbatim; use parse_json for structured JSON.
    checkAppend("[]", "$", Literal("""{"x":1}"""), """["{\"x\":1}"]""")
    checkAppend("[]", "$", Literal(parseJson("""{"x":1}""")), """[{"x":1}]""")

    // scalastyle:off nonascii
    checkAppend("""{"你好": [1]}""", """$['你好']""", Literal(2), """{"你好":[1,2]}""")
    checkAppend("[]", "$", Literal("café"), """["café"]""")
    def checkAppendExpr(input: String, path: Expression, value: Expression, expected: String)
        : Unit = {
      Seq(true, false).foreach { failOnError =>
        val expr = VariantArrayAppend(Literal(parseJson(input)), path, value, failOnError)
        checkEvaluation(ResolveTimeZone.resolveTimeZones(Cast(expr, StringType)), expected)
      }
    }
    checkAppendExpr(
      "{\"a\uFFFD\": [1]}", invalidUtf8PathLiteral, Literal(2), "{\"a\uFFFD\":[1,2]}")
    // scalastyle:on nonascii

    // A missing key or out-of-range index leaves the variant unchanged.
    checkAppend("""{"a": [1]}""", "$.missing", Literal(2), """{"a":[1]}""")
    checkAppend("[[1]]", "$[5]", Literal(2), "[[1]]")

    Seq(true, false).foreach { failOnError =>
      checkEvaluation(
        VariantArrayAppend(
          Literal.create(null, VariantType), Literal("$"), Literal(1), failOnError),
        null)
    }
    checkAppend("[1]", null, Literal(1), null)
    checkAppend("[1]", "$", Literal.create(null, VariantType), null)
    checkAppend("[1]", "$", Literal.create(null, NullType), null)

    Seq(true, false).foreach { failOnError =>
      val dynamic = VariantArrayAppend(
        Literal(parseJson("""{"a": [1, 2]}""")),
        BoundReference(0, StringType, nullable = true),
        Literal(3),
        failOnError)
      checkEvaluation(
        ResolveTimeZone.resolveTimeZones(Cast(dynamic, StringType)),
        """{"a":[1,2,3]}""",
        InternalRow(UTF8String.fromString("$.a")))
    }

    // Recoverable errors: `variant_array_append` throws; `try_variant_array_append` returns NULL.
    // The target is not an array (a scalar leaf, or an object at the root).
    checkAppendRecoverableError("""{"a": 1}""", "$.a", Literal(2),
      "VARIANT_PATH_TYPE_MISMATCH",
      Map("path" -> "$.a", "failedAt" -> "$.a", "functionName" -> "`variant_array_append`"))
    checkAppendRecoverableError("""{"a": 1}""", "$", Literal(2),
      "VARIANT_PATH_TYPE_MISMATCH",
      Map("path" -> "$", "failedAt" -> "$", "functionName" -> "`variant_array_append`"))
    // A segment applied to an incompatible container: descending into a scalar, an array index on
    // an object, or an object key on an array.
    checkAppendRecoverableError("""{"a": 1}""", "$.a.b", Literal(2),
      "VARIANT_PATH_TYPE_MISMATCH",
      Map("path" -> "$.a.b", "failedAt" -> "$.a", "functionName" -> "`variant_array_append`"))
    checkAppendRecoverableError("""{"a": 1}""", "$[0]", Literal(2),
      "VARIANT_PATH_TYPE_MISMATCH",
      Map("path" -> "$[0]", "failedAt" -> "$", "functionName" -> "`variant_array_append`"))
    checkAppendRecoverableError("[1, 2]", "$.a", Literal(2),
      "VARIANT_PATH_TYPE_MISMATCH",
      Map("path" -> "$.a", "failedAt" -> "$", "functionName" -> "`variant_array_append`"))

    // Structs and maps are rejected at analysis.
    Seq(
      Literal.create(null, MapType(StringType, IntegerType)),
      Literal.create(null, StructType(Seq(StructField("x", IntegerType))))
    ).foreach { v =>
      Seq(true, false).foreach { failOnError =>
        assert(
          VariantArrayAppend(Literal(parseJson("[]")), Literal("$"), v, failOnError)
            .checkInputDataTypes().isFailure)
      }
    }

    // Unrecoverable errors: both functions throw. The root `$` is a valid target, but a malformed
    // path is still rejected, and a size overflow surfaces as VARIANT_SIZE_LIMIT.
    checkAppendUnrecoverableError("[]", "abc", Literal(1),
      "INVALID_VARIANT_PATH",
      name => Map("path" -> "abc", "functionName" -> s"`$name`"))
    checkAppendUnrecoverableError("[]", """$['a\']""", Literal(1),
      "INVALID_VARIANT_PATH",
      name => Map("path" -> """$['a\']""", "functionName" -> s"`$name`"))
    checkAppendUnrecoverableError("[]", """$["a\"]""", Literal(1),
      "INVALID_VARIANT_PATH",
      name => Map("path" -> """$["a\"]""", "functionName" -> s"`$name`"))

    Seq("variant_array_append" -> true, "try_variant_array_append" -> false).foreach {
      case (name, failOnError) =>
        checkErrorInExpression[SparkRuntimeException](
          VariantArrayAppend(BoundReference(0, VariantType, nullable = true),
            Literal.create("abc", StringType), Literal(1), failOnError),
          InternalRow(null),
          "INVALID_VARIANT_PATH",
          Map("path" -> "abc", "functionName" -> s"`$name`"))
        // scalastyle:off nonascii
        checkErrorInExpression[SparkRuntimeException](
          VariantArrayAppend(Literal(parseJson("[]")),
            Literal(malformedInvalidUtf8Path, StringType), Literal(1), failOnError),
          "INVALID_VARIANT_PATH",
          Map("path" -> "$['a\uFFFD", "functionName" -> s"`$name`"))
        // scalastyle:on nonascii
    }
    checkErrorInExpression[SparkRuntimeException](
      VariantArrayAppend(Literal(parseJson("[]")), Literal(""), Literal(1)),
      "INVALID_VARIANT_PATH",
      Map("path" -> "", "functionName" -> "`variant_array_append`"))
    val tooBig = "x".repeat(16 * 1024 * 1024)
    checkAppendUnrecoverableError("[]", "$", Literal(tooBig),
      "VARIANT_SIZE_LIMIT",
      name => Map("sizeLimit" -> "16.0 MiB", "functionName" -> s"`$name`"))
  }

  test("variant_strip_nulls") {
    // Strip `input`, render the result back to JSON, and compare. `includeArrays` defaults to true.
    def check(input: String, expected: String, includeArrays: Boolean = true): Unit = {
      val expr = VariantStripNulls(Literal(parseJson(input)), Literal(includeArrays))
      val result = replace(expr).eval().asInstanceOf[VariantVal]
      val json = if (result == null) null
        else new Variant(result.getValue, result.getMetadata).toJson(ZoneOffset.UTC)
      assert(json == expected)
    }

    // The optional `include_arrays` argument defaults to true in the function signature.
    assert(VariantStripNullsExpressionBuilder.functionSignature.get.parameters.last.default
      .contains(Literal.create(true, BooleanType)))

    // include_arrays must be a constant; a non-foldable expression is rejected.
    assert(VariantStripNulls(
      Literal(parseJson("[1, null]")), BoundReference(0, BooleanType, nullable = true))
      .checkInputDataTypes().isFailure)

    check("""{"a": 1, "b": null, "c": 3}""", """{"a":1,"c":3}""")
    check("[1, null, 3]", "[1,3]")
    check("""{"user": {"name": "Alice", "age": null}}""", """{"user":{"name":"Alice"}}""")
    check("""{"a": [1, null, {"b": null, "c": 2}]}""", """{"a":[1,{"c":2}]}""")
    check("[[1, null], [null]]", "[[1],[]]")

    // Empty containers are preserved; the parent is never collapsed.
    check("""{"a": null}""", "{}")
    check("[null]", "[]")
    check("""{"a": {"b": null}}""", """{"a":{}}""")
    check("""{"a": [null]}""", """{"a":[]}""")
    check("{}", "{}")
    check("[]", "[]")

    // Top-level variant null and scalars are returned unchanged.
    check("null", "null")
    check("42", "42")
    check("\"hi\"", "\"hi\"")

    check("""{"a": {"b": {"c": null, "d": 4}}}""", """{"a":{"b":{"d":4}}}""")

    check("""{"a": 300, "b": null, "c": 100000, "d": 10000000000}""",
      """{"a":300,"c":100000,"d":10000000000}""")
    check("""[1000000, null, "hello world", null, 10000000000]""",
      """[1000000,"hello world",10000000000]""")
    val bigStr = "x".repeat(300)
    check(s"""{"k": "$bigStr", "n": null, "m": 3}""", s"""{"k":"$bigStr","m":3}""")
    check(s"""[null, "$bigStr", null, 100000]""", s"""["$bigStr",100000]""")

    // `includeArrays = false`.
    check("""{"a": [1, null, 3], "b": null}""", """{"a":[1,null,3]}""", includeArrays = false)
    check(
      """[{"a": 1, "b": null}, null, {"c": null, "d": 4}]""",
      """[{"a":1},null,{"d":4}]""",
      includeArrays = false)
    // `includeArrays = true` (explicit) strips array nulls.
    check("""{"a": [1, null, 3]}""", """{"a":[1,3]}""", includeArrays = true)

    // SQL NULL variant input yields SQL NULL.
    checkEvaluation(
      Cast(VariantStripNulls(Literal.create(null, VariantType), Literal(true)), StringType),
      null)
    // NULL `includeArrays` yields SQL NULL (the expression is null intolerant).
    checkEvaluation(
      Cast(
        VariantStripNulls(
          Literal(parseJson("""{"a": null}""")), Literal.create(null, BooleanType)),
        StringType),
      null)
  }

  test("variant_pick") {
    def checkPick(input: String, paths: Seq[String], expected: String): Unit = {
      val pathLits: Seq[Expression] = paths.map(p => Literal.create(p, StringType))
      val expr = VariantPick(Literal(parseJson(input)) +: pathLits)
      checkEvaluation(
        ResolveTimeZone.resolveTimeZones(Cast(expr, StringType)),
        expected)
    }

    // Keep a subset of object fields, and union paths under the same parent (parent preserved).
    checkPick("""{"a": 1, "b": 2, "c": 3}""", Seq("$.a", "$.c"), """{"a":1,"c":3}""")
    checkPick("""{"a": {"b": 1, "c": 2}, "d": 3}""", Seq("$.a.b"), """{"a":{"b":1}}""")
    checkPick(
      """{"a": {"b": 1, "c": 2, "d": 3}}""", Seq("$.a.b", "$.a.c"), """{"a":{"b":1,"c":2}}""")

    // A broader path subsumes a narrower one.
    checkPick("""{"a": {"b": 1, "c": 2}}""", Seq("$.a", "$.a.b"), """{"a":{"b":1,"c":2}}""")
    checkPick("""{"a": {"b": 1, "c": 2}}""", Seq("$.a.b", "$.a"), """{"a":{"b":1,"c":2}}""")

    // Arrays are compacted in original order; out-of-range indices are skipped.
    checkPick("[10, 20, 30, 40]", Seq("$[2]", "$[0]"), "[10,30]")
    checkPick("[10, 20, 30]", Seq("$[5]"), "[]")
    checkPick("""{"a": [10, 20, 30]}""", Seq("$.a[1]"), """{"a":[20]}""")

    // Array elements that are containers recurse and compact; an element that picks nothing drops.
    checkPick("""[{"x": 1, "y": 2}, {"z": 3}]""", Seq("$[0].x"), """[{"x":1}]""")
    checkPick("""[{"x": 1}]""", Seq("$[0].y"), "[]")
    checkPick("[[10, 20, 30]]", Seq("$[0][1]"), "[[20]]")

    // Missing keys are skipped; a parent whose picks all miss is dropped.
    checkPick("""{"a": 1, "b": 2}""", Seq("$.a", "$.missing"), """{"a":1}""")
    checkPick("""{"a": {"b": 1}}""", Seq("$.a.x"), "{}")

    // Root path is identity; a scalar or variant-null input is returned unchanged. The variant
    // null is compared directly, since casting it to a string yields SQL NULL, not the text "null".
    checkPick("""{"a": 1}""", Seq("$"), """{"a":1}""")
    checkPick("42", Seq("$.a"), "42")
    checkEvaluation(
      VariantPick(Seq(Literal(parseJson("null")), Literal("$.a"))),
      parseJson("null"))

    // `[*]` keeps the rest of the path in every element of the array. An element that the rest
    // of the path does not match is omitted.
    checkPick(
      """{"a": [{"x": 1, "y": 2}, {"x": 3}, 5], "b": 1}""", Seq("$.a[*].y"), """{"a":[{"y":2}]}""")
    checkPick("""[{"x": 1}, {"y": 2}, {"x": 3, "y": 4}]""", Seq("$[*].x"), """[{"x":1},{"x":3}]""")
    // A path that ends in `[*]` keeps every element.
    checkPick(
      """{"a": [1, [2], {"x": 3}], "b": 1}""", Seq("$.a[*]"), """{"a":[1,[2],{"x":3}]}""")
    checkPick("[1, 2]", Seq("$[*]"), "[1,2]")
    // Several `[*]`.
    checkPick(
      """{"a": [{"b": [{"x": 1, "y": 2}, 5]}, {"b": 6}, {"b": [{"y": 7}]}]}""",
      Seq("$.a[*].b[*].x"),
      """{"a":[{"b":[{"x":1}]}]}""")
    checkPick("[[1, 2], [], 3, [4]]", Seq("$[*][*]"), "[[1,2],[4]]")
    // `[*]` on an empty array, on a value that is not an array or on a missing key keeps nothing.
    checkPick("""{"a": [], "b": 1}""", Seq("$.a[*]"), "{}")
    checkPick("""{"a": 5, "o": {"x": 1}}""", Seq("$.a[*]", "$.o[*]", "$.o[*].x", "$.m[*]"), "{}")
    checkPick("""{"a": 1}""", Seq("$[*]"), "{}")
    // An element keeps what the paths with `[*]` and the paths with its index select, in either
    // order of the paths.
    val twoElements = """{"a": [{"x": 1, "y": 2, "z": 3}, {"x": 4, "y": 5, "z": 6}]}"""
    Seq(
      Seq("$.a[0].x", "$.a[*].y") -> """{"a":[{"x":1,"y":2},{"y":5}]}""",
      Seq("$.a[*].y", "$.a[1]") -> """{"a":[{"y":2},{"x":4,"y":5,"z":6}]}""",
      Seq("$.a[*]", "$.a[0].x") -> """{"a":[{"x":1,"y":2,"z":3},{"x":4,"y":5,"z":6}]}""",
      Seq("$.a[5].x", "$.a[*].y") -> """{"a":[{"y":2},{"y":5}]}"""
    ).foreach { case (paths, expected) =>
      checkPick(twoElements, paths, expected)
      checkPick(twoElements, paths.reverse, expected)
    }
    val nestedArrays = """[[{"p": 1, "q": 2}, {"p": 3}], [{"p": 4, "q": 5}]]"""
    checkPick(nestedArrays, Seq("$[*][0].p", "$[1][0].q"), """[[{"p":1}],[{"p":4,"q":5}]]""")
    checkPick(nestedArrays, Seq("$[1][0].q", "$[*][0].p"), """[[{"p":1}],[{"p":4,"q":5}]]""")
    // A key named `[*]` or `*` is an object key.
    checkPick("""{"[*]": 1, "*": 2, "a": [3]}""", Seq("$['[*]']", "$.*"), """{"*":2,"[*]":1}""")
    // Non-literal path.
    checkEvaluation(
      ResolveTimeZone.resolveTimeZones(Cast(
        VariantPick(Seq(
          Literal(parseJson("""{"a": [{"x": 1, "y": 2}, {"x": 3}]}""")),
          BoundReference(0, StringType, nullable = true))),
        StringType)),
      """{"a":[{"y":2}]}""",
      InternalRow(UTF8String.fromString("$.a[*].y")))
    checkErrorInExpression[SparkRuntimeException](
      ResolveTimeZone.resolveTimeZones(
        VariantPick(Seq(Literal(parseJson("""{"a": [1]}""")), Literal("$.a[*]b")))),
      "INVALID_VARIANT_PATH",
      Map("path" -> "$.a[*]b", "functionName" -> "`variant_pick`"))

    // Type mismatch matches nothing, but the top-level shape is preserved (object -> {}, array
    // -> []); descending into a scalar, or into a container of the wrong kind, drops the parent.
    checkPick("[1, 2, 3]", Seq("$.a"), "[]")
    checkPick("""{"a": 1}""", Seq("$[0]"), "{}")
    checkPick("""{"a": 1}""", Seq("$.a.b"), "{}")
    checkPick("""{"a": [1, 2]}""", Seq("$.a.b"), "{}")
    checkPick("""{"a": {"b": 1}}""", Seq("$.a[0]"), "{}")

    // Both-maps node uses only the matching branch.
    checkPick("""{"a": 1, "b": 2}""", Seq("$.a", "$[0]"), """{"a":1}""")
    checkPick("[10, 20, 30]", Seq("$.a", "$[0]"), "[10]")
    checkPick("""{"a": {"b": 1}}""", Seq("$.a.b", "$.a[0]", "$.a"), """{"a":{"b":1}}""")

    // Duplicate paths are deduplicated, and bracket notation resolves like dot notation.
    checkPick("""{"a": 1, "b": 2}""", Seq("$.a", "$.a"), """{"a":1}""")
    checkPick("""{"a": 1, "b": 2}""", Seq("$['a']"), """{"a":1}""")

    // Non-ASCII field names are matched and preserved, in both dot and bracket notation.
    // scalastyle:off nonascii
    checkPick("""{"café": 1, "naïve": 2}""", Seq("$.café"), """{"café":1}""")
    checkPick(
      """{"日本語": {"x": 1, "y": 2}}""", Seq("$['日本語'].x"), """{"日本語":{"x":1}}""")
    checkPick("""{"ключ": [10, 20, 30]}""", Seq("$.ключ[1]"), """{"ключ":[20]}""")
    def checkPickExpr(input: String, paths: Seq[Expression], expected: String): Unit = {
      val expr = VariantPick(Literal(parseJson(input)) +: paths)
      checkEvaluation(ResolveTimeZone.resolveTimeZones(Cast(expr, StringType)), expected)
    }
    checkPickExpr("{\"a\uFFFD\": 1, \"b\": 2}", Seq(invalidUtf8PathLiteral), "{\"a\uFFFD\":1}")
    // Three paths with an invalid byte at once.
    checkPickExpr(
      "{\"a\uFFFD\": 1, \"b\uFFFD\": 2, \"c\uFFFD\": 3, \"d\": 4}",
      Seq(
        invalidUtf8PathLiteral,
        Literal(withInvalidUtf8("$['b", "']"), StringType),
        Literal(withInvalidUtf8("$['c", "']"), StringType)),
      "{\"a\uFFFD\":1,\"b\uFFFD\":2,\"c\uFFFD\":3}")
    // scalastyle:on nonascii

    // Larger object trees built from several paths.
    // Many sibling keys unioned under one parent.
    checkPick(
      """{"a": {"b": 1, "c": 2, "d": 3, "e": 4, "f": 5, "g": 6, "h": 7}}""",
      Seq("$.a.b", "$.a.c", "$.a.e", "$.a.g", "$.a.h"),
      """{"a":{"b":1,"c":2,"e":4,"g":6,"h":7}}""")
    // Several top-level parents, each keeping a different subset of children.
    checkPick(
      """{"a": {"x": 1, "y": 2}, "b": {"p": 3, "q": 4}, "c": 5, "d": {"m": 6, "n": 7}}""",
      Seq("$.a.x", "$.b.p", "$.b.q", "$.c", "$.d.m"),
      """{"a":{"x":1},"b":{"p":3,"q":4},"c":5,"d":{"m":6}}""")
    // A broader path subsumes a narrower sibling while other branches are kept partially.
    checkPick(
      """{"a": {"b": {"c": 1, "d": 2}, "e": 3}, "f": {"g": 4, "h": 5}}""",
      Seq("$.a.b.c", "$.a.b", "$.a.e", "$.f.g"),
      """{"a":{"b":{"c":1,"d":2},"e":3},"f":{"g":4}}""")
    // Deep branch: multiple paths share a long prefix; an unpicked sibling is dropped.
    checkPick(
      """{"a": {"b": {"c": {"d": 1, "e": 2}, "f": 3, "g": 4}}}""",
      Seq("$.a.b.c.d", "$.a.b.c.e", "$.a.b.f"),
      """{"a":{"b":{"c":{"d":1,"e":2},"f":3}}}""")
    // A path terminating at a genuinely empty container keeps it as-is (not dropped).
    checkPick("""{"a": {}, "b": 1}""", Seq("$.a"), """{"a":{}}""")
    // A picked field that matches nothing is rewound.
    checkPick(
      """{"a": 1, "b": {"m": 1}, "c": 2}""",
      Seq("$.a", "$.b.x", "$.c"),
      """{"a":1,"c":2}""")

    // Larger array trees.
    // Indices given out of order are compacted into original array order, not path order.
    checkPick(
      "[0, 10, 20, 30, 40, 50, 60, 70]",
      Seq("$[5]", "$[0]", "$[7]", "$[3]"),
      "[0,30,50,70]")
    // A picked element that matches nothing is dropped; survivors compact around the hole.
    checkPick(
      """[{"x": 1}, {"y": 2}, {"z": 3}]""",
      Seq("$[0].x", "$[1].w", "$[2].z"),
      """[{"x":1},{"z":3}]""")
    // Nested arrays: picks descend into multiple sub-arrays, compacting at each level.
    checkPick(
      "[[10, 20], [30, 40], [50, 60]]",
      Seq("$[0][1]", "$[2][0]"),
      "[[20],[50]]")
    // A path ending at an array index keeps the whole element; unpicked siblings drop.
    checkPick(
      """[{"x": 1, "y": 2}, {"z": 3}]""",
      Seq("$[0]"),
      """[{"x":1,"y":2}]""")

    // Mixed object/array variant with paths at different depths.
    checkPick(
      """{"a": [{"p": 1, "q": 2, "r": 3}, {"p": 4, "q": 5, "r": 6}], "b": {"s": 7, "t": 8}}""",
      Seq("$.a[0].p", "$.a[0].q", "$.a[1].r", "$.b.s"),
      """{"a":[{"p":1,"q":2},{"r":6}],"b":{"s":7}}""")

    // A large variant with many paths at once.
    checkPick(
      """{"a": {"b": 1, "c": 2, "d": 3},
         "e": [{"f": 10, "g": 20}, {"f": 30, "g": 40}, {"f": 50}],
         "h": {"i": {"j": 5, "k": 6}}, "l": 7}""",
      Seq("$.a.b", "$.a.c", "$.e[0].f", "$.e[2]", "$.h.i.j", "$.h.i", "$.l", "$.x"),
      """{"a":{"b":1,"c":2},"e":[{"f":10},{"f":50}],"h":{"i":{"j":5,"k":6}},"l":7}""")

    // Deep, branchy trie exercising many branches at once.
    checkPick(
      """{"a": {"b": [{"c": 1, "d": [10, 11, 12], "e": {"f": 1, "g": 2}}, {"c": 2},
         {"e": {"f": 5}}], "h": {"i": {"j": 9}, "l": 8}}}""",
      Seq("$.a.b[0].c", "$.a.b[0].d[1]", "$.a.b[0].e.f", "$.a.b[2].e", "$.a.b[1].z", "$.a.b.x",
        "$.a.h.i", "$.a.h.i.j"),
      """{"a":{"b":[{"c":1,"d":[11],"e":{"f":1}},{"e":{"f":5}}],"h":{"i":{"j":9}}}}""")

    // A NULL path is skipped; the remaining paths still apply.
    checkPick("""{"a": 1, "b": 2}""", Seq(null, "$.a"), """{"a":1}""")

    // Dynamic (non-foldable) path mixed with a literal.
    val mixedLitDyn = VariantPick(Seq(
      Literal(parseJson("""{"a": 1, "b": 2, "c": 3}""")),
      Literal("$.a"),
      BoundReference(0, StringType, nullable = true)))
    checkEvaluation(
      ResolveTimeZone.resolveTimeZones(Cast(mixedLitDyn, StringType)),
      """{"a":1,"c":3}""",
      InternalRow(UTF8String.fromString("$.c")))

    // A dynamic path that evaluates to NULL is skipped at runtime (unlike a constant NULL, which is
    // dropped when the tree is built); the remaining literal path still applies.
    checkEvaluation(
      ResolveTimeZone.resolveTimeZones(Cast(mixedLitDyn, StringType)),
      """{"a":1}""",
      InternalRow(null))

    // NULL variant input yields NULL.
    checkEvaluation(
      VariantPick(Seq(Literal.create(null, VariantType), Literal("$.a"))),
      null)

    // Malformed paths are rejected.
    checkErrorInExpression[SparkRuntimeException](
      VariantPick(Seq(Literal(parseJson("""{"a": 1}""")), Literal("garbage"))),
      "INVALID_VARIANT_PATH",
      Map("path" -> "garbage", "functionName" -> "`variant_pick`"))
    checkErrorInExpression[SparkRuntimeException](
      VariantPick(Seq(Literal(parseJson("""{"a": 1}""")), Literal("""$['a\']"""))),
      "INVALID_VARIANT_PATH",
      Map("path" -> """$['a\']""", "functionName" -> "`variant_pick`"))
    checkErrorInExpression[SparkRuntimeException](
      VariantPick(Seq(Literal(parseJson("""{"a": 1}""")), Literal("""$["a\"]"""))),
      "INVALID_VARIANT_PATH",
      Map("path" -> """$["a\"]""", "functionName" -> "`variant_pick`"))
    // scalastyle:off nonascii
    checkErrorInExpression[SparkRuntimeException](
      VariantPick(Seq(
        Literal(parseJson("""{"a": 1}""")), Literal(malformedInvalidUtf8Path, StringType))),
      "INVALID_VARIANT_PATH",
      Map("path" -> "$['a\uFFFD", "functionName" -> "`variant_pick`"))
    // scalastyle:on nonascii

    // A malformed constant path is rejected in both interpreted and codegen modes even when the
    // input variant is NULL: the path is parsed before the NULL short-circuit.
    checkErrorInExpression[SparkRuntimeException](
      VariantPick(Seq(BoundReference(0, VariantType, nullable = true), Literal("garbage"))),
      InternalRow(null),
      "INVALID_VARIANT_PATH",
      Map("path" -> "garbage", "functionName" -> "`variant_pick`"))

    // A malformed dynamic path is rejected at runtime (via `parsePickPath`), in both modes.
    checkErrorInExpression[SparkRuntimeException](
      VariantPick(Seq(
        Literal(parseJson("""{"a": 1}""")),
        BoundReference(0, StringType, nullable = true))),
      InternalRow(UTF8String.fromString("garbage")),
      "INVALID_VARIANT_PATH",
      Map("path" -> "garbage", "functionName" -> "`variant_pick`"))

    // At least one path is required.
    val noPaths = VariantPick(Seq(Literal(parseJson("""{"a": 1}"""))))
    intercept[org.apache.spark.sql.AnalysisException] {
      noPaths.checkInputDataTypes()
    }
  }

  private def evalInUtc(e: VariantGet): Any = e.withTimeZone("UTC").eval()

  test("variant_get to FILE: a FILE of unknown mode, also nested, is a valid target") {
    Seq(FileType(), ArrayType(FileType()), new StructType().add("f", FileType()),
        MapType(StringType, FileType())).foreach { dt =>
      assert(variantGet("""{"uri": "a"}""", "$", dt).checkInputDataTypes().isSuccess, dt)
    }
    Seq(FileType.external, ArrayType(FileType.external)).foreach { dt =>
      assert(variantGet("""{"uri": "a"}""", "$", dt).checkInputDataTypes().isFailure, dt)
    }
  }

  test("variant_get to FILE: the public fields, by name") {
    val row = evalInUtc(variantGet(
      """{"uri": "s3://b/a", "offset": 1, "size": 2, "Content_Type": "text/plain", "x": 3}""",
      "$", FileType())).asInstanceOf[InternalRow]
    assert(row.numFields == FileType.FIELDS.length)
    assert(row.getUTF8String(FileType.URI_INDEX).toString == "s3://b/a")
    assert(row.getLong(FileType.OFFSET_INDEX) == 1L)
    assert(row.getLong(FileType.SIZE_INDEX) == 2L)
    assert(row.getUTF8String(FileType.CONTENT_TYPE_INDEX).toString == "text/plain")
    assert(row.isNullAt(FileType.CHECKSUM_INDEX))
    assert(row.isNullAt(FileType.INLINE_INDEX))
    // A variant string does not hold the inline bytes, so an `inline` key is ignored.
    val withInline = evalInUtc(variantGet("""{"uri": "a", "inline": "SU5MSU5F"}""", "$",
      FileType())).asInstanceOf[InternalRow]
    assert(withInline.isNullAt(FileType.INLINE_INDEX))
    // A value that is not an object is not a FILE.
    checkErrorInExpression[SparkRuntimeException](variantGet("1", "$", FileType()),
      "INVALID_VARIANT_CAST", Map("value" -> "1", "dataType" -> "\"FILE\""))
    checkEvaluation(tryVariantGet("1", "$", FileType()), null)
  }

  test("try_variant_get returns NULL for an invalid FILE value, like any failed cast") {
    val invalid = Seq(
      ("""{"size": 1}""", "CAST_TO_FILE_TYPE.NULL_URI", Map("sourceType" -> "\"VARIANT\"")),
      ("""{"uri": null}""", "CAST_TO_FILE_TYPE.NULL_URI", Map("sourceType" -> "\"VARIANT\"")),
      ("""{"uri": "a", "URI": "b"}""", "CAST_TO_FILE_TYPE.DUPLICATE_FIELD",
        Map("sourceType" -> "\"VARIANT\"", "fieldName" -> "`uri`")))
    def checkFile(value: Any): InternalRow = {
      assert(value != null)
      val row = value.asInstanceOf[InternalRow]
      assert(row.getUTF8String(FileType.URI_INDEX).toString == "a")
      row
    }
    // Keys match the FILE fields case-insensitively, whatever spark.sql.caseSensitive says.
    Seq("true", "false").foreach { caseSensitive =>
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive) {
        for ((json, condition, parameters) <- invalid) {
          checkEvaluation(tryVariantGet(json, "$", FileType()), null)
          checkErrorInExpression[SparkRuntimeException](
            variantGet(json, "$", FileType()), condition, parameters)
          checkError(
            exception = intercept[SparkRuntimeException](
              evalInUtc(variantGet(json, "$", FileType()))),
            condition = condition,
            sqlState = "22023",
            parameters = parameters)
        }
        checkFile(evalInUtc(variantGet("""{"URI": "a"}""", "$", FileType())))
      }
    }
    checkFile(evalInUtc(variantGet("""{"uri": "a"}""", "$", FileType())))
    checkFile(evalInUtc(tryVariantGet("""{"uri": "a"}""", "$", FileType())))
    // A field that fails to cast is NULL, and the row with a valid uri is kept.
    val badSize = checkFile(
      evalInUtc(tryVariantGet("""{"uri": "a", "size": "big"}""", "$", FileType())))
    assert(badSize.isNullAt(FileType.SIZE_INDEX))

    // Only the invalid element or field is NULL, as for other nested variant casts.
    val array = evalInUtc(tryVariantGet("""[{"uri": "a"}, {"size": 1}]""", "$",
      ArrayType(FileType()))).asInstanceOf[ArrayData]
    assert(array.numElements() == 2 && !array.isNullAt(0) && array.isNullAt(1))
    // TRY_CAST from VARIANT casts with failOnError = false too.
    val tryCast = Cast(Literal(parseJson("""[{"uri": "a"}, {"size": 1}]""")),
      ArrayType(FileType()), Some("UTC"), EvalMode.TRY).eval().asInstanceOf[ArrayData]
    assert(tryCast.numElements() == 2 && !tryCast.isNullAt(0) && tryCast.isNullAt(1))
    val struct = evalInUtc(tryVariantGet("""{"f": {"size": 1}, "g": 1}""", "$",
      new StructType().add("f", FileType()).add("g", IntegerType))).asInstanceOf[InternalRow]
    assert(struct.isNullAt(0) && struct.getInt(1) == 1)
  }

  test("a FILE cannot be cast to a variant yet") {
    val file = Literal.create(null, FileType())
    assert(Cast(file, VariantType).checkInputDataTypes().isFailure)
    assert(ToVariantObject(Literal.create(null, ArrayType(FileType())))
      .checkInputDataTypes().isFailure)
  }
}
