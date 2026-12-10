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

import java.sql.Timestamp
import java.time.{DateTimeException, LocalTime}

import org.apache.spark.{SparkArithmeticException, SparkRuntimeException}
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.util.DateTimeConstants.MILLIS_PER_SECOND
import org.apache.spark.sql.catalyst.util.DateTimeTestUtils
import org.apache.spark.sql.catalyst.util.DateTimeTestUtils.{withDefaultTimeZone, UTC}
import org.apache.spark.sql.catalyst.util.TimestampNanosTestUtils.foreachNanosPrecision
import org.apache.spark.sql.errors.QueryErrorsBase
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.{UTF8String, VariantVal}

/**
 * Test suite for data type casting expression [[Cast]] with ANSI mode enabled.
 */
class CastWithAnsiOnSuite extends CastSuiteBase with QueryErrorsBase {

  override def evalMode: EvalMode.Value = EvalMode.ANSI

  protected def checkInvalidCastFromNumericTypeToBinaryType(): Unit = {
    def checkNumericTypeCast(
        testValue: Any,
        srcType: DataType,
        to: DataType,
        expectedErrorClass: String,
        extraParams: Map[String, String] = Map.empty): Unit = {
      val expectedError = createCastMismatch(srcType, to, expectedErrorClass, extraParams)
      assert(cast(testValue, to).checkInputDataTypes() == expectedError)
    }

    // Integer types: suggest config change
    val configParams = Map(
      "config" -> toSQLConf(SQLConf.ANSI_ENABLED.key),
      "configVal" -> toSQLValue("false", StringType)
    )
    checkNumericTypeCast(1.toByte, ByteType, BinaryType, "CAST_WITH_CONF_SUGGESTION", configParams)
    checkNumericTypeCast(
      1.toShort, ShortType, BinaryType, "CAST_WITH_CONF_SUGGESTION", configParams)
    checkNumericTypeCast(1, IntegerType, BinaryType, "CAST_WITH_CONF_SUGGESTION", configParams)
    checkNumericTypeCast(1L, LongType, BinaryType, "CAST_WITH_CONF_SUGGESTION", configParams)

    // Floating types: no suggestion
    checkNumericTypeCast(1.0.toFloat, FloatType, BinaryType, "CAST_WITHOUT_SUGGESTION")
    checkNumericTypeCast(1.0, DoubleType, BinaryType, "CAST_WITHOUT_SUGGESTION")
  }

  private def isTryCast = evalMode == EvalMode.TRY

  private def testIntMaxAndMin(dt: DataType): Unit = {
    assert(Seq(IntegerType, ShortType, ByteType).contains(dt))
    Seq(Int.MaxValue + 1L, Int.MinValue - 1L).foreach { value =>
      checkExceptionInExpression[ArithmeticException](cast(value, dt), "overflow")
      checkExceptionInExpression[ArithmeticException](cast(Decimal(value.toString), dt), "overflow")
      checkExceptionInExpression[ArithmeticException](
        cast(Literal(value * 1.5f, FloatType), dt), "overflow")
      checkExceptionInExpression[ArithmeticException](
        cast(Literal(value * 1.0, DoubleType), dt), "overflow")
    }
  }

  private def testLongMaxAndMin(dt: DataType): Unit = {
    assert(Seq(LongType, IntegerType).contains(dt))
    Seq(Decimal(Long.MaxValue) + Decimal(1), Decimal(Long.MinValue) - Decimal(1)).foreach { value =>
      checkExceptionInExpression[ArithmeticException](
        cast(value, dt), "overflow")
      checkExceptionInExpression[ArithmeticException](
        cast((value * Decimal(1.1)).toFloat, dt), "overflow")
      checkExceptionInExpression[ArithmeticException](
        cast((value * Decimal(1.1)).toDouble, dt), "overflow")
    }
  }

  test("ANSI mode: Throw exception on casting out-of-range value to byte type") {
    testIntMaxAndMin(ByteType)
    Seq(Byte.MaxValue + 1, Byte.MinValue - 1).foreach { value =>
      checkExceptionInExpression[ArithmeticException](cast(value, ByteType), "overflow")
      checkExceptionInExpression[ArithmeticException](
        cast(Literal(value.toFloat, FloatType), ByteType), "overflow")
      checkExceptionInExpression[ArithmeticException](
        cast(Literal(value.toDouble, DoubleType), ByteType), "overflow")
    }

    Seq(Byte.MaxValue, 0.toByte, Byte.MinValue).foreach { value =>
      checkEvaluation(cast(value, ByteType), value)
      checkEvaluation(cast(value.toString, ByteType), value)
      checkEvaluation(cast(Decimal(value.toString), ByteType), value)
      checkEvaluation(cast(Literal(value.toFloat, FloatType), ByteType), value)
      checkEvaluation(cast(Literal(value.toDouble, DoubleType), ByteType), value)
    }
  }

  test("ANSI mode: Throw exception on casting out-of-range value to short type") {
    testIntMaxAndMin(ShortType)
    Seq(Short.MaxValue + 1, Short.MinValue - 1).foreach { value =>
      checkExceptionInExpression[ArithmeticException](cast(value, ShortType), "overflow")
      checkExceptionInExpression[ArithmeticException](
        cast(Literal(value.toFloat, FloatType), ShortType), "overflow")
      checkExceptionInExpression[ArithmeticException](
        cast(Literal(value.toDouble, DoubleType), ShortType), "overflow")
    }

    Seq(Short.MaxValue, 0.toShort, Short.MinValue).foreach { value =>
      checkEvaluation(cast(value, ShortType), value)
      checkEvaluation(cast(value.toString, ShortType), value)
      checkEvaluation(cast(Decimal(value.toString), ShortType), value)
      checkEvaluation(cast(Literal(value.toFloat, FloatType), ShortType), value)
      checkEvaluation(cast(Literal(value.toDouble, DoubleType), ShortType), value)
    }
  }

  test("ANSI mode: Throw exception on casting out-of-range value to int type") {
    testIntMaxAndMin(IntegerType)
    testLongMaxAndMin(IntegerType)

    Seq(Int.MaxValue, 0, Int.MinValue).foreach { value =>
      checkEvaluation(cast(value, IntegerType), value)
      checkEvaluation(cast(value.toString, IntegerType), value)
      checkEvaluation(cast(Decimal(value.toString), IntegerType), value)
      checkEvaluation(cast(Literal(value * 1.0, DoubleType), IntegerType), value)
    }
    checkEvaluation(cast(Int.MaxValue + 0.9D, IntegerType), Int.MaxValue)
    checkEvaluation(cast(Int.MinValue - 0.9D, IntegerType), Int.MinValue)
  }

  test("ANSI mode: Throw exception on casting out-of-range value to long type") {
    testLongMaxAndMin(LongType)

    Seq(Long.MaxValue, 0, Long.MinValue).foreach { value =>
      checkEvaluation(cast(value, LongType), value)
      checkEvaluation(cast(value.toString, LongType), value)
      checkEvaluation(cast(Decimal(value.toString), LongType), value)
    }
    checkEvaluation(cast(Long.MaxValue + 0.9F, LongType), Long.MaxValue)
    checkEvaluation(cast(Long.MinValue - 0.9F, LongType), Long.MinValue)
    checkEvaluation(cast(Long.MaxValue + 0.9D, LongType), Long.MaxValue)
    checkEvaluation(cast(Long.MinValue - 0.9D, LongType), Long.MinValue)
  }

  test("SPARK-60843: ANSI cast of a wide decimal to int/short/byte truncates exactly") {
    // BigDecimal-backed decimal(20, s) literals just inside and just outside each bound. The
    // in-range ones round up past the bound as a Double, which used to make them overflow.
    def wideDecimal(str: String, scale: Int): Literal = {
      // Decimal(BigDecimal, p, s) always keeps the BigDecimal-backed representation.
      val d = Decimal(BigDecimal(str), 20, scale)
      Literal(d)
    }
    Seq[(DataType, Int, String, Any, String, Any, String)](
      (IntegerType, 8, "2147483647.99999999", Int.MaxValue, "-2147483648.99999999",
        Int.MinValue, "0.00000001"),
      (ShortType, 13, "32767.9999999999999", Short.MaxValue, "-32768.9999999999999",
        Short.MinValue, "0.0000000000001"),
      (ByteType, 15, "127.999999999999999", Byte.MaxValue, "-128.999999999999999",
        Byte.MinValue, "0.000000000000001")
    ).foreach { case (dt, scale, maxStr, maxValue, minStr, minValue, ulp) =>
      checkEvaluation(cast(wideDecimal(maxStr, scale), dt), maxValue)
      checkEvaluation(cast(wideDecimal(minStr, scale), dt), minValue)
      // One unit in the last place past the integral bound overflows.
      Seq(
        BigDecimal(maxValue.toString) + 1 + BigDecimal(ulp),
        BigDecimal(minValue.toString) - 1 - BigDecimal(ulp)
      ).foreach { value =>
        val lit = wideDecimal(value.toString, scale)
        checkErrorInExpression[SparkArithmeticException](
          cast(lit, dt),
          "CAST_OVERFLOW",
          Map(
            "value" -> s"${value}BD",
            "sourceType" -> s"\"${DecimalType(20, scale).sql}\"",
            "targetType" -> s"\"${dt.sql}\"",
            "ansiConfig" -> "\"spark.sql.ansi.enabled\""))
      }
    }
    // In-range values whose fraction is close enough to 1 to round up as a Double, near a bound
    // or not, used to come back one too high.
    Seq[(DataType, Int, String, Any)](
      (IntegerType, 8, "2147483646.99999999", 2147483646),
      (IntegerType, 8, "-2147483647.99999999", -2147483647),
      (ShortType, 13, "32766.9999999999999", 32766.toShort),
      (ByteType, 15, "126.999999999999999", 126.toByte),
      (IntegerType, 18, "0.999999999999999999", 0),
      (IntegerType, 10, "1000000000.9999999999", 1000000000),
      (ShortType, 14, "12345.99999999999999", 12345.toShort),
      (ByteType, 16, "99.9999999999999999", 99.toByte)
    ).foreach { case (dt, scale, str, expected) =>
      checkEvaluation(cast(wideDecimal(str, scale), dt), expected)
    }
  }

  test("ANSI mode: Throw exception on casting out-of-range value to decimal type") {
    checkExceptionInExpression[ArithmeticException](
      cast(Literal("134.12"), DecimalType(3, 2)), "cannot be represented")
    checkExceptionInExpression[ArithmeticException](
      cast(Literal(BigDecimal(134.12)), DecimalType(3, 2)), "cannot be represented")
    checkExceptionInExpression[ArithmeticException](
      cast(Literal(134.12), DecimalType(3, 2)), "cannot be represented")
  }

  test("ANSI mode: disallow type conversions between Numeric types and Date type") {
    import DataTypeTestUtils.numericTypes
    checkInvalidCastFromNumericTypeToDateType()
    verifyCastFailure(
      cast(Literal(0L), DateType),
      DataTypeMismatch(
        "CAST_WITH_FUNC_SUGGESTION",
        Map(
          "srcType" -> "\"BIGINT\"",
          "targetType" -> "\"DATE\"",
          "functionNames" -> "`DATE_FROM_UNIX_DATE`")))
    val dateLiteral = Literal(1, DateType)
    numericTypes.foreach { numericType =>
      withClue(s"numericType = ${numericType.sql}") {
        verifyCastFailure(
          cast(dateLiteral, numericType),
          DataTypeMismatch(
            "CAST_WITH_FUNC_SUGGESTION",
            Map(
              "srcType" -> "\"DATE\"",
              "targetType" -> s""""${numericType.sql}"""",
              "functionNames" -> "`UNIX_DATE`")))
      }
    }
  }

  test("ANSI mode: disallow type conversions between Numeric types and Binary type") {
    import DataTypeTestUtils.numericTypes
    checkInvalidCastFromNumericTypeToBinaryType()
    val binaryLiteral = Literal(new Array[Byte](1.toByte), BinaryType)
    numericTypes.foreach { numericType =>
      assert(cast(binaryLiteral, numericType).checkInputDataTypes() ==
        DataTypeMismatch(
          errorSubClass = "CAST_WITHOUT_SUGGESTION",
          messageParameters = Map(
            "srcType" -> "\"BINARY\"",
            "targetType" -> toSQLType(numericType)
          )
        )
      )
    }
  }

  test("SPARK-49635: suggest try_cast for complex type casts") {
    // Array[Int] to Array[Binary]: canTryCast=true (uses canCast), canAnsiCast=false
    // Should suggest try_cast, not config
    val arrayIntType = ArrayType(IntegerType, containsNull = false)
    val arrayBinaryType = ArrayType(BinaryType, containsNull = false)
    val arrayIntLiteral = Literal.create(Seq(1, 2, 3), arrayIntType)

    val arrayResult = cast(arrayIntLiteral, arrayBinaryType).checkInputDataTypes()
    evalMode match {
      case EvalMode.ANSI =>
        assert(arrayResult ==
          DataTypeMismatch(
            errorSubClass = "CAST_WITH_FUNC_SUGGESTION",
            messageParameters = Map(
              "srcType" -> toSQLType(arrayIntType),
              "targetType" -> toSQLType(arrayBinaryType),
              "functionNames" -> "`try_cast`"
            )
          )
        )
      case _ =>
    }
  }

  test("ANSI mode: disallow variant cast to non-nullable types") {
    // Array
    val variantVal = new VariantVal(Array[Byte](12, 3), Array[Byte](1, 0, 0))
    val sourceArrayType = ArrayType(VariantType, containsNull = false)
    val targetArrayType = ArrayType(StringType, containsNull = false)
    val variantArray = Literal.create(Seq(variantVal), sourceArrayType)
    assert(cast(variantArray, targetArrayType).checkInputDataTypes() == DataTypeMismatch(
      errorSubClass = "CAST_WITHOUT_SUGGESTION",
      messageParameters = Map(
        "srcType" -> toSQLType(sourceArrayType),
        "targetType" -> toSQLType(targetArrayType)
      )
    ))
    // make sure containsNull = true works
    val targetArrayType2 = ArrayType(StringType, containsNull = true)
    assert(cast(variantArray, targetArrayType2).checkInputDataTypes() ==
      TypeCheckResult.TypeCheckSuccess)

    // Struct
    val sourceStructType = StructType(Array(StructField("v", VariantType, nullable = false)))
    val targetStructType = StructType(Array(StructField("v", StringType, nullable = false)))
    val variantStruct = Literal.create(Row(variantVal), sourceStructType)
    assert(cast(variantStruct, targetStructType).checkInputDataTypes() == DataTypeMismatch(
      errorSubClass = "CAST_WITHOUT_SUGGESTION",
      messageParameters = Map(
        "srcType" -> toSQLType(sourceStructType),
        "targetType" -> toSQLType(targetStructType)
      )
    ))
    // make sure nullable = true works
    val targetStructType2 = StructType(Array(StructField("v", StringType, nullable = true)))
    assert(cast(variantStruct, targetStructType2).checkInputDataTypes() ==
      TypeCheckResult.TypeCheckSuccess)

    // Map
    val sourceMapType = MapType(StringType, VariantType, valueContainsNull = false)
    val targetMapType = MapType(StringType, StringType, valueContainsNull = false)
    val variantMap = Literal.create(Map("k" -> variantVal), sourceMapType)
    assert(cast(variantMap, targetMapType).checkInputDataTypes() == DataTypeMismatch(
      errorSubClass = "CAST_WITHOUT_SUGGESTION",
      messageParameters = Map(
        "srcType" -> toSQLType(sourceMapType),
        "targetType" -> toSQLType(targetMapType)
      )
    ))
    // make sure valueContainsNull = true works
    val targetMapType2 = MapType(StringType, StringType, valueContainsNull = true)
    assert(cast(variantMap, targetMapType2).checkInputDataTypes() ==
      TypeCheckResult.TypeCheckSuccess)
  }

  test("ANSI mode: disallow type conversions between Datatime types and Boolean types") {
    val timestampLiteral = Literal(1L, TimestampType)
    val checkResult1 = cast(timestampLiteral, BooleanType).checkInputDataTypes()
    evalMode match {
      case EvalMode.ANSI =>
        assert(checkResult1 ==
          DataTypeMismatch(
            errorSubClass = "CAST_WITH_CONF_SUGGESTION",
            messageParameters = Map(
              "srcType" -> "\"TIMESTAMP\"",
              "targetType" -> "\"BOOLEAN\"",
              "config" -> "\"spark.sql.ansi.enabled\"",
              "configVal" -> "'false'"
            )
          )
        )
      case EvalMode.TRY =>
        assert(checkResult1 ==
          DataTypeMismatch(
            errorSubClass = "CAST_WITHOUT_SUGGESTION",
            messageParameters = Map(
              "srcType" -> "\"TIMESTAMP\"",
              "targetType" -> "\"BOOLEAN\""
            )
          )
        )
      case _ =>
    }

    val dateLiteral = Literal(1, DateType)
    val checkResult2 = cast(dateLiteral, BooleanType).checkInputDataTypes()
    evalMode match {
      case EvalMode.ANSI =>
        assert(checkResult2 ==
          DataTypeMismatch(
            errorSubClass = "CAST_WITH_CONF_SUGGESTION",
            messageParameters = Map(
              "srcType" -> "\"DATE\"",
              "targetType" -> "\"BOOLEAN\"",
              "config" -> "\"spark.sql.ansi.enabled\"",
              "configVal" -> "'false'"
            )
          )
        )
      case EvalMode.TRY =>
        assert(checkResult2 ==
          DataTypeMismatch(
            errorSubClass = "CAST_WITHOUT_SUGGESTION",
            messageParameters = Map(
              "srcType" -> "\"DATE\"",
              "targetType" -> "\"BOOLEAN\""
            )
          )
        )
      case _ =>
    }

    val booleanLiteral = Literal(true, BooleanType)
    val checkResult3 = cast(booleanLiteral, TimestampType).checkInputDataTypes()
    evalMode match {
      case EvalMode.ANSI =>
        assert(checkResult3 ==
          DataTypeMismatch(
            errorSubClass = "CAST_WITH_CONF_SUGGESTION",
            messageParameters = Map(
              "srcType" -> "\"BOOLEAN\"",
              "targetType" -> "\"TIMESTAMP\"",
              "config" -> "\"spark.sql.ansi.enabled\"",
              "configVal" -> "'false'"
            )
          )
        )
      case EvalMode.TRY =>
        assert(checkResult3 ==
          DataTypeMismatch(
            errorSubClass = "CAST_WITHOUT_SUGGESTION",
            messageParameters = Map(
              "srcType" -> "\"BOOLEAN\"",
              "targetType" -> "\"TIMESTAMP\""
            )
          )
        )
      case _ =>
    }

    val checkResult4 = cast(booleanLiteral, DateType).checkInputDataTypes()
    evalMode match {
      case EvalMode.ANSI =>
        assert(checkResult4 ==
          DataTypeMismatch(
            errorSubClass = "CAST_WITHOUT_SUGGESTION",
            messageParameters = Map(
              "srcType" -> "\"BOOLEAN\"",
              "targetType" -> "\"DATE\""
            )
          )
        )
      case EvalMode.TRY =>
        assert(checkResult4 ==
          DataTypeMismatch(
            errorSubClass = "CAST_WITHOUT_SUGGESTION",
            messageParameters = Map(
              "srcType" -> "\"BOOLEAN\"",
              "targetType" -> "\"DATE\""
            )
          )
        )
      case _ =>
    }
  }

  private def castErrMsg(v: Any, to: DataType, from: DataType = StringType): String = {
    s"The value ${toSQLValue(v, from)} of the type ${toSQLType(from)} " +
    s"cannot be cast to ${toSQLType(to)} because it is malformed."
  }

  private def castErrMsg(l: Literal, to: DataType, from: DataType): String = {
    s"The value ${toSQLValue(l.eval(), from)} of the type ${toSQLType(from)} " +
    s"cannot be cast to ${toSQLType(to)} because it is malformed."
  }

  test("cast from invalid string to numeric should throw NumberFormatException") {
    def check(value: String, dataType: DataType): Unit = {
      checkExceptionInExpression[NumberFormatException](cast(value, dataType),
        castErrMsg(value, dataType))
    }
    // cast to IntegerType
    Seq(IntegerType, ShortType, ByteType, LongType).foreach { dataType =>
      check("string", dataType)
      check("123-string", dataType)
      check("2020-07-19", dataType)
      check("1.23", dataType)
    }

    Seq(DoubleType, FloatType, DecimalType.USER_DEFAULT).foreach { dataType =>
      check("string", dataType)
      check("123.000.00", dataType)
      check("abc.com", dataType)
    }
  }

  protected def checkCastToNumericError(l: Literal, to: DataType,
      expectedDataTypeInErrorMsg: DataType, tryCastResult: Any): Unit = {
    checkExceptionInExpression[NumberFormatException](
      cast(l, to), castErrMsg("true", expectedDataTypeInErrorMsg))
  }

  test("cast from invalid string array to numeric array should throw NumberFormatException") {
    val array = Literal.create(Seq("123", "true", "f", null),
      ArrayType(StringType, containsNull = true))

    checkCastToNumericError(array, ArrayType(ByteType, containsNull = true), ByteType,
      Seq(123.toByte, null, null, null))
    checkCastToNumericError(array, ArrayType(ShortType, containsNull = true), ShortType,
      Seq(123.toShort, null, null, null))
    checkCastToNumericError(array, ArrayType(IntegerType, containsNull = true), IntegerType,
      Seq(123, null, null, null))
    checkCastToNumericError(array, ArrayType(LongType, containsNull = true), LongType,
      Seq(123L, null, null, null))
  }

  test("Fast fail for cast string type to decimal type in ansi mode") {
    checkEvaluation(cast("12345678901234567890123456789012345678", DecimalType(38, 0)),
      Decimal("12345678901234567890123456789012345678"))
    checkExceptionInExpression[ArithmeticException](
      cast("123456789012345678901234567890123456789", DecimalType(38, 0)),
      "NUMERIC_OUT_OF_SUPPORTED_RANGE")
    checkExceptionInExpression[ArithmeticException](
      cast("12345678901234567890123456789012345678", DecimalType(38, 1)),
      "cannot be represented as Decimal(38, 1)")

    checkEvaluation(cast("0.00000000000000000000000000000000000001", DecimalType(38, 0)),
      Decimal("0"))
    checkEvaluation(cast("0.00000000000000000000000000000000000000000001", DecimalType(38, 0)),
      Decimal("0"))
    checkEvaluation(cast("0.00000000000000000000000000000000000001", DecimalType(38, 18)),
      Decimal("0E-18"))
    checkEvaluation(cast("6E-120", DecimalType(38, 0)),
      Decimal("0"))

    checkEvaluation(cast("6E+37", DecimalType(38, 0)),
      Decimal("60000000000000000000000000000000000000"))
    checkExceptionInExpression[ArithmeticException](
      cast("6E+38", DecimalType(38, 0)),
      "NUMERIC_OUT_OF_SUPPORTED_RANGE")
    checkExceptionInExpression[ArithmeticException](
      cast("6E+37", DecimalType(38, 1)),
      "cannot be represented as Decimal(38, 1)")
    Seq("1e2147483647", "1.5e2147483647", "12e2147483647").foreach { s =>
      checkExceptionInExpression[ArithmeticException](
        cast(s, DecimalType(10, 2)),
        "NUMERIC_OUT_OF_SUPPORTED_RANGE")
    }

    checkExceptionInExpression[NumberFormatException](
      cast("abcd", DecimalType(38, 1)),
      castErrMsg("abcd", DecimalType(38, 1)))
  }

  test("SPARK-60119: cast string with a huge exponent to decimal with negative scale allowed") {
    withSQLConf(SQLConf.LEGACY_ALLOW_NEGATIVE_SCALE_OF_DECIMAL_ENABLED.key -> "true") {
      Seq("1e2147483647", "-1e2147483646", "12e2147483647", "1e100000000").foreach { str =>
        checkExceptionInExpression[ArithmeticException](
          cast(str, DecimalType(10, 2)),
          "cannot be represented as Decimal(10, 2)")
      }
      checkEvaluation(cast("0e2147483647", DecimalType(10, 2)), Decimal("0.00"))

      // The value is shown in plain notation unless its scale is hugely negative.
      Seq("1e2147483647" -> "1E+2147483647", "1e40" -> ("1" + "0" * 40)).foreach {
        case (str, value) =>
          def expr: Expression = cast(str, DecimalType(10, 2))
          if (!isTryCast) {
            def checkOutOfRange(eval: => Any): Unit = {
              checkError(
                exception = intercept[SparkArithmeticException](eval),
                condition = "NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION",
                parameters = Map(
                  "value" -> value,
                  "precision" -> "10",
                  "scale" -> "2",
                  "config" -> """"spark.sql.ansi.enabled""""),
                queryContext = Array(ExpectedContext(fragment = "", start = -1, stop = -1)))
            }
            // Interpreted, and both codegen paths without falling back to interpreted.
            checkOutOfRange(evaluateWithoutCodegen(expr))
            withSQLConf(
              SQLConf.CODEGEN_FACTORY_MODE.key -> CodegenObjectFactoryMode.CODEGEN_ONLY.toString) {
              checkOutOfRange(evaluateWithMutableProjection(expr))
              checkOutOfRange(evaluateWithUnsafeProjection(expr))
            }
          } else {
            checkEvaluation(expr, null)
          }
      }
    }
  }

  protected def checkCastToBooleanError(l: Literal, to: DataType, tryCastResult: Any): Unit = {
    checkExceptionInExpression[SparkRuntimeException](
      cast(l, to), """cannot be cast to "BOOLEAN"""")
  }

  test("ANSI mode: cast string to boolean with parse error") {
    checkCastToBooleanError(Literal("abc"), BooleanType, null)
    checkCastToBooleanError(Literal(""), BooleanType, null)
  }

  test("cast from timestamp II") {
    def checkCastToTimestampError(l: Literal, to: DataType): Unit = {
      checkExceptionInExpression[DateTimeException](
        cast(l, to),
        """cannot be cast to "TIMESTAMP" because it is malformed""")
    }
    checkCastToTimestampError(Literal(Double.NaN), TimestampType)
    checkCastToTimestampError(Literal(1.0 / 0.0), TimestampType)
    checkCastToTimestampError(Literal(Float.NaN), TimestampType)
    checkCastToTimestampError(Literal(1.0f / 0.0f), TimestampType)
    Seq(Long.MinValue.toDouble, Long.MaxValue.toDouble, Long.MinValue.toFloat,
      Long.MaxValue.toFloat).foreach { v =>
      checkExceptionInExpression[SparkArithmeticException](
        cast(Literal(v), TimestampType), "overflow")
    }
  }

  private def castOverflowErrMsg(v: Any, from: DataType, to: DataType): String = {
    s"The value ${toSQLValue(v, from)} of the type ${toSQLType(from)} cannot be " +
    s"cast to ${toSQLType(to)} due to an overflow."
  }

  test("cast a timestamp before the epoch 1970-01-01 00:00:00Z II") {
    withDefaultTimeZone(UTC) {
      val negativeTs = Timestamp.valueOf("1900-05-05 18:34:56.1")
      assert(negativeTs.getTime < 0)
      Seq(ByteType, ShortType, IntegerType).foreach { dt =>
        checkExceptionInExpression[SparkArithmeticException](
          cast(negativeTs, dt),
          castOverflowErrMsg(negativeTs, TimestampType, dt))
      }
    }
  }

  test("cast a timestamp before the epoch 1970-01-01 00:00:00Z") {
    withDefaultTimeZone(UTC) {
      val negativeTs = Timestamp.valueOf("1900-05-05 18:34:56.1")
      assert(negativeTs.getTime < 0)
      Seq(ByteType, ShortType, IntegerType).foreach { dt =>
        checkExceptionInExpression[SparkArithmeticException](
          cast(negativeTs, dt),
          castOverflowErrMsg(negativeTs, TimestampType, dt))
      }
      val expectedSecs = Math.floorDiv(negativeTs.getTime, MILLIS_PER_SECOND)
      checkEvaluation(cast(negativeTs, LongType), expectedSecs)
    }
  }

  test("cast from array II") {
    val array = Literal.create(Seq("123", "true", "f", null),
      ArrayType(StringType, containsNull = true))
    val array_notNull = Literal.create(Seq("123", "true", "f"),
      ArrayType(StringType, containsNull = false))

    {
      val to: DataType = ArrayType(BooleanType, containsNull = true)
      val ret = cast(array, to)
      assert(ret.resolved)
      checkCastToBooleanError(array, to, Seq(null, true, false, null))
    }

    {
      val to: DataType = ArrayType(BooleanType, containsNull = true)
      val ret = cast(array_notNull, to)
      assert(ret.resolved)
      checkCastToBooleanError(array_notNull, to, Seq(null, true, false))
    }

    {
      val ret = cast(array_notNull, ArrayType(BooleanType, containsNull = evalMode == EvalMode.TRY))
      assert(ret.resolved)
      if (!isTryCast) {
        checkExceptionInExpression[SparkRuntimeException](
          ret, """cannot be cast to "BOOLEAN"""")
      } else {
        checkEvaluation(ret, Array(null, true, false))
      }
    }
  }

  test("cast from array III") {
    val from: DataType = ArrayType(DoubleType, containsNull = false)
    val array = Literal.create(Seq(1.0, 2.0), from)
    val to: DataType = ArrayType(IntegerType, containsNull = isTryCast)
    val answer = Literal.create(Seq(1, 2), to).value
    checkEvaluation(cast(array, to), answer)

    val overflowArray = Literal.create(Seq(Int.MaxValue + 1.0D), from)
    if (!isTryCast) {
      checkExceptionInExpression[ArithmeticException](cast(overflowArray, to), "overflow")
    } else {
      checkEvaluation(cast(overflowArray, to), Array(null))
    }
  }

  test("cast from map II") {
    val map = Literal.create(
      Map("a" -> "123", "b" -> "true", "c" -> "f", "d" -> null),
      MapType(StringType, StringType, valueContainsNull = true))
    val map_notNull = Literal.create(
      Map("a" -> "123", "b" -> "true", "c" -> "f"),
      MapType(StringType, StringType, valueContainsNull = false))

    checkNullCast(MapType(StringType, IntegerType), MapType(StringType, StringType))

    {
      val to: DataType = MapType(StringType, BooleanType, valueContainsNull = true)
      val ret = cast(map, to)
      assert(ret.resolved)
      checkCastToBooleanError(map, to, Map("a" -> null, "b" -> true, "c" -> false, "d" -> null))
    }

    {
      val to: DataType = MapType(StringType, BooleanType, valueContainsNull = true)
      val ret = cast(map_notNull, to)
      assert(ret.resolved)
      checkCastToBooleanError(map_notNull, to, Map("a" -> null, "b" -> true, "c" -> false))
    }

    {
      val ret = cast(map, MapType(IntegerType, StringType, valueContainsNull = true))
      if (!isTryCast) {
        assert(ret.resolved)
        checkExceptionInExpression[NumberFormatException](
          ret,
          castErrMsg("a", IntegerType))
      } else {
        assert(!ret.resolved)
      }
    }

    {
      val ret = cast(map_notNull, MapType(StringType, BooleanType, valueContainsNull = false))
      if (!isTryCast) {
        assert(ret.resolved)
        checkExceptionInExpression[SparkRuntimeException](
          ret,
          castErrMsg("123", BooleanType))
      } else {
        assert(!ret.resolved)
      }
    }

    {
      val ret = cast(map_notNull, MapType(IntegerType, StringType, valueContainsNull = true))
      if (!isTryCast) {
        assert(ret.resolved)
        checkExceptionInExpression[NumberFormatException](
          ret,
          castErrMsg("a", IntegerType))
      } else {
        assert(!ret.resolved)
      }
    }
  }

  test("cast from map III") {
    val from: DataType = MapType(DoubleType, DoubleType, valueContainsNull = false)
    val map = Literal.create(Map(1.0 -> 2.0), from)
    val to: DataType = MapType(IntegerType, IntegerType, valueContainsNull = false)
    val answer = Literal.create(Map(1 -> 2), to).value
    if (!isTryCast) {
      checkEvaluation(cast(map, to), answer)

      Seq(
        Literal.create(Map((Int.MaxValue + 1.0) -> 2.0), from),
        Literal.create(Map(1.0 -> (Int.MinValue - 1.0)), from)).foreach { overflowMap =>
        checkExceptionInExpression[ArithmeticException](cast(overflowMap, to), "overflow")
      }
    }
  }

  test("cast from struct II") {
    checkNullCast(
      StructType(Seq(
        StructField("a", StringType),
        StructField("b", IntegerType))),
      StructType(Seq(
        StructField("a", StringType),
        StructField("b", StringType))))

    val struct = Literal.create(
      InternalRow(
        UTF8String.fromString("123"),
        UTF8String.fromString("true"),
        UTF8String.fromString("f"),
        null),
      StructType(Seq(
        StructField("a", StringType, nullable = true),
        StructField("b", StringType, nullable = true),
        StructField("c", StringType, nullable = true),
        StructField("d", StringType, nullable = true))))
    val struct_notNull = Literal.create(
      InternalRow(
        UTF8String.fromString("123"),
        UTF8String.fromString("true"),
        UTF8String.fromString("f")),
      StructType(Seq(
        StructField("a", StringType, nullable = false),
        StructField("b", StringType, nullable = false),
        StructField("c", StringType, nullable = false))))

    {
      val to: DataType = StructType(Seq(
        StructField("a", BooleanType, nullable = true),
        StructField("b", BooleanType, nullable = true),
        StructField("c", BooleanType, nullable = true),
        StructField("d", BooleanType, nullable = true)))
      val ret = cast(struct, to)
      assert(ret.resolved)
      checkCastToBooleanError(struct, to, InternalRow(null, true, false, null))
    }

    {
      val to: DataType = StructType(Seq(
        StructField("a", BooleanType, nullable = true),
        StructField("b", BooleanType, nullable = true),
        StructField("c", BooleanType, nullable = true)))
      val ret = cast(struct_notNull, to)
      assert(ret.resolved)
      checkCastToBooleanError(struct_notNull, to, InternalRow(null, true, false))
    }

    {
      val ret = cast(struct_notNull, StructType(Seq(
        StructField("a", BooleanType, nullable = true),
        StructField("b", BooleanType, nullable = true),
        StructField("c", BooleanType, nullable = false))))
      if (!isTryCast) {
        assert(ret.resolved)
        checkExceptionInExpression[SparkRuntimeException](
          ret,
          castErrMsg("123", BooleanType))
      } else {
        assert(!ret.resolved)
      }
    }
  }

  test("cast from struct III") {
    val from: DataType = StructType(Seq(StructField("a", DoubleType, nullable = false)))
    val struct = Literal.create(InternalRow(1.0), from)
    val to: DataType = StructType(Seq(StructField("a", IntegerType, nullable = isTryCast)))
    val answer = Literal.create(InternalRow(1), to).value
    checkEvaluation(cast(struct, to), answer)

    val overflowStruct = Literal.create(InternalRow(Int.MaxValue + 1.0), from)
    val ret = cast(overflowStruct, to)
    if (!isTryCast) {
      checkExceptionInExpression[ArithmeticException](ret, "overflow")
    } else {
      checkEvaluation(ret, Row(null))
    }
  }

  test("complex casting") {
    val complex = Literal.create(
      Row(
        Seq("123", "true", "f"),
        Map("a" -> "123", "b" -> "true", "c" -> "f"),
        Row(0)),
      StructType(Seq(
        StructField("a",
          ArrayType(StringType, containsNull = false), nullable = true),
        StructField("m",
          MapType(StringType, StringType, valueContainsNull = false), nullable = true),
        StructField("s",
          StructType(Seq(
            StructField("i", IntegerType, nullable = true)))))))

    val ret = cast(complex, StructType(Seq(
      StructField("a",
        ArrayType(IntegerType, containsNull = true), nullable = true),
      StructField("m",
        MapType(StringType, BooleanType, valueContainsNull = false), nullable = true),
      StructField("s",
        StructType(Seq(
          StructField("l", LongType, nullable = true)))))))

    if (!isTryCast) {
      assert(ret.resolved)
      checkExceptionInExpression[NumberFormatException](
        ret,
        castErrMsg("true", IntegerType))
    } else {
      assert(!ret.resolved)
    }
  }

  test("ANSI mode: cast string to timestamp with parse error") {
    DateTimeTestUtils.outstandingZoneIds.foreach { zid =>
      def checkCastWithParseError(str: String): Unit = {
        checkExceptionInExpression[DateTimeException](
          cast(Literal(str), TimestampType, Option(zid.getId)),
          castErrMsg(str, TimestampType))
      }

      checkCastWithParseError("123")
      checkCastWithParseError("2015-03-18 123142")
      checkCastWithParseError("2015-03-18T123123")
      checkCastWithParseError("2015-03-18X")
      checkCastWithParseError("2015/03/18")
      checkCastWithParseError("2015.03.18")
      checkCastWithParseError("20150318")
      checkCastWithParseError("2015-031-8")
      checkCastWithParseError("2015-03-18T12:03:17-0:70")
      checkCastWithParseError("abdef")
    }
  }

  test("SPARK-57211: ANSI mode cast string to nanosecond timestamp with parse error") {
    val invalidInputs = Seq(
      "123", "2015-03-18 123142", "2015-03-18X", "2015/03/18", "abdef", "2015-031-8")
    DateTimeTestUtils.outstandingZoneIds.foreach { zid =>
      foreachNanosPrecision { precision =>
        invalidInputs.foreach { str =>
          checkExceptionInExpression[DateTimeException](
            cast(Literal(str), TimestampLTZNanosType(precision), Option(zid.getId)),
            castErrMsg(str, TimestampLTZNanosType(precision)))
          checkExceptionInExpression[DateTimeException](
            cast(Literal(str), TimestampNTZNanosType(precision)),
            castErrMsg(str, TimestampNTZNanosType(precision)))
        }
      }
    }
  }

  test("SPARK-57838: ANSI mode cast string beyond the epoch-microsecond range to nanos") {
    // Same error as the micro types: the value does not fit the Long epoch-microseconds.
    Seq("+294247-01-10 04:00:54.775808", "-290308-12-21 19:59:05.224191999").foreach { str =>
      checkExceptionInExpression[DateTimeException](
        cast(Literal(str), TimestampNTZType), castErrMsg(str, TimestampNTZType))
      checkExceptionInExpression[DateTimeException](
        cast(Literal(str), TimestampNTZNanosType(9)), castErrMsg(str, TimestampNTZNanosType(9)))
      checkExceptionInExpression[DateTimeException](
        cast(Literal(s"${str}Z"), TimestampLTZNanosType(9), DateTimeTestUtils.UTC_OPT),
        castErrMsg(s"${str}Z", TimestampLTZNanosType(9)))
    }
  }

  test("ANSI mode: cast string to date with parse error") {
    DateTimeTestUtils.outstandingZoneIds.foreach { zid =>
      def checkCastWithParseError(str: String): Unit = {
        checkExceptionInExpression[DateTimeException](
          cast(Literal(str), DateType, Option(zid.getId)),
          castErrMsg(str, DateType))
      }

      checkCastWithParseError("2015-13-18")
      checkCastWithParseError("2015-03-128")
      checkCastWithParseError("2015/03/18")
      checkCastWithParseError("2015.03.18")
      checkCastWithParseError("20150318")
      checkCastWithParseError("2015-031-8")
      checkCastWithParseError("2015-03-18ABC")
      checkCastWithParseError("abdef")
    }
  }

  test("SPARK-26218: Fix the corner case of codegen when casting float to Integer") {
    checkExceptionInExpression[ArithmeticException](
      cast(cast(Literal("2147483648"), FloatType), IntegerType), "overflow")
  }

  test("SPARK-35720: cast invalid string input to timestamp without time zone") {
    Seq("00:00:00",
      "a",
      "123",
      "a2021-06-17",
      "2021-06-17abc",
      "2021-06-17 00:00:00ABC").foreach { invalidInput =>
      checkExceptionInExpression[DateTimeException](
        cast(invalidInput, TimestampNTZType),
        castErrMsg(invalidInput, TimestampNTZType))
    }
  }

  test("SPARK-39749: cast Decimal to string") {
    val input = Literal.create(Decimal(0.000000123), DecimalType(9, 9))
    checkEvaluation(cast(input, StringType), "0.000000123")
  }

  test("cast invalid string input to time") {
    Seq("a", "123", "00:00:00ABC", "24:00:00").foreach { invalidInput =>
      checkExceptionInExpression[DateTimeException](
        cast(invalidInput, TimeType()),
        castErrMsg(invalidInput, TimeType()))
    }
  }

  test("SPARK-57588: cast invalid string input to time reports the target precision") {
    for (precision <- TimeType.MIN_PRECISION to TimeType.MAX_PRECISION) {
      val invalidInput = "not a time"
      checkExceptionInExpression[DateTimeException](
        cast(invalidInput, TimeType(precision)),
        castErrMsg(invalidInput, TimeType(precision)))
    }
  }

  test("SPARK-52620: cast time to decimal with insufficient precision (ANSI on)") {
    // Create a time that will overflow Decimal(2, 0): 23:59:59 = 86399 seconds.
    val largeTime = Literal.create(LocalTime.of(23, 59, 59, 123456000), TimeType(6))
    // Decimal(2, 0) cannot hold 86399, so it should throw an exception in ANSI mode.
    if (!isTryCast) {
      // In ANSI mode, a NUMERIC_VALUE_OUT_OF_RANGE exception is thrown.
      checkError(
        exception = intercept[SparkArithmeticException](
          cast(largeTime, DecimalType(2, 0)).eval()
        ),
        condition = "NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION",
        parameters = Map(
          "value" -> "86399.123456000",
          "precision" -> "2",
          "scale" -> "0",
          "config" -> """"spark.sql.ansi.enabled""""
        ),
        queryContext = Array(ExpectedContext(fragment = "", start = -1, stop = -1))
      )
    } else {
      // In TRY_CAST mode, null is returned instead of throwing an exception.
      checkEvaluation(cast(largeTime, DecimalType(2, 0)), null)
    }
  }

  test("SPARK-52619: cast time to integral types with overflow with ansi on") {
    // Test overflow cases: 23:59:59 = 86399 seconds
    val largeTime6 = Literal.create(LocalTime.of(23, 59, 59, 123456000), TimeType(6))
    val largeTime4 = Literal.create(LocalTime.of(23, 59, 59, 678900000), TimeType(4))

    // Short and Byte should overflow and throw ArithmeticException (ANSI mode)
    // 86399 > Short.MaxValue (32767) and > Byte.MaxValue (127)
    Seq(
      (largeTime6, ShortType),
      (largeTime6, ByteType),
      (largeTime4, ShortType),
      (largeTime4, ByteType)
    ).foreach { case (timeValue, targetType) =>
      checkErrorInExpression[SparkArithmeticException](
        cast(timeValue, targetType),
        "CAST_OVERFLOW",
        Map(
          "value" -> s"TIME '${timeValue.toString}'",
          "sourceType" -> s"\"${timeValue.dataType.sql}\"",
          "targetType" -> s"\"${targetType.sql}\"",
          "ansiConfig" -> "\"spark.sql.ansi.enabled\""
        )
      )
    }
  }

  test("SPARK-54586: cast invalid UTF-8 binary to string should throw error") {
    checkExceptionInExpression[SparkRuntimeException](
      cast(invalidUtf8Literal, StringType),
      "CAST_INVALID_INPUT")

    // Valid UTF-8 should work
    checkEvaluation(cast(validUtf8Literal, StringType), UTF8String.fromString("Hello"))

    // Empty binary should work
    checkEvaluation(cast(emptyBinaryLiteral, StringType), UTF8String.fromString(""))
  }

  test("SPARK-54586: cast invalid UTF-8 with validation disabled (old behavior)") {
    withSQLConf(SQLConf.LEGACY_CAST_BINARY_TO_STRING_ALLOW_INVALID_UTF8.key -> "true") {
      // With validation disabled, invalid UTF-8 passes through (old behavior)
      val result = cast(invalidUtf8Literal, StringType).eval()
      assert(result != null, "Should not throw when validation is disabled")
      assert(!result.asInstanceOf[UTF8String].isValid(),
        "Result should contain invalid UTF-8")

      // Valid UTF-8 should still work
      checkEvaluation(cast(validUtf8Literal, StringType), UTF8String.fromString("Hello"))

      // Empty binary should work
      checkEvaluation(cast(emptyBinaryLiteral, StringType), UTF8String.fromString(""))
    }
  }

  test("SPARK-54586: cast array with invalid UTF-8 should throw") {
    // Only run this test when it's not try_cast
    // TryCastSuite inherits from CastWithAnsiOnSuite but overrides isTryCast to true
    if (!isTryCast) {
      val arrayLiteral = Literal.create(
        Seq(invalidUtf8Bytes),
        ArrayType(BinaryType, containsNull = false))

      // Should throw when casting array element
      checkExceptionInExpression[SparkRuntimeException](
        cast(arrayLiteral, ArrayType(StringType, containsNull = false)),
        "CAST_INVALID_INPUT")
    }
  }

  test("SPARK-54586: cast map with invalid UTF-8 value should throw") {
    if (!isTryCast) {
      val mapLiteral = Literal.create(
        Map("key" -> invalidUtf8Bytes),
        MapType(StringType, BinaryType, valueContainsNull = false))

      checkExceptionInExpression[SparkRuntimeException](
        cast(mapLiteral, MapType(StringType, StringType, valueContainsNull = false)),
        "CAST_INVALID_INPUT")
    }
  }

  test("SPARK-54586: cast struct with invalid UTF-8 field should throw") {
    if (!isTryCast) {
      val structLiteral = Literal.create(
        InternalRow(invalidUtf8Bytes),
        StructType(Seq(StructField("field", BinaryType, nullable = false))))

      checkExceptionInExpression[SparkRuntimeException](
        cast(structLiteral,
          StructType(Seq(StructField("field", StringType, nullable = false)))),
        "CAST_INVALID_INPUT")
    }
  }

  test("SPARK-54586: cast map with invalid UTF-8 key should throw") {
    if (!isTryCast) {
      val mapCast = cast(
        Literal.create(
          Map(invalidUtf8Bytes -> 1),
          MapType(BinaryType, IntegerType, valueContainsNull = false)),
        MapType(StringType, IntegerType, valueContainsNull = false))
      // An ANSI cast fails instead of returning a NULL key, so it passes the type check.
      assert(mapCast.checkInputDataTypes().isSuccess)
      checkExceptionInExpression[SparkRuntimeException](mapCast, "CAST_INVALID_INPUT")
    }
  }

  test("SPARK-54586: invalid UTF-8 error reports the target type") {
    if (!isTryCast) {
      val binary = Literal.create(Array[Byte](0x80.toByte), BinaryType)
      Seq(
        StringType -> "\"STRING\"",
        StringType("UTF8_LCASE") -> "\"STRING COLLATE UTF8_LCASE\"",
        VarcharType(5) -> "\"VARCHAR(5)\"").foreach { case (targetType, expected) =>
        def checkInvalidUtf8(eval: => Any): Unit = {
          checkError(
            exception = intercept[SparkRuntimeException](eval),
            condition = "CAST_INVALID_INPUT",
            parameters = Map(
              "expression" -> "\\x80",
              "sourceType" -> "\"BINARY\"",
              "targetType" -> expected,
              "ansiConfig" -> "\"spark.sql.ansi.enabled\""),
            queryContext = Array(ExpectedContext(fragment = "", start = -1, stop = -1)))
        }
        def expr: Expression = cast(binary, targetType)
        // Interpreted, and both codegen paths without falling back to interpreted.
        checkInvalidUtf8(evaluateWithoutCodegen(expr))
        withSQLConf(
          SQLConf.CODEGEN_FACTORY_MODE.key -> CodegenObjectFactoryMode.CODEGEN_ONLY.toString) {
          checkInvalidUtf8(evaluateWithMutableProjection(expr))
          checkInvalidUtf8(evaluateWithUnsafeProjection(expr))
        }
      }
    }
  }
}
