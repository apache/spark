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

package org.apache.spark.sql.catalyst

import java.math.{BigDecimal => JavaBigDecimal}
import java.time.{Duration, Instant, LocalDate, LocalDateTime, LocalTime, Period}
import java.time.temporal.ChronoUnit

import org.apache.spark.{SparkFunSuite, SparkIllegalArgumentException}
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{
  BoundReference,
  GenericInternalRow,
  InterpretedSafeProjection,
  UnsafeArrayData}
import org.apache.spark.sql.catalyst.expressions.codegen.GenerateUnsafeProjection
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.catalyst.util.{ArrayBasedMapData, DateTimeConstants, DateTimeUtils, GenericArrayData, IntervalUtils, STUtils}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.sql.types.DayTimeIntervalType._
import org.apache.spark.sql.types.YearMonthIntervalType._
import org.apache.spark.unsafe.types.{BinaryView, TimestampNanosVal, UTF8String}

class CatalystTypeConvertersSuite extends SparkFunSuite with SQLHelper {

  private val simpleTypes: Seq[DataType] = Seq(
    StringType,
    DateType,
    BooleanType,
    ByteType,
    ShortType,
    IntegerType,
    LongType,
    FloatType,
    DoubleType,
    DecimalType.SYSTEM_DEFAULT,
    DecimalType.USER_DEFAULT)

  test("null handling in rows") {
    val schema = StructType(simpleTypes.map(t => StructField(t.getClass.getName, t)))
    val convertToCatalyst = CatalystTypeConverters.createToCatalystConverter(schema)
    val convertToScala = CatalystTypeConverters.createToScalaConverter(schema)

    val scalaRow = Row.fromSeq(Seq.fill(simpleTypes.length)(null))
    assert(convertToScala(convertToCatalyst(scalaRow)) === scalaRow)
  }

  test("null handling for individual values") {
    for (dataType <- simpleTypes) {
      assert(CatalystTypeConverters.createToScalaConverter(dataType)(null) === null)
    }
  }

  test("STRUCT and OBJECT use Row converters") {
    val fields = Array(StructField("i", IntegerType), StructField("s", StringType))
    val input = Row(1, "a")

    Seq(StructType(fields), SqlObjectType(fields)).foreach { dataType =>
      val toCatalyst = CatalystTypeConverters.createToCatalystConverter(dataType)
      val toScala = CatalystTypeConverters.createToScalaConverter(dataType)
      val catalyst = toCatalyst(input).asInstanceOf[InternalRow]

      assert(catalyst.getInt(0) === 1)
      assert(catalyst.getUTF8String(1).toString === "a")
      val result = toScala(catalyst).asInstanceOf[Row]
      assert(result.toSeq === input.toSeq)
      assert(result.schema === StructType(fields))
    }
  }

  test("interpreted safe projection converts unsafe STRUCT and OBJECT layouts to safe rows") {
    val fields = Array(StructField("i", IntegerType))

    Seq[DataType](StructType(fields), SqlObjectType(fields)).foreach { dataType =>
      val unsafeProj = GenerateUnsafeProjection.generate(
        Seq(BoundReference(0, dataType, nullable = false)))
      val safeProj = InterpretedSafeProjection.createProjection(
        Seq(BoundReference(0, dataType, nullable = false)))

      val unsafeInput = unsafeProj(InternalRow(InternalRow(1)))
      val result = safeProj(unsafeInput).getStruct(0, fields.length)
      unsafeProj(InternalRow(InternalRow(2)))

      assert(result.isInstanceOf[GenericInternalRow])
      assert(result.getInt(0) === 1)
    }
  }

  test("InternalRow writer copies STRUCT and OBJECT layouts") {
    val fields = Array(StructField("i", IntegerType))

    Seq(StructType(fields), SqlObjectType(fields)).foreach { dataType =>
      val nested = new GenericInternalRow(Array[Any](1))
      val output = new GenericInternalRow(1)

      InternalRow.getWriter(0, dataType)(output, nested)
      nested.setInt(0, 2)
      assert(output.getStruct(0, fields.length).getInt(0) === 1)
    }
  }

  test("option handling in convertToCatalyst") {
    // convertToCatalyst doesn't handle unboxing from Options. This is inconsistent with
    // createToCatalystConverter but it may not actually matter as this is only called internally
    // in a handful of places where we don't expect to receive Options.
    assert(CatalystTypeConverters.convertToCatalyst(Some(123)) === Some(123))
  }

  test("option handling in createToCatalystConverter") {
    assert(CatalystTypeConverters.createToCatalystConverter(IntegerType)(Some(123)) === 123)
  }

  test("primitive array handling") {
    val intArray = Array(1, 100, 10000)
    val intUnsafeArray = UnsafeArrayData.fromPrimitiveArray(intArray)
    val intArrayType = ArrayType(IntegerType, false)
    assert(CatalystTypeConverters.createToScalaConverter(intArrayType)(intUnsafeArray) === intArray)

    val doubleArray = Array(1.1, 111.1, 11111.1)
    val doubleUnsafeArray = UnsafeArrayData.fromPrimitiveArray(doubleArray)
    val doubleArrayType = ArrayType(DoubleType, false)
    assert(CatalystTypeConverters.createToScalaConverter(doubleArrayType)(doubleUnsafeArray)
      === doubleArray)
  }

  test("An array with null handling") {
    val intArray = Array(1, null, 100, null, 10000)
    val intGenericArray = new GenericArrayData(intArray)
    val intArrayType = ArrayType(IntegerType, true)
    assert(CatalystTypeConverters.createToScalaConverter(intArrayType)(intGenericArray)
      === intArray)
    assert(CatalystTypeConverters.createToCatalystConverter(intArrayType)(intArray)
      == intGenericArray)

    val doubleArray = Array(1.1, null, 111.1, null, 11111.1)
    val doubleGenericArray = new GenericArrayData(doubleArray)
    val doubleArrayType = ArrayType(DoubleType, true)
    assert(CatalystTypeConverters.createToScalaConverter(doubleArrayType)(doubleGenericArray)
      === doubleArray)
    assert(CatalystTypeConverters.createToCatalystConverter(doubleArrayType)(doubleArray)
      == doubleGenericArray)
  }

  test("converting a wrong value to the struct type") {
    val structType = new StructType().add("f1", IntegerType)
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        CatalystTypeConverters.createToCatalystConverter(structType)("test")
      },
      condition = "INVALID_EXTERNAL_VALUE",
      parameters = Map(
        "other" -> "test",
        "otherClass" -> "java.lang.String",
        "dataType" -> "struct<f1:int>"))
  }

  test("converting a wrong value to the map type") {
    val mapType = MapType(StringType, IntegerType, false)
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        CatalystTypeConverters.createToCatalystConverter(mapType)("test")
      },
      condition = "_LEGACY_ERROR_TEMP_3221",
      parameters = Map(
        "other" -> "test",
        "otherClass" -> "java.lang.String",
        "keyType" -> "string",
        "valueType" -> "int"))
  }

  test("converting a wrong value to the array type") {
    val arrayType = ArrayType(IntegerType, true)
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        CatalystTypeConverters.createToCatalystConverter(arrayType)("test")
      },
      condition = "_LEGACY_ERROR_TEMP_3220",
      parameters = Map(
        "other" -> "test",
        "otherClass" -> "java.lang.String",
        "elementType" -> "int"))
  }

  test("converting a wrong value to the decimal type") {
    val decimalType = DecimalType(10, 0)
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        CatalystTypeConverters.createToCatalystConverter(decimalType)("test")
      },
      condition = "INVALID_EXTERNAL_VALUE",
      parameters = Map(
        "other" -> "test",
        "otherClass" -> "java.lang.String",
        "dataType" -> "decimal(10,0)"))
  }

  test("SPARK-51941: convert BigDecimal to Decimal") {
    val expected = Decimal("0.01")
    val bigDecimal = BigDecimal("0.01")
    assert(CatalystTypeConverters.convertToCatalyst(bigDecimal) === expected)
    val javaBigDecimal = new JavaBigDecimal("0.01")
    assert(CatalystTypeConverters.convertToCatalyst(javaBigDecimal) === expected)
  }

  test("converting a wrong value to the string type") {
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        CatalystTypeConverters.createToCatalystConverter(StringType)(0.1)
      },
      condition = "INVALID_EXTERNAL_VALUE",
      parameters = Map(
        "other" -> "0.1",
        "otherClass" -> "java.lang.Double",
        "dataType" -> "STRING"))
  }

  test("SPARK-24571: convert Char to String") {
    val chr: Char = 'X'
    val converter = CatalystTypeConverters.createToCatalystConverter(StringType)
    val expected = UTF8String.fromString("X")
    assert(converter(chr) === expected)
    assert(CatalystTypeConverters.convertToCatalyst('a') === UTF8String.fromString("a"))
  }

  test("SPARK-33390: Make Literal support char array") {
    val ac = Array('a', 'c')
    val converter = CatalystTypeConverters.createToCatalystConverter(StringType)
    val expected = UTF8String.fromString(String.valueOf(ac))
    assert(converter(ac) === expected)
  }

  test("SPARK-33330: convert Java enums to strings") {
    val converter = CatalystTypeConverters.createToCatalystConverter(StringType)
    // ChronoUnit overrides toString() ("HalfDays"), so this checks that name() is used.
    assert(converter(ChronoUnit.HALF_DAYS) === UTF8String.fromString("HALF_DAYS"))

    val arrayConverter = CatalystTypeConverters.createToCatalystConverter(ArrayType(StringType))
    val expected = new GenericArrayData(
      Array(UTF8String.fromString("DAYS"), UTF8String.fromString("HALF_DAYS")))
    assert(arrayConverter(Seq(ChronoUnit.DAYS, ChronoUnit.HALF_DAYS)) === expected)
  }

  test("converting java.time.Instant to TimestampType") {
    Seq(
      "0101-02-16T10:11:32Z",
      "1582-10-02T01:02:03.04Z",
      "1582-12-31T23:59:59.999999Z",
      "1970-01-01T00:00:01.123Z",
      "1972-12-31T23:59:59.123456Z",
      "2019-02-16T18:12:30Z",
      "2119-03-16T19:13:31Z").foreach { timestamp =>
      val input = Instant.parse(timestamp)
      val result = CatalystTypeConverters.convertToCatalyst(input)
      val expected = DateTimeUtils.instantToMicros(input)
      assert(result === expected)
    }
  }

  test("converting TimestampType to java.time.Instant") {
    withSQLConf(SQLConf.DATETIME_JAVA8API_ENABLED.key -> "true") {
      Seq(
        -9463427405253013L,
        -244000001L,
        0L,
        99628200102030L,
        1543749753123456L).foreach { us =>
        val instant = DateTimeUtils.microsToInstant(us)
        assert(CatalystTypeConverters.createToScalaConverter(TimestampType)(us) === instant)
      }
    }
  }

  test("SPARK-35664: converting java.time.LocalDateTime to TimestampNTZType") {
    Seq(
      "0101-02-16T10:11:32",
      "1582-10-02T01:02:03.04",
      "1582-12-31T23:59:59.999999",
      "1970-01-01T00:00:01.123",
      "1972-12-31T23:59:59.123456",
      "2019-02-16T18:12:30",
      "2119-03-16T19:13:31").foreach { text =>
      val input = LocalDateTime.parse(text)
      val result = CatalystTypeConverters.convertToCatalyst(input)
      val expected = DateTimeUtils.localDateTimeToMicros(input)
      assert(result === expected)
    }
  }

  test("SPARK-35664: converting TimestampNTZType to java.time.LocalDateTime") {
    Seq(
      -9463427405253013L,
      -244000001L,
      0L,
      99628200102030L,
      1543749753123456L).foreach { us =>
      val localDateTime = DateTimeUtils.microsToLocalDateTime(us)
      assert(CatalystTypeConverters.createToScalaConverter(TimestampNTZType)(us) ===
        localDateTime)
    }
  }

  test("SPARK-57033: converting java.time.LocalDateTime to TimestampNTZNanosType") {
    Seq(
      "0001-01-01T00:00:00",
      "1582-10-02T01:02:03.04",
      "1582-12-31T23:59:59.999999999",
      "1970-01-01T00:00:00.000000001",
      "1972-12-31T23:59:59.123456789",
      "2019-02-26T16:56:00.123456789",
      "9999-12-31T23:59:59.999999999").foreach { text =>
      val input = LocalDateTime.parse(text)
      Seq(7, 8, 9).foreach { p =>
        val dt = TimestampNTZNanosType(p)
        val result = CatalystTypeConverters.createToCatalystConverter(dt)(input)
        val expected = DateTimeUtils.localDateTimeToTimestampNanos(input, p)
        assert(result === expected)
      }
    }
  }

  test("SPARK-57033: converting TimestampNTZNanosType to java.time.LocalDateTime") {
    Seq(
      "1582-10-02T01:02:03.04",
      "1582-12-31T23:59:59.999999999",
      "1970-01-01T00:00:00.000000001",
      "1972-12-31T23:59:59.123456789",
      "2019-02-26T16:56:00.123456789",
      "9999-12-31T23:59:59.999999999").foreach { text =>
      val ldt = LocalDateTime.parse(text)
      val v = DateTimeUtils.localDateTimeToTimestampNanos(ldt, precision = 9)
      Seq(7, 8, 9).foreach { p =>
        val dt = TimestampNTZNanosType(p)
        assert(CatalystTypeConverters.createToScalaConverter(dt)(v) === ldt)
      }
    }
  }

  test("SPARK-57033: converting java.time.Instant to TimestampLTZNanosType") {
    Seq(
      "0001-01-01T00:00:00Z",
      "1582-10-02T01:02:03.04Z",
      "1582-12-31T23:59:59.999999999Z",
      "1970-01-01T00:00:00.000000001Z",
      "1972-12-31T23:59:59.123456789Z",
      "2019-02-26T16:56:00.123456789Z",
      "9999-12-31T23:59:59.999999999Z").foreach { text =>
      val input = Instant.parse(text)
      Seq(7, 8, 9).foreach { p =>
        val dt = TimestampLTZNanosType(p)
        val result = CatalystTypeConverters.createToCatalystConverter(dt)(input)
        val expected = DateTimeUtils.instantToTimestampNanos(input, p)
        assert(result === expected)
      }
    }
  }

  test("SPARK-57033: converting TimestampLTZNanosType to java.time.Instant") {
    Seq(
      "1582-10-02T01:02:03.04Z",
      "1582-12-31T23:59:59.999999999Z",
      "1970-01-01T00:00:00.000000001Z",
      "1972-12-31T23:59:59.123456789Z",
      "2019-02-26T16:56:00.123456789Z",
      "9999-12-31T23:59:59.999999999Z").foreach { text =>
      val instant = Instant.parse(text)
      val v = DateTimeUtils.instantToTimestampNanos(instant, precision = 9)
      Seq(7, 8, 9).foreach { p =>
        val dt = TimestampLTZNanosType(p)
        assert(CatalystTypeConverters.createToScalaConverter(dt)(v) === instant)
      }
    }
  }

  test("SPARK-57033: TimestampLTZNanosType -> Instant ignores java8 API flag") {
    val instant = Instant.parse("2019-02-26T16:56:00.123456789Z")
    val v = DateTimeUtils.instantToTimestampNanos(instant, precision = 9)
    val dt = TimestampLTZNanosType()
    Seq("true", "false").foreach { flag =>
      withSQLConf(SQLConf.DATETIME_JAVA8API_ENABLED.key -> flag) {
        assert(CatalystTypeConverters.createToCatalystConverter(dt)(instant) === v)
        assert(CatalystTypeConverters.createToScalaConverter(dt)(v) === instant)
      }
    }
  }

  test("SPARK-57033: TimestampNanosConverter null handling in rows") {
    val schema = StructType(
      StructField("ntz", TimestampNTZNanosType(9), nullable = true) ::
        StructField("ltz", TimestampLTZNanosType(9), nullable = true) :: Nil)
    val toCat = CatalystTypeConverters.createToCatalystConverter(schema)
    val toScala = CatalystTypeConverters.createToScalaConverter(schema)
    // Reference value to ensure non-null cells are kept as-is.
    val ldt = LocalDateTime.parse("2019-02-26T16:56:00.123456789")
    val instant = Instant.parse("2019-02-26T16:56:00.987654321Z")
    val row = Row(ldt, instant)
    val catalystRow = toCat(row).asInstanceOf[InternalRow]
    assert(catalystRow.getTimestampNTZNanos(0) ===
      DateTimeUtils.localDateTimeToTimestampNanos(ldt, precision = 9))
    assert(catalystRow.getTimestampLTZNanos(1) ===
      DateTimeUtils.instantToTimestampNanos(instant, precision = 9))
    assert(toScala(catalystRow) === row)
    // Null row.
    val nullRow = Row.fromSeq(Seq(null, null))
    assert(toScala(toCat(nullRow)) === nullRow)
  }

  test("SPARK-57033: TimestampNTZNanosType converter truncates sub-micro to precision") {
    val ldt = LocalDateTime.parse("2019-02-26T16:56:00.123456789")
    val negativeEpochLdt = LocalDateTime.parse("1969-12-31T23:59:59.123456789")
    val cases = Map(7 -> 700, 8 -> 780, 9 -> 789)
    Seq(ldt, negativeEpochLdt).foreach { input =>
      cases.foreach { case (p, expectedNanosWithinMicro) =>
        val dt = TimestampNTZNanosType(p)
        val v = CatalystTypeConverters.createToCatalystConverter(dt)(input)
          .asInstanceOf[TimestampNanosVal]
        assert(v.nanosWithinMicro === expectedNanosWithinMicro,
          s"input=$input, precision=$p: expected $expectedNanosWithinMicro, " +
            s"got ${v.nanosWithinMicro}")
      }
    }
  }

  test("SPARK-57033: TimestampLTZNanosType converter truncates sub-micro to precision") {
    val instant = Instant.parse("2019-02-26T16:56:00.123456789Z")
    val negativeEpochInstant = Instant.parse("1969-12-31T23:59:59.123456789Z")
    val cases = Map(7 -> 700, 8 -> 780, 9 -> 789)
    Seq(instant, negativeEpochInstant).foreach { input =>
      cases.foreach { case (p, expectedNanosWithinMicro) =>
        val dt = TimestampLTZNanosType(p)
        val v = CatalystTypeConverters.createToCatalystConverter(dt)(input)
          .asInstanceOf[TimestampNanosVal]
        assert(v.nanosWithinMicro === expectedNanosWithinMicro,
          s"input=$input, precision=$p: expected $expectedNanosWithinMicro, " +
            s"got ${v.nanosWithinMicro}")
      }
    }
  }

  test("SPARK-57033: TimestampNTZNanosType converter rejects wrong external type") {
    val dt = TimestampNTZNanosType(9)
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        CatalystTypeConverters.createToCatalystConverter(dt)("not-a-LocalDateTime")
      },
      condition = "INVALID_EXTERNAL_VALUE",
      parameters = Map(
        "other" -> "not-a-LocalDateTime",
        "otherClass" -> "java.lang.String",
        "dataType" -> "TIMESTAMP_NTZ(9)"))
    // An `Instant` is also not accepted - the NTZ nano converter is wall-clock only.
    val instant = Instant.parse("2019-02-26T16:56:00.123456789Z")
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        CatalystTypeConverters.createToCatalystConverter(dt)(instant)
      },
      condition = "INVALID_EXTERNAL_VALUE",
      parameters = Map(
        "other" -> instant.toString,
        "otherClass" -> "java.time.Instant",
        "dataType" -> "TIMESTAMP_NTZ(9)"))
  }

  test("SPARK-57033: TimestampLTZNanosType converter rejects wrong external type") {
    val dt = TimestampLTZNanosType(9)
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        CatalystTypeConverters.createToCatalystConverter(dt)("not-an-Instant")
      },
      condition = "INVALID_EXTERNAL_VALUE",
      parameters = Map(
        "other" -> "not-an-Instant",
        "otherClass" -> "java.lang.String",
        "dataType" -> "TIMESTAMP_LTZ(9)"))
    // A `LocalDateTime` is also not accepted - LTZ requires an absolute instant.
    val ldt = LocalDateTime.parse("2019-02-26T16:56:00.123456789")
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        CatalystTypeConverters.createToCatalystConverter(dt)(ldt)
      },
      condition = "INVALID_EXTERNAL_VALUE",
      parameters = Map(
        "other" -> ldt.toString,
        "otherClass" -> "java.time.LocalDateTime",
        "dataType" -> "TIMESTAMP_LTZ(9)"))
    // The legacy `java.sql.Timestamp` external type is intentionally out of scope for
    // `TimestampLTZNanosType` (see SPARK-57033). Verify it is rejected, not silently
    // accepted via a fallback.
    val ts = java.sql.Timestamp.from(Instant.parse("2019-02-26T16:56:00.123456789Z"))
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        CatalystTypeConverters.createToCatalystConverter(dt)(ts)
      },
      condition = "INVALID_EXTERNAL_VALUE",
      parameters = Map(
        "other" -> ts.toString,
        "otherClass" -> "java.sql.Timestamp",
        "dataType" -> "TIMESTAMP_LTZ(9)"))
  }

  test("SPARK-57033: nested nanos timestamp types in arrays / maps / structs") {
    val ldt = LocalDateTime.parse("2019-02-26T16:56:00.123456789")
    val instant = Instant.parse("2019-02-26T16:56:00.987654321Z")
    val ldtNano = DateTimeUtils.localDateTimeToTimestampNanos(ldt, precision = 9)
    val instantNano = DateTimeUtils.instantToTimestampNanos(instant, precision = 9)

    // Array of TimestampNTZNanosType.
    val ntzArrayType = ArrayType(TimestampNTZNanosType(9), containsNull = true)
    val ldts = Seq(ldt, null, ldt)
    val catArr = CatalystTypeConverters.createToCatalystConverter(ntzArrayType)(ldts)
      .asInstanceOf[GenericArrayData]
    assert(catArr.numElements() === 3)
    assert(catArr.get(0, TimestampNTZNanosType(9)) === ldtNano)
    assert(catArr.isNullAt(1))
    assert(catArr.get(2, TimestampNTZNanosType(9)) === ldtNano)
    assert(CatalystTypeConverters.createToScalaConverter(ntzArrayType)(catArr) === ldts)

    // Map of (String -> TimestampLTZNanosType).
    val ltzMapType = MapType(StringType, TimestampLTZNanosType(9), valueContainsNull = true)
    val instants = Map[String, Instant]("a" -> instant, "b" -> null)
    val catMap = CatalystTypeConverters.createToCatalystConverter(ltzMapType)(instants)
    val backMap = CatalystTypeConverters.createToScalaConverter(ltzMapType)(catMap)
      .asInstanceOf[Map[Any, Any]]
    assert(backMap("a") === instant)
    assert(backMap("b") == null)

    // Struct with both nano fields plus a non-nano field, and a null row.
    val nestedStruct = StructType(
      StructField("ntz", TimestampNTZNanosType(9), nullable = true) ::
        StructField("ltz", TimestampLTZNanosType(9), nullable = true) ::
        StructField("name", StringType, nullable = true) :: Nil)
    val outerStruct = StructType(StructField("inner", nestedStruct, nullable = true) :: Nil)
    val outerToCat = CatalystTypeConverters.createToCatalystConverter(outerStruct)
    val outerToScala = CatalystTypeConverters.createToScalaConverter(outerStruct)
    val outerRow = Row(Row(ldt, instant, "abc"))
    val nullOuterRow = Row(null)
    assert(outerToScala(outerToCat(outerRow)) === outerRow)
    assert(outerToScala(outerToCat(nullOuterRow)) === nullOuterRow)
  }

  test("converting java.time.LocalDate to DateType") {
    Seq(
      "0101-02-16",
      "1582-10-02",
      "1582-12-31",
      "1970-01-01",
      "1972-12-31",
      "2019-02-16",
      "2119-03-16").foreach { date =>
      val input = LocalDate.parse(date)
      val result = CatalystTypeConverters.convertToCatalyst(input)
      val expected = DateTimeUtils.localDateToDays(input)
      assert(result === expected)
    }
  }

  test("converting DateType to java.time.LocalDate") {
    withSQLConf(SQLConf.DATETIME_JAVA8API_ENABLED.key -> "true") {
      Seq(
        -701265,
        -371419,
        -199722,
        -1,
        0,
        967,
        2094,
        17877,
        24837,
        1110657).foreach { days =>
        val localDate = DateTimeUtils.daysToLocalDate(days)
        assert(CatalystTypeConverters.createToScalaConverter(DateType)(days) === localDate)
      }
    }
  }

  test("SPARK-34605: converting java.time.Duration to DayTimeIntervalType") {
    Seq(
      Duration.ZERO,
      Duration.ofNanos(1),
      Duration.ofNanos(-1),
      Duration.ofSeconds(0, Long.MaxValue),
      Duration.ofSeconds(0, Long.MinValue),
      Duration.ofDays(106751991),
      Duration.ofDays(-106751991)).foreach { input =>
      val result = CatalystTypeConverters.convertToCatalyst(input)
      val expected = IntervalUtils.durationToMicros(input)
      assert(result === expected)
    }

    val errMsg = intercept[ArithmeticException] {
      IntervalUtils.durationToMicros(Duration.ofSeconds(Long.MaxValue, Long.MaxValue))
    }.getMessage
    assert(errMsg == null || errMsg.contains("overflow"))
  }

  test("SPARK-35726: Truncate java.time.Duration by fields of day-time interval type") {
    val duration = Duration.ofSeconds(90061, 1000000023)
    Seq((DayTimeIntervalType(DAY), 86400000000L, -86400000000L),
      (DayTimeIntervalType(DAY, HOUR), 90000000000L, -90000000000L),
      (DayTimeIntervalType(DAY, MINUTE), 90060000000L, -90060000000L),
      (DayTimeIntervalType(DAY, SECOND), 90062000000L, -90062000001L),
      (DayTimeIntervalType(HOUR), 90000000000L, -90000000000L),
      (DayTimeIntervalType(HOUR, MINUTE), 90060000000L, -90060000000L),
      (DayTimeIntervalType(HOUR, SECOND), 90062000000L, -90062000001L),
      (DayTimeIntervalType(MINUTE), 90060000000L, -90060000000L),
      (DayTimeIntervalType(MINUTE, SECOND), 90062000000L, -90062000001L),
      (DayTimeIntervalType(SECOND), 90062000000L, -90062000001L))
      .foreach { case (dt, positive, negative) =>
        assert(CatalystTypeConverters.createToCatalystConverter(dt)(duration) == positive)
        assert(
          CatalystTypeConverters.createToCatalystConverter(dt)(duration.negated()) == negative)
      }
  }

  test("SPARK-34605: converting DayTimeIntervalType to java.time.Duration") {
    Seq(
      0L,
      1L,
      999999,
      -1000000,
      Long.MaxValue).foreach { input =>
      Seq(1L, -1L).foreach { sign =>
        val us = sign * input
        val duration = IntervalUtils.microsToDuration(us)
        assert(CatalystTypeConverters.createToScalaConverter(DayTimeIntervalType())(us)
          === duration)
      }
    }
  }

  test("SPARK-34615: converting java.time.Period to YearMonthIntervalType") {
    Seq(
      Period.ZERO,
      Period.ofMonths(1),
      Period.ofMonths(-1),
      Period.ofMonths(Int.MaxValue).normalized(),
      Period.ofMonths(Int.MinValue).normalized(),
      Period.ofYears(106751991),
      Period.ofYears(-106751991)).foreach { input =>
      val result = CatalystTypeConverters.convertToCatalyst(input)
      val expected = IntervalUtils.periodToMonths(input)
      assert(result === expected)
    }

    val errMsg = intercept[ArithmeticException] {
      IntervalUtils.periodToMonths(Period.of(Int.MaxValue, Int.MaxValue, Int.MaxValue))
    }.getMessage
    assert(errMsg == null || errMsg.contains("overflow"))
  }

  test("SPARK-35769: Truncate java.time.Period by fields of year-month interval type") {
    Seq(YearMonthIntervalType(YEAR) -> 12,
      YearMonthIntervalType(YEAR, MONTH) -> 13,
      YearMonthIntervalType(MONTH) -> 13)
      .foreach { case (ym, value) =>
        assert(CatalystTypeConverters.createToCatalystConverter(ym)(Period.of(1, 1, 0)) == value)
      }
  }

  test("SPARK-34615: converting YearMonthIntervalType to java.time.Period") {
    Seq(
      0,
      1,
      999999,
      1000000,
      Int.MaxValue).foreach { input =>
      Seq(1, -1).foreach { sign =>
        val months = sign * input
        val period = IntervalUtils.monthsToPeriod(months)
        assert(
          CatalystTypeConverters.createToScalaConverter(YearMonthIntervalType())(months) === period)
      }
    }
  }

  test("SPARK-35204: createToCatalystConverter for date") {
    Seq(true, false).foreach { enable =>
      withSQLConf(SQLConf.DATETIME_JAVA8API_ENABLED.key -> enable.toString) {
        Seq(-1234, 0, 1234).foreach { days =>
          val converter = CatalystTypeConverters.createToCatalystConverter(DateType)

          val ld = LocalDate.ofEpochDay(days)
          val result1 = converter(ld)

          val d = java.sql.Date.valueOf(ld)
          val result2 = converter(d)

          val expected = DateTimeUtils.localDateToDays(ld)
          assert(result1 === expected)
          assert(result2 === expected)
        }
      }
    }
  }

  test("SPARK-35204: createToCatalystConverter for timestamp") {
    Seq(true, false).foreach { enable =>
      withSQLConf(SQLConf.DATETIME_JAVA8API_ENABLED.key -> enable.toString) {
        Seq(-1234, 0, 1234).foreach { seconds =>
          val converter = CatalystTypeConverters.createToCatalystConverter(TimestampType)

          val i = Instant.ofEpochSecond(seconds)
          val result1 = converter(i)

          val t = new java.sql.Timestamp(seconds * DateTimeConstants.MILLIS_PER_SECOND)
          val result2 = converter(t)

          val expected = seconds * DateTimeConstants.MICROS_PER_SECOND
          assert(result1 === expected)
          assert(result2 === expected)
        }
      }
    }
  }

  test("converting java.time.LocalTime to TimeType") {
    Seq(
      "00:00:00",
      "01:02:03.999",
      "02:59:01",
      "12:30:02.0",
      "22:00:00.000001",
      "23:59:59.999999").foreach { time =>
      val input = LocalTime.parse(time)
      val result = CatalystTypeConverters.convertToCatalyst(input)
      val expected = DateTimeUtils.localTimeToNanos(input)
      assert(result === expected)
    }
  }

  test("converting TimeType to java.time.LocalTime") {
    Seq(
      0,
      1,
      59000000,
      3600000001L,
      43200999999L,
      86399000000L,
      86399999999L).foreach { us =>
      val nanos = us * 1000L
      val localTime = DateTimeUtils.nanosToLocalTime(nanos)
      assert(CatalystTypeConverters.createToScalaConverter(TimeType())(nanos) === localTime)
    }
  }

  // WKB bytes for POINT (17 7), reused across geospatial tests.
  private val pointWkb: Array[Byte] = "010100000000000000000031400000000000001C40"
    .grouped(2).map(Integer.parseInt(_, 16).toByte).toArray

  private val NDR: UTF8String = UTF8String.fromString("NDR")

  test("converting Geometry to GeometryType via convertToCatalyst") {
    val geom = Geometry.fromWKB(pointWkb, 0)
    val result = CatalystTypeConverters.convertToCatalyst(geom)
    assert(result.isInstanceOf[BinaryView])
    val resultVal = result.asInstanceOf[BinaryView]
    assert(java.util.Arrays.equals(STUtils.stGeomAsBinary(resultVal, NDR), pointWkb))
    assert(STUtils.stGeomSrid(resultVal) === 0)
  }

  test("converting Geometry with non-default SRID via convertToCatalyst") {
    val geom = Geometry.fromWKB(pointWkb, 4326)
    val result = CatalystTypeConverters.convertToCatalyst(geom)
    assert(result.isInstanceOf[BinaryView])
    val resultVal = result.asInstanceOf[BinaryView]
    assert(java.util.Arrays.equals(STUtils.stGeomAsBinary(resultVal, NDR), pointWkb))
    assert(STUtils.stGeomSrid(resultVal) === 4326)
  }

  test("converting Geography to GeographyType via convertToCatalyst") {
    val geog = Geography.fromWKB(pointWkb, 4326)
    val result = CatalystTypeConverters.convertToCatalyst(geog)
    assert(result.isInstanceOf[BinaryView])
    val resultVal = result.asInstanceOf[BinaryView]
    assert(java.util.Arrays.equals(STUtils.stGeogAsBinary(resultVal, NDR), pointWkb))
    assert(STUtils.stGeogSrid(resultVal) === 4326)
  }

  test("converting Geography with non-default SRID via convertToCatalyst") {
    // Geography supports a variety of geographic SRIDs beyond the default 4326.
    Seq(4267, 4269, 4612, 37001, 104030).foreach { srid =>
      val geog = Geography.fromWKB(pointWkb, srid)
      val result = CatalystTypeConverters.convertToCatalyst(geog)
      assert(result.isInstanceOf[BinaryView])
      val resultVal = result.asInstanceOf[BinaryView]
      assert(java.util.Arrays.equals(STUtils.stGeogAsBinary(resultVal, NDR), pointWkb))
      assert(STUtils.stGeogSrid(resultVal) === srid)
    }
  }

  test("converting FileRef to FILE via convertToCatalyst") {
    val ref = new FileRef("s3://bucket/a.pdf", 1L, 10L, "text/plain", "MD5:x")
    def checkFileRow(value: Any): Unit = {
      assert(value.isInstanceOf[InternalRow])
      val row = value.asInstanceOf[InternalRow]
      assert(row.numFields === FileType.FIELDS.length)
      assert(row.getUTF8String(FileType.URI_INDEX).toString === "s3://bucket/a.pdf")
      assert(row.getLong(FileType.OFFSET_INDEX) === 1L)
      assert(row.getLong(FileType.SIZE_INDEX) === 10L)
      assert(row.getUTF8String(FileType.CONTENT_TYPE_INDEX).toString === "text/plain")
      assert(row.getUTF8String(FileType.CHECKSUM_INDEX).toString === "MD5:x")
      assert(row.isNullAt(FileType.INLINE_INDEX))
    }
    checkFileRow(CatalystTypeConverters.convertToCatalyst(ref))
    // A FileRef nested in a Row, as in a state value that a Row encoder reads.
    val nested = CatalystTypeConverters.convertToCatalyst(Row(1, ref, Seq(ref)))
      .asInstanceOf[InternalRow]
    checkFileRow(nested.get(1, FileType()))
    checkFileRow(nested.getArray(2).get(0, FileType()))
  }

  test("convertToCatalyst null handling for geospatial types") {
    assert(CatalystTypeConverters.convertToCatalyst(null: Geometry) === null)
    assert(CatalystTypeConverters.convertToCatalyst(null: Geography) === null)
  }

  test("convertToCatalyst with Geometry with invalid SRID") {
    val geom = Geometry.fromWKB(pointWkb, 1)
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        CatalystTypeConverters.convertToCatalyst(geom)
      },
      condition = "ST_INVALID_SRID_VALUE",
      parameters = Map("srid" -> "1"))
  }

  test("convertToCatalyst with Geography with invalid SRID") {
    // Geography only accepts geographic SRIDs (e.g. 0 and 3857 are not geographic).
    Seq(0, 1, 3857).foreach { invalidSrid =>
      val geog = Geography.fromWKB(pointWkb, invalidSrid)
      checkError(
        exception = intercept[SparkIllegalArgumentException] {
          CatalystTypeConverters.convertToCatalyst(geog)
        },
        condition = "ST_INVALID_SRID_VALUE",
        parameters = Map("srid" -> invalidSrid.toString))
    }
  }

  test("createToCatalystConverter for GeometryType") {
    val gt = GeometryType(0)
    val converter = CatalystTypeConverters.createToCatalystConverter(gt)
    val geom = Geometry.fromWKB(pointWkb, 0)
    val result = converter(geom)
    assert(result.isInstanceOf[BinaryView])
    val resultVal = result.asInstanceOf[BinaryView]
    assert(java.util.Arrays.equals(STUtils.stGeomAsBinary(resultVal, NDR), pointWkb))
    assert(STUtils.stGeomSrid(resultVal) === 0)
  }

  test("createToCatalystConverter for GeographyType") {
    val gt = GeographyType(4326)
    val converter = CatalystTypeConverters.createToCatalystConverter(gt)
    val geog = Geography.fromWKB(pointWkb, 4326)
    val result = converter(geog)
    assert(result.isInstanceOf[BinaryView])
    val resultVal = result.asInstanceOf[BinaryView]
    assert(java.util.Arrays.equals(STUtils.stGeogAsBinary(resultVal, NDR), pointWkb))
    assert(STUtils.stGeogSrid(resultVal) === 4326)
  }

  test("createToScalaConverter for GeometryType") {
    val gt = GeometryType(0)
    val geom = Geometry.fromWKB(pointWkb, 0)
    val catalystVal = STUtils.serializeGeomFromWKB(geom, gt)
    val result = CatalystTypeConverters.createToScalaConverter(gt)(catalystVal)
    assert(result.isInstanceOf[Geometry])
    assert(result === geom)
  }

  test("createToScalaConverter for GeographyType") {
    val gt = GeographyType(4326)
    val geog = Geography.fromWKB(pointWkb, 4326)
    val catalystVal = STUtils.serializeGeogFromWKB(geog, gt)
    val result = CatalystTypeConverters.createToScalaConverter(gt)(catalystVal)
    assert(result.isInstanceOf[Geography])
    assert(result === geog)
  }

  test("SPARK-60470: createToScalaConverter for geospatial fields at non-zero ordinals") {
    // WKB bytes for POINT (3 4), distinct from `pointWkb`.
    val otherPointWkb: Array[Byte] = "010100000000000000000008400000000000001040"
      .grouped(2).map(Integer.parseInt(_, 16).toByte).toArray
    Seq(
      (GeometryType(0), Geometry.fromWKB(pointWkb, 0), Geometry.fromWKB(otherPointWkb, 0)),
      (GeographyType(4326), Geography.fromWKB(pointWkb, 4326),
        Geography.fromWKB(otherPointWkb, 4326))
    ).foreach { case (dt, first, second) =>
      val schema = new StructType().add("first", dt).add("second", dt)
      val toCatalyst = CatalystTypeConverters.createToCatalystConverter(schema)
      val toScala = CatalystTypeConverters.createToScalaConverter(schema)
      val row = Row(first, second)
      assert(toScala(toCatalyst(row)) === row)
    }
  }

  test("null handling for geospatial individual values") {
    assert(CatalystTypeConverters.createToScalaConverter(GeometryType(0))(null) === null)
    assert(CatalystTypeConverters.createToScalaConverter(GeographyType(4326))(null) === null)
  }

  test("converting a wrong value to GeometryType") {
    val gt = GeometryType(0)
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        CatalystTypeConverters.createToCatalystConverter(gt)("test")
      },
      condition = "INVALID_EXTERNAL_VALUE",
      parameters = Map(
        "other" -> "test",
        "otherClass" -> "java.lang.String",
        "dataType" -> "STRING"))
  }

  test("converting a wrong value to GeographyType") {
    val gt = GeographyType(4326)
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        CatalystTypeConverters.createToCatalystConverter(gt)("test")
      },
      condition = "INVALID_EXTERNAL_VALUE",
      parameters = Map(
        "other" -> "test",
        "otherClass" -> "java.lang.String",
        "dataType" -> "STRING"))
  }

  test("convertToCatalyst with Geometry nested in Seq") {
    val geom = Geometry.fromWKB(pointWkb, 0)
    val result = CatalystTypeConverters.convertToCatalyst(Seq(geom))
    assert(result.isInstanceOf[GenericArrayData])
    val array = result.asInstanceOf[GenericArrayData]
    assert(array.numElements() === 1)
    val element = array.get(0, GeometryType("ANY"))
    assert(element.isInstanceOf[BinaryView])
    assert(java.util.Arrays.equals(
      STUtils.stGeomAsBinary(element.asInstanceOf[BinaryView], NDR), pointWkb))
  }

  test("convertToCatalyst with Geometry nested in Array") {
    val geom = Geometry.fromWKB(pointWkb, 0)
    val result = CatalystTypeConverters.convertToCatalyst(Array(geom))
    assert(result.isInstanceOf[GenericArrayData])
    val array = result.asInstanceOf[GenericArrayData]
    assert(array.numElements() === 1)
    val element = array.get(0, GeometryType("ANY"))
    assert(element.isInstanceOf[BinaryView])
    assert(java.util.Arrays.equals(
      STUtils.stGeomAsBinary(element.asInstanceOf[BinaryView], NDR), pointWkb))
  }

  test("convertToCatalyst with Geometry nested in Map") {
    val geom = Geometry.fromWKB(pointWkb, 0)
    val result = CatalystTypeConverters.convertToCatalyst(Map("key" -> geom))
    assert(result.isInstanceOf[ArrayBasedMapData])
    val mapData = result.asInstanceOf[ArrayBasedMapData]
    val value = mapData.valueArray.get(0, GeometryType("ANY"))
    assert(value.isInstanceOf[BinaryView])
    assert(java.util.Arrays.equals(
      STUtils.stGeomAsBinary(value.asInstanceOf[BinaryView], NDR), pointWkb))
  }

  test("convertToCatalyst with Geometry nested in Row") {
    val geom = Geometry.fromWKB(pointWkb, 0)
    val result = CatalystTypeConverters.convertToCatalyst(Row(geom))
    assert(result.isInstanceOf[InternalRow])
    val element = result.asInstanceOf[InternalRow].get(0, GeometryType("ANY"))
    assert(element.isInstanceOf[BinaryView])
    assert(java.util.Arrays.equals(
      STUtils.stGeomAsBinary(element.asInstanceOf[BinaryView], NDR), pointWkb))
  }

  test("convertToCatalyst with Geography nested in Seq") {
    val geog = Geography.fromWKB(pointWkb, 4326)
    val result = CatalystTypeConverters.convertToCatalyst(Seq(geog))
    assert(result.isInstanceOf[GenericArrayData])
    val array = result.asInstanceOf[GenericArrayData]
    assert(array.numElements() === 1)
    val element = array.get(0, GeographyType("ANY"))
    assert(element.isInstanceOf[BinaryView])
    assert(java.util.Arrays.equals(
      STUtils.stGeogAsBinary(element.asInstanceOf[BinaryView], NDR), pointWkb))
  }

  test("convertToCatalyst with Geography nested in Array") {
    val geog = Geography.fromWKB(pointWkb, 4326)
    val result = CatalystTypeConverters.convertToCatalyst(Array(geog))
    assert(result.isInstanceOf[GenericArrayData])
    val array = result.asInstanceOf[GenericArrayData]
    assert(array.numElements() === 1)
    val element = array.get(0, GeographyType("ANY"))
    assert(element.isInstanceOf[BinaryView])
    assert(java.util.Arrays.equals(
      STUtils.stGeogAsBinary(element.asInstanceOf[BinaryView], NDR), pointWkb))
  }

  test("convertToCatalyst with Geography nested in Map") {
    val geog = Geography.fromWKB(pointWkb, 4326)
    val result = CatalystTypeConverters.convertToCatalyst(Map("key" -> geog))
    assert(result.isInstanceOf[ArrayBasedMapData])
    val mapData = result.asInstanceOf[ArrayBasedMapData]
    val value = mapData.valueArray.get(0, GeographyType("ANY"))
    assert(value.isInstanceOf[BinaryView])
    assert(java.util.Arrays.equals(
      STUtils.stGeogAsBinary(value.asInstanceOf[BinaryView], NDR), pointWkb))
  }

  test("convertToCatalyst with Geography nested in Row") {
    val geog = Geography.fromWKB(pointWkb, 4326)
    val result = CatalystTypeConverters.convertToCatalyst(Row(geog))
    assert(result.isInstanceOf[InternalRow])
    val element = result.asInstanceOf[InternalRow].get(0, GeographyType("ANY"))
    assert(element.isInstanceOf[BinaryView])
    assert(java.util.Arrays.equals(
      STUtils.stGeogAsBinary(element.asInstanceOf[BinaryView], NDR), pointWkb))
  }
}
