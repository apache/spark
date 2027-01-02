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

import java.sql.{Date, Timestamp}
import java.time.{Duration, Instant, LocalDate, LocalDateTime, LocalTime, Period}
import java.time.temporal.ChronoUnit
import java.util.{Calendar, Locale, TimeZone}

import org.apache.commons.lang3.SerializationUtils

import org.apache.spark.{SparkException, SparkFunSuite, SparkIllegalArgumentException, SparkRuntimeException}
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.expressions.Cast._
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenContext
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, Project}
import org.apache.spark.sql.catalyst.util.{ArrayBasedMapData, ArrayData, GenericArrayData, MapData}
import org.apache.spark.sql.catalyst.util.DateTimeConstants._
import org.apache.spark.sql.catalyst.util.DateTimeTestUtils._
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.catalyst.util.DateTimeUtils._
import org.apache.spark.sql.catalyst.util.IntervalUtils
import org.apache.spark.sql.catalyst.util.IntervalUtils.microsToDuration
import org.apache.spark.sql.catalyst.util.TimestampNanosTestUtils._
import org.apache.spark.sql.internal.{LegacyBehaviorPolicy, SQLConf}
import org.apache.spark.sql.types._
import org.apache.spark.sql.types.DataTypeTestUtils.{dayTimeIntervalTypes, yearMonthIntervalTypes}
import org.apache.spark.sql.types.DayTimeIntervalType.{DAY, HOUR, MINUTE, SECOND}
import org.apache.spark.sql.types.UpCastRule.numericPrecedence
import org.apache.spark.sql.types.YearMonthIntervalType.{MONTH, YEAR}
import org.apache.spark.unsafe.types.{CalendarInterval, TimestampNanosVal, UTF8String}
import org.apache.spark.util.ThreadUtils

/**
 * Common test suite for [[Cast]] with ansi mode on and off. It only includes test cases that work
 * for both ansi on and off.
 */
abstract class CastSuiteBase extends SparkFunSuite with ExpressionEvalHelper {

  protected def evalMode: EvalMode.Value

  protected def cast(v: Any, targetType: DataType, timeZoneId: Option[String] = None): Cast = {
    v match {
      case lit: Expression => Cast(lit, targetType, timeZoneId, evalMode)
      case _ => Cast(Literal(v), targetType, timeZoneId, evalMode)
    }
  }

  // expected cannot be null
  protected def checkCast(v: Any, expected: Any): Unit = {
    checkEvaluation(cast(v, Literal(expected).dataType), expected)
  }

  protected def checkNullCast(from: DataType, to: DataType): Unit = {
    checkEvaluation(cast(Literal.create(null, from), to, UTC_OPT), null)
  }

  protected def verifyCastFailure(c: Cast, expected: DataTypeMismatch): Unit = {
    val typeCheckResult = c.checkInputDataTypes()
    assert(typeCheckResult.isFailure)
    assert(typeCheckResult.isInstanceOf[DataTypeMismatch])
    val mismatch = typeCheckResult.asInstanceOf[DataTypeMismatch]
    assert(mismatch === expected)
  }

  test("null cast") {
    import DataTypeTestUtils._

    atomicTypes.zip(atomicTypes).foreach { case (from, to) =>
      checkNullCast(from, to)
    }

    atomicTypes.foreach(dt => checkNullCast(NullType, dt))
    val timestampNanosTypes = Seq(
      TimestampLTZNanosType(TimestampLTZNanosType.MIN_PRECISION),
      TimestampLTZNanosType(TimestampLTZNanosType.MAX_PRECISION),
      TimestampNTZNanosType(TimestampNTZNanosType.MIN_PRECISION),
      TimestampNTZNanosType(TimestampNTZNanosType.MAX_PRECISION))
    (atomicTypes ++ timeTypes ++ timestampNanosTypes).foreach(dt => checkNullCast(dt, StringType))
    Seq(TimestampNTZNanosType.MIN_PRECISION, TimestampNTZNanosType.MAX_PRECISION).foreach { p =>
      checkNullCast(TimestampNTZType, TimestampNTZNanosType(p))
      checkNullCast(TimestampNTZNanosType(p), TimestampNTZType)
      checkNullCast(DateType, TimestampNTZNanosType(p))
      checkNullCast(TimestampNTZNanosType(p), DateType)
    }
    Seq(TimestampLTZNanosType.MIN_PRECISION, TimestampLTZNanosType.MAX_PRECISION).foreach { p =>
      checkNullCast(TimestampType, TimestampLTZNanosType(p))
      checkNullCast(TimestampLTZNanosType(p), TimestampType)
      checkNullCast(DateType, TimestampLTZNanosType(p))
      checkNullCast(TimestampLTZNanosType(p), DateType)
    }
    // Same-family and cross-family cross-precision nanos casts.
    for {
      p1 <- TimestampNTZNanosType.MIN_PRECISION to TimestampNTZNanosType.MAX_PRECISION
      p2 <- TimestampNTZNanosType.MIN_PRECISION to TimestampNTZNanosType.MAX_PRECISION
    } {
      checkNullCast(TimestampNTZNanosType(p1), TimestampNTZNanosType(p2))
      checkNullCast(TimestampLTZNanosType(p1), TimestampLTZNanosType(p2))
      checkNullCast(TimestampLTZNanosType(p1), TimestampNTZNanosType(p2))
      checkNullCast(TimestampNTZNanosType(p1), TimestampLTZNanosType(p2))
    }
    // Cross-family casts that involve the precision-6 micro family member (TIMESTAMP_LTZ(6) =
    // TIMESTAMP and TIMESTAMP_NTZ(6) = TIMESTAMP_NTZ) and the other family's nanosecond member.
    foreachNanosPrecision { p =>
      checkNullCast(TimestampType, TimestampNTZNanosType(p))
      checkNullCast(TimestampNTZNanosType(p), TimestampType)
      checkNullCast(TimestampNTZType, TimestampLTZNanosType(p))
      checkNullCast(TimestampLTZNanosType(p), TimestampNTZType)
    }
    checkNullCast(StringType, BinaryType)
    checkNullCast(StringType, BooleanType)
    numericTypes.foreach(dt => checkNullCast(dt, BooleanType))

    checkNullCast(StringType, TimestampType)
    checkNullCast(DateType, TimestampType)

    checkNullCast(StringType, DateType)
    checkNullCast(TimestampType, DateType)

    checkNullCast(StringType, CalendarIntervalType)
    numericTypes.foreach(dt => checkNullCast(StringType, dt))
    numericTypes.foreach(dt => checkNullCast(BooleanType, dt))
    for (from <- numericTypes; to <- numericTypes) checkNullCast(from, to)
  }

  test("cast string to date") {
    var c = Calendar.getInstance()
    c.set(12345, 0, 1, 0, 0, 0)
    c.set(Calendar.MILLISECOND, 0)
    checkEvaluation(Cast(Literal("12345"), DateType), new Date(c.getTimeInMillis))
    c.set(12345, 11, 18, 0, 0, 0)
    c.set(Calendar.MILLISECOND, 0)
    checkEvaluation(Cast(Literal("12345-12-18"), DateType), new Date(c.getTimeInMillis))
    c.set(2015, 0, 1, 0, 0, 0)
    c.set(Calendar.MILLISECOND, 0)
    checkEvaluation(Cast(Literal("2015"), DateType), new Date(c.getTimeInMillis))
    c = Calendar.getInstance()
    c.set(2015, 2, 1, 0, 0, 0)
    c.set(Calendar.MILLISECOND, 0)
    checkEvaluation(Cast(Literal("2015-03"), DateType), new Date(c.getTimeInMillis))
    c = Calendar.getInstance()
    c.set(2015, 2, 18, 0, 0, 0)
    c.set(Calendar.MILLISECOND, 0)
    checkEvaluation(Cast(Literal("2015-03-18"), DateType), new Date(c.getTimeInMillis))
    checkEvaluation(Cast(Literal("2015-03-18 "), DateType), new Date(c.getTimeInMillis))
    checkEvaluation(Cast(Literal("2015-03-18 123142"), DateType), new Date(c.getTimeInMillis))
    checkEvaluation(Cast(Literal("2015-03-18T123123"), DateType), new Date(c.getTimeInMillis))
    checkEvaluation(Cast(Literal("2015-03-18T"), DateType), new Date(c.getTimeInMillis))
  }

  test("cast string to timestamp") {
    ThreadUtils.parmap(
      ALL_TIMEZONES,
      prefix = "CastSuiteBase-cast-string-to-timestamp",
      maxThreads = Runtime.getRuntime.availableProcessors
    ) { zid =>
      def checkCastStringToTimestamp(str: String, expected: Timestamp): Unit = {
        checkEvaluation(cast(Literal(str), TimestampType, Option(zid.getId)), expected)
      }

      val tz = TimeZone.getTimeZone(zid)
      var c = Calendar.getInstance(tz)
      c.set(2015, 0, 1, 0, 0, 0)
      c.set(Calendar.MILLISECOND, 0)
      checkCastStringToTimestamp("2015", new Timestamp(c.getTimeInMillis))
      c = Calendar.getInstance(tz)
      c.set(2015, 2, 1, 0, 0, 0)
      c.set(Calendar.MILLISECOND, 0)
      checkCastStringToTimestamp("2015-03", new Timestamp(c.getTimeInMillis))
      c = Calendar.getInstance(tz)
      c.set(2015, 2, 18, 0, 0, 0)
      c.set(Calendar.MILLISECOND, 0)
      checkCastStringToTimestamp("2015-03-18", new Timestamp(c.getTimeInMillis))
      checkCastStringToTimestamp("2015-03-18 ", new Timestamp(c.getTimeInMillis))

      c = Calendar.getInstance(tz)
      c.set(2015, 2, 18, 12, 3, 17)
      c.set(Calendar.MILLISECOND, 0)
      checkCastStringToTimestamp("2015-03-18 12:03:17", new Timestamp(c.getTimeInMillis))
      checkCastStringToTimestamp("2015-03-18T12:03:17", new Timestamp(c.getTimeInMillis))

      // If the string value includes timezone string, it represents the timestamp string
      // in the timezone regardless of the timeZoneId parameter.
      c = Calendar.getInstance(TimeZone.getTimeZone(UTC))
      c.set(2015, 2, 18, 12, 3, 17)
      c.set(Calendar.MILLISECOND, 0)
      checkCastStringToTimestamp("2015-03-18T12:03:17Z", new Timestamp(c.getTimeInMillis))
      checkCastStringToTimestamp("2015-03-18 12:03:17Z", new Timestamp(c.getTimeInMillis))

      c = Calendar.getInstance(TimeZone.getTimeZone("GMT-01:00"))
      c.set(2015, 2, 18, 12, 3, 17)
      c.set(Calendar.MILLISECOND, 0)
      checkCastStringToTimestamp("2015-03-18T12:03:17-1:0", new Timestamp(c.getTimeInMillis))
      checkCastStringToTimestamp("2015-03-18T12:03:17-01:00", new Timestamp(c.getTimeInMillis))

      c = Calendar.getInstance(TimeZone.getTimeZone("GMT+07:30"))
      c.set(2015, 2, 18, 12, 3, 17)
      c.set(Calendar.MILLISECOND, 0)
      checkCastStringToTimestamp("2015-03-18T12:03:17+07:30", new Timestamp(c.getTimeInMillis))

      c = Calendar.getInstance(TimeZone.getTimeZone("GMT+07:03"))
      c.set(2015, 2, 18, 12, 3, 17)
      c.set(Calendar.MILLISECOND, 0)
      checkCastStringToTimestamp("2015-03-18T12:03:17+7:3", new Timestamp(c.getTimeInMillis))

      // tests for the string including milliseconds.
      c = Calendar.getInstance(tz)
      c.set(2015, 2, 18, 12, 3, 17)
      c.set(Calendar.MILLISECOND, 123)
      checkCastStringToTimestamp("2015-03-18 12:03:17.123", new Timestamp(c.getTimeInMillis))
      checkCastStringToTimestamp("2015-03-18T12:03:17.123", new Timestamp(c.getTimeInMillis))

      // If the string value includes timezone string, it represents the timestamp string
      // in the timezone regardless of the timeZoneId parameter.
      c = Calendar.getInstance(TimeZone.getTimeZone(UTC))
      c.set(2015, 2, 18, 12, 3, 17)
      c.set(Calendar.MILLISECOND, 456)
      checkCastStringToTimestamp("2015-03-18T12:03:17.456Z", new Timestamp(c.getTimeInMillis))
      checkCastStringToTimestamp("2015-03-18 12:03:17.456Z", new Timestamp(c.getTimeInMillis))

      c = Calendar.getInstance(TimeZone.getTimeZone("GMT-01:00"))
      c.set(2015, 2, 18, 12, 3, 17)
      c.set(Calendar.MILLISECOND, 123)
      checkCastStringToTimestamp("2015-03-18T12:03:17.123-1:0", new Timestamp(c.getTimeInMillis))
      checkCastStringToTimestamp("2015-03-18T12:03:17.123-01:00", new Timestamp(c.getTimeInMillis))

      c = Calendar.getInstance(TimeZone.getTimeZone("GMT+07:30"))
      c.set(2015, 2, 18, 12, 3, 17)
      c.set(Calendar.MILLISECOND, 123)
      checkCastStringToTimestamp("2015-03-18T12:03:17.123+07:30", new Timestamp(c.getTimeInMillis))

      c = Calendar.getInstance(TimeZone.getTimeZone("GMT+07:03"))
      c.set(2015, 2, 18, 12, 3, 17)
      c.set(Calendar.MILLISECOND, 123)
      checkCastStringToTimestamp("2015-03-18T12:03:17.123+7:3", new Timestamp(c.getTimeInMillis))
    }
  }

  test("cast from boolean") {
    checkEvaluation(cast(true, IntegerType), 1)
    checkEvaluation(cast(false, IntegerType), 0)
    checkEvaluation(cast(true, StringType), "true")
    checkEvaluation(cast(false, StringType), "false")
    checkEvaluation(cast(cast(1, BooleanType), IntegerType), 1)
    checkEvaluation(cast(cast(0, BooleanType), IntegerType), 0)
  }

  test("cast from int") {
    checkCast(0, false)
    checkCast(1, true)
    checkCast(-5, true)
    checkCast(1, 1.toByte)
    checkCast(1, 1.toShort)
    checkCast(1, 1)
    checkCast(1, 1.toLong)
    checkCast(1, 1.0f)
    checkCast(1, 1.0)
    checkCast(123, "123")

    checkEvaluation(cast(123, DecimalType.USER_DEFAULT), Decimal(123))
    checkEvaluation(cast(123, DecimalType(3, 0)), Decimal(123))
    checkEvaluation(cast(1, LongType), 1.toLong)
  }

  test("cast from long") {
    checkCast(0L, false)
    checkCast(1L, true)
    checkCast(-5L, true)
    checkCast(1L, 1.toByte)
    checkCast(1L, 1.toShort)
    checkCast(1L, 1)
    checkCast(1L, 1.toLong)
    checkCast(1L, 1.0f)
    checkCast(1L, 1.0)
    checkCast(123L, "123")

    checkEvaluation(cast(123L, DecimalType.USER_DEFAULT), Decimal(123))
    checkEvaluation(cast(123L, DecimalType(3, 0)), Decimal(123))
  }

  test("SPARK-59557: cast integral and boolean to string") {
    checkCast(0.toByte, "0")
    checkCast(Byte.MinValue, "-128")
    checkCast(Byte.MaxValue, "127")
    checkCast(0.toShort, "0")
    checkCast(Short.MinValue, "-32768")
    checkCast(Short.MaxValue, "32767")
    checkCast(0, "0")
    checkCast(-123, "-123")
    checkCast(Int.MinValue, "-2147483648")
    checkCast(Int.MaxValue, "2147483647")
    checkCast(0L, "0")
    checkCast(-123L, "-123")
    checkCast(Long.MinValue, "-9223372036854775808")
    checkCast(Long.MaxValue, "9223372036854775807")

    // Nested types format their elements the same way.
    checkEvaluation(
      cast(Literal.create(Seq[Byte](0, -1, 127), ArrayType(ByteType)), StringType),
      "[0, -1, 127]")
    checkEvaluation(
      cast(Literal.create(Map(true -> 0, false -> -123)), StringType),
      "{true -> 0, false -> -123}")
    checkEvaluation(
      cast(Literal.create((1.toShort, Long.MinValue, false)), StringType),
      "{1, -9223372036854775808, false}")
  }

  test("cast from float") {
    checkCast(0.0f, false)
    checkCast(0.5f, true)
    checkCast(-5.0f, true)
    checkCast(1.5f, 1.toByte)
    checkCast(1.5f, 1.toShort)
    checkCast(1.5f, 1)
    checkCast(1.5f, 1.toLong)
    checkCast(1.5f, 1.5)
    checkCast(1.5f, "1.5")
  }

  test("cast from double") {
    checkCast(0.0, false)
    checkCast(0.5, true)
    checkCast(-5.0, true)
    checkCast(1.5, 1.toByte)
    checkCast(1.5, 1.toShort)
    checkCast(1.5, 1)
    checkCast(1.5, 1.toLong)
    checkCast(1.5, 1.5f)
    checkCast(1.5, "1.5")
  }

  test("cast from string") {
    assert(!cast("abcdef", StringType).nullable)
    assert(!cast("abcdef", BinaryType).nullable)
    assert(cast("abcdef", BooleanType).nullable)
    assert(cast("abcdef", TimestampType).nullable)
    assert(cast("abcdef", LongType).nullable)
    assert(cast("abcdef", IntegerType).nullable)
    assert(cast("abcdef", ShortType).nullable)
    assert(cast("abcdef", ByteType).nullable)
    assert(cast("abcdef", DecimalType.USER_DEFAULT).nullable)
    assert(cast("abcdef", DecimalType(4, 2)).nullable)
    assert(cast("abcdef", DoubleType).nullable)
    assert(cast("abcdef", FloatType).nullable)
  }

  test("SPARK-60118: cast string of zero with a large exponent to decimal") {
    Seq("0e38", "0e39", "-0E+100", "0e2147483647").foreach { s =>
      checkEvaluation(cast(s, DecimalType(10, 2)), Decimal("0.00"))
    }
  }

  test("cast from timestamp") {
    val millis = 15 * 1000 + 3
    val seconds = millis * 1000 + 3
    val ts = new Timestamp(millis)
    val tss = new Timestamp(seconds)
    checkEvaluation(cast(ts, ShortType), 15.toShort)
    checkEvaluation(cast(ts, IntegerType), 15)
    checkEvaluation(cast(ts, LongType), 15.toLong)
    checkEvaluation(cast(ts, FloatType), 15.003f)
    checkEvaluation(cast(ts, DoubleType), 15.003)

    checkEvaluation(cast(cast(tss, ShortType), TimestampType),
      fromJavaTimestamp(ts) * MILLIS_PER_SECOND)
    checkEvaluation(cast(cast(tss, IntegerType), TimestampType),
      fromJavaTimestamp(ts) * MILLIS_PER_SECOND)
    checkEvaluation(cast(cast(tss, LongType), TimestampType),
      fromJavaTimestamp(ts) * MILLIS_PER_SECOND)
    checkEvaluation(
      cast(cast(millis.toFloat / MILLIS_PER_SECOND, TimestampType), FloatType),
      millis.toFloat / MILLIS_PER_SECOND)
    checkEvaluation(
      cast(cast(millis.toDouble / MILLIS_PER_SECOND, TimestampType), DoubleType),
      millis.toDouble / MILLIS_PER_SECOND)
    checkEvaluation(
      cast(cast(Decimal(1), TimestampType), DecimalType.SYSTEM_DEFAULT),
      Decimal(1))

    // A test for higher precision than millis
    checkEvaluation(cast(cast(0.000001, TimestampType), DoubleType), 0.000001)
  }

  test("data type casting") {
    val sd = "1970-01-01"
    val d = Date.valueOf(sd)
    val zts = sd + " 00:00:00"
    val sts = sd + " 00:00:02"
    val nts = sts + ".1"
    val ts = withDefaultTimeZone(UTC)(Timestamp.valueOf(nts))

    for (tz <- ALL_TIMEZONES) {
      val timeZoneId = Option(tz.getId)
      var c = Calendar.getInstance(TimeZoneUTC)
      c.set(2015, 2, 8, 2, 30, 0)
      checkEvaluation(
        cast(cast(new Timestamp(c.getTimeInMillis), StringType, timeZoneId),
          TimestampType, timeZoneId),
        millisToMicros(c.getTimeInMillis))
      c = Calendar.getInstance(TimeZoneUTC)
      c.set(2015, 10, 1, 2, 30, 0)
      checkEvaluation(
        cast(cast(new Timestamp(c.getTimeInMillis), StringType, timeZoneId),
          TimestampType, timeZoneId),
        millisToMicros(c.getTimeInMillis))
    }

    checkEvaluation(cast("abdef", StringType), "abdef")
    checkEvaluation(cast("12.65", DecimalType.SYSTEM_DEFAULT), Decimal(12.65))

    checkEvaluation(cast(cast(sd, DateType), StringType), sd)
    checkEvaluation(cast(cast(d, StringType), DateType), 0)
    checkEvaluation(cast(cast(nts, TimestampType, UTC_OPT), StringType, UTC_OPT), nts)
    checkEvaluation(
      cast(cast(ts, StringType, UTC_OPT), TimestampType, UTC_OPT),
      fromJavaTimestamp(ts))

    // all convert to string type to check
    checkEvaluation(
      cast(cast(cast(nts, TimestampType, UTC_OPT), DateType, UTC_OPT), StringType),
      sd)
    checkEvaluation(
      cast(cast(cast(ts, DateType, UTC_OPT), TimestampType, UTC_OPT), StringType, UTC_OPT),
      zts)

    checkEvaluation(cast(cast("abdef", BinaryType), StringType), "abdef")

    checkEvaluation(cast(cast(cast(cast(
      cast(cast("5", ByteType), ShortType), IntegerType), FloatType), DoubleType), LongType),
      5.toLong)

    checkEvaluation(cast("23", DoubleType), 23d)
    checkEvaluation(cast("23", IntegerType), 23)
    checkEvaluation(cast("23", FloatType), 23f)
    checkEvaluation(cast("23", DecimalType.USER_DEFAULT), Decimal(23))
    checkEvaluation(cast("23", ByteType), 23.toByte)
    checkEvaluation(cast("23", ShortType), 23.toShort)
    checkEvaluation(cast(123, IntegerType), 123)

    checkEvaluation(cast(Literal.create(null, IntegerType), ShortType), null)
  }

  test("cast and add") {
    checkEvaluation(Add(Literal(23d), cast(true, DoubleType)), 24d)
    checkEvaluation(Add(Literal(23), cast(true, IntegerType)), 24)
    checkEvaluation(Add(Literal(23f), cast(true, FloatType)), 24f)
    checkEvaluation(Add(Literal(Decimal(23)), cast(true, DecimalType.USER_DEFAULT)), Decimal(24))
    checkEvaluation(Add(Literal(23.toByte), cast(true, ByteType)), 24.toByte)
    checkEvaluation(Add(Literal(23.toShort), cast(true, ShortType)), 24.toShort)
  }

  test("from decimal") {
    checkCast(Decimal(0.0), false)
    checkCast(Decimal(0.5), true)
    checkCast(Decimal(-5.0), true)
    checkCast(Decimal(1.5), 1.toByte)
    checkCast(Decimal(1.5), 1.toShort)
    checkCast(Decimal(1.5), 1)
    checkCast(Decimal(1.5), 1.toLong)
    checkCast(Decimal(1.5), 1.5f)
    checkCast(Decimal(1.5), 1.5)
    checkCast(Decimal(1.5), "1.5")
  }

  test("SPARK-62122: cast a compact decimal with scale above 18 to integral types") {
    Seq(5L, 0L, -5L).foreach { unscaled =>
      val wide = cast(Decimal(unscaled, 5, 2), DecimalType(38, 19))
      checkEvaluation(cast(wide, LongType), 0L)
      checkEvaluation(cast(wide, IntegerType), 0)
      checkEvaluation(cast(wide, ShortType), 0.toShort)
      checkEvaluation(cast(wide, ByteType), 0.toByte)
    }
  }

  test("SPARK-62122: cast a compact decimal with negative scale to long") {
    withSQLConf(SQLConf.LEGACY_ALLOW_NEGATIVE_SCALE_OF_DECIMAL_ENABLED.key -> "true") {
      checkEvaluation(cast(Decimal(123L, 5, -2), LongType), 12300L)
    }
  }

  test("cast from array") {
    val array = Literal.create(Seq("123", "true", "f", null),
      ArrayType(StringType, containsNull = true))
    val array_notNull = Literal.create(Seq("123", "true", "f"),
      ArrayType(StringType, containsNull = false))

    checkNullCast(ArrayType(StringType), ArrayType(IntegerType))

    {
      val array = Literal.create(Seq.empty, ArrayType(NullType, containsNull = false))
      val ret = cast(array, ArrayType(IntegerType, containsNull = false))
      assert(ret.resolved)
      checkEvaluation(ret, Seq.empty)
    }

    {
      val ret = cast(array, ArrayType(BooleanType, containsNull = false))
      assert(ret.resolved === false)
    }

    {
      val ret = cast(array, IntegerType)
      assert(ret.resolved === false)
    }
  }

  test("cast from map") {
    val map = Literal.create(
      Map("a" -> "123", "b" -> "true", "c" -> "f", "d" -> null),
      MapType(StringType, StringType, valueContainsNull = true))
    val map_notNull = Literal.create(
      Map("a" -> "123", "b" -> "true", "c" -> "f"),
      MapType(StringType, StringType, valueContainsNull = false))

    checkNullCast(MapType(StringType, IntegerType), MapType(StringType, StringType))

    {
      val ret = cast(map, MapType(StringType, BooleanType, valueContainsNull = false))
      assert(ret.resolved === false)
    }

    {
      val ret = cast(map, IntegerType)
      assert(ret.resolved === false)
    }
  }

  test("cast from map whose key cast merges distinct keys") {
    // TIMESTAMP to DATE turns two times of a day into that day, DOUBLE to FLOAT rounds
    // 1.00000001 and 1.00000002 to 1.0, and BIGINT to DOUBLE rounds 2^53 + 1 to 2^53.
    val day = LocalDate.of(2024, 1, 1)
    def timestamps: Literal = Literal.create(
      Map(Instant.parse("2024-01-01T08:00:00Z") -> 1.5D,
        Instant.parse("2024-01-01T20:00:00Z") -> 2.5D),
      MapType(TimestampType, DoubleType))
    val dateMap = MapType(DateType, DoubleType)
    val lossyCasts = Seq(
      (timestamps, dateMap, localDateToDays(day).toString, Map(day -> 2.5D)),
      (Literal.create(Map(1.00000001D -> 1, 1.00000002D -> 2), MapType(DoubleType, IntegerType)),
        MapType(FloatType, IntegerType), "1.0", Map(1.0F -> 2)),
      (Literal.create(Map((1L << 53) -> 1, ((1L << 53) + 1) -> 2), MapType(LongType, IntegerType)),
        MapType(DoubleType, IntegerType), (1L << 53).toDouble.toString,
        Map((1L << 53).toDouble -> 2)),
      // Keys the builder orders rather than hashes: a case-insensitive collation and structs.
      // LAST_WIN keeps the first key with the last value.
      (Literal.create(Map("a" -> 1, "A" -> 2), MapType(StringType, IntegerType)),
        MapType(StringType("UTF8_LCASE"), IntegerType), "A", Map("a" -> 2)),
      (Literal.create(
        Map(Row(Instant.parse("2024-01-01T08:00:00Z")) -> 1.5D,
          Row(Instant.parse("2024-01-01T20:00:00Z")) -> 2.5D),
        MapType(new StructType().add("t", TimestampType), DoubleType)),
        MapType(new StructType().add("t", DateType), DoubleType),
        s"[${localDateToDays(day)}]", Map(Row(day) -> 2.5D)),
      // CHAR(2) pads 'a' to 'a '.
      (Literal.create(Map("a" -> 1, "a " -> 2), MapType(StringType, IntegerType)),
        MapType(CharType(2), IntegerType), "a ", Map("a " -> 2))
    ) ++ (if (evalMode != EvalMode.TRY) {
      // TRY_CAST returns NULL for the failing array element or struct field only, see
      // TryCastSuite.
      Seq(
        (Literal(new GenericArrayData(Array(timestamps.value)), ArrayType(timestamps.dataType)),
          ArrayType(dateMap), localDateToDays(day).toString, Seq(Map(day -> 2.5D))),
        (Literal(InternalRow(timestamps.value), new StructType().add("m", timestamps.dataType)),
          new StructType().add("m", dateMap), localDateToDays(day).toString,
          Row(Map(day -> 2.5D))))
    } else {
      Nil
    }) ++ (if (evalMode == EvalMode.ANSI) {
      // Without ANSI, a map cast resolves only when `Cast.forceNullable` does not flag its key
      // cast, and it flags STRING to INT, as 'a' becomes NULL, and every fractional to integral
      // cast, such as DOUBLE to INT.
      Seq(
        (Literal.create(Map(1.2D -> 1, 1.7D -> 2), MapType(DoubleType, IntegerType)),
          MapType(IntegerType, IntegerType), "1", Map(1 -> 2)),
        (Literal.create(Map("01" -> 1, "1" -> 2), MapType(StringType, IntegerType)),
          MapType(IntegerType, IntegerType), "1", Map(1 -> 2)))
    } else {
      Nil
    })
    lossyCasts.foreach { case (input, to, duplicateKey, lastWin) =>
      withClue(s"${input.dataType.sql} to ${to.sql}: ") {
        withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
          checkErrorInExpression[SparkRuntimeException](
            cast(input, to, UTC_OPT),
            condition = "DUPLICATED_MAP_KEY",
            parameters = Map(
              "key" -> duplicateKey,
              "mapKeyDedupPolicy" -> "\"spark.sql.mapKeyDedupPolicy\""))
        }
        withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "LAST_WIN") {
          checkEvaluation(cast(input, to, UTC_OPT), lastWin)
        }
        withSQLConf(SQLConf.LEGACY_CAST_MAP_ALLOW_DUPLICATE_KEYS.key -> "true") {
          val legacyMap = cast(input, to, UTC_OPT).eval() match {
            case m: MapData => m
            case a: ArrayData => a.getMap(0)
            case r: InternalRow => r.getMap(0)
          }
          assert(legacyMap.numElements() == 2)
        }
      }
    }

    // A decimal with a negative scale, which the legacy config allows, can exceed the DOUBLE
    // range, so 1E400 and 2E400 both become Infinity.
    withSQLConf(
        SQLConf.LEGACY_ALLOW_NEGATIVE_SCALE_OF_DECIMAL_ENABLED.key -> "true",
        SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
      val decimalKeys = Literal(
        ArrayBasedMapData(
          Array(Decimal(BigDecimal("1E400"), 1, -400), Decimal(BigDecimal("2E400"), 1, -400)),
          Array(1, 2)),
        MapType(DecimalType(1, -400), IntegerType, valueContainsNull = false))
      checkErrorInExpression[SparkRuntimeException](
        cast(decimalKeys, MapType(DoubleType, IntegerType), UTC_OPT),
        condition = "DUPLICATED_MAP_KEY",
        parameters = Map(
          "key" -> "Infinity",
          "mapKeyDedupPolicy" -> "\"spark.sql.mapKeyDedupPolicy\""))
    }

    // A lossy key cast whose keys stay distinct keeps every entry.
    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
      checkEvaluation(
        cast(Literal.create(Map(1.5D -> 1, 2.5D -> 2)), MapType(FloatType, IntegerType)),
        Map(1.5F -> 1, 2.5F -> 2))
    }
  }

  test("cast from map whose keys are not orderable") {
    // ArrayBasedMapBuilder can not compare a struct with an interval, so the cast keeps the keys
    // as they are, as before.
    val fromKey = new StructType().add("x", DoubleType).add("i", CalendarIntervalType)
    val toKey = new StructType().add("x", FloatType).add("i", CalendarIntervalType)
    assert(mapKeyCastMayMergeKeys(fromKey, toKey) && !mapKeyCastNeedsDeduplication(fromKey, toKey))
    val interval = new CalendarInterval(0, 1, 0)
    val input = Literal.create(Map(Row(1.5D, interval) -> 1), MapType(fromKey, IntegerType))
    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
      checkEvaluation(cast(input, MapType(toKey, IntegerType)), Map(Row(1.5F, interval) -> 1))
      checkEvaluation(
        cast(Literal(new GenericArrayData(Array(input.value)), ArrayType(input.dataType)),
          ArrayType(MapType(toKey, IntegerType))),
        Seq(Map(Row(1.5F, interval) -> 1)))
    }
  }

  test("map key casts that can merge distinct keys") {
    val oneToOne = Seq(
      IntegerType -> LongType,
      ByteType -> ShortType,
      ShortType -> FloatType,
      IntegerType -> DoubleType,
      FloatType -> DoubleType,
      LongType -> DecimalType(20, 0),
      DecimalType(10, 2) -> DecimalType(12, 3),
      IntegerType -> StringType,
      BooleanType -> StringType,
      StringType("UTF8_LCASE") -> StringType,
      ArrayType(IntegerType) -> ArrayType(LongType),
      new StructType().add("a", IntegerType) -> new StructType().add("b", LongType),
      // Only an empty map has NULL keys.
      NullType -> IntegerType,
      BooleanType -> IntegerType,
      BooleanType -> DoubleType,
      DecimalType(10, 2) -> DoubleType,
      DecimalType(15, 0) -> DoubleType,
      BinaryType -> StringType,
      DayTimeIntervalType(HOUR, SECOND) -> DayTimeIntervalType(DAY, SECOND),
      DayTimeIntervalType(DAY, SECOND) -> DayTimeIntervalType(SECOND),
      YearMonthIntervalType(YEAR) -> YearMonthIntervalType(YEAR, MONTH),
      YearMonthIntervalType(YEAR, MONTH) -> YearMonthIntervalType(MONTH))
    oneToOne.foreach { case (from, to) =>
      assert(!mapKeyCastMayMergeKeys(from, to), s"${from.sql} to ${to.sql}")
    }
    // A negative scale can exceed the DOUBLE range, where distinct decimals become Infinity.
    withSQLConf(SQLConf.LEGACY_ALLOW_NEGATIVE_SCALE_OF_DECIMAL_ENABLED.key -> "true") {
      assert(mapKeyCastMayMergeKeys(DecimalType(1, -400), DoubleType))
    }
    // The predicate is conservative: e.g. INT to UTF8_LCASE strings can not merge keys, but the
    // collation alone makes it return true.
    val mayMerge = Seq(
      DoubleType -> IntegerType,
      LongType -> IntegerType,
      LongType -> DoubleType,
      IntegerType -> FloatType,
      DecimalType(10, 2) -> DecimalType(10, 1),
      StringType -> IntegerType,
      StringType -> StringType("UTF8_LCASE"),
      StringType -> CharType(2),
      DecimalType(16, 0) -> DoubleType,
      IntegerType -> StringType("UTF8_LCASE"),
      TimestampType -> DateType,
      DateType -> TimestampType,
      // DATE to TIMESTAMP_NTZ overflows for dates far from 1970, which TRY_CAST turns into NULL
      // in a struct field or array element of a key.
      DateType -> TimestampNTZType,
      TimestampType -> TimestampNTZType,
      DayTimeIntervalType(DAY, SECOND) -> DayTimeIntervalType(DAY),
      YearMonthIntervalType(YEAR, MONTH) -> YearMonthIntervalType(YEAR),
      ArrayType(DoubleType) -> ArrayType(IntegerType),
      new StructType().add("a", IntegerType).add("b", DoubleType) ->
        new StructType().add("a", LongType).add("b", IntegerType))
    mayMerge.foreach { case (from, to) =>
      assert(mapKeyCastMayMergeKeys(from, to), s"${from.sql} to ${to.sql}")
    }
  }

  test("SPARK-62169: a cast from STRUCT to STRUCT matches the fields by position") {
    val from = StructType.fromDDL("a INT, b STRING")
    val to = StructType.fromDDL("b STRING, a INT")
    Seq("true", "false").foreach { caseSensitive =>
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive) {
        checkEvaluation(cast(Literal.create(Row(1, "2"), from), to), Row("1", 2))
        checkEvaluation(
          cast(Literal.create(Seq(Row(1, "2"), null), ArrayType(from)), ArrayType(to)),
          Seq(Row("1", 2), null))
      }
    }
  }

  test("cast from struct") {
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
      val ret = cast(struct, StructType(Seq(
        StructField("a", BooleanType, nullable = true),
        StructField("b", BooleanType, nullable = true),
        StructField("c", BooleanType, nullable = false),
        StructField("d", BooleanType, nullable = true))))
      assert(ret.resolved === false)
    }

    {
      val ret = cast(struct, StructType(Seq(
        StructField("a", StringType, nullable = true),
        StructField("b", StringType, nullable = true),
        StructField("c", StringType, nullable = true))))
      assert(ret.resolved === false)
    }
    {
      val ret = cast(struct, IntegerType)
      assert(ret.resolved === false)
    }
  }

  test("cast struct with a timestamp field") {
    val originalSchema = new StructType().add("tsField", TimestampType, nullable = false)
    // nine out of ten times I'm casting a struct, it's to normalize its fields nullability
    val targetSchema = new StructType().add("tsField", TimestampType, nullable = true)

    val inp = Literal.create(InternalRow(0L), originalSchema)
    val expected = InternalRow(0L)
    checkEvaluation(cast(inp, targetSchema), expected)
  }

  test("cast between string and interval") {
    import org.apache.spark.unsafe.types.CalendarInterval

    checkEvaluation(Cast(Literal(""), CalendarIntervalType), null)
    checkEvaluation(Cast(Literal("interval -3 month 1 day 7 hours"), CalendarIntervalType),
      new CalendarInterval(-3, 1, 7 * MICROS_PER_HOUR))
    checkEvaluation(Cast(Literal.create(
      new CalendarInterval(15, 9, -3 * MICROS_PER_HOUR), CalendarIntervalType),
      StringType),
      "1 years 3 months 9 days -3 hours")
    checkEvaluation(Cast(Literal("INTERVAL 1 Second 1 microsecond"), CalendarIntervalType),
      new CalendarInterval(0, 0, 1000001))
    checkEvaluation(Cast(Literal("1 MONTH 1 Microsecond"), CalendarIntervalType),
      new CalendarInterval(1, 0, 1))
  }

  test("cast string to boolean") {
    checkCast("t", true)
    checkCast("true", true)
    checkCast("tRUe", true)
    checkCast("y", true)
    checkCast("yes", true)
    checkCast("1", true)
    checkCast("f", false)
    checkCast("false", false)
    checkCast("FAlsE", false)
    checkCast("n", false)
    checkCast("no", false)
    checkCast("0", false)
  }

  protected def createCastMismatch(
      srcType: DataType,
      targetType: DataType,
      errorSubClass: String,
      extraParams: Map[String, String] = Map.empty): DataTypeMismatch = {
    val baseParams = Map(
      "srcType" -> toSQLType(srcType),
      "targetType" -> toSQLType(targetType)
    )
    DataTypeMismatch(errorSubClass, baseParams ++ extraParams)
  }

  protected def checkInvalidCastFromNumericTypeToDateType(): Unit = {
    val errorSubClass = if (evalMode == EvalMode.LEGACY) {
      "CAST_WITHOUT_SUGGESTION"
    } else {
      "CAST_WITH_FUNC_SUGGESTION"
    }
    val funcParams = if (evalMode == EvalMode.LEGACY) {
      Map.empty[String, String]
    } else {
      Map("functionNames" -> "`DATE_FROM_UNIX_DATE`")
    }
    Seq(1.toByte, 1.toShort, 1, 1L, 1.0.toFloat, 1.0).foreach { testValue =>
      val expectedError =
        createCastMismatch(Literal(testValue).dataType, DateType, errorSubClass, funcParams)
      assert(cast(testValue, DateType).checkInputDataTypes() == expectedError)
    }
  }
  protected def checkInvalidCastFromNumericTypeToTimestampNTZType(): Unit = {
    // All numeric types: `CAST_WITHOUT_SUGGESTION`
    Seq(1.toByte, 1.toShort, 1, 1L, 1.0.toFloat, 1.0).foreach { testValue =>
      val expectedError =
        createCastMismatch(Literal(testValue).dataType, TimestampNTZType, "CAST_WITHOUT_SUGGESTION")
      assert(cast(testValue, TimestampNTZType).checkInputDataTypes() == expectedError)
    }
  }

  test("SPARK-16729 type checking for casting to date type") {
    assert(cast("1234", DateType).checkInputDataTypes().isSuccess)
    assert(cast(new Timestamp(1), DateType).checkInputDataTypes().isSuccess)
    assert(cast(false, DateType).checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "CAST_WITHOUT_SUGGESTION",
        messageParameters = Map(
          "srcType" -> "\"BOOLEAN\"",
          "targetType" -> "\"DATE\""
        )
      )
    )
    checkInvalidCastFromNumericTypeToDateType()
  }

  test("SPARK-20302 cast with same structure") {
    val from = new StructType()
      .add("a", IntegerType)
      .add("b", new StructType().add("b1", LongType))

    val to = new StructType()
      .add("a1", IntegerType)
      .add("b1", new StructType().add("b11", LongType))

    val input = Row(10, Row(12L))

    checkEvaluation(cast(Literal.create(input, from), to), input)
  }

  test("SPARK-22500: cast for struct should not generate codes beyond 64KB") {
    val N = 25

    val fromInner = new StructType(
      (1 to N).map(i => StructField(s"s$i", DoubleType)).toArray)
    val toInner = new StructType(
      (1 to N).map(i => StructField(s"i$i", IntegerType)).toArray)
    val inputInner = Row.fromSeq((1 to N).map(i => i + 0.5))
    val outputInner = Row.fromSeq((1 to N))
    val fromOuter = new StructType(
      (1 to N).map(i => StructField(s"s$i", fromInner)).toArray)
    val toOuter = new StructType(
      (1 to N).map(i => StructField(s"s$i", toInner)).toArray)
    val inputOuter = Row.fromSeq((1 to N).map(_ => inputInner))
    val outputOuter = Row.fromSeq((1 to N).map(_ => outputInner))
    checkEvaluation(cast(Literal.create(inputOuter, fromOuter), toOuter), outputOuter)
  }

  test("SPARK-22570: Cast should not create a lot of global variables") {
    val ctx = new CodegenContext
    cast("1", IntegerType).genCode(ctx)
    cast("2", LongType).genCode(ctx)
    assert(ctx.inlinedMutableStates.length == 0)
  }

  test("up-cast") {
    def isCastSafe(from: NumericType, to: NumericType): Boolean = (from, to) match {
      case (_, dt: DecimalType) => dt.isWiderThan(from)
      case (dt: DecimalType, _) => dt.isTighterThan(to)
      case _ => numericPrecedence.indexOf(from) <= numericPrecedence.indexOf(to)
    }

    def makeComplexTypes(dt: NumericType, nullable: Boolean): Seq[DataType] = {
      Seq(
        new StructType().add("a", dt, nullable).add("b", dt, nullable),
        ArrayType(dt, nullable),
        MapType(dt, dt, nullable),
        ArrayType(new StructType().add("a", dt, nullable), nullable),
        new StructType().add("a", ArrayType(dt, nullable), nullable)
      )
    }

    import DataTypeTestUtils._
    numericTypes.foreach { from =>
      val (safeTargetTypes, unsafeTargetTypes) = numericTypes.partition(to => isCastSafe(from, to))

      safeTargetTypes.foreach { to =>
        assert(Cast.canUpCast(from, to), s"It should be possible to up-cast $from to $to")

        // If the nullability is compatible, we can up-cast complex types too.
        Seq(true -> true, false -> false, false -> true).foreach { case (fn, tn) =>
          makeComplexTypes(from, fn).zip(makeComplexTypes(to, tn)).foreach {
            case (complexFromType, complexToType) =>
              assert(Cast.canUpCast(complexFromType, complexToType))
          }
        }

        makeComplexTypes(from, true).zip(makeComplexTypes(to, false)).foreach {
          case (complexFromType, complexToType) =>
            assert(!Cast.canUpCast(complexFromType, complexToType))
        }
      }

      unsafeTargetTypes.foreach { to =>
        assert(!Cast.canUpCast(from, to), s"It shouldn't be possible to up-cast $from to $to")
        makeComplexTypes(from, true).zip(makeComplexTypes(to, true)).foreach {
          case (complexFromType, complexToType) =>
            assert(!Cast.canUpCast(complexFromType, complexToType))
        }
      }
    }
    numericTypes.foreach { dt =>
      makeComplexTypes(dt, true).foreach { complexType =>
        assert(!Cast.canUpCast(complexType, StringType))
      }
    }

    atomicTypes.foreach { atomicType =>
      assert(Cast.canUpCast(NullType, atomicType))
    }

    dayTimeIntervalTypes.foreach { from =>
      dayTimeIntervalTypes.foreach { to =>
        assert(Cast.canUpCast(from, to))
      }
    }

    yearMonthIntervalTypes.foreach { from =>
      yearMonthIntervalTypes.foreach { to =>
        assert(Cast.canUpCast(from, to))
      }
    }

    {
      assert(Cast.canUpCast(DateType, TimestampType))
      assert(Cast.canUpCast(DateType, TimestampNTZType))
      assert(Cast.canUpCast(TimestampType, TimestampNTZType))
      assert(Cast.canUpCast(TimestampNTZType, TimestampType))
      assert(Cast.canUpCast(IntegerType, StringType("UTF8_LCASE")))
      assert(Cast.canUpCast(CalendarIntervalType, StringType("UTF8_LCASE")))
      assert(!Cast.canUpCast(TimestampType, DateType))
      assert(!Cast.canUpCast(TimestampNTZType, DateType))
    }
  }

  test("SPARK-57303: nanos<->micros store-assignment and up-cast contract") {
    foreachNanosPrecision { p =>
      // Lossless widening micros -> nanos(p) is an up-cast, mirroring the micro precedent where a
      // lower-precision timestamp widens to a higher-precision one.
      assert(Cast.canUpCast(TimestampNTZType, TimestampNTZNanosType(p)))
      assert(Cast.canUpCast(TimestampType, TimestampLTZNanosType(p)))
      // Lossy narrowing nanos(p) -> micros drops sub-microsecond digits, so it is not an up-cast.
      assert(!Cast.canUpCast(TimestampNTZNanosType(p), TimestampNTZType))
      assert(!Cast.canUpCast(TimestampLTZNanosType(p), TimestampType))

      // ANSI store assignment allows the lossless widening micros -> nanos(p) ...
      assert(Cast.canANSIStoreAssign(TimestampNTZType, TimestampNTZNanosType(p)))
      assert(Cast.canANSIStoreAssign(TimestampType, TimestampLTZNanosType(p)))
      // ... but blocks the lossy narrowing nanos(p) -> micros to avoid silent truncation.
      assert(!Cast.canANSIStoreAssign(TimestampNTZNanosType(p), TimestampNTZType))
      assert(!Cast.canANSIStoreAssign(TimestampLTZNanosType(p), TimestampType))

      // SPARK-57303: DATE <-> nanos mirrors micro DATE <-> TIMESTAMP[_NTZ]. The lossless widening
      // DATE -> nanos is an up-cast and ANSI-store-assignable; the lossy nanos -> DATE drops the
      // time-of-day, so it is not an up-cast but is still ANSI-store-assignable.
      assert(Cast.canUpCast(DateType, TimestampNTZNanosType(p)))
      assert(!Cast.canUpCast(TimestampNTZNanosType(p), DateType))
      assert(Cast.canUpCast(DateType, TimestampLTZNanosType(p)))
      assert(!Cast.canUpCast(TimestampLTZNanosType(p), DateType))
      assert(Cast.canANSIStoreAssign(DateType, TimestampNTZNanosType(p)))
      assert(Cast.canANSIStoreAssign(TimestampNTZNanosType(p), DateType))
      assert(Cast.canANSIStoreAssign(DateType, TimestampLTZNanosType(p)))
      assert(Cast.canANSIStoreAssign(TimestampLTZNanosType(p), DateType))
    }
  }

  test("SPARK-57490: same-family cross-precision nanos store-assignment and up-cast contract") {
    for {
      p1 <- TimestampNTZNanosType.MIN_PRECISION to TimestampNTZNanosType.MAX_PRECISION
      p2 <- TimestampNTZNanosType.MIN_PRECISION to TimestampNTZNanosType.MAX_PRECISION
    } {
      // Lossless widening (p1 <= p2) is an up-cast; lossy narrowing (p1 > p2) is not, matching the
      // micros <-> nanos precedent above. STRICT store assignment accepts widening, rejects
      // narrowing.
      assert(Cast.canUpCast(TimestampNTZNanosType(p1), TimestampNTZNanosType(p2)) == (p1 <= p2))
      assert(Cast.canUpCast(TimestampLTZNanosType(p1), TimestampLTZNanosType(p2)) == (p1 <= p2))
      // ANSI store assignment allows lossless widening (p1 <= p2) and equal precision, but blocks
      // lossy narrowing (p1 > p2) to avoid silently dropping sub-microsecond digits.
      assert(Cast.canANSIStoreAssign(TimestampNTZNanosType(p1), TimestampNTZNanosType(p2)) ==
        (p1 <= p2))
      assert(Cast.canANSIStoreAssign(TimestampLTZNanosType(p1), TimestampLTZNanosType(p2)) ==
        (p1 <= p2))
    }
  }

  test("SPARK-57585: cross-precision TIME store-assignment and up-cast contract") {
    for {
      p1 <- TimeType.MIN_PRECISION to TimeType.MAX_PRECISION
      p2 <- TimeType.MIN_PRECISION to TimeType.MAX_PRECISION
    } {
      // Cross-precision TIME casts are never up-casts (only equal precision is, via from == to),
      // matching the nanos precedent; STRICT store assignment rejects them. The both-direction
      // assertions also guard against a future blanket datetime arm in UpCastRule.
      assert(Cast.canUpCast(TimeType(p1), TimeType(p2)) == (p1 == p2))
      // ANSI store assignment allows lossless widening (p1 <= p2) and equal precision, but blocks
      // lossy narrowing (p1 > p2) to avoid silently dropping fractional-seconds digits.
      assert(Cast.canANSIStoreAssign(TimeType(p1), TimeType(p2)) == (p1 <= p2))
    }
  }

  test("cross-family nanos cast: admissibility, store-assignment and up-cast contract") {
    for {
      p <- TimestampLTZNanosType.MIN_PRECISION to TimestampLTZNanosType.MAX_PRECISION
      q <- TimestampNTZNanosType.MIN_PRECISION to TimestampNTZNanosType.MAX_PRECISION
    } {
      val ltz = TimestampLTZNanosType(p)
      val ntz = TimestampNTZNanosType(q)
      // Explicit casts are allowed in both directions, both in ANSI and non-ANSI modes.
      assert(Cast.canCast(ltz, ntz))
      assert(Cast.canCast(ntz, ltz))
      assert(Cast.canAnsiCast(ltz, ntz))
      assert(Cast.canAnsiCast(ntz, ltz))
      // SPARK-57303: the cross-family LTZ <-> NTZ pair is treated on the precision axis like the
      // micro TIMESTAMP <-> TIMESTAMP_NTZ pair: widening (target precision >= source) is an up-cast
      // and ANSI-store-assignable, while lossy narrowing is neither.
      assert(Cast.canUpCast(ltz, ntz) == (p <= q))
      assert(Cast.canUpCast(ntz, ltz) == (q <= p))
      assert(Cast.canANSIStoreAssign(ltz, ntz) == (p <= q))
      assert(Cast.canANSIStoreAssign(ntz, ltz) == (q <= p))
      // The conversion depends on the session time zone in both directions.
      assert(Cast.needsTimeZone(ltz, ntz))
      assert(Cast.needsTimeZone(ntz, ltz))
      // Reinterpreting a non-null instant/local date-time never yields null, so the cast is
      // null-safe in both directions (mirroring the micro TIMESTAMP <-> TIMESTAMP_NTZ pair).
      assert(!Cast.forceNullable(ltz, ntz))
      assert(!Cast.forceNullable(ntz, ltz))
    }
  }

  test("cross-family nanos cast: micro boundary (precision 6) admissibility and store contract") {
    // TIMESTAMP_LTZ(6) = TIMESTAMP and TIMESTAMP_NTZ(6) = TIMESTAMP_NTZ, so the precision-6
    // cross-family casts are the mixed micro/nanos pairs covered here. Each entry pairs a cast with
    // whether it is a lossless widening (target precision >= source); p in [7, 9] always widens
    // from the micro side (6) and always narrows to it.
    foreachNanosPrecision { p =>
      val pairs = Seq(
        (TimestampType: DataType, TimestampNTZNanosType(p): DataType, true),   // LTZ(6) -> NTZ(p)
        (TimestampNTZNanosType(p): DataType, TimestampType: DataType, false),  // NTZ(p) -> LTZ(6)
        (TimestampNTZType: DataType, TimestampLTZNanosType(p): DataType, true),// NTZ(6) -> LTZ(p)
        (TimestampLTZNanosType(p): DataType, TimestampNTZType: DataType, false))// LTZ(p) -> NTZ(6)
      pairs.foreach { case (from, to, widening) =>
        // Explicit casts are allowed (ANSI and non-ANSI) and depend on the session time zone.
        assert(Cast.canCast(from, to))
        assert(Cast.canAnsiCast(from, to))
        // SPARK-57303: widening is an up-cast and store-assignable; narrowing is neither.
        assert(Cast.canUpCast(from, to) == widening)
        assert(Cast.canANSIStoreAssign(from, to) == widening)
        assert(Cast.needsTimeZone(from, to))
        // Null-safe like the micro TIMESTAMP <-> TIMESTAMP_NTZ pair.
        assert(!Cast.forceNullable(from, to))
      }
    }
    // Sanity: the all-micro TIMESTAMP <-> TIMESTAMP_NTZ pair (precision 6 <-> 6) stays a silent
    // store assignment (equal precision).
    assert(Cast.canANSIStoreAssign(TimestampType, TimestampNTZType))
    assert(Cast.canANSIStoreAssign(TimestampNTZType, TimestampType))
  }

  test("SPARK-57303: full timestamp-family up-cast and store-assignment precision matrix") {
    // The micro/nanos LTZ/NTZ timestamp types with their effective fractional-second precision
    // (micros: 6, nanos: 7-9), across both time-zone families.
    val tsTypes: Seq[DataType] =
      Seq(TimestampType, TimestampNTZType) ++
        (TimestampLTZNanosType.MIN_PRECISION to TimestampLTZNanosType.MAX_PRECISION).flatMap { p =>
          Seq(TimestampLTZNanosType(p), TimestampNTZNanosType(p))
        }
    def precisionOf(dt: DataType): Int = dt match {
      case t: TimestampLTZNanosType => t.precision
      case t: TimestampNTZNanosType => t.precision
      case _ => 6
    }
    // For every ordered pair, canUpCast and canANSIStoreAssign are true iff the target precision is
    // >= the source precision (lossless widening or equal precision), false for lossy narrowing.
    for {
      from <- tsTypes
      to <- tsTypes
    } {
      val widening = precisionOf(from) <= precisionOf(to)
      withClue(s"$from -> $to: ") {
        assert(Cast.canUpCast(from, to) == widening)
        assert(Cast.canANSIStoreAssign(from, to) == widening)
      }
    }

    // DATE anchors (micros and nanos): DATE -> ts is a lossless widening (up-cast + store-assign);
    // ts -> DATE drops the time-of-day (not an up-cast) but stays ANSI-store-assignable.
    tsTypes.foreach { ts =>
      assert(Cast.canUpCast(DateType, ts), s"DATE -> $ts should be an up-cast")
      assert(Cast.canANSIStoreAssign(DateType, ts), s"DATE -> $ts should be store-assignable")
      assert(!Cast.canUpCast(ts, DateType), s"$ts -> DATE should not be an up-cast")
      assert(Cast.canANSIStoreAssign(ts, DateType), s"$ts -> DATE should be store-assignable")
    }

    // TIME anchors: TIME is intentionally outside the timestamp family, so TIME <-> ts matches the
    // micro TIME <-> TIMESTAMP behavior - never an up-cast, but ANSI-store-assignable both ways.
    for {
      tq <- TimeType.MIN_PRECISION to TimeType.MAX_PRECISION
      ts <- tsTypes
    } {
      val time = TimeType(tq)
      assert(!Cast.canUpCast(time, ts), s"$time -> $ts should not be an up-cast")
      assert(!Cast.canUpCast(ts, time), s"$ts -> $time should not be an up-cast")
      assert(Cast.canANSIStoreAssign(time, ts), s"$time -> $ts should be store-assignable")
      assert(Cast.canANSIStoreAssign(ts, time), s"$ts -> $time should be store-assignable")
    }
  }

  test("SPARK-57303: try-cast nullability follows up-cast admissibility for the timestamp family") {
    // `Cast.nullable`'s try-cast branch keys on `Cast.canUpCast`: a lossless widening within the
    // TIMESTAMP or the TIMESTAMP_NTZ family never fails, so a non-null child stays non-null; a
    // lossy narrowing is not an up-cast, so the try-cast is conservatively nullable. DATE -> ts and
    // the up-casts between the two families can overflow (a date far from the epoch, a time zone
    // shift near an end of the range), so they are nullable too. In a nested type, such an
    // overflow in an element, value or field declared NOT NULL, or in a map key, makes the
    // enclosing value NULL, so the try-cast is nullable when that value is NOT NULL up to the top.
    def tryCast(from: DataType, to: DataType): Cast =
      Cast(AttributeReference("c", from, nullable = false)(), to, evalMode = EvalMode.TRY)
    foreachNanosPrecision { p =>
      // Lossless widening micros -> nanos(p): non-null child stays non-null.
      assert(!tryCast(TimestampNTZType, TimestampNTZNanosType(p)).nullable)
      assert(!tryCast(TimestampType, TimestampLTZNanosType(p)).nullable)
      assert(tryCast(DateType, TimestampNTZNanosType(p)).nullable)
      // Lossy narrowing nanos(p) -> micros is not an up-cast, so the try-cast is nullable.
      assert(tryCast(TimestampNTZNanosType(p), TimestampNTZType).nullable)
      assert(tryCast(TimestampLTZNanosType(p), TimestampType).nullable)
      // Between the TIMESTAMP and TIMESTAMP_NTZ families: shifted by the time zone, can overflow.
      assert(tryCast(TimestampType, TimestampNTZNanosType(p)).nullable)
      assert(tryCast(TimestampNTZType, TimestampLTZNanosType(p)).nullable)
      assert(tryCast(TimestampLTZNanosType(p), TimestampNTZNanosType(p)).nullable)
      assert(tryCast(TimestampNTZNanosType(p), TimestampLTZNanosType(p)).nullable)
    }
    assert(tryCast(TimestampType, TimestampNTZType).nullable)
    assert(tryCast(TimestampNTZType, TimestampType).nullable)
  }

  test("SPARK-62950: try-cast between TIMESTAMP and TIMESTAMP_NTZ that overflows gives NULL") {
    // Tokyo is ahead of UTC: the largest instant overflows when shifted to local time, and the
    // smallest local time overflows when shifted back to an instant.
    val tokyo = Some("Asia/Tokyo")
    Seq(
      Cast(Literal.create(Long.MaxValue, TimestampType), TimestampNTZType, tokyo, EvalMode.TRY),
      Cast(Literal.create(Long.MinValue, TimestampNTZType), TimestampType, tokyo, EvalMode.TRY)
    ).foreach { cast =>
      assert(cast.nullable)
      checkEvaluation(cast, null)
    }
  }

  test("SPARK-62950: try-cast of a date far from the epoch to a timestamp gives NULL") {
    val farDate = Literal.create(Int.MaxValue, DateType)
    val targets = Seq(TimestampType, TimestampNTZType) ++
      Seq(TimestampNTZNanosType(9), TimestampLTZNanosType(9))
    targets.foreach { to =>
      val cast = Cast(farDate, to, evalMode = EvalMode.TRY)
      assert(cast.nullable, to)
      checkEvaluation(cast, null)
    }
  }

  test("SPARK-62950: try-cast that fails in a NOT NULL nested slot gives NULL for the nearest " +
      "enclosing value that can be NULL") {
    val farDate = Literal.create(Int.MaxValue, DateType)
    val nearDate = Literal.create(19000, DateType)
    val nearMicros = 19000L * MICROS_PER_DAY
    def tryCast(child: Expression, to: DataType): Cast = Cast(child, to, UTC_OPT, EvalMode.TRY)
    def struct(value: Expression): Expression = CreateNamedStruct(Seq(Literal("a"), value))
    val notNullField = StructType(Seq(StructField("a", TimestampType, nullable = false)))

    // A NOT NULL struct field: the struct becomes NULL, and so does the field taken from it.
    val farStruct = tryCast(struct(farDate), notNullField)
    assert(farStruct.nullable)
    checkEvaluation(farStruct, null)
    checkEvaluation(GetStructField(farStruct, 0), null)
    checkEvaluation(GetStructField(tryCast(struct(nearDate), notNullField), 0), nearMicros)
    // Any map key.
    val farKey = tryCast(CreateMap(Seq(farDate, Literal(1))),
      MapType(TimestampType, IntegerType, valueContainsNull = true))
    assert(farKey.nullable)
    checkEvaluation(farKey, null)
    checkEvaluation(MapKeys(farKey), null)
    // A NOT NULL array element or map value.
    Seq(
      tryCast(CreateArray(Seq(nearDate, farDate)), ArrayType(TimestampType, containsNull = false)),
      tryCast(CreateMap(Seq(Literal(1), farDate)),
        MapType(IntegerType, TimestampType, valueContainsNull = false))
    ).foreach { cast =>
      assert(cast.nullable, cast.dataType)
      checkEvaluation(cast, null)
    }
    // Between the TIMESTAMP and TIMESTAMP_NTZ families, as in the top-level test above.
    val ntzStruct = Cast(struct(Literal.create(Long.MaxValue, TimestampType)),
      StructType(Seq(StructField("a", TimestampNTZType, nullable = false))), Some("Asia/Tokyo"),
      EvalMode.TRY)
    assert(ntzStruct.nullable)
    checkEvaluation(ntzStruct, null)
    // The failure reaches the nearest enclosing value that can be NULL, through every NOT NULL one.
    checkEvaluation(
      tryCast(struct(struct(farDate)),
        StructType(Seq(StructField("a", notNullField, nullable = true)))),
      Row(null))
    val notNullInner = tryCast(struct(struct(farDate)),
      StructType(Seq(StructField("a", notNullField, nullable = false))))
    assert(notNullInner.nullable)
    checkEvaluation(notNullInner, null)
    val structs = tryCast(CreateArray(Seq(struct(farDate), struct(nearDate))),
      ArrayType(notNullField, containsNull = true))
    assert(!structs.nullable)
    checkEvaluation(structs, Seq(null, Row(nearMicros)))
    // Other conversions that fail into a NOT NULL slot, such as an INT that overflows a TINYINT.
    val ints = CreateArray(Seq(Literal(1000), Literal(1)))
    checkEvaluation(tryCast(ints, ArrayType(ByteType, containsNull = false)), null)
    checkEvaluation(tryCast(ints, ArrayType(ByteType, containsNull = true)), Seq(null, 1.toByte))
    checkEvaluation(
      tryCast(struct(Literal(1000)), StructType(Seq(StructField("a", ByteType, nullable = false)))),
      null)

    // A slot that can be NULL keeps the NULL, and the cast of a non-nullable child stays
    // non-nullable.
    val nullableElements =
      tryCast(CreateArray(Seq(farDate, nearDate)), ArrayType(TimestampType, containsNull = true))
    assert(!nullableElements.nullable)
    checkEvaluation(nullableElements, Seq(null, nearMicros))
    // A widening within the TIMESTAMP_NTZ family never fails, also in a NOT NULL slot.
    val ntzToNanos = Cast(
      AttributeReference("s", StructType(Seq(StructField("a", TimestampNTZType, nullable = false))),
        nullable = false)(),
      StructType(Seq(StructField("a", TimestampNTZNanosType(9), nullable = false))),
      evalMode = EvalMode.TRY)
    assert(!ntzToNanos.nullable)
    // Outside TRY, the same casts keep their nullability and results.
    Seq(EvalMode.LEGACY, EvalMode.ANSI).foreach { mode =>
      val nearStruct = Cast(struct(nearDate), notNullField, UTC_OPT, mode)
      assert(!nearStruct.nullable, mode)
      checkEvaluation(nearStruct, Row(nearMicros))
      val nearKey = Cast(CreateMap(Seq(nearDate, Literal(1))),
        MapType(TimestampType, IntegerType, valueContainsNull = true), UTC_OPT, mode)
      assert(!nearKey.nullable, mode)
      checkEvaluation(MapKeys(nearKey), Seq(nearMicros))
    }
  }

  test("SPARK-60970: try-cast nullability follows up-cast admissibility from decimal to integral") {
    def tryCast(from: DataType, to: DataType): Cast =
      Cast(AttributeReference("c", from, nullable = false)(), to, evalMode = EvalMode.TRY)
    // Every DECIMAL(18, 0) value fits in a long, so a non-null child stays non-null.
    assert(!tryCast(DecimalType(18, 0), LongType).nullable)
    // A DECIMAL(19, 0) value can overflow a long, so the try-cast is nullable.
    assert(tryCast(DecimalType(19, 0), LongType).nullable)
  }

  test("SPARK-40389: canUpCast: return false if casting decimal to integral types can cause" +
    " overflow") {
    Seq(ByteType, ShortType, IntegerType, LongType).foreach { integralType =>
      val decimalType = DecimalType.forType(integralType)
      assert(!Cast.canUpCast(decimalType, integralType))
      assert(Cast.canUpCast(integralType, decimalType))
    }
  }

  test("SPARK-60943: canUpCast from DECIMAL(p, 0) to an integral type iff every value fits") {
    Seq(ByteType -> BigDecimal(Byte.MaxValue), ShortType -> BigDecimal(Short.MaxValue),
      IntegerType -> BigDecimal(Int.MaxValue), LongType -> BigDecimal(Long.MaxValue)).foreach {
      case (t, max) =>
        (1 to DecimalType.MAX_PRECISION).foreach { p =>
          val fits = BigDecimal(10).pow(p) - 1 <= max
          assert(Cast.canUpCast(DecimalType(p, 0), t) == fits, s"DECIMAL($p, 0) to $t")
        }
    }
  }

  test("SPARK-27671: cast from nested null type in struct") {
    import DataTypeTestUtils._

    atomicTypes.foreach { atomicType =>
      val struct = Literal.create(
        InternalRow(null),
        StructType(Seq(StructField("a", NullType, nullable = true))))

      val ret = cast(struct, StructType(Seq(
        StructField("a", atomicType, nullable = true))))
      assert(ret.resolved)
      checkEvaluation(ret, InternalRow(null))
    }
  }

  test("Process Infinity, -Infinity, NaN in case insensitive manner") {
    Seq("inf", "+inf", "infinity", "+infiNity", " infinity ").foreach { value =>
      checkEvaluation(cast(value, FloatType), Float.PositiveInfinity)
    }
    Seq("-infinity", "-infiniTy", "  -infinity  ", "  -inf  ").foreach { value =>
      checkEvaluation(cast(value, FloatType), Float.NegativeInfinity)
    }
    Seq("inf", "+inf", "infinity", "+infiNity", " infinity ").foreach { value =>
      checkEvaluation(cast(value, DoubleType), Double.PositiveInfinity)
    }
    Seq("-infinity", "-infiniTy", "  -infinity  ", "  -inf  ").foreach { value =>
      checkEvaluation(cast(value, DoubleType), Double.NegativeInfinity)
    }
    Seq("nan", "nAn", " nan ").foreach { value =>
      checkEvaluation(cast(value, FloatType), Float.NaN)
    }
    Seq("nan", "nAn", " nan ").foreach { value =>
      checkEvaluation(cast(value, DoubleType), Double.NaN)
    }
  }

  test("SPARK-22825 Cast array to string") {
    val ret1 = cast(Literal.create(Array(1, 2, 3, 4, 5)), StringType)
    checkEvaluation(ret1, "[1, 2, 3, 4, 5]")
    val ret2 = cast(Literal.create(Array("ab", "cde", "f")), StringType)
    checkEvaluation(ret2, "[ab, cde, f]")
    Seq(false, true).foreach { omitNull =>
      withSQLConf(SQLConf.LEGACY_COMPLEX_TYPES_TO_STRING.key -> omitNull.toString) {
        val ret3 = cast(Literal.create(Array("ab", null, "c")), StringType)
        checkEvaluation(ret3, s"[ab,${if (omitNull) "" else " null"}, c]")
      }
    }
    val ret4 =
      cast(Literal.create(Array("ab".getBytes, "cde".getBytes, "f".getBytes)), StringType)
    checkEvaluation(ret4, "[ab, cde, f]")
    val ret5 = cast(
      Literal.create(Array("2014-12-03", "2014-12-04", "2014-12-06").map(Date.valueOf)),
      StringType)
    checkEvaluation(ret5, "[2014-12-03, 2014-12-04, 2014-12-06]")
    val ret6 = cast(
      Literal.create(Array("2014-12-03 13:01:00", "2014-12-04 15:05:00")
        .map(Timestamp.valueOf)),
      StringType)
    checkEvaluation(ret6, "[2014-12-03 13:01:00, 2014-12-04 15:05:00]")
    val ret7 = cast(Literal.create(Array(Array(1, 2, 3), Array(4, 5))), StringType)
    checkEvaluation(ret7, "[[1, 2, 3], [4, 5]]")
    val ret8 = cast(
      Literal.create(Array(Array(Array("a"), Array("b", "c")), Array(Array("d")))),
      StringType)
    checkEvaluation(ret8, "[[[a], [b, c]], [[d]]]")
  }

  test("SPARK-33291: Cast array with null elements to string") {
    Seq(false, true).foreach { omitNull =>
      withSQLConf(SQLConf.LEGACY_COMPLEX_TYPES_TO_STRING.key -> omitNull.toString) {
        val ret1 = cast(Literal.create(Array(null, null)), StringType)
        checkEvaluation(
          ret1,
          s"[${if (omitNull) "" else "null"},${if (omitNull) "" else " null"}]")
      }
    }
  }

  test("SPARK-22973 Cast map to string") {
    Seq(
      false -> ("{", "}"),
      true -> ("[", "]")).foreach { case (legacyCast, (lb, rb)) =>
      withSQLConf(SQLConf.LEGACY_COMPLEX_TYPES_TO_STRING.key -> legacyCast.toString) {
        val ret1 = cast(Literal.create(Map(1 -> "a", 2 -> "b", 3 -> "c")), StringType)
        checkEvaluation(ret1, s"${lb}1 -> a, 2 -> b, 3 -> c$rb")
        val ret2 = cast(
          Literal.create(Map("1" -> null, "2" -> "a".getBytes, "3" -> null, "4" -> "c".getBytes)),
          StringType)
        val nullStr = if (legacyCast) "" else " null"
        checkEvaluation(ret2, s"${lb}1 ->$nullStr, 2 -> a, 3 ->$nullStr, 4 -> c$rb")
        val ret3 = cast(
          Literal.create(Map(
            1 -> Date.valueOf("2014-12-03"),
            2 -> Date.valueOf("2014-12-04"),
            3 -> Date.valueOf("2014-12-05"))),
          StringType)
        checkEvaluation(ret3, s"${lb}1 -> 2014-12-03, 2 -> 2014-12-04, 3 -> 2014-12-05$rb")
        val ret4 = cast(
          Literal.create(Map(
            1 -> Timestamp.valueOf("2014-12-03 13:01:00"),
            2 -> Timestamp.valueOf("2014-12-04 15:05:00"))),
          StringType)
        checkEvaluation(ret4, s"${lb}1 -> 2014-12-03 13:01:00, 2 -> 2014-12-04 15:05:00$rb")
        val ret5 = cast(
          Literal.create(Map(
            1 -> Array(1, 2, 3),
            2 -> Array(4, 5, 6))),
          StringType)
        checkEvaluation(ret5, s"${lb}1 -> [1, 2, 3], 2 -> [4, 5, 6]$rb")
      }
    }
  }

  test("SPARK-22981 Cast struct to string") {
    Seq(
      false -> ("{", "}"),
      true -> ("[", "]")).foreach { case (legacyCast, (lb, rb)) =>
      withSQLConf(SQLConf.LEGACY_COMPLEX_TYPES_TO_STRING.key -> legacyCast.toString) {
        val ret1 = cast(Literal.create((1, "a", 0.1)), StringType)
        checkEvaluation(ret1, s"${lb}1, a, 0.1$rb")
        val ret2 = cast(Literal.create(Tuple3[Int, String, String](1, null, "a")), StringType)
        checkEvaluation(ret2, s"${lb}1,${if (legacyCast) "" else " null"}, a$rb")
        val ret3 = cast(Literal.create(
          (Date.valueOf("2014-12-03"), Timestamp.valueOf("2014-12-03 15:05:00"))), StringType)
        checkEvaluation(ret3, s"${lb}2014-12-03, 2014-12-03 15:05:00$rb")
        val ret4 = cast(Literal.create(((1, "a"), 5, 0.1)), StringType)
        checkEvaluation(ret4, s"$lb${lb}1, a$rb, 5, 0.1$rb")
        val ret5 = cast(Literal.create((Seq(1, 2, 3), "a", 0.1)), StringType)
        checkEvaluation(ret5, s"$lb[1, 2, 3], a, 0.1$rb")
        val ret6 = cast(Literal.create((1, Map(1 -> "a", 2 -> "b", 3 -> "c"))), StringType)
        checkEvaluation(ret6, s"${lb}1, ${lb}1 -> a, 2 -> b, 3 -> c$rb$rb")
      }
    }
  }

  test("SPARK-33291: Cast struct with null elements to string") {
    Seq(
      false -> ("{", "}"),
      true -> ("[", "]")).foreach { case (legacyCast, (lb, rb)) =>
      withSQLConf(SQLConf.LEGACY_COMPLEX_TYPES_TO_STRING.key -> legacyCast.toString) {
        val ret1 = cast(Literal.create(Tuple2[String, String](null, null)), StringType)
        checkEvaluation(
          ret1,
          s"$lb${if (legacyCast) "" else "null"},${if (legacyCast) "" else " null"}$rb")
      }
    }
  }

  test("SPARK-34667: cast year-month interval to string") {
    Seq(
      Period.ofMonths(0) -> "0-0",
      Period.ofMonths(1) -> "0-1",
      Period.ofMonths(-1) -> "-0-1",
      Period.ofYears(1) -> "1-0",
      Period.ofYears(-1) -> "-1-0",
      Period.ofYears(10).plusMonths(10) -> "10-10",
      Period.ofYears(-123).minusMonths(6) -> "-123-6",
      Period.ofMonths(Int.MaxValue) -> "178956970-7",
      Period.ofMonths(Int.MinValue) -> "-178956970-8"
    ).foreach { case (period, intervalPayload) =>
      checkEvaluation(
        Cast(Literal(period), StringType),
        s"INTERVAL '$intervalPayload' YEAR TO MONTH")
    }

    yearMonthIntervalTypes.foreach { it =>
      checkConsistencyBetweenInterpretedAndCodegen(
        (child: Expression) => Cast(child, StringType), it)
    }
  }

  test("SPARK-34668: cast day-time interval to string") {
    Seq(
      Duration.ZERO -> "0 00:00:00",
      Duration.of(1, ChronoUnit.MICROS) -> "0 00:00:00.000001",
      Duration.ofMillis(-1) -> "-0 00:00:00.001",
      Duration.ofMillis(1234) -> "0 00:00:01.234",
      Duration.ofSeconds(-9).minus(999999, ChronoUnit.MICROS) -> "-0 00:00:09.999999",
      Duration.ofMinutes(30).plusMillis(59010) -> "0 00:30:59.01",
      Duration.ofHours(-23).minusSeconds(59) -> "-0 23:00:59",
      Duration.ofDays(1).plus(12345678, ChronoUnit.MICROS) -> "1 00:00:12.345678",
      Duration.ofDays(-1234).minusHours(23).minusMinutes(59).minusSeconds(59).minusMillis(999) ->
        "-1234 23:59:59.999",
      microsToDuration(Long.MaxValue) -> "106751991 04:00:54.775807",
      microsToDuration(Long.MinValue + 1) -> "-106751991 04:00:54.775807",
      microsToDuration(Long.MinValue) -> "-106751991 04:00:54.775808"
    ).foreach { case (period, intervalPayload) =>
      checkEvaluation(
        Cast(Literal(period), StringType),
        s"INTERVAL '$intervalPayload' DAY TO SECOND")
    }

    dayTimeIntervalTypes.foreach { it =>
      checkConsistencyBetweenInterpretedAndCodegen((child: Expression) =>
        Cast(child, StringType), it)
    }
  }

  private val specialTs = Seq(
    "0001-01-01T00:00:00", // the fist timestamp of Common Era
    "1582-10-15T23:59:59", // the cutover date from Julian to Gregorian calendar
    "1970-01-01T00:00:00", // the epoch timestamp
    "9999-12-31T23:59:59"  // the last supported timestamp according to SQL standard
  )

  test("SPARK-35698: cast timestamp without time zone to string") {
    specialTs.foreach { s =>
      checkEvaluation(cast(LocalDateTime.parse(s), StringType), s.replace("T", " "))
    }
  }

  test("SPARK-35711: cast timestamp without time zone to timestamp with local time zone") {
    outstandingZoneIds.foreach { zoneId =>
      withDefaultTimeZone(zoneId) {
        specialTs.foreach { s =>
          val input = LocalDateTime.parse(s)
          val expectedTs = Timestamp.valueOf(s.replace("T", " "))
          checkEvaluation(cast(input, TimestampType), expectedTs)
        }
      }
    }
  }

  test("SPARK-35716: cast timestamp without time zone to date type") {
    specialTs.foreach { s =>
      val dt = LocalDateTime.parse(s)
      checkEvaluation(cast(dt, DateType), LocalDate.parse(s.split("T")(0)))
    }
  }

  test("SPARK-35718: cast date type to timestamp without timezone") {
    specialTs.foreach { s =>
      val inputDate = LocalDate.parse(s.split("T")(0))
      // The hour/minute/second of the expect result should be 0
      val expectedTs = LocalDateTime.parse(s.split("T")(0) + "T00:00:00")
      checkEvaluation(cast(inputDate, TimestampNTZType), expectedTs)
    }
  }

  test("SPARK-35719: cast timestamp with local time zone to timestamp without timezone") {
    outstandingZoneIds.foreach { zoneId =>
      withDefaultTimeZone(zoneId) {
        specialTs.foreach { s =>
          val input = Timestamp.valueOf(s.replace("T", " "))
          val expectedTs = LocalDateTime.parse(s)
          checkEvaluation(cast(input, TimestampNTZType), expectedTs)
        }
      }
    }
  }

  test("disallow type conversions between Numeric types and Timestamp without time zone type") {
    import DataTypeTestUtils.numericTypes
    checkInvalidCastFromNumericTypeToTimestampNTZType()
    verifyCastFailure(
      cast(Literal(0L), TimestampNTZType),
      DataTypeMismatch(
        "CAST_WITHOUT_SUGGESTION",
        Map("srcType" -> "\"BIGINT\"", "targetType" -> "\"TIMESTAMP_NTZ\"")))

    val timestampNTZLiteral = Literal.create(LocalDateTime.now(), TimestampNTZType)
    numericTypes.foreach { numericType =>
      verifyCastFailure(
        cast(timestampNTZLiteral, numericType),
        DataTypeMismatch(
          "CAST_WITHOUT_SUGGESTION",
          Map("srcType" -> "\"TIMESTAMP_NTZ\"", "targetType" -> s""""${numericType.sql}"""")))
    }
  }

  test("allow type conversions between calendar interval type and char/varchar types") {
    Seq(CharType(10), VarcharType(10))
      .foreach { typ =>
        assert(cast(Literal.default(CalendarIntervalType), typ).checkInputDataTypes().isSuccess)
    }
  }

  test("SPARK-35720: cast string to timestamp without timezone") {
    specialTs.foreach { s =>
      val expectedTs = LocalDateTime.parse(s)
      checkEvaluation(cast(s, TimestampNTZType), expectedTs)
      // Trim spaces before casting
      checkEvaluation(cast("  " + s + "   ", TimestampNTZType), expectedTs)
      // The result is independent of timezone
      outstandingZoneIds.foreach { zoneId =>
        checkEvaluation(cast(s + zoneId.toString, TimestampNTZType), expectedTs)
        val tsWithMicros = s + ".123456"
        val expectedTsWithNanoSeconds = LocalDateTime.parse(tsWithMicros)
        checkEvaluation(cast(tsWithMicros + zoneId.toString, TimestampNTZType),
          expectedTsWithNanoSeconds)
      }
    }
    // The input string can contain date only
    checkEvaluation(cast("2021-06-17", TimestampNTZType),
      LocalDateTime.of(2021, 6, 17, 0, 0))
  }

  test("SPARK-57211: cast string to timestamp_ltz with nanosecond precision") {
    foreachNanosPrecision { precision =>
      val truncate = nanoOfSecTruncator(precision)
      outstandingZoneIds.foreach { zid =>
        specialNanosTs.foreach { s =>
          val ldt = parseSpecialNanosNTZ(s).withNano(truncate(parseSpecialNanosNTZ(s).getNano))
          val expected = instantToNanosVal(ldt.atZone(zid).toInstant)
          checkEvaluation(
            cast(Literal(s), TimestampLTZNanosType(precision), Option(zid.getId)),
            expected)
        }
      }
    }
  }

  test("SPARK-57211: cast string to timestamp_ntz with nanosecond precision") {
    foreachNanosPrecision { precision =>
      val truncate = nanoOfSecTruncator(precision)
      specialNanosTs.foreach { s =>
        val ldt = parseSpecialNanosNTZ(s).withNano(truncate(parseSpecialNanosNTZ(s).getNano))
        val expected = localDateTimeToNanosVal(ldt)
        // NTZ result is independent of the session time zone.
        checkEvaluation(cast(Literal(s), TimestampNTZNanosType(precision)), expected)
        // A zone suffix is discarded (allowTimeZone = true), mirroring micro TIMESTAMP_NTZ.
        checkEvaluation(cast(Literal(s + "Z"), TimestampNTZNanosType(precision)), expected)
      }
    }
  }

  test("SPARK-57211: nanosecond timestamp cast requires the preview flag") {
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "false") {
      val expectedParams = Map(
        "featureName" -> "Nanosecond-precision timestamp types",
        "configKey" -> "spark.sql.timestampNanosTypes.enabled",
        "configValue" -> "true")
      Seq(TimestampNTZNanosType(9), TimestampLTZNanosType(9)).foreach { to =>
        checkError(
          exception = intercept[SparkException] {
            cast(Literal("2020-01-01 00:00:00"), to, UTC_OPT).checkInputDataTypes()
          },
          condition = "FEATURE_NOT_ENABLED",
          parameters = expectedParams)
      }
    }
  }

  test("SPARK-57256: cast timestamp_ntz with nanosecond precision to string") {
    // NTZ rendering uses the UTC wall-clock grid and is independent of the session time zone.
    def ntz(ldt: LocalDateTime, precision: Int, zoneId: Option[String]): Cast =
      cast(Literal.create(localDateTimeToNanosVal(ldt), TimestampNTZNanosType(precision)),
        StringType, zoneId)

    outstandingZoneIds.foreach { zid =>
      val tz = Option(zid.getId)
      val ldt = LocalDateTime.of(2020, 1, 1, 0, 0, 0, 123456789)
      // Sub-precision digits are floored, then trailing zeros are trimmed.
      checkEvaluation(ntz(ldt, 9, tz), "2020-01-01 00:00:00.123456789")
      checkEvaluation(ntz(ldt, 8, tz), "2020-01-01 00:00:00.12345678")
      checkEvaluation(ntz(ldt, 7, tz), "2020-01-01 00:00:00.1234567")

      // nanosWithinMicro boundaries 0 and 999.
      checkEvaluation(
        ntz(LocalDateTime.of(2020, 1, 1, 0, 0, 0, 123456000), 9, tz),
        "2020-01-01 00:00:00.123456")
      checkEvaluation(
        ntz(LocalDateTime.of(2020, 1, 1, 0, 0, 0, 123456999), 9, tz),
        "2020-01-01 00:00:00.123456999")

      // An all-zero fraction trims to no fractional part at all.
      checkEvaluation(ntz(LocalDateTime.of(2020, 1, 1, 0, 0, 0, 0), 9, tz),
        "2020-01-01 00:00:00")

      // Pre-epoch and year-9999 boundaries.
      checkEvaluation(
        ntz(LocalDateTime.of(1969, 12, 31, 23, 59, 59, 123456789), 9, tz),
        "1969-12-31 23:59:59.123456789")
      checkEvaluation(
        ntz(LocalDateTime.of(9999, 12, 31, 23, 59, 59, 999999999), 9, tz),
        "9999-12-31 23:59:59.999999999")

      // Null input.
      checkEvaluation(
        cast(Literal.create(null, TimestampNTZNanosType(9)), StringType, tz), null)
    }
  }

  test("SPARK-57256: cast timestamp_ltz with nanosecond precision to string") {
    // The physical value is an epoch instant (built here from a UTC wall clock); the string is
    // rendered in the session time zone.
    def ltz(ldt: LocalDateTime, precision: Int, zoneId: String): Cast =
      cast(Literal.create(localDateTimeToNanosVal(ldt), TimestampLTZNanosType(precision)),
        StringType, Option(zoneId))

    val ldt = LocalDateTime.of(2020, 1, 1, 0, 0, 0, 123456789)
    // UTC session zone: the wall clock matches the UTC instant. Sub-precision digits are floored
    // and trailing zeros trimmed.
    checkEvaluation(ltz(ldt, 9, "UTC"), "2020-01-01 00:00:00.123456789")
    checkEvaluation(ltz(ldt, 8, "UTC"), "2020-01-01 00:00:00.12345678")
    checkEvaluation(ltz(ldt, 7, "UTC"), "2020-01-01 00:00:00.1234567")

    // A non-UTC session zone shifts the wall clock; the fractional second is unaffected.
    checkEvaluation(ltz(ldt, 9, "America/Los_Angeles"), "2019-12-31 16:00:00.123456789")
    checkEvaluation(ltz(ldt, 9, "Asia/Kolkata"), "2020-01-01 05:30:00.123456789")

    // DST spring-forward boundary in America/Los_Angeles: 2020-03-08 02:00 PST -> 03:00 PDT.
    // The UTC instant 10:00:00 lands at 03:00:00 PDT (UTC-7); fractional part is unaffected.
    checkEvaluation(
      ltz(LocalDateTime.of(2020, 3, 8, 10, 0, 0, 123456789), 9, "America/Los_Angeles"),
      "2020-03-08 03:00:00.123456789")

    // nanosWithinMicro boundaries 0 and 999 (under UTC).
    checkEvaluation(
      ltz(LocalDateTime.of(2020, 1, 1, 0, 0, 0, 123456000), 9, "UTC"),
      "2020-01-01 00:00:00.123456")
    checkEvaluation(
      ltz(LocalDateTime.of(2020, 1, 1, 0, 0, 0, 123456999), 9, "UTC"),
      "2020-01-01 00:00:00.123456999")

    // An all-zero fraction trims to no fractional part at all.
    checkEvaluation(ltz(LocalDateTime.of(2020, 1, 1, 0, 0, 0, 0), 9, "UTC"),
      "2020-01-01 00:00:00")

    // Pre-epoch and year-9999 boundaries (under UTC).
    checkEvaluation(
      ltz(LocalDateTime.of(1969, 12, 31, 23, 59, 59, 123456789), 9, "UTC"),
      "1969-12-31 23:59:59.123456789")
    checkEvaluation(
      ltz(LocalDateTime.of(9999, 12, 31, 23, 59, 59, 999999999), 9, "UTC"),
      "9999-12-31 23:59:59.999999999")

    // Null input.
    checkEvaluation(
      cast(Literal.create(null, TimestampLTZNanosType(9)), StringType, UTC_OPT), null)
  }

  test("SPARK-57256: cast complex types with nanosecond timestamps to string") {
    val ntzElem = Literal.create(
      localDateTimeToNanosVal(LocalDateTime.of(2020, 1, 1, 0, 0, 0, 123456789)),
      TimestampNTZNanosType(9))
    val ltzElem = Literal.create(
      localDateTimeToNanosVal(LocalDateTime.of(2020, 1, 1, 0, 0, 0, 123456789)),
      TimestampLTZNanosType(9))

    // array<timestamp_ntz_nanos> with a null element exercises the recursive element path
    // (including nullString) in ToStringBase. NTZ is independent of the session time zone.
    checkEvaluation(
      cast(CreateArray(Seq(ntzElem, Literal.create(null, TimestampNTZNanosType(9)))), StringType),
      "[2020-01-01 00:00:00.123456789, null]")

    // array<timestamp_ltz_nanos> is rendered in the session time zone (here UTC).
    checkEvaluation(
      cast(
        CreateArray(Seq(ltzElem, Literal.create(null, TimestampLTZNanosType(9)))),
        StringType,
        UTC_OPT),
      "[2020-01-01 00:00:00.123456789, null]")

    // A struct nesting both nanosecond timestamp variants.
    checkEvaluation(
      cast(
        CreateNamedStruct(Seq(Literal("ntz"), ntzElem, Literal("ltz"), ltzElem)),
        StringType,
        UTC_OPT),
      "{2020-01-01 00:00:00.123456789, 2020-01-01 00:00:00.123456789}")
  }

  test("SPARK-57293: cast between timestamp_ntz and timestamp_ntz with nanosecond precision") {
    // Sub-microsecond part is 0 and independent of the target precision p.
    val micros = localDateTimeToNanosVal(LocalDateTime.of(2020, 1, 1, 12, 30, 15, 123456000))
      .epochMicros
    foreachNanosPrecision { precision =>
      // Widening: micros -> nanos(p) sets nanosWithinMicro to 0 (lossless).
      checkEvaluation(
        cast(Literal.create(micros, TimestampNTZType), TimestampNTZNanosType(precision)),
        TimestampNanosVal.fromParts(micros, 0.toShort))
      // Narrowing: nanos(p) -> micros drops the sub-microsecond digits (floor toward the past).
      // A non-zero nanosWithinMicro proves the truncation.
      checkEvaluation(
        cast(Literal.create(nanosVal(micros, 789), TimestampNTZNanosType(precision)),
          TimestampNTZType),
        micros)
      // Narrowing also floors toward the past for negative epochMicros (pre-1970): the stored
      // epochMicros is already the floor, and the sub-microsecond part is dropped, not rounded.
      val ntzPreEpoch =
        localDateTimeToNanosVal(LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999999789))
      checkEvaluation(
        cast(Literal.create(ntzPreEpoch, TimestampNTZNanosType(precision)), TimestampNTZType),
        ntzPreEpoch.epochMicros)
      // Round-trip micros -> nanos(p) -> micros is the identity.
      checkEvaluation(
        cast(cast(Literal.create(micros, TimestampNTZType), TimestampNTZNanosType(precision)),
          TimestampNTZType),
        micros)
      // Null input in both directions.
      checkEvaluation(
        cast(Literal.create(null, TimestampNTZType), TimestampNTZNanosType(precision)), null)
      checkEvaluation(
        cast(Literal.create(null, TimestampNTZNanosType(precision)), TimestampNTZType), null)
    }
  }

  test("SPARK-57293: cast between timestamp_ltz and timestamp_ltz with nanosecond precision") {
    // LTZ(p) and LTZ share the same epoch-micros instant; no timezone conversion is involved.
    val micros = instantToMicros(timestampLTZ(2020, 1, 1, 12, 30, 15, 123456000))
    foreachNanosPrecision { precision =>
      // Widening: micros -> nanos(p) sets nanosWithinMicro to 0 (lossless).
      checkEvaluation(
        cast(Literal.create(micros, TimestampType), TimestampLTZNanosType(precision), UTC_OPT),
        TimestampNanosVal.fromParts(micros, 0.toShort))
      // Narrowing: nanos(p) -> micros drops the sub-microsecond digits (floor toward the past).
      checkEvaluation(
        cast(Literal.create(nanosVal(micros, 789), TimestampLTZNanosType(precision)),
          TimestampType, UTC_OPT),
        micros)
      // Narrowing also floors toward the past for negative epochMicros (pre-1970): the stored
      // epochMicros is already the floor, and the sub-microsecond part is dropped, not rounded.
      val ltzPreEpoch = instantToNanosVal(timestampLTZ(1969, 12, 31, 23, 59, 59, 999999789))
      checkEvaluation(
        cast(Literal.create(ltzPreEpoch, TimestampLTZNanosType(precision)), TimestampType,
          UTC_OPT),
        ltzPreEpoch.epochMicros)
      // Round-trip micros -> nanos(p) -> micros is the identity.
      checkEvaluation(
        cast(
          cast(Literal.create(micros, TimestampType), TimestampLTZNanosType(precision), UTC_OPT),
          TimestampType, UTC_OPT),
        micros)
      // Null input in both directions.
      checkEvaluation(
        cast(Literal.create(null, TimestampType), TimestampLTZNanosType(precision), UTC_OPT), null)
      checkEvaluation(
        cast(Literal.create(null, TimestampLTZNanosType(precision)), TimestampType, UTC_OPT), null)
    }
  }

  test("SPARK-57490: cast between timestamp_ntz nanos types of different precision") {
    // Same physical (epochMicros, nanosWithinMicro) pair; only the sub-microsecond part is
    // re-floored to the target precision. epochMicros never changes and no time zone is involved.
    val micros = localDateTimeToNanosVal(LocalDateTime.of(2020, 1, 1, 12, 30, 15, 123456000))
      .epochMicros
    val preEpochMicros =
      localDateTimeToNanosVal(LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999999000)).epochMicros
    for {
      p1 <- TimestampNTZNanosType.MIN_PRECISION to TimestampNTZNanosType.MAX_PRECISION
      p2 <- TimestampNTZNanosType.MIN_PRECISION to TimestampNTZNanosType.MAX_PRECISION
    } {
      // The source value is already valid at p1 (its sub-micro digits are floored to p1); casting
      // to p2 re-floors to p2, so the net effect is flooring to min(p1, p2). Widening (p2 >= p1)
      // is lossless, narrowing (p2 < p1) drops the extra sub-microsecond digits.
      val srcNanos = nanoOfSecTruncator(p1)(789)
      val expectedNanos = nanoOfSecTruncator(p2)(srcNanos)
      checkEvaluation(
        cast(Literal.create(nanosVal(micros, srcNanos), TimestampNTZNanosType(p1)),
          TimestampNTZNanosType(p2)),
        nanosVal(micros, expectedNanos))
      // Narrowing floors toward the past for negative epochMicros (pre-1970): epochMicros stays
      // put and only the sub-microsecond digits are dropped.
      checkEvaluation(
        cast(Literal.create(nanosVal(preEpochMicros, srcNanos), TimestampNTZNanosType(p1)),
          TimestampNTZNanosType(p2)),
        nanosVal(preEpochMicros, expectedNanos))
      // Null input.
      checkEvaluation(
        cast(Literal.create(null, TimestampNTZNanosType(p1)), TimestampNTZNanosType(p2)), null)
    }
  }

  test("SPARK-57490: cast between timestamp_ltz nanos types of different precision") {
    // LTZ(p1) and LTZ(p2) share the same epoch-micros instant; no time zone conversion is
    // involved, only re-flooring of the sub-microsecond part to the target precision.
    val micros = instantToNanosVal(timestampLTZ(2020, 1, 1, 12, 30, 15, 123456000)).epochMicros
    val preEpochMicros =
      instantToNanosVal(timestampLTZ(1969, 12, 31, 23, 59, 59, 999999000)).epochMicros
    for {
      p1 <- TimestampLTZNanosType.MIN_PRECISION to TimestampLTZNanosType.MAX_PRECISION
      p2 <- TimestampLTZNanosType.MIN_PRECISION to TimestampLTZNanosType.MAX_PRECISION
    } {
      val srcNanos = nanoOfSecTruncator(p1)(789)
      val expectedNanos = nanoOfSecTruncator(p2)(srcNanos)
      checkEvaluation(
        cast(Literal.create(nanosVal(micros, srcNanos), TimestampLTZNanosType(p1)),
          TimestampLTZNanosType(p2), UTC_OPT),
        nanosVal(micros, expectedNanos))
      checkEvaluation(
        cast(Literal.create(nanosVal(preEpochMicros, srcNanos), TimestampLTZNanosType(p1)),
          TimestampLTZNanosType(p2), UTC_OPT),
        nanosVal(preEpochMicros, expectedNanos))
      checkEvaluation(
        cast(Literal.create(null, TimestampLTZNanosType(p1)), TimestampLTZNanosType(p2), UTC_OPT),
        null)
    }
  }

  test("cross-family nanos cast: timestamp_ltz to timestamp_ntz") {
    // LTZ(p) denotes an absolute instant; LTZ(p) -> NTZ(q) renders it as the wall-clock local
    // date-time observed in the session zone (mirroring the micro TIMESTAMP -> TIMESTAMP_NTZ
    // conversion on the epoch-micros part) and re-floors the sub-microsecond digits to q.
    Seq(UTC, LA).foreach { zone =>
      val zid = Option(zone.getId)
      val instants = Seq(
        timestampLTZ(2020, 1, 1, 12, 30, 15, 123456789),
        // Pre-epoch: epochMicros is negative, the sub-microsecond part stays in [0, 999].
        timestampLTZ(1969, 12, 31, 23, 59, 59, 999999789))
      instants.foreach { instant =>
        val srcMicros = instantToNanosVal(instant).epochMicros
        val ntzMicros = convertTz(srcMicros, UTC, zone)
        for {
          p <- TimestampLTZNanosType.MIN_PRECISION to TimestampLTZNanosType.MAX_PRECISION
          q <- TimestampNTZNanosType.MIN_PRECISION to TimestampNTZNanosType.MAX_PRECISION
        } {
          // The source already floors to p; the cross-family cast then floors to q, i.e. to
          // min(p, q). Only the wall-clock epoch-micros part shifts with the zone.
          val srcNanos = nanoOfSecTruncator(p)(789)
          val expectedNanos = nanoOfSecTruncator(q)(srcNanos)
          checkEvaluation(
            cast(Literal.create(nanosVal(srcMicros, srcNanos), TimestampLTZNanosType(p)),
              TimestampNTZNanosType(q), zid),
            nanosVal(ntzMicros, expectedNanos))
          checkEvaluation(
            cast(Literal.create(null, TimestampLTZNanosType(p)), TimestampNTZNanosType(q), zid),
            null)
        }
      }
      // Zone sensitivity (exercises needsTimeZone): in LA the wall-clock micros differ from UTC.
      if (zone == LA) {
        assert(convertTz(instantToNanosVal(instants.head).epochMicros, UTC, zone) !=
          instantToNanosVal(instants.head).epochMicros)
      }
    }
  }

  test("cross-family nanos cast: timestamp_ntz to timestamp_ltz") {
    // NTZ(q) denotes a wall-clock local date-time; NTZ(q) -> LTZ(p) interprets it in the session
    // zone to obtain the absolute instant (mirroring micro TIMESTAMP_NTZ -> TIMESTAMP on the
    // epoch-micros part) and re-floors the sub-microsecond digits to p.
    Seq(UTC, LA).foreach { zone =>
      val zid = Option(zone.getId)
      val localDateTimes = Seq(
        LocalDateTime.of(2020, 1, 1, 12, 30, 15, 123456789),
        LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999999789))
      localDateTimes.foreach { localDateTime =>
        val srcMicros = localDateTimeToNanosVal(localDateTime).epochMicros
        val ltzMicros = convertTz(srcMicros, zone, UTC)
        for {
          p <- TimestampLTZNanosType.MIN_PRECISION to TimestampLTZNanosType.MAX_PRECISION
          q <- TimestampNTZNanosType.MIN_PRECISION to TimestampNTZNanosType.MAX_PRECISION
        } {
          val srcNanos = nanoOfSecTruncator(q)(789)
          val expectedNanos = nanoOfSecTruncator(p)(srcNanos)
          checkEvaluation(
            cast(Literal.create(nanosVal(srcMicros, srcNanos), TimestampNTZNanosType(q)),
              TimestampLTZNanosType(p), zid),
            nanosVal(ltzMicros, expectedNanos))
          checkEvaluation(
            cast(Literal.create(null, TimestampNTZNanosType(q)), TimestampLTZNanosType(p), zid),
            null)
        }
      }
      if (zone == LA) {
        assert(convertTz(localDateTimeToNanosVal(localDateTimes.head).epochMicros, zone, UTC) !=
          localDateTimeToNanosVal(localDateTimes.head).epochMicros)
      }
    }
  }

  test("cross-family nanos cast: round-trip ltz -> ntz -> ltz preserves the instant") {
    // Round-tripping through the wall-clock NTZ form and back to LTZ in the same zone is the
    // identity at equal precision (no sub-microsecond digits are dropped).
    Seq(UTC, LA).foreach { zone =>
      val zid = Option(zone.getId)
      foreachNanosPrecision { p =>
        val src = nanosVal(
          instantToNanosVal(timestampLTZ(2020, 7, 1, 6, 15, 30, 123456789)).epochMicros,
          nanoOfSecTruncator(p)(789))
        checkEvaluation(
          cast(
            cast(Literal.create(src, TimestampLTZNanosType(p)), TimestampNTZNanosType(p), zid),
            TimestampLTZNanosType(p), zid),
          src)
      }
    }
  }

  test("cross-family nanos cast: DST gap and overlap resolve like the micro cast") {
    // The cross-family nanos casts reuse the same java.time resolver as the micro
    // TIMESTAMP <-> TIMESTAMP_NTZ casts (NTZ -> LTZ interprets the wall clock via
    // LocalDateTime.atZone; LTZ -> NTZ renders the instant via Instant.atZone). Exercise the LA
    // spring-forward gap (02:30 does not exist -> java.time shifts forward) and the fall-back
    // overlap (01:30 occurs twice -> earlier offset), asserting the nanos result matches the
    // corresponding micro cast on the epoch-micros part. The existing zone tests above use
    // non-transition instants, so this is the only place DST resolution is observable.
    val la = Option(LA.getId)
    Seq(
      LocalDateTime.of(2020, 3, 8, 2, 30, 0, 123456789),   // inside the PST -> PDT gap
      LocalDateTime.of(2020, 11, 1, 1, 30, 0, 123456789))  // inside the PDT -> PST overlap
    .foreach { ldt =>
      // NTZ stores the wall-clock fields as epoch-micros-at-UTC, exactly like micro TIMESTAMP_NTZ.
      val ntzMicros = localDateTimeToNanosVal(ldt).epochMicros
      // The expected LTZ instant is whatever the micro TIMESTAMP_NTZ -> TIMESTAMP cast produces;
      // for the gap this is the forward-shifted instant, for the overlap the earlier offset.
      val microLtz = evaluateWithoutCodegen(
        cast(Literal.create(ntzMicros, TimestampNTZType), TimestampType, la)).asInstanceOf[Long]
      // The reverse micro TIMESTAMP -> TIMESTAMP_NTZ of that instant (for the gap, the wall clock
      // is the shifted 03:30, not the original 02:30).
      val microNtz = evaluateWithoutCodegen(
        cast(Literal.create(microLtz, TimestampType), TimestampNTZType, la)).asInstanceOf[Long]
      for {
        p <- TimestampLTZNanosType.MIN_PRECISION to TimestampLTZNanosType.MAX_PRECISION
        q <- TimestampNTZNanosType.MIN_PRECISION to TimestampNTZNanosType.MAX_PRECISION
      } {
        // NTZ(q) -> LTZ(p): the epoch-micros part resolves DST exactly like the micro cast.
        val ntzToLtzSrc = nanoOfSecTruncator(q)(789)
        checkEvaluation(
          cast(Literal.create(nanosVal(ntzMicros, ntzToLtzSrc), TimestampNTZNanosType(q)),
            TimestampLTZNanosType(p), la),
          nanosVal(microLtz, nanoOfSecTruncator(p)(ntzToLtzSrc)))
        // LTZ(p) -> NTZ(q): rendering the resolved instant matches the micro cast too.
        val ltzToNtzSrc = nanoOfSecTruncator(p)(789)
        checkEvaluation(
          cast(Literal.create(nanosVal(microLtz, ltzToNtzSrc), TimestampLTZNanosType(p)),
            TimestampNTZNanosType(q), la),
          nanosVal(microNtz, nanoOfSecTruncator(q)(ltzToNtzSrc)))
      }
    }
  }

  test("cross-family nanos cast: micro family member (precision 6) to/from nanos") {
    // The precision-6 micro family members are TIMESTAMP_LTZ(6) = TIMESTAMP and
    // TIMESTAMP_NTZ(6) = TIMESTAMP_NTZ. Casting them across families reinterprets the value against
    // the session zone (mirroring the all-micro TIMESTAMP <-> TIMESTAMP_NTZ conversion); micro
    // targets carry a zero sub-microsecond part and micro sources contribute none.
    Seq(UTC, LA).foreach { zone =>
      val zid = Option(zone.getId)
      // Micro LTZ instant (sub-micro digits are not representable in the micro type).
      val ltzMicros = instantToMicros(timestampLTZ(2020, 1, 1, 12, 30, 15, 123456000))
      val ntzMicrosForLtz = convertTz(ltzMicros, UTC, zone)
      // Micro NTZ wall-clock value.
      val ntzMicros =
        localDateTimeToNanosVal(LocalDateTime.of(2020, 1, 1, 12, 30, 15, 123456000)).epochMicros
      val ltzMicrosForNtz = convertTz(ntzMicros, zone, UTC)
      foreachNanosPrecision { p =>
        // TIMESTAMP (LTZ(6)) -> TIMESTAMP_NTZ(p): wall clock in the session zone, sub-micro = 0.
        checkEvaluation(
          cast(Literal.create(ltzMicros, TimestampType), TimestampNTZNanosType(p), zid),
          nanosVal(ntzMicrosForLtz, 0))
        // TIMESTAMP_NTZ (NTZ(6)) -> TIMESTAMP_LTZ(p): instant of the wall clock, sub-micro = 0.
        checkEvaluation(
          cast(Literal.create(ntzMicros, TimestampNTZType), TimestampLTZNanosType(p), zid),
          nanosVal(ltzMicrosForNtz, 0))
        // TIMESTAMP_NTZ(p) -> TIMESTAMP (LTZ(6)): drops the sub-microsecond digits before the zone
        // reinterpretation. A non-zero nanosWithinMicro on the source proves the truncation.
        checkEvaluation(
          cast(Literal.create(nanosVal(ntzMicros, nanoOfSecTruncator(p)(789)),
            TimestampNTZNanosType(p)), TimestampType, zid),
          convertTz(ntzMicros, zone, UTC))
        // TIMESTAMP_LTZ(p) -> TIMESTAMP_NTZ (NTZ(6)): drops the sub-microsecond digits likewise.
        checkEvaluation(
          cast(Literal.create(nanosVal(ltzMicros, nanoOfSecTruncator(p)(789)),
            TimestampLTZNanosType(p)), TimestampNTZType, zid),
          convertTz(ltzMicros, UTC, zone))
        // Null input in all four directions.
        checkEvaluation(
          cast(Literal.create(null, TimestampType), TimestampNTZNanosType(p), zid), null)
        checkEvaluation(
          cast(Literal.create(null, TimestampNTZType), TimestampLTZNanosType(p), zid), null)
        checkEvaluation(
          cast(Literal.create(null, TimestampNTZNanosType(p)), TimestampType, zid), null)
        checkEvaluation(
          cast(Literal.create(null, TimestampLTZNanosType(p)), TimestampNTZType, zid), null)
      }
    }
  }

  test("SPARK-57838: cast nanosecond timestamps at the range boundaries") {
    // The calendar range, the int64 epoch-nanosecond limits of Parquet/Avro and the
    // epoch-microsecond (Long) limits. Years beyond 9999 are accepted, as for the micro types.
    Seq(
      "0001-01-01 00:00:00" -> nanosVal(-62135596800000000L, 0),
      "9999-12-31 23:59:59.999999999" -> nanosVal(253402300799999999L, 999),
      "+10000-01-01 00:00:00.000000001" -> nanosVal(253402300800000000L, 1),
      "1677-09-21 00:12:43.145224192" -> nanosVal(-9223372036854776L, 192),
      "2262-04-11 23:47:16.854775807" -> nanosVal(9223372036854775L, 807),
      "-290308-12-21 19:59:05.224192" -> nanosVal(Long.MinValue, 0),
      "+294247-01-10 04:00:54.775807999" -> nanosVal(Long.MaxValue, 999)).foreach {
      case (str, v) =>
        checkEvaluation(cast(Literal(str), TimestampNTZNanosType(9)), v)
        checkEvaluation(cast(Literal(s"${str}Z"), TimestampLTZNanosType(9), UTC_OPT), v)
        checkEvaluation(cast(Literal.create(v, TimestampNTZNanosType(9)), StringType), str)
        checkEvaluation(
          cast(Literal.create(v, TimestampLTZNanosType(9)), StringType, UTC_OPT), str)
        // To and from the micro type keeps the epoch-microseconds part.
        checkEvaluation(
          cast(Literal.create(v, TimestampNTZNanosType(9)), TimestampNTZType), v.epochMicros)
        checkEvaluation(
          cast(Literal.create(v.epochMicros, TimestampNTZType), TimestampNTZNanosType(9)),
          nanosVal(v.epochMicros, 0))
    }
  }

  test("SPARK-57323: cast between date and timestamp_ntz with nanosecond precision") {
    // NTZ casts use a fixed UTC wall-clock grid, independent of the session time zone.
    val date = LocalDate.of(2020, 1, 1)
    val days = localDateToDays(date)
    val midnightUtcMicros = daysToMicros(days, UTC)
    foreachNanosPrecision { precision =>
      // DATE -> TIMESTAMP_NTZ(p): midnight UTC with a zero sub-microsecond part.
      checkEvaluation(
        cast(Literal.create(date, DateType), TimestampNTZNanosType(precision)),
        TimestampNanosVal.fromParts(midnightUtcMicros, 0.toShort))
      // TIMESTAMP_NTZ(p) -> DATE: drops the time-of-day and the sub-microsecond digits.
      val noon = localDateTimeToNanosVal(LocalDateTime.of(2020, 1, 1, 12, 30, 15, 123456789))
      checkEvaluation(
        cast(Literal.create(noon, TimestampNTZNanosType(precision)), DateType),
        days)
      // Round-trip DATE -> NTZ(p) -> DATE is the identity (NTZ(p) starts the day at midnight).
      checkEvaluation(
        cast(cast(Literal.create(date, DateType), TimestampNTZNanosType(precision)), DateType),
        days)
      // Null input in both directions.
      checkEvaluation(
        cast(Literal.create(null, DateType), TimestampNTZNanosType(precision)), null)
      checkEvaluation(
        cast(Literal.create(null, TimestampNTZNanosType(precision)), DateType), null)
    }
  }

  test("SPARK-57323: cast between date and timestamp_ltz with nanosecond precision") {
    // LTZ casts resolve the calendar date / midnight instant in the session time zone.
    val date = LocalDate.of(2020, 1, 1)
    val days = localDateToDays(date)
    foreachNanosPrecision { precision =>
      // DATE -> TIMESTAMP_LTZ(p): midnight of the date in the session zone, sub-micro part = 0.
      checkEvaluation(
        cast(Literal.create(date, DateType), TimestampLTZNanosType(precision), UTC_OPT),
        TimestampNanosVal.fromParts(daysToMicros(days, UTC), 0.toShort))
      // TIMESTAMP_LTZ(p) -> DATE: calendar date in the session zone; the time-of-day and the
      // sub-microsecond digits are dropped.
      val noon = instantToNanosVal(timestampLTZ(2020, 1, 1, 12, 30, 15, 123456789))
      checkEvaluation(
        cast(Literal.create(noon, TimestampLTZNanosType(precision)), DateType, UTC_OPT),
        days)
      // Round-trip DATE -> LTZ(p) -> DATE in the same zone is the identity.
      checkEvaluation(
        cast(
          cast(Literal.create(date, DateType), TimestampLTZNanosType(precision), UTC_OPT),
          DateType, UTC_OPT),
        days)
      // Zone sensitivity (exercises needsTimeZone): the same date maps to a later UTC instant in
      // a western zone, since local midnight in LA occurs after midnight UTC.
      assert(daysToMicros(days, LA) != daysToMicros(days, UTC))
      checkEvaluation(
        cast(Literal.create(date, DateType), TimestampLTZNanosType(precision), Option(LA.getId)),
        TimestampNanosVal.fromParts(daysToMicros(days, LA), 0.toShort))
      // Null input in both directions.
      checkEvaluation(
        cast(Literal.create(null, DateType), TimestampLTZNanosType(precision), UTC_OPT), null)
      checkEvaluation(
        cast(Literal.create(null, TimestampLTZNanosType(precision)), DateType, UTC_OPT), null)
    }
  }

  test("SPARK-57323: cast date <-> nanos timestamp nested in complex types") {
    // DATE <-> nanos casts recurse element-wise through array / map / struct, exactly like the
    // microsecond DATE <-> TIMESTAMP casts. NTZ uses the fixed UTC grid (zone-independent), so the
    // nested literals are built from their external java.time forms (LocalDate / LocalDateTime).
    val date = LocalDate.of(2020, 1, 1)        // external form of a DATE value
    val midnight = LocalDateTime.of(2020, 1, 1, 0, 0)   // DATE -> NTZ(p): midnight, sub-micro = 0
    val noon = LocalDateTime.of(2020, 1, 1, 12, 30, 15, 123456789)   // NTZ(p) -> DATE drops these
    foreachNanosPrecision { p =>
      val ntz = TimestampNTZNanosType(p)
      // ARRAY<DATE> -> ARRAY<nanos(p)> and ARRAY<nanos(p)> -> ARRAY<DATE>.
      checkEvaluation(
        cast(Literal.create(Seq(date), ArrayType(DateType)), ArrayType(ntz)),
        Literal.create(Seq(midnight), ArrayType(ntz)).value)
      checkEvaluation(
        cast(Literal.create(Seq(noon), ArrayType(ntz)), ArrayType(DateType)),
        Literal.create(Seq(date), ArrayType(DateType)).value)
      // MAP<STRING, nanos(p)> -> MAP<STRING, DATE> exercises the value side.
      checkEvaluation(
        cast(
          Literal.create(Map("k" -> noon), MapType(StringType, ntz)),
          MapType(StringType, DateType)),
        Literal.create(Map("k" -> date), MapType(StringType, DateType)).value)
      // MAP<nanos(p), STRING> -> MAP<DATE, STRING> exercises the key side.
      checkEvaluation(
        cast(
          Literal.create(Map(noon -> "v"), MapType(ntz, StringType)),
          MapType(DateType, StringType)),
        Literal.create(Map(date -> "v"), MapType(DateType, StringType)).value)
      // STRUCT<f: DATE> -> STRUCT<f: nanos(p)> exercises a struct field.
      checkEvaluation(
        cast(
          Literal.create(Row(date), new StructType().add("f", DateType)),
          new StructType().add("f", ntz)),
        Literal.create(Row(midnight), new StructType().add("f", ntz)).value)
    }
  }

  test("SPARK-35112: Cast string to day-time interval") {
    checkEvaluation(cast(Literal.create("0 0:0:0"), DayTimeIntervalType()), 0L)
    checkEvaluation(cast(Literal.create(" interval '0 0:0:0' Day TO second   "),
      DayTimeIntervalType()), 0L)
    checkEvaluation(cast(Literal.create("INTERVAL '1 2:03:04' DAY TO SECOND"),
      DayTimeIntervalType()), 93784000000L)
    checkEvaluation(cast(Literal.create("INTERVAL '1 03:04:00' DAY TO SECOND"),
      DayTimeIntervalType()), 97440000000L)
    checkEvaluation(cast(Literal.create("INTERVAL '1 03:04:00.0000' DAY TO SECOND"),
      DayTimeIntervalType()), 97440000000L)
    checkEvaluation(cast(Literal.create("1 2:03:04"), DayTimeIntervalType()), 93784000000L)
    checkEvaluation(cast(Literal.create("INTERVAL '-10 2:03:04' DAY TO SECOND"),
      DayTimeIntervalType()), -871384000000L)
    checkEvaluation(cast(Literal.create("-10 2:03:04"), DayTimeIntervalType()), -871384000000L)
    checkEvaluation(cast(Literal.create("-106751991 04:00:54.775808"), DayTimeIntervalType()),
      Long.MinValue)
    checkEvaluation(cast(Literal.create("106751991 04:00:54.775807"), DayTimeIntervalType()),
      Long.MaxValue)

    Seq("-106751991 04:00:54.775808", "106751991 04:00:54.775807").foreach { interval =>
      val ansiInterval = s"INTERVAL '$interval' DAY TO SECOND"
      checkEvaluation(
        cast(cast(Literal.create(interval), DayTimeIntervalType()), StringType), ansiInterval)
      checkEvaluation(cast(cast(Literal.create(ansiInterval),
        DayTimeIntervalType()), StringType), ansiInterval)
    }

    Seq("INTERVAL '-106751991 04:00:54.775809' DAY TO SECOND",
      "INTERVAL '106751991 04:00:54.775808' DAY TO SECOND").foreach { interval =>
      checkExceptionInExpression[ArithmeticException](
        cast(Literal.create(interval), DayTimeIntervalType()),
        "long overflow")
    }

    Seq(Byte.MaxValue, Short.MaxValue, Int.MaxValue, Long.MaxValue, Long.MinValue + 1,
      Long.MinValue).foreach { duration =>
      val interval = Literal.create(
        Duration.of(duration, ChronoUnit.MICROS),
        DayTimeIntervalType())
      checkEvaluation(cast(cast(interval, StringType), DayTimeIntervalType()), duration)
    }
  }

  test("SPARK-35111: Cast string to year-month interval") {
    checkEvaluation(cast(Literal.create("INTERVAL '1-0' YEAR TO MONTH"),
      YearMonthIntervalType()), 12)
    checkEvaluation(cast(Literal.create("INTERVAL '-1-0' YEAR TO MONTH"),
      YearMonthIntervalType()), -12)
    checkEvaluation(cast(Literal.create("INTERVAL -'-1-0' YEAR TO MONTH"),
      YearMonthIntervalType()), 12)
    checkEvaluation(cast(Literal.create("INTERVAL +'-1-0' YEAR TO MONTH"),
      YearMonthIntervalType()), -12)
    checkEvaluation(cast(Literal.create("INTERVAL +'+1-0' YEAR TO MONTH"),
      YearMonthIntervalType()), 12)
    checkEvaluation(cast(Literal.create("INTERVAL +'1-0' YEAR TO MONTH"),
      YearMonthIntervalType()), 12)
    checkEvaluation(cast(Literal.create(" interval +'1-0' YEAR  TO MONTH "),
      YearMonthIntervalType()), 12)
    checkEvaluation(cast(Literal.create(" -1-0 "), YearMonthIntervalType()), -12)
    checkEvaluation(cast(Literal.create("-1-0"), YearMonthIntervalType()), -12)
    checkEvaluation(cast(Literal.create(null, StringType), YearMonthIntervalType()), null)

    Seq("0-0", "10-1", "-178956970-7", "178956970-7", "-178956970-8").foreach { interval =>
      val ansiInterval = s"INTERVAL '$interval' YEAR TO MONTH"
      checkEvaluation(
        cast(cast(Literal.create(interval), YearMonthIntervalType()), StringType), ansiInterval)
      checkEvaluation(cast(cast(Literal.create(ansiInterval),
        YearMonthIntervalType()), StringType), ansiInterval)
    }

    Seq("INTERVAL '-178956970-9' YEAR TO MONTH", "INTERVAL '178956970-8' YEAR TO MONTH")
      .foreach { interval =>
        checkErrorInExpression[SparkIllegalArgumentException](
          cast(Literal.create(interval), YearMonthIntervalType()),
          "INVALID_INTERVAL_FORMAT.INTERVAL_PARSING",
          Map(
            "interval" -> "year-month",
            "input" -> interval))
      }

    Seq(Byte.MaxValue, Short.MaxValue, Int.MaxValue, Int.MinValue + 1, Int.MinValue)
      .foreach { period =>
        val interval = Literal.create(Period.ofMonths(period), YearMonthIntervalType())
        checkEvaluation(cast(cast(interval, StringType), YearMonthIntervalType()), period)
      }
  }

  test("SPARK-35820: Support cast DayTimeIntervalType in different fields") {
    val duration = Duration.ofSeconds(12345678L, 123456789)
    Seq((DayTimeIntervalType(DAY, DAY), 12268800000000L, -12268800000000L),
      (DayTimeIntervalType(DAY, HOUR), 12344400000000L, -12344400000000L),
      (DayTimeIntervalType(DAY, MINUTE), 12345660000000L, -12345660000000L),
      (DayTimeIntervalType(DAY, SECOND), 12345678123456L, -12345678123457L),
      (DayTimeIntervalType(HOUR, HOUR), 12344400000000L, -12344400000000L),
      (DayTimeIntervalType(HOUR, MINUTE), 12345660000000L, -12345660000000L),
      (DayTimeIntervalType(HOUR, SECOND), 12345678123456L, -12345678123457L),
      (DayTimeIntervalType(MINUTE, MINUTE), 12345660000000L, -12345660000000L),
      (DayTimeIntervalType(MINUTE, SECOND), 12345678123456L, -12345678123457L),
      (DayTimeIntervalType(SECOND, SECOND), 12345678123456L, -12345678123457L))
      .foreach { case (dt, positive, negative) =>
        checkEvaluation(
          cast(Literal.create(duration, DayTimeIntervalType(DAY, SECOND)), dt), positive)
        checkEvaluation(
          cast(Literal.create(duration.negated(), DayTimeIntervalType(DAY, SECOND)), dt), negative)
      }
  }

  test("SPARK-35819: Support cast YearMonthIntervalType in different fields") {
    val ym = cast(Literal.create("1-1"), YearMonthIntervalType(YEAR, MONTH))
    Seq(YearMonthIntervalType(YEAR) -> 12,
      YearMonthIntervalType(YEAR, MONTH) -> 13,
      YearMonthIntervalType(MONTH) -> 13)
      .foreach { case (dt, value) =>
        checkEvaluation(cast(ym, dt), value)
      }
  }

  test("SPARK-35768: Take into account year-month interval fields in cast") {
    Seq(("1-1", YearMonthIntervalType(YEAR, MONTH), 13),
      ("-1-1", YearMonthIntervalType(YEAR, MONTH), -13))
      .foreach { case (str, dataType, ym) =>
        checkEvaluation(cast(Literal.create(str), dataType), ym)
        checkEvaluation(cast(Literal.create(s"INTERVAL '$str' YEAR TO MONTH"), dataType), ym)
        checkEvaluation(cast(Literal.create(s"INTERVAL -'$str' YEAR TO MONTH"), dataType), -ym)
      }

    Seq(("13", YearMonthIntervalType(YEAR), 13 * 12),
      ("13", YearMonthIntervalType(MONTH), 13),
      ("-13", YearMonthIntervalType(YEAR), -13 * 12),
      ("-13", YearMonthIntervalType(MONTH), -13))
      .foreach { case (str, dataType, value) =>
        checkEvaluation(cast(Literal.create(str), dataType), value)
        if (dataType == YearMonthIntervalType(YEAR)) {
          checkEvaluation(cast(Literal.create(s"INTERVAL '$str' YEAR"), dataType), value)
          checkEvaluation(cast(Literal.create(s"INTERVAL '$str' year"), dataType), value)
        } else {
          checkEvaluation(cast(Literal.create(s"INTERVAL '$str' MONTH"), dataType), value)
          checkEvaluation(cast(Literal.create(s"INTERVAL '$str' month"), dataType), value)
        }
      }

    Seq("INTERVAL '1-1' YEAR", "INTERVAL '1-1' MONTH").foreach { interval =>
      val dataType = YearMonthIntervalType()
      checkErrorInExpression[SparkIllegalArgumentException](
        cast(Literal.create(interval), dataType),
        "INVALID_INTERVAL_FORMAT.UNMATCHED_FORMAT_STRING",
        Map(
          "typeName" -> "interval year to month",
          "intervalStr" -> "year-month",
          "supportedFormat" -> "`[+|-]y-m`, `INTERVAL [+|-]'[+|-]y-m' YEAR TO MONTH`",
          "input" -> interval)
      )
    }
    Seq(("1", YearMonthIntervalType(YEAR, MONTH)),
      ("1", YearMonthIntervalType(YEAR, MONTH)),
      ("1-1", YearMonthIntervalType(YEAR)),
      ("1-1", YearMonthIntervalType(MONTH)),
      ("INTERVAL '1-1' YEAR TO MONTH", YearMonthIntervalType(YEAR)),
      ("INTERVAL '1-1' YEAR TO MONTH", YearMonthIntervalType(MONTH)),
      ("INTERVAL '1' YEAR", YearMonthIntervalType(YEAR, MONTH)),
      ("INTERVAL '1' YEAR", YearMonthIntervalType(MONTH)),
      ("INTERVAL '1' MONTH", YearMonthIntervalType(YEAR)),
      ("INTERVAL '1' MONTH", YearMonthIntervalType(YEAR, MONTH)))
      .foreach { case (interval, dataType) =>
        checkErrorInExpression[SparkIllegalArgumentException](
          cast(Literal.create(interval), dataType),
          "INVALID_INTERVAL_FORMAT.UNMATCHED_FORMAT_STRING",
          Map(
            "typeName" -> dataType.typeName,
            "intervalStr" -> "year-month",
            "supportedFormat" ->
              IntervalUtils.supportedFormat(("year-month", dataType.startField, dataType.endField))
                .map(format => s"`$format`").mkString(", "),
            "input" -> interval))
      }
  }

  test("SPARK-35735: Take into account day-time interval fields in cast") {
    def typeName(dataType: DayTimeIntervalType): String = {
      if (dataType.startField == dataType.endField) {
        DayTimeIntervalType.fieldToString(dataType.startField).toUpperCase(Locale.ROOT)
      } else {
        s"${DayTimeIntervalType.fieldToString(dataType.startField)} TO " +
          s"${DayTimeIntervalType.fieldToString(dataType.endField)}".toUpperCase(Locale.ROOT)
      }
    }

    Seq(("1", DayTimeIntervalType(DAY, DAY), (86400) * MICROS_PER_SECOND),
      ("-1", DayTimeIntervalType(DAY, DAY), -(86400) * MICROS_PER_SECOND),
      ("1 01", DayTimeIntervalType(DAY, HOUR), (86400 + 3600) * MICROS_PER_SECOND),
      ("-1 01", DayTimeIntervalType(DAY, HOUR), -(86400 + 3600) * MICROS_PER_SECOND),
      ("1 01:01", DayTimeIntervalType(DAY, MINUTE), (86400 + 3600 + 60) * MICROS_PER_SECOND),
      ("-1 01:01", DayTimeIntervalType(DAY, MINUTE), -(86400 + 3600 + 60) * MICROS_PER_SECOND),
      ("1 01:01:01.12345", DayTimeIntervalType(DAY, SECOND),
        ((86400 + 3600 + 60 + 1.12345) * MICROS_PER_SECOND).toLong),
      ("-1 01:01:01.12345", DayTimeIntervalType(DAY, SECOND),
        (-(86400 + 3600 + 60 + 1.12345) * MICROS_PER_SECOND).toLong),

      ("01", DayTimeIntervalType(HOUR, HOUR), (3600) * MICROS_PER_SECOND),
      ("-01", DayTimeIntervalType(HOUR, HOUR), -(3600) * MICROS_PER_SECOND),
      ("01:01", DayTimeIntervalType(HOUR, MINUTE), (3600 + 60) * MICROS_PER_SECOND),
      ("-01:01", DayTimeIntervalType(HOUR, MINUTE), -(3600 + 60) * MICROS_PER_SECOND),
      ("01:01:01.12345", DayTimeIntervalType(HOUR, SECOND),
        ((3600 + 60 + 1.12345) * MICROS_PER_SECOND).toLong),
      ("-01:01:01.12345", DayTimeIntervalType(HOUR, SECOND),
        (-(3600 + 60 + 1.12345) * MICROS_PER_SECOND).toLong),

      ("01", DayTimeIntervalType(MINUTE, MINUTE), (60) * MICROS_PER_SECOND),
      ("-01", DayTimeIntervalType(MINUTE, MINUTE), -(60) * MICROS_PER_SECOND),
      ("01:01", DayTimeIntervalType(MINUTE, SECOND), ((60 + 1) * MICROS_PER_SECOND)),
      ("01:01.12345", DayTimeIntervalType(MINUTE, SECOND),
        ((60 + 1.12345) * MICROS_PER_SECOND).toLong),
      ("-01:01.12345", DayTimeIntervalType(MINUTE, SECOND),
        (-(60 + 1.12345) * MICROS_PER_SECOND).toLong),

      ("01.12345", DayTimeIntervalType(SECOND, SECOND), ((1.12345) * MICROS_PER_SECOND).toLong),
      ("-01.12345", DayTimeIntervalType(SECOND, SECOND), (-(1.12345) * MICROS_PER_SECOND).toLong))
      .foreach { case (str, dataType, dt) =>
        checkEvaluation(cast(Literal.create(str), dataType), dt)
        checkEvaluation(
          cast(Literal.create(s"INTERVAL '$str' ${typeName(dataType)}"), dataType), dt)
        checkEvaluation(
          cast(Literal.create(s"INTERVAL -'$str' ${typeName(dataType)}"), dataType), -dt)
      }

    // Check max value
    Seq(("INTERVAL '106751991' DAY", DayTimeIntervalType(DAY), 106751991L * MICROS_PER_DAY),
      ("INTERVAL '106751991 04' DAY TO HOUR", DayTimeIntervalType(DAY, HOUR), 9223372036800000000L),
      ("INTERVAL '106751991 04:00' DAY TO MINUTE",
        DayTimeIntervalType(DAY, MINUTE), 9223372036800000000L),
      ("INTERVAL '106751991 04:00:54.775807' DAY TO SECOND", DayTimeIntervalType(), Long.MaxValue),
      ("INTERVAL '2562047788' HOUR", DayTimeIntervalType(HOUR), 9223372036800000000L),
      ("INTERVAL '2562047788:00' HOUR TO MINUTE",
        DayTimeIntervalType(HOUR, MINUTE), 9223372036800000000L),
      ("INTERVAL '2562047788:00:54.775807' HOUR TO SECOND",
        DayTimeIntervalType(HOUR, SECOND), Long.MaxValue),
      ("INTERVAL '153722867280' MINUTE", DayTimeIntervalType(MINUTE), 9223372036800000000L),
      ("INTERVAL '153722867280:54.775807' MINUTE TO SECOND",
        DayTimeIntervalType(MINUTE, SECOND), Long.MaxValue),
      ("INTERVAL '9223372036854.775807' SECOND", DayTimeIntervalType(SECOND), Long.MaxValue))
      .foreach { case (interval, dataType, dt) =>
        checkEvaluation(cast(Literal.create(interval), dataType), dt)
        checkEvaluation(cast(Literal.create(interval.toLowerCase(Locale.ROOT)), dataType), dt)
      }

    Seq(("INTERVAL '-106751991' DAY", DayTimeIntervalType(DAY), -106751991L * MICROS_PER_DAY),
      ("INTERVAL '-106751991 04' DAY TO HOUR",
        DayTimeIntervalType(DAY, HOUR), -9223372036800000000L),
      ("INTERVAL '-106751991 04:00' DAY TO MINUTE",
        DayTimeIntervalType(DAY, MINUTE), -9223372036800000000L),
      ("INTERVAL '-106751991 04:00:54.775808' DAY TO SECOND", DayTimeIntervalType(), Long.MinValue),
      ("INTERVAL '-2562047788' HOUR", DayTimeIntervalType(HOUR), -9223372036800000000L),
      ("INTERVAL '-2562047788:00' HOUR TO MINUTE",
        DayTimeIntervalType(HOUR, MINUTE), -9223372036800000000L),
      ("INTERVAL '-2562047788:00:54.775808' HOUR TO SECOND",
        DayTimeIntervalType(HOUR, SECOND), Long.MinValue),
      ("INTERVAL '-153722867280' MINUTE", DayTimeIntervalType(MINUTE), -9223372036800000000L),
      ("INTERVAL '-153722867280:54.775808' MINUTE TO SECOND",
        DayTimeIntervalType(MINUTE, SECOND), Long.MinValue),
      ("INTERVAL '-9223372036854.775808' SECOND", DayTimeIntervalType(SECOND), Long.MinValue))
      .foreach { case (interval, dataType, dt) =>
        checkEvaluation(cast(Literal.create(interval), dataType), dt)
      }

    Seq(
      ("INTERVAL '1 01:01:01.12345' DAY TO SECOND", DayTimeIntervalType(DAY, HOUR)),
      ("INTERVAL '1 01:01:01.12345' DAY TO HOUR", DayTimeIntervalType(DAY, SECOND)),
      ("INTERVAL '1 01:01:01.12345' DAY TO MINUTE", DayTimeIntervalType(DAY, MINUTE)),
      ("1 01:01:01.12345", DayTimeIntervalType(DAY, DAY)),
      ("1 01:01:01.12345", DayTimeIntervalType(DAY, HOUR)),
      ("1 01:01:01.12345", DayTimeIntervalType(DAY, MINUTE)),

      ("INTERVAL '01:01:01.12345' HOUR TO SECOND", DayTimeIntervalType(DAY, HOUR)),
      ("INTERVAL '01:01:01.12345' HOUR TO HOUR", DayTimeIntervalType(DAY, SECOND)),
      ("INTERVAL '01:01:01.12345' HOUR TO MINUTE", DayTimeIntervalType(DAY, MINUTE)),
      ("01:01:01.12345", DayTimeIntervalType(DAY, DAY)),
      ("01:01:01.12345", DayTimeIntervalType(HOUR, HOUR)),
      ("01:01:01.12345", DayTimeIntervalType(DAY, MINUTE)),
      ("INTERVAL '1.23' DAY", DayTimeIntervalType(DAY)),
      ("INTERVAL '1.23' HOUR", DayTimeIntervalType(HOUR)),
      ("INTERVAL '1.23' MINUTE", DayTimeIntervalType(MINUTE)),
      ("INTERVAL '1.23' SECOND", DayTimeIntervalType(MINUTE)),
      ("1.23", DayTimeIntervalType(DAY)),
      ("1.23", DayTimeIntervalType(HOUR)),
      ("1.23", DayTimeIntervalType(MINUTE)),
      ("1.23", DayTimeIntervalType(MINUTE)))
      .foreach { case (interval, dataType) =>
        checkErrorInExpression[SparkIllegalArgumentException](
          cast(Literal.create(interval), dataType),
          "INVALID_INTERVAL_FORMAT.UNMATCHED_FORMAT_STRING_WITH_NOTICE",
          Map("intervalStr" -> "day-time",
            "typeName" -> dataType.typeName,
            "input" -> interval,
            "supportedFormat" ->
              IntervalUtils.supportedFormat(("day-time", dataType.startField, dataType.endField))
                .map(format => s"`$format`").mkString(", "))
        )
      }

    // Check first field outof bound
    Seq(("INTERVAL '1067519911' DAY", DayTimeIntervalType(DAY)),
      ("INTERVAL '10675199111 04' DAY TO HOUR", DayTimeIntervalType(DAY, HOUR)),
      ("INTERVAL '1067519911 04:00' DAY TO MINUTE", DayTimeIntervalType(DAY, MINUTE)),
      ("INTERVAL '1067519911 04:00:54.775807' DAY TO SECOND", DayTimeIntervalType()),
      ("INTERVAL '25620477881' HOUR", DayTimeIntervalType(HOUR)),
      ("INTERVAL '25620477881:00' HOUR TO MINUTE", DayTimeIntervalType(HOUR, MINUTE)),
      ("INTERVAL '25620477881:00:54.775807' HOUR TO SECOND", DayTimeIntervalType(HOUR, SECOND)),
      ("INTERVAL '1537228672801' MINUTE", DayTimeIntervalType(MINUTE)),
      ("INTERVAL '1537228672801:54.7757' MINUTE TO SECOND", DayTimeIntervalType(MINUTE, SECOND)),
      ("INTERVAL '92233720368541.775807' SECOND", DayTimeIntervalType(SECOND)))
      .foreach { case (interval, dataType) =>
        checkErrorInExpression[SparkIllegalArgumentException](
          cast(Literal.create(interval), dataType),
          "INVALID_INTERVAL_FORMAT.UNMATCHED_FORMAT_STRING_WITH_NOTICE",
          Map("intervalStr" -> "day-time",
            "typeName" -> dataType.typeName,
            "input" -> interval,
            "supportedFormat" ->
              IntervalUtils.supportedFormat(("day-time", dataType.startField, dataType.endField))
                .map(format => s"`$format`").mkString(", ")))
      }
  }

  test("SPARK-60119: cast string with a huge negative exponent to decimal") {
    Seq("1e-2147483647", "-1e-2147483647", "1e-100000000", "0e-2147483647").foreach { str =>
      checkEvaluation(cast(str, DecimalType(10, 2)), Decimal("0.00"))
    }
  }

  test("cast ANSI intervals to/from decimals") {
    Seq(
      (Duration.ZERO, DayTimeIntervalType(DAY), DecimalType(10, 3)) -> Decimal(0, 10, 3),
      (Duration.ofHours(-1), DayTimeIntervalType(HOUR), DecimalType(10, 1)) -> Decimal(-10, 10, 1),
      (Duration.ofMinutes(1), DayTimeIntervalType(MINUTE), DecimalType(8, 2)) -> Decimal(100, 8, 2),
      (Duration.ofSeconds(59), DayTimeIntervalType(SECOND), DecimalType(6, 0)) -> Decimal(59, 6, 0),
      (Duration.ofSeconds(-60).minusMillis(1), DayTimeIntervalType(SECOND),
        DecimalType(10, 3)) -> Decimal(-60.001, 10, 3),
      (Duration.ZERO, DayTimeIntervalType(DAY, SECOND), DecimalType(10, 6)) -> Decimal(0, 10, 6),
      (Duration.ofHours(-23).minusMinutes(59).minusSeconds(59).minusNanos(123456000),
        DayTimeIntervalType(HOUR, SECOND), DecimalType(18, 6)) -> Decimal(-86399.123456, 18, 6),
      (Period.ZERO, YearMonthIntervalType(YEAR), DecimalType(5, 2)) -> Decimal(0, 5, 2),
      (Period.ofMonths(-1), YearMonthIntervalType(MONTH),
        DecimalType(8, 0)) -> Decimal(-1, 8, 0),
      (Period.ofYears(-1).minusMonths(1), YearMonthIntervalType(YEAR, MONTH),
        DecimalType(8, 3)) -> Decimal(-13000, 8, 3)
    ).foreach { case ((duration, intervalType, targetType), expected) =>
      checkEvaluation(
        Cast(Literal.create(duration, intervalType), targetType),
        expected)
      checkEvaluation(
        Cast(Literal.create(expected, targetType), intervalType),
        duration)
    }

    dayTimeIntervalTypes.foreach { it =>
      checkConsistencyBetweenInterpretedAndCodegenAllowingException((child: Expression) =>
        Cast(child, DecimalType.USER_DEFAULT), it)
      checkConsistencyBetweenInterpretedAndCodegenAllowingException((child: Expression) =>
        Cast(child, it), DecimalType.USER_DEFAULT)
    }

    yearMonthIntervalTypes.foreach { it =>
      checkConsistencyBetweenInterpretedAndCodegenAllowingException((child: Expression) =>
        Cast(child, DecimalType.USER_DEFAULT), it)
      checkConsistencyBetweenInterpretedAndCodegenAllowingException((child: Expression) =>
        Cast(child, it), DecimalType.USER_DEFAULT)
    }
  }

  test("exact decimal to timestamp and ANSI interval casts for 33 to 38 digit decimals") {
    // A decimal built from java.math.BigDecimal, as values read from data are, has Scala's
    // default 34-digit math context, which used to round the product before HALF_UP. That can
    // change the result from 33 digits for DAY, HOUR and YEAR, from 34 for MINUTE, and from 35
    // for SECOND and TIMESTAMP.
    def dec(value: String): Literal = Literal(Decimal(new java.math.BigDecimal(value)))
    def micros(value: Long): Duration = Duration.of(value, ChronoUnit.MICROS)

    // 33 digits: the exact products are 8639999999999999982.4999..., 10000000000007.4999...
    // microseconds and 1000000001.4999... months.
    checkEvaluation(cast(dec("99999999.9999999997974537037037037"), DayTimeIntervalType(DAY)),
      micros(8639999999999999982L))
    checkEvaluation(cast(dec("2777.77777777986111111111111111111"), DayTimeIntervalType(HOUR)),
      micros(10000000000007L))
    checkEvaluation(cast(dec("83333333.4583333333333333333333333"), YearMonthIntervalType(YEAR)),
      Period.ofMonths(1000000001))

    // MINUTE, 34 digits and negative: the exact product is -100000001.4999...96 microseconds,
    // while the 34-digit one was -100000001.5, which HALF_UP rounded to -100000002.
    checkEvaluation(
      cast(dec("-1.666666691666666666666666666666666"), DayTimeIntervalType(MINUTE)),
      micros(-100000001L))

    // SECOND: 34 digits was already exact, while 35 and 38 digits used to round up to ...679.
    Seq("123456789012.3456784999999999999999", "123456789012.34567849999999999999999",
      "123456789012.34567849999999999999999999").foreach { seconds =>
      checkEvaluation(cast(dec(seconds), DayTimeIntervalType(SECOND)), micros(123456789012345678L))
    }
    checkEvaluation(
      cast(dec("1.0416666666666666666666666666666666625"), YearMonthIntervalType(YEAR)),
      Period.ofMonths(12))

    // The exact products fit, while the 34-digit ones were ...807.5 microseconds and
    // 2147483647.5 and -2147483648.5 months, which rounded past the limits and raised
    // CAST_OVERFLOW.
    checkEvaluation(
      cast(dec("9223372036854.7758074999999999999999999"), DayTimeIntervalType(SECOND)),
      micros(Long.MaxValue))
    checkEvaluation(
      cast(dec("178956970.62499999999999999999999999999"), YearMonthIntervalType(YEAR)),
      Period.ofMonths(Int.MaxValue))
    checkEvaluation(
      cast(dec("-178956970.7083333333333333333333333"), YearMonthIntervalType(YEAR)),
      Period.ofMonths(Int.MinValue))

    val justUnderOneSecond = "0." + "9" * 38
    checkEvaluation(cast(dec(justUnderOneSecond), TimestampType), 999999L)
    // SPARK-45438 negates exactly, which resets a string literal's 38-digit math context.
    checkEvaluation(
      cast(UnaryMinus(Literal(Decimal(justUnderOneSecond))), TimestampType), -999999L)
    checkEvaluation(
      cast(Abs(Literal(Decimal("-" + justUnderOneSecond))), TimestampType), 999999L)
  }

  test("SPARK-39865: toString() and sql() methods of CheckOverflowInTableInsert") {
    val cast = Cast(Literal(1.0), IntegerType)
    val expr = CheckOverflowInTableInsert(cast, "column_1")
    assert(expr.sql == cast.sql)
    assert(expr.toString == cast.toString)
  }

  test("SPARK-43336: Casting between Timestamp and TimestampNTZ requires timezone") {
    val timestampLiteral = Literal.create(1L, TimestampType)
    val timestampNTZLiteral = Literal.create(1L, TimestampNTZType)
    assert(!Cast(timestampLiteral, TimestampNTZType).resolved)
    assert(!Cast(timestampNTZLiteral, TimestampType).resolved)
  }

  test("Casting between TimestampType and StringType requires timezone") {
    val timestampLiteral = Literal.create(1L, TimestampType)
    assert(!Cast(timestampLiteral, StringType).resolved)
    assert(!Cast(timestampLiteral, StringType("UTF8_LCASE")).resolved)
  }

  test(s"Casting from char/varchar") {
    Seq(CharType(10), VarcharType(10)).foreach { typ =>
      Seq(
        IntegerType -> ("123", 123),
        LongType -> ("123 ", 123L),
        BooleanType -> ("true ", true),
        BooleanType -> ("false", false),
        DoubleType -> ("1.2", 1.2)
      ).foreach { case (toType, (from, to)) =>
        checkEvaluation(cast(Literal.create(from, typ), toType), to)
      }
    }
  }

  test("Casting to char/varchar") {
    Seq(CharType(10), VarcharType(10)).foreach { typ =>
      Seq(
        IntegerType -> (123, "123"),
        LongType -> (123L, "123"),
        BooleanType -> (true, "true"),
        BooleanType -> (false, "false"),
        DoubleType -> (1.2, "1.2")
      ).foreach { case (fromType, (from, to)) =>
        val paddedTo = if (typ.isInstanceOf[CharType]) {
          to.padTo(10, ' ')
        } else {
          to
        }
        checkEvaluation(cast(Literal.create(from, fromType), typ), paddedTo)
      }
    }
  }

  test("cast time to string") {
    Seq(
      LocalTime.MIDNIGHT -> "00:00:00",
      LocalTime.NOON -> "12:00:00",
      LocalTime.of(23, 59, 59) -> "23:59:59",
      LocalTime.of(23, 59, 59, 1000000) -> "23:59:59.001",
      LocalTime.of(23, 59, 59, 999999000) -> "23:59:59.999999"
    ).foreach { case (time, expectedStr) =>
      checkEvaluation(Cast(Literal(time), StringType), expectedStr)
    }

    checkConsistencyBetweenInterpretedAndCodegen(
      (child: Expression) => Cast(child, StringType), TimeType())
  }

  test("Casting geospatial data types to/from other data types") {
    val geoTypes: Seq[DataType] = Seq(
      GeographyType(4326),
      GeographyType("ANY"),
      GeometryType(0),
      GeometryType(3857),
      GeometryType(4326),
      GeometryType("ANY")
    )
    val otherTypes: Seq[DataType] = Seq(
      BinaryType,
      BooleanType,
      ByteType,
      StringType,
      StringType("UTF8_LCASE"),
      StringType("UNICODE_CI"),
      ShortType,
      IntegerType,
      LongType,
      FloatType,
      DoubleType
    )
    // Iterate over the test cases and verify casting.
    geoTypes.foreach { geoType =>
      otherTypes.foreach { otherType =>
        // Cast cannot be performed from `geoType` to `otherType`.
        assert(!Cast.canCast(geoType, otherType))
        assert(!Cast.canAnsiCast(geoType, otherType))
        // Cast cannot be performed from `otherType` to `geoType`.
        assert(!Cast.canCast(otherType, geoType))
        assert(!Cast.canAnsiCast(otherType, geoType))
      }
    }
  }

  // The following tests are confirming the behavior of casting between geospatial types.

  test("Casting GeographyType to GeographyType") {
    // Casting from fixed SRID GEOGRAPHY(<srid>) to mixed SRID GEOGRAPHY(ANY) is always allowed.
    // Type casting is always safe in this direction, so no additional constraints are imposed.
    // Casting from mixed SRID GEOGRAPHY(ANY) to fixed SRID GEOGRAPHY(<srid>) is not allowed.
    // Type casting can be unsafe in this direction, because per-row SRID values may be different.

    // Valid cast test cases.
    val canCastTestCases: Seq[(DataType, DataType)] = Seq(
      (GeographyType(4326), GeographyType("ANY"))
    )
    // Iterate over the test cases and verify casting.
    canCastTestCases.foreach { case (fromType, toType) =>
      // Cast can be performed from `fromType` to `toType`.
      assert(Cast.canCast(fromType, toType))
      assert(Cast.canAnsiCast(fromType, toType))
      // Cast cannot be performed from `toType` to `fromType`.
      assert(!Cast.canCast(toType, fromType))
      assert(!Cast.canAnsiCast(toType, fromType))
    }
  }

  test("Casting GeographyType to GeometryType") {
    // Casting from GEOGRAPHY to GEOMETRY is only allowed if the SRIDs are the same.

    // Valid cast test cases.
    val canAnsiCastTestCases: Seq[(DataType, DataType)] = Seq(
      (GeographyType(4326), GeometryType(4326)),
      (GeographyType("ANY"), GeometryType("ANY"))
    )
    // Iterate over the test cases and verify casting.
    canAnsiCastTestCases.foreach { case (fromType, toType) =>
      // Cast can be performed from `fromType` to `toType`.
      assert(Cast.canCast(fromType, toType))
      assert(Cast.canAnsiCast(fromType, toType))
    }

    // Invalid cast test cases.
    val cannotAnsiCastTestCases: Seq[(DataType, DataType)] = Seq(
      (GeographyType(4326), GeometryType(0)),
      (GeographyType(4326), GeometryType(3857)),
      (GeographyType(4326), GeometryType("ANY")),
      (GeographyType("ANY"), GeometryType(0)),
      (GeographyType("ANY"), GeometryType(3857)),
      (GeographyType("ANY"), GeometryType(4326))
    )
    // Iterate over the test cases and verify casting.
    cannotAnsiCastTestCases.foreach { case (fromType, toType) =>
      // Cast cannot be performed from `fromType` to `toType`.
      assert(!Cast.canCast(fromType, toType))
      assert(!Cast.canAnsiCast(fromType, toType))
    }
  }

  test("Casting GeometryType to GeographyType") {
    // Casting from GEOMETRY to GEOGRAPHY is only allowed if the SRIDs are the same.

    // Valid cast test cases.
    val canAnsiCastTestCases: Seq[(DataType, DataType)] = Seq(
      (GeometryType(4326), GeographyType(4326)),
      (GeometryType("ANY"), GeographyType("ANY"))
    )
    // Iterate over the test cases and verify casting.
    canAnsiCastTestCases.foreach { case (fromType, toType) =>
      // Cast can be performed from `fromType` to `toType`.
      assert(Cast.canCast(fromType, toType))
      assert(Cast.canAnsiCast(fromType, toType))
    }

    // Invalid cast test cases.
    val cannotAnsiCastTestCases: Seq[(DataType, DataType)] = Seq(
      (GeometryType(0), GeographyType(4326)),
      (GeometryType(3857), GeographyType(4326)),
      (GeometryType("ANY"), GeographyType(4326)),
      (GeometryType(0), GeographyType("ANY")),
      (GeometryType(3857), GeographyType("ANY")),
      (GeometryType(4326), GeographyType("ANY"))
    )
    // Iterate over the test cases and verify casting.
    cannotAnsiCastTestCases.foreach { case (fromType, toType) =>
      // Cast cannot be performed from `fromType` to `toType`.
      assert(!Cast.canCast(fromType, toType))
      assert(!Cast.canAnsiCast(fromType, toType))
    }
  }

  test("Casting GeometryType to GeometryType") {
    // Casting from fixed SRID GEOMETRY(<srid>) to mixed SRID GEOMETRY(ANY) is always allowed.
    // Type casting is always safe in this direction, so no additional constraints are imposed.
    // Casting from mixed SRID GEOMETRY(ANY) to fixed SRID GEOMETRY(<srid>) is not allowed.
    // Type casting can be unsafe in this direction, because per-row SRID values may be different.

    // Valid cast test cases.
    val canCastTestCases: Seq[(DataType, DataType)] = Seq(
      (GeometryType(0), GeometryType("ANY")),
      (GeometryType(3857), GeometryType("ANY")),
      (GeometryType(4326), GeometryType("ANY"))
    )
    // Iterate over the test cases and verify casting.
    canCastTestCases.foreach { case (fromType, toType) =>
      // Cast can be performed from `fromType` to `toType`.
      assert(Cast.canCast(fromType, toType))
      assert(Cast.canAnsiCast(fromType, toType))
      // Cast cannot be performed from `toType` to `fromType`.
      assert(!Cast.canCast(toType, fromType))
      assert(!Cast.canAnsiCast(toType, fromType))
    }
  }

  test("cast string to time") {
    checkEvaluation(cast(Literal.create("0:0:0"), TimeType()), 0L)
    checkEvaluation(cast(Literal.create(" 01:2:3.01   "), TimeType(2)), localTime(1, 2, 3, 10000))
    checkEvaluation(cast(Literal.create(" 12:13:14.999"),
      TimeType(3)), localTime(12, 13, 14, 999 * 1000))
    checkEvaluation(cast(Literal.create("23:0:59.0001 "), TimeType(4)), localTime(23, 0, 59, 100))
    checkEvaluation(cast(Literal.create("23:59:0.99999"),
      TimeType(5)), localTime(23, 59, 0, 999990))
    checkEvaluation(cast(Literal.create("23:59:59.000001     "),
      TimeType(6)), localTime(23, 59, 59, 1))
    // Nanosecond precisions 7, 8, 9.
    checkEvaluation(cast(Literal.create("01:02:03.1234567"),
      TimeType(7)), localTime(1, 2, 3, 123456, 700))
    checkEvaluation(cast(Literal.create("01:02:03.12345678"),
      TimeType(8)), localTime(1, 2, 3, 123456, 780))
    checkEvaluation(cast(Literal.create("01:02:03.123456789"),
      TimeType(9)), localTime(1, 2, 3, 123456, 789))
    // More fractional digits than the target precision are truncated.
    checkEvaluation(cast(Literal.create("01:02:03.123456789"),
      TimeType(7)), localTime(1, 2, 3, 123456, 700))
  }

  test("context independent foldable") {
    val array = Literal.create(Seq(1, 2, 3), ArrayType(IntegerType))
    val targetArrayType = ArrayType(StringType, containsNull = true)
    val map = Literal.create(
      Map("a" -> "123", "b" -> "true", "c" -> "f"),
      MapType(StringType, StringType, valueContainsNull = true))
    val targetMapType = MapType(StringType, StringType, valueContainsNull = false)
    val struct = Literal.create(
      Row(1, "2", true, null),
      StructType(Seq(
        StructField("a", IntegerType),
        StructField("b", StringType),
        StructField("c", BooleanType),
        StructField("d", NullType))))
    val targetStructType = StructType(Seq(
      StructField("a", StringType),
      StructField("b", IntegerType),
      StructField("c", BooleanType),
      StructField("d", BooleanType)))
    Seq(
      cast(Literal(1), StringType),
      cast(Literal(1), DateType),
      cast(Literal(1L), TimestampNTZType),
      cast(Literal("1"), IntegerType),
      cast(Literal("true"), BooleanType),
      cast(Literal("false"), BooleanType),
      cast(Literal(1.5), IntegerType),
      cast(Literal(1.5), LongType),
      cast(Literal(100), ByteType),
      cast(Literal(1000), ShortType),
      cast(Literal(1), DoubleType),
      cast(Literal(2.5), FloatType),
      cast(Literal(123), DecimalType(10, 2)),
      cast(Literal("1.5"), DoubleType),
      cast(Literal("2023-01-01"), DateType),
      cast(Literal(true), StringType),
      cast(Literal(false), IntegerType),
      cast(Literal(Duration.ofDays(1)), StringType),
      cast(Literal(Period.ofMonths(1)), StringType),
      cast(Literal(Decimal(10.5)), IntegerType),
      cast(Literal(null, NullType), BooleanType),
      cast(array, targetArrayType),
      cast(map, targetMapType),
      cast(struct, targetStructType)
    ).foreach { expr =>
      assert(expr.foldable, s"Expression $expr should be foldable")
      assert(expr.contextIndependentFoldable,
        s"Expression $expr should be context independent foldable")
    }
  }

  test("context dependent foldable") {
    val array = Literal.create(Seq("1", "2", "3"), ArrayType(StringType))
    val dateArray = Literal.create(Seq(
      Date.valueOf("2023-01-01"),
      Date.valueOf("2023-01-02"),
      Date.valueOf("2023-01-03")), ArrayType(DateType))
    val targetArrayType = ArrayType(TimestampType, containsNull = true)

    val map = Literal.create(
      Map("a" -> "123", "b" -> "true", "c" -> "f"),
      MapType(StringType, StringType, valueContainsNull = true))
    val dateMap = Literal.create(
      Map("a" -> Date.valueOf("2023-01-01"),
        "b" -> Date.valueOf("2023-01-02"),
        "c" -> Date.valueOf("2023-01-03")),
      MapType(StringType, DateType, valueContainsNull = true))
    val targetMapType = MapType(StringType, TimestampType, valueContainsNull = true)
    val struct = Literal.create(
      Row(1, "2", true, null),
      StructType(Seq(
        StructField("a", IntegerType),
        StructField("b", StringType),
        StructField("c", BooleanType),
        StructField("d", NullType))))
    val dateStruct = Literal.create(
      Row(1, Date.valueOf("2023-01-02"), true, null),
      StructType(Seq(
        StructField("a", IntegerType),
        StructField("b", DateType),
        StructField("c", BooleanType),
        StructField("d", NullType))))
    val targetStructType = StructType(Seq(
      StructField("a", StringType),
      StructField("b", TimestampType),
      StructField("c", BooleanType),
      StructField("d", BooleanType)))
    Seq(
      cast(Literal("abc"), TimestampType),
      cast(Literal(Date.valueOf("2023-01-01")), TimestampType),
      cast(array, targetArrayType),
      cast(dateArray, targetArrayType),
      cast(map, targetMapType),
      cast(dateMap, targetMapType),
      cast(struct, targetStructType),
      cast(dateStruct, targetStructType)
    ).foreach { expr =>
      assert(expr.foldable, s"Expression $expr should be foldable")
      assert(!expr.contextIndependentFoldable,
        s"Expression $expr should not be context independent foldable")
    }
  }

  test("SPARK-60451: a cast of a special datetime value is not context independent foldable") {
    // `SpecialDatetimeValues` replaces these casts, and evaluating them does not give the value.
    Seq(
      cast(Literal("today"), DateType),
      cast(Literal(" Epoch "), DateType),
      cast(Concat(Seq(Literal("tomor"), Literal("row"))), DateType),
      cast(Literal("now"), TimestampNTZType),
      cast(Literal("yesterday"), TimestampNTZType),
      cast(Literal("today"), TimestampNTZNanosType(9)),
      cast(Literal("epoch"), TimestampNTZNanosType(7))
    ).foreach { expr =>
      assert(expr.foldable, s"Expression $expr should be foldable")
      assert(!expr.contextIndependentFoldable,
        s"Expression $expr should not be context independent foldable")
    }
    // Other strings are cast as they are evaluated.
    Seq(
      cast(Literal("abc"), DateType),
      cast(Literal("2023-01-01 00:00:00"), TimestampNTZType),
      cast(Literal("2023-01-01 00:00:00"), TimestampNTZNanosType(9))
    ).foreach { expr =>
      assert(expr.contextIndependentFoldable,
        s"Expression $expr should be context independent foldable")
    }
  }

  test("SPARK-51562: cast alias - time function") {
    import org.apache.spark.sql.catalyst.analysis.FunctionRegistry
    import org.apache.spark.sql.catalyst.FunctionIdentifier
    // Test that time() function is registered and works correctly.
    val registry = FunctionRegistry.builtin
    val timeFunction = registry.lookupFunctionBuilder(FunctionIdentifier("time"))
    assert(timeFunction.isDefined, "time function should be registered in FunctionRegistry")
    // Test that time() function creates a proper Cast expression.
    val stringInput = Literal("12:34:56")
    val timeExpr = timeFunction.get(Seq(stringInput))
    assert(timeExpr.isInstanceOf[Cast])
    // The return type of the cast expression should be TimeType().
    val castExpr = timeExpr.asInstanceOf[Cast]
    assert(castExpr.dataType === TimeType())

    // Test basic string to time conversions using the alias.
    checkEvaluation(timeExpr, localTime(12, 34, 56))
    val timeExprWithMillis = timeFunction.get(Seq(Literal("12:34:56.789")))
    checkEvaluation(timeExprWithMillis, localTime(12, 34, 56, 789000))
    val timeExprWithMicros = timeFunction.get(Seq(Literal("12:34:56.789012")))
    checkEvaluation(timeExprWithMicros, localTime(12, 34, 56, 789012))

    // Test null inputs.
    val timeExprNull = timeFunction.get(Seq(Literal.create(null, StringType)))
    checkEvaluation(timeExprNull, null)
  }

  test("cast time to time") {
    checkEvaluation(cast(Literal(localTime(), TimeType(0)), TimeType(0)), 0L)
    checkEvaluation(cast(Literal(localTime(0, 0, 0, 1), TimeType(6)), TimeType(6)),
      localTime(0, 0, 0, 1))
    checkEvaluation(cast(Literal(localTime(0, 0, 0, 19), TimeType(6)), TimeType(5)),
      localTime(0, 0, 0, 10))
    checkEvaluation(cast(Literal(localTime(23, 59, 59, 999990), TimeType(5)), TimeType(6)),
      localTime(23, 59, 59, 999990))
    checkEvaluation(cast(Literal(localTime(23, 59, 59, 999999), TimeType(6)), TimeType(5)),
      localTime(23, 59, 59, 999990))
    checkEvaluation(cast(Literal(localTime(11, 58, 59, 123400), TimeType(4)), TimeType(5)),
      localTime(11, 58, 59, 123400))
    checkEvaluation(cast(Literal(localTime(19, 2, 3, 765000), TimeType(3)), TimeType(2)),
      localTime(19, 2, 3, 760000))
    // Nanosecond precisions 7, 8, 9.
    checkEvaluation(cast(Literal(localTime(23, 59, 59, 999999, 999), TimeType(9)), TimeType(9)),
      localTime(23, 59, 59, 999999, 999))
    checkEvaluation(cast(Literal(localTime(1, 2, 3, 123456, 789), TimeType(9)), TimeType(8)),
      localTime(1, 2, 3, 123456, 780))
    checkEvaluation(cast(Literal(localTime(1, 2, 3, 123456, 789), TimeType(9)), TimeType(7)),
      localTime(1, 2, 3, 123456, 700))
    // Truncate nanosecond value down to the microsecond precision.
    checkEvaluation(cast(Literal(localTime(1, 2, 3, 123456, 789), TimeType(9)), TimeType(6)),
      localTime(1, 2, 3, 123456))

    for (sp <- TimeType.MIN_PRECISION to TimeType.MAX_PRECISION) {
      for (tp <- TimeType.MIN_PRECISION to TimeType.MAX_PRECISION) {
        checkConsistencyBetweenInterpretedAndCodegen(
          (child: Expression) => Cast(child, TimeType(sp)), TimeType(tp))
      }
    }
  }

  test("cast between TIME and TIMESTAMP_NTZ / TIMESTAMP_LTZ is allowed") {
    for (p <- TimeType.MIN_PRECISION to TimeType.MAX_PRECISION) {
      // try_cast inherits the allowed pairs (canTryCast delegates to canAnsiCast for atomic types).
      // These casts never fail, so try_cast behaves exactly like cast.
      Seq(TimestampNTZType, TimestampType).foreach { micro =>
        assert(Cast.canCast(TimeType(p), micro))
        assert(Cast.canCast(micro, TimeType(p)))
        assert(Cast.canAnsiCast(TimeType(p), micro))
        assert(Cast.canAnsiCast(micro, TimeType(p)))
        assert(Cast.canTryCast(TimeType(p), micro))
        assert(Cast.canTryCast(micro, TimeType(p)))
      }
      foreachNanosPrecision { q =>
        Seq(TimestampNTZNanosType(q), TimestampLTZNanosType(q)).foreach { nanos =>
          assert(Cast.canCast(TimeType(p), nanos))
          assert(Cast.canCast(nanos, TimeType(p)))
          assert(Cast.canAnsiCast(TimeType(p), nanos))
          assert(Cast.canAnsiCast(nanos, TimeType(p)))
          assert(Cast.canTryCast(TimeType(p), nanos))
          assert(Cast.canTryCast(nanos, TimeType(p)))
        }
      }
    }
    // TIME -> TIMESTAMP_NTZ depends on the session time zone (CURRENT_DATE); the reverse direction
    // extracts the UTC wall-clock time-of-day and is zone-independent. Both directions of
    // TIME <-> TIMESTAMP_LTZ depend on the session zone (the LTZ value is an absolute instant).
    assert(Cast.needsTimeZone(TimeType(0), TimestampNTZType))
    assert(Cast.needsTimeZone(TimeType(9), TimestampNTZNanosType(9)))
    assert(!Cast.needsTimeZone(TimestampNTZType, TimeType(0)))
    assert(!Cast.needsTimeZone(TimestampNTZNanosType(9), TimeType(9)))
    assert(Cast.needsTimeZone(TimeType(0), TimestampType))
    assert(Cast.needsTimeZone(TimestampType, TimeType(0)))
    assert(Cast.needsTimeZone(TimeType(9), TimestampLTZNanosType(9)))
    assert(Cast.needsTimeZone(TimestampLTZNanosType(9), TimeType(9)))
  }

  test("isTimeToTimestampNTZ identifies only TIME -> TIMESTAMP_NTZ") {
    for (p <- TimeType.MIN_PRECISION to TimeType.MAX_PRECISION) {
      // True only for TIME -> TIMESTAMP_NTZ (the current-date-dependent direction).
      assert(Cast.isTimeToTimestampNTZ(TimeType(p), TimestampNTZType))
      // The reverse direction is zone-independent, and TIMESTAMP_LTZ is not a counterpart.
      assert(!Cast.isTimeToTimestampNTZ(TimestampNTZType, TimeType(p)))
      assert(!Cast.isTimeToTimestampNTZ(TimeType(p), TimestampType))
      assert(!Cast.isTimeToTimestampNTZ(TimestampType, TimeType(p)))
      foreachNanosPrecision { q =>
        assert(Cast.isTimeToTimestampNTZ(TimeType(p), TimestampNTZNanosType(q)))
        assert(!Cast.isTimeToTimestampNTZ(TimestampNTZNanosType(q), TimeType(p)))
        assert(!Cast.isTimeToTimestampNTZ(TimeType(p), TimestampLTZNanosType(q)))
        assert(!Cast.isTimeToTimestampNTZ(TimestampLTZNanosType(q), TimeType(p)))
      }
    }
    // Pairs that involve neither a TIME source nor a TIMESTAMP_NTZ target are false.
    assert(!Cast.isTimeToTimestampNTZ(DateType, TimestampNTZType))
    assert(!Cast.isTimeToTimestampNTZ(TimestampNTZType, TimestampNTZType))
  }

  test("isTimeToTimestampLTZ identifies only TIME -> TIMESTAMP_LTZ") {
    for (p <- TimeType.MIN_PRECISION to TimeType.MAX_PRECISION) {
      // True only for TIME -> TIMESTAMP_LTZ (the current-date-dependent direction). q = 6 is the
      // micro TimestampType.
      assert(Cast.isTimeToTimestampLTZ(TimeType(p), TimestampType))
      // The reverse direction is handled by the eval/codegen path, and TIMESTAMP_NTZ is not a
      // counterpart of this predicate.
      assert(!Cast.isTimeToTimestampLTZ(TimestampType, TimeType(p)))
      assert(!Cast.isTimeToTimestampLTZ(TimeType(p), TimestampNTZType))
      assert(!Cast.isTimeToTimestampLTZ(TimestampNTZType, TimeType(p)))
      foreachNanosPrecision { q =>
        assert(Cast.isTimeToTimestampLTZ(TimeType(p), TimestampLTZNanosType(q)))
        assert(!Cast.isTimeToTimestampLTZ(TimestampLTZNanosType(q), TimeType(p)))
        assert(!Cast.isTimeToTimestampLTZ(TimeType(p), TimestampNTZNanosType(q)))
        assert(!Cast.isTimeToTimestampLTZ(TimestampNTZNanosType(q), TimeType(p)))
      }
    }
    // Pairs that involve neither a TIME source nor a TIMESTAMP_LTZ target are false.
    assert(!Cast.isTimeToTimestampLTZ(DateType, TimestampType))
    assert(!Cast.isTimeToTimestampLTZ(TimestampType, TimestampType))
  }

  test("SPARK-60179: needsTimeZone covers complex types collapsing to a string") {
    // An LTZ or VARIANT leaf is rendered in the session time zone at any nesting depth.
    Seq(
      ArrayType(TimestampType),
      MapType(IntegerType, TimestampType),
      MapType(TimestampType, IntegerType),
      new StructType().add("t", TimestampType),
      new StructType().add("i", IntegerType).add("t", TimestampLTZNanosType(9)),
      ArrayType(ArrayType(TimestampType)),
      ArrayType(new StructType().add("t", TimestampType)),
      new PythonUserDefinedType(ArrayType(TimestampType), "pyClass", "serializedClass"),
      ArrayType(VariantType),
      MapType(IntegerType, VariantType),
      new StructType().add("v", VariantType))
      .foreach { from =>
      assert(Cast.needsTimeZone(from, StringType), s"$from -> STRING")
      // One level further out, the ARRAY/ARRAY case recurses into the pair above.
      assert(Cast.needsTimeZone(ArrayType(from), ArrayType(StringType)),
        s"ARRAY<$from> -> ARRAY<STRING>")
    }
    // TIMESTAMP_NTZ, DATE and TIME render on a fixed grid.
    Seq(
      ArrayType(TimestampNTZType),
      MapType(IntegerType, DateType),
      new StructType().add("t", TimestampNTZNanosType(9)).add("d", DateType),
      ArrayType(ArrayType(TimeType(TimeType.MAX_PRECISION))),
      new PythonUserDefinedType(ArrayType(TimestampNTZType), "pyClass", "serializedClass"))
      .foreach { from =>
      assert(!Cast.needsTimeZone(from, StringType), s"$from -> STRING")
      assert(!Cast.needsTimeZone(ArrayType(from), ArrayType(StringType)),
        s"ARRAY<$from> -> ARRAY<STRING>")
    }
    // A top-level VARIANT reads the zone, element-wise casts included.
    assert(Cast.needsTimeZone(VariantType, StringType))
    assert(Cast.needsTimeZone(ArrayType(VariantType), ArrayType(StringType)))
  }

  test("SPARK-60179: a complex-to-string cast needs a time zone to be resolved") {
    val arrayOfTimestamp = Literal.create(Seq(0L), ArrayType(TimestampType))
    // Without a time zone the cast cannot be evaluated: the leaf formatter reads `zoneId`.
    assert(!Cast(arrayOfTimestamp, StringType).resolved)
    assert(Cast(arrayOfTimestamp, StringType, UTC_OPT).resolved)
    // `canonicalized` may no longer drop the zone, so two zones are not semantically equal.
    assert(!Cast(arrayOfTimestamp, StringType, UTC_OPT)
      .semanticEquals(Cast(arrayOfTimestamp, StringType, Option(LA.getId))))
    checkEvaluation(Cast(arrayOfTimestamp, StringType, UTC_OPT), "[1970-01-01 00:00:00]")
    checkEvaluation(
      Cast(arrayOfTimestamp, StringType, Option(LA.getId)), "[1969-12-31 16:00:00]")
    // A nested VARIANT renders its TIMESTAMP values in the zone too.
    val arrayOfVariant = CreateArray(Seq(Cast(Literal.create(0L, TimestampType), VariantType)))
    assert(!Cast(arrayOfVariant, StringType).resolved)
    assert(Cast(arrayOfVariant, StringType, UTC_OPT).resolved)
    assert(!Cast(arrayOfVariant, StringType, UTC_OPT)
      .semanticEquals(Cast(arrayOfVariant, StringType, Option(LA.getId))))
    checkEvaluation(
      Cast(arrayOfVariant, StringType, UTC_OPT), "[\"1970-01-01 00:00:00+00:00\"]")
    checkEvaluation(
      Cast(arrayOfVariant, StringType, Option(LA.getId)), "[\"1969-12-31 16:00:00-08:00\"]")
    // The NTZ control renders on a fixed grid and stays resolvable without a zone.
    val arrayOfTimestampNTZ = Literal.create(Seq(0L), ArrayType(TimestampNTZType))
    assert(Cast(arrayOfTimestampNTZ, StringType).resolved)
  }

  test("cast timestamp_ntz to time") {
    // Per ANSI rule 15.d the time-of-day fields are extracted and truncated to the target
    // precision; the operation is deterministic and time-zone independent.
    val ldts = Seq(
      LocalDateTime.of(2020, 5, 17, 12, 34, 56, 789012345),
      LocalDateTime.of(1969, 12, 31, 23, 59, 59, 123456789),
      LocalDateTime.of(1, 1, 1, 0, 0, 0, 1))
    ldts.foreach { ldt =>
      for (p <- TimeType.MIN_PRECISION to TimeType.MAX_PRECISION) {
        // q = 6: the micro TimestampNTZType. Its time-of-day has microsecond resolution.
        val micros = DateTimeUtils.localDateTimeToMicros(ldt)
        val expectedFromMicros =
          truncateTimeToPrecision(localTimeToNanos(microsToLocalDateTime(micros).toLocalTime), p)
        checkEvaluation(
          cast(Literal.create(micros, TimestampNTZType), TimeType(p)), expectedFromMicros)

        // q in [7, 9]: the nanosecond TimestampNTZNanosType.
        foreachNanosPrecision { q =>
          val truncatedLdt = ldt.withNano(nanoOfSecTruncator(q)(ldt.getNano))
          val v = localDateTimeToNanosVal(truncatedLdt)
          val expected = truncateTimeToPrecision(localTimeToNanos(truncatedLdt.toLocalTime), p)
          checkEvaluation(cast(Literal.create(v, TimestampNTZNanosType(q)), TimeType(p)), expected)
        }
      }
    }

    // Interpreted vs codegen consistency (zone-independent reverse direction).
    for (p <- TimeType.MIN_PRECISION to TimeType.MAX_PRECISION) {
      checkConsistencyBetweenInterpretedAndCodegen(
        (child: Expression) => Cast(child, TimeType(p)), TimestampNTZType)
      foreachNanosPrecision { q =>
        checkConsistencyBetweenInterpretedAndCodegen(
          (child: Expression) => Cast(child, TimeType(p)), TimestampNTZNanosType(q))
      }
    }
  }

  test("cast time to timestamp_ntz and back") {
    // TIME -> TIMESTAMP_NTZ takes the date from CURRENT_DATE, which cancels out on the round trip
    // back to TIME, so these assertions are deterministic regardless of the current date.
    val times = Seq(
      localTime(0, 0, 0),
      localTime(12, 34, 56, 789012),
      localTime(12, 34, 56, 789012, 345),
      localTime(23, 59, 59, 999999, 999))
    times.foreach { nanos =>
      // q = 6 keeps microsecond resolution.
      checkEvaluation(
        cast(cast(Literal(nanos, TimeType(9)), TimestampNTZType, UTC_OPT), TimeType(9)),
        truncateTimeToPrecision(nanos, 6))
      // q in [7, 9] keeps the corresponding sub-microsecond digits.
      foreachNanosPrecision { q =>
        checkEvaluation(
          cast(cast(Literal(nanos, TimeType(9)), TimestampNTZNanosType(q), UTC_OPT), TimeType(9)),
          truncateTimeToPrecision(nanos, q))
      }
    }
  }

  test("cast timestamp_ltz to time") {
    // The LTZ value is an absolute instant; its time-of-day is the local wall clock observed in the
    // session time zone, truncated to the target precision. Use a fixed non-UTC zone to exercise
    // the zone-dependent path; the instants below avoid DST transitions in that zone.
    val zone = LA
    val zid = Option(zone.getId)
    val instants = Seq(
      timestampLTZ(2020, 5, 17, 12, 34, 56, 789012345, zone),
      timestampLTZ(1969, 12, 31, 23, 59, 59, 123456789, zone),
      timestampLTZ(1, 1, 1, 0, 0, 0, 1, zone))
    instants.foreach { inst =>
      for (p <- TimeType.MIN_PRECISION to TimeType.MAX_PRECISION) {
        // q = 6: the micro TimestampType. Its time-of-day has microsecond resolution.
        val micros = DateTimeUtils.instantToMicros(inst)
        val expectedFromMicros = truncateTimeToPrecision(
          DateTimeUtils.microsToInstant(micros).atZone(zone).toLocalTime.toNanoOfDay, p)
        checkEvaluation(
          cast(Literal.create(micros, TimestampType), TimeType(p), zid), expectedFromMicros)

        // q in [7, 9]: the nanosecond TimestampLTZNanosType.
        foreachNanosPrecision { q =>
          val truncatedInst =
            inst.minusNanos((inst.getNano - nanoOfSecTruncator(q)(inst.getNano)).toLong)
          val v = instantToNanosVal(truncatedInst)
          val expected =
            truncateTimeToPrecision(truncatedInst.atZone(zone).toLocalTime.toNanoOfDay, p)
          checkEvaluation(
            cast(Literal.create(v, TimestampLTZNanosType(q)), TimeType(p), zid), expected)
        }
      }
    }

    // Interpreted vs codegen consistency for the zone-dependent reverse direction.
    for (p <- TimeType.MIN_PRECISION to TimeType.MAX_PRECISION) {
      checkConsistencyBetweenInterpretedAndCodegen(
        (child: Expression) => Cast(child, TimeType(p), zid), TimestampType)
      foreachNanosPrecision { q =>
        checkConsistencyBetweenInterpretedAndCodegen(
          (child: Expression) => Cast(child, TimeType(p), zid), TimestampLTZNanosType(q))
      }
    }
  }

  test("cast time to timestamp_ltz and back") {
    // TIME -> TIMESTAMP_LTZ takes the date from CURRENT_DATE, which cancels out on the round trip
    // back to TIME. Pin the zone to UTC so no DST transition can shift the wall clock, making these
    // assertions deterministic regardless of the current date.
    val times = Seq(
      localTime(0, 0, 0),
      localTime(12, 34, 56, 789012),
      localTime(12, 34, 56, 789012, 345),
      localTime(23, 59, 59, 999999, 999))
    times.foreach { nanos =>
      // Both casts are pinned to UTC: unlike the NTZ reverse direction, TIMESTAMP_LTZ -> TIME is
      // zone-dependent, so the outer cast must read the time-of-day in the same zone the inner cast
      // used to build the instant.
      // q = 6 keeps microsecond resolution.
      checkEvaluation(
        cast(cast(Literal(nanos, TimeType(9)), TimestampType, UTC_OPT), TimeType(9), UTC_OPT),
        truncateTimeToPrecision(nanos, 6))
      // q in [7, 9] keeps the corresponding sub-microsecond digits.
      foreachNanosPrecision { q =>
        checkEvaluation(
          cast(
            cast(Literal(nanos, TimeType(9)), TimestampLTZNanosType(q), UTC_OPT),
            TimeType(9),
            UTC_OPT),
          truncateTimeToPrecision(nanos, q))
      }
    }
  }

  test("SPARK-52620: cast time to decimal with sufficient precision and scale") {
    // Test various TIME values converted to DecimalType(14, 9), which always has sufficient
    // precision and scale to represent the number of (nano)seconds since midnight. Note that
    // 5 decimal places are sufficient to represent the maximum number of seconds in any TIME
    // value, while 9 decimal places are needed to account for nanosecond fractional values.
    Seq(
      // 00:00:00 -> 0
      (LocalTime.MIDNIGHT, Decimal(0)),
      // 01:00:00 -> 3600
      (LocalTime.of(1, 0, 0), Decimal(3600)),
      // 01:01:00 -> 3660
      (LocalTime.of(1, 1, 0), Decimal(3660)),
      // 01:01:01 -> 3661
      (LocalTime.of(1, 1, 1), Decimal(3661)),
      // 01:02:03 -> 3723
      (LocalTime.of(1, 2, 3), Decimal(3723)),
      // 12:00:00 -> 43200
      (LocalTime.NOON, Decimal(43200)),
      // 23:59:59 -> 86399
      (LocalTime.of(23, 59, 59), Decimal(86399)),
      // 23:59:59.1 -> 86399.1
      (LocalTime.of(23, 59, 59, 100000000), Decimal(86399.1)),
      // 23:59:59.01 -> 86399.01
      (LocalTime.of(23, 59, 59, 10000000), Decimal(86399.01)),
      // 23:59:59.001 -> 86399.001
      (LocalTime.of(23, 59, 59, 1000000), Decimal(86399.001)),
      // 23:59:59.0001 -> 86399.0001
      (LocalTime.of(23, 59, 59, 100000), Decimal(86399.0001)),
      // 23:59:59.00001 -> 86399.00001
      (LocalTime.of(23, 59, 59, 10000), Decimal(86399.00001)),
      // 23:59:59.000001 -> 86399.000001
      (LocalTime.of(23, 59, 59, 1000), Decimal(86399.000001)),
      // 23:59:59.0000001 -> 86399.0000001
      (LocalTime.of(23, 59, 59, 100), Decimal(86399.0000001)),
      // 23:59:59.00000001 -> 86399.00000001
      (LocalTime.of(23, 59, 59, 10), Decimal(86399.00000001)),
      // 23:59:59.000000001 -> 86399.000000001
      (LocalTime.of(23, 59, 59, 1), Decimal(86399.000000001))
    ).foreach { case (time, expectedDecimal) =>
      checkEvaluation(Cast(Literal(time), DecimalType(14, 9)), expectedDecimal)
    }

    // Test with different decimal precision and scale. The precision and scale of the
    // DecimalType should be sufficient to represent the number of seconds since midnight.
    // However, if the scale of the DecimalType is larger than necessary, the fractional
    // seconds will be padded with zeros - which is the correct and expected behavior.
    checkEvaluation(Cast(Literal(LocalTime.NOON), DecimalType(5, 0)), Decimal(43200, 5, 0))
    checkEvaluation(Cast(Literal(LocalTime.NOON), DecimalType(6, 1)), Decimal(43200.0, 6, 1))
    checkEvaluation(Cast(Literal(LocalTime.NOON), DecimalType(7, 2)), Decimal(43200.00, 7, 2))
    checkEvaluation(Cast(Literal(LocalTime.NOON), DecimalType(8, 3)), Decimal(43200.000, 8, 3))
    checkEvaluation(Cast(Literal(LocalTime.NOON), DecimalType(9, 4)), Decimal(43200.0000, 9, 4))
    checkEvaluation(Cast(Literal(LocalTime.NOON), DecimalType(10, 5)), Decimal(43200.00000, 10, 5))
    checkEvaluation(Cast(Literal(LocalTime.NOON), DecimalType(11, 6)), Decimal(43200.000000, 11, 6))
  }

  test("SPARK-52620: cast time to decimal with insufficient scale") {
    // Decimal time precision loss happens if the scale of the target the DecimalType is not
    // sufficient to represent the fractional seconds of the TIME value. The following tests
    // check that the cast operation correctly rounds the fractional seconds to the nearest
    // decimal value that can be represented by the DecimalType, as limited by its scale.

    // The following test cases will test DecimalType(1,0). Here, the scale is 0, meaning
    // that the fractional seconds will be ignored, and rounded to the nearest whole second.
    var precision = 1
    var scale = 0
    Seq(
      // 00:00:00.1 -> 0 (when scale is: 0)
      (LocalTime.of(0, 0, 0, 100000000), 0),
      // 00:00:00.4 -> 0 (when scale is: 0)
      (LocalTime.of(0, 0, 0, 400000000), 0),
      // 00:00:00.49 -> 0 (when scale is: 0)
      (LocalTime.of(0, 0, 0, 490000000), 0),
      // 00:00:00.499999999 -> 0 (when scale is: 0)
      (LocalTime.of(0, 0, 0, 499999999), 0),
      // 00:00:00.5 -> 0 (when scale is: 0)
      (LocalTime.of(0, 0, 0, 500000000), 1),
      // 00:00:00.500000001 -> 1 (when scale is: 0)
      (LocalTime.of(0, 0, 0, 500000001), 1),
      // 00:00:00.599999999 -> 1 (when scale is: 0)
      (LocalTime.of(0, 0, 0, 599999999), 1),
      // 00:00:00.999999999 -> 1 (when scale is: 0)
      (LocalTime.of(0, 0, 0, 999999999), 1)
    ).foreach { case (timeValue, decimalValue) =>
      checkEvaluation(
        expression = Cast(Literal(timeValue), DecimalType(precision, scale)),
        expected = Decimal(decimalValue, precision, scale)
      )
    }

    // The following test cases will test DecimalType(2,1). Here, the scale is 1, meaning
    // that the fractional seconds will be rounded to the nearest tenth of a second.
    precision = 2
    scale = 1
    Seq(
      // 00:00:00.1 -> 0.1 (when scale is: 1)
      (LocalTime.of(0, 0, 0, 100000000), 0.1),
      // 00:00:00.4 -> 0.4 (when scale is: 1)
      (LocalTime.of(0, 0, 0, 400000000), 0.4),
      // 00:00:00.49 -> 0.5 (when scale is: 1)
      (LocalTime.of(0, 0, 0, 490000000), 0.5),
      // 00:00:00.499999999 -> 0.5 (when scale is: 1)
      (LocalTime.of(0, 0, 0, 499999999), 0.5),
      // 00:00:00.5 -> 0.5 (when scale is: 1)
      (LocalTime.of(0, 0, 0, 500000000), 0.5),
      // 00:00:00.500000001 -> 0.5 (when scale is: 1)
      (LocalTime.of(0, 0, 0, 500000001), 0.5),
      // 00:00:00.599999999 -> 0.6 (when scale is: 1)
      (LocalTime.of(0, 0, 0, 599999999), 0.6),
      // 00:00:00.999999999 -> 1.0 (when scale is: 1)
      (LocalTime.of(0, 0, 0, 999999999), 1.0)
    ).foreach { case (timeValue, decimalValue) =>
      checkEvaluation(
        expression = Cast(Literal(timeValue), DecimalType(precision, scale)),
        expected = Decimal(decimalValue, precision, scale)
      )
    }
  }

  test("SPARK-52619: cast time to integral types") {
    // Test normal cases that should work with a small number like 112 seconds after midnight
    val smallTime = Literal.create(LocalTime.of(0, 1, 52), TimeType(6))
    checkEvaluation(cast(smallTime, ByteType), 112.toByte)
    checkEvaluation(cast(smallTime, ShortType), 112.toShort)
    checkEvaluation(cast(smallTime, IntegerType), 112)
    checkEvaluation(cast(smallTime, LongType), 112L)

    // Test midnight to all integral types
    val midnight = Literal.create(LocalTime.MIDNIGHT, TimeType(6))
    checkEvaluation(cast(midnight, ByteType), 0.toByte)
    checkEvaluation(cast(midnight, ShortType), 0.toShort)
    checkEvaluation(cast(midnight, IntegerType), 0)
    checkEvaluation(cast(midnight, LongType), 0L)

    // Precision rounding/truncation tests with fractional seconds
    val time0 = Literal.create(LocalTime.NOON, TimeType(0))
    val time2 = Literal.create(LocalTime.of(12, 0, 0, 120000000), TimeType(2))
    val time4 = Literal.create(LocalTime.of(12, 0, 0, 345600000), TimeType(4))
    val oneTwoThreeTime5 = Literal.create(LocalTime.of(1, 2, 3, 555550000), TimeType(5))
    val maxTime4 = Literal.create(LocalTime.of(23, 59, 59, 999900000), TimeType(4))
    val fractional5 = Literal.create(LocalTime.of(0, 0, 17, 500000000), TimeType(1))
    val fractional000001 = Literal.create(LocalTime.of(0, 0, 17, 1000), TimeType(6))
    val fractional999999 = Literal.create(LocalTime.of(0, 0, 17, 999999000), TimeType(6))
    val fractional6 = Literal.create(LocalTime.of(0, 0, 17, 600000000), TimeType(1))
    val fractional4 = Literal.create(LocalTime.of(0, 0, 17, 400000000), TimeType(1))
    val fractional555 = Literal.create(LocalTime.of(0, 0, 17, 555000000), TimeType(3))
    checkEvaluation(cast(fractional5, IntegerType), 17)
    checkEvaluation(cast(fractional5, LongType), 17L)
    checkEvaluation(cast(fractional000001, IntegerType), 17)
    checkEvaluation(cast(fractional999999, IntegerType), 17)
    checkEvaluation(cast(fractional6, IntegerType), 17)
    checkEvaluation(cast(fractional4, IntegerType), 17)
    checkEvaluation(cast(fractional555, IntegerType), 17)
    checkEvaluation(cast(time0, IntegerType), 43200)
    checkEvaluation(cast(time2, IntegerType), 43200)
    checkEvaluation(cast(time4, IntegerType), 43200)
    checkEvaluation(cast(oneTwoThreeTime5, IntegerType), 3723)
    checkEvaluation(cast(oneTwoThreeTime5, LongType), 3723L)
    checkEvaluation(cast(maxTime4, IntegerType), 86399)
    checkEvaluation(cast(maxTime4, LongType), 86399L)

    // Nanosecond precisions: sub-second fraction is truncated to whole seconds.
    val nanos9 = Literal.create(LocalTime.of(0, 0, 17, 999999999), TimeType(9))
    checkEvaluation(cast(nanos9, IntegerType), 17)
    checkEvaluation(cast(nanos9, LongType), 17L)
    val maxNanos = Literal.create(LocalTime.of(23, 59, 59, 999999999), TimeType(9))
    checkEvaluation(cast(maxNanos, IntegerType), 86399)
    checkEvaluation(cast(maxNanos, LongType), 86399L)
  }

  // ----------------------------- Cast to FileType -----------------------------

  private val fileUri = "s3://bucket/dir/file.bin"

  private def fileRow(
      uri: String = fileUri,
      offset: java.lang.Long = null,
      size: java.lang.Long = 5L,
      contentType: String = "text/plain",
      checksum: String = "v1"): InternalRow = {
    new GenericInternalRow(Array[Any](
      UTF8String.fromString(uri),
      offset,
      size,
      UTF8String.fromString(contentType),
      UTF8String.fromString(checksum),
      null))
  }

  private def publicFileLiteral(
      uri: String = fileUri,
      offset: java.lang.Long = null,
      size: java.lang.Long = 5L,
      contentType: String = "text/plain",
      checksum: String = "v1"): Literal = {
    Literal.create(
      InternalRow(UTF8String.fromString(uri), offset, size,
        UTF8String.fromString(contentType), UTF8String.fromString(checksum)),
      StructType(FileType.PUBLIC_FIELDS))
  }

  private def parseVariant(json: String): Literal =
    Literal(variant.VariantExpressionEvalUtils.parseJson(UTF8String.fromString(json)))

  test("cast to FILE: rejects sources other than a struct, a variant or a FILE") {
    Seq(Literal("foo"), Literal(42), Literal(Array[Byte](1, 2))).foreach { source =>
      assert(cast(source, FileType()).checkInputDataTypes().isFailure)
    }
  }

  test("cast struct and variant to FILE: allowed to FILE but not to FILE EXTERNAL") {
    Seq(publicFileLiteral(), parseVariant(s"""{"uri":"$fileUri"}""")).foreach { source =>
      assert(cast(source, FileType()).checkInputDataTypes().isSuccess)
      assert(cast(source, FileType.external).checkInputDataTypes().isFailure)
    }
  }

  test("cast struct to FILE: rejects a struct with wrong field order, extra or missing fields") {
    val wrongOrder = StructType(Seq(
      StructField("size", LongType),
      StructField("offset", LongType),
      StructField("uri", StringType),
      StructField("content_type", StringType),
      StructField("checksum", StringType)))
    val withInline = FileType.asStruct
    val tooMany = StructType(FileType.PUBLIC_FIELDS :+ StructField("extra", StringType))
    val tooFew = StructType(FileType.PUBLIC_FIELDS.dropRight(1))
    val noUri = StructType(StructField("path", StringType) +: FileType.PUBLIC_FIELDS.drop(1))
    val wrongFieldType = StructType(
      FileType.PUBLIC_FIELDS.updated(FileType.SIZE_INDEX, StructField("size", BinaryType)))
    Seq(wrongOrder, withInline, tooMany, tooFew, noUri, wrongFieldType).foreach { t =>
      assert(cast(Literal.default(t), FileType()).checkInputDataTypes().isFailure, t)
    }
  }

  test("cast struct to FILE: returns the FILE value with a null inline field") {
    checkEvaluation(cast(publicFileLiteral(), FileType()), fileRow())
  }

  test("cast struct to FILE: field names are matched with the session resolver") {
    val srcType = StructType(Seq(
      StructField("URI", StringType),
      StructField("Offset", LongType),
      StructField("Size", LongType),
      StructField("CONTENT_TYPE", StringType),
      StructField("Checksum", StringType)))
    val src = publicFileLiteral().copy(dataType = srcType)
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      checkEvaluation(cast(src, FileType()), fileRow())
    }
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      assert(cast(src, FileType()).checkInputDataTypes().isFailure)
      checkEvaluation(cast(publicFileLiteral(), FileType()), fileRow())
    }
  }

  test("cast struct to FILE: a field casts to its FILE field by the rules of the mode") {
    // A DATE casts to a BIGINT only without ANSI, and so does a DATE offset to a FILE.
    val srcType = StructType(
      FileType.PUBLIC_FIELDS.updated(FileType.OFFSET_INDEX, StructField("offset", DateType)))
    val result = cast(Literal.create(null, srcType), FileType()).checkInputDataTypes()
    assert(result.isSuccess == (evalMode == EvalMode.LEGACY), result)
  }

  test("cast nested structs to FILE: a struct without a uri in a collection") {
    val struct = StructType(FileType.PUBLIC_FIELDS)
    val noUri = publicFileLiteral(uri = null).value
    val array = cast(Literal.create(
      new GenericArrayData(Array[Any](publicFileLiteral().value, noUri)), ArrayType(struct)),
      ArrayType(FileType()))
    val map = cast(Literal.create(
      ArrayBasedMapData(Array[Any](UTF8String.fromString("a"), UTF8String.fromString("b")),
        Array[Any](publicFileLiteral().value, noUri)), MapType(StringType, struct)),
      MapType(StringType, FileType()))
    val outer = cast(Literal.create(InternalRow(noUri, 1),
      new StructType().add("f", struct).add("i", IntegerType)),
      new StructType().add("f", FileType()).add("i", IntegerType))
    if (evalMode == EvalMode.TRY) {
      // Under TRY, only the struct without a uri becomes NULL.
      checkEvaluation(array, Seq(fileRow(), null))
      checkEvaluation(map, Map("a" -> fileRow(), "b" -> null))
      checkEvaluation(outer, InternalRow(null, 1))
    } else {
      Seq(array, map, outer).foreach { c =>
        checkErrorInExpression[SparkRuntimeException](c, "CAST_TO_FILE_TYPE.NULL_URI",
          Map("sourceType" -> toSQLType(struct)))
      }
    }
  }

  test("cast struct to FILE: field values are cast to the types of the FILE fields") {
    val srcType = StructType(Seq(
      StructField("uri", StringType),
      StructField("offset", IntegerType),
      StructField("size", IntegerType),
      StructField("content_type", StringType),
      StructField("checksum", StringType)))
    val src = Literal.create(InternalRow(UTF8String.fromString(fileUri), 2, 5,
      UTF8String.fromString("text/plain"), UTF8String.fromString("v1")), srcType)
    checkEvaluation(cast(src, FileType()), fileRow(offset = 2L))
  }

  test("cast struct to FILE: null optional fields stay null") {
    val src = publicFileLiteral(offset = null, size = null, contentType = null, checksum = null)
    checkEvaluation(
      cast(src, FileType()), fileRow(size = null, contentType = null, checksum = null))
  }

  test("cast struct to FILE: a null struct is a null FILE") {
    checkEvaluation(cast(Literal.create(null, StructType(FileType.PUBLIC_FIELDS)), FileType()),
      null)
  }

  test("cast struct to FILE: an empty uri is kept") {
    checkEvaluation(cast(publicFileLiteral(uri = ""), FileType()), fileRow(uri = ""))
  }

  test("cast struct to FILE: null uri fails with CAST_TO_FILE_TYPE.NULL_URI") {
    val c = cast(publicFileLiteral(uri = null), FileType())
    val parameters = Map("sourceType" -> toSQLType(StructType(FileType.PUBLIC_FIELDS)))
    checkErrorInExpression[SparkRuntimeException](c, "CAST_TO_FILE_TYPE.NULL_URI", parameters)
    if (evalMode != EvalMode.TRY) {
      checkError(
        exception = intercept[SparkRuntimeException](c.eval(InternalRow.empty)),
        condition = "CAST_TO_FILE_TYPE.NULL_URI",
        sqlState = "22023",
        parameters = parameters)
    }
  }

  test("cast nested structs to FILE") {
    val struct = StructType(FileType.PUBLIC_FIELDS)
    val array = Literal.create(
      new GenericArrayData(Array[Any](publicFileLiteral().value, null)), ArrayType(struct))
    checkEvaluation(cast(array, ArrayType(FileType())), Seq(fileRow(), null))
    val map = Literal.create(
      ArrayBasedMapData(Array[Any](UTF8String.fromString("k")),
        Array[Any](publicFileLiteral().value)),
      MapType(StringType, struct))
    checkEvaluation(cast(map, MapType(StringType, FileType())), Map("k" -> fileRow()))
    val outer = Literal.create(
      InternalRow(publicFileLiteral().value, 1),
      new StructType().add("f", struct).add("i", IntegerType))
    checkEvaluation(cast(outer, new StructType().add("f", FileType()).add("i", IntegerType)),
      InternalRow(fileRow(), 1))
  }

  test("cast struct to FILE: needs the time zone when a field cast does") {
    def fileStruct(uriType: DataType): StructType =
      StructType(StructField("uri", uriType) +: FileType.PUBLIC_FIELDS.drop(1))
    Seq(TimestampType, ArrayType(TimestampType), VariantType).foreach { t =>
      assert(Cast.needsTimeZone(fileStruct(t), FileType()), t)
      assert(Cast.needsTimeZone(ArrayType(fileStruct(t)), ArrayType(FileType())), t)
      assert(Cast.needsTimeZone(
        new StructType().add("f", fileStruct(t)), new StructType().add("f", FileType())), t)
    }
    Seq(StringType, TimestampNTZType).foreach { t =>
      assert(!Cast.needsTimeZone(fileStruct(t), FileType()), t)
    }
    val ts = Literal.create(InternalRow(0L, null, 5L, null, null), fileStruct(TimestampType))
    val utc = cast(ts, FileType(), Some("UTC"))
    val la = cast(ts, FileType(), Some("America/Los_Angeles"))
    assert(!utc.semanticEquals(la))
    assert(utc.canonicalized != la.canonicalized)
  }

  test("cast struct to FILE: TRY does not put a FILE into a slot that is not nullable") {
    val struct = StructType(FileType.PUBLIC_FIELDS)
    val pairs = Seq(
      new StructType().add("f", struct, nullable = false) ->
        new StructType().add("f", FileType(), nullable = false),
      ArrayType(struct, containsNull = false) -> ArrayType(FileType(), containsNull = false),
      MapType(StringType, struct, valueContainsNull = false) ->
        MapType(StringType, FileType(), valueContainsNull = false),
      ArrayType(ArrayType(struct, containsNull = false)) ->
        ArrayType(ArrayType(FileType(), containsNull = false)))
    pairs.foreach { case (from, to) =>
      val result = cast(Literal.create(null, from), to).checkInputDataTypes()
      // Under TRY a struct without a uri becomes NULL, which the slot cannot hold; the other
      // modes fail on such a value instead.
      assert(result.isFailure == (evalMode == EvalMode.TRY), s"$from -> $to: $result")
      assert(cast(Literal.create(null, from), to.asNullable).checkInputDataTypes().isSuccess,
        s"$from -> ${to.asNullable}")
    }
  }

  test("cast struct to FILE: a FLOAT or DOUBLE field makes the cast not total") {
    def fileStruct(uriType: DataType): StructType =
      StructType(StructField("uri", uriType) +: FileType.PUBLIC_FIELDS.drop(1))
    // The uri renders -0.0 and 0.0, which are equal, as different strings.
    Seq(FloatType, DoubleType).foreach { t =>
      Seq(
        fileStruct(t) -> FileType(),
        ArrayType(fileStruct(t)) -> ArrayType(FileType()),
        MapType(StringType, fileStruct(t)) -> MapType(StringType, FileType()),
        new StructType().add("f", fileStruct(t)) -> new StructType().add("f", FileType())
      ).foreach { case (from, to) =>
        assert(!Cast.isTotalCast(from, to, evalMode), s"$from -> $to")
      }
    }
    // A struct of STRING and BIGINT fields casts to a FILE without failing only under TRY.
    assert(Cast.isTotalCast(StructType(FileType.PUBLIC_FIELDS), FileType(), evalMode) ==
      (evalMode == EvalMode.TRY))
  }

  test("cast variant to FILE: a FILE in a slot that is not nullable is rejected") {
    // A missing key, or under TRY an invalid FILE object, gives a NULL FILE, which the slot
    // cannot hold.
    val objectWithRequiredFile =
      SqlObjectType(Array(StructField("f", FileType(), nullable = false)))
    val rejected = Seq(
      objectWithRequiredFile,
      ArrayType(objectWithRequiredFile),
      new StructType().add("o", objectWithRequiredFile),
      new StructType().add("f", FileType(), nullable = false),
      ArrayType(FileType(), containsNull = false),
      MapType(StringType, FileType(), valueContainsNull = false),
      new StructType().add("s", new StructType().add("f", FileType(), nullable = false)),
      ArrayType(new StructType().add("f", FileType(), nullable = false)))
    rejected.foreach { to =>
      val result = cast(Literal.create(null, VariantType), to).checkInputDataTypes()
      assert(result.isFailure, s"VARIANT -> $to: $result")
    }
    val accepted = Seq(
      SqlObjectType(Array(StructField("f", FileType()))),
      new StructType().add("f", FileType()),
      ArrayType(FileType()),
      MapType(StringType, FileType()))
    accepted.foreach { to =>
      val result = cast(Literal.create(null, VariantType), to).checkInputDataTypes()
      assert(result.isSuccess, s"VARIANT -> $to: $result")
    }
    // Any non-nullable slot is rejected by default for the same reason (SPARK-61831), so check
    // with the legacy conf that allows the others that this rule still rejects a FILE slot, and
    // only a FILE slot.
    withSQLConf(SQLConf.LEGACY_VARIANT_CAST_ALLOW_NON_NULLABLE_TARGET.key -> "true") {
      rejected.foreach { to =>
        val result = cast(Literal.create(null, VariantType), to).checkInputDataTypes()
        assert(result.isFailure, s"VARIANT -> $to: $result")
      }
      val to = new StructType().add("s", new StructType().add("a", IntegerType), nullable = false)
      val result = cast(Literal.create(null, VariantType), to).checkInputDataTypes()
      assert(result.isSuccess, s"VARIANT -> $to: $result")
    }
    checkEvaluation(
      cast(parseVariant("""{"g": 1}"""), new StructType().add("f", FileType())),
      InternalRow(null))
  }

  test("cast map to FILE keys: a FILE map key is rejected in every mode") {
    // A map key cannot be a FILE, so a cast does not build one either.
    val struct = StructType(FileType.PUBLIC_FIELDS)
    Seq(true, false).foreach { valueContainsNull =>
      Seq(
        MapType(struct, IntegerType, valueContainsNull) ->
          MapType(FileType(), IntegerType, valueContainsNull),
        MapType(ArrayType(struct), IntegerType, valueContainsNull) ->
          MapType(ArrayType(FileType()), IntegerType, valueContainsNull),
        ArrayType(MapType(struct, IntegerType, valueContainsNull)) ->
          ArrayType(MapType(FileType(), IntegerType, valueContainsNull))
      ).foreach { case (from, to) =>
        val result = cast(Literal.create(null, from), to).checkInputDataTypes()
        assert(result.isFailure, s"$from -> $to: $result")
      }
    }
    // A map that already has FILE keys still casts, as do FILE map values.
    Seq(
      MapType(FileType.external, IntegerType) -> MapType(FileType(), IntegerType),
      MapType(StringType, struct) -> MapType(StringType, FileType())
    ).foreach { case (from, to) =>
      val result = cast(Literal.create(null, from), to).checkInputDataTypes()
      assert(result.isSuccess, s"$from -> $to: $result")
    }
  }

  test("cast variant to FILE: returns the FILE value") {
    val variant = parseVariant(
      s"""{"uri":"$fileUri","offset":null,"size":5,""" +
        """"content_type":"text/plain","checksum":"v1"}""")
    checkEvaluation(cast(variant, FileType()), fileRow())
  }

  test("cast variant to FILE: case-insensitive field names") {
    val variant = parseVariant(
      s"""{"URI":"$fileUri","Size":5,"Content_Type":"text/plain","CHECKSUM":"v1"}""")
    // Keys match the FILE fields case-insensitively, whatever spark.sql.caseSensitive says.
    Seq("true", "false").foreach { caseSensitive =>
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive) {
        checkEvaluation(cast(variant, FileType()), fileRow())
      }
    }
  }

  test("cast variant to FILE: other keys and inline are ignored") {
    val variant = parseVariant(
      s"""{"uri":"$fileUri","size":5,"content_type":"text/plain","checksum":"v1",""" +
        """"inline":"SU5MSU5F","extra":"z"}""")
    checkEvaluation(cast(variant, FileType()), fileRow())
  }

  test("cast variant to FILE: missing optional fields stay null") {
    checkEvaluation(cast(parseVariant(s"""{"uri":"$fileUri"}"""), FileType()),
      fileRow(size = null, contentType = null, checksum = null))
  }

  test("cast variant to FILE: null or missing uri fails with CAST_TO_FILE_TYPE.NULL_URI") {
    Seq("""{"uri":null,"size":5}""", """{"size":5,"content_type":"text/plain"}""").foreach {
      json =>
        checkErrorInExpression[SparkRuntimeException](
          cast(parseVariant(json), FileType()),
          "CAST_TO_FILE_TYPE.NULL_URI",
          Map("sourceType" -> toSQLType(VariantType)))
    }
  }

  test("cast variant to FILE: a field given twice fails with CAST_TO_FILE_TYPE.DUPLICATE_FIELD") {
    Seq("true", "false").foreach { caseSensitive =>
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive) {
        checkErrorInExpression[SparkRuntimeException](
          cast(parseVariant("""{"uri":"a","URI":"b","size":5}"""), FileType()),
          "CAST_TO_FILE_TYPE.DUPLICATE_FIELD",
          Map("sourceType" -> toSQLType(VariantType), "fieldName" -> "`uri`"))
        // The error names the FILE field, not the key as the variant spells it.
        checkErrorInExpression[SparkRuntimeException](
          cast(parseVariant("""{"uri":"a","SIZE":1,"Size":2}"""), FileType()),
          "CAST_TO_FILE_TYPE.DUPLICATE_FIELD",
          Map("sourceType" -> toSQLType(VariantType), "fieldName" -> "`size`"))
      }
    }
  }

  test("cast variant to nested FILE") {
    val array = parseVariant(s"""[{"uri":"$fileUri","size":5,"content_type":"text/plain",""" +
      """"checksum":"v1"},null]""")
    checkEvaluation(cast(array, ArrayType(FileType())), Seq(fileRow(), null))
    assert(cast(array, ArrayType(FileType.external)).checkInputDataTypes().isFailure)
  }

  test("SPARK-62167: an OBJECT cast depends on the time zone as its attributes do") {
    def objectType(dataType: DataType): SqlObjectType =
      SqlObjectType(Array(StructField("v", dataType)))
    def sameInBothZones(from: DataType, to: DataType): Boolean = {
      val child = AttributeReference("o", from)()
      Cast(child, to, Some("UTC")).semanticEquals(Cast(child, to, Some("America/Los_Angeles")))
    }
    // SPARK-62169: the attributes are matched by name. By position, the result would be different.
    val zoned = SqlObjectType(Array(
      StructField("t", TimestampType), StructField("d", LongType)))
    val reordered = SqlObjectType(Array(
      StructField("d", IntegerType), StructField("t", StringType)))
    val notZoned = SqlObjectType(Array(
      StructField("t", TimestampType), StructField("s", StringType)))
    val notZonedReordered = SqlObjectType(Array(
      StructField("s", StringType), StructField("t", TimestampType)))
    Seq(
      (objectType(TimestampNTZType), objectType(TimestampType), true),
      (objectType(IntegerType), objectType(LongType), false),
      (zoned, reordered, true),
      (notZoned, notZonedReordered, false),
      // The fields of a STRUCT are matched by position.
      (StructType(zoned.fields), StructType(reordered.fields), false),
      (StructType(notZoned.fields), StructType(notZonedReordered.fields), true)
    ).foreach { case (from, to, expected) =>
      assert(Cast.needsTimeZone(from, to) === expected, s"$from, $to")
      assert(sameInBothZones(from, to) === !expected, s"$from, $to")
    }
  }

  protected def objectType(fields: (String, DataType)*): SqlObjectType =
    SqlObjectType(fields.map { case (name, dt) => StructField(name, dt) }.toArray)

  protected def structType(fields: (String, DataType)*): StructType =
    StructType(fields.map { case (name, dt) => StructField(name, dt) })

  protected def userCast(
      value: Any,
      from: DataType,
      to: DataType,
      modifier: Option[CastModifier.Value] = None): Cast = {
    val userCast = cast(Literal.create(value, from), to).copy(modifier = modifier)
    userCast.setTagValue(Cast.USER_SPECIFIED_CAST, ())
    // A cast to an OBJECT is not resolved without the case sensitivity of its names.
    assert(!userCast.resolved || !to.existsRecursively(_.isInstanceOf[SqlObjectType]))
    Cast.recordCaseSensitivity(userCast, SQLConf.get)
    userCast
  }

  test("SPARK-62168: a user CAST converts between OBJECT types with the same names") {
    val from = objectType("a" -> IntegerType, "o" -> objectType("b" -> StringType))
    val to = objectType("a" -> LongType, "o" -> objectType("b" -> IntegerType))
    checkEvaluation(userCast(Row(1, Row("2")), from, to), Row(1L, Row(2)))
    checkEvaluation(userCast(Row(null, null), from, to), Row(null, null))
    checkEvaluation(userCast(null, from, to), null)
    checkEvaluation(
      userCast(Seq(Row(1, Row("2")), null), ArrayType(from), ArrayType(to)),
      Seq(Row(1L, Row(2)), null))

    // SPARK-62169: the attributes are matched by name.
    val reordered = objectType("o" -> objectType("b" -> IntegerType), "a" -> LongType)
    checkEvaluation(userCast(Row(1, Row("2")), from, reordered), Row(Row(2), 1L))
    checkEvaluation(userCast(Row(1, null), from, reordered), Row(null, 1L))
    checkEvaluation(userCast(null, from, reordered), null)
    checkEvaluation(
      userCast(Seq(Row(1, Row("2")), null), ArrayType(from), ArrayType(reordered)),
      Seq(Row(Row(2), 1L), null))
    Seq(Cast.BY_VARIABLE_ASSIGNMENT, Cast.BY_TABLE_INSERTION, Cast.OBJECT_COMPARISON)
      .foreach { tag =>
        val other = cast(Literal.create(null, from), reordered)
        other.setTagValue(tag, ())
        assert(other.checkInputDataTypes().isFailure, tag)
      }

    // An exact match wins over one that ignores the case, which must not be ambiguous.
    def objectWithNames(names: String*): DataType = objectType(names.map(_ -> IntegerType): _*)
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      checkEvaluation(
        userCast(Row(1, 2, 3), objectWithNames("a", "A", "b"), objectWithNames("B", "A", "a")),
        Row(3, 2, 1))
      assert(userCast(null, objectWithNames("aB", "Ab", "c"), objectWithNames("ab", "Ab", "c"))
        .checkInputDataTypes().isFailure)
      // The first pair is E with an acute accent, and the second one a dotless i and an I, whose
      // lower-case names differ.
      // scalastyle:off nonascii
      checkEvaluation(
        userCast(Row(1, 2), objectWithNames("\u00c9", "\u0131"), objectWithNames("I", "\u00e9")),
        Row(2, 1))
      // scalastyle:on nonascii
      // Both target attributes match `a`.
      assert(userCast(null, objectWithNames("a", "B"), objectWithNames("A", "a"))
        .checkInputDataTypes().isFailure)
      // An assignment does not reorder attributes, and the exact matches of `a` and `A` are in
      // another order.
      Seq(Cast.BY_VARIABLE_ASSIGNMENT, Cast.BY_TABLE_INSERTION).foreach { tag =>
        def isAccepted(from: DataType, to: DataType): Boolean = {
          val assignment = cast(Literal.create(null, from), to)
          assignment.setTagValue(tag, ())
          Cast.recordCaseSensitivity(assignment, SQLConf.get)
          assignment.checkInputDataTypes().isSuccess
        }
        assert(!isAccepted(objectWithNames("a", "A"), objectWithNames("A", "a")), tag)
        assert(isAccepted(objectWithNames("a", "B"), objectWithNames("A", "b")), tag)
      }
    }
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      checkEvaluation(
        userCast(Row(1, 2), objectWithNames("a", "A"), objectWithNames("A", "a")), Row(2, 1))
      // scalastyle:off nonascii
      Seq("a" -> "A", "\u00c9" -> "\u00e9", "\u0131" -> "I").foreach { case (from, to) =>
        // scalastyle:on nonascii
        assert(userCast(null, objectWithNames(from, "b"), objectWithNames("b", to))
          .checkInputDataTypes().isFailure, from)
      }
    }

    // Without a tag, a cast between OBJECT types may change only field metadata and make
    // attributes or their nested values nullable, so it does not convert INT to BIGINT or
    // STRING to INT here.
    assert(cast(Literal.create(null, from), to).checkInputDataTypes().isFailure)
    Seq(
      objectType("a" -> LongType),
      objectType("a" -> LongType, "o" -> objectType("c" -> StringType))).foreach { target =>
      assert(userCast(null, from, target).checkInputDataTypes().isFailure, target.sql)
      assert(userCast(null, target, from).checkInputDataTypes().isFailure, target.sql)
    }
  }

  test("SPARK-63483: an up-cast turns each CHAR or VARCHAR attribute into a STRING on its own") {
    def obj(a: DataType, b: DataType, nullable: Boolean = true): SqlObjectType =
      SqlObjectType(Array(StructField("a", a, nullable), StructField("b", b)))
    def check(from: SqlObjectType, to: SqlObjectType, expected: Boolean): Unit = {
      Seq[DataType => DataType](
        identity,
        ArrayType(_),
        MapType(StringType, _),
        t => new StructType().add("s", t),
        t => SqlObjectType(Array(StructField("o", t)))).foreach { wrap =>
        val (f, t) = (wrap(from), wrap(to))
        withClue(s"$f to $t: ") {
          assert(Cast.canUpCast(f, t) === expected)
          assert(Cast.canCast(f, t) === expected)
          assert(Cast.canAnsiCast(f, t) === expected)
        }
      }
    }
    val (char3, varchar3) = (CharType(3), VarcharType(3))
    val lcase = StringType("UTF8_LCASE")
    Seq(
      obj(char3, char3) -> obj(char3, StringType),
      obj(char3, char3) -> obj(StringType, char3),
      obj(char3, char3) -> obj(StringType, StringType),
      obj(char3, varchar3) -> obj(char3, StringType),
      obj(char3, varchar3, nullable = false) -> obj(StringType, varchar3),
      obj(CharType(3, lcase.collationId), char3) -> obj(lcase, char3),
      obj(ArrayType(char3), char3) -> obj(ArrayType(StringType), char3),
      obj(MapType(char3, varchar3), char3) -> obj(MapType(StringType, StringType), char3),
      obj(MapType(char3, varchar3), char3) -> obj(MapType(char3, StringType), char3),
      obj(new StructType().add("x", char3), char3) ->
        obj(new StructType().add("x", StringType), char3)
    ).foreach { case (from, to) => check(from, to, expected = true) }
    Seq(
      obj(StringType, char3) -> obj(char3, char3),
      obj(char3, char3) -> obj(CharType(5), char3),
      obj(varchar3, char3) -> obj(char3, char3),
      obj(char3, char3) -> obj(lcase, char3),
      obj(char3, char3) -> obj(StringType, char3, nullable = false),
      obj(ArrayType(StringType), char3) -> obj(ArrayType(char3), char3),
      obj(ArrayType(char3), char3) -> obj(ArrayType(lcase), char3),
      obj(MapType(StringType, StringType), char3) -> obj(MapType(char3, varchar3), char3),
      obj(new StructType().add("x", StringType), char3) ->
        obj(new StructType().add("x", char3), char3)
    ).foreach { case (from, to) => check(from, to, expected = false) }
  }

  test("SPARK-62170: a user CAST converts between STRUCT and OBJECT types") {
    val struct = structType(
      "a" -> IntegerType, "s" -> structType("b" -> StringType, "c" -> StringType))
    val obj = objectType(
      "s" -> objectType("c" -> IntegerType, "b" -> IntegerType), "a" -> LongType)
    // The names do not matter for a STRUCT.
    val target = structType(
      "a" -> structType("b" -> StringType, "x" -> LongType), "a" -> IntegerType)
    // Each value with its source type, target type and result.
    val casts = Seq[(Any, DataType, DataType, Any)](
      (Row(1, Row("2", "3")), struct, obj, Row(Row(3, 2), 1L)),
      (Row(null, Row(null, "3")), struct, obj, Row(Row(3, null), null)),
      (Row(1, null), struct, obj, Row(null, 1L)),
      (null, struct, obj, null),
      (Row(Row(3, 2), 1L), obj, target, Row(Row("3", 2L), 1)),
      (Row(null, 1L), obj, target, Row(null, 1)),
      (null, obj, target, null),
      (Seq(Row(1, Row("2", "3")), null), ArrayType(struct), ArrayType(obj),
        Seq(Row(Row(3, 2), 1L), null)),
      (Map(1 -> Row(Row(3, 2), 1L)), MapType(IntegerType, obj), MapType(StringType, target),
        Map("1" -> Row(Row("3", 2L), 1))),
      // Both directions in one cast.
      (Row(Row(1, Row("2", "3")), Row(Row(3, 2), 1L)), objectType("x" -> struct, "y" -> obj),
        objectType("y" -> target, "x" -> obj), Row(Row(Row("3", 2L), 1), Row(Row(3, 2), 1L))),
      // Only the kind of the type changes.
      (Row(1, Row("2", "3")), struct, SqlObjectType(struct.fields), Row(1, Row("2", "3"))),
      (Row(1, Row("2", "3")), SqlObjectType(struct.fields), struct, Row(1, Row("2", "3"))))
    casts.foreach { case (value, from, to, expected) =>
      val withResult = userCast(value, from, to)
      assert(withResult.checkInputDataTypes().isSuccess, s"$from -> $to")
      // TryCastSuite checks when the result of a TRY_CAST can be NULL.
      if (evalMode != EvalMode.TRY) assert(withResult.nullable === (value == null))
      checkEvaluation(withResult, expected)
      // Everything else converts only between OBJECT types.
      val implicitCast = cast(Literal.create(null, from), to)
      assert(implicitCast.checkInputDataTypes().isFailure, s"$from -> $to")
      Seq(Cast.BY_VARIABLE_ASSIGNMENT, Cast.BY_TABLE_INSERTION, Cast.OBJECT_COMPARISON)
        .foreach { tag =>
          val other = cast(Literal.create(null, from), to)
          other.setTagValue(tag, ())
          assert(other.checkInputDataTypes().isFailure, s"$tag: $from -> $to")
        }
      assert(!Cast.canUpCast(from, to), s"$from -> $to")
      assert(!Cast.canANSIStoreAssign(from, to), s"$from -> $to")
      assert(!Cast.canAssignDefaultValue(from, to), s"$from -> $to")
    }
  }

  test("SPARK-62170: a user CAST of a STRUCT to an OBJECT needs the same names") {
    def ints(names: String*): Seq[(String, DataType)] = names.map(_ -> IntegerType)
    // An exact match wins over one that ignores the case.
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      checkEvaluation(
        userCast(Row(1, 2, 3), structType(ints("a", "A", "b"): _*),
          objectType(ints("B", "A", "a"): _*)),
        Row(3, 2, 1))
    }
    Seq(
      Seq("a", "a") -> Seq("a", "b"),
      Seq("a", "a") -> Seq("a", "A"),
      Seq("a", "a", "b") -> Seq("a", "b"),
      Seq("a", "a", "b") -> Seq("a", "A", "b"),
      Seq("a", "A") -> Seq("a", "b"),
      Seq("aB", "Ab", "c") -> Seq("ab", "Ab", "c"),
      Seq("a", "b") -> Seq("a", "c"),
      Seq("a", "b") -> Seq("a"),
      Seq("a") -> Seq("a", "b"),
      Nil -> Seq("a")).foreach { case (from, to) =>
      Seq[(DataType, DataType)](
        structType(ints(from: _*): _*) -> objectType(ints(to: _*): _*),
        ArrayType(structType(ints(from: _*): _*)) -> ArrayType(objectType(ints(to: _*): _*))
      ).foreach { case (fromType, toType) =>
        assert(userCast(null, fromType, toType).checkInputDataTypes().isFailure, s"$from -> $to")
      }
    }
    // A cast to a STRUCT needs the same number of fields.
    assert(userCast(null, objectType(ints("a", "b"): _*), structType(ints("a"): _*))
      .checkInputDataTypes().isFailure)
    assert(userCast(null, objectType(ints("a"): _*), structType(ints("a", "b"): _*))
      .checkInputDataTypes().isFailure)
  }

  test("SPARK-62170: a CAST between STRUCT and OBJECT only relaxes nullability") {
    val metadata = new MetadataBuilder().putString("k", "v").build()
    def fields(nullable: Boolean, dt: DataType, metadata: Metadata): Array[StructField] =
      Array(StructField("a", dt, nullable, metadata))
    Seq[Array[StructField] => DataType](StructType(_), SqlObjectType(_)).permutations.foreach {
      case Seq(source, target) =>
        Seq(IntegerType -> Row(1), LongType -> Row(1L)).foreach { case (toType, expected) =>
          def result(fromNullable: Boolean, toNullable: Boolean): Cast =
            userCast(Row(1), source(fields(fromNullable, IntegerType, metadata)),
              target(fields(toNullable, toType, Metadata.empty)))
          Seq(false -> false, false -> true, true -> true).foreach { case (from, to) =>
            checkEvaluation(result(from, to), expected)
          }
          assert(result(fromNullable = true, toNullable = false).checkInputDataTypes().isFailure)
        }
        assert(!Cast.forceNullable(
          source(fields(false, StringType, metadata)),
          target(fields(true, IntegerType, metadata))))
    }
  }

  test("SPARK-62170: a cast between STRUCT and OBJECT needs the time zone of the values it casts") {
    // The names decide which values the cast to an OBJECT converts.
    assert(Cast.needsTimeZone(
      structType("t" -> StringType, "n" -> LongType),
      objectType("n" -> StringType, "t" -> TimestampType)))
    assert(!Cast.needsTimeZone(
      structType("t" -> TimestampType, "n" -> StringType),
      objectType("n" -> StringType, "t" -> TimestampType)))
    // And the positions decide it for a cast to a STRUCT.
    assert(Cast.needsTimeZone(
      objectType("t" -> TimestampType, "n" -> LongType),
      structType("n" -> StringType, "t" -> LongType)))
    assert(!Cast.needsTimeZone(
      objectType("t" -> TimestampType, "n" -> StringType),
      structType("n" -> TimestampType, "t" -> StringType)))
  }

  /** The cast that keeps the names of a STRUCT below a cast to an OBJECT. */
  private def namesCast(child: Expression, dataType: DataType): Cast =
    Cast(child, dataType, UTC_OPT, EvalMode.LEGACY)

  test("SPARK-62170: a cast to an OBJECT keeps the names of the STRUCT when its child changes") {
    val to = objectType("b" -> LongType, "a" -> LongType)
    def attribute(names: String*): Attribute =
      AttributeReference("s", structType(names.map(_ -> LongType): _*))()
    val original = cast(attribute("a", "b"), to, UTC_OPT)
    original.setTagValue(Cast.USER_SPECIFIED_CAST, ())
    Cast.recordCaseSensitivity(original, SQLConf.get)
    val otherNames = attribute("b", "a")
    val changed = original.withNewChildren(Seq(otherNames)).asInstanceOf[Cast]
    assert(changed.child === namesCast(otherNames, original.child.dataType))
    assert(changed.resolved)
    assert(changed.withNewChildren(Seq(changed.child.clone())) === changed)
    val sameNames = attribute("a", "b")
    assert(original.withNewChildren(Seq(sameNames)).children === Seq(sameNames))
    // The attributes have the same type, but the children do not.
    val renamed = cast(sameNames, otherNames.dataType, UTC_OPT)
    assert(original.withNewChildren(Seq(renamed)).children ===
      Seq(namesCast(renamed, original.child.dataType)))
    // The same for a subquery and for arguments that are not children.
    def subquery(attribute: Attribute): Expression = ScalarSubquery(LocalRelation(attribute))
    def field(names: String*): Expression =
      GetStructField(AttributeReference("t", structType(
        "x" -> structType(names.map(_ -> LongType): _*),
        "y" -> structType(names.reverse.map(_ -> LongType): _*)))(), 0)
    def json(names: String*): Expression = JsonToStructs(
      structType(names.map(_ -> LongType): _*), Map.empty, AttributeReference("j", StringType)(),
      UTC_OPT)
    val x = field("a", "b").asInstanceOf[GetStructField]
    Seq(
      subquery(attribute("a", "b")) -> subquery(attribute("b", "a")),
      subquery(attribute("a", "b")) ->
        ScalarSubquery(Project(Seq(Alias(renamed, "s")()), LocalRelation(sameNames))),
      x -> x.copy(ordinal = 1),
      json("a", "b") -> json("b", "a")).foreach { case (oldChild, newChild) =>
      val withOldChild = cast(oldChild, to, UTC_OPT)
      withOldChild.setTagValue(Cast.USER_SPECIFIED_CAST, ())
      Cast.recordCaseSensitivity(withOldChild, SQLConf.get)
      assert(withOldChild.resolved)
      val withNewChild = withOldChild.withNewChildren(Seq(newChild))
      assert(withNewChild.children === Seq(namesCast(newChild, original.child.dataType)))
      assert(withNewChild.resolved)
    }
    Seq(subquery(attribute("a", "b")) -> subquery(attribute("a", "b")), x -> field("a", "b"),
      json("a", "b") -> json("a", "b")).foreach { case (oldChild, newChild) =>
      assert(original.withNewChildren(Seq(oldChild)).withNewChildren(Seq(newChild)).children ===
        Seq(newChild))
    }
  }

  test("SPARK-62170: a cast keeps the names of a STRUCT, but the nullability of its new child") {
    def field(name: String, dataType: DataType, nullable: Boolean): StructField =
      StructField(name, dataType, nullable)
    def replaceChild(from: DataType, to: DataType, newChild: DataType): (Cast, Attribute) = {
      val original = cast(AttributeReference("s", from)(), to, UTC_OPT)
      original.setTagValue(Cast.USER_SPECIFIED_CAST, ())
      Cast.recordCaseSensitivity(original, SQLConf.get)
      assert(original.resolved)
      val attribute = AttributeReference("s", newChild)()
      val changed = original.withNewChildren(Seq(attribute)).asInstanceOf[Cast]
      assert(changed.resolved && changed.child.resolved)
      (changed, attribute)
    }
    val to = objectType("b" -> LongType, "a" -> LongType)
    Seq(true, false).foreach { oldNullable =>
      Seq((true, false), (false, true), (false, false), (true, true)).foreach { case (n1, n2) =>
        val from = StructType(Seq("a", "b").map(field(_, LongType, oldNullable)))
        val (changed, attribute) = replaceChild(from, to,
          StructType(Seq(field("b", LongType, n1), field("a", LongType, n2))))
        assert(changed.child === namesCast(attribute,
          StructType(Seq(field("a", LongType, n1), field("b", LongType, n2)))))
        // The added cast returns its input, so it has no code of its own.
        val bound = BindReferences.bindReference[Expression](changed.child, Seq(attribute))
        val ctx = new CodegenContext
        assert(bound.genCode(ctx).code.toString ===
          bound.children.head.genCode(new CodegenContext).code.toString)
        checkEvaluation(BindReferences.bindReference[Expression](changed, Seq(attribute)),
          Row(4L, 3L), InternalRow(InternalRow(3L, 4L)))
      }
    }

    // An ANSI cast does not accept a NOT NULL field of type VARIANT.
    def withVariant(names: String*): StructType = StructType(
      names.zip(Seq(IntegerType, VariantType)).map { case (n, dt) => field(n, dt, false) })
    val (variant, renamed) = replaceChild(
      withVariant("a", "b"), objectType("b" -> VariantType, "a" -> IntegerType),
      withVariant("x", "y"))
    assert(variant.child === namesCast(renamed, withVariant("a", "b")))

    // The attributes of an OBJECT in the STRUCT become NOT NULL.
    def k(nullable: Boolean): SqlObjectType =
      SqlObjectType(Array(field("k", IntegerType, nullable)))
    val (nested, attribute) = replaceChild(
      structType("a" -> k(true), "b" -> k(false)),
      objectType("b" -> k(true), "a" -> k(true)),
      structType("b" -> k(false), "a" -> k(false)))
    checkEvaluation(BindReferences.bindReference[Expression](nested, Seq(attribute)),
      Row(Row(4), Row(3)), InternalRow(InternalRow(InternalRow(3), InternalRow(4))))
  }

  test("SPARK-62170: a cast keeps the names of a STRUCT inside of an OBJECT") {
    def field(name: String, dataType: DataType, nullable: Boolean): StructField =
      StructField(name, dataType, nullable)
    def struct(first: String, second: String, nullable: Boolean): StructType =
      StructType(Seq(field(first, LongType, nullable), field(second, LongType, !nullable)))
    def o(dataType: DataType, nullable: Boolean): SqlObjectType =
      SqlObjectType(Array(field("p", dataType, nullable)))
    val target = objectType("b" -> LongType, "a" -> LongType)
    val input = InternalRow(InternalRow(10L, 20L))
    val result = Row(Row(20L, 10L))
    val wrappers = Seq[(DataType => DataType, Any, Any)](
      (identity, input, result),
      (dt => structType("x" -> dt), InternalRow(input), Row(result)),
      (dt => objectType("x" -> dt), InternalRow(input), Row(result)),
      (dt => ArrayType(dt), new GenericArrayData(Array[Any](input)), Seq(result)),
      (dt => MapType(IntegerType, dt),
        new ArrayBasedMapData(new GenericArrayData(Array[Any](1)),
          new GenericArrayData(Array[Any](input))), Map(1 -> result)))
    for {
      (wrap, value, expected) <- wrappers
      nullable <- Seq(true, false)
      to <- Seq(objectType("p" -> target), structType("p" -> target))
    } {
      val from = wrap(o(struct("a", "b", nullable = true), nullable = true))
      val original = cast(AttributeReference("s", from)(), wrap(to), UTC_OPT)
      original.setTagValue(Cast.USER_SPECIFIED_CAST, ())
      Cast.recordCaseSensitivity(original, SQLConf.get)
      assert(original.resolved)
      val attribute =
        AttributeReference("s", wrap(o(struct("b", "a", nullable), nullable)))()
      val changed = original.withNewChildren(Seq(attribute)).asInstanceOf[Cast]
      val names = changed.child.asInstanceOf[Cast]
      assert(names === namesCast(attribute, wrap(o(struct("a", "b", nullable), nullable))))
      Seq(changed, SerializationUtils.clone(changed)).foreach { c =>
        assert(c.resolved && c.child.resolved)
      }
      assert(changed.canonicalized.resolved)
      // The added cast returns its input, so it has no code of its own.
      assert(names.generatesChildCode)
      val boundNames = BindReferences.bindReference[Expression](names, Seq(attribute))
      assert(boundNames.eval(InternalRow(value)).asInstanceOf[AnyRef] eq
        value.asInstanceOf[AnyRef])
      val bound = BindReferences.bindReference[Expression](changed, Seq(attribute))
      checkEvaluation(bound, expected, InternalRow(value))
      // Only the added cast accepts these types.
      assert(cast(attribute, names.dataType, UTC_OPT).checkInputDataTypes().isFailure)
      assert(!Cast.canCast(attribute.dataType, names.dataType))
      assert(!Cast.canUpCast(attribute.dataType, names.dataType))
      assert(!Cast.canANSIStoreAssign(attribute.dataType, names.dataType))
    }
    // The names of the attributes must be the same.
    val original = cast(AttributeReference("s", o(struct("a", "b", true), true))(),
      objectType("p" -> target), UTC_OPT)
    original.setTagValue(Cast.USER_SPECIFIED_CAST, ())
    Cast.recordCaseSensitivity(original, SQLConf.get)
    val otherAttribute = AttributeReference("s", objectType("q" -> struct("b", "a", true)))()
    assert(original.withNewChildren(Seq(otherAttribute)).children === Seq(otherAttribute))
  }

  test("SPARK-62170: a cast that does not match STRUCT field names keeps its new child") {
    val o = objectType("a" -> LongType)
    def struct(name: String): StructType = structType(name -> LongType, "o" -> o)
    Seq(
      struct("p") -> struct("x"),
      ArrayType(struct("p")) -> ArrayType(struct("x")),
      MapType(LongType, struct("p")) -> MapType(LongType, struct("x"))).foreach {
      case (from, to) =>
        val original = cast(AttributeReference("s", from)(), to, UTC_OPT)
        original.setTagValue(Cast.USER_SPECIFIED_CAST, ())
        Cast.recordCaseSensitivity(original, SQLConf.get)
        assert(original.resolved)
        val renamed = AttributeReference("s", from.transformRecursively {
          case s: StructType => StructType(s.head.copy(name = "q") +: s.tail)
        })()
        assert(original.withNewChildren(Seq(renamed)).children === Seq(renamed))
    }
  }

  private val addFields = Some(CastModifier.ADD_FIELDS)

  test("SPARK-62172: a user CAST with ADD FIELDS adds attributes that are NULL") {
    val fields = Seq[(String, DataType)]("a" -> StringType, "b" -> StringType)
    val added = SqlObjectType(Array(StructField("x", IntegerType, nullable = false)))
    val to = objectType("c" -> added, "B" -> IntegerType, "d" -> StringType, "a" -> IntegerType)
    val nestedTo = objectType(
      "z" -> TimestampType,
      "m" -> MapType(to, to),
      "l" -> ArrayType(to),
      "s" -> structType("x" -> to))
    Seq(structType(fields: _*), objectType(fields: _*)).foreach { from =>
      val value = Row("1", "2")
      val result = Row(null, 2, null, 1)
      val nestedFrom = objectType(
        "l" -> ArrayType(from), "m" -> MapType(from, from), "s" -> structType("y" -> from))
      Seq[(Any, DataType, DataType, Any)](
        (value, from, to, result),
        (Row(null, "2"), from, to, Row(null, 2, null, null)),
        (null, from, to, null),
        // Each OBJECT in the target can add attributes.
        (Row(Seq(value, null), Map(value -> value), Row(value)), nestedFrom, nestedTo,
          Row(null, Map(result -> result), Seq(result, null), Row(result)))
      ).foreach { case (value, from, to, expected) =>
        val withResult = userCast(value, from, to, addFields)
        assert(withResult.checkInputDataTypes().isSuccess, s"$from -> $to")
        if (evalMode != EvalMode.TRY) assert(withResult.nullable === (value == null))
        checkEvaluation(withResult, expected)
        // A cast that lost the modifier or the tag of a user CAST is not valid.
        assert(userCast(value, from, to).checkInputDataTypes().isFailure, s"$from -> $to")
        assert(withResult.copy().checkInputDataTypes().isFailure, s"$from -> $to")
        Seq(Cast.BY_VARIABLE_ASSIGNMENT, Cast.BY_TABLE_INSERTION, Cast.OBJECT_COMPARISON)
          .foreach { tag =>
            val other = cast(Literal.create(null, from), to)
            other.setTagValue(tag, ())
            assert(other.checkInputDataTypes().isFailure, s"$tag: $from -> $to")
          }
      }
      // Without a new attribute, the result is the one of the plain CAST.
      val sameNames = objectType("b" -> IntegerType, "a" -> StringType)
      checkEvaluation(userCast(value, from, sameNames, addFields), Row(2, "1"))
    }
    checkEvaluation(
      userCast(Row(), objectType(), objectType("a" -> IntegerType), addFields), Row(null))
    checkEvaluation(cast(Literal(null), to).copy(modifier = addFields), null)
  }

  test("SPARK-62172: a user CAST with ADD FIELDS needs a target for each source attribute") {
    def ints(names: String*): Seq[(String, DataType)] = names.map(_ -> IntegerType)
    def assertFails(from: DataType, to: DataType): Unit = {
      userCast(null, from, to, addFields).checkInputDataTypes() match {
        case mismatch: DataTypeMismatch =>
          assert(mismatch.errorSubClass === "CAST_WITHOUT_SUGGESTION", s"$from -> $to")
        case other => fail(s"$from -> $to: $other")
      }
    }
    Seq(
      Seq("a", "b") -> Seq("a"),
      Seq("a", "b") -> Seq("a", "c"),
      Seq("a", "b") -> Seq("a", "c", "d"),
      Seq("a", "a") -> Seq("a", "b"),
      Seq("a", "a") -> Seq("a", "b", "c"),
      Seq("a", "A") -> Seq("a", "b", "c"),
      Seq("aB", "Ab") -> Seq("ab", "b", "c")).foreach { case (from, to) =>
      val fromType = structType(ints(from: _*): _*)
      val toType = objectType(ints(to: _*): _*)
      assertFails(fromType, toType)
      assertFails(objectType("n" -> fromType), objectType("n" -> toType, "x" -> IntegerType))
      assertFails(
        objectType("n" -> ArrayType(fromType)),
        objectType("n" -> ArrayType(toType), "x" -> IntegerType))
    }

    val from = objectType(ints("a"): _*)
    val to = objectType(ints("a", "b"): _*)
    // The type of an attribute that both have must still be castable.
    assertFails(objectType("a" -> BooleanType), objectType("a" -> DateType, "b" -> IntegerType))
    // The target is an OBJECT, and the source an OBJECT or STRUCT.
    assertFails(from, structType(ints("a", "b"): _*))
    assertFails(from, structType(ints("a"): _*))
    assertFails(ArrayType(from), ArrayType(to))
    assertFails(VariantType, to)
    assertFails(IntegerType, to)
    // A STRUCT in the target does not get new fields.
    assertFails(
      objectType("n" -> from), objectType("n" -> structType(ints("a", "b"): _*)))
  }

  test("SPARK-62172: ADD FIELDS cannot add an attribute that is NOT NULL") {
    def notNull(name: String): StructField = StructField(name, IntegerType, nullable = false)
    def errorOf(from: DataType, to: DataType): Option[(String, Map[String, String])] =
      userCast(null, from, to, addFields).checkInputDataTypes() match {
        case mismatch: DataTypeMismatch =>
          Some(mismatch.errorSubClass -> mismatch.messageParameters)
        case _ => None
      }
    val to = SqlObjectType(Array(StructField("a", IntegerType), notNull("b c"), notNull("d")))
    Seq(structType("a" -> IntegerType), objectType("a" -> IntegerType)).foreach { from =>
      Seq[(DataType => DataType, String)](
        (identity, "`b c`"),
        (dt => objectType("i" -> IntegerType, "n" -> dt), "`n`.`b c`"),
        (dt => objectType("n" -> objectType("o" -> dt)), "`n`.`o`.`b c`"),
        (dt => objectType("l" -> ArrayType(dt)), "`l`.`element`.`b c`"),
        (dt => objectType("m" -> MapType(dt, IntegerType)), "`m`.`key`.`b c`"),
        (dt => objectType("m" -> MapType(IntegerType, dt)), "`m`.`value`.`b c`"),
        (dt => objectType("s" -> structType("f" -> dt)), "`s`.`f`.`b c`")
      ).foreach { case (nest, path) =>
        assert(errorOf(nest(from), nest(to)) === Some("OBJECT_ADD_FIELD_NOT_NULLABLE" -> Map(
          "srcType" -> toSQLType(nest(from)),
          "targetType" -> toSQLType(nest(to)),
          "attributeName" -> path)))
      }
    }

    // The error is another one if NOT NULL is not the reason.
    val nullable = StructField("b", IntegerType)
    Seq(
      // The target does not have the source attribute `x`, or the new attribute is nullable.
      objectType("a" -> IntegerType, "x" -> IntegerType) -> to,
      objectType("a" -> IntegerType) -> SqlObjectType(Array(notNull("a"), nullable)),
      objectType("a" -> BooleanType) -> objectType("a" -> DateType, "b" -> IntegerType)
    ).foreach { case (from, to) =>
      assert(errorOf(from, to).map(_._1) === Some("CAST_WITHOUT_SUGGESTION"), s"$from -> $to")
    }
    // An attribute of a new attribute has no value, so it can be NOT NULL.
    assert(errorOf(
      objectType("a" -> IntegerType),
      objectType("a" -> IntegerType, "n" -> SqlObjectType(Array(notNull("b"))))).isEmpty)
    // The names decide which attribute is new.
    val (from, both) = (objectType("A" -> IntegerType), Array(StructField("A", IntegerType)))
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      assert(errorOf(from, SqlObjectType(both :+ notNull("a"))).map(_._2("attributeName")) ===
        Some("`a`"))
      assert(errorOf(from, SqlObjectType(Array(StructField("a", IntegerType), notNull("b"))))
        .map(_._1) === Some("CAST_WITHOUT_SUGGESTION"))
    }
  }

  test("SPARK-62172: ADD FIELDS compares names that differ only in case like the plain CAST") {
    val from = objectType("A" -> IntegerType)
    val to = objectType("a" -> LongType, "b" -> LongType)
    val both = objectType("a" -> LongType, "A" -> LongType)
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      assert(userCast(null, from, to, addFields).checkInputDataTypes().isFailure)
    }
    // `a` is a new attribute next to `A`, also when the cast runs under the other setting.
    val casts = Seq(("false", to, Row(1L, null)), ("true", both, Row(null, 1L))).map {
      case (setting, target, expected) =>
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> setting) {
          userCast(Row(1), from, target, addFields) -> expected
        }
    }
    for ((addingCast, expected) <- casts; setting <- Seq("true", "false")) {
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> setting) {
        assert(addingCast.checkInputDataTypes().isSuccess)
        checkEvaluation(addingCast, expected)
      }
    }
  }

  test("SPARK-62172: a cast keeps the ADD FIELDS modifier when it is rebuilt") {
    val from = objectType("t" -> StringType)
    val to = objectType("x" -> IntegerType, "t" -> TimestampType)
    val original = userCast(Row("1970-01-01 00:00:00"), from, to, addFields)
    val zoned = original.withTimeZone("UTC").asInstanceOf[Cast]
    zoned.copyTagsFrom(original)
    checkEvaluation(zoned, Row(null, 0L))
    assert(zoned.resolved)
    Seq(
      original,
      original.copy(dataType = objectType("t" -> TimestampType)),
      zoned,
      zoned.clone(),
      zoned.canonicalized,
      zoned.withNewChildren(Seq(Literal.create(null, from))),
      zoned.transform { case Literal(_, dt) => Literal.create(null, dt) }).foreach { rebuilt =>
      assert(rebuilt.asInstanceOf[Cast].modifier === addFields)
    }
    assert(zoned.semanticEquals(zoned.clone()))
    // Also if the modifier has no effect.
    Seq(to, objectType("t" -> TimestampType)).foreach { dataType =>
      val withModifier = zoned.copy(dataType = dataType)
      val without = withModifier.copy(modifier = None)
      assert(withModifier !== without)
      assert(!withModifier.semanticEquals(without))
      assert(withModifier.sql === without.sql.stripSuffix(")") + " ADD FIELDS)")
      assert(withModifier.toString === without.toString.stripSuffix(")") + " ADD FIELDS)")
    }
  }

  private val renameFields = Some(CastModifier.RENAME_FIELDS)

  test("SPARK-62173: a user CAST with RENAME FIELDS matches the attributes by position") {
    val fields = Seq[(String, DataType)]("a" -> StringType, "b" -> StringType)
    // A cast by name reads the attributes of `swapped` in the other order.
    val swapped = objectType("b" -> IntegerType, "a" -> LongType)
    val renamed = objectType("b" -> IntegerType, "c" -> LongType)
    val value = Row("1", "2")
    val result = Row(1, 2L)
    for {
      from <- Seq(structType(fields: _*), objectType(fields: _*))
      to <- Seq(swapped, renamed)
    } {
      val nestedFrom = objectType(
        "l" -> ArrayType(from), "m" -> MapType(from, from), "s" -> structType("y" -> from),
        "t" -> from)
      // The names in a STRUCT can repeat.
      val nestedTo = objectType(
        "m" -> ArrayType(renamed), "l" -> MapType(renamed, renamed),
        "x" -> structType("z" -> renamed), "s" -> structType("c" -> IntegerType, "c" -> LongType))
      Seq[(Any, DataType, DataType, Any)](
        (value, from, to, result),
        (Row(null, "2"), from, to, Row(null, 2L)),
        (null, from, to, null),
        // Each STRUCT and OBJECT is matched by position.
        (Row(Seq(value, null), Map(value -> value), Row(value), value), nestedFrom, nestedTo,
          Row(Seq(result, null), Map(result -> result), Row(result), result))
      ).foreach { case (value, from, to, expected) =>
        val renaming = userCast(value, from, to, renameFields)
        assert(renaming.checkInputDataTypes().isSuccess, s"$from -> $to")
        if (evalMode != EvalMode.TRY) assert(renaming.nullable === (value == null))
        checkEvaluation(renaming, expected)
        // A cast that lost the tag of a user CAST is not valid.
        assert(renaming.copy().checkInputDataTypes().isFailure, s"$from -> $to")
      }
    }
    // Without the modifier, the attributes are matched by name.
    checkEvaluation(userCast(value, objectType(fields: _*), swapped), Row(2, 1L))
    assert(userCast(value, objectType(fields: _*), renamed).checkInputDataTypes().isFailure)

    // The names in a STRUCT can also repeat, or differ only in case.
    Seq("a" -> "a", "a" -> "A").foreach { case (first, second) =>
      val from = structType(first -> StringType, second -> StringType)
      checkEvaluation(userCast(value, from, swapped, renameFields), result)
    }
    checkEvaluation(userCast(Row(), objectType(), objectType(), renameFields), Row())
    checkEvaluation(cast(Literal(null), swapped).copy(modifier = renameFields), null)

    // A cast that only changes the names returns its input, and does not copy nested values.
    val strings = objectType("b" -> StringType, "a" -> StringType)
    assert(userCast(value, objectType(fields: _*), strings, renameFields).generatesChildCode)
    assert(!userCast(value, objectType(fields: _*), strings).generatesChildCode)
    val nestedStrings = objectType("b" -> StringType, "c" -> StringType)
    Seq(structType(fields: _*), objectType(fields: _*)).foreach { from =>
      Seq[DataType => DataType](
        ArrayType(_), MapType(IntegerType, _), MapType(_, IntegerType), dt => structType("s" -> dt),
        dt => objectType("o" -> ArrayType(dt))).foreach { nest =>
        val renaming = userCast(null, objectType("i" -> IntegerType, "n" -> nest(from)),
          objectType("j" -> IntegerType, "m" -> nest(nestedStrings)), renameFields)
        assert(renaming.checkInputDataTypes().isSuccess)
        assert(renaming.generatesChildCode, renaming.sql)
      }
    }
  }

  test("SPARK-62173: a user CAST with RENAME FIELDS that is not valid") {
    def ints(names: String*): Seq[(String, DataType)] = names.map(_ -> IntegerType)
    def assertFails(from: DataType, to: DataType): Unit = {
      userCast(null, from, to, renameFields).checkInputDataTypes() match {
        case mismatch: DataTypeMismatch =>
          assert(mismatch.errorSubClass === "CAST_WITHOUT_SUGGESTION", s"$from -> $to")
        case other => fail(s"$from -> $to: $other")
      }
    }
    def assertDegreeMismatch(
        from: DataType, to: DataType, sizes: (Int, Int), types: (DataType, DataType)): Unit = {
      assert(userCast(null, from, to, renameFields).checkInputDataTypes() === DataTypeMismatch(
        errorSubClass = "OBJECT_RENAME_DEGREE_MISMATCH",
        messageParameters = Map(
          "srcType" -> toSQLType(types._1),
          "targetType" -> toSQLType(types._2),
          "srcNum" -> sizes._1.toString,
          "targetNum" -> sizes._2.toString)))
    }

    for {
      (names, toNames) <- Seq(
        Seq("a", "b") -> Seq("a"), Seq("a") -> Seq("a", "b"), Nil -> Seq("a"), Seq("a") -> Nil)
      from <- Seq(structType(ints(names: _*): _*), objectType(ints(names: _*): _*))
    } {
      val to = objectType(ints(toNames: _*): _*)
      Seq[DataType => DataType](
        identity,
        dt => objectType("i" -> IntegerType, "n" -> dt),
        dt => objectType("n" -> ArrayType(dt)),
        dt => objectType("n" -> MapType(dt, IntegerType)),
        dt => objectType("n" -> MapType(IntegerType, dt)),
        dt => objectType("n" -> structType("s" -> dt))).foreach { nest =>
        assertDegreeMismatch(
          nest(from), nest(to), names.length -> toNames.length, from -> to)
      }
    }

    val from = objectType(ints("a", "b"): _*)
    // The value of an attribute must still be castable, also to one that is NOT NULL.
    assertFails(objectType("a" -> BooleanType), objectType("x" -> DateType))
    val notNull = SqlObjectType(
      Array(StructField("b", IntegerType, nullable = false), StructField("a", IntegerType)))
    assertFails(from, notNull)
    val nullableB = SqlObjectType(
      Array(StructField("a", IntegerType, nullable = false), StructField("b", IntegerType)))
    checkEvaluation(userCast(Row(1, null), nullableB, notNull, renameFields), Row(1, null))
    // The target is an OBJECT, and the source an OBJECT or STRUCT.
    assertFails(from, structType(ints("x", "y"): _*))
    assertFails(ArrayType(from), ArrayType(from))
    assertFails(VariantType, from)
    assertFails(IntegerType, objectType("a" -> IntegerType))
    // A STRUCT is matched by position with and without the modifier.
    assertFails(objectType("n" -> from), objectType("n" -> structType(ints("a"): _*)))
  }

  test("SPARK-62173: RENAME FIELDS rejects a nested OBJECT with the names in another order") {
    def ints(names: String*): Seq[(String, DataType)] = names.map(_ -> IntegerType)
    def check(from: DataType, to: DataType): TypeCheckResult =
      userCast(null, from, to, renameFields).checkInputDataTypes()
    def reorder(from: DataType, to: DataType, path: String): TypeCheckResult = DataTypeMismatch(
      errorSubClass = "OBJECT_RENAME_NESTED_REORDER",
      messageParameters = Map(
        "srcType" -> toSQLType(from), "targetType" -> toSQLType(to), "objectPath" -> path))
    // The nested types, and the path of the innermost one. The path has the names of the target.
    val nested = Seq[(DataType => DataType, DataType => DataType, String)](
      (identity, identity, "`n`"),
      (ArrayType(_), ArrayType(_), "`n`.`element`"),
      (MapType(_, IntegerType), MapType(_, IntegerType), "`n`.`key`"),
      (MapType(IntegerType, _), MapType(IntegerType, _), "`n`.`value`"),
      (dt => structType("s" -> dt), dt => structType("t" -> dt), "`n`.`t`"),
      (dt => objectType("o" -> dt), dt => objectType("p" -> dt), "`n`.`p`"),
      (dt => structType("s" -> ArrayType(dt)), dt => objectType("p" -> ArrayType(dt)),
        "`n`.`p`.`element`"))

    for ((nestFrom, nestTo, path) <- nested; isObject <- Seq(true, false)) {
      def source(names: String*): DataType =
        if (isObject) objectType(ints(names: _*): _*) else structType(ints(names: _*): _*)
      def checkNested(from: DataType, to: DataType): TypeCheckResult = check(
        objectType("i" -> IntegerType, "m" -> nestFrom(from)),
        objectType("m" -> LongType, "n" -> nestTo(to)))
      Seq(Seq("a", "b") -> Seq("b", "a"), Seq("a", "b", "c") -> Seq("a", "c", "b"),
        Seq("a", "A") -> Seq("A", "a")).foreach { case (names, toNames) =>
        val (from, to) = (source(names: _*), objectType(ints(toNames: _*): _*))
        assert(checkNested(from, to) === reorder(from, to, path))
      }
      // The type of a value does not matter, also if it has no cast.
      val dates = objectType("b" -> DateType, "a" -> DateType)
      assert(checkNested(source("a", "b"), dates) === reorder(source("a", "b"), dates, path))

      // The same order, other names, and the fields of a STRUCT are matched by position.
      Seq(ints("a", "b"), ints("b", "c"), ints("x", "y")).foreach { fields =>
        assert(checkNested(source("a", "b"), objectType(fields: _*)).isSuccess)
      }
      assert(checkNested(source("a", "b"), structType(ints("b", "a"): _*)).isSuccess)
      assert(checkNested(structType(ints("a", "a"): _*), objectType(ints("a", "b"): _*)).isSuccess)

      // The names are compared like in the other casts.
      val (lower, upper) = (source("a", "b"), objectType(ints("B", "A"): _*))
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
        assert(checkNested(lower, upper) === reorder(lower, upper, path))
        assert(checkNested(lower, objectType(ints("A", "B"): _*)).isSuccess)
      }
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        assert(checkNested(lower, upper).isSuccess)
      }
    }

    // The top level is matched by position. Another number of attributes is reported first.
    val (ab, ba) = (objectType(ints("a", "b"): _*), objectType(ints("b", "a"): _*))
    assert(check(ab, ba).isSuccess)
    check(objectType("n" -> ab, "m" -> ab), objectType("n" -> ba, "m" -> objectType())) match {
      case mismatch: DataTypeMismatch =>
        assert(mismatch.errorSubClass === "OBJECT_RENAME_DEGREE_MISMATCH")
      case other => fail(other.toString)
    }

    // A child whose values become nullable or NOT NULL keeps the cast valid.
    val notNullAB = SqlObjectType(ab.fields.map(_.copy(nullable = false)))
    val valid = userCast(null, objectType("n" -> notNullAB), objectType("m" -> ab), renameFields)
    val nullableChild = valid.withNewChildren(Seq(Literal.create(null, objectType("n" -> ab))))
    assert(nullableChild.checkInputDataTypes().isSuccess)
    // The plain CAST and ADD FIELDS match by name, so they do not have this error.
    Seq(None, addFields).foreach { modifier =>
      assert(userCast(null, objectType("n" -> ab), objectType("n" -> ba), modifier)
        .checkInputDataTypes().isSuccess)
    }
  }

  test("SPARK-62173: RENAME FIELDS decides which types a cast converts") {
    // By name, no cast from `mixed` to `swapped` converts a value.
    val mixed = SqlObjectType(Array(
      StructField("a", StringType, nullable = false),
      StructField("b", TimestampType, nullable = false)))
    val swapped = objectType("b" -> TimestampType, "a" -> StringType)
    val value = Row("1970-01-01 00:00:00", new Timestamp(0))
    // The copies are resolved again, now that the casts have their tags.
    val renaming = userCast(value, mixed, swapped, renameFields).clone().asInstanceOf[Cast]
    val byName = userCast(value, mixed, swapped).clone().asInstanceOf[Cast]
    assert(renaming.needsTimeZone && !renaming.contextIndependentFoldable && !renaming.resolved)
    assert(!byName.needsTimeZone && byName.contextIndependentFoldable && byName.resolved)
    Seq("UTC" -> 0L, "America/Los_Angeles" -> 28800000000L).foreach { case (zone, micros) =>
      val zoned = renaming.withTimeZone(zone).asInstanceOf[Cast]
      zoned.copyTagsFrom(renaming)
      assert(zoned.resolved)
      assert(zoned.canonicalized.asInstanceOf[Cast].timeZoneId === Some(zone))
      checkEvaluation(GetStructField(zoned, 0), micros)
    }
    // And the other way round.
    val names = objectType("b" -> StringType, "a" -> TimestampType)
    assert(!userCast(value, mixed, names, renameFields).needsTimeZone)
    assert(userCast(value, mixed, names).needsTimeZone)

    // A TRY_CAST is only NULL if a conversion into a NOT NULL attribute can fail.
    def notNull(fields: (String, DataType)*): SqlObjectType =
      SqlObjectType(fields.map { case (n, dt) => StructField(n, dt, nullable = false) }.toArray)
    val from = notNull("a" -> LongType, "b" -> ByteType)
    Seq(
      (notNull("b" -> LongType, "a" -> ByteType), false),
      (notNull("b" -> ByteType, "a" -> LongType), true)).foreach { case (to, nullable) =>
      val input = Literal.create(Row(1000L, 1.toByte), from)
      val tryCast = Cast(input, to, evalMode = EvalMode.TRY, modifier = renameFields)
      tryCast.setTagValue(Cast.USER_SPECIFIED_CAST, ())
      Cast.recordCaseSensitivity(tryCast, SQLConf.get)
      assert(tryCast.nullable === nullable)
      assert(tryCast.copy(modifier = None).nullable === !nullable)
      checkEvaluation(tryCast, if (nullable) null else Row(1000L, 1.toByte))
    }
  }

  test("SPARK-62173: RENAME FIELDS to names that differ only in case") {
    val from = objectType("a" -> IntegerType, "A" -> IntegerType)
    val to = objectType("A" -> LongType, "a" -> LongType)
    Seq("true", "false").foreach { setting =>
      val renaming = withSQLConf(SQLConf.CASE_SENSITIVE.key -> setting) {
        assert(userCast(Row(1), objectType("A" -> IntegerType), objectType("a" -> LongType),
          renameFields).checkInputDataTypes().isSuccess)
        userCast(Row(1, 2), from, to, renameFields)
      }
      // Also when the cast runs under the other setting.
      Seq("true", "false").foreach { runtimeSetting =>
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> runtimeSetting) {
          assert(renaming.checkInputDataTypes().isSuccess)
          checkEvaluation(renaming, Row(1L, 2L))
        }
      }
    }
  }

  test("SPARK-62173: a cast keeps the RENAME FIELDS modifier when it is rebuilt") {
    val from = objectType("a" -> StringType, "b" -> StringType)
    val to = objectType("b" -> TimestampType, "a" -> IntegerType)
    val original = userCast(Row("1970-01-01 00:00:00", "1"), from, to, renameFields)
    val zoned = original.withTimeZone("UTC").asInstanceOf[Cast]
    zoned.copyTagsFrom(original)
    checkEvaluation(zoned, Row(0L, 1))
    Seq(
      original,
      original.copy(dataType = objectType("b" -> StringType, "a" -> LongType)),
      zoned,
      zoned.clone(),
      zoned.canonicalized,
      zoned.withNewChildren(Seq(Literal.create(null, from))),
      zoned.transform { case Literal(_, dt) => Literal.create(null, dt) }).foreach { rebuilt =>
      assert(rebuilt.asInstanceOf[Cast].modifier === renameFields)
    }
    assert(zoned.semanticEquals(zoned.clone()))
    // Also if the modifier has no effect.
    Seq(to, from).foreach { dataType =>
      val withModifier = zoned.copy(dataType = dataType)
      Seq(None, addFields).foreach { modifier =>
        val other = withModifier.copy(modifier = modifier)
        assert(withModifier !== other)
        assert(!withModifier.semanticEquals(other))
      }
      val without = withModifier.copy(modifier = None)
      assert(withModifier.sql === without.sql.stripSuffix(")") + " RENAME FIELDS)")
      assert(withModifier.toString === without.toString.stripSuffix(")") + " RENAME FIELDS)")
    }
  }

  test("SPARK-62378: cast date to string formats out-of-range years, policy-dependent") {
    // Pins the formatting invariants UnwrapCastInBinaryComparison relies on: under default
    // policies years > 9999 print with '+', years < 0 with '-', and 0..9999 as 4 unsigned digits.
    val cases = Seq(
      (LocalDate.of(-1, 1, 1), "-0001-01-01", "0002-01-01"),
      (LocalDate.of(0, 1, 1), "0000-01-01", "0001-01-01"),
      (LocalDate.of(1, 1, 1), "0001-01-01", "0001-01-01"),
      (LocalDate.of(999, 1, 1), "0999-01-01", "0999-01-01"),
      (LocalDate.of(2021, 1, 1), "2021-01-01", "2021-01-01"),
      (LocalDate.of(9999, 12, 31), "9999-12-31", "9999-12-31"),
      (LocalDate.of(10000, 1, 1), "+10000-01-01", "10000-01-01"))

    LegacyBehaviorPolicy.values.foreach { policy =>
      withSQLConf(SQLConf.LEGACY_TIME_PARSER_POLICY.key -> policy.toString) {
        cases.foreach { case (date, expected, legacyExpected) =>
          val dateLiteral = Literal.create(localDateToDays(date), DateType)
          val expectedStr = if (policy == LegacyBehaviorPolicy.LEGACY) legacyExpected else expected
          checkEvaluation(cast(dateLiteral, StringType), expectedStr)
        }
      }
    }
  }

  test("SPARK-62183: an OBJECT casts to one with attributes that become nullable") {
    def obj(
        name: String,
        dt: DataType,
        nullable: Boolean,
        metadata: Metadata = Metadata.empty): SqlObjectType =
      SqlObjectType(Array(StructField(name, dt, nullable, metadata)))
    val metadata = new MetadataBuilder().putString("k", "v").build()
    val array = new GenericArrayData(Array(1, 2))
    Seq[(DataType, DataType, Any)](
      (obj("a", IntegerType, false), obj("a", IntegerType, true), InternalRow(1)),
      (obj("a", IntegerType, false, metadata), obj("a", IntegerType, true), InternalRow(1)),
      (obj("a", ArrayType(IntegerType, false), true), obj("a", ArrayType(IntegerType, true), true),
        InternalRow(array)),
      (obj("a", MapType(IntegerType, IntegerType, false), true),
        obj("a", MapType(IntegerType, IntegerType, true), true),
        InternalRow(new ArrayBasedMapData(array, array))),
      (obj("a", obj("b", IntegerType, false), false), obj("a", obj("b", IntegerType, true), false),
        InternalRow(InternalRow(1))),
      (obj("a", new StructType().add("b", IntegerType, false), false),
        obj("a", new StructType().add("b", IntegerType, true), true), InternalRow(InternalRow(1)))
    ).foreach { case (from, to, value) =>
      assert(Cast.canUpCast(from, to), s"$from -> $to")
      assert(cast(Literal.create(value, from), to).resolved, s"$from -> $to")
      checkEvaluation(cast(Literal.create(value, from), to), value)
      checkEvaluation(cast(Literal.create(null, from), to), null)
      assert(cast(Literal.create(null, ArrayType(from)), ArrayType(to)).resolved, s"$from -> $to")
      // The other direction could put NULL into a NOT NULL attribute.
      if (from.asInstanceOf[SqlObjectType].fields.head.metadata == Metadata.empty) {
        assert(!Cast.canUpCast(to, from), s"$to -> $from")
        assert(!cast(Literal.create(null, to), from).resolved, s"$to -> $from")
      }
    }
    val from = obj("a", IntegerType, false)
    Seq(obj("b", IntegerType, true), obj("A", IntegerType, true), obj("a", LongType, true),
        SqlObjectType(Array.empty[StructField]),
        new StructType().add("a", IntegerType)).foreach { to =>
      assert(!Cast.canUpCast(from, to), to)
      assert(!cast(Literal.create(null, from), to).resolved, to)
    }
  }
}
