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
import java.text.SimpleDateFormat
import java.time.{DateTimeException, Duration, Instant, LocalDate, LocalDateTime, LocalTime, Period, ZoneId}
import java.time.temporal.ChronoUnit
import java.util.{Calendar, Locale, TimeZone}
import java.util.concurrent.TimeUnit._

import scala.language.postfixOps
import scala.reflect.ClassTag
import scala.util.Random

import org.apache.spark.{SparkArithmeticException, SparkDateTimeException, SparkException, SparkFunSuite, SparkIllegalArgumentException, SparkRuntimeException, SparkUnsupportedOperationException, SparkUpgradeException}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.{CatalystTypeConverters, InternalRow}
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.expressions.codegen.GenerateUnsafeProjection
import org.apache.spark.sql.catalyst.util.{DateTimeUtils, IntervalUtils, TimestampFormatter}
import org.apache.spark.sql.catalyst.util.DateTimeConstants._
import org.apache.spark.sql.catalyst.util.DateTimeTestUtils._
import org.apache.spark.sql.catalyst.util.DateTimeUtils.{getZoneId, TimeZoneUTC}
import org.apache.spark.sql.catalyst.util.TimestampNanosTestUtils.nanosVal
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.SQLConf.TimestampTypes
import org.apache.spark.sql.types._
import org.apache.spark.sql.types.DataTypeTestUtils.{dayTimeIntervalTypes, yearMonthIntervalTypes}
import org.apache.spark.unsafe.types.{CalendarInterval, TimestampNanosVal, UTF8String}

class DateExpressionsSuite extends SparkFunSuite with ExpressionEvalHelper {

  import IntegralLiteralTestUtils._

  private val PST_OPT = Option(PST.getId)
  private val JST_OPT = Option(JST.getId)

  def toMillis(timestamp: String): Long = {
    val tf = TimestampFormatter("yyyy-MM-dd HH:mm:ss", UTC, isParsing = true)
    DateTimeUtils.microsToMillis(tf.parse(timestamp))
  }
  val date = "2015-04-08 13:10:15"
  val d = new Date(toMillis(date))
  val time = "2013-11-08 13:10:15"
  val ts = new Timestamp(toMillis(time))

  private def timestampLiteral(s: String, sdf: SimpleDateFormat, dt: DataType): Literal = {
    dt match {
      case _: TimestampType =>
        Literal(new Timestamp(sdf.parse(s).getTime))

      case _: TimestampNTZType =>
        Literal(LocalDateTime.parse(s.replace(" ", "T")))
    }
  }

  private def timestampAnswer(s: String, sdf: SimpleDateFormat, dt: DataType): Any = {
    dt match {
      case _: TimestampType =>
        DateTimeUtils.fromJavaTimestamp(
          new Timestamp(sdf.parse(s).getTime))

      case _: TimestampNTZType =>
        LocalDateTime.parse(s.replace(" ", "T"))
    }
  }

  test("DayOfYear") {
    val sdfDay = new SimpleDateFormat("D", Locale.US)

    val c = Calendar.getInstance()
    (0 to 3).foreach { m =>
      (0 to 5).foreach { i =>
        c.set(2000, m, 28, 0, 0, 0)
        c.add(Calendar.DATE, i)
        checkEvaluation(DayOfYear(Literal(new Date(c.getTimeInMillis))),
          sdfDay.format(c.getTime).toInt)
      }
    }
    checkEvaluation(DayOfYear(Literal.create(null, DateType)), null)

    checkEvaluation(DayOfYear(Cast(Literal("1582-10-15 13:10:15"), DateType)), 288)
    checkEvaluation(DayOfYear(Cast(Literal("1582-10-04 13:10:15"), DateType)), 277)
    checkConsistencyBetweenInterpretedAndCodegen(DayOfYear, DateType)
  }

  test("Year") {
    checkEvaluation(Year(Literal.create(null, DateType)), null)
    checkEvaluation(Year(Literal(d)), 2015)
    checkEvaluation(Year(Cast(Literal(date), DateType, UTC_OPT)), 2015)
    checkEvaluation(Year(Cast(Literal(ts), DateType, UTC_OPT)), 2013)

    val c = Calendar.getInstance()
    (2000 to 2002).foreach { y =>
      (0 to 11 by 11).foreach { m =>
        c.set(y, m, 28)
        (0 to 12).foreach { i =>
          c.add(Calendar.HOUR_OF_DAY, 10)
          checkEvaluation(Year(Literal(new Date(c.getTimeInMillis))),
            c.get(Calendar.YEAR))
        }
      }
    }
    checkEvaluation(Year(Cast(Literal("1582-01-01 13:10:15"), DateType)), 1582)
    checkEvaluation(Year(Cast(Literal("1581-12-31 13:10:15"), DateType)), 1581)
    checkConsistencyBetweenInterpretedAndCodegen(Year, DateType)
  }

  test("Quarter") {
    checkEvaluation(Quarter(Literal.create(null, DateType)), null)
    checkEvaluation(Quarter(Literal(d)), 2)
    checkEvaluation(Quarter(Cast(Literal(date), DateType, UTC_OPT)), 2)
    checkEvaluation(Quarter(Cast(Literal(ts), DateType, UTC_OPT)), 4)

    val c = Calendar.getInstance()
    (2003 to 2004).foreach { y =>
      (0 to 11 by 3).foreach { m =>
        c.set(y, m, 28, 0, 0, 0)
        (0 to 5 * 24).foreach { i =>
          c.add(Calendar.HOUR_OF_DAY, 1)
          checkEvaluation(Quarter(Literal(new Date(c.getTimeInMillis))),
            c.get(Calendar.MONTH) / 3 + 1)
        }
      }
    }

    checkEvaluation(Quarter(Cast(Literal("1582-10-01 13:10:15"), DateType)), 4)
    checkEvaluation(Quarter(Cast(Literal("1582-09-30 13:10:15"), DateType)), 3)
    checkConsistencyBetweenInterpretedAndCodegen(Quarter, DateType)
  }

  test("Month") {
    checkEvaluation(Month(Literal.create(null, DateType)), null)
    checkEvaluation(Month(Literal(d)), 4)
    checkEvaluation(Month(Cast(Literal(date), DateType, UTC_OPT)), 4)
    checkEvaluation(Month(Cast(Literal(ts), DateType, UTC_OPT)), 11)

    checkEvaluation(Month(Cast(Literal("1582-04-28 13:10:15"), DateType)), 4)
    checkEvaluation(Month(Cast(Literal("1582-10-04 13:10:15"), DateType)), 10)
    checkEvaluation(Month(Cast(Literal("1582-10-15 13:10:15"), DateType)), 10)

    val c = Calendar.getInstance()
    (2003 to 2004).foreach { y =>
      (0 to 3).foreach { m =>
        (0 to 2 * 24).foreach { i =>
          c.set(y, m, 28, 0, 0, 0)
          c.add(Calendar.HOUR_OF_DAY, i)
          checkEvaluation(Month(Literal(new Date(c.getTimeInMillis))),
            c.get(Calendar.MONTH) + 1)
        }
      }
    }
    checkConsistencyBetweenInterpretedAndCodegen(Month, DateType)
  }

  test("Day / DayOfMonth") {
    checkEvaluation(DayOfMonth(Cast(Literal("2000-02-29"), DateType)), 29)
    checkEvaluation(DayOfMonth(Literal.create(null, DateType)), null)
    checkEvaluation(DayOfMonth(Literal(d)), 8)
    checkEvaluation(DayOfMonth(Cast(Literal(date), DateType, UTC_OPT)), 8)
    checkEvaluation(DayOfMonth(Cast(Literal(ts), DateType, UTC_OPT)), 8)

    checkEvaluation(DayOfMonth(Cast(Literal("1582-04-28 13:10:15"), DateType)), 28)
    checkEvaluation(DayOfMonth(Cast(Literal("1582-10-15 13:10:15"), DateType)), 15)
    checkEvaluation(DayOfMonth(Cast(Literal("1582-10-04 13:10:15"), DateType)), 4)

    val c = Calendar.getInstance()
    (1999 to 2000).foreach { y =>
      c.set(y, 0, 1, 0, 0, 0)
      val random = new Random(System.nanoTime)
      random.shuffle(0 to 365 toList).take(10).foreach { d =>
        c.set(Calendar.DAY_OF_YEAR, d)
        checkEvaluation(DayOfMonth(Literal(new Date(c.getTimeInMillis))),
          c.get(Calendar.DAY_OF_MONTH))
      }
    }
    checkConsistencyBetweenInterpretedAndCodegen(DayOfMonth, DateType)
  }

  test("Seconds") {
    assert(Second(Literal.create(null, DateType), UTC_OPT).resolved === false)
    assert(Second(Cast(Literal(d), TimestampType, UTC_OPT), UTC_OPT).resolved )
    Seq(TimestampType, TimestampNTZType).foreach { dt =>
      checkEvaluation(Second(Cast(Literal(d), dt, UTC_OPT), UTC_OPT), 0)
      checkEvaluation(Second(Cast(Literal(date), dt, UTC_OPT), UTC_OPT), 15)
    }
    checkEvaluation(Second(Literal(ts), UTC_OPT), 15)

    val c = Calendar.getInstance()
    for (zid <- outstandingZoneIds) {
      val timeZoneId = Option(zid.getId)
      c.setTimeZone(TimeZone.getTimeZone(zid))
      (0 to 59 by 5).foreach { s =>
        // validate timestamp with local time zone
        c.set(2015, 18, 3, 3, 5, s)
        checkEvaluation(
          Second(Literal(new Timestamp(c.getTimeInMillis)), timeZoneId),
          c.get(Calendar.SECOND))

        // validate timestamp without time zone
        checkEvaluation(
          Second(Literal(LocalDateTime.of(2015, 1, 3, 3, 5, s))),
          s)
      }
      Seq(TimestampType, TimestampNTZType).foreach { dt =>
        checkConsistencyBetweenInterpretedAndCodegen(
          (child: Expression) => Second(child, timeZoneId), dt)
      }
    }
  }

  test("DayOfWeek") {
    checkEvaluation(DayOfWeek(Literal.create(null, DateType)), null)
    checkEvaluation(DayOfWeek(Literal(d)), Calendar.WEDNESDAY)
    checkEvaluation(DayOfWeek(Cast(Literal(date), DateType, UTC_OPT)),
      Calendar.WEDNESDAY)
    checkEvaluation(DayOfWeek(Cast(Literal(ts), DateType, UTC_OPT)), Calendar.FRIDAY)
    checkEvaluation(DayOfWeek(Cast(Literal("2011-05-06"), DateType, UTC_OPT)), Calendar.FRIDAY)
    checkEvaluation(DayOfWeek(Literal(new Date(toMillis("2017-05-27 13:10:15")))),
      Calendar.SATURDAY)
    checkEvaluation(DayOfWeek(Literal(new Date(toMillis("1582-10-15 13:10:15")))),
      Calendar.FRIDAY)
    checkConsistencyBetweenInterpretedAndCodegen(DayOfWeek, DateType)
  }

  test("WeekDay") {
    checkEvaluation(WeekDay(Literal.create(null, DateType)), null)
    checkEvaluation(WeekDay(Literal(d)), 2)
    checkEvaluation(WeekDay(Cast(Literal(date), DateType, UTC_OPT)), 2)
    checkEvaluation(WeekDay(Cast(Literal(ts), DateType, UTC_OPT)), 4)
    checkEvaluation(WeekDay(Cast(Literal("2011-05-06"), DateType, UTC_OPT)), 4)
    checkEvaluation(WeekDay(Literal(new Date(toMillis("2017-05-27 13:10:15")))), 5)
    checkEvaluation(WeekDay(Literal(new Date(toMillis("1582-10-15 13:10:15")))), 4)
    checkConsistencyBetweenInterpretedAndCodegen(WeekDay, DateType)
  }

  test("WeekOfYear") {
    checkEvaluation(WeekOfYear(Literal.create(null, DateType)), null)
    checkEvaluation(WeekOfYear(Literal(d)), 15)
    checkEvaluation(WeekOfYear(Cast(Literal(date), DateType, UTC_OPT)), 15)
    checkEvaluation(WeekOfYear(Cast(Literal(ts), DateType, UTC_OPT)), 45)
    checkEvaluation(WeekOfYear(Cast(Literal("2011-05-06"), DateType, UTC_OPT)), 18)
    checkEvaluation(WeekOfYear(Cast(Literal("1582-10-15 13:10:15"), DateType, UTC_OPT)), 41)
    checkEvaluation(WeekOfYear(Cast(Literal("1582-10-04 13:10:15"), DateType, UTC_OPT)), 40)
    checkConsistencyBetweenInterpretedAndCodegen(WeekOfYear, DateType)
  }

  test("MonthName") {
    checkEvaluation(MonthName(Literal.create(null, DateType)), null)
    checkEvaluation(MonthName(Literal(d)), "Apr")
    checkEvaluation(MonthName(Cast(Literal(date), DateType, UTC_OPT)), "Apr")
    checkEvaluation(MonthName(Cast(Literal(ts), DateType, UTC_OPT)), "Nov")
    checkEvaluation(MonthName(Cast(Literal("2011-05-06"), DateType, UTC_OPT)), "May")
    checkEvaluation(MonthName(Literal(new Date(toMillis("2017-01-27 13:10:15")))), "Jan")
    checkEvaluation(MonthName(Literal(new Date(toMillis("1582-12-15 13:10:15")))), "Dec")
    checkConsistencyBetweenInterpretedAndCodegen(MonthName, DateType)
  }

  test("DayName") {
    checkEvaluation(DayName(Literal.create(null, DateType)), null)
    checkEvaluation(DayName(Literal(d)), "Wed")
    checkEvaluation(DayName(Cast(Literal(date), DateType, UTC_OPT)), "Wed")
    checkEvaluation(DayName(Cast(Literal(ts), DateType, UTC_OPT)), "Fri")
    checkEvaluation(DayName(Cast(Literal("2011-05-06"), DateType, UTC_OPT)), "Fri")
    checkEvaluation(DayName(Cast(Literal(LocalDate.parse("2017-05-27")), DateType, UTC_OPT)), "Sat")
    checkEvaluation(DayName(Cast(Literal(LocalDate.parse("1582-10-15")), DateType, UTC_OPT)), "Fri")
    checkConsistencyBetweenInterpretedAndCodegen(DayName, DateType)
  }

  test("DateFormat") {
    Seq("legacy", "corrected").foreach { legacyParserPolicy =>
      withSQLConf(SQLConf.LEGACY_TIME_PARSER_POLICY.key -> legacyParserPolicy) {
        checkEvaluation(
          DateFormatClass(Literal.create(null, TimestampType), Literal("y"), UTC_OPT),
          null)
        checkEvaluation(DateFormatClass(Cast(Literal(d), TimestampType, UTC_OPT),
          Literal.create(null, StringType), UTC_OPT), null)

        checkEvaluation(DateFormatClass(Cast(Literal(d), TimestampType, UTC_OPT),
          Literal("y"), UTC_OPT), "2015")
        checkEvaluation(DateFormatClass(Literal(ts), Literal("y"), UTC_OPT), "2013")
        checkEvaluation(DateFormatClass(Cast(Literal(d), TimestampType, UTC_OPT),
          Literal("H"), UTC_OPT), "0")
        checkEvaluation(DateFormatClass(Literal(ts), Literal("H"), UTC_OPT), "13")

        checkEvaluation(DateFormatClass(Cast(Literal(d), TimestampType, PST_OPT),
          Literal("y"), PST_OPT), "2015")
        checkEvaluation(DateFormatClass(Literal(ts), Literal("y"), PST_OPT), "2013")
        checkEvaluation(DateFormatClass(Cast(Literal(d), TimestampType, PST_OPT),
          Literal("H"), PST_OPT), "0")
        checkEvaluation(DateFormatClass(Literal(ts), Literal("H"), PST_OPT), "5")

        checkEvaluation(DateFormatClass(Cast(Literal(d), TimestampType, JST_OPT),
          Literal("y"), JST_OPT), "2015")
        checkEvaluation(DateFormatClass(Literal(ts), Literal("y"), JST_OPT), "2013")
        checkEvaluation(DateFormatClass(Cast(Literal(d), TimestampType, JST_OPT),
          Literal("H"), JST_OPT), "0")
        checkEvaluation(DateFormatClass(Literal(ts), Literal("H"), JST_OPT), "22")

        // Test escaping of format
        GenerateUnsafeProjection.generate(
          DateFormatClass(Literal(ts), Literal("\""), JST_OPT) :: Nil)

        // SPARK-28072 The codegen path should work
        checkEvaluation(
          expression = DateFormatClass(
            BoundReference(ordinal = 0, dataType = TimestampType, nullable = true),
            BoundReference(ordinal = 1, dataType = StringType, nullable = true),
            JST_OPT),
          expected = "22",
          inputRow = InternalRow(DateTimeUtils.fromJavaTimestamp(ts), UTF8String.fromString("H")))
      }
    }
  }

  test("SPARK-57575: DateFormat with TimeType (to_char/to_varchar)") {
    // 12:13:14 = (12*3600 + 13*60 + 14) seconds, stored as nanoseconds
    val timeNanos = (12L * 3600 + 13 * 60 + 14) * 1000000000L
    val timeLit = Literal.create(timeNanos, TimeType(TimeType.DEFAULT_PRECISION))

    checkEvaluation(DateFormatClass(timeLit, Literal("HH:mm:ss"), UTC_OPT), "12:13:14")
    checkEvaluation(DateFormatClass(timeLit, Literal("HH"), UTC_OPT), "12")
    checkEvaluation(DateFormatClass(timeLit, Literal("mm"), UTC_OPT), "13")
    checkEvaluation(DateFormatClass(timeLit, Literal("ss"), UTC_OPT), "14")

    // Non-default precision (TIME(0)) should also work
    val timeNanosLowPrec = (9L * 3600 + 30 * 60 + 0) * 1000000000L
    val timeLitLowPrec = Literal.create(timeNanosLowPrec, TimeType(0))
    checkEvaluation(DateFormatClass(timeLitLowPrec, Literal("HH:mm:ss"), UTC_OPT), "09:30:00")

    // Null handling
    checkEvaluation(
      DateFormatClass(Literal.create(null, TimeType(TimeType.DEFAULT_PRECISION)),
        Literal("HH:mm:ss"), UTC_OPT), null)

    // Date-only pattern fields should error for TIME input with Spark error
    val datePatternExpr = DateFormatClass(timeLit, Literal("yyyy-MM-dd"), UTC_OPT)
    checkErrorInExpression[SparkRuntimeException](
      datePatternExpr,
      condition = "INVALID_PARAMETER_VALUE.PATTERN",
      parameters = Map(
        "parameter" -> "`format`",
        "functionName" -> "`date_format`",
        "value" -> "'yyyy-MM-dd'")
    )
  }

  test("SPARK-57816: DateFormat over nanosecond-precision timestamps") {
    import org.apache.spark.sql.catalyst.util.TimestampNanosTestUtils._
    val ntz = localDateTimeToNanosVal(timestampNTZ(2020, 1, 1, 13, 24, 35, 123456789))
    // The 9-`S` pattern is a fixed-width fraction field (date_format uses isParsing = false), so
    // it always emits 9 digits; truncating to `p` zeros the low digits rather than dropping them.
    Seq(
      9 -> "2020-01-01 13:24:35.123456789",
      8 -> "2020-01-01 13:24:35.123456780",
      7 -> "2020-01-01 13:24:35.123456700").foreach { case (p, expected) =>
      checkEvaluation(
        DateFormatClass(Literal.create(ntz, TimestampNTZNanosType(p)),
          Literal("yyyy-MM-dd HH:mm:ss.SSSSSSSSS"), UTC_OPT),
        expected)
    }
    // LTZ renders in the session zone.
    val ltz = instantToNanosVal(Instant.parse("2020-01-01T21:24:35.987654321Z"))
    checkEvaluation(
      DateFormatClass(Literal.create(ltz, TimestampLTZNanosType(9)),
        Literal("yyyy-MM-dd HH:mm:ss.SSSSSSSSS"), Option("America/Los_Angeles")),
      "2020-01-01 13:24:35.987654321")
    // A non-foldable format takes the per-row-formatter path (formatterOption is None) in both
    // eval and codegen; checkEvaluation exercises both. The result matches the foldable case.
    checkEvaluation(
      DateFormatClass(Literal.create(ntz, TimestampNTZNanosType(9)),
        NonFoldableLiteral.create("yyyy-MM-dd HH:mm:ss.SSSSSSSSS", StringType), UTC_OPT),
      "2020-01-01 13:24:35.123456789")
    checkEvaluation(
      DateFormatClass(Literal.create(ltz, TimestampLTZNanosType(9)),
        NonFoldableLiteral.create("yyyy-MM-dd HH:mm:ss.SSSSSSSSS", StringType),
        Option("America/Los_Angeles")),
      "2020-01-01 13:24:35.987654321")
    // NULL handling.
    checkEvaluation(
      DateFormatClass(Literal.create(null, TimestampNTZNanosType(9)),
        Literal("yyyy-MM-dd HH:mm:ss.SSSSSSSSS"), UTC_OPT), null)

    // Pre-epoch value combined with sub-precision truncation: epochMicros is negative but the
    // sub-micro digits floor toward the precision step independently, so p=7 zeros the low 2
    // digits of a 1960 timestamp exactly like a post-epoch one.
    val preEpochNtz = localDateTimeToNanosVal(timestampNTZ(1960, 1, 1, 13, 24, 35, 123456789))
    Seq(
      9 -> "1960-01-01 13:24:35.123456789",
      7 -> "1960-01-01 13:24:35.123456700").foreach { case (p, expected) =>
      checkEvaluation(
        DateFormatClass(Literal.create(preEpochNtz, TimestampNTZNanosType(p)),
          Literal("yyyy-MM-dd HH:mm:ss.SSSSSSSSS"), UTC_OPT),
        expected)
    }

    // A zone-token pattern (here `z`) cannot render the zone-less NTZ wall clock: the underlying
    // LocalDateTime.format raises java.time.DateTimeException, which surfaces as a clean
    // INVALID_PARAMETER_VALUE.PATTERN Spark error (mirroring the TIME path) rather than leaking the
    // raw java.time exception. checkErrorInExpression exercises both eval and codegen.
    checkErrorInExpression[SparkRuntimeException](
      DateFormatClass(Literal.create(ntz, TimestampNTZNanosType(9)),
        Literal("yyyy-MM-dd HH:mm:ss z"), UTC_OPT),
      condition = "INVALID_PARAMETER_VALUE.PATTERN",
      parameters = Map(
        "parameter" -> "`format`",
        "functionName" -> "`date_format`",
        "value" -> "'yyyy-MM-dd HH:mm:ss z'")
    )
  }

  test("Hour") {
    assert(Hour(Literal.create(null, DateType), UTC_OPT).resolved === false)
    assert(Hour(Literal(ts), UTC_OPT).resolved)
    Seq(TimestampType, TimestampNTZType).foreach { dt =>
      checkEvaluation(Hour(Cast(Literal(d), dt, UTC_OPT), UTC_OPT), 0)
      checkEvaluation(Hour(Cast(Literal(date), dt, UTC_OPT), UTC_OPT), 13)
    }
    checkEvaluation(Hour(Literal(ts), UTC_OPT), 13)

    val c = Calendar.getInstance()
    for (zid <- outstandingZoneIds) {
      val timeZoneId = Option(zid.getId)
      c.setTimeZone(TimeZone.getTimeZone(zid))
      (0 to 24 by 5).foreach { h =>
        // validate timestamp with local time zone
        c.set(2015, 18, 3, h, 29, 59)
        checkEvaluation(
          Hour(Literal(new Timestamp(c.getTimeInMillis)), timeZoneId),
          c.get(Calendar.HOUR_OF_DAY))

        // validate timestamp without time zone
        val localDateTime = LocalDateTime.of(2015, 1, 3, h, 29, 59)
        checkEvaluation(Hour(Literal(localDateTime), timeZoneId), h)
      }
      Seq(TimestampType, TimestampNTZType).foreach { dt =>
        checkConsistencyBetweenInterpretedAndCodegen(
          (child: Expression) => Hour(child, timeZoneId), dt)
      }
    }
  }

  test("Minute") {
    assert(Minute(Literal.create(null, DateType), UTC_OPT).resolved === false)
    assert(Minute(Literal(ts), UTC_OPT).resolved)
    Seq(TimestampType, TimestampNTZType).foreach { dt =>
      checkEvaluation(Minute(Cast(Literal(d), dt, UTC_OPT), UTC_OPT), 0)
      checkEvaluation(Minute(Cast(Literal(date), dt, UTC_OPT), UTC_OPT), 10)
    }
    checkEvaluation(Minute(Literal(ts), UTC_OPT), 10)

    val c = Calendar.getInstance()
    for (zid <- outstandingZoneIds) {
      val timeZoneId = Option(zid.getId)
      c.setTimeZone(TimeZone.getTimeZone(zid))
      (0 to 59 by 5).foreach { m =>
        // validate timestamp with local time zone
        c.set(2015, 18, 3, 3, m, 3)
        checkEvaluation(
          Minute(Literal(new Timestamp(c.getTimeInMillis)), timeZoneId),
          c.get(Calendar.MINUTE))

        // validate timestamp without time zone
        val localDateTime = LocalDateTime.of(2015, 1, 3, 3, m, 3)
        checkEvaluation(Minute(Literal(localDateTime), timeZoneId), m)
      }
      Seq(TimestampType, TimestampNTZType).foreach { dt =>
        checkConsistencyBetweenInterpretedAndCodegen(
          (child: Expression) => Minute(child, timeZoneId), dt)
      }
    }
  }

  // The DATETIME_OVERFLOW error of an expression built in a test carries the empty query context
  // of its origin, which `checkErrorInExpression` cannot match, so the whole message is checked.
  private def checkDateTimeOverflow(
      expr: Expression,
      inputRow: InternalRow,
      operation: String): Unit = {
    checkExceptionInExpression[SparkArithmeticException](expr, inputRow,
      s"[DATETIME_OVERFLOW] Datetime operation overflow: $operation. SQLSTATE: 22008")
  }

  private def checkDateTimeOverflow(expr: Expression, operation: String): Unit = {
    checkDateTimeOverflow(expr, EmptyRow, operation)
  }

  test("date_add") {
    checkEvaluation(
      DateAdd(Literal(Date.valueOf("2016-02-28")), Literal(1.toByte)),
      DateTimeUtils.fromJavaDate(Date.valueOf("2016-02-29")))
    checkEvaluation(
      DateAdd(Literal(Date.valueOf("2016-02-28")), Literal(1.toShort)),
      DateTimeUtils.fromJavaDate(Date.valueOf("2016-02-29")))
    checkEvaluation(
      DateAdd(Literal(Date.valueOf("2016-02-28")), Literal(1)),
      DateTimeUtils.fromJavaDate(Date.valueOf("2016-02-29")))
    checkEvaluation(
      DateAdd(Literal(Date.valueOf("2016-02-28")), Literal(-365)),
      DateTimeUtils.fromJavaDate(Date.valueOf("2015-02-28")))
    checkEvaluation(DateAdd(Literal.create(null, DateType), Literal(1)), null)
    checkEvaluation(DateAdd(Literal(Date.valueOf("2016-02-28")), Literal.create(null, IntegerType)),
      null)
    checkEvaluation(DateAdd(Literal.create(null, DateType), Literal.create(null, IntegerType)),
      null)
    checkEvaluation(
      DateAdd(Literal(Date.valueOf("2016-02-28")), positiveIntLit), 49627)
    checkEvaluation(
      DateAdd(Literal(Date.valueOf("2016-02-28")), negativeIntLit), -15910)
    checkConsistencyBetweenInterpretedAndCodegen(DateAdd(_, _), DateType, ByteType)
    checkConsistencyBetweenInterpretedAndCodegen(DateAdd(_, _), DateType, ShortType)
    checkConsistencyBetweenInterpretedAndCodegenAllowingException(
      DateAdd(_, _), DateType, IntegerType)
  }

  test("SPARK-59859: date_add fails on overflow instead of wrapping around") {
    checkEvaluation(
      DateAdd(Literal(Date.valueOf("1970-01-01")), Literal(Int.MaxValue)), Int.MaxValue)
    checkDateTimeOverflow(
      DateAdd(Literal(Date.valueOf("2020-01-01")), Literal(Int.MaxValue)),
      "add 2147483647 days to DATE '2020-01-01'")
    checkDateTimeOverflow(
      DateAdd(Literal(Date.valueOf("1900-01-01")), Literal(Int.MinValue)),
      "add -2147483648 days to DATE '1900-01-01'")
  }

  test("date add interval") {
    val d = Date.valueOf("2016-02-28")
    Seq("true", "false") foreach { flag =>
      withSQLConf((SQLConf.ANSI_ENABLED.key, flag)) {
        checkEvaluation(
          DateAddInterval(Literal(d), Literal(new CalendarInterval(0, 1, 0))),
          DateTimeUtils.fromJavaDate(Date.valueOf("2016-02-29")))
        checkEvaluation(
          DateAddInterval(Literal(d), Literal(new CalendarInterval(1, 1, 0))),
          DateTimeUtils.fromJavaDate(Date.valueOf("2016-03-29")))
        checkEvaluation(DateAddInterval(Literal(d), Literal.create(null, CalendarIntervalType)),
          null)
        checkEvaluation(DateAddInterval(Literal.create(null, DateType),
          Literal(new CalendarInterval(1, 1, 0))),
          null)
      }
    }

    withSQLConf((SQLConf.ANSI_ENABLED.key, "true")) {
      checkErrorInExpression[SparkIllegalArgumentException](
        DateAddInterval(Literal(d), Literal(new CalendarInterval(1, 1, 25 * MICROS_PER_HOUR))),
        "INVALID_INTERVAL_WITH_MICROSECONDS_ADDITION")
    }

    withSQLConf((SQLConf.ANSI_ENABLED.key, "false")) {
      checkEvaluation(
        DateAddInterval(Literal(d), Literal(new CalendarInterval(1, 1, 25))),
        DateTimeUtils.fromJavaDate(Date.valueOf("2016-03-29")))
      checkEvaluation(
        DateAddInterval(Literal(d), Literal(new CalendarInterval(1, 1, 25 * MICROS_PER_HOUR))),
        DateTimeUtils.fromJavaDate(Date.valueOf("2016-03-30")))
    }
  }

  test("date_sub") {
    checkEvaluation(
      DateSub(Literal(Date.valueOf("2015-01-01")), Literal(1.toByte)),
      DateTimeUtils.fromJavaDate(Date.valueOf("2014-12-31")))
    checkEvaluation(
      DateSub(Literal(Date.valueOf("2015-01-01")), Literal(1.toShort)),
      DateTimeUtils.fromJavaDate(Date.valueOf("2014-12-31")))
    checkEvaluation(
      DateSub(Literal(Date.valueOf("2015-01-01")), Literal(1)),
      DateTimeUtils.fromJavaDate(Date.valueOf("2014-12-31")))
    checkEvaluation(
      DateSub(Literal(Date.valueOf("2015-01-01")), Literal(-1)),
      DateTimeUtils.fromJavaDate(Date.valueOf("2015-01-02")))
    checkEvaluation(DateSub(Literal.create(null, DateType), Literal(1)), null)
    checkEvaluation(DateSub(Literal(Date.valueOf("2016-02-28")), Literal.create(null, IntegerType)),
      null)
    checkEvaluation(DateSub(Literal.create(null, DateType), Literal.create(null, IntegerType)),
      null)
    checkEvaluation(
      DateSub(Literal(Date.valueOf("2016-02-28")), positiveIntLit), -15909)
    checkEvaluation(
      DateSub(Literal(Date.valueOf("2016-02-28")), negativeIntLit), 49628)
    checkConsistencyBetweenInterpretedAndCodegen(DateSub(_, _), DateType, ByteType)
    checkConsistencyBetweenInterpretedAndCodegen(DateSub(_, _), DateType, ShortType)
    checkConsistencyBetweenInterpretedAndCodegenAllowingException(
      DateSub(_, _), DateType, IntegerType)
  }

  test("SPARK-59859: date_sub fails on overflow instead of wrapping around") {
    checkEvaluation(
      DateSub(Literal(Date.valueOf("1969-12-31")), Literal(Int.MinValue)), Int.MaxValue)
    checkDateTimeOverflow(
      DateSub(Literal(Date.valueOf("2020-01-01")), Literal(Int.MinValue)),
      "subtract -2147483648 days from DATE '2020-01-01'")
    checkDateTimeOverflow(
      DateSub(Literal(Date.valueOf("1900-01-01")), Literal(Int.MaxValue)),
      "subtract 2147483647 days from DATE '1900-01-01'")
  }

  test("SPARK-59859: DATETIME_OVERFLOW of date_add and date_sub formats the date the same way " +
      "under every parser policy") {
    // The legacy formatter rebases a date to the Julian calendar, which overflows for the dates
    // within about 44,500 days of the minimum DATE. The dates come from the input row: the legacy
    // formatter would also fail on the `toString` of a DATE literal of them.
    val start = BoundReference(0, DateType, nullable = false)
    val days = BoundReference(1, IntegerType, nullable = false)
    Seq("legacy", "corrected", "exception").foreach { legacyParserPolicy =>
      withSQLConf(SQLConf.LEGACY_TIME_PARSER_POLICY.key -> legacyParserPolicy) {
        checkDateTimeOverflow(
          DateAdd(start, days),
          InternalRow(Int.MinValue, -1),
          "add -1 days to DATE '-5877641-06-23'")
        checkDateTimeOverflow(
          DateAdd(start, days),
          InternalRow(Int.MaxValue, 1),
          "add 1 days to DATE '+5881580-07-11'")
        checkDateTimeOverflow(
          DateSub(start, days),
          InternalRow(Int.MinValue, 1),
          "subtract 1 days from DATE '-5877641-06-23'")
      }
    }
  }

  test("time_add") {
    val sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS", Locale.US)
    Seq(TimestampType, TimestampNTZType).foreach { dt =>
      for (zid <- outstandingZoneIds) {
        val timeZoneId = Option(zid.getId)
        sdf.setTimeZone(TimeZone.getTimeZone(zid))
        checkEvaluation(
          TimestampAddInterval(
            timestampLiteral("2016-01-29 10:00:00.000", sdf, dt),
            Literal(new CalendarInterval(1, 2, 123000L)),
            timeZoneId),
          timestampAnswer("2016-03-02 10:00:00.123", sdf, dt))

        checkEvaluation(
          TimestampAddInterval(
            Literal.create(null, dt),
            Literal(new CalendarInterval(1, 2, 123000L)),
            timeZoneId),
          null)
        checkEvaluation(
          TimestampAddInterval(
            timestampLiteral("2016-01-29 10:00:00.000", sdf, dt),
            Literal.create(null, CalendarIntervalType),
            timeZoneId),
          null)
        checkEvaluation(
          TimestampAddInterval(
            Literal.create(null, dt),
            Literal.create(null, CalendarIntervalType),
            timeZoneId),
          null)
        checkConsistencyBetweenInterpretedAndCodegen(
          (start: Expression, interval: Expression) =>
            TimestampAddInterval(start, interval, timeZoneId),
          dt, CalendarIntervalType)
      }
    }
  }

  test("time_sub") {
    val sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS", Locale.US)
    for (zid <- outstandingZoneIds) {
      val timeZoneId = Option(zid.getId)
      sdf.setTimeZone(TimeZone.getTimeZone(zid))

      checkEvaluation(
        TimestampAddInterval(
          Literal(new Timestamp(sdf.parse("2016-03-31 10:00:00.000").getTime)),
          UnaryMinus(Literal(new CalendarInterval(1, 0, 0))),
          timeZoneId),
        DateTimeUtils.fromJavaTimestamp(
          new Timestamp(sdf.parse("2016-02-29 10:00:00.000").getTime)))
      checkEvaluation(
        TimestampAddInterval(
          Literal(new Timestamp(sdf.parse("2016-03-31 10:00:00.000").getTime)),
          UnaryMinus(Literal(new CalendarInterval(1, 1, 0))),
          timeZoneId),
        DateTimeUtils.fromJavaTimestamp(
          new Timestamp(sdf.parse("2016-02-28 10:00:00.000").getTime)))
      checkEvaluation(
        TimestampAddInterval(
          Literal(new Timestamp(sdf.parse("2016-03-30 00:00:01.000").getTime)),
          UnaryMinus(Literal(new CalendarInterval(1, 0, 2000000.toLong))),
          timeZoneId),
        DateTimeUtils.fromJavaTimestamp(
          new Timestamp(sdf.parse("2016-02-28 23:59:59.000").getTime)))
      checkEvaluation(
        TimestampAddInterval(
          Literal(new Timestamp(sdf.parse("2016-03-30 00:00:01.000").getTime)),
          UnaryMinus(Literal(new CalendarInterval(1, 1, 2000000.toLong))),
          timeZoneId),
        DateTimeUtils.fromJavaTimestamp(
          new Timestamp(sdf.parse("2016-02-27 23:59:59.000").getTime)))

      checkEvaluation(
        TimestampAddInterval(
          Literal.create(null, TimestampType),
          UnaryMinus(Literal(new CalendarInterval(1, 2, 123000L))),
          timeZoneId),
        null)
      checkEvaluation(
        TimestampAddInterval(
          Literal(new Timestamp(sdf.parse("2016-01-29 10:00:00.000").getTime)),
          UnaryMinus(Literal.create(null, CalendarIntervalType)),
          timeZoneId),
        null)
      checkEvaluation(
        TimestampAddInterval(
          Literal.create(null, TimestampType),
          UnaryMinus(Literal.create(null, CalendarIntervalType)),
          timeZoneId),
        null)
      checkConsistencyBetweenInterpretedAndCodegen((start: Expression, interval: Expression) =>
        TimestampAddInterval(start, UnaryMinus(interval), timeZoneId),
        TimestampType, CalendarIntervalType)
    }
  }

  private def testAddMonths(dataType: DataType): Unit = {
    def addMonths(date: Literal, months: Any): AddMonthsBase = dataType match {
      case IntegerType => AddMonths(date, Literal.create(months, dataType))
      case _: YearMonthIntervalType =>
        val period = if (months == null) null else Period.ofMonths(months.asInstanceOf[Int])
        DateAddYMInterval(date, Literal.create(period, dataType))
    }
    checkEvaluation(addMonths(Literal(Date.valueOf("2015-01-30")), 1),
      DateTimeUtils.fromJavaDate(Date.valueOf("2015-02-28")))
    checkEvaluation(addMonths(Literal(Date.valueOf("2016-03-30")), -1),
      DateTimeUtils.fromJavaDate(Date.valueOf("2016-02-29")))
    checkEvaluation(
      addMonths(Literal(Date.valueOf("2015-01-30")), null),
      null)
    checkEvaluation(addMonths(Literal.create(null, DateType), 1), null)
    checkEvaluation(addMonths(Literal.create(null, DateType), null),
      null)
    // Valid range of DateType is [0001-01-01, 9999-12-31]
    val maxMonthInterval = 10000 * 12
    checkEvaluation(
      addMonths(Literal(LocalDate.parse("0001-01-01")), maxMonthInterval),
      LocalDate.of(10001, 1, 1).toEpochDay.toInt)
    checkEvaluation(
      addMonths(Literal(Date.valueOf("9999-12-31")), -1 * maxMonthInterval), -719529)
  }

  test("add_months") {
    testAddMonths(IntegerType)
    // Test evaluation results between Interpreted mode and Codegen mode
    forAll (
      LiteralGenerator.randomGen(DateType),
      LiteralGenerator.monthIntervalLiterGen
    ) { (l1: Literal, l2: Literal) =>
      cmpInterpretWithCodegen(EmptyRow, AddMonths(l1, l2))
    }
  }

  test("SPARK-34721: add a year-month interval to a date") {
    testAddMonths(YearMonthIntervalType())
    // Test evaluation results between Interpreted mode and Codegen mode
    forAll (
      LiteralGenerator.randomGen(DateType),
      LiteralGenerator.yearMonthIntervalLiteralGen
    ) { (l1: Literal, l2: Literal) =>
      cmpInterpretWithCodegen(EmptyRow, DateAddYMInterval(l1, l2))
    }
  }

  test("months_between") {
    val sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss", Locale.US)
    for (zid <- outstandingZoneIds) {
      val timeZoneId = Option(zid.getId)
      sdf.setTimeZone(TimeZone.getTimeZone(zid))

      checkEvaluation(
        MonthsBetween(
          Literal(new Timestamp(sdf.parse("1997-02-28 10:30:00").getTime)),
          Literal(new Timestamp(sdf.parse("1996-10-30 00:00:00").getTime)),
          Literal.TrueLiteral,
          timeZoneId = timeZoneId), 3.94959677)
      checkEvaluation(
        MonthsBetween(
          Literal(new Timestamp(sdf.parse("1997-02-28 10:30:00").getTime)),
          Literal(new Timestamp(sdf.parse("1996-10-30 00:00:00").getTime)),
          Literal.FalseLiteral,
          timeZoneId = timeZoneId), 3.9495967741935485)

      Seq(Literal.FalseLiteral, Literal.TrueLiteral). foreach { roundOff =>
        checkEvaluation(
          MonthsBetween(
            Literal(new Timestamp(sdf.parse("2015-01-30 11:52:00").getTime)),
            Literal(new Timestamp(sdf.parse("2015-01-30 11:50:00").getTime)),
            roundOff,
            timeZoneId = timeZoneId), 0.0)
        checkEvaluation(
          MonthsBetween(
            Literal(new Timestamp(sdf.parse("2015-01-31 00:00:00").getTime)),
            Literal(new Timestamp(sdf.parse("2015-03-31 22:00:00").getTime)),
            roundOff,
            timeZoneId = timeZoneId), -2.0)
        checkEvaluation(
          MonthsBetween(
            Literal(new Timestamp(sdf.parse("2015-03-31 22:00:00").getTime)),
            Literal(new Timestamp(sdf.parse("2015-02-28 00:00:00").getTime)),
            roundOff,
            timeZoneId = timeZoneId), 1.0)
      }
      val t = Literal(Timestamp.valueOf("2015-03-31 22:00:00"))
      val tnull = Literal.create(null, TimestampType)
      checkEvaluation(MonthsBetween(t, tnull, Literal.TrueLiteral, timeZoneId = timeZoneId), null)
      checkEvaluation(MonthsBetween(tnull, t, Literal.TrueLiteral, timeZoneId = timeZoneId), null)
      checkEvaluation(
        MonthsBetween(tnull, tnull, Literal.TrueLiteral, timeZoneId = timeZoneId), null)
      checkEvaluation(
        MonthsBetween(t, t, Literal.create(null, BooleanType), timeZoneId = timeZoneId), null)
      checkConsistencyBetweenInterpretedAndCodegen(
        (time1: Expression, time2: Expression, roundOff: Expression) =>
          MonthsBetween(time1, time2, roundOff, timeZoneId = timeZoneId),
        TimestampType, TimestampType, BooleanType)
    }
  }

  test("SPARK-57819: months_between over nanosecond-precision timestamps") {
    val ntzType = TimestampNTZNanosType(9)
    val ltzType = TimestampLTZNanosType(9)

    // A nanos operand is reduced to its epochMicros, so the result must match the
    // microsecond-only result exactly, regardless of the nanosWithinMicro remainder.
    val ntz1 = DateTimeUtils.localDateTimeToTimestampNanos(
      LocalDateTime.parse("1997-02-28T10:30:00"), 9)
    val ntz2 = DateTimeUtils.localDateTimeToTimestampNanos(
      LocalDateTime.parse("1996-10-30T00:00:00"), 9)
    checkEvaluation(
      MonthsBetween(Literal.create(ntz1, ntzType), Literal.create(ntz2, ntzType),
        Literal.TrueLiteral, Some("UTC")),
      3.94959677)
    checkEvaluation(
      MonthsBetween(Literal.create(ntz1, ntzType), Literal.create(ntz2, ntzType),
        Literal.FalseLiteral, Some("UTC")),
      3.9495967741935485)

    val ltz1 = DateTimeUtils.instantToTimestampNanos(Instant.parse("1997-02-28T10:30:00Z"), 9)
    val ltz2 = DateTimeUtils.instantToTimestampNanos(Instant.parse("1996-10-30T00:00:00Z"), 9)
    checkEvaluation(
      MonthsBetween(Literal.create(ltz1, ltzType), Literal.create(ltz2, ltzType),
        Literal.TrueLiteral, Some("UTC")),
      3.94959677)
    checkEvaluation(
      MonthsBetween(Literal.create(ltz1, ltzType), Literal.create(ltz2, ltzType),
        Literal.FalseLiteral, Some("UTC")),
      3.9495967741935485)

    // A non-zero nanosWithinMicro remainder must not perturb the result: only epochMicros
    // reaches the computation, at both the coarse (whole-day) and fine (whole-second) branches.
    val ntz1WithNanos = DateTimeUtils.localDateTimeToTimestampNanos(
      LocalDateTime.parse("1997-02-28T10:30:00.000000999"), 9)
    assert(ntz1WithNanos.epochMicros == ntz1.epochMicros)
    assert(ntz1WithNanos.nanosWithinMicro == 999)
    checkEvaluation(
      MonthsBetween(Literal.create(ntz1WithNanos, ntzType), Literal.create(ntz2, ntzType),
        Literal.FalseLiteral, Some("UTC")),
      3.9495967741935485)
    val sameDayNtz1 = DateTimeUtils.localDateTimeToTimestampNanos(
      LocalDateTime.parse("2015-01-30T11:52:00.000000999"), 9)
    val sameDayNtz2 = DateTimeUtils.localDateTimeToTimestampNanos(
      LocalDateTime.parse("2015-01-30T11:50:00"), 9)
    checkEvaluation(
      MonthsBetween(Literal.create(sameDayNtz1, ntzType), Literal.create(sameDayNtz2, ntzType),
        Literal.TrueLiteral, Some("UTC")),
      0.0)

    // A nanos operand paired with a plain (microsecond) timestamp operand must produce the same
    // result as the all-nanos case above.
    checkEvaluation(
      MonthsBetween(Literal.create(ntz1, ntzType),
        Literal(Instant.parse("1996-10-30T00:00:00Z")), Literal.FalseLiteral, Some("UTC")),
      3.9495967741935485)
    checkEvaluation(
      MonthsBetween(Literal(Instant.parse("1997-02-28T10:30:00Z")),
        Literal.create(ltz2, ltzType), Literal.FalseLiteral, Some("UTC")),
      3.9495967741935485)

    // Each timestamp family keeps its own wall-clock semantics when the session zone is not UTC:
    // the TIMESTAMP_NTZ family (micros and nanos alike) is evaluated in UTC, so pairing a nanos
    // NTZ operand with a microsecond NTZ operand matches the all-micros NTZ result rather than
    // shifting one side by the session offset.
    checkEvaluation(
      MonthsBetween(Literal.create(ntz1, ntzType),
        Literal(LocalDateTime.parse("1996-10-30T00:00:00")), Literal.FalseLiteral, Some(LA.getId)),
      3.9495967741935485)
    checkEvaluation(
      MonthsBetween(Literal(LocalDateTime.parse("1997-02-28T10:30:00")),
        Literal.create(ntz2, ntzType), Literal.FalseLiteral, Some(LA.getId)),
      3.9495967741935485)
    // The TIMESTAMP_LTZ family is evaluated in the session zone, so an LTZ nanos operand tracks
    // the session offset the same way its microsecond counterpart does.
    val laLtz1 = DateTimeUtils.instantToTimestampNanos(Instant.parse("1997-02-28T18:30:00Z"), 9)
    val laLtz2 = DateTimeUtils.instantToTimestampNanos(Instant.parse("1996-10-30T08:00:00Z"), 9)
    checkEvaluation(
      MonthsBetween(Literal.create(laLtz1, ltzType), Literal.create(laLtz2, ltzType),
        Literal.FalseLiteral, Some(LA.getId)),
      3.9495967741935485)
    checkEvaluation(
      MonthsBetween(Literal.create(laLtz1, ltzType),
        Literal(Instant.parse("1996-10-30T08:00:00Z")), Literal.FalseLiteral, Some(LA.getId)),
      3.9495967741935485)

    checkConsistencyBetweenInterpretedAndCodegen(
      (time1: Expression, time2: Expression, roundOff: Expression) =>
        MonthsBetween(time1, time2, roundOff, Some("UTC")),
      ntzType, ntzType, BooleanType)
    checkConsistencyBetweenInterpretedAndCodegen(
      (time1: Expression, time2: Expression, roundOff: Expression) =>
        MonthsBetween(time1, time2, roundOff, Some("UTC")),
      ltzType, ltzType, BooleanType)
    checkConsistencyBetweenInterpretedAndCodegen(
      (time1: Expression, time2: Expression, roundOff: Expression) =>
        MonthsBetween(time1, time2, roundOff, Some("UTC")),
      ntzType, TimestampType, BooleanType)
    checkConsistencyBetweenInterpretedAndCodegen(
      (time1: Expression, time2: Expression, roundOff: Expression) =>
        MonthsBetween(time1, time2, roundOff, Some("UTC")),
      TimestampNTZType, ntzType, BooleanType)

    checkEvaluation(
      MonthsBetween(Literal.create(null, ntzType), Literal.create(ntz2, ntzType),
        Literal.TrueLiteral, Some("UTC")),
      null)
    checkEvaluation(
      MonthsBetween(Literal.create(ntz1, ntzType), Literal.create(null, ntzType),
        Literal.TrueLiteral, Some("UTC")),
      null)
  }

  test("last_day") {
    checkEvaluation(LastDay(Literal(Date.valueOf("2015-02-28"))), Date.valueOf("2015-02-28"))
    checkEvaluation(LastDay(Literal(Date.valueOf("2015-03-27"))), Date.valueOf("2015-03-31"))
    checkEvaluation(LastDay(Literal(Date.valueOf("2015-04-26"))), Date.valueOf("2015-04-30"))
    checkEvaluation(LastDay(Literal(Date.valueOf("2015-05-25"))), Date.valueOf("2015-05-31"))
    checkEvaluation(LastDay(Literal(Date.valueOf("2015-06-24"))), Date.valueOf("2015-06-30"))
    checkEvaluation(LastDay(Literal(Date.valueOf("2015-07-23"))), Date.valueOf("2015-07-31"))
    checkEvaluation(LastDay(Literal(Date.valueOf("2015-08-01"))), Date.valueOf("2015-08-31"))
    checkEvaluation(LastDay(Literal(Date.valueOf("2015-09-02"))), Date.valueOf("2015-09-30"))
    checkEvaluation(LastDay(Literal(Date.valueOf("2015-10-03"))), Date.valueOf("2015-10-31"))
    checkEvaluation(LastDay(Literal(Date.valueOf("2015-11-04"))), Date.valueOf("2015-11-30"))
    checkEvaluation(LastDay(Literal(Date.valueOf("2015-12-05"))), Date.valueOf("2015-12-31"))
    checkEvaluation(LastDay(Literal(Date.valueOf("2016-01-06"))), Date.valueOf("2016-01-31"))
    checkEvaluation(LastDay(Literal(Date.valueOf("2016-02-07"))), Date.valueOf("2016-02-29"))
    checkEvaluation(LastDay(Literal.create(null, DateType)), null)
    checkConsistencyBetweenInterpretedAndCodegen(LastDay, DateType)
  }

  test("next_day") {
    def testNextDay(input: String, dayOfWeek: String, output: String): Unit = {
      checkEvaluation(
        NextDay(Literal(Date.valueOf(input)), NonFoldableLiteral(dayOfWeek)),
        DateTimeUtils.fromJavaDate(Date.valueOf(output)))
      checkEvaluation(
        NextDay(Literal(Date.valueOf(input)), Literal(dayOfWeek)),
        DateTimeUtils.fromJavaDate(Date.valueOf(output)))
    }
    testNextDay("2015-07-23", "Mon", "2015-07-27")
    testNextDay("2015-07-23", "mo", "2015-07-27")
    testNextDay("2015-07-23", "Tue", "2015-07-28")
    testNextDay("2015-07-23", "tu", "2015-07-28")
    testNextDay("2015-07-23", "we", "2015-07-29")
    testNextDay("2015-07-23", "wed", "2015-07-29")
    testNextDay("2015-07-23", "Thu", "2015-07-30")
    testNextDay("2015-07-23", "TH", "2015-07-30")
    testNextDay("2015-07-23", "Fri", "2015-07-24")
    testNextDay("2015-07-23", "fr", "2015-07-24")

    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
        var expr: Expression = NextDay(Literal(Date.valueOf("2015-07-23")), Literal("xx"))
        if (ansiEnabled) {
          val errMsg = "Illegal input for day of week: xx"
          checkExceptionInExpression[Exception](expr, errMsg)
        } else {
          checkEvaluation(expr, null)
        }

        expr = NextDay(Literal.create(null, DateType), Literal("xx"))
        checkEvaluation(expr, null)

        expr = NextDay(Literal(Date.valueOf("2015-07-23")), Literal.create(null, StringType))
        checkEvaluation(expr, null)

        // Test escaping of dayOfWeek
        expr = NextDay(Literal(Date.valueOf("2015-07-23")), Literal("\"quote"))
        GenerateUnsafeProjection.generate(expr :: Nil)
        if (ansiEnabled) {
          val errMsg = """Illegal input for day of week: "quote"""
          checkExceptionInExpression[Exception](expr, errMsg)
        } else {
          checkEvaluation(expr, null)
        }
      }
    }
  }

  test("SPARK-60929: last_day near the DATE range bounds") {
    val min = Int.MinValue // -5877641-06-23
    val max = Int.MaxValue // +5881580-07-11
    checkEvaluation(LastDay(Literal(min, DateType)), min + 7)
    checkEvaluation(LastDay(Literal(max - 11, DateType)), max - 11)
    Seq(max - 10 -> "+5881580-07-01", max -> "+5881580-07-11").foreach { case (days, date) =>
      checkErrorInExpression[SparkArithmeticException](
        LastDay(Literal(days, DateType)),
        condition = "DATETIME_OVERFLOW",
        parameters = Map("operation" -> s"find the last day of the month of DATE '$date'"))
    }
  }

  test("SPARK-60929: next_day near the DATE range bounds") {
    val min = Int.MinValue // -5877641-06-23, a Tuesday
    val max = Int.MaxValue // +5881580-07-11, a Friday
    // `failOnError` only governs an invalid day of week. Codegen has a path for a foldable one.
    Seq(true, false).foreach { failOnError =>
      Seq[String => Expression](s => Literal(s), s => NonFoldableLiteral(s)).foreach { dayOfWeek =>
        def nextDay(days: Int, dow: String): NextDay =
          NextDay(Literal(days, DateType), dayOfWeek(dow), failOnError)
        checkEvaluation(nextDay(min, "MO"), min + 6)
        checkEvaluation(nextDay(min, "FR"), min + 3)
        checkEvaluation(nextDay(min, "TU"), min + 7)
        checkEvaluation(nextDay(max - 7, "FR"), max)
        checkEvaluation(nextDay(max - 6, "FR"), max)
        checkErrorInExpression[SparkArithmeticException](
          nextDay(max - 6, "SA"),
          condition = "DATETIME_OVERFLOW",
          parameters = Map("operation" -> "find the next SATURDAY after DATE '+5881580-07-05'"))
        checkErrorInExpression[SparkArithmeticException](
          nextDay(max, "Mon"),
          condition = "DATETIME_OVERFLOW",
          parameters = Map("operation" -> "find the next MONDAY after DATE '+5881580-07-11'"))
      }
    }
  }

  test("SPARK-60929: trunc near the minimum DATE") {
    val min = Int.MinValue // -5877641-06-23
    val lastDayOfMinYear = DateTimeUtils.localDateToDays(LocalDate.of(-5877641, 12, 31))
    // Codegen has a path for a foldable format.
    Seq[String => Expression](s => Literal(s), s => NonFoldableLiteral(s)).foreach { format =>
      def trunc(days: Int, fmt: String): TruncDate = TruncDate(Literal(days, DateType), format(fmt))
      checkEvaluation(trunc(min + 6, "WEEK"), min + 6)
      checkEvaluation(trunc(min + 8, "WEEK"), min + 6)
      checkEvaluation(trunc(min + 8, "MM"), min + 8)
      checkEvaluation(trunc(min + 8, "QUARTER"), min + 8)
      checkEvaluation(trunc(lastDayOfMinYear + 1, "YEAR"), lastDayOfMinYear + 1)
      Seq(
        (min + 5, "WEEK", "DATE '-5877641-06-28' to WEEK"),
        (min + 7, "MM", "DATE '-5877641-06-30' to MONTH"),
        (min, "QUARTER", "DATE '-5877641-06-23' to QUARTER"),
        (lastDayOfMinYear, "YEAR", "DATE '-5877641-12-31' to YEAR")).foreach {
        case (days, fmt, operation) =>
          checkErrorInExpression[SparkArithmeticException](
            trunc(days, fmt),
            condition = "DATETIME_OVERFLOW",
            parameters = Map("operation" -> s"truncate $operation"))
      }
    }
  }

  private def testTruncDate(input: Date, fmt: String, expected: Date): Unit = {
    checkEvaluation(TruncDate(Literal.create(input, DateType), Literal.create(fmt, StringType)),
      expected)
    checkEvaluation(
      TruncDate(Literal.create(input, DateType), NonFoldableLiteral.create(fmt, StringType)),
      expected)
    // SPARK-38990: ensure that evaluation with input rows also works
    val catalystInput = CatalystTypeConverters.convertToCatalyst(input)
    val inputRow = InternalRow(catalystInput, UTF8String.fromString(fmt))
    checkEvaluation(
      TruncDate(
        BoundReference(ordinal = 0, dataType = DateType, nullable = true),
        BoundReference(ordinal = 1, dataType = StringType, nullable = true)),
      expected,
      inputRow)
  }

  test("TruncDate") {
    val date = Date.valueOf("2015-07-22")
    Seq("yyyy", "YYYY", "year", "YEAR", "yy", "YY").foreach { fmt =>
      testTruncDate(date, fmt, Date.valueOf("2015-01-01"))
    }
    Seq("month", "MONTH", "mon", "MON", "mm", "MM").foreach { fmt =>
      testTruncDate(date, fmt, Date.valueOf("2015-07-01"))
    }
    testTruncDate(date, "DD", null)
    testTruncDate(date, "SECOND", null)
    testTruncDate(date, "HOUR", null)
    testTruncDate(null, "MON", null)
    // Test escaping of format
    GenerateUnsafeProjection.generate(TruncDate(Literal(0, DateType), Literal("\"quote")) :: Nil)
  }

  private def testTruncTimestamp(input: Timestamp, fmt: String, expected: Timestamp): Unit = {
    checkEvaluation(
      TruncTimestamp(Literal.create(fmt, StringType), Literal.create(input, TimestampType)),
      expected)
    checkEvaluation(
      TruncTimestamp(
        NonFoldableLiteral.create(fmt, StringType), Literal.create(input, TimestampType)),
      expected)
    // SPARK-38990: ensure that evaluation with input rows also works
    val catalystInput = CatalystTypeConverters.convertToCatalyst(input)
    val inputRow = InternalRow(UTF8String.fromString(fmt), catalystInput)
    checkEvaluation(
      TruncTimestamp(
        BoundReference(ordinal = 0, dataType = StringType, nullable = true),
        BoundReference(ordinal = 1, dataType = TimestampType, nullable = true)),
      expected,
      inputRow)
  }

  test("TruncTimestamp") {
    withDefaultTimeZone(UTC) {
      val inputDate = Timestamp.valueOf("2015-07-22 05:30:06")

      Seq("yyyy", "YYYY", "year", "YEAR", "yy", "YY").foreach { fmt =>
        testTruncTimestamp(
          inputDate, fmt,
          Timestamp.valueOf("2015-01-01 00:00:00"))
      }

      Seq("month", "MONTH", "mon", "MON", "mm", "MM").foreach { fmt =>
        testTruncTimestamp(
          inputDate, fmt,
          Timestamp.valueOf("2015-07-01 00:00:00"))
      }

      Seq("DAY", "day", "DD", "dd").foreach { fmt =>
        testTruncTimestamp(
          inputDate, fmt,
          Timestamp.valueOf("2015-07-22 00:00:00"))
      }

      Seq("HOUR", "hour").foreach { fmt =>
        testTruncTimestamp(
          inputDate, fmt,
          Timestamp.valueOf("2015-07-22 05:00:00"))
      }

      Seq("MINUTE", "minute").foreach { fmt =>
        testTruncTimestamp(
          inputDate, fmt,
          Timestamp.valueOf("2015-07-22 05:30:00"))
      }

      Seq("SECOND", "second").foreach { fmt =>
        testTruncTimestamp(
          inputDate, fmt,
          Timestamp.valueOf("2015-07-22 05:30:06"))
      }

      Seq("WEEK", "week").foreach { fmt =>
        testTruncTimestamp(
          inputDate, fmt,
          Timestamp.valueOf("2015-07-20 00:00:00"))
      }

      Seq("QUARTER", "quarter").foreach { fmt =>
        testTruncTimestamp(
          inputDate, fmt,
          Timestamp.valueOf("2015-07-01 00:00:00"))
      }

      testTruncTimestamp(null, "MON", null)
    }
  }

  test("TruncTimestamp of Long.MinValue overflows with ArithmeticException") {
    withDefaultTimeZone(UTC) {
      // Long.MinValue is the smallest representable timestamp value (in micros). Truncating it
      // rounds the value down to an earlier instant, which falls below the representable micros
      // range. The overflow must surface as an ArithmeticException instead of silently wrapping
      // around to a bogus (positive) timestamp.
      val minTimestamp = Literal.create(Long.MinValue, TimestampType)
      Seq("YEAR", "QUARTER", "MONTH", "WEEK", "DAY", "HOUR", "MINUTE",
          "SECOND", "MILLISECOND").foreach { fmt =>
        // The overflow surfaces as a raw `ArithmeticException` from `Math.*Exact`, which
        // `checkEvaluation` wraps in a scalatest `TestFailedException`. Unwrap it via `getCause`
        // and assert the type. The exception message is not part of the API contract: JDK 25 may
        // throw it with a `null` message in codegen mode (JIT "hot throw", see SPARK-55714 /
        // SPARK-55755 / JDK-8367990), while the interpreter reports "long overflow", so tolerate
        // a null message. Mirrors the `TimestampAddInterval` overflow check in this suite.
        val e = intercept[Exception] {
          checkEvaluation(
            TruncTimestamp(Literal.create(fmt, StringType), minTimestamp),
            null)
        }.getCause
        assert(e.isInstanceOf[ArithmeticException])
        assert(e.getMessage == null || e.getMessage.contains("overflow"))
      }
    }
  }

  test("SPARK-57821: date_trunc on nanosecond timestamps") {
    withDefaultTimeZone(UTC) {
      Seq(7, 8, 9).foreach { p =>
        // Full 9-digit fraction floored to precision p by the carrier builders.
        val ntz = DateTimeUtils.localDateTimeToTimestampNanos(
          LocalDateTime.parse("2015-07-22T05:30:06.123456789"), precision = p)
        val ltz = DateTimeUtils.instantToTimestampNanos(
          Instant.parse("2015-07-22T05:30:06.123456789Z"), precision = p)

        def ntzExpected(s: String): TimestampNanosVal =
          DateTimeUtils.localDateTimeToTimestampNanos(LocalDateTime.parse(s), precision = p)
        def ltzExpected(s: String): TimestampNanosVal =
          DateTimeUtils.instantToTimestampNanos(Instant.parse(s), precision = p)

        // (fmt, NTZ-expected-localdatetime, LTZ-expected-instant). Every unit zeroes the
        // whole fraction (incl. nanosWithinMicro); MICROSECOND keeps epochMicros only.
        val cases = Seq(
          ("YEAR", "2015-01-01T00:00:00", "2015-01-01T00:00:00Z"),
          ("QUARTER", "2015-07-01T00:00:00", "2015-07-01T00:00:00Z"),
          ("MONTH", "2015-07-01T00:00:00", "2015-07-01T00:00:00Z"),
          ("WEEK", "2015-07-20T00:00:00", "2015-07-20T00:00:00Z"),
          ("DAY", "2015-07-22T00:00:00", "2015-07-22T00:00:00Z"),
          ("HOUR", "2015-07-22T05:00:00", "2015-07-22T05:00:00Z"),
          ("MINUTE", "2015-07-22T05:30:00", "2015-07-22T05:30:00Z"),
          ("SECOND", "2015-07-22T05:30:06", "2015-07-22T05:30:06Z"),
          ("MILLISECOND", "2015-07-22T05:30:06.123", "2015-07-22T05:30:06.123Z"),
          ("MICROSECOND", "2015-07-22T05:30:06.123456", "2015-07-22T05:30:06.123456Z"))

        cases.foreach { case (fmt, ntzExp, ltzExp) =>
          checkEvaluation(
            TruncTimestamp(Literal.create(fmt, StringType),
              Literal.create(ntz, TimestampNTZNanosType(p)), UTC_OPT),
            ntzExpected(ntzExp))
          checkEvaluation(
            TruncTimestamp(Literal.create(fmt, StringType),
              Literal.create(ltz, TimestampLTZNanosType(p)), UTC_OPT),
            ltzExpected(ltzExp))
          // nanosWithinMicro is always zeroed.
          assert(ntzExpected(ntzExp).nanosWithinMicro == 0)
        }

        // NTZ stays NTZ, LTZ stays LTZ.
        assert(TruncTimestamp(Literal("DAY"), Literal.create(ntz, TimestampNTZNanosType(p)),
          UTC_OPT).dataType == TimestampNTZNanosType(p))
        assert(TruncTimestamp(Literal("DAY"), Literal.create(ltz, TimestampLTZNanosType(p)),
          UTC_OPT).dataType == TimestampLTZNanosType(p))

        // Unsupported / null format => null.
        checkEvaluation(
          TruncTimestamp(Literal.create("INVALID", StringType),
            Literal.create(ntz, TimestampNTZNanosType(p)), UTC_OPT), null)

        // eval / codegen parity.
        checkConsistencyBetweenInterpretedAndCodegen(
          (fmt: Expression, ts: Expression) => TruncTimestamp(fmt, ts, UTC_OPT),
          StringType, TimestampNTZNanosType(p))
        checkConsistencyBetweenInterpretedAndCodegen(
          (fmt: Expression, ts: Expression) => TruncTimestamp(fmt, ts, UTC_OPT),
          StringType, TimestampLTZNanosType(p))
      }
    }
  }

  test("unsupported fmt fields for trunc/date_trunc results null") {
    Seq("INVALID", "decade", "century", "millennium", "whatever", null).foreach { field =>
      testTruncDate(Date.valueOf("2000-03-08"), field, null)
      testTruncDate(null, field, null)
      testTruncTimestamp(Timestamp.valueOf("2000-03-08 11:12:13"), field, null)
      testTruncTimestamp(null, field, null)
    }
  }

  test("from_unixtime") {
    Seq("legacy", "corrected").foreach { legacyParserPolicy =>
      withSQLConf(SQLConf.LEGACY_TIME_PARSER_POLICY.key -> legacyParserPolicy) {
        val fmt1 = "yyyy-MM-dd HH:mm:ss"
        val sdf1 = new SimpleDateFormat(fmt1, Locale.US)
        val fmt2 = "yyyy-MM-dd HH:mm:ss.SSS"
        val sdf2 = new SimpleDateFormat(fmt2, Locale.US)
        for (zid <- outstandingZoneIds) {
          val timeZoneId = Option(zid.getId)
          val tz = TimeZone.getTimeZone(zid)
          sdf1.setTimeZone(tz)
          sdf2.setTimeZone(tz)

          checkEvaluation(
            FromUnixTime(Literal(0L), Literal(fmt1), timeZoneId),
            sdf1.format(new Timestamp(0)))
          checkEvaluation(FromUnixTime(
            Literal(1000L), Literal(fmt1), timeZoneId),
            sdf1.format(new Timestamp(1000000)))
          checkEvaluation(
            FromUnixTime(Literal(-1000L), Literal(fmt2), timeZoneId),
            sdf2.format(new Timestamp(-1000000)))
          checkEvaluation(
            FromUnixTime(
              Literal.create(null, LongType),
              Literal.create(null, StringType), timeZoneId),
            null)
          checkEvaluation(
            FromUnixTime(Literal.create(null, LongType), Literal(fmt1), timeZoneId),
            null)
          checkEvaluation(
            FromUnixTime(Literal(1000L), Literal.create(null, StringType), timeZoneId),
            null)

          // SPARK-28072 The codegen path for non-literal input should also work
          checkEvaluation(
            expression = FromUnixTime(
              BoundReference(ordinal = 0, dataType = LongType, nullable = true),
              BoundReference(ordinal = 1, dataType = StringType, nullable = true),
              timeZoneId),
            expected = UTF8String.fromString(sdf1.format(new Timestamp(0))),
            inputRow = InternalRow(0L, UTF8String.fromString(fmt1)))
        }
      }
    }
    // Test escaping of format
    GenerateUnsafeProjection.generate(FromUnixTime(Literal(0L), Literal("\""), UTC_OPT) :: Nil)
  }

  test("unix_timestamp") {
    Seq("legacy", "corrected").foreach { legacyParserPolicy =>
      withSQLConf(SQLConf.LEGACY_TIME_PARSER_POLICY.key -> legacyParserPolicy) {
        val sdf1 = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss", Locale.US)
        val fmt2 = "yyyy-MM-dd HH:mm:ss.SSS"
        val sdf2 = new SimpleDateFormat(fmt2, Locale.US)
        val fmt3 = "yy-MM-dd"
        val sdf3 = new SimpleDateFormat(fmt3, Locale.US)
        sdf3.setTimeZone(TimeZoneUTC)

        withDefaultTimeZone(UTC) {
          for (zid <- outstandingZoneIds) {
            val timeZoneId = Option(zid.getId)
            val tz = TimeZone.getTimeZone(zid)
            sdf1.setTimeZone(tz)
            sdf2.setTimeZone(tz)

            val date1 = Date.valueOf("2015-07-24")
            checkEvaluation(UnixTimestamp(
              Literal(sdf1.format(new Timestamp(0))),
              Literal("yyyy-MM-dd HH:mm:ss"), timeZoneId), 0L)
            checkEvaluation(UnixTimestamp(
              Literal(sdf1.format(new Timestamp(1000000))),
              Literal("yyyy-MM-dd HH:mm:ss"), timeZoneId),
              1000L)
            checkEvaluation(
              UnixTimestamp(
                Literal(new Timestamp(1000000)), Literal("yyyy-MM-dd HH:mm:ss"), timeZoneId),
              1000L)
            checkEvaluation(
              UnixTimestamp(
                Literal(DateTimeUtils.microsToLocalDateTime(DateTimeUtils.millisToMicros(1000000))),
                Literal("yyyy-MM-dd HH:mm:ss"), timeZoneId),
              1000L)
            checkEvaluation(
              UnixTimestamp(Literal(date1), Literal("yyyy-MM-dd HH:mm:ss"), timeZoneId),
              MICROSECONDS.toSeconds(
                DateTimeUtils.daysToMicros(DateTimeUtils.fromJavaDate(date1), tz.toZoneId)))
            checkEvaluation(
              UnixTimestamp(Literal(sdf2.format(new Timestamp(-1000000))),
                Literal(fmt2), timeZoneId),
              -1000L)
            checkEvaluation(UnixTimestamp(
              Literal(sdf3.format(Date.valueOf("2015-07-24"))), Literal(fmt3), timeZoneId),
              MICROSECONDS.toSeconds(DateTimeUtils.daysToMicros(
                DateTimeUtils.fromJavaDate(Date.valueOf("2015-07-24")), tz.toZoneId)))
            checkEvaluation(
              UnixTimestamp(
                Literal.create(null, DateType), Literal.create(null, StringType), timeZoneId),
              null)
            checkEvaluation(
              UnixTimestamp(
                Literal.create(null, DateType),
                Literal("yyyy-MM-dd HH:mm:ss"), timeZoneId),
              null)
            checkEvaluation(
              UnixTimestamp(Literal(date1), Literal.create(null, StringType), timeZoneId),
              MICROSECONDS.toSeconds(
                DateTimeUtils.daysToMicros(DateTimeUtils.fromJavaDate(date1), tz.toZoneId)))
          }
        }
      }
    }
    // Test escaping of format
    GenerateUnsafeProjection.generate(
      UnixTimestamp(Literal("2015-07-24"), Literal("\""), UTC_OPT) :: Nil)
  }

  test("to_unix_timestamp") {
    Seq("legacy", "corrected").foreach { legacyParserPolicy =>
      withSQLConf(SQLConf.LEGACY_TIME_PARSER_POLICY.key -> legacyParserPolicy) {
        val fmt1 = "yyyy-MM-dd HH:mm:ss"
        val sdf1 = new SimpleDateFormat(fmt1, Locale.US)
        val fmt2 = "yyyy-MM-dd HH:mm:ss.SSS"
        val sdf2 = new SimpleDateFormat(fmt2, Locale.US)
        val fmt3 = "yy-MM-dd"
        val sdf3 = new SimpleDateFormat(fmt3, Locale.US)
        sdf3.setTimeZone(TimeZoneUTC)

        withDefaultTimeZone(UTC) {
          for (zid <- outstandingZoneIds) {
            val timeZoneId = Option(zid.getId)
            val tz = TimeZone.getTimeZone(zid)
            sdf1.setTimeZone(tz)
            sdf2.setTimeZone(tz)

            val date1 = Date.valueOf("2015-07-24")
            checkEvaluation(ToUnixTimestamp(
              Literal(sdf1.format(new Timestamp(0))), Literal(fmt1), timeZoneId), 0L)
            checkEvaluation(ToUnixTimestamp(
              Literal(sdf1.format(new Timestamp(1000000))), Literal(fmt1), timeZoneId),
              1000L)
            checkEvaluation(ToUnixTimestamp(
              Literal(new Timestamp(1000000)), Literal(fmt1)),
              1000L)
            checkEvaluation(ToUnixTimestamp(
              Literal(DateTimeUtils.microsToLocalDateTime(DateTimeUtils.millisToMicros(1000000))),
              Literal(fmt1)),
              1000L)
            checkEvaluation(
              ToUnixTimestamp(Literal(date1), Literal(fmt1), timeZoneId),
              MICROSECONDS.toSeconds(
                DateTimeUtils.daysToMicros(DateTimeUtils.fromJavaDate(date1), zid)))
            checkEvaluation(
              ToUnixTimestamp(
                Literal(sdf2.format(new Timestamp(-1000000))),
                Literal(fmt2), timeZoneId),
              -1000L)
            checkEvaluation(ToUnixTimestamp(
              Literal(sdf3.format(Date.valueOf("2015-07-24"))), Literal(fmt3), timeZoneId),
              MICROSECONDS.toSeconds(DateTimeUtils.daysToMicros(
                DateTimeUtils.fromJavaDate(Date.valueOf("2015-07-24")), zid)))
            checkEvaluation(ToUnixTimestamp(
              Literal.create(null, DateType), Literal.create(null, StringType), timeZoneId), null)
            checkEvaluation(
              ToUnixTimestamp(
                Literal.create(null, DateType), Literal(fmt1), timeZoneId),
              null)
            checkEvaluation(ToUnixTimestamp(
              Literal(date1), Literal.create(null, StringType), timeZoneId),
              MICROSECONDS.toSeconds(
                DateTimeUtils.daysToMicros(DateTimeUtils.fromJavaDate(date1), zid)))

            // SPARK-28072 The codegen path for non-literal input should also work
            checkEvaluation(
              expression = ToUnixTimestamp(
                BoundReference(ordinal = 0, dataType = StringType, nullable = true),
                BoundReference(ordinal = 1, dataType = StringType, nullable = true),
                timeZoneId),
              expected = 0L,
              inputRow = InternalRow(
                UTF8String.fromString(sdf1.format(new Timestamp(0))), UTF8String.fromString(fmt1)))
          }
        }
      }
    }
    // Test escaping of format
    GenerateUnsafeProjection.generate(
      ToUnixTimestamp(Literal("2015-07-24"), Literal("\""), UTC_OPT) :: Nil)
  }

  test("SPARK-57528: unix_timestamp / to_unix_timestamp over nanosecond-precision timestamps") {
    import org.apache.spark.sql.catalyst.util.TimestampNanosTestUtils._
    val fmt = Literal("yyyy-MM-dd HH:mm:ss")

    // A post-epoch value with non-zero sub-second digits: 2008-12-25 15:30:00.123456789 ->
    // 1230219000. unix_timestamp does not apply a zone shift, so the NTZ wall-clock value and the
    // LTZ instant at the same UTC reading produce the same whole-second result.
    val ntz = localDateTimeToNanosVal(timestampNTZ(2008, 12, 25, 15, 30, 0, 123456789))
    val ltz = instantToNanosVal(Instant.parse("2008-12-25T15:30:00.123456789Z"))
    foreachNanosPrecision { p =>
      checkEvaluation(
        UnixTimestamp(Literal.create(ntz, TimestampNTZNanosType(p)), fmt, UTC_OPT), 1230219000L)
      checkEvaluation(
        ToUnixTimestamp(Literal.create(ntz, TimestampNTZNanosType(p)), fmt, UTC_OPT), 1230219000L)
      checkEvaluation(
        UnixTimestamp(Literal.create(ltz, TimestampLTZNanosType(p)), fmt, UTC_OPT), 1230219000L)
      checkEvaluation(
        ToUnixTimestamp(Literal.create(ltz, TimestampLTZNanosType(p)), fmt, UTC_OPT), 1230219000L)
    }

    // The format is ignored for the timestamp-argument form: a deliberately invalid format still
    // yields the same whole-second result, since the timestamp branch never consults the format.
    val badFmt = Literal("not-a-format")
    foreachNanosPrecision { p =>
      checkEvaluation(
        UnixTimestamp(Literal.create(ntz, TimestampNTZNanosType(p)), badFmt, UTC_OPT),
        1230219000L)
      checkEvaluation(
        ToUnixTimestamp(Literal.create(ltz, TimestampLTZNanosType(p)), badFmt, UTC_OPT),
        1230219000L)
    }

    // Pre-epoch sub-second value: 1969-12-31 23:59:59.5 has epochMicros -500000, which divides to
    // 0 (truncation toward zero), matching the existing microsecond-timestamp behavior.
    val preEpoch = localDateTimeToNanosVal(timestampNTZ(1969, 12, 31, 23, 59, 59, 500000000))
    checkEvaluation(
      UnixTimestamp(Literal.create(preEpoch, TimestampNTZNanosType(9)), fmt, UTC_OPT), 0L)

    // NULL input.
    checkEvaluation(
      UnixTimestamp(Literal.create(null, TimestampNTZNanosType(9)), fmt, UTC_OPT), null)
    checkEvaluation(
      ToUnixTimestamp(Literal.create(null, TimestampLTZNanosType(9)), fmt, UTC_OPT), null)
  }

  test("SPARK-57836: GetTimestamp with a nanosecond-precision result type") {
    import org.apache.spark.sql.catalyst.util.TimestampNanosTestUtils._
    val fmt = "yyyy-MM-dd HH:mm:ss.SSSSSSSSS"
    val ldt = timestampNTZ(2020, 1, 1, 13, 24, 35, 123456789)
    def ntz(e: Expression, p: Int, failOnError: Boolean): GetTimestamp =
      GetTimestamp(e, Literal(fmt), TimestampNTZNanosType(p), timeZoneId = PST_OPT,
        failOnError = failOnError)
    def ltz(e: Expression, p: Int, failOnError: Boolean): GetTimestamp =
      GetTimestamp(e, Literal(fmt), TimestampLTZNanosType(p), timeZoneId = PST_OPT,
        failOnError = failOnError)

    Seq(true, false).foreach { failOnError =>
      foreachNanosPrecision { p =>
        val floored = ldt.withNano(nanoOfSecTruncator(p)(ldt.getNano))
        // Digits beyond `p` are floored. NTZ ignores the zone; LTZ parses in it.
        Seq(Literal(fmt), NonFoldableLiteral(fmt)).foreach { f =>
          checkEvaluation(
            ntz(Literal("2020-01-01 13:24:35.123456789"), p, failOnError).copy(right = f),
            localDateTimeToNanosVal(floored))
          checkEvaluation(
            ltz(Literal("2020-01-01 13:24:35.123456789"), p, failOnError).copy(right = f),
            localDateTimeToNanosVal(floored, PST))
        }
        // Fewer fractional digits than `p`, and a pre-epoch value.
        checkEvaluation(
          ntz(Literal("2020-01-01 13:24:35.1"), p, failOnError),
          localDateTimeToNanosVal(timestampNTZ(2020, 1, 1, 13, 24, 35, 100000000)))
        checkEvaluation(
          ntz(Literal("1969-12-31 23:59:59.999999999"), p, failOnError),
          localDateTimeToNanosVal(
            timestampNTZ(1969, 12, 31, 23, 59, 59, nanoOfSecTruncator(p)(999999999))))

        // Only a string is accepted; ParseToTimestamp casts other inputs.
        Seq(
          Literal.create(0, DateType),
          Literal.create(0L, TimestampType),
          Literal.create(0L, TimestampNTZType),
          Literal.create(nanosVal(5L, 999), TimestampLTZNanosType(9))).foreach { e =>
          assert(ntz(e, p, failOnError).checkInputDataTypes().isFailure)
          assert(ltz(e, p, failOnError).checkInputDataTypes().isFailure)
        }

        // NULL input or format.
        checkEvaluation(ntz(Literal.create(null, StringType), p, failOnError), null)
        checkEvaluation(
          ltz(Literal("2020-01-01 13:24:35"), p, failOnError)
            .copy(right = Literal.create(null, StringType)),
          null)

        // Invalid input fails in ANSI mode like the microsecond path, and is NULL otherwise.
        Seq("Unparseable", "2020-01-01 13:24:35.1234567891").foreach { s =>
          Seq(ntz(Literal(s), p, failOnError), ltz(Literal(s), p, failOnError)).foreach { e =>
            if (failOnError) {
              checkExceptionInExpression[SparkDateTimeException](e, "could not be parsed")
            } else {
              checkEvaluation(e, null)
            }
          }
        }
      }
    }

    // The LEGACY parser can't parse nanoseconds: LTZ raises a clean error even when
    // failOnError is false. NTZ always uses the non-legacy parser.
    withSQLConf(SQLConf.LEGACY_TIME_PARSER_POLICY.key -> "LEGACY") {
      Seq(true, false).foreach { failOnError =>
        Seq(Literal(fmt), NonFoldableLiteral(fmt)).foreach { f =>
          checkExceptionInExpression[SparkUnsupportedOperationException](
            ltz(Literal("2020-01-01 13:24:35.123456789"), 9, failOnError).copy(right = f),
            "LEGACY time parser policy")
          checkEvaluation(
            ntz(Literal("2020-01-01 13:24:35.123456789"), 9, failOnError).copy(right = f),
            localDateTimeToNanosVal(ldt))
        }
      }
    }
  }

  test("datediff") {
    checkEvaluation(
      DateDiff(Literal(Date.valueOf("2015-07-24")), Literal(Date.valueOf("2015-07-21"))), 3)
    checkEvaluation(
      DateDiff(Literal(Date.valueOf("2015-07-21")), Literal(Date.valueOf("2015-07-24"))), -3)
    checkEvaluation(DateDiff(Literal.create(null, DateType), Literal(Date.valueOf("2015-07-24"))),
      null)
    checkEvaluation(DateDiff(Literal(Date.valueOf("2015-07-24")), Literal.create(null, DateType)),
      null)
    checkEvaluation(
      DateDiff(Literal.create(null, DateType), Literal.create(null, DateType)),
      null)
    checkConsistencyBetweenInterpretedAndCodegenAllowingException(DateDiff, DateType, DateType)
  }

  test("SPARK-60910: datediff fails on overflow instead of wrapping around") {
    def date(days: Int): Literal = Literal(days, DateType)
    checkEvaluation(DateDiff(date(Int.MaxValue), date(0)), Int.MaxValue)
    checkEvaluation(DateDiff(date(-1), date(Int.MaxValue)), Int.MinValue)
    checkDateTimeOverflow(
      DateDiff(date(Int.MaxValue), date(-1)),
      "subtract DATE '1969-12-31' from DATE '+5881580-07-11'")
    checkDateTimeOverflow(
      DateDiff(date(Int.MinValue), date(Int.MaxValue)),
      "subtract DATE '+5881580-07-11' from DATE '-5877641-06-23'")
  }

  test("SPARK-60910: DATETIME_OVERFLOW formats its dates the same way under every parser policy") {
    // The legacy formatter rebases a date to the Julian calendar, which overflows for the dates
    // within about 44,500 days of the minimum DATE. The dates come from the input row: the legacy
    // formatter would also fail on the `toString` of a DATE literal of them.
    val end = BoundReference(0, DateType, nullable = false)
    val start = BoundReference(1, DateType, nullable = false)
    Seq("legacy", "corrected", "exception").foreach { legacyParserPolicy =>
      withSQLConf(SQLConf.LEGACY_TIME_PARSER_POLICY.key -> legacyParserPolicy) {
        checkDateTimeOverflow(
          DateDiff(end, start),
          InternalRow(Int.MinValue, 1),
          "subtract DATE '1970-01-02' from DATE '-5877641-06-23'")
        checkDateTimeOverflow(
          DateDiff(end, start),
          InternalRow(Int.MaxValue, -1),
          "subtract DATE '1969-12-31' from DATE '+5881580-07-11'")
        checkDateTimeOverflow(
          SubtractDates(end, start, legacyInterval = false),
          InternalRow(Int.MinValue, 0),
          "subtract DATE '1970-01-01' from DATE '-5877641-06-23'")
        checkErrorInExpression[SparkArithmeticException](
          TruncDate(end, Literal("QUARTER")),
          InternalRow(Int.MinValue),
          condition = "DATETIME_OVERFLOW",
          parameters = Map("operation" -> "truncate DATE '-5877641-06-23' to QUARTER"))
      }
    }
  }

  test("to_utc_timestamp") {
    def test(t: String, tz: String, expected: String): Unit = {
      checkEvaluation(
        ToUTCTimestamp(
          Literal.create(if (t != null) Timestamp.valueOf(t) else null, TimestampType),
          Literal.create(tz, StringType)),
        if (expected != null) Timestamp.valueOf(expected) else null)
      checkEvaluation(
        ToUTCTimestamp(
          Literal.create(if (t != null) Timestamp.valueOf(t) else null, TimestampType),
          NonFoldableLiteral.create(tz, StringType)),
        if (expected != null) Timestamp.valueOf(expected) else null)
    }
    test("2015-07-24 00:00:00", LA.getId, "2015-07-24 07:00:00")
    test("2015-01-24 00:00:00", LA.getId, "2015-01-24 08:00:00")
    test(null, "UTC", null)
    test("2015-07-24 00:00:00", null, null)
    test(null, null, null)
  }

  test("to_utc_timestamp - invalid time zone id") {
    Seq("Invalid time zone", "\"quote", "UTC*42").foreach { invalidTz =>
      val msg = intercept[java.time.DateTimeException] {
        GenerateUnsafeProjection.generate(
          ToUTCTimestamp(
            Literal(Timestamp.valueOf("2015-07-24 00:00:00")), Literal(invalidTz)) :: Nil)
      }.getMessage
      assert(msg.contains(invalidTz))
    }
  }

  test("from_utc_timestamp") {
    def test(t: String, tz: String, expected: String): Unit = {
      checkEvaluation(
        FromUTCTimestamp(
          Literal.create(if (t != null) Timestamp.valueOf(t) else null, TimestampType),
          Literal.create(tz, StringType)),
        if (expected != null) Timestamp.valueOf(expected) else null)
      checkEvaluation(
        FromUTCTimestamp(
          Literal.create(if (t != null) Timestamp.valueOf(t) else null, TimestampType),
          NonFoldableLiteral.create(tz, StringType)),
        if (expected != null) Timestamp.valueOf(expected) else null)
    }
    test("2015-07-24 00:00:00", LA.getId, "2015-07-23 17:00:00")
    test("2015-01-24 00:00:00", LA.getId, "2015-01-23 16:00:00")
    test(null, "UTC", null)
    test("2015-07-24 00:00:00", null, null)
    test(null, null, null)
  }

  test("from_utc_timestamp - invalid time zone id") {
    Seq("Invalid time zone", "\"quote", "UTC*42").foreach { invalidTz =>
      val msg = intercept[java.time.DateTimeException] {
        GenerateUnsafeProjection.generate(FromUTCTimestamp(Literal(0), Literal(invalidTz)) :: Nil)
      }.getMessage
      assert(msg.contains(invalidTz))
    }
  }

  test("SPARK-59300: from_utc_timestamp and to_utc_timestamp on nanosecond timestamps") {
    withDefaultTimeZone(UTC) {
      val tz = LA.getId

      // A zone shift moves only the whole-microsecond instant (zone offsets are whole seconds),
      // so the sub-microsecond nanosWithinMicro is carried through unchanged, and the result keeps
      // the source's exact nanosecond type/family (LTZ(p) stays LTZ(p), NTZ(p) stays NTZ(p)).
      def check(
          build: (Expression, Expression) => Expression,
          micros: (Long, String) => Long): Unit = {
        Seq(7, 8, 9).foreach { p =>
          // Positive- and pre-1970 (negative-epoch) instants; the 9-digit fraction is floored to
          // precision p, leaving a non-zero sub-microsecond remainder at every p.
          Seq("2015-07-24T00:00:00.123456789", "1960-01-01T00:00:00.123456789").foreach { dtStr =>
            val srcs = Seq(
              DateTimeUtils.localDateTimeToTimestampNanos(
                LocalDateTime.parse(dtStr), p) -> TimestampNTZNanosType(p),
              DateTimeUtils.instantToTimestampNanos(
                Instant.parse(dtStr + "Z"), p) -> TimestampLTZNanosType(p))
            srcs.foreach { case (src, dt) =>
              // The source must carry a sub-microsecond remainder for the checks below to be
              // meaningful; the result then only shifts epochMicros and keeps that remainder.
              assert(src.nanosWithinMicro != 0)
              val expected =
                TimestampNanosVal.fromParts(micros(src.epochMicros, tz), src.nanosWithinMicro)

              // Foldable tz -> hand-written codegen; non-foldable tz -> defineCodeGen branch.
              checkEvaluation(build(Literal.create(src, dt), Literal(tz)), expected)
              checkEvaluation(
                build(Literal.create(src, dt), NonFoldableLiteral.create(tz, StringType)), expected)

              // Result keeps the exact source nanosecond type/family.
              assert(build(Literal.create(src, dt), Literal(tz)).dataType === dt)

              // NULL timestamp and NULL zone both propagate.
              checkEvaluation(build(Literal.create(null, dt), Literal(tz)), null)
              checkEvaluation(
                build(Literal.create(src, dt), Literal.create(null, StringType)), null)
            }
          }

          // Interpreted-vs-codegen parity over random remainders, through both the foldable-tz
          // (Literal) and non-foldable-tz (NonFoldableLiteral) codegen branches.
          Seq(TimestampNTZNanosType(p), TimestampLTZNanosType(p)).foreach { dt =>
            checkConsistencyBetweenInterpretedAndCodegen(
              (ts: Expression, _: Expression) => build(ts, Literal(tz)), dt, StringType)
            checkConsistencyBetweenInterpretedAndCodegen(
              (ts: Expression, _: Expression) =>
                build(ts, NonFoldableLiteral.create(tz, StringType)), dt, StringType)
          }
        }
      }

      check(FromUTCTimestamp(_, _), DateTimeUtils.fromUTCTime(_, _))
      check(ToUTCTimestamp(_, _), DateTimeUtils.toUTCTime(_, _))
    }
  }

  test("creating values of DateType via make_date") {
    Seq(true, false).foreach({ ansi =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi.toString) {
        checkEvaluation(MakeDate(Literal(2013), Literal(7), Literal(15)), Date.valueOf("2013-7-15"))
        checkEvaluation(MakeDate(Literal.create(null, IntegerType), Literal(7), Literal(15)), null)
        checkEvaluation(MakeDate(Literal(2019), Literal.create(null, IntegerType), Literal(19)),
          null)
        checkEvaluation(MakeDate(Literal(2019), Literal(7), Literal.create(null, IntegerType)),
          null)
      }
    })

    // ansi test
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      checkExceptionInExpression[DateTimeException](MakeDate(Literal(Int.MaxValue), Literal(13),
        Literal(19)), EmptyRow, "Invalid value for Year")
      checkExceptionInExpression[DateTimeException](MakeDate(Literal(2019),
        Literal(13), Literal(19)), EmptyRow, "Invalid value for Month")
      checkExceptionInExpression[DateTimeException](MakeDate(Literal(2019), Literal(7),
        Literal(32)), EmptyRow, "Invalid value for Day")
    }

    // non-ansi test
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
      checkEvaluation(MakeDate(Literal(Int.MaxValue), Literal(13), Literal(19)), null)
      checkEvaluation(MakeDate(Literal(2019), Literal(13), Literal(19)), null)
      checkEvaluation(MakeDate(Literal(2019), Literal(7), Literal(32)), null)
    }
  }

  test("creating values of Timestamp/TimestampNTZ via make_timestamp") {
    Seq(TimestampTypes.TIMESTAMP_NTZ, TimestampTypes.TIMESTAMP_LTZ).foreach { tsType =>
      def expectedAnswer(s: String): Any = tsType match {
        case TimestampTypes.TIMESTAMP_NTZ => LocalDateTime.parse(s.replace(" ", "T"))
        case TimestampTypes.TIMESTAMP_LTZ => Timestamp.valueOf(s)
      }

      withSQLConf(SQLConf.TIMESTAMP_TYPE.key -> tsType.toString) {
        val expected = expectedAnswer("2013-07-15 08:15:23.5")

        Seq(true, false).foreach { ansi =>
          withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi.toString) {
            var makeTimestampExpr = MakeTimestamp(
              Literal(2013), Literal(7), Literal(15), Literal(8), Literal(15),
              Literal(Decimal(BigDecimal(23.5), 16, 6)),
              Some(Literal(ZoneId.systemDefault().getId)))
            checkEvaluation(makeTimestampExpr, expected)
            checkEvaluation(makeTimestampExpr.copy(year = Literal.create(null, IntegerType)), null)
            checkEvaluation(makeTimestampExpr.copy(month = Literal.create(null, IntegerType)), null)
            checkEvaluation(makeTimestampExpr.copy(day = Literal.create(null, IntegerType)), null)
            checkEvaluation(makeTimestampExpr.copy(hour = Literal.create(null, IntegerType)), null)
            checkEvaluation(makeTimestampExpr.copy(min = Literal.create(null, IntegerType)), null)
            checkEvaluation(makeTimestampExpr.copy(sec = Literal.create(null, DecimalType(16, 6))),
              null)
            checkEvaluation(makeTimestampExpr.copy(timezone = None), expected)

            Seq(
              (makeTimestampExpr.copy(year = Literal(Int.MaxValue)), "Invalid value for Year"),
              (makeTimestampExpr.copy(month = Literal(13)), "Invalid value for Month"),
              (makeTimestampExpr.copy(day = Literal(32)), "Invalid value for Day"),
              (makeTimestampExpr.copy(hour = Literal(25)), "Invalid value for Hour"),
              (makeTimestampExpr.copy(min = Literal(65)), "Invalid value for Min"),
              (makeTimestampExpr.copy(sec = Literal(Decimal(
                BigDecimal(70.0), 16, 6))), "Invalid value for Second")
            ).foreach { entry =>
              if (ansi) {
                checkExceptionInExpression[DateTimeException](entry._1, EmptyRow, entry._2)
              } else {
                checkEvaluation(entry._1, null)
              }
            }

            makeTimestampExpr = MakeTimestamp(Literal(2019), Literal(6), Literal(30),
              Literal(23), Literal(59), Literal(Decimal(BigDecimal(60.0), 16, 6)))
            if (ansi) {
              checkExceptionInExpression[DateTimeException](makeTimestampExpr.copy(sec = Literal(
                Decimal(BigDecimal(60.5), 16, 6))), EmptyRow, "Valid range for seconds is [0, 60]")
            } else {
              checkEvaluation(makeTimestampExpr, expectedAnswer("2019-07-01 00:00:00"))
            }

            makeTimestampExpr = MakeTimestamp(Literal(2019), Literal(8), Literal(12), Literal(0),
              Literal(0), Literal(Decimal(BigDecimal(58.000001), 16, 6)))
            checkEvaluation(makeTimestampExpr, expectedAnswer("2019-08-12 00:00:58.000001"))
          }
        }

        // non-ansi test
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
          val makeTimestampExpr = MakeTimestamp(Literal(2019), Literal(6), Literal(30),
            Literal(23), Literal(59), Literal(Decimal(BigDecimal(60.0), 16, 6)))
          checkEvaluation(makeTimestampExpr.copy(sec = Literal(Decimal(BigDecimal(60.5), 16, 6))),
            null)
        }

        Seq(true, false).foreach { ansi =>
          withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi.toString) {
            val makeTimestampExpr = MakeTimestamp(Literal(2019), Literal(8), Literal(12),
              Literal(0), Literal(0), Literal(Decimal(BigDecimal(58.000001), 16, 6)))
            checkEvaluation(makeTimestampExpr, expectedAnswer("2019-08-12 00:00:58.000001"))
          }
        }
      }
    }
  }

  test("SPARK-60743: make_timestamp rejects out-of-range seconds instead of wrapping them") {
    // The seconds input is DecimalType(16, 6), so its unscaled micros can exceed an int.
    // Each value below must fail like 61 seconds does instead of wrapping modulo 2^32. The
    // error shows the seconds given, truncated towards zero, as make_time reports them, or in
    // full for a value between -1 and 0, which the truncation would show as the valid 0.
    def secondOfMinute(shown: String): String =
      s"Invalid value for SecondOfMinute (valid values 0 - 59): $shown"
    val monthOfYear = "Invalid value for MonthOfYear (valid values 1 - 12): 13"
    val outOfRangeSeconds = Seq(
      // (year, month, day, hour, min, sec, the range message of the error)
      // The largest micros that fit an int, and the first that do not.
      (2020, 1, 1, 0, 0, "2147.483647", secondOfMinute("2147")),
      (2020, 1, 1, 0, 0, "2147.483648", secondOfMinute("2147")),
      // 4324967296 - 2^32 = 30000000 micros, which would read as 30 seconds.
      (2020, 1, 1, 0, 0, "4324.967296", secondOfMinute("4324")),
      // 4354967296 - 2^32 = 60000000 micros, which would roll over to the next minute.
      (2019, 6, 30, 23, 59, "4354.967296", secondOfMinute("4354")),
      // 4354967297 - 2^32 = 60000001 micros, which raised INVALID_FRACTION_OF_SECOND.
      (2019, 6, 30, 23, 59, "4354.967297", secondOfMinute("4354")),
      // 3000000000 micros would wrap to a negative int.
      (2020, 1, 1, 0, 0, "3000", secondOfMinute("3000")),
      // A negative value whose micros would wrap to 30 seconds.
      (2020, 1, 1, 0, 0, "-4264.967296", secondOfMinute("-4264")),
      // Values between -1 and 0, shown in full.
      (2020, 1, 1, 0, 0, "-0.5", secondOfMinute("-0.5")),
      (2020, 1, 1, 0, 0, "-0.000001", secondOfMinute("-0.000001")),
      // The largest and the smallest DecimalType(16, 6) values: even their whole seconds do
      // not fit an int.
      (2020, 1, 1, 0, 0, "9999999999.999999", secondOfMinute("9999999999")),
      (2020, 1, 1, 0, 0, "-9999999999.999999", secondOfMinute("-9999999999")),
      // A small out-of-range value, for comparison.
      (2020, 1, 1, 0, 0, "61", secondOfMinute("61")),
      // With an invalid month: a negative value, or one whose whole seconds exceed Int.MaxValue,
      // is reported before the month, as make_time does, and any other out-of-range value after
      // it, a value between 60 and 61 seconds excepted, whose fraction is reported first.
      (2020, 13, 1, 0, 0, "-1", secondOfMinute("-1")),
      (2020, 13, 1, 0, 0, "61", monthOfYear),
      (2020, 13, 1, 0, 0, "2147483647", monthOfYear),
      (2020, 13, 1, 0, 0, "2147483647.5", monthOfYear),
      (2020, 13, 1, 0, 0, "2147483648", secondOfMinute("2147483648")))
    for {
      dataType <- Seq(TimestampType, TimestampNTZType)
      // The seven-argument form, with a time zone, for make_timestamp and make_timestamp_ltz.
      timezone <- if (dataType == TimestampType) Seq(None, Some(Literal("UTC"))) else Seq(None)
      ansi <- Seq(true, false)
      (year, month, day, hour, min, sec, rangeMessage) <- outOfRangeSeconds
    } {
      val expr = MakeTimestamp(Literal(year), Literal(month), Literal(day), Literal(hour),
        Literal(min), Literal(Decimal(BigDecimal(sec), 16, 6)), timezone = timezone,
        timeZoneId = Some("UTC"), failOnError = ansi, dataType = dataType)
      withClue(s"$dataType, timezone = $timezone, ansi = $ansi, sec = $sec: ") {
        if (ansi) {
          checkErrorInExpression[SparkDateTimeException](
            expr,
            condition = "DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION",
            parameters = Map("rangeMessage" -> rangeMessage))
        } else {
          checkEvaluation(expr, null)
        }
      }
    }
  }

  test("ISO 8601 week-numbering year") {
    checkEvaluation(YearOfWeek(MakeDate(Literal(2006), Literal(1), Literal(1))), 2005)
    checkEvaluation(YearOfWeek(MakeDate(Literal(2006), Literal(1), Literal(2))), 2006)
  }

  test("extract the seconds part with fraction from timestamps") {
    outstandingTimezonesIds.foreach { timezone =>
      val timestamp = MakeTimestamp(Literal(2019), Literal(8), Literal(10),
        Literal(0), Literal(0), Literal(Decimal(10.123456, 16, 6)),
        Some(Literal(timezone)), Some(timezone))
      def secFrac(ts: MakeTimestamp): SecondWithFraction = SecondWithFraction(ts, Some(timezone))

      checkEvaluation(secFrac(timestamp), Decimal(10.123456, 16, 6))
      checkEvaluation(
        secFrac(timestamp.copy(sec = Literal(Decimal(59000001, 16, 6)))),
        Decimal(59000001, 16, 6))
      checkEvaluation(
        secFrac(timestamp.copy(sec = Literal(Decimal(1, 16, 6)))),
        Decimal(0.000001, 16, 6))
      checkEvaluation(
        secFrac(timestamp.copy(year = Literal(10))),
        Decimal(10.123456, 16, 6))
    }
  }

  test("SPARK-57340: extract the seconds part with fraction from nanosecond timestamps") {
    import org.apache.spark.sql.catalyst.util.TimestampNanosTestUtils._
    // NTZ extracts the wall-clock fields and is zone-independent: the expression evaluates in
    // UTC regardless of the session time zone.
    val ntzValue = localDateTimeToNanosVal(timestampNTZ(2020, 1, 1, 13, 24, 35, 123456789))
    outstandingTimezonesIds.foreach { timezone =>
      checkEvaluation(
        SecondWithFractionNanos(
          Literal.create(ntzValue, TimestampNTZNanosType(9)), Some(timezone)),
        Decimal(35123456789L, 11, 9))
    }
    // LTZ extracts in the session time zone. The second field (including the nanosecond
    // fraction) is invariant under whole-minute zone offsets, such as Asia/Kolkata (+05:30).
    val ltzValue = instantToNanosVal(Instant.parse("2020-01-01T21:24:35.987654321Z"))
    def ltzExpr(timezone: String): SecondWithFractionNanos =
      SecondWithFractionNanos(Literal.create(ltzValue, TimestampLTZNanosType(9)), Some(timezone))
    checkEvaluation(ltzExpr("America/Los_Angeles"), Decimal(35987654321L, 11, 9))
    checkEvaluation(ltzExpr("Asia/Kolkata"), Decimal(35987654321L, 11, 9))
    // Pre-epoch values exercise the negative-epoch path; the wall-clock fields stay positive.
    val preEpoch = localDateTimeToNanosVal(timestampNTZ(1960, 1, 1, 5, 6, 7, 123456789))
    checkEvaluation(
      SecondWithFractionNanos(Literal.create(preEpoch, TimestampNTZNanosType(9)), Some("UTC")),
      Decimal(7123456789L, 11, 9))
    // NULL input.
    checkEvaluation(
      SecondWithFractionNanos(Literal.create(null, TimestampNTZNanosType(9)), Some("UTC")),
      null)
  }

  test("SPARK-34903: timestamps difference") {
    val end = Instant.parse("2019-10-04T11:04:01.123456Z")
    outstandingTimezonesIds.foreach { tz =>
      def sub(left: Instant, right: Instant): Expression = {
        SubtractTimestamps(
          Literal(left),
          Literal(right),
          legacyInterval = true,
          timeZoneId = Some(tz))
      }
      checkEvaluation(sub(end, end), new CalendarInterval(0, 0, 0))
      checkEvaluation(sub(end, Instant.EPOCH),
        IntervalUtils.stringToInterval(UTF8String.fromString("interval " +
          "436163 hours 4 minutes 1 seconds 123 milliseconds 456 microseconds")))
      checkEvaluation(sub(Instant.EPOCH, end),
        IntervalUtils.stringToInterval(UTF8String.fromString("interval " +
          "-436163 hours -4 minutes -1 seconds -123 milliseconds -456 microseconds")))
      checkEvaluation(
        sub(
          Instant.parse("9999-12-31T23:59:59.999999Z"),
          Instant.parse("0001-01-01T00:00:00Z")),
        IntervalUtils.stringToInterval(UTF8String.fromString("interval " +
          "87649415 hours 59 minutes 59 seconds 999 milliseconds 999 microseconds")))
    }

    outstandingTimezonesIds.foreach { tz =>
      def check(left: Instant, right: Instant): Unit = {
        checkEvaluation(
          SubtractTimestamps(
            Literal(left),
            Literal(right),
            legacyInterval = false,
            timeZoneId = Some(tz)),
          Duration.between(
            right.atZone(getZoneId(tz)).toLocalDateTime,
            left.atZone(getZoneId(tz)).toLocalDateTime))
      }

      check(end, end)
      check(end, Instant.EPOCH)
      check(Instant.EPOCH, end)
      check(Instant.parse("9999-12-31T23:59:59.999999Z"), Instant.parse("0001-01-01T00:00:00Z"))

      val errMsg = intercept[ArithmeticException] {
        checkEvaluation(
          SubtractTimestamps(
            Literal(Instant.MIN),
            Literal(Instant.MAX),
            legacyInterval = false,
            timeZoneId = Some(tz)),
          Duration.ZERO)
      }.getMessage
      assert(errMsg == null || errMsg.contains("overflow"))

      Seq(false, true).foreach { legacy =>
        checkConsistencyBetweenInterpretedAndCodegen(
          (end: Expression, start: Expression) => SubtractTimestamps(end, start, legacy, Some(tz)),
          TimestampType, TimestampType)
      }
    }
  }

  test("SPARK-35916: timestamps without time zone difference") {
    val end = LocalDateTime.parse("2019-10-04T11:04:01.123456")
    val epoch = LocalDateTime.ofEpochSecond(0, 0, java.time.ZoneOffset.UTC)

    outstandingTimezonesIds.foreach { tz =>
      def sub(left: LocalDateTime, right: LocalDateTime): Expression = {
        SubtractTimestamps(
          Literal(left),
          Literal(right),
          legacyInterval = true,
          timeZoneId = Some(tz))
      }
      checkEvaluation(sub(end, end), new CalendarInterval(0, 0, 0))
      checkEvaluation(sub(end, epoch),
        IntervalUtils.stringToInterval(UTF8String.fromString("interval " +
          "436163 hours 4 minutes 1 seconds 123 milliseconds 456 microseconds")))
      checkEvaluation(sub(epoch, end),
        IntervalUtils.stringToInterval(UTF8String.fromString("interval " +
          "-436163 hours -4 minutes -1 seconds -123 milliseconds -456 microseconds")))
      checkEvaluation(
        sub(
          LocalDateTime.parse("9999-12-31T23:59:59.999999"),
          LocalDateTime.parse("0001-01-01T00:00:00")),
        IntervalUtils.stringToInterval(UTF8String.fromString("interval " +
          "87649415 hours 59 minutes 59 seconds 999 milliseconds 999 microseconds")))
    }

    outstandingTimezonesIds.foreach { tz =>
      def check(left: LocalDateTime, right: LocalDateTime): Unit = {
        checkEvaluation(
          SubtractTimestamps(
            Literal(left),
            Literal(right),
            legacyInterval = false,
            timeZoneId = Some(tz)),
          Duration.between(
            right.atZone(getZoneId(tz)).toLocalDateTime,
            left.atZone(getZoneId(tz)).toLocalDateTime))
      }

      check(end, end)
      check(end, epoch)
      check(epoch, end)
      check(LocalDateTime.parse("9999-12-31T23:59:59.999999"),
        LocalDateTime.parse("0001-01-01T00:00:00"))

      val errMsg = intercept[ArithmeticException] {
        checkEvaluation(
          SubtractTimestamps(
            Literal(LocalDateTime.MIN),
            Literal(LocalDateTime.MAX),
            legacyInterval = false,
            timeZoneId = Some(tz)),
          Duration.ZERO)
      }.getMessage
      assert(errMsg == null || errMsg.contains("overflow"))

      Seq(false, true).foreach { legacy =>
        checkConsistencyBetweenInterpretedAndCodegen(
          (end: Expression, start: Expression) => SubtractTimestamps(end, start, legacy, Some(tz)),
          TimestampNTZType, TimestampNTZType)
      }
    }
  }

  test("SPARK-34896: subtract dates") {
    val end = LocalDate.of(2019, 10, 5)
    val epochDate = Literal(LocalDate.ofEpochDay(0))

    withSQLConf(SQLConf.LEGACY_INTERVAL_ENABLED.key -> "true") {
      checkEvaluation(SubtractDates(Literal(end), Literal(end)),
        new CalendarInterval(0, 0, 0))
      checkEvaluation(SubtractDates(Literal(end.plusDays(1)), Literal(end)),
        IntervalUtils.stringToInterval(UTF8String.fromString("interval 1 days")))
      checkEvaluation(SubtractDates(Literal(end.minusDays(1)), Literal(end)),
        IntervalUtils.stringToInterval(UTF8String.fromString("interval -1 days")))
      checkEvaluation(SubtractDates(Literal(end), epochDate),
        IntervalUtils.stringToInterval(UTF8String.fromString("interval 49 years 9 months 4 days")))
      checkEvaluation(SubtractDates(epochDate, Literal(end)),
        IntervalUtils.stringToInterval(
          UTF8String.fromString("interval -49 years -9 months -4 days")))
      checkEvaluation(
        SubtractDates(
          Literal(LocalDate.of(10000, 1, 1)),
          Literal(LocalDate.of(1, 1, 1))),
        IntervalUtils.stringToInterval(UTF8String.fromString("interval 9999 years")))
    }

    withSQLConf(SQLConf.LEGACY_INTERVAL_ENABLED.key -> "false") {
      checkEvaluation(SubtractDates(Literal(end), Literal(end)), Duration.ZERO)
      checkEvaluation(SubtractDates(Literal(end.plusDays(1)), Literal(end)), Duration.ofDays(1))
      checkEvaluation(SubtractDates(Literal(end.minusDays(1)), Literal(end)), Duration.ofDays(-1))
      checkEvaluation(SubtractDates(Literal(end), epochDate), Duration.ofDays(end.toEpochDay))
      checkEvaluation(SubtractDates(epochDate, Literal(end)),
        Duration.ofDays(end.toEpochDay).negated())
      checkEvaluation(
        SubtractDates(
          Literal(LocalDate.of(10000, 1, 1)),
          Literal(LocalDate.of(1, 1, 1))),
        Duration.ofDays(ChronoUnit.DAYS.between( LocalDate.of(1, 1, 1), LocalDate.of(10000, 1, 1))))
      checkExceptionInExpression[ArithmeticException](
        SubtractDates(Literal(LocalDate.MAX), Literal(LocalDate.MIN)),
        "overflow")
    }
    Seq(false, true).foreach { ansiIntervals =>
      checkConsistencyBetweenInterpretedAndCodegen(
        (end: Expression, start: Expression) => SubtractDates(end, start, ansiIntervals),
        DateType, DateType)
    }
  }

  test("SPARK-60910: subtracting dates fails with DATETIME_OVERFLOW on overflow") {
    def date(days: Int): Literal = Literal(days, DateType)
    // The largest number of days that a day-time interval can hold.
    val maxDays = Long.MaxValue / MICROS_PER_DAY
    assert(maxDays == 106751991L)
    checkEvaluation(
      SubtractDates(date(maxDays.toInt), date(0), legacyInterval = false),
      Duration.ofDays(maxDays))
    checkEvaluation(
      SubtractDates(date(0), date(maxDays.toInt), legacyInterval = false),
      Duration.ofDays(-maxDays))
    checkDateTimeOverflow(
      SubtractDates(date(maxDays.toInt + 1), date(0), legacyInterval = false),
      "subtract DATE '1970-01-01' from DATE '+294247-01-11'")
    checkDateTimeOverflow(
      SubtractDates(date(Int.MaxValue), date(-1), legacyInterval = false),
      "subtract DATE '1969-12-31' from DATE '+5881580-07-11'")
  }

  test("to_timestamp_ntz") {
    val specialTs = Seq(
      "0001-01-01T00:00:00", // the fist timestamp of Common Era
      "1582-10-15T23:59:59", // the cutover date from Julian to Gregorian calendar
      "1970-01-01T00:00:00", // the epoch timestamp
      "9999-12-31T23:59:59"  // the last supported timestamp according to SQL standard
    )
    outstandingZoneIds.foreach { zoneId =>
      withDefaultTimeZone(zoneId) {
        specialTs.foreach { s =>
          val input = s.replace("T", " ")
          val expectedTs = LocalDateTime.parse(s)
          checkEvaluation(
            GetTimestamp(Literal(input), Literal("yyyy-MM-dd HH:mm:ss"), TimestampNTZType),
            expectedTs)
          Seq(".123456", ".123456PST", ".123456CST", ".123456UTC").foreach { segment =>
            val input2 = input + segment
            val expectedTs2 = LocalDateTime.parse(s + ".123456")
            checkEvaluation(
              GetTimestamp(Literal(input2), Literal("yyyy-MM-dd HH:mm:ss.SSSSSS[zzz]"),
                TimestampNTZType),
              expectedTs2)
          }
        }
      }
    }

  }

  test("to_timestamp exception mode") {
    withSQLConf(SQLConf.LEGACY_TIME_PARSER_POLICY.key -> "legacy") {
      checkEvaluation(
        GetTimestamp(
          Literal("2020-01-27T20:06:11.847-0800"),
          Literal("yyyy-MM-dd'T'HH:mm:ss.SSSz"), TimestampType),
        1580184371847000L)
    }
    withSQLConf(
      SQLConf.LEGACY_TIME_PARSER_POLICY.key -> "corrected",
      SQLConf.ANSI_ENABLED.key -> "false") {
      checkEvaluation(
        GetTimestamp(
          Literal("2020-01-27T20:06:11.847-0800"),
          Literal("yyyy-MM-dd'T'HH:mm:ss.SSSz"),
          TimestampType), null)
    }
    withSQLConf(SQLConf.LEGACY_TIME_PARSER_POLICY.key -> "exception") {
      checkExceptionInExpression[SparkUpgradeException](
        GetTimestamp(
          Literal("2020-01-27T20:06:11.847-0800"),
          Literal("yyyy-MM-dd'T'HH:mm:ss.SSSz"),
          TimestampType), "Fail to parse")
    }
  }

  test("Consistent error handling for datetime formatting and parsing functions") {

    def checkException[T <: Exception : ClassTag](c: String): Unit = {
      checkExceptionInExpression[T](new ParseToTimestamp(Literal("1"), Literal(c)).replacement, c)
      checkExceptionInExpression[T](new ParseToDate(Literal("1"), Literal(c)).replacement, c)
      checkExceptionInExpression[T](ToUnixTimestamp(Literal("1"), Literal(c)), c)
      checkExceptionInExpression[T](UnixTimestamp(Literal("1"), Literal(c)), c)
      if (!Set("E", "F", "q", "Q").contains(c)) {
        checkExceptionInExpression[T](FromUnixTime(Literal(0L), Literal(c)), c)
      }
    }

    Seq('Y', 'W', 'w', 'E', 'u', 'F').foreach { l =>
      checkException[SparkUpgradeException](l.toString)
    }

    Seq('q', 'Q', 'e', 'c', 'A', 'n', 'N', 'p').foreach { l =>
      checkException[SparkIllegalArgumentException](l.toString)
    }
  }

  test("SPARK-31896: Handle am-pm timestamp parsing when hour is missing") {
    checkEvaluation(
      new ParseToTimestamp(Literal("PM"), Literal("a")).replacement,
      Timestamp.valueOf("1970-01-01 12:00:00.0"))
    checkEvaluation(
      new ParseToTimestamp(Literal("11:11 PM"), Literal("mm:ss a")).replacement,
      Timestamp.valueOf("1970-01-01 12:11:11.0"))
  }

  def testIntegralInput(testFunc: Number => Unit): Unit = {
    def checkResult(input: Long): Unit = {
      if (input.toByte == input) {
        testFunc(input.toByte)
      } else if (input.toShort == input) {
        testFunc(input.toShort)
      } else if (input.toInt == input) {
        testFunc(input.toInt)
      } else {
        testFunc(input)
      }
    }
    checkResult(0)
    checkResult(Byte.MaxValue)
    checkResult(Byte.MinValue)
    checkResult(Short.MaxValue)
    checkResult(Short.MinValue)
    checkResult(Int.MaxValue)
    checkResult(Int.MinValue)
    checkResult(Int.MaxValue.toLong + 100)
    checkResult(Int.MinValue.toLong - 100)
  }

  test("DATE_FROM_UNIX_DATE") {
    def testIntegralFunc(value: Number): Unit = {
      checkEvaluation(
        DateFromUnixDate(Literal(value.intValue())),
        LocalDate.ofEpochDay(value.intValue()))
    }
    // test null input
    checkEvaluation(DateFromUnixDate(Literal(null, IntegerType)), null)
    // test integral input
    testIntegralInput(testIntegralFunc)
  }

  test("UNIX_DATE") {
    def testIntegralFunc(value: Number): Unit = {
      checkEvaluation(
        UnixDate(Literal(LocalDate.ofEpochDay(value.intValue()))),
        value.intValue())
    }
    // test null input
    checkEvaluation(UnixDate(Literal(null, DateType)), null)
    // test various inputs
    testIntegralInput(testIntegralFunc)
  }

  test("UNIX_SECONDS") {
    checkEvaluation(UnixSeconds(Literal(null, TimestampType)), null)
    var timestamp = Literal(new Timestamp(0L))
    checkEvaluation(UnixSeconds(timestamp), 0L)
    timestamp = Literal(new Timestamp(1000L))
    checkEvaluation(UnixSeconds(timestamp), 1L)
    timestamp = Literal(new Timestamp(-1000L))
    checkEvaluation(UnixSeconds(timestamp), -1L)
    // -1ms is considered to be in -1st second, as 0-999ms is in 0th second.
    timestamp = Literal(new Timestamp(-1L))
    checkEvaluation(UnixSeconds(timestamp), -1L)
    timestamp = Literal(new Timestamp(-1000L))
    checkEvaluation(UnixSeconds(timestamp), -1L)
    // Truncates higher levels of precision
    timestamp = Literal(new Timestamp(1999L))
    checkEvaluation(UnixSeconds(timestamp), 1L)
  }

  test("UNIX_MILLIS") {
    checkEvaluation(UnixMillis(Literal(null, TimestampType)), null)
    var timestamp = Literal(new Timestamp(0L))
    checkEvaluation(UnixMillis(timestamp), 0L)
    timestamp = Literal(new Timestamp(1000L))
    checkEvaluation(UnixMillis(timestamp), 1000L)
    timestamp = Literal(new Timestamp(-1000L))
    checkEvaluation(UnixMillis(timestamp), -1000L)
    // Truncates higher levels of precision
    val timestampWithNanos = new Timestamp(1000L)
    timestampWithNanos.setNanos(999999)
    checkEvaluation(UnixMillis(Literal(timestampWithNanos)), 1000L)
  }

  test("UNIX_MICROS") {
    checkEvaluation(UnixMicros(Literal(null, TimestampType)), null)
    var timestamp = Literal(new Timestamp(0L))
    checkEvaluation(UnixMicros(timestamp), 0L)
    timestamp = Literal(new Timestamp(1000L))
    checkEvaluation(UnixMicros(timestamp), 1000000L)
    timestamp = Literal(new Timestamp(-1000L))
    checkEvaluation(UnixMicros(timestamp), -1000000L)
    val timestampWithNanos = new Timestamp(1000L)
    timestampWithNanos.setNanos(1000) // 1 microsecond
    checkEvaluation(UnixMicros(Literal(timestampWithNanos)), 1000001L)
  }

  test("SPARK-57814: unix_seconds / unix_millis / unix_micros over " +
    "NTZ and nanosecond-precision timestamps") {
    import org.apache.spark.sql.catalyst.util.TimestampNanosTestUtils._

    // 2008-12-25 15:30:00.123456789 -> epochMicros 1230219000123456 (+789 ns remainder dropped).
    // unix_* apply no zone shift, so the NTZ wall-clock value and the LTZ instant at the same UTC
    // reading produce identical results.
    val ntz = localDateTimeToNanosVal(timestampNTZ(2008, 12, 25, 15, 30, 0, 123456789))
    val ltz = instantToNanosVal(Instant.parse("2008-12-25T15:30:00.123456789Z"))
    foreachNanosPrecision { p =>
      checkEvaluation(UnixSeconds(Literal.create(ntz, TimestampNTZNanosType(p))), 1230219000L)
      checkEvaluation(UnixSeconds(Literal.create(ltz, TimestampLTZNanosType(p))), 1230219000L)
      checkEvaluation(UnixMillis(Literal.create(ntz, TimestampNTZNanosType(p))), 1230219000123L)
      checkEvaluation(UnixMillis(Literal.create(ltz, TimestampLTZNanosType(p))), 1230219000123L)
      checkEvaluation(UnixMicros(Literal.create(ntz, TimestampNTZNanosType(p))), 1230219000123456L)
      checkEvaluation(UnixMicros(Literal.create(ltz, TimestampLTZNanosType(p))), 1230219000123456L)
    }

    // Micro TIMESTAMP_NTZ is now accepted directly and read as a physical Long with no zone shift.
    // (Before this change it was rejected with DATATYPE_MISMATCH, since TimestampToLongBase uses
    // ExpectsInputTypes and only accepted TIMESTAMP_LTZ.) The direct reads below are zoneless
    // (session-zone-independent); explicitly casting the same NTZ value to TIMESTAMP_LTZ under
    // America/Los_Angeles shifts the wall clock by +8h to a different value. The contrasting pair
    // documents that reading NTZ directly is not the same as an explicit TIMESTAMP_LTZ cast.
    val microNtz =
      Literal.create(LocalDateTime.parse("2008-12-25T15:30:00.123456"), TimestampNTZType)
    checkEvaluation(UnixSeconds(microNtz), 1230219000L)
    checkEvaluation(UnixMicros(microNtz), 1230219000123456L)
    checkEvaluation(UnixSeconds(Cast(microNtz, TimestampType, Some(LA.getId))), 1230247800L)
    checkEvaluation(UnixMicros(Cast(microNtz, TimestampType, Some(LA.getId))), 1230247800123456L)

    // Pre-epoch sub-second value: 1969-12-31 23:59:59.5 has epochMicros -500000; Math.floorDiv
    // floors toward -inf, so unix_seconds -> -1 (matching micro-timestamp behavior), NOT 0.
    val preEpoch = localDateTimeToNanosVal(timestampNTZ(1969, 12, 31, 23, 59, 59, 500000000))
    checkEvaluation(UnixSeconds(Literal.create(preEpoch, TimestampNTZNanosType(9))), -1L)
    checkEvaluation(UnixMillis(Literal.create(preEpoch, TimestampNTZNanosType(9))), -500L)
    checkEvaluation(UnixMicros(Literal.create(preEpoch, TimestampNTZNanosType(9))), -500000L)

    // NULL input over each unit and each nanos family.
    checkEvaluation(UnixSeconds(Literal.create(null, TimestampNTZNanosType(9))), null)
    checkEvaluation(UnixMillis(Literal.create(null, TimestampLTZNanosType(9))), null)
    checkEvaluation(UnixMicros(Literal.create(null, TimestampNTZNanosType(9))), null)
  }

  test("SPARK-57527: unix_nanos over nanosecond-precision timestamps") {
    import org.apache.spark.sql.catalyst.util.TimestampNanosTestUtils._

    def expectedNanos(v: TimestampNanosVal): Decimal = {
      val nanos = BigInt(v.epochMicros) * NANOS_PER_MICROS + v.nanosWithinMicro.toInt
      Decimal(BigDecimal(nanos), 21, 0)
    }

    // 2008-12-25 15:30:00.123456789 -> 1230219000123456789 nanos since the epoch. unix_nanos
    // applies no zone shift, so the NTZ wall-clock value and the LTZ instant at the same UTC
    // reading produce the same result; the declared precision does not re-truncate the value.
    val ntz = localDateTimeToNanosVal(timestampNTZ(2008, 12, 25, 15, 30, 0, 123456789))
    val ltz = instantToNanosVal(Instant.parse("2008-12-25T15:30:00.123456789Z"))
    val post = Decimal(BigDecimal("1230219000123456789"), 21, 0)
    foreachNanosPrecision { p =>
      checkEvaluation(UnixNanos(Literal.create(ntz, TimestampNTZNanosType(p))), post)
      checkEvaluation(UnixNanos(Literal.create(ltz, TimestampLTZNanosType(p))), post)
    }

    // Pre-epoch value exercises the negative-epoch path.
    val preEpoch = localDateTimeToNanosVal(timestampNTZ(1960, 1, 1, 0, 0, 0, 1))
    checkEvaluation(
      UnixNanos(Literal.create(preEpoch, TimestampNTZNanosType(9))), expectedNanos(preEpoch))

    // Far-future value: epochMicros * 1000 overflows a 64-bit BIGINT, so the DECIMAL result must
    // exceed Long.MaxValue and the computation must not be done in long arithmetic.
    val far = localDateTimeToNanosVal(timestampNTZ(9999, 12, 31, 23, 59, 59, 999999999))
    checkEvaluation(UnixNanos(Literal.create(far, TimestampNTZNanosType(9))), expectedNanos(far))
    val farResult =
      UnixNanos(Literal.create(far, TimestampNTZNanosType(9))).eval().asInstanceOf[Decimal]
    assert(farResult.toJavaBigDecimal.compareTo(java.math.BigDecimal.valueOf(Long.MaxValue)) > 0)

    // NULL input.
    checkEvaluation(UnixNanos(Literal.create(null, TimestampNTZNanosType(9))), null)
    checkEvaluation(UnixNanos(Literal.create(null, TimestampLTZNanosType(9))), null)
  }

  test("SPARK-57527: unix_nanos rejects non-nanosecond input types") {
    // unix_nanos accepts only the nanosecond-precision timestamp types; the microsecond
    // TimestampType / TimestampNTZType (and other types) fail analysis with a type mismatch.
    Seq(TimestampType, TimestampNTZType, DateType, LongType).foreach { dt =>
      val mismatch = UnixNanos(Literal.create(null, dt))
        .checkInputDataTypes().asInstanceOf[DataTypeMismatch]
      assert(mismatch.errorSubClass == "UNEXPECTED_INPUT_TYPE")
    }
  }

  test("SPARK-57526: timestamp_nanos builds a TIMESTAMP_LTZ(9) from nanoseconds") {
    import org.apache.spark.sql.catalyst.util.TimestampNanosTestUtils._

    // DECIMAL input is accepted as-is; a wide DECIMAL(38, 0) holds every input below.
    def tsNanos(n: BigInt): NanosToTimestamp =
      NanosToTimestamp(Literal.create(Decimal(BigDecimal(n), 38, 0), DecimalType(38, 0)))

    assert(tsNanos(0).dataType === TimestampLTZNanosType(9))

    // The JIRA example: 1230219000123456789 ns -> 1230219000123456 micros + 789 ns.
    checkEvaluation(tsNanos(BigInt("1230219000123456789")), nanosVal(1230219000123456L, 789))

    // An integral argument is accepted directly (widened to BigInteger), exercising the
    // IntegralType eval/codegen path rather than the DECIMAL one. Cover every integral width
    // (TINYINT/SMALLINT/INT/BIGINT) so the `(long)` codegen cast is checked for each.
    checkEvaluation(NanosToTimestamp(Literal(2.toByte)), nanosVal(0L, 2))
    checkEvaluation(NanosToTimestamp(Literal(1000.toShort)), nanosVal(1L, 0))
    checkEvaluation(NanosToTimestamp(Literal(1000)), nanosVal(1L, 0))
    checkEvaluation(
      NanosToTimestamp(Literal(1230219000123456789L)), nanosVal(1230219000123456L, 789))
    checkEvaluation(NanosToTimestamp(Literal(-1L)), nanosVal(-1L, 999))

    // FLOAT/DOUBLE/STRING are rejected at analysis: a fractional or string nanosecond count is not
    // meaningful, and the implicit DECIMAL coercion would silently overflow for realistic values.
    Seq(Literal(1.0f), Literal(1.0d), Literal("1")).foreach { lit =>
      val mismatch = NanosToTimestamp(lit).checkInputDataTypes().asInstanceOf[DataTypeMismatch]
      assert(mismatch.errorSubClass == "UNEXPECTED_INPUT_TYPE")
    }

    // Pre-epoch / negative inputs use floor semantics, so nanosWithinMicro stays in [0, 999]:
    // -1 ns floors to epochMicros = -1 with a 999 ns remainder.
    checkEvaluation(tsNanos(BigInt(-1)), nanosVal(-1L, 999))
    checkEvaluation(tsNanos(BigInt(-1000)), nanosVal(-1L, 0))
    checkEvaluation(tsNanos(BigInt(-1500)), nanosVal(-2L, 500))

    // NULL input.
    checkEvaluation(
      NanosToTimestamp(Literal.create(null, DecimalType(38, 0))), null)

    // Full [0001, 9999] range: a DECIMAL nanosecond count far beyond a 64-bit BIGINT decodes
    // losslessly back to the original value (proving the function spans the whole calendar range).
    Seq(
      localDateTimeToNanosVal(timestampNTZ(9999, 12, 31, 23, 59, 59, 999999999)),
      localDateTimeToNanosVal(timestampNTZ(1, 1, 1, 0, 0, 0, 1))
    ).foreach { v =>
      val n = BigInt(v.epochMicros) * NANOS_PER_MICROS + v.nanosWithinMicro.toInt
      checkEvaluation(tsNanos(n), v)
      // Round-trips with the inverse unix_nanos for the same full-range values.
      checkEvaluation(UnixNanos(tsNanos(n)), Decimal(BigDecimal(n), 21, 0))
    }

    // Out-of-range input: epochMicros overflows a 64-bit long, surfaced as DATETIME_OVERFLOW.
    checkErrorInExpression[SparkArithmeticException](
      tsNanos(BigInt("10000000000000000000000000")),
      condition = "DATETIME_OVERFLOW",
      parameters = Map("operation" ->
        "create a TIMESTAMP_LTZ(9) from 10000000000000000000000000 nanoseconds since the epoch"))
  }

  test("TIMESTAMP_SECONDS") {
    def testIntegralFunc(value: Number): Unit = {
      checkEvaluation(
        SecondsToTimestamp(Literal(value)),
        Instant.ofEpochSecond(value.longValue()))
    }

    // test null input
    checkEvaluation(
      SecondsToTimestamp(Literal(null, IntegerType)),
      null)

    // test integral input
    testIntegralInput(testIntegralFunc)
    // test overflow
    checkErrorInExpression[SparkArithmeticException](
      SecondsToTimestamp(Literal(Long.MaxValue, LongType)),
      condition = "DATETIME_OVERFLOW",
      parameters = Map("operation" ->
        "create a TIMESTAMP from 9223372036854775807L seconds since the epoch"))

    def testFractionalInput(input: String): Unit = {
      Seq(input.toFloat, input.toDouble, Decimal(input)).foreach { value =>
        checkEvaluation(
          SecondsToTimestamp(Literal(value)),
          (input.toDouble * MICROS_PER_SECOND).toLong)
      }
    }

    testFractionalInput("1.0")
    testFractionalInput("-1.0")
    testFractionalInput("1.234567")
    testFractionalInput("-1.234567")

    // test overflow for decimal input
    checkErrorInExpression[SparkArithmeticException](
      SecondsToTimestamp(Literal(Decimal("9".repeat(38)))),
      condition = "DATETIME_OVERFLOW",
      parameters = Map("operation" -> (
        "create a TIMESTAMP from 99999999999999999999999999999999999999BD " +
          "seconds since the epoch")))
    // test truncation error for decimal input
    checkExceptionInExpression[ArithmeticException](
      SecondsToTimestamp(Literal(Decimal("0.1234567"))), "Rounding necessary"
    )

    // test NaN
    checkEvaluation(
      SecondsToTimestamp(Literal(Double.NaN)),
      null)
    checkEvaluation(
      SecondsToTimestamp(Literal(Float.NaN)),
      null)
    // double input can truncate
    checkEvaluation(
      SecondsToTimestamp(Literal(123.456789123)),
      Instant.ofEpochSecond(123, 456789000))
    checkEvaluation(SecondsToTimestamp(Literal(16777215.0f)), Instant.ofEpochSecond(16777215))
  }

  test("TIMESTAMP_MILLIS") {
    def testIntegralFunc(value: Number): Unit = {
      checkEvaluation(
        MillisToTimestamp(Literal(value)),
        Instant.ofEpochMilli(value.longValue()))
    }

    // test null input
    checkEvaluation(
      MillisToTimestamp(Literal(null, IntegerType)),
      null)

    // test integral input
    testIntegralInput(testIntegralFunc)
    // test overflow
    checkErrorInExpression[SparkArithmeticException](
      MillisToTimestamp(Literal(Long.MaxValue, LongType)),
      condition = "DATETIME_OVERFLOW",
      parameters = Map("operation" ->
        "create a TIMESTAMP from 9223372036854775807L milliseconds since the epoch"))
  }

  test("TIMESTAMP_MICROS") {
    def testIntegralFunc(value: Number): Unit = {
      checkEvaluation(
        MicrosToTimestamp(Literal(value)),
        value.longValue())
    }

    // test null input
    checkEvaluation(
      MicrosToTimestamp(Literal(null, IntegerType)),
      null)

    // test integral input
    testIntegralInput(testIntegralFunc)
    // test max/min input
    testIntegralFunc(Long.MaxValue)
    testIntegralFunc(Long.MinValue)
  }

  test("SPARK-33498: GetTimestamp,UnixTimestamp,ToUnixTimestamp with parseError") {
    Seq(true, false).foreach { ansiEnabled =>
      Seq("LEGACY", "CORRECTED", "EXCEPTION").foreach { policy =>
        withSQLConf(SQLConf.LEGACY_TIME_PARSER_POLICY.key -> policy,
          SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {

          val exprSeq = Seq[Expression](
            GetTimestamp(Literal("2020-01-27T20:06:11.847"), Literal("yyyy-MM-dd HH:mm:ss.SSS"),
              TimestampType),
            GetTimestamp(Literal("Unparseable"), Literal("yyyy-MM-dd HH:mm:ss.SSS"),
              TimestampType),
            UnixTimestamp(Literal("2020-01-27T20:06:11.847"), Literal("yyyy-MM-dd HH:mm:ss.SSS")),
            UnixTimestamp(Literal("Unparseable"), Literal("yyyy-MM-dd HH:mm:ss.SSS")),
            ToUnixTimestamp(Literal("2020-01-27T20:06:11.847"), Literal("yyyy-MM-dd HH:mm:ss.SSS")),
            ToUnixTimestamp(Literal("Unparseable"), Literal("yyyy-MM-dd HH:mm:ss.SSS"))
          )

          if (!ansiEnabled) {
            exprSeq.foreach(checkEvaluation(_, null))
          } else if (policy == "LEGACY") {
            exprSeq.foreach(checkExceptionInExpression[SparkDateTimeException](_, "Unparseable"))
          } else {
            exprSeq.foreach(
              checkExceptionInExpression[SparkDateTimeException](_, "could not be parsed"))
          }

          // LEGACY works, CORRECTED failed, EXCEPTION with SparkUpgradeException
          val exprSeq2 = Seq[(Expression, Long)](
            (GetTimestamp(Literal("2020-01-27T20:06:11.847!!!"),
              Literal("yyyy-MM-dd'T'HH:mm:ss.SSS"), TimestampType), 1580184371847000L),
            (UnixTimestamp(Literal("2020-01-27T20:06:11.847!!!"),
              Literal("yyyy-MM-dd'T'HH:mm:ss.SSS")), 1580184371L),
            (ToUnixTimestamp(Literal("2020-01-27T20:06:11.847!!!"),
              Literal("yyyy-MM-dd'T'HH:mm:ss.SSS")), 1580184371L)
          )

          if (policy == "LEGACY") {
            exprSeq2.foreach(pair => checkEvaluation(pair._1, pair._2))
          } else if (policy == "EXCEPTION") {
            exprSeq2.foreach(pair =>
              checkExceptionInExpression[SparkUpgradeException](
                pair._1,
                  "You may get a different result due to the upgrading to Spark >= 3.0"))
          } else {
            if (ansiEnabled) {
              exprSeq2.foreach(pair =>
                checkExceptionInExpression[SparkDateTimeException](pair._1, "could not be parsed"))
            } else {
              exprSeq2.foreach(pair => checkEvaluation(pair._1, null))
            }
          }
        }
      }
    }
  }

  test("SPARK-34739,SPARK-35889: add a year-month interval to a timestamp") {
    val sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS", Locale.US)
    Seq(TimestampType, TimestampNTZType).foreach { dt =>
      for (zid <- outstandingZoneIds) {
        val timeZoneId = Option(zid.getId)
        sdf.setTimeZone(TimeZone.getTimeZone(zid))

        checkEvaluation(
          TimestampAddYMInterval(
            timestampLiteral("2016-01-29 10:11:12.123", sdf, dt),
            Literal(Period.ofMonths(2)),
            timeZoneId),
          timestampAnswer("2016-03-29 10:11:12.123", sdf, dt))

        checkEvaluation(
          TimestampAddYMInterval(
            Literal.create(null, dt),
            Literal(Period.ofMonths(1)),
            timeZoneId),
          null)
        checkEvaluation(
          TimestampAddYMInterval(
            timestampLiteral("2016-01-29 10:00:00.000", sdf, dt),
            Literal.create(null, YearMonthIntervalType()),
            timeZoneId),
          null)
        checkEvaluation(
          TimestampAddYMInterval(
            Literal.create(null, dt),
            Literal.create(null, YearMonthIntervalType()),
            timeZoneId),
          null)
        yearMonthIntervalTypes.foreach { it =>
          checkConsistencyBetweenInterpretedAndCodegen(
            (ts: Expression, interval: Expression) =>
              TimestampAddYMInterval(ts, interval, timeZoneId), dt, it)
        }
      }
    }
  }

  test("SPARK-34761,SPARK-35889: add a day-time interval to a timestamp") {
    val sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS", Locale.US)
    Seq(TimestampType, TimestampNTZType).foreach { dt =>
      for (zid <- outstandingZoneIds) {
        val timeZoneId = Option(zid.getId)
        sdf.setTimeZone(TimeZone.getTimeZone(zid))
        checkEvaluation(
          TimestampAddInterval(
            timestampLiteral("2021-01-01 00:00:00.123", sdf, dt),
            Literal(Duration.ofDays(10).plusMinutes(10).plusMillis(321)),
            timeZoneId),
          timestampAnswer("2021-01-11 00:10:00.444", sdf, dt))
        checkEvaluation(
          TimestampAddInterval(
            timestampLiteral("2021-01-01 00:10:00.123", sdf, dt),
            Literal(Duration.ofDays(-10).minusMinutes(9).minusMillis(120)),
            timeZoneId),
          timestampAnswer("2020-12-22 00:01:00.003", sdf, dt))

        val e = intercept[Exception] {
          checkEvaluation(
            TimestampAddInterval(
              timestampLiteral("2021-01-01 00:00:00.123", sdf, dt),
              Literal(Duration.of(Long.MaxValue, ChronoUnit.MICROS)),
              timeZoneId),
            null)
        }.getCause
        assert(e.isInstanceOf[ArithmeticException])
        assert(e.getMessage == null || e.getMessage.contains("overflow"))

        checkEvaluation(
          TimestampAddInterval(
            Literal.create(null, dt),
            Literal(Duration.ofDays(1)),
            timeZoneId),
          null)
        checkEvaluation(
          TimestampAddInterval(
            timestampLiteral("2021-01-01 00:00:00.123", sdf, dt),
            Literal.create(null, DayTimeIntervalType()),
            timeZoneId),
          null)
        checkEvaluation(
          TimestampAddInterval(
            Literal.create(null, dt),
            Literal.create(null, DayTimeIntervalType()),
            timeZoneId),
          null)
        dayTimeIntervalTypes.foreach { it =>
          checkConsistencyBetweenInterpretedAndCodegen((ts: Expression, interval: Expression) =>
            TimestampAddInterval(ts, interval, timeZoneId), dt, it)
        }
      }
    }
  }

  test("SPARK-57501: add/subtract ANSI day-time interval on nanos timestamps") {
    val interval = Duration.ofDays(2).plusMinutes(3).plus(456, ChronoUnit.MICROS)
    val minusInterval = Duration.ofDays(-1).minusMinutes(4).minus(321, ChronoUnit.MICROS)

    val ntzType = TimestampNTZNanosType(9)
    val ntzStart = DateTimeUtils.localDateTimeToTimestampNanos(
      LocalDateTime.parse("2020-01-02T03:04:05.123456789"), precision = 9)
    val ntzExpectedAdd = DateTimeUtils.localDateTimeToTimestampNanos(
      LocalDateTime.parse("2020-01-04T03:07:05.123912789"), precision = 9)
    val ntzExpectedSub = DateTimeUtils.localDateTimeToTimestampNanos(
      LocalDateTime.parse("2020-01-01T03:00:05.123135789"), precision = 9)

    checkEvaluation(
      TimestampAddInterval(Literal.create(ntzStart, ntzType), Literal(interval), Some("UTC")),
      ntzExpectedAdd)
    checkEvaluation(
      TimestampAddInterval(
        Literal.create(ntzStart, ntzType),
        UnaryMinus(Literal(interval)),
        Some("UTC")),
      DateTimeUtils.localDateTimeToTimestampNanos(
        LocalDateTime.parse("2019-12-31T03:01:05.123000789"), precision = 9))
    checkEvaluation(
      TimestampAddInterval(Literal.create(ntzStart, ntzType), Literal(minusInterval), Some("UTC")),
      ntzExpectedSub)
    assert(ntzExpectedAdd.nanosWithinMicro == ntzStart.nanosWithinMicro)
    assert(ntzExpectedSub.nanosWithinMicro == ntzStart.nanosWithinMicro)

    val ltzType = TimestampLTZNanosType(9)
    val ltzStart = DateTimeUtils.instantToTimestampNanos(
      Instant.parse("2020-01-02T03:04:05.123456789Z"), precision = 9)
    val ltzExpectedAdd = DateTimeUtils.instantToTimestampNanos(
      Instant.parse("2020-01-04T03:07:05.123912789Z"), precision = 9)
    val ltzExpectedSub = DateTimeUtils.instantToTimestampNanos(
      Instant.parse("2020-01-01T03:00:05.123135789Z"), precision = 9)

    checkEvaluation(
      TimestampAddInterval(Literal.create(ltzStart, ltzType), Literal(interval), Some("UTC")),
      ltzExpectedAdd)
    checkEvaluation(
      TimestampAddInterval(
        Literal.create(ltzStart, ltzType),
        UnaryMinus(Literal(interval)),
        Some("UTC")),
      DateTimeUtils.instantToTimestampNanos(
        Instant.parse("2019-12-31T03:01:05.123000789Z"), precision = 9))
    checkEvaluation(
      TimestampAddInterval(Literal.create(ltzStart, ltzType), Literal(minusInterval), Some("UTC")),
      ltzExpectedSub)
    assert(ltzExpectedAdd.nanosWithinMicro == ltzStart.nanosWithinMicro)
    assert(ltzExpectedSub.nanosWithinMicro == ltzStart.nanosWithinMicro)

    checkConsistencyBetweenInterpretedAndCodegen(
      (ts: Expression, dt: Expression) => TimestampAddInterval(ts, dt, Some("UTC")),
      ntzType, DayTimeIntervalType())
    checkConsistencyBetweenInterpretedAndCodegen(
      (ts: Expression, dt: Expression) => TimestampAddInterval(ts, dt, Some("UTC")),
      ltzType, DayTimeIntervalType())

    val calendarInterval = Literal(new CalendarInterval(1, 2, 3L))
    val ntzCalendar = TimestampAddInterval(
      Literal.create(ntzStart, ntzType), calendarInterval, Some("UTC"))
    val ntzMismatch = ntzCalendar.checkInputDataTypes().asInstanceOf[DataTypeMismatch]
    assert(ntzMismatch.errorSubClass == "UNEXPECTED_INPUT_TYPE")

    val ltzCalendar = TimestampAddInterval(
      Literal.create(ltzStart, ltzType), calendarInterval, Some("UTC"))
    val ltzMismatch = ltzCalendar.checkInputDataTypes().asInstanceOf[DataTypeMismatch]
    assert(ltzMismatch.errorSubClass == "UNEXPECTED_INPUT_TYPE")
  }

  test("SPARK-57825: add/subtract ANSI year-month interval on nanos timestamps") {
    val interval = Period.ofYears(1).plusMonths(2)
    val minusInterval = Period.ofMonths(-1)

    // A year-month shift moves only the month field: the whole fraction (including the
    // sub-microsecond `789`) and the time of day are carried through unchanged.
    val ntzType = TimestampNTZNanosType(9)
    val ntzStart = DateTimeUtils.localDateTimeToTimestampNanos(
      LocalDateTime.parse("2020-01-02T03:04:05.123456789"), precision = 9)
    val ntzExpectedAdd = DateTimeUtils.localDateTimeToTimestampNanos(
      LocalDateTime.parse("2021-03-02T03:04:05.123456789"), precision = 9)
    val ntzExpectedSub = DateTimeUtils.localDateTimeToTimestampNanos(
      LocalDateTime.parse("2019-12-02T03:04:05.123456789"), precision = 9)

    checkEvaluation(
      TimestampAddYMInterval(Literal.create(ntzStart, ntzType), Literal(interval), Some("UTC")),
      ntzExpectedAdd)
    checkEvaluation(
      TimestampAddYMInterval(
        Literal.create(ntzStart, ntzType),
        UnaryMinus(Literal(interval)),
        Some("UTC")),
      DateTimeUtils.localDateTimeToTimestampNanos(
        LocalDateTime.parse("2018-11-02T03:04:05.123456789"), precision = 9))
    checkEvaluation(
      TimestampAddYMInterval(
        Literal.create(ntzStart, ntzType), Literal(minusInterval), Some("UTC")),
      ntzExpectedSub)
    assert(ntzExpectedAdd.nanosWithinMicro == ntzStart.nanosWithinMicro)
    assert(ntzExpectedSub.nanosWithinMicro == ntzStart.nanosWithinMicro)

    val ltzType = TimestampLTZNanosType(9)
    val ltzStart = DateTimeUtils.instantToTimestampNanos(
      Instant.parse("2020-01-02T03:04:05.123456789Z"), precision = 9)
    val ltzExpectedAdd = DateTimeUtils.instantToTimestampNanos(
      Instant.parse("2021-03-02T03:04:05.123456789Z"), precision = 9)
    val ltzExpectedSub = DateTimeUtils.instantToTimestampNanos(
      Instant.parse("2019-12-02T03:04:05.123456789Z"), precision = 9)

    checkEvaluation(
      TimestampAddYMInterval(Literal.create(ltzStart, ltzType), Literal(interval), Some("UTC")),
      ltzExpectedAdd)
    checkEvaluation(
      TimestampAddYMInterval(
        Literal.create(ltzStart, ltzType),
        UnaryMinus(Literal(interval)),
        Some("UTC")),
      DateTimeUtils.instantToTimestampNanos(
        Instant.parse("2018-11-02T03:04:05.123456789Z"), precision = 9))
    checkEvaluation(
      TimestampAddYMInterval(
        Literal.create(ltzStart, ltzType), Literal(minusInterval), Some("UTC")),
      ltzExpectedSub)
    assert(ltzExpectedAdd.nanosWithinMicro == ltzStart.nanosWithinMicro)
    assert(ltzExpectedSub.nanosWithinMicro == ltzStart.nanosWithinMicro)

    yearMonthIntervalTypes.foreach { it =>
      checkConsistencyBetweenInterpretedAndCodegen(
        (ts: Expression, ym: Expression) => TimestampAddYMInterval(ts, ym, Some("UTC")),
        ntzType, it)
      checkConsistencyBetweenInterpretedAndCodegen(
        (ts: Expression, ym: Expression) => TimestampAddYMInterval(ts, ym, Some("UTC")),
        ltzType, it)
    }
  }

  test("SPARK-57838: nanos timestamp arithmetic at the range boundaries") {
    def utc(s: String): TimestampNanosVal =
      DateTimeUtils.localDateTimeToTimestampNanos(LocalDateTime.parse(s), precision = 9)
    val maxCalendar = utc("9999-12-31T23:59:59.999999999")
    val max = nanosVal(Long.MaxValue, 999)
    val min = nanosVal(Long.MinValue, 0)
    val int64Max = DateTimeUtils.epochNanosToTimestampNanos(Long.MaxValue, 9)
    val int64Min = DateTimeUtils.epochNanosToTimestampNanos(Long.MinValue, 9)

    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      Seq(
        TimestampNTZNanosType(9) -> "TIMESTAMP_NTZ",
        TimestampLTZNanosType(9) -> "TIMESTAMP_LTZ").foreach { case (t, typeName) =>
        def lit(v: TimestampNanosVal): Literal = Literal.create(v, t)
        // Crossing 9999-12-31 is not an error, as for the microsecond types.
        checkEvaluation(
          TimestampAddInterval(lit(maxCalendar), Literal(Duration.ofDays(1)), Some("UTC")),
          utc("+10000-01-01T23:59:59.999999999"))
        checkEvaluation(
          TimestampAddYMInterval(lit(maxCalendar), Literal(Period.ofYears(1)), Some("UTC")),
          utc("+10000-12-31T23:59:59.999999999"))
        checkEvaluation(
          TimestampAdd("DAY", Literal(1L), lit(maxCalendar), Some("UTC")),
          utc("+10000-01-01T23:59:59.999999999"))
        // The int64 epoch-nanosecond limits are ordinary values: no wrap-around past them.
        checkEvaluation(
          TimestampAdd("NANOSECOND", Literal(1L), lit(int64Max), Some("UTC")),
          nanosVal(int64Max.epochMicros, int64Max.nanosWithinMicro + 1))
        checkEvaluation(
          TimestampAdd("NANOSECOND", Literal(-1L), lit(int64Min), Some("UTC")),
          nanosVal(int64Min.epochMicros, int64Min.nanosWithinMicro - 1))

        // Past the epoch-microsecond limits, interval arithmetic raises DATETIME_OVERFLOW, with
        // the operands rendered as SQL literals of their own types.
        val maxSql = s"$typeName '+294247-01-10 04:00:54.775807999'"
        checkErrorInExpression[SparkArithmeticException](
          TimestampAddInterval(lit(max), Literal(Duration.ofDays(1)), Some("UTC")),
          condition = "DATETIME_OVERFLOW",
          parameters = Map("operation" -> s"add INTERVAL '1 00:00:00' DAY TO SECOND to $maxSql"))
        checkErrorInExpression[SparkArithmeticException](
          TimestampAddInterval(
            lit(max), Literal(MICROS_PER_HOUR, DayTimeIntervalType(DayTimeIntervalType.HOUR)),
            Some("UTC")),
          condition = "DATETIME_OVERFLOW",
          parameters = Map("operation" -> s"add INTERVAL '01' HOUR to $maxSql"))
        checkErrorInExpression[SparkArithmeticException](
          TimestampAddInterval(lit(min), UnaryMinus(Literal(Duration.ofDays(1))), Some("UTC")),
          condition = "DATETIME_OVERFLOW",
          parameters = Map("operation" -> (s"add INTERVAL '-1 00:00:00' DAY TO SECOND to " +
            s"$typeName '-290308-12-21 19:59:05.224192000'")))
        checkErrorInExpression[SparkArithmeticException](
          TimestampAddYMInterval(
            lit(max), Literal(1, YearMonthIntervalType(YearMonthIntervalType.MONTH)), Some("UTC")),
          condition = "DATETIME_OVERFLOW",
          parameters = Map("operation" -> s"add INTERVAL '1' MONTH to $maxSql"))
      }
    }
  }

  test("SPARK-57838: unix_nanos at the range boundaries") {
    def unixNanos(v: TimestampNanosVal): UnixNanos =
      UnixNanos(Literal.create(v, TimestampNTZNanosType(9)))
    def decimal(n: BigInt): Decimal = Decimal(BigDecimal(n), 21, 0)
    // The int64 epoch-nanosecond limits and the calendar range map to exact values.
    checkEvaluation(
      unixNanos(DateTimeUtils.epochNanosToTimestampNanos(Long.MaxValue, 9)),
      decimal(Long.MaxValue))
    checkEvaluation(
      unixNanos(DateTimeUtils.epochNanosToTimestampNanos(Long.MinValue, 9)),
      decimal(Long.MinValue))
    checkEvaluation(
      unixNanos(DateTimeUtils.localDateTimeToTimestampNanos(
        LocalDateTime.parse("0001-01-01T00:00:00"), precision = 9)),
      decimal(BigInt("-62135596800000000000")))
    // DECIMAL(21, 0) holds +/-(10^21 - 1) nanoseconds (about +/-31,700 years from the epoch);
    // timestamps further out raise NUMERIC_VALUE_OUT_OF_RANGE instead of wrapping.
    val maxDecimalMicros = (BigInt(10).pow(21) - 1) / 1000
    checkEvaluation(
      unixNanos(TimestampNanosVal.fromParts(maxDecimalMicros.toLong, 999.toShort)),
      decimal(BigInt(10).pow(21) - 1))
    checkEvaluation(
      unixNanos(TimestampNanosVal.fromParts(-maxDecimalMicros.toLong - 1, 1.toShort)),
      decimal(-(BigInt(10).pow(21) - 1)))
    Seq(
      TimestampNanosVal.fromParts(maxDecimalMicros.toLong + 1, 0.toShort),
      TimestampNanosVal.fromParts(Long.MaxValue, 999.toShort),
      TimestampNanosVal.fromParts(Long.MinValue, 0.toShort)).foreach { v =>
      checkExceptionInExpression[SparkArithmeticException](
        unixNanos(v), "NUMERIC_VALUE_OUT_OF_RANGE")
    }
  }

  test("SPARK-57832: subtract nanosecond-precision timestamps") {
    // The difference between two nanosecond timestamps is reported on the microsecond grid: only
    // each operand's epochMicros participates, so the sub-microsecond remainder is truncated. The
    // first pair below differs by a whole day plus 0.123456 s at the microsecond level, and the
    // 789/111 sub-microsecond digits drop out entirely. The zero-result case (two values inside the
    // same microsecond) is exercised by the second pair further down.
    val ntzType = TimestampNTZNanosType(9)
    val ntzLeft = DateTimeUtils.localDateTimeToTimestampNanos(
      LocalDateTime.parse("2020-01-02T03:04:05.123456789"), precision = 9)
    val ntzRight = DateTimeUtils.localDateTimeToTimestampNanos(
      LocalDateTime.parse("2020-01-01T03:04:05.000000111"), precision = 9)
    // 1 day + 0.123456 s; the 789/111 sub-microsecond digits drop out.
    checkEvaluation(
      SubtractTimestamps(
        Literal.create(ntzLeft, ntzType),
        Literal.create(ntzRight, ntzType),
        legacyInterval = false,
        timeZoneId = Some("UTC")),
      Duration.ofDays(1).plus(123456, ChronoUnit.MICROS))
    // Two values inside the same microsecond subtract to exactly zero (remainder truncated).
    checkEvaluation(
      SubtractTimestamps(
        Literal.create(ntzLeft, ntzType),
        Literal.create(
          DateTimeUtils.localDateTimeToTimestampNanos(
            LocalDateTime.parse("2020-01-02T03:04:05.123456001"), precision = 9),
          ntzType),
        legacyInterval = false,
        timeZoneId = Some("UTC")),
      Duration.ZERO)
    // Legacy calendar-interval result carries the same microsecond difference.
    checkEvaluation(
      SubtractTimestamps(
        Literal.create(ntzLeft, ntzType),
        Literal.create(ntzRight, ntzType),
        legacyInterval = true,
        timeZoneId = Some("UTC")),
      new CalendarInterval(0, 0, MICROS_PER_DAY + 123456L))

    // LTZ nanos: subtraction reads the local wall clock at the session zone. Evaluated at UTC the
    // instants and their local date-times coincide, so the difference matches the NTZ case above.
    val ltzType = TimestampLTZNanosType(9)
    val ltzLeft = DateTimeUtils.instantToTimestampNanos(
      Instant.parse("2020-01-02T03:04:05.123456789Z"), precision = 9)
    val ltzRight = DateTimeUtils.instantToTimestampNanos(
      Instant.parse("2020-01-01T03:04:05.000000111Z"), precision = 9)
    checkEvaluation(
      SubtractTimestamps(
        Literal.create(ltzLeft, ltzType),
        Literal.create(ltzRight, ltzType),
        legacyInterval = false,
        timeZoneId = Some("UTC")),
      Duration.ofDays(1).plus(123456, ChronoUnit.MICROS))

    // Pre-epoch operand exercises the negative-epoch path; the result stays on the micros grid.
    val ntzPreEpoch = DateTimeUtils.localDateTimeToTimestampNanos(
      LocalDateTime.parse("1960-01-01T00:00:00.000000999"), precision = 9)
    checkEvaluation(
      SubtractTimestamps(
        Literal.create(ntzLeft, ntzType),
        Literal.create(ntzPreEpoch, ntzType),
        legacyInterval = false,
        timeZoneId = Some("UTC")),
      Duration.between(
        LocalDateTime.parse("1960-01-01T00:00:00"),
        LocalDateTime.parse("2020-01-02T03:04:05.123456")))

    // NULL operands propagate.
    checkEvaluation(
      SubtractTimestamps(
        Literal.create(null, ntzType),
        Literal.create(ntzRight, ntzType),
        legacyInterval = false,
        timeZoneId = Some("UTC")),
      null)

    Seq(false, true).foreach { legacy =>
      checkConsistencyBetweenInterpretedAndCodegen(
        (l: Expression, r: Expression) => SubtractTimestamps(l, r, legacy, Some("UTC")),
        ntzType, ntzType)
      checkConsistencyBetweenInterpretedAndCodegen(
        (l: Expression, r: Expression) => SubtractTimestamps(l, r, legacy, Some("UTC")),
        ltzType, ltzType)
    }
  }

  test("SPARK-37552: convert a timestamp_ntz to another time zone") {
    checkEvaluation(
      ConvertTimezone(
        Literal("America/Los_Angeles"),
        Literal("UTC"),
        Literal.create(null, TimestampNTZType)),
      null)
    checkEvaluation(
      ConvertTimezone(
        Literal.create(null, StringType),
        Literal("UTC"),
        Literal.create(0L, TimestampNTZType)),
      null)
    checkEvaluation(
      ConvertTimezone(
        Literal("America/Los_Angeles"),
        Literal.create(null, StringType),
        Literal.create(-1L, TimestampNTZType)),
      null)

    checkEvaluation(
      ConvertTimezone(
        Literal("Europe/Brussels"),
        Literal("Europe/Moscow"),
        Literal(LocalDateTime.of(2022, 3, 27, 3, 0, 0))),
      LocalDateTime.of(2022, 3, 27, 4, 0, 0))

    outstandingTimezonesIds.foreach { sourceTz =>
      outstandingTimezonesIds.foreach { targetTz =>
        checkConsistencyBetweenInterpretedAndCodegen(
          (_: Expression, _: Expression, sourceTs: Expression) =>
            ConvertTimezone(
              Literal(sourceTz),
              Literal(targetTz),
              sourceTs),
          StringType, StringType, TimestampNTZType)
      }
    }
  }

  test("SPARK-57818: convert_timezone over nanosecond-precision timestamps") {
    val ntzType9 = TimestampNTZNanosType(9)

    // The nanosWithinMicro remainder is carried through unchanged by a zone conversion; only the
    // whole-microsecond part shifts with the zone offset.
    val srcNanos = DateTimeUtils.localDateTimeToTimestampNanos(
      LocalDateTime.parse("2022-03-27T03:00:00.123456789"), 9)
    val expectedNanos = DateTimeUtils.localDateTimeToTimestampNanos(
      LocalDateTime.parse("2022-03-27T04:00:00.123456789"), 9)
    assert(srcNanos.nanosWithinMicro == expectedNanos.nanosWithinMicro)
    checkEvaluation(
      ConvertTimezone(
        Literal("Europe/Brussels"),
        Literal("Europe/Moscow"),
        Literal.create(srcNanos, ntzType9)),
      expectedNanos)

    // Pre-epoch values exercise the negative-epoch path. The expected epochMicros is derived from
    // the already-verified micros-only conversion (SPARK-37552 tests that path); this only checks
    // that the nanos wiring delegates to it correctly and carries the remainder through unchanged.
    val preEpochSrc = DateTimeUtils.localDateTimeToTimestampNanos(
      LocalDateTime.parse("1960-01-01T00:00:00.000000001"), 9)
    val preEpochExpectedMicros = DateTimeUtils.convertTimestampNtzToAnotherTz(
      "Europe/Moscow", "Europe/Brussels", preEpochSrc.epochMicros)
    checkEvaluation(
      ConvertTimezone(
        Literal("Europe/Moscow"),
        Literal("Europe/Brussels"),
        Literal.create(preEpochSrc, ntzType9)),
      TimestampNanosVal.fromParts(preEpochExpectedMicros, preEpochSrc.nanosWithinMicro))

    // Precision (7/8/9) is preserved on the result; AnyTimestampNanoType.defaultConcreteType
    // would incorrectly always widen it to 9.
    Seq(7, 8, 9).foreach { precision =>
      val ntzType = TimestampNTZNanosType(precision)
      val src = DateTimeUtils.localDateTimeToTimestampNanos(
        LocalDateTime.parse("2022-03-27T03:00:00.123456789"), precision)
      val convertExpr = ConvertTimezone(
        Literal("Europe/Brussels"), Literal("Europe/Moscow"), Literal.create(src, ntzType))
      assert(convertExpr.dataType === ntzType)
    }

    // LTZ(p) nanos values are rejected: this function is NTZ-only, matching the existing
    // TimestampNTZType-only micro path. Unlike that micro path -- which implicitly casts a
    // plain LTZ TimestampType argument down to TimestampNTZType -- a nanos source must not be
    // silently reinterpreted from LTZ to NTZ, since that would drop the source time zone
    // information without the user asking for it.
    val ltzNanos = DateTimeUtils.instantToTimestampNanos(Instant.parse("2022-03-27T03:00:00Z"), 9)
    val ltzMismatch = ConvertTimezone(
      Literal("Europe/Brussels"), Literal("Europe/Moscow"),
      Literal.create(ltzNanos, TimestampLTZNanosType(9)))
      .checkInputDataTypes().asInstanceOf[DataTypeMismatch]
    assert(ltzMismatch.errorSubClass == "UNEXPECTED_INPUT_TYPE")

    // A wholly invalid source type (not any kind of timestamp) hits the generic type check
    // instead of the explicit LTZ guard above; both paths must report the same requiredType,
    // since neither actually accepts an LTZ(p) source.
    val wrongTypeMismatch = ConvertTimezone(
      Literal("Europe/Brussels"), Literal("Europe/Moscow"), Literal(1))
      .checkInputDataTypes().asInstanceOf[DataTypeMismatch]
    assert(wrongTypeMismatch.errorSubClass == "UNEXPECTED_INPUT_TYPE")
    assert(wrongTypeMismatch.messageParameters("requiredType") ===
      ltzMismatch.messageParameters("requiredType"))

    // NULL handling: a NULL nanosecond timestamp, and NULL zone arguments with a non-NULL
    // nanosecond timestamp.
    checkEvaluation(
      ConvertTimezone(
        Literal("America/Los_Angeles"),
        Literal("UTC"),
        Literal.create(null, ntzType9)),
      null)
    checkEvaluation(
      ConvertTimezone(
        Literal.create(null, StringType),
        Literal("UTC"),
        Literal.create(srcNanos, ntzType9)),
      null)
    checkEvaluation(
      ConvertTimezone(
        Literal("America/Los_Angeles"),
        Literal.create(null, StringType),
        Literal.create(srcNanos, ntzType9)),
      null)

    outstandingTimezonesIds.foreach { sourceTz =>
      outstandingTimezonesIds.foreach { targetTz =>
        checkConsistencyBetweenInterpretedAndCodegen(
          (_: Expression, _: Expression, sourceTs: Expression) =>
            ConvertTimezone(
              Literal(sourceTz),
              Literal(targetTz),
              sourceTs),
          StringType, StringType, ntzType9)
      }
    }
  }

  test("SPARK-38195: add a quantity of interval units to a timestamp") {
    // Check case-insensitivity
    checkEvaluation(
      TimestampAdd("Hour", Literal(1L), Literal(LocalDateTime.of(2022, 2, 15, 12, 57, 0))),
      LocalDateTime.of(2022, 2, 15, 13, 57, 0))
    // Check nulls as input values
    checkEvaluation(
      TimestampAdd(
        "MINUTE",
        Literal.create(null, LongType),
        Literal(LocalDateTime.of(2022, 2, 15, 12, 57, 0))),
      null)
    checkEvaluation(
      TimestampAdd(
        "MINUTE",
        Literal(1L),
        Literal.create(null, TimestampType)),
      null)
    // Check crossing the daylight saving time
    checkEvaluation(
      TimestampAdd(
        "HOUR",
        Literal(6L),
        Literal(Instant.parse("2022-03-12T23:30:00Z")),
        Some("America/Los_Angeles")),
      Instant.parse("2022-03-13T05:30:00Z"))
    // Check the leap year
    checkEvaluation(
      TimestampAdd(
        "DAY",
        Literal(2L),
        Literal(LocalDateTime.of(2020, 2, 28, 10, 11, 12)),
        Some("America/Los_Angeles")),
      LocalDateTime.of(2020, 3, 1, 10, 11, 12))

    Seq(
      "YEAR", "QUARTER", "MONTH",
      "WEEK", "DAY",
      "HOUR", "MINUTE", "SECOND",
      "MILLISECOND", "MICROSECOND"
    ).foreach { unit =>
      outstandingTimezonesIds.foreach { tz =>
        Seq(TimestampNTZType, TimestampType).foreach { tsType =>
          checkConsistencyBetweenInterpretedAndCodegenAllowingException(
            (quantity: Expression, timestamp: Expression) =>
              TimestampAdd(
                unit,
                quantity,
                timestamp,
                Some(tz)),
            LongType, tsType)
        }
      }
    }
  }

  test("SPARK-57833: timestampadd over nanosecond-precision timestamps") {
    val sec = 1000000L // microseconds per second
    def ntz(micros: Long, frac: Int, p: Int = 9): Literal =
      Literal(TimestampNanosVal.fromParts(micros, frac.toShort), TimestampNTZNanosType(p))
    def ltz(micros: Long, frac: Int, p: Int = 9): Literal =
      Literal(TimestampNanosVal.fromParts(micros, frac.toShort), TimestampLTZNanosType(p))
    def tnv(micros: Long, frac: Int): TimestampNanosVal =
      TimestampNanosVal.fromParts(micros, frac.toShort)

    // Units of MICROSECOND or coarser keep the sub-microsecond fraction unchanged and the result
    // stays nanosecond-typed (NTZ and LTZ, precisions 7/8/9).
    checkEvaluation(TimestampAdd("SECOND", Literal(5L), ntz(0, 123)), tnv(5 * sec, 123))
    checkEvaluation(TimestampAdd("MICROSECOND", Literal(2L), ntz(0, 123)), tnv(2, 123))
    checkEvaluation(TimestampAdd("MINUTE", Literal(1L), ntz(3 * sec, 120, 8)), tnv(63 * sec, 120))
    checkEvaluation(TimestampAdd("HOUR", Literal(0L), ntz(sec, 100, 7)), tnv(sec, 100))
    // LTZ (zone-aware) with a whole-second unit: UTC keeps epoch alignment, fraction preserved.
    checkEvaluation(TimestampAdd("SECOND", Literal(1L), ltz(0, 500), Some("UTC")), tnv(sec, 500))

    // NANOSECOND unit: the fraction absorbs the quantity and whole microseconds carry into
    // epochMicros.
    checkEvaluation(TimestampAdd("NANOSECOND", Literal(300L), ntz(0, 123)), tnv(0, 423))
    checkEvaluation(TimestampAdd("NANOSECOND", Literal(900L), ntz(0, 200)), tnv(1, 100))
    checkEvaluation(TimestampAdd("NANOSECOND", Literal(2500L), ntz(0, 100)), tnv(2, 600))
    // A negative quantity floors the carry: 100 - 300 ns = -200 ns => -1 microsecond, fraction 800.
    checkEvaluation(TimestampAdd("NANOSECOND", Literal(-300L), ntz(5, 100)), tnv(4, 800))
    // The unit keyword is case-insensitive.
    checkEvaluation(TimestampAdd("Nanosecond", Literal(1L), ntz(0, 0)), tnv(0, 1))

    // NANOSECOND result is floored to the input's precision, so a quantity finer than the type's
    // step (10^(9-p) ns) never yields an off-grid fraction (which would compare / hash / sort
    // unequal to its displayed, aligned form). p=7 -> 100ns step, p=8 -> 10ns step.
    checkEvaluation(TimestampAdd("NANOSECOND", Literal(150L), ntz(0, 100, 7)), tnv(0, 200))
    checkEvaluation(TimestampAdd("NANOSECOND", Literal(50L), ntz(0, 100, 7)), tnv(0, 100))
    checkEvaluation(TimestampAdd("NANOSECOND", Literal(15L), ntz(0, 100, 8)), tnv(0, 110))
    // Carry into the microsecond then floor the remainder: 100 + 905 = 1005 -> (+1 us, 5ns),
    // floored to the 10ns step -> 0ns.
    checkEvaluation(TimestampAdd("NANOSECOND", Literal(905L), ntz(0, 100, 8)), tnv(1, 0))
    // LTZ at p=7 floors the same way.
    checkEvaluation(
      TimestampAdd("NANOSECOND", Literal(250L), ltz(0, 100, 7), Some("UTC")), tnv(0, 300))
    // A near-Long.MaxValue nanosecond quantity that stays representable is not spuriously rejected:
    // it carries ~9.2e15 microseconds forward from a small epoch. 9223372036854775000 ns =
    // 9223372036854775 us + 0 ns; from epochMicros 0 that lands on that microsecond, fraction 0.
    checkEvaluation(
      TimestampAdd("NANOSECOND", Literal(9223372036854775000L), ntz(0, 0)),
      tnv(9223372036854775L, 0))

    // Null propagation on either operand.
    checkEvaluation(
      TimestampAdd("NANOSECOND", Literal.create(null, LongType), ntz(0, 1)), null)
    checkEvaluation(
      TimestampAdd("SECOND", Literal(1L), Literal.create(null, TimestampNTZNanosType(9))), null)

    // NANOSECOND is meaningful only for a nanosecond-precision timestamp; on a microsecond
    // timestamp nanoseconds are unrepresentable, so it is rejected as an invalid unit.
    checkErrorInExpression[SparkIllegalArgumentException](
      TimestampAdd("NANOSECOND", Literal(1L), Literal(0L, TimestampType)),
      condition = "INVALID_PARAMETER_VALUE.DATETIME_UNIT",
      parameters = Map(
        "functionName" -> "`TIMESTAMPADD`",
        "parameter" -> "`unit`",
        "invalidValue" -> "'NANOSECOND'"))

    // Overflow while carrying nanoseconds into epochMicros surfaces as a datetime overflow.
    val overflow = intercept[SparkArithmeticException] {
      TimestampAdd("NANOSECOND", Literal(1000L), ntz(Long.MaxValue, 999)).eval(null)
    }
    assert(overflow.getCondition == "DATETIME_OVERFLOW")
  }

  test("SPARK-42635: timestampadd near daylight saving transition") {
    // In America/Los_Angeles timezone, timestamp value `skippedTime` is 2011-03-13 03:00:00.
    // The next second of 2011-03-13 01:59:59 jumps to 2011-03-13 03:00:00.
    val skippedTime = 1300010400000000L
    // In America/Los_Angeles timezone, both timestamp range `[repeatedTime - MICROS_PER_HOUR,
    // repeatedTime)` and `[repeatedTime, repeatedTime + MICROS_PER_HOUR)` map to
    // [2011-11-06 01:00:00, 2011-11-06 02:00:00).
    // The next second of 2011-11-06 01:59:59 (pre-transition) jumps back to 2011-11-06 01:00:00.
    val repeatedTime = 1320570000000000L
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> LA.getId) {
      // Adding one day is **not** equivalent to adding <unit>_PER_DAY time units, because not every
      // day has 24 hours: 2011-03-13 has 23 hours, 2011-11-06 has 25 hours.

      // timestampadd(DAY, 1, 2011-03-12 03:00:00) = 2011-03-13 03:00:00
      checkEvaluation(
        TimestampAdd("DAY", Literal(1L),
          Literal(skippedTime - 23 * MICROS_PER_HOUR, TimestampType)),
        skippedTime)
      // timestampadd(HOUR, 24, 2011-03-12 03:00:00) = 2011-03-13 04:00:00
      checkEvaluation(
        TimestampAdd("HOUR", Literal(24L),
          Literal(skippedTime - 23 * MICROS_PER_HOUR, TimestampType)),
        skippedTime + MICROS_PER_HOUR)
      // timestampadd(HOUR, 23, 2011-03-12 03:00:00) = 2011-03-13 03:00:00
      checkEvaluation(
        TimestampAdd("HOUR", Literal(23L),
          Literal(skippedTime - 23 * MICROS_PER_HOUR, TimestampType)),
        skippedTime)
      // timestampadd(SECOND, SECONDS_PER_DAY, 2011-03-12 03:00:00) = 2011-03-13 04:00:00
      checkEvaluation(
        TimestampAdd(
          "SECOND", Literal(SECONDS_PER_DAY),
          Literal(skippedTime - 23 * MICROS_PER_HOUR, TimestampType)),
        skippedTime + MICROS_PER_HOUR)
      // timestampadd(SECOND, SECONDS_PER_DAY, 2011-03-12 03:00:00) = 2011-03-13 03:59:59
      checkEvaluation(
        TimestampAdd(
          "SECOND", Literal(SECONDS_PER_DAY - 1),
          Literal(skippedTime - 23 * MICROS_PER_HOUR, TimestampType)),
        skippedTime + MICROS_PER_HOUR - MICROS_PER_SECOND)

      // timestampadd(DAY, 1, 2011-11-05 02:00:00) = 2011-11-06 02:00:00
      checkEvaluation(
        TimestampAdd("DAY", Literal(1L),
          Literal(repeatedTime - 24 * MICROS_PER_HOUR, TimestampType)),
        repeatedTime + MICROS_PER_HOUR)
      // timestampadd(DAY, 1, 2011-11-05 01:00:00) = 2011-11-06 01:00:00 (pre-transition)
      checkEvaluation(
        TimestampAdd("DAY", Literal(1L),
          Literal(repeatedTime - 25 * MICROS_PER_HOUR, TimestampType)),
        repeatedTime - MICROS_PER_HOUR)
      // timestampadd(DAY, -1, 2011-11-07 01:00:00) = 2011-11-06 01:00:00 (post-transition)
      checkEvaluation(
        TimestampAdd("DAY", Literal(-1L),
          Literal(repeatedTime + 24 * MICROS_PER_HOUR, TimestampType)),
        repeatedTime)
      // timestampadd(MONTH, 1, 2011-10-06 01:00:00) = 2011-11-06 01:00:00 (pre-transition)
      checkEvaluation(
        TimestampAdd(
          "MONTH", Literal(1L),
          Literal(repeatedTime - MICROS_PER_HOUR - 31 * MICROS_PER_DAY, TimestampType)),
        repeatedTime - MICROS_PER_HOUR)
      // timestampadd(MONTH, -1, 2011-12-06 01:00:00) = 2011-11-06 01:00:00 (post-transition)
      checkEvaluation(
        TimestampAdd(
          "MONTH", Literal(-1L),
          Literal(repeatedTime + 30 * MICROS_PER_DAY, TimestampType)),
        repeatedTime)
      // timestampadd(HOUR, 23, 2011-11-05 02:00:00) = 2011-11-06 01:00:00 (pre-transition)
      checkEvaluation(
        TimestampAdd("HOUR", Literal(23L),
          Literal(repeatedTime - 24 * MICROS_PER_HOUR, TimestampType)),
        repeatedTime - MICROS_PER_HOUR)
      // timestampadd(HOUR, 24, 2011-11-05 02:00:00) = 2011-11-06 01:00:00 (post-transition)
      checkEvaluation(
        TimestampAdd("HOUR", Literal(24L),
          Literal(repeatedTime - 24 * MICROS_PER_HOUR, TimestampType)),
        repeatedTime)
    }
  }

  test("SPARK-50669: timestampadd with long types") {
    // A value that is larger than Int.MaxValue.
    val longValue = 10_000_000_000L
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      checkEvaluation(
        TimestampAdd("MICROSECOND", Literal(longValue), Literal(0L, TimestampType)),
        longValue)
      checkEvaluation(
        TimestampAdd("MILLISECOND", Literal(longValue), Literal(0L, TimestampType)),
        longValue * MICROS_PER_MILLIS)
      checkEvaluation(
        TimestampAdd("SECOND", Literal(longValue), Literal(0L, TimestampType)),
        longValue * MICROS_PER_SECOND)
      checkEvaluation(
        TimestampAdd("MINUTE", Literal(longValue), Literal(0L, TimestampType)),
        longValue * MICROS_PER_MINUTE)

      // Add a smaller value so overflow doesn't happen.
      val valueToAdd = 1_000L
      checkEvaluation(
        TimestampAdd("HOUR", Literal(valueToAdd), Literal(0L, TimestampType)),
        valueToAdd * MICROS_PER_HOUR)
      checkEvaluation(
        TimestampAdd("DAY", Literal(valueToAdd), Literal(0L, TimestampType)),
        valueToAdd * MICROS_PER_DAY)
      checkEvaluation(
        TimestampAdd("WEEK", Literal(valueToAdd), Literal(0L, TimestampType)),
        valueToAdd * MICROS_PER_DAY * DAYS_PER_WEEK)

      // Make sure overflow are thrown for larger values.
      val overflowVal = Long.MaxValue
      Seq("MILLISECOND", "SECOND", "MINUTE", "HOUR", "DAY", "WEEK").foreach { interval =>
        checkErrorInExpression[SparkArithmeticException](TimestampAdd(interval,
          Literal(overflowVal),
          Literal(0L, TimestampType)),
          condition = "DATETIME_OVERFLOW",
          parameters = Map("operation" ->
            s"add ${overflowVal}L $interval to TIMESTAMP '1970-01-01 00:00:00'"))
      }
    }
  }

  test("SPARK-42635: timestampadd unit conversion overflow") {
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      checkErrorInExpression[SparkArithmeticException](TimestampAdd("DAY",
        Literal(106751992L),
        Literal(0L, TimestampType)),
        condition = "DATETIME_OVERFLOW",
        parameters = Map("operation" -> "add 106751992L DAY to TIMESTAMP '1970-01-01 00:00:00'"))
      checkErrorInExpression[SparkArithmeticException](TimestampAdd("QUARTER",
        Literal(1431655764L),
        Literal(0L, TimestampType)),
        condition = "DATETIME_OVERFLOW",
        parameters = Map("operation" ->
          "add 1431655764L QUARTER to TIMESTAMP '1970-01-01 00:00:00'"))
    }
  }

  test("SPARK-38284: difference between two timestamps in units") {
    // Check case-insensitivity
    checkEvaluation(
      TimestampDiff(
        "Hour",
        Literal(Instant.parse("2022-02-15T12:57:00Z")),
        Literal(Instant.parse("2022-02-15T13:57:00Z"))),
      1L)
    // Check nulls as input values
    checkEvaluation(
      TimestampDiff(
        "MINUTE",
        Literal.create(null, TimestampType),
        Literal(Instant.parse("2022-02-15T12:57:00Z"))),
      null)
    checkEvaluation(
      TimestampDiff(
        "MINUTE",
        Literal(Instant.parse("2021-02-15T12:57:00Z")),
        Literal.create(null, TimestampType)),
      null)
    // Check crossing the daylight saving time
    checkEvaluation(
      TimestampDiff(
        "HOUR",
        Literal(Instant.parse("2022-03-12T23:30:00Z")),
        Literal(Instant.parse("2022-03-13T05:30:00Z")),
        Some("America/Los_Angeles")),
      6L)
    // Check the leap year
    checkEvaluation(
      TimestampDiff(
        "DAY",
        Literal(Instant.parse("2020-02-28T10:11:12Z")),
        Literal(Instant.parse("2020-03-01T10:21:12Z")),
        Some("America/Los_Angeles")),
      2L)

    Seq(
      "YEAR", "QUARTER", "MONTH",
      "WEEK", "DAY",
      "HOUR", "MINUTE", "SECOND",
      "MILLISECOND", "MICROSECOND"
    ).foreach { unit =>
      outstandingTimezonesIds.foreach { tz =>
        checkConsistencyBetweenInterpretedAndCodegenAllowingException(
          (startTs: Expression, endTs: Expression) =>
            TimestampDiff(
              unit,
              startTs,
              endTs,
              Some(tz)),
          TimestampType, TimestampType)
      }
    }
  }

  /**
   * Helper method to create a DATE literal from a string in date format.
   */
  private def dateLit(date: String): Expression = Literal(LocalDate.parse(date))

  /**
   * Helper method to create a TIME literal from a string in time format.
   */
  private def timeLit(time: String): Expression = Literal(LocalTime.parse(time))

  /**
   * Helper method to get the microseconds from a timestamp represented as a string.
   */
  private def timestampToMicros(timestamp: String, zoneId: ZoneId): Long = {
    localDateTimeToMicros(LocalDateTime.parse(timestamp), zoneId)
  }

  private val sessionZoneId = DateTimeUtils.getZoneId(SQLConf.get.sessionLocalTimeZone)

  test("SPARK-51415: make timestamp from date") {
    // Test with valid date.
    checkEvaluation(
      MakeTimestampFromDateTime(dateLit("2023-10-01")),
      timestampToMicros("2023-10-01T00:00:00", sessionZoneId)
    )

    // Test with null date.
    checkEvaluation(
      MakeTimestampFromDateTime(Literal(null, DateType)),
      null
    )
  }

  test("SPARK-51415: make timestamp from date and time") {
    // Test with valid date and time.
    checkEvaluation(
      MakeTimestampFromDateTime(
        dateLit("2023-10-01"),
        Some(timeLit("12:34:56.123456"))
      ),
      timestampToMicros("2023-10-01T12:34:56.123456", sessionZoneId)
    )

    // Test with null date.
    checkEvaluation(
      MakeTimestampFromDateTime(
        Literal(null, DateType),
        Some(timeLit("12:34:56.123456"))
      ),
      null
    )
    // Test with null time.
    checkEvaluation(
      MakeTimestampFromDateTime(
        dateLit("2023-10-01"),
        Some(Literal(null, TimeType()))
      ),
      null
    )
    // Test with null date and null time.
    checkEvaluation(
      MakeTimestampFromDateTime(
        Literal(null, DateType),
        Some(Literal(null, TimeType())
        )),
      null
    )
  }

  test("SPARK-51415: make timestamp from date, time, and timezone") {
    Seq(
      ("-09:30", MIT),
      ("-08:00", PST),
      ("+00:00", UTC),
      ("+01:00", CET),
      ("+09:00", JST),
      ("UTC", UTC),
      ("America/Los_Angeles", LA)
    ).foreach( { case (tz, zoneId) =>
      // Test with valid date, time, and timezone.
      checkEvaluation(
        MakeTimestampFromDateTime(
          dateLit("2023-10-01"),
          Some(timeLit("12:34:56.123456")),
          Some(Literal(tz))
        ),
        timestampToMicros("2023-10-01T12:34:56.123456", zoneId)
      )
    })

    // Test with null date.
    checkEvaluation(
      MakeTimestampFromDateTime(
        Literal(null, DateType),
        Some(timeLit("12:34:56.123456")),
        Some(Literal("+00:00"))
      ),
      null
    )
    // Test with null time.
    checkEvaluation(
      MakeTimestampFromDateTime(
        dateLit("2023-10-01"),
        Some(Literal(null, TimeType())),
        Some(Literal("+00:00"))
      ),
      null
    )
    // Test with null timezone.
    checkEvaluation(
      MakeTimestampFromDateTime(
        dateLit("2023-10-01"),
        Some(timeLit("12:34:56.123456")),
        Some(Literal(null, StringType))
      ),
      null
    )
    // Test with null date and null time.
    checkEvaluation(
      MakeTimestampFromDateTime(
        Literal(null, DateType),
        Some(Literal(null, TimeType())),
        Some(Literal("+00:00"))
      ),
      null
    )
  }

  test("make timestamp_ntz from date and time") {
    checkEvaluation(MakeTimestampNTZ(dateLit("1970-01-01"), timeLit("00:00:00")), 0L)
    checkEvaluation(MakeTimestampNTZ(dateLit("2025-06-20"), timeLit("15:20:30.123456")),
      timestampToMicros("2025-06-20T15:20:30.123456", UTC))
    checkEvaluation(MakeTimestampNTZ(Literal(null, DateType), timeLit("15:20:30.123456")),
      null)
    checkEvaluation(MakeTimestampNTZ(dateLit("2025-06-20"), Literal(null, TimeType())),
      null)
    checkEvaluation(MakeTimestampNTZ(Literal(null, DateType), Literal(null, TimeType())),
      null)
  }

  test("SPARK-57618: make nanosecond timestamp_ntz from date and time") {
    val date = "2025-06-20"
    val micros = timestampToMicros("2025-06-20T15:20:30.123456", UTC)
    val timeNanos = Literal.create(localTime(15, 20, 30, 123456, 789), TimeType(9))
    // Precision 9 preserves all sub-microsecond digits; lower precisions floor them.
    checkEvaluation(MakeTimestampNTZNanos(dateLit(date), timeNanos, 9),
      TimestampNanosVal.fromParts(micros, 789.toShort))
    checkEvaluation(MakeTimestampNTZNanos(dateLit(date), timeNanos, 8),
      TimestampNanosVal.fromParts(micros, 780.toShort))
    checkEvaluation(MakeTimestampNTZNanos(dateLit(date), timeNanos, 7),
      TimestampNanosVal.fromParts(micros, 700.toShort))
    // Pre-epoch date.
    val preEpochMicros = timestampToMicros("1969-12-31T23:59:59.123456", UTC)
    checkEvaluation(
      MakeTimestampNTZNanos(dateLit("1969-12-31"),
        Literal.create(localTime(23, 59, 59, 123456, 789), TimeType(9)), 9),
      TimestampNanosVal.fromParts(preEpochMicros, 789.toShort))
    // Null inputs propagate to a null result.
    checkEvaluation(MakeTimestampNTZNanos(Literal(null, DateType), timeNanos, 9), null)
    checkEvaluation(MakeTimestampNTZNanos(dateLit(date), Literal(null, TimeType(9)), 9), null)
    // The result type carries the requested nanosecond precision.
    assert(MakeTimestampNTZNanos(dateLit(date), timeNanos, 7).dataType === TimestampNTZNanosType(7))
    // The precision participates in equality and canonicalization: builders that differ only in
    // precision are distinct, so two casts to different TIMESTAMP_NTZ(q) are never conflated.
    assert(MakeTimestampNTZNanos(dateLit(date), timeNanos, 9) !=
      MakeTimestampNTZNanos(dateLit(date), timeNanos, 7))
    assert(MakeTimestampNTZNanos(dateLit(date), timeNanos, 9).canonicalized ==
      MakeTimestampNTZNanos(dateLit(date), timeNanos, 9).canonicalized)
    assert(MakeTimestampNTZNanos(dateLit(date), timeNanos, 9).canonicalized !=
      MakeTimestampNTZNanos(dateLit(date), timeNanos, 7).canonicalized)
  }

  test("SPARK-57660: make timestamp_ltz from date and time") {
    Seq(
      ("2025-06-20", "15:20:30.123456", "America/Los_Angeles", LA),
      ("2025-06-20", "15:20:30.123456", "+01:00", CET)
    ).foreach { case (date, time, tz, zoneId) =>
      // The local date-time is interpreted in the given zone to produce the instant.
      checkEvaluation(
        MakeTimestampLTZ(dateLit(date), timeLit(time), Option(tz)),
        timestampToMicros(s"${date}T${time}", zoneId))
    }
    // Null inputs propagate to a null result.
    checkEvaluation(
      MakeTimestampLTZ(Literal(null, DateType), timeLit("15:20:30"), UTC_OPT), null)
    checkEvaluation(
      MakeTimestampLTZ(dateLit("2025-06-20"), Literal(null, TimeType()), UTC_OPT), null)
    // The result type is the micro TIMESTAMP_LTZ (TimestampType).
    assert(MakeTimestampLTZ(dateLit("2025-06-20"), timeLit("15:20:30"), UTC_OPT).dataType ===
      TimestampType)
  }

  test("SPARK-57660: make nanosecond timestamp_ltz from date and time") {
    val date = "2025-06-20"
    val timeNanos = Literal.create(localTime(15, 20, 30, 123456, 789), TimeType(9))
    Seq("America/Los_Angeles" -> LA, "+01:00" -> CET).foreach { case (tz, zoneId) =>
      val micros = timestampToMicros(s"${date}T15:20:30.123456", zoneId)
      // Precision 9 preserves all sub-microsecond digits; lower precisions floor them.
      checkEvaluation(MakeTimestampLTZNanos(dateLit(date), timeNanos, 9, Option(tz)),
        TimestampNanosVal.fromParts(micros, 789.toShort))
      checkEvaluation(MakeTimestampLTZNanos(dateLit(date), timeNanos, 8, Option(tz)),
        TimestampNanosVal.fromParts(micros, 780.toShort))
      checkEvaluation(MakeTimestampLTZNanos(dateLit(date), timeNanos, 7, Option(tz)),
        TimestampNanosVal.fromParts(micros, 700.toShort))
    }
    // Pre-epoch date.
    val preEpochMicros = timestampToMicros("1969-12-31T23:59:59.123456", UTC)
    checkEvaluation(
      MakeTimestampLTZNanos(dateLit("1969-12-31"),
        Literal.create(localTime(23, 59, 59, 123456, 789), TimeType(9)), 9, UTC_OPT),
      TimestampNanosVal.fromParts(preEpochMicros, 789.toShort))
    // Null inputs propagate to a null result.
    checkEvaluation(MakeTimestampLTZNanos(Literal(null, DateType), timeNanos, 9, UTC_OPT), null)
    checkEvaluation(
      MakeTimestampLTZNanos(dateLit(date), Literal(null, TimeType(9)), 9, UTC_OPT), null)
    // The result type carries the requested nanosecond precision.
    assert(MakeTimestampLTZNanos(dateLit(date), timeNanos, 7, UTC_OPT).dataType ===
      TimestampLTZNanosType(7))
    // The precision participates in equality and canonicalization: builders that differ only in
    // precision are distinct, so two casts to different TIMESTAMP_LTZ(q) are never conflated.
    assert(MakeTimestampLTZNanos(dateLit(date), timeNanos, 9, UTC_OPT) !=
      MakeTimestampLTZNanos(dateLit(date), timeNanos, 7, UTC_OPT))
    assert(MakeTimestampLTZNanos(dateLit(date), timeNanos, 9, UTC_OPT).canonicalized ==
      MakeTimestampLTZNanos(dateLit(date), timeNanos, 9, UTC_OPT).canonicalized)
    assert(MakeTimestampLTZNanos(dateLit(date), timeNanos, 9, UTC_OPT).canonicalized !=
      MakeTimestampLTZNanos(dateLit(date), timeNanos, 7, UTC_OPT).canonicalized)
  }

  test("SPARK-57660: make timestamp_ltz across DST transitions") {
    // This is the zone-conversion branch of the TIME -> TIMESTAMP_LTZ cast (ComputeCurrentTime
    // rewrites the cast into these builders). The Cast itself can't be DST-tested deterministically
    // because it takes the date from CURRENT_DATE, so the gap/overlap behavior is asserted here on
    // the builders with explicit transition dates.
    val tz = "America/Los_Angeles"
    // Spring-forward gap: 2020-03-08 02:30 does not exist in LA; java.time shifts it forward to
    // 03:30 PDT. The builder must resolve to that instant.
    val gapInstant = LocalDateTime.of(2020, 3, 8, 3, 30, 0).atZone(LA).toInstant
    checkEvaluation(
      MakeTimestampLTZ(dateLit("2020-03-08"), timeLit("02:30:00"), Option(tz)),
      DateTimeUtils.instantToMicros(gapInstant))
    // Sub-microsecond digits survive the gap shift.
    val gapNanoInstant = LocalDateTime.of(2020, 3, 8, 3, 30, 0, 789012000).atZone(LA).toInstant
    checkEvaluation(
      MakeTimestampLTZNanos(
        dateLit("2020-03-08"),
        Literal.create(localTime(2, 30, 0, 789012, 345), TimeType(9)), 9, Option(tz)),
      TimestampNanosVal.fromParts(DateTimeUtils.instantToMicros(gapNanoInstant), 345.toShort))
    // Fall-back overlap: 2020-11-01 01:30 occurs twice in LA; java.time picks the earlier offset
    // (PDT, UTC-7). Pin the expected instant to that explicit offset so the assertion does not just
    // mirror the builder's own atZone resolution.
    val overlapInstant =
      LocalDateTime.of(2020, 11, 1, 1, 30, 0).atOffset(java.time.ZoneOffset.ofHours(-7)).toInstant
    checkEvaluation(
      MakeTimestampLTZ(dateLit("2020-11-01"), timeLit("01:30:00"), Option(tz)),
      DateTimeUtils.instantToMicros(overlapInstant))
  }

  test("SPARK-53113: try to make timestamp from date, time, and timezone") {
    Seq(
      ("2023-10-01", "12:34:56.123456", "America/Los_Angeles", LA),
      ("2023-10-01", "12:34:56.123456", "+01:00", CET)
    ).foreach( { case (date, time, tz, zoneId) =>
      // Test with valid date.
      checkEvaluation(
        new TryMakeTimestampFromDateTime(dateLit(date)),
        timestampToMicros(s"${date}T00:00:00", sessionZoneId)
      )
      // Test with valid date and time.
      checkEvaluation(
        new TryMakeTimestampFromDateTime(dateLit(date), timeLit(time)),
        timestampToMicros(s"${date}T${time}", sessionZoneId)
      )
      // Test with valid date, time, and timezone.
      checkEvaluation(
        new TryMakeTimestampFromDateTime(dateLit(date), timeLit(time), Literal(tz)),
        timestampToMicros(s"${date}T${time}", zoneId)
      )
    })

    // Test with null inputs.
    checkEvaluation(
      new TryMakeTimestampFromDateTime(
        Literal(null, DateType),
        Literal(null, TimeType())
      ),
      null
    )
  }

  test("time_bucket: day-time interval") {
    // Pin session zone to UTC so the whole-day TIMESTAMP (LTZ) case is deterministic; the
    // session-zone behavior is exercised by the dedicated test below.
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      val sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS", Locale.US)
      sdf.setTimeZone(TimeZone.getTimeZone(UTC))
      Seq(TimestampType, TimestampNTZType).foreach { dt =>
        // 15-minute bucket with epoch origin
        checkEvaluation(
          TimeBucket(
            Literal(Duration.ofMinutes(15)),
            timestampLiteral("2024-01-01 11:27:00.000", sdf, dt),
            timestampLiteral("1970-01-01 00:00:00.000", sdf, dt)),
          timestampAnswer("2024-01-01 11:15:00.000", sdf, dt))
        // 1-hour bucket with custom origin (:05 alignment)
        checkEvaluation(
          TimeBucket(
            Literal(Duration.ofHours(1)),
            timestampLiteral("2024-01-01 11:27:00.000", sdf, dt),
            timestampLiteral("1970-01-01 00:05:00.000", sdf, dt)),
          timestampAnswer("2024-01-01 11:05:00.000", sdf, dt))
        // Pre-epoch ts
        checkEvaluation(
          TimeBucket(
            Literal(Duration.ofDays(1)),
            timestampLiteral("1969-12-31 23:30:00.000", sdf, dt),
            timestampLiteral("1970-01-01 00:00:00.000", sdf, dt)),
          timestampAnswer("1969-12-31 00:00:00.000", sdf, dt))
        // NULL ts -> NULL
        checkEvaluation(
          TimeBucket(
            Literal(Duration.ofHours(1)),
            Literal.create(null, dt),
            timestampLiteral("1970-01-01 00:00:00.000", sdf, dt)),
          null)
        // NULL bucketSize -> NULL
        checkEvaluation(
          TimeBucket(
            Literal.create(null, DayTimeIntervalType()),
            timestampLiteral("2024-01-01 11:27:00.000", sdf, dt),
            timestampLiteral("1970-01-01 00:00:00.000", sdf, dt)),
          null)
        // NULL origin -> NULL
        checkEvaluation(
          TimeBucket(
            Literal(Duration.ofHours(1)),
            timestampLiteral("2024-01-01 11:27:00.000", sdf, dt),
            Literal.create(null, dt)),
          null)
      }
    }
  }

  test("time_bucket: day-time interval honors session time zone for TIMESTAMP") {
    // For TIMESTAMP (LTZ), the calendar-day component of a day-time bucket aligns to
    // the session time zone. Sub-day remainders are zone-independent.
    val sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS", Locale.US)
    sdf.setTimeZone(TimeZone.getTimeZone("America/Los_Angeles"))
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
      val laOriginMicros = DateTimeUtils.daysToMicros(0, getZoneId("America/Los_Angeles"))
      val laOrigin = Literal(laOriginMicros, TimestampType)

      // Winter ts in LA: 2024-02-15 10:00 PST. Bucket = 2024-02-15 00:00 PST.
      checkEvaluation(
        TimeBucket(
          Literal(Duration.ofDays(1)),
          timestampLiteral("2024-02-15 10:00:00.000", sdf, TimestampType),
          laOrigin),
        timestampAnswer("2024-02-15 00:00:00.000", sdf, TimestampType))

      // Spring-forward day in LA (2024-03-10): the day has only 23 UTC hours but the
      // bucket still covers the local calendar day.
      checkEvaluation(
        TimeBucket(
          Literal(Duration.ofDays(1)),
          timestampLiteral("2024-03-10 12:00:00.000", sdf, TimestampType),
          laOrigin),
        timestampAnswer("2024-03-10 00:00:00.000", sdf, TimestampType))

      // Summer ts in LA: 2024-07-15 10:00 PDT. Bucket = 2024-07-15 00:00 PDT.
      checkEvaluation(
        TimeBucket(
          Literal(Duration.ofDays(1)),
          timestampLiteral("2024-07-15 10:00:00.000", sdf, TimestampType),
          laOrigin),
        timestampAnswer("2024-07-15 00:00:00.000", sdf, TimestampType))

      // Fall-back day in LA (2024-11-03): the day spans 25 UTC hours but the bucket
      // still covers the local calendar day. ts at 18:00 PST buckets to 00:00 PDT.
      checkEvaluation(
        TimeBucket(
          Literal(Duration.ofDays(1)),
          timestampLiteral("2024-11-03 18:00:00.000", sdf, TimestampType),
          laOrigin),
        timestampAnswer("2024-11-03 00:00:00.000", sdf, TimestampType))

      // Compound DT (36h = 1 day + 12h) across spring-forward: exercises the
      // estimate-and-adjust step-forward path. Origin = 2024-03-08 00:00 PST; ts on the
      // 4th bucket boundary lands 1 hour later than a UTC-linear estimate would predict.
      val springOrigin = Literal(
        DateTimeUtils.daysToMicros(
          java.time.LocalDate.of(2024, 3, 8).toEpochDay.toInt, getZoneId("America/Los_Angeles")),
        TimestampType)
      checkEvaluation(
        TimeBucket(
          Literal(Duration.ofHours(36)),
          timestampLiteral("2024-03-12 12:00:00.000", sdf, TimestampType),
          springOrigin),
        timestampAnswer("2024-03-12 12:00:00.000", sdf, TimestampType))

      // Compound DT (36h) across fall-back: exercises step-back. Origin = 2024-11-01
      // 00:00 PDT; ts at 2024-11-05 11:30 PST buckets back to 2024-11-04 00:00 PST
      // (= origin + INTERVAL '72' HOUR; linear estimate would land on 2024-11-05 11:00).
      val fallOrigin = Literal(
        DateTimeUtils.daysToMicros(
          java.time.LocalDate.of(2024, 11, 1).toEpochDay.toInt, getZoneId("America/Los_Angeles")),
        TimestampType)
      checkEvaluation(
        TimeBucket(
          Literal(Duration.ofHours(36)),
          timestampLiteral("2024-11-05 11:30:00.000", sdf, TimestampType),
          fallOrigin),
        timestampAnswer("2024-11-04 00:00:00.000", sdf, TimestampType))
    }
  }

  test("time_bucket: year-month interval") {
    // Pin session zone to UTC; the LTZ session-zone behavior is covered by the test below.
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      val sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS", Locale.US)
      sdf.setTimeZone(TimeZone.getTimeZone(UTC))
      Seq(TimestampType, TimestampNTZType).foreach { dt =>
        // 1-month bucket
        checkEvaluation(
          TimeBucket(
            Literal(Period.ofMonths(1)),
            timestampLiteral("2024-03-15 11:27:00.000", sdf, dt),
            timestampLiteral("1970-01-01 00:00:00.000", sdf, dt)),
          timestampAnswer("2024-03-01 00:00:00.000", sdf, dt))
        // 3-month (quarterly) bucket
        checkEvaluation(
          TimeBucket(
            Literal(Period.ofMonths(3)),
            timestampLiteral("2024-05-15 10:00:00.000", sdf, dt),
            timestampLiteral("1970-01-01 00:00:00.000", sdf, dt)),
          timestampAnswer("2024-04-01 00:00:00.000", sdf, dt))
        // End-of-month capping with step-back: origin on 1970-01-31, 1-month bucket,
        // ts in early March of a leap year -> 2024-02-29.
        checkEvaluation(
          TimeBucket(
            Literal(Period.ofMonths(1)),
            timestampLiteral("2024-03-01 12:00:00.000", sdf, dt),
            timestampLiteral("1970-01-31 00:00:00.000", sdf, dt)),
          timestampAnswer("2024-02-29 00:00:00.000", sdf, dt))
        // NULL bucketSize (YM) -> NULL
        checkEvaluation(
          TimeBucket(
            Literal.create(null, YearMonthIntervalType()),
            timestampLiteral("2024-03-15 11:27:00.000", sdf, dt),
            timestampLiteral("1970-01-01 00:00:00.000", sdf, dt)),
          null)
        // NULL ts (YM) -> NULL
        checkEvaluation(
          TimeBucket(
            Literal(Period.ofMonths(1)),
            Literal.create(null, dt),
            timestampLiteral("1970-01-01 00:00:00.000", sdf, dt)),
          null)
        // NULL origin (YM) -> NULL
        checkEvaluation(
          TimeBucket(
            Literal(Period.ofMonths(1)),
            timestampLiteral("2024-03-15 11:27:00.000", sdf, dt),
            Literal.create(null, dt)),
          null)
      }
    }
  }

  test("time_bucket: year-month interval honors session time zone for TIMESTAMP") {
    val sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS", Locale.US)
    sdf.setTimeZone(TimeZone.getTimeZone("America/Los_Angeles"))
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
      val laOriginMicros = DateTimeUtils.daysToMicros(0, getZoneId("America/Los_Angeles"))
      val laOrigin = Literal(laOriginMicros, TimestampType)

      // Winter ts in LA: 2024-02-15 10:00 PST. Bucket = 2024-02-01 00:00 PST.
      checkEvaluation(
        TimeBucket(
          Literal(Period.ofMonths(1)),
          timestampLiteral("2024-02-15 10:00:00.000", sdf, TimestampType),
          laOrigin),
        timestampAnswer("2024-02-01 00:00:00.000", sdf, TimestampType))

      // Summer ts in LA: 2024-07-15 10:00 PDT. Bucket = 2024-07-01 00:00 PDT.
      checkEvaluation(
        TimeBucket(
          Literal(Period.ofMonths(1)),
          timestampLiteral("2024-07-15 10:00:00.000", sdf, TimestampType),
          laOrigin),
        timestampAnswer("2024-07-01 00:00:00.000", sdf, TimestampType))
    }
  }

  test("time_bucket: nanosecond-precision day-time interval") {
    import org.apache.spark.sql.catalyst.util.TimestampNanosTestUtils._
    withSQLConf(
      SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC",
      SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      foreachNanosPrecision { p =>
        Seq(TimestampLTZNanosType(p), TimestampNTZNanosType(p)).foreach { dt =>
          val bucketSize = Literal(Duration.ofSeconds(1))

          // Normal case: ts strictly inside a bucket, unrelated to any sub-micro boundary.
          // origin = (0us, 500ns); ts = (3_500_000us, 999ns) -> bucket = (3_000_000us, 500ns).
          checkEvaluation(
            TimeBucket(
              bucketSize,
              Literal.create(nanosVal(3500000L, 999), dt),
              Literal.create(nanosVal(0L, 500), dt)),
            nanosVal(3000000L, 500))

          // Boundary case, ts's sub-micro remainder < origin's: ts's true instant falls just
          // short of the nominal grid point at the same microsecond, so it belongs to the
          // previous bucket. origin = (0us, 500ns); ts = (3_000_000us, 200ns) ->
          // bucket = (2_000_000us, 500ns), not (3_000_000us, 500ns).
          checkEvaluation(
            TimeBucket(
              bucketSize,
              Literal.create(nanosVal(3000000L, 200), dt),
              Literal.create(nanosVal(0L, 500), dt)),
            nanosVal(2000000L, 500))

          // Boundary case, ts's sub-micro remainder >= origin's: ts's true instant is at or
          // after the nominal grid point, so it starts a new bucket there.
          // origin = (0us, 500ns); ts = (3_000_000us, 700ns) -> bucket = (3_000_000us, 500ns).
          checkEvaluation(
            TimeBucket(
              bucketSize,
              Literal.create(nanosVal(3000000L, 700), dt),
              Literal.create(nanosVal(0L, 500), dt)),
            nanosVal(3000000L, 500))

          // Multi-day bucket (calendar-aware path) with sub-micro origin remainder preserved.
          checkEvaluation(
            TimeBucket(
              Literal(Duration.ofDays(1)),
              Literal.create(nanosVal(DateTimeUtils.daysToMicros(3, UTC) + 500000L, 999), dt),
              Literal.create(nanosVal(500, 250), dt)),
            nanosVal(DateTimeUtils.daysToMicros(3, UTC) + 500, 250))

          // NULL ts -> NULL
          checkEvaluation(
            TimeBucket(
              bucketSize,
              Literal.create(null, dt),
              Literal.create(nanosVal(0L, 0), dt)),
            null)

          // NULL origin -> NULL
          checkEvaluation(
            TimeBucket(
              bucketSize,
              Literal.create(nanosVal(0L, 0), dt),
              Literal.create(null, dt)),
            null)
        }
      }
    }
  }

  test("time_bucket: nanosecond-precision year-month interval") {
    import org.apache.spark.sql.catalyst.util.TimestampNanosTestUtils._
    withSQLConf(
      SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC",
      SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      foreachNanosPrecision { p =>
        Seq(TimestampLTZNanosType(p), TimestampNTZNanosType(p)).foreach { dt =>
          val origin = localDateTimeToNanosVal(timestampNTZ(1970, 1, 1))
          val originWithRem = nanosVal(origin.epochMicros, 500)

          // 1-month bucket, ts well inside the bucket.
          val ts = localDateTimeToNanosVal(timestampNTZ(2024, 3, 15, 11, 27, 0))
          checkEvaluation(
            TimeBucket(
              Literal(Period.ofMonths(1)),
              Literal.create(nanosVal(ts.epochMicros, 999), dt),
              Literal.create(originWithRem, dt)),
            nanosVal(localDateTimeToNanosVal(timestampNTZ(2024, 3, 1)).epochMicros, 500))

          // Boundary case: ts lands exactly on the microsecond of a monthly grid point but
          // with a smaller sub-micro remainder, so it belongs to the previous bucket.
          val boundaryMicros = localDateTimeToNanosVal(timestampNTZ(2024, 3, 1)).epochMicros
          checkEvaluation(
            TimeBucket(
              Literal(Period.ofMonths(1)),
              Literal.create(nanosVal(boundaryMicros, 100), dt),
              Literal.create(originWithRem, dt)),
            nanosVal(localDateTimeToNanosVal(timestampNTZ(2024, 2, 1)).epochMicros, 500))
        }
      }
    }
  }

  test("time_bucket: nanosecond-precision honors session time zone for TIMESTAMP_LTZ") {
    import org.apache.spark.sql.catalyst.util.TimestampNanosTestUtils._
    val laZone = getZoneId("America/Los_Angeles")
    withSQLConf(
      SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles",
      SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      foreachNanosPrecision { p =>
        val dt = TimestampLTZNanosType(p)

        // origin = 1970-01-01 00:00:00 LA, with a 500ns sub-micro remainder. The bucket start
        // lands on a different microsecond than ts in every case below, so the result always
        // carries origin's remainder (500ns).
        val originMicros = instantToNanosVal(timestampLTZ(1970, 1, 1, zoneId = laZone)).epochMicros
        val origin = Literal.create(nanosVal(originMicros, 500), dt)

        // Year-month bucket, summer (PDT): 2024-07-15 10:00 LA -> 2024-07-01 00:00 LA.
        val summerTs = instantToNanosVal(timestampLTZ(2024, 7, 15, 10, zoneId = laZone))
        val summerBucket = instantToNanosVal(timestampLTZ(2024, 7, 1, zoneId = laZone))
        checkEvaluation(
          TimeBucket(
            Literal(Period.ofMonths(1)),
            Literal.create(nanosVal(summerTs.epochMicros, 999), dt),
            origin),
          nanosVal(summerBucket.epochMicros, 500))

        // Year-month bucket, winter (PST): 2024-02-15 10:00 LA -> 2024-02-01 00:00 LA. The
        // UTC offset differs from the summer case, so the session zone must be honored.
        val winterTs = instantToNanosVal(timestampLTZ(2024, 2, 15, 10, zoneId = laZone))
        val winterBucket = instantToNanosVal(timestampLTZ(2024, 2, 1, zoneId = laZone))
        checkEvaluation(
          TimeBucket(
            Literal(Period.ofMonths(1)),
            Literal.create(nanosVal(winterTs.epochMicros, 999), dt),
            origin),
          nanosVal(winterBucket.epochMicros, 500))

        // Day-time 1-day bucket aligns to the LA calendar day, not the UTC day: the instant
        // 2024-07-15 05:00 LA (2024-07-15 12:00 UTC) buckets to 2024-07-15 00:00 LA.
        val dayTs = instantToNanosVal(timestampLTZ(2024, 7, 15, 5, zoneId = laZone))
        val dayBucket = instantToNanosVal(timestampLTZ(2024, 7, 15, 0, zoneId = laZone))
        checkEvaluation(
          TimeBucket(
            Literal(Duration.ofDays(1)),
            Literal.create(nanosVal(dayTs.epochMicros, 999), dt),
            origin),
          nanosVal(dayBucket.epochMicros, 500))
      }
    }
  }

  test("time_bucket: checkInputDataTypes with nanosecond timestamps") {
    val ntzTsLit = Literal.create(TimestampNanosVal.ZERO, TimestampNTZNanosType(9))
    val ltzTsLit = Literal.create(TimestampNanosVal.ZERO, TimestampLTZNanosType(9))
    val hour = Literal(Duration.ofHours(1))

    // ts/origin type mismatch: TIMESTAMP_NTZ(p) ts vs TIMESTAMP_LTZ(p) origin
    val expr1 = TimeBucket(hour, ntzTsLit, ltzTsLit)
    val r1 = expr1.checkInputDataTypes().asInstanceOf[DataTypeMismatch]
    assert(r1.errorSubClass == "UNEXPECTED_INPUT_TYPE")

    // ts/origin type mismatch: TIMESTAMP_NTZ(p) ts vs TIMESTAMP_NTZ origin (micro)
    val micronOrigin = Literal(LocalDateTime.of(1970, 1, 1, 0, 0, 0))
    val expr2 = TimeBucket(hour, ntzTsLit, micronOrigin)
    val r2 = expr2.checkInputDataTypes().asInstanceOf[DataTypeMismatch]
    assert(r2.errorSubClass == "UNEXPECTED_INPUT_TYPE")

    // Matching nano types succeed
    val expr3 = TimeBucket(hour, ntzTsLit, ntzTsLit)
    assert(expr3.checkInputDataTypes().isSuccess)
  }

  test("time_bucket: ExpressionBuilder with nanosecond timestamps") {
    withSQLConf(
      SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC",
      SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      val hour = Literal(Duration.ofHours(1))
      val tsNtzNanos =
        Literal.create(TimestampNanosVal.fromParts(123L, 456), TimestampNTZNanosType(9))
      val tsLtzNanos =
        Literal.create(TimestampNanosVal.fromParts(123L, 456), TimestampLTZNanosType(9))

      // 2-arg with TIMESTAMP_NTZ(p) ts: default origin is epoch, same type, remainder 0.
      val builtNtz = TimeBucketExpressionBuilder.build("time_bucket", Seq(hour, tsNtzNanos))
        .asInstanceOf[TimeBucket]
      assert(builtNtz.originTs == Literal(TimestampNanosVal.ZERO, TimestampNTZNanosType(9)))

      // 2-arg with TIMESTAMP_LTZ(p) ts: default origin is local-midnight epoch instant.
      val builtLtz = TimeBucketExpressionBuilder.build("time_bucket", Seq(hour, tsLtzNanos))
        .asInstanceOf[TimeBucket]
      assert(builtLtz.originTs == Literal(
        TimestampNanosVal.fromParts(DateTimeUtils.daysToMicros(0, UTC), 0.toShort),
        TimestampLTZNanosType(9)))

      // NULL ts + TIMESTAMP_NTZ(p) origin: ts retyped to match origin's nano type.
      val builtRetyped = TimeBucketExpressionBuilder.build(
        "time_bucket", Seq(hour, Literal(null, NullType), tsNtzNanos))
        .asInstanceOf[TimeBucket]
      assert(builtRetyped.ts.dataType == TimestampNTZNanosType(9))
    }
  }

  test("time_bucket: ExpressionBuilder") {
    // Pin session zone to UTC so the LTZ default origin resolves to 0L. The non-UTC case
    // is covered by the dedicated test below.
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      val sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS", Locale.US)
      sdf.setTimeZone(TimeZone.getTimeZone(UTC))
      val hour = Literal(Duration.ofHours(1))
      val ts = timestampLiteral("2024-01-01 11:27:00.000", sdf, TimestampType)
      val tsNtz = timestampLiteral("2024-01-01 11:27:00.000", sdf, TimestampNTZType)
      val ntzOrigin = timestampLiteral("1970-01-01 00:00:00.000", sdf, TimestampNTZType)

      // 2-arg: default origin is epoch with ts's type (TIMESTAMP)
      val built1 = TimeBucketExpressionBuilder.build("time_bucket", Seq(hour, ts))
        .asInstanceOf[TimeBucket]
      assert(built1.originTs == Literal(0L, TimestampType))

      // 2-arg with TIMESTAMP_NTZ ts: default origin is epoch with TIMESTAMP_NTZ
      val built2 = TimeBucketExpressionBuilder.build("time_bucket", Seq(hour, tsNtz))
        .asInstanceOf[TimeBucket]
      assert(built2.originTs == Literal(0L, TimestampNTZType))

      // NULL ts + TIMESTAMP_NTZ origin: ts retyped to TIMESTAMP_NTZ to match origin
      val built3 = TimeBucketExpressionBuilder.build(
        "time_bucket", Seq(hour, Literal(null, NullType), ntzOrigin))
        .asInstanceOf[TimeBucket]
      assert(built3.ts.dataType == TimestampNTZType)

      // NULL origin + TIMESTAMP_NTZ ts: origin retyped to TIMESTAMP_NTZ to match ts
      val built4 = TimeBucketExpressionBuilder.build(
        "time_bucket", Seq(hour, tsNtz, Literal(null, NullType)))
        .asInstanceOf[TimeBucket]
      assert(built4.originTs.dataType == TimestampNTZType)

      // Bare NULL as bucketSize: retyped to DayTimeIntervalType
      val built5 = TimeBucketExpressionBuilder.build(
        "time_bucket", Seq(Literal(null, NullType), ts))
        .asInstanceOf[TimeBucket]
      assert(built5.bucketSize.dataType == DayTimeIntervalType())

      // Wrong arg count
      intercept[AnalysisException] {
        TimeBucketExpressionBuilder.build("time_bucket", Seq(hour))
      }
      intercept[AnalysisException] {
        TimeBucketExpressionBuilder.build("time_bucket", Seq(hour, ts, ts, ts))
      }
    }
  }

  test("time_bucket: ExpressionBuilder in non-UTC session") {
    // In a non-UTC session, the 2-arg form's default origin shifts to the UTC instant of
    // local 1970-01-01 00:00 so monthly/yearly buckets land at local calendar boundaries.
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
      val sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS", Locale.US)
      sdf.setTimeZone(TimeZone.getTimeZone("America/Los_Angeles"))
      val ts = timestampLiteral("2024-07-15 10:00:00.000", sdf, TimestampType)
      val tsNtz = timestampLiteral("2024-07-15 10:00:00.000", sdf, TimestampNTZType)
      val month = Literal(Period.ofMonths(1))

      // LTZ: default origin is local 1970-01-01 00:00 PST (= 28800000000L UTC micros).
      val builtLtz = TimeBucketExpressionBuilder.build("time_bucket", Seq(month, ts))
        .asInstanceOf[TimeBucket]
      val expectedOriginMicros =
        DateTimeUtils.daysToMicros(0, getZoneId("America/Los_Angeles"))
      assert(builtLtz.originTs == Literal(expectedOriginMicros, TimestampType))

      // NTZ: default origin still 0L wall-clock (session zone irrelevant).
      val builtNtz = TimeBucketExpressionBuilder.build("time_bucket", Seq(month, tsNtz))
        .asInstanceOf[TimeBucket]
      assert(builtNtz.originTs == Literal(0L, TimestampNTZType))
    }
  }

  test("time_bucket: checkInputDataTypes") {
    val sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS", Locale.US)
    sdf.setTimeZone(TimeZone.getTimeZone(UTC))
    val tsLit = timestampLiteral("2024-01-01 00:00:00.000", sdf, TimestampType)
    val originLit = tsLit
    val hour = Literal(Duration.ofHours(1))

    // Non-foldable bucketSize
    val nonFoldableBucket = AttributeReference("bs", DayTimeIntervalType())()
    val expr1 = TimeBucket(nonFoldableBucket, tsLit, originLit)
    val r1 = expr1.checkInputDataTypes().asInstanceOf[DataTypeMismatch]
    assert(r1.errorSubClass == "NON_FOLDABLE_INPUT")
    assert(r1.messageParameters("inputName") == "`bucketSize`")

    // Non-foldable origin
    val nonFoldableOrigin = AttributeReference("o", TimestampType)()
    val expr2 = TimeBucket(hour, tsLit, nonFoldableOrigin)
    val r2 = expr2.checkInputDataTypes().asInstanceOf[DataTypeMismatch]
    assert(r2.errorSubClass == "NON_FOLDABLE_INPUT")
    assert(r2.messageParameters("inputName") == "`origin`")

    // Non-positive DT bucketSize
    val expr3 = TimeBucket(Literal(Duration.ofMinutes(0)), tsLit, originLit)
    val r3 = expr3.checkInputDataTypes().asInstanceOf[DataTypeMismatch]
    assert(r3.errorSubClass == "VALUE_OUT_OF_RANGE")

    // Non-positive YM bucketSize
    val expr4 = TimeBucket(Literal(Period.ofMonths(-1)), tsLit, originLit)
    val r4 = expr4.checkInputDataTypes().asInstanceOf[DataTypeMismatch]
    assert(r4.errorSubClass == "VALUE_OUT_OF_RANGE")

    // ts/origin type mismatch: TIMESTAMP ts vs TIMESTAMP_NTZ origin
    val ntzOrigin = Literal(LocalDateTime.of(1970, 1, 1, 0, 0, 0))
    val expr5 = TimeBucket(hour, tsLit, ntzOrigin)
    val r5 = expr5.checkInputDataTypes().asInstanceOf[DataTypeMismatch]
    assert(r5.errorSubClass == "UNEXPECTED_INPUT_TYPE")
  }

  test("SPARK-57837: CurrentTimestampExpressionBuilder") {
    // No argument keeps the historical micro TIMESTAMP expressions.
    assert(CurrentTimestampExpressionBuilder.build("current_timestamp", Seq.empty) ===
      CurrentTimestamp())
    assert(CurrentTimestampExpressionBuilder.build("now", Seq.empty) === Now())

    // Precision 6 stays on the micro type, per function name.
    assert(CurrentTimestampExpressionBuilder.build("current_timestamp", Seq(Literal(6))) ===
      CurrentTimestamp())
    assert(CurrentTimestampExpressionBuilder.build("now", Seq(Literal(6))) === Now())

    // Precisions 7-9 build the nanosecond TIMESTAMP_LTZ variant, including a foldable arg.
    Seq(7, 8, 9).foreach { p =>
      val built = CurrentTimestampExpressionBuilder.build("current_timestamp", Seq(Literal(p)))
      assert(built === CurrentTimestampNanos(p))
      assert(built.dataType === TimestampLTZNanosType(p))
    }
    assert(CurrentTimestampExpressionBuilder.build("current_timestamp", Seq(Add(Literal(4),
      Literal(5)))) === CurrentTimestampNanos(9))

    // Out-of-range precision (other than 6) is rejected with INVALID_TIMESTAMP_PRECISION. A
    // BIGINT precision does not wrap into range.
    Seq[Any](0, 3, 5, 10, 4294967305L).foreach { p =>
      checkError(
        exception = intercept[SparkException] {
          CurrentTimestampExpressionBuilder.build("current_timestamp", Seq(Literal(p)))
        },
        condition = "INVALID_TIMESTAMP_PRECISION",
        parameters = Map("precision" -> p.toString, "type" -> "TIMESTAMP_LTZ"))
    }

    // Non-foldable precision.
    checkError(
      exception = intercept[AnalysisException] {
        CurrentTimestampExpressionBuilder.build(
          "current_timestamp", Seq(AttributeReference("a", IntegerType)()))
      },
      condition = "NON_FOLDABLE_ARGUMENT",
      parameters = Map(
        "funcName" -> "`current_timestamp`",
        "paramName" -> "`precision`",
        "paramType" -> "\"INT\""))

    // Non-integral precision.
    checkError(
      exception = intercept[AnalysisException] {
        CurrentTimestampExpressionBuilder.build("current_timestamp", Seq(Literal("9")))
      },
      condition = "UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "paramIndex" -> "first",
        "functionName" -> "`current_timestamp`",
        "requiredType" -> "\"INT\"",
        "inputSql" -> "\"9\"",
        "inputType" -> "\"STRING\""))

    // Too many arguments.
    checkError(
      exception = intercept[AnalysisException] {
        CurrentTimestampExpressionBuilder.build("current_timestamp", Seq(Literal(9), Literal(9)))
      },
      condition = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
      sqlState = "42605",
      parameters = Map(
        "functionName" -> "`current_timestamp`",
        "expectedNum" -> "[0, 1]",
        "actualNum" -> "2",
        "docroot" -> QueryCompilationErrors.sqlFunctionsDocumentationRoot))
  }

  test("SPARK-57837: LocalTimestampExpressionBuilder") {
    assert(LocalTimestampExpressionBuilder.build("localtimestamp", Seq.empty) === LocalTimestamp())
    assert(LocalTimestampExpressionBuilder.build("localtimestamp", Seq(Literal(6))) ===
      LocalTimestamp())

    Seq(7, 8, 9).foreach { p =>
      val built = LocalTimestampExpressionBuilder.build("localtimestamp", Seq(Literal(p)))
      assert(built === LocalTimestampNanos(p))
      assert(built.dataType === TimestampNTZNanosType(p))
    }

    Seq(0, 3, 5, 10).foreach { p =>
      checkError(
        exception = intercept[SparkException] {
          LocalTimestampExpressionBuilder.build("localtimestamp", Seq(Literal(p)))
        },
        condition = "INVALID_TIMESTAMP_PRECISION",
        parameters = Map("precision" -> p.toString, "type" -> "TIMESTAMP_NTZ"))
    }

    checkError(
      exception = intercept[AnalysisException] {
        LocalTimestampExpressionBuilder.build("localtimestamp", Seq(Literal(9), Literal(9)))
      },
      condition = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
      sqlState = "42605",
      parameters = Map(
        "functionName" -> "`localtimestamp`",
        "expectedNum" -> "[0, 1]",
        "actualNum" -> "2",
        "docroot" -> QueryCompilationErrors.sqlFunctionsDocumentationRoot))
  }

  test("SPARK-61552: datetime functions with a foldable argument that fails to evaluate") {
    // `ConstantFolding` leaves such an argument in a conditional branch. Only a row that
    // evaluates the argument should fail, also in generated code.
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val str = Cast(Divide(Literal(1.0), Literal(0.0)), StringType)
      val date = BoundReference(0, DateType, nullable = true)
      val ts = BoundReference(0, TimestampType, nullable = true)
      val time = BoundReference(0, TimeType(TimeType.DEFAULT_PRECISION), nullable = true)
      Seq(
        (date, NextDay(date, str), 0),
        (ts, FromUTCTimestamp(ts, str), 0L),
        (date, TruncDate(date, str), 0),
        (ts, DateFormatClass(ts, str, UTC_OPT), 0L),
        (time, DateFormatClass(time, str, UTC_OPT), 0L)).foreach { case (input, e, value) =>
        val expr = If(IsNull(input), Literal.create(null, e.dataType), e)
        checkEvaluation(expr, null, create_row(null))
        checkExceptionInExpression[ArithmeticException](expr, create_row(value), "DIVIDE_BY_ZERO")
      }
    }
  }
}
