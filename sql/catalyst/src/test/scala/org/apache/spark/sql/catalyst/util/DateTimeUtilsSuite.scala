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

package org.apache.spark.sql.catalyst.util

import java.sql.{Date, Timestamp}
import java.text.SimpleDateFormat
import java.time.{DateTimeException, Instant, LocalDate, LocalDateTime, LocalTime, ZoneId, ZoneOffset}
import java.util.Locale
import java.util.concurrent.TimeUnit

import org.scalatest.matchers.must.Matchers
import org.scalatest.matchers.should.Matchers._

import org.apache.spark.{SparkArithmeticException, SparkDateTimeException, SparkException, SparkFunSuite, SparkIllegalArgumentException}
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.catalyst.util.DateTimeConstants._
import org.apache.spark.sql.catalyst.util.DateTimeTestUtils._
import org.apache.spark.sql.catalyst.util.DateTimeUtils._
import org.apache.spark.sql.catalyst.util.RebaseDateTime.rebaseJulianToGregorianMicros
import org.apache.spark.sql.catalyst.util.TimestampNanosTestUtils.nanosVal
import org.apache.spark.sql.errors.DataTypeErrors.toSQLConf
import org.apache.spark.sql.internal.SqlApiConf
import org.apache.spark.sql.types.{DayTimeIntervalType, Decimal, TimestampLTZNanosType, TimestampNTZNanosType, TimeType, YearMonthIntervalType}
import org.apache.spark.sql.types.DayTimeIntervalType.{DAY, HOUR, SECOND}
import org.apache.spark.unsafe.types.{CalendarInterval, TimestampNanosVal, UTF8String}

class DateTimeUtilsSuite extends SparkFunSuite with Matchers with SQLHelper {

  private def defaultZoneId = ZoneId.systemDefault()

  test("nanoseconds truncation") {
    val tf = TimestampFormatter.getFractionFormatter(ZoneId.systemDefault())
    def checkStringToTimestamp(originalTime: String, expectedParsedTime: String): Unit = {
      val parsedTimestampOp = DateTimeUtils.stringToTimestamp(
        UTF8String.fromString(originalTime), defaultZoneId)
      assert(parsedTimestampOp.isDefined, "timestamp with nanoseconds was not parsed correctly")
      assert(tf.format(parsedTimestampOp.get) === expectedParsedTime)
    }

    checkStringToTimestamp("2015-01-02 00:00:00.123456789", "2015-01-02 00:00:00.123456")
    checkStringToTimestamp("2015-01-02 00:00:00.100000009", "2015-01-02 00:00:00.1")
    checkStringToTimestamp("2015-01-02 00:00:00.000050000", "2015-01-02 00:00:00.00005")
    checkStringToTimestamp("2015-01-02 00:00:00.12005", "2015-01-02 00:00:00.12005")
    checkStringToTimestamp("2015-01-02 00:00:00.100", "2015-01-02 00:00:00.1")
    checkStringToTimestamp("2015-01-02 00:00:00.000456789", "2015-01-02 00:00:00.000456")
    checkStringToTimestamp("1950-01-02 00:00:00.000456789", "1950-01-02 00:00:00.000456")
  }

  test("timestamp and us") {
    val now = new Timestamp(System.currentTimeMillis())
    now.setNanos(1000)
    val ns = fromJavaTimestamp(now)
    assert(ns % 1000000L === 1)
    assert(toJavaTimestamp(ns) === now)

    List(-111111111111L, -1L, 0, 1L, 111111111111L).foreach { t =>
      val ts = toJavaTimestamp(t)
      assert(fromJavaTimestamp(ts) === t)
      assert(toJavaTimestamp(fromJavaTimestamp(ts)) === ts)
    }
  }

  test("us and julian day") {
    val (d, ns) = toJulianDay(RebaseDateTime.rebaseGregorianToJulianMicros(0))
    assert(d === JULIAN_DAY_OF_EPOCH)
    assert(ns === 0)
    assert(rebaseJulianToGregorianMicros(fromJulianDay(d, ns)) == 0L)

    Seq(Timestamp.valueOf("2015-06-11 10:10:10.100"),
      Timestamp.valueOf("2015-06-11 20:10:10.100"),
      Timestamp.valueOf("1900-06-11 20:10:10.100")).foreach { t =>
      val (d, ns) = toJulianDay(RebaseDateTime.rebaseGregorianToJulianMicros(fromJavaTimestamp(t)))
      assert(ns > 0)
      val t1 = toJavaTimestamp(rebaseJulianToGregorianMicros(fromJulianDay(d, ns)))
      assert(t.equals(t1))
    }
  }

  test("SPARK-6785: java date conversion before and after epoch") {
    def checkFromToJavaDate(d1: Date): Unit = {
      val d2 = toJavaDate(fromJavaDate(d1))
      assert(d2.toString === d1.toString)
    }

    val df1 = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss", Locale.US)
    val df2 = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss z", Locale.US)

    checkFromToJavaDate(new Date(100))

    checkFromToJavaDate(Date.valueOf("1970-01-01"))

    checkFromToJavaDate(new Date(df1.parse("1970-01-01 00:00:00").getTime))
    checkFromToJavaDate(new Date(df2.parse("1970-01-01 00:00:00 UTC").getTime))

    checkFromToJavaDate(new Date(df1.parse("1970-01-01 00:00:01").getTime))
    checkFromToJavaDate(new Date(df2.parse("1970-01-01 00:00:01 UTC").getTime))

    checkFromToJavaDate(new Date(df1.parse("1969-12-31 23:59:59").getTime))
    checkFromToJavaDate(new Date(df2.parse("1969-12-31 23:59:59 UTC").getTime))

    checkFromToJavaDate(Date.valueOf("1969-01-01"))

    checkFromToJavaDate(new Date(df1.parse("1969-01-01 00:00:00").getTime))
    checkFromToJavaDate(new Date(df2.parse("1969-01-01 00:00:00 UTC").getTime))

    checkFromToJavaDate(new Date(df1.parse("1969-01-01 00:00:01").getTime))
    checkFromToJavaDate(new Date(df2.parse("1969-01-01 00:00:01 UTC").getTime))

    checkFromToJavaDate(new Date(df1.parse("1989-11-09 11:59:59").getTime))
    checkFromToJavaDate(new Date(df2.parse("1989-11-09 19:59:59 UTC").getTime))

    checkFromToJavaDate(new Date(df1.parse("1776-07-04 10:30:00").getTime))
    checkFromToJavaDate(new Date(df2.parse("1776-07-04 18:30:00 UTC").getTime))
  }

  private def toDate(s: String): Option[Int] = {
    stringToDate(UTF8String.fromString(s))
  }

  test("SPARK-32559: string to date trim Control Characters") {
    val expected = days(2015, 3, 18)
    permuteWithWhitespaceAndControl(
      "2015-03-18", "2015-03-18T123321", " 2015-03-18 123321", "+2015-03-18"
    ).foreach { s =>
      assert(toDate(s).get === expected)
    }

    permuteWithWhitespaceAndControl(
      "INVALID_INPUT", " ", "1999-08-", "2015-03-18\u0003123321", "2015-03-18Q123321"
    ).foreach { s =>
      assert(toDate(s).isEmpty)
    }
  }

  private def permuteWithWhitespaceAndControl(values: String*): Seq[String] =
    values.flatMap { input =>
      Seq(input, "\u0003", "\u0003", " ", " ")
        .permutations.map(_.mkString)
    }

  test("string to date") {
    assert(toDate("2015-01-28").get === days(2015, 1, 28))
    assert(toDate("2015").get === days(2015, 1, 1))
    assert(toDate("0001").get === days(1, 1, 1))
    assert(toDate("2015-03").get === days(2015, 3, 1))
    Seq("2015-03-18", "2015-03-18 ", " 2015-03-18", " 2015-03-18 ", "2015-03-18 123142",
      "2015-03-18T123123", "2015-03-18T").foreach { s =>
      assert(toDate(s).get === days(2015, 3, 18))
    }

    assert(toDate("2015-03-18X").isEmpty)
    assert(toDate("2015/03/18").isEmpty)
    assert(toDate("2015.03.18").isEmpty)
    assert(toDate("20150318").isEmpty)
    assert(toDate("2015-031-8").isEmpty)
    assert(toDate("015-03-18").isEmpty)
    assert(toDate("015").isEmpty)
    assert(toDate("1999 08 01").isEmpty)
    assert(toDate("1999-08 01").isEmpty)
    assert(toDate("1999 08").isEmpty)
    assert(toDate("1999-08-").isEmpty)
    assert(toDate("").isEmpty)
    assert(toDate("   ").isEmpty)
    assert(toDate("+").isEmpty)
    assert(toDate("-").isEmpty)
    assert(toDate("xxx2015-01-28").isEmpty)
    assert(toDate("--2015-01-28").isEmpty)
  }

  test("SPARK-35780: support full range of date string") {
    assert(toDate("02015-03-18").get === days(2015, 3, 18))
    assert(toDate("02015").get === days(2015, 1, 1))
    assert(toDate("-02015").get === days(-2015, 1, 1))
    assert(toDate("999999-1-28").get === days(999999, 1, 28))
    assert(toDate("-999999-1-28").get === days(-999999, 1, 28))
    assert(toDate("0001-1-28").get === days(1, 1, 28))
    // Int.MaxValue and Int.MaxValue + 1 day
    assert(toDate("5881580-7-11").get === days(5881580, 7, 11))
    assert(toDate("5881580-7-12").isEmpty)
    // Int.MinValue and Int.MinValue - 1 day
    assert(toDate("-5877641-6-23").get === days(-5877641, 6, 23))
    assert(toDate("-5877641-6-22").isEmpty)
    // Check overflow of single segment in date format
    assert(toDate("4294967297").isEmpty)
    assert(toDate("2021-4294967297-11").isEmpty)
  }

  private def toTimestamp(str: String, zoneId: ZoneId): Option[Long] = {
    stringToTimestamp(UTF8String.fromString(str), zoneId)
  }

  test("string to timestamp") {
    for (zid <- ALL_TIMEZONES) {
      def checkStringToTimestamp(str: String, expected: Option[Long]): Unit = {
        assert(toTimestamp(str, zid) === expected)
      }

      checkStringToTimestamp("1969-12-31 16:00:00", Option(date(1969, 12, 31, 16, zid = zid)))
      checkStringToTimestamp("0001", Option(date(1, 1, 1, 0, zid = zid)))
      checkStringToTimestamp("2015-03", Option(date(2015, 3, 1, zid = zid)))
      Seq("2015-03-18", "2015-03-18 ", " 2015-03-18", " 2015-03-18 ").foreach { s =>
        checkStringToTimestamp(s, Option(date(2015, 3, 18, zid = zid)))
      }

      var expected = Option(date(2015, 3, 18, 12, 3, 17, zid = zid))
      checkStringToTimestamp("2015-03-18 12:03:17", expected)
      checkStringToTimestamp("2015-03-18T12:03:17", expected)

      // If the string value includes timezone string, it represents the timestamp string
      // in the timezone regardless of the tz parameter.
      var zoneId = getZoneId("-13:53")
      expected = Option(date(2015, 3, 18, 12, 3, 17, zid = zoneId))
      checkStringToTimestamp("2015-03-18T12:03:17-13:53", expected)
      checkStringToTimestamp("2015-03-18T12:03:17GMT-13:53", expected)
      checkStringToTimestamp("2015-03-18T12:03:17-1353", expected)

      expected = Option(date(2015, 3, 18, 12, 3, 17, zid = UTC))
      checkStringToTimestamp("2015-03-18T12:03:17Z", expected)
      checkStringToTimestamp("2015-03-18 12:03:17Z", expected)
      checkStringToTimestamp("2015-03-18 12:03:17UTC", expected)

      zoneId = getZoneId("-01:00")
      expected = Option(date(2015, 3, 18, 12, 3, 17, zid = zoneId))
      checkStringToTimestamp("2015-03-18T12:03:17-1:0", expected)
      checkStringToTimestamp("2015-03-18T12:03:17-01:00", expected)
      checkStringToTimestamp("2015-03-18T12:03:17GMT-01:00", expected)
      checkStringToTimestamp("2015-03-18T12:03:17-0100", expected)

      zoneId = getZoneId("+07:30")
      expected = Option(date(2015, 3, 18, 12, 3, 17, zid = zoneId))
      checkStringToTimestamp("2015-03-18T12:03:17+07:30", expected)
      checkStringToTimestamp("2015-03-18T12:03:17 GMT+07:30", expected)
      checkStringToTimestamp("2015-03-18T12:03:17+0730", expected)

      zoneId = getZoneId("+07:03")
      expected = Option(date(2015, 3, 18, 12, 3, 17, zid = zoneId))
      checkStringToTimestamp("2015-03-18T12:03:17+07:03", expected)
      checkStringToTimestamp("2015-03-18T12:03:17GMT+07:03", expected)
      checkStringToTimestamp("2015-03-18T12:03:17+0703", expected)

      // tests for the string including milliseconds.
      expected = Option(date(2015, 3, 18, 12, 3, 17, 123000, zid = zid))
      checkStringToTimestamp("2015-03-18 12:03:17.123", expected)
      checkStringToTimestamp("2015-03-18T12:03:17.123", expected)

      // If the string value includes timezone string, it represents the timestamp string
      // in the timezone regardless of the tz parameter.
      expected = Option(date(2015, 3, 18, 12, 3, 17, 456000, zid = UTC))
      checkStringToTimestamp("2015-03-18T12:03:17.456Z", expected)
      checkStringToTimestamp("2015-03-18 12:03:17.456Z", expected)
      checkStringToTimestamp("2015-03-18 12:03:17.456 UTC", expected)

      zoneId = getZoneId("-01:00")
      expected = Option(date(2015, 3, 18, 12, 3, 17, 123000, zid = zoneId))
      checkStringToTimestamp("2015-03-18T12:03:17.123-1:0", expected)
      checkStringToTimestamp("2015-03-18T12:03:17.123-01:00", expected)
      checkStringToTimestamp("2015-03-18T12:03:17.123 GMT-01:00", expected)
      checkStringToTimestamp("2015-03-18T12:03:17.123-0100", expected)

      zoneId = getZoneId("+07:30")
      expected = Option(date(2015, 3, 18, 12, 3, 17, 123000, zid = zoneId))
      checkStringToTimestamp("2015-03-18T12:03:17.123+07:30", expected)
      checkStringToTimestamp("2015-03-18T12:03:17.123 GMT+07:30", expected)
      checkStringToTimestamp("2015-03-18T12:03:17.123+0730", expected)

      zoneId = getZoneId("+07:30")
      expected = Option(date(2015, 3, 18, 12, 3, 17, 123000, zid = zoneId))
      checkStringToTimestamp("2015-03-18T12:03:17.123+07:30", expected)
      checkStringToTimestamp("2015-03-18T12:03:17.123GMT+07:30", expected)
      checkStringToTimestamp("2015-03-18T12:03:17.123+0730", expected)

      expected = Option(date(2015, 3, 18, 12, 3, 17, 123121, zid = zoneId))
      checkStringToTimestamp("2015-03-18T12:03:17.123121+7:30", expected)
      checkStringToTimestamp("2015-03-18T12:03:17.123121 GMT+0730", expected)

      zoneId = getZoneId("+07:30")
      expected = Option(date(2015, 3, 18, 12, 3, 17, 123120, zid = zoneId))
      checkStringToTimestamp("2015-03-18T12:03:17.12312+7:30", expected)
      checkStringToTimestamp("2015-03-18T12:03:17.12312 UT+07:30", expected)
      checkStringToTimestamp("2015-03-18T12:03:17.12312+0730", expected)

      expected = Option(time(18, 12, 15, zid = zid))
      checkStringToTimestamp("18:12:15", expected)
      checkStringToTimestamp(" T18:12:15", expected)
      checkStringToTimestamp("\t T18:12:15\r", expected)
      checkStringToTimestamp("\u007FT18:12:15\u007F", expected)

      zoneId = getZoneId("+07:30")
      expected = Option(time(18, 12, 15, 123120, zid = zoneId))
      checkStringToTimestamp("T18:12:15.12312+7:30", expected)
      checkStringToTimestamp(" T18:12:15.12312+7:30", expected)
      checkStringToTimestamp("T18:12:15.12312 UTC+07:30", expected)
      checkStringToTimestamp("T18:12:15.12312+0730", expected)

      zoneId = getZoneId("+07:30")
      expected = Option(time(18, 12, 15, 123120, zid = zoneId))
      checkStringToTimestamp("18:12:15.12312+7:30", expected)
      checkStringToTimestamp("18:12:15.12312 GMT+07:30", expected)
      checkStringToTimestamp("18:12:15.12312+0730", expected)

      expected = Option(date(2011, 5, 6, 7, 8, 9, 100000, zid = zid))
      checkStringToTimestamp("2011-05-06 07:08:09.1000", expected)

      checkStringToTimestamp("238", None)
      checkStringToTimestamp("2015-03-18 123142", None)
      checkStringToTimestamp("2015-03-18T123123", None)
      checkStringToTimestamp("2015-03-18X", None)
      checkStringToTimestamp("2015/03/18", None)
      checkStringToTimestamp("2015.03.18", None)
      checkStringToTimestamp("20150318", None)
      checkStringToTimestamp("2015-031-8", None)
      checkStringToTimestamp("015-01-18", None)
      checkStringToTimestamp("2015-03-18T12:03.17-20:0", None)
      checkStringToTimestamp("2015-03-18T12:03.17-0:70", None)
      checkStringToTimestamp("2015-03-18T12:03.17-1:0:0", None)
      checkStringToTimestamp("1999 08 01", None)
      checkStringToTimestamp("1999-08 01", None)
      checkStringToTimestamp("1999 08", None)
      checkStringToTimestamp("", None)
      checkStringToTimestamp("    ", None)
      checkStringToTimestamp("+", None)
      checkStringToTimestamp(" +T18:12:15", None)
      checkStringToTimestamp("T", None)
      checkStringToTimestamp("2015-03-18T", None)
      checkStringToTimestamp("12::", None)
      checkStringToTimestamp("2015-03-18T12:03:17-8:", None)
      checkStringToTimestamp("2015-03-18T12:03:17-8:30:", None)

      // Truncating the fractional seconds
      expected = Option(date(2015, 3, 18, 12, 3, 17, 123456, zid = UTC))
      checkStringToTimestamp("2015-03-18T12:03:17.123456789+0:00", expected)
      checkStringToTimestamp("2015-03-18T12:03:17.123456789 UTC+0", expected)
      checkStringToTimestamp("2015-03-18T12:03:17.123456789GMT+00:00", expected)

      zoneId = getZoneId("Europe/Moscow")
      expected = Option(date(2015, 3, 18, 12, 3, 17, 123456, zid = zoneId))
      checkStringToTimestamp("2015-03-18T12:03:17.123456 Europe/Moscow", expected)

      // Check whitespace and control character permutations
      expected = Option(date(2015, 3, 18, 12, 3, 17, zid = zid))
      permuteWithWhitespaceAndControl(
        "2015-03-18 12:03:17", "2015-03-18T12:03:17"
      ).foreach { s =>
        checkStringToTimestamp(s, expected)
      }

      permuteWithWhitespaceAndControl(
        "INVALID_INPUT", "\t", "", "2015-03-18\u000312:03:17", "2015-03-18 12:", "2015-03-18 123"
      ).foreach { s =>
        checkStringToTimestamp(s, None)
      }
    }
  }

  test("SPARK-35780: support full range of timestamp string") {
    def checkStringToTimestamp(str: String, expected: Option[Long]): Unit = {
      assert(toTimestamp(str, UTC) === expected)
    }

    checkStringToTimestamp("-1969-12-31 16:00:00", Option(date(-1969, 12, 31, 16, zid = UTC)))
    checkStringToTimestamp("02015-03-18 16:00:00", Option(date(2015, 3, 18, 16, zid = UTC)))
    checkStringToTimestamp("000001", Option(date(1, 1, 1, 0, zid = UTC)))
    checkStringToTimestamp("-000001", Option(date(-1, 1, 1, 0, zid = UTC)))
    checkStringToTimestamp("00238", Option(date(238, 1, 1, 0, zid = UTC)))
    checkStringToTimestamp("99999-03-01T12:03:17", Option(date(99999, 3, 1, 12, 3, 17, zid = UTC)))
    checkStringToTimestamp("+12:12:12", None)
    checkStringToTimestamp("-12:12:12", None)
    checkStringToTimestamp("", None)
    checkStringToTimestamp("    ", None)
    checkStringToTimestamp("+", None)
    // Long.MaxValue and Long.MaxValue + 1 micro seconds
    checkStringToTimestamp(
      "294247-01-10T04:00:54.775807Z",
      Option(date(294247, 1, 10, 4, 0, 54, 775807, zid = UTC)))
    checkStringToTimestamp("294247-01-10T04:00:54.775808Z", None)
    // Long.MinValue and Long.MinValue - 1 micro seconds
    checkStringToTimestamp(
      "-290308-12-21T19:59:05.224192Z",
      Option(date(-290308, 12, 21, 19, 59, 5, 224192, zid = UTC)))
    // Check overflow of single segment in timestamp format
    checkStringToTimestamp("-290308-12-21T19:59:05.224191Z", None)
    checkStringToTimestamp("4294967297", None)
    checkStringToTimestamp("2021-4294967297-11", None)
    checkStringToTimestamp("4294967297:30:00", None)
    checkStringToTimestamp("2021-11-4294967297T12:30:00", None)
    checkStringToTimestamp("2021-01-01T12:4294967297:00", None)
    checkStringToTimestamp("2021-01-01T12:30:4294967297", None)
    checkStringToTimestamp("2021-01-01T12:30:4294967297.123456", None)
    checkStringToTimestamp("2021-01-01T12:30:4294967297+07:30", None)
    checkStringToTimestamp("2021-01-01T12:30:4294967297UTC", None)
    checkStringToTimestamp("2021-01-01T12:30:4294967297+4294967297:30", None)
  }

  test("SPARK-37326: stringToTimestampWithoutTimeZone with allowTimeZone") {
    assert(
      stringToTimestampWithoutTimeZone(
        UTF8String.fromString("2021-11-22 10:54:27 +08:00"), true) ==
      Some(DateTimeUtils.localDateTimeToMicros(LocalDateTime.of(2021, 11, 22, 10, 54, 27))))

    assert(
      stringToTimestampWithoutTimeZone(
        UTF8String.fromString("2021-11-22 10:54:27 +08:00"), false) ==
      None)
  }

  test("SPARK-57250: fractionalSecondsDigits counts digits after the first dot") {
    // No fractional part.
    assert(fractionalSecondsDigits("2020-01-01 00:00:00") === 0)
    assert(fractionalSecondsDigits("2020-01-01") === 0)
    assert(fractionalSecondsDigits("") === 0)

    // A trailing dot with no digits.
    assert(fractionalSecondsDigits("2020-01-01 00:00:00.") === 0)

    // Boundary digit counts used by the literal precision routing.
    assert(fractionalSecondsDigits("2020-01-01 00:00:00.1") === 1)
    assert(fractionalSecondsDigits("2020-01-01 00:00:00.123456") === 6)
    assert(fractionalSecondsDigits("2020-01-01 00:00:00.1234567") === 7)
    assert(fractionalSecondsDigits("2020-01-01 00:00:00.123456789") === 9)
    assert(fractionalSecondsDigits("2020-01-01 00:00:00.1234567890") === 10)

    // Counting stops at the first non-digit, e.g. a trailing time zone or whitespace.
    assert(fractionalSecondsDigits("2020-01-01 00:00:00.123456789+08:00") === 9)
    assert(fractionalSecondsDigits("2020-01-01 00:00:00.123 ") === 3)
    assert(fractionalSecondsDigits("12:30:45.5Z") === 1)

    // Only the first dot introduces the fraction; later dots are not counted.
    assert(fractionalSecondsDigits("2020-01-01 00:00:00.12.34") === 2)

    // The helper does not validate the rest of the string; it just counts the fractional run.
    assert(fractionalSecondsDigits("abcd.1234") === 4)
    assert(fractionalSecondsDigits(".789") === 3)
  }

  test("SPARK-15379: special invalid date string") {
    // Test stringToDate
    assert(toDate("2015-02-29 00:00:00").isEmpty)
    assert(toDate("2015-04-31 00:00:00").isEmpty)
    assert(toDate("2015-02-29").isEmpty)
    assert(toDate("2015-04-31").isEmpty)


    // Test stringToTimestamp
    assert(stringToTimestamp(
      UTF8String.fromString("2015-02-29 00:00:00"), defaultZoneId).isEmpty)
    assert(stringToTimestamp(
      UTF8String.fromString("2015-04-31 00:00:00"), defaultZoneId).isEmpty)
    assert(toTimestamp("2015-02-29", defaultZoneId).isEmpty)
    assert(toTimestamp("2015-04-31", defaultZoneId).isEmpty)
  }

  test("hours") {
    var input = date(2015, 3, 18, 13, 2, 11, 0, LA)
    assert(getHours(input, LA) === 13)
    assert(getHours(input, UTC) === 20)
    input = date(2015, 12, 8, 2, 7, 9, 0, LA)
    assert(getHours(input, LA) === 2)
    assert(getHours(input, UTC) === 10)
    input = date(10, 1, 1, 0, 0, 0, 0, LA)
    assert(getHours(input, LA) === 0)
  }

  test("minutes") {
    var input = date(2015, 3, 18, 13, 2, 11, 0, LA)
    assert(getMinutes(input, LA) === 2)
    assert(getMinutes(input, UTC) === 2)
    assert(getMinutes(input, getZoneId("Australia/North")) === 32)
    input = date(2015, 3, 8, 2, 7, 9, 0, LA)
    assert(getMinutes(input, LA) === 7)
    assert(getMinutes(input, UTC) === 7)
    assert(getMinutes(input, getZoneId("Australia/North")) === 37)
    input = date(10, 1, 1, 0, 0, 0, 0, LA)
    assert(getMinutes(input, LA) === 0)
  }

  test("seconds") {
    var input = date(2015, 3, 18, 13, 2, 11, 0, LA)
    assert(getSeconds(input, LA) === 11)
    assert(getSeconds(input, UTC) === 11)
    input = date(2015, 3, 8, 2, 7, 9, 0, LA)
    assert(getSeconds(input, LA) === 9)
    assert(getSeconds(input, UTC) === 9)
    input = date(10, 1, 1, 0, 0, 0, 0, LA)
    assert(getSeconds(input, LA) === 0)
  }

  test("hours / minutes / seconds") {
    Seq(Timestamp.valueOf("2015-06-11 10:12:35.789"),
      Timestamp.valueOf("2015-06-11 20:13:40.789"),
      Timestamp.valueOf("1900-06-11 12:14:50.789"),
      Timestamp.valueOf("1700-02-28 12:14:50.123456")).foreach { t =>
      val us = fromJavaTimestamp(t)
      assert(toJavaTimestamp(us) === t)
    }
  }

  test("get day in year") {
    assert(getDayInYear(days(2015, 3, 18)) === 77)
    assert(getDayInYear(days(2012, 3, 18)) === 78)
  }

  test("day of year calculations for old years") {
    assert(getDayInYear(days(1582, 3)) === 60)

    (1000 to 1600 by 10).foreach { year =>
      // January 1 is the 1st day of year.
      assert(getYear(days(year)) === year)
      assert(getMonth(days(year, 1)) === 1)
      assert(getDayInYear(days(year, 1, 1)) === 1)

      // December 31 is the 1st day of year.
      val date = days(year, 12, 31)
      assert(getYear(date) === year)
      assert(getMonth(date) === 12)
      assert(getDayOfMonth(date) === 31)
    }
  }

  test("get year") {
    assert(getYear(days(2015, 2, 18)) === 2015)
    assert(getYear(days(2012, 2, 18)) === 2012)
  }

  test("get quarter") {
    assert(getQuarter(days(2015, 2, 18)) === 1)
    assert(getQuarter(days(2012, 11, 18)) === 4)
  }

  test("get month") {
    assert(getMonth(days(2015, 3, 18)) === 3)
    assert(getMonth(days(2012, 12, 18)) === 12)
  }

  test("get day of month") {
    assert(getDayOfMonth(days(2015, 3, 18)) === 18)
    assert(getDayOfMonth(days(2012, 12, 24)) === 24)
  }

  test("date add months") {
    val input = days(1997, 2, 28)
    assert(dateAddMonths(input, 36) === days(2000, 2, 28))
    assert(dateAddMonths(input, -13) === days(1996, 1, 28))
  }

  test("SPARK-34739: timestamp add months") {
    outstandingZoneIds.foreach { zid =>
      Seq(
        (date(2021, 3, 13, 21, 28, 13, 123456, zid), 0, date(2021, 3, 13, 21, 28, 13, 123456, zid)),
        (date(2021, 3, 31, 0, 0, 0, 123, zid), -1, date(2021, 2, 28, 0, 0, 0, 123, zid)),
        (date(2020, 2, 29, 1, 2, 3, 4, zid), 12, date(2021, 2, 28, 1, 2, 3, 4, zid)),
        (date(1, 1, 1, 0, 0, 0, 1, zid), 2020 * 12, date(2021, 1, 1, 0, 0, 0, 1, zid)),
        (date(1581, 10, 7, 23, 59, 59, 999, zid), 12, date(1582, 10, 7, 23, 59, 59, 999, zid)),
        (date(9999, 12, 31, 23, 59, 59, 999999, zid), -11,
          date(9999, 1, 31, 23, 59, 59, 999999, zid))
      ).foreach { case (timestamp, months, expected) =>
        assert(timestampAddMonths(timestamp, months, zid) === expected)
      }
    }
  }

  test("getZoneId zero-pads single-digit UTC offsets (checked against a regex reference)") {
    // An independent regex-based reference for the expected normalization.
    val singleHourTz = java.util.regex.Pattern.compile("(\\+|\\-)(\\d):")
    val singleMinuteTz = java.util.regex.Pattern.compile("(\\+|\\-)(\\d\\d):(\\d)$")
    def refNormalize(tz: String): String = {
      val h = singleHourTz.matcher(tz).replaceFirst("$10$2:")
      singleMinuteTz.matcher(h).replaceFirst("$1$2:0$3")
    }

    val prefixes = Seq("", "GMT", "UTC", "UT")
    val hours = Seq("0", "5", "00", "05", "08", "13", "18")
    val minutes = Seq("", "0", "3", "00", "03", "30", "59")
    val generated = for (p <- prefixes; s <- Seq("+", "-"); h <- hours; m <- minutes)
      yield if (m.isEmpty) s"$p$s$h" else s"$p$s$h:$m"
    val extras = Seq(
      "Z", "UTC", "GMT", "America/New_York", "Asia/Kolkata", "Europe/Moscow",
      "+7:30", "-1:0", "+07:3", "+08:0", "+07:30", "+0730", "+08:00:00",
      "GMT+8:00", "UTC-01:00", "", "not-a-zone", "+9:99")
    // A non-ASCII digit (U+0661 ARABIC-INDIC DIGIT ONE) is not padded, like the regex's `\d`,
    // and ZoneId.of rejects it, so getZoneId must still raise INVALID_TIMEZONE.
    val nonAsciiDigit = s"+${0x0661.toChar}:30"

    (generated ++ extras :+ nonAsciiDigit).distinct.foreach { tz =>
      // Reference: does ZoneId.of accept the regex-normalized form, and to which zone?
      val reference =
        try Some(ZoneId.of(refNormalize(tz), ZoneId.SHORT_IDS))
        catch { case _: DateTimeException => None }
      reference match {
        case Some(expected) =>
          assert(getZoneId(tz) === expected, s"zone mismatch for '$tz'")
        case None =>
          checkError(
            exception = intercept[SparkDateTimeException](getZoneId(tz)),
            condition = "INVALID_TIMEZONE",
            parameters = Map("timeZone" -> tz))
      }
    }
  }

  test("date add interval with day precision") {
    val input = days(1997, 2, 28)
    assert(dateAddInterval(input, new CalendarInterval(36, 0, 0)) === days(2000, 2, 28))
    assert(dateAddInterval(input, new CalendarInterval(36, 47, 0)) === days(2000, 4, 15))
    assert(dateAddInterval(input, new CalendarInterval(-13, 0, 0)) === days(1996, 1, 28))
    checkError(
      exception = intercept[SparkIllegalArgumentException](
        dateAddInterval(input, new CalendarInterval(36, 47, 1))),
      condition = "INVALID_INTERVAL_WITH_MICROSECONDS_ADDITION")
  }

  test("timestamp add interval") {
    val ts1 = date(1997, 2, 28, 10, 30, 0)
    val ts2 = date(2000, 2, 28, 10, 30, 0, 123000)
    assert(timestampAddInterval(ts1, 36, 0, 123000, defaultZoneId) === ts2)

    val ts3 = date(1997, 2, 27, 16, 0, 0, 0, LA)
    val ts4 = date(2000, 2, 27, 16, 0, 0, 123000, LA)
    val ts5 = date(2000, 2, 28, 0, 0, 0, 123000, UTC)
    assert(timestampAddInterval(ts3, 36, 0, 123000, LA) === ts4)
    assert(timestampAddInterval(ts3, 36, 0, 123000, UTC) === ts5)
  }

  test("timestamp add days") {
    // 2019-3-9 is the end of Pacific Standard Time
    val ts1 = date(2019, 3, 9, 12, 0, 0, 123000, LA)
    // 2019-3-10 is the start of Pacific Daylight Time
    val ts2 = date(2019, 3, 10, 12, 0, 0, 123000, LA)
    val ts3 = date(2019, 5, 9, 12, 0, 0, 123000, LA)
    val ts4 = date(2019, 5, 10, 12, 0, 0, 123000, LA)
    // 2019-11-2 is the end of Pacific Daylight Time
    val ts5 = date(2019, 11, 2, 12, 0, 0, 123000, LA)
    // 2019-11-3 is the start of Pacific Standard Time
    val ts6 = date(2019, 11, 3, 12, 0, 0, 123000, LA)

    // transit from Pacific Standard Time to Pacific Daylight Time
    assert(timestampAddInterval(
      ts1, 0, 0, 23 * MICROS_PER_HOUR, LA) === ts2)
    assert(timestampAddInterval(ts1, 0, 1, 0, LA) === ts2)
    // just a normal day
    assert(timestampAddInterval(
      ts3, 0, 0, 24 * MICROS_PER_HOUR, LA) === ts4)
    assert(timestampAddInterval(ts3, 0, 1, 0, LA) === ts4)
    // transit from Pacific Daylight Time to Pacific Standard Time
    assert(timestampAddInterval(
      ts5, 0, 0, 25 * MICROS_PER_HOUR, LA) === ts6)
    assert(timestampAddInterval(ts5, 0, 1, 0, LA) === ts6)
  }

  test("monthsBetween") {
    val date1 = date(1997, 2, 28, 10, 30, 0)
    var date2 = date(1996, 10, 30)
    assert(monthsBetween(date1, date2, true, UTC) === 3.94959677)
    assert(monthsBetween(date1, date2, false, UTC) === 3.9495967741935485)
    Seq(true, false).foreach { roundOff =>
      date2 = date(2000, 2, 28)
      assert(monthsBetween(date1, date2, roundOff, UTC) === -36)
      date2 = date(2000, 2, 29)
      assert(monthsBetween(date1, date2, roundOff, UTC) === -36)
      date2 = date(1996, 3, 31)
      assert(monthsBetween(date1, date2, roundOff, UTC) === 11)
    }

    val date3 = date(2000, 2, 28, 16, zid = LA)
    val date4 = date(1997, 2, 28, 16, zid = LA)
    assert(monthsBetween(date3, date4, true, LA) === 36.0)
    assert(monthsBetween(date3, date4, true, UTC) === 35.90322581)
    assert(monthsBetween(date3, date4, false, UTC) === 35.903225806451616)
  }

  test("from UTC timestamp") {
    def test(utc: String, tz: String, expected: String): Unit = {
      assert(toJavaTimestamp(fromUTCTime(fromJavaTimestamp(Timestamp.valueOf(utc)), tz)).toString
        === expected)
    }
    for (tz <- ALL_TIMEZONES) {
      withDefaultTimeZone(tz) {
        test("2011-12-25 09:00:00.123456", "UTC", "2011-12-25 09:00:00.123456")
        test("2011-12-25 09:00:00.123456", JST.getId, "2011-12-25 18:00:00.123456")
        test("2011-12-25 09:00:00.123456", LA.getId, "2011-12-25 01:00:00.123456")
        test("2011-12-25 09:00:00.123456", "Asia/Shanghai", "2011-12-25 17:00:00.123456")
        test("2011-12-25 09:00:00.123456", "-7", "2011-12-25 02:00:00.123456")
        test("2011-12-25 09:00:00.123456", "+8:00", "2011-12-25 17:00:00.123456")
        test("2011-12-25 09:00:00.123456", "+8:00:00", "2011-12-25 17:00:00.123456")
        test("2011-12-25 09:00:00.123456", "+0800", "2011-12-25 17:00:00.123456")
        test("2011-12-25 09:00:00.123456", "-071020", "2011-12-25 01:49:40.123456")
        test("2011-12-25 09:00:00.123456", "-07:10:20", "2011-12-25 01:49:40.123456")

      }
    }

    withDefaultTimeZone(LA) {
      // Daylight Saving Time
      test("2016-03-13 09:59:59.0", LA.getId, "2016-03-13 01:59:59.0")
      test("2016-03-13 10:00:00.0", LA.getId, "2016-03-13 03:00:00.0")
      test("2016-11-06 08:59:59.0", LA.getId, "2016-11-06 01:59:59.0")
      test("2016-11-06 09:00:00.0", LA.getId, "2016-11-06 01:00:00.0")
      test("2016-11-06 10:00:00.0", LA.getId, "2016-11-06 02:00:00.0")
    }
  }

  test("to UTC timestamp") {
    def test(utc: String, tz: String, expected: String): Unit = {
      assert(toJavaTimestamp(toUTCTime(fromJavaTimestamp(Timestamp.valueOf(utc)), tz)).toString
        === expected)
    }

    for (zid <- ALL_TIMEZONES) {
      withDefaultTimeZone(zid) {
        test("2011-12-25 09:00:00.123456", "UTC", "2011-12-25 09:00:00.123456")
        test("2011-12-25 18:00:00.123456", JST.getId, "2011-12-25 09:00:00.123456")
        test("2011-12-25 01:00:00.123456", LA.getId, "2011-12-25 09:00:00.123456")
        test("2011-12-25 17:00:00.123456", "Asia/Shanghai", "2011-12-25 09:00:00.123456")
        test("2011-12-25 02:00:00.123456", "-7", "2011-12-25 09:00:00.123456")
        test("2011-12-25 17:00:00.123456", "+8:00", "2011-12-25 09:00:00.123456")
        test("2011-12-25 17:00:00.123456", "+8:00:00", "2011-12-25 09:00:00.123456")
        test("2011-12-25 17:00:00.123456", "+0800", "2011-12-25 09:00:00.123456")
        test("2011-12-25 01:49:40.123456", "-071020", "2011-12-25 09:00:00.123456")
        test("2011-12-25 01:49:40.123456", "-07:10:20", "2011-12-25 09:00:00.123456")
      }
    }

    withDefaultTimeZone(LA) {
      val tz = LA.getId
      // Daylight Saving Time
      test("2016-03-13 01:59:59", tz, "2016-03-13 09:59:59.0")
      test("2016-03-13 02:00:00", tz, "2016-03-13 10:00:00.0")
      test("2016-03-13 03:00:00", tz, "2016-03-13 10:00:00.0")
      test("2016-11-06 00:59:59", tz, "2016-11-06 07:59:59.0")
      test("2016-11-06 01:00:00", tz, "2016-11-06 09:00:00.0")
      test("2016-11-06 01:59:59", tz, "2016-11-06 09:59:59.0")
      test("2016-11-06 02:00:00", tz, "2016-11-06 10:00:00.0")
    }
  }

  test("trailing characters while converting string to timestamp") {
    val s = UTF8String.fromString("2019-10-31T10:59:23Z:::")
    val time = DateTimeUtils.stringToTimestamp(s, defaultZoneId)
    assert(time == None)
  }

  def testTrunc(
      level: Int,
      expected: String,
      inputTS: Long,
      zoneId: ZoneId = defaultZoneId): Unit = {
    val truncated = DateTimeUtils.truncTimestamp(inputTS, level, zoneId)
    val expectedTS = toTimestamp(expected, defaultZoneId)
    assert(truncated === expectedTS.get)
  }

  test("SPARK-33404: test truncTimestamp when time zone offset from UTC has a " +
    "granularity of seconds") {
    for (zid <- ALL_TIMEZONES) {
      withDefaultTimeZone(zid) {
        val inputTS = DateTimeUtils.stringToTimestamp(
          UTF8String.fromString("1769-10-17T17:10:02.123456"), defaultZoneId)
        testTrunc(DateTimeUtils.TRUNC_TO_YEAR, "1769-01-01T00:00:00", inputTS.get, zid)
        testTrunc(DateTimeUtils.TRUNC_TO_QUARTER, "1769-10-01T00:00:00", inputTS.get, zid)
        testTrunc(DateTimeUtils.TRUNC_TO_MONTH, "1769-10-01T00:00:00", inputTS.get, zid)
        testTrunc(DateTimeUtils.TRUNC_TO_WEEK, "1769-10-16T00:00:00", inputTS.get, zid)
        testTrunc(DateTimeUtils.TRUNC_TO_DAY, "1769-10-17T00:00:00", inputTS.get, zid)
        testTrunc(DateTimeUtils.TRUNC_TO_HOUR, "1769-10-17T17:00:00", inputTS.get, zid)
        testTrunc(DateTimeUtils.TRUNC_TO_MINUTE, "1769-10-17T17:10:00", inputTS.get, zid)
        testTrunc(DateTimeUtils.TRUNC_TO_SECOND, "1769-10-17T17:10:02", inputTS.get, zid)
        testTrunc(DateTimeUtils.TRUNC_TO_MILLISECOND, "1769-10-17T17:10:02.123", inputTS.get, zid)
        testTrunc(DateTimeUtils.TRUNC_TO_MICROSECOND, "1769-10-17T17:10:02.123456",
          inputTS.get, zid)
      }
    }
  }

  test("truncTimestamp") {
    val defaultInputTS = DateTimeUtils.stringToTimestamp(
      UTF8String.fromString("2015-03-05T09:32:05.359123"), defaultZoneId)
    val defaultInputTS1 = DateTimeUtils.stringToTimestamp(
      UTF8String.fromString("2015-03-31T20:32:05.359"), defaultZoneId)
    val defaultInputTS2 = DateTimeUtils.stringToTimestamp(
      UTF8String.fromString("2015-04-01T02:32:05.359"), defaultZoneId)
    val defaultInputTS3 = DateTimeUtils.stringToTimestamp(
      UTF8String.fromString("2015-03-30T02:32:05.359"), defaultZoneId)
    val defaultInputTS4 = DateTimeUtils.stringToTimestamp(
      UTF8String.fromString("2015-03-29T02:32:05.359"), defaultZoneId)

    testTrunc(DateTimeUtils.TRUNC_TO_YEAR, "2015-01-01T00:00:00", defaultInputTS.get)
    testTrunc(DateTimeUtils.TRUNC_TO_MONTH, "2015-03-01T00:00:00", defaultInputTS.get)
    testTrunc(DateTimeUtils.TRUNC_TO_DAY, "2015-03-05T00:00:00", defaultInputTS.get)
    testTrunc(DateTimeUtils.TRUNC_TO_HOUR, "2015-03-05T09:00:00", defaultInputTS.get)
    testTrunc(DateTimeUtils.TRUNC_TO_MINUTE, "2015-03-05T09:32:00", defaultInputTS.get)
    testTrunc(DateTimeUtils.TRUNC_TO_SECOND, "2015-03-05T09:32:05", defaultInputTS.get)
    testTrunc(DateTimeUtils.TRUNC_TO_WEEK, "2015-03-02T00:00:00", defaultInputTS.get)
    testTrunc(DateTimeUtils.TRUNC_TO_WEEK, "2015-03-30T00:00:00", defaultInputTS1.get)
    testTrunc(DateTimeUtils.TRUNC_TO_WEEK, "2015-03-30T00:00:00", defaultInputTS2.get)
    testTrunc(DateTimeUtils.TRUNC_TO_WEEK, "2015-03-30T00:00:00", defaultInputTS3.get)
    testTrunc(DateTimeUtils.TRUNC_TO_WEEK, "2015-03-23T00:00:00", defaultInputTS4.get)
    testTrunc(DateTimeUtils.TRUNC_TO_QUARTER, "2015-01-01T00:00:00", defaultInputTS.get)
    testTrunc(DateTimeUtils.TRUNC_TO_QUARTER, "2015-01-01T00:00:00", defaultInputTS1.get)
    testTrunc(DateTimeUtils.TRUNC_TO_QUARTER, "2015-04-01T00:00:00", defaultInputTS2.get)
    testTrunc(DateTimeUtils.TRUNC_TO_MICROSECOND, "2015-03-05T09:32:05.359123", defaultInputTS.get)
    testTrunc(DateTimeUtils.TRUNC_TO_MILLISECOND, "2015-03-05T09:32:05.359", defaultInputTS.get)

    for (zid <- ALL_TIMEZONES) {
      withDefaultTimeZone(zid) {
        val inputTS = DateTimeUtils.stringToTimestamp(
          UTF8String.fromString("2015-03-05T09:32:05.359"), defaultZoneId)
        val inputTS1 = DateTimeUtils.stringToTimestamp(
          UTF8String.fromString("2015-03-31T20:32:05.359"), defaultZoneId)
        val inputTS2 = DateTimeUtils.stringToTimestamp(
          UTF8String.fromString("2015-04-01T02:32:05.359"), defaultZoneId)
        val inputTS3 = DateTimeUtils.stringToTimestamp(
          UTF8String.fromString("2015-03-30T02:32:05.359"), defaultZoneId)
        val inputTS4 = DateTimeUtils.stringToTimestamp(
          UTF8String.fromString("2015-03-29T02:32:05.359"), defaultZoneId)
        val inputTS5 = DateTimeUtils.stringToTimestamp(
          UTF8String.fromString("1999-03-29T01:02:03.456789"), defaultZoneId)

        testTrunc(DateTimeUtils.TRUNC_TO_YEAR, "2015-01-01T00:00:00", inputTS.get, zid)
        testTrunc(DateTimeUtils.TRUNC_TO_MONTH, "2015-03-01T00:00:00", inputTS.get, zid)
        testTrunc(DateTimeUtils.TRUNC_TO_DAY, "2015-03-05T00:00:00", inputTS.get, zid)
        testTrunc(DateTimeUtils.TRUNC_TO_HOUR, "2015-03-05T09:00:00", inputTS.get, zid)
        testTrunc(DateTimeUtils.TRUNC_TO_MINUTE, "2015-03-05T09:32:00", inputTS.get, zid)
        testTrunc(DateTimeUtils.TRUNC_TO_SECOND, "2015-03-05T09:32:05", inputTS.get, zid)
        testTrunc(DateTimeUtils.TRUNC_TO_WEEK, "2015-03-02T00:00:00", inputTS.get, zid)
        testTrunc(DateTimeUtils.TRUNC_TO_WEEK, "2015-03-30T00:00:00", inputTS1.get, zid)
        testTrunc(DateTimeUtils.TRUNC_TO_WEEK, "2015-03-30T00:00:00", inputTS2.get, zid)
        testTrunc(DateTimeUtils.TRUNC_TO_WEEK, "2015-03-30T00:00:00", inputTS3.get, zid)
        testTrunc(DateTimeUtils.TRUNC_TO_WEEK, "2015-03-23T00:00:00", inputTS4.get, zid)
        testTrunc(DateTimeUtils.TRUNC_TO_QUARTER, "2015-01-01T00:00:00", inputTS.get, zid)
        testTrunc(DateTimeUtils.TRUNC_TO_QUARTER, "2015-01-01T00:00:00", inputTS1.get, zid)
        testTrunc(DateTimeUtils.TRUNC_TO_QUARTER, "2015-04-01T00:00:00", inputTS2.get, zid)
      }
    }
  }

  test("truncTimestamp with sub-hour zone offsets") {
    // Asia/Kolkata (+05:30) and Asia/Kathmandu (+05:45) are not aligned to HOUR in UTC.
    // The fast path applies the offset as part of its arithmetic, so HOUR/DAY truncation
    // produces the correct local-aligned result without needing the slow path.
    val kolkata = getZoneId("Asia/Kolkata")
    val ts = DateTimeUtils.stringToTimestamp(
      UTF8String.fromString("2024-01-15T09:42:17.123456+05:30"), kolkata).get
    val expectedHour = DateTimeUtils.stringToTimestamp(
      UTF8String.fromString("2024-01-15T09:00:00+05:30"), kolkata).get
    assert(DateTimeUtils.truncTimestamp(ts, DateTimeUtils.TRUNC_TO_HOUR, kolkata) === expectedHour)
    val expectedDay = DateTimeUtils.stringToTimestamp(
      UTF8String.fromString("2024-01-15T00:00:00+05:30"), kolkata).get
    assert(DateTimeUtils.truncTimestamp(ts, DateTimeUtils.TRUNC_TO_DAY, kolkata) === expectedDay)

    val kathmandu = getZoneId("Asia/Kathmandu")
    val ts2 = DateTimeUtils.stringToTimestamp(
      UTF8String.fromString("2024-01-15T09:42:17.123456+05:45"), kathmandu).get
    val expectedHour2 = DateTimeUtils.stringToTimestamp(
      UTF8String.fromString("2024-01-15T09:00:00+05:45"), kathmandu).get
    assert(DateTimeUtils.truncTimestamp(
      ts2, DateTimeUtils.TRUNC_TO_HOUR, kathmandu) === expectedHour2)
  }

  test("truncTimestamp across DST transitions") {
    val la = getZoneId("America/Los_Angeles")
    // Spring-forward in LA: local 02:00-02:59 doesn't exist on 2024-03-10
    // (01:59 PST jumps to 03:00 PDT). Pick 03:30 PDT just after the transition
    // so the HOUR/DAY truncation candidate falls into the pre-transition window.
    val postSpring = DateTimeUtils.stringToTimestamp(
      UTF8String.fromString("2024-03-10T03:30:00-07:00"), la).get
    val expectedHour = DateTimeUtils.stringToTimestamp(
      UTF8String.fromString("2024-03-10T03:00:00-07:00"), la).get
    assert(DateTimeUtils.truncTimestamp(postSpring, DateTimeUtils.TRUNC_TO_HOUR, la)
      === expectedHour)
    val expectedDay = DateTimeUtils.stringToTimestamp(
      UTF8String.fromString("2024-03-10T00:00:00-08:00"), la).get
    assert(DateTimeUtils.truncTimestamp(postSpring, DateTimeUtils.TRUNC_TO_DAY, la)
      === expectedDay)

    // Fall-back in LA: 2024-11-03 01:30 occurs twice. Truncation to HOUR/DAY should
    // produce the same wall-clock boundary as the slow path regardless.
    val postFall = DateTimeUtils.stringToTimestamp(
      UTF8String.fromString("2024-11-03T01:30:00-08:00"), la).get
    val expectedHour2 = DateTimeUtils.stringToTimestamp(
      UTF8String.fromString("2024-11-03T01:00:00-08:00"), la).get
    assert(DateTimeUtils.truncTimestamp(postFall, DateTimeUtils.TRUNC_TO_HOUR, la)
      === expectedHour2)
    val expectedDay2 = DateTimeUtils.stringToTimestamp(
      UTF8String.fromString("2024-11-03T00:00:00-07:00"), la).get
    assert(DateTimeUtils.truncTimestamp(postFall, DateTimeUtils.TRUNC_TO_DAY, la)
      === expectedDay2)
  }

  test("SPARK-30766/30857: truncTimestamp before the epoch in HOUR/DAY") {
    val la = getZoneId("America/Los_Angeles")
    val ts1 = DateTimeUtils.stringToTimestamp(
      UTF8String.fromString("1960-02-11T00:01:02.123"), la).get
    val expectedHour1 = DateTimeUtils.stringToTimestamp(
      UTF8String.fromString("1960-02-11T00:00:00"), la).get
    assert(DateTimeUtils.truncTimestamp(ts1, DateTimeUtils.TRUNC_TO_HOUR, la) === expectedHour1)
    val expectedDay1 = DateTimeUtils.stringToTimestamp(
      UTF8String.fromString("1960-02-11T00:00:00"), la).get
    assert(DateTimeUtils.truncTimestamp(ts1, DateTimeUtils.TRUNC_TO_DAY, la) === expectedDay1)
  }

  test("truncTimestamp at America/Sao_Paulo midnight DST gap") {
    // 2018-11-04 was the last Brazilian DST start; the offset jumped from -3
    // to -2 at exactly midnight local. The local times 00:00-00:59 on this
    // date did not exist, so DAY truncation must resolve the gap forward to
    // 01:00 BRST.
    val zone = getZoneId("America/Sao_Paulo")
    val ts = DateTimeUtils.stringToTimestamp(
      UTF8String.fromString("2018-11-04T12:00:00-02:00"), zone).get
    val expected = DateTimeUtils.stringToTimestamp(
      UTF8String.fromString("2018-11-04T01:00:00-02:00"), zone).get
    assert(DateTimeUtils.truncTimestamp(ts, DateTimeUtils.TRUNC_TO_DAY, zone) === expected)
  }

  test("SPARK-63368: truncating to DAY uses the first midnight in an overlap") {
    val zone = getZoneId("America/Havana")
    def atUtc(time: String): Long = instantToMicros(Instant.parse(s"2020-11-01T${time}:00Z"))

    // Both 04:30 and 05:30 UTC are 00:30 local time on opposite sides of the rollback.
    Seq("04:30", "05:30", "06:30").foreach { time =>
      assert(truncTimestamp(atUtc(time), TRUNC_TO_DAY, zone) === atUtc("04:00"))
    }
    assert(truncTimestamp(atUtc("05:30"), TRUNC_TO_HOUR, zone) === atUtc("05:00"))
  }

  test("SPARK-63368: truncating to DAY uses the first valid time after a gap spanning midnight") {
    // The clock jumped from 23:30 to 00:30. Shifting midnight by the full gap would
    // produce 01:00, later than the input at 00:45.
    val zone = getZoneId("America/Toronto")
    val ts = instantToMicros(Instant.parse("1919-03-31T04:45:00Z"))
    val expected = instantToMicros(Instant.parse("1919-03-31T04:30:00Z"))
    assert(truncTimestamp(ts, TRUNC_TO_DAY, zone) === expected)
  }

  test("truncTimestamp date-level units across DST boundaries") {
    val la = getZoneId("America/Los_Angeles")
    // YEAR / QUARTER truncation of an instant in March (post-spring-forward) crosses
    // the DST boundary: Jan 1 is in PST, March is in PDT, so the offset at the
    // candidate (Jan 1 wall-clock) differs from the offset at the original. The fast
    // path falls back to the slow path, which resolves Jan 1 00:00 in PST.
    val mar = DateTimeUtils.stringToTimestamp(
      UTF8String.fromString("2024-03-15T12:00:00-07:00"), la).get
    val expectedYear = DateTimeUtils.stringToTimestamp(
      UTF8String.fromString("2024-01-01T00:00:00-08:00"), la).get
    assert(DateTimeUtils.truncTimestamp(mar, DateTimeUtils.TRUNC_TO_YEAR, la) === expectedYear)
    val expectedQuarter = DateTimeUtils.stringToTimestamp(
      UTF8String.fromString("2024-01-01T00:00:00-08:00"), la).get
    assert(
      DateTimeUtils.truncTimestamp(mar, DateTimeUtils.TRUNC_TO_QUARTER, la) === expectedQuarter)
    // MONTH where original and candidate are both in PDT: April fully in DST, no cross.
    val apr = DateTimeUtils.stringToTimestamp(
      UTF8String.fromString("2024-04-15T12:00:00-07:00"), la).get
    val expectedMonth = DateTimeUtils.stringToTimestamp(
      UTF8String.fromString("2024-04-01T00:00:00-07:00"), la).get
    assert(DateTimeUtils.truncTimestamp(apr, DateTimeUtils.TRUNC_TO_MONTH, la) === expectedMonth)
  }

  test("truncTimestamp at Pacific/Apia after the 2011 calendar shift") {
    // Pacific/Apia jumped from UTC-11 to UTC+13 on 2011-12-30, skipping the
    // local date Dec 30 entirely. Verify that DAY truncation at a clean,
    // post-transition, no-DST instant (June 2012, austral winter, +13)
    // resolves to local midnight.
    val zone = getZoneId("Pacific/Apia")
    val ts = DateTimeUtils.stringToTimestamp(
      UTF8String.fromString("2012-06-15T13:00:00+13:00"), zone).get
    val expected = DateTimeUtils.stringToTimestamp(
      UTF8String.fromString("2012-06-15T00:00:00+13:00"), zone).get
    assert(DateTimeUtils.truncTimestamp(ts, DateTimeUtils.TRUNC_TO_DAY, zone) === expected)
  }

  test("SPARK-51554: time truncation using timeTrunc") {
    // 01:02:03.400500600
    val input = localTimeToNanos(LocalTime.of(1, 2, 3, 400500600))
    // Truncate the minutes, seconds, and fractions of seconds. Result is: 01:00:00.
    assert(DateTimeUtils.timeTrunc(UTF8String.fromString("HOUR"), input) === 3600000000000L)
    // Truncate the seconds and fractions of seconds. Result is: 01:02:00.
    assert(DateTimeUtils.timeTrunc(UTF8String.fromString("MINUTE"), input) === 3720000000000L)
    // Truncate the fractions of seconds. Result is: 01:02:03.
    assert(DateTimeUtils.timeTrunc(UTF8String.fromString("SECOND"), input) === 3723000000000L)
    // Truncate the milliseconds. Result is: 01:02:03.400.
    assert(DateTimeUtils.timeTrunc(UTF8String.fromString("MILLISECOND"), input) === 3723400000000L)
    // Truncate the microseconds. Result is: 01:02:03.400500.
    assert(DateTimeUtils.timeTrunc(UTF8String.fromString("MICROSECOND"), input) === 3723400500000L)

    // 00:00:00
    val midnight = localTimeToNanos(LocalTime.MIDNIGHT)
    // Midnight time remains the same for any truncation.
    assert(DateTimeUtils.timeTrunc(UTF8String.fromString("HOUR"), midnight) === 0)
    assert(DateTimeUtils.timeTrunc(UTF8String.fromString("MINUTE"), midnight) === 0)
    assert(DateTimeUtils.timeTrunc(UTF8String.fromString("SECOND"), midnight) === 0)
    assert(DateTimeUtils.timeTrunc(UTF8String.fromString("MILLISECOND"), midnight) === 0)
    assert(DateTimeUtils.timeTrunc(UTF8String.fromString("MICROSECOND"), midnight) === 0)

    // Unsupported truncation levels.
    Seq("DAY", "WEEK", "MONTH", "QUARTER", "YEAR", "INVALID", "ABC", "XYZ", "MS", " ", "").
        map(UTF8String.fromString).foreach { level =>
      intercept[IllegalArgumentException] {
        DateTimeUtils.timeTrunc(level, input)
        DateTimeUtils.timeTrunc(level, midnight)
      }
    }
    // Null truncation level is not allowed.
    intercept[AssertionError] {
      DateTimeUtils.timeTrunc(null, input)
    }
  }

  test("SPARK-35664: microseconds to LocalDateTime") {
    assert(microsToLocalDateTime(0) == LocalDateTime.parse("1970-01-01T00:00:00"))
    assert(microsToLocalDateTime(100) == LocalDateTime.parse("1970-01-01T00:00:00.0001"))
    assert(microsToLocalDateTime(100000000) == LocalDateTime.parse("1970-01-01T00:01:40"))
    assert(microsToLocalDateTime(100000000000L) == LocalDateTime.parse("1970-01-02T03:46:40"))
    assert(microsToLocalDateTime(253402300799999999L) ==
      LocalDateTime.parse("9999-12-31T23:59:59.999999"))
    assert(microsToLocalDateTime(Long.MinValue) ==
      LocalDateTime.parse("-290308-12-21T19:59:05.224192"))
    assert(microsToLocalDateTime(Long.MaxValue) ==
      LocalDateTime.parse("+294247-01-10T04:00:54.775807"))
  }

  test("SPARK-35664: LocalDateTime to microseconds") {
    assert(DateTimeUtils.localDateTimeToMicros(LocalDateTime.parse("1970-01-01T00:00:00")) == 0)
    assert(
      DateTimeUtils.localDateTimeToMicros(LocalDateTime.parse("1970-01-01T00:00:00.0001")) == 100)
    assert(
      DateTimeUtils.localDateTimeToMicros(LocalDateTime.parse("1970-01-01T00:01:40")) == 100000000)
    assert(DateTimeUtils.localDateTimeToMicros(LocalDateTime.parse("1970-01-02T03:46:40")) ==
      100000000000L)
    assert(DateTimeUtils.localDateTimeToMicros(LocalDateTime.parse("9999-12-31T23:59:59.999999"))
      == 253402300799999999L)
    assert(DateTimeUtils.localDateTimeToMicros(LocalDateTime.parse("-1000-12-31T23:59:59.999999"))
      == -93692592000000001L)
    Seq(LocalDateTime.MIN, LocalDateTime.MAX).foreach { dt =>
      val msg = intercept[ArithmeticException] {
        DateTimeUtils.localDateTimeToMicros(dt)
      }.getMessage
      assert(msg == null || msg.contains("overflow"))
    }
  }

  test("daysToMicros and microsToDays") {
    val input = date(2015, 12, 31, 16, zid = LA)
    assert(microsToDays(input, LA) === 16800)
    assert(microsToDays(input, UTC) === 16801)
    assert(microsToDays(-1 * MILLIS_PER_DAY + 1, UTC) == -1)

    var expected = date(2015, 12, 31, zid = LA)
    assert(daysToMicros(16800, LA) === expected)

    expected = date(2015, 12, 31, zid = UTC)
    assert(daysToMicros(16800, UTC) === expected)

    // There are some days are skipped entirely in some timezone, skip them here.
    // JDK-8274407 and its backport commits renamed 'Pacific/Enderbury' to 'Pacific/Kanton'
    // in Java 8u311, 11.0.14, and 17.0.2
    val skipped_days = Map[String, Set[Int]](
      "Kwajalein" -> Set(8632, 8633, 8634),
      "Pacific/Apia" -> Set(15338),
      "Pacific/Enderbury" -> Set(9130, 9131),
      "Pacific/Fakaofo" -> Set(15338),
      "Pacific/Kiritimati" -> Set(9130, 9131),
      "Pacific/Kanton" -> Set(9130, 9131),
      "Pacific/Kwajalein" -> Set(8632, 8633, 8634),
      MIT.getId -> Set(15338))
    for (zid <- ALL_TIMEZONES) {
      val skipped = skipped_days.getOrElse(zid.getId, Set.empty)
      val testingData = Seq(-20000, 20000) ++
        (1 to 1000).map(_ => (math.random() * 40000 - 20000).toInt)
      testingData.foreach { d =>
        if (!skipped.contains(d)) {
          assert(microsToDays(daysToMicros(d, zid), zid) === d,
            s"Round trip of $d did not work in tz ${zid.getId}")
        }
      }
    }
  }

  test("microsToMillis") {
    assert(DateTimeUtils.microsToMillis(-9223372036844776001L) === -9223372036844777L)
    assert(DateTimeUtils.microsToMillis(-157700927876544L) === -157700927877L)
  }

  test("daysToMicros: ZoneOffset.UTC fast path matches the generic zone path") {
    // The UTC fast path returns `days * MICROS_PER_DAY` directly; assert it agrees with the
    // `LocalDate -> ZonedDateTime -> Instant` path used for any other zone whose offset is 0
    // (e.g. `Etc/GMT`). Covers zero, positive, negative, and values bounded by the largest
    // `days` for which `days * MICROS_PER_DAY` does not overflow `Long`.
    val maxSafeDays = (Long.MaxValue / MICROS_PER_DAY).toInt
    val cases = Seq(0, 1, -1, 365, -365, 16800, -16800, 1_000_000, -1_000_000,
      maxSafeDays, -maxSafeDays)
    val gmt = ZoneId.of("Etc/GMT")
    cases.foreach { d =>
      assert(daysToMicros(d, ZoneOffset.UTC) === daysToMicros(d, gmt),
        s"UTC fast path diverged from Etc/GMT path at days=$d")
      assert(daysToMicros(d, ZoneOffset.UTC) === d.toLong * MICROS_PER_DAY,
        s"UTC fast path != days * MICROS_PER_DAY at days=$d")
    }

    // Overflow: any `days` past `maxSafeDays` overflows `Long` and must throw rather than
    // silently wrap.
    intercept[ArithmeticException] {
      daysToMicros(maxSafeDays + 1, ZoneOffset.UTC)
    }
    intercept[ArithmeticException] {
      daysToMicros(-maxSafeDays - 1, ZoneOffset.UTC)
    }
  }

  test("SPARK-29012: special timestamp values") {
    testSpecialDatetimeValues { zoneId =>
      val tolerance = TimeUnit.SECONDS.toMicros(30)

      assert(convertSpecialTimestamp("Epoch", zoneId).get === 0)
      val now = instantToMicros(Instant.now())
      convertSpecialTimestamp("NOW", zoneId).get should be(now +- tolerance)
      assert(convertSpecialTimestamp("now UTC", zoneId) === None)
      val localToday = LocalDateTime.now(zoneId)
        .`with`(LocalTime.MIDNIGHT)
        .atZone(zoneId)
      val yesterday = instantToMicros(localToday.minusDays(1).toInstant)
      convertSpecialTimestamp(" Yesterday", zoneId).get should be(yesterday +- tolerance)
      val today = instantToMicros(localToday.toInstant)
      convertSpecialTimestamp("Today ", zoneId).get should be(today +- tolerance)
      val tomorrow = instantToMicros(localToday.plusDays(1).toInstant)
      convertSpecialTimestamp(" tomorrow CET ", zoneId).get should be(tomorrow +- tolerance)
    }
  }

  test("SPARK-35979: special timestamp without time zone values") {
    val tolerance = TimeUnit.SECONDS.toMicros(30)

    testSpecialDatetimeValues { zoneId =>
      assert(convertSpecialTimestampNTZ("Epoch", zoneId).get === 0)
      val now = DateTimeUtils.localDateTimeToMicros(LocalDateTime.now(zoneId))
      convertSpecialTimestampNTZ("NOW", zoneId).get should be(now +- tolerance)
      val localToday = LocalDateTime.now(zoneId).`with`(LocalTime.MIDNIGHT)
      val yesterday = DateTimeUtils.localDateTimeToMicros(localToday.minusDays(1))
      convertSpecialTimestampNTZ(" Yesterday", zoneId).get should be(yesterday)
      val today = DateTimeUtils.localDateTimeToMicros(localToday)
      convertSpecialTimestampNTZ("Today ", zoneId).get should be(today)
      val tomorrow = DateTimeUtils.localDateTimeToMicros(localToday.plusDays(1))
      convertSpecialTimestampNTZ(" tomorrow ", zoneId).get should be(tomorrow)
    }
  }

  test("SPARK-61538: special nanosecond timestamp values") {
    val tolerance = TimeUnit.SECONDS.toMicros(30)

    testSpecialDatetimeValues { zoneId =>
      Seq(7, 8, 9).foreach { p =>
        // Midnight-based values equal the micro result with no sub-micro digits.
        Seq("Epoch", " Yesterday", "Today ", " tomorrow CET ").foreach { s =>
          assert(convertSpecialTimestampLTZNanos(s, zoneId, p) ===
            convertSpecialTimestamp(s, zoneId).map(TimestampNanosVal.fromParts(_, 0)))
          assert(convertSpecialTimestampNTZNanos(s, zoneId, p) ===
            convertSpecialTimestampNTZ(s, zoneId).map(TimestampNanosVal.fromParts(_, 0)))
        }
        val step = math.pow(10, 9 - p).toInt
        Seq(
          convertSpecialTimestampLTZNanos("NOW", zoneId, p) -> instantToMicros(Instant.now()),
          convertSpecialTimestampNTZNanos("NOW", zoneId, p) ->
            DateTimeUtils.localDateTimeToMicros(LocalDateTime.now(zoneId))).foreach {
          case (v, now) =>
            v.get.epochMicros should be(now +- tolerance)
            assert(v.get.nanosWithinMicro % step === 0)
        }
        Seq("now UTC", "2020-01-01", "epochs").foreach { s =>
          assert(convertSpecialTimestampLTZNanos(s, zoneId, p) === None)
          assert(convertSpecialTimestampNTZNanos(s, zoneId, p) === None)
        }
      }
    }
  }

  test("SPARK-28141: special date values") {
    testSpecialDatetimeValues { zoneId =>
      assert(convertSpecialDate("epoch", zoneId).get === 0)
      val today = localDateToDays(LocalDate.now(zoneId))
      assert(convertSpecialDate("YESTERDAY", zoneId).get === today - 1)
      assert(convertSpecialDate(" Now ", zoneId).get === today)
      assert(convertSpecialDate("now UTC", zoneId) === None) // "now" does not accept time zones
      assert(convertSpecialDate("today", zoneId).get === today)
      assert(convertSpecialDate("tomorrow CET ", zoneId).get === today + 1)
    }
  }

  test("SPARK-60032: 'epoch' and time-only strings") {
    Seq("epoch", " Epoch ", "EPOCH UTC").foreach { s =>
      assert(isEpochSpecialValue(s), s)
    }
    Seq("now", "today", "2020-01-01", "12:00:00", "", "abc").foreach { s =>
      assert(!isEpochSpecialValue(s), s)
    }
    Seq("12:00:00", " 23:59:59.999999 ", "T12:00", "12:00:00 UTC").foreach { s =>
      assert(isTimeOnlyTimestamp(UTF8String.fromString(s)), s)
    }
    Seq("2020-01-01 12:00:00", "2020-01-01", "now", "", "abc", "24:00:00", "23:59:60",
      "12:60").foreach { s =>
      assert(!isTimeOnlyTimestamp(UTF8String.fromString(s)), s)
    }
  }

  test("parsing day of week") {
    assert(getDayOfWeekFromString(UTF8String.fromString("THU")) == 0)
    assert(getDayOfWeekFromString(UTF8String.fromString("MONDAY")) == 4)
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        getDayOfWeekFromString(UTF8String.fromString("xx"))
      },
      condition = "ILLEGAL_DAY_OF_WEEK",
      parameters = Map("string" -> "xx"))
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        getDayOfWeekFromString(UTF8String.fromString("\"quote"))
      },
      condition = "ILLEGAL_DAY_OF_WEEK",
      parameters = Map("string" -> "\"quote"))
  }

  test("SPARK-60929: getNextDateForDayOfWeek near the DATE range bounds") {
    val min = Int.MinValue // -5877641-06-23, a Tuesday
    val max = Int.MaxValue // +5881580-07-11, a Friday
    def nextDay(startDay: Int, dayOfWeek: String): Int =
      getNextDateForDayOfWeek(startDay, getDayOfWeekFromString(UTF8String.fromString(dayOfWeek)))
    // The right weekday: `dayOfWeek - 1 - startDay` used to wrap.
    assert(nextDay(min, "MO") === min + 6)
    assert(nextDay(min, "FR") === min + 3)
    assert(nextDay(min, "TU") === min + 7)
    (min to min + 10).foreach { startDay =>
      (0 to 6).foreach { dayOfWeek =>
        val result = getNextDateForDayOfWeek(startDay, dayOfWeek)
        assert(result > startDay && result <= startDay + 7)
        assert(Math.floorMod(result, 7) === dayOfWeek)
      }
    }
    // The largest results that fit.
    assert(nextDay(max - 7, "FR") === max)
    assert(nextDay(max - 6, "FR") === max)
    assert(nextDay(max - 1, "FR") === max)
    // Later than the maximum DATE.
    Seq(
      (max - 6, "SA", "SATURDAY", "+5881580-07-05"),
      (max, "MO", "MONDAY", "+5881580-07-11"),
      (max, "FR", "FRIDAY", "+5881580-07-11")).foreach { case (startDay, dow, name, date) =>
      checkError(
        exception = intercept[SparkArithmeticException](nextDay(startDay, dow)),
        condition = "DATETIME_OVERFLOW",
        parameters = Map("operation" -> s"find the next $name after DATE '$date'"))
    }
  }

  test("SPARK-60929: getLastDayOfMonth near the DATE range bounds") {
    // -5877641-06-23 -> -5877641-06-30
    assert(getLastDayOfMonth(Int.MinValue) === Int.MinValue + 7)
    // +5881580-06-30 is the largest result that fits.
    assert(getLastDayOfMonth(Int.MaxValue - 11) === Int.MaxValue - 11)
    // +5881580-07-01 .. +5881580-07-11: +5881580-07-31 is later than the maximum DATE.
    (Int.MaxValue - 10 to Int.MaxValue).foreach { days =>
      val date = f"+5881580-07-${days - (Int.MaxValue - 11)}%02d"
      checkError(
        exception = intercept[SparkArithmeticException](getLastDayOfMonth(days)),
        condition = "DATETIME_OVERFLOW",
        parameters = Map("operation" -> s"find the last day of the month of DATE '$date'"))
    }
  }

  test("SPARK-60929: truncDate near the minimum DATE") {
    val min = Int.MinValue // -5877641-06-23, a Tuesday
    def assertOverflow(days: Int, level: Int, unit: String): Unit = {
      checkError(
        exception = intercept[SparkArithmeticException](truncDate(days, level)),
        condition = "DATETIME_OVERFLOW",
        parameters = Map("operation" -> s"truncate DATE '${daysToLocalDate(days)}' to $unit"))
    }
    // WEEK: min + 6 (-5877641-06-29) is the first Monday of the DATE range.
    (min to min + 5).foreach(assertOverflow(_, TRUNC_TO_WEEK, "WEEK"))
    (min + 6 to min + 12).foreach(d => assert(truncDate(d, TRUNC_TO_WEEK) === min + 6))
    // MONTH and QUARTER: min + 8 is -5877641-07-01.
    (min to min + 7).foreach { d =>
      assertOverflow(d, TRUNC_TO_MONTH, "MONTH")
      assertOverflow(d, TRUNC_TO_QUARTER, "QUARTER")
    }
    (min + 8 to min + 38).foreach(d => assert(truncDate(d, TRUNC_TO_MONTH) === min + 8))
    (min + 8 to min + 99).foreach(d => assert(truncDate(d, TRUNC_TO_QUARTER) === min + 8))
    // YEAR: every date of year -5877641.
    val nextYear = LocalDate.of(-5877640, 1, 1)
    val nextYearDays = localDateToDays(nextYear)
    (min until nextYearDays).foreach(assertOverflow(_, TRUNC_TO_YEAR, "YEAR"))
    (nextYearDays until nextYearDays + nextYear.lengthOfYear).foreach { d =>
      assert(truncDate(d, TRUNC_TO_YEAR) === nextYearDays)
    }
  }

  test("SPARK-34761: timestamp add day-time interval") {
    // transit from Pacific Standard Time to Pacific Daylight Time
    assert(timestampAddDayTime(
      // 2019-3-9 is the end of Pacific Standard Time
      date(2019, 3, 9, 12, 0, 0, 123000, LA),
      MICROS_PER_DAY, LA) ===
      // 2019-3-10 is the start of Pacific Daylight Time
      date(2019, 3, 10, 12, 0, 0, 123000, LA))
    // just normal days
    outstandingZoneIds.foreach { zid =>
      assert(timestampAddDayTime(
        date(2021, 3, 18, 19, 44, 1, 100000, zid), 0, zid) ===
        date(2021, 3, 18, 19, 44, 1, 100000, zid))
      assert(timestampAddDayTime(
        date(2021, 1, 19, 0, 0, 0, 0, zid), -18 * MICROS_PER_DAY, zid) ===
        date(2021, 1, 1, 0, 0, 0, 0, zid))
      assert(timestampAddDayTime(
        date(2021, 3, 18, 19, 44, 1, 999999, zid), 10 * MICROS_PER_MINUTE, zid) ===
        date(2021, 3, 18, 19, 54, 1, 999999, zid))
      assert(timestampAddDayTime(
        date(2021, 3, 18, 19, 44, 1, 1, zid), -MICROS_PER_DAY - 1, zid) ===
        date(2021, 3, 17, 19, 44, 1, 0, zid))
      assert(timestampAddDayTime(
        date(2019, 5, 9, 12, 0, 0, 123456, zid), 2 * MICROS_PER_DAY + 1, zid) ===
        date(2019, 5, 11, 12, 0, 0, 123457, zid))
    }
    // transit from Pacific Daylight Time to Pacific Standard Time
    assert(timestampAddDayTime(
      // 2019-11-2 is the end of Pacific Daylight Time
      date(2019, 11, 2, 12, 0, 0, 123000, LA),
      MICROS_PER_DAY, LA) ===
      // 2019-11-3 is the start of Pacific Standard Time
      date(2019, 11, 3, 12, 0, 0, 123000, LA))
  }

  test("SPARK-57501: timestamp nanos add day-time interval preserves nanosWithinMicro") {
    def nanos(epochMicros: Long, nanosWithinMicro: Int): TimestampNanosVal =
      TimestampNanosVal.fromParts(epochMicros, nanosWithinMicro.toShort)
    // The operand types only render the overflow error.
    val ltz = TimestampLTZNanosType(9)
    val dayTimeType = DayTimeIntervalType()

    // The epoch-micros part follows the micro `timestampAddDayTime` (including the transition from
    // Pacific Standard to Pacific Daylight Time) while the sub-microsecond remainder is carried
    // through unchanged.
    assert(timestampNanosAddDayTime(
      nanos(date(2019, 3, 9, 12, 0, 0, 123000, LA), 789), MICROS_PER_DAY, LA, ltz, dayTimeType) ===
      nanos(date(2019, 3, 10, 12, 0, 0, 123000, LA), 789))

    outstandingZoneIds.foreach { zid =>
      // The sub-microsecond remainder is preserved for the boundary values 0, 1 and 999.
      Seq(0, 1, 999).foreach { rem =>
        // Zero interval is a no-op on both the epoch-micros and the remainder.
        assert(timestampNanosAddDayTime(
          nanos(date(2021, 3, 18, 19, 44, 1, 100000, zid), rem), 0, zid, ltz, dayTimeType) ===
          nanos(date(2021, 3, 18, 19, 44, 1, 100000, zid), rem))
        // Subtracting whole days shifts only the epoch-micros part.
        assert(timestampNanosAddDayTime(
          nanos(date(2021, 1, 19, 0, 0, 0, 0, zid), rem), -18 * MICROS_PER_DAY, zid,
          ltz, dayTimeType) ===
          nanos(date(2021, 1, 1, 0, 0, 0, 0, zid), rem))
        // A +1 microsecond carry from the day-time interval only moves epochMicros
        // (123456 -> 123457), never the remainder.
        assert(timestampNanosAddDayTime(
          nanos(date(2019, 5, 9, 12, 0, 0, 123456, zid), rem), 2 * MICROS_PER_DAY + 1, zid,
          ltz, dayTimeType) ===
          nanos(date(2019, 5, 11, 12, 0, 0, 123457, zid), rem))
        // Pre-epoch (negative epochMicros) value.
        assert(timestampNanosAddDayTime(
          nanos(date(1960, 1, 2, 3, 4, 5, 123456, zid), rem), MICROS_PER_DAY, zid,
          ltz, dayTimeType) ===
          nanos(date(1960, 1, 3, 3, 4, 5, 123456, zid), rem))
      }
    }

    // Consistency with the micro helper: epochMicros matches `timestampAddDayTime` exactly and the
    // remainder is independent of the interval amount.
    outstandingZoneIds.foreach { zid =>
      val start = nanos(date(2020, 1, 2, 3, 4, 5, 123456, zid), 789)
      val dayTime = 3 * MICROS_PER_HOUR + 7
      val result = timestampNanosAddDayTime(start, dayTime, zid, ltz, dayTimeType)
      assert(result.epochMicros === timestampAddDayTime(start.epochMicros, dayTime, zid))
      assert(result.nanosWithinMicro === start.nanosWithinMicro)
    }
  }

  test("SPARK-57825: timestamp nanos add year-month interval preserves nanosWithinMicro") {
    def nanos(epochMicros: Long, nanosWithinMicro: Int): TimestampNanosVal =
      TimestampNanosVal.fromParts(epochMicros, nanosWithinMicro.toShort)
    // The operand types only render the overflow error.
    val ltz = TimestampLTZNanosType(9)
    val yearMonthType = YearMonthIntervalType()

    // The epoch-micros part follows the micro `timestampAddMonths` (including the Jan-31 -> Feb-29
    // day clamp in a leap year) while the sub-microsecond remainder is carried through unchanged.
    assert(timestampNanosAddMonths(
      nanos(date(2020, 1, 31, 12, 0, 0, 123000, LA), 789), 1, LA, ltz, yearMonthType) ===
      nanos(date(2020, 2, 29, 12, 0, 0, 123000, LA), 789))

    outstandingZoneIds.foreach { zid =>
      // The sub-microsecond remainder is preserved for the boundary values 0, 1 and 999.
      Seq(0, 1, 999).foreach { rem =>
        // Zero interval is a no-op on both the epoch-micros and the remainder.
        assert(timestampNanosAddMonths(
          nanos(date(2021, 3, 18, 19, 44, 1, 123456, zid), rem), 0, zid, ltz, yearMonthType) ===
          nanos(date(2021, 3, 18, 19, 44, 1, 123456, zid), rem))
        // Adding whole years/months shifts only the month field, never the fraction.
        assert(timestampNanosAddMonths(
          nanos(date(2020, 1, 2, 3, 4, 5, 123456, zid), rem), 14, zid, ltz, yearMonthType) ===
          nanos(date(2021, 3, 2, 3, 4, 5, 123456, zid), rem))
        // Subtracting months is symmetric.
        assert(timestampNanosAddMonths(
          nanos(date(2020, 1, 2, 3, 4, 5, 123456, zid), rem), -1, zid, ltz, yearMonthType) ===
          nanos(date(2019, 12, 2, 3, 4, 5, 123456, zid), rem))
        // Pre-epoch (negative epochMicros) value.
        assert(timestampNanosAddMonths(
          nanos(date(1960, 1, 2, 3, 4, 5, 123456, zid), rem), 1, zid, ltz, yearMonthType) ===
          nanos(date(1960, 2, 2, 3, 4, 5, 123456, zid), rem))
      }
    }

    // Consistency with the micro helper: epochMicros matches `timestampAddMonths` exactly and the
    // remainder is independent of the interval amount.
    outstandingZoneIds.foreach { zid =>
      val start = nanos(date(2020, 1, 2, 3, 4, 5, 123456, zid), 789)
      val months = 15
      val result = timestampNanosAddMonths(start, months, zid, ltz, yearMonthType)
      assert(result.epochMicros === timestampAddMonths(start.epochMicros, months, zid))
      assert(result.nanosWithinMicro === start.nanosWithinMicro)
    }
  }

  test("SPARK-57838: timestamp nanos add interval at the range boundaries") {
    val ntz = TimestampNTZNanosType(9)
    val dayTimeType = DayTimeIntervalType()
    val yearMonthType = YearMonthIntervalType()
    val max = nanosVal(Long.MaxValue, 999)
    val min = nanosVal(Long.MinValue, 0)

    // Crossing 9999-12-31 or 0001-01-01 is not an error, as for the microsecond types.
    val maxCalendar = nanosVal(date(9999, 12, 31, 23, 59, 59, 999999, UTC), 999)
    assert(timestampNanosAddDayTime(maxCalendar, MICROS_PER_DAY, UTC, ntz, dayTimeType) ===
      nanosVal(date(10000, 1, 1, 23, 59, 59, 999999, UTC), 999))
    assert(timestampNanosAddMonths(maxCalendar, 1, UTC, ntz, yearMonthType) ===
      nanosVal(date(10000, 1, 31, 23, 59, 59, 999999, UTC), 999))
    assert(timestampNanosAddDayTime(
      nanosVal(date(1, 1, 1, 0, 0, 0, 0, UTC), 1), -1, UTC, ntz, dayTimeType) ===
      nanosVal(date(0, 12, 31, 23, 59, 59, 999999, UTC), 1))
    // The epoch-microsecond limits themselves are reachable.
    assert(timestampNanosAddDayTime(
      nanosVal(Long.MaxValue - MICROS_PER_DAY, 999), MICROS_PER_DAY, UTC, ntz, dayTimeType) === max)
    assert(timestampNanosAddDayTime(
      nanosVal(Long.MinValue + 1, 0), -1, UTC, ntz, dayTimeType) === min)

    // Past them the addition raises DATETIME_OVERFLOW instead of a raw ArithmeticException, with
    // the operands rendered as SQL literals of their own types.
    withSQLConf(SqlApiConf.SESSION_LOCAL_TIMEZONE_KEY -> LA.getId) {
      Seq(
        (() => timestampNanosAddDayTime(max, 1, UTC, ntz, dayTimeType),
          "add INTERVAL '0 00:00:00.000001' DAY TO SECOND to " +
            "TIMESTAMP_NTZ '+294247-01-10 04:00:54.775807999'"),
        (() => timestampNanosAddDayTime(
          min, -MICROS_PER_DAY, UTC, TimestampNTZNanosType(7), DayTimeIntervalType(DAY)),
          "add INTERVAL '-1' DAY to TIMESTAMP_NTZ '-290308-12-21 19:59:05.2241920'"),
        (() => timestampNanosAddMonths(
          max, 1, UTC, ntz, YearMonthIntervalType(YearMonthIntervalType.MONTH)),
          "add INTERVAL '1' MONTH to TIMESTAMP_NTZ '+294247-01-10 04:00:54.775807999'"),
        (() => timestampNanosAddMonths(min, -12, UTC, ntz, yearMonthType),
          "add INTERVAL '-1-0' YEAR TO MONTH to TIMESTAMP_NTZ '-290308-12-21 19:59:05.224192000'"),
        // TIMESTAMP_LTZ renders in the session time zone.
        (() => timestampNanosAddDayTime(
          max, MICROS_PER_DAY, LA, TimestampLTZNanosType(9), DayTimeIntervalType(HOUR)),
          "add INTERVAL '24' HOUR to TIMESTAMP_LTZ '+294247-01-09 20:00:54.775807999'")).foreach {
        case (f, operation) =>
          checkError(
            exception = intercept[SparkArithmeticException](f()),
            condition = "DATETIME_OVERFLOW",
            parameters = Map("operation" -> operation))
      }
    }
  }

  test("SPARK-57159: timestampNanosToEpochNanos packs into int64 epoch-nanoseconds") {
    def nanos(epochMicros: Long, nanosWithinMicro: Int): TimestampNanosVal =
      TimestampNanosVal.fromParts(epochMicros, nanosWithinMicro.toShort)

    // Packs (epochMicros, nanosWithinMicro) as epochMicros * 1000 + nanosWithinMicro, including the
    // sub-microsecond remainder boundaries 0 and 999.
    assert(timestampNanosToEpochNanos(nanos(0L, 0)) === 0L)
    assert(timestampNanosToEpochNanos(nanos(0L, 999)) === 999L)
    assert(timestampNanosToEpochNanos(nanos(1L, 0)) === NANOS_PER_MICROS)
    assert(timestampNanosToEpochNanos(nanos(1234567L, 7)) === 1234567L * NANOS_PER_MICROS + 7L)
    // Pre-epoch (negative epochMicros) values pack linearly too.
    assert(timestampNanosToEpochNanos(nanos(-1L, 0)) === -NANOS_PER_MICROS)
    assert(timestampNanosToEpochNanos(nanos(-1234567L, 13)) === -1234567L * NANOS_PER_MICROS + 13L)

    // Round-trips with the documented inverse (floorDiv/floorMod) that the Arrow reader uses to
    // reconstruct the pair, for positive and pre-epoch values alike.
    Seq(nanos(0L, 0), nanos(0L, 999), nanos(1234567L, 7), nanos(-1234567L, 13)).foreach { v =>
      val packed = timestampNanosToEpochNanos(v)
      assert(Math.floorDiv(packed, NANOS_PER_MICROS) === v.epochMicros)
      assert(Math.floorMod(packed, NANOS_PER_MICROS) === v.nanosWithinMicro.toLong)
    }

    // The maximum and minimum representable instants pack exactly to Long.MaxValue and
    // Long.MinValue (2262-04-11T23:47:16.854775807Z and 1677-09-21T00:12:43.145224192Z).
    assert(timestampNanosToEpochNanos(
      nanos(Long.MaxValue / NANOS_PER_MICROS, (Long.MaxValue % NANOS_PER_MICROS).toInt)) ===
      Long.MaxValue)
    assert(timestampNanosToEpochNanos(nanos(Long.MinValue / NANOS_PER_MICROS - 1, 192)) ===
      Long.MinValue)
    assert(timestampNanosToEpochNanos(nanos(Long.MinValue / NANOS_PER_MICROS - 1, 999)) ===
      Long.MinValue + 807)

    // Out-of-range values, including one nanosecond beyond either limit, raise
    // ArithmeticException (callers translate it into DATETIME_OVERFLOW).
    Seq(
      nanos(Long.MaxValue / NANOS_PER_MICROS, 808),
      nanos(Long.MaxValue / NANOS_PER_MICROS + 1, 0),
      nanos(Long.MinValue / NANOS_PER_MICROS - 1, 191),
      nanos(Long.MinValue / NANOS_PER_MICROS - 2, 999),
      nanos(Long.MaxValue, 999),
      nanos(Long.MinValue, 0)).foreach { v =>
      intercept[ArithmeticException] {
        timestampNanosToEpochNanos(v)
      }
    }
  }

  test("SPARK-57459: epochNanosToTimestampNanos unpacks int64 epoch-nanoseconds") {
    def nanos(epochMicros: Long, nanosWithinMicro: Int): TimestampNanosVal =
      TimestampNanosVal.fromParts(epochMicros, nanosWithinMicro.toShort)

    // At full (nanosecond) precision it is the exact inverse of timestampNanosToEpochNanos.
    assert(epochNanosToTimestampNanos(0L, 9) === nanos(0L, 0))
    assert(epochNanosToTimestampNanos(999L, 9) === nanos(0L, 999))
    assert(epochNanosToTimestampNanos(NANOS_PER_MICROS, 9) === nanos(1L, 0))
    assert(epochNanosToTimestampNanos(1234567L * NANOS_PER_MICROS + 7L, 9) === nanos(1234567L, 7))
    // Pre-epoch values use floor semantics, keeping nanosWithinMicro in [0, 999].
    assert(epochNanosToTimestampNanos(-1L, 9) === nanos(-1L, 999))
    assert(epochNanosToTimestampNanos(-NANOS_PER_MICROS, 9) === nanos(-1L, 0))

    // Lower precisions truncate the sub-microsecond digits.
    assert(epochNanosToTimestampNanos(123456789L, 9) === nanos(123456L, 789))
    assert(epochNanosToTimestampNanos(123456789L, 8) === nanos(123456L, 780))
    assert(epochNanosToTimestampNanos(123456789L, 7) === nanos(123456L, 700))

    // Truncation operates on the floored nanosWithinMicro, so it composes with floor semantics for
    // pre-epoch values too (-123456211 -> floor (-123457, 789) -> truncate the 789).
    assert(epochNanosToTimestampNanos(-123456211L, 9) === nanos(-123457L, 789))
    assert(epochNanosToTimestampNanos(-123456211L, 8) === nanos(-123457L, 780))
    assert(epochNanosToTimestampNanos(-123456211L, 7) === nanos(-123457L, 700))

    // The int64 extremes decode without overflow: floor keeps nanosWithinMicro in [0, 999].
    assert(epochNanosToTimestampNanos(Long.MaxValue, 9) === nanos(9223372036854775L, 807))
    assert(epochNanosToTimestampNanos(Long.MinValue, 9) === nanos(-9223372036854776L, 192))

    // Round-trips with timestampNanosToEpochNanos at full precision, including both int64 extremes.
    Seq(
      0L, 999L, 1234567L * NANOS_PER_MICROS + 7L, -1234567L * NANOS_PER_MICROS + 13L,
      Long.MaxValue, Long.MinValue, Long.MinValue + 807).foreach { epochNanos =>
      assert(timestampNanosToEpochNanos(epochNanosToTimestampNanos(epochNanos, 9)) === epochNanos)
    }

    // Precision outside [7, 9] is an internal-only contract violation and fails loudly.
    checkError(
      exception = intercept[SparkException] {
        epochNanosToTimestampNanos(123456789L, 6)
      },
      condition = "INTERNAL_ERROR",
      parameters = Map("message" -> "Fractional second precision 6 is out of range [7, 9]."))
  }

  test("SPARK-34903: subtract timestamps") {
    DateTimeTestUtils.outstandingZoneIds.foreach { zid =>
      Seq(
        // 1000-02-29 exists in Julian calendar because 1000 is a leap year
        (LocalDateTime.of(1000, 2, 28, 1, 2, 3, 456789000),
          LocalDateTime.of(1000, 3, 1, 1, 2, 3, 456789000)) -> TimeUnit.DAYS.toMicros(1),
        // The range 1582-10-04 .. 1582-10-15 doesn't exist in Julian calendar
        (LocalDateTime.of(1582, 10, 4, 23, 59, 59, 999999000),
          LocalDateTime.of(1582, 10, 15, 23, 59, 59, 999999000)) -> TimeUnit.DAYS.toMicros(11),
        // America/Los_Angeles -08:00 zone offset
        (LocalDateTime.of(1883, 11, 20, 0, 0, 0, 123456000),
          // America/Los_Angeles -08:00 zone offset
          LocalDateTime.of(1883, 11, 10, 0, 0, 0)) -> (TimeUnit.DAYS.toMicros(-10) - 123456),
        // No difference between Proleptic Gregorian and Julian calendars after 1900-01-01
        (LocalDateTime.of(1900, 1, 1, 0, 0, 0, 1000),
          LocalDateTime.of(1899, 12, 31, 23, 59, 59, 999999000)) -> -2,
        // The 'Asia/Hong_Kong' time zone switched from 'Japan Standard Time' (JST = UTC+9)
        // to 'Hong Kong Time' (HKT = UTC+8). After Sunday, 18 November, 1945 01:59:59 AM,
        // clocks were moved backward to become Sunday, 18 November, 1945 01:00:00 AM.
        // In this way, the overlap happened w/o Daylight Saving Time.
        (LocalDateTime.of(1945, 11, 18, 0, 30, 30),
          LocalDateTime.of(1945, 11, 18, 1, 30, 30)) -> TimeUnit.HOURS.toMicros(1),
        (LocalDateTime.of(1945, 11, 18, 2, 0, 0),
          LocalDateTime.of(1945, 11, 18, 1, 0, 0)) -> TimeUnit.HOURS.toMicros(-1),
        // The epoch has zero offset in microseconds
        (LocalDateTime.of(1970, 1, 1, 0, 0, 0), LocalDateTime.of(1970, 1, 1, 0, 0, 0)) -> 0,
        // 2020 is a leap year
        (LocalDateTime.of(2020, 2, 29, 0, 0, 0),
          LocalDateTime.of(2021, 3, 1, 0, 0, 0)) -> TimeUnit.DAYS.toMicros(366),
        // Daylight saving in America/Los_Angeles: from winter to summer time
        (LocalDateTime.of(2021, 3, 14, 1, 0, 0), LocalDateTime.of(2021, 3, 14, 3, 0, 0)) ->
          TimeUnit.HOURS.toMicros(2)
      ).foreach { case ((start, end), expected) =>
        val startMicros = DateTimeTestUtils.localDateTimeToMicros(start, zid)
        val endMicros = DateTimeTestUtils.localDateTimeToMicros(end, zid)
        val result = subtractTimestamps(endMicros, startMicros, zid)
        assert(result === expected)
      }
    }
  }

  test("SPARK-35679: instantToMicros should be able to return microseconds of Long.MinValue") {
    assert(instantToMicros(microsToInstant(Long.MaxValue)) === Long.MaxValue)
    assert(instantToMicros(microsToInstant(Long.MinValue)) === Long.MinValue)
  }

  test("SPARK-37552: convert a timestamp_ntz from a source time zone to target one") {
    Seq(
      ("1970-01-01T00:00:00", "UTC") -> ("1969-12-31T16:00:00", "America/Los_Angeles"),
      ("2021-12-05T22:00:00", "Europe/Moscow") -> ("2021-12-06T00:00:00", "Asia/Yekaterinburg"),
      ("2021-12-06T00:01:02.123456", "Asia/Yekaterinburg") ->
        ("2021-12-05T20:01:02.123456", "Europe/Brussels"),
      // 7 Nov 2021 is the DST day in the America/Los_Angeles time zone
      // Sunday, 7 November 2021, 02:00:00 clocks were turned backward 1 hour to
      // Sunday, 7 November 2021, 01:00:00 local standard time instead.
      ("2021-11-07T09:00:00", "Europe/Brussels") -> ("2021-11-07T01:00:00", "America/Los_Angeles"),
      ("2021-11-07T10:00:00", "Europe/Brussels") -> ("2021-11-07T01:00:00", "America/Los_Angeles"),
      ("2021-11-07T11:00:00", "Europe/Brussels") -> ("2021-11-07T02:00:00", "America/Los_Angeles"),
      ("2021-11-07T00:30:00", "America/Los_Angeles") -> ("2021-11-07T08:30:00", "Europe/Brussels"),
      ("2021-11-07T01:30:00", "America/Los_Angeles") -> ("2021-11-07T09:30:00", "Europe/Brussels"),
      ("2021-11-07T02:30:00", "America/Los_Angeles") -> ("2021-11-07T11:30:00", "Europe/Brussels")
    ).foreach { case ((inputTs, sourceTz), (expectedTs, targetTz)) =>
      val micros = DateTimeUtils.localDateTimeToMicros(LocalDateTime.parse(inputTs))
      val result = DateTimeUtils.convertTimestampNtzToAnotherTz(sourceTz, targetTz, micros)
      val expectedMicros = DateTimeUtils.localDateTimeToMicros(LocalDateTime.parse(expectedTs))
      assert(expectedMicros === result,
        s"The difference is ${(result - expectedMicros) / MICROS_PER_HOUR} hours")
    }
  }

  test("SPARK-38195: add a quantity of interval units to a timestamp") {
    outstandingZoneIds.foreach { zid =>
      assert(timestampAdd("MICROSECOND", 1, date(2022, 2, 14, 11, 27, 0, 0, zid), zid) ===
        date(2022, 2, 14, 11, 27, 0, 1, zid))
      assert(timestampAdd("MILLISECOND", -1, date(2022, 2, 14, 11, 27, 0, 1000, zid), zid) ===
        date(2022, 2, 14, 11, 27, 0, 0, zid))
      assert(timestampAdd("SECOND", 0, date(2022, 2, 14, 11, 27, 0, 1001, zid), zid) ===
        date(2022, 2, 14, 11, 27, 0, 1001, zid))
      assert(timestampAdd("MINUTE", -90, date(2022, 2, 14, 11, 0, 1, 1, zid), zid) ===
        date(2022, 2, 14, 9, 30, 1, 1, zid))
      assert(timestampAdd("HOUR", 24, date(2022, 2, 14, 11, 0, 1, 0, zid), zid) ===
        date(2022, 2, 15, 11, 0, 1, 0, zid))
      assert(timestampAdd("DAY", 1, date(2022, 2, 28, 11, 1, 0, 0, zid), zid) ===
        date(2022, 3, 1, 11, 1, 0, 0, zid))
      assert(timestampAdd("DAYOFYEAR", 364, date(2022, 1, 1, 0, 0, 0, 0, zid), zid) ===
        date(2022, 12, 31, 0, 0, 0, 0, zid))
      assert(timestampAdd("WEEK", 1, date(2022, 2, 14, 11, 43, 0, 1, zid), zid) ===
        date(2022, 2, 21, 11, 43, 0, 1, zid))
      assert(timestampAdd("MONTH", 10, date(2022, 2, 14, 11, 43, 0, 1, zid), zid) ===
        date(2022, 12, 14, 11, 43, 0, 1, zid))
      assert(timestampAdd("QUARTER", 1, date(1900, 2, 1, 0, 0, 0, 1, zid), zid) ===
        date(1900, 5, 1, 0, 0, 0, 1, zid))
      assert(timestampAdd("YEAR", 1, date(9998, 1, 1, 0, 0, 0, 1, zid), zid) ===
        date(9999, 1, 1, 0, 0, 0, 1, zid))
      assert(timestampAdd("YEAR", -9998, date(9999, 1, 1, 0, 0, 0, 1, zid), zid) ===
        date(1, 1, 1, 0, 0, 0, 1, zid))
    }

    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        timestampAdd("SECS", 1, date(1969, 1, 1, 0, 0, 0, 1, getZoneId("UTC")), getZoneId("UTC"))
      },
      condition = "INVALID_PARAMETER_VALUE.DATETIME_UNIT",
      parameters = Map(
        "functionName" -> "`TIMESTAMPADD`",
        "parameter" -> "`unit`",
        "invalidValue" -> "'SECS'"))
  }

  test("SPARK-38284: difference between two timestamps in units") {
    outstandingZoneIds.foreach { zid =>
      assert(timestampDiff("MICROSECOND",
        date(2022, 2, 14, 11, 27, 0, 0, zid), date(2022, 2, 14, 11, 27, 0, 1, zid), zid) === 1)
      assert(timestampDiff("MILLISECOND",
        date(2022, 2, 14, 11, 27, 0, 1000, zid), date(2022, 2, 14, 11, 27, 0, 0, zid), zid) === -1)
      assert(timestampDiff(
        "SECOND",
        date(2022, 2, 14, 11, 27, 0, 1001, zid),
        date(2022, 2, 14, 11, 27, 0, 1002, zid),
        zid) === 0)
      assert(timestampDiff(
        "MINUTE",
        date(2022, 2, 14, 11, 0, 1, 1, zid),
        date(2022, 2, 14, 9, 30, 1, 1, zid),
        zid) === -90)
      assert(timestampDiff(
        "HOUR",
        date(2022, 2, 14, 11, 0, 1, 0, zid),
        date(2022, 2, 15, 11, 0, 1, 2, zid),
        zid) === 24)
      assert(timestampDiff(
        "DAY",
        date(2022, 2, 28, 11, 1, 0, 0, zid),
        date(2022, 3, 1, 11, 1, 0, 0, zid),
        zid) === 1)
      assert(timestampDiff("WEEK",
        date(2022, 2, 14, 11, 43, 0, 1, zid), date(2022, 2, 21, 11, 42, 59, 1, zid), zid) === 0)
      assert(timestampDiff("MONTH",
        date(2022, 2, 14, 11, 43, 0, 1, zid), date(2022, 12, 14, 11, 43, 0, 1, zid), zid) === 10)
      assert(timestampDiff("QUARTER",
        date(1900, 2, 1, 0, 0, 0, 1, zid), date(1900, 5, 1, 2, 0, 0, 1, zid), zid) === 1)
      assert(timestampDiff(
        "YEAR",
        date(9998, 1, 1, 0, 0, 0, 1, zid),
        date(9999, 1, 1, 0, 0, 1, 2, zid),
        zid) === 1)
      assert(timestampDiff(
        "YEAR",
        date(9999, 1, 1, 0, 0, 0, 1, zid),
        date(1, 1, 1, 0, 0, 0, 1, zid),
        zid) === -9998)
    }

    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        timestampDiff(
          "SECS",
          date(1969, 1, 1, 0, 0, 0, 1, getZoneId("UTC")),
          date(2022, 1, 1, 0, 0, 0, 1, getZoneId("UTC")),
          getZoneId("UTC"))
      },
      condition = "INVALID_PARAMETER_VALUE.DATETIME_UNIT",
      parameters =
        Map("functionName" -> "`TIMESTAMPDIFF`",
          "parameter" -> "`unit`",
          "invalidValue" -> "'SECS'"))
  }

  test("localTimeToNanos and nanosToLocalTime") {
    assert(nanosToLocalTime(0) === LocalTime.of(0, 0))
    assert(localTimeToNanos(LocalTime.of(0, 0)) === 0)

    assert(localTimeToNanos(nanosToLocalTime(123456789123L)) === 123456789123L)

    assert(localTimeToNanos(LocalTime.parse("23:59:59.999999999")) ===
      (24L * 60 * 60 * 1000 * 1000 * 1000 - 1))
    assert(nanosToLocalTime(24L * 60 * 60 * 1000 * 1000 * 1000 - 1) ===
      LocalTime.of(23, 59, 59, 999999999))

    Seq(-1, 24L * 60 * 60 * 1000 * 1000 * 1000L).foreach { invalidNanos =>
      val msg = intercept[DateTimeException] {
        nanosToLocalTime(invalidNanos)
      }.getMessage
      assert(msg.contains("Invalid value"))
    }
    val msg = intercept[DateTimeException] {
      nanosToLocalTime(Long.MaxValue)
    }.getMessage
    assert(msg.contains("Invalid value"))
  }

  test("stringToTime") {
    def checkStringToTime(str: String, expected: Option[Long]): Unit = {
      assert(stringToTime(UTF8String.fromString(str)) === expected)
    }

    // Existing 24-hour format tests.

    // Various valid 24-hour format tests.
    checkStringToTime("00:00", Some(localTime()))
    checkStringToTime("00:00:00", Some(localTime()))
    checkStringToTime("00:00:00.1", Some(localTime(micros = 100000)))
    checkStringToTime("00:00:59.01", Some(localTime(sec = 59, micros = 10000)))
    checkStringToTime("00:59:00.001", Some(localTime(minute = 59, micros = 1000)))
    checkStringToTime("23:00:00.0001", Some(localTime(hour = 23, micros = 100)))
    checkStringToTime("23:59:00.00001", Some(localTime(hour = 23, minute = 59, micros = 10)))
    checkStringToTime("23:59:59.000001",
      Some(localTime(hour = 23, minute = 59, sec = 59, micros = 1)))
    checkStringToTime("23:59:59.999999",
      Some(localTime(hour = 23, minute = 59, sec = 59, micros = 999999)))
    // Nanosecond resolution (7-9 fractional digits).
    checkStringToTime("23:59:59.0000001",
      Some(localTime(hour = 23, minute = 59, sec = 59, micros = 0, nanos = 100)))
    checkStringToTime("23:59:59.00000012",
      Some(localTime(hour = 23, minute = 59, sec = 59, micros = 0, nanos = 120)))
    checkStringToTime("23:59:59.000000123",
      Some(localTime(hour = 23, minute = 59, sec = 59, micros = 0, nanos = 123)))
    checkStringToTime("23:59:59.999999999",
      Some(localTime(hour = 23, minute = 59, sec = 59, micros = 999999, nanos = 999)))
    checkStringToTime("12:34:56.123456789",
      Some(localTime(hour = 12, minute = 34, sec = 56, micros = 123456, nanos = 789)))

    checkStringToTime("1:2:3.0", Some(localTime(hour = 1, minute = 2, sec = 3)))
    checkStringToTime("T1:02:3.04", Some(localTime(hour = 1, minute = 2, sec = 3, micros = 40000)))

    checkStringToTime("00:00 ", Some(localTime()))
    checkStringToTime(" 00:00", Some(localTime()))
    checkStringToTime(" 00:00 ", Some(localTime()))
    checkStringToTime("1:2:3.0 ", Some(localTime(hour = 1, minute = 2, sec = 3)))
    checkStringToTime(" 1:2:3.0", Some(localTime(hour = 1, minute = 2, sec = 3)))
    checkStringToTime(" 1:2:3.0 ", Some(localTime(hour = 1, minute = 2, sec = 3)))
    // SPARK-52351: Recognize the T prefix at the start of the trimmed input.
    checkStringToTime("\u007FT1:02:03\u007F", Some(localTime(hour = 1, minute = 2, sec = 3)))
    checkStringToTime(" T1:02:3.04", Some(localTime(hour = 1, minute = 2, sec = 3, micros = 40000)))
    checkStringToTime("\t T1:02:3.04\r", Some(localTime(hour = 1, minute = 2, sec = 3,
      micros = 40000)))
    checkStringToTime(" T1:02:03 PM", Some(localTime(hour = 13, minute = 2, sec = 3)))
    checkStringToTime(" +T1:02:03", None)

    // Invalid 24-hour format tests (out of range).
    Seq("24:00:00", "25:00:00", "-1:00:00", "23:60:00", "23:00:60", "99:99:99").foreach {
      invalidTime =>
        checkStringToTime(invalidTime, None)
    }

    // 12-hour format tests (with AM/PM).

    // Midnight hour [12 AM, 1 AM).
    checkStringToTime("12:00:00 AM",
      Some(localTime(0, 0, 0, 0)))
    checkStringToTime("12:30:45 AM",
      Some(localTime(0, 30, 45, 0)))
    checkStringToTime("12:59:59.999 AM",
      Some(localTime(0, 59, 59, 999000)))
    checkStringToTime("12:59:59.999999 AM",
      Some(localTime(0, 59, 59, 999999)))

    // Morning hours [1AM, 12PM).
    checkStringToTime("1:00:00 AM",
      Some(localTime(hour = 1, minute = 0, sec = 0)))
    checkStringToTime("11:59:59 AM",
      Some(localTime(hour = 11, minute = 59, sec = 59)))
    checkStringToTime("5:30:15.123456 AM",
      Some(localTime(hour = 5, minute = 30, sec = 15, micros = 123456)))

    // Noon hour [12 PM, 1PM).
    checkStringToTime("12:00:00 PM",
      Some(localTime(hour = 12, minute = 0, sec = 0)))
    checkStringToTime("12:30:45 PM",
      Some(localTime(hour = 12, minute = 30, sec = 45)))
    checkStringToTime("12:59:59.999 PM",
      Some(localTime(hour = 12, minute = 59, sec = 59, micros = 999000)))
    checkStringToTime("12:59:59.999999 PM",
      Some(localTime(hour = 12, minute = 59, sec = 59, micros = 999999)))

    // Afternoon hours [1PM, 12AM).
    checkStringToTime("1:00:00 PM",
      Some(localTime(hour = 13, minute = 0, sec = 0)))
    checkStringToTime("11:59:59 PM",
      Some(localTime(hour = 23, minute = 59, sec = 59)))
    checkStringToTime("6:45:30.987654 PM",
      Some(localTime(hour = 18, minute = 45, sec = 30, micros = 987654)))
    checkStringToTime("11:59:59.999 PM",
      Some(localTime(hour = 23, minute = 59, sec = 59, micros = 999000)))
    checkStringToTime("11:59:59.999999 PM",
      Some(localTime(hour = 23, minute = 59, sec = 59, micros = 999999)))

    // Test without space before AM/PM.
    checkStringToTime("12:00:00AM", Some(localTime(hour = 0, minute = 0, sec = 0)))
    checkStringToTime("12:00:00PM", Some(localTime(hour = 12, minute = 0, sec = 0)))
    checkStringToTime("3:30:45AM", Some(localTime(hour = 3, minute = 30, sec = 45)))
    checkStringToTime("9:15:20PM", Some(localTime(hour = 21, minute = 15, sec = 20)))

    // Test case insensitive.
    checkStringToTime("10:30:00Am ", Some(localTime(hour = 10, minute = 30, sec = 0)))
    checkStringToTime("10:30:00 am", Some(localTime(hour = 10, minute = 30, sec = 0)))
    checkStringToTime("2:45:30 Pm", Some(localTime(hour = 14, minute = 45, sec = 30)))
    checkStringToTime("2:45:30pm ", Some(localTime(hour = 14, minute = 45, sec = 30)))
    checkStringToTime("7:00:00aM", Some(localTime(hour = 7, minute = 0, sec = 0)))
    checkStringToTime("8:00:00Pm", Some(localTime(hour = 20, minute = 0, sec = 0)))

    // Invalid 12-hour format tests (out of range).
    Seq(
      "0:00:00 AM",
      "0:00:00 PM",
      "13:00:00 AM",
      "13:00:00 PM",
      "24:00:00 AM",
      "24:00:00 PM",
      "12:60:00 AM",
      "12:60:00 PM",
      "12:00:60 AM",
      "12:00:60 PM",
      "99:99:99 AM",
      "99:99:99 PM"
    ).foreach {
      invalidTime =>
        checkStringToTime(invalidTime, None)
    }

    // Negative tests (invalid time string).
    Seq("2025-03-09 00:00:00", "00", "00:01:02 UTC", "XYZ", "ABCD", " ", "").foreach {
      invalidTime =>
        checkStringToTime(invalidTime, None)
    }
  }

  test("stringToTimeAnsi") {
    Seq("2025-03-09T00:00:00", "012", "00:01:02Z").foreach { invalidTime =>
      checkError(
        exception = intercept[SparkDateTimeException] {
          stringToTimeAnsi(UTF8String.fromString(invalidTime))
        },
        condition = "CAST_INVALID_INPUT",
        parameters = Map(
          "expression" -> s"'$invalidTime'",
          "sourceType" -> "\"STRING\"",
          "targetType" -> "\"TIME(6)\"",
          "ansiConfig" -> "\"spark.sql.ansi.enabled\""))
    }

    // The error must report the requested target precision, not the default TIME(6).
    for (precision <- TimeType.MIN_PRECISION to TimeType.MAX_PRECISION) {
      val invalidTime = "not a time"
      checkError(
        exception = intercept[SparkDateTimeException] {
          stringToTimeAnsi(UTF8String.fromString(invalidTime), precision, null)
        },
        condition = "CAST_INVALID_INPUT",
        parameters = Map(
          "expression" -> s"'$invalidTime'",
          "sourceType" -> "\"STRING\"",
          "targetType" -> s""""TIME($precision)"""",
          "ansiConfig" -> "\"spark.sql.ansi.enabled\""))
    }
  }

  test("timeToMicros") {
    val hour = 13
    val min = 2
    val sec = 23
    val micros = 1234
    val secAndMicros = Decimal(sec + (micros / MICROS_PER_SECOND.toFloat), 16, 6)

    // Valid case
    val nanoSecsTime = makeTime(hour, min, secAndMicros)
    assert(nanoSecsTime === localTime(hour.toByte, min.toByte, sec.toByte, micros))

    // Invalid hour
    checkError(
      exception = intercept[SparkDateTimeException] {
        makeTime(-1, min, secAndMicros)
      },
      condition = "DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION",
      parameters = Map("rangeMessage" -> "Invalid value for HourOfDay (valid values 0 - 23): -1"))

    // Invalid minute
    checkError(
      exception = intercept[SparkDateTimeException] {
        makeTime(hour, -1, secAndMicros)
      },
      condition = "DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION",
      parameters = Map("rangeMessage" ->
        "Invalid value for MinuteOfHour (valid values 0 - 59): -1"))

    // Invalid second cases
    Seq(
      60.0,
      9999999999.999999,
      -999999999.999999,
      // Full seconds overflows to a valid seconds integer when converted from long to int
      4294967297.999999
    ).foreach { invalidSecond =>
      checkError(
        exception = intercept[SparkDateTimeException] {
          makeTime(hour, min, Decimal(invalidSecond, 16, 6))
        },
        condition = "DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION",
        parameters = Map("rangeMessage" ->
          s"Invalid value for SecondOfMinute (valid values 0 - 59): ${invalidSecond.toLong}"))
    }
    // A value between -1 and 0 is shown in full, not truncated to the valid 0.
    checkError(
      exception = intercept[SparkDateTimeException] {
        makeTime(hour, min, Decimal(-0.5, 16, 6))
      },
      condition = "DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION",
      parameters = Map("rangeMessage" ->
        "Invalid value for SecondOfMinute (valid values 0 - 59): -0.5"))
  }

  test("SPARK-51415: makeTimestamp with days, nanos, and zoneId") {
    Seq(
      (MIT, -34200000000L), // -09:30
      (PST, -28800000000L), // -08:00
      (UTC, 0L), // +00:00
      (CET, 3600000000L), // +01:00
      (JST, 32400000000L) // +09:00
    ).foreach({ case (zoneId: ZoneId, microsOffset: Long) =>
      assert(makeTimestamp(0, 0, zoneId) ==
        0 - microsOffset)
      assert(makeTimestamp(0, localTime(23, 59, 59), zoneId) * NANOS_PER_MICROS ==
        localTime(23, 59, 59) - microsOffset * NANOS_PER_MICROS)
      assert(makeTimestamp(-1, 0, zoneId) ==
        -1 * MICROS_PER_DAY - microsOffset)
      assert(makeTimestamp(-1, localTime(23, 59, 59, 999999), zoneId) ==
        -1 - microsOffset)
      assert(makeTimestamp(days(9999, 12, 31), localTime(23, 59, 59, 999999), zoneId) ==
        date(9999, 12, 31, 23, 59, 59, 999999) - microsOffset)
      assert(makeTimestamp(days(1, 1, 1), localTime(0, 0, 0), zoneId) ==
        date(1, 1, 1, 0, 0, 0) - microsOffset)
      val msg = intercept[DateTimeException] {
        makeTimestamp(0, -1, zoneId)
      }.getMessage
      assert(msg.contains("Invalid value"))
    })
  }

  test("makeTimestampNTZ") {
    assert(makeTimestampNTZ(0, 0) == 0)
    assert(makeTimestampNTZ(0, localTime(23, 59, 59)) * NANOS_PER_MICROS == localTime(23, 59, 59))
    assert(makeTimestampNTZ(-1, 0) == -1 * MICROS_PER_DAY)
    assert(makeTimestampNTZ(-1, localTime(23, 59, 59, 999999)) == -1)
    assert(makeTimestampNTZ(days(9999, 12, 31), localTime(23, 59, 59, 999999)) ==
      date(9999, 12, 31, 23, 59, 59, 999999))
    assert(makeTimestampNTZ(days(1, 1, 1), localTime(0, 0, 0)) == date(1, 1, 1, 0, 0, 0))
    val msg = intercept[DateTimeException] {
      makeTimestampNTZ(0, -1)
    }.getMessage
    assert(msg.contains("Invalid value"))
  }

  test("makeTimestampNTZNanos") {
    // The combined date + time is floored to the target nanosecond precision in [7, 9].
    val nanos = localTime(23, 59, 59, 999999, 999)
    val microsOfDay = localTime(23, 59, 59, 999999) / NANOS_PER_MICROS
    assert(makeTimestampNTZNanos(0, nanos, 9) ===
      TimestampNanosVal.fromParts(microsOfDay, 999.toShort))
    assert(makeTimestampNTZNanos(0, nanos, 8) ===
      TimestampNanosVal.fromParts(microsOfDay, 990.toShort))
    assert(makeTimestampNTZNanos(0, nanos, 7) ===
      TimestampNanosVal.fromParts(microsOfDay, 900.toShort))
    // A non-zero date shifts the microsecond component while preserving the sub-micro digits.
    assert(makeTimestampNTZNanos(days(2020, 5, 17), localTime(12, 34, 56, 789012, 345), 9) ===
      TimestampNanosVal.fromParts(date(2020, 5, 17, 12, 34, 56, 789012), 345.toShort))
    // Pre-epoch date.
    assert(makeTimestampNTZNanos(days(1969, 12, 31), localTime(23, 59, 59, 123456, 789), 9) ===
      TimestampNanosVal.fromParts(date(1969, 12, 31, 23, 59, 59, 123456), 789.toShort))
  }

  test("timestampNTZ time-of-day extraction") {
    // Micro TimestampNTZ: time-of-day is the value modulo one day.
    assert(timestampNTZToNanosOfDay(0) === 0)
    assert(timestampNTZToNanosOfDay(date(2020, 5, 17, 12, 34, 56, 789012)) ===
      localTime(12, 34, 56, 789012))
    // Pre-epoch timestamps wrap correctly via floorMod.
    assert(timestampNTZToNanosOfDay(date(1969, 12, 31, 23, 59, 59, 123456)) ===
      localTime(23, 59, 59, 123456))
    assert(timestampNTZToNanosOfDay(-1) === localTime(23, 59, 59, 999999))

    // Nanosecond TimestampNTZ preserves the sub-microsecond digits.
    assert(timestampNTZNanosToNanosOfDay(
      TimestampNanosVal.fromParts(date(2020, 5, 17, 12, 34, 56, 789012), 345.toShort)) ===
      localTime(12, 34, 56, 789012, 345))
    assert(timestampNTZNanosToNanosOfDay(
      TimestampNanosVal.fromParts(date(1969, 12, 31, 23, 59, 59, 123456), 789.toShort)) ===
      localTime(23, 59, 59, 123456, 789))
  }

  test("makeTimestampLTZNanos") {
    // At UTC the local date-time coincides with the instant, so the result matches the NTZ builder.
    val nanos = localTime(23, 59, 59, 999999, 999)
    val microsOfDay = localTime(23, 59, 59, 999999) / NANOS_PER_MICROS
    assert(makeTimestampLTZNanos(0, nanos, 9, ZoneOffset.UTC) ===
      TimestampNanosVal.fromParts(microsOfDay, 999.toShort))
    assert(makeTimestampLTZNanos(0, nanos, 8, ZoneOffset.UTC) ===
      TimestampNanosVal.fromParts(microsOfDay, 990.toShort))
    assert(makeTimestampLTZNanos(0, nanos, 7, ZoneOffset.UTC) ===
      TimestampNanosVal.fromParts(microsOfDay, 900.toShort))
    // Pre-epoch date at UTC.
    assert(makeTimestampLTZNanos(
      days(1969, 12, 31), localTime(23, 59, 59, 123456, 789), 9, ZoneOffset.UTC) ===
      TimestampNanosVal.fromParts(date(1969, 12, 31, 23, 59, 59, 123456), 789.toShort))
    // A non-UTC zone shifts the epoch-micros part by the zone offset; sub-micro digits survive.
    val zone = getZoneId("America/Los_Angeles")
    val inst = LocalDateTime.of(2020, 5, 17, 12, 34, 56, 789012345).atZone(zone).toInstant
    assert(makeTimestampLTZNanos(days(2020, 5, 17), localTime(12, 34, 56, 789012, 345), 9, zone) ===
      TimestampNanosVal.fromParts(instantToMicros(inst), 345.toShort))
  }

  test("timestampLTZ time-of-day extraction") {
    val zone = getZoneId("America/Los_Angeles")
    // Micro TimestampLTZ: time-of-day is the local wall clock observed in the zone.
    val microInst = LocalDateTime.of(2020, 5, 17, 12, 34, 56, 789012000).atZone(zone).toInstant
    assert(timestampToNanosOfDay(instantToMicros(microInst), zone) ===
      localTime(12, 34, 56, 789012))
    // At UTC the time-of-day equals the value modulo one day, including pre-epoch values.
    assert(timestampToNanosOfDay(0, ZoneOffset.UTC) === 0)
    assert(timestampToNanosOfDay(date(1969, 12, 31, 23, 59, 59, 123456), ZoneOffset.UTC) ===
      localTime(23, 59, 59, 123456))

    // Nanosecond TimestampLTZ preserves the sub-microsecond digits.
    val nanoInst = LocalDateTime.of(2020, 5, 17, 12, 34, 56, 789012345).atZone(zone).toInstant
    val v = TimestampNanosVal.fromParts(instantToMicros(nanoInst), 345.toShort)
    assert(timestampLTZNanosToNanosOfDay(v, zone) === localTime(12, 34, 56, 789012, 345))
    val vPre = TimestampNanosVal.fromParts(date(1969, 12, 31, 23, 59, 59, 123456), 789.toShort)
    assert(timestampLTZNanosToNanosOfDay(vPre, ZoneOffset.UTC) ===
      localTime(23, 59, 59, 123456, 789))
  }

  test("instant to nanos of day") {
    assert(instantToNanosOfDay(Instant.parse("1970-01-01T00:00:01.001002003Z"), "UTC") ==
      1001002003)
    assert(instantToNanosOfDay(Instant.parse("0001-01-01T23:59:59.999999Z"), "UTC") ==
      localTime(23, 59, 59, 999999))
    assert(instantToNanosOfDay(Instant.parse("2025-07-02T19:24:12Z"),
      ZoneId.of("America/Los_Angeles")) == localTime(12, 24, 12))
  }

  test("truncate time to precision") {
    assert(truncateTimeToPrecision(1234, 0) == 0)
    assert(truncateTimeToPrecision(1000, 6) == 1000)
    assert(truncateTimeToPrecision(localTime(0, 0, 0, 999999), 6) == 999999000)
    assert(truncateTimeToPrecision(localTime(0, 0, 0, 999999), 5) == 999990000)
    assert(truncateTimeToPrecision(localTime(23, 59, 59, 123000), 2) ==
      localTime(23, 59, 59, 120000))
    assert(truncateTimeToPrecision(localTime(23, 59, 59, 987654), 1) ==
      localTime(23, 59, 59, 900000))
    // Nanosecond precisions 7, 8, 9.
    assert(truncateTimeToPrecision(localTime(23, 59, 59, 999999, 999), 9) ==
      localTime(23, 59, 59, 999999, 999))
    assert(truncateTimeToPrecision(localTime(23, 59, 59, 999999, 999), 8) ==
      localTime(23, 59, 59, 999999, 990))
    assert(truncateTimeToPrecision(localTime(23, 59, 59, 999999, 999), 7) ==
      localTime(23, 59, 59, 999999, 900))
    assert(truncateTimeToPrecision(localTime(23, 59, 59, 999999, 999), 6) ==
      localTime(23, 59, 59, 999999))
  }

  test("add day-time interval to time") {
    assert(timeAddInterval(0, 0, 0, SECOND, 6) == localTime())
    assert(timeAddInterval(0, 6, MICROS_PER_DAY - 1, SECOND, 6) ==
      localTime(23, 59, 59, 999999))
    assert(timeAddInterval(localTime(23, 59, 59, 999999), 0, -MICROS_PER_DAY + 1, SECOND, 6) ==
      localTime(0, 0))
    assert(timeAddInterval(localTime(12, 30, 43, 123400), 4, 10 * MICROS_PER_MINUTE, SECOND, 6) ==
      localTime(12, 40, 43, 123400))
    assert(timeAddInterval(localTime(19, 31, 45, 123450), 5, 6, SECOND, 6) ==
      localTime(19, 31, 45, 123456))
    assert(timeAddInterval(localTime(1, 2, 3, 1), 6, MICROS_PER_HOUR, HOUR, 6) ==
      localTime(2, 2, 3, 1))

    checkError(
      exception = intercept[SparkArithmeticException] {
        timeAddInterval(1, 6, MICROS_PER_DAY, SECOND, 6)
      },
      condition = "DATETIME_OVERFLOW",
      parameters = Map("operation" ->
        "add INTERVAL '86400' SECOND to the time value TIME '00:00:00.000000001'")
    )
    checkError(
      exception = intercept[SparkArithmeticException] {
        timeAddInterval(0, 0, -1, SECOND, 6)
      },
      condition = "DATETIME_OVERFLOW",
      parameters = Map("operation" ->
        "add INTERVAL '-00.000001' SECOND to the time value TIME '00:00:00'")
    )
    checkError(
      exception = intercept[SparkArithmeticException] {
        timeAddInterval(0, 0, Long.MaxValue, SECOND, 6)
      },
      condition = "ARITHMETIC_OVERFLOW",
      parameters = Map(
        "message" -> "overflow",
        "alternative" -> "",
        "config" -> toSQLConf(SqlApiConf.ANSI_ENABLED_KEY))
    )
  }

  // Helper methods to assert results of the timeDiff method and verify execution symmetry.
  private def testTimeDiff(unit: String, start: Long, end: Long, expected: Long): Unit = {
    val unitStr = UTF8String.fromString(unit)
    assert(timeDiff(unitStr, start, end) === expected)
    assert(timeDiff(unitStr, end, start) === -expected)
  }

  test("SPARK-51555: time difference calculation using timeDiff") {
    // Helper variables to express various units of time in nanoseconds.
    val zero = 0L
    val nano = zero + 1
    val micro = 1000 * nano
    val milli = 1000 * micro
    val sec = 1000 * milli
    val min = 60 * sec
    val hour = 60 * min
    val day = 24 * hour
    val maxTime = day - nano

    // Tests that return the same results for all supported units.
    val supportedUnits = Seq("HOUR", "MINUTE", "SECOND", "MILLISECOND", "MICROSECOND")
    supportedUnits.foreach(unit => {
      testTimeDiff(unit, zero, zero, 0)
      testTimeDiff(unit, zero, nano, 0)
      testTimeDiff(unit, zero, nano * 999, 0)
      testTimeDiff(unit, nano, nano, 0)
      testTimeDiff(unit, nano, nano * 999, 0)
      testTimeDiff(unit, maxTime, maxTime, 0)
      testTimeDiff(unit, maxTime, maxTime - 999, 0)
    })

    // Tests that return different results for various supported units.
    testTimeDiff("HOUR", hour, hour, 0)
    testTimeDiff("MINUTE", min, min, 0)
    testTimeDiff("SECOND", sec, sec, 0)
    testTimeDiff("MILLISECOND", milli, milli, 0)
    testTimeDiff("MICROSECOND", micro, micro, 0)
    testTimeDiff("HOUR", zero, hour, 1)
    testTimeDiff("MINUTE", zero, min, 1)
    testTimeDiff("SECOND", zero, sec, 1)
    testTimeDiff("MILLISECOND", zero, milli, 1)
    testTimeDiff("MICROSECOND", zero, micro, 1)
    testTimeDiff("HOUR", zero, maxTime, 23)
    testTimeDiff("MINUTE", zero, maxTime, 1439)
    testTimeDiff("SECOND", zero, maxTime, 86399)
    testTimeDiff("MILLISECOND", zero, maxTime, 86399999)
    testTimeDiff("MICROSECOND", zero, maxTime, 86399999999L)
    val start = 10 * hour + 53 * min + 45 * sec + 123 * milli + 456 * micro // 10:53:45.123456
    val end = 11 * hour + 54 * min + 46 * sec + 654 * milli + 321 * micro // 11:54:46.654321
    testTimeDiff("HOUR", start, end, 1)
    testTimeDiff("MINUTE", start, end, 61)
    testTimeDiff("SECOND", start, end, 3661)
    testTimeDiff("MILLISECOND", start, end, 3661530)
    testTimeDiff("MICROSECOND", start, end, 3661530865L)
  }

  test("subtract times") {
      Seq(
        (LocalTime.MIDNIGHT, LocalTime.MIDNIGHT) -> 0,
        (LocalTime.MAX, LocalTime.MIN) -> (TimeUnit.DAYS.toMicros(1) - 1),
        (LocalTime.MIN, LocalTime.MAX) -> -(TimeUnit.DAYS.toMicros(1) - 1),
        (LocalTime.of(12, 0, 0, 999999000), LocalTime.of(0, 0, 0, 999999000)) ->
          TimeUnit.HOURS.toMicros(12),
        (LocalTime.of(0, 0, 0, 1000), LocalTime.of(0, 0, 0, 999999000)) -> -999998,
        (LocalTime.of(0, 0, 0, 123456789), LocalTime.of(0, 0, 0, 123)) -> 123456,
        (LocalTime.of(20, 30, 45, 321000), LocalTime.of(10, 20, 15, 123000)) ->
          (localTime(20, 30, 45, 321) - localTime(10, 20, 15, 123)) / 1000
      ).foreach { case ((end, start), expected) =>
        val endNanos = localTimeToNanos(end)
        val startNanos = localTimeToNanos(start)
        val result = subtractTimes(endNanos, startNanos)
        assert(result === expected)
      }
    }

  test("timeBucketDTInterval") {
    val utc = ZoneOffset.UTC
    // 15-minute bucket with default (epoch) origin
    assert(timeBucketDTInterval(15 * MICROS_PER_MINUTE,
      date(2024, 1, 1, 11, 27, 0), 0L, utc) === date(2024, 1, 1, 11, 15, 0))
    // 1-hour bucket
    assert(timeBucketDTInterval(MICROS_PER_HOUR,
      date(2024, 1, 1, 11, 27, 0), 0L, utc) === date(2024, 1, 1, 11, 0, 0))
    // Custom origin shifts alignment: grid anchored at :05
    assert(timeBucketDTInterval(MICROS_PER_HOUR,
      date(2024, 1, 1, 11, 27, 0), date(1970, 1, 1, 0, 5, 0), utc)
      === date(2024, 1, 1, 11, 5, 0))
    // 7-day weekly bucket (epoch = Thursday, so buckets run Thu-Wed)
    assert(timeBucketDTInterval(7 * MICROS_PER_DAY,
      date(2024, 1, 10, 11, 27, 0), 0L, utc) === date(2024, 1, 4, 0, 0, 0))
    // ts exactly on boundary returns same instant
    assert(timeBucketDTInterval(15 * MICROS_PER_MINUTE,
      date(2024, 1, 1, 11, 15, 0), 0L, utc) === date(2024, 1, 1, 11, 15, 0))
    // Origin AFTER ts: floorDiv must handle negative diff correctly
    assert(timeBucketDTInterval(MICROS_PER_HOUR,
      date(2024, 1, 1, 11, 27, 0), date(2025, 1, 1, 0, 30, 0), utc)
      === date(2024, 1, 1, 10, 30, 0))
    // Pre-epoch ts
    assert(timeBucketDTInterval(MICROS_PER_DAY,
      date(1969, 12, 31, 23, 30, 0), 0L, utc) === date(1969, 12, 31, 0, 0, 0))
    // 1-microsecond bucket preserves exact value
    assert(timeBucketDTInterval(1L,
      date(2024, 6, 20, 10, 0, 0, 123456), 0L, utc)
      === date(2024, 6, 20, 10, 0, 0, 123456))
    // Session-zone bucketing for whole-day buckets in LA: daily buckets land on local
    // midnight, including across the spring-forward (2024-03-10) and fall-back
    // (2024-11-03) DST transitions. Origin = local 1970-01-01 00:00 PST = 8h UTC.
    val la = DateTimeUtils.getZoneId("America/Los_Angeles")
    val laOrigin = DateTimeUtils.daysToMicros(0, la)
    // Winter ts: 2024-02-15 18:00 UTC = 2024-02-15 10:00 PST; bucket = 2024-02-15 PST.
    assert(timeBucketDTInterval(MICROS_PER_DAY,
      date(2024, 2, 15, 18, 0, 0), laOrigin, la)
      === DateTimeUtils.daysToMicros(LocalDate.of(2024, 2, 15).toEpochDay.toInt, la))
    // Summer ts: 2024-07-15 17:00 UTC = 2024-07-15 10:00 PDT; bucket = 2024-07-15 PDT.
    assert(timeBucketDTInterval(MICROS_PER_DAY,
      date(2024, 7, 15, 17, 0, 0), laOrigin, la)
      === DateTimeUtils.daysToMicros(LocalDate.of(2024, 7, 15).toEpochDay.toInt, la))
    // Spring-forward day (23 UTC hours): ts 2024-03-10 19:00 UTC = 2024-03-10 12:00 PDT.
    // k_lin lands on the right bucket -- no adjustment needed (DST drift hasn't
    // accumulated at the bucket-start instant of 2024-03-10 00:00 PST).
    assert(timeBucketDTInterval(MICROS_PER_DAY,
      date(2024, 3, 10, 19, 0, 0), laOrigin, la)
      === DateTimeUtils.daysToMicros(LocalDate.of(2024, 3, 10).toEpochDay.toInt, la))
    // Fall-back day (Nov 3 in LA spans 25 UTC hours): ts at 2024-11-04 02:00 UTC.
    // Bucket = local midnight Nov 3 in LA = 2024-11-03 07:00 UTC (PDT, since fall-back
    // happens at 02:00 and 00:00 is still on the pre-transition offset).
    assert(timeBucketDTInterval(MICROS_PER_DAY,
      date(2024, 11, 4, 2, 0, 0), laOrigin, la)
      === DateTimeUtils.daysToMicros(LocalDate.of(2024, 11, 3).toEpochDay.toInt, la))
    // Custom origin in LA: 1-day bucket with origin at 06:00 PST. After 60 calendar days,
    // bucket(60) = 2024-03-15 06:00 PDT, preserving local TOD across spring-forward.
    val laCustomOrigin = date(2024, 1, 15, 14, 0, 0)  // 14:00 UTC = 2024-01-15 06:00 PST
    assert(timeBucketDTInterval(MICROS_PER_DAY,
      date(2024, 3, 15, 13, 0, 0), laCustomOrigin, la)  // 13:00 UTC = 2024-03-15 06:00 PDT
      === date(2024, 3, 15, 13, 0, 0))
    // Compound DT (36h = 1 day + 12h) across spring-forward exercises the step-forward
    // arm of estimate-and-adjust. Origin = 2024-03-08 00:00 PST. The span from origin to
    // candidate(3) crosses spring-forward (losing 1h), so candidate(3) lands 1 hour
    // earlier in UTC than a UTC-linear k=3 boundary would: zone-aware c(3) = 2024-03-12
    // 19:00 UTC, UTC-linear would predict 20:00 UTC. Linear estimate from ts=19:00 UTC
    // gives k=2, c(2) < ts, c(3) <= ts -> step forward to k=3.
    val dtSpringOrigin = date(2024, 3, 8, 8, 0, 0)  // 08:00 UTC = 2024-03-08 00:00 PST
    assert(timeBucketDTInterval(36 * MICROS_PER_HOUR,
      date(2024, 3, 12, 19, 0, 0), dtSpringOrigin, la)  // 19:00 UTC = 2024-03-12 12:00 PDT
      === date(2024, 3, 12, 19, 0, 0))
    // Compound DT (36h) across fall-back exercises the step-back arm. Origin =
    // 2024-11-01 00:00 PDT. ts at 2024-11-05 19:30 UTC: linear estimate is k=3, but
    // c(3) = `origin + INTERVAL '108' HOUR` = 2024-11-05 20:00 UTC > ts -> step back to
    // k=2. c(2) = `origin + INTERVAL '72' HOUR` = 2024-11-04 00:00 PST.
    val dtFallOrigin = date(2024, 11, 1, 7, 0, 0)  // 07:00 UTC = 2024-11-01 00:00 PDT
    assert(timeBucketDTInterval(36 * MICROS_PER_HOUR,
      date(2024, 11, 5, 19, 30, 0), dtFallOrigin, la)
      === date(2024, 11, 4, 8, 0, 0))  // 08:00 UTC = 2024-11-04 00:00 PST
    // Compound DT (36h) within a single non-DST month exercises the no-step arm: the
    // linear estimate is exact, c(k) <= ts < c(k+1).
    assert(timeBucketDTInterval(36 * MICROS_PER_HOUR,
      date(2024, 6, 5, 18, 0, 0), date(2024, 6, 1, 7, 0, 0), la)
      === date(2024, 6, 4, 7, 0, 0))  // k=2: 2024-06-04 00:00 PDT, no DST in span
    // Origin AFTER ts crossing spring-forward exercises step-back in the negative-k
    // arm. candidate(-9) = 2024-02-12 06:00 PST = 14:00 UTC > ts (13:30 UTC) -> step
    // back to k=-10 = 2024-02-05 06:00 PST.
    val laOriginNeg = date(2024, 4, 15, 13, 0, 0)  // 13:00 UTC = 2024-04-15 06:00 PDT
    assert(timeBucketDTInterval(7 * MICROS_PER_DAY,
      date(2024, 2, 12, 13, 30, 0), laOriginNeg, la)
      === date(2024, 2, 5, 14, 0, 0))  // 14:00 UTC = 2024-02-05 06:00 PST
    // Sub-day bucket is zone-independent: result with LA matches result with UTC.
    assert(timeBucketDTInterval(15 * MICROS_PER_MINUTE,
      date(2024, 3, 10, 19, 7, 0), 0L, la)
      === timeBucketDTInterval(15 * MICROS_PER_MINUTE,
        date(2024, 3, 10, 19, 7, 0), 0L, utc))
    // Overflow in subtractExact (ts - origin underflows below Long.MinValue)
    intercept[ArithmeticException] {
      timeBucketDTInterval(1L, Long.MinValue, Long.MaxValue, utc)
    }
    // Overflow in subtractExact (ts - origin overflows above Long.MaxValue)
    intercept[ArithmeticException] {
      timeBucketDTInterval(1L, Long.MaxValue, -1L, utc)
    }
    // Overflow in multiplyExact (floorDiv * bucketMicros)
    intercept[ArithmeticException] {
      timeBucketDTInterval(3L, Long.MinValue, 0L, utc)
    }
    // Overflow in instantToMicros after extreme plusDays shift
    intercept[ArithmeticException] {
      timeBucketDTInterval(Long.MaxValue, -6L, -5L, utc)
    }
  }

  test("timeBucketFromIndexDTInterval / timeBucketFromTimestampDTInterval") {
    val utc = ZoneOffset.UTC
    val la = DateTimeUtils.getZoneId("America/Los_Angeles")

    // The containing bucket agrees with timeBucketDTInterval and encloses ts:
    // boundary(k) == start <= ts < boundary(k + 1).
    def checkContaining(bucket: Long, ts: Long, origin: Long, zone: ZoneId): Unit = {
      val (k, start) = timeBucketFromTimestampDTInterval(bucket, ts, origin, zone)
      assert(start === timeBucketFromIndexDTInterval(bucket, k, origin, zone))
      assert(start === timeBucketDTInterval(bucket, ts, origin, zone))
      assert(start <= ts)
      assert(ts < timeBucketFromIndexDTInterval(bucket, k + 1, origin, zone))
    }
    // Sub-day, sub-day with custom origin, and multi-day (36h) across both LA DST transitions.
    checkContaining(15 * MICROS_PER_MINUTE, date(2024, 1, 1, 11, 27, 0), 0L, la)
    checkContaining(MICROS_PER_HOUR, date(2024, 1, 1, 11, 27, 0), date(1970, 1, 1, 0, 5, 0), utc)
    val laOrigin = date(2024, 3, 9, 8, 0, 0)  // 08:00 UTC = 2024-03-09 00:00 PST
    checkContaining(36 * MICROS_PER_HOUR, date(2024, 3, 12, 9, 0, 0), laOrigin, la)
    checkContaining(MICROS_PER_DAY, date(2024, 11, 4, 2, 0, 0), date(2024, 11, 1, 7, 0, 0), la)

    // Pacific/Apia's 2011 date-line shift throws the 1-day estimate off by one bucket (epoch
    // origin) or two (1900 origin), so the search must step more than once.
    val apiaZone = DateTimeUtils.getZoneId("Pacific/Apia")
    checkContaining(MICROS_PER_DAY, date(2012, 1, 2, 0, 0, 0, 0, apiaZone),
      date(1970, 1, 1), apiaZone)
    checkContaining(MICROS_PER_DAY, date(2012, 1, 2, 0, 0, 0, 0, apiaZone),
      date(1900, 1, 1, 0, 0, 0, 0, apiaZone), apiaZone)

    // Boundaries land on the grid across the spring-forward, not 1h off as a walk would drift.
    val (idx, _) = timeBucketFromTimestampDTInterval(36 * MICROS_PER_HOUR,
      date(2024, 3, 12, 9, 0, 0), laOrigin, la)
    assert(timeBucketFromIndexDTInterval(36 * MICROS_PER_HOUR, idx, laOrigin, la)
      === date(2024, 3, 12, 7, 0, 0))       // 2024-03-12 00:00 PDT, the grid (not walked) value
    assert(timeBucketFromIndexDTInterval(36 * MICROS_PER_HOUR, idx + 1, laOrigin, la)
      === date(2024, 3, 13, 19, 0, 0))      // 2024-03-13 12:00 PDT

    // Whole-day zone skip: Apia skipped 2011-12-30, so two consecutive 1-day grid boundaries
    // collapse to the same instant (civil "2011-12-30 00:00" and "2011-12-31 00:00" are identical).
    val apia = DateTimeUtils.getZoneId("Pacific/Apia")
    val apiaOrigin = date(2011, 12, 25, 10, 0, 0)  // 2011-12-25 00:00 Apia (UTC-11 -> 10:00 UTC)
    // This ts lands in the bucket whose start collapsed onto the previous one's, so
    // boundary(k - 1) == boundary(k).
    val (collapsed, _) = timeBucketFromTimestampDTInterval(MICROS_PER_DAY,
      date(2011, 12, 30, 12, 0, 0), apiaOrigin, apia)
    assert(timeBucketFromIndexDTInterval(MICROS_PER_DAY, collapsed - 1, apiaOrigin, apia)
      === timeBucketFromIndexDTInterval(MICROS_PER_DAY, collapsed, apiaOrigin, apia))
  }

  test("timeBucketAndNextFromTimestampDTInterval") {
    val la = DateTimeUtils.getZoneId("America/Los_Angeles")
    val apia = DateTimeUtils.getZoneId("Pacific/Apia")
    // The bucket and its start are those of timeBucketFromTimestampDTInterval, and the next start
    // is the start of the next bucket number, across both LA clock changes and the day Apia
    // skipped, 2011-12-30.
    def checkNext(bucket: Long, ts: Long, origin: Long, zone: ZoneId): Unit = {
      val (k, start, next) = timeBucketAndNextFromTimestampDTInterval(bucket, ts, origin, zone)
      assert((k, start) === timeBucketFromTimestampDTInterval(bucket, ts, origin, zone))
      assert(next === timeBucketFromIndexDTInterval(bucket, k + 1, origin, zone))
      assert(start <= ts && ts < next)
    }
    Seq(MICROS_PER_DAY, 36 * MICROS_PER_HOUR).foreach { bucket =>
      Seq(date(2024, 3, 10, 9, 30, 0), date(2024, 11, 3, 8, 30, 0)).foreach { ts =>
        checkNext(bucket, ts, date(2024, 3, 9, 8, 0, 0), la)
        checkNext(bucket, ts - 1, date(2024, 3, 9, 8, 0, 0), la)
      }
      Seq(date(2011, 12, 29, 12, 0, 0), date(2011, 12, 30, 12, 0, 0), date(2012, 1, 2)).foreach {
        ts => checkNext(bucket, ts, date(2011, 12, 25, 10, 0, 0), apia)
      }
    }
    // From the origin 2024-11-01 00:00 PDT, the linear estimate for these times in standard
    // time is bucket 3, which starts after the time, so the search steps down to bucket 2.
    checkNext(MICROS_PER_DAY, date(2024, 11, 4, 7, 30, 0), date(2024, 11, 1, 7, 0, 0), la)
    checkNext(36 * MICROS_PER_HOUR, date(2024, 11, 5, 19, 30, 0), date(2024, 11, 1, 7, 0, 0), la)
    // A time whose next bucket start does not fit in a long fails in both.
    Seq(la, apia).foreach { zone =>
      intercept[ArithmeticException] {
        timeBucketAndNextFromTimestampDTInterval(MICROS_PER_DAY, Long.MaxValue - 1, 0L, zone)
      }
      intercept[ArithmeticException] {
        timeBucketFromTimestampDTInterval(MICROS_PER_DAY, Long.MaxValue - 1, 0L, zone)
      }
    }
    // A bucket under a day is an internal error, since only GAP FILL calls
    // `timeBucketAndNextFromTimestampDTInterval`, and only with a bucket of a day or more.
    checkError(
      exception = intercept[SparkException] {
        timeBucketAndNextFromTimestampDTInterval(MICROS_PER_HOUR, 0L, 0L, la)
      },
      condition = "INTERNAL_ERROR",
      parameters = Map("message" -> s"A bucket of $MICROS_PER_HOUR microseconds is under a day."))
  }

  test("timeBucketYMInterval") {
    val utc = ZoneOffset.UTC
    // 1-month bucket default origin
    assert(timeBucketYMInterval(1,
      date(2024, 3, 15, 11, 27, 0), 0L, utc) === date(2024, 3, 1, 0, 0, 0))
    // 3-month (quarterly) bucket
    assert(timeBucketYMInterval(3,
      date(2024, 5, 15, 10, 0, 0), 0L, utc) === date(2024, 4, 1, 0, 0, 0))
    // 12-month (yearly) bucket
    assert(timeBucketYMInterval(12,
      date(2024, 5, 15, 10, 0, 0), 0L, utc) === date(2024, 1, 1, 0, 0, 0))
    // Monthly with origin on 15th: grid anchored at day-of-month = 15
    assert(timeBucketYMInterval(1,
      date(2024, 3, 20, 9, 0, 0), date(1970, 1, 15, 0, 0, 0), utc)
      === date(2024, 3, 15, 0, 0, 0))
    // End-of-month capping with step-back: origin on 1970-01-31, 1-month bucket.
    // AddMonths(1970-01-31, k) caps to 2024-03-31 for large k (> ts); step back to
    // 2024-02-29 (leap year).
    assert(timeBucketYMInterval(1,
      date(2024, 3, 1, 12, 0, 0), date(1970, 1, 31, 0, 0, 0), utc)
      === date(2024, 2, 29, 0, 0, 0))
    // Leap-year capping: origin on Feb 29, 1-year bucket, non-leap target.
    assert(timeBucketYMInterval(12,
      date(2025, 3, 1, 0, 0, 0), date(2024, 2, 29, 0, 0, 0), utc)
      === date(2025, 2, 28, 0, 0, 0))
    // Step-back without end-of-month capping: candidate(1) = Feb 15 12:00 lands later
    // in the same calendar month as ts (Feb 10 11:00) -> step back to origin.
    assert(timeBucketYMInterval(1,
      date(2024, 2, 10, 11, 0, 0), date(2024, 1, 15, 12, 0, 0), utc)
      === date(2024, 1, 15, 12, 0, 0))
    // Pre-epoch ts
    assert(timeBucketYMInterval(1,
      date(1968, 7, 15, 10, 0, 0), 0L, utc) === date(1968, 7, 1, 0, 0, 0))
    // Session-zone bucketing: in LA (UTC-8 winter / UTC-7 summer), monthly buckets land on
    // local month-start regardless of DST. Origin = local 1970-01-01 00:00 PST = 8h UTC.
    val la = DateTimeUtils.getZoneId("America/Los_Angeles")
    val laOrigin = DateTimeUtils.daysToMicros(0, la)
    // Winter ts: 2024-02-15 10:00 PST = 2024-02-15 18:00 UTC; bucket = 2024-02-01 PST.
    assert(timeBucketYMInterval(1,
      date(2024, 2, 15, 18, 0, 0), laOrigin, la)
      === DateTimeUtils.daysToMicros(LocalDate.of(2024, 2, 1).toEpochDay.toInt, la))
    // Summer ts: 2024-07-15 17:00 UTC = 2024-07-15 10:00 PDT; bucket = 2024-07-01 PDT.
    assert(timeBucketYMInterval(1,
      date(2024, 7, 15, 17, 0, 0), laOrigin, la)
      === DateTimeUtils.daysToMicros(LocalDate.of(2024, 7, 1).toEpochDay.toInt, la))
    // Fall-back fold origin: 2024-11-03 23:30 PST (in the 25-hour day after fall-back at
    // 02:00). Origin's offset is PST (-08:00). Bucket should preserve the post-fold offset
    // on the candidate day, matching `+ INTERVAL '1' MONTH` semantics.
    // Origin: 2024-11-03 23:30 PST = 2024-11-04 07:30 UTC.
    // ts:     2024-12-05 12:00 PST = 2024-12-05 20:00 UTC.
    // Bucket: 2024-12-03 23:30 PST = 2024-12-04 07:30 UTC.
    assert(timeBucketYMInterval(1,
      date(2024, 12, 5, 20, 0, 0), date(2024, 11, 4, 7, 30, 0), la)
      === date(2024, 12, 4, 7, 30, 0))
    // Origin = ts = the SECOND occurrence of 01:30 on the fall-back day (PST, post-fold).
    // bucket(origin, origin) must equal origin; an offset-naive impl would return PDT
    // (1h earlier).
    val foldOrigin = date(2024, 11, 3, 9, 30, 0)  // = 2024-11-03 01:30 PST
    assert(timeBucketYMInterval(1, foldOrigin, foldOrigin, la) === foldOrigin)
    // Origin Feb 3 2024 01:30 PST + 9 months -> Nov 3 2024 01:30 in fold. Origin's offset
    // PST is valid in the fold so it is retained -> Nov 3 09:30 UTC. An offset-naive impl
    // would pick the earlier offset PDT -> Nov 3 08:30 UTC (1h earlier).
    assert(timeBucketYMInterval(9,
      date(2024, 11, 4, 0, 0, 0),    // ts later than candidate
      date(2024, 2, 3, 9, 30, 0),    // = 2024-02-03 01:30 PST
      la) === date(2024, 11, 3, 9, 30, 0))
    // Symmetric case: origin Aug 3 2024 01:30 PDT + 3 months -> Nov 3 2024 01:30 in fold.
    // Origin's offset PDT is also valid in the fold (first occurrence) so it is retained
    // -> Nov 3 08:30 UTC.
    assert(timeBucketYMInterval(3,
      date(2024, 11, 3, 9, 0, 0),    // ts later than candidate
      date(2024, 8, 3, 8, 30, 0),    // = 2024-08-03 01:30 PDT
      la) === date(2024, 11, 3, 8, 30, 0))
    // Origin = FIRST occurrence of 01:30 on the fall-back day (PDT, pre-fold). +1 month
    // -> local Dec 3 01:30; December has no PDT, so resolves to PST -> Dec 3 09:30 UTC.
    // The bucket span is 30d + 1h in UTC (origin's PDT offset is dropped crossing into a
    // month where PDT does not exist).
    assert(timeBucketYMInterval(1,
      date(2024, 12, 5, 20, 0, 0),   // ts: 2024-12-05 12:00 PST
      date(2024, 11, 3, 8, 30, 0),   // origin: 2024-11-03 01:30 PDT
      la) === date(2024, 12, 3, 9, 30, 0))
    // Origin = SECOND occurrence of 01:30 on the fall-back day (PST, post-fold). +1 month
    // -> Dec 3 01:30 PST = 09:30 UTC. Same candidate instant as the previous test, but
    // origin is 1h later in UTC, so the bucket spans 30d in UTC.
    assert(timeBucketYMInterval(1,
      date(2024, 12, 5, 20, 0, 0),   // ts
      date(2024, 11, 3, 9, 30, 0),   // origin: 2024-11-03 01:30 PST
      la) === date(2024, 12, 3, 9, 30, 0))
    // Extreme ts: instantToMicros overflow on the converted bucket boundary.
    intercept[ArithmeticException] {
      timeBucketYMInterval(1, Long.MinValue, 0L, utc)
    }
  }

  test("timeBucketDTIntervalNanos") {
    val utc = ZoneOffset.UTC
    // Micro-parity: zero remainder on both ts and origin matches the microsecond function.
    assert(
      timeBucketDTIntervalNanos(
        15 * MICROS_PER_MINUTE,
        nanosVal(date(2024, 1, 1, 11, 27, 0), 0),
        nanosVal(0L, 0),
        utc)
        === nanosVal(
          timeBucketDTInterval(15 * MICROS_PER_MINUTE, date(2024, 1, 1, 11, 27, 0), 0L, utc), 0))
    // Boundary case: ts lands on the same microsecond as a bucket grid point, but with a
    // smaller sub-micro remainder than the origin's -- ts's true instant is just before the
    // grid point, so it belongs to the previous bucket.
    assert(
      timeBucketDTIntervalNanos(
        MICROS_PER_SECOND,
        nanosVal(3000000L, 200),
        nanosVal(0L, 500),
        utc)
        === nanosVal(2000000L, 500))
    // Same microsecond, but ts's remainder is >= origin's -- ts's true instant is at or after
    // the grid point, so it starts the bucket there.
    assert(
      timeBucketDTIntervalNanos(
        MICROS_PER_SECOND,
        nanosVal(3000000L, 700),
        nanosVal(0L, 500),
        utc)
        === nanosVal(3000000L, 500))
    // Non-boundary case: ts's microsecond doesn't match any grid point's microsecond, so the
    // sub-micro remainder never comes into play; result carries origin's remainder.
    assert(
      timeBucketDTIntervalNanos(
        MICROS_PER_SECOND,
        nanosVal(3500000L, 999),
        nanosVal(0L, 500),
        utc)
        === nanosVal(3000000L, 500))
    // Calendar-aware (multi-day) path also preserves origin's sub-micro remainder.
    assert(
      timeBucketDTIntervalNanos(
        MICROS_PER_DAY,
        nanosVal(date(2024, 1, 4, 0, 0, 0, 500), 999),
        nanosVal(500, 250),
        utc)
        === nanosVal(date(2024, 1, 4, 0, 0, 0, 500), 250))
  }

  test("timeBucketYMIntervalNanos") {
    val utc = ZoneOffset.UTC
    // Micro-parity: zero remainder on both ts and origin matches the microsecond function.
    assert(
      timeBucketYMIntervalNanos(
        1,
        nanosVal(date(2024, 3, 15, 11, 27, 0), 0),
        nanosVal(0L, 0),
        utc)
        === nanosVal(timeBucketYMInterval(1, date(2024, 3, 15, 11, 27, 0), 0L, utc), 0))
    // Boundary case: ts lands exactly on the microsecond of a monthly grid point, but with a
    // smaller sub-micro remainder than the origin's -- steps back to the previous bucket.
    val marchFirst = date(2024, 3, 1, 0, 0, 0)
    assert(
      timeBucketYMIntervalNanos(1, nanosVal(marchFirst, 100), nanosVal(0L, 500), utc)
        === nanosVal(date(2024, 2, 1, 0, 0, 0), 500))
    // Same microsecond, but ts's remainder is >= origin's -- stays in the bucket starting there.
    assert(
      timeBucketYMIntervalNanos(1, nanosVal(marchFirst, 700), nanosVal(0L, 500), utc)
        === nanosVal(marchFirst, 500))
  }

  test("SPARK-57033: java.time.LocalDateTime <-> TimestampNanosVal roundtrip") {
    val cases = Seq(
      LocalDateTime.parse("0001-01-01T00:00:00"),
      LocalDateTime.parse("1582-10-02T01:02:03.04"),
      LocalDateTime.parse("1582-12-31T23:59:59.999999999"),
      LocalDateTime.parse("1969-12-31T23:59:59.999999999"),
      LocalDateTime.parse("1970-01-01T00:00:00"),
      LocalDateTime.parse("1970-01-01T00:00:00.000000001"),
      LocalDateTime.parse("1970-01-01T00:00:00.123456789"),
      LocalDateTime.parse("2019-02-26T16:56:00.123456789"),
      LocalDateTime.parse("9999-12-31T23:59:59.999999999"))
    for (ldt <- cases) {
      val v = localDateTimeToTimestampNanos(ldt, precision = 9)
      assert(v.nanosWithinMicro >= 0 && v.nanosWithinMicro <= 999,
        s"nanosWithinMicro out of range for $ldt: $v")
      assert(v.nanosWithinMicro === (ldt.getNano % 1000).toShort)
      assert(v.epochMicros === DateTimeUtils.localDateTimeToMicros(ldt))
      assert(timestampNanosToLocalDateTime(v) === ldt)
    }
  }

  test("SPARK-57033: java.time.Instant <-> TimestampNanosVal roundtrip") {
    val cases = Seq(
      Instant.EPOCH,
      Instant.parse("0001-01-01T00:00:00Z"),
      Instant.parse("1582-10-02T01:02:03.04Z"),
      Instant.parse("1582-12-31T23:59:59.999999999Z"),
      Instant.parse("1969-12-31T23:59:59.999999999Z"),
      Instant.parse("1970-01-01T00:00:00.000000001Z"),
      Instant.parse("2019-02-26T16:56:00.123456789Z"),
      Instant.parse("9999-12-31T23:59:59.999999999Z"))
    for (i <- cases) {
      val v = instantToTimestampNanos(i, precision = 9)
      assert(v.nanosWithinMicro >= 0 && v.nanosWithinMicro <= 999,
        s"nanosWithinMicro out of range for $i: $v")
      assert(v.nanosWithinMicro === (i.getNano % 1000).toShort)
      assert(v.epochMicros === instantToMicros(i))
      assert(timestampNanosToInstant(v) === i)
    }
  }

  test("SPARK-57033: TimestampNanosVal random roundtrip") {
    val rnd = new scala.util.Random(0)
    // Random instants across the valid range with every possible sub-micro digit.
    val min = Instant.parse("0001-01-01T00:00:00Z").getEpochSecond
    val max = Instant.parse("9999-12-31T23:59:59.999999999Z").getEpochSecond
    for (_ <- 0 until 200) {
      val secs = min + math.abs(rnd.nextLong()) % (max - min + 1)
      val nano = rnd.nextInt(1_000_000_000)
      val i = Instant.ofEpochSecond(secs, nano.toLong)
      val v = instantToTimestampNanos(i, precision = 9)
      assert(timestampNanosToInstant(v) === i)
      val ldt = LocalDateTime.ofInstant(i, ZoneOffset.UTC)
      val v2 = localDateTimeToTimestampNanos(ldt, precision = 9)
      assert(timestampNanosToLocalDateTime(v2) === ldt)
      // Internal layout matches direct decomposition.
      assert(v === TimestampNanosVal.fromParts(instantToMicros(i), (nano % 1000).toShort))
    }
  }

  test("SPARK-57033: localDateTimeToTimestampNanos truncates sub-micro to precision") {
    val ldt = LocalDateTime.parse("2019-02-26T16:56:00.123456789")
    // precision 9 keeps all 3 sub-micro digits, 8 drops the last, 7 drops the last two.
    assert(localDateTimeToTimestampNanos(ldt, precision = 9).nanosWithinMicro === 789)
    assert(localDateTimeToTimestampNanos(ldt, precision = 8).nanosWithinMicro === 780)
    assert(localDateTimeToTimestampNanos(ldt, precision = 7).nanosWithinMicro === 700)
    // epochMicros is unaffected by sub-micro truncation.
    val expectedMicros = DateTimeUtils.localDateTimeToMicros(ldt)
    for (p <- 7 to 9) {
      assert(localDateTimeToTimestampNanos(ldt, precision = p).epochMicros === expectedMicros)
    }

    val negativeEpochLdt = LocalDateTime.parse("1969-12-31T23:59:59.123456789")
    assert(localDateTimeToTimestampNanos(negativeEpochLdt, precision = 9).nanosWithinMicro === 789)
    assert(localDateTimeToTimestampNanos(negativeEpochLdt, precision = 8).nanosWithinMicro === 780)
    assert(localDateTimeToTimestampNanos(negativeEpochLdt, precision = 7).nanosWithinMicro === 700)
    val negativeExpectedMicros = DateTimeUtils.localDateTimeToMicros(negativeEpochLdt)
    for (p <- 7 to 9) {
      assert(localDateTimeToTimestampNanos(negativeEpochLdt, precision = p).epochMicros ===
        negativeExpectedMicros)
    }
  }

  test("SPARK-57033: instantToTimestampNanos truncates sub-micro to precision") {
    val i = Instant.parse("2019-02-26T16:56:00.123456789Z")
    assert(instantToTimestampNanos(i, precision = 9).nanosWithinMicro === 789)
    assert(instantToTimestampNanos(i, precision = 8).nanosWithinMicro === 780)
    assert(instantToTimestampNanos(i, precision = 7).nanosWithinMicro === 700)
    val expectedMicros = instantToMicros(i)
    for (p <- 7 to 9) {
      assert(instantToTimestampNanos(i, precision = p).epochMicros === expectedMicros)
    }

    val negativeEpochInstant = Instant.parse("1969-12-31T23:59:59.123456789Z")
    assert(instantToTimestampNanos(negativeEpochInstant, precision = 9).nanosWithinMicro === 789)
    assert(instantToTimestampNanos(negativeEpochInstant, precision = 8).nanosWithinMicro === 780)
    assert(instantToTimestampNanos(negativeEpochInstant, precision = 7).nanosWithinMicro === 700)
    val negativeExpectedMicros = instantToMicros(negativeEpochInstant)
    for (p <- 7 to 9) {
      assert(instantToTimestampNanos(negativeEpochInstant, precision = p).epochMicros ===
        negativeExpectedMicros)
    }
  }

  test("SPARK-57162: nanos converters raise an internal error for precision outside [7, 9]") {
    // `precision` is always sourced from a validated TimestampNTZNanosType/TimestampLTZNanosType
    // (constructible only with p in [7, 9]), so an out-of-range value is an internal caller bug,
    // not user input. Both the NTZ (LocalDateTime) and LTZ (Instant) converters must reject it.
    val ldt = LocalDateTime.parse("2019-02-26T16:56:00.123456789")
    val instant = Instant.parse("2019-02-26T16:56:00.123456789Z")
    Seq(6, 10).foreach { p =>
      checkError(
        exception = intercept[SparkException](localDateTimeToTimestampNanos(ldt, p)),
        condition = "INTERNAL_ERROR",
        parameters = Map("message" -> s"Fractional second precision $p is out of range [7, 9]."))
      checkError(
        exception = intercept[SparkException](instantToTimestampNanos(instant, p)),
        condition = "INTERNAL_ERROR",
        parameters = Map("message" -> s"Fractional second precision $p is out of range [7, 9]."))
    }
  }

  test("SPARK-57033: random roundtrip across precisions floors to the precision step") {
    val rnd = new scala.util.Random(0)
    val min = Instant.parse("0001-01-01T00:00:00Z").getEpochSecond
    val max = Instant.parse("9999-12-31T23:59:59.999999999Z").getEpochSecond
    // For each random instant, verify both helpers floor the original nanosecond value
    // (toward `-inf`) to the precision step `10^(9 - p)` ns. The whole-instant nanosecond
    // count overflows `Long` for far-future dates, so we check the floor on the components
    // instead: `epochMicros` is invariant across precisions (matches `instantToMicros`) and
    // the sub-micro nanosecond residual is floored to the precision step.
    for (_ <- 0 until 10) {
      val secs = min + math.abs(rnd.nextLong()) % (max - min + 1)
      val nano = rnd.nextInt(1_000_000_000)
      val instant = Instant.ofEpochSecond(secs, nano.toLong)
      val ldt = LocalDateTime.ofInstant(instant, ZoneOffset.UTC)
      val expectedMicros = instantToMicros(instant)
      val rawSubMicro = (nano % 1000).toShort
      for (p <- 7 to 9) {
        val step = math.pow(10, 9 - p).toLong.toShort
        val expectedSubMicro = ((rawSubMicro / step) * step).toShort

        val ltz = instantToTimestampNanos(instant, p)
        assert(ltz.epochMicros === expectedMicros,
          s"LTZ p=$p instant=$instant epochMicros=${ltz.epochMicros}")
        assert(ltz.nanosWithinMicro === expectedSubMicro,
          s"LTZ p=$p instant=$instant nanosWithinMicro=${ltz.nanosWithinMicro}")
        // Roundtrip preserves the truncated value.
        val ltzBack = timestampNanosToInstant(ltz)
        assert(instantToMicros(ltzBack) === expectedMicros)
        assert(ltzBack.getNano % 1000 === expectedSubMicro)

        val ntz = localDateTimeToTimestampNanos(ldt, p)
        assert(ntz.epochMicros === expectedMicros,
          s"NTZ p=$p ldt=$ldt epochMicros=${ntz.epochMicros}")
        assert(ntz.nanosWithinMicro === expectedSubMicro,
          s"NTZ p=$p ldt=$ldt nanosWithinMicro=${ntz.nanosWithinMicro}")
        val ntzBack = timestampNanosToLocalDateTime(ntz)
        assert(DateTimeUtils.localDateTimeToMicros(ntzBack) === expectedMicros)
        assert(ntzBack.getNano % 1000 === expectedSubMicro)
      }
    }
  }
}
