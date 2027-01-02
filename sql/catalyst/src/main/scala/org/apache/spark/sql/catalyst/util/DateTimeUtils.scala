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

import java.time._
import java.time.format.TextStyle
import java.time.temporal.{ChronoField, ChronoUnit, IsoFields, Temporal}
import java.util.Locale
import java.util.concurrent.TimeUnit._

import scala.util.control.NonFatal

import org.apache.spark.{QueryContext, SparkException, SparkIllegalArgumentException}
import org.apache.spark.sql.catalyst.util.DateTimeConstants._
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.types.{DataType, Decimal, DoubleExactNumeric, TimestampNTZType, TimestampType, TimeType}
import org.apache.spark.unsafe.types.{CalendarInterval, TimestampNanosVal, UTF8String}

/**
 * Helper functions for converting between internal and external date and time representations.
 * Dates are exposed externally as java.sql.Date and are represented internally as the number of
 * dates since the Unix epoch (1970-01-01). Timestamps are exposed externally as java.sql.Timestamp
 * and are stored internally as longs, which are capable of storing timestamps with microsecond
 * precision.
 */
object DateTimeUtils extends SparkDateTimeUtils {

  // See http://stackoverflow.com/questions/466321/convert-unix-timestamp-to-julian
  // It's 2440587.5, rounding up to be compatible with Hive.
  final val JULIAN_DAY_OF_EPOCH = 2440588

  val TIMEZONE_OPTION = "timeZone"

  /**
   * Returns the number of microseconds since epoch from Julian day and nanoseconds in a day.
   */
  def fromJulianDay(days: Int, nanos: Long): Long = {
    // use Long to avoid rounding errors
    (days - JULIAN_DAY_OF_EPOCH).toLong * MICROS_PER_DAY + nanos / NANOS_PER_MICROS
  }

  /**
   * Returns Julian day and nanoseconds in a day from the number of microseconds
   *
   * Note: support timestamp since 4717 BC (without negative nanoseconds, compatible with Hive).
   */
  def toJulianDay(micros: Long): (Int, Long) = {
    val julianUs = micros + JULIAN_DAY_OF_EPOCH * MICROS_PER_DAY
    val days = julianUs / MICROS_PER_DAY
    val us = julianUs % MICROS_PER_DAY
    (days.toInt, MICROSECONDS.toNanos(us))
  }

  private final val gmtUtf8 = UTF8String.fromString("GMT")
  // The method is called by JSON/CSV parser to clean up the legacy timestamp string by removing
  // the "GMT" string. For example, it returns 2000-01-01T00:00+01:00 for 2000-01-01T00:00GMT+01:00.
  def cleanLegacyTimestampStr(s: UTF8String): UTF8String = s.replace(gmtUtf8, UTF8String.EMPTY_UTF8)

  def doubleToTimestampAnsi(d: Double, context: QueryContext): Long = {
    if (d.isNaN || d.isInfinite) {
      throw QueryExecutionErrors.invalidInputInCastToDatetimeError(d, TimestampType, context)
    } else {
      DoubleExactNumeric.toLong(d * MICROS_PER_SECOND)
    }
  }

  /**
   * Trims and parses a given UTF8 string to a corresponding [[Long]] value which representing the
   * number of microseconds since the epoch. The result is independent of time zones. Zone id
   * component will be ignored.
   * The return type is [[Option]] in order to distinguish between 0L and null. Please
   * refer to `parseTimestampString` for the allowed formats.
   */
  def stringToTimestampWithoutTimeZone(s: UTF8String): Option[Long] = {
    stringToTimestampWithoutTimeZone(s, true)
  }

  def stringToTimestampWithoutTimeZoneAnsi(
      s: UTF8String,
      context: QueryContext): Long = {
    stringToTimestampWithoutTimeZone(s, true).getOrElse {
      throw QueryExecutionErrors.invalidInputInCastToDatetimeError(s, TimestampNTZType, context)
    }
  }

  /**
   * Returns the hour value of a given timestamp value. The timestamp is expressed in microseconds.
   */
  def getHours(micros: Long, zoneId: ZoneId): Int = {
    getLocalDateTime(micros, zoneId).getHour
  }

  /**
   * Returns the hour value of a given TIME (TimeType) value.
   */
  def getHoursOfTime(nanos: Long): Int = {
    nanosToLocalTime(nanos).getHour
  }

  /**
   * Returns the minute value of a given timestamp value. The timestamp is expressed in
   * microseconds since the epoch.
   */
  def getMinutes(micros: Long, zoneId: ZoneId): Int = {
    getLocalDateTime(micros, zoneId).getMinute
  }

  /**
   * Returns the minute value of a given TIME (TimeType) value.
   */
  def getMinutesOfTime(nanos: Long): Int = {
    nanosToLocalTime(nanos).getMinute
  }

  /**
   * Returns the second value of a given timestamp value. The timestamp is expressed in
   * microseconds since the epoch.
   */
  def getSeconds(micros: Long, zoneId: ZoneId): Int = {
    getLocalDateTime(micros, zoneId).getSecond
  }

  /**
   * Returns the second value of a given TIME (TimeType) value.
   */
  def getSecondsOfTime(nanos: Long): Int = {
    nanosToLocalTime(nanos).getSecond
  }
  /**
   * Returns the seconds part and its fractional part with microseconds.
   */
  def getSecondsWithFraction(micros: Long, zoneId: ZoneId): Decimal = {
    Decimal(getMicroseconds(micros, zoneId), 8, 6)
  }

  /**
   * Returns the seconds part and its fractional part with nanoseconds, of a nanosecond-precision
   * timestamp. The integral seconds and the six microsecond fraction digits come from the
   * wall-clock fields of `epochMicros` in the given zone; `nanosWithinMicro` contributes the
   * three sub-microsecond digits. The scale is fixed at the maximum nanosecond precision (9):
   * digits below the value's type precision are always zero because values are floored to the
   * type precision at the type boundary.
   */
  def getSecondsWithFractionNanos(ts: TimestampNanosVal, zoneId: ZoneId): Decimal = {
    val nanosOfMinute =
      getMicroseconds(ts.epochMicros, zoneId) * NANOS_PER_MICROS + ts.nanosWithinMicro
    Decimal(nanosOfMinute, 11, 9)
  }

  /**
   * Returns the second value with fraction from a given TIME (TimeType) value.
   * @param nanos
   *   The number of nanoseconds since the epoch.
   * @param precision
   *   The time fractional seconds precision, which indicates the number of decimal digits
   *   maintained.
   */
  def getSecondsOfTimeWithFraction(nanos: Long, precision: Int): Decimal = {
    val seconds = (nanos / NANOS_PER_SECOND) % SECONDS_PER_MINUTE
    val scaleFactor = math.pow(10, precision).toLong
    val scaledFraction = (nanos % NANOS_PER_SECOND) * scaleFactor / NANOS_PER_SECOND
    val fraction = scaledFraction.toDouble / scaleFactor
    Decimal(seconds + fraction, 2 + precision, precision)
  }

  /**
   * Returns local seconds, including fractional parts, multiplied by 1000000.
   *
   * @param micros The number of microseconds since the epoch.
   * @param zoneId The time zone id which milliseconds should be obtained in.
   */
  def getMicroseconds(micros: Long, zoneId: ZoneId): Int = {
    val lt = getLocalDateTime(micros, zoneId)
    (lt.getLong(ChronoField.MICRO_OF_SECOND) + lt.getSecond * MICROS_PER_SECOND).toInt
  }

  /**
   * Returns the 'day in year' value for the given number of days since 1970-01-01.
   */
  def getDayInYear(days: Int): Int = daysToLocalDate(days).getDayOfYear

  /**
   * Returns the year value for the given number of days since 1970-01-01.
   */
  def getYear(days: Int): Int = daysToLocalDate(days).getYear

  /**
   * Returns the year which conforms to ISO 8601. Each ISO 8601 week-numbering
   * year begins with the Monday of the week containing the 4th of January.
   */
  def getWeekBasedYear(days: Int): Int = daysToLocalDate(days).get(IsoFields.WEEK_BASED_YEAR)

  /** Returns the quarter for the given number of days since 1970-01-01. */
  def getQuarter(days: Int): Int = daysToLocalDate(days).get(IsoFields.QUARTER_OF_YEAR)

  /**
   * Returns the month value for the given number of days since 1970-01-01.
   * January is month 1.
   */
  def getMonth(days: Int): Int = daysToLocalDate(days).getMonthValue

  /**
   * Returns the 'day of month' value for the given number of days since 1970-01-01.
   */
  def getDayOfMonth(days: Int): Int = daysToLocalDate(days).getDayOfMonth

  /**
   * Returns the day of the week for the given number of days since 1970-01-01
   * (1 = Sunday, 2 = Monday, ..., 7 = Saturday).
   */
  def getDayOfWeek(days: Int): Int = LocalDate.ofEpochDay(days).getDayOfWeek.plus(1).getValue

  /**
   * Returns the day of the week for the given number of days since 1970-01-01
   * (0 = Monday, 1 = Tuesday, ..., 6 = Sunday).
   */
  def getWeekDay(days: Int): Int = LocalDate.ofEpochDay(days).getDayOfWeek.ordinal()

  /**
   * Returns the week of the year of the given date expressed as the number of days from 1970-01-01.
   * A week is considered to start on a Monday and week 1 is the first week with > 3 days.
   */
  def getWeekOfYear(days: Int): Int = {
    LocalDate.ofEpochDay(days).get(IsoFields.WEEK_OF_WEEK_BASED_YEAR)
  }

  /**
   * Adds a number of days to a date represented as days since 1970-01-01.
   * @return a date value, expressed in days since 1970-01-01.
   */
  def dateAddDays(days: Int, numDays: Int, context: QueryContext): Int = {
    try {
      Math.addExact(days, numDays)
    } catch {
      case _: ArithmeticException =>
        throw QueryExecutionErrors.dateAddDaysOverflowError(days, numDays, context)
    }
  }

  /**
   * Subtracts a number of days from a date represented as days since 1970-01-01.
   * @return a date value, expressed in days since 1970-01-01.
   */
  def dateSubtractDays(days: Int, numDays: Int, context: QueryContext): Int = {
    try {
      Math.subtractExact(days, numDays)
    } catch {
      case _: ArithmeticException =>
        throw QueryExecutionErrors.dateSubtractDaysOverflowError(days, numDays, context)
    }
  }

  /**
   * Adds an year-month interval to a date represented as days since 1970-01-01.
   * @return a date value, expressed in days since 1970-01-01.
   */
  def dateAddMonths(days: Int, months: Int): Int = {
    localDateToDays(daysToLocalDate(days).plusMonths(months))
  }

  /**
   * Returns the three-letter abbreviated month name for the given number of days since 1970-01-01.
   */
  def getMonthName(days: Int): UTF8String = {
    val monthName = Month
      .of(getMonth(days))
      .getDisplayName(TextStyle.SHORT, DateFormatter.defaultLocale)

    UTF8String.fromString(monthName)
  }

  /**
   * Returns the three-letter abbreviated day name for the given number of days since 1970-01-01.
   */
  def getDayName(days: Int): UTF8String = {
    val dayName = DayOfWeek
      .of(getWeekDay(days) + 1)
      .getDisplayName(TextStyle.SHORT, DateFormatter.defaultLocale)

    UTF8String.fromString(dayName)
  }

  /**
   * Adds months to a timestamp at the given time zone. It converts the input timestamp to a local
   * timestamp at the given time zone, adds months, and converts the resulted local timestamp
   * back to a timestamp, expressed in microseconds since 1970-01-01 00:00:00Z.
   *
   * @param micros The input timestamp value, expressed in microseconds since 1970-01-01 00:00:00Z
   * @param months The amount of months to add. It can be positive or negative.
   * @param zoneId The time zone ID at which the operation is performed.
   * @return A timestamp value, expressed in microseconds since 1970-01-01 00:00:00Z.
   */
  def timestampAddMonths(micros: Long, months: Int, zoneId: ZoneId): Long = {
    instantToMicros(microsToInstant(micros).atZone(zoneId).plusMonths(months).toInstant)
  }

  /**
   * Adds a year-month interval expressed in months to a nanosecond-precision timestamp value while
   * preserving the `nanosWithinMicro` remainder. Throws `DATETIME_OVERFLOW` if the result does not
   * fit in the epoch-microseconds range; `startType` and `intervalType` render the operands in it.
   */
  def timestampNanosAddMonths(
      start: TimestampNanosVal,
      months: Int,
      zoneId: ZoneId,
      startType: DataType,
      intervalType: DataType): TimestampNanosVal = {
    val epochMicros = try {
      timestampAddMonths(start.epochMicros, months, zoneId)
    } catch {
      case _: ArithmeticException | _: DateTimeException =>
        throw QueryExecutionErrors.timestampNanosAddIntervalOverflowError(
          start, startType, months, intervalType)
    }
    TimestampNanosVal.fromParts(epochMicros, start.nanosWithinMicro)
  }

  /**
   * Adds a day-time interval expressed in microseconds to a timestamp at the given time zone.
   * It converts the input timestamp to a local timestamp, and adds the interval by:
   *   - Splitting the interval to days and microsecond adjustment in a day, and
   *   - First of all, it adds days and then the time part.
   * The resulted local timestamp is converted back to an instant at the given time zone.
   *
   * @param micros The input timestamp value, expressed in microseconds since 1970-01-01 00:00:00Z.
   * @param dayTime The amount of microseconds to add. It can be positive or negative.
   * @param zoneId The time zone ID at which the operation is performed.
   * @return A timestamp value, expressed in microseconds since 1970-01-01 00:00:00Z.
   */
  def timestampAddDayTime(micros: Long, dayTime: Long, zoneId: ZoneId): Long = {
    val days = dayTime / MICROS_PER_DAY
    val microseconds = dayTime - days * MICROS_PER_DAY
    val resultTimestamp = microsToInstant(micros)
      .atZone(zoneId)
      .plusDays(days)
      .plus(microseconds, ChronoUnit.MICROS)
    instantToMicros(resultTimestamp.toInstant)
  }

  /**
   * Adds a day-time interval to a nanosecond-precision timestamp value while preserving
   * the `nanosWithinMicro` remainder. Throws `DATETIME_OVERFLOW` if the result does not fit in the
   * epoch-microseconds range; `startType` and `intervalType` render the operands in it.
   */
  def timestampNanosAddDayTime(
      start: TimestampNanosVal,
      dayTime: Long,
      zoneId: ZoneId,
      startType: DataType,
      intervalType: DataType): TimestampNanosVal = {
    val epochMicros = try {
      timestampAddDayTime(start.epochMicros, dayTime, zoneId)
    } catch {
      case _: ArithmeticException | _: DateTimeException =>
        throw QueryExecutionErrors.timestampNanosAddIntervalOverflowError(
          start, startType, dayTime, intervalType)
    }
    TimestampNanosVal.fromParts(epochMicros, start.nanosWithinMicro)
  }

  /**
   * Packs a [[TimestampNanosVal]] (epoch micros + nanos within the micro) into a single int64 of
   * nanoseconds since the epoch, the representation used by the Arrow nanosecond timestamp vectors
   * and the Parquet INT64 epoch-nanoseconds physical type. Throws [[ArithmeticException]] when the
   * value falls outside the int64 epoch-nanosecond range; callers translate that into a
   * `DATETIME_OVERFLOW` error naming their sink (see
   * [[org.apache.spark.sql.errors.QueryExecutionErrors.timestampNanosEpochNanosOverflowError]]).
   */
  def timestampNanosToEpochNanos(value: TimestampNanosVal): Long = {
    if (value.epochMicros < 0) {
      // Pack from `epochMicros + 1`: `epochMicros * 1000` alone overflows at the int64 minimum.
      Math.addExact(
        Math.multiplyExact(value.epochMicros + 1, NANOS_PER_MICROS),
        value.nanosWithinMicro.toLong - NANOS_PER_MICROS)
    } else {
      Math.addExact(
        Math.multiplyExact(value.epochMicros, NANOS_PER_MICROS),
        value.nanosWithinMicro.toLong)
    }
  }

  /**
   * Packs a [[TimestampNanosVal]] into a single int64 of epoch-nanoseconds for a `sink` that uses
   * that encoding (the Parquet INT64 and Avro `timestamp-nanos` / `local-timestamp-nanos` physical
   * types), translating the int64 overflow thrown by [[timestampNanosToEpochNanos]] into a
   * `DATETIME_OVERFLOW` error that names the `sink`. `isNtz` selects how the offending value is
   * rendered in that error (a zone-less local date-time vs. a UTC instant).
   */
  def timestampNanosToEpochNanos(value: TimestampNanosVal, isNtz: Boolean, sink: String): Long = {
    try {
      timestampNanosToEpochNanos(value)
    } catch {
      case _: ArithmeticException =>
        throw QueryExecutionErrors.timestampNanosEpochNanosOverflowError(value, isNtz, sink)
    }
  }

  /**
   * Unpacks a single int64 of nanoseconds since the epoch (the representation used by the Arrow
   * nanosecond timestamp vectors and the Parquet / Avro INT64 epoch-nanoseconds encodings) back
   * into a [[TimestampNanosVal]], truncating the sub-microsecond digits to the given `precision`
   * (in [7, 9]). This is the inverse of [[timestampNanosToEpochNanos]]. `floorDiv` / `floorMod`
   * keep `nanosWithinMicro` in [0, 999] for pre-epoch (negative) values too.
   */
  def epochNanosToTimestampNanos(epochNanos: Long, precision: Int): TimestampNanosVal = {
    val epochMicros = Math.floorDiv(epochNanos, NANOS_PER_MICROS)
    val rawNanosWithinMicro = Math.floorMod(epochNanos, NANOS_PER_MICROS).toInt
    val nanosWithinMicro = truncateNanosWithinMicroToPrecision(rawNanosWithinMicro, precision)
    TimestampNanosVal.fromParts(epochMicros, nanosWithinMicro.toShort)
  }

  /**
   * Adds a full interval (months, days, microseconds) to a timestamp represented as the number of
   * microseconds since 1970-01-01 00:00:00Z.
   * @return A timestamp value, expressed in microseconds since 1970-01-01 00:00:00Z.
   */
  def timestampAddInterval(
      start: Long,
      months: Int,
      days: Int,
      microseconds: Long,
      zoneId: ZoneId): Long = {
    val resultTimestamp = microsToInstant(start)
      .atZone(zoneId)
      .plusMonths(months)
      .plusDays(days)
      .plus(microseconds, ChronoUnit.MICROS)
    instantToMicros(resultTimestamp.toInstant)
  }

  /**
   * Adds a full interval (months, days, microseconds) to a timestamp without time zone
   * represented as a local time in microsecond precision, which is independent of time zone.
   * @return A timestamp without time zone value, expressed in range
   *         [0001-01-01T00:00:00.000000, 9999-12-31T23:59:59.999999].
   */
  def timestampNTZAddInterval(
      start: Long,
      months: Int,
      days: Int,
      microseconds: Long,
      zoneId: ZoneId): Long = {
    val localDateTime = microsToLocalDateTime(start)
      .plusMonths(months)
      .plusDays(days)
      .plus(microseconds, ChronoUnit.MICROS)
    localDateTimeToMicros(localDateTime)
  }

  /**
   * Adds the interval's months and days to a date expressed as days since the epoch.
   * @return A date value, expressed in days since 1970-01-01.
   *
   * @throws DateTimeException if the result exceeds the supported date range
   * @throws IllegalArgumentException if the interval has `microseconds` part
   */
  def dateAddInterval(
     start: Int,
     interval: CalendarInterval): Int = {
    if (interval.microseconds != 0) {
      throw QueryExecutionErrors.invalidIntervalWithMicrosecondsAdditionError()
    }
    val ld = daysToLocalDate(start).plusMonths(interval.months).plusDays(interval.days)
    localDateToDays(ld)
  }

  /**
   * Splits date (expressed in days since 1970-01-01) into four fields:
   * year, month (Jan is Month 1), dayInMonth, daysToMonthEnd (0 if it's last day of month).
   */
  private def splitDate(days: Int): (Int, Int, Int, Int) = {
    val ld = daysToLocalDate(days)
    (ld.getYear, ld.getMonthValue, ld.getDayOfMonth, ld.lengthOfMonth() - ld.getDayOfMonth)
  }

  /**
   * Returns number of months between micros1 and micros2. micros1 and micros2 are expressed in
   * microseconds since 1970-01-01. If micros1 is later than micros2, the result is positive.
   *
   * If micros1 and micros2 are on the same day of month, or both are the last day of month,
   * returns, time of day will be ignored.
   *
   * Otherwise, the difference is calculated based on 31 days per month.
   * The result is rounded to 8 decimal places if `roundOff` is set to true.
   */
  def monthsBetween(
      micros1: Long,
      micros2: Long,
      roundOff: Boolean,
      zoneId: ZoneId): Double = {
    val date1 = microsToDays(micros1, zoneId)
    val date2 = microsToDays(micros2, zoneId)
    val (year1, monthInYear1, dayInMonth1, daysToMonthEnd1) = splitDate(date1)
    val (year2, monthInYear2, dayInMonth2, daysToMonthEnd2) = splitDate(date2)

    val months1 = year1 * 12 + monthInYear1
    val months2 = year2 * 12 + monthInYear2

    val monthDiff = (months1 - months2).toDouble

    if (dayInMonth1 == dayInMonth2 || ((daysToMonthEnd1 == 0) && (daysToMonthEnd2 == 0))) {
      return monthDiff
    }
    // using milliseconds can cause precision loss with more than 8 digits
    // we follow Hive's implementation which uses seconds
    val secondsInDay1 = MICROSECONDS.toSeconds(micros1 - daysToMicros(date1, zoneId))
    val secondsInDay2 = MICROSECONDS.toSeconds(micros2 - daysToMicros(date2, zoneId))
    val secondsDiff = (dayInMonth1 - dayInMonth2) * SECONDS_PER_DAY + secondsInDay1 - secondsInDay2
    val secondsInMonth = DAYS.toSeconds(31)
    val diff = monthDiff + secondsDiff / secondsInMonth.toDouble
    if (roundOff) {
      // rounding to 8 digits
      math.round(diff * 1e8) / 1e8
    } else {
      diff
    }
  }

  // Thursday = 0 since 1970/Jan/01 => Thursday
  private val SUNDAY = 3
  private val MONDAY = 4
  private val TUESDAY = 5
  private val WEDNESDAY = 6
  private val THURSDAY = 0
  private val FRIDAY = 1
  private val SATURDAY = 2

  /**
   * Returns day of week from String. Starting from Thursday, marked as 0.
   * (Because 1970-01-01 is Thursday).
   * @throws SparkIllegalArgumentException if the input is not a valid day of week.
   */
  def getDayOfWeekFromString(string: UTF8String): Int = {
    val dowString = string.toString.toUpperCase(Locale.ROOT)
    dowString match {
      case "SU" | "SUN" | "SUNDAY" => SUNDAY
      case "MO" | "MON" | "MONDAY" => MONDAY
      case "TU" | "TUE" | "TUESDAY" => TUESDAY
      case "WE" | "WED" | "WEDNESDAY" => WEDNESDAY
      case "TH" | "THU" | "THURSDAY" => THURSDAY
      case "FR" | "FRI" | "FRIDAY" => FRIDAY
      case "SA" | "SAT" | "SATURDAY" => SATURDAY
      case _ =>
        throw new SparkIllegalArgumentException(
          errorClass = "ILLEGAL_DAY_OF_WEEK",
          messageParameters = Map("string" -> string.toString))
    }
  }

  // Long arithmetic: `dayOfWeek - 1 - startDay` and the sum overflow Int near the DATE bounds.
  private def nextDateForDayOfWeek(startDay: Long, dayOfWeek: Int): Long = {
    startDay + 1 + Math.floorMod(dayOfWeek - 1 - startDay, 7L)
  }

  /**
   * Returns the first date which is later than startDate and is of the given dayOfWeek.
   * dayOfWeek is an integer ranges in [0, 6], and 0 is Thu, 1 is Fri, etc,.
   * @throws org.apache.spark.SparkArithmeticException if the result is later than the maximum DATE.
   */
  def getNextDateForDayOfWeek(startDay: Int, dayOfWeek: Int): Int = {
    val result = nextDateForDayOfWeek(startDay, dayOfWeek)
    if (result > Int.MaxValue) {
      val dayName = DayOfWeek.THURSDAY.plus(dayOfWeek).toString
      throw QueryExecutionErrors.nextDayOverflowError(startDay, dayName)
    }
    result.toInt
  }

  /**
   * Returns last day of the month for the given number of days since 1970-01-01.
   * @throws org.apache.spark.SparkArithmeticException if the result is later than the maximum DATE.
   */
  def getLastDayOfMonth(days: Int): Int = {
    val localDate = daysToLocalDate(days)
    val result = days - localDate.getDayOfMonth.toLong + localDate.lengthOfMonth()
    if (result > Int.MaxValue) throw QueryExecutionErrors.lastDayOverflowError(days)
    result.toInt
  }

  // The constants are visible for testing purpose only.
  private[sql] val TRUNC_INVALID = -1
  // The levels from TRUNC_TO_MICROSECOND to TRUNC_TO_DAY are used in truncations
  // of TIMESTAMP values only.
  private[sql] val TRUNC_TO_MICROSECOND = 0
  private[sql] val MIN_LEVEL_OF_TIMESTAMP_TRUNC = TRUNC_TO_MICROSECOND
  private[sql] val TRUNC_TO_MILLISECOND = 1
  private[sql] val TRUNC_TO_SECOND = 2
  private[sql] val TRUNC_TO_MINUTE = 3
  private[sql] val TRUNC_TO_HOUR = 4
  private[sql] val TRUNC_TO_DAY = 5
  // The levels from TRUNC_TO_WEEK to TRUNC_TO_YEAR are used in truncations
  // of DATE and TIMESTAMP values.
  private[sql] val TRUNC_TO_WEEK = 6
  private[sql] val MIN_LEVEL_OF_DATE_TRUNC = TRUNC_TO_WEEK
  private[sql] val TRUNC_TO_MONTH = 7
  private[sql] val TRUNC_TO_QUARTER = 8
  private[sql] val TRUNC_TO_YEAR = 9

  /**
   * Returns the trunc date from original date and trunc level.
   * Trunc level should be generated using `parseTruncLevel()`, should be between 6 and 9.
   * @throws org.apache.spark.SparkArithmeticException if the result is earlier than the minimum
   *                                                   DATE.
   */
  def truncDate(days: Int, level: Int): Int = {
    level match {
      case TRUNC_TO_WEEK => checkTruncDate(days, nextDateForDayOfWeek(days - 7L, MONDAY), "WEEK")
      case TRUNC_TO_MONTH => checkTruncDate(days, days - getDayOfMonth(days).toLong + 1, "MONTH")
      case TRUNC_TO_QUARTER =>
        val ld = daysToLocalDate(days)
        val firstMonthOfQuarter = ((ld.getMonthValue - 1) / 3) * 3 + 1
        val result = ld.withMonth(firstMonthOfQuarter).withDayOfMonth(1).toEpochDay
        checkTruncDate(days, result, "QUARTER")
      case TRUNC_TO_YEAR => checkTruncDate(days, days - getDayInYear(days).toLong + 1, "YEAR")
      case _ =>
        // caller make sure that this should never be reached
        throw QueryExecutionErrors.unreachableError(s": Invalid trunc level: $level")
    }
  }

  // Truncation never moves a date later, so only the minimum DATE can be crossed.
  private def checkTruncDate(days: Int, result: Long, unit: String): Int = {
    if (result < Int.MinValue) throw QueryExecutionErrors.truncDateOverflowError(days, unit)
    result.toInt
  }

  private def truncToUnit(micros: Long, zoneId: ZoneId, unit: ChronoUnit): Long = {
    val truncated = microsToInstant(micros).atZone(zoneId).truncatedTo(unit)
    instantToMicros(truncated.toInstant)
  }

  /**
   * Returns the trunc date time from original date time and trunc level.
   * Trunc level should be generated using `parseTruncLevel()`, should be between 0 and 9.
   *
   * Uses an offset-arithmetic fast path: the zone offset at `micros` is resolved once,
   * truncation runs in the shifted-local frame, and the result is shifted back to UTC
   * micros. Falls back to [[truncTimestampSlow]] when the offset at the candidate
   * truncated instant differs from the offset at `micros` (DST/historical transition
   * spans the candidate; SPARK-30766/30857) or on arithmetic overflow.
   *
   * Sub-minute LMT offsets (e.g. America/Los_Angeles -07:52:58 pre-1883, see
   * SPARK-33404) and 30/45-minute offsets (Asia/Kolkata +05:30, Asia/Kathmandu +05:45)
   * are handled correctly because the offset is applied as part of the arithmetic; no
   * offset-alignment guard is needed.
   *
   * The local-frame truncation is selected by `level`:
   *   - MICROSECOND/MILLISECOND/SECOND: no zone information needed (zone offsets have
   *     at most second precision, see `java.time.ZoneOffset`); reduces to pure UTC
   *     `floorMod`.
   *   - MINUTE/HOUR/DAY: `floorMod` against the corresponding `unitMicros`. The unit
   *     must evenly divide `MICROS_PER_DAY`, which holds for all three; otherwise
   *     wall-clock unit boundaries would not align to multiples of `unitMicros` in
   *     the shifted-local frame.
   *   - WEEK/MONTH/QUARTER/YEAR: convert local micros to local epoch-day, run
   *     [[truncDate]] in the local-day frame, multiply back to local micros.
   */
  def truncTimestamp(micros: Long, level: Int, zoneId: ZoneId): Long = {
    // MICROSECOND / MILLISECOND / SECOND don't need zone information.
    level match {
      case TRUNC_TO_MICROSECOND => return micros
      case TRUNC_TO_MILLISECOND =>
        return Math.subtractExact(micros, Math.floorMod(micros, MICROS_PER_MILLIS))
      case TRUNC_TO_SECOND =>
        return Math.subtractExact(micros, Math.floorMod(micros, MICROS_PER_SECOND))
      case _ =>
    }
    val rules = zoneId.getRules
    val originalSec = Math.floorDiv(micros, MICROS_PER_SECOND)
    val originalOffsetSec =
      rules.getOffset(Instant.ofEpochSecond(originalSec)).getTotalSeconds.toLong
    val offsetMicros = originalOffsetSec * MICROS_PER_SECOND
    try {
      val local = Math.addExact(micros, offsetMicros)
      val truncatedLocal = level match {
        case TRUNC_TO_MINUTE =>
          Math.subtractExact(local, Math.floorMod(local, MICROS_PER_MINUTE))
        case TRUNC_TO_HOUR =>
          Math.subtractExact(local, Math.floorMod(local, MICROS_PER_HOUR))
        case TRUNC_TO_DAY =>
          Math.subtractExact(local, Math.floorMod(local, MICROS_PER_DAY))
        case _ => // Date-level truncation: WEEK / MONTH / QUARTER / YEAR.
          val localDays = Math.floorDiv(local, MICROS_PER_DAY).toInt
          Math.multiplyExact(truncDate(localDays, level).toLong, MICROS_PER_DAY)
      }
      val candidate = Math.subtractExact(truncatedLocal, offsetMicros)
      if (!rules.isFixedOffset) {
        val candidateSec = Math.floorDiv(candidate, MICROS_PER_SECOND)
        val candidateOffsetSec =
          rules.getOffset(Instant.ofEpochSecond(candidateSec)).getTotalSeconds.toLong
        if (candidateOffsetSec != originalOffsetSec) {
          return truncTimestampSlow(micros, level, zoneId)
        }
      }
      candidate
    } catch {
      case _: ArithmeticException => truncTimestampSlow(micros, level, zoneId)
    }
  }

  /**
   * Slow-path reference implementation: equivalent to [[truncTimestamp]] without the
   * offset-arithmetic fast path. Invoked from [[truncTimestamp]] on DST-cross or
   * arithmetic overflow. It is also a complete handler for every supported `level`, so
   * the fast path's correctness can be verified against this method case-by-case.
   */
  private def truncTimestampSlow(micros: Long, level: Int, zoneId: ZoneId): Long = {
    level match {
      case TRUNC_TO_MICROSECOND => micros
      case TRUNC_TO_MILLISECOND =>
        Math.subtractExact(micros, Math.floorMod(micros, MICROS_PER_MILLIS))
      case TRUNC_TO_SECOND =>
        Math.subtractExact(micros, Math.floorMod(micros, MICROS_PER_SECOND))
      case TRUNC_TO_MINUTE => truncToUnit(micros, zoneId, ChronoUnit.MINUTES)
      case TRUNC_TO_HOUR => truncToUnit(micros, zoneId, ChronoUnit.HOURS)
      case TRUNC_TO_DAY => truncToUnit(micros, zoneId, ChronoUnit.DAYS)
      case _ => daysToMicros(truncDate(microsToDays(micros, zoneId), level), zoneId)
    }
  }

  /**
   * Truncates a nanosecond-precision timestamp to the unit given by `level`. `epochMicros` is
   * truncated with the same [[truncTimestamp]] used by microsecond timestamps, and the
   * sub-microsecond `nanosWithinMicro` is always dropped: `date_trunc`'s finest supported unit
   * is MICROSECOND (see `MIN_LEVEL_OF_TIMESTAMP_TRUNC`), which already discards everything below
   * a microsecond. NTZ vs. LTZ zone handling is the caller's responsibility via `zoneId`.
   */
  def truncTimestampNanos(
      value: TimestampNanosVal,
      level: Int,
      zoneId: ZoneId): TimestampNanosVal = {
    val truncatedMicros = truncTimestamp(value.epochMicros, level, zoneId)
    TimestampNanosVal.fromParts(truncatedMicros, 0.toShort)
  }

  /**
   * Returns time truncated to the unit specified by the level.
   */
  private def parseTimeTruncLevel(level: UTF8String): ChronoUnit = {
    assert(level != null, "Truncation level cannot be null")
    level.toString.toUpperCase(Locale.ROOT) match {
      case "HOUR" => ChronoUnit.HOURS
      case "MINUTE" => ChronoUnit.MINUTES
      case "SECOND" => ChronoUnit.SECONDS
      case "MILLISECOND" => ChronoUnit.MILLIS
      case "MICROSECOND" => ChronoUnit.MICROS
      case _ =>
        throw QueryExecutionErrors.invalidTimeUnitError("time_trunc", level.toString)
    }
  }

  /**
   * Returns time truncated to the unit specified by the level. Trunc level is parsed directly to
   * corresponding ChronoUnits. Note that only levels from 'MICROSECOND' to 'HOUR' are supported.
   */
  def timeTrunc(level: UTF8String, nanos: Long): Long = {
    localTimeToNanos(nanosToLocalTime(nanos).truncatedTo(parseTimeTruncLevel(level)))
  }

  /**
   * Returns the truncate level, could be from TRUNC_TO_MICROSECOND to TRUNC_TO_YEAR,
   * or TRUNC_INVALID, TRUNC_INVALID means unsupported truncate level.
   */
  def parseTruncLevel(format: UTF8String): Int = {
    if (format == null) {
      TRUNC_INVALID
    } else {
      format.toString.toUpperCase(Locale.ROOT) match {
        case "MICROSECOND" => TRUNC_TO_MICROSECOND
        case "MILLISECOND" => TRUNC_TO_MILLISECOND
        case "SECOND" => TRUNC_TO_SECOND
        case "MINUTE" => TRUNC_TO_MINUTE
        case "HOUR" => TRUNC_TO_HOUR
        case "DAY" | "DD" => TRUNC_TO_DAY
        case "WEEK" => TRUNC_TO_WEEK
        case "MON" | "MONTH" | "MM" => TRUNC_TO_MONTH
        case "QUARTER" => TRUNC_TO_QUARTER
        case "YEAR" | "YYYY" | "YY" => TRUNC_TO_YEAR
        case _ => TRUNC_INVALID
      }
    }
  }

  /**
   * Converts a timestamp without time zone from a source to target time zone.
   *
   * @param sourceTz The time zone for the input timestamp without time zone.
   * @param targetTz The time zone to which the input timestamp should be converted.
   * @param micros The offset in microseconds represents a local timestamp.
   * @return The timestamp without time zone represents the same moment (physical time) as
   *         the input timestamp in the input time zone, but in the destination time zone.
   */
  def convertTimestampNtzToAnotherTz(sourceTz: String, targetTz: String, micros: Long): Long = {
    val ldt = microsToLocalDateTime(micros)
      .atZone(getZoneId(sourceTz))
      .withZoneSameInstant(getZoneId(targetTz))
      .toLocalDateTime
    localDateTimeToMicros(ldt)
  }

  /**
   * Returns a timestamp of given timezone from UTC timestamp, with the same string
   * representation in their timezone.
   */
  def fromUTCTime(micros: Long, timeZone: String): Long = {
    convertTz(micros, ZoneOffset.UTC, getZoneId(timeZone))
  }

  /**
   * Returns a utc timestamp from a given timestamp from a given timezone, with the same
   * string representation in their timezone.
   */
  def toUTCTime(micros: Long, timeZone: String): Long = {
    convertTz(micros, getZoneId(timeZone), ZoneOffset.UTC)
  }

  /**
   * Obtains the current date as days since the epoch in the specified time-zone.
   */
  def currentDate(zoneId: ZoneId): Int = localDateToDays(LocalDate.now(zoneId))

  private def today(zoneId: ZoneId): ZonedDateTime = {
    Instant.now().atZone(zoneId).`with`(LocalTime.MIDNIGHT)
  }

  private val specialValueRe = """(\p{Alpha}+)\p{Blank}*(.*)""".r

  /**
   * Extracts special values from an input string ignoring case.
   *
   * @param input A trimmed string
   * @return Some special value in lower case or None.
   */
  private def extractSpecialValue(input: String): Option[String] = {
    def isValid(value: String, timeZoneId: String): Boolean = {
      // Special value can be without any time zone
      if (timeZoneId.isEmpty) return true
      // "now" must not have the time zone field
      if (value.compareToIgnoreCase("now") == 0) return false
      // If the time zone field presents in the input, it must be resolvable
      try {
        getZoneId(timeZoneId)
        true
      } catch {
        case NonFatal(_) => false
      }
    }

    assert(input.trim.length == input.length)
    if (input.length < 3 || !input(0).isLetter) return None
    input match {
      case specialValueRe(v, z) if isValid(v, z) => Some(v.toLowerCase(Locale.US))
      case _ => None
    }
  }

  /**
   * Converts notational shorthands that are converted to ordinary timestamps.
   *
   * @param input A string to parse. It can contain trailing or leading whitespaces.
   * @param zoneId Zone identifier used to get the current timestamp.
   * @return Some of microseconds since the epoch if the conversion completed
   *         successfully otherwise None.
   */
  def convertSpecialTimestamp(input: String, zoneId: ZoneId): Option[Long] = {
    specialTimestampInstant(input, zoneId).map(instantToMicros)
  }

  /**
   * Nanosecond variant of [[convertSpecialTimestamp]] for `TIMESTAMP_LTZ(precision)`, with
   * `precision` in [7, 9]. `now` is floored to `precision`.
   */
  def convertSpecialTimestampLTZNanos(
      input: String,
      zoneId: ZoneId,
      precision: Int): Option[TimestampNanosVal] = {
    specialTimestampInstant(input, zoneId).map(instantToTimestampNanos(_, precision))
  }

  private def specialTimestampInstant(input: String, zoneId: ZoneId): Option[Instant] = {
    extractSpecialValue(input.trim).flatMap {
      case "epoch" => Some(Instant.EPOCH)
      case "now" => Some(Instant.now())
      case "today" => Some(today(zoneId).toInstant)
      case "tomorrow" => Some(today(zoneId).plusDays(1).toInstant)
      case "yesterday" => Some(today(zoneId).minusDays(1).toInstant)
      case _ => None
    }
  }

  /**
   * Converts notational shorthands that are converted to ordinary timestamps without time zone.
   *
   * @param input A string to parse. It can contain trailing or leading whitespaces.
   * @param zoneId Zone identifier used to get the current local timestamp.
   * @return Some of microseconds since the epoch if the conversion completed
   *         successfully otherwise None.
   */
  def convertSpecialTimestampNTZ(input: String, zoneId: ZoneId): Option[Long] = {
    specialLocalDateTime(input, zoneId).map(localDateTimeToMicros)
  }

  /**
   * Nanosecond variant of [[convertSpecialTimestampNTZ]] for `TIMESTAMP_NTZ(precision)`, with
   * `precision` in [7, 9]. `now` is floored to `precision`.
   */
  def convertSpecialTimestampNTZNanos(
      input: String,
      zoneId: ZoneId,
      precision: Int): Option[TimestampNanosVal] = {
    specialLocalDateTime(input, zoneId).map(localDateTimeToTimestampNanos(_, precision))
  }

  private def specialLocalDateTime(input: String, zoneId: ZoneId): Option[LocalDateTime] = {
    extractSpecialValue(input.trim).flatMap {
      case "epoch" => Some(LocalDateTime.of(1970, 1, 1, 0, 0))
      case "now" => Some(LocalDateTime.now(zoneId))
      case "today" => Some(LocalDateTime.now(zoneId).`with`(LocalTime.MIDNIGHT))
      case "tomorrow" =>
        Some(LocalDateTime.now(zoneId).`with`(LocalTime.MIDNIGHT).plusDays(1))
      case "yesterday" =>
        Some(LocalDateTime.now(zoneId).`with`(LocalTime.MIDNIGHT).minusDays(1))
      case _ => None
    }
  }

  /**
   * Converts notational shorthands that are converted to ordinary dates.
   *
   * @param input A string to parse. It can contain trailing or leading whitespaces.
   * @param zoneId Zone identifier used to get the current date.
   * @return Some of days since the epoch if the conversion completed successfully otherwise None.
   */
  def convertSpecialDate(input: String, zoneId: ZoneId): Option[Int] = {
    extractSpecialValue(input.trim).flatMap {
      case "epoch" => Some(0)
      case "now" | "today" => Some(currentDate(zoneId))
      case "tomorrow" => Some(Math.addExact(currentDate(zoneId), 1))
      case "yesterday" => Some(Math.subtractExact(currentDate(zoneId), 1))
      case _ => None
    }
  }

  /**
   * Whether `input` is the special value 'epoch', the only one that the `convertSpecial*`
   * functions convert without reading the current date or time.
   *
   * @param input A string to check. It can contain trailing or leading whitespaces.
   */
  private[sql] def isEpochSpecialValue(input: String): Boolean =
    extractSpecialValue(input.trim).contains("epoch")

  /**
   * Whether `input` is a valid timestamp string with only a time part, which a cast to a timestamp
   * with local time zone completes with the current date.
   */
  private[sql] def isTimeOnlyTimestamp(input: UTF8String): Boolean = {
    try {
      val (segments, _, justTime) = parseTimestampString(input)
      segments.nonEmpty && justTime && {
        // Validates the time fields as `stringToTimestamp` does when it builds the time.
        LocalTime.of(segments(3), segments(4), segments(5),
          (MICROSECONDS.toNanos(segments(6)) + segments(9)).toInt)
        true
      }
    } catch {
      case NonFatal(_) => false
    }
  }

  /**
   * Subtracts two dates expressed as days since 1970-01-01.
   *
   * @param endDay The end date, exclusive
   * @param startDay The start date, inclusive
   * @return An interval between two dates. The interval can be negative
   *         if the end date is before the start date.
   */
  def subtractDates(endDay: Int, startDay: Int): CalendarInterval = {
    val period = Period.between(daysToLocalDate(startDay), daysToLocalDate(endDay))
    val months = Math.toIntExact(period.toTotalMonths)
    val days = period.getDays
    new CalendarInterval(months, days, 0)
  }

  /**
   * Returns the number of days from `startDay` to `endDay`, both expressed as days since
   * 1970-01-01.
   *
   * @throws SparkArithmeticException with the error condition `DATETIME_OVERFLOW` if the number
   *         of days does not fit in an `Int`.
   */
  def daysBetween(endDay: Int, startDay: Int, context: QueryContext): Int = {
    try {
      Math.subtractExact(endDay, startDay)
    } catch {
      case _: ArithmeticException =>
        throw QueryExecutionErrors.subtractDatesOverflowError(endDay, startDay, context)
    }
  }

  /**
   * Subtracts two dates expressed as days since 1970-01-01, and returns the difference in
   * microseconds, as a day-time interval stores it.
   *
   * @throws SparkArithmeticException with the error condition `DATETIME_OVERFLOW` if the
   *         difference does not fit in a `Long` number of microseconds.
   */
  def subtractDatesToMicros(endDay: Int, startDay: Int, context: QueryContext): Long = {
    try {
      // The difference of two Ints always fits in a Long.
      Math.multiplyExact(endDay.toLong - startDay, MICROS_PER_DAY)
    } catch {
      case _: ArithmeticException =>
        throw QueryExecutionErrors.subtractDatesOverflowError(endDay, startDay, context)
    }
  }

  /**
   * Subtracts two time values expressed as nanoseconds since 00:00:00, and returns
   * the difference in microseconds.
   *
   * @param endNanos The end time as nanoseconds since the midnight, exclusive
   * @param startNanos The end time as nanoseconds since the midnight, inclusive
   * @return The difference in microseconds between local time corresponded to the input
   *         `endNanos` and `startNanos`.
   */
  def subtractTimes(endNanos: Long, startNanos: Long): Long = {
    (endNanos - startNanos) / NANOS_PER_MICROS
  }

  // Helper method to get the number of nanoseconds per the given time unit, used for calculating
  // the difference between two time values (timediff function). Supported units are: MICROSECOND,
  // MILLISECOND, SECOND, MINUTE, HOUR.
  private def getNanosPerTimeUnit(unit: UTF8String, functionName: String): Long = {
    val unitStr = unit.toString
    unitStr.toUpperCase(Locale.ROOT) match {
      case "MICROSECOND" =>
        NANOS_PER_MICROS
      case "MILLISECOND" =>
        NANOS_PER_MILLIS
      case "SECOND" =>
        NANOS_PER_SECOND
      case "MINUTE" =>
        NANOS_PER_SECOND * SECONDS_PER_MINUTE
      case "HOUR" =>
        NANOS_PER_SECOND * SECONDS_PER_MINUTE * MINUTES_PER_HOUR
      case _ =>
        throw QueryExecutionErrors.invalidTimeUnitError(functionName, unitStr)
    }
  }

  /**
   * Gets the difference between two time values in the specified unit.
   *
   * @param unit Specifies the interval units in which to express the difference between
   *             the two time parameters. Supported units are: MICROSECOND, MILLISECOND,
   *             SECOND, MINUTE, HOUR.
   * @param startNanos A time value expressed as nanoseconds since the start of the day,
   *                   which the function subtracts from `endNanos`.
   * @param endNanos A time value expressed as nanoseconds since the start of the day,
   *                 from which the function subtracts `startNanos`.
   * @return The time span between two time values, in the units specified.
   */
  def timeDiff(unit: UTF8String, startNanos: Long, endNanos: Long): Long = {
    (endNanos - startNanos) / getNanosPerTimeUnit(unit, "time_diff")
  }

  /**
   * Subtracts two timestamps expressed as microseconds since 1970-01-01 00:00:00Z, and returns
   * the difference in microseconds between local timestamps at the given time zone.
   *
   * @param endMicros The end timestamp as microseconds since the epoch, exclusive
   * @param startMicros The end timestamp as microseconds since the epoch, inclusive
   * @param zoneId The time zone ID in which the subtraction is performed
   * @return The difference in microseconds between local timestamps corresponded to the input
   *         instants `end` and `start`.
   */
  def subtractTimestamps(endMicros: Long, startMicros: Long, zoneId: ZoneId): Long = {
    val localEndTs = getLocalDateTime(endMicros, zoneId)
    val localStartTs = getLocalDateTime(startMicros, zoneId)
    ChronoUnit.MICROS.between(localStartTs, localEndTs)
  }

  /**
   * Adds the specified number of units to a timestamp.
   *
   * @param unit A keyword that specifies the interval units to add to the input timestamp.
   * @param quantity The amount of `unit`s to add. It can be positive or negative.
   * @param micros The input timestamp value, expressed in microseconds since 1970-01-01 00:00:00Z.
   * @param zoneId The time zone ID at which the operation is performed.
   * @return A timestamp value, expressed in microseconds since 1970-01-01 00:00:00Z.
   */
  def timestampAdd(unit: String, quantity: Long, micros: Long, zoneId: ZoneId): Long = {
    try {
      unit.toUpperCase(Locale.ROOT) match {
        case "MICROSECOND" =>
          timestampAddInterval(micros, 0, 0, quantity, zoneId)
        case "MILLISECOND" =>
          timestampAddInterval(micros, 0, 0,
            Math.multiplyExact(quantity, MICROS_PER_MILLIS), zoneId)
        case "SECOND" =>
          timestampAddInterval(micros, 0, 0,
            Math.multiplyExact(quantity, MICROS_PER_SECOND), zoneId)
        case "MINUTE" =>
          timestampAddInterval(micros, 0, 0,
            Math.multiplyExact(quantity, MICROS_PER_MINUTE), zoneId)
        case "HOUR" =>
          timestampAddInterval(micros, 0, 0,
            Math.multiplyExact(quantity, MICROS_PER_HOUR), zoneId)
        case "DAY" | "DAYOFYEAR" =>
          // Given that more than `Int32.MaxValue` days will cause an `ArithmeticException` due to
          // overflow, we can safely cast the quantity to an `Int` here. Same follows for larger
          // unites.
          timestampAddInterval(micros, 0, Math.toIntExact(quantity), 0, zoneId)
        case "WEEK" =>
          timestampAddInterval(
            micros,
            0,
            Math.multiplyExact(Math.toIntExact(quantity), DAYS_PER_WEEK),
            0,
            zoneId)
        case "MONTH" =>
          timestampAddMonths(micros, Math.toIntExact(quantity), zoneId)
        case "QUARTER" =>
          timestampAddMonths(micros, Math.multiplyExact(Math.toIntExact(quantity), 3), zoneId)
        case "YEAR" =>
          timestampAddMonths(
            micros,
            Math.multiplyExact(Math.toIntExact(quantity), MONTHS_PER_YEAR),
            zoneId)
      }
    } catch {
      case _: scala.MatchError =>
        throw QueryExecutionErrors.invalidDatetimeUnitError("TIMESTAMPADD", unit)
      case _: ArithmeticException | _: DateTimeException =>
        throw QueryExecutionErrors.timestampAddOverflowError(micros, quantity, unit)
      case e: Throwable =>
        throw SparkException.internalError(s"Failure of 'timestampAdd': ${e.getMessage}")
    }
  }

  /**
   * Adds the specified number of units to a nanosecond-precision timestamp of precision `p` (in
   * [7, 9]), returning a value floored to that precision.
   *
   * For units of MICROSECOND or coarser the addition runs on the microsecond grid (reusing
   * [[timestampAdd]] for all the calendar, DST and overflow handling) and the input's already
   * `p`-aligned fraction is carried through unchanged. For the NANOSECOND unit the fraction absorbs
   * `quantity` nanoseconds and any whole microseconds carry into `epochMicros`; the resulting
   * fraction is then floored to `p` (via [[truncateTimestampNanosToPrecision]]) so a NANOSECOND
   * quantity finer than the type's step never produces an off-grid value that would compare, hash
   * or sort unequal to its displayed (aligned) form. NANOSECOND is only valid here: adding
   * nanoseconds to a microsecond timestamp is unrepresentable, so that combination is rejected as
   * an invalid unit through the microsecond [[timestampAdd]] path.
   *
   * @param unit A keyword that specifies the interval units to add to the input timestamp.
   * @param quantity The amount of `unit`s to add. It can be positive or negative.
   * @param ts The input nanosecond-precision timestamp.
   * @param precision The declared fractional-second precision `p` in [7, 9] of the input/output.
   * @param zoneId The time zone ID at which the operation is performed.
   * @return A nanosecond-precision timestamp value floored to `precision`.
   */
  def timestampAddNanos(
      unit: String,
      quantity: Long,
      ts: TimestampNanosVal,
      precision: Int,
      zoneId: ZoneId): TimestampNanosVal = {
    if (unit.toUpperCase(Locale.ROOT) == "NANOSECOND") {
      try {
        // Split the added nanoseconds into whole microseconds and a [0, 999] remainder first, so
        // the fraction sum stays within [0, 1998] and only the true microsecond total can overflow
        // a Long (adding the remainder to `nanosWithinMicro` before the split would spuriously
        // reject a large-but-representable quantity).
        val quotientMicros = Math.floorDiv(quantity, NANOS_PER_MICROS)
        val remainderNanos = Math.floorMod(quantity, NANOS_PER_MICROS)
        val fractionSum = ts.nanosWithinMicro.toLong + remainderNanos
        val carryMicros =
          Math.addExact(quotientMicros, Math.floorDiv(fractionSum, NANOS_PER_MICROS))
        val newFraction = Math.floorMod(fractionSum, NANOS_PER_MICROS).toShort
        val newMicros = Math.addExact(ts.epochMicros, carryMicros)
        truncateTimestampNanosToPrecision(
          TimestampNanosVal.fromParts(newMicros, newFraction), precision)
      } catch {
        case _: ArithmeticException | _: DateTimeException =>
          throw QueryExecutionErrors.timestampAddOverflowError(ts.epochMicros, quantity, unit)
      }
    } else {
      // Units of MICROSECOND or coarser do not touch the sub-microsecond fraction; add on the
      // microsecond grid and re-attach the input's fraction, which is already `p`-aligned. An
      // unknown unit is rejected by timestampAdd, and NANOSECOND is handled above.
      TimestampNanosVal.fromParts(
        timestampAdd(unit, quantity, ts.epochMicros, zoneId), ts.nanosWithinMicro)
    }
  }

  private val timestampDiffMap = Map[String, (Temporal, Temporal) => Long](
    "MICROSECOND" -> ChronoUnit.MICROS.between,
    "MILLISECOND" -> ChronoUnit.MILLIS.between,
    "SECOND" -> ChronoUnit.SECONDS.between,
    "MINUTE" -> ChronoUnit.MINUTES.between,
    "HOUR" -> ChronoUnit.HOURS.between,
    "DAY" -> ChronoUnit.DAYS.between,
    "WEEK" -> ChronoUnit.WEEKS.between,
    "MONTH" -> ChronoUnit.MONTHS.between,
    "QUARTER" -> ((startTs: Temporal, endTs: Temporal) =>
      ChronoUnit.MONTHS.between(startTs, endTs) / 3),
    "YEAR" -> ChronoUnit.YEARS.between)

  /**
   * Gets the difference between two timestamps.
   *
   * @param unit Specifies the interval units in which to express the difference between
   *             the two timestamp parameters.
   * @param startTs A timestamp which the function subtracts from `endTs`.
   * @param endTs A timestamp from which the function subtracts `startTs`.
   * @param zoneId The time zone ID at which the operation is performed.
   * @return The time span between two timestamp values, in the units specified.
   */
  def timestampDiff(unit: String, startTs: Long, endTs: Long, zoneId: ZoneId): Long = {
    val unitInUpperCase = unit.toUpperCase(Locale.ROOT)
    if (timestampDiffMap.contains(unitInUpperCase)) {
      val startLocalTs = getLocalDateTime(startTs, zoneId)
      val endLocalTs = getLocalDateTime(endTs, zoneId)
      timestampDiffMap(unitInUpperCase)(startLocalTs, endLocalTs)
    } else {
      throw QueryExecutionErrors.invalidDatetimeUnitError("TIMESTAMPDIFF", unit)
    }
  }

  /**
   * Splits the seconds of a minute with a fraction of 6 digits (microseconds) into the whole
   * seconds and the nanos of the second, as `LocalTime.of` and `LocalDateTime.of` take them,
   * packed into a long, the seconds in the high 32 bits and the nanos in the low 32 bits, so
   * that nothing is allocated per row: `(packed >> 32).toInt` and `packed.toInt`.
   *
   * The whole seconds are checked to be in the int range and not negative before they are
   * narrowed. A value outside of the int range would overflow when converted from long to int,
   * and could produce an int in the valid seconds range and return a wrong value, or a misleading
   * error message. A negative value is rejected here for a better error message: `Math.floorDiv`
   * gets the next lower integer for it, so the full seconds would not match the value given.
   * The message is the one that `LocalTime.of` and `LocalDateTime.of` throw for invalid seconds,
   * with the seconds given, truncated towards zero, or in full for a value between -1 and 0,
   * which the truncation would show as the valid 0. Any other value, such as 61 seconds, is
   * left to them, which check their fields in order, so an invalid date or hour is reported
   * before such seconds, while a negative value, or one whose whole seconds exceed
   * `Int.MaxValue` (2147483648 or more; 2147483647.5 passes), is reported first.
   */
  def splitSecsAndMicros(secsAndMicros: Decimal): Long = {
    assert(secsAndMicros.scale == 6)
    val unscaledSecFrac = secsAndMicros.toUnscaledLong
    val fullSecs = Math.floorDiv(unscaledSecFrac, MICROS_PER_SECOND)
    if (fullSecs > Int.MaxValue || fullSecs < 0) {
      val shown = if (fullSecs == -1 && secsAndMicros.toLong == 0) {
        secsAndMicros.toJavaBigDecimal.stripTrailingZeros.toPlainString
      } else {
        secsAndMicros.toLong.toString
      }
      throw new DateTimeException(
        s"Invalid value for SecondOfMinute (valid values 0 - 59): $shown")
    }
    val nanos = Math.floorMod(unscaledSecFrac, MICROS_PER_SECOND) * NANOS_PER_MICROS
    (fullSecs << 32) | nanos
  }

  /**
   * Converts separate time fields in a long that represents nanoseconds since the start of
   * the day
   * @param hours the hour, from 0 to 23
   * @param minutes the minute, from 0 to 59
   * @param secsAndMicros the second, from 0 to 59.999999
   * @return A time value represented as nanoseconds since the start of the day
   */
  def makeTime(hours: Int, minutes: Int, secsAndMicros: Decimal): Long = {
    try {
      val secs = splitSecsAndMicros(secsAndMicros)
      val lt = LocalTime.of(hours, minutes, (secs >> 32).toInt, secs.toInt)
      localTimeToNanos(lt)
    } catch {
      case e @ (_: DateTimeException | _: ArithmeticException) =>
        throw QueryExecutionErrors.ansiDateTimeArgumentOutOfRange(e)
    }
  }

  private def withTimeConversionErrorHandling(f: => Long): Long = {
    try {
      val nanos = f
      if (nanos < 0 || nanos >= NANOS_PER_DAY) {
        throw new DateTimeException(
          s"Invalid TIME value: must be between 00:00:00 and 23:59:59.999999999, " +
          s"but got $nanos nanoseconds")
      }
      nanos
    } catch {
      case e: DateTimeException =>
        throw QueryExecutionErrors.ansiDateTimeArgumentOutOfRange(e)
      case e: ArithmeticException =>
        throw QueryExecutionErrors.ansiDateTimeArgumentOutOfRange(
          new DateTimeException("Overflow in TIME conversion", e))
    }
  }

  /**
   * Creates a TIME value from seconds since midnight (integral types).
   * @param seconds Seconds (0 to 86399)
   * @return Nanoseconds since midnight
   */
  def timeFromSeconds(seconds: Long): Long = withTimeConversionErrorHandling {
    Math.multiplyExact(seconds, NANOS_PER_SECOND)
  }

  /**
   * Creates a TIME value from seconds since midnight (decimal type).
   * @param seconds Seconds (0 to 86399.999999)
   * @return Nanoseconds since midnight, rounded half up to microsecond precision
   */
  def timeFromSeconds(seconds: Decimal): Long = withTimeConversionErrorHandling {
    secondsToMicrosPrecisionNanos(seconds.toJavaBigDecimal)
  }

  /**
   * Creates a TIME value from seconds since midnight (floating point type).
   * @param seconds Seconds (0 to 86399.999999)
   * @return Nanoseconds since midnight, rounded half up to microsecond precision
   */
  def timeFromSeconds(seconds: Double): Long = withTimeConversionErrorHandling {
    if (seconds.isNaN || seconds.isInfinite) {
      throw new DateTimeException("Cannot convert NaN or Infinite value to TIME")
    }
    // Use the shortest decimal form, as CAST(double AS DECIMAL) does, so that binary
    // floating-point error does not shift the rounded microsecond.
    secondsToMicrosPrecisionNanos(java.math.BigDecimal.valueOf(seconds))
  }

  // Rounds half up to microseconds before the range check, as `make_time` does. For example,
  // `0.3D - 0.1D - 0.2D` (about -2.78E-17) becomes 0 instead of failing as negative.
  private def secondsToMicrosPrecisionNanos(seconds: java.math.BigDecimal): Long = {
    val micros = seconds.setScale(TimeType.MICROS_PRECISION, java.math.RoundingMode.HALF_UP)
    Math.multiplyExact(micros.unscaledValue().longValueExact(), NANOS_PER_MICROS)
  }

  /**
   * Creates a TIME value from milliseconds since midnight.
   * @param millis Milliseconds (0 to 86399999)
   * @return Nanoseconds since midnight
   */
  def timeFromMillis(millis: Long): Long = withTimeConversionErrorHandling {
    Math.multiplyExact(millis, NANOS_PER_MILLIS)
  }

  /**
   * Creates a TIME value from microseconds since midnight.
   * @param micros Microseconds (0 to 86399999999)
   * @return Nanoseconds since midnight
   */
  def timeFromMicros(micros: Long): Long = withTimeConversionErrorHandling {
    Math.multiplyExact(micros, NANOS_PER_MICROS)
  }

  /**
   * Converts a TIME value to seconds.
   * @param nanos Nanoseconds since midnight
   * @return Seconds as Decimal(14, 6)
   */
  def timeToSeconds(nanos: Long): Decimal = {
    val result = Decimal(nanos) / Decimal(NANOS_PER_SECOND)
    result.changePrecision(14, 6)
    result
  }

  /**
   * Converts a TIME value to milliseconds.
   * @param nanos Nanoseconds since midnight
   * @return Milliseconds since midnight
   */
  def timeToMillis(nanos: Long): Long = {
    Math.floorDiv(nanos, NANOS_PER_MILLIS)
  }

  /**
   * Converts a TIME value to microseconds.
   * @param nanos Nanoseconds since midnight
   * @return Microseconds since midnight
   */
  def timeToMicros(nanos: Long): Long = {
    Math.floorDiv(nanos, NANOS_PER_MICROS)
  }

  /**
   * Makes a timestamp without time zone from a date and a local time.
   *
   * @param days The number of days since the epoch 1970-01-01.
   *             Negative numbers represent earlier days.
   * @param nanos The number of nanoseconds within the day since the midnight.
   * @return The number of microseconds since the epoch 1970-01-01 00:00:00Z.
   */
  def makeTimestampNTZ(days: Int, nanos: Long): Long = {
    localDateTimeToMicros(LocalDateTime.of(daysToLocalDate(days), nanosToLocalTime(nanos)))
  }

  /**
   * As [[makeTimestampNTZ]], but returns null where the timestamp overflows, for
   * `try_make_timestamp_ntz`.
   */
  def makeTimestampNTZOrNull(days: Int, nanos: Long): java.lang.Long = {
    try {
      makeTimestampNTZ(days, nanos)
    } catch {
      case NonFatal(_) => null
    }
  }

  /**
   * Makes a nanosecond-precision timestamp without time zone from a date and a local time,
   * flooring the combined value to the target `precision` in [7, 9] (see
   * [[localDateTimeToTimestampNanos]]).
   *
   * @param days The number of days since the epoch 1970-01-01.
   *             Negative numbers represent earlier days.
   * @param nanos The number of nanoseconds within the day since midnight.
   * @param precision The fractional-second precision of the target `TIMESTAMP_NTZ(precision)`.
   * @return The composite `(epochMicros, nanosWithinMicro)` pair since the epoch
   *         1970-01-01 00:00:00Z.
   */
  def makeTimestampNTZNanos(days: Int, nanos: Long, precision: Int): TimestampNanosVal = {
    localDateTimeToTimestampNanos(
      LocalDateTime.of(daysToLocalDate(days), nanosToLocalTime(nanos)), precision)
  }

  /**
   * Makes a timestamp from a date and a local time.
   *
   * @param days The number of days since the epoch 1970-01-01.
   *             Negative numbers represent earlier days.
   * @param nanos The number of nanoseconds within the day since the midnight.
   * @param zoneId The time zone ID at which the operation is performed.
   * @return The number of microseconds since the epoch 1970-01-01 00:00:00Z.
   */
  def makeTimestamp(days: Int, nanos: Long, zoneId: ZoneId): Long = {
    val ldt = LocalDateTime.of(daysToLocalDate(days), nanosToLocalTime(nanos))
    instantToMicros(ldt.atZone(zoneId).toInstant)
  }

  /**
   * Makes a timestamp from a date and a local time with timezone string.
   *
   * @param days The number of days since the epoch 1970-01-01.
   *             Negative numbers represent earlier days.
   * @param nanos The number of nanoseconds within the day since the midnight.
   * @param timezone The time zone string.
   * @return The number of microseconds since the epoch 1970-01-01 00:00:00Z.
   */
  def makeTimestamp(days: Int, nanos: Long, timezone: UTF8String): Long = {
    val zoneId = getZoneId(timezone.toString)
    makeTimestamp(days, nanos, zoneId)
  }

  /**
   * Makes a nanosecond-precision `TIMESTAMP_LTZ(precision)` (precision in [7, 9]) from a date and
   * a local time interpreted in the time zone `zoneId`, preserving the time's sub-microsecond
   * digits up to `precision`. This is the nanosecond counterpart of
   * [[makeTimestamp(days:Int,nanos:Long,zoneId:java\.time\.ZoneId)*]].
   *
   * @param days The number of days since the epoch 1970-01-01.
   *             Negative numbers represent earlier days.
   * @param nanos The number of nanoseconds within the day since midnight.
   * @param precision The fractional-second precision of the target `TIMESTAMP_LTZ(precision)`.
   * @param zoneId The time zone ID at which the operation is performed.
   * @return The composite `(epochMicros, nanosWithinMicro)` pair since the epoch
   *         1970-01-01 00:00:00Z.
   */
  def makeTimestampLTZNanos(
      days: Int,
      nanos: Long,
      precision: Int,
      zoneId: ZoneId): TimestampNanosVal = {
    val ldt = LocalDateTime.of(daysToLocalDate(days), nanosToLocalTime(nanos))
    instantToTimestampNanos(ldt.atZone(zoneId).toInstant, precision)
  }

  /**
   * Makes a nanosecond-precision `TIMESTAMP_LTZ(precision)` from a date and a local time with a
   * time zone string. Used by the `CAST(time AS TIMESTAMP_LTZ(precision))` rewrite, which embeds
   * the resolved session time zone as a string literal.
   */
  def makeTimestampLTZNanos(
      days: Int,
      nanos: Long,
      precision: Int,
      timezone: UTF8String): TimestampNanosVal = {
    makeTimestampLTZNanos(days, nanos, precision, getZoneId(timezone.toString))
  }

  /**
   * Adds a day-time interval to a time.
   *
   * @param time A time in nanoseconds.
   * @param timePrecision The number of digits of the fraction part of time.
   * @param interval A day-time interval in microseconds.
   * @param intervalEndField The rightmost field which the interval comprises of.
   *                         Valid values: 0 (DAY), 1 (HOUR), 2 (MINUTE), 3 (SECOND).
   * @param targetPrecision The number of digits of the fraction part of the resulting time.
   * @return A time value in nanoseconds or throw an arithmetic overflow
   *         if the result out of valid time range [00:00, 24:00).
   */
  def timeAddInterval(
      time: Long,
      timePrecision: Int,
      interval: Long,
      intervalEndField: Byte,
      targetPrecision: Int): Long = {
    val result = MathUtils.addExact(time, MathUtils.multiplyExact(interval, NANOS_PER_MICROS))
    if (0 <= result && result < NANOS_PER_DAY) {
      truncateTimeToPrecision(result, targetPrecision)
    } else {
      throw QueryExecutionErrors.timeAddIntervalOverflowError(
        time, timePrecision, interval, intervalEndField)
    }
  }

  /**
   * As [[timeAddInterval]], but returns null where the result is out of the valid time range,
   * for `try_add` and `try_subtract`.
   */
  def timeAddIntervalOrNull(
      time: Long,
      timePrecision: Int,
      interval: Long,
      intervalEndField: Byte,
      targetPrecision: Int): java.lang.Long = {
    try {
      timeAddInterval(time, timePrecision, interval, intervalEndField, targetPrecision)
    } catch {
      case NonFatal(_) => null
    }
  }

  /**
   * Start boundary of DayTimeInterval bucket index `k`, on the fixed grid anchored at
   * `originMicros`. Sub-day buckets use pure UTC arithmetic; multi-day buckets add the calendar-day
   * part in `zoneId`.
   *
   * `bucketMicros` must be positive; `TimeBucket.checkInputDataTypes` enforces this at
   * analysis time.
   *
   * @param bucketMicros bucket size in microseconds.
   * @param k            bucket index (may be negative).
   * @param originMicros grid alignment anchor, in microseconds since the epoch (UTC).
   * @param zoneId       zone in which calendar-day arithmetic is performed.
   */
  def timeBucketFromIndexDTInterval(
      bucketMicros: Long, k: Long, originMicros: Long, zoneId: ZoneId): Long = {
    val bucketOffset = MathUtils.multiplyExact(k, bucketMicros)

    if (bucketMicros / MICROS_PER_DAY != 0) {
      timestampAddDayTime(originMicros, bucketOffset, zoneId)
    } else {
      // Sub-day bucket stays zone-independent even when k*bucketMicros spans days.
      MathUtils.addExact(originMicros, bucketOffset)
    }
  }

  /**
   * The DayTimeInterval bucket containing `tsMicros`, as `(index, startBoundary)`. The index is
   * returned so callers walking to the next bucket need not search again.
   *
   * `bucketMicros` must be positive; `TimeBucket.checkInputDataTypes` enforces this at
   * analysis time.
   *
   * @param bucketMicros bucket size in microseconds.
   * @param tsMicros     timestamp to bucket, in microseconds since the epoch (UTC).
   * @param originMicros grid alignment anchor, in microseconds since the epoch (UTC).
   * @param zoneId       zone in which calendar-day arithmetic is performed.
   */
  def timeBucketFromTimestampDTInterval(
      bucketMicros: Long, tsMicros: Long, originMicros: Long, zoneId: ZoneId): (Long, Long) = {
    if (bucketMicros / MICROS_PER_DAY != 0) {
      return searchDayBucket(bucketMicros, tsMicros, originMicros, zoneId, IndexAndStart)
    }
    // Sub-day: pure UTC arithmetic, the linear estimate is exact.
    val diff = MathUtils.subtractExact(tsMicros, originMicros)
    val k = MathUtils.floorDiv(diff, bucketMicros)
    (k, timeBucketFromIndexDTInterval(bucketMicros, k, originMicros, zoneId))
  }

  /**
   * The bucket of a day or more containing `tsMicros`, as `(index, startBoundary, nextBoundary)`,
   * where `nextBoundary` is the start of bucket `index + 1`. The search computes it, so a caller
   * that walks to the next bucket need not compute it again. It is the search of
   * [[timeBucketFromTimestampDTInterval]] for a bucket of a day or more, so it finds the same
   * bucket and throws the same exceptions.
   *
   * @param bucketMicros bucket size in microseconds, at least one day.
   * @param tsMicros     timestamp to bucket, in microseconds since the epoch (UTC).
   * @param originMicros grid alignment anchor, in microseconds since the epoch (UTC).
   * @param zoneId       zone in which calendar-day arithmetic is performed.
   */
  def timeBucketAndNextFromTimestampDTInterval(
      bucketMicros: Long,
      tsMicros: Long,
      originMicros: Long,
      zoneId: ZoneId): (Long, Long, Long) = {
    if (bucketMicros < MICROS_PER_DAY) {
      throw SparkException.internalError(
        s"A bucket of $bucketMicros microseconds is under a day.")
    }
    searchDayBucket(bucketMicros, tsMicros, originMicros, zoneId, IndexStartAndNext)
  }

  /**
   * Makes the result of [[searchDayBucket]] from the index of the bucket, its start and the start
   * of the next bucket. Callers pass a shared instance whose apply takes longs, so the search
   * creates no builder, boxes nothing to call it and builds no tuple besides the one it returns.
   */
  private trait DayBucketResult[R] {
    def apply(index: Long, start: Long, next: Long): R
  }

  private object IndexAndStart extends DayBucketResult[(Long, Long)] {
    override def apply(index: Long, start: Long, next: Long): (Long, Long) = (index, start)
  }

  private object IndexStartAndNext extends DayBucketResult[(Long, Long, Long)] {
    override def apply(index: Long, start: Long, next: Long): (Long, Long, Long) =
      (index, start, next)
  }

  /**
   * The search for the bucket of a day or more containing `tsMicros`, shared by
   * [[timeBucketFromTimestampDTInterval]] and [[timeBucketAndNextFromTimestampDTInterval]].
   * It returns `result` applied to the index of the bucket, its start and the start of the next
   * bucket.
   */
  private def searchDayBucket[R](
      bucketMicros: Long,
      tsMicros: Long,
      originMicros: Long,
      zoneId: ZoneId,
      result: DayBucketResult[R]): R = {
    val diff = MathUtils.subtractExact(tsMicros, originMicros)
    val k = MathUtils.floorDiv(diff, bucketMicros)

    def boundary(kk: Long): Long =
      timeBucketFromIndexDTInterval(bucketMicros, kk, originMicros, zoneId)

    // Calendar-day arithmetic makes boundaries drift off the linear grid as offset shifts
    // accumulate between origin and ts. A DST shift (e.g. America/Los_Angeles) is 1h, so the
    // estimate is off by at most one; a date-line shift (e.g. Pacific/Apia 2011) can reach a full
    // bucket, so it can be off by more than one. Step the index until the bucket contains ts: the
    // first loop walks down while the start is past ts, the second walks up while the next start
    // is not, landing on boundary(adjusted) <= ts < boundary(adjusted + 1). The start of the last
    // step is kept, so it is not computed again.
    var adjusted = k
    var start = boundary(adjusted)
    while (start > tsMicros) {
      adjusted = MathUtils.subtractExact(adjusted, 1L)
      start = boundary(adjusted)
    }
    var next = boundary(MathUtils.addExact(adjusted, 1L))
    while (next <= tsMicros) {
      adjusted = MathUtils.addExact(adjusted, 1L)
      start = next
      next = boundary(MathUtils.addExact(adjusted, 1L))
    }
    result(adjusted, start, next)
  }

  /**
   * DayTimeInterval bucketing: the start boundary of the bucket containing `tsMicros`.
   *
   * @param bucketMicros bucket size in microseconds.
   * @param tsMicros     timestamp to bucket, in microseconds since the epoch (UTC).
   * @param originMicros grid alignment anchor, in microseconds since the epoch (UTC).
   * @param zoneId       zone in which calendar-day arithmetic is performed.
   */
  def timeBucketDTInterval(
      bucketMicros: Long, tsMicros: Long, originMicros: Long, zoneId: ZoneId): Long = {
    val (_, start) = timeBucketFromTimestampDTInterval(bucketMicros, tsMicros, originMicros, zoneId)
    start
  }

  /**
   * YearMonthInterval bucketing: bucket k starts at
   * `originZdt.plusMonths(k * bucketMonths)`, matching the instant that
   * `originMicros + INTERVAL '<k * bucketMonths>' MONTH` would produce. The offset of
   * bucket boundaries depends on which side of a DST fold the origin instant resolves to,
   * mirroring `+ INTERVAL '<n>' MONTH` semantics.
   *
   * `bucketMonths` must be positive; `TimeBucket.checkInputDataTypes` enforces this at
   * analysis time.
   *
   * @param bucketMonths bucket size in months.
   * @param tsMicros     timestamp to bucket, in microseconds since the epoch (UTC).
   * @param originMicros grid alignment anchor, in microseconds since the epoch (UTC).
   * @param zoneId       zone in which calendar arithmetic is performed.
   */
  def timeBucketYMInterval(
      bucketMonths: Int, tsMicros: Long, originMicros: Long, zoneId: ZoneId): Long = {
    val originZdt = microsToInstant(originMicros).atZone(zoneId)
    val tsZdt = microsToInstant(tsMicros).atZone(zoneId)
    val rawMonthDiff = (tsZdt.getYear.toLong * 12 + tsZdt.getMonthValue) -
      (originZdt.getYear.toLong * 12 + originZdt.getMonthValue)

    def candidate(kk: Long): Long = instantToMicros(
      originZdt.plusMonths(MathUtils.multiplyExact(kk, bucketMonths.toLong)).toInstant)

    var k = MathUtils.floorDiv(rawMonthDiff, bucketMonths.toLong)
    var c = candidate(k)
    // candidate(k) may overshoot ts within the same calendar month -- either via
    // end-of-month capping (Jan 31 -> Feb 28) or because origin's day/time exceeds ts's.
    // plusMonths is monotonic, so a single step-back suffices.
    if (c > tsMicros) {
      k -= 1
      c = candidate(k)
    }
    c
  }

  /**
   * Nanosecond-precision DayTimeInterval bucketing. `bucketMicros` is an integer number of
   * microseconds, so every bucket boundary `origin + k * bucketSize` carries the same
   * `nanosWithinMicro` remainder as `origin` -- only the choice of `k` needs nanosecond
   * resolution, and only when the micro-level boundary lands on the same microsecond as `ts`:
   * if `origin`'s remainder is larger than `ts`'s there, the true boundary is one bucket earlier.
   */
  def timeBucketDTIntervalNanos(
      bucketMicros: Long,
      ts: TimestampNanosVal,
      origin: TimestampNanosVal,
      zoneId: ZoneId): TimestampNanosVal = {
    val startMicros = timeBucketDTInterval(bucketMicros, ts.epochMicros, origin.epochMicros, zoneId)
    val adjustedStartMicros =
      if (startMicros == ts.epochMicros && origin.nanosWithinMicro > ts.nanosWithinMicro) {
        timeBucketDTInterval(bucketMicros, startMicros - 1, origin.epochMicros, zoneId)
      } else {
        startMicros
      }
    TimestampNanosVal.fromParts(adjustedStartMicros, origin.nanosWithinMicro)
  }

  /**
   * Nanosecond-precision YearMonthInterval bucketing. See
   * [[timeBucketDTIntervalNanos]] for why the result's `nanosWithinMicro` always equals
   * `origin`'s, and why only the choice of `k` needs sub-microsecond resolution.
   */
  def timeBucketYMIntervalNanos(
      bucketMonths: Int,
      ts: TimestampNanosVal,
      origin: TimestampNanosVal,
      zoneId: ZoneId): TimestampNanosVal = {
    val startMicros = timeBucketYMInterval(bucketMonths, ts.epochMicros, origin.epochMicros, zoneId)
    val adjustedStartMicros =
      if (startMicros == ts.epochMicros && origin.nanosWithinMicro > ts.nanosWithinMicro) {
        timeBucketYMInterval(bucketMonths, startMicros - 1, origin.epochMicros, zoneId)
      } else {
        startMicros
      }
    TimestampNanosVal.fromParts(adjustedStartMicros, origin.nanosWithinMicro)
  }

  /**
   * `local` is the string of `micros` in `zoneId`. In the second pass through the hour that repeats
   * when clocks are set back, that string alone reads back as the earlier instant, so this appends
   * the zone offset. All other strings are returned unchanged.
   */
  def addRepeatedHourOffset(local: String, micros: Long, zoneId: ZoneId): String = {
    val instant = microsToInstant(micros)
    val rules = zoneId.getRules
    val offsets = rules.getValidOffsets(LocalDateTime.ofInstant(instant, zoneId))
    if (offsets.size == 2 && rules.getOffset(instant) == offsets.get(1)) {
      local + offsets.get(1).getId
    } else {
      local
    }
  }
}
