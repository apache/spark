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

import java.time.{LocalDate, LocalDateTime, ZoneId, ZoneOffset}

import org.apache.spark.{QueryContext, SparkException}
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.util.DateTimeConstants.MICROS_PER_DAY
import org.apache.spark.sql.catalyst.util.GapFillBins.{EMPTY_RUN, MAX_ADDED_ROWS, MAX_BIN_START, MAX_BIN_START_DAYS, MIN_BIN_START, MIN_BIN_START_DAYS, NO_RUN, Run}
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.types.{DataType, DateType, TimestampNTZType, TimestampType}
import org.apache.spark.unsafe.array.ByteArrayMethods

/**
 * The bin grid of a GAP FILL clause, and the bin starts of the rows that GAP FILL adds next to
 * one input row. Times are days for a DATE time column and microseconds otherwise. A DATE grid
 * is whole days in no time zone. Otherwise the grid is the TIME_BUCKET grid in `zone`, so bins
 * of a day or more of a TIMESTAMP time column follow the calendar days of the session time zone.
 * A TIMESTAMP_NTZ time column gets UTC, which is exact time.
 *
 * [[checkAddedRows]] checks the added rows of one row before any of them is written, and returns
 * the rows before and after that row as two [[GapFillBins.Run]] values. A [[Cursor]] goes through
 * the bin starts of a run in increasing order. Every error that it raises has `context` as its
 * query context.
 *
 * @param isDate whether the time column is a DATE.
 * @param binWidth the bin width in microseconds.
 * @param origin the ALIGN TO value.
 * @param range the start and the end of RANGE BETWEEN.
 * @param maxGap the MAX GAP in microseconds.
 * @param zone the time zone of the grid.
 * @param context the query context of its errors, which is the GAP FILL clause.
 */
class GapFillBins(
    val isDate: Boolean,
    binWidth: Long,
    origin: Long,
    range: Option[(Long, Long)],
    maxGap: Option[Long],
    zone: ZoneId,
    context: QueryContext) {
  // A DATE bin width is a whole number of days.
  private val width = if (isDate) binWidth / MICROS_PER_DAY else binWidth
  private val minBinStart = if (isDate) MIN_BIN_START_DAYS else MIN_BIN_START
  private val maxBinStart = if (isDate) MAX_BIN_START_DAYS else MAX_BIN_START
  private val rangeStart = range.map(_._1).getOrElse(Long.MinValue)
  private val rangeEnd = range.map(_._2).getOrElse(Long.MaxValue)
  // Only a MAX GAP of a day or more, in a zone whose offset changes, adds calendar days that are
  // not 24 hours long. Otherwise adding it is exact time, and `tooLong` needs no zone.
  private val maxGapAddsCalendarDays =
    !isDate && maxGap.exists(_ >= MICROS_PER_DAY) && !zone.getRules.isFixedOffset
  // Whether the bin starts are exact time apart: DATE bins, bins under a day, or a zone whose
  // offset never changes. Then a bin start is the one before plus the width, which needs no
  // ALIGN TO, so with bins under a day a bin start after a time far from ALIGN TO is found while
  // its bin number times the width does not fit in a long. With TIMESTAMP or TIMESTAMP_NTZ bins of
  // a day or more, `binOf` also computes the start of the next bin from its number, as the search
  // of TIME_BUCKET does, so ALIGN TO plus that number times the width must fit in a long, or
  // GAP_FILL_DATETIME_OVERFLOW is raised.
  private val exactBins = isDate || binWidth < MICROS_PER_DAY || zone.getRules.isFixedOffset

  /** Returns the number and the start of the bin that holds `time`. */
  def binOf(time: Long): (Long, Long) = {
    try {
      if (isDate) {
        val index = Math.floorDiv(Math.subtractExact(time, origin), width)
        (index, binStart(index))
      } else if (exactBins && binWidth >= MICROS_PER_DAY) {
        // On an exact grid a day is 24 hours, so the bin is the one of the linear grid, which
        // the calendar search of TIME_BUCKET would also find. The start of the next bin is
        // computed as that search computes it, so GAP FILL fails on the same times as that search.
        val index = Math.floorDiv(Math.subtractExact(time, origin), width)
        Math.addExact(origin, Math.multiplyExact(Math.addExact(index, 1L), width))
        (index, Math.addExact(origin, Math.multiplyExact(index, width)))
      } else {
        DateTimeUtils.timeBucketFromTimestampDTInterval(binWidth, time, origin, zone)
      }
    } catch {
      case _: ArithmeticException => throw QueryExecutionErrors.gapFillOverflowError(context)
    }
  }

  /**
   * Returns the number and the start of the bin that holds `time`, as [[binOf]] does, and the
   * first bin start after it. On a grid whose bins are not exact time apart, that start comes
   * from the same search, so it is not computed again. On an exact grid it is the start plus the
   * width, or Long.MaxValue when that does not fit in a long, which comes after every row.
   */
  def binAndNextOf(time: Long): (Long, Long, Long) = {
    if (exactBins) {
      val (index, start) = binOf(time)
      val next = try {
        Math.addExact(start, width)
      } catch {
        case _: ArithmeticException => Long.MaxValue
      }
      (index, start, next)
    } else {
      try {
        DateTimeUtils.timeBucketAndNextFromTimestampDTInterval(binWidth, time, origin, zone)
      } catch {
        case _: ArithmeticException => throw QueryExecutionErrors.gapFillOverflowError(context)
      }
    }
  }

  /**
   * Checks that a bin start that GAP FILL outputs is between the years 1 and 9999, which is the
   * valid range of DATE, TIMESTAMP and TIMESTAMP_NTZ values, and returns it.
   */
  def checkBinStartYear(binStart: Long): Long = {
    if (binStart < minBinStart || binStart > maxBinStart) {
      throw QueryExecutionErrors.gapFillOverflowError(context)
    }
    binStart
  }

  /**
   * Checks the rows that GAP FILL adds next to a row at `time` before any of them is written: the
   * rows before it when `first` is true, and the rows after it, until `next`, the time of the next
   * row of its series, unless `isLast`. `timeBin` is the number and the start of the bin of
   * `time`, and the first bin start after it, as [[binAndNextOf]] returns them. It returns the
   * rows before and the rows after the row, in this order. The first and the last bin start of
   * each run must be between the years 1 and 9999. Each next bin start of a run is larger than the
   * one before, and none comes after the last one, so all of them are in these years and a
   * [[Cursor]] does not check them again. Then the bins of both runs, counted by their numbers,
   * can be at most [[MAX_ADDED_ROWS]], or GAP_FILL_TOO_MANY_ROWS is raised.
   */
  def checkAddedRows(
      time: Long,
      timeBin: (Long, Long, Long),
      first: Boolean,
      next: Long,
      isLast: Boolean): (Run, Run) = {
    val (leadingFrom, leadingTo) = if (first) leadingRun(time) else NO_RUN
    val leadingBins = runOf(leadingFrom, leadingTo)
    val leading = numBins(leadingBins)
    val (afterFrom, afterTo) = afterRun(time, next, isLast)
    // Unless RANGE BETWEEN starts them later, the rows after the row start right after `time`.
    val afterBins = if (afterFrom == time + 1) {
      runAfterBin(timeBin, afterFrom, afterTo)
    } else {
      runOf(afterFrom, afterTo)
    }
    val after = numBins(afterBins)
    if (leading + after > MAX_ADDED_ROWS) {
      throw QueryExecutionErrors.gapFillTooManyRowsError(leading + after, MAX_ADDED_ROWS, context)
    }
    (leadingBins, afterBins)
  }

  /** Goes through the bin starts of a [[GapFillBins.Run]] of this grid in increasing order. */
  final class Cursor {
    // The next bin start, its number, which is kept only on a grid whose bins are not exact time
    // apart, and the end of the run. No bin start is left when the next one is at the end or after
    // it.
    private var index = 0L
    private var start = 0L
    private var until = 0L

    /** Goes through the bin starts of `run` from its first one. */
    def reset(run: Run): Unit = {
      index = run.index
      start = run.start
      until = run.until
    }

    def hasNext: Boolean = start < until

    /** Returns the next bin start. The caller checks [[hasNext]] first. */
    def next(): Long = {
      val bin = start
      step()
      bin
    }

    // With exact bins, each bin start is the one before plus the width, and the bin number is not
    // needed. Otherwise it is computed from its number, and in a zone that skipped a day two
    // numbers can have the same start, which is added once. A start or a number that does not fit
    // in a long comes after every row.
    private[GapFillBins] def step(): Unit = {
      try {
        if (exactBins) {
          start = Math.addExact(start, width)
        } else {
          val previous = start
          while (start <= previous) {
            index = Math.addExact(index, 1L)
            start = binStart(index)
          }
        }
      } catch {
        case _: ArithmeticException => start = Long.MaxValue
      }
    }

    private[GapFillBins] def run: Run = Run(index, start, until)
  }

  /** Returns a new cursor, which has no bin start until it is reset. */
  def newCursor(): Cursor = new Cursor

  // Returns the start and the end of the rows added before a row at `time`.
  private def leadingRun(time: Long): (Long, Long) = range match {
    // No row comes before the range start, so the gap starts there.
    case Some((start, end)) => if (tooLong(start, time)) NO_RUN else (start, math.min(time, end))
    // Without RANGE BETWEEN, the bin start before an unaligned first row is added. No row comes
    // before it, so MAX GAP does not apply.
    case None => (binOf(time)._2, time)
  }

  // Returns the start and the end of the rows added after a row at `time`.
  private def afterRun(time: Long, next: Long, isLast: Boolean): (Long, Long) = {
    if (!isLast) {
      if (next <= time || tooLong(time, next)) {
        NO_RUN
      } else {
        (math.max(time + 1, rangeStart), math.min(next, rangeEnd))
      }
    } else {
      range match {
        // No row comes at or after the range end, so the gap ends there.
        case Some((start, end)) if time < end && !tooLong(time, end) =>
          (math.max(time + 1, start), end)
        case _ => NO_RUN
      }
    }
  }

  // Returns the number of bins of `run`. It checks the first bin start and the start of the bin
  // that holds `until - 1`, which is the last bin start before `until`. With exact bins, the last
  // bin start is found from the first one, not from ALIGN TO. When the distance to it does not fit
  // in a long, it is after the year 9999.
  private def numBins(run: Run): Long = {
    if (run.isEmpty) {
      0L
    } else {
      checkBinStartYear(run.start)
      if (exactBins) {
        val lastOffset = try {
          Math.subtractExact(run.until - 1, run.start) / width
        } catch {
          case _: ArithmeticException => throw QueryExecutionErrors.gapFillOverflowError(context)
        }
        checkBinStartYear(run.start + lastOffset * width)
        lastOffset + 1
      } else {
        val (lastIndex, lastStart) = binOf(run.until - 1)
        checkBinStartYear(lastStart)
        lastIndex - run.index + 1
      }
    }
  }

  // A gap is too long when `from` plus MAX GAP comes before `to`. MAX GAP is added as `+` and a
  // window RANGE frame add an interval to a TIMESTAMP, and as the grid adds BIN WIDTH: its whole
  // days are calendar days in `zone`, and the rest is exact time. So a gap of n calendar days is
  // not longer than MAX GAP n DAYS, also when the clocks change in it, and 48 HOURS is the same
  // as 2 DAYS. A sum too large for a long comes after every time. Without calendar days, the
  // gap is compared as exact time: a DATE gap counts 24 hours a day, and a gap too long for a
  // long is longer than any MAX GAP.
  private def tooLong(from: Long, to: Long): Boolean = maxGap.exists { max =>
    if (maxGapAddsCalendarDays) {
      try {
        DateTimeUtils.timestampAddDayTime(from, max, zone) < to
      } catch {
        case _: ArithmeticException => false
      }
    } else {
      try {
        val length = Math.subtractExact(to, from)
        (if (isDate) Math.multiplyExact(length, MICROS_PER_DAY) else length) > max
      } catch {
        case _: ArithmeticException => true
      }
    }
  }

  // Steps the bin starts of the checks, which no caller sees.
  private val searchCursor = new Cursor

  // Returns the run of the bin starts in [from, to).
  private def runOf(from: Long, to: Long): Run = {
    if (from >= to) {
      EMPTY_RUN
    } else {
      val (firstIndex, firstStart) = binOf(from)
      if (firstStart < from) {
        runAfter(firstIndex, firstStart, to)
      } else {
        Run(firstIndex, firstStart, to)
      }
    }
  }

  // Returns the run of the bin starts in [from, to) as `runOf` does, where `from` is right after
  // a time whose bin and next bin start are `timeBin`, from `binAndNextOf`. That bin holds the
  // time, so the bin start after it is the first one at or after `from`, and the grid is not
  // searched or stepped again. On a grid whose bins are not exact, its number is one more than the
  // number of that bin. When that bin start does not fit in a long, `runOf` searches the grid, so
  // the bin starts and the errors stay the ones of `runOf`.
  private def runAfterBin(timeBin: (Long, Long, Long), from: Long, to: Long): Run = {
    val (index, _, next) = timeBin
    if (from >= to) {
      EMPTY_RUN
    } else if (next == Long.MaxValue) {
      runOf(from, to)
    } else {
      Run(if (exactBins) index else index + 1, next, to)
    }
  }

  // Returns the run of the bin starts before `until` that starts at the bin after bin number
  // `index`, which starts at `start`.
  private def runAfter(index: Long, start: Long, until: Long): Run = {
    searchCursor.reset(Run(index, start, until))
    searchCursor.step()
    searchCursor.run
  }

  // Returns the start of bin number `index`. It throws an ArithmeticException when the start
  // does not fit in a long.
  private def binStart(index: Long): Long = {
    if (isDate) {
      Math.addExact(origin, Math.multiplyExact(index, width))
    } else {
      DateTimeUtils.timeBucketFromIndexDTInterval(binWidth, index, origin, zone)
    }
  }

}

object GapFillBins {
  /**
   * Returns the grid of the clause values of a GAP FILL expression, which are constants.
   * `timeType` is the type of the time column, and [[gridZone]] gives the time zone of the grid
   * from it and `timeZoneId`. `context` is the query context of the errors of the grid.
   */
  def apply(
      timeType: DataType,
      binWidth: Expression,
      alignTo: Expression,
      rangeStart: Option[Expression],
      rangeEnd: Option[Expression],
      maxGap: Option[Expression],
      timeZoneId: Option[String],
      context: QueryContext): GapFillBins = {
    val zone = gridZone(timeType, timeZoneId)
    // A DATE value is a number of days.
    def value(expression: Expression): Long = expression.eval() match {
      case days: Int => days.toLong
      case micros: Long => micros
      case other => throw SparkException.internalError(
        s"A GAP FILL clause value must be a number of days or microseconds, but got $other.")
    }
    new GapFillBins(
      timeType == DateType,
      value(binWidth),
      value(alignTo),
      for (start <- rangeStart; end <- rangeEnd) yield (value(start), value(end)),
      maxGap.map(value),
      zone,
      context)
  }

  /**
   * Returns the time zone of the grid of a time column of type `timeType`. The analyzer sets
   * `timeZoneId` to the session time zone for a TIMESTAMP time column and leaves it empty for the
   * other types. A TIMESTAMP_NTZ time has no time zone, so its grid is in UTC, which is exact
   * time. A DATE grid is whole days, which no time zone changes, so it gets UTC too. Any other
   * type, and a time zone that does not fit the type, is an internal error.
   */
  private def gridZone(timeType: DataType, timeZoneId: Option[String]): ZoneId =
    (timeType, timeZoneId) match {
      case (TimestampType, Some(sessionZone)) => DateTimeUtils.getZoneId(sessionZone)
      case (TimestampType, None) => throw SparkException.internalError(
        "A GAP FILL time of type TIMESTAMP needs the session time zone.")
      case (TimestampNTZType | DateType, None) => ZoneOffset.UTC
      case (TimestampNTZType | DateType, Some(zoneId)) => throw SparkException.internalError(
        s"A GAP FILL time of type ${timeType.sql} has no time zone, but got $zoneId.")
      case (other, _) =>
        throw SparkException.internalError(s"GAP FILL has no time of type ${other.sql}.")
    }

  // The bin starts that GAP FILL can output, as UTC instants for TIMESTAMP.
  private val MIN_BIN_START: Long =
    DateTimeUtils.localDateTimeToMicros(LocalDateTime.of(1, 1, 1, 0, 0))
  private val MAX_BIN_START: Long =
    DateTimeUtils.localDateTimeToMicros(LocalDateTime.of(9999, 12, 31, 23, 59, 59, 999999000))
  private val MIN_BIN_START_DAYS: Long = LocalDate.of(1, 1, 1).toEpochDay
  private val MAX_BIN_START_DAYS: Long = LocalDate.of(9999, 12, 31).toEpochDay

  /** The most rows that GAP FILL adds next to one row, the array size limit of `sequence`. */
  val MAX_ADDED_ROWS: Long = ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH

  /**
   * The bin starts of the rows that GAP FILL adds on one side of a row: those from `start` to
   * before `until`. Only on a grid whose bins are not exact time apart is `index` the number of
   * the bin that starts at `start`, and only such a grid reads it.
   */
  final case class Run(index: Long, start: Long, until: Long) {
    def isEmpty: Boolean = start >= until
  }

  // The bounds of a run that adds no row, because its start equals its end.
  private val NO_RUN = (0L, 0L)

  // A run that adds no row.
  private val EMPTY_RUN = Run(0L, 0L, 0L)
}
