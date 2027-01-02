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

package org.apache.spark.sql.catalyst.analysis

import java.time.Duration

import org.apache.logging.log4j.Level

import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.expressions.{Abs, Attribute, AttributeReference, AttributeSet, Between, Cast, EvalMode, Expression, IsNull, Literal, TimestampAdd, TimestampAddInterval, TimestampAddYMInterval}
import org.apache.spark.sql.catalyst.expressions.{ToUnixTimestamp, UnixMicros, UnixMillis}
import org.apache.spark.sql.catalyst.expressions.{UnixSeconds, UnixTimestamp}
import org.apache.spark.sql.catalyst.optimizer.SimpleTestOptimizer
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.plans.logical.{EventTimeWatermark, Filter, LeafNode, Statistics}
import org.apache.spark.sql.catalyst.util.DateTimeConstants.MICROS_PER_DAY
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BooleanType, CalendarIntervalType, DataType, DateType, DayTimeIntervalType, DecimalType, DoubleType, FloatType, IntegerType, LongType, Metadata, MetadataBuilder, StringType, TimestampLTZNanosType, TimestampNTZNanosType, TimestampNTZType, TimestampType, VariantType, YearMonthIntervalType}
import org.apache.spark.unsafe.types.{CalendarInterval, TimestampNanosVal}

class StreamingJoinHelperSuite extends AnalysisTest {

  test("state watermark extraction preserves arithmetic term multiplicity") {
    val leftTime = AttributeReference("leftTime", TimestampType)()
    val metadata = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 1000).build()
    val rightTime = AttributeReference("rightTime", TimestampType, metadata = metadata)()
    val left = leftTime.cast(LongType)
    val right = rightTime.cast(LongType)

    val cases = Seq(
      (left > right + 2 + 2, Some(14000L)),
      (left > right - 2 - 2, Some(6000L)),
      (left + left > right, None),
      (left > right + right, None),
      (left > right - right, None))
    cases.foreach { case (condition, expected) =>
      withClue(condition.sql) {
        assert(StreamingJoinHelper.getStateValueWatermark(
          AttributeSet(Seq(leftTime)), AttributeSet(Seq(rightTime)),
          Some(condition), Some(10000L), inexactTermsAsExact = true,
          seesThroughUnixTimeFunctions = false, cutoffConjuncts = CutoffConjuncts.RisingOnly) ===
          expected)
      }
    }
  }

  test("SPARK-62622: no state cutoff from a comparison that repeats a column") {
    val leftTime = AttributeReference("leftTime", TimestampType)()
    val metadata = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 1000).build()
    val rightTime = AttributeReference("rightTime", TimestampType, metadata = metadata)()
    val left = leftTime.cast(LongType)
    val right = rightTime.cast(LongType)
    // A watermark in late November 2026, in milliseconds.
    val watermark = 1796000000000L

    val cases = Seq(
      // Solved by the coefficient, these would give cutoffs in 1998, 2083 and 2026.
      (left + left > right, None),
      (left > right + right, None),
      (left + left > right + right + 10, None),
      // The same bound as the last one, with each column once.
      (left > right + 5, Some(1796000005000L)))
    cases.foreach { case (condition, expected) =>
      withClue(condition.sql) {
        assert(StreamingJoinHelper.getStateValueWatermark(
          AttributeSet(Seq(leftTime)), AttributeSet(Seq(rightTime)),
          Some(condition), Some(watermark), inexactTermsAsExact = true,
          seesThroughUnixTimeFunctions = false,
          cutoffConjuncts = CutoffConjuncts.AnySign) === expected)
      }
    }
  }

  test("SPARK-62622: find a comparison that repeats a column") {
    val leftKey = AttributeReference("leftKey", IntegerType)()
    val leftTime = AttributeReference("leftTime", TimestampType)()
    val metadata = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 1000).build()
    val rightKey = AttributeReference("rightKey", IntegerType)()
    val rightTime = AttributeReference("rightTime", TimestampType, metadata = metadata)()
    val left = leftTime.cast(LongType)
    val right = rightTime.cast(LongType)
    def find(
        condition: Expression,
        other: AttributeSet = AttributeSet(Seq(rightKey, rightTime)))
        : Option[(Expression, Attribute)] =
      StreamingJoinHelper.findComparisonWithRepeatedColumn(
        AttributeSet(Seq(leftKey, leftTime)), other, Some(condition),
        seesThroughUnixTimeFunctions = true)

    val repeatedLeft = left + left > right
    val repeatedRight = left > right + right
    assert(find(leftKey === rightKey && repeatedLeft) === Some((repeatedLeft, leftTime)))
    assert(find(repeatedRight && leftKey === rightKey) === Some((repeatedRight, rightTime)))
    assert(find(left > right + 5 && repeatedLeft) === Some((repeatedLeft, leftTime)))
    // Each half of BETWEEN uses each column once.
    assert(find(Between(left, right, right + 10)) === None)
    assert(find(Between(left + left, right, right + 10)).map(_._2) === Some(leftTime))
    // Each column once, only one input, or no watermark on the other input.
    assert(find(left > right + 5) === None)
    assert(find(left + left > 100) === None)
    assert(find(repeatedLeft, AttributeSet(Seq(rightKey, rightTime.withMetadata(
      new MetadataBuilder().build())))) === None)
    // The search skips these, so the join keeps the generic error: they bound leftTime only from
    // above (for the BETWEEN, in its repeated half), give leftTime terms of both signs, put the
    // watermark on the greater side, where the solver's cutoff would fall as the watermark rises,
    // compare with a column other than the watermark, or have a term that the solver cannot read
    // or evaluate.
    assert(find(left + left < right + 10) === None)
    val between = Between(right, left + left - 10, 100)
    assert(find(between) === None)
    assert(StreamingJoinHelper.getStateValueWatermark(
      AttributeSet(Seq(leftKey, leftTime)), AttributeSet(Seq(rightKey, rightTime)),
      Some(between), Some(1000000L), inexactTermsAsExact = false,
      seesThroughUnixTimeFunctions = true,
      cutoffConjuncts = CutoffConjuncts.AnySign) === None)
    assert(find(left + left - left > right) === None)
    assert(find(left + left + right > 100) === None)
    assert(find(left + left > rightKey + 10) === None)
    assert(find(Abs(left - right) < left + left) === None)
    // A literal that the solver cannot read under a cast to a number.
    assert(find(left + left > right + Literal("10").cast(LongType)) === None)
    assert(find(left + left > right + Literal(null).cast(LongType)) === None)
    // Two watermarked columns of the other input.
    val rightTime2 = AttributeReference("rightTime2", TimestampType, metadata = metadata)()
    assert(find(left + left > right + rightTime2.cast(LongType),
      AttributeSet(Seq(rightTime, rightTime2))) === None)
    // The search reports a comparison exactly when its form with each column once gets a cutoff.
    val timestamp = Literal.create(1767225600000000L, TimestampType).cast(LongType)
    Seq(
      (left + left > right + timestamp, left > right + timestamp),
      (left + left > right + 10, left > right + 10),
      (left + left < right + 10, left < right + 10)).foreach { case (repeated, once) =>
      withClue(repeated.sql) {
        assert(find(repeated).isDefined === StreamingJoinHelper.getStateValueWatermark(
          AttributeSet(Seq(leftKey, leftTime)), AttributeSet(Seq(rightKey, rightTime)),
          Some(once), Some(1000000L), inexactTermsAsExact = false,
          seesThroughUnixTimeFunctions = true,
          cutoffConjuncts = CutoffConjuncts.AnySign).isDefined)
      }
    }
    // Each comparison operator, and each half of BETWEEN.
    Seq(left + left >= right, right + 10 < left + left, right + 10 <= left + left).foreach { c =>
      assert(find(c) === Some((c, leftTime)), c.sql)
    }
    assert(find(left + left <= right + 10) === None)
    val upperHalf = Between(right, left - 100, left + left)
    assert(find(upperHalf) === Some((upperHalf, leftTime)))
    // The first repeated column, reading the smaller side before the greater one.
    val bothRepeated = left + left > right + right + 10
    assert(find(bothRepeated) === Some((bothRepeated, rightTime)))
    // Through a unix time function, the search follows the solver's rules for them: without
    // them, as for a checkpoint written before they existed, the terms are not read at all.
    val throughUnixSeconds =
      UnixSeconds(leftTime) + UnixSeconds(leftTime) > UnixSeconds(rightTime) + 10
    Seq(true -> Some((throughUnixSeconds, leftTime)), false -> None).foreach {
      case (seesThrough, expected) =>
        assert(StreamingJoinHelper.findComparisonWithRepeatedColumn(
          AttributeSet(Seq(leftKey, leftTime)), AttributeSet(Seq(rightKey, rightTime)),
          Some(throughUnixSeconds), seesThrough) === expected, s"seesThrough=$seesThrough")
    }
    // The first comparison that writing each column once makes give a cutoff.
    val boundedFromBelow = left + left > right + 10
    assert(find(left + left < right + 100 && boundedFromBelow) ===
      Some((boundedFromBelow, leftTime)))
  }

  test("find casts of event times to types other than TIMESTAMP") {
    val leftTime = AttributeReference("leftTime", TimestampType)()
    val rightTime = AttributeReference("rightTime", TimestampType)()
    val leftValue = AttributeReference("leftValue", DoubleType)()
    val eventTimes = AttributeSet(Seq(leftTime, rightTime))
    def castsEventTime(e: Expression): Boolean = StreamingJoinHelper.castsEventTime(e, eventTimes)

    Seq[DataType](LongType, IntegerType, DoubleType, FloatType, DecimalType(20, 3),
      DecimalType(20, 6), DecimalType(38, 18), TimestampNTZType, TimestampLTZNanosType(9))
      .foreach { dataType =>
        assert(castsEventTime(leftTime.cast(dataType) > rightTime.cast(dataType)), dataType)
        assert(castsEventTime(rightTime >= leftTime && leftTime.cast(dataType) > 0), dataType)
      }
    // A cast back to TIMESTAMP does not hide a cast of the event time below it.
    assert(castsEventTime(rightTime > Cast(leftTime.cast(DoubleType) + 0.5, TimestampType)))
    // A TIMESTAMP-to-TIMESTAMP cast, and casts of other values, keep the comparison.
    assert(!castsEventTime(Cast(leftTime, TimestampType) > rightTime))
    assert(!castsEventTime(rightTime > leftTime + Cast(Literal(1), LongType)))
    assert(!castsEventTime(rightTime > leftTime && leftValue.cast(LongType) > 0))
    assert(!castsEventTime(leftTime > Cast(Literal(1700000000L), TimestampType)))
  }

  test("find whole days in a zone whose offset changes, and months") {
    val leftTime = AttributeReference("leftTime", TimestampType)()
    val rightTime = AttributeReference("rightTime", TimestampType)()
    val delay = AttributeReference("delay", DayTimeIntervalType())()
    def dayTime(micros: Long): Expression = Literal(micros, DayTimeIntervalType())
    def calendar(months: Int, days: Int, micros: Long): Expression =
      Literal(new CalendarInterval(months, days, micros), CalendarIntervalType)
    def bound(
        interval: Expression,
        zone: Option[String] = Some("America/Los_Angeles")): Expression =
      rightTime <= TimestampAddInterval(leftTime, interval, zone)
    import StreamingJoinHelper.hasCalendarInterval

    assert(hasCalendarInterval(bound(dayTime(MICROS_PER_DAY))))
    assert(hasCalendarInterval(bound(dayTime(-MICROS_PER_DAY))))
    assert(hasCalendarInterval(bound(calendar(0, 1, 0))))
    assert(hasCalendarInterval(bound(dayTime(MICROS_PER_DAY), None)))
    assert(hasCalendarInterval(bound(calendar(1, 0, 0), Some("UTC"))))
    assert(hasCalendarInterval(bound(delay, Some("UTC"))))
    assert(hasCalendarInterval(
      rightTime <= TimestampAddYMInterval(leftTime, Literal(1, YearMonthIntervalType()))))
    assert(hasCalendarInterval(rightTime <= TimestampAdd("DAY", Literal(1), leftTime)))
    // A day is 24 hours in a zone with a fixed offset.
    Seq("UTC", "Etc/GMT+5", "+05:00").foreach { zone =>
      assert(!hasCalendarInterval(bound(dayTime(MICROS_PER_DAY), Some(zone))), zone)
      assert(!hasCalendarInterval(bound(calendar(0, 1, 0), Some(zone))), zone)
    }
    // Spark adds these as fixed durations, or the expression has no interval.
    assert(!hasCalendarInterval(bound(dayTime(MICROS_PER_DAY - 1))))
    assert(!hasCalendarInterval(bound(calendar(0, 0, MICROS_PER_DAY))))
    assert(!hasCalendarInterval(rightTime <= TimestampAdd("HOUR", Literal(25), leftTime)))
    assert(!hasCalendarInterval(rightTime >= leftTime))
  }

  test("SPARK-62839: the least and the most by which adding one constant moves a time") {
    val time = AttributeReference("time", TimestampType)()
    val quantity = AttributeReference("quantity", LongType)()
    val hour = 3600L * 1000000L
    def dayTime(micros: Long, zone: Option[String] = Some("America/Los_Angeles")): Expression =
      TimestampAddInterval(time, Literal(micros, DayTimeIntervalType()), zone)
    def calendar(months: Int, days: Int, micros: Long, zone: String): Expression =
      TimestampAddInterval(time,
        Literal(new CalendarInterval(months, days, micros), CalendarIntervalType), Some(zone))
    import StreamingJoinHelper.constantTimeShiftMicros

    // Exact lengths.
    assert(constantTimeShiftMicros(dayTime(1000000L)) === Some((1000000L, 1000000L)))
    assert(constantTimeShiftMicros(dayTime(-2 * hour)) === Some((-2 * hour, -2 * hour)))
    assert(constantTimeShiftMicros(dayTime(MICROS_PER_DAY, Some("UTC"))) ===
      Some((MICROS_PER_DAY, MICROS_PER_DAY)))
    assert(constantTimeShiftMicros(calendar(0, 0, 1000000L, "America/Los_Angeles")) ===
      Some((1000000L, 1000000L)))
    assert(constantTimeShiftMicros(TimestampAdd("minute", Literal(2L), time)) ===
      Some((120000000L, 120000000L)))
    // Whole days in a zone whose offset changes, give or take its range of UTC offsets.
    assert(constantTimeShiftMicros(dayTime(MICROS_PER_DAY)) ===
      Some((MICROS_PER_DAY - hour, MICROS_PER_DAY + hour)))
    assert(constantTimeShiftMicros(dayTime(36 * hour)) === Some((35 * hour, 37 * hour)))
    assert(constantTimeShiftMicros(calendar(0, 1, hour, "America/Los_Angeles")) ===
      Some((MICROS_PER_DAY, MICROS_PER_DAY + 2 * hour)))
    // A zone that cannot be resolved counts as having every offset from -18 to +18 hours.
    assert(constantTimeShiftMicros(dayTime(MICROS_PER_DAY, None)) ===
      Some((MICROS_PER_DAY - 36 * hour, MICROS_PER_DAY + 36 * hour)))
    // Not known: months, TIMESTAMPADD in DAY or a longer unit, a constant whose value is not
    // known, and a shift beyond the range of microseconds.
    assert(constantTimeShiftMicros(calendar(1, 0, 0L, "UTC")).isEmpty)
    assert(constantTimeShiftMicros(
      TimestampAddYMInterval(time, Literal(1, YearMonthIntervalType()))).isEmpty)
    assert(constantTimeShiftMicros(TimestampAdd("DAY", Literal(1L), time)).isEmpty)
    assert(constantTimeShiftMicros(TimestampAdd("HOUR", quantity, time)).isEmpty)
    assert(constantTimeShiftMicros(TimestampAdd("HOUR", Literal(Long.MaxValue), time)).isEmpty)
    assert(constantTimeShiftMicros(dayTime(Long.MaxValue)).isEmpty)
    assert(constantTimeShiftMicros(time).isEmpty)
    // A TIMESTAMPADD in a unit up to HOUR adds an exact length whatever its quantity, so it is
    // not a calendar interval even when its quantity is not known.
    assert(!StreamingJoinHelper.hasCalendarInterval(TimestampAdd("HOUR", quantity, time)))
  }

  test("V4 range scan offsets come only from comparisons that give exact offsets") {
    val metadata = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 1000).build()
    val leftTime = AttributeReference("leftTime", TimestampType, metadata = metadata)()
    val rightTime = AttributeReference("rightTime", TimestampType, metadata = metadata)()
    val leftExpiry = AttributeReference("leftExpiry", TimestampType)()
    val leftValue = AttributeReference("leftValue", DoubleType)()
    def plus(t: Expression, micros: Long, zone: String = "America/Los_Angeles"): Expression =
      TimestampAddInterval(t, Literal(micros, DayTimeIntervalType()), Some(zone))
    def offsets(condition: Expression, leftProbes: Boolean = true): Option[(Long, Long)] =
      if (leftProbes) {
        StreamingJoinHelper.getRangeScanOffsets(Some(condition), leftTime, rightTime)
      } else {
        StreamingJoinHelper.getRangeScanOffsets(Some(condition), rightTime, leftTime)
      }
    val tenMinutes = 600000000L
    // Each end is the solved bound, less 1 ms for a non-strict comparison, widened by 1 ms.
    val exact = rightTime >= leftTime && rightTime <= plus(leftTime, tenMinutes)
    assert(offsets(exact) === Some((-2000L, 600002000L)))
    assert(offsets(exact, leftProbes = false) === Some((-600002000L, 2000L)))

    // Whole days are exact in a zone with a fixed offset.
    val oneDay = rightTime >= leftTime && rightTime <= plus(leftTime, MICROS_PER_DAY, "UTC")
    assert(offsets(oneDay) === Some((-2000L, 86400002000L)))
    assert(offsets(rightTime >= leftTime && rightTime <= plus(leftTime, MICROS_PER_DAY))
      === None)

    // A comparison the window does not need drops neither end.
    Seq(
      rightTime <= plus(leftExpiry, MICROS_PER_DAY),
      rightTime.cast(LongType) <= leftTime.cast(LongType) + 7200L,
      leftValue.cast(LongType) > 0L).foreach { other =>
      assert(offsets(exact && other) === Some((-2000L, 600002000L)), other.sql)
    }

    // A comparison of one event time with a constant gives an absolute time, not an offset,
    // and a sum of the two event times moves the other way.
    Seq(
      leftTime.cast(DoubleType) >= 1.7e9,
      leftTime.cast(DecimalType(20, 6)) >= Literal(BigDecimal(1.7e9)),
      // No cast of an event time: only the check that the bound moves leaves this out.
      leftTime > Cast(Literal(1700000000L), TimestampType)).foreach { constant =>
      assert(offsets(rightTime >= leftTime && constant) === None, constant.sql)
    }
    assert(offsets(leftTime.cast(DecimalType(20, 6)) + rightTime.cast(DecimalType(20, 6)) >
      Literal(BigDecimal(100)) &&
      rightTime <= plus(leftTime, tenMinutes)) === None)

    // A comparison that casts an event time to another type gives no bound, whatever the type:
    // a DOUBLE rounds an event time far from 1970 by microseconds, and nanosecond timestamps,
    // which a comparison with such a column casts the event time to, are not read by the solver.
    Seq[DataType](DoubleType, DecimalType(20, 6), TimestampLTZNanosType(9)).foreach { dataType =>
      assert(offsets(rightTime.cast(dataType) >= leftTime.cast(dataType) &&
        rightTime <= plus(leftTime, tenMinutes)) === None, dataType)
    }
    assert(offsets(rightTime.cast(DoubleType) > leftTime.cast(DoubleType) - 0.005999 &&
      rightTime <= plus(leftTime, 10000000L)) === None)

    // A bound that is not a whole number of milliseconds: -0.5 ms is solved as 0.
    val subMillisecond = rightTime > plus(leftTime, -500L) && rightTime < plus(leftTime, 1000000L)
    assert(offsets(subMillisecond) === Some((-1000L, 1001000L)))

    // Casts to BIGINT give no bound either, although eviction still reads them.
    assert(offsets(rightTime.cast(LongType) >= leftTime.cast(LongType) + 60L &&
      rightTime.cast(LongType) <= leftTime.cast(LongType) + 120L) === None)
  }

  test("state watermark extraction ignores columns outside both attribute sets") {
    val leftTime = AttributeReference("leftTime", TimestampType)()
    val leftOffset = AttributeReference("leftOffset", LongType)()
    val metadata = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 1000).build()
    val rightTime = AttributeReference("rightTime", TimestampType, metadata = metadata)()
    val rightDelay = AttributeReference("rightDelay", DayTimeIntervalType())()
    val conditions = Seq(
      leftTime > TimestampAddInterval(rightTime, rightDelay),
      leftTime.cast(LongType) + leftOffset > rightTime.cast(LongType))
    val logAppender = new LogAppender("state watermark extraction")
    withLogAppender(logAppender, level = Some(Level.WARN)) {
      conditions.foreach { condition =>
        withClue(condition.sql) {
          // Eviction solves one column of an input at a time, so the other columns of the input
          // are in neither attribute set, and their values are unknown.
          assert(StreamingJoinHelper.getStateValueWatermark(
            AttributeSet(Seq(leftTime)), AttributeSet(Seq(rightTime)),
            Some(condition), Some(10000L), inexactTermsAsExact = false,
            seesThroughUnixTimeFunctions = true,
            cutoffConjuncts = CutoffConjuncts.RisingOnly) === None)
        }
      }
    }
    assert(!logAppender.loggingEvents.exists(
      _.getMessage.getFormattedMessage.contains("Error trying to extract state constraint")))
  }

  test("eviction value of a cast maps a value beyond the TIMESTAMP range to its end") {
    import StreamingJoinHelper.evictionValue
    def nanos(micros: Long): Literal =
      Literal(TimestampNanosVal.fromParts(micros, 0.toShort), TimestampNTZNanosType(9))
    // In -08:00 the largest value lies above the range, and in +09:00 the smallest below it,
    // for a nanosecond and a microsecond TIMESTAMP_NTZ alike.
    Seq(
      (nanos(Long.MaxValue), "-08:00", Long.MaxValue),
      (nanos(Long.MinValue), "+09:00", Long.MinValue),
      (nanos(0L), "-08:00", 8L * 3600 * 1000000),
      (Literal(Long.MaxValue, TimestampNTZType), "-08:00", Long.MaxValue),
      (Literal(Long.MinValue, TimestampNTZType), "+09:00", Long.MinValue),
      (Literal(0L, TimestampNTZType), "-08:00", 8L * 3600 * 1000000)
    ).foreach { case (value, zone, expected) =>
      val cast = Cast(value, TimestampType, Some(zone), EvalMode.ANSI)
      assert(evictionValue(cast).eval() === expected, s"$value $zone")
    }
    Seq(Literal(null, TimestampNTZNanosType(9)), Literal(null, TimestampNTZType)).foreach { v =>
      assert(evictionValue(Cast(v, TimestampType, Some("-08:00"), EvalMode.ANSI)).eval() === null)
    }
    // A cast in TRY mode is read as it is: NULL for a value beyond the range.
    val tryCast = Cast(Literal(Int.MaxValue, DateType), TimestampType, Some("UTC"), EvalMode.TRY)
    assert(evictionValue(tryCast) == tryCast)
    assert(evictionValue(tryCast).eval() === null)
  }

  test("the NULL test of an eviction value tests the source of a cast outside TRY mode") {
    import StreamingJoinHelper.{evictionNullTest, evictionValue}
    val leftDate = AttributeReference("leftDate", DateType)()
    val leftSec = AttributeReference("leftSec", LongType)()
    val expiry = AttributeReference("expiry", TimestampType)()
    assert(evictionNullTest(evictionValue(Cast(leftDate, TimestampType, Some("UTC")))) ==
      IsNull(leftDate))
    assert(evictionNullTest(evictionValue(Cast(leftSec, TimestampType, Some("UTC")))) ==
      IsNull(leftSec))
    val tryCast = Cast(leftDate, TimestampType, Some("UTC"), EvalMode.TRY)
    assert(evictionNullTest(evictionValue(tryCast)) == IsNull(tryCast))
    assert(evictionNullTest(expiry) == IsNull(expiry))
  }

  test("state value watermark column prefers the event time, then TIMESTAMP columns and casts") {
    val metadata = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 1000).build()
    val leftTime = AttributeReference("leftTime", TimestampType, metadata = metadata)()
    val expiry = AttributeReference("expiry", TimestampType)()
    val leftNtz = AttributeReference("leftNtz", TimestampNTZType)()
    val rightTime = AttributeReference("rightTime", TimestampType, metadata = metadata)()
    def column(condition: Expression): Option[Expression] =
      StreamingJoinHelper.getStateValueWatermarkColumn(Seq(expiry, leftTime, leftNtz),
        AttributeSet(Seq(rightTime)), Some(condition), Some(10000L), inexactTermsAsExact = false,
        seesThroughUnixTimeFunctions = true, cutoffConjuncts = CutoffConjuncts.RisingOnly)
        .map(_._1)
    // expiry comes first in input order, but state format 4 probes by the event time.
    assert(column(expiry > rightTime && leftTime > rightTime) === Some(leftTime))
    assert(column(expiry > rightTime) === Some(expiry))
    val ntzCast = Cast(leftNtz, TimestampType, Some("UTC"))
    assert(column(ntzCast > rightTime) === Some(ntzCast))
    assert(column(ntzCast > rightTime && expiry > rightTime) === Some(expiry))
    assert(column(ntzCast >= rightTime && ntzCast <= rightTime) === Some(ntzCast))
    // A cast plus an interval, as in
    // `rightTime < CAST(expirySec AS TIMESTAMP) + INTERVAL 1 SECOND`,
    // is bounded through the cast.
    val expirySec = AttributeReference("expirySec", LongType)()
    val secCast = Cast(expirySec, TimestampType, Some("UTC"))
    assert(StreamingJoinHelper.getStateValueWatermarkColumn(Seq(leftTime, expirySec),
      AttributeSet(Seq(rightTime)),
      Some(rightTime < TimestampAddInterval(secCast, Literal(Duration.ofSeconds(1)))),
      Some(10000L), inexactTermsAsExact = false, seesThroughUnixTimeFunctions = true,
      cutoffConjuncts = CutoffConjuncts.RisingOnly).map(_._1) === Some(secCast))
    // A cast that can fail on a malformed value is picked only in TRY mode.
    val leftString = AttributeReference("leftString", StringType)()
    def stringCast(mode: EvalMode.Value): Cast =
      Cast(leftString, TimestampType, Some("UTC"), mode)
    val leftDouble = AttributeReference("leftDouble", DoubleType)()
    val leftFloat = AttributeReference("leftFloat", FloatType)()
    val leftVariant = AttributeReference("leftVariant", VariantType)()
    for {
      source <- Seq(leftString, leftDouble, leftFloat, leftVariant)
      mode <- Seq(EvalMode.ANSI, EvalMode.LEGACY, EvalMode.TRY)
    } {
      val cast = Cast(source, TimestampType, Some("UTC"), mode)
      assert(StreamingJoinHelper.getStateValueWatermarkColumn(Seq(leftTime, source),
        AttributeSet(Seq(rightTime)), Some(cast > rightTime), Some(10000L),
        inexactTermsAsExact = false, seesThroughUnixTimeFunctions = true,
        cutoffConjuncts = CutoffConjuncts.RisingOnly).map(_._1) ===
        Option.when(mode == EvalMode.TRY)(cast), s"$source $mode")
    }
    // A cast is bounded only by a comparison of the cast itself, not by another expression of
    // its column, such as a cast of interval arithmetic or a cast to DOUBLE.
    val ntzCastPlusTwoHours = Cast(TimestampAddInterval(leftNtz,
      Literal(new CalendarInterval(0, 0, 7200000000L))), TimestampType, Some("UTC"))
    assert(column(rightTime >= ntzCast && rightTime <= ntzCastPlusTwoHours) === None)
    val flag = AttributeReference("flag", BooleanType)()
    assert(StreamingJoinHelper.getStateValueWatermarkColumn(Seq(leftTime, leftString, flag),
      AttributeSet(Seq(rightTime)), Some((rightTime <= stringCast(EvalMode.TRY) || flag) &&
        Cast(rightTime, DoubleType) < Cast(leftString, DoubleType)), Some(10000L),
      inexactTermsAsExact = false, seesThroughUnixTimeFunctions = true,
      cutoffConjuncts = CutoffConjuncts.RisingOnly) === None)

    // Among other TIMESTAMP columns, the first in input order wins.
    val deadline = AttributeReference("deadline", TimestampType)()
    Seq(Seq(leftTime, expiry, deadline) -> expiry, Seq(leftTime, deadline, expiry) -> deadline)
      .foreach { case (inputAttributes, expected) =>
        assert(StreamingJoinHelper.getStateValueWatermarkColumn(inputAttributes,
          AttributeSet(Seq(rightTime)), Some(rightTime <= expiry && rightTime <= deadline),
          Some(10000L), inexactTermsAsExact = false, seesThroughUnixTimeFunctions = true,
          cutoffConjuncts = CutoffConjuncts.RisingOnly).map(_._1) === Some(expected))
      }

    // A column that the condition bounds only from above is skipped.
    val validFrom = AttributeReference("validFrom", TimestampType)()
    val validTo = AttributeReference("validTo", TimestampType)()
    assert(StreamingJoinHelper.getStateValueWatermarkColumn(Seq(leftTime, validFrom, validTo),
      AttributeSet(Seq(rightTime)), Some(rightTime >= validFrom && rightTime <= validTo),
      Some(10000L), inexactTermsAsExact = false, seesThroughUnixTimeFunctions = true,
      cutoffConjuncts = CutoffConjuncts.RisingOnly) ===
      Some((validTo, 9999L)))
  }

  test("state eviction follows the eviction rules") {
    import JoinStateEviction._
    val metadata = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 1000).build()
    val leftTime = AttributeReference("leftTime", TimestampType, metadata = metadata)()
    val expiry = AttributeReference("expiry", TimestampType)()
    val leftDate = AttributeReference("leftDate", DateType)()
    val rightTime = AttributeReference("rightTime", TimestampType, metadata = metadata)()
    val left = Seq(leftTime, expiry, leftDate)
    val defaultRules = JoinEvictionRules(legacyMode = false, evictByBoundedColumn = true,
      evictByOppositeKey = true, inexactTermsAsExact = false, seesThroughUnixTimeFunctions = true,
      wholeInputFallback = false, anySignCutoffs = false, evictWithoutOwnWatermark = true)
    // The rules that a checkpoint of an earlier version restores.
    val withoutFix = defaultRules.copy(evictByBoundedColumn = false, wholeInputFallback = true,
      evictByOppositeKey = false)
    def eviction(
        condition: Expression,
        rules: JoinEvictionRules,
        input: Seq[Attribute] = left,
        keyOrdinal: Option[Int] = None): JoinStateEviction =
      StreamingJoinHelper.stateEviction(input, Seq(rightTime), keyOrdinal, Some(condition), rules)

    val byExpiry = rightTime >= leftTime && rightTime <= expiry
    assert(eviction(byExpiry, defaultRules) === ByValue(expiry, conditionBoundsColumn = true))
    // Without the fix, and in the legacy mode, the cutoff from expiry applies to the event time.
    assert(eviction(byExpiry, withoutFix) === ByValue(leftTime, conditionBoundsColumn = false))
    assert(eviction(byExpiry, JoinEvictionRules.legacy) ===
      ByValue(leftTime, conditionBoundsColumn = false))
    // Both also keep the earlier rule for an event time that the condition bounds.
    assert(eviction(leftTime > rightTime, defaultRules) ===
      ByValue(leftTime, conditionBoundsColumn = true))
    assert(eviction(leftTime > rightTime, withoutFix) ===
      ByValue(leftTime, conditionBoundsColumn = false))
    assert(eviction(leftTime > rightTime, JoinEvictionRules.legacy) ===
      ByValue(leftTime, conditionBoundsColumn = false))
    // A bound only through a DATE column cast to TIMESTAMP evicts by that cast, as for another
    // TIMESTAMP column, and one only through a number gives no eviction. The earlier rules
    // applied both to the event time.
    val leftNumber = AttributeReference("leftNumber", LongType)()
    val dateCast = Cast(leftDate, TimestampType, Some("UTC"))
    assert(eviction(dateCast >= rightTime, defaultRules) ===
      ByValue(leftDate, conditionBoundsColumn = true, cast = Some(dateCast)))
    assert(eviction(rightTime.cast(LongType) <= leftNumber, defaultRules, left :+ leftNumber) ===
      NotEvicted)
    Seq(dateCast >= rightTime, rightTime.cast(LongType) <= leftNumber).foreach { condition =>
      assert(eviction(condition, withoutFix, left :+ leftNumber) ===
        ByValue(leftTime, conditionBoundsColumn = false))
    }
    assert(eviction(leftTime < rightTime, defaultRules) === NotEvicted)
    // A comparison that repeats a column gives no cutoff, so it does not bound the event time.
    val repeated = leftTime.cast(LongType) + leftTime.cast(LongType) > rightTime.cast(LongType)
    val expiryBound =
      expiry > TimestampAddInterval(rightTime, Literal(Duration.ofMinutes(-10)), Some("UTC"))
    assert(eviction(repeated && expiryBound, defaultRules) ===
      ByValue(expiry, conditionBoundsColumn = true))
    assert(eviction(repeated && dateCast >= rightTime, defaultRules) ===
      ByValue(leftDate, conditionBoundsColumn = true, cast = Some(dateCast)))
    // An input without its own watermark is evicted by the TIMESTAMP column that the condition
    // bounds, unless the checkpoint keeps the earlier behavior, which never evicts it.
    assert(eviction(byExpiry, defaultRules, input = Seq(expiry, leftDate)) ===
      ByValue(expiry, conditionBoundsColumn = true))
    Seq(defaultRules.copy(evictWithoutOwnWatermark = false), JoinEvictionRules.legacy).foreach {
      rules => assert(eviction(byExpiry, rules, input = Seq(expiry, leftDate)) === NotEvicted)
    }
    assert(eviction(byExpiry, defaultRules, keyOrdinal = Some(1)) === ByKey(1))

    def cutoff(eviction: ByValue): Option[Long] = StreamingJoinHelper.stateValueCutoff(
      eviction, left, Seq(rightTime),
      Some(byExpiry && leftTime > TimestampAddInterval(rightTime, Literal(Duration.ofSeconds(-5)))),
      Some(10000L), defaultRules)
    // The bounded column is solved on its own, and the whole input takes the lowest cutoff.
    assert(cutoff(ByValue(expiry, conditionBoundsColumn = true)) === Some(9999L))
    assert(cutoff(ByValue(leftTime, conditionBoundsColumn = true)) === Some(5000L))
    assert(cutoff(ByValue(leftTime, conditionBoundsColumn = false)) === Some(5000L))
  }

  // An input without a watermark of its own is never late-filtered. That is safe only because
  // the other input, which has a watermark, is never evicted by a range condition: its cutoff
  // would need a watermark on the input without one. A change that gives it a cutoff, for
  // example through a cast or another column, fails this test, and must also late-filter the
  // input without a watermark, or late rows of that input would silently miss matches.
  test("the watermarked input of a join whose other input has no watermark is never evicted") {
    import JoinStateEviction._
    val metadata = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 1000).build()
    val rightTime = AttributeReference("rightTime", TimestampType, metadata = metadata)()
    val rightEnd = AttributeReference("rightEnd", TimestampType)()
    val leftTime = AttributeReference("leftTime", TimestampType)()
    val leftDate = AttributeReference("leftDate", DateType)()
    val defaultRules = JoinEvictionRules(legacyMode = false, evictByBoundedColumn = true,
      evictByOppositeKey = true, inexactTermsAsExact = false, seesThroughUnixTimeFunctions = true,
      wholeInputFallback = false, anySignCutoffs = false, evictWithoutOwnWatermark = true)
    val rules = Seq(
      defaultRules,
      defaultRules.copy(evictByBoundedColumn = false, wholeInputFallback = true),
      defaultRules.copy(anySignCutoffs = true, inexactTermsAsExact = true),
      JoinEvictionRules.legacy)
    val conditions = Seq(
      rightTime >= TimestampAddInterval(leftTime, Literal(Duration.ofSeconds(-5))),
      rightTime >= leftTime &&
        rightTime <= TimestampAddInterval(leftTime, Literal(Duration.ofMinutes(10))),
      rightEnd >= leftTime,
      rightTime >= Cast(leftDate, TimestampType, Some("UTC")),
      Cast(rightTime, LongType) + Cast(leftTime, LongType) > Literal(100L))
    for (r <- rules; condition <- conditions) {
      assert(StreamingJoinHelper.stateEviction(Seq(rightTime, rightEnd), Seq(leftTime, leftDate),
        None, Some(condition), r) === NotEvicted, s"$condition $r")
    }
  }

  test("eviction rules from the confs") {
    val fixed = JoinEvictionRules(legacyMode = false, evictByBoundedColumn = true,
      evictByOppositeKey = true, inexactTermsAsExact = false, seesThroughUnixTimeFunctions = true,
      wholeInputFallback = false, anySignCutoffs = false, evictWithoutOwnWatermark = true)
    val earlier = fixed.copy(evictByBoundedColumn = false, wholeInputFallback = true)
    // The legacy mode keeps evicting both inputs by the shared key, and never evicts an input
    // without its own watermark.
    val legacyMode = earlier.copy(legacyMode = true, evictByOppositeKey = false,
      evictWithoutOwnWatermark = false)
    // A restored checkpoint keeps the earlier eviction, with the whole-input fallback.
    Seq(
      (true, false) -> fixed,
      (true, true) -> earlier,
      (false, false) -> legacyMode,
      (false, true) -> legacyMode).foreach {
      case ((allowMultiple, legacyEviction), expected) =>
        withSQLConf(
            SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> allowMultiple.toString,
            SQLConf.STREAMING_JOIN_LEGACY_EVICT_BY_EVENT_TIME.key -> legacyEviction.toString) {
          assert(JoinEvictionRules.fromConf(SQLConf.get) === expected)
        }
    }
    // The cutoffs follow their own conf.
    withSQLConf(SQLConf.STREAMING_JOIN_LEGACY_COUNT_INEXACT_CUTOFF_TERMS_AS_EXACT.key -> "true") {
      // An input without its own watermark is evicted only with the cutoff rules of this version.
      assert(JoinEvictionRules.fromConf(SQLConf.get) ===
        fixed.copy(inexactTermsAsExact = true, evictWithoutOwnWatermark = false))
    }
    withSQLConf(
        SQLConf.STREAMING_JOIN_LEGACY_DERIVE_NO_CUTOFF_THROUGH_UNIX_TIME_FUNCTIONS.key -> "true") {
      assert(JoinEvictionRules.fromConf(SQLConf.get) ===
        fixed.copy(seesThroughUnixTimeFunctions = false))
    }
    withSQLConf(SQLConf.STREAMING_JOIN_LEGACY_EVICT_BOTH_INPUTS_BY_SHARED_KEY.key -> "true") {
      assert(JoinEvictionRules.fromConf(SQLConf.get) === fixed.copy(evictByOppositeKey = false))
    }
    withSQLConf(SQLConf.STREAMING_JOIN_LEGACY_USE_ANY_SIGN_CUTOFFS.key -> "true") {
      val earlierCutoffs = JoinEvictionRules.fromConf(SQLConf.get)
      assert(earlierCutoffs ===
        fixed.copy(anySignCutoffs = true, evictWithoutOwnWatermark = false))
      assert(earlierCutoffs.cutoffConjuncts === CutoffConjuncts.AnySign)
    }
    assert(fixed.cutoffConjuncts === CutoffConjuncts.RisingOnly)
    // The legacy mode keeps every earlier rule of eviction.
    assert(legacyMode.cutoffConjuncts === CutoffConjuncts.AnySign)
    assert(JoinEvictionRules.legacy.cutoffConjuncts === CutoffConjuncts.AnySign)
  }

  test("extract watermark from time condition") {
    val attributesToFindConstraintFor = Seq(
      AttributeReference("leftTime", TimestampType)(),
      AttributeReference("leftOther", IntegerType)())
    val metadataWithWatermark = new MetadataBuilder()
      .putLong(EventTimeWatermark.delayKey, 1000)
      .build()
    val attributesWithWatermark = Seq(
      AttributeReference("rightTime", TimestampType, metadata = metadataWithWatermark)(),
      AttributeReference("rightOther", IntegerType)())

    case class DummyLeafNode() extends LeafNode {
      override def output: Seq[Attribute] =
        attributesToFindConstraintFor ++ attributesWithWatermark
      // override computeStats to avoid UnsupportedOperationException.
      override def computeStats(): Statistics = Statistics(sizeInBytes = BigInt(0))
    }

    def watermarkFrom(
        conditionStr: String,
        rightWatermark: Option[Long] = Some(10000),
        inexactTermsAsExact: Boolean = true,
        cutoffConjuncts: CutoffConjuncts = CutoffConjuncts.RisingOnly): Option[Long] = {
      val conditionExpr = Some(conditionStr).map { str =>
        val plan =
          Filter(
            CatalystSqlParser.parseExpression(str),
            DummyLeafNode())
        val optimized = SimpleTestOptimizer.execute(SimpleAnalyzer.execute(plan))
        optimized.asInstanceOf[Filter].condition
      }
      StreamingJoinHelper.getStateValueWatermark(
        AttributeSet(attributesToFindConstraintFor), AttributeSet(attributesWithWatermark),
        conditionExpr, rightWatermark, inexactTermsAsExact, seesThroughUnixTimeFunctions = false,
        cutoffConjuncts = cutoffConjuncts)
    }

    // Test comparison directionality. E.g. if leftTime < rightTime and rightTime > watermark,
    // then cannot define constraint on leftTime.
    assert(watermarkFrom("leftTime > rightTime") === Some(10000))
    assert(watermarkFrom("leftTime >= rightTime") === Some(9999))
    assert(watermarkFrom("leftTime < rightTime") === None)
    assert(watermarkFrom("leftTime <= rightTime") === None)
    assert(watermarkFrom("rightTime > leftTime") === None)
    assert(watermarkFrom("rightTime >= leftTime") === None)
    assert(watermarkFrom("rightTime < leftTime") === Some(10000))
    assert(watermarkFrom("rightTime <= leftTime") === Some(9999))

    // Test type conversions
    assert(watermarkFrom("CAST(leftTime AS LONG) > CAST(rightTime AS LONG)") === Some(10000))
    assert(watermarkFrom("CAST(leftTime AS LONG) < CAST(rightTime AS LONG)") === None)
    assert(watermarkFrom("CAST(leftTime AS DOUBLE) > CAST(rightTime AS DOUBLE)") === Some(10000))
    assert(watermarkFrom("CAST(leftTime AS LONG) > CAST(rightTime AS DOUBLE)") === Some(10000))
    assert(watermarkFrom("CAST(leftTime AS LONG) > CAST(rightTime AS FLOAT)") === Some(10000))
    assert(watermarkFrom("CAST(leftTime AS DOUBLE) > CAST(rightTime AS FLOAT)") === Some(10000))
    assert(watermarkFrom("CAST(leftTime AS STRING) > CAST(rightTime AS STRING)") === None)

    // Test with timestamp type + calendar interval on either side of equation
    // Note: timestamptype and calendar interval don't commute, so less valid combinations to test.
    assert(watermarkFrom("leftTime > rightTime + interval 1 second") === Some(11000))
    assert(watermarkFrom("leftTime + interval 2 seconds > rightTime ") === Some(8000))
    assert(watermarkFrom("leftTime > rightTime - interval 3 second") === Some(7000))
    assert(watermarkFrom("rightTime < leftTime - interval 3 second") === Some(13000))
    assert(watermarkFrom("rightTime - interval 1 second < leftTime - interval 3 second")
      === Some(12000))

    assert(watermarkFrom("leftTime > rightTime + interval '0 00:00:01' day to second")
      === Some(11000))
    assert(watermarkFrom("leftTime + interval '00:00:02' hour to second > rightTime ")
      === Some(8000))
    assert(watermarkFrom("leftTime > rightTime - interval '00:03' minute to second")
      === Some(7000))
    assert(watermarkFrom("rightTime < leftTime - interval '1 20:30:40' day to second")
      === Some(160250000))
    assert(watermarkFrom(
      "rightTime - interval 1 second < leftTime - interval '20:15:32' hour to second")
      === Some(72941000))

    // Test with casted long type + constants on either side of equation
    // Note: long type and constants commute, so more combinations to test.
    // -- Constants on the right
    assert(watermarkFrom("CAST(leftTime AS LONG) > CAST(rightTime AS LONG) + 1") === Some(11000))
    assert(watermarkFrom("CAST(leftTime AS LONG) > CAST(rightTime AS LONG) - 1") === Some(9000))
    assert(watermarkFrom("CAST(leftTime AS LONG) > CAST((rightTime + interval 1 second) AS LONG)")
      === Some(11000))
    assert(watermarkFrom("CAST(leftTime AS LONG) > 2 + CAST(rightTime AS LONG)") === Some(12000))
    assert(watermarkFrom("CAST(leftTime AS LONG) > -0.5 + CAST(rightTime AS LONG)") === Some(9500))
    assert(watermarkFrom("CAST(leftTime AS LONG) - CAST(rightTime AS LONG) > 2") === Some(12000))
    assert(watermarkFrom("-CAST(rightTime AS DOUBLE) + CAST(leftTime AS LONG) > 0.1")
      === Some(10100))
    assert(watermarkFrom("0 > CAST(rightTime AS LONG) - CAST(leftTime AS LONG) + 0.2")
      === Some(10200))
    // -- Constants on the left
    assert(watermarkFrom("CAST(leftTime AS LONG) + 2 > CAST(rightTime AS LONG)") === Some(8000))
    assert(watermarkFrom("1 + CAST(leftTime AS LONG) > CAST(rightTime AS LONG)") === Some(9000))
    assert(watermarkFrom("CAST((leftTime  + interval 3 second) AS LONG) > CAST(rightTime AS LONG)")
      === Some(7000))
    assert(watermarkFrom("CAST(leftTime AS LONG) - 2 > CAST(rightTime AS LONG)") === Some(12000))
    assert(watermarkFrom("CAST(leftTime AS LONG) + 0.5 > CAST(rightTime AS LONG)") === Some(9500))
    assert(watermarkFrom("CAST(leftTime AS LONG) - CAST(rightTime AS LONG) - 2 > 0")
      === Some(12000))
    assert(watermarkFrom("-CAST(rightTime AS LONG) + CAST(leftTime AS LONG) - 0.1 > 0")
      === Some(10100))
    // -- Constants on both sides, mixed types
    assert(watermarkFrom("CAST(leftTime AS LONG) - 2.0 > CAST(rightTime AS LONG) + 1")
      === Some(13000))

    // Test multiple conditions, should return minimum watermark
    assert(watermarkFrom(
      "leftTime > rightTime - interval 3 second AND rightTime < leftTime + interval 2 seconds") ===
      Some(7000))  // first condition wins
    assert(watermarkFrom(
      "leftTime > rightTime - interval 3 second AND rightTime < leftTime + interval 4 seconds") ===
      Some(6000))  // second condition wins

    // Test invalid comparisons
    assert(watermarkFrom("cast(leftTime AS LONG) > leftOther") === None)      // non-time attributes
    assert(watermarkFrom("leftOther > rightOther") === None)                  // non-time attributes
    assert(watermarkFrom("leftOther > rightOther AND leftTime > rightTime") === Some(10000))
    assert(watermarkFrom("cast(rightTime AS DOUBLE) < rightOther") === None)  // non-time attributes
    assert(watermarkFrom("leftTime > rightTime + interval 1 month") === None) // month not allowed

    // Test conjuncts whose cutoff does not rise with the watermark of 10 s, for each rule.
    import CutoffConjuncts._
    Seq[(String, (Option[Long], Option[Long]))](
      "cast(leftTime AS LONG) > 10" -> (None, Some(10000)),
      "CAST(leftTime AS LONG) + CAST(rightTime AS LONG) > 100" -> (None, Some(90000)),
      "100 < CAST(rightTime AS LONG) + CAST(leftTime AS LONG)" -> (None, Some(90000)),
      // The lowest cutoff of the conjuncts that the rule takes.
      "leftTime > rightTime + interval 5 seconds AND cast(leftTime AS LONG) > 10" ->
        (Some(15000), Some(10000)),
      "leftTime > rightTime + interval 95 seconds AND " +
        "CAST(leftTime AS LONG) + CAST(rightTime AS LONG) > 100" -> (Some(105000), Some(90000))
    ).foreach { case (condition, (rising, anySign)) =>
      assert(watermarkFrom(condition) === rising, condition)
      assert(watermarkFrom(condition, cutoffConjuncts = AnySign) === anySign, condition)
    }

    // Test non-positive results
    assert(watermarkFrom("CAST(leftTime AS LONG) > CAST(rightTime AS LONG) - 10") === Some(0))
    assert(watermarkFrom("CAST(leftTime AS LONG) > CAST(rightTime AS LONG) - 100") === Some(-90000))

    // SPARK-61381: unless the terms are read as exact, each inexact term lowers the cutoff by the
    // most it can be off. The first value is the earlier rule's.
    val day = 86400000L
    // The rows for whole days run in America/Los_Angeles, whose UTC offsets span an hour, and in
    // UTC, where a day is always 24 hours.
    def cases(margin: Long): Seq[(String, (Option[Long], Option[Long]))] = Seq(
      // A cast to an integral type drops the fraction of a second: 1 s per cast.
      "CAST(leftTime AS LONG) > CAST(rightTime AS LONG) + 1" -> (Some(11000L), Some(9000L)),
      "CAST(leftTime AS INT) > CAST(rightTime AS INT) + 1" -> (Some(11000L), Some(9000L)),
      "CAST(leftTime AS SHORT) > CAST(rightTime AS LONG) + 1" -> (Some(11000L), Some(9000L)),
      // Rounding to fewer fractional digits than a time has: one unit of the scale per cast.
      "CAST(leftTime AS DECIMAL(20, 0)) > CAST(rightTime AS DECIMAL(20, 0)) + 1" ->
        (Some(11000L), Some(9000L)),
      "CAST(leftTime AS DECIMAL(20, 1)) > CAST(rightTime AS DECIMAL(20, 1)) + 1" ->
        (Some(11000L), Some(10800L)),
      "CAST(leftTime AS DECIMAL(20, 3)) > CAST(rightTime AS DECIMAL(20, 3)) + 1" ->
        (Some(11000L), Some(10998L)),
      // A cast that keeps every fractional digit of its input is exact.
      "CAST(leftTime AS DECIMAL(20, 6)) > CAST(rightTime AS DECIMAL(20, 6)) + 1" ->
        (Some(11000L), Some(11000L)),
      // SPARK-62888: each rounding to DOUBLE lowers the cutoff by 2^-52 of the same bound as for
      // FLOAT, here far below a microsecond, but a cutoff is rounded down to a millisecond.
      "CAST(leftTime AS DOUBLE) > CAST(rightTime AS DOUBLE) + 1" -> (Some(11000L), Some(10999L)),
      "CAST(CAST(leftTime AS LONG) AS INT) > CAST(rightTime AS LONG)" ->
        (Some(10000L), Some(8000L)),
      // A cast of a DOUBLE to an integral type drops a fraction too.
      "CAST(CAST(leftTime AS DOUBLE) AS LONG) > CAST(rightTime AS LONG)" ->
        (Some(10000L), Some(7999L)),
      // Each rounding to FLOAT: 2^-23 of a bound on the values rounded, here a few us.
      "CAST(leftTime AS FLOAT) > CAST(rightTime AS FLOAT)" -> (Some(10000L), Some(9999L)),
      "CAST(leftTime AS DOUBLE) > CAST(rightTime AS FLOAT)" -> (Some(10000L), Some(9999L)),
      "leftOther > rightOther AND CAST(leftTime AS DOUBLE) > CAST(rightTime AS FLOAT) AND " +
        "leftTime > rightTime" -> (Some(10000L), Some(9999L)),
      // Whole days are added in the session time zone: the range of its UTC offsets per
      // addition.
      "leftTime > rightTime + interval 1 day" -> (Some(10000L + day), Some(10000L + day - margin)),
      "leftTime > rightTime + interval 24 hours" ->
        (Some(10000L + day), Some(10000L + day - margin)),
      "leftTime > rightTime + interval 1440 minutes" ->
        (Some(10000L + day), Some(10000L + day - margin)),
      "leftTime > rightTime - interval 1 day" -> (Some(10000L - day), Some(10000L - day - margin)),
      "leftTime > rightTime + interval 7 days" ->
        (Some(10000L + 7 * day), Some(10000L + 7 * day - margin)),
      "rightTime < leftTime - interval '1 20:30:40' day to second" ->
        (Some(160250000L), Some(160250000L - margin)),
      "leftTime > rightTime + interval 1 day + interval 1 day" ->
        (Some(10000L + 2 * day), Some(10000L + 2 * day - 2 * margin)),
      "CAST(leftTime AS LONG) > CAST(rightTime + interval 1 day AS LONG)" ->
        (Some(10000L + day), Some(10000L + day - margin - 2000L)),
      // An interval shorter than a day is added as a fixed duration.
      "leftTime > rightTime + interval 23 hours" ->
        (Some(10000L + 82800000L), Some(10000L + 82800000L)),
      "leftTime > rightTime + interval '23:59:59.999999' hour to second" ->
        (Some(10000L + day - 1), Some(10000L + day - 1)),
      // Months give no cutoff either way.
      "leftTime > rightTime + interval 1 month" -> (None, None))
    Seq("America/Los_Angeles" -> 3600000L, "UTC" -> 0L).foreach { case (zone, margin) =>
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> zone) {
        cases(margin).foreach { case (condition, (exact, conservative)) =>
          assert(watermarkFrom(condition) === exact, s"$condition in $zone")
          assert(watermarkFrom(condition, inexactTermsAsExact = false) === conservative,
            s"$condition in $zone")
        }
      }
    }
    // Near 2023, the bound on the values rounded to FLOAT is about 3.4e9 s, twice the largest of
    // them, so each rounding lowers the cutoff by about 405 s.
    val now = Some(1700000000000L)
    Seq(
      "CAST(leftTime AS FLOAT) > CAST(rightTime AS FLOAT)" ->
        (Some(1700000000000L), Some(1699999189376L)),
      // The FLOAT addition rounds too.
      "CAST(leftTime AS FLOAT) > CAST(rightTime AS FLOAT) + CAST(3600 AS FLOAT)" ->
        (Some(1700003600000L), Some(1700002384062L)),
      // So does the FLOAT subtraction: three roundings. Two would give 1699998589376 and four
      // 1699997778753.
      "CAST(leftTime AS FLOAT) > CAST(rightTime AS FLOAT) - CAST(600 AS FLOAT)" ->
        (Some(1699999400000L), Some(1699998184065L)),
      "CAST(leftTime AS LONG) > CAST(rightTime AS LONG)" ->
        (Some(1700000000000L), Some(1700000000000L - 2000L))
    ).foreach { case (condition, (exact, conservative)) =>
      assert(watermarkFrom(condition, now) === exact, condition)
      assert(watermarkFrom(condition, now, inexactTermsAsExact = false) === conservative,
        condition)
    }

    // SPARK-62888: in 2831 a cast to DOUBLE rounds by microseconds. A left row at
    // 27170975960232998 us still matches a right row 1 us above the watermark, so the cutoff must
    // be below it: the three roundings lower it by about 36 us.
    val far = "CAST(rightTime AS DOUBLE) - 0.005999D < CAST(leftTime AS DOUBLE)"
    assert(watermarkFrom(far, Some(27170975960239L)) === Some(27170975960233L))
    assert(watermarkFrom(far, Some(27170975960239L), inexactTermsAsExact = false) ===
      Some(27170975960232L))
  }

  test("SPARK-62662: cutoffs through unix time functions") {
    val metadata = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 1000).build()
    val leftTime = AttributeReference("leftTime", TimestampType)()
    val rightTime = AttributeReference("rightTime", TimestampType, metadata = metadata)()
    def cutoff(
        condition: Expression,
        seesThroughUnixTimeFunctions: Boolean,
        inexactTermsAsExact: Boolean = false): Option[Long] =
      StreamingJoinHelper.getStateValueWatermark(AttributeSet(Seq(leftTime)),
        AttributeSet(Seq(rightTime)), Some(condition), Some(10000L), inexactTermsAsExact,
        seesThroughUnixTimeFunctions, CutoffConjuncts.RisingOnly)
    def plusOneSecond(t: Expression): Expression =
      TimestampAddInterval(t, Literal(1000000L, DayTimeIntervalType()), Some("UTC"))
    def unixTimestamp(t: Expression): Expression =
      UnixTimestamp(t, Literal("yyyy-MM-dd HH:mm:ss"), Some("UTC"))
    def toUnixTimestamp(t: Expression): Expression =
      ToUnixTimestamp(t, Literal("yyyy-MM-dd HH:mm:ss"), Some("UTC"))
    // unix_millis, unix_seconds, unix_timestamp and to_unix_timestamp round to their unit, so
    // each lowers the cutoff by one unit. A number next to them is in their unit.
    Seq[(Expression, Option[Long])](
      (UnixMicros(leftTime) > UnixMicros(rightTime), Some(10000L)),
      (UnixMicros(leftTime) > UnixMicros(rightTime) + 1000000L, Some(11000L)),
      (UnixMillis(leftTime) > UnixMillis(rightTime), Some(10000L - 2)),
      (UnixMillis(leftTime) > UnixMillis(rightTime) + 1000L, Some(11000L - 2)),
      (UnixMillis(leftTime) >= UnixMillis(rightTime) - 500L, Some(9500L - 2 - 1)),
      (UnixMillis(leftTime) > UnixMillis(plusOneSecond(rightTime)), Some(11000L - 2)),
      (UnixMillis(leftTime) > UnixMillis(rightTime) + 500.0, Some(10500L - 2)),
      (UnixMicros(leftTime) > UnixMicros(rightTime) + 500000.0, Some(10500L)),
      (UnixSeconds(leftTime) > UnixSeconds(rightTime) + 1L, Some(11000L - 2000)),
      (unixTimestamp(leftTime) > unixTimestamp(rightTime) + 1L, Some(11000L - 2000)),
      (toUnixTimestamp(leftTime) > toUnixTimestamp(rightTime) + 1L, Some(11000L - 2000)),
      // A cast to BIGINT is in seconds too.
      (UnixSeconds(leftTime) > rightTime.cast(LongType) + 1L, Some(11000L - 2000)),
      (unixTimestamp(leftTime) > UnixSeconds(rightTime), Some(8000L)),
      // A number cast to TIMESTAMP is in seconds, whatever the unit around it.
      (UnixMicros(leftTime) >
        UnixMicros(rightTime) + UnixMicros(Cast(Literal(2L), TimestampType)), Some(12000L)),
      // Numbers of different units give no cutoff.
      (UnixMillis(leftTime) > UnixSeconds(rightTime), None),
      (UnixMillis(leftTime) > rightTime.cast(LongType), None),
      (unixTimestamp(leftTime) > UnixMillis(rightTime), None),
      // A bound on leftTime from above gives no cutoff.
      (UnixMicros(leftTime) < UnixMicros(rightTime), None)
    ).foreach { case (condition, expected) =>
      assert(cutoff(condition, seesThroughUnixTimeFunctions = true) === expected, condition.sql)
      // The earlier rules give no cutoff through these functions.
      assert(cutoff(condition, seesThroughUnixTimeFunctions = false) === None, condition.sql)
    }
    // The functions keep their margin when the other inexact terms count as exact.
    assert(cutoff(UnixMillis(leftTime) > UnixMillis(rightTime) + 1000L,
      seesThroughUnixTimeFunctions = true, inexactTermsAsExact = true) === Some(11000L - 2))
    assert(cutoff(UnixMillis(leftTime) > UnixMillis(rightTime) + 1000L,
      seesThroughUnixTimeFunctions = true, inexactTermsAsExact = false) === Some(11000L - 2))

    // The cutoff is the lowest over the comparisons, as for casts, so a looser comparison through
    // these functions lowers the cutoff that a tighter interval gives: an hour and 2 s of
    // margins below the watermark instead of 10 minutes.
    val tenMinutesEarlier =
      TimestampAddInterval(rightTime, Literal(-600000000L, DayTimeIntervalType()), Some("UTC"))
    val tightAndLoose =
      leftTime >= tenMinutesEarlier && UnixSeconds(leftTime) >= UnixSeconds(rightTime) - 3600L
    assert(cutoff(tightAndLoose, seesThroughUnixTimeFunctions = false) ===
      Some(10000L - 600000L - 1))
    assert(cutoff(tightAndLoose, seesThroughUnixTimeFunctions = true) ===
      Some(10000L - 3600000L - 2000L - 1))
  }

  test("SPARK-62662: no cutoff through unix time functions of both times with one sign") {
    val metadata = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 1000).build()
    val leftTime = AttributeReference("leftTime", TimestampType)()
    val rightTime = AttributeReference("rightTime", TimestampType, metadata = metadata)()
    def cutoff(
        condition: Expression,
        seesThroughUnixTimeFunctions: Boolean,
        cutoffConjuncts: CutoffConjuncts = CutoffConjuncts.RisingOnly): Option[Long] =
      StreamingJoinHelper.getStateValueWatermark(AttributeSet(Seq(leftTime)),
        AttributeSet(Seq(rightTime)), Some(condition), Some(1700000000000L),
        inexactTermsAsExact = false, seesThroughUnixTimeFunctions, cutoffConjuncts)
    // A later rightTime far above the watermark lowers the bound on leftTime without limit.
    Seq(
      UnixSeconds(leftTime) + UnixSeconds(rightTime) > 3400000000L,
      UnixSeconds(leftTime) > Literal(3400000000L) - UnixSeconds(rightTime),
      UnixMillis(leftTime) + UnixMillis(rightTime) > 3400000000000L,
      UnixTimestamp(leftTime, Literal("yyyy-MM-dd HH:mm:ss"), Some("UTC")) +
        UnixTimestamp(rightTime, Literal("yyyy-MM-dd HH:mm:ss"), Some("UTC")) > 3400000000L
    ).foreach { condition =>
      Seq(true, false).foreach { seesThrough =>
        Seq(CutoffConjuncts.RisingOnly, CutoffConjuncts.AnySign).foreach { conjuncts =>
          assert(cutoff(condition, seesThrough, conjuncts) === None, condition.sql)
        }
      }
    }
    // The same form through casts gets no cutoff either, unless every sign gives one, as in
    // earlier versions, which solve casts.
    val castSum = leftTime.cast(LongType) + rightTime.cast(LongType) > 3400000000L
    assert(cutoff(castSum, seesThroughUnixTimeFunctions = true) === None)
    assert(cutoff(castSum, seesThroughUnixTimeFunctions = true, CutoffConjuncts.AnySign) ===
      Some(1699999998000L))
  }

  test("SPARK-61381: the FLOAT cutoff never falls as the watermark rises") {
    val metadata = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 1000).build()
    val leftTime = AttributeReference("leftTime", TimestampType)()
    val rightTime = AttributeReference("rightTime", TimestampType, metadata = metadata)()
    // Three roundings to FLOAT. Their bound crosses 2^32 s near a watermark of 2^31 s.
    val condition =
      leftTime.cast(FloatType) >= rightTime.cast(FloatType) - Literal(600.0f)
    val cutoffs = (2147483448L to 2147483698L by 10L).map { seconds =>
      StreamingJoinHelper.getStateValueWatermark(AttributeSet(Seq(leftTime)),
        AttributeSet(Seq(rightTime)), Some(condition), Some(seconds * 1000), false,
        seesThroughUnixTimeFunctions = false, cutoffConjuncts = CutoffConjuncts.RisingOnly).get
    }
    cutoffs.sliding(2).foreach { case Seq(earlier, later) =>
      assert(earlier <= later, cutoffs)
    }
  }

  test("SPARK-61381: whole days lower the cutoff by the range of their zone's offsets") {
    val metadata = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 1000).build()
    val leftTime = AttributeReference("leftTime", TimestampType)()
    val rightTime = AttributeReference("rightTime", TimestampType, metadata = metadata)()
    def plus(t: Expression, interval: Literal, zone: Option[String]): Expression =
      TimestampAddInterval(t, interval, zone)
    def cutoff(condition: Expression, inexactTermsAsExact: Boolean = false): Option[Long] =
      StreamingJoinHelper.getStateValueWatermark(AttributeSet(Seq(leftTime)),
        AttributeSet(Seq(rightTime)), Some(condition), Some(10000L), inexactTermsAsExact,
        seesThroughUnixTimeFunctions = false, cutoffConjuncts = CutoffConjuncts.RisingOnly)
    val day = 86400000L
    val hour = 3600000L
    val oneDay = Literal(MICROS_PER_DAY, DayTimeIntervalType())
    def calendar(days: Int, micros: Long): Literal =
      Literal(new CalendarInterval(0, days, micros), CalendarIntervalType)

    Seq[(Option[String], Long)](
      // A zone with a fixed offset: a day is always 24 hours.
      Some("UTC") -> 0L,
      Some("Etc/GMT+5") -> 0L,
      Some("+05:00") -> 0L,
      // The UTC offsets of America/Los_Angeles span one hour.
      Some("America/Los_Angeles") -> hour,
      // Over its whole history: Lord Howe has had standard offsets of +10:00 and +10:30, and DST
      // of +11:00 and +11:30; Samoa skipped a day in 2011.
      Some("Australia/Lord_Howe") -> 90 * 60 * 1000L,
      Some("Pacific/Apia") -> 91800000L,
      // A zone that is missing or cannot be resolved can have any offset from -18 to +18 hours.
      None -> 36 * hour,
      Some("Not/A_Zone") -> 36 * hour
    ).foreach { case (zone, margin) =>
      withClue(zone) {
        assert(cutoff(leftTime > plus(rightTime, oneDay, zone), inexactTermsAsExact = true) ===
          Some(10000L + day))
        assert(cutoff(leftTime > plus(rightTime, oneDay, zone)) === Some(10000L + day - margin))
        assert(cutoff(leftTime > plus(rightTime, calendar(1, 0L), zone)) ===
          Some(10000L + day - margin))
        assert(cutoff(leftTime > plus(rightTime, calendar(-2, 5000000L), zone)) ===
          Some(10000L - 2 * day + 5000L - margin))
        // Each addition counts once.
        assert(cutoff(leftTime > plus(plus(rightTime, oneDay, zone), oneDay, zone)) ===
          Some(10000L + 2 * day - 2 * margin))
        // Microseconds are added as a fixed duration, however many days they add up to.
        assert(cutoff(leftTime > plus(rightTime, calendar(0, 2 * MICROS_PER_DAY), zone)) ===
          Some(10000L + 2 * day))
      }
    }
    // Each addition counts the range of its own zone.
    assert(cutoff(leftTime >
      plus(plus(rightTime, oneDay, Some("UTC")), oneDay, Some("America/Los_Angeles"))) ===
      Some(10000L + 2 * day - hour))
  }

  test("SPARK-62899: TIMESTAMP literal in range condition under cast and unix_seconds") {
    val metadata = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 1000).build()
    val leftTime = AttributeReference("leftTime", TimestampType)()
    val rightTime = AttributeReference("rightTime", TimestampType, metadata = metadata)()
    def cutoff(
        condition: Expression,
        watermarkMs: Long,
        seesThroughUnixTimeFunctions: Boolean = true): Option[Long] =
      StreamingJoinHelper.getStateValueWatermark(AttributeSet(Seq(leftTime)),
        AttributeSet(Seq(rightTime)), Some(condition), Some(watermarkMs),
        inexactTermsAsExact = false, seesThroughUnixTimeFunctions, CutoffConjuncts.RisingOnly)

    val tenSecondsTs = Literal(10000000L, TimestampType)
    val castPlus = leftTime.cast(DoubleType) > rightTime.cast(DoubleType) +
      tenSecondsTs.cast(DoubleType)
    // Rules that do not see through unix time functions give a TIMESTAMP literal inside a cast
    // no terms, so checkpoints written before Spark 4.5 keep their earlier cutoffs.
    Seq(CutoffConjuncts.RisingOnly, CutoffConjuncts.AnySign).foreach { conjuncts =>
      assert(StreamingJoinHelper.getStateValueWatermark(AttributeSet(Seq(leftTime)),
        AttributeSet(Seq(rightTime)), Some(castPlus), Some(10000L),
        inexactTermsAsExact = false, seesThroughUnixTimeFunctions = false, conjuncts) === None)
    }
    // The roundings to DOUBLE lower both cutoffs by less than a microsecond (SPARK-62888).
    assert(cutoff(castPlus, 10000L) === Some(19999L))
    assert(cutoff(leftTime.cast(DoubleType) > rightTime.cast(DoubleType) -
      tenSecondsTs.cast(DoubleType), 20000L) === Some(9999L))

    // Each of the three UnixSeconds calls lowers the cutoff by 1 second.
    assert(cutoff(UnixSeconds(leftTime) > UnixSeconds(rightTime) + UnixSeconds(tenSecondsTs),
      10000L) === Some(17000L))
    assert(cutoff(UnixSeconds(leftTime) > UnixSeconds(rightTime) - UnixSeconds(tenSecondsTs),
      20000L) === Some(7000L))

    // The literal gives its microseconds whatever the unit of its conversion: each of the three
    // UnixMillis calls lowers the cutoff by 1 millisecond, and the UnixMicros calls by nothing.
    assert(cutoff(UnixMillis(leftTime) > UnixMillis(rightTime) + UnixMillis(tenSecondsTs),
      10000L) === Some(19997L))
    assert(cutoff(UnixMicros(leftTime) > UnixMicros(rightTime) + UnixMicros(tenSecondsTs),
      10000L) === Some(20000L))

    // Null TIMESTAMP literal yields no cutoff.
    val nullTs = Literal(null, TimestampType)
    assert(cutoff(leftTime.cast(DoubleType) > rightTime.cast(DoubleType) +
      nullTs.cast(DoubleType), 10000L) === None)

    // A bare TIMESTAMP literal gives no cutoff and does not cap another conjunct under AnySign.
    val bareLit = Literal(5000000L, TimestampType)
    val bareLitOnly = leftTime > bareLit
    val bareLitWithRange = (leftTime > rightTime) && bareLitOnly
    Seq(CutoffConjuncts.RisingOnly, CutoffConjuncts.AnySign).foreach { conjuncts =>
      assert(StreamingJoinHelper.getStateValueWatermark(AttributeSet(Seq(leftTime)),
        AttributeSet(Seq(rightTime)), Some(bareLitOnly), Some(100000L),
        inexactTermsAsExact = false, seesThroughUnixTimeFunctions = true, conjuncts) === None)
      assert(StreamingJoinHelper.getStateValueWatermark(AttributeSet(Seq(leftTime)),
        AttributeSet(Seq(rightTime)), Some(bareLitWithRange), Some(100000L),
        inexactTermsAsExact = false, seesThroughUnixTimeFunctions = true, conjuncts) ===
        Some(100000L))
    }
  }

  test("the equality key that evicts each input is the other input's watermarked key") {
    val watermark = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 0L).build()
    val la = AttributeReference("la", TimestampType, metadata = watermark)()
    val lb = AttributeReference("lb", TimestampType)()
    val ra = AttributeReference("ra", TimestampType)()
    val rb = AttributeReference("rb", TimestampType, metadata = watermark)()
    val rules = JoinEvictionRules.fromConf(new SQLConf)
    def ordinal(forLeftInput: Boolean, leftKeys: Seq[Expression], rightKeys: Seq[Expression],
        rules: JoinEvictionRules = rules): Option[Int] =
      StreamingJoinHelper.stateKeyOrdinalForWatermark(forLeftInput, leftKeys, rightKeys,
        rightKeys.collect { case a: Attribute => a }, rules)
    assert(ordinal(forLeftInput = true, Seq(la, lb), Seq(ra, rb)) === Some(1))
    assert(ordinal(forLeftInput = false, Seq(la, lb), Seq(ra, rb)) === Some(0))
    // Without a watermarked key of the other input, both inputs use the first watermarked key of
    // the left input, or else of the right input.
    assert(ordinal(forLeftInput = true, Seq(la, lb), Seq(ra, ra)) === Some(0))
    assert(ordinal(forLeftInput = false, Seq(lb, lb), Seq(ra, rb)) === Some(1))
    // So do the legacy mode and a checkpoint that keeps the shared key.
    Seq(JoinEvictionRules.legacy, rules.copy(evictByOppositeKey = false)).foreach { r =>
      Seq(true, false).foreach { forLeftInput =>
        assert(ordinal(forLeftInput, Seq(la, lb), Seq(ra, rb), r) === Some(0))
      }
    }
    // The watermark comes from the right input's output, which late-row filtering compares, not
    // from the key's reference. A reference that carries a watermark that its column does not
    // have is skipped, and one that lacks the watermark of its column counts. The stale reference
    // sits at the shared position, so a key choice that trusted it would keep that key.
    val rc = AttributeReference("rc", TimestampType)()
    val staleRc = rc.withMetadata(watermark)
    assert(StreamingJoinHelper.stateKeyOrdinalForWatermark(true, Seq(la, lb), Seq(staleRc, rb),
      Seq(rc, rb), rules) === Some(1))
    val bareRb = rb.withMetadata(Metadata.empty)
    assert(StreamingJoinHelper.stateKeyOrdinalForWatermark(true, Seq(la, lb), Seq(ra, bareRb),
      Seq(ra, rb), rules) === Some(1))
  }
  // A later row of the right input passes late-row filtering only with its watermarked column
  // above the watermark. When the right key at the shared position is that column, or that column
  // shifted forward, such a row matches only left rows whose shared key is above the watermark, so
  // the left input keeps the shared key, as earlier versions did. Else the left input moves to the
  // right key that is the watermarked column.
  test("the left input keeps the shared key when the right key there is the watermarked column") {
    val watermark = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 0L).build()
    val la = AttributeReference("la", TimestampType, metadata = watermark)()
    val lb = AttributeReference("lb", TimestampType)()
    val ra = AttributeReference("ra", TimestampType)()
    val rb = AttributeReference("rb", TimestampType, metadata = watermark)()
    val rules = JoinEvictionRules.fromConf(new SQLConf)
    def shifted(key: Expression, seconds: Long): Expression =
      TimestampAddInterval(key, Literal(Duration.ofSeconds(seconds)), Some("UTC"))
    def ordinal(leftKeys: Seq[Expression], rightKeys: Seq[Expression],
        rightOutput: Seq[Attribute]): Option[Int] =
      StreamingJoinHelper.stateKeyOrdinalForWatermark(
        forLeftInput = true, leftKeys, rightKeys, rightOutput, rules)
    // lb = rb AND la = rb: eviction of the left input by la = rb loses no match.
    assert(ordinal(Seq(lb, la), Seq(rb, rb), Seq(rb)) === Some(1))
    // la = rb + 10 s AND lb = rb: the right key at the shared position is rb shifted forward.
    assert(ordinal(Seq(la, lb), Seq(shifted(rb, 10), rb), Seq(rb)) === Some(0))
    // A shift of zero or by a calendar interval with only non-negative fields counts too, but
    // not one with a negative field, even when another field is positive.
    def shiftedBy(key: Expression, months: Int, days: Int): Expression = TimestampAddInterval(key,
      Literal(new CalendarInterval(months, days, 0L), CalendarIntervalType), Some("UTC"))
    assert(ordinal(Seq(la, lb), Seq(shifted(rb, 0), rb), Seq(rb)) === Some(0))
    assert(ordinal(Seq(la, lb), Seq(shiftedBy(rb, 0, 1), rb), Seq(rb)) === Some(0))
    assert(ordinal(Seq(la, lb), Seq(shiftedBy(rb, 1, -40), rb), Seq(rb)) === Some(1))
    // la = rb - 10 s AND lb = rb: a later right row can have rb - 10 s at or below the
    // watermark, so the left input moves to lb = rb.
    assert(ordinal(Seq(la, lb), Seq(shifted(rb, -10), rb), Seq(rb)) === Some(1))
    // la = ra AND lb = rb: the right key at the shared position is another column.
    assert(ordinal(Seq(la, lb), Seq(ra, rb), Seq(ra, rb)) === Some(1))
    // The watermarked key is on the right only: that key is the shared one.
    assert(ordinal(Seq(lb, lb), Seq(ra, rb), Seq(ra, rb)) === Some(1))
    // No key reference carries the watermark, as with columns taken before the right input's
    // withWatermark, so there is no shared key and the left input is evicted as earlier versions
    // did, even though the right input's output has a watermarked column among its keys.
    val bareRb = rb.withMetadata(Metadata.empty)
    assert(ordinal(Seq(lb, lb), Seq(ra, bareRb), Seq(ra, rb)) === None)
    // The legacy mode and a checkpoint that keeps the shared key do not move the left input.
    Seq(JoinEvictionRules.legacy, rules.copy(evictByOppositeKey = false)).foreach { r =>
      assert(StreamingJoinHelper.stateKeyOrdinalForWatermark(
        true, Seq(la, lb), Seq(ra, rb), Seq(ra, rb), r) === Some(0))
    }
  }
}
