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
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, AttributeSet, Cast, Expression, Literal, TimestampAdd, TimestampAddInterval, TimestampAddYMInterval}
import org.apache.spark.sql.catalyst.expressions.{ToUnixTimestamp, UnixMicros, UnixMillis}
import org.apache.spark.sql.catalyst.expressions.{UnixSeconds, UnixTimestamp}
import org.apache.spark.sql.catalyst.optimizer.SimpleTestOptimizer
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.plans.logical.{EventTimeWatermark, Filter, LeafNode, Statistics}
import org.apache.spark.sql.catalyst.util.DateTimeConstants.MICROS_PER_DAY
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{CalendarIntervalType, DataType, DateType, DayTimeIntervalType, DecimalType, DoubleType, FloatType, IntegerType, LongType, MetadataBuilder, TimestampLTZNanosType, TimestampNTZType, TimestampType, YearMonthIntervalType}
import org.apache.spark.unsafe.types.CalendarInterval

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
          seesThroughUnixTimeFunctions = false) === expected)
      }
    }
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
            seesThroughUnixTimeFunctions = true) === None)
        }
      }
    }
    assert(!logAppender.loggingEvents.exists(
      _.getMessage.getFormattedMessage.contains("Error trying to extract state constraint")))
  }

  test("a cutoff solved for another column than the event time keeps the earlier minimum") {
    val metadata = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 1000).build()
    val leftTime = AttributeReference("leftTime", TimestampType, metadata = metadata)()
    val expiry = AttributeReference("expiry", TimestampType)()
    val rightTime = AttributeReference("rightTime", TimestampType, metadata = metadata)()
    def cutoff(condition: Expression): Option[Long] = StreamingJoinHelper.getStateValueWatermark(
      AttributeSet(Seq(leftTime, expiry)), AttributeSet(Seq(rightTime)), Some(condition),
      Some(100000L))
    val constant = leftTime.cast(LongType) > 10
    // The cutoff from expiry applies to leftTime on the whole-input path, so the constant caps it.
    assert(cutoff(rightTime <= expiry && constant) === Some(10000L))
    // A cutoff on leftTime itself is not capped.
    assert(cutoff(leftTime > rightTime && constant) === Some(100000L))
    assert(cutoff(leftTime.cast(LongType) + rightTime.cast(LongType) > 100) === None)
  }

  test("a cutoff through a truncating cast keeps the earlier minimum") {
    val metadata = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 1000).build()
    val leftTime = AttributeReference("leftTime", TimestampType, metadata = metadata)()
    val rightTime = AttributeReference("rightTime", TimestampType, metadata = metadata)()
    def cutoff(condition: Expression): Option[Long] = StreamingJoinHelper.getStateValueWatermark(
      AttributeSet(Seq(leftTime)), AttributeSet(Seq(rightTime)), Some(condition), Some(100000L))
    val truncating = leftTime.cast(LongType) >= rightTime.cast(LongType) - 5
    assert(cutoff(truncating) === Some(94999L))
    assert(cutoff(truncating && leftTime.cast(LongType) > 10) === Some(10000L))
    // Casts that round, or keep too few digits, count too. One that keeps every digit does not.
    Seq[(DataType, Option[Long])](DecimalType(10, 0) -> Some(10000L), FloatType -> Some(10000L),
        DecimalType(16, 6) -> Some(94999L)).foreach { case (dataType, expected) =>
      assert(cutoff(leftTime.cast(dataType) >= rightTime.cast(dataType) - 5 &&
        leftTime.cast(LongType) > 10) === expected, dataType)
    }
    // A cast to DECIMAL keeps every digit of a TIMESTAMP only with a scale of 6 or more, and a cast
    // from DECIMAL only with a scale at least that of its input. One from DOUBLE can round.
    Seq[(Expression => Expression, Option[Long])](
        (_.cast(DecimalType(16, 5)), Some(10000L)),
        (_.cast(DecimalType(20, 6)).cast(DecimalType(20, 3)), Some(10000L)),
        (_.cast(DoubleType).cast(DecimalType(20, 6)), Some(10000L)),
        (_.cast(DecimalType(20, 6)).cast(DecimalType(22, 6)), Some(94999L)))
      .foreach { case (cast, expected) =>
        assert(cutoff(cast(leftTime) >= cast(rightTime) - 5 &&
          leftTime.cast(LongType) > 10) === expected, cast(leftTime))
      }
    // The sum gives no cutoff that rises with the watermark, so it does not count.
    assert(cutoff(leftTime > rightTime &&
      leftTime.cast(LongType) + rightTime.cast(LongType) > 100) === Some(100000L))
  }

  test("a cutoff through whole days added to a TIMESTAMP keeps the earlier minimum") {
    val metadata = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 1000).build()
    val leftTime = AttributeReference("leftTime", TimestampType, metadata = metadata)()
    val rightTime = AttributeReference("rightTime", TimestampType, metadata = metadata)()
    def cutoff(condition: Expression, risingCutoffsOnly: Boolean = true): Option[Long] =
      StreamingJoinHelper.getStateValueWatermark(AttributeSet(Seq(leftTime)),
        AttributeSet(Seq(rightTime)), Some(condition), Some(100000000L), risingCutoffsOnly)
    def plus(time: Expression, interval: Duration, zone: String): Expression =
      TimestampAddInterval(time, Literal(interval), Some(zone))
    val day = Duration.ofDays(1)
    Seq(leftTime.cast(LongType) > 10,
        leftTime.cast(LongType) + rightTime.cast(LongType) > 100).foreach { cap =>
      Seq[String => Expression](
          zone => rightTime <= plus(leftTime, day, zone),
          zone => leftTime >= plus(rightTime, day.negated(), zone)).foreach { bound =>
        // Also in UTC, so that the result does not change with the session time zone.
        Seq("America/Los_Angeles", "UTC").foreach { zone =>
          val condition = bound(zone) && cap
          assert(cutoff(condition) === cutoff(condition, risingCutoffsOnly = false), condition)
          assert(cutoff(condition) !== Some(13599999L), condition)
        }
      }
      // Less than a day is added as an exact number of microseconds.
      assert(cutoff(rightTime <= plus(leftTime, Duration.ofHours(23), "America/Los_Angeles") &&
        cap) === Some(17199999L))
    }
  }

  test("state value watermark column skips another column with an inexact cutoff when the " +
      "event time is held back") {
    val metadata = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 1000).build()
    val leftTime = AttributeReference("leftTime", TimestampType, metadata = metadata)()
    val expiry = AttributeReference("expiry", TimestampType)()
    val rightTime = AttributeReference("rightTime", TimestampType, metadata = metadata)()
    def column(condition: Expression): Option[Attribute] =
      StreamingJoinHelper.getStateValueWatermarkColumn(Seq(leftTime, expiry),
        AttributeSet(Seq(rightTime)), Some(condition), Some(100000000L)).map(_._1)
    val inexact = expiry.cast(LongType) >= rightTime.cast(LongType)
    // The pick orders state format 4 state, so it does not change with the session time zone.
    def dayInterval(zone: String): Expression =
      rightTime <= TimestampAddInterval(expiry, Literal(Duration.ofDays(1)), Some(zone))
    Seq(leftTime.cast(LongType) > 10,
        leftTime.cast(LongType) + rightTime.cast(LongType) > 100).foreach { cap =>
      assert(column(inexact && cap) === None, cap)
      Seq("Europe/Paris", "UTC").foreach { zone =>
        assert(column(dayInterval(zone) && cap) === None, zone)
      }
      assert(column(rightTime <= expiry && cap) === Some(expiry), cap)
    }
    // Without a cap on the event time, the inexact cutoff on expiry is all there is.
    assert(column(inexact) === Some(expiry))
  }

  test("state value watermark column prefers the event time and takes only TIMESTAMP columns") {
    val metadata = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 1000).build()
    val leftTime = AttributeReference("leftTime", TimestampType, metadata = metadata)()
    val expiry = AttributeReference("expiry", TimestampType)()
    val leftNtz = AttributeReference("leftNtz", TimestampNTZType)()
    val rightTime = AttributeReference("rightTime", TimestampType, metadata = metadata)()
    def column(condition: Expression): Option[Attribute] =
      StreamingJoinHelper.getStateValueWatermarkColumn(Seq(expiry, leftTime, leftNtz),
        AttributeSet(Seq(rightTime)), Some(condition), Some(10000L), inexactTermsAsExact = false,
        seesThroughUnixTimeFunctions = true).map(_._1)
    // expiry comes first in input order, but state format 4 probes by the event time.
    assert(column(expiry > rightTime && leftTime > rightTime) === Some(leftTime))
    assert(column(expiry > rightTime) === Some(expiry))
    assert(column(Cast(leftNtz, TimestampType, Some("UTC")) > rightTime) === None)

    // Among other TIMESTAMP columns, the first in input order wins.
    val deadline = AttributeReference("deadline", TimestampType)()
    Seq(Seq(leftTime, expiry, deadline) -> expiry, Seq(leftTime, deadline, expiry) -> deadline)
      .foreach { case (inputAttributes, expected) =>
        assert(StreamingJoinHelper.getStateValueWatermarkColumn(inputAttributes,
          AttributeSet(Seq(rightTime)), Some(rightTime <= expiry && rightTime <= deadline),
          Some(10000L), inexactTermsAsExact = false, seesThroughUnixTimeFunctions = true)
          .map(_._1) === Some(expected))
      }

    // A column that the condition bounds only from above is skipped.
    val validFrom = AttributeReference("validFrom", TimestampType)()
    val validTo = AttributeReference("validTo", TimestampType)()
    assert(StreamingJoinHelper.getStateValueWatermarkColumn(Seq(leftTime, validFrom, validTo),
      AttributeSet(Seq(rightTime)), Some(rightTime >= validFrom && rightTime <= validTo),
      Some(10000L), inexactTermsAsExact = false, seesThroughUnixTimeFunctions = true) ===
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
      inexactTermsAsExact = false, seesThroughUnixTimeFunctions = true, wholeInputFallback = false)
    // The rules that a checkpoint of an earlier version restores.
    val withoutFix = defaultRules.copy(evictByBoundedColumn = false, wholeInputFallback = true)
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
    // Only the legacy mode keeps the earlier rule for an event time that the condition bounds.
    assert(eviction(leftTime > rightTime, withoutFix) ===
      ByValue(leftTime, conditionBoundsColumn = true))
    assert(eviction(leftTime > rightTime, JoinEvictionRules.legacy) ===
      ByValue(leftTime, conditionBoundsColumn = false))
    // A bound only through a DATE column cast to TIMESTAMP, or a number, gives no eviction. The
    // earlier rules applied it to the event time.
    val leftNumber = AttributeReference("leftNumber", LongType)()
    Seq(Cast(leftDate, TimestampType, Some("UTC")) >= rightTime,
        rightTime.cast(LongType) <= leftNumber).foreach { condition =>
      assert(eviction(condition, defaultRules, left :+ leftNumber) === NotEvicted)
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
    assert(eviction(repeated && Cast(leftDate, TimestampType, Some("UTC")) >= rightTime,
      defaultRules) === NotEvicted)
    assert(eviction(byExpiry, defaultRules, input = Seq(expiry, leftDate)) === NotEvicted)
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

  test("eviction rules from the confs") {
    val fixed = JoinEvictionRules(legacyMode = false, evictByBoundedColumn = true,
      inexactTermsAsExact = false, seesThroughUnixTimeFunctions = true, wholeInputFallback = false)
    val earlier = fixed.copy(evictByBoundedColumn = false, wholeInputFallback = true)
    val legacyMode = earlier.copy(legacyMode = true)
    // A restored checkpoint keeps the earlier eviction, unless the join may switch to eviction
    // by the bounded column. Either way, it keeps the whole-input fallback.
    Seq(
      (true, false, false) -> fixed,
      (true, false, true) -> fixed,
      (true, true, false) -> earlier,
      (true, true, true) -> fixed.copy(wholeInputFallback = true),
      (false, false, true) -> legacyMode,
      (false, true, true) -> legacyMode).foreach {
      case ((allowMultiple, legacyEviction, fixRestoredCheckpoint), expected) =>
        withSQLConf(
            SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> allowMultiple.toString,
            SQLConf.STREAMING_JOIN_LEGACY_EVICT_BY_EVENT_TIME.key -> legacyEviction.toString) {
          assert(JoinEvictionRules.fromConf(SQLConf.get, fixRestoredCheckpoint) === expected)
        }
    }
    // The cutoffs follow their own conf.
    withSQLConf(SQLConf.STREAMING_JOIN_LEGACY_COUNT_INEXACT_CUTOFF_TERMS_AS_EXACT.key -> "true") {
      assert(JoinEvictionRules.fromConf(SQLConf.get) === fixed.copy(inexactTermsAsExact = true))
    }
    withSQLConf(
        SQLConf.STREAMING_JOIN_LEGACY_DERIVE_NO_CUTOFF_THROUGH_UNIX_TIME_FUNCTIONS.key -> "true") {
      assert(JoinEvictionRules.fromConf(SQLConf.get) ===
        fixed.copy(seesThroughUnixTimeFunctions = false))
    }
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
        inexactTermsAsExact: Boolean = true): Option[Long] = {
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
        conditionExpr, rightWatermark, inexactTermsAsExact, seesThroughUnixTimeFunctions = false)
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

    // A cutoff needs a conjunct that can be rearranged to `leftTime > rightTime + c`, so that
    // it rises with the opposite watermark.
    assert(watermarkFrom("cast(leftTime AS LONG) > 10") === None)
    assert(watermarkFrom("CAST(leftTime AS LONG) + CAST(rightTime AS LONG) > 100") === None)
    assert(watermarkFrom("100 < CAST(rightTime AS LONG) + CAST(leftTime AS LONG)") === None)
    assert(watermarkFrom(
      "leftTime > rightTime + interval 5 seconds AND cast(leftTime AS LONG) > 10") ===
      Some(15000))
    assert(watermarkFrom("leftTime > rightTime + interval 95 seconds AND " +
      "CAST(leftTime AS LONG) + CAST(rightTime AS LONG) > 100") === Some(105000))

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
      "CAST(leftTime AS DOUBLE) > CAST(rightTime AS DOUBLE) + 1" -> (Some(11000L), Some(11000L)),
      "CAST(CAST(leftTime AS LONG) AS INT) > CAST(rightTime AS LONG)" ->
        (Some(10000L), Some(8000L)),
      // A cast of a DOUBLE to an integral type drops a fraction too.
      "CAST(CAST(leftTime AS DOUBLE) AS LONG) > CAST(rightTime AS LONG)" ->
        (Some(10000L), Some(8000L)),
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
        seesThroughUnixTimeFunctions)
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
    def cutoff(condition: Expression, seesThroughUnixTimeFunctions: Boolean): Option[Long] =
      StreamingJoinHelper.getStateValueWatermark(AttributeSet(Seq(leftTime)),
        AttributeSet(Seq(rightTime)), Some(condition), Some(1700000000000L),
        inexactTermsAsExact = false, seesThroughUnixTimeFunctions)
    // A later rightTime far above the watermark lowers the bound on leftTime without limit.
    Seq(
      UnixSeconds(leftTime) + UnixSeconds(rightTime) > 3400000000L,
      UnixSeconds(leftTime) > Literal(3400000000L) - UnixSeconds(rightTime),
      UnixMillis(leftTime) + UnixMillis(rightTime) > 3400000000000L,
      UnixTimestamp(leftTime, Literal("yyyy-MM-dd HH:mm:ss"), Some("UTC")) +
        UnixTimestamp(rightTime, Literal("yyyy-MM-dd HH:mm:ss"), Some("UTC")) > 3400000000L
    ).foreach { condition =>
      assert(cutoff(condition, seesThroughUnixTimeFunctions = true) === None, condition.sql)
      assert(cutoff(condition, seesThroughUnixTimeFunctions = false) === None, condition.sql)
    }
    // TODO(SPARK-61985): the same form through casts, which the earlier rules solve, still gets
    // a cutoff.
    val castSum = leftTime.cast(LongType) + rightTime.cast(LongType) > 3400000000L
    assert(cutoff(castSum, seesThroughUnixTimeFunctions = true) === Some(1699999998000L))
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
        seesThroughUnixTimeFunctions = false).get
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
        seesThroughUnixTimeFunctions = false)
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
}
