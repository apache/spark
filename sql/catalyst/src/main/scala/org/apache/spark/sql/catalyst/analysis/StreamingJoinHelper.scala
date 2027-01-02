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

import java.time.{Instant, ZoneOffset}
import java.time.zone.ZoneRules
import java.util.Locale

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys
import org.apache.spark.sql.catalyst.plans.logical.{EventTimeWatermark, LogicalPlan}
import org.apache.spark.sql.catalyst.plans.logical.EventTimeWatermark._
import org.apache.spark.sql.catalyst.util.DateTimeConstants._
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.CalendarInterval

/**
 * The rules by which a stream-stream join evicts its state, read once on the driver from the
 * confs that the checkpoint restores, and passed to every place that derives eviction.
 *
 * @param legacyMode `spark.sql.streaming.statefulOperator.allowMultiple` is false: a single global
 *                   watermark, and eviction by a watermarked join key or by the event time with
 *                   the cutoff solved over the whole input, with no eviction by another column and
 *                   no NULL rule. `inexactTermsAsExact` still follows its own conf.
 * @param evictByBoundedColumn an input with its own watermark is evicted by the TIMESTAMP column,
 *                             or the column cast to TIMESTAMP, that the condition bounds, see
 *                             [[StreamingJoinHelper.stateEviction]].
 *                             `spark.sql.streaming.join.legacy.evictByEventTime`, which a restored
 *                             checkpoint keeps, turns it off: such a checkpoint keeps the earlier
 *                             eviction in every batch, so that a batch that it runs again evicts
 *                             what its first attempt evicted.
 * @param evictByOppositeKey with a watermark in the equality keys, the left input can move from
 *                           the shared key to the right input's watermarked key at another
 *                           position, as [[StreamingJoinHelper.stateKeyOrdinalForWatermark]]
 *                           decides.
 *                           `spark.sql.streaming.join.legacy.evictBothInputsBySharedKey`, which a
 *                           restored checkpoint keeps, turns it off.
 * @param inexactTermsAsExact the cutoffs count whole days and casts to numbers as exact, see
 *                            `spark.sql.streaming.join.legacy.countInexactCutoffTermsAsExact`.
 * @param seesThroughUnixTimeFunctions the cutoffs see through unix_seconds, unix_millis,
 *                                     unix_micros, unix_timestamp and to_unix_timestamp, and
 *                                     read TIMESTAMP literals inside a cast of a TIMESTAMP
 *                                     to a number; `spark.sql.streaming.join.legacy.
 *                                     deriveNoCutoffThroughUnixTimeFunctions` turns it off.
 * @param wholeInputFallback an input with its own watermark whose condition bounds none of the
 *                           columns that eviction accepts is still evicted by its event time,
 *                           with the cutoff solved over the whole input, as earlier versions did.
 *                           Nothing ties the event time to the column that the condition bounds,
 *                           so that cutoff can evict rows that still match. Only the legacy mode
 *                           and restored checkpoints keep it: switching a restored input to no
 *                           eviction would change a running query from bounded state to state
 *                           that grows without limit.
 * @param anySignCutoffs every range conjunct gives a cutoff, whatever the sign of the other
 *                       input's watermark in it, see
 *                       `spark.sql.streaming.join.legacy.useAnySignCutoffs`. Otherwise, outside
 *                       the legacy mode, only the conjuncts of [[CutoffConjuncts.RisingOnly]] do.
 * @param evictWithoutOwnWatermark an input without a watermark of its own is evicted by a
 *                                 TIMESTAMP column of it that the condition bounds by the other
 *                                 input's watermark, see [[StreamingJoinHelper.stateEviction]].
 *                                 `spark.sql.streaming.join.legacy.useAnySignCutoffs` and
 *                                 `spark.sql.streaming.join.legacy.countInexactCutoffTermsAsExact`,
 *                                 which a restored checkpoint keeps, turn it off.
 */
case class JoinEvictionRules(
    legacyMode: Boolean,
    evictByBoundedColumn: Boolean,
    evictByOppositeKey: Boolean,
    inexactTermsAsExact: Boolean,
    seesThroughUnixTimeFunctions: Boolean,
    wholeInputFallback: Boolean,
    anySignCutoffs: Boolean,
    evictWithoutOwnWatermark: Boolean) {
  /** The conjuncts that give the cutoffs by which the join evicts its state. */
  def cutoffConjuncts: CutoffConjuncts =
    if (anySignCutoffs || legacyMode) CutoffConjuncts.AnySign else CutoffConjuncts.RisingOnly
}

object JoinEvictionRules {
  /** The rules of Spark 4.4 and earlier. */
  val legacy: JoinEvictionRules = JoinEvictionRules(legacyMode = true,
    evictByBoundedColumn = false, evictByOppositeKey = false, inexactTermsAsExact = true,
    seesThroughUnixTimeFunctions = false, wholeInputFallback = true, anySignCutoffs = true,
    evictWithoutOwnWatermark = false)

  /** The rules of a join, from the confs that the checkpoint restores. */
  def fromConf(conf: SQLConf): JoinEvictionRules = {
    val legacyMode = !conf.getConf(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE)
    val restoredEviction = conf.getConf(SQLConf.STREAMING_JOIN_LEGACY_EVICT_BY_EVENT_TIME)
    JoinEvictionRules(
      legacyMode = legacyMode,
      evictByBoundedColumn = !legacyMode && !restoredEviction,
      evictByOppositeKey = !legacyMode &&
        !conf.getConf(SQLConf.STREAMING_JOIN_LEGACY_EVICT_BOTH_INPUTS_BY_SHARED_KEY),
      inexactTermsAsExact =
        conf.getConf(SQLConf.STREAMING_JOIN_LEGACY_COUNT_INEXACT_CUTOFF_TERMS_AS_EXACT),
      seesThroughUnixTimeFunctions =
        !conf.getConf(SQLConf.STREAMING_JOIN_LEGACY_DERIVE_NO_CUTOFF_THROUGH_UNIX_TIME_FUNCTIONS),
      wholeInputFallback = legacyMode || restoredEviction,
      anySignCutoffs = conf.getConf(SQLConf.STREAMING_JOIN_LEGACY_USE_ANY_SIGN_CUTOFFS),
      // Without a late filter on such an input, only a cutoff that rises with the other input's
      // watermark and that is lowered for inexact terms keeps every row that can still match, so
      // the confs that restore the earlier cutoff rules keep such an input too.
      evictWithoutOwnWatermark = !legacyMode &&
        !conf.getConf(SQLConf.STREAMING_JOIN_LEGACY_USE_ANY_SIGN_CUTOFFS) &&
        !conf.getConf(SQLConf.STREAMING_JOIN_LEGACY_COUNT_INEXACT_CUTOFF_TERMS_AS_EXACT))
  }
}

/**
 * Which range conjuncts of a stream-stream join give a state cutoff. After canonicalization, a
 * conjunct that bounds `stateTime` reads `terms < stateTime`, where the terms can hold the other
 * input's watermarked column, `otherTime`, which the solver replaces by its watermark.
 */
sealed trait CutoffConjuncts

object CutoffConjuncts {
  /**
   * Only conjuncts in which every term of `otherTime` has a positive sign, as in
   * `otherTime + c < stateTime`. Their cutoff rises with the watermark, and no later row of the
   * other input matches a row at or below it.
   */
  case object RisingOnly extends CutoffConjuncts

  /**
   * Every conjunct, also one in which `otherTime` has a negative sign, as in
   * `CAST(stateTime AS LONG) + CAST(otherTime AS LONG) > 100`, as in Spark 4.4 and earlier. Its
   * cutoff falls as the watermark rises, and later rows of the other input can match rows below
   * it.
   */
  case object AnySign extends CutoffConjuncts
}

/** How a stream-stream join evicts the state of one input, see [[StreamingJoinHelper]]. */
sealed trait JoinStateEviction

object JoinStateEviction {
  /** By the watermarked join key at `keyOrdinal`. */
  case class ByKey(keyOrdinal: Int) extends JoinStateEviction

  /**
   * By the value of `column`, or of `cast` of it to TIMESTAMP when set. With
   * `conditionBoundsColumn`, the condition bounds that value, whose cutoff is solved on its own,
   * and a row with a NULL in it can never match. Otherwise `column` is the event time, with the
   * cutoff solved over the whole input.
   */
  case class ByValue(
      column: Attribute,
      conditionBoundsColumn: Boolean,
      cast: Option[Cast] = None) extends JoinStateEviction {
    /** What the condition bounds, whose cutoff is solved. */
    def bound: Expression = cast.getOrElse(column)

    /** What eviction compares with the cutoff, see [[StreamingJoinHelper.evictionValue]]. */
    def evicted: Expression = cast.map(StreamingJoinHelper.evictionValue).getOrElse(column)
  }

  /** The state is never evicted. */
  case object NotEvicted extends JoinStateEviction
}

/**
 * Helper object for stream joins. See [[StreamingSymmetricHashJoinExec]] in SQL for more details.
 */
object StreamingJoinHelper extends PredicateHelper with Logging {

  /**
   * Check the provided logical plan to see if its join keys contain a watermark attribute.
   *
   * Will return false if the plan is not an equijoin.
   * @param plan the logical plan to check
   */
  def isWatermarkInJoinKeys(plan: LogicalPlan): Boolean = {
    plan match {
      case ExtractEquiJoinKeys(_, leftKeys, rightKeys, _, _, _, _, _) =>
        (leftKeys ++ rightKeys).exists {
          case a: AttributeReference => a.metadata.contains(EventTimeWatermark.delayKey)
          case _ => false
        }
      case _ => false
    }
  }

  /**
   * The window of `otherEventTime` that a row with `thisEventTime` can match, as offsets in
   * microseconds from that row's event time, both inclusive, for the V4 range scan. Returns None
   * when no exact comparison bounds the window in one of the two directions.
   *
   * The window comes only from comparisons whose solved bound is an exact offset from the row's
   * event time, so each of them admits every row it can match, and so does the loosest of them:
   * - The comparison must compare timestamps: no event time in it may be cast to a type other
   *   than TIMESTAMP; see [[castsEventTime]]. Casting an event time to a number, as in
   *   CAST(ts AS BIGINT), is the epoch-seconds idiom from before Spark 3.0. Eviction still
   *   supports it, but the range scan does not optimize it.
   * - The bound must move with the watermark the solver is given. It stays fixed for a
   *   comparison of one event time with a constant, such as
   *   leftTime >= CAST(1700000000 AS TIMESTAMP), which gives an absolute time.
   * - It must add no months, and no whole days in a zone whose offset changes; see
   *   [[hasCalendarInterval]].
   * The solver returns whole milliseconds, truncated toward zero, so a bound that is not a whole
   * number of milliseconds can move inward by less than 1 ms. Each end is widened by 1 ms.
   */
  def getRangeScanOffsets(
      condition: Option[Expression],
      thisEventTime: Attribute,
      otherEventTime: Attribute): Option[(Long, Long)] = {
    val eventTimes = AttributeSet(Seq(thisEventTime, otherEventTime))
    val exactComparisons = condition.toSeq.flatMap(splitConjunctivePredicates)
      .filterNot(c => castsEventTime(c, eventTimes) || hasCalendarInterval(c))
    // The solver's bound on `bounded` for the loosest kept comparison, in milliseconds relative
    // to `probing`: truncated toward zero, and 1 ms lower for a non-strict comparison.
    def loosestOffsetMs(bounded: Attribute, probing: Attribute): Option[Long] =
      exactComparisons.flatMap { comparison =>
        // The kept comparisons cast no event time to a number, add no months, and add whole days
        // only in a zone with a fixed offset, where a day is 24 hours, so the earlier counting is
        // exact for them. A unix time function other than unix_micros rounds a time, so the
        // window gives no offset through them.
        def solve(watermark: Long): Option[Long] = getStateValueWatermark(
          AttributeSet(Seq(bounded)), AttributeSet(Seq(probing)), Some(comparison), Some(watermark),
          inexactTermsAsExact = true, seesThroughUnixTimeFunctions = false,
          cutoffConjuncts = CutoffConjuncts.RisingOnly)
        for {
          atZero <- solve(0L)
          atShift <- solve(rangeScanOffsetCheckMs)
          // Truncation can move each result by less than 1 ms.
          if math.abs(atShift - atZero - rangeScanOffsetCheckMs) <= 1
        } yield atZero
      }.minOption
    for {
      lower <- loosestOffsetMs(otherEventTime, thisEventTime)
      upper <- loosestOffsetMs(thisEventTime, otherEventTime)
    } yield ((lower - 1) * 1000L, (-upper + 1) * 1000L) // ms -> us
  }

  // A watermark well away from 0, so that an offset bound moves by it. 10^12 ms, in 2001, keeps
  // the solver's sums of microseconds exact in a double.
  private val rangeScanOffsetCheckMs = 1000000000000L

  /**
   * Whether the expression casts one of the event times in `eventTimes` to a type other than
   * TIMESTAMP, such as BIGINT, DOUBLE, DECIMAL or a TIMESTAMP with nanoseconds. The solver reads
   * a cast to a number as its input, although the cast can drop or round part of a time, and it
   * derives no bound through any other cast, such as to TIMESTAMP_NTZ or a nanosecond TIMESTAMP.
   */
  def castsEventTime(expr: Expression, eventTimes: AttributeSet): Boolean = expr.exists {
    case Cast(child, dataType, _, _) =>
      dataType != TimestampType && child.references.exists(eventTimes.contains)
    case _ => false
  }

  /**
   * Whether the expression adds months to a time, whole days in a time zone whose offset changes,
   * or an interval whose value is not known. Spark adds days and months in the session time zone,
   * where a day can be 23 or 25 hours long, but the solver counts a day as 24 hours, so a bound
   * it solves from that expression can be an hour or more too narrow. In a zone with a fixed
   * offset, such as UTC, a day is always 24 hours. This is an addition whose shift
   * [[constantTimeShiftMicros]] does not know exactly; a TIMESTAMPADD in a unit up to HOUR adds
   * an exact length whatever its quantity.
   */
  def hasCalendarInterval(expr: Expression): Boolean = expr.exists {
    case TimestampAdd(unit, _, _, _) =>
      !exactTimestampAddUnits.contains(unit.toUpperCase(Locale.ROOT))
    case e: TimestampAddInterval =>
      !constantTimeShiftMicros(e).exists { case (least, most) => least == most }
    case _: TimestampAddYMInterval => true
    case _ => false
  }

  // The microseconds of each unit of TIMESTAMPADD that Spark adds as an exact length.
  private val exactTimestampAddUnits = Map("MICROSECOND" -> 1L,
    "MILLISECOND" -> MICROS_PER_MILLIS, "SECOND" -> MICROS_PER_SECOND,
    "MINUTE" -> MICROS_PER_MINUTE, "HOUR" -> MICROS_PER_HOUR)

  /**
   * The least and the most, in microseconds, by which `shift`, the addition of one constant to a
   * time, moves that time, as Spark adds the constant in the time zone of the expression. This is
   * the one place that decides which shifts have a known length, for the V4 range scan window
   * (through [[hasCalendarInterval]]) and for the join's output watermark:
   *  - a day-time interval shorter than a day, a calendar interval without months or days, and
   *    a TIMESTAMPADD in a unit up to HOUR move it by exactly their length;
   *  - Spark adds whole days in the time zone, where a day can last 23 or 25 hours, so a day-time
   *    interval of a day or more, and a calendar interval with days, move it by their length give
   *    or take the zone's range of UTC offsets, see [[wholeDaysMaxErrorMicros]]: exactly in a zone
   *    with a fixed offset, such as UTC, an hour either way in America/Los_Angeles, and 36 hours
   *    either way in a zone that cannot be resolved.
   * None when `shift` is not such an addition, when its constant is not known, or when it adds
   * months or a TIMESTAMPADD in DAY or a longer unit.
   */
  def constantTimeShiftMicros(shift: Expression): Option[(Long, Long)] = {
    // A fresh copy, as ConstantFolding makes, keeps the state of a stateful expression unchanged.
    def constant(e: Expression): Option[Any] = if (e.foldable) {
      try Option(e.freshCopyIfContainsStatefulExpression().eval()) catch {
        case NonFatal(_) => None
      }
    } else {
      None
    }
    def around(micros: Long, addsDays: Boolean, timeZoneId: Option[String]): (Long, Long) = {
      val margin = if (addsDays) math.ceil(wholeDaysMaxErrorMicros(timeZoneId)).toLong else 0L
      (Math.subtractExact(micros, margin), Math.addExact(micros, margin))
    }
    try {
      shift match {
        case TimestampAddInterval(_, interval, timeZoneId, _) => constant(interval).collect {
          case micros: Long =>
            around(micros, micros <= -MICROS_PER_DAY || micros >= MICROS_PER_DAY, timeZoneId)
          case i: CalendarInterval if i.months == 0 =>
            around(Math.addExact(Math.multiplyExact(i.days.toLong, MICROS_PER_DAY),
              i.microseconds), i.days != 0, timeZoneId)
        }
        case TimestampAdd(unit, quantity, _, _) =>
          for {
            unitMicros <- exactTimestampAddUnits.get(unit.toUpperCase(Locale.ROOT))
            micros <- constant(quantity).collect {
              case q: Long => Math.multiplyExact(q, unitMicros)
            }
          } yield (micros, micros)
        case _ => None
      }
    } catch {
      // A shift beyond the range of microseconds is not known.
      case _: ArithmeticException => None
    }
  }

  /**
   * The most, in microseconds, by which `key` can shift an event time of `input` forward, when
   * the expression of `key` is that event time plus one constant whose shift
   * [[constantTimeShiftMicros]] bounds: a day-time interval, a calendar
   * interval without months, or a TIMESTAMPADD in a unit up to HOUR. An interval with whole days
   * counts the time zone's range of UTC offsets, as Spark adds days in that zone. None for every
   * other key, which keeps the watermark: the event time itself, a zero or backward shift, a shift
   * by months or by TIMESTAMPADD in DAY or a longer unit, more than one constant, a column
   * without a watermark, and a key column that a projection computes before the join, whose
   * expression is not visible here.
   */
  def forwardShiftOfEventTimeMicros(
      key: Expression,
      input: Seq[Attribute]): Option[Long] = {
    if (shiftsEventTime(key, input)) {
      constantTimeShiftMicros(key).map(_._2).filter(_ > 0)
    } else {
      None
    }
  }

  /**
   * Whether eviction by `key`, a join key of `input`, keeps no row of `input` whose event time is
   * below the state watermark that the join reports for it: `key` is a watermarked column of
   * `input`, such as its event time or its window; that event time shifted forward by one
   * constant that [[forwardShiftOfEventTimeMicros]] bounds, by which the state watermark is
   * lowered, when `accountsForKeyShift` is true; or that event time shifted by one constant that
   * never moves it forward. False for every other key, such as a shift by months or by TIMESTAMPADD
   * in DAY or a longer unit, or an expression that can take another column, such as
   * `coalesce(lc, lt)`. `accountsForKeyShift` is false when
   * `spark.sql.streaming.join.legacy.ignoreKeyShiftInStateWatermark` keeps the join reporting the
   * watermark itself for a key that shifts the event time forward.
   */
  def keyBoundsEventTime(
      key: Expression,
      input: Seq[Attribute],
      accountsForKeyShift: Boolean): Boolean = (key match {
      case a: Attribute => input.exists(i => i.semanticEquals(a) && i.metadata.contains(delayKey))
      case _ => false
    }) || (accountsForKeyShift && forwardShiftOfEventTimeMicros(key, input).isDefined) ||
      (shiftsEventTime(key, input) && constantTimeShiftMicros(key).exists(_._2 <= 0))

  // The watermark comes from the input's output, not from the key's reference, which keeps the
  // metadata of the plan it was taken from.
  private def isEventTimeOf(e: Expression, input: Seq[Attribute]): Boolean = e match {
    case a: Attribute => a.dataType == TimestampType &&
      input.exists(i => i.semanticEquals(a) && i.metadata.contains(delayKey))
    case _ => false
  }

  // Whether `key` is an event time of `input` plus one constant.
  private def shiftsEventTime(key: Expression, input: Seq[Attribute]): Boolean = key match {
    case TimestampAddInterval(start, _, _, _) => isEventTimeOf(start, input)
    case TimestampAdd(_, _, start, _) => isEventTimeOf(start, input)
    case _ => false
  }

  /**
   * Find the ordinal of the equality key whose watermark evicts the state of the right input, of
   * the left input too unless [[stateKeyOrdinalForWatermark]] moves it to another key, and of
   * both inputs in the legacy mode and in a restored checkpoint. State format version 4 orders
   * the state of both inputs by it.
   *
   * Join keys of both sides generate rows of the same fields, that is, same sequence of data
   * types. If one side (say left side) has a column (say timestamp) that has a watermark on it,
   * then it will never consider joining keys that are < state key watermark (i.e. event time
   * watermark). On the other side (i.e. right side), even if there is no watermark defined,
   * there has to be an equivalent column (i.e., timestamp). And any right side data that has the
   * timestamp < watermark will not match with left side data, as the left side gets
   * filtered with the explicitly defined watermark. So, the watermark in timestamp column in
   * left side keys effectively causes the timestamp on the right side to have a watermark.
   * We will use the ordinal of the left timestamp in the left keys to find the corresponding
   * right timestamp in the right keys.
   */
  def findJoinKeyOrdinalForWatermark(
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression]): Option[Int] =
    watermarkedKeyOrdinal(leftKeys).orElse(watermarkedKeyOrdinal(rightKeys))

  /**
   * The ordinal of the equality key that evicts the state of one input. A later row of the other
   * input is late-filtered only on that input's event time, so the strongest key that can evict
   * this input is the other input's first watermarked key. [[findJoinKeyOrdinalForWatermark]]
   * already prefers the left keys, so it is that key for the right input, and only the left
   * input can be evicted by another key: the first right key that is a watermarked column of the
   * right input's output, `rightOutput`, when there is one, unless the shared key loses no match.
   * That holds when the right key at the shared position is a watermarked column of
   * `rightOutput` or that column shifted forward by constants none of whose fields is below
   * zero: a later right row then has that key above the watermark, so it matches only left rows
   * whose shared key is above it too. When no key carries a watermark, which the key's reference
   * can lack although the output has it, the left input keeps the earlier eviction, by a range
   * condition or not at all. Without `evictByOppositeKey`, as in
   * the legacy mode and in a restored checkpoint, both inputs keep
   * [[findJoinKeyOrdinalForWatermark]]. State format version 4
   * orders the state of both inputs by that shared key either way, and evicts a left input whose
   * key differs by a scan of its whole state.
   *
   * TODO: [SPARK-62883] A right input whose left keys carry no watermark keeps its own watermarked
   *  key, which the left input's later rows are not late-filtered on, so the join can still lose
   *  matches.
   * TODO: [SPARK-62002] When the right input's watermarked column is in the right keys only
   *  shifted or truncated, as in `lb = rb + INTERVAL 1 HOUR`, no right key is that column, so the
   *  left input keeps the shared key and can still lose matches.
   */
  def stateKeyOrdinalForWatermark(
      forLeftInput: Boolean,
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression],
      rightOutput: Seq[Attribute],
      rules: JoinEvictionRules): Option[Int] = {
    val shared = findJoinKeyOrdinalForWatermark(leftKeys, rightKeys)
    if (forLeftInput && rules.evictByOppositeKey) {
      // The watermark comes from the right input's output, which late-row filtering compares, not
      // from the key's reference, which keeps the metadata of the plan it was taken from.
      val watermarked = rightOutput.filter(_.metadata.contains(delayKey))
      // A later row of the right input passes late-row filtering only with its watermarked column
      // above the watermark. When the right key at the shared position is that column, or that
      // column shifted forward, such a row matches only left rows whose shared key is above the
      // watermark, so eviction by the shared key loses no match and the left input keeps it. Else
      // a later right row can match a left row that the shared key already evicted, and the left
      // input moves to the right key that is the watermarked column. Without a shared key, the
      // left input is evicted as earlier versions did, by a range condition or not at all.
      shared.flatMap { s =>
        if (shiftOfLateFilteredColumn(rightKeys(s), rightOutput).exists(_.forall(_ >= 0))) {
          Some(s)
        } else {
          Some(rightKeys.indexWhere(k => watermarked.exists(_.semanticEquals(k))))
            .filter(_ >= 0).orElse(shared)
        }
      }
    } else {
      shared
    }
  }

  private def watermarkedKeyOrdinal(keys: Seq[Expression]): Option[Int] =
    keys.zipWithIndex.collectFirst {
      case (ne: NamedExpression, index) if ne.metadata.contains(delayKey) => index
    }

  /**
   * Whether `key`, the other input's side of the equality that eviction uses, is a column that
   * late-row filtering of `other` compares, or the end of such a window, shifted strictly backward
   * by constants: by intervals and TIMESTAMPADD quantities none of whose fields is above zero, one
   * of them below zero. A later row of `other` passes late-row filtering only with that column
   * above the watermark, but its key can still be at or below the watermark, so it can match a
   * state row that eviction already removed.
   *
   * The watermark comes from the input's output, not from the key's reference, which keeps the
   * metadata of the plan it was taken from. Late-row filtering compares the watermarked column of
   * the output, or, with spark.sql.streaming.statefulOperator.allowMultiple false, only the first
   * one; with more than one otherwise, the join fails with MULTIPLE_EVENT_TIME_COLUMNS.
   */
  def isBackwardShiftOfLateFilteredColumn(key: Expression, other: LogicalPlan): Boolean =
    shiftOfLateFilteredColumn(key, other.output).exists { signs =>
      signs.forall(_ <= 0) && signs.exists(_ < 0)
    }

  /**
   * Whether `condition` bounds `stateKey` from below by a column that late-row filtering of
   * `other` compares, shifted by constants none of whose fields is below zero, as in
   * `lt >= rt`. With `stateKey` equal to a strictly backward shift of that column, no pair of rows
   * satisfies both, so the join matches nothing and loses nothing.
   */
  def isBoundedFromBelowByLateFilteredColumn(
      stateKey: Expression,
      condition: Option[Expression],
      other: LogicalPlan): Boolean = {
    def isBound(bounded: Expression, bound: Expression): Boolean =
      bounded.semanticEquals(stateKey) &&
        shiftOfLateFilteredColumn(bound, other.output).exists(_.forall(_ >= 0))
    condition.toSeq.flatMap(splitConjunctivePredicates).exists {
      case GreaterThanOrEqual(bounded, bound) => isBound(bounded, bound)
      case GreaterThan(bounded, bound) => isBound(bounded, bound)
      case LessThanOrEqual(bound, bounded) => isBound(bounded, bound)
      case LessThan(bound, bounded) => isBound(bounded, bound)
      case _ => false
    }
  }

  /** Whether `key` is a column of `input`, shifted by constants or not. */
  def isColumnShiftedByConstants(key: Expression, input: LogicalPlan): Boolean = key match {
    case a: Attribute => input.outputSet.contains(a)
    case TimestampAddInterval(start, interval, _, _) =>
      interval.foldable && isColumnShiftedByConstants(start, input)
    case TimestampAddYMInterval(start, interval, _, _) =>
      interval.foldable && isColumnShiftedByConstants(start, input)
    case TimestampAdd(_, quantity, start, _) =>
      quantity.foldable && isColumnShiftedByConstants(start, input)
    case _ => false
  }

  /**
   * The signs of the fields of each constant by which `e` shifts a column of `otherOutput` that
   * late-row filtering compares, or the end of such a window, if `e` is such a shift.
   */
  private def shiftOfLateFilteredColumn(
      e: Expression,
      otherOutput: Seq[Attribute]): Option[Seq[Int]] = {
    val watermarked = otherOutput.filter(_.metadata.contains(delayKey))
    val compared = (if (SQLConf.get.getConf(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE)) {
      watermarked
    } else {
      watermarked.take(1)
    }).map(_.exprId).toSet
    // A fresh copy, as ConstantFolding makes, keeps the state of a stateful expression unchanged.
    def signs(constant: Expression): Option[Seq[Int]] = if (!constant.foldable) {
      None
    } else {
      constant.freshCopyIfContainsStatefulExpression().eval() match {
        case i: CalendarInterval =>
          Some(Seq(Integer.signum(i.months), Integer.signum(i.days),
            java.lang.Long.signum(i.microseconds)))
        case n: java.lang.Number => Some(Seq(java.lang.Long.signum(n.longValue)))
        case _ => None
      }
    }
    def shift(e: Expression): Option[Seq[Int]] = e match {
      case a: AttributeReference
          if compared.contains(a.exprId) && !a.dataType.isInstanceOf[StructType] =>
        Some(Nil)
      // Late-row filtering compares a watermarked struct by its end, see
      // WatermarkSupport.watermarkExpression.
      case GetStructField(a: AttributeReference, ordinal, _) if compared.contains(a.exprId) &&
          (a.dataType match {
            // Only the stream-stream join watermark direction check reaches this read. It runs
            // on the driver when a run starts or at its first micro-batch, with the session's
            // confs and the values that the checkpoint records.
            case struct: StructType =>
              EventTimeWatermark.windowEndOrdinalByName(struct,
                SQLConf.get.getConf(SQLConf.STREAMING_WATERMARK_READ_WINDOW_END))
                .getOrElse(1) == ordinal
            case _ => false
          }) =>
        Some(Nil)
      case TimestampAddInterval(start, interval, _, _) =>
        for (s <- shift(start); i <- signs(interval)) yield s ++ i
      case TimestampAddYMInterval(start, interval, _, _) =>
        for (s <- shift(start); i <- signs(interval)) yield s ++ i
      case TimestampAdd(_, quantity, start, _) =>
        for (s <- shift(start); q <- signs(quantity)) yield s ++ q
      case _ => None
    }
    shift(e)
  }

  /**
   * The first comparison of the join condition that gives no cutoff only because it uses a
   * column more than once, with that column: written with each column once, it gives a cutoff.
   * The search keeps one term of each repeated column and asks the solver, through
   * [[solveFromTerms]], as [[getStateValueWatermark]] would for that form. So a comparison in
   * which a column has terms of both signs is not returned. One rule is stricter than the solver:
   * the watermark must appear, and each of its terms must be positive, because the solver also
   * gives cutoffs that do not rise with the watermark, or that fall as it rises when a term of a
   * cast watermark is on the greater side. Each half of a BETWEEN is checked on its own, as by
   * [[getStateValueWatermark]], so a returned BETWEEN can still give a cutoff from its other
   * half. Returns None when the other input has no watermark.
   */
  def findComparisonWithRepeatedColumn(
      attributesToFindStateWatermarkFor: AttributeSet,
      attributesWithEventWatermark: AttributeSet,
      joinCondition: Option[Expression],
      seesThroughUnixTimeFunctions: Boolean): Option[(Expression, Attribute)] = {
    if (!attributesWithEventWatermark.exists(_.metadata.contains(delayKey))) return None
    def isNegative(term: Expression): Boolean = term.exists(_.isInstanceOf[UnaryMinus])

    // Whether the comparison `smaller < greater`, with each column once, gives a cutoff.
    def solvesWithEachColumnOnce(smaller: Expression, greater: Expression): Boolean = {
      try {
        val (terms, inexactMicros, floatRoundings) = collectTerms(Subtract(smaller, greater),
          inexactTermsAsExact = false, seesThroughUnixTimeFunctions)
        val termsByColumn = terms.filter(_.references.nonEmpty).groupBy(_.references)
        val eachColumnOnce = terms.filter { term =>
          term.references.isEmpty || termsByColumn(term.references).head.eq(term)
        }
        val watermarkTerms =
          eachColumnOnce.filter(_.references.exists(attributesWithEventWatermark.contains))
        termsByColumn.values.forall(_.map(isNegative).distinct.size == 1) &&
          watermarkTerms.nonEmpty && !watermarkTerms.exists(isNegative) &&
          solveFromTerms(eachColumnOnce, inexactMicros, floatRoundings,
            smaller.exists(isUnixTimeFunction) || greater.exists(isUnixTimeFunction),
            attributesToFindStateWatermarkFor, attributesWithEventWatermark, Some(1000000L),
            seesThroughUnixTimeFunctions, CutoffConjuncts.AnySign).isDefined
      } catch {
        case NonFatal(_) => false
      }
    }

    joinCondition.toSeq.flatMap(splitConjunctivePredicates).iterator.flatMap { comparison =>
      // Each pair is `smaller < greater`, oriented as in getStateValueWatermark.
      val pairs = comparison match {
        case LessThan(l, r) => Seq((l, r))
        case LessThanOrEqual(l, r) => Seq((l, r))
        case GreaterThan(l, r) => Seq((r, l))
        case GreaterThanOrEqual(l, r) => Seq((r, l))
        case Between(input, lower, upper, _) => Seq((lower, input), (input, upper))
        case _ => Nil
      }
      pairs.iterator.flatMap { case (smaller, greater) =>
        val occurrences = Seq(smaller, greater).flatMap(_.collect {
          case a: AttributeReference => a
        })
        // As the solver requires, at most one column of each input.
        val columns = AttributeSet(occurrences)
        if (columns.count(attributesToFindStateWatermarkFor.contains) <= 1 &&
            columns.count(attributesWithEventWatermark.contains) <= 1) {
          occurrences.find(a => occurrences.count(_.exprId == a.exprId) > 1)
            .filter(_ => solvesWithEachColumnOnce(smaller, greater))
            .map(column => (comparison, column))
        } else {
          None
        }
      }
    }.nextOption()
  }

  /**
   * Get state value watermark (see [[StreamingSymmetricHashJoinExec]] for context about it)
   * given the join condition and the event time watermark. This is how it works.
   * - The condition is split into conjunctive predicates, and we find the predicates of the
   *   form `leftTime + c1 < rightTime + c2`   (or <=, >, >=).
   * - We canonicalize the predicate and solve it with the event time watermark value to find the
   *  value of the state watermark.
   * This function is supposed to make best-effort attempt to get the state watermark. If there is
   * any error, it will return None.
   *
   * @param attributesToFindStateWatermarkFor attributes of the side whose state watermark
   *                                         is to be calculated
   * @param attributesWithEventWatermark  attributes of the other side which has a watermark column
   * @param joinCondition                 join condition
   * @param eventWatermark                watermark defined on the input event data
   * @param inexactTermsAsExact           whether to count whole days and casts to numbers as
   *                                      exact, as before SPARK-61381; see [[collectTerms]]
   * @param seesThroughUnixTimeFunctions  whether to derive cutoffs through the unix time
   *                                      functions of [[timestampToNumber]] and through a cast
   *                                      of a TIMESTAMP literal to a number, both of which
   *                                      give none before Spark 4.5 (SPARK-62662, SPARK-62899)
   * @param cutoffConjuncts               which conjuncts give a cutoff
   * @return state value watermark in milliseconds, is possible.
   */
  def getStateValueWatermark(
      attributesToFindStateWatermarkFor: AttributeSet,
      attributesWithEventWatermark: AttributeSet,
      joinCondition: Option[Expression],
      eventWatermark: Option[Long],
      inexactTermsAsExact: Boolean,
      seesThroughUnixTimeFunctions: Boolean,
      cutoffConjuncts: CutoffConjuncts): Option[Long] = {

    // If condition or event time watermark is not provided, then cannot calculate state watermark
    if (joinCondition.isEmpty || eventWatermark.isEmpty) return None

    // If there is not watermark attribute, then cannot define state watermark
    if (!attributesWithEventWatermark.exists(_.metadata.contains(delayKey))) return None

    def getStateWatermarkSafely(l: Expression, r: Expression): Option[Long] = {
      try {
        getStateWatermarkFromLessThenPredicate(l, r, attributesToFindStateWatermarkFor,
          attributesWithEventWatermark, eventWatermark, inexactTermsAsExact,
          seesThroughUnixTimeFunctions, cutoffConjuncts)
      } catch {
        case NonFatal(e) =>
          logWarning(log"Error trying to extract state constraint from condition " +
            log"${MDC(JOIN_CONDITION, joinCondition)}", e)
          None
      }
    }

    val allStateWatermarks = splitConjunctivePredicates(joinCondition.get).flatMap { predicate =>

      // The generated the state watermark cleanup expression is inclusive of the state watermark.
      // If state watermark is W, all state where timestamp <= W will be cleaned up.
      // Now when the canonicalized join condition solves to leftTime >= W, we don't want to clean
      // up leftTime <= W. Rather we should clean up leftTime <= W - 1. Hence the -1 below.
      val stateWatermark = predicate match {
        case LessThan(l, r) => getStateWatermarkSafely(l, r)
        case LessThanOrEqual(l, r) => getStateWatermarkSafely(l, r).map(_ - 1)
        case GreaterThan(l, r) => getStateWatermarkSafely(r, l)
        case GreaterThanOrEqual(l, r) => getStateWatermarkSafely(r, l).map(_ - 1)
        case Between(input, lower, upper, _) =>
          getStateWatermarkSafely(lower, input).map(_ - 1)
            .orElse(getStateWatermarkSafely(input, upper).map(_ - 1))
        case _ => None
      }
      if (stateWatermark.nonEmpty) {
        logInfo(log"Condition ${MDC(JOIN_CONDITION, joinCondition)} generated " +
          log"watermark constraint = ${MDC(WATERMARK_CONSTRAINT, stateWatermark.get)}")
      }
      stateWatermark
    }
    allStateWatermarks.reduceOption((x, y) => Math.min(x, y))
  }

  /**
   * Get the column that evicts the state of an input with its own watermark, with its state value
   * watermark. That is the event time if the condition bounds it, then the first other TIMESTAMP
   * column in input order that the condition bounds, and then a cast of another column to
   * TIMESTAMP, such as a DATE column, that the condition bounds. Casts are
   * tried in the order a traversal of the condition finds them, not in input order. Each column
   * is solved on its own, so the cutoff applies to the column that the condition bounds. A cast
   * is returned as it is in the condition, so eviction evaluates it with the same time zone.
   */
  def getStateValueWatermarkColumn(
      inputAttributes: Seq[Attribute],
      attributesWithEventWatermark: AttributeSet,
      joinCondition: Option[Expression],
      eventWatermark: Option[Long],
      inexactTermsAsExact: Boolean,
      seesThroughUnixTimeFunctions: Boolean,
      cutoffConjuncts: CutoffConjuncts): Option[(Expression, Long)] = {
    val eventTime = inputAttributes.find(_.metadata.contains(delayKey))
    val references = joinCondition.map(_.references).getOrElse(AttributeSet.empty)
    val candidates = eventTime.toSeq ++ inputAttributes.filter { a =>
      a.dataType == TimestampType && !eventTime.exists(_.semanticEquals(a)) &&
        references.contains(a)
    }
    // A cast that can fail on a malformed value is picked only in TRY mode, which the query text
    // sets, so the pick does not depend on the session conf; see castToTimestampCanFail.
    // A cast that the condition holds twice, as in CAST(d AS TIMESTAMP) >= a AND
    // CAST(d AS TIMESTAMP) <= b, is solved once. A cast that SQL BETWEEN tests is by default
    // computed in a projection below the join, and the pick tries that column like any other
    // TIMESTAMP column. The condition is walked for casts only when no column gives a cutoff.
    def casts: Seq[Expression] = joinCondition.toSeq.flatMap(_.collect {
      case c @ Cast(a: Attribute, TimestampType, _, mode)
          if inputAttributes.exists(_.semanticEquals(a)) &&
            (mode == EvalMode.TRY || !castToTimestampCanFail(a.dataType)) => c
    }).distinctBy(_.canonicalized)
    (candidates.iterator ++ casts.iterator).flatMap { e =>
      stateValueWatermarkOf(e, attributesWithEventWatermark, joinCondition, eventWatermark,
        inexactTermsAsExact, seesThroughUnixTimeFunctions, cutoffConjuncts).map(e -> _)
    }.nextOption()
  }

  /**
   * Whether a cast to TIMESTAMP from `dataType` can fail for a malformed value: from STRING,
   * FLOAT or DOUBLE, which raises an error or gives NULL depending on the eval mode, and so on
   * the session conf, or from VARIANT, which raises an error in every eval mode but TRY.
   * Eviction would evaluate the cast on every row, and such a value has no direction to read it
   * as, so the pick takes such a cast only in TRY mode, as `try_cast` writes it: there a malformed
   * value gives NULL in the condition as in eviction, so the row can never match. An input that
   * only such a cast in another mode bounds gets no cutoff through it. A cast from DATE or
   * TIMESTAMP_NTZ fails only for a value beyond the TIMESTAMP range, which [[evictionValue]]
   * handles.
   */
  def castToTimestampCanFail(dataType: DataType): Boolean = dataType match {
    case _: StringType | FloatType | DoubleType | _: VariantType => true
    case _ => false
  }

  /**
   * What eviction evaluates for a picked cast. A cast to TIMESTAMP from DATE, TIMESTAMP_NTZ or a
   * nanosecond TIMESTAMP_NTZ fails in every eval mode for a value beyond the TIMESTAMP range, and
   * eviction evaluates it on rows that the condition may never evaluate it on. So eviction
   * evaluates it in TRY mode, and reads such a value as the end of the range on its side: a row
   * above the range is never evicted, since a row of the other input can always still meet it,
   * and a row below the range is evicted at once, since none can. The condition keeps its own
   * cast, so a row of the other input that meets a row above the range raises its error, as on
   * the rows of an input that is evicted by its event time. A NULL source stays NULL. A cast in
   * TRY mode gives NULL for such a value in the condition too, so the row can never match, and
   * eviction reads the cast as it is.
   */
  def evictionValue(cast: Cast): Expression = {
    val source = cast.child
    val nonNegative = if (cast.evalMode == EvalMode.TRY) None else source.dataType match {
      case DateType => Some(GreaterThanOrEqual(source, Literal(0, DateType)))
      case TimestampNTZType => Some(GreaterThanOrEqual(source, Literal(0L, TimestampNTZType)))
      case _: TimestampNTZNanosType =>
        Some(GreaterThanOrEqual(Cast(source, TimestampNTZType), Literal(0L, TimestampNTZType)))
      case _ => None
    }
    nonNegative.map { aboveEpoch =>
      If(IsNull(source), Literal(null, TimestampType),
        Coalesce(Seq(cast.copy(evalMode = EvalMode.TRY),
          If(aboveEpoch, Literal(Long.MaxValue, TimestampType),
            Literal(Long.MinValue, TimestampType)))))
    }.getOrElse(cast)
  }

  /**
   * Whether a row's eviction value is NULL, so that the row can never match. For a picked cast
   * outside TRY mode, that is whether its source column is NULL: through [[evictionValue]], such a
   * cast is NULL exactly when its source is, and testing the source spares converting each row.
   */
  def evictionNullTest(evicted: Expression): Expression = evicted match {
    case If(IsNull(source), Literal(null, _), _) => IsNull(source)
    case c: Cast if c.evalMode != EvalMode.TRY => IsNull(c.child)
    case e => IsNull(e)
  }

  /**
   * The state value watermark of a column, or of a cast of a column. A cast is solved as itself,
   * so that only a comparison of the cast bounds it, not another expression of its column.
   */
  private def stateValueWatermarkOf(
      evicted: Expression,
      attributesWithEventWatermark: AttributeSet,
      joinCondition: Option[Expression],
      eventWatermark: Option[Long],
      inexactTermsAsExact: Boolean,
      seesThroughUnixTimeFunctions: Boolean,
      cutoffConjuncts: CutoffConjuncts): Option[Long] = evicted match {
    case c: Cast =>
      val cast = AttributeReference("cast", TimestampType)()
      getStateValueWatermark(AttributeSet(cast), attributesWithEventWatermark,
        joinCondition.map(_.transform { case e if e.semanticEquals(c) => cast }),
        eventWatermark, inexactTermsAsExact, seesThroughUnixTimeFunctions, cutoffConjuncts)
    case e =>
      getStateValueWatermark(e.references, attributesWithEventWatermark, joinCondition,
        eventWatermark, inexactTermsAsExact, seesThroughUnixTimeFunctions, cutoffConjuncts)
  }

  /**
   * How a stream-stream join evicts the state of one input, decided from the plan alone, since
   * whether a cutoff exists does not depend on the watermark value. This is the one place that
   * decides it: the checker, the state watermark predicates, the order of state format version 4
   * and the operator metadata all follow it. In particular, it owns the exceptions to the rule
   * that a row with a NULL in its eviction column can never match, which holds only for
   * [[JoinStateEviction.ByValue]] with `conditionBoundsColumn`:
   *  - the legacy mode and, without `evictByBoundedColumn`, a restored checkpoint pick no
   *    bounded column: they keep evicting by the event time with the cutoff solved over the whole
   *    input, as earlier versions did.
   * An input without a watermark of its own, and without a watermark in the join keys, is
   * evicted with `evictWithoutOwnWatermark` by the first TIMESTAMP column of it, or else a
   * column of it cast to TIMESTAMP, that the condition bounds by the other input's watermark,
   * and otherwise not at all, as earlier versions did.
   * An input that the condition bounds through none of the columns or casts that eviction
   * accepts, such as only through a bare LONG column or a cast that can fail, is not evicted,
   * unless `wholeInputFallback` keeps the earlier eviction by its event time for it.
   *
   * State format version 4 orders its state by the watermarked key or the event time whatever
   * this picks, and evicts an input by any other column by a scan of its whole state. Any change
   * to which column this picks must ship with a legacy conf that the offset log records, so that
   * restored checkpoints keep their eviction.
   *
   * @param inputAttributes the output of the input
   * @param otherInputAttributes the output of the other input
   * @param joinKeyOrdinalForWatermark the ordinal that stateKeyOrdinalForWatermark returns for
   *                                   this input: the equality key whose watermark, on either
   *                                   input, evicts the state of this input, so this input's key
   *                                   at that ordinal need not have a watermark
   */
  def stateEviction(
      inputAttributes: Seq[Attribute],
      otherInputAttributes: Seq[Attribute],
      joinKeyOrdinalForWatermark: Option[Int],
      joinCondition: Option[Expression],
      rules: JoinEvictionRules): JoinStateEviction = {
    import JoinStateEviction._
    val eventTime = inputAttributes.find(_.metadata.contains(delayKey))
    // Any watermark value gives the same answer on whether a cutoff exists.
    val anyWatermark = Some(0L)
    val other = AttributeSet(otherInputAttributes)
    // The column, or the cast of a column, that the condition bounds by the other input's
    // watermark, as the pick of getStateValueWatermarkColumn gives it.
    def byValue: Option[ByValue] =
      getStateValueWatermarkColumn(inputAttributes, other, joinCondition, anyWatermark,
        rules.inexactTermsAsExact, rules.seesThroughUnixTimeFunctions, rules.cutoffConjuncts)
        .map(_._1).map {
          case c @ Cast(a: Attribute, _, _, _) =>
            ByValue(a, conditionBoundsColumn = true, cast = Some(c))
          case a: Attribute => ByValue(a, conditionBoundsColumn = true)
        }
    def bounded: Option[ByValue] =
      if (rules.legacyMode || !rules.evictByBoundedColumn) None else byValue
    // An input without a watermark of its own is never late-filtered, but the other input's
    // watermark still bounds which of its rows a later row of the other input can match. That
    // other input is never evicted by a range condition: its cutoff would need a watermark on
    // this input. So this input's rows that arrive below the cutoff still meet every stored row
    // of the other input that they can match, in the micro-batch they arrive in. A change that
    // gives that other input a range cutoff here must also late-filter this input, or rows of
    // this input that arrive late would silently miss the rows that the cutoff evicted.
    def withoutOwnWatermark: Option[ByValue] =
      if (eventTime.isDefined || rules.legacyMode || !rules.evictWithoutOwnWatermark) None else {
        byValue
      }
    def wholeInput: Option[Attribute] = eventTime.filter { _ =>
      getStateValueWatermark(AttributeSet(inputAttributes), other, joinCondition,
        anyWatermark, rules.inexactTermsAsExact, rules.seesThroughUnixTimeFunctions,
        rules.cutoffConjuncts).isDefined
    }
    joinKeyOrdinalForWatermark.map(ByKey).getOrElse {
      eventTime.flatMap { _ =>
        bounded.orElse {
          // Without the whole-input fallback, as in a new checkpoint, an input that the condition
          // bounds only through a numeric column, a cast that can fail outside TRY mode or
          // arithmetic inside a cast is not evicted, so an inner or left semi join keeps its state
          // and an outer join that emits its unmatched rows fails.
          // TODO(SPARK-62696): evict an inner or left semi input bounded only through a numeric
          // column by that column. That change must add a conf that the offset log records and
          // that keeps the current behavior for checkpoints that lack it, so that their state does
          // not change.
          if (rules.wholeInputFallback) wholeInput.map(ByValue(_, conditionBoundsColumn = false))
          else None
        }
      }.orElse(withoutOwnWatermark).getOrElse(NotEvicted)
    }
  }

  /**
   * The cutoff of an input that [[stateEviction]] evicts by value, at the other input's watermark.
   */
  def stateValueCutoff(
      eviction: JoinStateEviction.ByValue,
      inputAttributes: Seq[Attribute],
      otherInputAttributes: Seq[Attribute],
      joinCondition: Option[Expression],
      eventWatermark: Option[Long],
      rules: JoinEvictionRules): Option[Long] = {
    if (eviction.conditionBoundsColumn) {
      stateValueWatermarkOf(eviction.bound, AttributeSet(otherInputAttributes), joinCondition,
        eventWatermark, rules.inexactTermsAsExact, rules.seesThroughUnixTimeFunctions,
        rules.cutoffConjuncts)
    } else {
      getStateValueWatermark(AttributeSet(inputAttributes), AttributeSet(otherInputAttributes),
        joinCondition, eventWatermark, rules.inexactTermsAsExact,
        rules.seesThroughUnixTimeFunctions, rules.cutoffConjuncts)
    }
  }

  /**
   * Extract the state value watermark (milliseconds) from the condition
   * `LessThan(leftExpr, rightExpr)` where . For example: if we want to find the constraint for
   * leftTime using the watermark on the rightTime. Example:
   *
   * Input:                 rightTime-with-watermark + c1 < leftTime + c2
   * Canonical form:        rightTime-with-watermark + c1 + (-c2) + (-leftTime) < 0
   * Solving for rightTime: rightTime-with-watermark + c1 + (-c2) < leftTime
   * With watermark value:  watermark-value + c1 + (-c2) < leftTime
   *
   * Unless `inexactTermsAsExact`, the result is lowered by the most that the inexact terms of the
   * condition can be off; see [[collectTerms]]. With `seesThroughUnixTimeFunctions`, a
   * comparison through a unix time function also needs a positive term of rightTime.
   *
   * `cutoffConjuncts` decides whether a condition without a term of rightTime-with-watermark, or
   * with a negative one, gives a value; see [[CutoffConjuncts]].
   */
  private def getStateWatermarkFromLessThenPredicate(
      leftExpr: Expression,
      rightExpr: Expression,
      attributesToFindStateWatermarkFor: AttributeSet,
      attributesWithEventWatermark: AttributeSet,
      eventWatermark: Option[Long],
      inexactTermsAsExact: Boolean,
      seesThroughUnixTimeFunctions: Boolean,
      cutoffConjuncts: CutoffConjuncts): Option[Long] = {

    val attributesInCondition =
      leftExpr.collect { case a: AttributeReference => a } ++
      rightExpr.collect { case a: AttributeReference => a }
    if (attributesInCondition.count(attributesToFindStateWatermarkFor.contains) > 1 ||
        attributesInCondition.count(attributesWithEventWatermark.contains) > 1) {
      // A repeated column is not solved by its coefficient. With event times cast to epoch
      // seconds, n terms of leftTime against m of rightTime give a cutoff that moves at m / n of
      // the watermark's rate: for n > m it lags by decades, so no state is evicted and the
      // output watermark stalls; for n < m it evicts every row at once; and n == m reduces to
      // the form with each column once. See SPARK-62622.
      return None
    }

    // Canonicalization step 1: convert to (rightTime-with-watermark + c1) - (leftTime + c2) < 0
    val allOnLeftExpr = Subtract(leftExpr, rightExpr)
    logDebug(s"All on Left:\n${allOnLeftExpr.treeString(true)}\n${allOnLeftExpr.asCode}")

    // Canonicalization step 2: extract commutative terms
    //    rightTime-with-watermark, c1, -leftTime, -c2
    // Equal terms still contribute separately to the arithmetic sum.
    val (terms, inexactMicros, floatRoundings) =
      collectTerms(allOnLeftExpr, inexactTermsAsExact, seesThroughUnixTimeFunctions)
    logDebug("Terms extracted from join condition:\n\t" + terms.mkString("\n\t"))

    solveFromTerms(terms, inexactMicros, floatRoundings,
      leftExpr.exists(isUnixTimeFunction) || rightExpr.exists(isUnixTimeFunction),
      attributesToFindStateWatermarkFor, attributesWithEventWatermark, eventWatermark,
      seesThroughUnixTimeFunctions, cutoffConjuncts)
  }

  /**
   * The steps of [[getStateWatermarkFromLessThenPredicate]] after it collects the terms of the
   * comparison: pick the term of leftTime and check its sign, put the watermark in for rightTime,
   * and evaluate. `usesUnixTimeFunction` is whether the comparison converts a time through a unix
   * time function. It is taken by name, so that the comparison is walked only when the last check
   * reads it. `cutoffConjuncts` is as in [[getStateWatermarkFromLessThenPredicate]].
   */
  private def solveFromTerms(
      terms: Seq[Expression],
      inexactMicros: Double,
      floatRoundings: Int,
      usesUnixTimeFunction: => Boolean,
      attributesToFindStateWatermarkFor: AttributeSet,
      attributesWithEventWatermark: AttributeSet,
      eventWatermark: Option[Long],
      seesThroughUnixTimeFunctions: Boolean,
      cutoffConjuncts: CutoffConjuncts): Option[Long] = {

    def containsAttributeToFindStateConstraintFor(e: Expression): Boolean = {
      e.collectLeaves().collectFirst {
        case a @ AttributeReference(_, _, _, _)
          if attributesToFindStateWatermarkFor.contains(a) => a
      }.nonEmpty
    }

    // Find the term that has leftTime (i.e. the one present in attributesToFindConstraintFor
    val constraintTerms = terms.filter(containsAttributeToFindStateConstraintFor)

    // Verify there is only one correct constraint term and of the correct type
    if (constraintTerms.size > 1) {
      logWarning(
        log"Failed to extract state constraint terms: multiple time terms in condition\n\t" +
          log"${MDC(EXPR_TERMS, terms.mkString("\n\t"))}")
      return None
    }
    if (constraintTerms.isEmpty) {
      logDebug("Failed to extract state constraint terms: no time terms in condition\n\t" +
        terms.mkString("\n\t"))
      return None
    }
    val constraintTerm = constraintTerms.head
    if (!constraintTerm.exists(_.isInstanceOf[UnaryMinus])) {
      // Incorrect condition. We want the constraint term in canonical form to be `-leftTime`
      // so that resolve for it as `-leftTime + watermark + c < 0` ==> `watermark + c < leftTime`.
      // Now, if the original conditions is `rightTime-with-watermark > leftTime` and watermark
      // condition is `rightTime-with-watermark > watermarkValue`, then no constraint about
      // `leftTime` can be inferred. In this case, after canonicalization and collection of terms,
      // the constraintTerm would be `leftTime` and not `-leftTime`. Hence, we return None.
      return None
    }

    // A term of rightTime with a minus sign makes the bound fall as rightTime rises, as in
    // unix_seconds(leftTime) + unix_seconds(rightTime) > c. A comparison through a unix time
    // function, which the earlier rules did not solve, gives no cutoff then. The check of
    // `cutoffConjuncts` below rejects such a term through casts too, unless it takes every sign.
    // TODO: drop this condition on unix time functions, so that one rule covers both unix time
    //  functions and casts.
    val watermarkTerms = terms.filter(_.references.exists(attributesWithEventWatermark.contains))
    val hasNegativeWatermarkTerm = watermarkTerms.exists(_.exists(_.isInstanceOf[UnaryMinus]))
    if (seesThroughUnixTimeFunctions && hasNegativeWatermarkTerm && usesUnixTimeFunction) {
      return None
    }
    val givesCutoff = cutoffConjuncts match {
      case CutoffConjuncts.RisingOnly => watermarkTerms.nonEmpty && !hasNegativeWatermarkTerm
      case CutoffConjuncts.AnySign => true
    }
    if (!givesCutoff) {
      logDebug("Failed to extract state constraint terms: the watermark term does not have the " +
        s"sign that $cutoffConjuncts takes\n\t" + terms.mkString("\n\t"))
      return None
    }

    // Replace watermark attribute with watermark value, and generate the resolved expression
    // from the other terms. That is,
    // rightTime-with-watermark, c1, -c2  =>  watermark, c1, -c2  =>  watermark + c1 + (-c2)
    logDebug(s"Constraint term from join condition:\t$constraintTerm")
    val substitutedTerms = terms.filterNot(_ eq constraintTerm).map { term =>
      term.transform {
        case a @ AttributeReference(_, _, _, metadata)
          if attributesWithEventWatermark.contains(a) && metadata.contains(delayKey) =>
          Multiply(Literal(eventWatermark.get.toDouble), Literal(1000.0))
      }
    }
    val exprWithWatermarkSubstituted = substitutedTerms.reduceLeft(Add(_, _))

    // Callers can pass only the constrained column and the opposite event time, so a term on any
    // other column passes the occurrence check above. Its value is unknown here.
    if (exprWithWatermarkSubstituted.references.nonEmpty) {
      logDebug(s"Failed to extract state constraint: unresolved $exprWithWatermarkSubstituted")
      return None
    }

    // Calculate the constraint value
    logInfo(log"Final expression to evaluate " +
      log"constraint:\t${MDC(WATERMARK_CONSTRAINT, exprWithWatermarkSubstituted)}")
    def evalMicros(e: Expression): Double = Double2double(e.eval().asInstanceOf[java.lang.Double])
    val constraintValue = evalMicros(exprWithWatermarkSubstituted)
    val floatMicros = if (floatRoundings == 0) {
      0.0
    } else {
      // Rounding to FLOAT is monotone, so the worst cases are a row on the cutoff and a row of
      // the other input at the watermark. Every value rounded then is at most this large.
      val boundMicros =
        substitutedTerms.map(t => math.abs(evalMicros(t))).sum + math.abs(constraintValue) +
          inexactMicros
      floatRoundings * floatRoundingMaxErrorMicros(boundMicros)
    }
    Some(((constraintValue - inexactMicros - floatMicros) / 1000.0).toLong)
  }

  /**
   * The margin, in microseconds, for one rounding to FLOAT of a number whose magnitude is at most
   * the bound: 2^-23 of the bound, at least twice the most that the rounding can move such a
   * number. A fixed fraction of the bound grows continuously with the watermark, so
   * the cutoff does not fall as the watermark rises.
   */
  private def floatRoundingMaxErrorMicros(boundMicros: Double): Double =
    boundMicros / (1L << 23).toDouble

  /** The rules of the time zone, or None when it is missing or cannot be resolved. */
  private def zoneRules(timeZoneId: Option[String]): Option[ZoneRules] = timeZoneId.flatMap { id =>
    try Some(DateTimeUtils.getZoneId(id).getRules) catch { case NonFatal(_) => None }
  }

  /**
   * The most, in microseconds, by which adding whole days in the time zone can differ from adding
   * 24 hours per day. Adding n days differs from adding n * 24 hours by the difference between
   * the zone's UTC offsets at the start and at the result, whatever n is, so the range of the
   * offsets the zone has ever had or will have bounds it: none for a fixed offset such as UTC, an
   * hour for America/Los_Angeles. A zone that is missing or cannot be resolved counts as having
   * every offset from -18 to +18 hours, so 36 hours. The margin uses the zone that the condition
   * is evaluated in.
   *
   * The checkpoint does not record the session time zone. After a restart in another zone, the
   * cutoffs use the new zone's margin, so a row that the earlier zone's margin evicted can still
   * match under the new zone's longer day; the change of zone also changes what the condition
   * means for the rows already in the state. The V4 range-scan window and the left semi exact
   * cutoffs, which count a day in a zone with a fixed offset as 24 hours, depend on the zone in
   * the same way.
   */
  private def wholeDaysMaxErrorMicros(timeZoneId: Option[String]): Double = {
    val offsetRangeSeconds = zoneRules(timeZoneId) match {
      case Some(rules) if rules.isFixedOffset => 0
      case Some(rules) =>
        val offsets = rules.getTransitions.asScala.flatMap { t =>
          Seq(t.getOffsetBefore, t.getOffsetAfter)
        } ++ rules.getTransitionRules.asScala.flatMap { r =>
          Seq(r.getOffsetBefore, r.getOffsetAfter, r.getStandardOffset)
        } :+ rules.getOffset(Instant.EPOCH)
        val seconds = offsets.map(_.getTotalSeconds)
        seconds.max - seconds.min
      case None => ZoneOffset.MAX.getTotalSeconds - ZoneOffset.MIN.getTotalSeconds
    }
    offsetRangeSeconds * MICROS_PER_SECOND.toDouble
  }

  /**
   * The time and the unit, in microseconds, of the number that the expression converts a
   * TIMESTAMP to, if it does: a second for a cast to a number and for unix_seconds,
   * unix_timestamp and to_unix_timestamp, a millisecond for unix_millis, and a microsecond for
   * unix_micros. The functions other than the cast are the unix time functions that only the
   * rules of `seesThroughUnixTimeFunctions` read; see [[isUnixTimeFunction]].
   */
  private def timestampToNumber(e: Expression): Option[(Expression, Double)] = e match {
    case Cast(child, _: NumericType, _, _) if child.dataType == TimestampType =>
      Some((child, MICROS_PER_SECOND.toDouble))
    case UnixSeconds(child) if child.dataType == TimestampType =>
      Some((child, MICROS_PER_SECOND.toDouble))
    case UnixMillis(child) if child.dataType == TimestampType =>
      Some((child, MICROS_PER_MILLIS.toDouble))
    case UnixMicros(child) if child.dataType == TimestampType => Some((child, 1.0))
    case u: UnixTimestamp if u.timeExp.dataType == TimestampType =>
      Some((u.timeExp, MICROS_PER_SECOND.toDouble))
    case u: ToUnixTimestamp if u.timeExp.dataType == TimestampType =>
      Some((u.timeExp, MICROS_PER_SECOND.toDouble))
    case _ => None
  }

  /** Whether the expression is one of the unix time functions of [[timestampToNumber]]. */
  private def isUnixTimeFunction(e: Expression): Boolean = e match {
    case _: UnixSeconds | _: UnixMillis | _: UnixMicros | _: UnixTimestamp | _: ToUnixTimestamp =>
      true
    case _ => false
  }

  /**
   * Whether adding the interval adds whole days, which Spark adds in the session time zone, where
   * a day can be 23 or 25 hours long. An interval whose value is not known here counts as one.
   */
  private def addsWholeDays(interval: Expression): Boolean = {
    val value = if (interval.foldable) {
      try Option(interval.eval()) catch { case NonFatal(_) => None }
    } else {
      None
    }
    value.forall {
      case micros: Long => micros <= -MICROS_PER_DAY || micros >= MICROS_PER_DAY
      case i: CalendarInterval => i.days != 0
      case _ => true
    }
  }

  /**
   * The most, in microseconds, by which a cast to a number can move its input, where a number is
   * in units of `unitMicros`: one unit of the target type when the cast can drop or round a
   * fraction of that unit, else 0. A cast to DOUBLE counts as exact, and FLOAT is counted
   * separately.
   */
  private def castMaxErrorMicros(from: DataType, to: DataType, unitMicros: Double): Double = {
    def scale(dataType: DataType): Int = dataType match {
      case _: IntegralType => 0
      case d: DecimalType => d.scale
      case _: TimestampType => 6
      case _ => Int.MaxValue
    }
    to match {
      case _: IntegralType if scale(from) > 0 => unitMicros
      case d: DecimalType if scale(from) > d.scale => unitMicros * math.pow(10, -d.scale)
      case _ => 0.0
    }
  }

  /**
   * Collect all the terms present in an expression after converting it into the form
   * a + b + c + d where each term be either an attribute or a literal casted to long,
   * optionally wrapped in a unary minus.
   *
   * Unless `inexactTermsAsExact`, also returns how far the sum of the terms can be from the value
   * Spark computes:
   * - The most in microseconds, other than for FLOAT. Each addition of whole days to a time adds
   *   the range of UTC offsets of its time zone, since Spark adds them in that zone but the terms
   *   count each day as 24 hours; see [[wholeDaysMaxErrorMicros]]. Each cast of a value with a
   *   fractional part, such as a time, to an integral type, or to a DECIMAL with fewer fractional
   *   digits than its input, adds one unit of that type, since the terms read the cast as its
   *   input. A cast from an integral type, or from a DECIMAL without fractional digits, adds
   *   none.
   * - The number of operations that round to FLOAT: casts to FLOAT and FLOAT additions and
   *   subtractions. The terms read each as exact, but FLOAT can round a current time by a
   *   minute.
   *
   * With `seesThroughUnixTimeFunctions`, the terms see through the unix time functions of a
   * TIMESTAMP (see [[timestampToNumber]]) and read a non-null TIMESTAMP literal inside one
   * of those functions or inside a cast of a TIMESTAMP to a number as its microseconds;
   * otherwise, a TIMESTAMP literal inside a cast gives no terms, as a bare literal does. A
   * number in the expression is in the unit of the TIMESTAMPs it converts, so it gives no
   * terms when it converts them to numbers of different units. A number cast to TIMESTAMP
   * is in seconds. unix_seconds, unix_millis, unix_timestamp and to_unix_timestamp round
   * to their unit, so each adds one unit, a second or a millisecond, to the most in
   * microseconds, whatever `inexactTermsAsExact` is.
   */
  private def collectTerms(
      exprToCollectFrom: Expression,
      inexactTermsAsExact: Boolean,
      seesThroughUnixTimeFunctions: Boolean): (Seq[Expression], Double, Int) = {
    var invalid = false
    var inexactMicros = 0.0
    var floatRoundings = 0
    val secondMicros = MICROS_PER_SECOND.toDouble

    // The unit of the numbers outside any cast to TIMESTAMP.
    val numberUnitMicros = if (!seesThroughUnixTimeFunctions) {
      secondMicros
    } else {
      exprToCollectFrom.flatMap(timestampToNumber(_).map(_._2)).distinct match {
        case Seq() => secondMicros
        case Seq(unit) => unit
        case _ =>
          invalid = true
          secondMicros
      }
    }

    // Whether the walk is inside a conversion of a TIMESTAMP to a number through
    // convertTimestamp, which only the rules that see through unix time functions use.
    var inTimestampToNumber = false
    def underTimestampToNumber(body: => Seq[Expression]): Seq[Expression] = {
      val outer = inTimestampToNumber
      inTimestampToNumber = true
      try body finally inTimestampToNumber = outer
    }

    def countFloatRounding(dataType: DataType): Unit = {
      if (!inexactTermsAsExact && dataType == FloatType) floatRoundings += 1
    }

    // A TIMESTAMP converted to a number of `unitMicros` in a context whose numbers are in
    // `contextMicros`, and the most that the conversion can drop.
    def convertTimestamp(
        child: Expression,
        negate: Boolean,
        unitMicros: Double,
        contextMicros: Double,
        maxErrorMicros: Double): Seq[Expression] = {
      if (unitMicros != contextMicros) {
        invalid = true
        Seq.empty
      } else {
        inexactMicros += maxErrorMicros
        underTimestampToNumber(collect(child, negate, contextMicros))
      }
    }

    /** Wrap a term with UnaryMinus if its needs to be negated. */
    def negateIfNeeded(expr: Expression, minus: Boolean): Expression = {
      if (minus) UnaryMinus(expr) else expr
    }

    /**
     * Recursively split the expression into its leaf terms contains attributes or literals.
     * Returns terms only of the forms:
     *    Cast(AttributeReference), UnaryMinus(Cast(AttributeReference)),
     *    Cast(AttributeReference, Double), UnaryMinus(Cast(AttributeReference, Double))
     *    Multiply(Literal), UnaryMinus(Multiply(Literal))
     *    Multiply(Cast(Literal)), UnaryMinus(Multiple(Cast(Literal)))
     *
     * Note:
     * - If term needs to be negated for making it a commutative term,
     *   then it will be wrapped in UnaryMinus(...)
     * - Each terms will be representing timestamp value or time interval in microseconds,
     *   typed as doubles.
     * - `unitMicros` is the unit, in microseconds, of a number in `expr`.
     */
    def collect(expr: Expression, negate: Boolean, unitMicros: Double): Seq[Expression] = {
      expr match {
        case a @ Add(left, right, _) =>
          countFloatRounding(a.dataType)
          collect(left, negate, unitMicros) ++ collect(right, negate, unitMicros)
        case s @ Subtract(left, right, _) =>
          countFloatRounding(s.dataType)
          collect(left, negate, unitMicros) ++ collect(right, !negate, unitMicros)
        case TimestampAddInterval(left, right, timeZoneId, _) =>
          if (!inexactTermsAsExact && addsWholeDays(right)) {
            inexactMicros += wholeDaysMaxErrorMicros(timeZoneId)
          }
          collect(left, negate, unitMicros) ++ collect(right, negate, unitMicros)
        case DatetimeSub(_, _, child) => collect(child, negate, unitMicros)
        case UnaryMinus(child, _) =>
          collect(child, !negate, unitMicros)
        case CheckOverflow(child, _, _) =>
          collect(child, negate, unitMicros)
        case e if seesThroughUnixTimeFunctions && isUnixTimeFunction(e) =>
          timestampToNumber(e) match {
            case Some((time, unit)) =>
              // The function rounds to its unit, so it moves the time by less than one unit.
              convertTimestamp(time, negate, unit, unitMicros, if (unit > 1.0) unit else 0.0)
            case None =>
              invalid = true
              Seq.empty
          }
        case Cast(child, TimestampType, _, _) if child.dataType.isInstanceOf[NumericType] =>
          collect(child, negate, secondMicros)
        case Cast(child, dataType, _, _) =>
          dataType match {
            case _: NumericType if child.dataType == TimestampType &&
                seesThroughUnixTimeFunctions =>
              countFloatRounding(dataType)
              convertTimestamp(child, negate, secondMicros, unitMicros,
                if (inexactTermsAsExact) 0.0
                else castMaxErrorMicros(child.dataType, dataType, unitMicros))
            case _: NumericType | _: TimestampType =>
              countFloatRounding(dataType)
              if (!inexactTermsAsExact) {
                inexactMicros += castMaxErrorMicros(child.dataType, dataType, unitMicros)
              }
              collect(child, negate, unitMicros)
            case _ =>
              invalid = true
              Seq.empty
          }
        case a: AttributeReference =>
          val castedRef = if (a.dataType != DoubleType) Cast(a, DoubleType) else a
          Seq(negateIfNeeded(castedRef, negate))
        case lit: Literal =>
          // If literal of type calendar interval, then explicitly convert to millis
          // Convert other number like literal to doubles representing millis (by x1000)
          val castedLit = lit.dataType match {
            case CalendarIntervalType =>
              val calendarInterval = lit.value.asInstanceOf[CalendarInterval]
              if (calendarInterval.months != 0) {
                invalid = true
                logWarning(
                  log"Failed to extract state value watermark from condition " +
                    log"${MDC(JOIN_CONDITION, exprToCollectFrom)} " +
                    log"as imprecise intervals like months and years cannot be used for" +
                    log"watermark calculation. Use interval in terms of day instead.")
                Literal(0.0)
              } else {
                Literal(calendarInterval.days * MICROS_PER_DAY.toDouble +
                  calendarInterval.microseconds.toDouble)
              }
            case _: DayTimeIntervalType =>
              // Unbox and then cast
              Literal(lit.value.asInstanceOf[Long].toDouble)
            case DoubleType =>
              Multiply(lit, Literal(unitMicros))
            case _: NumericType =>
              Multiply(Cast(lit, DoubleType), Literal(unitMicros))
            case _: TimestampType =>
              // A TIMESTAMP literal outside a conversion of a TIMESTAMP to a number gives no terms,
              // as before: compared with an event time plus intervals, as in
              // lt > TIMESTAMP '2024-01-01 00:00:00', its conjunct holds no watermark, and under
              // the any-sign rules its constant cutoff would cap the cutoff of the other conjuncts.
              // When the terms do not see through unix time functions, as for a checkpoint written
              // before Spark 4.5, a literal inside a cast to a number gives no terms either, so
              // such a checkpoint keeps its earlier cutoffs.
              if (lit.value == null || !inTimestampToNumber) {
                invalid = true
                Literal(0.0)
              } else {
                Literal(lit.value.asInstanceOf[Long].toDouble)
              }
          }
          Seq(negateIfNeeded(castedLit, negate))
        case a @ _ =>
          logWarning(
            log"Failed to extract state value watermark from condition " +
              log"${MDC(JOIN_CONDITION, exprToCollectFrom)} due to " +
              log"${MDC(JOIN_CONDITION_SUB_EXPR, a)}")
          invalid = true
          Seq.empty
      }
    }

    val terms = exprToCollectFrom match {
      // The subtraction of one side of the comparison from the other is the solver's, not Spark's.
      case Subtract(left, right, _) =>
        collect(left, negate = false, numberUnitMicros) ++
          collect(right, negate = true, numberUnitMicros)
      case other => collect(other, negate = false, numberUnitMicros)
    }
    if (!invalid) (terms, inexactMicros, floatRoundings) else (Seq.empty, 0.0, 0)
  }
}
