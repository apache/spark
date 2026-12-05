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
 * @param evictByBoundedColumn an input with its own watermark is evicted by the TIMESTAMP column
 *                             that the condition bounds, see [[StreamingJoinHelper.stateEviction]].
 *                             `spark.sql.streaming.join.legacy.evictByEventTime` turns it off.
 * @param evictByCast an input with its own watermark that the condition bounds only through a
 *                    column cast to TIMESTAMP is evicted by that cast, see
 *                    [[StreamingJoinHelper.stateEviction]].
 *                    `spark.sql.streaming.join.legacy.castBoundEvictedByEventTime` turns it off.
 * @param inexactTermsAsExact the cutoffs count whole days and casts to numbers as exact, see
 *                            `spark.sql.streaming.join.legacy.countInexactCutoffTermsAsExact`.
 * @param seesThroughUnixTimeFunctions the cutoffs see through unix_seconds, unix_millis and
 *                                     unix_micros; `spark.sql.streaming.join.legacy.
 *                                     deriveNoCutoffThroughUnixTimeFunctions` turns it off.
 * @param wholeInputFallback an input with its own watermark whose condition bounds none of the
 *                           columns that eviction accepts is still evicted by its event time,
 *                           with the cutoff solved over the whole input, as earlier versions did.
 *                           Nothing ties the event time to the column that the condition bounds,
 *                           so that cutoff can evict rows that still match. Only the legacy mode
 *                           and restored checkpoints keep it.
 */
case class JoinEvictionRules(
    legacyMode: Boolean,
    evictByBoundedColumn: Boolean,
    evictByCast: Boolean,
    inexactTermsAsExact: Boolean,
    seesThroughUnixTimeFunctions: Boolean,
    wholeInputFallback: Boolean)

object JoinEvictionRules {
  /**
   * The rules of Spark 4.4 and earlier, with which a checkpoint that records no state order of
   * state format version 4 ordered it.
   */
  val legacy: JoinEvictionRules = JoinEvictionRules(legacyMode = true,
    evictByBoundedColumn = false, evictByCast = false, inexactTermsAsExact = true,
    seesThroughUnixTimeFunctions = false,
    wholeInputFallback = true)

  // A restored outer join that switches to the new eviction (see `fixRestoredCheckpoint`) keeps
  // the earlier eviction of an input that the condition bounds through no column that eviction
  // accepts: without eviction, the join would stop emitting that input's unmatched rows. With
  // false, such an input is not evicted, and StreamingSymmetricHashJoinExec fails the restart.
  private val restoredOuterJoinKeepsWholeInputFallback = true

  /**
   * The rules of a join, from the confs that the checkpoint restores.
   *
   * @param fixRestoredCheckpoint the join can switch to the new eviction even for a checkpoint
   *                              that restores the old one: its state format orders nothing by
   *                              the evicting column (versions 1 to 3), and no stateful operator
   *                              follows it, so no later operator depends on its old output
   *                              watermark.
   * @param outerJoin the join emits the unmatched rows of an input.
   */
  def fromConf(
      conf: SQLConf,
      fixRestoredCheckpoint: Boolean = false,
      outerJoin: Boolean = false): JoinEvictionRules = {
    val legacyMode = !conf.getConf(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE)
    val restoredEviction = conf.getConf(SQLConf.STREAMING_JOIN_LEGACY_EVICT_BY_EVENT_TIME)
    val restoredCastEviction =
      conf.getConf(SQLConf.STREAMING_JOIN_LEGACY_CAST_BOUND_EVICTED_BY_EVENT_TIME)
    JoinEvictionRules(
      legacyMode = legacyMode,
      evictByBoundedColumn = !legacyMode && (!restoredEviction || fixRestoredCheckpoint),
      evictByCast = !legacyMode && (!restoredCastEviction || fixRestoredCheckpoint),
      inexactTermsAsExact =
        conf.getConf(SQLConf.STREAMING_JOIN_LEGACY_COUNT_INEXACT_CUTOFF_TERMS_AS_EXACT),
      seesThroughUnixTimeFunctions =
        !conf.getConf(SQLConf.STREAMING_JOIN_LEGACY_DERIVE_NO_CUTOFF_THROUGH_UNIX_TIME_FUNCTIONS),
      wholeInputFallback = legacyMode || (restoredEviction || restoredCastEviction) &&
        (!fixRestoredCheckpoint || outerJoin && restoredOuterJoinKeepsWholeInputFallback))
  }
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
          inexactTermsAsExact = true, seesThroughUnixTimeFunctions = false)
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
   * offset, such as UTC, a day is always 24 hours.
   */
  def hasCalendarInterval(expr: Expression): Boolean = {
    def hasFixedOffset(timeZoneId: Option[String]): Boolean =
      zoneRules(timeZoneId).exists(_.isFixedOffset)
    def isCalendarInterval(interval: Expression, timeZoneId: Option[String]): Boolean = {
      // An interval that cannot be evaluated here counts as one with months.
      val value = if (interval.foldable) {
        try Option(interval.eval()) catch { case NonFatal(_) => None }
      } else {
        None
      }
      value.forall {
        case micros: Long =>
          (micros <= -MICROS_PER_DAY || micros >= MICROS_PER_DAY) && !hasFixedOffset(timeZoneId)
        case i: CalendarInterval => i.months != 0 || (i.days != 0 && !hasFixedOffset(timeZoneId))
        case _ => true
      }
    }
    expr.exists {
      case TimestampAddInterval(_, interval, timeZoneId) =>
        isCalendarInterval(interval, timeZoneId)
      case _: TimestampAddYMInterval => true
      case TimestampAdd(unit, _, _, _) =>
        !Set("MICROSECOND", "MILLISECOND", "SECOND", "MINUTE", "HOUR")
          .contains(unit.toUpperCase(Locale.ROOT))
      case _ => false
    }
  }

  /**
   * Find the ordinal of the equality key whose watermark evicts the state of both inputs.
   *
   * Join keys of both sides generate rows of the same fields, that is, same sequence of data
   * types. If one side (say left side) has a column (say timestamp) that has a watermark on it,
   * then it will never consider joining keys that are < state key watermark (i.e. event time
   * watermark). On the other side (i.e. right side), even if there is no watermark defined,
   * there has to be an equivalent column (i.e., timestamp). And any right side data that has the
   * timestamp < watermark will not match with left side data, as the left side get
   * filtered with the explicitly defined watermark. So, the watermark in timestamp column in
   * left side keys effectively causes the timestamp on the right side to have a watermark.
   * We will use the ordinal of the left timestamp in the left keys to find the corresponding
   * right timestamp in the right keys.
   */
  def findJoinKeyOrdinalForWatermark(
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression]): Option[Int] = {
    leftKeys.zipWithIndex.collectFirst {
      case (ne: NamedExpression, index) if ne.metadata.contains(delayKey) => index
    } orElse {
      rightKeys.zipWithIndex.collectFirst {
        case (ne: NamedExpression, index) if ne.metadata.contains(delayKey) => index
      }
    }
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
   *                                      functions of [[timestampToNumber]], which give none
   *                                      before SPARK-62662
   * @return state value watermark in milliseconds, is possible.
   */
  def getStateValueWatermark(
      attributesToFindStateWatermarkFor: AttributeSet,
      attributesWithEventWatermark: AttributeSet,
      joinCondition: Option[Expression],
      eventWatermark: Option[Long],
      inexactTermsAsExact: Boolean,
      seesThroughUnixTimeFunctions: Boolean): Option[Long] = {

    // If condition or event time watermark is not provided, then cannot calculate state watermark
    if (joinCondition.isEmpty || eventWatermark.isEmpty) return None

    // If there is not watermark attribute, then cannot define state watermark
    if (!attributesWithEventWatermark.exists(_.metadata.contains(delayKey))) return None

    def getStateWatermarkSafely(l: Expression, r: Expression): Option[Long] = {
      try {
        getStateWatermarkFromLessThenPredicate(l, r, attributesToFindStateWatermarkFor,
          attributesWithEventWatermark, eventWatermark, inexactTermsAsExact,
          seesThroughUnixTimeFunctions)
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
   * column in input order that the condition bounds, and then, with `includeCasts`, a cast of
   * another column to TIMESTAMP, such as a DATE column, that the condition bounds. Casts are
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
      includeCasts: Boolean = true): Option[(Expression, Long)] = {
    val eventTime = inputAttributes.find(_.metadata.contains(delayKey))
    val references = joinCondition.map(_.references).getOrElse(AttributeSet.empty)
    val candidates = eventTime.toSeq ++ inputAttributes.filter { a =>
      a.dataType == TimestampType && !eventTime.exists(_.semanticEquals(a)) &&
        references.contains(a)
    }
    // A cast that can fail on a malformed value is picked only in TRY mode, which the query text
    // sets, so the pick does not depend on the session conf; see castToTimestampCanFail.
    // A cast that the condition holds twice, as in CAST(d AS TIMESTAMP) BETWEEN a AND b, is
    // solved once.
    val casts = if (!includeCasts) Nil else joinCondition.toSeq.flatMap(_.collect {
      case c @ Cast(a: Attribute, TimestampType, _, mode)
          if inputAttributes.exists(_.semanticEquals(a)) &&
            (mode == EvalMode.TRY || !castToTimestampCanFail(a.dataType)) => c
    }).distinctBy(_.canonicalized)
    (candidates ++ casts).iterator.flatMap { e =>
      stateValueWatermarkOf(e, attributesWithEventWatermark, joinCondition, eventWatermark,
        inexactTermsAsExact, seesThroughUnixTimeFunctions).map(e -> _)
    }.nextOption()
  }

  /**
   * Whether a cast to TIMESTAMP from `dataType` can fail for a malformed value: from STRING,
   * FLOAT, DOUBLE or VARIANT, which raises an error or gives NULL depending on the eval mode, and
   * so on the session conf. Eviction would evaluate the cast on every row, and such a value has no
   * direction to read it as, so the pick takes such a cast only in TRY mode, as `try_cast` writes
   * it: there a malformed value gives NULL in the condition as in eviction, so the row can never
   * match. An input that only such a cast in another mode bounds gets no cutoff through it. A cast
   * from DATE or TIMESTAMP_NTZ fails only for a value beyond the TIMESTAMP range, which
   * [[evictionValue]] handles.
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
   * The state value watermark of a column, or of a cast of a column. A cast is solved as itself,
   * so that only a comparison of the cast bounds it, not another expression of its column.
   */
  private def stateValueWatermarkOf(
      evicted: Expression,
      attributesWithEventWatermark: AttributeSet,
      joinCondition: Option[Expression],
      eventWatermark: Option[Long],
      inexactTermsAsExact: Boolean,
      seesThroughUnixTimeFunctions: Boolean): Option[Long] = evicted match {
    case c: Cast =>
      val cast = AttributeReference("cast", TimestampType)()
      getStateValueWatermark(AttributeSet(cast), attributesWithEventWatermark,
        joinCondition.map(_.transform { case e if e.semanticEquals(c) => cast }),
        eventWatermark, inexactTermsAsExact, seesThroughUnixTimeFunctions)
    case e =>
      getStateValueWatermark(e.references, attributesWithEventWatermark, joinCondition,
        eventWatermark, inexactTermsAsExact, seesThroughUnixTimeFunctions)
  }

  /**
   * How a stream-stream join evicts the state of one input, decided from the plan alone, since
   * whether a cutoff exists does not depend on the watermark value. This is the one place that
   * decides it: the checker, the state watermark predicates, the order of state format version 4
   * and the operator metadata all follow it. In particular, it owns the exceptions to the rule
   * that a row with a NULL in its eviction column can never match, which holds only for
   * [[JoinStateEviction.ByValue]] with `conditionBoundsColumn`:
   *  - the legacy mode keeps applying a cutoff on any column of the input to its event time;
   *  - without `evictByBoundedColumn`, which a restored checkpoint can keep, so does an input
   *    that the condition bounds only through another column, as earlier versions did;
   *  - without `evictByCast`, which a restored checkpoint can keep, so does an input that the
   *    condition bounds only through a column cast to TIMESTAMP.
   * An input that the condition bounds through none of the columns or casts that eviction
   * accepts, such as only through a bare LONG column or a cast that can fail, is not evicted,
   * unless `wholeInputFallback` keeps the earlier eviction by its event time for it.
   *
   * State format version 4 orders its state by the result and records that order, see
   * `StreamingSymmetricHashJoinHelper.JoinStateOrder`. Any change to which column this picks must
   * ship with a legacy conf that the offset log records, so that restored checkpoints keep their
   * order; the test "state order of state format version 4 for each query shape" in
   * `StreamingSymmetricHashJoinHelperSuite` pins the current picks.
   *
   * @param inputAttributes the output of the input
   * @param otherInputAttributes the output of the other input
   * @param joinKeyOrdinalForWatermark the ordinal of the watermarked join key of this input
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
    def bounded: Option[ByValue] = if (rules.legacyMode) None else {
      getStateValueWatermarkColumn(inputAttributes, other, joinCondition, anyWatermark,
        rules.inexactTermsAsExact, rules.seesThroughUnixTimeFunctions,
        includeCasts = rules.evictByCast).map(_._1)
        .filter {
          case _: Cast => true
          case c => rules.evictByBoundedColumn || eventTime.exists(_.semanticEquals(c))
        }
        .map {
          case c @ Cast(a: Attribute, _, _, _) =>
            ByValue(a, conditionBoundsColumn = true, cast = Some(c))
          case a: Attribute => ByValue(a, conditionBoundsColumn = true)
        }
    }
    def wholeInput: Option[Attribute] = eventTime.filter { _ =>
      getStateValueWatermark(AttributeSet(inputAttributes), other, joinCondition,
        anyWatermark, rules.inexactTermsAsExact, rules.seesThroughUnixTimeFunctions).isDefined
    }
    joinKeyOrdinalForWatermark.map(ByKey).getOrElse {
      eventTime.flatMap { _ =>
        bounded.orElse {
          if (rules.wholeInputFallback) wholeInput.map(ByValue(_, conditionBoundsColumn = false))
          else None
        }
      }.getOrElse(NotEvicted)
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
        eventWatermark, rules.inexactTermsAsExact, rules.seesThroughUnixTimeFunctions)
    } else {
      getStateValueWatermark(AttributeSet(inputAttributes), AttributeSet(otherInputAttributes),
        joinCondition, eventWatermark, rules.inexactTermsAsExact,
        rules.seesThroughUnixTimeFunctions)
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
   */
  private def getStateWatermarkFromLessThenPredicate(
      leftExpr: Expression,
      rightExpr: Expression,
      attributesToFindStateWatermarkFor: AttributeSet,
      attributesWithEventWatermark: AttributeSet,
      eventWatermark: Option[Long],
      inexactTermsAsExact: Boolean,
      seesThroughUnixTimeFunctions: Boolean): Option[Long] = {

    val attributesInCondition =
      leftExpr.collect { case a: AttributeReference => a } ++
      rightExpr.collect { case a: AttributeReference => a }
    if (attributesInCondition.count(attributesToFindStateWatermarkFor.contains) > 1 ||
        attributesInCondition.count(attributesWithEventWatermark.contains) > 1) {
      // Multiple attribute occurrences on either side require coefficient handling.
      return None
    }

    def containsAttributeToFindStateConstraintFor(e: Expression): Boolean = {
      e.collectLeaves().collectFirst {
        case a @ AttributeReference(_, _, _, _)
          if attributesToFindStateWatermarkFor.contains(a) => a
      }.nonEmpty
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
    // function, which the earlier rules did not solve, gives no cutoff then.
    // TODO(SPARK-61985): the same for casts, which the earlier rules solve.
    val watermarkTerms = terms.filter(_.references.exists(attributesWithEventWatermark.contains))
    if (seesThroughUnixTimeFunctions &&
        watermarkTerms.exists(_.exists(_.isInstanceOf[UnaryMinus])) &&
        (leftExpr.exists(isUnixTimeFunction) || rightExpr.exists(isUnixTimeFunction))) {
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
   * TIMESTAMP; see [[timestampToNumber]]. A number in the expression is in the unit of the
   * TIMESTAMPs it converts, so it gives no terms when it converts them to numbers of different
   * units. A number cast to TIMESTAMP is in seconds. unix_seconds, unix_millis, unix_timestamp
   * and to_unix_timestamp round to their unit, so each adds one unit, a second or a millisecond,
   * to the most in microseconds, whatever `inexactTermsAsExact` is.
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
        collect(child, negate, contextMicros)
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
        case TimestampAddInterval(left, right, timeZoneId) =>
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
              Multiply(PreciseTimestampConversion(lit, TimestampType, LongType), Literal(1000000.0))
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
