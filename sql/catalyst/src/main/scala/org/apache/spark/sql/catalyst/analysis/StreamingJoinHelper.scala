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
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, EventTimeWatermark, Expand, Filter, LogicalPlan, Project, UnaryNode, Union}
import org.apache.spark.sql.catalyst.plans.logical.EventTimeWatermark._
import org.apache.spark.sql.catalyst.util.DateTimeConstants._
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.CalendarInterval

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
   * timestamp < watermark will not match with left side data, as the left side gets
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
   * Whether an equality key of one input bounds, by that input's watermark, the equal key of the
   * other input's state rows. Later rows of this input pass late-row filtering only with the
   * watermarked column, or the end of a watermarked window, above the watermark. Their keys are
   * above it too if the key is that column, or that column shifted forward by constants. With a
   * backward shift, or a key in another form, they can still match state keys at or below the
   * watermark, which eviction removes.
   *
   * The watermark comes from the input's output, not from the key's reference, which keeps the
   * metadata of the plan it was taken from. A column that the join condition names reaches the
   * join, so any watermarked column of the output counts for it: it is the one late-row filtering
   * compares, or the join fails with MULTIPLE_EVENT_TIME_COLUMNS. With
   * spark.sql.streaming.statefulOperator.allowMultiple false, late-row filtering compares the
   * first one without that failure, so only the first one counts. A key, or the start of a shift,
   * can also be a column that the input computes before the join, in a Project or an Aggregate
   * below it. Its base must be the first watermarked column of the output, or a column that it
   * renames. The lookup passes through any other unary node whose child outputs the column, since
   * a node that changes a column's values almost always gives it a new expression ID. It stops at
   * the two that do not: an Expand, whose projections can change a column per row under the same
   * ID, except for the windows of a sliding window, and an Aggregate for a session window, whose
   * merging changes a grouped session window's values under the same ID. It also stops at any
   * other node except a Union, whose children must each compute the key from the column at the
   * position that late-row filtering compares, or, when the join filters no late rows of the
   * input, from their own event time.
   *
   * The input is a child of a join in an optimized plan, whose keys eviction uses. So the key has
   * no cast to the type that its input already has, and no interval subtraction, which the
   * optimizer replaces by an addition of the negated interval. When column pruning drops every
   * watermarked column of the input before the join, late-row filtering compares none of them,
   * so later rows of the input are not filtered. A key computed from the event time of the
   * input's only EventTimeWatermark, or a column that renames it, still counts: a later row whose
   * key can equal an evicted state key has that event time at or below the watermark, so it is
   * late, and watermark semantics do not require a late row to be joined. For a key that reads
   * only the end of a window, the optimizer inlines the expression that TimeWindowResolution
   * builds for that end, which the lookup recognizes, see [[WindowEnd]]. A struct that the input
   * computes, such as a window added before its watermark, counts through the definition of its
   * end, and a struct key through its end, which eviction compares.
   */
  def isKeyBoundedByWatermark(key: Expression, input: LogicalPlan): Boolean = {
    def aliasChild(a: Attribute, namedExpressions: Seq[NamedExpression]): Option[Expression] =
      namedExpressions.collectFirst { case al: Alias if al.exprId == a.exprId => al.child }
    // The node at or below `plan` that produces `a`, with the conditions of the Filters above it:
    // a Project or an Aggregate that computes it, or an Expand or a Union that outputs it.
    def producer(a: Attribute, plan: LogicalPlan, filters: Seq[Expression] = Nil)
        : Option[(LogicalPlan, Seq[Expression])] = plan match {
      // Session-window merging changes a grouped session window's values under the same ID.
      case _: Aggregate if a.metadata.contains(SessionWindow.marker) => None
      case Project(projectList, _) if aliasChild(a, projectList).isDefined => Some(plan -> filters)
      case aggregate: Aggregate if aliasChild(a, aggregate.aggregateExpressions).isDefined =>
        Some(plan -> filters)
      case _: Expand | _: Union => Some(plan -> filters).filter(_ => plan.outputSet.contains(a))
      case Filter(condition, child) if child.outputSet.contains(a) =>
        producer(a, child, filters :+ condition)
      case node: UnaryNode if node.child.outputSet.contains(a) => producer(a, node.child, filters)
      case _ => None
    }
    // The expression that defines `a` in a Project or an Aggregate, and the plan it reads.
    def definition(a: Attribute, plan: LogicalPlan): Option[(Expression, LogicalPlan)] =
      producer(a, plan).collect {
        case (Project(projectList, child), _) => aliasChild(a, projectList).get -> child
        case (aggregate: Aggregate, _) =>
          aliasChild(a, aggregate.aggregateExpressions).get -> aggregate.child
      }
    // `a` and the columns that it renames.
    def renames(a: Attribute, plan: LogicalPlan): Set[ExprId] =
      Iterator.iterate(Option[(Expression, LogicalPlan)]((a, plan))) {
        case Some((attribute: Attribute, below)) => definition(attribute, below)
        case _ => None
      }.takeWhile(_.isDefined).flatten.collect { case (b: Attribute, _) => b.exprId }.toSet
    val watermarkedColumns = input.output.filter(_.metadata.contains(delayKey))
    val watermarked = (if (SQLConf.get.getConf(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE)) {
      watermarkedColumns
    } else {
      watermarkedColumns.take(1)
    }).map(_.exprId).toSet
    // The event time of the only EventTimeWatermark of `plan`, and the columns that rename it.
    def eventTimeAndRenames(plan: LogicalPlan): Set[ExprId] =
      plan.collect { case w: EventTimeWatermark => w } match {
        case Seq(watermark) =>
          val renamesOf = plan.flatMap(_.expressions).flatMap(_.collect {
            case alias @ Alias(renamed: Attribute, _) => renamed.exprId -> alias.exprId
          })
          Iterator.iterate(Set(watermark.eventTime.exprId)) { ids =>
            ids ++ renamesOf.collect { case (renamed, id) if ids.contains(renamed) => id }
          }.sliding(2).collectFirst { case Seq(ids, next) if ids == next => ids }.get
        case _ => Set.empty
      }
    // The first watermarked column of the output, which late-row filtering compares, and the
    // columns it renames, or, when column pruning drops every watermarked column, the input's
    // event time.
    val firstAndRenamed = watermarkedColumns.headOption.map(renames(_, input))
      .getOrElse(eventTimeAndRenames(input))
    // A fresh copy, as ConstantFolding makes, keeps the state of a stateful expression unchanged.
    def isNotBackward(shift: Expression): Boolean = shift.foldable &&
      (shift.freshCopyIfContainsStatefulExpression().eval() match {
        case i: CalendarInterval => i.months >= 0 && i.days >= 0 && i.microseconds >= 0
        case n: java.lang.Number => n.longValue >= 0
        case _ => false
      })

    // `definition` with each subexpression that a column in `computed` of the same projection
    // computes replaced by that column: the two have equal values in every row, since
    // semanticEquals holds only for deterministic expressions.
    def withComputedColumns(
        definition: Expression,
        namedExpressions: Seq[NamedExpression],
        computed: Set[ExprId]): Expression = {
      val computedColumns = namedExpressions.collect {
        case alias: Alias if computed.contains(alias.exprId) => alias
      }
      definition.transformDown {
        case e if computedColumns.exists(_.child.semanticEquals(e)) =>
          computedColumns.find(_.child.semanticEquals(e)).get.toAttribute
      }
    }

    // `bases` are the columns that count as the one late-row filtering compares for `key`, and
    // `computed` the ones for an expression that defines a column of `key` below `plan`.
    def isBounded(
        key: Expression,
        plan: LogicalPlan,
        bases: Set[ExprId],
        computed: Set[ExprId]): Boolean = {
      def bounded(expression: Expression): Boolean = isBounded(expression, plan, bases, computed)
      key match {
        case a: AttributeReference => bases.contains(a.exprId) || producer(a, plan).exists {
          // A copy of the event time that the projection computes beside it counts as that column.
          case (Project(projectList, child), _) => isBounded(
            withComputedColumns(aliasChild(a, projectList).get, projectList, computed), child,
            computed, computed)
          case (aggregate: Aggregate, _) =>
            val aggregates = aggregate.aggregateExpressions
            isBounded(withComputedColumns(aliasChild(a, aggregates).get, aggregates, computed),
              aggregate.child, computed, computed)
          case (union: Union, _) => isBoundedInEveryChild(a, union, computed)
          // A sliding window counts through its end, the field that eviction compares.
          case (_: Expand, _) =>
            structEndOrdinal(a.dataType).exists(isStructEndBounded(a, _, plan, computed))
          case _ => false
        }
        // The field of a watermarked struct that late-row filtering compares, its end.
        case GetStructField(a: AttributeReference, ordinal, _) if isWindowEnd(a, ordinal) =>
          bases.contains(a.exprId) || isStructEndBounded(a, ordinal, plan, computed)
        // A struct key matches only state keys with the same end, the field that eviction
        // compares, see WatermarkSupport.watermarkExpression.
        case struct: CreateNamedStruct
            if structEndOrdinal(struct.dataType).exists(_ < struct.valExprs.length) =>
          bounded(struct.valExprs(structEndOrdinal(struct.dataType).get))
        // A session window's end is `t + gap` in two conversions that cancel out, see
        // TimeWindowResolution.buildSessionWindowRewrite.
        case KnownNullable(child) => bounded(child)
        case PreciseTimestampConversion(
            PreciseTimestampConversion(child, fromType, LongType), LongType, toType)
            if fromType == toType =>
          bounded(child)
        case WindowEnd(time, size, slide, offset) if size - offset >= slide => bounded(time)
        case TimestampAddInterval(start, interval, _) => isNotBackward(interval) && bounded(start)
        case TimestampAddYMInterval(start, interval, _) =>
          isNotBackward(interval) && bounded(start)
        case TimestampAdd(_, quantity, start, _) => isNotBackward(quantity) && bounded(start)
        case _ => false
      }
    }

    // A Union outputs the columns of its first child, with that child's watermark, so late-row
    // filtering compares the column at one position for the rows of every child. Each child
    // must compute the key at its position from its own column at that position.
    def isBoundedInEveryChild(a: Attribute, union: Union, computed: Set[ExprId]): Boolean = {
      val keyIndex = union.output.indexWhere(_.exprId == a.exprId)
      union.output.indices.filter(i => computed.contains(union.output(i).exprId)) match {
        case Seq(baseIndex) => union.children.forall { child =>
          val childBases = renames(child.output(baseIndex), child)
          isBounded(child.output(keyIndex), child, childBases, childBases)
        }
        // Without late-row filtering, a row of each child that can match an evicted state row is
        // late by that child's own event time.
        case Seq() if watermarkedColumns.isEmpty => union.children.forall { child =>
          val childBases = eventTimeAndRenames(child)
          childBases.nonEmpty && isBounded(child.output(keyIndex), child, childBases, childBases)
        }
        case _ => false
      }
    }

    // The end of a struct that the input computes, as a window that it adds before its
    // watermark: a struct that a Project or an Aggregate builds, another struct that it renames,
    // or the windows of a sliding window, which come from an Expand, one projection per window,
    // see TimeWindowResolution.buildTimeWindowRewrite. Each such window's end is above its time
    // column when its length minus its offset is at least the slide, or when a Filter above the
    // Expand drops the windows that end at or before that column.
    def isStructEndBounded(
        window: Attribute,
        endOrdinal: Int,
        plan: LogicalPlan,
        computed: Set[ExprId]): Boolean = producer(window, plan).exists {
      case (_: Project | _: Aggregate, _) => definition(window, plan).exists {
        case (struct: CreateNamedStruct, below) if endOrdinal < struct.valExprs.length =>
          isBounded(struct.valExprs(endOrdinal), below, computed, computed)
        case (renamed: AttributeReference, below) =>
          isBounded(GetStructField(renamed, endOrdinal), below, computed, computed)
        case _ => false
      }
      case (expand: Expand, filters) =>
        val windowIndex = expand.output.indexWhere(_.exprId == window.exprId)
        val ends = expand.projections.map(_(windowIndex) match {
          case struct: CreateNamedStruct if struct.valExprs.length == 2 =>
            WindowEnd.unapply(struct.valExprs(endOrdinal))
          case _ => None
        })
        def isEnd(e: Expression): Boolean = e match {
          case GetStructField(w: Attribute, `endOrdinal`, _) => w.exprId == window.exprId
          case _ => false
        }
        lazy val endsAfterTime = filters.flatMap(splitConjunctivePredicates).collect {
          case LessThan(time, end) if isEnd(end) => time
          case GreaterThan(end, time) if isEnd(end) => time
        }
        ends.nonEmpty && ends.forall(_.isDefined) && (ends.flatten.head._1 match {
          // The Expand passes the time column through unchanged, so the column that late-row
          // filtering compares has its value in every window's row.
          case time: Attribute =>
            val timeIndices = expand.output.indices.filter(expand.output(_).exprId == time.exprId)
            computed.contains(time.exprId) && timeIndices.nonEmpty &&
              timeIndices.forall(i => expand.projections.forall(_(i).semanticEquals(time))) &&
              ends.flatten.forall { case (t, size, slide, offset) =>
                t.semanticEquals(time) &&
                  (size - offset >= slide || endsAfterTime.exists(_.semanticEquals(time)))
              }
          case _ => false
        })
      case _ => false
    }

    isBounded(key, input, watermarked, firstAndRenamed)
  }

  /**
   * Whether a conjunct of `condition` bounds `key` from below by an expression of the other input
   * that [[isKeyBoundedByWatermark]] accepts, such as `key >= otherTime`, `key > otherTime +
   * INTERVAL 1 SECOND`, or the lower end of `key BETWEEN otherTime AND otherTime + INTERVAL 1
   * HOUR`. A later row of the other input passes late-row filtering only with such an expression
   * above the watermark, so it matches only state rows whose key is above the watermark too,
   * which key eviction keeps. Only a timestamp key counts, since eviction compares a struct key by
   * its end field.
   */
  def isKeyBoundedFromBelowByWatermark(
      key: Expression,
      condition: Option[Expression],
      other: LogicalPlan): Boolean = {
    def isBound(bounded: Expression, bound: Expression): Boolean =
      bounded.semanticEquals(key) && isKeyBoundedByWatermark(bound, other)
    key.dataType == TimestampType && condition.toSeq.flatMap(splitConjunctivePredicates).exists {
      case GreaterThanOrEqual(bounded, bound) => isBound(bounded, bound)
      case GreaterThan(bounded, bound) => isBound(bounded, bound)
      case LessThanOrEqual(bound, bounded) => isBound(bounded, bound)
      case LessThan(bound, bounded) => isBound(bounded, bound)
      case _ => false
    }
  }

  /**
   * Whether `ordinal` is the field of the struct `window` that late-row filtering and state
   * eviction read as its event time, see [[EventTimeWatermark.windowEndOrdinalByName]].
   */
  private def isWindowEnd(window: Attribute, ordinal: Int): Boolean =
    structEndOrdinal(window.dataType).contains(ordinal)

  // The ordinal of the field of a struct of `dataType` that late-row filtering and eviction read.
  private def structEndOrdinal(dataType: DataType): Option[Int] = dataType match {
    case struct: StructType => Some(EventTimeWatermark.windowEndOrdinalByName(struct).getOrElse(1))
    case _ => None
  }

  /**
   * Extracts the time column `t`, the length, the slide and the offset from the end of a window,
   * in the form that [[TimeWindowResolution.buildTimeWindowRewrite]] builds:
   * `t - (r < 0 ? r + slide : r) - offset + length`, where `r = (t - startTime) % slide` and the
   * offset is a multiple of the slide, 0 for the first window. The subtracted remainder term is
   * in `[0, slide)`, so the end is above `t` when `length - offset >= slide`. Any other
   * expression, including one from a changed rewrite, does not match, so the key is rejected.
   */
  private object WindowEnd {
    private def isZero(e: Expression): Boolean = e match {
      case Literal(n: java.lang.Number, _) => n.longValue == 0
      case _ => false
    }

    def unapply(end: Expression): Option[(Expression, Long, Long, Long)] = end match {
      case KnownNullable(child) => unapply(child)
      case PreciseTimestampConversion(Add(start, Literal(size: Long, LongType), _), LongType, _) =>
        val (lastStart, offset) = start match {
          case Subtract(s, Literal(offset: Long, LongType), _) => (s, offset)
          case _ => (start, 0L)
        }
        lastStart match {
          case Subtract(time @ PreciseTimestampConversion(t, _, LongType), CaseWhen(
              Seq((LessThan(r1, zero), Add(r2, Literal(slide: Long, LongType), _))), Some(r3)), _)
              if isZero(zero) && r1.semanticEquals(r2) && r1.semanticEquals(r3) =>
            r1 match {
              case Remainder(Subtract(time2, Literal(_: Long, LongType), _),
                  Literal(remainderSlide: Long, LongType), _)
                  if time2.semanticEquals(time) && remainderSlide == slide && slide > 0 &&
                    offset >= 0 =>
                Some((t, size, slide, offset))
              case _ => None
            }
          case _ => None
        }
      case _ => None
    }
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
            seesThroughUnixTimeFunctions).isDefined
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
      seesThroughUnixTimeFunctions)
  }

  /**
   * The steps of [[getStateWatermarkFromLessThenPredicate]] after it collects the terms of the
   * comparison: pick the term of leftTime and check its sign, put the watermark in for rightTime,
   * and evaluate. `usesUnixTimeFunction` is whether the comparison converts a time through a unix
   * time function.
   */
  private def solveFromTerms(
      terms: Seq[Expression],
      inexactMicros: Double,
      floatRoundings: Int,
      usesUnixTimeFunction: Boolean,
      attributesToFindStateWatermarkFor: AttributeSet,
      attributesWithEventWatermark: AttributeSet,
      eventWatermark: Option[Long],
      seesThroughUnixTimeFunctions: Boolean): Option[Long] = {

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
    // function, which the earlier rules did not solve, gives no cutoff then.
    // TODO(SPARK-61985): the same for casts, which the earlier rules solve; then drop the
    // condition on unix time functions, so that one rule covers both.
    val watermarkTerms = terms.filter(_.references.exists(attributesWithEventWatermark.contains))
    if (seesThroughUnixTimeFunctions &&
        watermarkTerms.exists(_.exists(_.isInstanceOf[UnaryMinus])) && usesUnixTimeFunction) {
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
