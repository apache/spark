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

package org.apache.spark.sql.catalyst.optimizer

import java.time.{Instant, LocalDate}
import java.time.zone.ZoneRules

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.Literal.FalseLiteral
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{BINARY_COMPARISON, IN, INSET}
import org.apache.spark.sql.catalyst.types.{DataTypeUtils, PhysicalDataType}
import org.apache.spark.sql.catalyst.util.{DateFormatter, DateTimeUtils}
import org.apache.spark.sql.internal.LegacyBehaviorPolicy
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/**
 * Unwrap casts in binary comparison or `In/InSet` operations with patterns like following:
 *
 * - `BinaryComparison(Cast(fromExp, toType), Literal(value, toType))`
 * - `BinaryComparison(Literal(value, toType), Cast(fromExp, toType))`
 * - `In(Cast(fromExp, toType), Seq(Literal(v1, toType), Literal(v2, toType), ...)`
 * - `InSet(Cast(fromExp, toType), Set(v1, v2, ...))`
 *
 * This rule optimizes expressions with the above pattern by either replacing the cast with simpler
 * constructs, or moving the cast from the expression side to the literal side, which enables them
 * to be optimized away later and pushed down to data sources.
 *
 * Currently this handles cases where:
 *   1). `fromType` (of `fromExp`) and `toType` are of numeric types (i.e., short, int, float,
 *     decimal, etc), boolean type or datetime type
 *   2). `fromType` can be safely coerced to `toType` without precision loss (e.g., short to int,
 *     int to long, time(3) to time(6), but not long to int, nor int to boolean)
 *
 * If the above conditions are satisfied, the rule checks to see if the literal `value` is within
 * range `(min, max)`, where `min` and `max` are the minimum and maximum value of `fromType`,
 * respectively. If this is true then it means we may safely cast `value` to `fromType` and thus
 * able to move the cast to the literal side. That is:
 *
 *   `cast(fromExp, toType) op value` ==> `fromExp op cast(value, fromType)`
 *
 * Note there are some exceptions to the above: if casting from `value` to `fromType` causes
 * rounding up or down, the above conversion will no longer be valid. Instead, the rule does the
 * following:
 *
 * if casting `value` to `fromType` causes rounding up:
 *  - `cast(fromExp, toType) > value` ==> `fromExp >= cast(value, fromType)`
 *  - `cast(fromExp, toType) >= value` ==> `fromExp >= cast(value, fromType)`
 *  - `cast(fromExp, toType) === value` ==> if(isnull(fromExp), null, false)
 *  - `cast(fromExp, toType) <=> value` ==> false (if `fromExp` is deterministic)
 *  - `cast(fromExp, toType) <= value` ==> `fromExp < cast(value, fromType)`
 *  - `cast(fromExp, toType) < value` ==> `fromExp < cast(value, fromType)`
 *
 * Similarly for the case when casting `value` to `fromType` causes rounding down.
 *
 * If the `value` is not within range `(min, max)`, the rule breaks the scenario into different
 * cases and try to replace each with simpler constructs.
 *
 * if `value > max`, the cases are of following:
 *  - `cast(fromExp, toType) > value` ==> if(isnull(fromExp), null, false)
 *  - `cast(fromExp, toType) >= value` ==> if(isnull(fromExp), null, false)
 *  - `cast(fromExp, toType) === value` ==> if(isnull(fromExp), null, false)
 *  - `cast(fromExp, toType) <=> value` ==> false (if `fromExp` is deterministic)
 *  - `cast(fromExp, toType) <= value` ==> if(isnull(fromExp), null, true)
 *  - `cast(fromExp, toType) < value` ==> if(isnull(fromExp), null, true)
 *
 * if `value == max`, the cases are of following:
 *  - `cast(fromExp, toType) > value` ==> if(isnull(fromExp), null, false)
 *  - `cast(fromExp, toType) >= value` ==> fromExp == max
 *  - `cast(fromExp, toType) === value` ==> fromExp == max
 *  - `cast(fromExp, toType) <=> value` ==> fromExp <=> max
 *  - `cast(fromExp, toType) <= value` ==> if(isnull(fromExp), null, true)
 *  - `cast(fromExp, toType) < value` ==> fromExp =!= max
 *
 * Similarly for the cases when `value == min` and `value < min`.
 *
 * Further, the above `if(isnull(fromExp), null, false)` is represented using conjunction
 * `and(isnull(fromExp), null)`, to enable further optimization and filter pushdown to data sources.
 * Similarly, `if(isnull(fromExp), null, true)` is represented with `or(isnotnull(fromExp), null)`.
 *
 * For `In/InSet` operation, first the rule transform the expression to Equals:
 * `Seq(
 *   EqualTo(Cast(fromExp, toType), Literal(v1, toType)),
 *   EqualTo(Cast(fromExp, toType), Literal(v2, toType)),
 *   ...
 * )`
 * and using the same rule with `BinaryComparison` show as before to optimize each `EqualTo`.
 *
 * Additionally, for binary comparisons of `Cast(dateExp, StringType)` with a `StringType` literal
 * (not `In`/`InSet`), see `unwrapStringToDate`.
 */
object UnwrapCastInBinaryComparison extends Rule[LogicalPlan] with SQLConfHelper {

  private val minDateDays: Int = DateTimeUtils.localDateToDays(LocalDate.of(1, 1, 1))
  private val maxDateDays: Int = DateTimeUtils.localDateToDays(LocalDate.of(9999, 12, 31))
  private val maxDateLit: Literal = Literal(maxDateDays, DateType)

  override def apply(plan: LogicalPlan): LogicalPlan = plan.transformWithPruning(
    _.containsAnyPattern(BINARY_COMPARISON, IN, INSET), ruleId) {
    case l: LogicalPlan =>
      l.transformExpressionsUpWithPruning(
        _.containsAnyPattern(BINARY_COMPARISON, IN, INSET), ruleId) {
        case e @ (BinaryComparison(_, _) | In(_, _) | InSet(_, _)) => unwrapCast(e).getOrElse(e)
      }
  }

  private def unwrapCast(exp: Expression): Option[Expression] = exp match {
    // Not a canonical form. In this case we first canonicalize the expression by swapping the
    // literal and cast side, then process the result and swap the literal and cast again to
    // restore the original order.
    case BinaryComparison(_: Literal, _: Cast) =>
      def swap(e: Expression): Expression = e match {
        case GreaterThan(left, right) => LessThan(right, left)
        case GreaterThanOrEqual(left, right) => LessThanOrEqual(right, left)
        case EqualTo(left, right) => EqualTo(right, left)
        case EqualNullSafe(left, right) => EqualNullSafe(right, left)
        case LessThanOrEqual(left, right) => GreaterThanOrEqual(right, left)
        case LessThan(left, right) => GreaterThan(right, left)
        case _ => e
      }

      unwrapCast(swap(exp)).map(swap)

    // In case both sides have numeric type, optimize the comparison by removing casts or
    // moving cast to the literal side. The same applies to a time cast to a larger precision,
    // which keeps the value like a decimal cast to a larger scale.
    case be @ BinaryComparison(
      Cast(fromExp, toType @ (_: NumericType | _: TimeType), _, _), Literal(value, literalType))
        if canImplicitlyCast(fromExp, toType, literalType) && value != null =>
      Some(simplifyNumericComparison(be, fromExp, toType, value))

    case be @ BinaryComparison(
      Cast(fromExp, _, timeZoneId, evalMode), date @ Literal(value, DateType))
        if AnyTimestampType.acceptsType(fromExp.dataType) && value != null &&
          keepsDateOrder(be, fromExp.dataType, value.asInstanceOf[Int], timeZoneId) =>
      Some(unwrapDateToTimestamp(be, fromExp, date, timeZoneId, evalMode))

    case be @ BinaryComparison(
      Cast(fromExp, _, timeZoneId, evalMode), ts @ Literal(value, _))
        if fromExp.dataType == DateType && AnyTimestampType.acceptsType(ts.dataType) &&
          value != null && isWithinOneDate(ts, timeZoneId) =>
      Some(unwrapTimestampToDate(be, fromExp, ts, timeZoneId, evalMode))

    case exp @ BinaryComparison(
      Cast(fromExp, StringType, _, _), Literal(value: UTF8String, StringType))
        if fromExp.dataType == DateType &&
          conf.legacyTimeParserPolicy != LegacyBehaviorPolicy.LEGACY =>
      unwrapStringToDate(exp, fromExp, value)

    // Timestamp/Timestamp_NTZ -> Timestamp_NTZ/Timestamp
    case be @ BinaryComparison(
      c @ Cast(fromExp, _, timeZoneId, evalMode), Literal(value, literalType))
        if AnyTimestampType.acceptsType(fromExp.dataType) &&
          AnyTimestampType.acceptsType(literalType) && value != null =>
      // datetime with timezone is tricky, do a round trip to check if the rewrite is okay. The
      // round trip looks at the literal only, so check the other values of the column as well.
      val newCast = Cast(Literal(value, literalType), fromExp.dataType, timeZoneId, evalMode)
      val roundTrip = Cast(newCast, literalType, timeZoneId, evalMode)
      if (roundTrip.eval().asInstanceOf[Long] == value.asInstanceOf[Long] &&
          keepsTimestampOrder(fromExp.dataType, literalType, value.asInstanceOf[Long],
            timeZoneId)) {
        val newExpr = be.withNewChildren(Seq(fromExp, newCast))
        Some(newExpr)
      } else {
        None
      }

    // As the analyzer makes sure that the list of In is already of the same data type, then the
    // rule can simply check the first literal in `in.list` can implicitly cast to `toType` or not,
    // and note that:
    // 1. this rule doesn't convert in when `in.list` is empty or `in.list` contains only null
    // values.
    // 2. this rule only handles the case when both `fromExp` and value in `in.list` are of numeric
    // type, or of time type.
    // 3. this rule doesn't optimize In when `in.list` contains an expression that is not literal.
    case in @ In(Cast(fromExp, toType @ (_: NumericType | _: TimeType), tz, mode),
        list @ Seq(firstLit, _*))
      if canImplicitlyCast(fromExp, toType, firstLit.dataType) && in.inSetConvertible =>
      val (nullList, canCastList) = castLiterals(fromExp.dataType, toType, list)
      if (nullList.isEmpty && canCastList.isEmpty) {
        // only have cannot cast to fromExp.dataType literals
        Some(falseIfNotNull(fromExp))
      } else {
        // cast null value to fromExp.dataType, to make sure the new return list is in the same
        // data type.
        val newList = nullList.map(lit => Cast(lit, fromExp.dataType, tz, mode)) ++ canCastList
        Some(In(fromExp, newList.toSeq))
      }

    case inSet: InSet =>
      unwrapCastInSet(inSet).map {
        // only have cannot cast to fromExp.dataType literals
        case (fromExp, values) if values.isEmpty => falseIfNotNull(fromExp)
        case (fromExp, values) => InSet(fromExp, values)
      }

    case _ => None
  }

  /**
   * Check if the input `value` is within range `(min, max)` of the `fromType`, where `min` and
   * `max` are the minimum and maximum value of the `fromType`. If the above is true, this
   * optimizes the expression by moving the cast to the literal side. Otherwise if result is not
   * true, this replaces the input binary comparison `exp` with simpler expressions.
   */
  private def simplifyNumericComparison(
      exp: BinaryComparison,
      fromExp: Expression,
      toType: DataType,
      value: Any): Expression = {

    val fromType = fromExp.dataType
    val ordering = PhysicalDataType.ordering(toType)
    val range = getRange(fromType)

    if (range.isDefined) {
      val (min, max) = range.get
      val (minInToType, maxInToType) = {
        (Cast(Literal(min), toType).eval(), Cast(Literal(max), toType).eval())
      }
      val minCmp = ordering.compare(value, minInToType)
      val maxCmp = ordering.compare(value, maxInToType)

      if (maxCmp >= 0 || minCmp <= 0) {
        return if (maxCmp > 0) {
          exp match {
            case EqualTo(_, _) | GreaterThan(_, _) | GreaterThanOrEqual(_, _) =>
              falseIfNotNull(fromExp)
            case LessThan(_, _) | LessThanOrEqual(_, _) =>
              trueIfNotNull(fromExp)
            // make sure the expression is evaluated if it is non-deterministic
            case EqualNullSafe(_, _) if exp.deterministic =>
              FalseLiteral
            case _ => exp
          }
        } else if (maxCmp == 0) {
          exp match {
            case GreaterThan(_, _) =>
              falseIfNotNull(fromExp)
            case LessThanOrEqual(_, _) =>
              trueIfNotNull(fromExp)
            case LessThan(_, _) =>
              Not(EqualTo(fromExp, Literal(max, fromType)))
            case GreaterThanOrEqual(_, _) | EqualTo(_, _) =>
              EqualTo(fromExp, Literal(max, fromType))
            case EqualNullSafe(_, _) =>
              EqualNullSafe(fromExp, Literal(max, fromType))
            case _ => exp
          }
        } else if (minCmp < 0) {
          exp match {
            case GreaterThan(_, _) | GreaterThanOrEqual(_, _) =>
              trueIfNotNull(fromExp)
            case LessThan(_, _) | LessThanOrEqual(_, _) | EqualTo(_, _) =>
              falseIfNotNull(fromExp)
            // make sure the expression is evaluated if it is non-deterministic
            case EqualNullSafe(_, _) if exp.deterministic =>
              FalseLiteral
            case _ => exp
          }
        } else { // minCmp == 0
          exp match {
            case LessThan(_, _) =>
              falseIfNotNull(fromExp)
            case GreaterThanOrEqual(_, _) =>
              trueIfNotNull(fromExp)
            case GreaterThan(_, _) =>
              Not(EqualTo(fromExp, Literal(min, fromType)))
            case LessThanOrEqual(_, _) | EqualTo(_, _) =>
              EqualTo(fromExp, Literal(min, fromType))
            case EqualNullSafe(_, _) =>
              EqualNullSafe(fromExp, Literal(min, fromType))
            case _ => exp
          }
        }
      }
    }

    // When we reach to this point, it means either there is no min/max for the `fromType` (e.g.,
    // decimal type), or that the literal `value` is within range `(min, max)`. For these, we
    // optimize by moving the cast to the literal side.

    val newValue = Cast(Literal(value, toType), fromType, ansiEnabled = false).eval()
    if (newValue == null) {
      // This means the cast failed, for instance, due to the value is not representable in the
      // narrower type. In this case we simply return the original expression.
      return exp
    }
    val valueRoundTrip = Cast(Literal(newValue, fromType), toType).eval()
    val lit = Literal(newValue, fromType)
    val cmp = ordering.compare(value, valueRoundTrip)
    if (cmp == 0) {
      exp match {
        case GreaterThan(_, _) => GreaterThan(fromExp, lit)
        case GreaterThanOrEqual(_, _) => GreaterThanOrEqual(fromExp, lit)
        case EqualTo(_, _) => EqualTo(fromExp, lit)
        case EqualNullSafe(_, _) => EqualNullSafe(fromExp, lit)
        case LessThan(_, _) => LessThan(fromExp, lit)
        case LessThanOrEqual(_, _) => LessThanOrEqual(fromExp, lit)
        case _ => exp
      }
    } else if (cmp < 0) {
      // This means the literal value is rounded up after casting to `fromType`
      exp match {
        case EqualTo(_, _) => falseIfNotNull(fromExp)
        case EqualNullSafe(_, _) if fromExp.deterministic => FalseLiteral
        case GreaterThan(_, _) | GreaterThanOrEqual(_, _) => GreaterThanOrEqual(fromExp, lit)
        case LessThan(_, _) | LessThanOrEqual(_, _) => LessThan(fromExp, lit)
        case _ => exp
      }
    } else {
      // This means the literal value is rounded down after casting to `fromType`
      exp match {
        case EqualTo(_, _) => falseIfNotNull(fromExp)
        case EqualNullSafe(_, _) => FalseLiteral
        case GreaterThan(_, _) | GreaterThanOrEqual(_, _) => GreaterThan(fromExp, lit)
        case LessThan(_, _) | LessThanOrEqual(_, _) => LessThanOrEqual(fromExp, lit)
        case _ => exp
      }
    }
  }

  /**
   * Whether the bounds that `unwrapDateToTimestamp` produces select the same rows as the cast of
   * a timestamp to a date. They do not if clocks go back from after the midnight that starts a
   * bound date to before it, as at 00:01 on 2010-11-07 in America/St_Johns: the instants after
   * that change are on the previous date again, although they are later than the midnight.
   */
  private def keepsDateOrder(
      exp: BinaryComparison,
      fromType: DataType,
      date: Int,
      tz: Option[String]): Boolean = {
    def startsOnce(days: Long, rules: ZoneRules): Boolean = {
      val midnight = LocalDate.ofEpochDay(days).atStartOfDay()
      val transition = rules.getTransition(midnight)
      transition == null || !transition.isOverlap ||
        !midnight.isAfter(transition.getDateTimeAfter)
    }

    fromType != TimestampType || {
      val rules = DateTimeUtils.getZoneId(tz.get).getRules
      exp match {
        case _: GreaterThanOrEqual | _: LessThan => startsOnce(date, rules)
        case _: GreaterThan | _: LessThanOrEqual => startsOnce(date + 1L, rules)
        case _ => startsOnce(date, rules) && startsOnce(date + 1L, rules)
      }
    }
  }

  /**
   * Whether the date of the timestamp literal is the only one that `unwrapTimestampToDate` has to
   * look at. It is not if the next date has already started, because clocks went back across
   * midnight, or if the previous date starts at the same instant, because the time zone skipped
   * that date, as Pacific/Apia skipped 2011-12-30.
   */
  private def isWithinOneDate(ts: Literal, tz: Option[String]): Boolean = {
    ts.dataType != TimestampType || {
      val zoneId = DateTimeUtils.getZoneId(tz.get)
      val instant = DateTimeUtils.microsToInstant(ts.value.asInstanceOf[Long])
      val date = instant.atZone(zoneId).toLocalDate
      // Not in microseconds, where the start of a date next to the literal's may overflow.
      def startOf(date: LocalDate): Instant = date.atStartOfDay(zoneId).toInstant
      instant.isBefore(startOf(date.plusDays(1))) && instant != startOf(date.minusDays(1))
    }
  }

  /**
   * Whether a cast between TIMESTAMP and TIMESTAMP_NTZ keeps the order of the values around the
   * literal. It does not in two cases:
   *  - TIMESTAMP to TIMESTAMP_NTZ, if the literal is a local time that occurs twice, because
   *    clocks went back.
   *  - TIMESTAMP_NTZ to TIMESTAMP, if the literal is right after clocks went forward, by no more
   *    than the size of the change. The cast maps the skipped local times to the same instants.
   */
  private def keepsTimestampOrder(
      fromType: DataType,
      toType: DataType,
      value: Long,
      tz: Option[String]): Boolean = (fromType, toType) match {
    case (TimestampType, TimestampNTZType) =>
      val rules = DateTimeUtils.getZoneId(tz.get).getRules
      rules.getValidOffsets(DateTimeUtils.microsToLocalDateTime(value)).size() == 1
    case (TimestampNTZType, TimestampType) =>
      val rules = DateTimeUtils.getZoneId(tz.get).getRules
      val instant = DateTimeUtils.microsToInstant(value)
      val transition = rules.previousTransition(instant.plusNanos(1))
      transition == null || !transition.isGap ||
        !instant.isBefore(transition.getInstant.plus(transition.getDuration))
    case _ => true
  }

  /**
   * Move the cast to the literal side, because we can only get the minimum value of timestamp,
   * so some BinaryComparison needs to be changed,
   * such as CAST(ts AS date) > DATE '2023-01-01' ===> ts >= TIMESTAMP '2023-01-02 00:00:00'
   */
  private def unwrapDateToTimestamp(
      exp: BinaryComparison,
      fromExp: Expression,
      date: Literal,
      tz: Option[String],
      evalMode: EvalMode.Value): Expression = {
    val dateAddOne = DateAdd(date, Literal(1, IntegerType))
    exp match {
      case _: GreaterThan =>
        GreaterThanOrEqual(fromExp, Cast(dateAddOne, fromExp.dataType, tz, evalMode))
      case _: GreaterThanOrEqual =>
        GreaterThanOrEqual(fromExp, Cast(date, fromExp.dataType, tz, evalMode))
      case _: EqualTo =>
        And(GreaterThanOrEqual(fromExp, Cast(date, fromExp.dataType, tz, evalMode)),
          LessThan(fromExp, Cast(dateAddOne, fromExp.dataType, tz, evalMode)))
      case EqualNullSafe(left, _) if !left.nullable =>
        And(GreaterThanOrEqual(fromExp, Cast(date, fromExp.dataType, tz, evalMode)),
          LessThan(fromExp, Cast(dateAddOne, fromExp.dataType, tz, evalMode)))
      case _: LessThan =>
        LessThan(fromExp, Cast(date, fromExp.dataType, tz, evalMode))
      case _: LessThanOrEqual =>
        LessThan(fromExp, Cast(dateAddOne, fromExp.dataType, tz, evalMode))
      case _ => exp
    }
  }

  private def unwrapTimestampToDate(
      exp: BinaryComparison,
      fromExp: Expression,
      ts: Literal,
      tz: Option[String],
      evalMode: EvalMode.Value): Expression = {
    assert(fromExp.dataType == DateType)
    val floorDate = Literal(Cast(ts, DateType, tz, evalMode).eval(), DateType)
    val timePartsAllZero =
      EqualTo(ts, Cast(floorDate, ts.dataType, tz, evalMode)).eval().asInstanceOf[Boolean]

    exp match {
      case _: GreaterThan =>
        // "CAST(date AS TIMESTAMP) > timestamp"  ==>  "date > floor_date", no matter the
        // timestamp has non-zero time part or not.
        GreaterThan(fromExp, floorDate)
      case _: LessThanOrEqual =>
        // "CAST(date AS TIMESTAMP) <= timestamp"  ==>  "date <= floor_date", no matter the
        // timestamp has non-zero time part or not.
        LessThanOrEqual(fromExp, floorDate)
      case _: GreaterThanOrEqual =>
        if (!timePartsAllZero) {
          // "CAST(date AS TIMESTAMP) >= timestamp"  ==>  "date > floor_date", if the timestamp has
          // non-zero time part.
          GreaterThan(fromExp, floorDate)
        } else {
          // If the timestamp's time parts are all zero, the date can also be the floor_date.
          GreaterThanOrEqual(fromExp, floorDate)
        }
      case _: LessThan =>
        if (!timePartsAllZero) {
          // "CAST(date AS TIMESTAMP) < timestamp"  ==>  "date <= floor_date", if the timestamp has
          // non-zero time part.
          LessThanOrEqual(fromExp, floorDate)
        } else {
          // If the timestamp's time parts are all zero, the date can not be the floor_date.
          LessThan(fromExp, floorDate)
        }
      case _: EqualTo =>
        if (timePartsAllZero) {
          // "CAST(date AS TIMESTAMP) = timestamp"  ==>  "date = floor_date", if the timestamp's
          // time parts are all zero
          EqualTo(fromExp, floorDate)
        } else {
          // if the timestamp has non-zero time part, then we always get false unless the date is
          // null, in which case the result is also null.
          falseIfNotNull(fromExp)
        }
      case _: EqualNullSafe =>
        if (timePartsAllZero) {
          // "CAST(date AS TIMESTAMP) <=> timestamp"  ==>  "date <=> floor_date", if the timestamp's
          // time parts are all zero
          EqualNullSafe(fromExp, floorDate)
        } else {
          // if the timestamp has non-zero time part, then we always get false because this is
          // null-safe equal comparison.
          FalseLiteral
        }
      case _ => exp
    }
  }

  /**
   * Unwraps `Cast(fromExp, StringType) op literal` when `fromExp` is `DateType`
   * (skipped under `LEGACY` timeParserPolicy, whose formatter is neither order-preserving
   * nor injective).
   */
  private def unwrapStringToDate(
      exp: BinaryComparison,
      fromExp: Expression,
      literal: UTF8String): Option[Expression] = {
    // Require exact formatting round-trip (e.g. reject "2023-1-1"), [0001-01-01, 9999-12-31]
    // (for range ordering and `toJavaDate` pushdown), and lossless `toJavaDate` round-trip
    // (rejecting the 1582 Julian/Gregorian gap and JVM-zone-skipped days).
    DateTimeUtils.stringToDate(literal).filter { dateDays =>
      dateDays >= minDateDays && dateDays <= maxDateDays &&
        DateFormatter().format(dateDays) == literal.toString &&
        DateTimeUtils.fromJavaDate(DateTimeUtils.toJavaDate(dateDays)) == dateDays
    }.flatMap { dateDays =>
      val rewritten = exp.withNewChildren(Seq(fromExp, Literal(dateDays, DateType)))
      // Range rewrites evaluate `fromExp` twice; years > 9999 format with '+' (< '0'),
      // so as strings they sort before [0001, 9999] while years <= 0 already match date order.
      val canRewriteRange = CollapseProject.isCheap(fromExp) && fromExp.deterministic
      exp match {
        case Equality(_, _) => Some(rewritten)
        case _: LessThan | _: LessThanOrEqual if canRewriteRange =>
          Some(Or(rewritten, GreaterThan(fromExp, maxDateLit)))
        case _: GreaterThan | _: GreaterThanOrEqual if canRewriteRange =>
          Some(And(rewritten, LessThanOrEqual(fromExp, maxDateLit)))
        case _ => None
      }
    }
  }

  /**
   * Unwraps the cast of `InSet(Cast(fromExp, toType), hset)`. Returns `fromExp` and the values
   * of `hset` converted to its type, dropping the ones that don't survive the round trip (see
   * `castLiterals`), so the set is empty when no row can match. Returns None if the cast can't
   * be unwrapped.
   *
   * Besides the rule, this is also used at runtime to unwrap the cast of a dynamic partition
   * pruning filter, whose values are only known once its subquery has been evaluated.
   */
  private[sql] def unwrapCastInSet(inSet: InSet): Option[(Expression, Set[Any])] = inSet match {
    // The same with `In` expression, the analyzer makes sure that the hset of InSet is already of
    // the same data type, so simply check `fromExp.dataType` can implicitly cast to `toType` and
    // both `fromExp.dataType` and `toType` is numeric type (or time type) or not.
    case InSet(Cast(fromExp, toType @ (_: NumericType | _: TimeType), _, _), hset)
        if hset.nonEmpty && canImplicitlyCast(fromExp, toType, toType) =>
      val (nullList, canCastList) =
        castLiterals(fromExp.dataType, toType, hset.map(v => Literal.create(v, toType)).toSeq)
      Some((fromExp, (nullList ++ canCastList).map(_.value).toSet))
    case _ => None
  }

  /**
   * Casts the literals of an `In`/`InSet` list from `toType` to `fromType`. Returns the null
   * literals and the literals that can be cast, the others are dropped as explained below.
   */
  private def castLiterals(
      fromType: DataType,
      toType: DataType,
      list: Seq[Expression]): (ArrayBuffer[Literal], ArrayBuffer[Literal]) = {
    // There are 3 kinds of literals in the list:
    // 1. null literals
    // 2. The literals that can cast to fromExp.dataType
    // 3. The literals that cannot cast to fromExp.dataType
    // Note that:
    // - null literals are special as we can cast null literals to any data type
    // - for 3, we have three cases
    //   1). the literal cannot cast to fromExp.dataType, and there is no min/max for the fromType,
    //     for instance:
    //         `cast(input[2, decimal(5,2), true] as decimal(10,4)) = 123456.1234`
    //   2). the literal value is out of fromType range, for instance:
    //         `cast(input[0, smallint, true] as bigint) = 2147483647`
    //   3). the literal value is rounded up/down after casting to `fromType`, for instance:
    //         `cast(input[1, float, true] as double) = 3.14`
    //     note that 3.14 will be rounded to 3.14000010... after casting to float

    val (nullList, canCastList) = (ArrayBuffer[Literal](), ArrayBuffer[Literal]())
    val ordering = PhysicalDataType.ordering(toType)

    list.foreach {
      case lit @ Literal(null, _) => nullList += lit
      case NonNullLiteral(value, _) =>
        val newValue = Cast(Literal(value, toType), fromType, ansiEnabled = false).eval()
        val valueRoundTrip = Cast(Literal(newValue, fromType), toType).eval()
        if (newValue != null && ordering.compare(value, valueRoundTrip) == 0) {
          canCastList += Literal(newValue, fromType)
        }
    }
    (nullList, canCastList)
  }


  /**
   * Check if the input `fromExp` can be safely cast to `toType` without any loss of precision,
   * i.e., the conversion is injective. Note this only handles the case when both sides are of
   * numeric type, or of time type.
   */
  private def canImplicitlyCast(
      fromExp: Expression,
      toType: DataType,
      literalType: DataType): Boolean = {
    DataTypeUtils.sameType(toType, literalType) &&
      !fromExp.foldable &&
      (toType.isInstanceOf[NumericType] || toType.isInstanceOf[TimeType]) &&
      canUnwrapCast(fromExp.dataType, toType)
  }

  private def canUnwrapCast(from: DataType, to: DataType): Boolean = (from, to) match {
    case (BooleanType, _) => true
    // SPARK-39476: It's not safe to unwrap cast from Integer to Float or from Long to Float/Double,
    // since the length of Integer/Long may exceed the significant digits of Float/Double.
    case (IntegerType, FloatType) => false
    case (LongType, FloatType) => false
    case (LongType, DoubleType) => false
    case _ if from.isInstanceOf[NumericType] => Cast.canUpCast(from, to)
    // A time(p) value has at most p fractional digits, so casting it to a larger precision keeps
    // the value. Casting a literal back to time(p) truncates it, i.e. rounds it down.
    case (f: TimeType, t: TimeType) => f.precision < t.precision
    case _ => false
  }

  private[optimizer] def getRange(dt: DataType): Option[(Any, Any)] = dt match {
    case BooleanType => Some((false, true))
    case ByteType => Some((Byte.MinValue, Byte.MaxValue))
    case ShortType => Some((Short.MinValue, Short.MaxValue))
    case IntegerType => Some((Int.MinValue, Int.MaxValue))
    case LongType => Some((Long.MinValue, Long.MaxValue))
    case FloatType => Some((Float.NegativeInfinity, Float.NaN))
    case DoubleType => Some((Double.NegativeInfinity, Double.NaN))
    case _ => None
  }

  /**
   * Wraps input expression `e` with `if(isnull(e), null, false)`. The if-clause is represented
   * using `and(isnull(e), null)` which is semantically equivalent by applying 3-valued logic.
   */
  private[optimizer] def falseIfNotNull(e: Expression): Expression = {
    And(IsNull(e), Literal(null, BooleanType))
  }

  /**
   * Wraps input expression `e` with `if(isnull(e), null, true)`. The if-clause is represented
   * using `or(isnotnull(e), null)` which is semantically equivalent by applying 3-valued logic.
   */
  private[optimizer] def trueIfNotNull(e: Expression): Expression = {
    Or(IsNotNull(e), Literal(null, BooleanType))
  }
}
