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

import java.time.{LocalDate, LocalDateTime}

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{BINARY_COMPARISON, LITERAL}
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.types.{AnyTimestampType, DateType, IntegerType, TimestampType}

/**
 * Rewrites a comparison between `year(date)` and an integer literal into a range predicate on
 * the date, so that data sources can use it for filter pushdown and data skipping. For example,
 * `year(d) = 2020` becomes `d >= DATE'2020-01-01' AND d < DATE'2021-01-01'`.
 *
 * These comparisons are left unchanged:
 *  - `<=>`.
 *  - `=` if the argument is not a column or a struct field, optionally under casts from a
 *    timestamp type, because the range would evaluate it twice.
 *  - Years outside 1 to 9998. The range for 9999 ends at `DATE'10000-01-01'`, which is written to
 *    JDBC sources as `'0000-01-01'`.
 *  - Casts from TIMESTAMP if the time zone changes its offset within two days of January 1 of the
 *    compared year or the next one, because the timestamp range would not be exact.
 *
 * TODO(SPARK-62689): support `year(d) IN (...)`.
 */
object UnwrapYearInBinaryComparison extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = plan.transformWithPruning(
    _.containsAllPatterns(BINARY_COMPARISON, LITERAL), ruleId) {
    case l: LogicalPlan =>
      l.transformExpressionsUpWithPruning(
        _.containsAllPatterns(BINARY_COMPARISON, LITERAL), ruleId) {
        case e @ BinaryComparison(Year(child), Literal(year: Int, IntegerType)) =>
          unwrapYear(e, child, year).getOrElse(e)
        case e @ BinaryComparison(Literal(year: Int, IntegerType), Year(child)) =>
          unwrapYear(swap(e), child, year).getOrElse(e)
      }
  }

  private def swap(e: Expression): Expression = e match {
    case GreaterThan(left, right) => LessThan(right, left)
    case GreaterThanOrEqual(left, right) => LessThanOrEqual(right, left)
    case EqualTo(left, right) => EqualTo(right, left)
    case LessThanOrEqual(left, right) => GreaterThanOrEqual(right, left)
    case LessThan(left, right) => GreaterThan(right, left)
    case _ => e
  }

  private def startOfYear(year: Int): Literal =
    Literal(LocalDate.of(year, 1, 1).toEpochDay.toInt, DateType)

  private def hasUnambiguousYearStart(date: Expression, year: Int): Boolean = date match {
    case Cast(child, _, timeZoneId, _) =>
      val unambiguous = child.dataType != TimestampType || timeZoneId.exists { tz =>
        val zone = DateTimeUtils.getZoneId(tz)
        val midnight = LocalDateTime.of(year, 1, 1, 0, 0)
        val next = zone.getRules.nextTransition(midnight.minusDays(2).atZone(zone).toInstant)
        next == null || next.getInstant.isAfter(midnight.plusDays(2).atZone(zone).toInstant)
      }
      unambiguous && hasUnambiguousYearStart(child, year)
    case _ => true
  }

  private def isColumnReference(date: Expression): Boolean = date match {
    case _: Attribute => true
    case GetStructField(child, _, _) => isColumnReference(child)
    case Cast(child, _, _, _) =>
      AnyTimestampType.acceptsType(child.dataType) && isColumnReference(child)
    case _ => false
  }

  private def unwrapYear(e: Expression, date: Expression, year: Int): Option[Expression] = {
    if (year < 1 || year > 9998 ||
        !hasUnambiguousYearStart(date, year) || !hasUnambiguousYearStart(date, year + 1)) {
      None
    } else {
      val start = startOfYear(year)
      val end = startOfYear(year + 1)
      e match {
        case _: EqualTo if isColumnReference(date) =>
          Some(And(GreaterThanOrEqual(date, start), LessThan(date, end)))
        case _: GreaterThan => Some(GreaterThanOrEqual(date, end))
        case _: GreaterThanOrEqual => Some(GreaterThanOrEqual(date, start))
        case _: LessThan => Some(LessThan(date, start))
        case _: LessThanOrEqual => Some(LessThan(date, end))
        case _ => None
      }
    }
  }
}
