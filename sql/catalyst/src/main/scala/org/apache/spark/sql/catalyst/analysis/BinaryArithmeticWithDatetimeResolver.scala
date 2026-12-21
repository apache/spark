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

import org.apache.spark.sql.catalyst.expressions.{
  Add,
  Cast,
  DateAdd,
  DateAddInterval,
  DateAddYMInterval,
  DateSub,
  DatetimeSub,
  Divide,
  DivideDTInterval,
  DivideInterval,
  DivideYMInterval,
  EvalMode,
  Expression,
  ExtractANSIIntervalDays,
  Multiply,
  MultiplyDTInterval,
  MultiplyInterval,
  MultiplyYMInterval,
  NegateOrNull,
  Subtract,
  SubtractDates,
  SubtractTimes,
  SubtractTimestamps,
  TimeAddInterval,
  TimestampAddInterval,
  TimestampAddYMInterval,
  UnaryMinus
}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{
  AnsiIntervalType,
  AnyTimestampNanoType,
  AnyTimestampTypeExpression,
  CalendarIntervalType,
  DatetimeType,
  DateType,
  DayTimeIntervalType,
  NullType,
  StringType,
  TimestampNTZType,
  TimestampType,
  TimeType,
  YearMonthIntervalType
}
import org.apache.spark.sql.types.DayTimeIntervalType.DAY

object BinaryArithmeticWithDatetimeResolver {
  def resolve(expr: Expression): Expression = expr match {
    case a @ Add(l, r, context) =>
      val nullOnError = isTry(context.evalMode)
      (l.dataType, r.dataType) match {
        case (DateType, DayTimeIntervalType(DAY, DAY)) =>
          DateAdd(l, ExtractANSIIntervalDays(r), nullOnError)
        case (DateType, _: DayTimeIntervalType) =>
          TimestampAddInterval(dateToTimestamp(l, context.evalMode), r, nullOnError = nullOnError)
        case (DayTimeIntervalType(DAY, DAY), DateType) =>
          DateAdd(r, ExtractANSIIntervalDays(l), nullOnError)
        case (_: DayTimeIntervalType, DateType) =>
          TimestampAddInterval(dateToTimestamp(r, context.evalMode), l, nullOnError = nullOnError)
        case (DateType, _: YearMonthIntervalType) => DateAddYMInterval(l, r, nullOnError)
        case (_: YearMonthIntervalType, DateType) => DateAddYMInterval(r, l, nullOnError)
        case (TimestampType | TimestampNTZType, _: YearMonthIntervalType) =>
          TimestampAddYMInterval(l, r, nullOnError = nullOnError)
        case (_: YearMonthIntervalType, TimestampType | TimestampNTZType) =>
          TimestampAddYMInterval(r, l, nullOnError = nullOnError)
        case (_: AnyTimestampNanoType, _: YearMonthIntervalType) =>
          TimestampAddYMInterval(l, r, nullOnError = nullOnError)
        case (_: YearMonthIntervalType, _: AnyTimestampNanoType) =>
          TimestampAddYMInterval(r, l, nullOnError = nullOnError)
        case (CalendarIntervalType, CalendarIntervalType) |
             (_: DayTimeIntervalType, _: DayTimeIntervalType) =>
          a
        case (_: NullType, _: AnsiIntervalType) =>
          a.copy(left = Cast(a.left, a.right.dataType))
        case (_: AnsiIntervalType, _: NullType) =>
          a.copy(right = Cast(a.right, a.left.dataType))
        case (DateType, CalendarIntervalType) =>
          DateAddInterval(l, r, ansiEnabled = failOnError(context.evalMode),
            nullOnError = nullOnError)
        case (_: TimeType, _: DayTimeIntervalType) => TimeAddInterval(l, r, nullOnError)
        case (_: DatetimeType, _: NullType) =>
          a.copy(right = Cast(a.right, DayTimeIntervalType.DEFAULT))
        case (_: DayTimeIntervalType, _: TimeType) => TimeAddInterval(r, l, nullOnError)
        case (_: NullType, _: DatetimeType) =>
          a.copy(left = Cast(a.left, DayTimeIntervalType.DEFAULT))
        case (_, CalendarIntervalType | _: DayTimeIntervalType) =>
          Cast(TimestampAddInterval(l, r, nullOnError = nullOnError), l.dataType)
        case (CalendarIntervalType, DateType) =>
          DateAddInterval(r, l, ansiEnabled = failOnError(context.evalMode),
            nullOnError = nullOnError)
        case (CalendarIntervalType | _: DayTimeIntervalType, _) =>
          Cast(TimestampAddInterval(r, l, nullOnError = nullOnError), r.dataType)
        case (DateType, dt) if dt != StringType => DateAdd(l, r, nullOnError)
        case (dt, DateType) if dt != StringType => DateAdd(r, l, nullOnError)
        case _ => a
      }
    case s @ Subtract(l, r, context) =>
      val nullOnError = isTry(context.evalMode)
      (l.dataType, r.dataType) match {
        case (DateType, DayTimeIntervalType(DAY, DAY)) =>
          DateAdd(l, negate(ExtractANSIIntervalDays(r), context.evalMode), nullOnError)
        case (DateType, _: DayTimeIntervalType) =>
          DatetimeSub(l, r,
            TimestampAddInterval(dateToTimestamp(l, context.evalMode), negate(r, context.evalMode),
              nullOnError = nullOnError))
        case (DateType, _: YearMonthIntervalType) =>
          DatetimeSub(l, r, DateAddYMInterval(l, negate(r, context.evalMode), nullOnError))
        case (TimestampType | TimestampNTZType, _: YearMonthIntervalType) =>
          DatetimeSub(l, r, TimestampAddYMInterval(l, negate(r, context.evalMode),
            nullOnError = nullOnError))
        case (_: AnyTimestampNanoType, _: YearMonthIntervalType) =>
          DatetimeSub(l, r, TimestampAddYMInterval(l, negate(r, context.evalMode),
            nullOnError = nullOnError))
        case (CalendarIntervalType, CalendarIntervalType) |
             (_: DayTimeIntervalType, _: DayTimeIntervalType) =>
          s
        case (_: NullType, _: AnsiIntervalType | _: DatetimeType) =>
          s.copy(left = Cast(s.left, s.right.dataType))
        case (_: AnsiIntervalType | _: DatetimeType, _: NullType) =>
          s.copy(right = Cast(s.right, s.left.dataType))
        case (DateType, CalendarIntervalType) =>
          DatetimeSub(
            l,
            r,
            DateAddInterval(
              l,
              negate(r, context.evalMode),
              ansiEnabled = failOnError(context.evalMode),
              nullOnError = nullOnError
            )
          )
        case (_: TimeType, _: DayTimeIntervalType) =>
          DatetimeSub(l, r, TimeAddInterval(l, negate(r, context.evalMode), nullOnError))
        case (_, CalendarIntervalType | _: DayTimeIntervalType) =>
          Cast(DatetimeSub(l, r,
            TimestampAddInterval(l, negate(r, context.evalMode), nullOnError = nullOnError)),
            l.dataType)
        case _
          if AnyTimestampTypeExpression.unapply(l) ||
            AnyTimestampTypeExpression.unapply(r) ||
            AnyTimestampNanoType.acceptsType(l.dataType) ||
            AnyTimestampNanoType.acceptsType(r.dataType) =>
          SubtractTimestamps(l, r, SQLConf.get.legacyIntervalEnabled, nullOnError = nullOnError)
        case (_, DateType) => SubtractDates(l, r, SQLConf.get.legacyIntervalEnabled, nullOnError)
        case (DateType, dt) if dt != StringType => DateSub(l, r, nullOnError)
        case (_: TimeType, _: TimeType) => SubtractTimes(l, r)
        case _ => s
      }
    case m @ Multiply(l, r, context) =>
      val nullOnError = isTry(context.evalMode)
      (l.dataType, r.dataType) match {
        case (CalendarIntervalType, _) =>
          MultiplyInterval(l, r, failOnError(context.evalMode), nullOnError)
        case (_, CalendarIntervalType) =>
          MultiplyInterval(r, l, failOnError(context.evalMode), nullOnError)
        case (_: YearMonthIntervalType, _) => MultiplyYMInterval(l, r, nullOnError)
        case (_, _: YearMonthIntervalType) => MultiplyYMInterval(r, l, nullOnError)
        case (_: DayTimeIntervalType, _) => MultiplyDTInterval(l, r, nullOnError)
        case (_, _: DayTimeIntervalType) => MultiplyDTInterval(r, l, nullOnError)
        case _ => m
      }
    case d @ Divide(l, r, context) =>
      val nullOnError = isTry(context.evalMode)
      (l.dataType, r.dataType) match {
        case (CalendarIntervalType, _) =>
          DivideInterval(l, r, failOnError(context.evalMode), nullOnError)
        case (_: YearMonthIntervalType, _) => DivideYMInterval(l, r, nullOnError)
        case (_: DayTimeIntervalType, _) => DivideDTInterval(l, r, nullOnError)
        case _ => d
      }
  }

  // The TRY eval mode, of `try_add` and the like, evaluates as the ANSI mode, except that the
  // expressions that replace the arithmetic return NULL where they would raise an error of their
  // own, such as an overflow. Their children are evaluated as usual, so that an error of an
  // argument of the function still surfaces.
  private def isTry(evalMode: EvalMode.Value): Boolean = evalMode == EvalMode.TRY

  private def failOnError(evalMode: EvalMode.Value): Boolean = evalMode != EvalMode.LEGACY

  // The cast of the date to a timestamp is a part of the operation too. It overflows for a date
  // far from the epoch, so it does not raise either in the TRY eval mode.
  private def dateToTimestamp(e: Expression, evalMode: EvalMode.Value): Expression =
    if (isTry(evalMode)) Cast(e, TimestampType, evalMode = EvalMode.TRY) else Cast(e, TimestampType)

  // The negation of the subtrahend is a part of the subtraction, so it does not raise either in
  // the TRY eval mode.
  private def negate(e: Expression, evalMode: EvalMode.Value): Expression = evalMode match {
    case EvalMode.TRY => NegateOrNull(e)
    case _ => UnaryMinus(e, evalMode == EvalMode.ANSI)
  }
}
