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

package org.apache.spark.sql.execution.streaming.runtime

import java.util.concurrent.TimeUnit.MICROSECONDS

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.expressions.{Cast, CurrentBatchTimestamp, DateAdd, Expression, Literal, MakeTimestampLTZ, MakeTimestampLTZNanos, MakeTimestampNTZ, MakeTimestampNTZNanos, ParseToDate, ParseToTimestamp}
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.optimizer.SpecialDatetimeValues
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, LogicalPlan, Project}
import org.apache.spark.sql.catalyst.trees.TreePattern.{CAST, RUNTIME_REPLACEABLE}
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.types.{DateType, TimestampLTZNanosType, TimestampNTZNanosType, TimestampNTZType, TimestampType, TimeType}

/**
 * Binds conversions that read the current date or time before the per-batch optimizer runs.
 * CurrentBatchTimestamp keeps a batch-dependent constant from being removed as a grouping key;
 * IncrementalExecution replaces it with a literal after optimization.
 */
private[sql] object BatchTimeConversions {
  def apply(plan: LogicalPlan, batchTimestampMs: Long): LogicalPlan = {
    plan.transformUpWithPruning(_.containsAnyPattern(CAST, RUNTIME_REPLACEABLE)) {
      case node =>
        // Keep grouping keys visible through projects. Join conditions and repartition keys,
        // for example, require deterministic expressions when the batch is analyzed again.
        val keepBarrier = node match {
          case _: Project | _: Aggregate | _: Filter => true
          case _ => false
        }
        node.mapExpressions(rewrite(_, batchTimestampMs, keepBarrier))
    }
  }

  private def rewrite(
      expression: Expression,
      batchTimestampMs: Long,
      keepBarrier: Boolean): Expression = {
    def converted(cast: Cast, original: Expression): Expression = {
      bind(cast, batchTimestampMs).map { bound =>
        if (keepBarrier) bound else bound.transformDown {
          case timestamp: CurrentBatchTimestamp => timestamp.toLiteral
        }
      }.getOrElse(original)
    }
    expression.transformDownWithPruning(_.containsAnyPattern(CAST, RUNTIME_REPLACEABLE)) {
      // An aggregate function also requires deterministic arguments. Its value does not decide
      // the state key; the grouping expressions retain their barrier independently.
      case aggregate: AggregateExpression if keepBarrier =>
        rewrite(aggregate, batchTimestampMs, keepBarrier = false)
      case cast: Cast => converted(cast, cast)
      // No-format parsers are casts. Keep explicit formats and row-dependent strings unchanged.
      case parse: ParseToDate if parse.format.isEmpty =>
        parse.replacement match {
          case cast: Cast => converted(cast, parse)
          case _ => parse
        }
      case parse: ParseToTimestamp if parse.format.isEmpty =>
        parse.replacement match {
          case cast: Cast => converted(cast, parse)
          case _ => parse
        }
    }
  }

  private def bind(cast: Cast, batchTimestampMs: Long): Option[Expression] = {
    val batchDate = CurrentBatchTimestamp(batchTimestampMs, DateType, cast.timeZoneId)
    if (Cast.isTimeToTimestampNTZ(cast.child.dataType, cast.dataType) ||
        Cast.isTimeToTimestampLTZ(cast.child.dataType, cast.dataType)) {
      Some(makeTimestamp(cast, batchDate, cast.child))
    } else {
      val special = cast.specialDatetimeValue.flatMap { text =>
        DateTimeUtils.extractSpecialValue(text.toString.trim)
      }
      special.flatMap {
        case "now" =>
          Some(CurrentBatchTimestamp(batchTimestampMs, cast.dataType, cast.timeZoneId))
        case value @ ("today" | "tomorrow" | "yesterday") =>
          val date = value match {
            case "tomorrow" => DateAdd(batchDate, Literal(1))
            case "yesterday" => DateAdd(batchDate, Literal(-1))
            case _ => batchDate
          }
          Some(if (cast.dataType == DateType) date else cast.copy(child = date))
        // 'epoch' is independent of the clock and remains an ordinary foldable constant.
        case _ => None
      }.orElse(bindTimeOnlyString(cast, batchTimestampMs))
    }
  }

  private def bindTimeOnlyString(cast: Cast, batchTimestampMs: Long): Option[Expression] = {
    cast.dataType match {
      case TimestampType | _: TimestampLTZNanosType =>
        SpecialDatetimeValues.constantString(cast).filter(DateTimeUtils.isTimeOnlyTimestamp).map {
          text =>
            val (parts, parsedZone, _) = DateTimeUtils.parseTimestampString(text)
            val zone = parsedZone.map(_.getId).orElse(cast.timeZoneId)
            val date = CurrentBatchTimestamp(batchTimestampMs, DateType, zone)
            val nanos = MICROSECONDS.toNanos(parts(6)) + parts(9)
            makeTimestamp(cast.copy(timeZoneId = zone), date, Literal(nanos, TimeType(9)))
        }
      case _ => None
    }
  }

  private def makeTimestamp(cast: Cast, date: Expression, time: Expression): Expression = {
    cast.dataType match {
      case target: TimestampNTZNanosType =>
        MakeTimestampNTZNanos(date, time, target.precision).replacement
      case TimestampNTZType => MakeTimestampNTZ(date, time).replacement
      case target: TimestampLTZNanosType =>
        MakeTimestampLTZNanos(date, time, target.precision, cast.timeZoneId).replacement
      case TimestampType => MakeTimestampLTZ(date, time, cast.timeZoneId).replacement
      case other =>
        throw SparkException.internalError(s"Unexpected batch time conversion target: $other")
    }
  }
}
