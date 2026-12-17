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
  BinaryArithmetic,
  Cast,
  EvalMode,
  Expression,
  NullOnErrorBinaryExpression
}
import org.apache.spark.sql.types.DatetimeType

/**
 * Turns the implicit casts that type coercion adds to the operands of an expression in the TRY
 * eval mode into TRY casts, where they can fail. Such an expression, which `try_add` and the like
 * are replaced with, returns NULL instead of raising an error of its own, and the implicit
 * conversion of an operand is a part of it: `try_add(1, 'a')` is NULL. An error raised by the
 * operand itself still surfaces, as it is evaluated before the cast.
 */
object TryModeCasts {
  def apply(original: Expression, coerced: Expression): Expression = {
    if ((original ne coerced) && isTryMode(coerced)) {
      val originalChildren = original.children
      coerced.mapChildren {
        case c: Cast if !originalChildren.exists(_ eq c) && canFail(c) =>
          c.copy(evalMode = EvalMode.TRY)
        case other => other
      }
    } else {
      coerced
    }
  }

  private def canFail(c: Cast): Boolean = {
    val (from, to) = (c.child.dataType, c.dataType)
    !Cast.isTotalCast(from, to, c.evalMode) && (c.evalMode match {
      case EvalMode.ANSI => true
      // A LEGACY cast between datetime types is the ANSI one, which overflows e.g. for a date far
      // from the epoch cast to a timestamp. A LEGACY cast from a string to a number (except a
      // decimal of a negative scale), a BOOLEAN, a DATE, a TIMESTAMP or a TIMESTAMP_NTZ is total
      // and does not reach this branch. The other LEGACY casts stay LEGACY, so one that can fail,
      // e.g. from a string to an interval, still raises.
      case EvalMode.LEGACY => from.isInstanceOf[DatetimeType] && to.isInstanceOf[DatetimeType]
      case EvalMode.TRY => false
    })
  }

  private def isTryMode(e: Expression): Boolean = e match {
    case b: BinaryArithmetic => b.evalMode == EvalMode.TRY
    case n: NullOnErrorBinaryExpression => n.nullOnError
    case _ => false
  }
}
