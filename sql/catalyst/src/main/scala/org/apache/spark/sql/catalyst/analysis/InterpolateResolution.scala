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

import org.apache.spark.sql.catalyst.expressions.{InterpolateFunction, WindowExpression}
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.types.{AnyTimestampNanoType, DateType, TimestampNTZType, TimestampType}

/**
 * The checks of an INTERPOLATE window function call, for [[WindowResolution.resolveOrder]]. For
 * `f(v) OVER (PARTITION BY p ORDER BY o)`, the function gets the ORDER BY expression `o` and the
 * frame of the whole partition. One window frame then fills the NULL values of `v`, together with
 * the other INTERPOLATE calls of the same window.
 */
object InterpolateResolution {

  /**
   * Checks the ORDER BY of the call, then gives the function its ORDER BY expression and the
   * window the frame of the whole partition. It raises the first error in this order. The number
   * of ORDER BY expressions, then the ORDER BY type, with its own error for a TIMESTAMP_LTZ or
   * TIMESTAMP_NTZ ORDER BY with a precision from 7 to 9. Each error points to the call in the
   * query. CheckAnalysis rejects a streaming input after these checks.
   */
  def resolve(w: WindowExpression): WindowExpression = {
    val function = w.windowFunction.asInstanceOf[InterpolateFunction]
    val spec = w.windowSpec
    val name = function.prettyName
    // Rows that GAP FILL adds have NULL in every other column, so a second ORDER BY expression
    // would keep them from being filled.
    if (spec.orderSpec.length != 1) {
      throw QueryCompilationErrors.windowFunctionRequiresSingleOrderByError(
        name, spec.orderSpec.length, w.origin)
    }
    val order = spec.orderSpec.head.child
    order.dataType match {
      case DateType | TimestampType | TimestampNTZType =>
      case _: AnyTimestampNanoType =>
        throw QueryCompilationErrors.interpolateTimestampNanosNotSupportedError(
          name, order, w.origin)
      case _ =>
        throw QueryCompilationErrors.interpolateOrderByTypeMismatchError(name, order, w.origin)
    }
    WindowExpression(function.withOrder(Seq(order)), spec.copy(frameSpecification = function.frame))
  }
}
