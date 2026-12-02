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
 * The checks of an INTERPOLATE window function call for the [[ResolveInterpolateFunctions]] rule.
 * For `f(v) OVER (PARTITION BY p ORDER BY o)`, the function gets the ORDER BY expression `o` and
 * the frame of the whole partition. One window frame then fills the NULL values of `v`, together
 * with the other INTERPOLATE calls of the same window.
 */
object InterpolateResolution {

  /** Whether `w` is an INTERPOLATE call that is ready to be checked and resolved. */
  def canResolve(w: WindowExpression): Boolean = w.windowFunction match {
    case f: InterpolateFunction =>
      f.order.isEmpty && f.resolved &&
        (w.windowSpec.partitionSpec ++ w.windowSpec.orderSpec).forall(_.resolved)
    case _ => false
  }

  /**
   * Checks the call and resolves it. It raises the first error in this order. The number of ORDER
   * BY expressions, the ORDER BY type, a TIMESTAMP_LTZ or TIMESTAMP_NTZ ORDER BY with a precision
   * from 7 to 9, and last a streaming input. Each error points to the call in the query.
   */
  def resolve(w: WindowExpression, streaming: Boolean): WindowExpression = {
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
      case DateType | TimestampType | TimestampNTZType | _: AnyTimestampNanoType =>
      case _ =>
        throw QueryCompilationErrors.interpolateOrderByTypeMismatchError(name, order, w.origin)
    }
    if (order.dataType.isInstanceOf[AnyTimestampNanoType]) {
      throw QueryCompilationErrors.interpolateTimestampNanosNotSupportedError(
        name, order, w.origin)
    }
    // Like GAP FILL, INTERPOLATE rejects every streaming input, also a window per micro-batch,
    // because the rows around a value can arrive in a later batch.
    if (streaming) {
      throw QueryCompilationErrors.interpolateStreamingNotSupportedError(name, w.origin)
    }
    WindowExpression(function.withOrder(Seq(order)), spec.copy(frameSpecification = function.frame))
  }
}
