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

package org.apache.spark.sql.catalyst.expressions

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.analysis.ExpressionBuilder
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{AbstractDataType, AnyDataType, BooleanType, DataType, NumericType}

/**
 * A window function of the INTERPOLATE family. It returns the value of its argument, and fills a
 * NULL value from the rows around it in the window order. INTERPOLATE_FFILL is a running
 * aggregate, see [[InterpolateFFill]]. The other functions are
 * [[InterpolateWholePartitionFunction]].
 *
 * `order` holds the one ORDER BY expression of the window. The analyzer adds it once it has
 * checked the call, see [[org.apache.spark.sql.catalyst.analysis.InterpolateResolution]]. A row
 * with a NULL ORDER BY value keeps its value and is never used to fill other rows.
 */
sealed trait InterpolateFunction extends WindowFunction {
  def child: Expression
  def order: Seq[Expression]
  def withOrder(order: Seq[Expression]): InterpolateFunction

  override def children: Seq[Expression] = child +: order
  override def dataType: DataType = child.dataType
  override def nullable: Boolean = true
  override def sql: String = s"$prettyName(${child.sql})"
}

/**
 * An INTERPOLATE function whose fill can come from a row after the current row, so its frame is
 * the whole partition.
 */
sealed trait InterpolateWholePartitionFunction extends InterpolateFunction with Unevaluable {
  override val frame: WindowFrame =
    SpecifiedWindowFrame(RowFrame, UnboundedPreceding, UnboundedFollowing)
}

/**
 * INTERPOLATE_FFILL(expr) fills a NULL value with the last value before it, in window order. It is
 * a running aggregate, an [[AggregateWindowFunction]], so it reads only the rows up to the
 * current row.
 *
 * A source is a row with a value and a non-NULL ORDER BY value. The buffer holds the value of the
 * current row, whether its ORDER BY value is NULL, and the value of the last source before it.
 * Each update reads `child` and `order` once, so a nondeterministic argument gives one value for
 * the row.
 */
case class InterpolateFFill(child: Expression, order: Seq[Expression] = Nil)
  extends AggregateWindowFunction with InterpolateFunction {
  override def prettyName: String = "interpolate_ffill"

  private lazy val value = AttributeReference("value", child.dataType)()
  private lazy val orderIsNull = AttributeReference("orderIsNull", BooleanType, nullable = false)()
  private lazy val last = AttributeReference("last", child.dataType)()

  override lazy val aggBufferAttributes: Seq[AttributeReference] = Seq(value, orderIsNull, last)

  override lazy val initialValues: Seq[Expression] = Seq(
    Literal.create(null, child.dataType), Literal.TrueLiteral, Literal.create(null, child.dataType))

  // An update reads the buffer of the row before, so `last` takes that row when it is a source.
  override lazy val updateExpressions: Seq[Expression] = Seq(
    child,
    IsNull(order.headOption.getOrElse(throw SparkException.internalError(
      s"$prettyName has no ORDER BY expression. The analyzer adds it."))),
    If(And(IsNotNull(value), Not(orderIsNull)), value, last))

  // A row with a value or with a NULL ORDER BY value keeps its value.
  override lazy val evaluateExpression: Expression =
    If(And(IsNull(value), Not(orderIsNull)), last, value)

  override def withOrder(order: Seq[Expression]): InterpolateFFill = copy(order = order)

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): InterpolateFFill =
    copy(child = newChildren.head, order = newChildren.tail)
}

/** INTERPOLATE_BFILL(expr) fills a NULL value with the first value after it, in window order. */
case class InterpolateBFill(child: Expression, order: Seq[Expression] = Nil)
  extends InterpolateWholePartitionFunction {
  override def prettyName: String = "interpolate_bfill"

  override def withOrder(order: Seq[Expression]): InterpolateBFill = copy(order = order)

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): InterpolateBFill =
    copy(child = newChildren.head, order = newChildren.tail)
}

/**
 * INTERPOLATE_LINEAR(expr) fills a NULL value with the value on the line between the values
 * before and after it, in window order. The value is numeric.
 */
case class InterpolateLinear(child: Expression, order: Seq[Expression] = Nil)
  extends InterpolateWholePartitionFunction with ExpectsInputTypes {
  override def prettyName: String = "interpolate_linear"

  override def inputTypes: Seq[AbstractDataType] = NumericType +: order.map(_ => AnyDataType)

  override def withOrder(order: Seq[Expression]): InterpolateLinear = copy(order = order)

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): InterpolateLinear =
    copy(child = newChildren.head, order = newChildren.tail)
}

/**
 * Builds an INTERPOLATE function. While `spark.sql.interpolateFunctions.enabled` is off, it fails
 * with UNSUPPORTED_FEATURE.INTERPOLATE_WINDOW_FUNCTION.
 */
abstract class InterpolateFunctionBuilder extends ExpressionBuilder {
  protected def create(child: Expression): Expression

  override def build(funcName: String, expressions: Seq[Expression]): Expression = {
    if (!SQLConf.get.getConf(SQLConf.INTERPOLATE_FUNCTIONS_ENABLED)) {
      throw QueryCompilationErrors.interpolateFunctionNotSupportedError(funcName)
    }
    expressions match {
      case Seq(child) => create(child)
      case _ => throw QueryCompilationErrors.wrongNumArgsError(funcName, Seq(1), expressions.length)
    }
  }
}

// scalastyle:off line.size.limit line.contains.tab
@ExpressionDescription(
  usage = """
    _FUNC_(expr) - Returns `expr` if it is not NULL. Otherwise returns the last non-NULL value of
      `expr` before the row in the window order, or NULL if there is none. The window must have
      exactly one ORDER BY expression, of type TIMESTAMP, TIMESTAMP_NTZ or DATE, and no frame
      other than ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW, which it gets when none is
      written. A row with a NULL ORDER BY value keeps its value and is not used to fill
      other rows. When several rows share an ORDER BY value, it is not defined which of them a
      fill uses.
  """,
  arguments = """
    Arguments:
      * expr - an expression of any type.
  """,
  examples = """
    Examples:
      > SELECT ts, _FUNC_(v) OVER (ORDER BY ts) FROM VALUES (DATE'2026-01-01', 10), (DATE'2026-01-02', NULL), (DATE'2026-01-03', 30) tab(ts, v);
       2026-01-01	10
       2026-01-02	10
       2026-01-03	30
  """,
  since = "4.5.0",
  group = "window_funcs")
// scalastyle:on line.size.limit line.contains.tab
object InterpolateFFillExpressionBuilder extends InterpolateFunctionBuilder {
  override protected def create(child: Expression): Expression = InterpolateFFill(child)
}

// scalastyle:off line.size.limit line.contains.tab
@ExpressionDescription(
  usage = """
    _FUNC_(expr) - Returns `expr` if it is not NULL. Otherwise returns the first non-NULL value of
      `expr` after the row in the window order, or NULL if there is none. The window must have
      exactly one ORDER BY expression, of type TIMESTAMP, TIMESTAMP_NTZ or DATE, and no frame
      other than ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING, which it gets when
      none is written. A row with a NULL ORDER BY value keeps its value and is not used to fill
      other rows. When several rows share an ORDER BY value, it is not defined which of them a
      fill uses.
  """,
  arguments = """
    Arguments:
      * expr - an expression of any type.
  """,
  examples = """
    Examples:
      > SELECT ts, _FUNC_(v) OVER (ORDER BY ts) FROM VALUES (DATE'2026-01-01', 10), (DATE'2026-01-02', NULL), (DATE'2026-01-03', 30) tab(ts, v);
       2026-01-01	10
       2026-01-02	30
       2026-01-03	30
  """,
  since = "4.5.0",
  group = "window_funcs")
// scalastyle:on line.size.limit line.contains.tab
object InterpolateBFillExpressionBuilder extends InterpolateFunctionBuilder {
  override protected def create(child: Expression): Expression = InterpolateBFill(child)
}

// scalastyle:off line.size.limit line.contains.tab
@ExpressionDescription(
  usage = """
    _FUNC_(expr) - Returns `expr` if it is not NULL. Otherwise returns the value at the row's
      ORDER BY value on the straight line through the last non-NULL value before the row and the
      first non-NULL value after it in the window order, or NULL if one of them is missing.
      For integer and DECIMAL values the result is exact, rounded half away from zero to the type
      of `expr`. FLOAT and DOUBLE values are computed in DOUBLE. The window must have exactly one
      ORDER BY expression, of type TIMESTAMP, TIMESTAMP_NTZ or DATE, and no frame other than
      ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING, which it gets when none is
      written. A row with a NULL ORDER BY value keeps its value and is not used to fill other
      rows. When several rows share an ORDER BY value, it is not defined which of them a fill uses.
  """,
  arguments = """
    Arguments:
      * expr - a numeric expression.
  """,
  examples = """
    Examples:
      > SELECT ts, _FUNC_(v) OVER (ORDER BY ts) FROM VALUES (DATE'2026-01-01', 10), (DATE'2026-01-02', NULL), (DATE'2026-01-04', 40) tab(ts, v);
       2026-01-01	10
       2026-01-02	20
       2026-01-04	40
  """,
  since = "4.5.0",
  group = "window_funcs")
// scalastyle:on line.size.limit line.contains.tab
object InterpolateLinearExpressionBuilder extends InterpolateFunctionBuilder {
  override protected def create(child: Expression): Expression = InterpolateLinear(child)
}
