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
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.SQLConf

/**
 * An ordering comparison (`<`, `<=`, `>` or `>=`) between two row value constructors of the same
 * degree, such as `(a, b) < (x, y)`. The rows are compared field by field (ISO/IEC 9075-2 8.2), so
 * a NULL field makes the result unknown unless an earlier field decides it: `(a, b) < (x, y)` is
 * `a < x OR (a = x AND b < y)`.
 *
 * It is built as `IF(a = x, b < y, a < x)`, which gives the same result, NULL included. Only the
 * predicate of IF is always evaluated, so subexpression elimination does not evaluate a field
 * early that an enclosing AND or OR operand guards, such as `10 / x` in
 * `x = 0 OR (10 / x, b) < (5, 1)`. Every field but the last is read twice. The parser builds this
 * expression through the internal function registry, so it is created over resolved fields and
 * can bind each nondeterministic one of them once with [[With]], so that both reads see one value.
 */
case class RowValueOrdering private (
    symbol: String,
    left: Seq[Expression],
    right: Seq[Expression],
    replacement: Expression)
  extends RuntimeReplaceable with InheritAnalysisRules {

  override def parameters: Seq[Expression] = left ++ right

  override def makeSQLString(childrenSQL: Seq[String]): String = format(childrenSQL)

  override def toString: String = format(parameters.map(_.toString))

  private def format(fields: Seq[String]): String = {
    val (leftFields, rightFields) = fields.splitAt(left.length)
    s"(${leftFields.mkString("(", ", ", ")")} $symbol ${rightFields.mkString("(", ", ", ")")})"
  }

  override protected def withNewChildInternal(newChild: Expression): RowValueOrdering =
    copy(replacement = newChild)
}

object RowValueOrdering {
  /** The internal function name the parser uses for each comparison operator. */
  val functionNames: Map[String, String] = Map(
    "<" -> "row_value_lt",
    "<=" -> "row_value_le",
    ">" -> "row_value_gt",
    ">=" -> "row_value_ge")

  def apply(symbol: String, left: Seq[Expression], right: Seq[Expression]): RowValueOrdering = {
    if (left.length < 2 || left.length != right.length) {
      throw QueryCompilationErrors.wrongNumArgsError(
        functionNames(symbol), Seq("an even number of at least 4"), left.length + right.length)
    }
    type Compare = (Expression, Expression) => Expression
    val (strict, last): (Compare, Compare) = symbol match {
      case "<" => (LessThan(_, _), LessThan(_, _))
      case "<=" => (LessThan(_, _), LessThanOrEqual(_, _))
      case ">" => (GreaterThan(_, _), GreaterThan(_, _))
      case ">=" => (GreaterThan(_, _), GreaterThanOrEqual(_, _))
      case other => throw SparkException.internalError(s"Unknown row value ordering: $other")
    }
    val pairs = left.zip(right)
    def lexicographic(leading: Seq[(Expression, Expression)]): Expression = {
      leading.foldRight(last(pairs.last._1, pairs.last._2)) { case ((l, r), rest) =>
        If(EqualTo(l, r), rest, strict(l, r))
      }
    }
    val leading = pairs.init.flatMap { case (l, r) => Seq(l, r) }
    val bound = leading.indices.filterNot(leading(_).deterministic)
    val replacement = if (bound.isEmpty || SQLConf.get.getConf(SQLConf.ALWAYS_INLINE_COMMON_EXPR)) {
      lexicographic(pairs.init)
    } else {
      With(bound.map(leading): _*) { refs =>
        val refAt = bound.zip(refs).toMap
        val fields = leading.indices.map(i => refAt.getOrElse(i, leading(i)))
        lexicographic(fields.grouped(2).map { case Seq(l, r) => (l, r) }.toSeq)
      }
    }
    new RowValueOrdering(symbol, left, right, replacement)
  }
}
