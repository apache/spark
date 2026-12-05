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
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.catalyst.trees.UnaryLike
import org.apache.spark.sql.catalyst.util.TypeUtils
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.types.{BooleanType, DataType}

/**
 * An ordering comparison (`<`, `<=`, `>` or `>=`) between two row value constructors of the same
 * degree, such as `(a, b) < (x, y)`. The rows are compared field by field (ISO/IEC 9075-2 8.2), so
 * a NULL field makes the result unknown unless an earlier field decides it: `(a, b) < (x, y)` is
 * `a < x OR (a = x AND b < y)`.
 *
 * `comparison` is that comparison built as `IF(a = x, b < y, a < x)`, which gives the same result,
 * NULL included, and which analysis coerces like any comparison. Only the predicate of IF is
 * always evaluated, so subexpression elimination does not evaluate a field early that an
 * enclosing AND or OR operand guards, such as `10 / x` in `x = 0 OR (10 / x, b) < (5, 1)`.
 *
 * The IF form reads every field but the last twice, and two reads of a nondeterministic field can
 * disagree. A `With` would read it once, but `RewriteWithExpression` computes it in a project below
 * the operator: out of any lambda or short-circuiting parent. So when such a field is
 * nondeterministic, the coerced fields are compared by [[RowValueOrderingOnce]] instead, as
 * `Right` does for nondeterministic arguments.
 *
 * The parser builds this expression through the internal function registry, so that it is created
 * over resolved fields.
 */
case class RowValueOrdering private (
    symbol: String,
    left: Seq[Expression],
    right: Seq[Expression],
    comparison: Expression)
  extends RuntimeReplaceable with UnaryLike[Expression] {

  override def child: Expression = comparison
  override def dataType: DataType = BooleanType
  override def nullable: Boolean = comparison.nullable
  // A comparison of constant rows, such as `(1, 2) < (1, 3)`, is a constant, as its IF form is.
  override def foldable: Boolean = comparison.foldable

  override lazy val replacement: Expression = {
    if (left.init.forall(_.deterministic) && right.init.forall(_.deterministic)) {
      comparison
    } else {
      val pairs = RowValueOrdering.coercedPairs(comparison)
      RowValueOrderingOnce(symbol, pairs.map(_._1), pairs.map(_._2))
    }
  }

  override def sql: String = RowValueOrdering.format(symbol, left.map(_.sql), right.map(_.sql))

  override def toString: String =
    RowValueOrdering.format(symbol, left.map(_.toString), right.map(_.toString))

  override protected def withNewChildInternal(newChild: Expression): RowValueOrdering =
    copy(comparison = newChild)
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
    // TODO: a deterministic leading field is evaluated again when its pair is not equal;
    // comparing every row with RowValueOrderingOnce would remove that cost, but would give up
    // code generation and subexpression elimination for the common case.
    val comparison = pairs.init.foldRight(last(pairs.last._1, pairs.last._2)) {
      case ((l, r), rest) => If(EqualTo(l, r), rest, strict(l, r))
    }
    new RowValueOrdering(symbol, left, right, comparison)
  }

  /** The coerced field pairs of a comparison built by `apply`, in order. */
  private def coercedPairs(comparison: Expression): Seq[(Expression, Expression)] = {
    comparison match {
      case If(EqualTo(l, r), rest, _) => (l, r) +: coercedPairs(rest)
      case c: BinaryComparison => Seq((c.left, c.right))
      case other => throw SparkException.internalError(
        s"Unexpected row value ordering comparison: $other")
    }
  }

  private[expressions] def format(
      symbol: String, left: Seq[String], right: Seq[String]): String = {
    s"(${left.mkString("(", ", ", ")")} $symbol ${right.mkString("(", ", ", ")")})"
  }
}

/**
 * Compares two rows of coerced fields like [[RowValueOrdering]], reading each field at most once:
 * the fields of a pair are read only when every earlier pair is equal, so the comparison is NULL
 * when a NULL field decides it.
 */
case class RowValueOrderingOnce(symbol: String, left: Seq[Expression], right: Seq[Expression])
  extends Expression with CodegenFallback {

  override def children: Seq[Expression] = left ++ right
  override def dataType: DataType = BooleanType
  override def nullable: Boolean = children.exists(_.nullable)

  private lazy val orderings = left.map(l => TypeUtils.getInterpretedOrdering(l.dataType))

  override def eval(input: InternalRow): Any = compareFrom(0, input)

  private def compareFrom(i: Int, input: InternalRow): Any = {
    val l = left(i).eval(input)
    if (l == null) return null
    val r = right(i).eval(input)
    if (r == null) return null
    val c = orderings(i).compare(l, r)
    if (i == left.length - 1) {
      symbol match {
        case "<" => c < 0
        case "<=" => c <= 0
        case ">" => c > 0
        case ">=" => c >= 0
      }
    } else if (c == 0) {
      compareFrom(i + 1, input)
    } else {
      if (symbol.startsWith("<")) c < 0 else c > 0
    }
  }

  override def toString: String =
    RowValueOrdering.format(symbol, left.map(_.toString), right.map(_.toString))

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): RowValueOrderingOnce = {
    val (newLeft, newRight) = newChildren.splitAt(left.length)
    copy(left = newLeft, right = newRight)
  }
}
