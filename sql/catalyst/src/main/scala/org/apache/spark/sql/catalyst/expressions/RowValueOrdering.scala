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
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.types.{BooleanType, DataType}

/**
 * An ordering comparison (`<`, `<=`, `>` or `>=`) between two row value constructors of the same
 * degree, such as `(a, b) < (x, y)`. The rows are compared field by field (ISO/IEC 9075-2 8.2), so
 * a NULL field makes the result unknown unless an earlier field decides it: `(a, b) < (x, y)` is
 * `a < x OR (a = x AND b < y)`.
 *
 * `comparison` is that comparison built as `IF(a = x, b < y, a < x)`, which gives the same result,
 * NULL included. Both analyzers resolve and coerce it as a child, as they do the replacement of
 * [[Between]]. Only the predicate of IF is always evaluated, so subexpression elimination does not
 * evaluate a field early that an enclosing AND or OR operand guards, such as `10 / x` in
 * `x = 0 OR (10 / x, b) < (5, 1)`.
 *
 * The IF form reads every field but the last twice, and two reads of a nondeterministic field can
 * disagree. So when such a field is nondeterministic, `comparison` reads the fields through a
 * [[With]], and [[RowValueOrderingOnce]] evaluates it in place, reading each field at most once.
 * Left in the plan, the `With` would be computed by `RewriteWithExpression` in a project below
 * the operator: out of any lambda or short-circuiting parent.
 *
 * The parser builds this expression through the internal function registry, so that it is created
 * over resolved fields.
 */
case class RowValueOrdering private (
    symbol: String,
    left: Seq[Expression],
    right: Seq[Expression],
    comparison: Expression)
  extends RuntimeReplaceable with InheritAnalysisRules {

  override def child: Expression = comparison
  override def parameters: Seq[Expression] = left ++ right
  override def dataType: DataType = BooleanType
  override def nullable: Boolean = comparison.nullable
  // A comparison of constant rows, such as `(1, 2) < (1, 3)`, is a constant, as its IF form is.
  override def foldable: Boolean = comparison.foldable

  override lazy val replacement: Expression = comparison match {
    case fieldsReadOnce: With => RowValueOrderingOnce(fieldsReadOnce)
    case other => other
  }

  override def makeSQLString(childrenSQL: Seq[String]): String = {
    val (leftSQL, rightSQL) = childrenSQL.splitAt(left.length)
    RowValueOrdering.format(symbol, leftSQL, rightSQL)
  }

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
    // TODO: a deterministic leading field is evaluated again when its pair is not equal;
    // comparing every row with RowValueOrderingOnce would remove that cost, but would give up
    // code generation and subexpression elimination for the common case.
    def lexicographic(leftFields: Seq[Expression], rightFields: Seq[Expression]): Expression = {
      val pairs = leftFields.zip(rightFields)
      pairs.init.foldRight(last(pairs.last._1, pairs.last._2)) {
        case ((l, r), rest) => If(EqualTo(l, r), rest, strict(l, r))
      }
    }
    val leadingNondeterministic = left.init.exists(!_.deterministic) ||
      right.init.exists(!_.deterministic)
    val comparison = if (leadingNondeterministic) {
      With(left ++ right: _*) { refs =>
        val (leftRefs, rightRefs) = refs.splitAt(left.length)
        lexicographic(leftRefs, rightRefs)
      }
    } else {
      lexicographic(left, right)
    }
    new RowValueOrdering(symbol, left, right, comparison)
  }

  private[expressions] def format(
      symbol: String, left: Seq[String], right: Seq[String]): String = {
    s"(${left.mkString("(", ", ", ")")} $symbol ${right.mkString("(", ", ", ")")})"
  }
}

/**
 * Evaluates the analyzed comparison of a [[RowValueOrdering]] whose fields are read through a
 * [[With]], with each field evaluated at most once and only when the comparison reads it, as the
 * `With` would evaluate it in place. The fields are the children, so they are bound and
 * initialized like any input; `comparison` reads them from a row of lazily evaluated fields and
 * holds no other input. It is not a child, so no rule moves the fields out of it.
 */
case class RowValueOrderingOnce private (
    fields: Seq[Expression],
    comparison: Expression,
    override val nullable: Boolean)
  extends Expression with CodegenFallback {

  override def children: Seq[Expression] = fields
  override def dataType: DataType = BooleanType

  override def eval(input: InternalRow): Any =
    comparison.eval(new RowValueOrderingOnce.LazyFields(fields, input))

  override def toString: String = s"row_value_ordering(${fields.mkString(", ")}, $comparison)"

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): RowValueOrderingOnce = copy(fields = newChildren)
}

object RowValueOrderingOnce {
  def apply(fieldsReadOnce: With): RowValueOrderingOnce = {
    val ordinals = fieldsReadOnce.defs.map(_.id).zipWithIndex.toMap
    val comparison = fieldsReadOnce.child.transformDown {
      case ref: CommonExpressionRef if ordinals.contains(ref.id) =>
        BoundReference(ordinals(ref.id), ref.dataType, nullable = true)
      // `comparison` is not a child, so the optimizer will not replace these in it.
      case replaceable: RuntimeReplaceable => replaceable.replacement
    }
    new RowValueOrderingOnce(
      fieldsReadOnce.defs.map(_.child), comparison, fieldsReadOnce.child.nullable)
  }

  /** The fields of one row, each evaluated the first time it is read. */
  private class LazyFields(fields: Seq[Expression], input: InternalRow)
    extends BaseGenericInternalRow {
    private val values = new Array[Any](fields.length)
    private val evaluated = new Array[Boolean](fields.length)

    override protected def genericGet(ordinal: Int): Any = {
      if (!evaluated(ordinal)) {
        values(ordinal) = fields(ordinal).eval(input)
        evaluated(ordinal) = true
      }
      values(ordinal)
    }

    override def numFields: Int = fields.length
    override def setNullAt(i: Int): Unit = throw SparkException.internalError("read-only row")
    override def update(i: Int, value: Any): Unit =
      throw SparkException.internalError("read-only row")
    override def copy(): GenericInternalRow =
      new GenericInternalRow(Array.tabulate(numFields)(genericGet))
  }
}
