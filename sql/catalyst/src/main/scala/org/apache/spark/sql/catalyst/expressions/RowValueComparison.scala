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
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BooleanType, DataType, IntegralType, StringType, TimestampLTZNanosType, TimestampType}

/**
 * A comparison (`=`, `<>`, `<`, `<=`, `>` or `>=`) between two row value constructors of the same
 * degree, such as `(a, b) < (x, y)`. The rows are compared field by field (ISO/IEC 9075-2 8.2), so
 * a NULL field makes the result unknown unless another field decides it: `(a, b) = (x, y)` is
 * `a = x AND b = y`, and `(a, b) < (x, y)` is `a < x OR (a = x AND b < y)`.
 *
 * `comparison` is that comparison, which both analyzers resolve and coerce as a child, as they do
 * the replacement of [[Between]]. An ordering is built as
 * `IF(a < x, TRUE, IF(NOT a > x, b < y, NOT a > x))`, which gives the same result, NULL included:
 * a NULL field makes both `a < x` and `a > x` NULL. A leading pair counts as equal when neither
 * strict comparison holds, rather than when `a = x` does, so both of its tests are coerced as
 * orderings, and `=` and `<>` coerce each pair as the orderings do (see [[fieldEquality]]).
 * Only the predicate of IF is always evaluated, and it reads each field once, so subexpression
 * elimination does not evaluate a field early that an enclosing AND or OR operand guards, such as
 * `10 / x` in `x = 0 OR (10 / x, b) < (5, 1)`.
 *
 * The IF form reads every field but the last more than once, and two reads of a nondeterministic
 * field can disagree. So when such a field is nondeterministic, `comparison` reads the fields
 * through a [[With]], and [[RowValueComparisonOnce]] evaluates it in place, reading each field at
 * most once. Left in the plan, the `With` would be computed by `RewriteWithExpression` in a project
 * below the operator: out of any lambda or short-circuiting parent.
 *
 * The parser builds this expression through the internal function registry, so that it is created
 * over resolved fields, after any star field is expanded.
 */
case class RowValueComparison private (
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
    case fieldsReadOnce: With => RowValueComparisonOnce(fieldsReadOnce)
    case other => other
  }

  override def makeSQLString(childrenSQL: Seq[String]): String = {
    val (leftSQL, rightSQL) = childrenSQL.splitAt(left.length)
    RowValueComparison.format(symbol, leftSQL, rightSQL)
  }

  override def toString: String =
    RowValueComparison.format(symbol, left.map(_.toString), right.map(_.toString))

  override protected def withNewChildInternal(newChild: Expression): RowValueComparison =
    copy(comparison = newChild)
}

object RowValueComparison {
  /** The internal function name the parser uses for an ordering between two lists of fields. */
  val orderingFunctionNames: Map[String, String] = Map(
    "<" -> "row_value_lt",
    "<=" -> "row_value_le",
    ">" -> "row_value_gt",
    ">=" -> "row_value_ge")

  /**
   * The internal functions the parser uses for row values with a star field, whose fields are known
   * only once the analyzer expands the star: `row_values_compare(symbol, leftRow, rightRow)`,
   * `row_value_is_null(row)` and `row_value_is_not_null(row)`.
   */
  val compareRowsFunctionName = "row_values_compare"
  val isNullFunctionName = "row_value_is_null"
  val isNotNullFunctionName = "row_value_is_not_null"

  /** The internal function the parser uses for each pair of fields of `=` and `<>`. */
  val fieldEqualityFunctionName = "row_value_field_eq"

  val symbols: Set[String] = Set("=", "<>") ++ orderingFunctionNames.keySet

  /**
   * `l = r` for a pair of row value fields, coerced as an ordering of the pair is, so that every
   * row value comparison of two rows agrees on each pair. With ANSI off and
   * `spark.sql.legacy.typeCoercion.datetimeToString.enabled`, a scalar `=` compares a string and a
   * TIMESTAMP_LTZ as timestamps, but `<` compares them as strings (see
   * `StringPromotionTypeCoercion`), so `('2024-01-02', 0)` would be both equal to and less than
   * `(CAST('2024-01-02' AS TIMESTAMP_LTZ), 0)`. Here that pair is compared as strings.
   *
   * Likewise, an integral field and a decimal literal with a fractional part are never equal,
   * as the orderings find: they compare the field with the literal rounded to an integer, while
   * `=` can coerce both to a decimal whose scale rounds the literal, so `0 = 1E-30BD` is true.
   */
  def fieldEquality(l: Expression, r: Expression): Expression = {
    val conf = SQLConf.get
    def isLtz(dataType: DataType): Boolean =
      dataType == TimestampType || dataType.isInstanceOf[TimestampLTZNanosType]
    def asString(timestamp: Expression, stringType: StringType): Expression =
      Cast(timestamp, stringType, Option(conf.sessionLocalTimeZone))
    def hasFraction(e: Expression): Boolean = e match {
      case DecimalLiteral(v) if v != null => v != v.floor
      case _ => false
    }
    def integral(e: Expression): Boolean = e.dataType.isInstanceOf[IntegralType]
    // The two pairs whose scalar `=` is coerced differently from the orderings: an integral field
    // and a decimal literal with a fractional part (here), and, with ANSI off and
    // `castDatetimeToString`, a string and a TIMESTAMP_LTZ (below).
    if ((integral(l) && hasFraction(r)) || (integral(r) && hasFraction(l))) {
      val field = if (integral(l)) l else r
      If(IsNull(field), Literal.create(null, BooleanType), Literal.FalseLiteral)
    } else if (conf.ansiEnabled || !conf.castDatetimeToString) {
      EqualTo(l, r)
    } else {
      (l.dataType, r.dataType) match {
        case (s: StringType, t) if isLtz(t) => EqualTo(l, asString(r, s))
        case (t, s: StringType) if isLtz(t) => EqualTo(asString(l, s), r)
        case _ => EqualTo(l, r)
      }
    }
  }

  /** Builds `row_value_lt` and its siblings, whose arguments are the fields of both rows. */
  def fromFunctionArguments(symbol: String, fields: Seq[Expression]): RowValueComparison = {
    if (fields.length < 4 || fields.length % 2 != 0) {
      throw QueryCompilationErrors.wrongNumArgsError(
        orderingFunctionNames(symbol), Seq("an even number of at least 4"), fields.length)
    }
    val (left, right) = fields.splitAt(fields.length / 2)
    RowValueComparison(symbol, left, right)
  }

  def apply(symbol: String, left: Seq[Expression], right: Seq[Expression]): RowValueComparison = {
    if (left.isEmpty || left.length != right.length) {
      throw SparkException.internalError(
        s"Row value comparison needs two rows of one degree, got $left and $right.")
    }
    def equal(leftFields: Seq[Expression], rightFields: Seq[Expression]): Expression =
      leftFields.zip(rightFields).map { case (l, r) => fieldEquality(l, r) }
        .reduce[Expression](And(_, _))
    val comparison = symbol match {
      case "=" => equal(left, right)
      case "<>" => Not(equal(left, right))
      case _ =>
        val leadingNondeterministic = left.init.exists(!_.deterministic) ||
          right.init.exists(!_.deterministic)
        if (leadingNondeterministic) {
          // A literal field is left in place: reading it again is harmless, and type coercion
          // compares an integral field with a decimal literal exactly only when it sees the
          // literal (see `DecimalPrecisionTypeCoercion`). Any other field, even a foldable one
          // such as current_timestamp(), stays a child, which the optimizer may rewrite.
          val fields = left ++ right
          With(fields.filterNot(_.isInstanceOf[Literal]): _*) { refs =>
            val readOnce = refs.iterator
            val (leftFields, rightFields) = fields
              .map {
                case literal: Literal => literal
                case _ => readOnce.next()
              }
              .splitAt(left.length)
            lexicographic(symbol, leftFields, rightFields)
          }
        } else {
          lexicographic(symbol, left, right)
        }
    }
    new RowValueComparison(symbol, left, right, comparison)
  }

  // TODO: a deterministic leading field is evaluated again when its pair is not less; comparing
  // every row with RowValueComparisonOnce would remove that cost, but would give up code
  // generation and subexpression elimination for the common case.
  private def lexicographic(
      symbol: String,
      left: Seq[Expression],
      right: Seq[Expression]): Expression = {
    type Compare = (Expression, Expression) => Expression
    val (strict, reverse, last): (Compare, Compare, Compare) = symbol match {
      case "<" => (LessThan(_, _), GreaterThan(_, _), LessThan(_, _))
      case "<=" => (LessThan(_, _), GreaterThan(_, _), LessThanOrEqual(_, _))
      case ">" => (GreaterThan(_, _), LessThan(_, _), GreaterThan(_, _))
      case ">=" => (GreaterThan(_, _), LessThan(_, _), GreaterThanOrEqual(_, _))
      case other => throw SparkException.internalError(s"Unknown row value comparison: $other")
    }
    val pairs = left.zip(right)
    val (lastLeft, lastRight) = pairs.last
    pairs.init.foldRight(keepUnknown(lastLeft, lastRight, last(lastLeft, lastRight))) {
      case ((l, r), rest) =>
        val notAfter = keepUnknown(l, r, Not(reverse(l, r)))
        If(keepUnknown(l, r, strict(l, r)), Literal.TrueLiteral, If(notAfter, rest, notAfter))
    }
  }

  /**
   * `comparison` of `l` and `r`, kept NULL when an integral one of them is NULL and the other is
   * a decimal literal beyond the BIGINT range. Type coercion folds such a comparison to TRUE or
   * FALSE without regard to NULL (see `DecimalPrecisionTypeCoercion`). The folded comparison no
   * longer reads the field, so the field is still read once where it is always evaluated. The
   * guard does not depend on the field's nullability now: a field can become nullable later in
   * analysis, as a grouping column under ROLLUP, CUBE or GROUPING SETS does, and the optimizer
   * removes the guard of a field that stays non-nullable.
   */
  private def keepUnknown(l: Expression, r: Expression, comparison: Expression): Expression = {
    def beyondBigint(e: Expression): Boolean = e match {
      case DecimalLiteral(v) if v != null =>
        DecimalLiteral.largerThanLargestLong(v) || DecimalLiteral.smallerThanSmallestLong(v)
      case _ => false
    }
    def integral(e: Expression): Boolean = e.dataType.isInstanceOf[IntegralType]
    val field = (l, r) match {
      case (i, d) if integral(i) && beyondBigint(d) => Some(i)
      case (d, i) if integral(i) && beyondBigint(d) => Some(i)
      case _ => None
    }
    field.map(f => If(IsNull(f), Literal.create(null, BooleanType), comparison))
      .getOrElse(comparison)
  }

  /**
   * Compares two row values whose star fields the analyzer has expanded, field by field when
   * they have the same degree, which can be 1 after `t.* EXCEPT (...)`. Otherwise they are
   * compared as structs, which fails analysis for rows of different degrees as a comparison of
   * row values without a star does. Rows of degree 0, which the SQL standard does not have, are
   * compared as empty structs too: they are equal, as with no fields to tell them apart.
   */
  def compareRows(symbol: String, left: Expression, right: Expression): Expression = {
    (left, right) match {
      case (l: CreateNamedStruct, r: CreateNamedStruct)
          if l.valExprs.length == r.valExprs.length && l.valExprs.nonEmpty =>
        RowValueComparison(symbol, fields(l), fields(r))
      case _ => symbol match {
        case "=" => EqualTo(left, right)
        case "<>" => Not(EqualTo(left, right))
        case "<" => LessThan(left, right)
        case "<=" => LessThanOrEqual(left, right)
        case ">" => GreaterThan(left, right)
        case ">=" => GreaterThanOrEqual(left, right)
      }
    }
  }

  /**
   * `row IS NULL` (`isNull`) or `row IS NOT NULL` of a row value whose star fields the analyzer
   * has expanded: true when every field is NULL, or when no field is (ISO/IEC 9075-2 8.8). A row
   * of degree 0, which the SQL standard does not have, is tested as an empty struct, which is
   * never NULL.
   */
  def nullTest(isNull: Boolean, row: Expression): Expression = {
    val test = (e: Expression) => if (isNull) IsNull(e) else IsNotNull(e)
    row match {
      case r: CreateNamedStruct if r.valExprs.nonEmpty =>
        fields(r).map(test).reduce[Expression](And(_, _))
      case other => test(other)
    }
  }

  /** The field values of a row value constructor, without the names it gives them. */
  def fields(row: CreateNamedStruct): Seq[Expression] = row.valExprs.map {
    case a: Alias => a.child
    case other => other
  }

  private[expressions] def format(
      symbol: String, left: Seq[String], right: Seq[String]): String = {
    s"(${left.mkString("(", ", ", ")")} $symbol ${right.mkString("(", ", ", ")")})"
  }
}

/**
 * Evaluates the analyzed comparison of a [[RowValueComparison]] whose fields are read through a
 * [[With]], with each field evaluated at most once and only when the comparison reads it, as the
 * `With` would evaluate it in place. The fields are the children, so they are bound and
 * initialized like any input; `comparison` reads them from a row of lazily evaluated fields and
 * holds no other input. It is not a child, so no rule moves the fields out of it.
 */
case class RowValueComparisonOnce private (
    fields: Seq[Expression],
    comparison: Expression,
    override val nullable: Boolean)
  extends Expression with CodegenFallback {

  override def children: Seq[Expression] = fields
  override def dataType: DataType = BooleanType

  override def eval(input: InternalRow): Any =
    comparison.eval(new RowValueComparisonOnce.LazyFields(fields, input))

  override def toString: String = s"row_value_comparison(${fields.mkString(", ")}, $comparison)"

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): RowValueComparisonOnce = copy(fields = newChildren)
}

object RowValueComparisonOnce {
  def apply(fieldsReadOnce: With): RowValueComparisonOnce = {
    val ordinals = fieldsReadOnce.defs.map(_.id).zipWithIndex.toMap
    val comparison = fieldsReadOnce.child.transformDown {
      case ref: CommonExpressionRef if ordinals.contains(ref.id) =>
        BoundReference(ordinals(ref.id), ref.dataType, nullable = true)
      // `comparison` is not a child, so the optimizer will not replace these in it.
      case replaceable: RuntimeReplaceable => replaceable.replacement
    }
    new RowValueComparisonOnce(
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
