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
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.trees.CurrentOrigin
import org.apache.spark.sql.catalyst.trees.TreePattern.{ROW_VALUE_PREDICATE, RUNTIME_REPLACEABLE, TreePattern}
import org.apache.spark.sql.catalyst.util.trimTempResolvedColumn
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
 * `IF(a < x, TRUE, CASE WHEN (NOT a > x) IS NOT TRUE THEN NOT a > x ELSE b < y END)`, where the
 * CASE has two more branches, `WHEN b < y THEN TRUE` and
 * `WHEN (NOT b > y) IS NOT TRUE THEN NOT b > y`, for each further pair before the last. It gives
 * the same result, NULL included: a NULL field makes both `a < x` and `a > x` NULL. A leading pair
 * counts as equal when neither strict comparison holds, rather than when `a = x` does, so both of
 * its tests are coerced as orderings, and `=` and `<>` coerce each pair as the orderings do (see
 * [[fieldEquality]]). Only the predicate of IF is always evaluated, and it reads each field once,
 * so subexpression elimination, which also counts what every condition of a CASE shares as always
 * evaluated, does not evaluate a field early that an enclosing AND or OR operand guards, such as
 * `10 / x` in `x = 0 OR (10 / x, b) < (5, 1)`. The branches of CASE are siblings, and `=` and `<>`
 * join their pairs in a balanced AND, so the depth of `comparison` grows at most with the
 * logarithm of the degree.
 *
 * An ordering can read every field but the last more than once, and two reads of a
 * nondeterministic field can disagree. So an ordering with a nondeterministic field reads every
 * nondeterministic field through a [[With]], and the replacement is that `With` in a
 * [[RowValueReadInPlace]], which `RewriteWithExpression` recognizes by its type and leaves where
 * it is. `=` and `<>` read such a field through a `With`, in a `RowValueReadInPlace`, around the
 * equality of its pair. Each `With` is evaluated in place, so each of those fields is read at most
 * once, and only when the comparison reaches it, also under a lambda or a short-circuiting parent.
 * Every comparison of such a field reads a reference of a `With`, which coercion treats as
 * deterministic, so a decimal pair is coerced alike in `=` and in every position of an ordering
 * (see `DecimalPrecisionTypeCoercion`), and the comparisons agree.
 *
 * The parser builds this expression through the internal function registry, so that it is created
 * over resolved fields, after any star field is expanded. When an aggregate groups by one of the
 * rows as a whole, the analyzer builds it again over the fields of the grouping expression (see
 * [[RowValueComparison.readGroupedRows]]).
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
  // A comparison of constant rows, such as `(1, 2) < (1, 3)`, is a constant, as `comparison` is.
  override def foldable: Boolean = comparison.foldable
  final override val nodePatterns: Seq[TreePattern] = Seq(RUNTIME_REPLACEABLE, ROW_VALUE_PREDICATE)

  override lazy val replacement: Expression = comparison match {
    case fieldsReadOnce: With => RowValueReadInPlace(fieldsReadOnce)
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

/**
 * `=`, `<>`, IS NULL or IS NOT NULL (`symbol`) of row value constructors without a star field, as
 * the parser emits them: `predicate` is the comparison or null test of their fields that
 * [[RowValueComparison]] builds, and `rows` are the fields of each row. Both analyzers replace it
 * with `predicate` once it is built, so that analyzed plans, the predicates stored for CHECK
 * constraints and generated names are those of `predicate`. In the expressions an aggregate
 * resolves against its grouping, the fixed-point Analyzer first waits for the grouping, so that a
 * row it groups by is read from the grouping expression (see
 * [[RowValueComparison.readGroupedRows]]).
 */
case class RowValuePredicate(symbol: String, rows: Seq[Seq[Expression]], predicate: Expression)
  extends RuntimeReplaceable with InheritAnalysisRules {

  override def replacement: Expression = predicate
  // The SQL of the predicate, also while it is in place, so that a name it gets then is the same.
  override def parameters: Seq[Expression] = Seq(predicate)
  override def makeSQLString(childrenSQL: Seq[String]): String = childrenSQL.head
  override def foldable: Boolean = predicate.foldable
  override def toString: String = predicate.toString
  final override val nodePatterns: Seq[TreePattern] = Seq(RUNTIME_REPLACEABLE, ROW_VALUE_PREDICATE)

  override protected def withNewChildInternal(newChild: Expression): RowValuePredicate =
    copy(predicate = newChild)
}

/**
 * A field of a row value that an aggregate groups by as a whole, such as `a` of `(a, b)` under
 * `GROUP BY (a, b)`, read from the grouping expression: `read` is the struct field of that
 * expression (see [[RowValueComparison.readGroupedRows]]), which the aggregate can return. Its SQL
 * is that of `field`, the field as written, so that a generated name shows the field.
 */
case class GroupedRowField(field: Expression, read: Expression)
  extends RuntimeReplaceable with InheritAnalysisRules {

  override def replacement: Expression = read
  override def parameters: Seq[Expression] = Seq(field)
  override def makeSQLString(childrenSQL: Seq[String]): String = childrenSQL.head
  override def toString: String = read.toString

  override protected def withNewChildInternal(newChild: Expression): GroupedRowField =
    copy(read = newChild)
}

object RowValueComparison {
  /** The internal function name the parser uses for each comparison between two lists of fields. */
  val comparisonFunctionNames: Map[String, String] = Map(
    "=" -> "row_value_eq",
    "<>" -> "row_value_ne",
    "<" -> "row_value_lt",
    "<=" -> "row_value_le",
    ">" -> "row_value_gt",
    ">=" -> "row_value_ge")

  /** The internal function names the parser uses for IS [NOT] NULL of a list of fields. */
  val fieldsIsNullFunctionName = "row_value_fields_is_null"
  val fieldsIsNotNullFunctionName = "row_value_fields_is_not_null"

  /**
   * The internal functions the parser uses for row values with a star field, whose fields are known
   * only once the analyzer expands the star: `row_values_compare(symbol, leftRow, rightRow)`,
   * `row_value_is_null(row)` and `row_value_is_not_null(row)`.
   */
  val compareRowsFunctionName = "row_values_compare"
  val isNullFunctionName = "row_value_is_null"
  val isNotNullFunctionName = "row_value_is_not_null"

  val symbols: Set[String] = comparisonFunctionNames.keySet

  /** Every internal function name above. */
  val functionNames: Set[String] = comparisonFunctionNames.values.toSet ++ Set(
    fieldsIsNullFunctionName, fieldsIsNotNullFunctionName, compareRowsFunctionName,
    isNullFunctionName, isNotNullFunctionName)

  /**
   * `l = r` for a pair of row value fields, coerced as an ordering of the pair is, so that every
   * row value comparison of two rows agrees on each pair. With ANSI off and
   * `spark.sql.legacy.typeCoercion.datetimeToString.enabled`, a scalar `=` compares a string and a
   * TIMESTAMP_LTZ as timestamps, but `<` compares them as strings (see
   * `StringPromotionTypeCoercion`), so `('2024-01-02', 0)` would be both equal to and less than
   * `(CAST('2024-01-02' AS TIMESTAMP_LTZ), 0)`. Here that pair is compared as strings.
   *
   * Likewise, an integral field and a decimal literal with a fractional part are never equal,
   * as the orderings find. A scalar `=` can still round the literal to the common decimal type,
   * such as for a nondeterministic operand (see `DecimalPrecisionTypeCoercion`).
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

  /**
   * Builds `row_value_lt` and its siblings, whose arguments are the fields of both rows: a
   * [[RowValueComparison]] for an ordering, and for `=` and `<>` a [[RowValuePredicate]] of its
   * replacement.
   */
  def fromFunctionArguments(symbol: String, fields: Seq[Expression]): Expression = {
    if (fields.length < 4 || fields.length % 2 != 0) {
      throw QueryCompilationErrors.wrongNumArgsError(
        comparisonFunctionNames(symbol), Seq("an even number of at least 4"), fields.length)
    }
    val (left, right) = fields.splitAt(fields.length / 2)
    symbol match {
      case "=" | "<>" => fieldsPredicate(symbol, Seq(left, right))
      case _ => RowValueComparison(symbol, left, right)
    }
  }

  /**
   * Builds `row_value_fields_is_null` (`isNull`) and `row_value_fields_is_not_null`, whose
   * arguments are the fields of a row.
   */
  def fromNullTestArguments(isNull: Boolean, fields: Seq[Expression]): RowValuePredicate = {
    if (fields.length < 2) {
      val name = if (isNull) fieldsIsNullFunctionName else fieldsIsNotNullFunctionName
      throw QueryCompilationErrors.wrongNumArgsError(name, Seq("at least 2"), fields.length)
    }
    fieldsPredicate(if (isNull) "IS NULL" else "IS NOT NULL", Seq(fields))
  }

  /**
   * The [[RowValuePredicate]] of `symbol` over `rows`: the two rows of `=` and `<>`, or the one row
   * of `IS NULL` and `IS NOT NULL`.
   */
  private def fieldsPredicate(symbol: String, rows: Seq[Seq[Expression]]): RowValuePredicate = {
    val predicate = symbol match {
      case "IS NULL" => fieldsNullTest(isNull = true, rows.head)
      case "IS NOT NULL" => fieldsNullTest(isNull = false, rows.head)
      case _ => RowValueComparison(symbol, rows.head, rows(1)).replacement
    }
    RowValuePredicate(symbol, rows, predicate)
  }

  def apply(symbol: String, left: Seq[Expression], right: Seq[Expression]): RowValueComparison = {
    if (left.isEmpty || left.length != right.length) {
      throw SparkException.internalError(
        s"Row value comparison needs two rows of one degree, got $left and $right.")
    }
    val fields = left ++ right
    val comparison = symbol match {
      case "=" | "<>" =>
        // `=` and `<>` read each field in one equality only, so the `With` that reads a
        // nondeterministic field holds the equality of its pair alone, and the equalities of the
        // other pairs stay conjuncts, which filter pushdown and partition pruning see as they see
        // the equalities of the fields written out.
        val equal = balancedAnd(left.zip(right).map {
          case (l, r) if l.deterministic && r.deterministic => fieldEquality(l, r)
          case (l, r) =>
            RowValueReadInPlace(readOnce(Seq(l, r))(pair => fieldEquality(pair.head, pair(1))))
        })
        if (symbol == "=") equal else Not(equal)
      case _ if fields.exists(!_.deterministic) =>
        readOnce(fields) { read =>
          lexicographic(symbol, read.take(left.length), read.drop(left.length))
        }
      case _ => lexicographic(symbol, left, right)
    }
    new RowValueComparison(symbol, left, right, comparison)
  }

  /**
   * `fields` compared by `compare`, which reads each nondeterministic field through a reference
   * of the returned `With`, so that each comparison of such a field reads the same reference. Every
   * other field is left in place, where reading it again is harmless and the rules that need to
   * see the field do: the padding of a CHAR column, the exact comparison of an integral field with
   * a decimal literal (see `DecimalPrecisionTypeCoercion`), and the rewrite of a special datetime
   * string such as 'today'.
   */
  private def readOnce(fields: Seq[Expression])(compare: Seq[Expression] => Expression): With = {
    val nondeterministic = fields.indices.filterNot(i => fields(i).deterministic)
    With(nondeterministic.map(fields): _*) { refs =>
      val refOf = nondeterministic.zip(refs).toMap
      compare(fields.indices.map(i => refOf.getOrElse(i, fields(i))))
    }
  }

  // TODO: a deterministic field before the last is read again whenever its pair's strict
  // comparison does not hold (the pair is not less for `<` and `<=`, and not greater for `>` and
  // `>=`), and a third time, through a second evaluation of its reverse comparison, when the pair
  // is ordered the other way or has a NULL field; a nondeterministic one is read once through the
  // `With` that `apply` builds.
  // TODO: the CASE is generated in its operator's method unless code generation splits its branches
  // into methods, as it does not in whole-stage codegen with
  // `spark.sql.codegen.wholeStage.splitExpressions` off, so the generated method of an ordering
  // of many fields can still pass the JIT's method size limit. Splitting the generated code of
  // each pair into its own function is left to a follow-up.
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
    val lastComparison = keepUnknown(lastLeft, lastRight, last(lastLeft, lastRight))
    if (pairs.length == 1) {
      lastComparison
    } else {
      // A pair decides the comparison when its strict comparison holds (TRUE) or when it is not
      // known to be equal, which is when `notAfter` is FALSE or NULL; otherwise the next pair does.
      // The strict comparison of the first pair is the predicate of IF rather than the first
      // condition of the CASE: subexpression elimination counts what every condition of a CASE
      // shares as evaluated besides its first condition, so a field that every condition reads,
      // as each reads the first pair when there is no other leading pair, would count twice and
      // be evaluated before a guarding AND or OR operand.
      def strictly(l: Expression, r: Expression): Expression = keepUnknown(l, r, strict(l, r))
      val branches = pairs.init.zipWithIndex.flatMap { case ((l, r), i) =>
        val notAfter = keepUnknown(l, r, Not(reverse(l, r)))
        val notEqual = Not(EqualNullSafe(notAfter, Literal.TrueLiteral)) -> notAfter
        if (i == 0) Seq(notEqual) else Seq(strictly(l, r) -> Literal.TrueLiteral, notEqual)
      }
      val (firstLeft, firstRight) = pairs.head
      If(strictly(firstLeft, firstRight), Literal.TrueLiteral, CaseWhen(branches, lastComparison))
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
   * The conjunction of `predicates` as a balanced tree, as the parser builds a chain of ANDs, so
   * that its depth grows with the logarithm of their number: `(p1 AND p2) AND p3` for three and
   * `(p1 AND p2) AND (p3 AND p4)` for four. AND still evaluates them from left to right.
   */
  private def balancedAnd(predicates: Seq[Expression]): Expression = {
    def reduce(start: Int, end: Int): Expression = end - start match {
      case 0 => predicates(start)
      case 1 => And(predicates(start), predicates(end))
      case _ =>
        val mid = start + (end - start) / 2
        And(reduce(start, mid), reduce(mid + 1, end))
    }
    reduce(0, predicates.length - 1)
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
    row match {
      case r: CreateNamedStruct if r.valExprs.nonEmpty => fieldsNullTest(isNull, fields(r))
      case other => if (isNull) IsNull(other) else IsNotNull(other)
    }
  }

  private def fieldsNullTest(isNull: Boolean, fields: Seq[Expression]): Expression =
    balancedAnd(fields.map(f => if (isNull) IsNull(f) else IsNotNull(f)))

  /** The field values of a row value constructor, without the names it gives them. */
  def fields(row: CreateNamedStruct): Seq[Expression] = row.valExprs.map {
    case a: Alias => a.child
    case other => other
  }

  /**
   * `e` with each row value comparison and null test in it built again over the fields of a
   * grouping expression, wherever one of its rows is a row in `groupingExpressions`, such as
   * `(a, b)` under `GROUP BY (a, b)` or `GROUP BY struct(a, b)`: each field of that row, a constant
   * one only as below, becomes a [[GroupedRowField]] that reads the field from the grouping
   * expression. An aggregate can return
   * that read, as it could the struct comparison of the row, so the comparison is valid in the
   * aggregate and is still made field by field. Its other row, and every other column, keeps its
   * fields, so an aggregate that does not group by them still fails analysis. The inputs of
   * aggregate functions, which may read any column, are left as they are.
   *
   * A constant field is read only when `groupingSets` is set, for ROLLUP, CUBE and GROUPING SETS,
   * which make the grouping expression NULL in a super-aggregate row, so that every field of the
   * row is NULL there, as the row is. Otherwise it equals its read, and it stays in place, where
   * the rules that need to see a constant do: the padding of a CHAR column compared with it, and
   * the rewrite of a special datetime string such as 'today'.
   *
   * TODO: under ROLLUP, CUBE and GROUPING SETS, a special datetime string that is a constant field
   * of a grouped row is read from the grouping expression and cast at run time, not rewritten.
   */
  def readGroupedRows(
      e: Expression,
      groupingExpressions: Seq[Expression],
      groupingSets: Boolean): Expression = {
    val groupedRows = groupingExpressions.map {
      case a: Alias => a.child
      case other => other
    }.collect {
      case row: CreateNamedStruct if row.valExprs.nonEmpty && row.deterministic => row
    }
    // Each comparison and null test is built again under its own origin, not that of the operator
    // the calling rule resolves, so that an error on one of its pairs, such as a type mismatch or
    // an ANSI cast failure, points at the comparison as written, as it does outside an aggregate.
    def read(e: Expression): Expression = e match {
      case _: AggregateExpression => e
      case _ if !e.containsPattern(ROW_VALUE_PREDICATE) => e
      case _ => e.mapChildren(read) match {
        case p: RowValuePredicate => CurrentOrigin.withOrigin(p.origin) {
          readFields(p.rows, groupedRows, groupingSets).map(fieldsPredicate(p.symbol, _))
            .getOrElse(p)
        }
        case c: RowValueComparison => CurrentOrigin.withOrigin(c.origin) {
          readFields(Seq(c.left, c.right), groupedRows, groupingSets)
            .map(rows => RowValueComparison(c.symbol, rows.head, rows(1))).getOrElse(c)
        }
        case other => other
      }
    }
    if (groupedRows.isEmpty) e else read(e)
  }

  /**
   * `rows` with the fields of each row that is one of `groupedRows` read from it, or None when
   * none is. A constant field is read only with `groupingSets` (see [[readGroupedRows]]), so
   * without it a row of constant fields has nothing to read and is left as it is. A field that is
   * read no longer matches a grouping expression, so the row is read once. The field that a
   * [[GroupedRowField]] keeps to show has no `TempResolvedColumn`, which HAVING and ORDER BY
   * resolve their columns through: it is not a child, so `RemoveTempResolvedColumn` cannot reach
   * it.
   */
  private def readFields(
      rows: Seq[Seq[Expression]],
      groupedRows: Seq[CreateNamedStruct],
      groupingSets: Boolean): Option[Seq[Seq[Expression]]] = {
    def reads(field: Expression): Boolean = groupingSets || !field.foldable
    val read = rows.map { row =>
      groupedRows.find { grouped =>
        val groupedFields = fields(grouped)
        groupedFields.length == row.length && row.exists(reads) &&
          groupedFields.zip(row).forall { case (g, f) => g.semanticEquals(f) }
      }.map { grouped =>
        row.zipWithIndex.map {
          case (field, i) if reads(field) =>
            GroupedRowField(trimTempResolvedColumn(field), GetStructField(grouped, i))
          case (field, _) => field
        }
      }
    }
    if (read.exists(_.isDefined)) {
      Some(read.zip(rows).map { case (readRow, row) => readRow.getOrElse(row) })
    } else {
      None
    }
  }

  private[expressions] def format(
      symbol: String, left: Seq[String], right: Seq[String]): String = {
    s"(${left.mkString("(", ", ", ")")} $symbol ${right.mkString("(", ", ", ")")})"
  }
}
