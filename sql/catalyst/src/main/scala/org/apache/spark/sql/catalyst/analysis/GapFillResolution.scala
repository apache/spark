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

import scala.collection.mutable

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.catalyst.expressions.{AliasHelper, Attribute, AttributeSet, Cast, EmptyRow, Expression, ExprId, GapFillNeighbors, GapFillRows, Literal, OuterReference}
import org.apache.spark.sql.catalyst.optimizer.{ComputeCurrentTime, ReplaceExpressions, SpecialDatetimeValues}
import org.apache.spark.sql.catalyst.plans.logical.{GapFillColumn, GapFillMethod, LogicalPlan, UnresolvedGapFill, Window}
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.util.{CharVarcharUtils, DateTimeUtils, TypeUtils}
import org.apache.spark.sql.catalyst.util.DateTimeConstants.MICROS_PER_DAY
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.SchemaUtils

/**
 * The checked clause values of a GAP FILL, from
 * [[GapFillResolution.validateAndComputeParameters]].
 *
 * Each value is a literal, or an expression that the optimizer evaluates, see
 * [[GapFillResolution.evalCurrentTimeValues]].
 *
 * @param fills each FILL column of the input with its method. A CONSTANT holds its value.
 * @param binWidth the BIN WIDTH value.
 * @param alignTo the ALIGN TO value, or the default origin when the clause has none.
 * @param rangeStart the range_start value, if any.
 * @param rangeEnd the range_end value, if any.
 * @param maxGap the MAX GAP value, if any.
 * @param timeZoneId the session time zone, set only for a TIMESTAMP time column.
 */
case class ResolvedGapFillParameters(
    fills: Seq[(Attribute, GapFillMethod)],
    binWidth: Expression,
    alignTo: Expression,
    rangeStart: Option[Expression],
    rangeEnd: Option[Expression],
    maxGap: Option[Expression],
    timeZoneId: Option[String])

/**
 * GAP FILL validation for the [[ResolveGapFill]] rule. Checks that need the whole analyzed query,
 * such as a correlated or streaming input or a metadata column used after GAP FILL, are in
 * CheckAnalysis.
 */
object GapFillResolution extends SQLConfHelper with AliasHelper {

  // The time from 0001-01-01 to 9999-12-31.
  private val MAX_BIN_WIDTH_MICROS = 3652058L * MICROS_PER_DAY

  /**
   * Resolves the expressions of a GAP FILL with `resolve`, for the ResolveReferences rule. A
   * PARTITION BY, ORDER BY or FILL column must name a column of the input. A column of an outer
   * query resolves too, so that [[topLevelInputColumns]] can name it in its error. A name that
   * `resolve` turns into a value that reads no column, such as a session variable or a function
   * such as current_user, is put back as it was. So it gets UNRESOLVED_COLUMN, as any other name
   * that the input does not have.
   *
   * `resolve` puts an alias on a name that is a whole BIN WIDTH, ALIGN TO, range bound or MAX GAP
   * value, such as a session variable or current_date. An alias is never foldable, so it is
   * removed here.
   */
  def resolveExpressions(
      gapFill: UnresolvedGapFill,
      resolve: Expression => Expression): UnresolvedGapFill = {
    val resolved = gapFill.mapExpressions(resolve)
    // This does not wait for the value to be resolved, because current_date is resolved only
    // once its time zone is set, and then its name is gone. A name that is not resolved yet is an
    // Attribute too, so it stays as it is.
    def columnOrName(name: Expression, column: Expression): Expression = {
      val readsColumn = column.exists {
        case _: Attribute | _: OuterReference => true
        case _ => false
      }
      if (readsColumn) column else name
    }
    resolved.copy(
      partitionColumns = gapFill.partitionColumns.zip(resolved.partitionColumns).map {
        case (name, column) => columnOrName(name, column)
      },
      timeColumn = columnOrName(gapFill.timeColumn, resolved.timeColumn),
      binWidthExpr = trimAliases(resolved.binWidthExpr),
      originExpr = resolved.originExpr.map(trimAliases),
      rangeStartExpr = resolved.rangeStartExpr.map(trimAliases),
      rangeEndExpr = resolved.rangeEndExpr.map(trimAliases),
      maxGapExpr = resolved.maxGapExpr.map(trimAliases),
      fillColumns = gapFill.fillColumns.zip(resolved.fillColumns).map { case (name, fill) =>
        fill.withNewChildren(columnOrName(name.column, fill.column) +: fill.children.tail)
          .asInstanceOf[GapFillColumn]
      })
  }

  /**
   * Checks the resolved clause of a GAP FILL and returns its [[ResolvedGapFillParameters]], from
   * which [[ResolveGapFill]] builds the plan. `partitionColumns`, `timeColumn` and `fillColumns`
   * are the input columns that [[topLevelInputColumns]] returns, and `fillMethods` has the method
   * of each FILL column.
   *
   * BIN WIDTH, ALIGN TO, the range bounds, MAX GAP and each CONSTANT are evaluated here, into
   * literals. A value for which [[evaluatedByOptimizer]] holds, such as current_date() or
   * CAST('today' AS DATE), gets only its type checks here. The optimizer evaluates and checks it
   * with [[evalCurrentTimeValues]] after ComputeCurrentTime and SpecialDatetimeValues, also when
   * an analyzed plan is used again. A value that ComputeCurrentTime changes takes the query's
   * current time, while SpecialDatetimeValues reads the clock for each cast of a special datetime
   * string, such as 'now' or 'today'.
   *
   * When several errors apply, it raises the first one in this order, after the column errors of
   * [[topLevelInputColumns]]. The time column type. The PARTITION BY and FILL column rules. BIN
   * WIDTH, ALIGN TO, range_start, range_end, MAX GAP and each CONSTANT. The range. LINEAR. The
   * unsupported cases. The value errors of a value that the optimizer evaluates come after every
   * analysis error, as the optimizer raises them.
   */
  def validateAndComputeParameters(
      partitionColumns: Seq[Attribute],
      timeColumn: Attribute,
      fillColumns: Seq[Attribute],
      fillMethods: Seq[GapFillMethod],
      binWidthExpr: Expression,
      originExpr: Option[Expression],
      rangeStartExpr: Option[Expression],
      rangeEndExpr: Option[Expression],
      maxGapExpr: Option[Expression]): ResolvedGapFillParameters = {
    val timeType = timeColumn.dataType
    timeType match {
      case TimestampType | TimestampNTZType | DateType | _: AnyTimestampNanoType =>
      case _ =>
        throw QueryCompilationErrors.gapFillTimeTypeMismatchError(timeColumn.name, timeType)
    }

    partitionColumns.find(_.exprId == timeColumn.exprId).foreach { column =>
      throw QueryCompilationErrors.gapFillInvalidPartitionColumnError(column.name)
    }
    val partitionSet = AttributeSet(partitionColumns)
    fillColumns.find(c => c.exprId == timeColumn.exprId || partitionSet.contains(c)).foreach {
      column => throw QueryCompilationErrors.gapFillInvalidFillColumnError(column.name)
    }
    val seen = mutable.HashSet.empty[ExprId]
    fillColumns.foreach { column =>
      if (!seen.add(column.exprId)) {
        throw QueryCompilationErrors.gapFillDuplicateFillColumnError(column.name)
      }
    }

    val binWidth = intervalValue("BIN WIDTH", binWidthExpr)(
      binWidthLiteral(_, binWidthExpr, timeType))
    val origin = originExpr.map(timeValue("ALIGN TO", _, timeType))
    val rangeStart = rangeStartExpr.map(timeValue("range_start", _, timeType))
    val rangeEnd = rangeEndExpr.map(timeValue("range_end", _, timeType))
    val maxGap = maxGapExpr.map { expr =>
      intervalValue("MAX GAP", expr)(intervalLiteral("MAX GAP", _, expr, Long.MaxValue))
    }
    val fills = fillColumns.zip(fillMethods).map {
      case (column, GapFillMethod.Constant(value)) =>
        column -> GapFillMethod.Constant(constantValue(value, column))
      case other => other
    }

    checkRange(rangeStart, rangeEnd, timeType)

    fills.foreach {
      case (column, GapFillMethod.Linear) if !column.dataType.isInstanceOf[NumericType] =>
        throw QueryCompilationErrors.gapFillLinearTypeMismatchError(column.name, column.dataType)
      case _ =>
    }

    partitionColumns.find(c => !isSupportedPartitionKeyType(c.dataType)).foreach { column =>
      throw QueryCompilationErrors.gapFillPartitionKeyTypeNotSupportedError(
        column.name, column.dataType)
    }
    if (timeType.isInstanceOf[AnyTimestampNanoType]) {
      throw QueryCompilationErrors.gapFillTimestampNanosNotSupportedError(
        timeColumn.name, timeType)
    }

    ResolvedGapFillParameters(
      fills = fills,
      binWidth = binWidth,
      alignTo = origin.getOrElse(defaultOrigin(timeType)),
      rangeStart = rangeStart,
      rangeEnd = rangeEnd,
      maxGap = maxGap,
      timeZoneId = if (timeType == TimestampType) Some(conf.sessionLocalTimeZone) else None)
  }

  /**
   * Evaluates the clause values that [[validateAndComputeParameters]] kept as expressions because
   * the optimizer evaluates them, with the value checks that it makes on the other values, in the
   * same order. It runs after ComputeCurrentTime and SpecialDatetimeValues, so such a value no
   * longer reads the clock, but it can still be an expression, such as
   * localtimestamp() + INTERVAL 1 MICROSECOND, that this method evaluates into a literal. Its
   * errors show the time it was evaluated at. A value that
   * ComputeCurrentTime changed has the query's current time, while a cast of a special datetime
   * string, such as 'now' or 'today', read the clock for itself.
   */
  def evalCurrentTimeValues(generator: GapFillRows): GapFillRows = {
    val timeType = generator.timeColumn.dataType
    // A literal is evaluated already, by the analyzer, ComputeCurrentTime or
    // SpecialDatetimeValues.
    def eval(value: Expression)(toLiteral: Expression => Literal): Expression = value match {
      case literal: Literal => literal
      case _ => toLiteral(value)
    }
    val binWidth = eval(generator.binWidth)(binWidthLiteral(_, generator.binWidth, timeType))
    val alignTo = eval(generator.alignTo)(nonNullLiteral("ALIGN TO", _, generator.alignTo))
    val rangeStart = generator.rangeStart.map(e => eval(e)(nonNullLiteral("range_start", _, e)))
    val rangeEnd = generator.rangeEnd.map(e => eval(e)(nonNullLiteral("range_end", _, e)))
    val maxGap =
      generator.maxGap.map(e => eval(e)(intervalLiteral("MAX GAP", _, e, Long.MaxValue)))
    // A CONSTANT has the type of its column already, and its errors are raised as they are.
    val fillMethods = generator.fillMethods.map {
      case GapFillMethod.Constant(value) =>
        GapFillMethod.Constant(eval(value)(v => Literal(v.eval(EmptyRow), v.dataType)))
      case method => method
    }
    checkRange(rangeStart, rangeEnd, timeType)
    generator.copy(
      binWidth = binWidth,
      alignTo = alignTo,
      rangeStart = rangeStart,
      rangeEnd = rangeEnd,
      maxGap = maxGap,
      fillMethods = fillMethods)
  }

  /**
   * Gives the [[GapFillNeighbors]] in `window`, the child of a GapFillRows Generate, the clause
   * values of `generator`. After [[evalCurrentTimeValues]], the two nodes then hold the same
   * checked literal for each clause value. Without this, a cast such as CAST('now' AS
   * TIMESTAMP_NTZ) could have another value in each node, because SpecialDatetimeValues
   * evaluates each copy on its own.
   */
  def withClauseValuesOf(generator: GapFillRows, window: LogicalPlan): LogicalPlan =
    window match {
      case w: Window =>
        w.transformExpressions {
          case neighbors: GapFillNeighbors => neighbors.copy(
            binWidth = generator.binWidth,
            alignTo = generator.alignTo,
            rangeStart = generator.rangeStart,
            rangeEnd = generator.rangeEnd,
            maxGap = generator.maxGap)
        }
      case other =>
        throw SparkException.internalError(
          s"The child of a GapFillRows Generate must be a Window, but it is ${other.nodeName}.")
    }

  /**
   * Returns the clause columns as input columns. It raises every column of one error kind before
   * the next kind, as the fixed-point analyzer reports an unresolved column only at the end.
   * A column of the outer query is not in the input, also when the clause names a nested field
   * of it, so it gets the error that names the outer column.
   */
  def topLevelInputColumns(
      columns: Seq[(String, Expression)],
      input: AttributeSet): Seq[Attribute] = {
    columns.foreach {
      case (clause, column: Attribute) if !input.contains(column) =>
        throw QueryCompilationErrors.gapFillColumnsNotInInputError(clause, column)
      case (clause, column) =>
        column.collectFirst { case OuterReference(outer) => outer }.foreach { outer =>
          throw QueryCompilationErrors.gapFillColumnsNotInInputError(clause, outer.toAttribute)
        }
    }
    columns.map {
      case (_, column: Attribute) => column
      case (_, other) => throw QueryCompilationErrors.gapFillRequiresTopLevelColumnError(
        trimAliases(other))
    }
  }

  private def constantValue(constant: Expression, column: Attribute): Expression = {
    // An alias inside the value, such as the field alias of struct(0 AS a), is never foldable.
    // A struct keeps its field names in its own name literals, so the aliases are removed.
    val value = trimAliases(constant)
    val replaced = replacedClauseValue("CONSTANT", value)
    // For a CHAR or VARCHAR column the value is cast to STRING, also with first-class CHAR and
    // VARCHAR types, and then padded and checked below. The target allows a NULL at each level
    // inside where the value does, so a value such as array(1, NULL) is cast to an ARRAY<BIGINT>
    // column that allows no NULL element, as a UNION merges its inputs.
    val targetType = allowNullsOf(
      CharVarcharUtils.replaceCharVarcharWithStringAlways(column.dataType), value.dataType)
    // Strings that differ only by collation are cast as is, like the arguments of a function.
    // Other types go through the implicit cast, so it rejects a day-time interval of another type
    // instead of truncating it.
    val cast = if (DataTypeUtils.equalsIgnoreNullability(
        SchemaUtils.replaceCollatedStringWithString(value.dataType),
        SchemaUtils.replaceCollatedStringWithString(targetType))) {
      Some(Cast(replaced, targetType))
    } else {
      val typeCoercion = if (conf.ansiEnabled) AnsiTypeCoercion else TypeCoercion
      typeCoercion.implicitCast(replaced, targetType)
    }
    cast.map { c =>
      // A CHAR or VARCHAR column pads and checks the value as an INSERT does. A table column keeps
      // its CHAR or VARCHAR type in its metadata. With first-class types, a CAST column keeps it
      // only in its data type. The check gets the CHAR or VARCHAR type with NULL allowed where
      // the cast value allows it, so a NULL element is kept, not passed to the check.
      val checked = if (CharVarcharUtils.shouldApplyWriteSideLengthCheck(conf)) {
        CharVarcharUtils.stringLengthCheck(c, allowNullsOf(
          CharVarcharUtils.getRawType(column.dataType, column.metadata).getOrElse(column.dataType),
          c.dataType))
      } else {
        c
      }
      // The cast value can allow a NULL inside an ARRAY, MAP or STRUCT where the column type
      // allows none. Then the value gets the column type with NULL allowed at each level where
      // the column type or the value allows it, and so does its new column.
      val dataType = allowNullsOf(column.dataType, c.dataType)
      // The cast is checked too, as CONSTANT 'today' on a DATE column reads the current date.
      if (evaluatedByOptimizer(checked)) {
        // The optimizer turns the value into a literal of the value's own type, so the value gets
        // the type of its new column here.
        ResolveTimeZone.resolveTimeZones(Cast(checked, dataType))
      } else {
        Literal(ResolveTimeZone.resolveTimeZones(checked).eval(EmptyRow), dataType)
      }
    }.getOrElse {
      throw QueryCompilationErrors.gapFillConstantTypeMismatchError(
        value.dataType, column.name, column.dataType)
    }
  }

  /**
   * Returns `columnType` with NULL allowed at each level inside an ARRAY, MAP or STRUCT where
   * `columnType` or `valueType` allows it. Every other part keeps `columnType`, so `valueType`
   * may differ from it in other ways too, such as the element type of a value that is not cast
   * yet, or a level that only one of them has.
   */
  private def allowNullsOf(columnType: DataType, valueType: DataType): DataType =
    (columnType, valueType) match {
      case (ArrayType(columnElement, columnNull), ArrayType(valueElement, valueNull)) =>
        ArrayType(allowNullsOf(columnElement, valueElement), columnNull || valueNull)
      case (MapType(columnKey, columnValue, columnNull),
          MapType(valueKey, valueValue, valueNull)) =>
        MapType(allowNullsOf(columnKey, valueKey), allowNullsOf(columnValue, valueValue),
          columnNull || valueNull)
      case (StructType(columnFields), StructType(valueFields))
          if columnFields.length == valueFields.length =>
        StructType(columnFields.zip(valueFields).map { case (columnField, valueField) =>
          columnField.copy(
            dataType = allowNullsOf(columnField.dataType, valueField.dataType),
            nullable = columnField.nullable || valueField.nullable)
        })
      case _ => columnType
    }

  private def intervalValue(clause: String, expr: Expression)(
      toLiteral: Expression => Literal): Expression =
    clauseValue(clause, expr, _.isInstanceOf[DayTimeIntervalType],
      QueryCompilationErrors.gapFillInvalidIntervalTypeError(clause, expr))(toLiteral)

  private def timeValue(clause: String, expr: Expression, timeType: DataType): Expression =
    clauseValue(clause, expr, _ == timeType,
      QueryCompilationErrors.gapFillArgumentTypeMismatchError(clause, expr.dataType, timeType))(
      nonNullLiteral(clause, _, expr))

  /**
   * Returns a BIN WIDTH, ALIGN TO, range bound or MAX GAP value after its type check, as the
   * literal that `toLiteral` makes, or with its replacements applied when the optimizer
   * evaluates it.
   */
  private def clauseValue(
      clause: String,
      expr: Expression,
      isValidType: DataType => Boolean,
      typeError: => Throwable)(toLiteral: Expression => Literal): Expression = {
    val replaced = replacedClauseValue(clause, expr)
    // A NULL literal has no type, so it gets the NULL error and not the type error.
    if (expr.dataType != NullType && !isValidType(expr.dataType)) {
      throw typeError
    }
    if (evaluatedByOptimizer(replaced)) replaced else toLiteral(replaced)
  }

  /** Evaluates a clause value. `shown` is the value that its errors show. */
  private def nonNullLiteral(clause: String, value: Expression, shown: Expression): Literal = {
    val result = value.eval(EmptyRow)
    if (result == null) {
      throw QueryCompilationErrors.unexpectedNullError(clause, shown)
    }
    Literal(result, value.dataType)
  }

  private def intervalLiteral(
      clause: String,
      value: Expression,
      shown: Expression,
      maxMicros: Long): Literal = {
    val literal = nonNullLiteral(clause, value, shown)
    val micros = literal.value.asInstanceOf[Long]
    if (micros <= 0 || micros > maxMicros) {
      throw QueryCompilationErrors.gapFillValueOutOfRangeError(clause, shown, micros, maxMicros)
    }
    literal
  }

  private def binWidthLiteral(value: Expression, shown: Expression, timeType: DataType): Literal = {
    val literal = intervalLiteral("BIN WIDTH", value, shown, MAX_BIN_WIDTH_MICROS)
    val micros = literal.value.asInstanceOf[Long]
    if (timeType == DateType && micros % MICROS_PER_DAY != 0) {
      throw QueryCompilationErrors.gapFillInvalidDateBinWidthError(micros, shown.dataType)
    }
    literal
  }

  /** Checks the range once both of its bounds are literals. */
  private def checkRange(
      rangeStart: Option[Expression],
      rangeEnd: Option[Expression],
      timeType: DataType): Unit = (rangeStart, rangeEnd) match {
    case (Some(Literal(start, _)), Some(Literal(end, _)))
        if TypeUtils.getInterpretedOrdering(timeType).gt(start, end) =>
      throw QueryCompilationErrors.gapFillInvalidRangeError(start, end, timeType)
    case _ =>
  }

  /**
   * Checks that a clause value can be folded once its current time functions are set, and
   * returns it with its replacements applied. Some expressions, such as a timestamp minus an
   * interval, are foldable only after their replacement.
   */
  private def replacedClauseValue(clause: String, expr: Expression): Expression = {
    val replaced = ReplaceExpressions.replace(expr)
    if (!ComputeCurrentTime.applyForExpression(replaced).foldable) {
      throw QueryCompilationErrors.nonFoldableClauseInputError(clause, expr)
    }
    replaced
  }

  /**
   * Whether a clause value is evaluated only by the optimizer, after ComputeCurrentTime and
   * SpecialDatetimeValues, because one of them changes it. ComputeCurrentTime changes a value
   * that reads the current date or time, such as current_date() or CAST(TIME '00:05:00' AS
   * TIMESTAMP_NTZ), which then gets the query's current time. SpecialDatetimeValues changes a
   * cast of a special datetime string, such as CAST('today' AS DATE), which a cast cannot
   * evaluate by itself. It reads the clock for each such cast, so such a value can differ from
   * current_timestamp() or from another such cast in the query.
   */
  private def evaluatedByOptimizer(value: Expression): Boolean = {
    // A cast of a string to a DATE resolves without a time zone, but its special value needs one.
    val withTimeZone = ResolveTimeZone.resolveTimeZones(value)
    !ComputeCurrentTime.applyForExpression(withTimeZone).fastEquals(withTimeZone) ||
      !SpecialDatetimeValues.applyForExpression(withTimeZone).fastEquals(withTimeZone)
  }

  // A filter on partition columns is pushed below GAP FILL, so equal keys must have equal bytes.
  // A FILE has no equality at all, so GROUP BY and DISTRIBUTE BY reject it too.
  private def isSupportedPartitionKeyType(dataType: DataType): Boolean = dataType match {
    case FloatType | DoubleType | CalendarIntervalType | VariantType => false
    case _: MapType | _: GeometryType | _: GeographyType | _: FileType => false
    case s: StringType => s.supportsBinaryEquality
    case StructLike(fields) => fields.forall(f => isSupportedPartitionKeyType(f.dataType))
    case a: ArrayType => isSupportedPartitionKeyType(a.elementType)
    case u: UserDefinedType[_] => isSupportedPartitionKeyType(u.sqlType)
    case _ => true
  }

  private def defaultOrigin(timeType: DataType): Literal = timeType match {
    case TimestampType => Literal(
      DateTimeUtils.daysToMicros(0, DateTimeUtils.getZoneId(conf.sessionLocalTimeZone)),
      TimestampType)
    case DateType => Literal(0, DateType)
    case _ => Literal(0L, timeType)
  }
}
