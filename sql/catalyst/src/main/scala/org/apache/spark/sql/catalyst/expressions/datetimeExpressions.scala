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

import java.math.BigInteger
import java.text.ParseException
import java.time.{DateTimeException, LocalDate, LocalDateTime, ZoneId, ZoneOffset}
import java.time.format.DateTimeParseException
import java.util.Locale

import org.apache.commons.text.StringEscapeUtils

import org.apache.spark.{QueryContext, SparkException, SparkIllegalArgumentException, SparkRuntimeException}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.{ExpressionBuilder, FunctionRegistry, TypeCheckResult}
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.{DataTypeMismatch, TypeCheckSuccess}
import org.apache.spark.sql.catalyst.expressions.Cast.{ordinalNumber, toSQLExpr, toSQLId, toSQLType, toSQLValue}
import org.apache.spark.sql.catalyst.expressions.codegen._
import org.apache.spark.sql.catalyst.expressions.codegen.Block._
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.trees.CurrentOrigin.withOrigin
import org.apache.spark.sql.catalyst.trees.TreePattern._
import org.apache.spark.sql.catalyst.util.{DateTimeUtils, LegacyDateFormats, TimeFormatter, TimestampFormatter}
import org.apache.spark.sql.catalyst.util.DateTimeConstants._
import org.apache.spark.sql.catalyst.util.DateTimeUtils._
import org.apache.spark.sql.catalyst.util.LegacyDateFormats.SIMPLE_DATE_FORMAT
import org.apache.spark.sql.errors.{DataTypeErrors, QueryCompilationErrors, QueryExecutionErrors}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.types.StringTypeWithCollation
import org.apache.spark.sql.types._
import org.apache.spark.sql.types.DayTimeIntervalType.DAY
import org.apache.spark.unsafe.types.{CalendarInterval, TimestampNanosVal, UTF8String}

/**
 * Common base class for time zone aware expressions.
 */
trait TimeZoneAwareExpression extends Expression {
  /** The expression is only resolved when the time zone has been set. */
  override lazy val resolved: Boolean =
    childrenResolved && checkInputDataTypes().isSuccess && timeZoneId.isDefined

  final override val nodePatterns: Seq[TreePattern] =
    Seq(TIME_ZONE_AWARE_EXPRESSION) ++ nodePatternsInternal()

  // Subclasses can override this function to provide more TreePatterns.
  def nodePatternsInternal(): Seq[TreePattern] = Seq()

  /** the timezone ID to be used to evaluate value. */
  def timeZoneId: Option[String]

  /** Returns a copy of this expression with the specified timeZoneId. */
  def withTimeZone(timeZoneId: String): TimeZoneAwareExpression

  @transient lazy val zoneId: ZoneId = DateTimeUtils.getZoneId(timeZoneId.get)

  def zoneIdForType(dataType: DataType): ZoneId = dataType match {
    // The TIMESTAMP_NTZ family carries wall-clock fields, so it is evaluated in UTC.
    case _: TimestampNTZType | _: TimestampNTZNanosType => java.time.ZoneOffset.UTC
    case _ => zoneId
  }
}

private[catalyst] object TimeZoneAwareExpression {
  def convertExpressionToUnit(e: Expression, source: String): String = e match {
    case StringLiteral(unit) => unit
    case _ => throw QueryExecutionErrors.invalidDatetimeUnitError(source, e.sql)
  }
}

trait TimestampFormatterHelper extends TimeZoneAwareExpression {

  protected def formatString: Expression

  protected def isParsing: Boolean

  // Whether the timestamp formatter is for TimestampNTZType.
  // If yes, the formatter is always `Iso8601TimestampFormatter`.
  protected def forTimestampNTZ: Boolean = false

  @transient final protected lazy val formatterOption: Option[TimestampFormatter] =
    ExprUtils.tryEvalFoldable(formatString).flatMap(Option(_))
      .map(fmt => getFormatter(fmt.toString))

  final protected def getFormatter(fmt: String): TimestampFormatter = {
    TimestampFormatter(
      format = fmt,
      zoneId = zoneId,
      legacyFormat = SIMPLE_DATE_FORMAT,
      isParsing = isParsing,
      forTimestampNTZ = forTimestampNTZ)
  }
}

@ExpressionDescription(
  usage = "_FUNC_() - Returns the current session local timezone.",
  examples = """
    Examples:
      > SELECT _FUNC_();
       Asia/Shanghai
  """,
  group = "datetime_funcs",
  since = "3.1.0")
case class CurrentTimeZone()
  extends LeafExpression
  with DefaultStringProducingExpression
  with Unevaluable {
  override def nullable: Boolean = false
  override def prettyName: String = "current_timezone"
  final override val nodePatterns: Seq[TreePattern] = Seq(CURRENT_LIKE)
}

/**
 * Returns the current date at the start of query evaluation.
 * There is no code generation since this expression should get constant folded by the optimizer.
 */
// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_() - Returns the current date at the start of query evaluation. All calls of current_date within the same query return the same value.

    _FUNC_ - Returns the current date at the start of query evaluation.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_();
       2020-04-25
      > SELECT _FUNC_;
       2020-04-25
  """,
  note = """
    The syntax without braces has been supported since 2.0.1.
  """,
  group = "datetime_funcs",
  since = "1.5.0")
// scalastyle:on line.size.limit
case class CurrentDate(timeZoneId: Option[String] = None)
  extends LeafExpression with TimeZoneAwareExpression with CodegenFallback {
  def this() = this(None)
  override def foldable: Boolean = true
  override def nullable: Boolean = false
  override def dataType: DataType = DateType
  final override def nodePatternsInternal(): Seq[TreePattern] = Seq(CURRENT_LIKE)
  override def withTimeZone(timeZoneId: String): TimeZoneAwareExpression =
    copy(timeZoneId = Option(timeZoneId))

  override def prettyName: String = "current_date"

  override def eval(input: InternalRow): Any = currentDate(zoneId)
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_() - Returns the current date at the start of query evaluation. All calls of curdate within the same query return the same value.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_();
       2022-09-06
  """,
  group = "datetime_funcs",
  since = "3.4.0")
// scalastyle:on line.size.limit
object CurDateExpressionBuilder extends ExpressionBuilder {
  override def build(funcName: String, expressions: Seq[Expression]): Expression = {
    if (expressions.isEmpty) {
      CurrentDate()
    } else {
      throw QueryCompilationErrors.wrongNumArgsError(
        funcName, Seq(0), expressions.length)
    }
  }
}

abstract class CurrentTimestampLike() extends LeafExpression with CodegenFallback {
  override def foldable: Boolean = true
  override def nullable: Boolean = false
  override def dataType: DataType = TimestampType
  override def eval(input: InternalRow): Any = instantToMicros(java.time.Instant.now())
  final override val nodePatterns: Seq[TreePattern] = Seq(CURRENT_LIKE)
}

/**
 * Returns the current timestamp at the start of query evaluation. The no-argument micro form
 * registered as `current_timestamp` / `now`; see [[CurrentTimestampExpressionBuilder]] for the
 * `current_timestamp(precision)` / `now(precision)` variants.
 * There is no code generation since this expression should get constant folded by the optimizer.
 */
case class CurrentTimestamp() extends CurrentTimestampLike {
  override def prettyName: String = "current_timestamp"
}

case class Now() extends CurrentTimestampLike {
  override def prettyName: String = "now"
}

/**
 * Returns the current timestamp without time zone at the start of query evaluation. The
 * no-argument micro form registered as `localtimestamp`; see
 * [[LocalTimestampExpressionBuilder]] for the `localtimestamp(precision)` variant.
 * There is no code generation since this expression should get constant folded by the optimizer.
 */
case class LocalTimestamp(timeZoneId: Option[String] = None) extends LeafExpression
  with TimeZoneAwareExpression with CodegenFallback {
  def this() = this(None)
  override def foldable: Boolean = true
  override def nullable: Boolean = false
  override def dataType: DataType = TimestampNTZType
  final override def nodePatternsInternal(): Seq[TreePattern] = Seq(CURRENT_LIKE)
  override def withTimeZone(timeZoneId: String): TimeZoneAwareExpression =
    copy(timeZoneId = Option(timeZoneId))
  override def eval(input: InternalRow): Any = localDateTimeToMicros(LocalDateTime.now(zoneId))
  override def prettyName: String = "localtimestamp"
}

/**
 * Returns the current timestamp with local time zone at the start of query evaluation, as a
 * nanosecond-precision `TIMESTAMP_LTZ(precision)` (`precision` in `[7, 9]`). This is the
 * nanosecond counterpart of [[CurrentTimestamp]] / [[Now]] and is produced by
 * [[CurrentTimestampExpressionBuilder]] when `current_timestamp(p)` / `now(p)` is called with a
 * nanosecond precision. Like the microsecond current-timestamp expressions it is foldable and
 * gets constant folded by [[org.apache.spark.sql.catalyst.optimizer.ComputeCurrentTime]]; there
 * is no code generation.
 */
case class CurrentTimestampNanos(precision: Int) extends CurrentTimestampLike {
  override def dataType: DataType = TimestampLTZNanosType(precision)
  override def eval(input: InternalRow): Any =
    instantToTimestampNanos(java.time.Instant.now(), precision)
  override def prettyName: String = "current_timestamp"
}

/**
 * Returns the current timestamp without time zone at the start of query evaluation, as a
 * nanosecond-precision `TIMESTAMP_NTZ(precision)` (`precision` in `[7, 9]`). This is the
 * nanosecond counterpart of [[LocalTimestamp]] and is produced by
 * [[LocalTimestampExpressionBuilder]] when `localtimestamp(p)` is called with a nanosecond
 * precision. Like [[LocalTimestamp]] it is time-zone aware (the session time zone determines the
 * wall-clock value), foldable, and gets constant folded by
 * [[org.apache.spark.sql.catalyst.optimizer.ComputeCurrentTime]]; there is no code generation.
 */
case class LocalTimestampNanos(precision: Int, timeZoneId: Option[String] = None)
  extends LeafExpression with TimeZoneAwareExpression with CodegenFallback {
  def this(precision: Int) = this(precision, None)
  override def foldable: Boolean = true
  override def nullable: Boolean = false
  override def dataType: DataType = TimestampNTZNanosType(precision)
  final override def nodePatternsInternal(): Seq[TreePattern] = Seq(CURRENT_LIKE)
  override def withTimeZone(timeZoneId: String): TimeZoneAwareExpression =
    copy(timeZoneId = Option(timeZoneId))
  override def eval(input: InternalRow): Any =
    localDateTimeToTimestampNanos(LocalDateTime.now(zoneId), precision)
  override def prettyName: String = "localtimestamp"
}

/**
 * Shared precision handling for the `current_timestamp(p)` / `now(p)` / `localtimestamp(p)` and
 * `to_timestamp*(str, fmt, p)` expression builders.
 */
private[expressions] object CurrentTimestampPrecision {
  /**
   * Validates the foldable integer precision argument `p` of a timestamp function and
   * returns it. `p == 6` selects the historical microsecond type; `p` in `[7, 9]` selects the
   * nanosecond type (which requires `spark.sql.timestampNanosTypes.enabled`). Any other value is
   * rejected with `INVALID_TIMESTAMP_PRECISION`. The `typeName` (`TIMESTAMP_LTZ` / `TIMESTAMP_NTZ`)
   * is used in the precision / feature-flag error messages, matching the `TIMESTAMP(p)` type
   * parser. `paramIndex` is the 1-based position of the argument, used in type errors.
   */
  def validate(
      funcName: String,
      precision: Expression,
      typeName: String,
      paramIndex: Int = 1): Int = {
    if (!precision.foldable) {
      throw QueryCompilationErrors.nonFoldableArgumentError(
        funcName, "precision", precision.dataType)
    }
    if (!precision.dataType.isInstanceOf[IntegralType]) {
      throw QueryCompilationErrors.unexpectedInputDataTypeError(
        funcName, paramIndex, IntegerType, precision)
    }
    val value = precision.eval()
    if (value == null) {
      throw QueryCompilationErrors.unexpectedNullError("precision", precision)
    }
    // Range-check the long value so a BIGINT precision can't wrap into range.
    val p = value.asInstanceOf[Number].longValue()
    // Reject out-of-range precisions before the feature-flag check so the error is always
    // INVALID_TIMESTAMP_PRECISION, not FEATURE_NOT_ENABLED (mirrors the TIMESTAMP(p) type parser).
    if (p != 6 &&
      (p < TimestampLTZNanosType.MIN_PRECISION || p > TimestampLTZNanosType.MAX_PRECISION)) {
      throw DataTypeErrors.invalidTimestampPrecisionError(p.toString, typeName)
    }
    if (p != 6) {
      DataTypeErrors.checkTimestampNanosTypesEnabled()
    }
    p.toInt
  }
}

/**
 * Builds `current_timestamp` / `now`. The no-argument form keeps the historical microsecond
 * `TIMESTAMP` type ([[CurrentTimestamp]] / [[Now]]); the single-argument form accepts a foldable
 * integer precision `p`, returning the microsecond `TIMESTAMP` for `p == 6` and a nanosecond
 * `TIMESTAMP_LTZ(p)` for `p` in `[7, 9]` (gated behind `spark.sql.timestampNanosTypes.enabled`).
 * The precision handling mirrors the `TIMESTAMP_LTZ(p)` type parser and `current_time(p)`.
 *
 * `now` is registered through the separate [[NowExpressionBuilder]] so it can document its own
 * examples (`now` has no braceless form, unlike the `current_timestamp` keyword), but delegates
 * its build logic here.
 */
// scalastyle:off line.size.limit line.contains.tab
@ExpressionDescription(
  usage = """
    _FUNC_() - Returns the current timestamp at the start of query evaluation. All calls of current_timestamp within the same query return the same value.

    _FUNC_ - Returns the current timestamp at the start of query evaluation.

    _FUNC_(precision) - Returns the current timestamp at the start of query evaluation, with the given fractional-seconds precision. A precision in [7, 9] returns a nanosecond-precision TIMESTAMP_LTZ(precision) and requires spark.sql.timestampNanosTypes.enabled to be true; precision 6 returns the standard microsecond TIMESTAMP.
  """,
  arguments = """
    Arguments:
      * precision - An optional integer literal. Either 6 (the microsecond TIMESTAMP default) or a
                    value in [7, 9] selecting a nanosecond-precision TIMESTAMP_LTZ(precision).
  """,
  examples = """
    Examples:
      > SELECT _FUNC_();
       2020-04-25 15:49:11.914
      > SELECT _FUNC_;
       2020-04-25 15:49:11.914
      > SET spark.sql.timestampNanosTypes.enabled=true;
      spark.sql.timestampNanosTypes.enabled	true
      > SELECT _FUNC_(9);
       2020-04-25 15:49:11.914120463
  """,
  note = """
    The syntax without braces has been supported since 2.0.1.
  """,
  group = "datetime_funcs",
  since = "1.5.0")
// scalastyle:on line.size.limit line.contains.tab
object CurrentTimestampExpressionBuilder extends ExpressionBuilder {
  override def build(funcName: String, expressions: Seq[Expression]): Expression = {
    expressions.length match {
      case 0 =>
        // Preserve the exact historical expression so `now` still maps to `Now` and rendering /
        // pattern matching are unchanged.
        if (funcName.equalsIgnoreCase("now")) Now() else CurrentTimestamp()
      case 1 =>
        val p = CurrentTimestampPrecision.validate(funcName, expressions.head, "TIMESTAMP_LTZ")
        if (p == 6) {
          if (funcName.equalsIgnoreCase("now")) Now() else CurrentTimestamp()
        } else {
          CurrentTimestampNanos(p)
        }
      case n =>
        throw QueryCompilationErrors.wrongNumArgsError(funcName, Seq(0, 1), n)
    }
  }
}

/**
 * Builds `now` / `now(precision)`. Shares [[CurrentTimestampExpressionBuilder]]'s build logic but
 * carries its own `@ExpressionDescription`: `now` is a regular function with no braceless form,
 * so its examples must not include the `SELECT now` case that the `current_timestamp` keyword
 * documents.
 */
// scalastyle:off line.size.limit line.contains.tab
@ExpressionDescription(
  usage = """
    _FUNC_() - Returns the current timestamp at the start of query evaluation. All calls of now within the same query return the same value.

    _FUNC_(precision) - Returns the current timestamp at the start of query evaluation, with the given fractional-seconds precision. A precision in [7, 9] returns a nanosecond-precision TIMESTAMP_LTZ(precision) and requires spark.sql.timestampNanosTypes.enabled to be true; precision 6 returns the standard microsecond TIMESTAMP.
  """,
  arguments = """
    Arguments:
      * precision - An optional integer literal. Either 6 (the microsecond TIMESTAMP default) or a
                    value in [7, 9] selecting a nanosecond-precision TIMESTAMP_LTZ(precision).
  """,
  examples = """
    Examples:
      > SELECT _FUNC_();
       2020-04-25 15:49:11.914
      > SET spark.sql.timestampNanosTypes.enabled=true;
      spark.sql.timestampNanosTypes.enabled	true
      > SELECT _FUNC_(9);
       2020-04-25 15:49:11.914120463
  """,
  group = "datetime_funcs",
  since = "1.6.0")
// scalastyle:on line.size.limit line.contains.tab
object NowExpressionBuilder extends ExpressionBuilder {
  override def build(funcName: String, expressions: Seq[Expression]): Expression =
    CurrentTimestampExpressionBuilder.build(funcName, expressions)
}

/**
 * Builds `localtimestamp`. The no-argument form keeps the historical microsecond `TIMESTAMP_NTZ`
 * type ([[LocalTimestamp]]); the single-argument form accepts a foldable integer precision `p`,
 * returning the microsecond `TIMESTAMP_NTZ` for `p == 6` and a nanosecond `TIMESTAMP_NTZ(p)` for
 * `p` in `[7, 9]` (gated behind `spark.sql.timestampNanosTypes.enabled`). The precision handling
 * mirrors the `TIMESTAMP_NTZ(p)` type parser and `current_time(p)`.
 */
// scalastyle:off line.size.limit line.contains.tab
@ExpressionDescription(
  usage = """
    _FUNC_() - Returns the current timestamp without time zone at the start of query evaluation. All calls of localtimestamp within the same query return the same value.

    _FUNC_ - Returns the current local date-time at the session time zone at the start of query evaluation.

    _FUNC_(precision) - Returns the current local date-time with the given fractional-seconds precision. A precision in [7, 9] returns a nanosecond-precision TIMESTAMP_NTZ(precision) and requires spark.sql.timestampNanosTypes.enabled to be true; precision 6 returns the standard microsecond TIMESTAMP_NTZ.
  """,
  arguments = """
    Arguments:
      * precision - An optional integer literal. Either 6 (the microsecond TIMESTAMP_NTZ default)
                    or a value in [7, 9] selecting a nanosecond-precision TIMESTAMP_NTZ(precision).
  """,
  examples = """
    Examples:
      > SELECT _FUNC_();
       2020-04-25 15:49:11.914
      > SET spark.sql.timestampNanosTypes.enabled=true;
      spark.sql.timestampNanosTypes.enabled	true
      > SELECT _FUNC_(9);
       2020-04-25 15:49:11.914120463
  """,
  group = "datetime_funcs",
  since = "3.4.0")
// scalastyle:on line.size.limit line.contains.tab
object LocalTimestampExpressionBuilder extends ExpressionBuilder {
  override def build(funcName: String, expressions: Seq[Expression]): Expression = {
    expressions.length match {
      case 0 => LocalTimestamp()
      case 1 =>
        val p = CurrentTimestampPrecision.validate(funcName, expressions.head, "TIMESTAMP_NTZ")
        if (p == 6) LocalTimestamp() else LocalTimestampNanos(p)
      case n =>
        throw QueryCompilationErrors.wrongNumArgsError(funcName, Seq(0, 1), n)
    }
  }
}

/**
 * Expression representing the current batch time, which is used by StreamExecution to
 * 1. prevent optimizer from pushing this expression below a stateful operator
 * 2. allow IncrementalExecution to substitute this expression with a Literal(timestamp)
 *
 * There is no code generation since this expression should be replaced with a literal.
 */
case class CurrentBatchTimestamp(
    timestampMs: Long,
    dataType: DataType,
    timeZoneId: Option[String] = None)
  extends LeafExpression with TimeZoneAwareExpression with Nondeterministic with CodegenFallback {

  def this(timestampMs: Long, dataType: DataType) = this(timestampMs, dataType, None)

  override def nullable: Boolean = false

  override def withTimeZone(timeZoneId: String): TimeZoneAwareExpression =
    copy(timeZoneId = Option(timeZoneId))

  final override def nodePatternsInternal(): Seq[TreePattern] = Seq(CURRENT_LIKE)

  override def prettyName: String = "current_batch_timestamp"

  override protected def initializeInternal(partitionIndex: Int): Unit = {}

  /**
   * Need to return literal value in order to support compile time expression evaluation
   * e.g., select(current_date())
   */
  override protected def evalInternal(input: InternalRow): Any = toLiteral.value

  def toLiteral: Literal = {
    val timestampUs = millisToMicros(timestampMs)
    dataType match {
      case _: TimestampType => Literal(timestampUs, TimestampType)
      case _: TimestampNTZType =>
        Literal(convertTz(timestampUs, ZoneOffset.UTC, zoneId), TimestampNTZType)
      // The batch timestamp is millisecond resolution, so nanos-within-micro is always 0.
      // TIMESTAMP_LTZ is instant-based (zone-independent); TIMESTAMP_NTZ takes the wall clock
      // in the session zone, mirroring the micro TimestampNTZType branch above.
      case ltz: TimestampLTZNanosType =>
        Literal(TimestampNanosVal.fromParts(timestampUs, 0), ltz)
      case ntz: TimestampNTZNanosType =>
        Literal(
          TimestampNanosVal.fromParts(convertTz(timestampUs, ZoneOffset.UTC, zoneId), 0), ntz)
      case _: DateType => Literal(microsToDays(timestampUs, zoneId), DateType)
    }
  }
}

/**
 * A date arithmetic expression that raises its overflow error in every evaluation mode, so it has
 * a query context in every mode. With ANSI mode off, `d + 1` and `d1 - d2` are first analyzed
 * into an `Add` and a `Subtract`, which have no query context as they cannot fail, and the
 * expression that replaces them keeps its own, as `SupportQueryContext.copyTagsFrom` copies only
 * a context with an origin.
 */
trait DateArithmeticQueryContext extends SupportQueryContext {
  override def initQueryContext(): Option[QueryContext] = Some(origin.context)
}

/**
 * Adds a number of days to startdate.
 */
@ExpressionDescription(
  usage = """_FUNC_(start_date, num_days) - Returns the date that is `num_days` after `start_date`.
      If the result is earlier than the minimum DATE `-5877641-06-23` or later than the maximum
      DATE `+5881580-07-11`, the function fails with `DATETIME_OVERFLOW` regardless of
      `spark.sql.ansi.enabled`.
      """,
  arguments = """
    Arguments:
      * start_date - The starting date.
        An expression that evaluates to a date.
      * num_days - The number of days to add to the start date.
        An expression that evaluates to an integer, short, or byte.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('2016-07-30', 1);
       2016-07-31
  """,
  group = "datetime_funcs",
  since = "1.5.0")
case class DateAdd(startDate: Expression, days: Expression, nullOnError: Boolean = false)
  extends NullOnErrorBinaryExpression with ExpectsInputTypes with DateArithmeticQueryContext {
  override def nullIntolerant: Boolean = true

  def this(startDate: Expression, days: Expression) = this(startDate, days, false)

  override def left: Expression = startDate
  override def right: Expression = days
  override def contextIndependentFoldable: Boolean = children.forall(_.contextIndependentFoldable)

  override def inputTypes: Seq[AbstractDataType] =
    Seq(DateType, TypeCollection(IntegerType, ShortType, ByteType))

  override def dataType: DataType = DateType

  override def nullSafeEval(start: Any, d: Any): Any = {
    DateTimeUtils.dateAddDays(
      start.asInstanceOf[Int], d.asInstanceOf[Number].intValue(), getContextOrNull())
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val dtu = DateTimeUtils.getClass.getName.stripSuffix("$")
    val errorContext = getContextOrNullCode(ctx)
    defineCodeGen(ctx, ev, (sd, d) => s"$dtu.dateAddDays($sd, $d, $errorContext)")
  }

  override def prettyName: String = "date_add"

  override protected def stringArgs: Iterator[Any] = Iterator(startDate, days)

  override protected def withNewChildrenInternal(
    newLeft: Expression, newRight: Expression): DateAdd = copy(startDate = newLeft, days = newRight)
}

/**
 * Subtracts a number of days to startdate.
 */
@ExpressionDescription(
  usage = """_FUNC_(start_date, num_days) - Returns the date that is `num_days` before `start_date`.
      If the result is earlier than the minimum DATE `-5877641-06-23` or later than the maximum
      DATE `+5881580-07-11`, the function fails with `DATETIME_OVERFLOW` regardless of
      `spark.sql.ansi.enabled`.
      """,
  arguments = """
    Arguments:
      * start_date - The starting date.
        An expression that evaluates to a date.
      * num_days - The number of days to subtract from the start date.
        An expression that evaluates to an integer, short, or byte.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('2016-07-30', 1);
       2016-07-29
  """,
  group = "datetime_funcs",
  since = "1.5.0")
case class DateSub(startDate: Expression, days: Expression, nullOnError: Boolean = false)
  extends NullOnErrorBinaryExpression with ExpectsInputTypes with DateArithmeticQueryContext {
  override def nullIntolerant: Boolean = true

  def this(startDate: Expression, days: Expression) = this(startDate, days, false)

  override def left: Expression = startDate
  override def right: Expression = days
  override def contextIndependentFoldable: Boolean = children.forall(_.contextIndependentFoldable)

  override def inputTypes: Seq[AbstractDataType] =
    Seq(DateType, TypeCollection(IntegerType, ShortType, ByteType))

  override def dataType: DataType = DateType

  override def nullSafeEval(start: Any, d: Any): Any = {
    DateTimeUtils.dateSubtractDays(
      start.asInstanceOf[Int], d.asInstanceOf[Number].intValue(), getContextOrNull())
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val dtu = DateTimeUtils.getClass.getName.stripSuffix("$")
    val errorContext = getContextOrNullCode(ctx)
    defineCodeGen(ctx, ev, (sd, d) => s"$dtu.dateSubtractDays($sd, $d, $errorContext)")
  }

  override def prettyName: String = "date_sub"

  override protected def stringArgs: Iterator[Any] = Iterator(startDate, days)

  override protected def withNewChildrenInternal(
    newLeft: Expression, newRight: Expression): DateSub = copy(startDate = newLeft, days = newRight)
}

trait GetTimeField extends UnaryExpression
  with TimeZoneAwareExpression with ImplicitCastInputTypes {
  override def nullIntolerant: Boolean = true
  val func: (Long, ZoneId) => Any
  val funcName: String

  @transient protected lazy val zoneIdInEval: ZoneId = zoneIdForType(child.dataType)

  override def inputTypes: Seq[AbstractDataType] = Seq(AnyTimestampType)

  override def dataType: DataType = IntegerType

  override protected def nullSafeEval(timestamp: Any): Any = {
    func(timestamp.asInstanceOf[Long], zoneIdInEval)
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val zid = ctx.addReferenceObj("zoneId", zoneIdInEval, classOf[ZoneId].getName)
    val dtu = DateTimeUtils.getClass.getName.stripSuffix("$")
    defineCodeGen(ctx, ev, c => s"$dtu.$funcName($c, $zid)")
  }
}

case class Hour(child: Expression, timeZoneId: Option[String] = None)
  extends GetTimeField with NoThrow {
  def this(child: Expression) = this(child, None)
  override def withTimeZone(timeZoneId: String): Hour = copy(timeZoneId = Option(timeZoneId))
  override val func = DateTimeUtils.getHours
  override val funcName = "getHours"
  override protected def withNewChildInternal(newChild: Expression): Hour = copy(child = newChild)
}

@ExpressionDescription(
  usage = "_FUNC_(timestamp) - Returns the minute component of the string/timestamp.",
  examples = """
    Examples:
      > SELECT _FUNC_('2009-07-30 12:58:59');
       58
  """,
  group = "datetime_funcs",
  since = "1.5.0")
case class Minute(child: Expression, timeZoneId: Option[String] = None)
  extends GetTimeField with NoThrow {
  def this(child: Expression) = this(child, None)
  override def withTimeZone(timeZoneId: String): Minute = copy(timeZoneId = Option(timeZoneId))
  override val func = DateTimeUtils.getMinutes
  override val funcName = "getMinutes"
  override protected def withNewChildInternal(newChild: Expression): Minute = copy(child = newChild)
}

@ExpressionDescription(
  usage = """
    _FUNC_(timestamp) - Returns the second component of the string/timestamp as an integer,
    discarding fractional seconds.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('2009-07-30 12:58:59');
       59
  """,
  group = "datetime_funcs",
  since = "1.5.0")
case class Second(child: Expression, timeZoneId: Option[String] = None)
  extends GetTimeField with NoThrow {
  def this(child: Expression) = this(child, None)
  override def withTimeZone(timeZoneId: String): Second = copy(timeZoneId = Option(timeZoneId))
  override val func = DateTimeUtils.getSeconds
  override val funcName = "getSeconds"
  override protected def withNewChildInternal(newChild: Expression): Second =
    copy(child = newChild)
}

case class SecondWithFraction(child: Expression, timeZoneId: Option[String] = None)
  extends GetTimeField with NoThrow {
  def this(child: Expression) = this(child, None)
  // 2 digits for seconds, and 6 digits for the fractional part with microsecond precision.
  override def dataType: DataType = DecimalType(8, 6)
  override def withTimeZone(timeZoneId: String): SecondWithFraction =
    copy(timeZoneId = Option(timeZoneId))
  override val func = DateTimeUtils.getSecondsWithFraction
  override val funcName = "getSecondsWithFraction"
  override protected def withNewChildInternal(newChild: Expression): SecondWithFraction =
    copy(child = newChild)
}

/**
 * Returns the second component with the fractional part of a nanosecond-precision timestamp
 * (`TIMESTAMP_NTZ(p)` / `TIMESTAMP_LTZ(p)`, `p` in `[7, 9]`) as `DECIMAL(11, 9)`.
 *
 * This is the nanosecond counterpart of [[SecondWithFraction]] on the
 * `EXTRACT(SECOND FROM ...)` / `date_part('SECOND', ...)` path. Unlike the integer time-of-day
 * fields, the result depends on the sub-microsecond digits, so the input is not cast down to
 * microseconds. The scale is fixed at the maximum nanosecond precision (`DECIMAL(11, 9)`): digits
 * below the type's precision `p` are always zero because values are floored to `p` at the type
 * boundary. This differs from `EXTRACT(SECOND)` on the TIME type ([[SecondsOfTimeWithFraction]]),
 * which uses a per-precision `DECIMAL(2 + p, p)` scale.
 */
case class SecondWithFractionNanos(child: Expression, timeZoneId: Option[String] = None)
  extends UnaryExpression with TimeZoneAwareExpression {

  def this(child: Expression) = this(child, None)

  override def nullIntolerant: Boolean = true

  // 2 digits for the seconds, and 9 digits for the fractional part with nanosecond precision.
  override def dataType: DataType = DecimalType(11, 9)

  override def checkInputDataTypes(): TypeCheckResult = child.dataType match {
    case _: AnyTimestampNanoType => TypeCheckSuccess
    case _ =>
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(0),
          "requiredType" ->
            Seq(TimestampNTZNanosType(), TimestampLTZNanosType()).map(toSQLType).mkString(" or "),
          "inputSql" -> toSQLExpr(child),
          "inputType" -> toSQLType(child.dataType)))
  }

  override def withTimeZone(timeZoneId: String): SecondWithFractionNanos =
    copy(timeZoneId = Option(timeZoneId))

  // TIMESTAMP_NTZ(p) extracts the wall-clock fields, so it is evaluated in UTC;
  // TIMESTAMP_LTZ(p) uses the session time zone.
  @transient private lazy val zoneIdInEval: ZoneId = zoneIdForType(child.dataType)

  override protected def nullSafeEval(timestamp: Any): Any = {
    DateTimeUtils.getSecondsWithFractionNanos(
      timestamp.asInstanceOf[TimestampNanosVal], zoneIdInEval)
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val zid = ctx.addReferenceObj("zoneId", zoneIdInEval, classOf[ZoneId].getName)
    val dtu = DateTimeUtils.getClass.getName.stripSuffix("$")
    defineCodeGen(ctx, ev, c => s"$dtu.getSecondsWithFractionNanos($c, $zid)")
  }

  override protected def withNewChildInternal(newChild: Expression): SecondWithFractionNanos =
    copy(child = newChild)
}

trait GetDateField extends UnaryExpression with ImplicitCastInputTypes {
  override def nullIntolerant: Boolean = true
  val func: Int => Any
  val funcName: String

  override def inputTypes: Seq[AbstractDataType] = Seq(DateType)

  override def dataType: DataType = IntegerType

  override protected def nullSafeEval(date: Any): Any = {
    func(date.asInstanceOf[Int])
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val dtu = DateTimeUtils.getClass.getName.stripSuffix("$")
    defineCodeGen(ctx, ev, c => s"$dtu.$funcName($c)")
  }
}

// scalastyle:off line.contains.tab
@ExpressionDescription(
  usage = "_FUNC_(date) - Returns the day of year of the date/timestamp.",
  arguments = """
    Arguments:
      * date - The date, timestamp or string to extract the day of year from.
        An expression that evaluates to a date, timestamp or string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('2016-04-09');
       100
      > SET spark.sql.timestampNanosTypes.enabled=true;
      spark.sql.timestampNanosTypes.enabled	true
      > SELECT _FUNC_(TIMESTAMP_NTZ '2016-04-09 12:00:00.123456789');
       100
  """,
  group = "datetime_funcs",
  since = "1.5.0")
// scalastyle:on line.contains.tab
case class DayOfYear(child: Expression) extends GetDateField with NoThrow {
  override val func = DateTimeUtils.getDayInYear
  override val funcName = "getDayInYear"
  override protected def withNewChildInternal(newChild: Expression): DayOfYear =
    copy(child = newChild)
}

@ExpressionDescription(
  usage = "_FUNC_(days) - Create date from the number of days since 1970-01-01.",
  arguments = """
    Arguments:
      * days - The number of days since 1970-01-01.
        An expression that evaluates to an integer.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(1);
       1970-01-02
  """,
  group = "datetime_funcs",
  since = "3.1.0")
case class DateFromUnixDate(child: Expression) extends UnaryExpression
  with ImplicitCastInputTypes {
  override def nullIntolerant: Boolean = true

  override def inputTypes: Seq[AbstractDataType] = Seq(IntegerType)

  override def dataType: DataType = DateType

  override def nullSafeEval(input: Any): Any = input.asInstanceOf[Int]

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode =
    defineCodeGen(ctx, ev, c => c)

  override def prettyName: String = "date_from_unix_date"

  override protected def withNewChildInternal(newChild: Expression): DateFromUnixDate =
    copy(child = newChild)
}

@ExpressionDescription(
  usage = "_FUNC_(date) - Returns the number of days since 1970-01-01.",
  arguments = """
    Arguments:
      * date - The date to convert to the number of days since 1970-01-01.
        An expression that evaluates to a date.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(DATE("1970-01-02"));
       1
  """,
  group = "datetime_funcs",
  since = "3.1.0")
case class UnixDate(child: Expression) extends UnaryExpression
  with ExpectsInputTypes {
  override def nullIntolerant: Boolean = true

  override def inputTypes: Seq[AbstractDataType] = Seq(DateType)

  override def dataType: DataType = IntegerType

  override def nullSafeEval(input: Any): Any = input.asInstanceOf[Int]

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode =
    defineCodeGen(ctx, ev, c => c)

  override def prettyName: String = "unix_date"

  override protected def withNewChildInternal(newChild: Expression): UnixDate =
    copy(child = newChild)
}

abstract class IntegralToTimestampBase extends UnaryExpression
  with ExpectsInputTypes {
  override def nullIntolerant: Boolean = true

  protected def upScaleFactor: Long

  protected def inputUnit: String

  override def inputTypes: Seq[AbstractDataType] = Seq(IntegralType)

  override def dataType: DataType = TimestampType

  override def nullSafeEval(input: Any): Any = {
    try {
      Math.multiplyExact(input.asInstanceOf[Number].longValue(), upScaleFactor)
    } catch {
      case _: ArithmeticException =>
        throw QueryExecutionErrors.timestampConstructorOverflowError(
          input, child.dataType, inputUnit)
    }
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    if (upScaleFactor == 1) {
      defineCodeGen(ctx, ev, c => c)
    } else {
      val dataType = ctx.addReferenceObj("dataType", child.dataType, classOf[DataType].getName)
      val errors = QueryExecutionErrors.getClass.getName.stripSuffix("$")
      nullSafeCodeGen(ctx, ev, c =>
        s"""
           |try {
           |  ${ev.value} = java.lang.Math.multiplyExact($c, ${upScaleFactor}L);
           |} catch (java.lang.ArithmeticException e) {
           |  throw $errors.timestampConstructorOverflowError($c, $dataType, "$inputUnit");
           |}
           |""".stripMargin)
    }
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(seconds) - Creates timestamp from the number of seconds (can be fractional) since UTC epoch.",
  arguments = """
    Arguments:
      * seconds - The number of seconds since the UTC epoch.
        An expression that evaluates to a numeric.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(1230219000);
       2008-12-25 07:30:00
      > SELECT _FUNC_(1230219000.123);
       2008-12-25 07:30:00.123
  """,
  group = "datetime_funcs",
  since = "3.1.0")
// scalastyle:on line.size.limit
case class SecondsToTimestamp(child: Expression) extends UnaryExpression
  with ExpectsInputTypes {
  override def nullIntolerant: Boolean = true

  override def inputTypes: Seq[AbstractDataType] = Seq(NumericType)

  override def dataType: DataType = TimestampType

  override def nullable: Boolean = child.dataType match {
    case _: FloatType | _: DoubleType => true
    case _ => child.nullable
  }

  @transient
  private lazy val evalFunc: Any => Any = child.dataType match {
    case _: IntegralType => input =>
      withOverflowError(input) {
        Math.multiplyExact(input.asInstanceOf[Number].longValue(), MICROS_PER_SECOND)
      }
    case _: DecimalType => input =>
      decimalToMicros(input.asInstanceOf[Decimal])
    case _: FloatType => input =>
      val f = input.asInstanceOf[Float]
      if (f.isNaN || f.isInfinite) null else (f.toDouble * MICROS_PER_SECOND).toLong
    case _: DoubleType => input =>
      val d = input.asInstanceOf[Double]
      if (d.isNaN || d.isInfinite) null else (d * MICROS_PER_SECOND).toLong
  }

  private def withOverflowError(input: Any)(f: => Long): Long = {
    try {
      f
    } catch {
      case _: ArithmeticException =>
        throw QueryExecutionErrors.timestampConstructorOverflowError(
          input, child.dataType, "seconds")
    }
  }

  private def decimalToMicros(input: Decimal): Long = {
    val operand = new java.math.BigDecimal(MICROS_PER_SECOND)
    val micros = input.toJavaBigDecimal.multiply(operand)
    try {
      micros.longValueExact()
    } catch {
      case e: ArithmeticException if isOutsideLongRange(micros) =>
        throw QueryExecutionErrors.timestampConstructorOverflowError(
          input, child.dataType, "seconds")
      case e: ArithmeticException =>
        throw e
    }
  }

  private def isOutsideLongRange(value: java.math.BigDecimal): Boolean = {
    value.compareTo(java.math.BigDecimal.valueOf(Long.MinValue)) < 0 ||
      value.compareTo(java.math.BigDecimal.valueOf(Long.MaxValue)) > 0
  }

  override def nullSafeEval(input: Any): Any = evalFunc(input)

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = child.dataType match {
    case _: IntegralType =>
      timestampSecondsCodeGen(ctx, ev) { c =>
        s"${ev.value} = java.lang.Math.multiplyExact($c, ${MICROS_PER_SECOND}L);"
      }
    case _: DecimalType =>
      val operand = s"new java.math.BigDecimal($MICROS_PER_SECOND)"
      val dataType = ctx.addReferenceObj("dataType", child.dataType, classOf[DataType].getName)
      val minLong = ctx.addReferenceObj("minLong",
        java.math.BigDecimal.valueOf(Long.MinValue), classOf[java.math.BigDecimal].getName)
      val maxLong = ctx.addReferenceObj("maxLong",
        java.math.BigDecimal.valueOf(Long.MaxValue), classOf[java.math.BigDecimal].getName)
      val errors = QueryExecutionErrors.getClass.getName.stripSuffix("$")
      nullSafeCodeGen(ctx, ev, c => {
        val micros = ctx.freshName("micros")
        s"""
           |java.math.BigDecimal $micros = $c.toJavaBigDecimal().multiply($operand);
           |try {
           |  ${ev.value} = $micros.longValueExact();
           |} catch (java.lang.ArithmeticException e) {
           |  if ($micros.compareTo($minLong) < 0 || $micros.compareTo($maxLong) > 0) {
           |    throw $errors.timestampConstructorOverflowError($c, $dataType, "seconds");
           |  }
           |  throw e;
           |}
           |""".stripMargin
      })
    case other =>
      val castToDouble = if (other.isInstanceOf[FloatType]) "(double)" else ""
      nullSafeCodeGen(ctx, ev, c => {
        val typeStr = CodeGenerator.boxedType(other)
        s"""
           |if ($typeStr.isNaN($c) || $typeStr.isInfinite($c)) {
           |  ${ev.isNull} = true;
           |} else {
           |  ${ev.value} = (long)($castToDouble$c * $MICROS_PER_SECOND);
           |}
           |""".stripMargin
      })
  }

  private def timestampSecondsCodeGen(
      ctx: CodegenContext,
      ev: ExprCode)(
      convert: String => String): ExprCode = {
    val dataType = ctx.addReferenceObj("dataType", child.dataType, classOf[DataType].getName)
    val errors = QueryExecutionErrors.getClass.getName.stripSuffix("$")
    nullSafeCodeGen(ctx, ev, c =>
      s"""
         |try {
         |  ${convert(c)}
         |} catch (java.lang.ArithmeticException e) {
         |  throw $errors.timestampConstructorOverflowError($c, $dataType, "seconds");
         |}
         |""".stripMargin)
  }

  override def prettyName: String = "timestamp_seconds"

  override protected def withNewChildInternal(newChild: Expression): SecondsToTimestamp =
    copy(child = newChild)
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(milliseconds) - Creates timestamp from the number of milliseconds since UTC epoch.",
  arguments = """
    Arguments:
      * milliseconds - The number of milliseconds since the UTC epoch.
        An expression that evaluates to an integral.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(1230219000123);
       2008-12-25 07:30:00.123
  """,
  group = "datetime_funcs",
  since = "3.1.0")
// scalastyle:on line.size.limit
case class MillisToTimestamp(child: Expression)
  extends IntegralToTimestampBase {

  override def upScaleFactor: Long = MICROS_PER_MILLIS

  override def inputUnit: String = "milliseconds"

  override def prettyName: String = "timestamp_millis"

  override protected def withNewChildInternal(newChild: Expression): MillisToTimestamp =
    copy(child = newChild)
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(microseconds) - Creates timestamp from the number of microseconds since UTC epoch.",
  arguments = """
    Arguments:
      * microseconds - The number of microseconds since the UTC epoch.
        An expression that evaluates to an integral.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(1230219000123123);
       2008-12-25 07:30:00.123123
  """,
  group = "datetime_funcs",
  since = "3.1.0")
// scalastyle:on line.size.limit
case class MicrosToTimestamp(child: Expression)
  extends IntegralToTimestampBase {

  override def upScaleFactor: Long = 1L

  override def inputUnit: String = "microseconds"

  override def prettyName: String = "timestamp_micros"

  override protected def withNewChildInternal(newChild: Expression): MicrosToTimestamp =
    copy(child = newChild)
}

// scalastyle:off line.size.limit line.contains.tab
@ExpressionDescription(
  usage = "_FUNC_(nanoseconds) - Creates timestamp with the local time zone and nanosecond precision (TIMESTAMP_LTZ(9)) from the number of nanoseconds since UTC epoch.",
  arguments = """
    Arguments:
      * nanoseconds - The number of nanoseconds since the UTC epoch.
        An expression that evaluates to an integral or decimal.
  """,
  examples = """
    Examples:
      > SET spark.sql.timestampNanosTypes.enabled=true;
      spark.sql.timestampNanosTypes.enabled	true
      > SELECT _FUNC_(1230219000123456789);
       2008-12-25 07:30:00.123456789
  """,
  group = "datetime_funcs",
  since = "4.3.0")
// scalastyle:on line.size.limit line.contains.tab
case class NanosToTimestamp(child: Expression)
  extends UnaryExpression with ExpectsInputTypes {
  override def nullIntolerant: Boolean = true

  // Accepts an integral or DECIMAL nanosecond count only. DECIMAL is required to span the full
  // [0001, 9999] calendar range: nanos for year 9999 (~2.5e20) overflow a 64-bit BIGINT, the same
  // reason the inverse `unix_nanos` returns DECIMAL(21, 0); an integral argument is widened to
  // BigInteger directly. FLOAT/DOUBLE/STRING are intentionally rejected at analysis rather than
  // implicitly coerced: a fractional or string nanosecond count is not meaningful, and the implicit
  // DECIMAL coercion (FLOAT -> DECIMAL(14, 7), DOUBLE -> DECIMAL(30, 15)) would silently overflow
  // for realistic magnitudes.
  override def inputTypes: Seq[AbstractDataType] = Seq(TypeCollection(IntegralType, DecimalType))

  override def dataType: DataType = TimestampLTZNanosType(9)

  // Maps the integer nanosecond count to the (epochMicros, nanosWithinMicro) pair with floor
  // semantics, so the sub-microsecond remainder is always in [0, 999] (matching the negative-input
  // behavior of `floorDiv`/`floorMod`). When `epochMicros` overflows 64 bits -- i.e. the input is
  // outside the representable timestamp range -- `longValueExact` throws, which is surfaced as a
  // DATETIME_OVERFLOW error.
  //
  // Like the sibling `timestamp_micros`/`timestamp_millis`/`timestamp_seconds` constructors, the
  // result is not validated against the [0001, 9999] calendar range: only the 64-bit `epochMicros`
  // boundary is guarded, so a count whose `epochMicros` still fits in a long but lands past year
  // 9999 (up to the long-micros maximum, ~year 294247) yields an out-of-range value rather than an
  // error. This is intentional, keeping the nanosecond constructor consistent with its micro peers.
  override def nullSafeEval(input: Any): Any = {
    val n = child.dataType match {
      case _: DecimalType =>
        input.asInstanceOf[Decimal].toJavaBigDecimal
          .setScale(0, java.math.RoundingMode.FLOOR).toBigInteger
      case _: IntegralType =>
        BigInteger.valueOf(input.asInstanceOf[Number].longValue())
    }
    val thousand = BigInteger.valueOf(NANOS_PER_MICROS)
    val rem = n.mod(thousand)
    val micros = try {
      n.subtract(rem).divide(thousand).longValueExact()
    } catch {
      case _: ArithmeticException => throw QueryExecutionErrors.timestampNanosOverflowError(n)
    }
    TimestampNanosVal.fromParts(micros, rem.shortValueExact())
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    nullSafeCodeGen(ctx, ev, c => {
      val n = ctx.freshName("nanos")
      val thousand = ctx.freshName("thousand")
      val rem = ctx.freshName("rem")
      val micros = ctx.freshName("micros")
      val toBigInteger = child.dataType match {
        case _: DecimalType =>
          s"$c.toJavaBigDecimal().setScale(0, java.math.RoundingMode.FLOOR).toBigInteger()"
        case _: IntegralType =>
          s"java.math.BigInteger.valueOf((long) $c)"
      }
      val errors = QueryExecutionErrors.getClass.getName.stripSuffix("$")
      s"""
         |java.math.BigInteger $n = $toBigInteger;
         |java.math.BigInteger $thousand = java.math.BigInteger.valueOf(${NANOS_PER_MICROS}L);
         |java.math.BigInteger $rem = $n.mod($thousand);
         |long $micros;
         |try {
         |  $micros = $n.subtract($rem).divide($thousand).longValueExact();
         |} catch (java.lang.ArithmeticException e) {
         |  throw $errors.timestampNanosOverflowError($n);
         |}
         |${ev.value} = org.apache.spark.unsafe.types.TimestampNanosVal.fromParts(
         |  $micros, $rem.shortValueExact());
         |""".stripMargin
    })
  }

  override def prettyName: String = "timestamp_nanos"

  override protected def withNewChildInternal(newChild: Expression): NanosToTimestamp =
    copy(child = newChild)
}

abstract class TimestampToLongBase extends UnaryExpression
  with ExpectsInputTypes {
  override def nullIntolerant: Boolean = true

  protected def scaleFactor: Long

  override def inputTypes: Seq[AbstractDataType] =
    Seq(TypeCollection(AnyTimestampType, AnyTimestampNanoType))

  override def dataType: DataType = LongType

  override def nullSafeEval(input: Any): Any = {
    val micros = input match {
      case v: TimestampNanosVal => v.epochMicros
      case n: Number => n.longValue()
    }
    Math.floorDiv(micros, scaleFactor)
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    // For the nanosecond carrier the child value is a TimestampNanosVal object, so read its
    // epochMicros field; for the microsecond timestamp types it is already a primitive long.
    val toMicros: String => String = child.dataType match {
      case _: AnyTimestampNanoType => c => s"$c.epochMicros"
      case _ => c => c
    }
    if (scaleFactor == 1) {
      defineCodeGen(ctx, ev, c => toMicros(c))
    } else {
      defineCodeGen(ctx, ev, c => s"java.lang.Math.floorDiv(${toMicros(c)}, ${scaleFactor}L)")
    }
  }
}

// scalastyle:off line.size.limit line.contains.tab
@ExpressionDescription(
  usage = "_FUNC_(timestamp) - Returns the number of seconds since 1970-01-01 00:00:00 UTC. Truncates higher levels of precision.",
  arguments = """
    Arguments:
      * timestamp - The timestamp to convert to seconds since the epoch.
        An expression that evaluates to a timestamp.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(TIMESTAMP('1970-01-01 00:00:01Z'));
       1
      > SET spark.sql.timestampNanosTypes.enabled=true;
      spark.sql.timestampNanosTypes.enabled	true
      > SELECT _FUNC_(TIMESTAMP_NTZ '2008-12-25 15:30:00.123456789');
       1230219000
  """,
  group = "datetime_funcs",
  since = "3.1.0")
// scalastyle:on line.size.limit line.contains.tab
case class UnixSeconds(child: Expression) extends TimestampToLongBase {
  override def scaleFactor: Long = MICROS_PER_SECOND

  override def prettyName: String = "unix_seconds"

  override protected def withNewChildInternal(newChild: Expression): UnixSeconds =
    copy(child = newChild)
}

// Internal expression used to get the raw UTC timestamp in pandas API on Spark.
// This is to work around casting timestamp_ntz to long disallowed by ANSI.
case class CastTimestampNTZToLong(child: Expression) extends TimestampToLongBase {
  override def inputTypes: Seq[AbstractDataType] = Seq(TimestampNTZType)

  override def scaleFactor: Long = MICROS_PER_SECOND

  override def prettyName: String = "cast_timestamp_ntz_to_long"

  override protected def withNewChildInternal(newChild: Expression): CastTimestampNTZToLong =
    copy(child = newChild)
}

// scalastyle:off line.size.limit line.contains.tab
@ExpressionDescription(
  usage = "_FUNC_(timestamp) - Returns the number of milliseconds since 1970-01-01 00:00:00 UTC. Truncates higher levels of precision.",
  arguments = """
    Arguments:
      * timestamp - The timestamp to convert to milliseconds since the epoch.
        An expression that evaluates to a timestamp.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(TIMESTAMP('1970-01-01 00:00:01Z'));
       1000
      > SET spark.sql.timestampNanosTypes.enabled=true;
      spark.sql.timestampNanosTypes.enabled	true
      > SELECT _FUNC_(TIMESTAMP_NTZ '2008-12-25 15:30:00.123456789');
       1230219000123
  """,
  group = "datetime_funcs",
  since = "3.1.0")
// scalastyle:on line.size.limit line.contains.tab
case class UnixMillis(child: Expression) extends TimestampToLongBase {
  override def scaleFactor: Long = MICROS_PER_MILLIS

  override def prettyName: String = "unix_millis"

  override protected def withNewChildInternal(newChild: Expression): UnixMillis =
    copy(child = newChild)
}

// scalastyle:off line.size.limit line.contains.tab
@ExpressionDescription(
  usage = "_FUNC_(timestamp) - Returns the number of microseconds since 1970-01-01 00:00:00 UTC. Truncates higher levels of precision.",
  arguments = """
    Arguments:
      * timestamp - The timestamp to convert to microseconds since the epoch.
        An expression that evaluates to a timestamp.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(TIMESTAMP('1970-01-01 00:00:01Z'));
       1000000
      > SET spark.sql.timestampNanosTypes.enabled=true;
      spark.sql.timestampNanosTypes.enabled	true
      > SELECT _FUNC_(TIMESTAMP_NTZ '2008-12-25 15:30:00.123456789');
       1230219000123456
  """,
  group = "datetime_funcs",
  since = "3.1.0")
// scalastyle:on line.size.limit line.contains.tab
case class UnixMicros(child: Expression) extends TimestampToLongBase {
  override def scaleFactor: Long = 1L

  override def prettyName: String = "unix_micros"

  override protected def withNewChildInternal(newChild: Expression): UnixMicros =
    copy(child = newChild)
}

// scalastyle:off line.contains.tab
@ExpressionDescription(
  usage = "_FUNC_(timestamp) - Returns the number of nanoseconds since 1970-01-01 00:00:00 UTC.",
  arguments = """
    Arguments:
      * timestamp - A nanosecond-precision timestamp value (TIMESTAMP_LTZ or TIMESTAMP_NTZ).
  """,
  examples = """
    Examples:
      > SET spark.sql.timestampNanosTypes.enabled=true;
      spark.sql.timestampNanosTypes.enabled	true
      > SELECT _FUNC_(TIMESTAMP_NTZ '2008-12-25 15:30:00.123456789');
       1230219000123456789
  """,
  group = "datetime_funcs",
  since = "4.3.0")
// scalastyle:on line.contains.tab
case class UnixNanos(child: Expression)
  extends UnaryExpression with ExpectsInputTypes {
  override def nullIntolerant: Boolean = true

  // Accepts only the nanosecond-precision timestamp types TIMESTAMP_LTZ(p) / TIMESTAMP_NTZ(p)
  // (p in [7, 9]); support for the microsecond timestamp types is deferred to a follow-up.
  override def inputTypes: Seq[AbstractDataType] = Seq(AnyTimestampNanoType)

  // epochMicros * 1000 overflows a 64-bit BIGINT across the full [0001..9999] calendar range, so
  // the result is a DECIMAL that holds every value in that range (~2.5e20 max). Values beyond
  // ~+/-31,700 years from the epoch exceed 21 digits and raise NUMERIC_VALUE_OUT_OF_RANGE.
  override def dataType: DataType = DecimalType(21, 0)

  override def nullSafeEval(input: Any): Any = {
    val v = input.asInstanceOf[TimestampNanosVal]
    val nanos = BigInteger.valueOf(v.epochMicros)
      .multiply(BigInteger.valueOf(NANOS_PER_MICROS))
      .add(BigInteger.valueOf(v.nanosWithinMicro.toLong))
    Decimal.apply(new java.math.BigDecimal(nanos), 21, 0)
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    nullSafeCodeGen(ctx, ev, c => {
      val bi = ctx.freshName("nanos")
      s"""
         |java.math.BigInteger $bi = java.math.BigInteger.valueOf($c.epochMicros)
         |  .multiply(java.math.BigInteger.valueOf(${NANOS_PER_MICROS}L))
         |  .add(java.math.BigInteger.valueOf($c.nanosWithinMicro));
         |${ev.value} = Decimal.apply(new java.math.BigDecimal($bi), 21, 0);
         |""".stripMargin
    })
  }

  override def prettyName: String = "unix_nanos"

  override protected def withNewChildInternal(newChild: Expression): UnixNanos =
    copy(child = newChild)
}

// scalastyle:off line.contains.tab
@ExpressionDescription(
  usage = "_FUNC_(date) - Returns the year component of the date/timestamp.",
  arguments = """
    Arguments:
      * date - The date, timestamp or string to extract the year from.
        An expression that evaluates to a date, timestamp or string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('2016-07-30');
       2016
      > SET spark.sql.timestampNanosTypes.enabled=true;
      spark.sql.timestampNanosTypes.enabled	true
      > SELECT _FUNC_(TIMESTAMP_NTZ '2016-07-30 12:00:00.123456789');
       2016
  """,
  group = "datetime_funcs",
  since = "1.5.0")
// scalastyle:on line.contains.tab
case class Year(child: Expression) extends GetDateField with NoThrow {
  override val func = DateTimeUtils.getYear
  override val funcName = "getYear"
  override protected def withNewChildInternal(newChild: Expression): Year =
    copy(child = newChild)
}

case class YearOfWeek(child: Expression) extends GetDateField with NoThrow {
  override val func = DateTimeUtils.getWeekBasedYear
  override val funcName = "getWeekBasedYear"
  override protected def withNewChildInternal(newChild: Expression): YearOfWeek =
    copy(child = newChild)
}

// scalastyle:off line.contains.tab
@ExpressionDescription(
  usage = "_FUNC_(date) - Returns the quarter of the year for date, in the range 1 to 4.",
  arguments = """
    Arguments:
      * date - The date, timestamp or string to extract the quarter from.
        An expression that evaluates to a date, timestamp or string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('2016-08-31');
       3
      > SET spark.sql.timestampNanosTypes.enabled=true;
      spark.sql.timestampNanosTypes.enabled	true
      > SELECT _FUNC_(TIMESTAMP_NTZ '2016-08-31 12:00:00.123456789');
       3
  """,
  group = "datetime_funcs",
  since = "1.5.0")
// scalastyle:on line.contains.tab
case class Quarter(child: Expression) extends GetDateField with NoThrow {
  override val func = DateTimeUtils.getQuarter
  override val funcName = "getQuarter"
  override protected def withNewChildInternal(newChild: Expression): Quarter =
    copy(child = newChild)
}

// scalastyle:off line.contains.tab
@ExpressionDescription(
  usage = "_FUNC_(date) - Returns the month component of the date/timestamp.",
  arguments = """
    Arguments:
      * date - The date, timestamp or string to extract the month from.
        An expression that evaluates to a date, timestamp or string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('2016-07-30');
       7
      > SET spark.sql.timestampNanosTypes.enabled=true;
      spark.sql.timestampNanosTypes.enabled	true
      > SELECT _FUNC_(TIMESTAMP_NTZ '2016-07-30 12:00:00.123456789');
       7
  """,
  group = "datetime_funcs",
  since = "1.5.0")
// scalastyle:on line.contains.tab
case class Month(child: Expression) extends GetDateField with NoThrow {
  override val func = DateTimeUtils.getMonth
  override val funcName = "getMonth"
  override protected def withNewChildInternal(newChild: Expression): Month = copy(child = newChild)
}

// scalastyle:off line.contains.tab
@ExpressionDescription(
  usage = "_FUNC_(date) - Returns the day of month of the date/timestamp.",
  arguments = """
    Arguments:
      * date - The date, timestamp or string to extract the day of month from.
        An expression that evaluates to a date, timestamp or string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('2009-07-30');
       30
      > SET spark.sql.timestampNanosTypes.enabled=true;
      spark.sql.timestampNanosTypes.enabled	true
      > SELECT _FUNC_(TIMESTAMP_NTZ '2009-07-30 12:00:00.123456789');
       30
  """,
  group = "datetime_funcs",
  since = "1.5.0")
// scalastyle:on line.contains.tab
case class DayOfMonth(child: Expression) extends GetDateField with NoThrow {
  override val func = DateTimeUtils.getDayOfMonth
  override val funcName = "getDayOfMonth"
  override protected def withNewChildInternal(newChild: Expression): DayOfMonth =
    copy(child = newChild)
}

// scalastyle:off line.size.limit line.contains.tab
@ExpressionDescription(
  usage = "_FUNC_(date) - Returns the day of the week for date/timestamp (1 = Sunday, 2 = Monday, ..., 7 = Saturday).",
  arguments = """
    Arguments:
      * date - The date, timestamp or string to extract the day of the week from.
        An expression that evaluates to a date, timestamp or string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('2009-07-30');
       5
      > SET spark.sql.timestampNanosTypes.enabled=true;
      spark.sql.timestampNanosTypes.enabled	true
      > SELECT _FUNC_(TIMESTAMP_NTZ '2009-07-30 12:00:00.123456789');
       5
  """,
  group = "datetime_funcs",
  since = "2.3.0")
// scalastyle:on line.size.limit line.contains.tab
case class DayOfWeek(child: Expression) extends GetDateField with NoThrow {
  override val func = DateTimeUtils.getDayOfWeek
  override val funcName = "getDayOfWeek"
  override protected def withNewChildInternal(newChild: Expression): DayOfWeek =
    copy(child = newChild)
}

// scalastyle:off line.size.limit line.contains.tab
@ExpressionDescription(
  usage = "_FUNC_(date) - Returns the day of the week for date/timestamp (0 = Monday, 1 = Tuesday, ..., 6 = Sunday).",
  arguments = """
    Arguments:
      * date - The date, timestamp or string to extract the day of the week from.
        An expression that evaluates to a date, timestamp or string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('2009-07-30');
       3
      > SET spark.sql.timestampNanosTypes.enabled=true;
      spark.sql.timestampNanosTypes.enabled	true
      > SELECT _FUNC_(TIMESTAMP_NTZ '2009-07-30 12:00:00.123456789');
       3
  """,
  group = "datetime_funcs",
  since = "2.4.0")
// scalastyle:on line.size.limit line.contains.tab
case class WeekDay(child: Expression) extends GetDateField with NoThrow {
  override val func = DateTimeUtils.getWeekDay
  override val funcName = "getWeekDay"
  override protected def withNewChildInternal(newChild: Expression): WeekDay =
    copy(child = newChild)
}

// scalastyle:off line.size.limit line.contains.tab
@ExpressionDescription(
  usage = "_FUNC_(date) - Returns the week of the year of the given date. A week is considered to start on a Monday and week 1 is the first week with >3 days.",
  arguments = """
    Arguments:
      * date - The date, timestamp or string to extract the week of the year from.
        An expression that evaluates to a date, timestamp or string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('2008-02-20');
       8
      > SET spark.sql.timestampNanosTypes.enabled=true;
      spark.sql.timestampNanosTypes.enabled	true
      > SELECT _FUNC_(TIMESTAMP_NTZ '2008-02-20 12:00:00.123456789');
       8
  """,
  group = "datetime_funcs",
  since = "1.5.0")
// scalastyle:on line.size.limit line.contains.tab
case class WeekOfYear(child: Expression) extends GetDateField with NoThrow {
  override val func = DateTimeUtils.getWeekOfYear
  override val funcName = "getWeekOfYear"
  override protected def withNewChildInternal(newChild: Expression): WeekOfYear =
    copy(child = newChild)
}

// scalastyle:off line.contains.tab
@ExpressionDescription(
  usage = "_FUNC_(date) - Returns the three-letter abbreviated month name from the given date.",
  arguments = """
    Arguments:
      * date - The date, timestamp or string to extract the abbreviated month name from.
        An expression that evaluates to a date, timestamp or string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('2008-02-20');
       Feb
      > SET spark.sql.timestampNanosTypes.enabled=true;
      spark.sql.timestampNanosTypes.enabled	true
      > SELECT _FUNC_(TIMESTAMP_NTZ '2008-02-20 12:00:00.123456789');
       Feb
  """,
  group = "datetime_funcs",
  since = "4.0.0")
// scalastyle:on line.contains.tab
case class MonthName(child: Expression)
  extends GetDateField with DefaultStringProducingExpression with NoThrow {
  override val func = DateTimeUtils.getMonthName
  override val funcName = "getMonthName"
  override protected def withNewChildInternal(newChild: Expression): MonthName =
    copy(child = newChild)
}

// scalastyle:off line.contains.tab
@ExpressionDescription(
  usage = "_FUNC_(date) - Returns the three-letter abbreviated day name from the given date.",
  arguments = """
    Arguments:
      * date - The date, timestamp or string to extract the abbreviated day name from.
        An expression that evaluates to a date, timestamp or string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(DATE('2008-02-20'));
       Wed
      > SET spark.sql.timestampNanosTypes.enabled=true;
      spark.sql.timestampNanosTypes.enabled	true
      > SELECT _FUNC_(TIMESTAMP_NTZ '2008-02-20 12:00:00.123456789');
       Wed
  """,
  group = "datetime_funcs",
  since = "4.0.0")
// scalastyle:on line.contains.tab
case class DayName(child: Expression)
  extends GetDateField with DefaultStringProducingExpression with NoThrow {
  override val func = DateTimeUtils.getDayName
  override val funcName = "getDayName"

  override def inputTypes: Seq[AbstractDataType] = Seq(DateType)
  override protected def withNewChildInternal(newChild: Expression): DayName =
    copy(child = newChild)
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(timestamp, fmt) - Converts `timestamp` to a value of string in the format specified by the date format `fmt`.",
  arguments = """
    Arguments:
      * timestamp - A date, time, timestamp or string to be converted to the given format.
        An expression that evaluates to a timestamp or time.
      * fmt - Date/time format pattern to follow. See <a href="https://spark.apache.org/docs/latest/sql-ref-datetime-pattern.html">Datetime Patterns</a> for valid date
              and time format patterns.
        An expression that evaluates to a string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('2016-04-08', 'y');
       2016
      > SELECT _FUNC_(TIME'14:30:45', 'HH:mm:ss');
       14:30:45
  """,
  group = "datetime_funcs",
  since = "1.5.0")
// scalastyle:on line.size.limit
case class DateFormatClass(left: Expression, right: Expression, timeZoneId: Option[String] = None)
  extends BinaryExpression
  with TimestampFormatterHelper
  with ImplicitCastInputTypes
  with DefaultStringProducingExpression {
  override def nullIntolerant: Boolean = true

  def this(left: Expression, right: Expression) = this(left, right, None)

  override def inputTypes: Seq[AbstractDataType] =
    Seq(TypeCollection(TimestampType, AnyTimeType, AnyTimestampNanoType),
      StringTypeWithCollation(supportsTrimCollation = true))

  override def withTimeZone(timeZoneId: String): TimeZoneAwareExpression =
    copy(timeZoneId = Option(timeZoneId))

  override protected def nullSafeEval(timestamp: Any, format: Any): Any = {
    left.dataType match {
      case _: TimeType =>
        val tf = timeFormatterOption.getOrElse(
          TimeFormatter(format.toString, isParsing = false))
        DateFormatClass.formatTimeWithError(
          tf, timestamp.asInstanceOf[Long], prettyName, format.toString)
      case t: TimestampNTZNanosType =>
        // NTZ is zone-independent: render the UTC-grid wall clock, ignoring the session zone.
        val formatter = formatterOption.getOrElse(getFormatter(format.toString))
        DateFormatClass.formatNanosWithError(
          formatter, timestamp.asInstanceOf[TimestampNanosVal], t.precision,
          isNTZ = true, prettyName, format.toString)
      case t: TimestampLTZNanosType =>
        // LTZ renders in the formatter's session zone.
        val formatter = formatterOption.getOrElse(getFormatter(format.toString))
        DateFormatClass.formatNanosWithError(
          formatter, timestamp.asInstanceOf[TimestampNanosVal], t.precision,
          isNTZ = false, prettyName, format.toString)
      case other: AnyTimestampNanoType =>
        // AnyTimestampNanoType is not sealed; a future subtype would otherwise fall through to
        // the micros branch below and fail with a cryptic ClassCastException. Mirror doGenCode.
        throw SparkException.internalError(s"Unexpected nanosecond timestamp type: $other")
      case _ =>
        val formatter = formatterOption.getOrElse(getFormatter(format.toString))
        UTF8String.fromString(formatter.format(timestamp.asInstanceOf[Long]))
    }
  }

  @transient private lazy val timeFormatterOption: Option[TimeFormatter] =
    if (left.dataType.isInstanceOf[TimeType]) {
      ExprUtils.tryEvalFoldable(right).flatMap(Option(_))
        .map(fmt => TimeFormatter(fmt.toString, isParsing = false))
    } else None

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    left.dataType match {
      case _: TimeType =>
        timeFormatterOption.map { tf =>
          val timeFormatter = ctx.addReferenceObj("timeFormatter", tf)
          val funcName = ctx.addReferenceObj("funcName", prettyName)
          val fmtStr = ctx.addReferenceObj("fmtStr", right.eval().toString)
          defineCodeGen(ctx, ev, (time, _) => {
            s"""|((org.apache.spark.unsafe.types.UTF8String)
                |org.apache.spark.sql.catalyst.expressions
                |.DateFormatClass.formatTimeWithError(
                |$timeFormatter, $time,
                |$funcName, $fmtStr))""".stripMargin.replaceAll("\n", "")
          })
        }.getOrElse {
          val tf = TimeFormatter.getClass.getName.stripSuffix("$")
          val funcName = ctx.addReferenceObj("funcName", prettyName)
          defineCodeGen(ctx, ev, (time, format) => {
            s"""|((org.apache.spark.unsafe.types.UTF8String)
                |org.apache.spark.sql.catalyst.expressions
                |.DateFormatClass.formatTimeWithError(
                |$tf$$.MODULE$$.apply(
                |$format.toString(), false),
                |$time, $funcName,
                |$format.toString()))""".stripMargin.replaceAll("\n", "")
          })
        }
      case t @ (_: TimestampNTZNanosType | _: TimestampLTZNanosType) =>
        // Object carrier: `$timestamp` is the boxed `TimestampNanosVal` reference (no unbox).
        // NTZ renders zone-independently; LTZ renders in the formatter's session zone. Both route
        // through `DateFormatClass.formatNanosWithError`, which maps an invalid pattern (e.g. a
        // zone token over the zone-less NTZ value) to INVALID_PARAMETER_VALUE.PATTERN. Mirrors the
        // TIME branch's `formatTimeWithError`.
        val (isNTZ, precision) = t match {
          case ntz: TimestampNTZNanosType => (true, ntz.precision)
          case ltz: TimestampLTZNanosType => (false, ltz.precision)
          // Compiler exhaustiveness only: `t` is statically DataType, so scalac cannot see that
          // the outer case restricts it to the two concrete types. A genuine future subtype is
          // caught by the outer `case other: AnyTimestampNanoType` guard before reaching here.
          case other => throw SparkException.internalError(
            s"Unexpected nanosecond timestamp type: $other")
        }
        val dfc = DateFormatClass.getClass.getName.stripSuffix("$")
        val funcName = ctx.addReferenceObj("funcName", prettyName)
        formatterOption.map { tf =>
          val timestampFormatter = ctx.addReferenceObj("timestampFormatter", tf)
          val fmtStr = ctx.addReferenceObj("fmtStr", right.eval().toString)
          defineCodeGen(ctx, ev, (timestamp, _) => {
            s"""$dfc.formatNanosWithError(
                |  $timestampFormatter, $timestamp, $precision, $isNTZ, $funcName, $fmtStr)"""
              .stripMargin
          })
        }.getOrElse {
          val tf = TimestampFormatter.getClass.getName.stripSuffix("$")
          val ldf = LegacyDateFormats.getClass.getName.stripSuffix("$")
          val zid = ctx.addReferenceObj("zoneId", zoneId, classOf[ZoneId].getName)
          defineCodeGen(ctx, ev, (timestamp, format) => {
            s"""|$dfc.formatNanosWithError(
                |  $tf$$.MODULE$$.apply(
                |    $format.toString(),
                |    $zid,
                |    $ldf$$.MODULE$$.SIMPLE_DATE_FORMAT(),
                |    false),
                |  $timestamp, $precision, $isNTZ, $funcName, $format.toString())""".stripMargin
          })
        }
      case other: AnyTimestampNanoType =>
        // AnyTimestampNanoType is not sealed; a future subtype would otherwise fall through to
        // the micros branch below and emit `format($timestamp)`, treating the boxed
        // TimestampNanosVal as a Long. Mirror nullSafeEval's outer guard.
        throw SparkException.internalError(s"Unexpected nanosecond timestamp type: $other")
      case _ =>
        formatterOption.map { tf =>
          val timestampFormatter = ctx.addReferenceObj("timestampFormatter", tf)
          defineCodeGen(ctx, ev, (timestamp, _) => {
            s"""UTF8String.fromString($timestampFormatter.format($timestamp))"""
          })
        }.getOrElse {
          val tf = TimestampFormatter.getClass.getName.stripSuffix("$")
          val ldf = LegacyDateFormats.getClass.getName.stripSuffix("$")
          val zid = ctx.addReferenceObj("zoneId", zoneId, classOf[ZoneId].getName)
          defineCodeGen(ctx, ev, (timestamp, format) => {
            s"""|UTF8String.fromString($tf$$.MODULE$$.apply(
                |  $format.toString(),
                |  $zid,
                |  $ldf$$.MODULE$$.SIMPLE_DATE_FORMAT(),
                |  false)
                |.format($timestamp))""".stripMargin
          })
        }
    }
  }

  override def prettyName: String = "date_format"

  override protected def formatString: Expression = right

  override protected def isParsing: Boolean = false

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): DateFormatClass =
    copy(left = newLeft, right = newRight)

  final override def nodePatternsInternal(): Seq[TreePattern] = Seq(DATETIME)
}

object DateFormatClass {
  /**
   * Formats a TIME value, mapping an invalid pattern to a Spark error.
   * Used by both eval and codegen.
   */
  def formatTimeWithError(
      tf: TimeFormatter, nanos: Long, funcName: String, pattern: String): UTF8String = {
    try {
      UTF8String.fromString(tf.format(nanos))
    } catch {
      case e: java.time.DateTimeException =>
        throw new SparkRuntimeException(
          errorClass = "INVALID_PARAMETER_VALUE.PATTERN",
          messageParameters = Map(
            "parameter" -> toSQLId("format"),
            "functionName" -> toSQLId(funcName),
            "value" -> toSQLValue(pattern, StringType)),
          cause = e)
    }
  }

  /**
   * Formats a nanosecond-precision timestamp value, mapping an invalid pattern to a Spark error.
   * Used by both eval and codegen. NTZ renders zone-independently (`formatWithoutTimeZoneNanos`);
   * LTZ renders in the formatter's session zone (`formatNanos`). A pattern the value cannot satisfy
   * -- most commonly a zone token (`z`/`Z`/`X`/`O`/`VV`) over the zone-less NTZ value, which raises
   * `java.time.DateTimeException` from the underlying `LocalDateTime.format` -- is surfaced as
   * INVALID_PARAMETER_VALUE.PATTERN, mirroring [[formatTimeWithError]] instead of leaking the raw
   * java.time exception.
   */
  def formatNanosWithError(
      tf: TimestampFormatter,
      v: TimestampNanosVal,
      precision: Int,
      isNTZ: Boolean,
      funcName: String,
      pattern: String): UTF8String = {
    try {
      val formatted =
        if (isNTZ) tf.formatWithoutTimeZoneNanos(v, precision) else tf.formatNanos(v, precision)
      UTF8String.fromString(formatted)
    } catch {
      case e: java.time.DateTimeException =>
        throw new SparkRuntimeException(
          errorClass = "INVALID_PARAMETER_VALUE.PATTERN",
          messageParameters = Map(
            "parameter" -> toSQLId("format"),
            "functionName" -> toSQLId(funcName),
            "value" -> toSQLValue(pattern, StringType)),
          cause = e)
    }
  }
}

/**
 * Converts time string with given pattern.
 * Deterministic version of [[UnixTimestamp]], must have at least one parameter.
 */
// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(timeExp[, fmt]) - Returns the UNIX timestamp of the given time.",
  arguments = """
    Arguments:
      * timeExp - A date/timestamp or string which is returned as a UNIX timestamp.
        An expression that evaluates to a string, date, or timestamp.
      * fmt - Date/time format pattern to follow. Ignored if `timeExp` is not a string.
              Default value is "yyyy-MM-dd HH:mm:ss". See <a href="https://spark.apache.org/docs/latest/sql-ref-datetime-pattern.html">Datetime Patterns</a>
              for valid date and time format patterns.
        An expression that evaluates to a string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('2016-04-08', 'yyyy-MM-dd');
       1460098800
  """,
  group = "datetime_funcs",
  since = "1.6.0")
// scalastyle:on line.size.limit
case class ToUnixTimestamp(
    timeExp: Expression,
    format: Expression,
    timeZoneId: Option[String] = None,
    failOnError: Boolean = SQLConf.get.ansiEnabled)
  extends UnixTime {

  def this(timeExp: Expression, format: Expression) =
    this(timeExp, format, None, SQLConf.get.ansiEnabled)

  override def left: Expression = timeExp
  override def right: Expression = format

  override def withTimeZone(timeZoneId: String): TimeZoneAwareExpression =
    copy(timeZoneId = Option(timeZoneId))

  def this(time: Expression) = {
    this(time, Literal(TimestampFormatter.defaultPattern()))
  }

  override def prettyName: String = "to_unix_timestamp"

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): ToUnixTimestamp =
    copy(timeExp = newLeft, format = newRight)
}

// scalastyle:off line.size.limit
/**
 * Converts time string with given pattern to Unix time stamp (in seconds), returns null if fail.
 * See <a href="https://spark.apache.org/docs/latest/sql-ref-datetime-pattern.html">Datetime Patterns</a>.
 * Note that hive Language Manual says it returns 0 if fail, but in fact it returns null.
 * If the second parameter is missing, use "yyyy-MM-dd HH:mm:ss".
 * If no parameters provided, the first parameter will be current_timestamp.
 * If the first parameter is a Date or Timestamp instead of String, we will ignore the
 * second parameter.
 */
@ExpressionDescription(
  usage = "_FUNC_([timeExp[, fmt]]) - Returns the UNIX timestamp of current or specified time.",
  arguments = """
    Arguments:
      * timeExp - A date/timestamp or string. If not provided, this defaults to current time.
        An expression that evaluates to a string, date, or timestamp.
      * fmt - Date/time format pattern to follow. Ignored if `timeExp` is not a string.
              Default value is "yyyy-MM-dd HH:mm:ss". See <a href="https://spark.apache.org/docs/latest/sql-ref-datetime-pattern.html"> Datetime Patterns</a>
              for valid date and time format patterns.
        An expression that evaluates to a string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_();
       1476884637
      > SELECT _FUNC_('2016-04-08', 'yyyy-MM-dd');
       1460041200
  """,
  group = "datetime_funcs",
  since = "1.5.0")
// scalastyle:on line.size.limit
case class UnixTimestamp(
    timeExp: Expression,
    format: Expression,
    timeZoneId: Option[String] = None,
    failOnError: Boolean = SQLConf.get.ansiEnabled)
  extends UnixTime {

  def this(timeExp: Expression, format: Expression) =
    this(timeExp, format, None, SQLConf.get.ansiEnabled)

  override def left: Expression = timeExp
  override def right: Expression = format

  override def withTimeZone(timeZoneId: String): TimeZoneAwareExpression =
    copy(timeZoneId = Option(timeZoneId))

  def this(time: Expression) = {
    this(time, Literal(TimestampFormatter.defaultPattern()))
  }

  def this() = {
    this(CurrentTimestamp())
  }

  override def prettyName: String = "unix_timestamp"

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): UnixTimestamp =
    copy(timeExp = newLeft, format = newRight)
}

/**
 * Gets a timestamp from a string or a date. For a nanosecond `TIMESTAMP_NTZ(p)` /
 * `TIMESTAMP_LTZ(p)` result `dataType`, only a string is accepted. It is parsed with up to 9
 * fractional digits, truncated to `p`; [[ParseToTimestamp]] casts other inputs instead.
 */
case class GetTimestamp(
    left: Expression,
    right: Expression,
    override val dataType: DataType,
    override val suggestedFuncOnFail: String = "try_to_timestamp",
    timeZoneId: Option[String] = None,
    failOnError: Boolean = SQLConf.get.ansiEnabled) extends ToTimestamp {

  override val forTimestampNTZ: Boolean = TimestampFamily.isNtz(dataType)

  // The precision p in [7, 9] of a nanosecond result type; None for a microsecond one.
  @transient private lazy val nanosPrecision: Option[Int] = dataType match {
    case _: AnyTimestampNanoType => TimestampFamily.fractionalPrecision(dataType)
    case _ => None
  }

  override protected def downScaleFactor: Long = 1

  override def inputTypes: Seq[AbstractDataType] = nanosPrecision match {
    case None => super.inputTypes
    case Some(_) => Seq.fill(2)(StringTypeWithCollation(supportsTrimCollation = true))
  }

  override def eval(input: InternalRow): Any = nanosPrecision match {
    case None => super.eval(input)
    case Some(precision) =>
      val str = left.eval(input)
      if (str == null) {
        null
      } else {
        parseStringNanos(str.asInstanceOf[UTF8String], input, precision)
      }
  }

  private def parseStringNanos(str: UTF8String, input: InternalRow, precision: Int): Any = {
    val fmt = right.eval(input)
    if (fmt == null) {
      null
    } else {
      val formatter = formatterOption.getOrElse(getFormatter(fmt.toString))
      if (failOnError) {
        DateTimeExpressionUtils.parseToTimestampNanosExact(
          formatter, str.toString, precision, forTimestampNTZ, suggestedFuncOnFail)
      } else {
        try {
          if (forTimestampNTZ) {
            formatter.parseWithoutTimeZoneNanos(str.toString, precision)
          } else {
            formatter.parseNanos(str.toString, precision)
          }
        } catch {
          case e if isParseError(e) => null
        }
      }
    }
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = nanosPrecision match {
    case None => super.doGenCode(ctx, ev)
    case Some(precision) => nanosGenCode(ctx, ev, precision)
  }

  private def nanosGenCode(ctx: CodegenContext, ev: ExprCode, precision: Int): ExprCode = {
    val utils = classOf[DateTimeExpressionUtils].getName
    val parseMethod = if (forTimestampNTZ) "parseWithoutTimeZoneNanos" else "parseNanos"
    def parseTimestampCode(formatterExpr: String, inputExpr: String): String = {
      if (failOnError) {
        s"""${ev.value} = $utils.parseToTimestampNanosExact(
           |    $formatterExpr, $inputExpr, $precision,
           |    $forTimestampNTZ, "$suggestedFuncOnFail");""".stripMargin
      } else {
        s"""
           |try {
           |  ${ev.value} = $formatterExpr.$parseMethod($inputExpr, $precision);
           |} catch (java.time.DateTimeException e) {
           |  ${ev.isNull} = true;
           |} catch (java.text.ParseException e) {
           |  ${ev.isNull} = true;
           |}
           |""".stripMargin
      }
    }
    formatterOption.map { fmt =>
      val df = classOf[TimestampFormatter].getName
      val formatterName = ctx.addReferenceObj("formatter", fmt, df)
      nullSafeCodeGen(ctx, ev, (datetimeStr, _) =>
        parseTimestampCode(formatterName, s"$datetimeStr.toString()"))
    }.getOrElse {
      val zid = ctx.addReferenceObj("zoneId", zoneId, classOf[ZoneId].getName)
      val tf = TimestampFormatter.getClass.getName.stripSuffix("$")
      val ldf = LegacyDateFormats.getClass.getName.stripSuffix("$")
      val timestampFormatter = ctx.freshName("timestampFormatter")
      // Passes `forTimestampNTZ` like `getFormatter` in the interpreted path.
      nullSafeCodeGen(ctx, ev, (string, format) =>
        s"""
           |$tf $timestampFormatter = $tf$$.MODULE$$.apply(
           |  $format.toString(),
           |  $zid,
           |  $ldf$$.MODULE$$.SIMPLE_DATE_FORMAT(),
           |  true,
           |  $forTimestampNTZ);
           |${parseTimestampCode(timestampFormatter, s"$string.toString()")}
           |""".stripMargin)
    }
  }

  override def withTimeZone(timeZoneId: String): TimeZoneAwareExpression =
    copy(timeZoneId = Some(timeZoneId))

  override protected def withNewChildrenInternal(
      newLeft: Expression,
      newRight: Expression): Expression =
    copy(left = newLeft, right = newRight)

  final override def nodePatternsInternal(): Seq[TreePattern] = Seq(DATETIME)
}


/**
 * Parses a column to a timestamp without time zone based on the supplied format.
 */
// scalastyle:off line.size.limit line.contains.tab
@ExpressionDescription(
  usage = """
    _FUNC_(timestamp_str[, fmt]) - Parses the `timestamp_str` expression with the `fmt` expression
      to a timestamp without time zone. Returns null with invalid input. By default, it follows casting rules to
      a timestamp if the `fmt` is omitted.

    _FUNC_(timestamp_str, fmt, precision) - Parses the `timestamp_str` expression with the `fmt` expression
      to a timestamp without time zone with the given fractional-seconds precision. A precision in [7, 9] returns a
      nanosecond-precision TIMESTAMP_NTZ(precision) and requires spark.sql.timestampNanosTypes.enabled to be true;
      precision 6 returns the microsecond TIMESTAMP_NTZ.
  """,
  arguments = """
    Arguments:
      * timestamp_str - A string to be parsed to timestamp without time zone.
        An expression that evaluates to a string, date, or timestamp. A nanosecond-precision
        timestamp keeps its precision if `precision` is omitted.
      * fmt - Timestamp format pattern to follow. See <a href="https://spark.apache.org/docs/latest/sql-ref-datetime-pattern.html">Datetime Patterns</a> for valid
              date and time format patterns.
        An expression that evaluates to a string.
      * precision - An optional integer literal, either 6 or a value in [7, 9]. Fractional digits
        beyond `precision` are truncated.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('2016-12-31 00:12:00');
       2016-12-31 00:12:00
      > SELECT _FUNC_('2016-12-31', 'yyyy-MM-dd');
       2016-12-31 00:00:00
      > SET spark.sql.timestampNanosTypes.enabled=true;
      spark.sql.timestampNanosTypes.enabled	true
      > SELECT _FUNC_('2016-12-31 00:12:00.123456789', 'yyyy-MM-dd HH:mm:ss.SSSSSSSSS', 7);
       2016-12-31 00:12:00.1234567
  """,
  group = "datetime_funcs",
  since = "3.4.0")
// scalastyle:on line.size.limit line.contains.tab
object ParseToTimestampNTZExpressionBuilder extends ExpressionBuilder {
  override def build(funcName: String, expressions: Seq[Expression]): Expression =
    ParseToTimestampBuilder.build(funcName, expressions, TimestampNTZType)
}

/**
 * Parses a column to a timestamp with local time zone based on the supplied format.
 */
// scalastyle:off line.size.limit line.contains.tab
@ExpressionDescription(
  usage = """
    _FUNC_(timestamp_str[, fmt]) - Parses the `timestamp_str` expression with the `fmt` expression
      to a timestamp with local time zone. Returns null with invalid input. By default, it follows casting rules to
      a timestamp if the `fmt` is omitted.

    _FUNC_(timestamp_str, fmt, precision) - Parses the `timestamp_str` expression with the `fmt` expression
      to a timestamp with local time zone with the given fractional-seconds precision. A precision in [7, 9] returns a
      nanosecond-precision TIMESTAMP_LTZ(precision) and requires spark.sql.timestampNanosTypes.enabled to be true;
      precision 6 returns the microsecond TIMESTAMP.
  """,
  arguments = """
    Arguments:
      * timestamp_str - A string to be parsed to timestamp with local time zone.
        An expression that evaluates to a string, date, timestamp, or numeric.
        If `fmt` is specified, a numeric input is cast to a string and then parsed with `fmt`.
        A nanosecond-precision timestamp keeps its precision if `precision` is omitted.
      * fmt - Timestamp format pattern to follow. See <a href="https://spark.apache.org/docs/latest/sql-ref-datetime-pattern.html">Datetime Patterns</a> for valid
              date and time format patterns.
        An expression that evaluates to a string.
      * precision - An optional integer literal, either 6 or a value in [7, 9]. Fractional digits
        beyond `precision` are truncated.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('2016-12-31 00:12:00');
       2016-12-31 00:12:00
      > SELECT _FUNC_('2016-12-31', 'yyyy-MM-dd');
       2016-12-31 00:00:00
      > SET spark.sql.timestampNanosTypes.enabled=true;
      spark.sql.timestampNanosTypes.enabled	true
      > SELECT _FUNC_('2016-12-31 00:12:00.123456789', 'yyyy-MM-dd HH:mm:ss.SSSSSSSSS', 9);
       2016-12-31 00:12:00.123456789
  """,
  group = "datetime_funcs",
  since = "3.4.0")
// scalastyle:on line.size.limit line.contains.tab
object ParseToTimestampLTZExpressionBuilder extends ExpressionBuilder {
  override def build(funcName: String, expressions: Seq[Expression]): Expression =
    ParseToTimestampBuilder.build(funcName, expressions, TimestampType)
}

/**
 * * Parses a column to a timestamp based on the supplied format.
 */
// scalastyle:off line.size.limit line.contains.tab
@ExpressionDescription(
  usage = """
    _FUNC_(timestamp_str[, fmt]) - Parses the `timestamp_str` expression with the `fmt` expression
      to a timestamp. The function always returns null on an invalid input with/without ANSI SQL
      mode enabled. By default, it follows casting rules to a timestamp if the `fmt` is omitted.
      The result data type is consistent with the value of configuration `spark.sql.timestampType`.

    _FUNC_(timestamp_str, fmt, precision) - Parses the `timestamp_str` expression with the `fmt` expression
      to a timestamp with the given fractional-seconds precision, returning null on an invalid input. A precision
      in [7, 9] returns a nanosecond-precision TIMESTAMP_LTZ(precision) or TIMESTAMP_NTZ(precision), following
      `spark.sql.timestampType`, and requires spark.sql.timestampNanosTypes.enabled to be true; precision 6
      returns the microsecond timestamp.
  """,
  arguments = """
    Arguments:
      * timestamp_str - A string to be parsed to timestamp.
        An expression that evaluates to a string, date, timestamp, or numeric.
        If `fmt` is specified, a numeric input is cast to a string and then parsed with `fmt`.
        A nanosecond-precision timestamp keeps its precision if `precision` is omitted.
      * fmt - Timestamp format pattern to follow. See <a href="https://spark.apache.org/docs/latest/sql-ref-datetime-pattern.html">Datetime Patterns</a> for valid
              date and time format patterns.
        An expression that evaluates to a string.
      * precision - An optional integer literal, either 6 or a value in [7, 9]. Fractional digits
        beyond `precision` are truncated.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('2016-12-31 00:12:00');
       2016-12-31 00:12:00
      > SELECT _FUNC_('2016-12-31', 'yyyy-MM-dd');
       2016-12-31 00:00:00
      > SELECT _FUNC_('foo', 'yyyy-MM-dd');
       NULL
      > SET spark.sql.timestampNanosTypes.enabled=true;
      spark.sql.timestampNanosTypes.enabled	true
      > SELECT _FUNC_('foo', 'yyyy-MM-dd HH:mm:ss.SSSSSSSSS', 9);
       NULL
  """,
  group = "datetime_funcs",
  since = "3.4.0")
// scalastyle:on line.size.limit line.contains.tab
object TryToTimestampExpressionBuilder extends ExpressionBuilder {
  override def build(funcName: String, expressions: Seq[Expression]): Expression =
    ParseToTimestampBuilder.build(
      funcName, expressions, SQLConf.get.timestampType, failOnError = false)
}

/**
 * Shared argument handling of the `to_timestamp`, `to_timestamp_ntz`, `to_timestamp_ltz` and
 * `try_to_timestamp` builders: `(timestamp_str[, fmt[, precision]])`. `timestampType` is the
 * microsecond result type of the function. An explicit `precision` (which requires `fmt`) selects
 * that type (6) or its nanosecond counterpart (7-9). Without it, a nanosecond input keeps its
 * precision so it is not silently narrowed, and any other input gets `timestampType`.
 */
private[expressions] object ParseToTimestampBuilder {
  def build(
      funcName: String,
      expressions: Seq[Expression],
      timestampType: DataType,
      failOnError: Boolean = SQLConf.get.ansiEnabled): Expression = {
    val dataType = expressions match {
      case Seq(_) | Seq(_, _) => inputResultType(expressions.head, timestampType)
      case Seq(_, _, precision) =>
        val typeName = if (timestampType == TimestampNTZType) "TIMESTAMP_NTZ" else "TIMESTAMP_LTZ"
        withPrecision(
          timestampType,
          CurrentTimestampPrecision.validate(funcName, precision, typeName, paramIndex = 3))
      case _ =>
        throw QueryCompilationErrors.wrongNumArgsError(funcName, Seq(1, 2, 3), expressions.length)
    }
    ParseToTimestamp(
      expressions.head, expressions.drop(1).headOption, dataType, failOnError = failOnError)
  }

  private def inputResultType(left: Expression, timestampType: DataType): DataType = {
    if (left.resolved && left.dataType.isInstanceOf[AnyTimestampNanoType]) {
      withPrecision(timestampType, TimestampFamily.fractionalPrecision(left.dataType).get)
    } else {
      timestampType
    }
  }

  private def withPrecision(timestampType: DataType, precision: Int): DataType = precision match {
    case 6 => timestampType
    case p if timestampType == TimestampNTZType => TimestampNTZNanosType(p)
    case p => TimestampLTZNanosType(p)
  }
}

abstract class ToTimestamp
  extends BinaryExpression with TimestampFormatterHelper with ExpectsInputTypes {

  val suggestedFuncOnFail: String = "try_to_timestamp"
  def failOnError: Boolean

  // The result of the conversion to timestamp is microseconds divided by this factor.
  // For example if the factor is 1000000, the result of the expression is in seconds.
  protected def downScaleFactor: Long

  override protected def formatString: Expression = right
  override protected def isParsing = true

  override def forTimestampNTZ: Boolean = left.dataType == TimestampNTZType

  override def inputTypes: Seq[AbstractDataType] =
    Seq(
      TypeCollection(
        StringTypeWithCollation(supportsTrimCollation = true),
        DateType,
        TimestampType,
        TimestampNTZType),
      StringTypeWithCollation(supportsTrimCollation = true))

  override def dataType: DataType = LongType
  override def nullable: Boolean = if (failOnError) children.exists(_.nullable) else true

  protected def isParseError(e: Throwable): Boolean = e match {
    case _: DateTimeParseException |
         _: DateTimeException |
         _: ParseException => true
    case _ => false
  }

  override def eval(input: InternalRow): Any = {
    val t = left.eval(input)
    if (t == null) {
      null
    } else {
      left.dataType match {
        case DateType =>
          daysToMicros(t.asInstanceOf[Int], zoneId) / downScaleFactor
        case TimestampType | TimestampNTZType =>
          t.asInstanceOf[Long] / downScaleFactor
        case _: AnyTimestampNanoType =>
          t.asInstanceOf[TimestampNanosVal].epochMicros / downScaleFactor
        case _: StringType =>
          val fmt = right.eval(input)
          if (fmt == null) {
            null
          } else {
            val formatter = formatterOption.getOrElse(getFormatter(fmt.toString))
            val str = t.asInstanceOf[UTF8String].toString
            if (failOnError) {
              DateTimeExpressionUtils.parseToTimestampExact(
                formatter, str, downScaleFactor, forTimestampNTZ, suggestedFuncOnFail)
            } else {
              try {
                if (forTimestampNTZ) {
                  formatter.parseWithoutTimeZone(str)
                } else {
                  formatter.parse(str) / downScaleFactor
                }
              } catch {
                case e if isParseError(e) => null
              }
            }
          }
      }
    }
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val javaType = CodeGenerator.javaType(dataType)
    val utils = classOf[DateTimeExpressionUtils].getName
    val parseMethod = if (forTimestampNTZ) {
      "parseWithoutTimeZone"
    } else {
      "parse"
    }
    val downScaleCode = if (forTimestampNTZ) {
      ""
    } else {
      s"/ $downScaleFactor"
    }
    // Emits the string -> timestamp parse body. The ANSI (failOnError) branch
    // delegates the parse and the parse-error -> ANSI error translation to
    // DateTimeExpressionUtils.parseToTimestampExact, collapsing the inline
    // try/catch to a single call. The non-ANSI branch keeps the inline
    // try/catch that maps a parse failure to a null result.
    def parseTimestampCode(formatterExpr: String, inputExpr: String): String = {
      if (failOnError) {
        s"""${ev.value} = $utils.parseToTimestampExact(
           |    $formatterExpr, $inputExpr, ${downScaleFactor}L,
           |    $forTimestampNTZ, "$suggestedFuncOnFail");""".stripMargin
      } else {
        s"""
           |try {
           |  ${ev.value} = $formatterExpr.$parseMethod($inputExpr) $downScaleCode;
           |} catch (java.time.DateTimeException e) {
           |  ${ev.isNull} = true;
           |} catch (java.text.ParseException e) {
           |  ${ev.isNull} = true;
           |}
           |""".stripMargin
      }
    }

    left.dataType match {
      case _: StringType => formatterOption.map { fmt =>
        val df = classOf[TimestampFormatter].getName
        val formatterName = ctx.addReferenceObj("formatter", fmt, df)
        nullSafeCodeGen(ctx, ev, (datetimeStr, _) =>
          parseTimestampCode(formatterName, s"$datetimeStr.toString()"))
      }.getOrElse {
        val zid = ctx.addReferenceObj("zoneId", zoneId, classOf[ZoneId].getName)
        val tf = TimestampFormatter.getClass.getName.stripSuffix("$")
        val ldf = LegacyDateFormats.getClass.getName.stripSuffix("$")
        val timestampFormatter = ctx.freshName("timestampFormatter")
        nullSafeCodeGen(ctx, ev, (string, format) =>
          s"""
             |$tf $timestampFormatter = $tf$$.MODULE$$.apply(
             |  $format.toString(),
             |  $zid,
             |  $ldf$$.MODULE$$.SIMPLE_DATE_FORMAT(),
             |  true);
             |${parseTimestampCode(timestampFormatter, s"$string.toString()")}
             |""".stripMargin)
      }
      case TimestampType | TimestampNTZType =>
        val eval1 = left.genCode(ctx)
        ev.copy(code = code"""
          ${eval1.code}
          boolean ${ev.isNull} = ${eval1.isNull};
          $javaType ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
          if (!${ev.isNull}) {
            ${ev.value} = ${eval1.value} / $downScaleFactor;
          }""")
      case _: AnyTimestampNanoType =>
        val eval1 = left.genCode(ctx)
        ev.copy(code = code"""
          ${eval1.code}
          boolean ${ev.isNull} = ${eval1.isNull};
          $javaType ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
          if (!${ev.isNull}) {
            ${ev.value} = ${eval1.value}.epochMicros / $downScaleFactor;
          }""")
      case DateType =>
        val zid = ctx.addReferenceObj("zoneId", zoneId, classOf[ZoneId].getName)
        val dtu = DateTimeUtils.getClass.getName.stripSuffix("$")
        val eval1 = left.genCode(ctx)
        ev.copy(code = code"""
          ${eval1.code}
          boolean ${ev.isNull} = ${eval1.isNull};
          $javaType ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
          if (!${ev.isNull}) {
            ${ev.value} = $dtu.daysToMicros(${eval1.value}, $zid) / $downScaleFactor;
          }""")
    }
  }
}

abstract class UnixTime extends ToTimestamp {
  override val downScaleFactor: Long = MICROS_PER_SECOND

  // In addition to the input types accepted by the base `ToTimestamp`, the timestamp-argument
  // form of `unix_timestamp` / `to_unix_timestamp` also accepts the nanosecond-precision
  // timestamp types. The result stays whole-second BIGINT, so the sub-second digits are dropped.
  override def inputTypes: Seq[AbstractDataType] =
    Seq(
      TypeCollection(
        StringTypeWithCollation(supportsTrimCollation = true),
        DateType,
        TimestampType,
        TimestampNTZType,
        AnyTimestampNanoType),
      StringTypeWithCollation(supportsTrimCollation = true))
}

/**
 * Converts the number of seconds from unix epoch (1970-01-01 00:00:00 UTC) to a string
 * representing the timestamp of that moment in the current system time zone in the given
 * format. If the format is missing, using format like "1970-01-01 00:00:00".
 * Note that Hive Language Manual says it returns 0 if fail, but in fact it returns null.
 */
// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(unix_time[, fmt]) - Returns `unix_time` in the specified `fmt`.",
  arguments = """
    Arguments:
      * unix_time - UNIX Timestamp to be converted to the provided format.
        An expression that evaluates to a long.
      * fmt - Date/time format pattern to follow. See <a href="https://spark.apache.org/docs/latest/sql-ref-datetime-pattern.html">Datetime Patterns</a>
              for valid date and time format patterns. The 'yyyy-MM-dd HH:mm:ss' pattern is used if omitted.
        An expression that evaluates to a string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(0, 'yyyy-MM-dd HH:mm:ss');
       1969-12-31 16:00:00

      > SELECT _FUNC_(0);
       1969-12-31 16:00:00
  """,
  group = "datetime_funcs",
  since = "1.5.0")
// scalastyle:on line.size.limit
case class FromUnixTime(sec: Expression, format: Expression, timeZoneId: Option[String] = None)
  extends BinaryExpression
  with TimestampFormatterHelper
  with ImplicitCastInputTypes
  with DefaultStringProducingExpression {
  override def nullIntolerant: Boolean = true

  def this(sec: Expression, format: Expression) = this(sec, format, None)

  override def left: Expression = sec
  override def right: Expression = format

  override def prettyName: String = "from_unixtime"

  def this(unix: Expression) = {
    this(unix, Literal(TimestampFormatter.defaultPattern()))
  }

  override def nullable: Boolean = true

  override def inputTypes: Seq[AbstractDataType] =
    Seq(LongType, StringTypeWithCollation(supportsTrimCollation = true))

  override def withTimeZone(timeZoneId: String): TimeZoneAwareExpression =
    copy(timeZoneId = Option(timeZoneId))

  override def nullSafeEval(seconds: Any, format: Any): Any = {
    val fmt = formatterOption.getOrElse(getFormatter(format.toString))
    UTF8String.fromString(fmt.format(seconds.asInstanceOf[Long] * MICROS_PER_SECOND))
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    formatterOption.map { f =>
      val formatterName = ctx.addReferenceObj("formatter", f)
      defineCodeGen(ctx, ev, (seconds, _) =>
        s"UTF8String.fromString($formatterName.format($seconds * 1000000L))")
    }.getOrElse {
      val tf = TimestampFormatter.getClass.getName.stripSuffix("$")
      val ldf = LegacyDateFormats.getClass.getName.stripSuffix("$")
      val zid = ctx.addReferenceObj("zoneId", zoneId, classOf[ZoneId].getName)
      defineCodeGen(ctx, ev, (seconds, format) =>
        s"""
           |UTF8String.fromString(
           |  $tf$$.MODULE$$.apply($format.toString(),
           |  $zid,
           |  $ldf$$.MODULE$$.SIMPLE_DATE_FORMAT(),
           |  false).format($seconds * 1000000L))
           |""".stripMargin)
    }
  }

  override protected def formatString: Expression = format

  override protected def isParsing: Boolean = false

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): FromUnixTime =
    copy(sec = newLeft, format = newRight)
}

/**
 * Returns the last day of the month which the date belongs to.
 */
@ExpressionDescription(
  usage = """_FUNC_(date) - Returns the last day of the month which the date belongs to.
      If that day is later than the maximum DATE `+5881580-07-11`, the function fails with
      `DATETIME_OVERFLOW` regardless of `spark.sql.ansi.enabled`.
      """,
  arguments = """
    Arguments:
      * date - The date whose month's last day is returned.
        An expression that evaluates to a date.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('2009-01-12');
       2009-01-31
  """,
  group = "datetime_funcs",
  since = "1.5.0")
case class LastDay(startDate: Expression)
  extends UnaryExpression with ImplicitCastInputTypes {
  override def nullIntolerant: Boolean = true

  override def child: Expression = startDate

  override def inputTypes: Seq[AbstractDataType] = Seq(DateType)

  override def dataType: DataType = DateType

  override def nullSafeEval(date: Any): Any = {
    DateTimeUtils.getLastDayOfMonth(date.asInstanceOf[Int])
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val dtu = DateTimeUtils.getClass.getName.stripSuffix("$")
    defineCodeGen(ctx, ev, sd => s"$dtu.getLastDayOfMonth($sd)")
  }

  override def prettyName: String = "last_day"

  override protected def withNewChildInternal(newChild: Expression): LastDay =
    copy(startDate = newChild)
}

/**
 * Returns the first date which is later than startDate and named as dayOfWeek.
 * For example, NextDay(2015-07-27, Sunday) would return 2015-08-02, which is the first
 * Sunday later than 2015-07-27.
 *
 * Allowed "dayOfWeek" is defined in [[DateTimeUtils.getDayOfWeekFromString]].
 */
// scalastyle:off line.size.limit
@ExpressionDescription(
  usage =
    """_FUNC_(start_date, day_of_week) - Returns the first date which is later than `start_date` and named as indicated.
      The function returns NULL if at least one of the input parameters is NULL.
      When both of the input parameters are not NULL and day_of_week is an invalid input,
      the function throws SparkIllegalArgumentException if `spark.sql.ansi.enabled` is set to true, otherwise NULL.
      If the result is later than the maximum DATE `+5881580-07-11`, the function fails with `DATETIME_OVERFLOW` regardless of `spark.sql.ansi.enabled`.
      """,
  arguments = """
    Arguments:
      * start_date - The date after which to find the next occurrence of the given day of week.
        An expression that evaluates to a date.
      * day_of_week - The name of the day of week to find (e.g. "Mon", "Tuesday").
        An expression that evaluates to a string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('2015-01-14', 'TU');
       2015-01-20
  """,
  group = "datetime_funcs",
  since = "1.5.0")
// scalastyle:on line.size.limit
case class NextDay(
    startDate: Expression,
    dayOfWeek: Expression,
    failOnError: Boolean = SQLConf.get.ansiEnabled)
  extends BinaryExpression with ImplicitCastInputTypes {
  override def nullIntolerant: Boolean = true

  override def left: Expression = startDate
  override def right: Expression = dayOfWeek

  def this(left: Expression, right: Expression) = this(left, right, SQLConf.get.ansiEnabled)

  override def inputTypes: Seq[AbstractDataType] =
    Seq(DateType, StringTypeWithCollation(supportsTrimCollation = true))

  override def dataType: DataType = DateType
  override def nullable: Boolean = true

  override def nullSafeEval(start: Any, dayOfW: Any): Any = {
    if (failOnError) {
      DateTimeExpressionUtils.getNextDateExact(
        start.asInstanceOf[Int], dayOfW.asInstanceOf[UTF8String])
    } else {
      // NULL only for an invalid day of week; DATETIME_OVERFLOW propagates in both modes.
      try {
        val dow = DateTimeUtils.getDayOfWeekFromString(dayOfW.asInstanceOf[UTF8String])
        DateTimeUtils.getNextDateForDayOfWeek(start.asInstanceOf[Int], dow)
      } catch {
        case _: SparkIllegalArgumentException => null
      }
    }
  }

  private def dateTimeUtilClass: String = DateTimeUtils.getClass.getName.stripSuffix("$")

  private def nextDayGenCode(
      ev: ExprCode,
      dayOfWeekTerm: String,
      sd: String,
      dowS: String): String = {
    if (failOnError) {
      // In ANSI mode an invalid day-of-week (SparkIllegalArgumentException) must
      // propagate like the overflow error, so the previous catch merely rethrew
      // it. Delegate to the helper and drop the no-op try/catch.
      val utils = classOf[DateTimeExpressionUtils].getName
      s"${ev.value} = $utils.getNextDateExact($sd, $dowS);"
    } else {
      s"""
       |try {
       |  int $dayOfWeekTerm = $dateTimeUtilClass.getDayOfWeekFromString($dowS);
       |  ${ev.value} = $dateTimeUtilClass.getNextDateForDayOfWeek($sd, $dayOfWeekTerm);
       |} catch (org.apache.spark.SparkIllegalArgumentException e) {
       |  ${ev.isNull} = true;
       |}
       |""".stripMargin
    }
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    nullSafeCodeGen(ctx, ev, (sd, dowS) => {
      val dayOfWeekTerm = ctx.freshName("dayOfWeek")
      val foldableDayOfWeek = ExprUtils.tryEvalFoldable(dayOfWeek)
      if (foldableDayOfWeek.isDefined) {
        val input = foldableDayOfWeek.get.asInstanceOf[UTF8String]
        if (input eq null) {
          s"""${ev.isNull} = true;"""
        } else {
          try {
            val dayOfWeekValue = DateTimeUtils.getDayOfWeekFromString(input)
            s"${ev.value} = $dateTimeUtilClass.getNextDateForDayOfWeek($sd, $dayOfWeekValue);"
          } catch {
            case _: SparkIllegalArgumentException => nextDayGenCode(ev, dayOfWeekTerm, sd, dowS)
          }
        }
      } else {
        nextDayGenCode(ev, dayOfWeekTerm, sd, dowS)
      }
    })
  }

  override def prettyName: String = "next_day"

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): NextDay =
    copy(startDate = newLeft, dayOfWeek = newRight)
}

/**
 * Adds an interval to timestamp.
 */
case class TimestampAddInterval(
    start: Expression,
    interval: Expression,
    timeZoneId: Option[String] = None,
    nullOnError: Boolean = false)
  extends NullOnErrorBinaryExpression with TimeZoneAwareExpression with ExpectsInputTypes {
  override def nullIntolerant: Boolean = true

  def this(start: Expression, interval: Expression) = this(start, interval, None)

  override def left: Expression = start
  override def right: Expression = interval

  override def toString: String = s"$left + $right"
  override def sql: String = s"${left.sql} + ${right.sql}"
  override def inputTypes: Seq[AbstractDataType] =
    Seq(
      TypeCollection(AnyTimestampType, AnyTimestampNanoType),
      TypeCollection(CalendarIntervalType, DayTimeIntervalType))

  override def checkInputDataTypes(): TypeCheckResult = {
    val leftIsTimestamp = AnyTimestampType.acceptsType(left.dataType)
    val leftIsTimestampNanos = left.dataType.isInstanceOf[AnyTimestampNanoType]

    if (!leftIsTimestamp && !leftIsTimestampNanos) {
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(0),
          "requiredType" -> toSQLType(TypeCollection(AnyTimestampType, AnyTimestampNanoType)),
          "inputSql" -> toSQLExpr(left),
          "inputType" -> toSQLType(left.dataType)))
    } else {
      right.dataType match {
        case _: DayTimeIntervalType => TypeCheckSuccess
        case CalendarIntervalType if leftIsTimestampNanos =>
          DataTypeMismatch(
            errorSubClass = "UNEXPECTED_INPUT_TYPE",
            messageParameters = Map(
              "paramIndex" -> ordinalNumber(1),
              "requiredType" -> toSQLType(DayTimeIntervalType()),
              "inputSql" -> toSQLExpr(right),
              "inputType" -> toSQLType(right.dataType)))
        case CalendarIntervalType => TypeCheckSuccess
        case _ =>
          DataTypeMismatch(
            errorSubClass = "UNEXPECTED_INPUT_TYPE",
            messageParameters = Map(
              "paramIndex" -> ordinalNumber(1),
              "requiredType" ->
                toSQLType(TypeCollection(CalendarIntervalType, DayTimeIntervalType)),
              "inputSql" -> toSQLExpr(right),
              "inputType" -> toSQLType(right.dataType)))
      }
    }
  }

  override def dataType: DataType = start.dataType

  override def withTimeZone(timeZoneId: String): TimeZoneAwareExpression =
    copy(timeZoneId = Option(timeZoneId))

  @transient private lazy val zoneIdInEval: ZoneId = zoneIdForType(left.dataType)

  override def nullSafeEval(start: Any, interval: Any): Any = right.dataType match {
    case _: DayTimeIntervalType =>
      left.dataType match {
        case _: AnyTimestampNanoType =>
          timestampNanosAddDayTime(
            start.asInstanceOf[TimestampNanosVal], interval.asInstanceOf[Long], zoneIdInEval,
            left.dataType, right.dataType)
        case _ =>
          timestampAddDayTime(start.asInstanceOf[Long], interval.asInstanceOf[Long], zoneIdInEval)
      }
    case CalendarIntervalType =>
      val i = interval.asInstanceOf[CalendarInterval]
      timestampAddInterval(start.asInstanceOf[Long], i.months, i.days, i.microseconds, zoneIdInEval)
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val zid = ctx.addReferenceObj("zoneId", zoneIdInEval, classOf[ZoneId].getName)
    val dtu = DateTimeUtils.getClass.getName.stripSuffix("$")
    interval.dataType match {
      case _: DayTimeIntervalType =>
        left.dataType match {
          case _: AnyTimestampNanoType =>
            val st = ctx.addReferenceObj("startType", left.dataType, classOf[DataType].getName)
            val it = ctx.addReferenceObj("intervalType", right.dataType, classOf[DataType].getName)
            defineCodeGen(ctx, ev, (sd, dt) =>
              s"""$dtu.timestampNanosAddDayTime($sd, $dt, $zid, $st, $it)""")
          case _ =>
            defineCodeGen(ctx, ev, (sd, dt) => s"""$dtu.timestampAddDayTime($sd, $dt, $zid)""")
        }
      case CalendarIntervalType =>
        defineCodeGen(ctx, ev, (sd, i) => {
          s"""$dtu.timestampAddInterval($sd, $i.months, $i.days, $i.microseconds, $zid)"""
        })
    }
  }

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): TimestampAddInterval =
    copy(start = newLeft, interval = newRight)
}

/**
 * Subtract an interval from timestamp or date, which is only used to give a pretty sql string
 * for `datetime - interval` operations
 */
case class DatetimeSub(
    start: Expression,
    interval: Expression,
    replacement: Expression) extends RuntimeReplaceable with InheritAnalysisRules {

  override def parameters: Seq[Expression] = Seq(start, interval)

  override def makeSQLString(childrenSQL: Seq[String]): String = {
    childrenSQL.mkString(" - ")
  }

  override def toString: String = s"$start - $interval"

  override protected def withNewChildInternal(newChild: Expression): Expression = {
    copy(replacement = newChild)
  }
}

/**
 * Adds date and an interval.
 *
 * When ansi mode is on, the microseconds part of interval needs to be 0, otherwise a runtime
 * [[IllegalArgumentException]] will be raised.
 * When ansi mode is off, if the microseconds part of interval is 0, we perform date + interval
 * for better performance. if the microseconds part is not 0, then the date will be converted to a
 * timestamp to add with the whole interval parts.
 */
case class DateAddInterval(
    start: Expression,
    interval: Expression,
    timeZoneId: Option[String] = None,
    ansiEnabled: Boolean = SQLConf.get.ansiEnabled,
    nullOnError: Boolean = false)
  extends NullOnErrorBinaryExpression with ExpectsInputTypes with TimeZoneAwareExpression {
  override def nullIntolerant: Boolean = true

  override def left: Expression = start
  override def right: Expression = interval

  override def toString: String = s"$left + $right"
  override def sql: String = s"${left.sql} + ${right.sql}"
  override def inputTypes: Seq[AbstractDataType] = Seq(DateType, CalendarIntervalType)

  override def dataType: DataType = DateType

  override def nullSafeEval(start: Any, interval: Any): Any = {
    val itvl = interval.asInstanceOf[CalendarInterval]
    if (ansiEnabled || itvl.microseconds == 0) {
      DateTimeUtils.dateAddInterval(start.asInstanceOf[Int], itvl)
    } else {
      val startTs = DateTimeUtils.daysToMicros(start.asInstanceOf[Int], zoneId)
      val resultTs = DateTimeUtils.timestampAddInterval(
        startTs, itvl.months, itvl.days, itvl.microseconds, zoneId)
      DateTimeUtils.microsToDays(resultTs, zoneId)
    }
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val dtu = DateTimeUtils.getClass.getName.stripSuffix("$")
    nullSafeCodeGen(ctx, ev, (sd, i) => if (ansiEnabled) {
      s"""${ev.value} = $dtu.dateAddInterval($sd, $i);"""
    } else {
      val zid = ctx.addReferenceObj("zoneId", zoneId, classOf[ZoneId].getName)
      val startTs = ctx.freshName("startTs")
      val resultTs = ctx.freshName("resultTs")
      s"""
         |if ($i.microseconds == 0) {
         |  ${ev.value} = $dtu.dateAddInterval($sd, $i);
         |} else {
         |  long $startTs = $dtu.daysToMicros($sd, $zid);
         |  long $resultTs =
         |    $dtu.timestampAddInterval($startTs, $i.months, $i.days, $i.microseconds, $zid);
         |  ${ev.value} = $dtu.microsToDays($resultTs, $zid);
         |}
         |""".stripMargin
    })
  }

  override def withTimeZone(timeZoneId: String): TimeZoneAwareExpression =
    copy(timeZoneId = Option(timeZoneId))

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): DateAddInterval =
    copy(start = newLeft, interval = newRight)
}

sealed trait UTCTimestamp extends BinaryExpression with ImplicitCastInputTypes {
  override def nullIntolerant: Boolean = true
  val func: (Long, String) => Long
  val funcName: String

  override def inputTypes: Seq[AbstractDataType] =
    Seq(
      TypeCollection(TimestampType, AnyTimestampNanoType),
      StringTypeWithCollation(supportsTrimCollation = true))

  // Preserves the exact input type: a nanosecond source (TIMESTAMP_LTZ(p)/TIMESTAMP_NTZ(p),
  // p in [7, 9]) yields the same nanosecond type/family, while the microsecond TimestampType path
  // is unchanged. Matching left.dataType (rather than AnyTimestampNanoType.defaultConcreteType) is
  // deliberate: defaultConcreteType is TimestampNTZNanosType(9), which would both widen the
  // precision to 9 and flip a TimestampLTZNanosType source to the NTZ family. Preserving an NTZ(p)
  // source as NTZ(p) -- while a microsecond TimestampNTZType argument is still implicitly cast to
  // LTZ TimestampType before it reaches here -- matches date_trunc (SPARK-57821), the established
  // convention for these TimestampType-typed functions gaining nanosecond support.
  override def dataType: DataType = left.dataType match {
    case _: AnyTimestampNanoType => left.dataType
    case _ => TimestampType
  }

  // A zone shift moves only the whole-microsecond instant -- zone offsets are whole seconds -- so
  // a nanosecond value converts its epochMicros with the exact same code as a microsecond value
  // and carries nanosWithinMicro through unchanged. NTZ vs LTZ needs no special casing here: the
  // shift is a pure arithmetic offset on epochMicros, independent of the zone family.
  private def isTsNanos: Boolean = left.dataType.isInstanceOf[AnyTimestampNanoType]

  override def nullSafeEval(time: Any, timezone: Any): Any = {
    val tz = timezone.asInstanceOf[UTF8String].toString
    if (isTsNanos) {
      val v = time.asInstanceOf[TimestampNanosVal]
      TimestampNanosVal.fromParts(func(v.epochMicros, tz), v.nanosWithinMicro)
    } else {
      func(time.asInstanceOf[Long], tz)
    }
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val dtu = DateTimeUtils.getClass.getName.stripSuffix("$")
    val tnv = classOf[TimestampNanosVal].getName
    val javaType = CodeGenerator.javaType(dataType)
    val defaultValue = CodeGenerator.defaultValue(dataType)
    val foldableTz = ExprUtils.tryEvalFoldable(right)
    if (foldableTz.isDefined) {
      val tz = foldableTz.get.asInstanceOf[UTF8String]
      if (tz == null) {
        ev.copy(code = code"""
           |boolean ${ev.isNull} = true;
           |$javaType ${ev.value} = $defaultValue;
         """.stripMargin)
      } else {
        val tzClass = classOf[ZoneId].getName
        val escapedTz = StringEscapeUtils.escapeJava(tz.toString)
        val tzTerm = ctx.addMutableState(tzClass, "tz",
          v => s"""$v = $dtu.getZoneId("$escapedTz");""")
        val utcTerm = "java.time.ZoneOffset.UTC"
        val (fromTz, toTz) = this match {
          case _: FromUTCTimestamp => (utcTerm, tzTerm)
          case _: ToUTCTimestamp => (tzTerm, utcTerm)
        }
        val eval = left.genCode(ctx)
        val convert = if (isTsNanos) {
          s"$tnv.fromParts(" +
            s"$dtu.convertTz(${eval.value}.epochMicros, $fromTz, $toTz), " +
            s"${eval.value}.nanosWithinMicro)"
        } else {
          s"$dtu.convertTz(${eval.value}, $fromTz, $toTz)"
        }
        ev.copy(code = code"""
           |${eval.code}
           |boolean ${ev.isNull} = ${eval.isNull};
           |$javaType ${ev.value} = $defaultValue;
           |if (!${ev.isNull}) {
           |  ${ev.value} = $convert;
           |}
         """.stripMargin)
      }
    } else if (isTsNanos) {
      defineCodeGen(ctx, ev, (timestamp, format) =>
        s"$tnv.fromParts(" +
          s"$dtu.$funcName($timestamp.epochMicros, $format.toString()), " +
          s"$timestamp.nanosWithinMicro)")
    } else {
      defineCodeGen(ctx, ev, (timestamp, format) => {
        s"""$dtu.$funcName($timestamp, $format.toString())"""
      })
    }
  }
}

/**
 * This is a common function for databases supporting TIMESTAMP WITHOUT TIMEZONE. This function
 * takes a timestamp which is timezone-agnostic, and interprets it as a timestamp in UTC, and
 * renders that timestamp as a timestamp in the given time zone.
 *
 * However, timestamp in Spark represents number of microseconds from the Unix epoch, which is not
 * timezone-agnostic. So in Spark this function just shift the timestamp value from UTC timezone to
 * the given timezone.
 *
 * This function may return confusing result if the input is a string with timezone, e.g.
 * '2018-03-13T06:18:23+00:00'. The reason is that, Spark firstly cast the string to timestamp
 * according to the timezone in the string, and finally display the result by converting the
 * timestamp to string according to the session local timezone.
 */
// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(timestamp, timezone) - Given a timestamp like '2017-07-14 02:40:00.0', interprets it as a time in UTC, and renders that time as a timestamp in the given time zone. For example, 'GMT+1' would yield '2017-07-14 03:40:00.0'.",
  arguments = """
    Arguments:
      * timestamp - The timestamp to interpret as a time in UTC.
        An expression that evaluates to a timestamp.
      * timezone - The target time zone to render the timestamp in.
        An expression that evaluates to a string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('2016-08-31', 'Asia/Seoul');
       2016-08-31 09:00:00
  """,
  group = "datetime_funcs",
  since = "1.5.0")
// scalastyle:on line.size.limit
case class FromUTCTimestamp(left: Expression, right: Expression) extends UTCTimestamp {
  override val func = DateTimeUtils.fromUTCTime
  override val funcName: String = "fromUTCTime"
  override val prettyName: String = "from_utc_timestamp"
  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): FromUTCTimestamp =
    copy(left = newLeft, right = newRight)
}

/**
 * This is a common function for databases supporting TIMESTAMP WITHOUT TIMEZONE. This function
 * takes a timestamp which is timezone-agnostic, and interprets it as a timestamp in the given
 * timezone, and renders that timestamp as a timestamp in UTC.
 *
 * However, timestamp in Spark represents number of microseconds from the Unix epoch, which is not
 * timezone-agnostic. So in Spark this function just shift the timestamp value from the given
 * timezone to UTC timezone.
 *
 * This function may return confusing result if the input is a string with timezone, e.g.
 * '2018-03-13T06:18:23+00:00'. The reason is that, Spark firstly cast the string to timestamp
 * according to the timezone in the string, and finally display the result by converting the
 * timestamp to string according to the session local timezone.
 */
// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(timestamp, timezone) - Given a timestamp like '2017-07-14 02:40:00.0', interprets it as a time in the given time zone, and renders that time as a timestamp in UTC. For example, 'GMT+1' would yield '2017-07-14 01:40:00.0'.",
  arguments = """
    Arguments:
      * timestamp - The timestamp to interpret as a time in the given time zone.
        An expression that evaluates to a timestamp.
      * timezone - The time zone the timestamp is interpreted as being in.
        An expression that evaluates to a string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('2016-08-31', 'Asia/Seoul');
       2016-08-30 15:00:00
  """,
  group = "datetime_funcs",
  since = "1.5.0")
// scalastyle:on line.size.limit
case class ToUTCTimestamp(left: Expression, right: Expression) extends UTCTimestamp {
  override val func = DateTimeUtils.toUTCTime
  override val funcName: String = "toUTCTime"
  override val prettyName: String = "to_utc_timestamp"
  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): ToUTCTimestamp =
    copy(left = newLeft, right = newRight)
}

abstract class AddMonthsBase extends BinaryExpression with ImplicitCastInputTypes {
  override def nullIntolerant: Boolean = true
  override def dataType: DataType = DateType

  override def nullSafeEval(start: Any, months: Any): Any = {
    DateTimeUtils.dateAddMonths(start.asInstanceOf[Int], months.asInstanceOf[Int])
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val dtu = DateTimeUtils.getClass.getName.stripSuffix("$")
    defineCodeGen(ctx, ev, (sd, m) => {
      s"""$dtu.dateAddMonths($sd, $m)"""
    })
  }
}

/**
 * Returns the date that is num_months after start_date.
 */
// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(start_date, num_months) - Returns the date that is `num_months` after `start_date`.",
  arguments = """
    Arguments:
      * start_date - The starting date to add months to.
        An expression that evaluates to a date.
      * num_months - The number of months to add to the start date.
        An expression that evaluates to an integer.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('2016-08-31', 1);
       2016-09-30
  """,
  group = "datetime_funcs",
  since = "1.5.0")
// scalastyle:on line.size.limit
case class AddMonths(startDate: Expression, numMonths: Expression) extends AddMonthsBase {
  override def left: Expression = startDate
  override def right: Expression = numMonths

  override def inputTypes: Seq[AbstractDataType] = Seq(DateType, IntegerType)

  override def prettyName: String = "add_months"

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): AddMonths =
    copy(startDate = newLeft, numMonths = newRight)
}

// Adds the year-month interval to the date
case class DateAddYMInterval(date: Expression, interval: Expression, nullOnError: Boolean = false)
  extends AddMonthsBase with NullOnErrorBinaryExpression {
  override def left: Expression = date
  override def right: Expression = interval

  override def inputTypes: Seq[AbstractDataType] = Seq(DateType, YearMonthIntervalType)

  override def toString: String = s"$left + $right"
  override def sql: String = s"${left.sql} + ${right.sql}"

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): DateAddYMInterval =
    copy(date = newLeft, interval = newRight)
}

// Adds the year-month interval to the timestamp
case class TimestampAddYMInterval(
    timestamp: Expression,
    interval: Expression,
    timeZoneId: Option[String] = None,
    nullOnError: Boolean = false)
  extends NullOnErrorBinaryExpression with TimeZoneAwareExpression with ExpectsInputTypes {
  override def nullIntolerant: Boolean = true

  def this(timestamp: Expression, interval: Expression) = this(timestamp, interval, None)

  override def left: Expression = timestamp
  override def right: Expression = interval

  override def toString: String = s"$left + $right"
  override def sql: String = s"${left.sql} + ${right.sql}"
  override def inputTypes: Seq[AbstractDataType] =
    Seq(TypeCollection(AnyTimestampType, AnyTimestampNanoType), YearMonthIntervalType)

  override def dataType: DataType = timestamp.dataType

  override def withTimeZone(timeZoneId: String): TimeZoneAwareExpression =
    copy(timeZoneId = Option(timeZoneId))

  @transient private lazy val zoneIdInEval: ZoneId = zoneIdForType(left.dataType)

  override def nullSafeEval(start: Any, months: Any): Any = left.dataType match {
    case _: AnyTimestampNanoType =>
      timestampNanosAddMonths(
        start.asInstanceOf[TimestampNanosVal], months.asInstanceOf[Int], zoneIdInEval,
        left.dataType, right.dataType)
    case _ =>
      timestampAddMonths(start.asInstanceOf[Long], months.asInstanceOf[Int], zoneIdInEval)
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val zid = ctx.addReferenceObj("zoneId", zoneIdInEval, classOf[ZoneId].getName)
    val dtu = DateTimeUtils.getClass.getName.stripSuffix("$")
    left.dataType match {
      case _: AnyTimestampNanoType =>
        val st = ctx.addReferenceObj("startType", left.dataType, classOf[DataType].getName)
        val it = ctx.addReferenceObj("intervalType", right.dataType, classOf[DataType].getName)
        defineCodeGen(ctx, ev, (sd, months) =>
          s"""$dtu.timestampNanosAddMonths($sd, $months, $zid, $st, $it)""")
      case _ =>
        defineCodeGen(ctx, ev, (micros, months) =>
          s"""$dtu.timestampAddMonths($micros, $months, $zid)""")
    }
  }

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): TimestampAddYMInterval =
    copy(timestamp = newLeft, interval = newRight)
}

/**
 * Returns number of months between times `timestamp1` and `timestamp2`.
 * If `timestamp1` is later than `timestamp2`, then the result is positive.
 * If `timestamp1` and `timestamp2` are on the same day of month, or both
 * are the last day of month, time of day will be ignored. Otherwise, the
 * difference is calculated based on 31 days per month, and rounded to
 * 8 digits unless roundOff=false.
 */
// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(timestamp1, timestamp2[, roundOff]) - If `timestamp1` is later than `timestamp2`, then the result
      is positive. If `timestamp1` and `timestamp2` are on the same day of month, or both
      are the last day of month, time of day will be ignored. Otherwise, the difference is
      calculated based on 31 days per month, and rounded to 8 digits unless roundOff=false.
  """,
  arguments = """
    Arguments:
      * timestamp1 - The first timestamp to compare.
        An expression that evaluates to a timestamp.
      * timestamp2 - The second timestamp to compare.
        An expression that evaluates to a timestamp.
      * roundOff - Whether to round off the result to 8 decimal places.
        An expression that evaluates to a boolean.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('1997-02-28 10:30:00', '1996-10-30');
       3.94959677
      > SELECT _FUNC_('1997-02-28 10:30:00', '1996-10-30', false);
       3.9495967741935485
      > SELECT _FUNC_(TIMESTAMP_NTZ '1997-02-28 10:30:00.123456789', TIMESTAMP_NTZ '1996-10-30 00:00:00');
       3.94959677
  """,
  group = "datetime_funcs",
  since = "1.5.0")
// scalastyle:on line.size.limit
case class MonthsBetween(
    date1: Expression,
    date2: Expression,
    roundOff: Expression,
    timeZoneId: Option[String] = None)
  extends TernaryExpression with TimeZoneAwareExpression with ImplicitCastInputTypes {
  override def nullIntolerant: Boolean = true

  def this(date1: Expression, date2: Expression) = this(date1, date2, Literal.TrueLiteral, None)

  def this(date1: Expression, date2: Expression, roundOff: Expression) =
    this(date1, date2, roundOff, None)

  override def first: Expression = date1
  override def second: Expression = date2
  override def third: Expression = roundOff

  // Nanosecond-precision timestamps are accepted alongside the microsecond types. The result is a
  // fraction of a month derived from the whole-day and whole-second parts of each operand, so the
  // sub-microsecond remainder cannot move it and each operand contributes only its epochMicros.
  override def inputTypes: Seq[AbstractDataType] = Seq(
    TypeCollection(AnyTimestampType, AnyTimestampNanoType),
    TypeCollection(AnyTimestampType, AnyTimestampNanoType),
    BooleanType)

  override def dataType: DataType = DoubleType

  override def withTimeZone(timeZoneId: String): TimeZoneAwareExpression =
    copy(timeZoneId = Option(timeZoneId))

  @transient private lazy val zoneIdInEval: ZoneId = zoneIdForType(date1.dataType)

  // For the nanosecond carrier the child value is a boxed TimestampNanosVal, so read its
  // epochMicros; for the microsecond timestamp types it is already a boxed Long.
  private def toMicros(value: Any): Long = value match {
    case v: TimestampNanosVal => v.epochMicros
    case n => n.asInstanceOf[Long]
  }

  override def nullSafeEval(t1: Any, t2: Any, roundOff: Any): Any = {
    DateTimeUtils.monthsBetween(
      toMicros(t1), toMicros(t2), roundOff.asInstanceOf[Boolean], zoneIdInEval)
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    // The nanosecond carrier exposes epochMicros as a public field; the microsecond types are
    // already primitive longs. Reduce each operand to microseconds before taking the difference.
    def toMicrosCode(e: Expression): String => String = e.dataType match {
      case _: AnyTimestampNanoType => c => s"$c.epochMicros"
      case _ => c => c
    }
    val micros1 = toMicrosCode(date1)
    val micros2 = toMicrosCode(date2)
    val zid = ctx.addReferenceObj("zoneId", zoneIdInEval, classOf[ZoneId].getName)
    val dtu = DateTimeUtils.getClass.getName.stripSuffix("$")
    defineCodeGen(ctx, ev, (d1, d2, roundOff) =>
      s"""$dtu.monthsBetween(${micros1(d1)}, ${micros2(d2)}, $roundOff, $zid)""")
  }

  override def prettyName: String = "months_between"

  override protected def withNewChildrenInternal(
      newFirst: Expression, newSecond: Expression, newThird: Expression): MonthsBetween =
    copy(date1 = newFirst, date2 = newSecond, roundOff = newThird)
}

/**
 * Parses a column to a date based on the given format.
 */
// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(date_str[, fmt]) - Parses the `date_str` expression with the `fmt` expression to
      a date. Returns null with invalid input. By default, it follows casting rules to a date if
      the `fmt` is omitted.
  """,
  arguments = """
    Arguments:
      * date_str - A string to be parsed to date.
        An expression that evaluates to a string, date, or timestamp.
      * fmt - Date format pattern to follow. See <a href="https://spark.apache.org/docs/latest/sql-ref-datetime-pattern.html">Datetime Patterns</a> for valid
              date and time format patterns.
        An expression that evaluates to a string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('2009-07-30 04:17:52');
       2009-07-30
      > SELECT _FUNC_('2016-12-31', 'yyyy-MM-dd');
       2016-12-31
  """,
  group = "datetime_funcs",
  since = "1.5.0")
// scalastyle:on line.size.limit
case class ParseToDate(
    left: Expression,
    format: Option[Expression],
    timeZoneId: Option[String] = None,
    ansiEnabled: Boolean = SQLConf.get.ansiEnabled)
  extends RuntimeReplaceable with ImplicitCastInputTypes with TimeZoneAwareExpression {

  override lazy val replacement: Expression = withOrigin(origin) {
    format.map { f =>
      Cast(GetTimestamp(left, f, TimestampType, "try_to_date", timeZoneId, ansiEnabled), DateType,
        timeZoneId, EvalMode.fromBoolean(ansiEnabled))
    }.getOrElse(Cast(left, DateType, timeZoneId,
      EvalMode.fromBoolean(ansiEnabled))) // backwards compatibility
  }

  def this(left: Expression, format: Expression) = {
    this(left, Option(format))
  }

  def this(left: Expression) = {
    this(left, None)
  }

  override def nodeName: String = "to_date"

  override def withTimeZone(timeZoneId: String): TimeZoneAwareExpression =
    copy(timeZoneId = Some(timeZoneId))

  override def nodePatternsInternal(): Seq[TreePattern] = Seq(RUNTIME_REPLACEABLE)

  override def children: Seq[Expression] = left +: format.toSeq

  override def inputTypes: Seq[AbstractDataType] = {
    // Note: ideally this function should only take string input, but we allow more types here to
    // be backward compatible.
    TypeCollection(
      StringTypeWithCollation(supportsTrimCollation = true),
        DateType,
        TimestampType,
        TimestampNTZType) +:
      format.map(_ => StringTypeWithCollation(supportsTrimCollation = true)).toSeq
  }

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): Expression = {
    if (format.isDefined) {
      copy(left = newChildren.head, format = Some(newChildren.last))
    } else {
      copy(left = newChildren.head)
    }
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(date_str[, fmt]) - Parses the `date_str` expression with the `fmt` expression to a date.
      The function always returns null on an invalid input with/without ANSI SQL mode enabled. By
      default, it follows casting rules to a date if the `fmt` is omitted.
  """,
  arguments = """
    Arguments:
      * date_str - A string to be parsed to date.
        An expression that evaluates to a string, date, or timestamp.
      * fmt - Date format pattern to follow. See <a href="https://spark.apache.org/docs/latest/sql-ref-datetime-pattern.html">Datetime Patterns</a> for valid
              date and time format patterns.
        An expression that evaluates to a string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('2016-12-31');
       2016-12-31
      > SELECT _FUNC_('2016-12-31', 'yyyy-MM-dd');
       2016-12-31
      > SELECT _FUNC_('foo', 'yyyy-MM-dd');
       NULL
  """,
  group = "datetime_funcs",
  since = "4.1.0")
// scalastyle:on line.size.limit
object TryToDateExpressionBuilder extends ExpressionBuilder {
  override def build(funcName: String, expressions: Seq[Expression]): Expression = {
    val numArgs = expressions.length
    if (numArgs == 1 || numArgs == 2) {
      ParseToDate(
        expressions.head,
        expressions.drop(1).lastOption,
        ansiEnabled = false)
    } else {
      throw QueryCompilationErrors.wrongNumArgsError(funcName, Seq(1, 2), numArgs)
    }
  }
}

/**
 * Parses a column to a timestamp based on the supplied format.
 */
// scalastyle:off line.size.limit line.contains.tab
@ExpressionDescription(
  usage = """
    _FUNC_(timestamp_str[, fmt]) - Parses the `timestamp_str` expression with the `fmt` expression
      to a timestamp. Returns null with invalid input. By default, it follows casting rules to
      a timestamp if the `fmt` is omitted. The result data type is consistent with the value of
      configuration `spark.sql.timestampType`.

    _FUNC_(timestamp_str, fmt, precision) - Parses the `timestamp_str` expression with the `fmt` expression
      to a timestamp with the given fractional-seconds precision. A precision in [7, 9] returns a nanosecond-precision
      TIMESTAMP_LTZ(precision) or TIMESTAMP_NTZ(precision), following `spark.sql.timestampType`, and requires
      spark.sql.timestampNanosTypes.enabled to be true; precision 6 returns the microsecond timestamp.
  """,
  arguments = """
    Arguments:
      * timestamp_str - A string to be parsed to timestamp.
        An expression that evaluates to a string, date, timestamp, or numeric.
        If `fmt` is specified, a numeric input is cast to a string and then parsed with `fmt`.
        A nanosecond-precision timestamp keeps its precision if `precision` is omitted.
      * fmt - Timestamp format pattern to follow. See <a href="https://spark.apache.org/docs/latest/sql-ref-datetime-pattern.html">Datetime Patterns</a> for valid
              date and time format patterns.
        An expression that evaluates to a string.
      * precision - An optional integer literal, either 6 or a value in [7, 9]. Fractional digits
        beyond `precision` are truncated.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('2016-12-31 00:12:00');
       2016-12-31 00:12:00
      > SELECT _FUNC_('2016-12-31', 'yyyy-MM-dd');
       2016-12-31 00:00:00
      > SET spark.sql.timestampNanosTypes.enabled=true;
      spark.sql.timestampNanosTypes.enabled	true
      > SELECT _FUNC_('2016-12-31 00:12:00.123456789', 'yyyy-MM-dd HH:mm:ss.SSSSSSSSS', 9);
       2016-12-31 00:12:00.123456789
  """,
  group = "datetime_funcs",
  since = "2.2.0")
// scalastyle:on line.size.limit line.contains.tab
object ParseToTimestampExpressionBuilder extends ExpressionBuilder {
  override def build(funcName: String, expressions: Seq[Expression]): Expression =
    ParseToTimestampBuilder.build(funcName, expressions, SQLConf.get.timestampType)
}

/**
 * Parses a column to a timestamp based on the supplied format. Without a format, it casts the
 * input to `dataType`.
 */
case class ParseToTimestamp(
    left: Expression,
    format: Option[Expression],
    override val dataType: DataType,
    timeZoneId: Option[String] = None,
    failOnError: Boolean = SQLConf.get.ansiEnabled)
  extends RuntimeReplaceable with ImplicitCastInputTypes with TimeZoneAwareExpression {

  override lazy val replacement: Expression = withOrigin(origin) {
    format.filterNot(_ => castsNanos).map { f =>
      GetTimestamp(left, f, dataType, "try_to_timestamp", timeZoneId, failOnError = failOnError)
    }.getOrElse(Cast(left, dataType, timeZoneId, ansiEnabled = failOnError))
  }

  // The format only applies to a string, so a DATE or timestamp input converted to or from a
  // nanosecond type is cast, as without a format.
  private def castsNanos: Boolean = left.resolved && !left.dataType.isInstanceOf[StringType] &&
    Seq(left.dataType, dataType).exists(_.isInstanceOf[AnyTimestampNanoType])

  def this(left: Expression, format: Expression) = {
    this(left, Option(format), SQLConf.get.timestampType)
  }

  def this(left: Expression) =
    this(left, None, SQLConf.get.timestampType)

  override def nodeName: String = "to_timestamp"

  override def nodePatternsInternal(): Seq[TreePattern] = Seq(RUNTIME_REPLACEABLE)

  override def withTimeZone(timeZoneId: String): TimeZoneAwareExpression =
    copy(timeZoneId = Some(timeZoneId))

  override def children: Seq[Expression] = left +: format.toSeq

  override def inputTypes: Seq[AbstractDataType] = {
    // Note: ideally this function should only take string input, but we allow more types here to
    // be backward compatible.
    val types = Seq(
      StringTypeWithCollation(
        supportsTrimCollation = true),
        DateType,
        TimestampType,
        TimestampNTZType)
    // NumericType is only accepted without a format, where `replacement` is a plain Cast. With a
    // format, `replacement` is GetTimestamp, which does not accept numeric inputs, so numeric
    // inputs are implicitly cast to string and parsed with the format instead.
    val acceptsNumeric = dataType.isInstanceOf[TimestampType] && format.isEmpty
    // Nanosecond timestamps go last so they never change how the other inputs are coerced.
    TypeCollection(
      (if (acceptsNumeric) types :+ NumericType else types) :+ AnyTimestampNanoType: _*
    ) +: format.map(_ => StringTypeWithCollation(supportsTrimCollation = true)).toSeq
  }

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): Expression = {
    if (format.isDefined) {
      copy(left = newChildren.head, format = Some(newChildren.last))
    } else {
      copy(left = newChildren.head)
    }
  }
}

trait TruncInstant extends BinaryExpression with ImplicitCastInputTypes {
  val instant: Expression
  val format: Expression
  override def nullable: Boolean = true

  private lazy val truncLevel: Int =
    DateTimeUtils.parseTruncLevel(format.eval().asInstanceOf[UTF8String])

  /**
   * @param input internalRow (time)
   * @param minLevel Minimum level that can be used for truncation (e.g WEEK for Date input)
   * @param truncFunc function: (time, level) => time
   */
  protected def evalHelper(input: InternalRow, minLevel: Int)(
    truncFunc: (Any, Int) => Any): Any = {
    val level = if (format.foldable) {
      truncLevel
    } else {
      DateTimeUtils.parseTruncLevel(format.eval(input).asInstanceOf[UTF8String])
    }
    if (level < minLevel) {
      // unknown format or too small level
      null
    } else {
      val t = instant.eval(input)
      if (t == null) {
        null
      } else {
        truncFunc(t, level)
      }
    }
  }

  protected def codeGenHelper(
      ctx: CodegenContext,
      ev: ExprCode,
      minLevel: Int,
      orderReversed: Boolean = false)(
      truncFunc: (String, String) => String)
    : ExprCode = {
    val dtu = DateTimeUtils.getClass.getName.stripSuffix("$")

    val javaType = CodeGenerator.javaType(dataType)
    // `truncLevel` evaluates the format, so use it only if the format evaluates without an error.
    if (ExprUtils.tryEvalFoldable(format).isDefined) {
      if (truncLevel < minLevel) {
        ev.copy(code = code"""
          boolean ${ev.isNull} = true;
          $javaType ${ev.value} = ${CodeGenerator.defaultValue(dataType)};""")
      } else {
        val t = instant.genCode(ctx)
        val truncFuncStr = truncFunc(t.value, truncLevel.toString)
        ev.copy(code = code"""
          ${t.code}
          boolean ${ev.isNull} = ${t.isNull};
          $javaType ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
          if (!${ev.isNull}) {
            ${ev.value} = $dtu.$truncFuncStr;
          }""")
      }
    } else {
      nullSafeCodeGen(ctx, ev, (left, right) => {
        val form = ctx.freshName("form")
        val (dateVal, fmt) = if (orderReversed) {
          (right, left)
        } else {
          (left, right)
        }
        val truncFuncStr = truncFunc(dateVal, form)
        s"""
          int $form = $dtu.parseTruncLevel($fmt);
          if ($form < $minLevel) {
            ${ev.isNull} = true;
          } else {
            ${ev.value} = $dtu.$truncFuncStr
          }
        """
      })
    }
  }
}

/**
 * Returns date truncated to the unit specified by the format.
 */
// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(date, fmt) - Returns `date` with the time portion of the day truncated to the unit specified by the format model `fmt`.
      If the result is earlier than the minimum DATE `-5877641-06-23`, the function fails with `DATETIME_OVERFLOW` regardless of `spark.sql.ansi.enabled`.
  """,
  arguments = """
    Arguments:
      * date - date value or valid date string
        An expression that evaluates to a date.
      * fmt - the format representing the unit to be truncated to
          - "YEAR", "YYYY", "YY" - truncate to the first date of the year that the `date` falls in
          - "QUARTER" - truncate to the first date of the quarter that the `date` falls in
          - "MONTH", "MM", "MON" - truncate to the first date of the month that the `date` falls in
          - "WEEK" - truncate to the Monday of the week that the `date` falls in
        An expression that evaluates to a string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('2019-08-04', 'week');
       2019-07-29
      > SELECT _FUNC_('2019-08-04', 'quarter');
       2019-07-01
      > SELECT _FUNC_('2009-02-12', 'MM');
       2009-02-01
      > SELECT _FUNC_('2015-10-27', 'YEAR');
       2015-01-01
  """,
  group = "datetime_funcs",
  since = "1.5.0")
// scalastyle:on line.size.limit
case class TruncDate(date: Expression, format: Expression)
  extends TruncInstant {
  override def left: Expression = date
  override def right: Expression = format

  override def inputTypes: Seq[AbstractDataType] =
    Seq(DateType, StringTypeWithCollation(supportsTrimCollation = true))
  override def dataType: DataType = DateType
  override def prettyName: String = "trunc"
  override val instant = date

  override def eval(input: InternalRow): Any = {
    evalHelper(input, minLevel = MIN_LEVEL_OF_DATE_TRUNC) { (d: Any, level: Int) =>
      DateTimeUtils.truncDate(d.asInstanceOf[Int], level)
    }
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    codeGenHelper(ctx, ev, minLevel = MIN_LEVEL_OF_DATE_TRUNC) {
      (date: String, fmt: String) => s"truncDate($date, $fmt);"
    }
  }

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): TruncDate =
    copy(date = newLeft, format = newRight)
}

/**
 * Returns timestamp truncated to the unit specified by the format.
 */
// scalastyle:off line.size.limit line.contains.tab
@ExpressionDescription(
  usage = """
    _FUNC_(fmt, ts) - Returns timestamp `ts` truncated to the unit specified by the format model `fmt`.
  """,
  arguments = """
    Arguments:
      * fmt - the format representing the unit to be truncated to
          - "YEAR", "YYYY", "YY" - truncate to the first date of the year that the `ts` falls in, the time part will be zero out
          - "QUARTER" - truncate to the first date of the quarter that the `ts` falls in, the time part will be zero out
          - "MONTH", "MM", "MON" - truncate to the first date of the month that the `ts` falls in, the time part will be zero out
          - "WEEK" - truncate to the Monday of the week that the `ts` falls in, the time part will be zero out
          - "DAY", "DD" - zero out the time part
          - "HOUR" - zero out the minute and second with fraction part
          - "MINUTE"- zero out the second with fraction part
          - "SECOND" -  zero out the second fraction part
          - "MILLISECOND" - zero out the microseconds
          - "MICROSECOND" - everything remains
        An expression that evaluates to a string.
      * ts - datetime value or valid timestamp string
        An expression that evaluates to a timestamp.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('YEAR', '2015-03-05T09:32:05.359');
       2015-01-01 00:00:00
      > SELECT _FUNC_('MM', '2015-03-05T09:32:05.359');
       2015-03-01 00:00:00
      > SELECT _FUNC_('DD', '2015-03-05T09:32:05.359');
       2015-03-05 00:00:00
      > SELECT _FUNC_('HOUR', '2015-03-05T09:32:05.359');
       2015-03-05 09:00:00
      > SELECT _FUNC_('MILLISECOND', '2015-03-05T09:32:05.123456');
       2015-03-05 09:32:05.123
      > SET spark.sql.timestampNanosTypes.enabled=true;
      spark.sql.timestampNanosTypes.enabled	true
      > SELECT _FUNC_('MICROSECOND', TIMESTAMP_NTZ '2015-03-05 09:32:05.123456789');
       2015-03-05 09:32:05.123456
  """,
  group = "datetime_funcs",
  since = "2.3.0")
// scalastyle:on line.size.limit line.contains.tab
case class TruncTimestamp(
    format: Expression,
    timestamp: Expression,
    timeZoneId: Option[String] = None)
  extends TruncInstant with TimeZoneAwareExpression {
  override def left: Expression = format
  override def right: Expression = timestamp

  override def inputTypes: Seq[AbstractDataType] =
    Seq(
      StringTypeWithCollation(supportsTrimCollation = true),
      TypeCollection(TimestampType, AnyTimestampNanoType))
  override def dataType: DataType = timestamp.dataType match {
    case _: AnyTimestampNanoType => timestamp.dataType
    case _ => TimestampType
  }
  override def prettyName: String = "date_trunc"
  override val instant = timestamp
  override def withTimeZone(timeZoneId: String): TimeZoneAwareExpression =
    copy(timeZoneId = Option(timeZoneId))

  // TIMESTAMP_NTZ(p) carries wall-clock fields (evaluated at UTC); TIMESTAMP_LTZ(p) and the
  // microsecond TimestampType use the session zone. For micro NTZ the analyzer casts to LTZ
  // micro before eval, so this reduces to `zoneId`.
  @transient private lazy val zoneIdInEval: ZoneId = zoneIdForType(timestamp.dataType)

  def this(format: Expression, timestamp: Expression) = this(format, timestamp, None)

  override def eval(input: InternalRow): Any = {
    evalHelper(input, minLevel = MIN_LEVEL_OF_TIMESTAMP_TRUNC) { (t: Any, level: Int) =>
      timestamp.dataType match {
        case _: AnyTimestampNanoType =>
          DateTimeUtils.truncTimestampNanos(t.asInstanceOf[TimestampNanosVal], level, zoneIdInEval)
        case _ =>
          DateTimeUtils.truncTimestamp(t.asInstanceOf[Long], level, zoneIdInEval)
      }
    }
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val zid = ctx.addReferenceObj("zoneId", zoneIdInEval, classOf[ZoneId].getName)
    codeGenHelper(ctx, ev, minLevel = MIN_LEVEL_OF_TIMESTAMP_TRUNC, true) {
      (date: String, fmt: String) =>
        timestamp.dataType match {
          case _: AnyTimestampNanoType => s"truncTimestampNanos($date, $fmt, $zid);"
          case _ => s"truncTimestamp($date, $fmt, $zid);"
        }
    }
  }

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): TruncTimestamp =
    copy(format = newLeft, timestamp = newRight)
}

/**
 * Returns the number of days from startDate to endDate.
 */
@ExpressionDescription(
  usage = """_FUNC_(endDate, startDate) - Returns the number of days from `startDate` to `endDate`.
      If that number does not fit in an INT, the function fails with `DATETIME_OVERFLOW`
      regardless of `spark.sql.ansi.enabled`.
      """,
  arguments = """
    Arguments:
      * endDate - The end date to count days up to.
        An expression that evaluates to a date.
      * startDate - The start date to count days from.
        An expression that evaluates to a date.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('2009-07-31', '2009-07-30');
       1

      > SELECT _FUNC_('2009-07-30', '2009-07-31');
       -1
  """,
  group = "datetime_funcs",
  since = "1.5.0")
case class DateDiff(endDate: Expression, startDate: Expression)
  extends BinaryExpression with ImplicitCastInputTypes with DateArithmeticQueryContext {
  override def nullIntolerant: Boolean = true

  override def left: Expression = endDate
  override def right: Expression = startDate
  override def inputTypes: Seq[AbstractDataType] = Seq(DateType, DateType)
  override def dataType: DataType = IntegerType

  override def nullSafeEval(end: Any, start: Any): Any = {
    DateTimeUtils.daysBetween(end.asInstanceOf[Int], start.asInstanceOf[Int], getContextOrNull())
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val dtu = DateTimeUtils.getClass.getName.stripSuffix("$")
    val errorContext = getContextOrNullCode(ctx)
    defineCodeGen(ctx, ev, (end, start) => s"$dtu.daysBetween($end, $start, $errorContext)")
  }

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): DateDiff =
    copy(endDate = newLeft, startDate = newRight)
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(year, month, day) - Create date from year, month and day fields. If the configuration `spark.sql.ansi.enabled` is false, the function returns NULL on invalid inputs. Otherwise, it will throw an error instead.",
  arguments = """
    Arguments:
      * year - the year to represent, from 1 to 9999
        An expression that evaluates to an integer.
      * month - the month-of-year to represent, from 1 (January) to 12 (December)
        An expression that evaluates to an integer.
      * day - the day-of-month to represent, from 1 to 31
        An expression that evaluates to an integer.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(2013, 7, 15);
       2013-07-15
      > SELECT _FUNC_(2019, 7, NULL);
       NULL
  """,
  group = "datetime_funcs",
  since = "3.0.0")
// scalastyle:on line.size.limit
case class MakeDate(
    year: Expression,
    month: Expression,
    day: Expression,
    failOnError: Boolean = SQLConf.get.ansiEnabled)
  extends TernaryExpression with ImplicitCastInputTypes {
  override def nullIntolerant: Boolean = true

  def this(year: Expression, month: Expression, day: Expression) =
    this(year, month, day, SQLConf.get.ansiEnabled)

  override def first: Expression = year
  override def second: Expression = month
  override def third: Expression = day
  override def inputTypes: Seq[AbstractDataType] = Seq(IntegerType, IntegerType, IntegerType)
  override def dataType: DataType = DateType
  override def nullable: Boolean = if (failOnError) children.exists(_.nullable) else true

  override def nullSafeEval(year: Any, month: Any, day: Any): Any = {
    if (failOnError) {
      DateTimeExpressionUtils.makeDateExact(
        year.asInstanceOf[Int], month.asInstanceOf[Int], day.asInstanceOf[Int])
    } else {
      try {
        val ld = LocalDate.of(
          year.asInstanceOf[Int], month.asInstanceOf[Int], day.asInstanceOf[Int])
        localDateToDays(ld)
      } catch {
        case _: java.time.DateTimeException => null
      }
    }
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    if (failOnError) {
      val utils = classOf[DateTimeExpressionUtils].getName
      defineCodeGen(ctx, ev, (year, month, day) =>
        s"$utils.makeDateExact($year, $month, $day)")
    } else {
      val dtu = DateTimeUtils.getClass.getName.stripSuffix("$")
      nullSafeCodeGen(ctx, ev, (year, month, day) => {
        s"""
        try {
          ${ev.value} = $dtu.localDateToDays(java.time.LocalDate.of($year, $month, $day));
        } catch (java.time.DateTimeException e) {
          ${ev.isNull} = true;
        }"""
      })
    }
  }

  override def prettyName: String = "make_date"

  override protected def withNewChildrenInternal(
      newFirst: Expression, newSecond: Expression, newThird: Expression): MakeDate =
    copy(year = newFirst, month = newSecond, day = newThird)
}

case class MakeTimestampNTZ(left: Expression, right: Expression, nullOnError: Boolean = false)
  extends BinaryExpression
  with RuntimeReplaceable
  with ExpectsInputTypes {

  // With `nullOnError`, for `try_make_timestamp_ntz`, a timestamp that overflows gives NULL.
  override def replacement: Expression = StaticInvoke(
    classOf[DateTimeUtils.type],
    TimestampNTZType,
    if (nullOnError) "makeTimestampNTZOrNull" else "makeTimestampNTZ",
    Seq(left, right),
    Seq(left.dataType, right.dataType)
  )

  override def inputTypes: Seq[AbstractDataType] = Seq(DateType, AnyTimeType)

  // `try_make_timestamp_ntz` sets its own name as the alias.
  override def prettyName: String =
    getTagValue(FunctionRegistry.FUNC_ALIAS).getOrElse("make_timestamp_ntz")

  override protected def stringArgs: Iterator[Any] = Iterator(left, right)

  override protected def withNewChildrenInternal(
    newLeft: Expression, newRight: Expression): Expression = {
    copy(left = newLeft, right = newRight)
  }
}

/**
 * Creates a nanosecond-precision `TIMESTAMP_NTZ(precision)` (precision in [7, 9]) from a date and
 * a local time, preserving the time's sub-microsecond digits up to `precision`. This is the
 * nanosecond counterpart of [[MakeTimestampNTZ]]. It is an internal expression used by
 * [[org.apache.spark.sql.catalyst.optimizer.ComputeCurrentTime]] to rewrite
 * `CAST(time AS TIMESTAMP_NTZ(precision))` with a query-stable current date; it is not registered
 * as a SQL function.
 */
case class MakeTimestampNTZNanos(left: Expression, right: Expression, precision: Int)
  extends BinaryExpression
  with RuntimeReplaceable
  with ExpectsInputTypes {

  override def replacement: Expression = StaticInvoke(
    classOf[DateTimeUtils.type],
    TimestampNTZNanosType(precision),
    "makeTimestampNTZNanos",
    Seq(left, right, Literal(precision)),
    Seq(left.dataType, right.dataType, IntegerType)
  )

  override def inputTypes: Seq[AbstractDataType] = Seq(DateType, AnyTimeType)

  override def prettyName: String = "make_timestamp_ntz_nanos"

  override protected def withNewChildrenInternal(
    newLeft: Expression, newRight: Expression): Expression = {
    copy(left = newLeft, right = newRight)
  }
}

/**
 * Creates a `TIMESTAMP_LTZ` (micro `TimestampType`) from a date and a local time interpreted in the
 * session time zone. This is the LTZ counterpart of [[MakeTimestampNTZ]]; because the result is an
 * absolute instant it is time-zone aware. It is an internal expression used by
 * [[org.apache.spark.sql.catalyst.optimizer.ComputeCurrentTime]] to rewrite
 * `CAST(time AS TIMESTAMP_LTZ)` with a query-stable current date; it is not registered as a SQL
 * function.
 */
case class MakeTimestampLTZ(
    left: Expression,
    right: Expression,
    timeZoneId: Option[String] = None)
  extends BinaryExpression
  with RuntimeReplaceable
  with ExpectsInputTypes
  with TimeZoneAwareExpression {

  override lazy val replacement: Expression = StaticInvoke(
    classOf[DateTimeUtils.type],
    TimestampType,
    "makeTimestamp",
    Seq(left, right, Literal.create(zoneId.getId, StringType)),
    Seq(left.dataType, right.dataType, StringType)
  )

  override def inputTypes: Seq[AbstractDataType] = Seq(DateType, AnyTimeType)

  override def prettyName: String = "make_timestamp_ltz"

  // TimeZoneAwareExpression's `final override val nodePatterns` wins in linearization and would
  // otherwise drop RUNTIME_REPLACEABLE; re-add it via this hook, mirroring the other
  // RuntimeReplaceable + TimeZoneAwareExpression siblings (e.g. ParseToDate, ParseToTimestamp).
  override def nodePatternsInternal(): Seq[TreePattern] = Seq(RUNTIME_REPLACEABLE)

  override def withTimeZone(timeZoneId: String): TimeZoneAwareExpression =
    copy(timeZoneId = Option(timeZoneId))

  override protected def withNewChildrenInternal(
    newLeft: Expression, newRight: Expression): Expression = {
    copy(left = newLeft, right = newRight)
  }
}

/**
 * Creates a nanosecond-precision `TIMESTAMP_LTZ(precision)` (precision in [7, 9]) from a date and a
 * local time interpreted in the session time zone, preserving the time's sub-microsecond digits up
 * to `precision`. This is the nanosecond, time-zone aware counterpart of [[MakeTimestampLTZ]]. It
 * is an internal expression used by [[org.apache.spark.sql.catalyst.optimizer.ComputeCurrentTime]]
 * to rewrite `CAST(time AS TIMESTAMP_LTZ(precision))` with a query-stable current date; it is not
 * registered as a SQL function.
 */
case class MakeTimestampLTZNanos(
    left: Expression,
    right: Expression,
    precision: Int,
    timeZoneId: Option[String] = None)
  extends BinaryExpression
  with RuntimeReplaceable
  with ExpectsInputTypes
  with TimeZoneAwareExpression {

  override lazy val replacement: Expression = StaticInvoke(
    classOf[DateTimeUtils.type],
    TimestampLTZNanosType(precision),
    "makeTimestampLTZNanos",
    Seq(left, right, Literal(precision), Literal.create(zoneId.getId, StringType)),
    Seq(left.dataType, right.dataType, IntegerType, StringType)
  )

  override def inputTypes: Seq[AbstractDataType] = Seq(DateType, AnyTimeType)

  override def prettyName: String = "make_timestamp_ltz_nanos"

  // See MakeTimestampLTZ: re-add RUNTIME_REPLACEABLE that TimeZoneAwareExpression's final
  // nodePatterns would otherwise drop in linearization.
  override def nodePatternsInternal(): Seq[TreePattern] = Seq(RUNTIME_REPLACEABLE)

  override def withTimeZone(timeZoneId: String): TimeZoneAwareExpression =
    copy(timeZoneId = Option(timeZoneId))

  override protected def withNewChildrenInternal(
    newLeft: Expression, newRight: Expression): Expression = {
    copy(left = newLeft, right = newRight)
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(year, month, day, hour, min, sec) - Create local date-time from year, month, day, hour, min, sec fields. If the configuration `spark.sql.ansi.enabled` is false, the function returns NULL on invalid inputs. Otherwise, it will throw an error instead.

    _FUNC_(date, time) - Create a local date-time from date and time fields.
    """,
  arguments = """
    Arguments:
      * year - the year to represent, from 1 to 9999
        An expression that evaluates to an integer.
      * month - the month-of-year to represent, from 1 (January) to 12 (December)
        An expression that evaluates to an integer.
      * day - the day-of-month to represent, from 1 to 31
        An expression that evaluates to an integer.
      * hour - the hour-of-day to represent, from 0 to 23
        An expression that evaluates to an integer.
      * min - the minute-of-hour to represent, from 0 to 59
        An expression that evaluates to an integer.
      * sec - the second-of-minute and its micro-fraction to represent, from
              0 to 60. If the sec argument equals to 60, the seconds field is set
              to 0 and 1 minute is added to the final timestamp.
        An expression that evaluates to a decimal.
      * date - a date to represent, from 0001-01-01 to 9999-12-31
        An expression that evaluates to a date.
      * time - a local time to represent, from 00:00:00 to 23:59:59.999999
        An expression that evaluates to a time.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(2014, 12, 28, 6, 30, 45.887);
       2014-12-28 06:30:45.887
      > SELECT _FUNC_(2019, 6, 30, 23, 59, 60);
       2019-07-01 00:00:00
      > SELECT _FUNC_(null, 7, 22, 15, 30, 0);
       NULL
      > SELECT _FUNC_(DATE'2014-12-28', TIME'6:30:45.887');
       2014-12-28 06:30:45.887
  """,
  group = "datetime_funcs",
  since = "3.4.0")
// scalastyle:on line.size.limit
object MakeTimestampNTZExpressionBuilder extends ExpressionBuilder {
  override def build(funcName: String, expressions: Seq[Expression]): Expression = {
    val numArgs = expressions.length
    if (numArgs == 2) {
      MakeTimestampNTZ(expressions(0), expressions(1))
    } else if (numArgs == 6) {
      MakeTimestamp(
        expressions(0),
        expressions(1),
        expressions(2),
        expressions(3),
        expressions(4),
        expressions(5),
        dataType = TimestampNTZType)
    } else {
      throw QueryCompilationErrors.wrongNumArgsError(funcName, Seq(2, 6), numArgs)
    }
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(year, month, day, hour, min, sec) - Try to create local date-time from year, month, day, hour, min, sec fields. The function returns NULL on invalid inputs.

    _FUNC_(date, time) - Create a local date-time from date and time fields.
    """,
  arguments = """
    Arguments:
      * year - the year to represent, from 1 to 9999
        An expression that evaluates to an integer.
      * month - the month-of-year to represent, from 1 (January) to 12 (December)
        An expression that evaluates to an integer.
      * day - the day-of-month to represent, from 1 to 31
        An expression that evaluates to an integer.
      * hour - the hour-of-day to represent, from 0 to 23
        An expression that evaluates to an integer.
      * min - the minute-of-hour to represent, from 0 to 59
        An expression that evaluates to an integer.
      * sec - the second-of-minute and its micro-fraction to represent, from
              0 to 60. If the sec argument equals to 60, the seconds field is set
              to 0 and 1 minute is added to the final timestamp.
        An expression that evaluates to a decimal.
      * date - a date to represent, from 0001-01-01 to 9999-12-31
        An expression that evaluates to a date.
      * time - a local time to represent, from 00:00:00 to 23:59:59.999999
        An expression that evaluates to a time.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(2014, 12, 28, 6, 30, 45.887);
       2014-12-28 06:30:45.887
      > SELECT _FUNC_(2019, 6, 30, 23, 59, 60);
       2019-07-01 00:00:00
      > SELECT _FUNC_(null, 7, 22, 15, 30, 0);
       NULL
      > SELECT _FUNC_(2024, 13, 22, 15, 30, 0);
       NULL
      > SELECT _FUNC_(DATE'2014-12-28', TIME'6:30:45.887');
       2014-12-28 06:30:45.887
  """,
  group = "datetime_funcs",
  since = "4.0.0")
// scalastyle:on line.size.limit
object TryMakeTimestampNTZExpressionBuilder extends ExpressionBuilder {
  override def build(funcName: String, expressions: Seq[Expression]): Expression = {
    val numArgs = expressions.length
    if (numArgs == 2) {
      MakeTimestampNTZ(expressions(0), expressions(1), nullOnError = true)
    } else if (numArgs == 6) {
      MakeTimestamp(
        expressions(0),
        expressions(1),
        expressions(2),
        expressions(3),
        expressions(4),
        expressions(5),
        dataType = TimestampNTZType,
        failOnError = false)
    } else {
      throw QueryCompilationErrors.wrongNumArgsError(funcName, Seq(6), numArgs)
    }
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(year, month, day, hour, min, sec[, timezone]) - Create the current timestamp with local time zone from year, month, day, hour, min, sec and (optional) timezone fields. If the configuration `spark.sql.ansi.enabled` is false, the function returns NULL on invalid inputs. Otherwise, it will throw an error instead.

    _FUNC_(date, time[, timezone]) - Create a local date-time from date, time and (optional) timezone fields.
    """,
  arguments = """
    Arguments:
      * year - the year to represent, from 1 to 9999
        An expression that evaluates to an integer.
      * month - the month-of-year to represent, from 1 (January) to 12 (December)
        An expression that evaluates to an integer.
      * day - the day-of-month to represent, from 1 to 31
        An expression that evaluates to an integer.
      * hour - the hour-of-day to represent, from 0 to 23
        An expression that evaluates to an integer.
      * min - the minute-of-hour to represent, from 0 to 59
        An expression that evaluates to an integer.
      * sec - the second-of-minute and its micro-fraction to represent, from
              0 to 60. If the sec argument equals to 60, the seconds field is set
              to 0 and 1 minute is added to the final timestamp.
        An expression that evaluates to a decimal.
      * timezone - the time zone identifier. For example, CET, UTC and etc.
        An expression that evaluates to a string.
      * date - a date to represent, from 0001-01-01 to 9999-12-31
        An expression that evaluates to a date.
      * time - a local time to represent, from 00:00:00 to 23:59:59.999999
        An expression that evaluates to a time.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(2014, 12, 28, 6, 30, 45.887);
       2014-12-28 06:30:45.887
      > SELECT _FUNC_(2014, 12, 28, 6, 30, 45.887, 'CET');
       2014-12-27 21:30:45.887
      > SELECT _FUNC_(2019, 6, 30, 23, 59, 60);
       2019-07-01 00:00:00
      > SELECT _FUNC_(null, 7, 22, 15, 30, 0);
       NULL
      > SELECT _FUNC_(DATE'2014-12-28', TIME'6:30:45.887');
       2014-12-28 06:30:45.887
      > SELECT _FUNC_(DATE'2014-12-28', TIME'6:30:45.887', 'CET');
       2014-12-27 21:30:45.887
  """,
  group = "datetime_funcs",
  since = "3.4.0")
// scalastyle:on line.size.limit
object MakeTimestampLTZExpressionBuilder extends ExpressionBuilder {
  override def build(funcName: String, expressions: Seq[Expression]): Expression = {
    val numArgs = expressions.length
    if (numArgs == 2 || numArgs == 3) {
      // Overload for: date, time[, timezone].
      MakeTimestampFromDateTime(
        expressions(0),
        Some(expressions(1)),
        expressions.drop(2).lastOption
      )
    }
    else if (numArgs == 6 || numArgs == 7) {
      // Overload for: year, month, day, hour, min, sec[, timezone].
      MakeTimestamp(
        expressions(0),
        expressions(1),
        expressions(2),
        expressions(3),
        expressions(4),
        expressions(5),
        expressions.drop(6).lastOption,
        dataType = TimestampType)
    } else {
      throw QueryCompilationErrors.wrongNumArgsError(funcName, Seq(2, 6), numArgs)
    }
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(year, month, day, hour, min, sec[, timezone]) - Try to create the current timestamp with local time zone from year, month, day, hour, min, sec and (optional) timezone fields. The function returns NULL on invalid inputs.

    _FUNC_(date, time[, timezone]) - Try to create the current timestamp with local time zone from date, time and (optional) timezone fields.
    """,
  arguments = """
    Arguments:
      * year - the year to represent, from 1 to 9999
        An expression that evaluates to an integer.
      * month - the month-of-year to represent, from 1 (January) to 12 (December)
        An expression that evaluates to an integer.
      * day - the day-of-month to represent, from 1 to 31
        An expression that evaluates to an integer.
      * hour - the hour-of-day to represent, from 0 to 23
        An expression that evaluates to an integer.
      * min - the minute-of-hour to represent, from 0 to 59
        An expression that evaluates to an integer.
      * sec - the second-of-minute and its micro-fraction to represent, from
              0 to 60. If the sec argument equals to 60, the seconds field is set
              to 0 and 1 minute is added to the final timestamp.
        An expression that evaluates to a decimal.
      * timezone - the time zone identifier. For example, CET, UTC and etc.
        An expression that evaluates to a string.
      * date - a date to represent, from 0001-01-01 to 9999-12-31
        An expression that evaluates to a date.
      * time - a local time to represent, from 00:00:00 to 23:59:59.999999
        An expression that evaluates to a time.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(2014, 12, 28, 6, 30, 45.887);
       2014-12-28 06:30:45.887
      > SELECT _FUNC_(2014, 12, 28, 6, 30, 45.887, 'CET');
       2014-12-27 21:30:45.887
      > SELECT _FUNC_(2019, 6, 30, 23, 59, 60);
       2019-07-01 00:00:00
      > SELECT _FUNC_(null, 7, 22, 15, 30, 0);
       NULL
      > SELECT _FUNC_(2024, 13, 22, 15, 30, 0);
       NULL
      > SELECT _FUNC_(DATE'2014-12-28', TIME'6:30:45.887');
       2014-12-28 06:30:45.887
      > SELECT _FUNC_(DATE'2014-12-28', TIME'6:30:45.887', 'CET');
       2014-12-27 21:30:45.887
  """,
  group = "datetime_funcs",
  since = "4.0.0")
// scalastyle:on line.size.limit
object TryMakeTimestampLTZExpressionBuilder extends ExpressionBuilder {
  override def build(funcName: String, expressions: Seq[Expression]): Expression = {
    val numArgs = expressions.length
    if (numArgs == 2 || numArgs == 3) {
      // Overload for: date, time[, timezone].
      MakeTimestampFromDateTime(
        expressions(0),
        Some(expressions(1)),
        expressions.drop(2).lastOption
      )
    } else if (numArgs == 6 || numArgs == 7) {
      MakeTimestamp(
        expressions(0),
        expressions(1),
        expressions(2),
        expressions(3),
        expressions(4),
        expressions(5),
        expressions.drop(6).lastOption,
        dataType = TimestampType,
        failOnError = false)
    } else {
      throw QueryCompilationErrors.wrongNumArgsError(funcName, Seq(6), numArgs)
    }
  }
}

case class MakeTimestamp(
    year: Expression,
    month: Expression,
    day: Expression,
    hour: Expression,
    min: Expression,
    sec: Expression,
    timezone: Option[Expression] = None,
    timeZoneId: Option[String] = None,
    failOnError: Boolean = SQLConf.get.ansiEnabled,
    override val dataType: DataType = SQLConf.get.timestampType)
  extends SeptenaryExpression with TimeZoneAwareExpression with ImplicitCastInputTypes {
  override def nullIntolerant: Boolean = true

  def this(
      year: Expression,
      month: Expression,
      day: Expression,
      hour: Expression,
      min: Expression,
      sec: Expression) = {
    this(year, month, day, hour, min, sec, None, None, SQLConf.get.ansiEnabled,
      SQLConf.get.timestampType)
  }

  def this(
      year: Expression,
      month: Expression,
      day: Expression,
      hour: Expression,
      min: Expression,
      sec: Expression,
      timezone: Expression) = {
    this(year, month, day, hour, min, sec, Some(timezone), None, SQLConf.get.ansiEnabled,
      SQLConf.get.timestampType)
  }

  override def children: Seq[Expression] = Seq(year, month, day, hour, min, sec) ++ timezone
  // Accept `sec` as DecimalType to avoid loosing precision of microseconds while converting
  // them to the fractional part of `sec`. For accepts IntegerType as `sec` and integer can be
  // casted into decimal safely, we use DecimalType(16, 6) which is wider than DecimalType(10, 0).
  override def inputTypes: Seq[AbstractDataType] =
    Seq(IntegerType, IntegerType, IntegerType, IntegerType, IntegerType, DecimalType(16, 6)) ++
    timezone.map(_ => StringTypeWithCollation(supportsTrimCollation = true))
  override def nullable: Boolean = if (failOnError) children.exists(_.nullable) else true

  override def withTimeZone(timeZoneId: String): TimeZoneAwareExpression =
    copy(timeZoneId = Option(timeZoneId))

  private def toMicros(
      year: Int,
      month: Int,
      day: Int,
      hour: Int,
      min: Int,
      secAndMicros: Decimal,
      zoneId: ZoneId): Any = {
    val timestampNTZ = dataType != TimestampType
    if (failOnError) {
      DateTimeExpressionUtils.makeTimestampExact(
        year, month, day, hour, min, secAndMicros, zoneId, timestampNTZ)
    } else {
      try {
        DateTimeExpressionUtils.makeTimestampMicros(
          year, month, day, hour, min, secAndMicros, zoneId, timestampNTZ)
      } catch {
        case _: DateTimeException => null
      }
    }
  }

  override def nullSafeEval(
      year: Any,
      month: Any,
      day: Any,
      hour: Any,
      min: Any,
      sec: Any,
      timezone: Option[Any]): Any = {
    val zid = timezone
      .map(tz => DateTimeUtils.getZoneId(tz.asInstanceOf[UTF8String].toString))
      .getOrElse(zoneId)
    toMicros(
      year.asInstanceOf[Int],
      month.asInstanceOf[Int],
      day.asInstanceOf[Int],
      hour.asInstanceOf[Int],
      min.asInstanceOf[Int],
      sec.asInstanceOf[Decimal],
      zid)
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val dtu = DateTimeUtils.getClass.getName.stripSuffix("$")
    val utils = classOf[DateTimeExpressionUtils].getName
    val zid = ctx.addReferenceObj("zoneId", zoneId, classOf[ZoneId].getName)
    val timestampNTZ = dataType != TimestampType
    nullSafeCodeGen(ctx, ev, (year, month, day, hour, min, secAndNanos, timezone) => {
      val zoneIdExpr = timezone.map(tz => s"$dtu.getZoneId(${tz}.toString())").getOrElse(zid)
      if (failOnError) {
        s"${ev.value} = $utils.makeTimestampExact(" +
          s"$year, $month, $day, $hour, $min, $secAndNanos, $zoneIdExpr, $timestampNTZ);"
      } else {
        s"""
        try {
          ${ev.value} = $utils.makeTimestampMicros(
            $year, $month, $day, $hour, $min, $secAndNanos, $zoneIdExpr, $timestampNTZ);
        } catch (java.time.DateTimeException e) {
          ${ev.isNull} = true;
        }"""
      }
    })
  }

  override def nodeName: String = "make_timestamp"

//  override def children: Seq[Expression] = Seq(year, month, day, hour, min, sec) ++ timezone
  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): MakeTimestamp = {
    val timezoneOpt = if (timezone.isDefined) Some(newChildren(6)) else None
    copy(
      year = newChildren(0),
      month = newChildren(1),
      day = newChildren(2),
      hour = newChildren(3),
      min = newChildren(4),
      sec = newChildren(5),
      timezone = timezoneOpt)
  }
}

case class TryMakeTimestampFromDateTime(
    date: Expression,
    time: Option[Expression] = None,
    timezone: Option[Expression] = None,
    replacement: Expression)
  extends RuntimeReplaceable with InheritAnalysisRules {

  def this(date: Expression) = this(
    date, None, None, MakeTimestampFromDateTime(date))

  def this(date: Expression, time: Expression) = this(
    date, Some(time), None, MakeTimestampFromDateTime(date, Some(time)))

  def this(date: Expression, time: Expression, timezone: Expression) = this(
    date, Some(time), Some(timezone), MakeTimestampFromDateTime(date, Some(time), Some(timezone)))

  override def prettyName: String = "try_make_timestamp"

  override def parameters: Seq[Expression] = Seq(date) ++ time ++ timezone

  override protected def withNewChildInternal(newChild: Expression): TryMakeTimestampFromDateTime =
    copy(replacement = newChild)
}

case class TryMakeTimestamp(
    year: Expression,
    month: Expression,
    day: Expression,
    hour: Expression,
    min: Expression,
    sec: Expression,
    timezone: Option[Expression],
    timeZoneId: Option[String],
    replacement: Expression)
  extends RuntimeReplaceable with InheritAnalysisRules {

  private def this(
      year: Expression,
      month: Expression,
      day: Expression,
      hour: Expression,
      min: Expression,
      sec: Expression,
      timezone: Option[Expression]) = this(year, month, day, hour, min, sec, timezone, None,
      MakeTimestamp(year, month, day, hour, min, sec, timezone, None, failOnError = false))

  def this(
      year: Expression,
      month: Expression,
      day: Expression,
      hour: Expression,
      min: Expression,
      sec: Expression,
      timezone: Expression) = this(year, month, day, hour, min, sec, Some(timezone))

  def this(
      year: Expression,
      month: Expression,
      day: Expression,
      hour: Expression,
      min: Expression,
      sec: Expression) = this(year, month, day, hour, min, sec, None)

  override def prettyName: String = "try_make_timestamp"

  override def parameters: Seq[Expression] = Seq(
    year, month, day, hour, min, sec)

  override protected def withNewChildInternal(newChild: Expression): TryMakeTimestamp = {
    copy(replacement = newChild)
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(year, month, day, hour, min, sec[, timezone]) - Try to create a timestamp from year, month, day, hour, min, sec and timezone fields. The result data type is consistent with the value of configuration `spark.sql.timestampType`. The function returns NULL on invalid inputs.

    _FUNC_(date[, time[, timezone]]) - Try to create a timestamp from date, time, and timezone fields.
    """,
  arguments = """
    Arguments:
      * year - the year to represent, from 1 to 9999
        An expression that evaluates to an integer.
      * month - the month-of-year to represent, from 1 (January) to 12 (December)
        An expression that evaluates to an integer.
      * day - the day-of-month to represent, from 1 to 31
        An expression that evaluates to an integer.
      * hour - the hour-of-day to represent, from 0 to 23
        An expression that evaluates to an integer.
      * min - the minute-of-hour to represent, from 0 to 59
        An expression that evaluates to an integer.
      * sec - the second-of-minute and its micro-fraction to represent, from 0 to 60.
              The value can be either an integer like 13 , or a fraction like 13.123.
              If the sec argument equals to 60, the seconds field is set
              to 0 and 1 minute is added to the final timestamp.
        An expression that evaluates to a decimal.
      * date - a date expression
        An expression that evaluates to a date.
      * time - a time expression (optional). Default is 00:00:00.
        An expression that evaluates to a time.
      * timezone - the time zone identifier (optional). For example, CET, UTC and etc.
        An expression that evaluates to a string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(2014, 12, 28, 6, 30, 45.887);
       2014-12-28 06:30:45.887
      > SELECT _FUNC_(2014, 12, 28, 6, 30, 45.887, 'CET');
       2014-12-27 21:30:45.887
      > SELECT _FUNC_(DATE'2014-12-28');
       2014-12-28 00:00:00
      > SELECT _FUNC_(DATE'2014-12-28', TIME'6:30:45.887');
       2014-12-28 06:30:45.887
      > SELECT _FUNC_(DATE'2014-12-28', TIME'6:30:45.887', 'CET');
       2014-12-27 21:30:45.887
      > SELECT _FUNC_(2019, 6, 30, 23, 59, 60);
       2019-07-01 00:00:00
      > SELECT _FUNC_(2019, 6, 30, 23, 59, 1);
       2019-06-30 23:59:01
      > SELECT _FUNC_(null, 7, 22, 15, 30, 0);
       NULL
      > SELECT _FUNC_(2024, 13, 22, 15, 30, 0);
       NULL
  """,
  group = "datetime_funcs",
  since = "4.0.0")
// scalastyle:on line.size.limit
object TryMakeTimestampExpressionBuilder extends ExpressionBuilder {
  override def build(funcName: String, expressions: Seq[Expression]): Expression = {
    val numArgs = expressions.length
    if (numArgs == 1) {
      // date
      new TryMakeTimestampFromDateTime(
        expressions(0)
      )
    } else if (numArgs == 2) {
      // date, time
      new TryMakeTimestampFromDateTime(
        expressions(0),
        expressions(1)
      )
    } else if (numArgs == 3) {
      // date, time, timezone
      new TryMakeTimestampFromDateTime(
        expressions(0),
        expressions(1),
        expressions(2)
      )
    } else if (numArgs == 6) {
      // year, month, day, hour, min, sec
      new TryMakeTimestamp(
        expressions(0),
        expressions(1),
        expressions(2),
        expressions(3),
        expressions(4),
        expressions(5)
      )
    } else if (numArgs == 7) {
      // year, month, day, hour, min, sec, timezone
      new TryMakeTimestamp(
        expressions(0),
        expressions(1),
        expressions(2),
        expressions(3),
        expressions(4),
        expressions(5),
        expressions(6)
      )
    } else {
      throw QueryCompilationErrors.wrongNumArgsError(funcName, Seq(1, 2, 3, 6, 7), numArgs)
    }
  }
}

case class MakeTimestampFromDateTime(
    date: Expression,
    time: Option[Expression] = None,
    timezone: Option[Expression] = None,
    timeZoneId: Option[String] = None)
  extends Expression with RuntimeReplaceable with ExpectsInputTypes with TimeZoneAwareExpression {

  def this(date: Expression) =
    this(date, None, None, None)

  def this(date: Expression, time: Expression) =
    this(date, Some(time), None, None)

  def this(date: Expression, time: Expression, timezone: Expression) =
    this(date, Some(time), Some(timezone), None)

  override def children: Seq[Expression] = Seq(date) ++ time ++ timezone

  override def inputTypes: Seq[AbstractDataType] = Seq(DateType, AnyTimeType) ++
    timezone.map(_ => StringTypeWithCollation(supportsTrimCollation = true))

  override def replacement: Expression = {
    // If time is not provided, we use midnight, i.e. 00:00:00.
    val timeExpr = time.getOrElse(Literal(0L, TimeType(0)))
    // If timezone is not provided, we use the session timezone.
    val zoneIdExpr = timezone.getOrElse(Literal(timeZoneId.get))
    StaticInvoke(
      classOf[DateTimeUtils.type],
      TimestampType,
      "makeTimestamp",
      Seq(date, timeExpr, zoneIdExpr),
      Seq(date.dataType, timeExpr.dataType, zoneIdExpr.dataType),
      returnNullable = children.exists(_.nullable)
    )
  }

  override def prettyName: String = "make_timestamp"

  override def withTimeZone(timeZoneId: String): TimeZoneAwareExpression =
    copy(timeZoneId = Option(timeZoneId))

  override def nodePatternsInternal(): Seq[TreePattern] = Seq(RUNTIME_REPLACEABLE)

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): Expression = {
    val timeOpt = if (time.isDefined) Some(newChildren(1)) else None
    val timezoneOpt = if (timezone.isDefined) Some(newChildren(2)) else None
    copy(date = newChildren(0), time = timeOpt, timezone = timezoneOpt)
  }
}

/**
 * This make_timestamp expression builder creates a timestamp from:
 *   - a year, month, day, hour, min, sec and optional timezone, or
 *   - a date, optional time, and optional timezone.
 */
// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(year, month, day, hour, min, sec[, timezone]) - Create the current timestamp with local time zone from year, month, day, hour, min, sec and timezone fields. If the configuration `spark.sql.ansi.enabled` is false, the function returns NULL on invalid inputs. Otherwise, it will throw an error instead.

    _FUNC_(date[, time[, timezone]]) - Create timestamp from date and time fields.
    """,
  arguments = """
    Arguments:
      * year - the year to represent, from 1 to 9999
        An expression that evaluates to an integer.
      * month - the month-of-year to represent, from 1 (January) to 12 (December)
        An expression that evaluates to an integer.
      * day - the day-of-month to represent, from 1 to 31
        An expression that evaluates to an integer.
      * hour - the hour-of-day to represent, from 0 to 23
        An expression that evaluates to an integer.
      * min - the minute-of-hour to represent, from 0 to 59
        An expression that evaluates to an integer.
      * sec - the second-of-minute and its micro-fraction to represent, from
              0 to 60. If the sec argument equals to 60, the seconds field is set
              to 0 and 1 minute is added to the final timestamp.
        An expression that evaluates to a decimal.
      * date - a date expression
        An expression that evaluates to a date.
      * time - a time expression (optional). Default is 00:00:00.
        An expression that evaluates to a time.
      * timezone - the time zone identifier (optional). For example, CET, UTC and etc.
        An expression that evaluates to a string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(2014, 12, 28, 6, 30, 45.887);
       2014-12-28 06:30:45.887
      > SELECT _FUNC_(2014, 12, 28, 6, 30, 45.887, 'CET');
       2014-12-27 21:30:45.887
      > SELECT _FUNC_(DATE'2014-12-28');
       2014-12-28 00:00:00
      > SELECT _FUNC_(DATE'2014-12-28', TIME'6:30:45.887');
       2014-12-28 06:30:45.887
      > SELECT _FUNC_(DATE'2014-12-28', TIME'6:30:45.887', 'CET');
       2014-12-27 21:30:45.887
  """,
  group = "datetime_funcs",
  since = "3.0.0")
// scalastyle:on line.size.limit
object MakeTimestampExpressionBuilder extends ExpressionBuilder {
  override def build(funcName: String, expressions: Seq[Expression]): Expression = {
    val numArgs = expressions.length
    if (numArgs == 1) {
      // date
      MakeTimestampFromDateTime(
        expressions(0)
      )
    } else if (numArgs == 2) {
      // date, time
      MakeTimestampFromDateTime(
        expressions(0),
        Some(expressions(1))
      )
    } else if (numArgs == 3) {
      // date, time, timezone
      MakeTimestampFromDateTime(
        expressions(0),
        Some(expressions(1)),
        Some(expressions(2))
      )
    } else if (numArgs == 6) {
      // year, month, day, hour, min, sec
      MakeTimestamp(
        expressions(0),
        expressions(1),
        expressions(2),
        expressions(3),
        expressions(4),
        expressions(5)
      )
    } else if (numArgs == 7) {
      // year, month, day, hour, min, sec, timezone
      MakeTimestamp(
        expressions(0),
        expressions(1),
        expressions(2),
        expressions(3),
        expressions(4),
        expressions(5),
        Some(expressions(6))
      )
    } else {
      throw QueryCompilationErrors.wrongNumArgsError(funcName, Seq(1, 2, 3, 6, 7), numArgs)
    }
  }
}

object DatePart {

  def parseExtractField(
      extractField: String,
      source: Expression): Expression = extractField.toUpperCase(Locale.ROOT) match {
    case "YEAR" | "Y" | "YEARS" | "YR" | "YRS" => Year(source)
    case "YEAROFWEEK" => YearOfWeek(source)
    case "QUARTER" | "QTR" => Quarter(source)
    case "MONTH" | "MON" | "MONS" | "MONTHS" => Month(source)
    case "WEEK" | "W" | "WEEKS" => WeekOfYear(source)
    case "DAY" | "D" | "DAYS" => DayOfMonth(source)
    case "DAYOFWEEK" | "DOW" => DayOfWeek(source)
    case "DAYOFWEEK_ISO" | "DOW_ISO" => Add(WeekDay(source), Literal(1))
    case "DOY" => DayOfYear(source)
    case "HOUR" | "H" | "HOURS" | "HR" | "HRS" =>
      // Nanosecond-precision timestamps are cast down to the matching microsecond timestamp
      // type, which is lossless for the integer time-of-day fields (SPARK-57340); other types
      // are passed through unchanged.
      Hour(NanosTimestampCast.castToMicros(source))
    case "MINUTE" | "M" | "MIN" | "MINS" | "MINUTES" =>
      Minute(NanosTimestampCast.castToMicros(source))
    case "SECOND" | "S" | "SEC" | "SECONDS" | "SECS" =>
      source.dataType match {
        // EXTRACT(SECOND) exposes the fractional digits, so nanosecond-precision timestamps
        // keep their sub-microsecond digits and widen the result to DECIMAL(11, 9) instead of
        // casting down to microseconds (SPARK-57340).
        case _: AnyTimestampNanoType =>
          SecondWithFractionNanos(source)
        case _ => SecondWithFraction(source)
      }
    case _ =>
      throw QueryCompilationErrors.literalTypeUnsupportedForSourceTypeError(extractField, source)
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(field, source) - Extracts a part of the date, time, timestamp, or interval source.",
  arguments = """
    Arguments:
      * field - selects which part of the source should be extracted, and supported string values are as same as the fields of the equivalent function `EXTRACT`.
      * source - a date, time, timestamp, or interval column from where `field` should be extracted
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('YEAR', TIMESTAMP '2019-08-12 01:00:00.123456');
       2019
      > SELECT _FUNC_('week', timestamp'2019-08-12 01:00:00.123456');
       33
      > SELECT _FUNC_('doy', DATE'2019-08-12');
       224
      > SELECT _FUNC_('SECONDS', timestamp'2019-10-01 00:00:01.000001');
       1.000001
      > SELECT _FUNC_('days', interval 5 days 3 hours 7 minutes);
       5
      > SELECT _FUNC_('seconds', interval 5 hours 30 seconds 1 milliseconds 1 microseconds);
       30.001001
      > SELECT _FUNC_('MONTH', INTERVAL '2021-11' YEAR TO MONTH);
       11
      > SELECT _FUNC_('MINUTE', INTERVAL '123 23:55:59.002001' DAY TO SECOND);
       55
      > SELECT _FUNC_('HOUR', TIME'09:08:01.000001');
       9
  """,
  note = """
    The _FUNC_ function is equivalent to the SQL-standard function `EXTRACT(field FROM source)`.
    When extracting `SECOND`, the result is a decimal including fractional seconds,
    unlike `second(source)`, which returns an integer and discards fractional seconds.
  """,
  group = "datetime_funcs",
  since = "3.0.0")
// scalastyle:on line.size.limit
object DatePartExpressionBuilder extends ExpressionBuilder {
  override def build(funcName: String, expressions: Seq[Expression]): Expression = {
    val numArgs = expressions.length
    if (numArgs == 2) {
      val field = expressions(0)
      val source = expressions(1)
      Extract(field, source, Extract.createExpr(funcName, field, source))
    } else {
      throw QueryCompilationErrors.wrongNumArgsError(funcName, Seq(2), numArgs)
    }
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(field FROM source) - Extracts a part of the date or timestamp or time or interval source.",
  arguments = """
    Arguments:
      * field - selects which part of the source should be extracted
          - Supported string values of `field` for dates and timestamps are(case insensitive):
              - "YEAR", ("Y", "YEARS", "YR", "YRS") - the year field
              - "YEAROFWEEK" - the ISO 8601 week-numbering year that the datetime falls in. For example, 2005-01-02 is part of the 53rd week of year 2004, so the result is 2004
              - "QUARTER", ("QTR") - the quarter (1 - 4) of the year that the datetime falls in
              - "MONTH", ("MON", "MONS", "MONTHS") - the month field (1 - 12)
              - "WEEK", ("W", "WEEKS") - the number of the ISO 8601 week-of-week-based-year. A week is considered to start on a Monday and week 1 is the first week with >3 days. In the ISO week-numbering system, it is possible for early-January dates to be part of the 52nd or 53rd week of the previous year, and for late-December dates to be part of the first week of the next year. For example, 2005-01-02 is part of the 53rd week of year 2004, while 2012-12-31 is part of the first week of 2013
              - "DAY", ("D", "DAYS") - the day of the month field (1 - 31)
              - "DAYOFWEEK",("DOW") - the day of the week for datetime as Sunday(1) to Saturday(7)
              - "DAYOFWEEK_ISO",("DOW_ISO") - ISO 8601 based day of the week for datetime as Monday(1) to Sunday(7)
              - "DOY" - the day of the year (1 - 365/366)
              - "HOUR", ("H", "HOURS", "HR", "HRS") - The hour field (0 - 23)
              - "MINUTE", ("M", "MIN", "MINS", "MINUTES") - the minutes field (0 - 59)
              - "SECOND", ("S", "SEC", "SECONDS", "SECS") - the seconds field, including fractional parts. Returns a DECIMAL(8, 6) value, or a DECIMAL(11, 9) value for the nanosecond-precision timestamps TIMESTAMP_NTZ(p) / TIMESTAMP_LTZ(p) with p in [7, 9]
          - Supported string values of `field` for interval(which consists of `months`, `days`, `microseconds`) are(case insensitive):
              - "YEAR", ("Y", "YEARS", "YR", "YRS") - the total `months` / 12
              - "MONTH", ("MON", "MONS", "MONTHS") - the total `months` % 12
              - "DAY", ("D", "DAYS") - the `days` part of interval
              - "HOUR", ("H", "HOURS", "HR", "HRS") - how many hours the `microseconds` contains
              - "MINUTE", ("M", "MIN", "MINS", "MINUTES") - how many minutes left after taking hours from `microseconds`
              - "SECOND", ("S", "SEC", "SECONDS", "SECS") - how many second with fractions left after taking hours and minutes from `microseconds`
          - Supported string values of `field` for time (which consists of `hour`, `minute`, `second`) are(case insensitive):
              - "HOUR", ("H", "HOURS", "HR", "HRS") - The hour field (0 - 23)
              - "MINUTE", ("M", "MIN", "MINS", "MINUTES") - the minutes field (0 - 59)
              - "SECOND", ("S", "SEC", "SECONDS", "SECS") - the seconds field, including fractional parts up to micro second precision. Returns a DECIMAL(8, 6) precision value.
      * source - a date or timestamp or time or interval column from where `field` should be extracted
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(YEAR FROM TIMESTAMP '2019-08-12 01:00:00.123456');
       2019
      > SELECT _FUNC_(week FROM timestamp'2019-08-12 01:00:00.123456');
       33
      > SELECT _FUNC_(doy FROM DATE'2019-08-12');
       224
      > SELECT _FUNC_(SECONDS FROM timestamp'2019-10-01 00:00:01.000001');
       1.000001
      > SELECT _FUNC_(days FROM interval 5 days 3 hours 7 minutes);
       5
      > SELECT _FUNC_(seconds FROM interval 5 hours 30 seconds 1 milliseconds 1 microseconds);
       30.001001
      > SELECT _FUNC_(MONTH FROM INTERVAL '2021-11' YEAR TO MONTH);
       11
      > SELECT _FUNC_(MINUTE FROM INTERVAL '123 23:55:59.002001' DAY TO SECOND);
       55
      > SELECT _FUNC_(HOUR FROM time '09:08:01.000001');
       9
      > SELECT _FUNC_(MINUTE FROM time '09:08:01.000001');
       8
      > SELECT _FUNC_(SECOND FROM time '09:08:01.000001');
       1.000001
  """,
  note = """
    The _FUNC_ function is equivalent to `date_part(field, source)`.
    When extracting `SECOND`, the result is a decimal including fractional seconds,
    unlike `second(source)`, which returns an integer and discards fractional seconds.
  """,
  group = "datetime_funcs",
  since = "3.0.0")
// scalastyle:on line.size.limit
case class Extract(field: Expression, source: Expression, replacement: Expression)
  extends RuntimeReplaceable with InheritAnalysisRules {

  def this(field: Expression, source: Expression) =
    this(field, source, Extract.createExpr("extract", field, source))

  override def parameters: Seq[Expression] = Seq(field, source)

  override def makeSQLString(childrenSQL: Seq[String]): String = {
    getTagValue(FunctionRegistry.FUNC_ALIAS) match {
      case Some("date_part") => s"$prettyName(${childrenSQL.mkString(", ")})"
      case _ => s"$prettyName(${childrenSQL.mkString(" FROM ")})"
    }
  }

  override protected def withNewChildInternal(newChild: Expression): Expression = {
    copy(replacement = newChild)
  }
}

object Extract {
  def createExpr(funcName: String, field: Expression, source: Expression): Expression = {
    // both string and null literals are allowed.
    if ((field.dataType.isInstanceOf[StringType] || field.dataType == NullType) && field.foldable) {
      val fieldStr = field.eval().asInstanceOf[UTF8String]
      if (fieldStr == null) {
        Literal(null, DoubleType)
      } else {
        source.dataType match {
          case _: AnsiIntervalType | CalendarIntervalType =>
            ExtractIntervalPart.parseExtractField(fieldStr.toString, source)
          case _: TimeType =>
            TimePart.parseExtractField(fieldStr.toString, source)
          case _ =>
            DatePart.parseExtractField(fieldStr.toString, source)
        }
      }
    } else {
      throw QueryCompilationErrors.nonFoldableArgumentError(funcName, "field", StringType)
    }
  }
}

/**
 * Returns the interval from `right` to `left` timestamps.
 *   - When the SQL config `spark.sql.legacy.interval.enabled` is `true`,
 *     it returns `CalendarIntervalType` in which the months` and `day` field is set to 0 and
 *     the `microseconds` field is initialized to the microsecond difference between
 *     the given timestamps.
 *   - Otherwise the expression returns `DayTimeIntervalType` with the difference in microseconds
 *     between given timestamps.
 *
 * Nanosecond-precision operands are only used by the as-of join ordering distance;
 * `NanosTimestampSubtractionCheck` rejects them anywhere else, since the interval result has
 * microsecond precision. A nanosecond operand contributes only its `epochMicros`.
 */
case class SubtractTimestamps(
    left: Expression,
    right: Expression,
    legacyInterval: Boolean,
    timeZoneId: Option[String] = None,
    nullOnError: Boolean = false)
  extends NullOnErrorBinaryExpression
  with TimeZoneAwareExpression
  with ExpectsInputTypes {
  override def nullIntolerant: Boolean = true

  def this(endTimestamp: Expression, startTimestamp: Expression) =
    this(endTimestamp, startTimestamp, SQLConf.get.legacyIntervalEnabled)

  // Nanosecond operands are accepted for the as-of join distance (see the class doc).
  override def inputTypes: Seq[AbstractDataType] =
    Seq(
      TypeCollection(AnyTimestampType, AnyTimestampNanoType),
      TypeCollection(AnyTimestampType, AnyTimestampNanoType))
  override def dataType: DataType =
    if (legacyInterval) CalendarIntervalType else DayTimeIntervalType()

  override def nodePatternsInternal(): Seq[TreePattern] = Seq(SUBTRACT_TIMESTAMPS)

  override def withTimeZone(timeZoneId: String): TimeZoneAwareExpression =
    copy(timeZoneId = Option(timeZoneId))

  @transient private lazy val zoneIdInEval: ZoneId = zoneIdForType(left.dataType)

  // For the nanosecond carrier the child value is a boxed TimestampNanosVal, so read its
  // epochMicros; for the microsecond timestamp types it is already a boxed Long.
  private def toMicros(value: Any): Long = value match {
    case v: TimestampNanosVal => v.epochMicros
    case n => n.asInstanceOf[Long]
  }

  @transient
  private lazy val evalFunc: (Long, Long) => Any = if (legacyInterval) {
    (leftMicros, rightMicros) =>
      new CalendarInterval(0, 0, leftMicros - rightMicros)
  } else {
    (leftMicros, rightMicros) =>
      subtractTimestamps(leftMicros, rightMicros, zoneIdInEval)
  }

  override def nullSafeEval(leftTs: Any, rightTs: Any): Any = {
    evalFunc(toMicros(leftTs), toMicros(rightTs))
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    // The nanosecond carrier exposes epochMicros as a public field; the microsecond types are
    // already primitive longs. Reduce each operand to microseconds before subtracting.
    def toMicrosCode(e: Expression): String => String = e.dataType match {
      case _: AnyTimestampNanoType => c => s"$c.epochMicros"
      case _ => c => c
    }
    val leftMicros = toMicrosCode(left)
    val rightMicros = toMicrosCode(right)
    if (legacyInterval) {
      defineCodeGen(ctx, ev, (end, start) =>
        s"new org.apache.spark.unsafe.types.CalendarInterval(0, 0, " +
          s"${leftMicros(end)} - ${rightMicros(start)})")
    } else {
      val zid = ctx.addReferenceObj("zoneId", zoneIdInEval, classOf[ZoneId].getName)
      val dtu = DateTimeUtils.getClass.getName.stripSuffix("$")
      defineCodeGen(ctx, ev, (l, r) =>
        s"""$dtu.subtractTimestamps(${leftMicros(l)}, ${rightMicros(r)}, $zid)""")
    }
  }

  override def toString: String = s"($left - $right)"
  override def sql: String = s"(${left.sql} - ${right.sql})"

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): SubtractTimestamps =
    copy(left = newLeft, right = newRight)
}

object SubtractTimestamps {
  def apply(left: Expression, right: Expression): SubtractTimestamps = {
    new SubtractTimestamps(left, right)
  }
}

/**
 * Returns the interval from the `left` date (inclusive) to the `right` date (exclusive).
 *   - When the SQL config `spark.sql.legacy.interval.enabled` is `true`,
 *     it returns `CalendarIntervalType` in which the `microseconds` field is set to 0 and
 *     the `months` and `days` fields are initialized to the difference between the given dates.
 *   - Otherwise the expression returns `DayTimeIntervalType` with the difference in days
 *     between the given dates.
 */
case class SubtractDates(
    left: Expression,
    right: Expression,
    legacyInterval: Boolean,
    nullOnError: Boolean = false)
  extends NullOnErrorBinaryExpression with ImplicitCastInputTypes
  with DateArithmeticQueryContext {
  override def nullIntolerant: Boolean = true

  def this(left: Expression, right: Expression) =
    this(left, right, SQLConf.get.legacyIntervalEnabled)

  override def inputTypes: Seq[AbstractDataType] = Seq(DateType, DateType)
  override def dataType: DataType = {
    if (legacyInterval) CalendarIntervalType else DayTimeIntervalType(DAY)
  }

  override def contextIndependentFoldable: Boolean = children.forall(_.contextIndependentFoldable)

  @transient
  private lazy val evalFunc: (Int, Int) => Any = if (legacyInterval) {
    (leftDays: Int, rightDays: Int) => subtractDates(leftDays, rightDays)
  } else {
    (leftDays: Int, rightDays: Int) =>
      subtractDatesToMicros(leftDays, rightDays, getContextOrNull())
  }

  override def nullSafeEval(leftDays: Any, rightDays: Any): Any = {
    evalFunc(leftDays.asInstanceOf[Int], rightDays.asInstanceOf[Int])
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = if (legacyInterval) {
    defineCodeGen(ctx, ev, (leftDays, rightDays) => {
      val dtu = DateTimeUtils.getClass.getName.stripSuffix("$")
      s"$dtu.subtractDates($leftDays, $rightDays)"
    })
  } else {
    val errorContext = getContextOrNullCode(ctx)
    defineCodeGen(ctx, ev, (leftDays, rightDays) => {
      val dtu = DateTimeUtils.getClass.getName.stripSuffix("$")
      s"$dtu.subtractDatesToMicros($leftDays, $rightDays, $errorContext)"
    })
  }

  override def toString: String = s"($left - $right)"
  override def sql: String = s"(${left.sql} - ${right.sql})"

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): SubtractDates =
    copy(left = newLeft, right = newRight)

  override def initQueryContext(): Option[QueryContext] = if (legacyInterval) {
    None
  } else {
    Some(origin.context)
  }
}

object SubtractDates {
  def apply(left: Expression, right: Expression): SubtractDates = new SubtractDates(left, right)
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_([sourceTz, ]targetTz, sourceTs) - Converts the timestamp without time zone `sourceTs` from the `sourceTz` time zone to `targetTz`. ",
  arguments = """
    Arguments:
      * sourceTz - the time zone for the input timestamp.
                   If it is missed, the current session time zone is used as the source time zone.
        An expression that evaluates to a string.
      * targetTz - the time zone to which the input timestamp should be converted
        An expression that evaluates to a string.
      * sourceTs - a timestamp without time zone
        An expression that evaluates to a timestamp.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('Europe/Brussels', 'America/Los_Angeles', timestamp_ntz'2021-12-06 00:00:00');
       2021-12-05 15:00:00
      > SELECT _FUNC_('Europe/Brussels', timestamp_ntz'2021-12-05 15:00:00');
       2021-12-06 00:00:00
  """,
  group = "datetime_funcs",
  since = "3.4.0")
// scalastyle:on line.size.limit
case class ConvertTimezone(
    sourceTz: Expression,
    targetTz: Expression,
    sourceTs: Expression)
  extends TernaryExpression with ImplicitCastInputTypes {
  override def nullIntolerant: Boolean = true

  def this(targetTz: Expression, sourceTs: Expression) =
    this(CurrentTimeZone(), targetTz, sourceTs)

  override def first: Expression = sourceTz
  override def second: Expression = targetTz
  override def third: Expression = sourceTs

  override def inputTypes: Seq[AbstractDataType] =
    Seq(
      StringTypeWithCollation(supportsTrimCollation = true),
      StringTypeWithCollation(supportsTrimCollation = true),
      TypeCollection(TimestampNTZType, AnyTimestampNanoType))

  // sourceTs's requiredType, as actually enforced by this method: TypeCollection includes
  // AnyTimestampNanoType (rather than an NTZ-only nanos type) only so that an LTZ(p) input is
  // accepted here and rejected below with the friendly message, instead of being silently
  // widened to TimestampNTZType by the generic datetime-to-datetime implicit cast rule. That
  // makes AnyTimestampNanoType.simpleString (which lists timestamp_ltz(p)) leak into the
  // generic super.checkInputDataTypes() mismatch message for this param when sourceTs is some
  // unrelated type (e.g. an int), even though LTZ(p) is never actually accepted. Route both the
  // generic mismatch and the explicit LTZ rejection through the same message so they agree.
  private def wrongSourceTsType: DataTypeMismatch = DataTypeMismatch(
    errorSubClass = "UNEXPECTED_INPUT_TYPE",
    messageParameters = Map(
      "paramIndex" -> ordinalNumber(2),
      "requiredType" -> toSQLType("(timestamp_ntz or timestamp_ntz(p) with p in [7, 9])"),
      "inputSql" -> toSQLExpr(sourceTs),
      "inputType" -> toSQLType(sourceTs.dataType)))

  override def checkInputDataTypes(): TypeCheckResult = super.checkInputDataTypes() match {
    case TypeCheckSuccess if sourceTs.dataType.isInstanceOf[TimestampLTZNanosType] =>
      wrongSourceTsType
    case DataTypeMismatch("UNEXPECTED_INPUT_TYPE", params)
        if params.get("paramIndex").contains(ordinalNumber(2)) =>
      wrongSourceTsType
    case result => result
  }

  private def isTsNanos: Boolean = sourceTs.dataType.isInstanceOf[AnyTimestampNanoType]

  // Preserves the exact source precision (7/8/9); AnyTimestampNanoType.defaultConcreteType would
  // always widen the result to precision 9.
  override def dataType: DataType = if (isTsNanos) sourceTs.dataType else TimestampNTZType

  override def nullSafeEval(srcTz: Any, tgtTz: Any, ts: Any): Any = {
    val micros = if (isTsNanos) ts.asInstanceOf[TimestampNanosVal].epochMicros else ts
    val convertedTs = DateTimeUtils.convertTimestampNtzToAnotherTz(
      srcTz.asInstanceOf[UTF8String].toString,
      tgtTz.asInstanceOf[UTF8String].toString,
      micros.asInstanceOf[Long])
    if (isTsNanos) {
      TimestampNanosVal.fromParts(
        convertedTs, ts.asInstanceOf[TimestampNanosVal].nanosWithinMicro)
    } else convertedTs
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val dtu = DateTimeUtils.getClass.getName.stripSuffix("$")
    if (isTsNanos) {
      defineCodeGen(ctx, ev, (srcTz, tgtTz, ts) => {
        val convertedMicros = s"$dtu.convertTimestampNtzToAnotherTz(" +
          s"$srcTz.toString(), $tgtTz.toString(), $ts.epochMicros)"
        s"org.apache.spark.unsafe.types.TimestampNanosVal.fromParts(" +
          s"$convertedMicros, $ts.nanosWithinMicro)"
      })
    } else {
      defineCodeGen(ctx, ev, (srcTz, tgtTz, micros) =>
        s"""$dtu.convertTimestampNtzToAnotherTz($srcTz.toString(), $tgtTz.toString(), $micros)""")
    }
  }

  override def prettyName: String = "convert_timezone"

  override protected def withNewChildrenInternal(
      newFirst: Expression,
      newSecond: Expression,
      newThird: Expression): ConvertTimezone = {
    copy(sourceTz = newFirst, targetTz = newSecond, sourceTs = newThird)
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(unit, quantity, timestamp) - Adds the specified number of units to the given timestamp.",
  arguments = """
    Arguments:
      * unit - this indicates the units of datetime that you want to add.
        Supported string values of `unit` are (case insensitive):
          - "YEAR"
          - "QUARTER" - 3 months
          - "MONTH"
          - "WEEK" - 7 days
          - "DAY", "DAYOFYEAR"
          - "HOUR"
          - "MINUTE"
          - "SECOND"
          - "MILLISECOND"
          - "MICROSECOND"
          - "NANOSECOND" - only for nanosecond-precision timestamp inputs (TIMESTAMP_NTZ(p) /
            TIMESTAMP_LTZ(p), p in [7, 9]); the result is floored to the input's precision, so a
            quantity finer than the type's step (10^(9-p) ns) is truncated to it
      * quantity - this is the number of units of time that you want to add.
      * timestamp - this is a timestamp (w/ or w/o timezone) to which you want to add. A
        nanosecond-precision timestamp keeps its sub-microsecond fraction; units of MICROSECOND or
        coarser leave the fraction unchanged.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(HOUR, 8, timestamp_ntz'2022-02-11 20:30:00');
       2022-02-12 04:30:00
      > SELECT _FUNC_(MONTH, 1, timestamp_ltz'2022-01-31 00:00:00');
       2022-02-28 00:00:00
      > SELECT _FUNC_(SECOND, -10, date'2022-01-01');
       2021-12-31 23:59:50
      > SELECT _FUNC_(YEAR, 10, timestamp'2000-01-01 01:02:03.123456');
       2010-01-01 01:02:03.123456
  """,
  group = "datetime_funcs",
  since = "3.3.0")
// scalastyle:on line.size.limit
case class TimestampAdd(
    unit: String,
    quantity: Expression,
    timestamp: Expression,
    timeZoneId: Option[String] = None)
  extends BinaryExpression
  with ImplicitCastInputTypes
  with TimeZoneAwareExpression {
  override def nullIntolerant: Boolean = true

  def this(unit: String, quantity: Expression, timestamp: Expression) =
    this(unit, quantity, timestamp, None)

  def this(unit: Expression, quantity: Expression, timestamp: Expression) =
    this(
      TimeZoneAwareExpression.convertExpressionToUnit(unit, "timestamp_add"),
      quantity,
      timestamp)

  override def left: Expression = quantity
  override def right: Expression = timestamp

  override def inputTypes: Seq[AbstractDataType] =
    Seq(LongType, TypeCollection(AnyTimestampType, AnyTimestampNanoType))
  override def dataType: DataType = timestamp.dataType

  // A nanosecond-precision timestamp is carried as a TimestampNanosVal object rather than a
  // primitive microsecond Long, so the nanos-aware add path preserves the sub-microsecond fraction.
  @transient private lazy val isNanos: Boolean =
    timestamp.dataType.isInstanceOf[AnyTimestampNanoType]

  // The declared fractional-second precision p in [7, 9] of a nanosecond timestamp input; -1 for a
  // microsecond timestamp (where it is unused). Every produced element is floored to this p.
  @transient private lazy val nanosPrecision: Int = timestamp.dataType match {
    case t: TimestampNTZNanosType => t.precision
    case t: TimestampLTZNanosType => t.precision
    case _ => -1
  }

  override def withTimeZone(timeZoneId: String): TimeZoneAwareExpression =
    copy(timeZoneId = Option(timeZoneId))

  @transient private lazy val zoneIdInEval: ZoneId = zoneIdForType(timestamp.dataType)

  override def nullSafeEval(q: Any, ts: Any): Any = {
    if (isNanos) {
      DateTimeUtils.timestampAddNanos(
        unit, q.asInstanceOf[Long], ts.asInstanceOf[TimestampNanosVal],
        nanosPrecision, zoneIdInEval)
    } else {
      DateTimeUtils.timestampAdd(unit, q.asInstanceOf[Long], ts.asInstanceOf[Long], zoneIdInEval)
    }
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val dtu = DateTimeUtils.getClass.getName.stripSuffix("$")
    val zid = ctx.addReferenceObj("zoneId", zoneIdInEval, classOf[ZoneId].getName)
    if (isNanos) {
      defineCodeGen(ctx, ev, (q, ts) =>
        s"""$dtu.timestampAddNanos("$unit", $q, $ts, $nanosPrecision, $zid)""")
    } else {
      defineCodeGen(ctx, ev, (q, micros) =>
        s"""$dtu.timestampAdd("$unit", $q, $micros, $zid)""")
    }
  }

  override def prettyName: String = "timestampadd"

  override def sql: String = {
    val childrenSQL = (unit +: children.map(_.sql)).mkString(", ")
    s"$prettyName($childrenSQL)"
  }

  override protected def withNewChildrenInternal(
      newLeft: Expression,
      newRight: Expression): TimestampAdd = {
    copy(quantity = newLeft, timestamp = newRight)
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(unit, startTimestamp, endTimestamp) - Gets the difference between the timestamps `endTimestamp` and `startTimestamp` in the specified units by truncating the fraction part.",
  arguments = """
    Arguments:
      * unit - this indicates the units of the difference between the given timestamps.
        Supported string values of `unit` are (case insensitive):
          - "YEAR"
          - "QUARTER" - 3 months
          - "MONTH"
          - "WEEK" - 7 days
          - "DAY"
          - "HOUR"
          - "MINUTE"
          - "SECOND"
          - "MILLISECOND"
          - "MICROSECOND"
      * startTimestamp - A timestamp which the expression subtracts from `endTimestamp`.
      * endTimestamp - A timestamp from which the expression subtracts `startTimestamp`.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(HOUR, timestamp_ntz'2022-02-11 20:30:00', timestamp_ntz'2022-02-12 04:30:00');
       8
      > SELECT _FUNC_(MONTH, timestamp_ltz'2022-01-01 00:00:00', timestamp_ltz'2022-02-28 00:00:00');
       1
      > SELECT _FUNC_(SECOND, date'2022-01-01', timestamp'2021-12-31 23:59:50');
       -10
      > SELECT _FUNC_(YEAR, timestamp'2000-01-01 01:02:03.123456', timestamp'2010-01-01 01:02:03.123456');
       10
  """,
  group = "datetime_funcs",
  since = "3.3.0")
// scalastyle:on line.size.limit
case class TimestampDiff(
    unit: String,
    startTimestamp: Expression,
    endTimestamp: Expression,
    timeZoneId: Option[String] = None)
  extends BinaryExpression
  with ImplicitCastInputTypes
  with TimeZoneAwareExpression {
  override def nullIntolerant: Boolean = true

  def this(unit: String, startTimestamp: Expression, endTimestamp: Expression) =
    this(unit, startTimestamp, endTimestamp, None)

  def this(unit: Expression, startTimestamp: Expression, endTimestamp: Expression) =
    this(
      TimeZoneAwareExpression.convertExpressionToUnit(unit, "timestamp_diff"),
      startTimestamp,
      endTimestamp)

  override def left: Expression = startTimestamp
  override def right: Expression = endTimestamp

  override def inputTypes: Seq[AbstractDataType] = Seq(TimestampType, TimestampType)
  override def dataType: DataType = LongType

  override def withTimeZone(timeZoneId: String): TimeZoneAwareExpression =
    copy(timeZoneId = Option(timeZoneId))

  @transient private lazy val zoneIdInEval: ZoneId = zoneIdForType(endTimestamp.dataType)

  override def nullSafeEval(startMicros: Any, endMicros: Any): Any = {
    DateTimeUtils.timestampDiff(
      unit,
      startMicros.asInstanceOf[Long],
      endMicros.asInstanceOf[Long],
      zoneIdInEval)
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val dtu = DateTimeUtils.getClass.getName.stripSuffix("$")
    val zid = ctx.addReferenceObj("zoneId", zoneIdInEval, classOf[ZoneId].getName)
    defineCodeGen(ctx, ev, (s, e) =>
      s"""$dtu.timestampDiff("$unit", $s, $e, $zid)""")
  }

  override def prettyName: String = "timestampdiff"

  override def sql: String = {
    val childrenSQL = (unit +: children.map(_.sql)).mkString(", ")
    s"$prettyName($childrenSQL)"
  }

  override protected def withNewChildrenInternal(
      newLeft: Expression,
      newRight: Expression): TimestampDiff = {
    copy(startTimestamp = newLeft, endTimestamp = newRight)
  }
}

/**
 * Aligns a timestamp to the start of a fixed-size interval bucket.
 *
 * Returns the start of the half-open bucket [start, start + bucketSize) containing ts.
 * For TIMESTAMP_NTZ, bucketing is performed in UTC. For TIMESTAMP, year-month
 * interval buckets and calendar-day components of day-time interval buckets align
 * to the session time zone.
 */
case class TimeBucket(
    bucketSize: Expression,
    ts: Expression,
    originTs: Expression,
    timeZoneId: Option[String] = None)
  extends TernaryExpression with ExpectsInputTypes with TimeZoneAwareExpression {

  override def nullIntolerant: Boolean = true

  override def first: Expression = bucketSize
  override def second: Expression = ts
  override def third: Expression = originTs

  override def withTimeZone(timeZoneId: String): TimeBucket =
    copy(timeZoneId = Option(timeZoneId))

  @transient private lazy val zoneIdInEval: ZoneId = zoneIdForType(ts.dataType)

  def this(bucketSize: Expression, ts: Expression, originTs: Expression) =
    this(bucketSize, ts, originTs, None)

  override def inputTypes: Seq[AbstractDataType] = Seq(
    TypeCollection(DayTimeIntervalType, YearMonthIntervalType),
    TypeCollection(AnyTimestampType, AnyTimestampNanoType),
    TypeCollection(AnyTimestampType, AnyTimestampNanoType))

  override def dataType: DataType = ts.dataType

  override def checkInputDataTypes(): TypeCheckResult = {
    val defaultCheck = super.checkInputDataTypes()
    if (defaultCheck.isFailure) return defaultCheck

    if (!bucketSize.foldable) {
      return DataTypeMismatch(
        errorSubClass = "NON_FOLDABLE_INPUT",
        messageParameters = Map(
          "inputName" -> toSQLId("bucketSize"),
          "inputType" -> toSQLType(bucketSize.dataType),
          "inputExpr" -> toSQLExpr(bucketSize)))
    }

    val bucketSizeValue = bucketSize.eval()
    if (bucketSizeValue != null) {
      val isNonPositive = bucketSize.dataType match {
        case _: DayTimeIntervalType => bucketSizeValue.asInstanceOf[Long] <= 0
        case _: YearMonthIntervalType => bucketSizeValue.asInstanceOf[Int] <= 0
        case other => throw SparkException.internalError(
          s"Unexpected bucketSize type: $other")
      }
      if (isNonPositive) {
        return DataTypeMismatch(
          errorSubClass = "VALUE_OUT_OF_RANGE",
          messageParameters = Map(
            "exprName" -> toSQLId("bucketSize"),
            "valueRange" -> "(0, inf)",
            "currentValue" -> toSQLValue(bucketSizeValue, bucketSize.dataType)))
      }
    }

    if (!originTs.foldable) {
      return DataTypeMismatch(
        errorSubClass = "NON_FOLDABLE_INPUT",
        messageParameters = Map(
          "inputName" -> toSQLId("origin"),
          "inputType" -> toSQLType(originTs.dataType),
          "inputExpr" -> toSQLExpr(originTs)))
    }

    if (ts.dataType != originTs.dataType) {
      return DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(2),
          "requiredType" -> toSQLType(ts.dataType),
          "inputSql" -> toSQLExpr(originTs),
          "inputType" -> toSQLType(originTs.dataType)))
    }

    TypeCheckSuccess
  }

  override def nullSafeEval(bucketSizeVal: Any, tsVal: Any, originVal: Any): Any = {
    (first.dataType, ts.dataType) match {
      case (_: DayTimeIntervalType, _: AnyTimestampNanoType) =>
        DateTimeUtils.timeBucketDTIntervalNanos(
          bucketSizeVal.asInstanceOf[Long], tsVal.asInstanceOf[TimestampNanosVal],
          originVal.asInstanceOf[TimestampNanosVal], zoneIdInEval)
      case (_: DayTimeIntervalType, _) =>
        DateTimeUtils.timeBucketDTInterval(
          bucketSizeVal.asInstanceOf[Long], tsVal.asInstanceOf[Long],
          originVal.asInstanceOf[Long], zoneIdInEval)
      case (_: YearMonthIntervalType, _: AnyTimestampNanoType) =>
        DateTimeUtils.timeBucketYMIntervalNanos(
          bucketSizeVal.asInstanceOf[Int], tsVal.asInstanceOf[TimestampNanosVal],
          originVal.asInstanceOf[TimestampNanosVal], zoneIdInEval)
      case (_: YearMonthIntervalType, _) =>
        DateTimeUtils.timeBucketYMInterval(
          bucketSizeVal.asInstanceOf[Int], tsVal.asInstanceOf[Long],
          originVal.asInstanceOf[Long], zoneIdInEval)
      case (other, _) => throw SparkException.internalError(
        s"Unexpected bucketSize type: $other")
    }
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val dtu = DateTimeUtils.getClass.getName.stripSuffix("$")
    val zid = ctx.addReferenceObj("zoneId", zoneIdInEval, classOf[ZoneId].getName)
    (first.dataType, ts.dataType) match {
      case (_: DayTimeIntervalType, _: AnyTimestampNanoType) =>
        defineCodeGen(ctx, ev, (bucketSizeCode, tsCode, originCode) =>
          s"$dtu.timeBucketDTIntervalNanos($bucketSizeCode, $tsCode, $originCode, $zid)")
      case (_: DayTimeIntervalType, _) =>
        defineCodeGen(ctx, ev, (bucketSizeCode, tsCode, originCode) =>
          s"$dtu.timeBucketDTInterval($bucketSizeCode, $tsCode, $originCode, $zid)")
      case (_: YearMonthIntervalType, _: AnyTimestampNanoType) =>
        defineCodeGen(ctx, ev, (bucketSizeCode, tsCode, originCode) =>
          s"$dtu.timeBucketYMIntervalNanos($bucketSizeCode, $tsCode, $originCode, $zid)")
      case (_: YearMonthIntervalType, _) =>
        defineCodeGen(ctx, ev, (bucketSizeCode, tsCode, originCode) =>
          s"$dtu.timeBucketYMInterval($bucketSizeCode, $tsCode, $originCode, $zid)")
      case (other, _) => throw SparkException.internalError(
        s"Unexpected bucketSize type: $other")
    }
  }

  override def prettyName: String = "time_bucket"

  override protected def withNewChildrenInternal(
      newFirst: Expression, newSecond: Expression, newThird: Expression): TimeBucket =
    copy(bucketSize = newFirst, ts = newSecond, originTs = newThird)
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(bucketSize, ts[, origin]) - Returns the start of the bucket that `ts` falls into,
      where buckets are defined by the given `bucketSize` interval aligned to optional `origin`.
      For `TIMESTAMP_NTZ`, bucketing is performed in UTC. For `TIMESTAMP`, year-month
      interval buckets and calendar-day components of day-time interval buckets align
      to the session time zone.
  """,
  arguments = """
    Arguments:
      * bucketSize - A day-time or year-month interval defining the bucket size. Must be positive and foldable.
      * ts - A TIMESTAMP, TIMESTAMP_NTZ, or nanosecond-precision (TIMESTAMP_LTZ(p) / TIMESTAMP_NTZ(p), p in [7, 9]) value to bucket.
      * origin - Optional alignment anchor. Defaults to 1970-01-01 00:00:00. Must be the same type as ts and must be foldable.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(INTERVAL '15' MINUTE, TIMESTAMP '2024-01-01 11:27:00', TIMESTAMP '1970-01-01 00:00:00');
       2024-01-01 11:15:00
      > SELECT _FUNC_(INTERVAL '1' HOUR, TIMESTAMP '2024-01-01 11:27:00');
       2024-01-01 11:00:00
      > SELECT _FUNC_(INTERVAL '1' MONTH, TIMESTAMP '2024-07-20 14:30:00', TIMESTAMP '2024-06-15 09:00:00');
       2024-07-15 09:00:00
  """,
  since = "4.2.0",
  group = "datetime_funcs")
// scalastyle:on line.size.limit
object TimeBucketExpressionBuilder extends ExpressionBuilder {
  private def retypeNull(e: Expression, dt: DataType): Expression = e match {
    case Literal(null, NullType) => Literal(null, dt)
    case _ => e
  }

  // Default origin: 1970-01-01 00:00:00 in the session time zone for TIMESTAMP / TIMESTAMP_LTZ(p),
  // and EPOCH (1970-01-01 00:00:00 UTC) for TIMESTAMP_NTZ / TIMESTAMP_NTZ(p).
  private def defaultOrigin(tsType: DataType): Literal = tsType match {
    case TimestampType =>
      val zoneId = DateTimeUtils.getZoneId(SQLConf.get.sessionLocalTimeZone)
      Literal(DateTimeUtils.daysToMicros(0, zoneId), TimestampType)
    case _: TimestampLTZNanosType =>
      val zoneId = DateTimeUtils.getZoneId(SQLConf.get.sessionLocalTimeZone)
      Literal(TimestampNanosVal.fromParts(DateTimeUtils.daysToMicros(0, zoneId), 0.toShort), tsType)
    case _: AnyTimestampNanoType =>
      Literal(TimestampNanosVal.ZERO, tsType)
    case _ => Literal(0L, tsType)
  }

  private def acceptsTsType(dt: DataType): Boolean =
    AnyTimestampType.acceptsType(dt) || dt.isInstanceOf[AnyTimestampNanoType]

  override def build(funcName: String, expressions: Seq[Expression]): Expression = {
    expressions match {
      case Seq(rawBucketSize, rawTs) =>
        val bucketSize = retypeNull(rawBucketSize, DayTimeIntervalType())
        // Fall back to TimestampType when ts is not a recognized timestamp type.
        val tsType = rawTs.dataType match {
          case t if acceptsTsType(t) => t
          case _ => TimestampType
        }
        val ts = retypeNull(rawTs, tsType)
        TimeBucket(bucketSize, ts, defaultOrigin(tsType))
      case Seq(rawBucketSize, rawTs, rawOrigin) =>
        val bucketSize = retypeNull(rawBucketSize, DayTimeIntervalType())
        val tsType = (rawTs.dataType, rawOrigin.dataType) match {
          case (NullType, t) if acceptsTsType(t) => t
          case (NullType, _) => TimestampType
          case (t, _) => t
        }
        val ts = retypeNull(rawTs, tsType)
        val originTs = retypeNull(rawOrigin, tsType)
        TimeBucket(bucketSize, ts, originTs)
      case _ =>
        throw QueryCompilationErrors.wrongNumArgsError(
          funcName, Seq(2, 3), expressions.length)
    }
  }
}
