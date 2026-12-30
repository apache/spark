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

package org.apache.spark.sql.catalyst.optimizer

import java.time.{Instant, LocalDateTime, ZoneId}

import scala.util.control.NonFatal

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.{CurrentUserContext, InternalRow, QueryTime}
import org.apache.spark.sql.catalyst.analysis.{withPosition, CastSupport, GapFillResolution, ResolvedInlineTable, UpdateAttributeNullability}
import org.apache.spark.sql.catalyst.analysis.ResolveInlineTables.prepareForEval
import org.apache.spark.sql.catalyst.analysis.resolver.LimitLikeExpressionValidator
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules._
import org.apache.spark.sql.catalyst.trees.TreePattern._
import org.apache.spark.sql.catalyst.trees.TreePatternBits
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.catalyst.util.DateTimeUtils.{convertSpecialDate, convertSpecialTimestamp, convertSpecialTimestampLTZNanos, convertSpecialTimestampNTZ, convertSpecialTimestampNTZNanos, instantToMicros, localDateTimeToMicros}
import org.apache.spark.sql.catalyst.util.SparkDateTimeUtils.{instantToNanosOfDay, instantToTimestampNanos, localDateTimeToTimestampNanos, truncateTimeToPrecision}
import org.apache.spark.sql.catalyst.util.TypeUtils.toSQLExpr
import org.apache.spark.sql.connector.catalog.CatalogManager
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String


/**
 * Finds all the [[RuntimeReplaceable]] expressions that are unevaluable and replace them
 * with semantically equivalent expressions that can be evaluated.
 *
 * This is mainly used to provide compatibility with other databases.
 * Few examples are:
 *   we use this to support "left" by replacing it with "substring".
 *   we use this to replace Every and Any with Min and Max respectively.
 */
object ReplaceExpressions extends Rule[LogicalPlan] {
  def apply(plan: LogicalPlan): LogicalPlan = plan.transformWithPruning(
    _.containsAnyPattern(RUNTIME_REPLACEABLE)) {
    case p => p.mapExpressions(replace)
  }

  private[sql] def replace(e: Expression): Expression = e match {
    case r: RuntimeReplaceable =>
      val replaced = replace(r.replacement)
      // Keeps the mark of a simple CASE operand on the expression that replaces it, so that
      // `MemoizeSimpleCaseOperand` still finds its copies.
      r.getTagValue(CaseWhen.SIMPLE_CASE_OPERAND).foreach { id =>
        replaced.setTagValue(CaseWhen.SIMPLE_CASE_OPERAND, id)
      }
      replaced
    case _ => e.mapChildren(replace)
  }
}

/**
 * Rewrite non correlated exists subquery to use ScalarSubquery
 *   WHERE EXISTS (SELECT A FROM TABLE B WHERE COL1 > 10)
 * will be rewritten to
 *   WHERE (SELECT 1 FROM (SELECT A FROM TABLE B WHERE COL1 > 10) LIMIT 1) IS NOT NULL
 */
object RewriteNonCorrelatedExists extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = plan.transformAllExpressionsWithPruning(
    _.containsPattern(EXISTS_SUBQUERY)) {
    case exists: Exists if exists.children.isEmpty =>
      IsNotNull(
        ScalarSubquery(
          plan = Limit(Literal(1), Project(Seq(Alias(Literal(1), "col")()), exists.plan)),
          exprId = exists.exprId,
          hint = exists.hint))
  }
}

/**
 * Computes expressions in inline tables. This rule is supposed to be called at the very end
 * of the analysis phase, given that all the expressions need to be fully resolved/replaced
 * at this point.
 */
object EvalInlineTables extends Rule[LogicalPlan] with CastSupport {
  override def apply(plan: LogicalPlan): LogicalPlan = {
    plan.transformDownWithSubqueriesAndPruning(_.containsPattern(INLINE_TABLE_EVAL)) {
      case table: ResolvedInlineTable => eval(table)
    }
  }

    def eval(table: ResolvedInlineTable): LocalRelation = {
      val newRows: Seq[InternalRow] =
        table.rows.map(row => InternalRow.fromSeq(row.map(evalExpression(table, _))))

      LocalRelation(table.output, newRows)
    }

    /** Evaluates one of the expressions of the given inline table. */
    def evalExpression(table: ResolvedInlineTable, e: Expression): Any = {
      try {
        prepareForEval(e).eval()
      } catch {
        case NonFatal(ex) =>
          table.failAnalysis(
            errorClass = "INVALID_INLINE_TABLE.FAILED_SQL_EXPRESSION_EVALUATION",
            messageParameters = Map("sqlExpr" -> toSQLExpr(e)),
            cause = ex)
      }
    }
}

/**
 * Evaluates the GAP FILL clause values that ComputeCurrentTime or SpecialDatetimeValues change,
 * such as current_date() or CAST('today' AS DATE). The analyzer evaluates the other values. This
 * rule runs after both, so such a value is evaluated when the query is optimized, not when it is
 * analyzed, also when an analyzed plan is used again, as by a temporary view of a DataFrame. A
 * value that ComputeCurrentTime changes takes the query's current time, while SpecialDatetimeValues
 * reads the clock for each cast of a special datetime string, such as 'now' or 'today', so such a
 * value can differ from current_timestamp() or from another such cast in the query. The window
 * function GapFillNeighbors under the generator then gets the generator's evaluated values.
 *
 * It does not enter subquery plans, because SpecialDatetimeValues does not either. FinishAnalysis
 * runs both rules on each subquery plan later, in this order.
 *
 * The optimizer can run this rule again over a plan that it optimized already, for example when it
 * optimizes the subqueries of a row-level DELETE, UPDATE or MERGE a second time. Then every clause
 * value is a literal, an earlier run copied the values into GapFillNeighbors, and later rules may
 * have put another node in place of the Window under the generator. So the rule leaves such a
 * Generate unchanged.
 */
object EvalGapFillCurrentTimeValues extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = {
    plan.transformDownWithPruning(_.containsPattern(GAP_FILL_ROWS)) {
      case g @ Generate(gapFill: GapFillRows, _, _, _, _, _) => withPosition(g) {
        // The generator's values are evaluated and checked first, so its errors come first.
        val generator = GapFillResolution.evalCurrentTimeValues(gapFill)
        if (generator == gapFill && !g.child.isInstanceOf[Window]) {
          // An earlier run evaluated the values and copied them into GapFillNeighbors.
          g
        } else {
          g.copy(
            generator = generator,
            child = GapFillResolution.withClauseValuesOf(generator, g.child))
        }
      }
    }
  }
}

/**
 * Computes the current date and time to make sure we return the same result in a single query.
 * This includes the analyzed input query of an overwrite by expression, see
 * [[OverwriteByExpression.analyzedQuery]].
 */
object ComputeCurrentTime extends Rule[LogicalPlan] {
  private val limitValidator = new LimitLikeExpressionValidator

  def apply(plan: LogicalPlan): LogicalPlan = {
    val snapshot = new TimeSnapshot(QueryTime.now())
    val transform = expressionTransform(snapshot)
    def rewrite(p: LogicalPlan): LogicalPlan = {
      p.transformDownWithSubqueriesAndPruning(transformCondition) {
        case node =>
          val updated = node.transformExpressionsWithPruning(transformCondition)(transform)
          // A previously analyzed view can cross a time boundary before use. Validate the
          // actual limit and offset (including their sum) before limit pushdown.
          updated match {
            case l @ LocalLimit(limit, offset: Offset) if readsCurrentTime(offset.offsetExpr) &&
                l.resolved && !l.isStreaming =>
              val child = offset.transformExpressionsWithPruning(transformCondition)(transform)
              val result = l.withNewChildren(Seq(child))
              limitValidator.validateLimitLikeExpr(child.offsetExpr, child)
              limitValidator.validateLimitLikeExpr(limit, result)
              result
            case _: GlobalLimit | _: LocalLimit | _: Offset | _: Tail
                if (updated ne node) && updated.resolved && !updated.isStreaming =>
              limitValidator.validateLimitLikeExpr(updated.expressions.head, updated)
              updated
            case _ => updated
          }
      }
    }
    // Whether `e`, or a subquery in it, holds an expression that the rewrite replaces.
    def readsCurrentTime(e: Expression): Boolean = transformCondition(e) && e.exists {
      case s: SubqueryExpression => s.plan.exists(_.expressions.exists(readsCurrentTime))
      case other => transform.isDefinedAt(other)
    }
    // The V1 fallback plans the stored query of an overwrite again when it runs. If the condition
    // reads the current time, the query is rewritten to the same instant, also for a DSv2 table.
    // The cost: a cached DataFrame or view in the input that reads the current time no longer
    // matches, so the V1 fallback recomputes it and writes the condition's instant. Other queries
    // stay analyzed to match cached data.
    val withStoredQueries = plan.transformDownWithPruning(_.containsPattern(COMMAND)) {
      case o: OverwriteByExpression
          if o.analyzedQuery.isDefined && o.expressions.exists(readsCurrentTime) =>
        val query = o.analyzedQuery.get
        val rewritten = rewrite(query)
        if (rewritten eq query) {
          o
        } else {
          // The rewrite replaces current date and time functions with literals, and TIME to
          // TIMESTAMP casts with resolved date and time builder calls that the later planning
          // leaves as they are. A builder call can be nullable where the cast was not, so update
          // the nullability of the attributes that refer to it, in the query and in its
          // subqueries. The query is then still analyzed, and is not analyzed again when it is
          // planned.
          val updated = updateNullability(rewritten)
          if (query.analyzed) updated.setAnalyzed()
          o.copy(analyzedQuery = Some(updated))
        }
    }
    rewrite(withStoredQueries)
  }

  /**
   * Updates the nullability of the attributes in `plan` and in the plans of its subqueries,
   * innermost first, as [[UpdateAttributeNullability]] does not descend into subqueries.
   */
  private def updateNullability(plan: LogicalPlan): LogicalPlan = {
    val withSubqueries = plan.transformWithPruning(_.containsPattern(PLAN_EXPRESSION)) {
      case p => p.transformExpressionsWithPruning(_.containsPattern(PLAN_EXPRESSION)) {
        case s: SubqueryExpression =>
          val newPlan = updateNullability(s.plan)
          if (newPlan eq s.plan) s else s.withNewPlan(newPlan)
      }
    }
    UpdateAttributeNullability(withSubqueries)
  }

  /** Rewrites the current date/time functions in a single expression tree. */
  private[sql] def applyForExpression(expression: Expression): Expression =
    if (transformCondition(expression)) applyForExpression(expression, QueryTime.now())
    else expression

  /**
   * Rewrites the current date/time functions in a single expression tree using `instant`. Callers
   * reducing several expressions that must observe the same wall clock pass one shared instant.
   *
   * Does not descend into subquery plans (e.g. `ScalarSubquery`). A caller whose expression
   * may contain a subquery must rewrite those plans separately, reusing the same `instant`.
   */
  private[sql] def applyForExpression(expression: Expression, instant: Instant): Expression = {
    val snapshot = new TimeSnapshot(instant)
    expression.transformWithPruning(transformCondition)(expressionTransform(snapshot))
  }

  // CAST_TO_TIMESTAMP is a dedicated tree-pattern bit set on Cast nodes whose target type is
  // any timestamp type (NTZ or LTZ family). This lets the rule reach both TIME -> TIMESTAMP_NTZ
  // and TIME -> TIMESTAMP_LTZ rewrites (which derive date fields from CURRENT_DATE) without the
  // broad CAST pattern that previously widened traversal to nearly every plan. Node-level
  // isTimeToTimestamp{NTZ,LTZ} guards keep rewrite semantics unchanged.
  // We intentionally do NOT tag these casts with CURRENT_LIKE: inline-table validation treats
  // CURRENT_LIKE as safe to defer, so tagging would let unrelated non-foldable timestamp-target
  // casts (e.g. CAST(rand() AS TIMESTAMP_NTZ)) bypass validation (see SPARK-57618).
  private def transformCondition(treePatternbits: TreePatternBits): Boolean = {
    treePatternbits.containsPattern(CURRENT_LIKE) ||
      treePatternbits.containsPattern(CAST_TO_TIMESTAMP)
  }

  /**
   * Holds the wall-clock instant and the per-invocation literal caches shared by every rewrite, so
   * all current date/time references within one invocation observe the same instant.
   */
  private class TimeSnapshot(val instant: Instant) {
    val currentTimestampMicros: Long = instantToMicros(instant)
    val currentTime: Literal = Literal.create(currentTimestampMicros, TimestampType)
    val currentTimeOfDayNanos: Long = instantToNanosOfDay(instant, conf.sessionLocalTimeZone)
    val timezone: Literal = Literal.create(conf.sessionLocalTimeZone, StringType)
    val currentDates = collection.mutable.HashMap.empty[ZoneId, Literal]
    val localTimestamps = collection.mutable.HashMap.empty[ZoneId, Literal]
    // Nanosecond current-timestamp literals depend on the requested precision (sub-precision
    // digits are floored), so they are cached separately from the microsecond ones. LTZ is keyed
    // by precision only; NTZ (localtimestamp) is keyed by (zone, precision) like its micro sibling.
    val currentTimestampNanos = collection.mutable.HashMap.empty[Int, Literal]
    val localTimestampNanos = collection.mutable.HashMap.empty[(ZoneId, Int), Literal]
  }

  private def expressionTransform(ts: TimeSnapshot): PartialFunction[Expression, Expression] = {
    case cd: CurrentDate =>
      ts.currentDates.getOrElseUpdate(cd.zoneId, {
        Literal.create(
          DateTimeUtils.microsToDays(ts.currentTimestampMicros, cd.zoneId), DateType)
      })
    // CAST(time AS TIMESTAMP_NTZ(q)) fills the date fields from CURRENT_DATE. Rewrite it to
    // a date+time builder anchored on the same query-stable current date literal that
    // current_date() resolves to, so all references agree within the query. The builder's
    // `replacement` (a StaticInvoke) is emitted directly because ReplaceExpressions has
    // already run earlier in this batch and will not expand a fresh RuntimeReplaceable.
    case c: Cast if Cast.isTimeToTimestampNTZ(c.child.dataType, c.dataType) =>
      val dateLit = ts.currentDates.getOrElseUpdate(c.zoneId, {
        Literal.create(
          DateTimeUtils.microsToDays(ts.currentTimestampMicros, c.zoneId), DateType)
      })
      c.dataType match {
        case n: TimestampNTZNanosType =>
          MakeTimestampNTZNanos(dateLit, c.child, n.precision).replacement
        case _: TimestampNTZType =>
          MakeTimestampNTZ(dateLit, c.child).replacement
        case other =>
          // Unreachable: the outer guard `Cast.isTimeToTimestampNTZ` only matches the micro
          // TimestampNTZType and the nanosecond TimestampNTZNanosType targets.
          throw SparkException.internalError(
            s"Unexpected target type in TIME -> TIMESTAMP_NTZ rewrite: $other")
      }
    // CAST(time AS TIMESTAMP_LTZ(q)) likewise fills the date fields from CURRENT_DATE.
    // Rewrite it to a zone-aware date+time builder anchored on the same query-stable current
    // date literal, so all references agree within the query.
    case c: Cast if Cast.isTimeToTimestampLTZ(c.child.dataType, c.dataType) =>
      val dateLit = ts.currentDates.getOrElseUpdate(c.zoneId, {
        Literal.create(
          DateTimeUtils.microsToDays(ts.currentTimestampMicros, c.zoneId), DateType)
      })
      c.dataType match {
        case l: TimestampLTZNanosType =>
          MakeTimestampLTZNanos(dateLit, c.child, l.precision, c.timeZoneId).replacement
        case _: TimestampType =>
          MakeTimestampLTZ(dateLit, c.child, c.timeZoneId).replacement
        case other =>
          // Unreachable: the outer guard `Cast.isTimeToTimestampLTZ` only matches the micro
          // TimestampType and the nanosecond TimestampLTZNanosType targets.
          throw SparkException.internalError(
            s"Unexpected target type in TIME -> TIMESTAMP_LTZ rewrite: $other")
      }
    case currentTimeType : CurrentTime =>
      val truncatedTime = truncateTimeToPrecision(ts.currentTimeOfDayNanos,
        currentTimeType.precision)
      Literal.create(truncatedTime, TimeType(currentTimeType.precision))
    case CurrentTimestamp() | Now() => ts.currentTime
    case ct: CurrentTimestampNanos =>
      ts.currentTimestampNanos.getOrElseUpdate(ct.precision, {
        Literal.create(
          instantToTimestampNanos(ts.instant, ct.precision),
          TimestampLTZNanosType(ct.precision))
      })
    case CurrentTimeZone() => ts.timezone
    case localTimestamp: LocalTimestamp =>
      ts.localTimestamps.getOrElseUpdate(localTimestamp.zoneId, {
        val asDateTime = LocalDateTime.ofInstant(ts.instant, localTimestamp.zoneId)
        Literal.create(localDateTimeToMicros(asDateTime), TimestampNTZType)
      })
    case lt: LocalTimestampNanos =>
      ts.localTimestampNanos.getOrElseUpdate((lt.zoneId, lt.precision), {
        val asDateTime = LocalDateTime.ofInstant(ts.instant, lt.zoneId)
        Literal.create(
          localDateTimeToTimestampNanos(asDateTime, lt.precision),
          TimestampNTZNanosType(lt.precision))
      })
  }

  /**
   * Whether `e` is a `DateTimeUtils.makeTimestamp*` builder `StaticInvoke`, the shape
   * `expressionTransform` emits when stabilizing a TIME -> TIMESTAMP cast.
   */
  private[optimizer] def isMakeTimestampBuilder(e: Expression): Boolean = e match {
    case si: StaticInvoke if si.staticObject == classOf[DateTimeUtils.type] =>
      si.functionName.startsWith("makeTimestamp")
    case _ => false
  }
}

/**
 * Replaces the expression of CurrentDatabase, CurrentCatalog, CurrentPath, and CurrentUser
 * with the current values.
 */
case class ReplaceCurrentLike(catalogManager: CatalogManager) extends Rule[LogicalPlan] {
  def apply(plan: LogicalPlan): LogicalPlan = {
    plan.transformAllExpressionsWithPruning(_.containsPattern(CURRENT_LIKE))(currentLikeRewrite)
  }

  /**
   * Replaces the current catalog/database/path/user expressions in a single expression tree.
   *
   * Does not descend into subquery plans (e.g. `ScalarSubquery`). A caller whose expression
   * may contain a subquery must rewrite those plans separately.
   */
  private[sql] def applyForExpression(expression: Expression): Expression = {
    expression.transformWithPruning(_.containsPattern(CURRENT_LIKE))(currentLikeRewrite)
  }

  private def currentLikeRewrite: PartialFunction[Expression, Expression] = {
    import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._
    lazy val currentNamespace = catalogManager.currentNamespace.quoted
    lazy val currentCatalog = catalogManager.currentCatalog.name()
    lazy val currentUser = CurrentUserContext.getCurrentUser
    lazy val currentPathStr = catalogManager.currentPathString

    {
      case CurrentDatabase() =>
        Literal.create(currentNamespace, StringType)
      case CurrentCatalog() =>
        Literal.create(currentCatalog, StringType)
      case CurrentPath() =>
        Literal.create(currentPathStr, StringType)
      case CurrentUser() =>
        Literal.create(currentUser, StringType)
    }
  }
}

/**
 * Replaces casts of special datetime strings by its date/timestamp values
 * if the input strings are foldable.
 */
object SpecialDatetimeValues extends Rule[LogicalPlan] {
  private val conv: PartialFunction[DataType, (String, ZoneId) => Option[Any]] = {
    case DateType => convertSpecialDate
    case TimestampType => convertSpecialTimestamp
    case TimestampNTZType => convertSpecialTimestampNTZ
    case TimestampLTZNanosType(p) => convertSpecialTimestampLTZNanos(_, _, p)
    case TimestampNTZNanosType(p) => convertSpecialTimestampNTZNanos(_, _, p)
  }
  def apply(plan: LogicalPlan): LogicalPlan = {
    plan.transformAllExpressionsWithPruning(_.containsPattern(CAST))(specialDatetimeRewrite)
  }

  /**
   * Replaces casts of foldable special datetime strings in a single expression tree.
   *
   * Does not descend into subquery plans (e.g. `ScalarSubquery`). A caller whose expression
   * may contain a subquery must rewrite those plans separately.
   */
  private[sql] def applyForExpression(expression: Expression): Expression = {
    expression.transformWithPruning(_.containsPattern(CAST))(specialDatetimeRewrite)
  }

  /** Whether this rule may replace a cast to `dt`. */
  private[sql] def rewrites(dt: DataType): Boolean = conv.isDefinedAt(dt)

  /** Whether this rule replaces a cast of `s` to `dt` with the value of a special value. */
  private def replaces(s: UTF8String, dt: DataType): Boolean =
    conv.lift(dt).exists(_(s.toString, java.time.ZoneOffset.UTC).isDefined)

  /**
   * Whether this rule replaces a cast of `s` to `dt` with a value that reads the current date, that
   * is, the value of a special value other than 'epoch'.
   */
  private[sql] def readsCurrentDate(s: UTF8String, dt: DataType): Boolean =
    replaces(s, dt) && !DateTimeUtils.isEpochSpecialValue(s.toString)

  /**
   * The constant string that `cast` casts, or None if it casts something else or evaluating the
   * string fails. Unlike the rule on a cast to DATE, TIMESTAMP or TIMESTAMP_NTZ, this does not
   * throw.
   */
  private[sql] def constantString(cast: Cast): Option[UTF8String] = cast.child match {
    case e if isConstantString(e) =>
      try {
        Option(e.eval().asInstanceOf[UTF8String])
      } catch {
        case NonFatal(_) => None
      }
    case _ => None
  }

  /**
   * The special value that `cast` casts, such as 'today' or 'epoch', which this rule replaces with
   * its value, or None if it casts something else.
   */
  private[sql] def specialValueOf(cast: Cast): Option[UTF8String] =
    if (rewrites(cast.dataType)) constantString(cast).filter(replaces(_, cast.dataType)) else None

  /**
   * The value of `s` cast to `dt` if `s` is 'epoch', whose value depends neither on the time zone
   * nor on the current date, or None otherwise.
   */
  private def epochValue(s: UTF8String, dt: DataType): Option[Literal] =
    if (DateTimeUtils.isEpochSpecialValue(s.toString)) {
      conv.lift(dt).flatMap(_(s.toString, java.time.ZoneOffset.UTC)).map(Literal(_, dt))
    } else {
      None
    }

  /**
   * Replaces a cast of 'epoch' in `expression` with its value, as this rule does, unless Spark
   * cannot tell that its string does not depend on the context, such as the current date. It
   * keeps the other casts that this rule may replace, and does not look into them. An expression
   * that the optimizer failed to fold is kept as it is, as Spark evaluates it.
   */
  private[sql] def withEpochValues(expression: Expression): Expression = expression match {
    case e if !e.containsPattern(CAST) || e.containsTag(ConstantFolding.FAILED_TO_EVALUATE) => e
    case cast @ Cast(e, dt, _, _) if rewrites(dt) && isConstantString(e) =>
      val special = if (e.contextIndependentFoldable) cast.specialDatetimeValue else None
      special.flatMap(epochValue(_, dt)).getOrElse(cast)
    case other => other.mapChildren(withEpochValues)
  }

  private val specialDatetimeRewrite: PartialFunction[Expression, Expression] = {
    case cast @ Cast(e, dt, _, _) if rewrites(dt) && isConstantString(e) =>
      val str = dt match {
        // A nanos cast keeps a failing input, so that it fails only if evaluated. The other
        // types evaluate the input eagerly.
        case _: AnyTimestampNanoType => constantString(cast)
        case _ => Option(e.eval())
      }
      str
        .flatMap(s => conv(dt)(s.toString, cast.zoneId))
        .map(Literal(_, dt))
        .getOrElse(cast)
  }

  private def isConstantString(e: Expression): Boolean =
    e.foldable && e.dataType.isInstanceOf[StringType]
}

object ReplaceTranspose extends Rule[LogicalPlan] {
  def apply(plan: LogicalPlan): LogicalPlan = plan.transform {
    case t @ Transpose(output, data) =>
      LocalRelation(output, data)
  }
}
