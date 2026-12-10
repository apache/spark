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

import java.util.Locale

import scala.collection.mutable

import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys.{ANALYSIS_ERROR, MESSAGE, QUERY_PLAN}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.ExtendedAnalysisException
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeReference, AttributeSet, CreateArray, CreateNamedStruct, CurrentDate, CurrentTimestampLike, ElementAt, EqualTo, ExplodeBase, Expression, GetArrayItem, GetArrayStructFields, GetStructField, GroupingSets, Inline, Literal, LocalTimestamp, LocalTimestampNanos, MonotonicallyIncreasingID, NamedExpression, SessionWindow, TaggingExpression, TimestampAdd, TimestampAddInterval, WindowExpression}
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.streaming.InternalOutputModes
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryExecutionErrors}
import org.apache.spark.sql.errors.QueryCompilationErrors.{toSQLExpr, toSQLStmt}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.{GroupStateTimeout, OutputMode}
import org.apache.spark.sql.types.{ArrayType, CalendarIntervalType, DataType, DayTimeIntervalType, MapType, StructType}
import org.apache.spark.unsafe.types.CalendarInterval

/**
 * Analyzes the presence of unsupported operations in a logical plan.
 */
object UnsupportedOperationChecker extends Logging {

  // Pipeline definition commands are always root plans and must reach SparkStrategies.Pipelines
  // for their dedicated errors. Materialized views are intentionally excluded because their
  // queries are batch queries and must continue to reject streaming sources here.
  private def isPipelineDefinition(plan: LogicalPlan): Boolean = plan match {
    case _: CreateStreamingTableAsSelect | _: CreateStreamingTableAutoCdc |
        _: CreateFlowCommand => true
    case _ => false
  }

  def checkForBatch(plan: LogicalPlan): Unit = {
    if (isPipelineDefinition(plan)) {
      return
    }
    plan.foreachUp {
      case p if p.isStreaming =>
        throwError("Queries with streaming sources must be executed with writeStream.start(), or " +
          "from a streaming table or flow definition within a Spark Declarative Pipeline.")(p)

      case d: DeduplicateWithinWatermark =>
        throwError("dropDuplicatesWithinWatermark is not supported with batch " +
          "DataFrames/DataSets")(d)

      case _ =>
    }
  }

  /**
   * Checks if the expression has a event time column
   * @param exp the expression to be checked
   * @return true if it is a event time column.
   */
  def hasEventTimeCol(exp: Expression): Boolean = exp.exists {
    case a: AttributeReference => a.metadata.contains(EventTimeWatermark.delayKey)
    case _ => false
  }

  /**
   * This method, combined with isStatefulOperation, determines all disallowed
   * behaviors in multiple stateful operators.
   * Concretely, All conditions defined below cannot be followed by any streaming stateful
   * operator as defined in isStatefulOperation.
   * @param p logical plan to be checked
   * @param outputMode query output mode
   * @return true if it is not allowed when followed by any streaming stateful
   * operator as defined in isStatefulOperation.
   */
  private def ifCannotBeFollowedByStatefulOperation(
      p: LogicalPlan, outputMode: OutputMode): Boolean = p match {
    // FlatMapGroupsWithState configured with event time
    case f @ FlatMapGroupsWithState(_, _, _, _, _, _, _, _, _, timeout, _, _, _, _, _, _)
      if f.isStreaming && timeout == GroupStateTimeout.EventTimeTimeout => true
    case p @ FlatMapGroupsInPandasWithState(_, _, _, _, _, timeout, _)
      if p.isStreaming && timeout == GroupStateTimeout.EventTimeTimeout => true
    case a: Aggregate if a.isStreaming && outputMode != InternalOutputModes.Append => true
    // Since the Distinct node will be replaced to Aggregate in the optimizer rule
    // [[ReplaceDistinctWithAggregate]], here we also need to check all Distinct node by
    // assuming it as Aggregate.
    case d @ Distinct(_: LogicalPlan) if d.isStreaming
      && outputMode != InternalOutputModes.Append => true
    case _ => false
  }

  /**
   * Checks if a logical plan is a streaming stateful operation.
   * Stateful operations include aggregations, stream-stream joins, deduplication,
   * and stateful transformations (FlatMapGroupsWithState, TransformWithState, etc.).
   * Note: Deduplicate is only counted as stateful when it has an event time column.
   * @param p the logical plan to be checked
   * @return true if there is a streaming stateful operation
   */
  def isStatefulOperation(p: LogicalPlan): Boolean = p match {
    case s: Aggregate if s.isStreaming => true
    // Since the Distinct node will be replaced to Aggregate in the optimizer rule
    // [[ReplaceDistinctWithAggregate]], here we also need to check all Distinct node by
    // assuming it as Aggregate.
    case d @ Distinct(_: LogicalPlan) if d.isStreaming => true
    case _ @ Join(left, right, _, _, _) if left.isStreaming && right.isStreaming => true
    case f: FlatMapGroupsWithState if f.isStreaming => true
    case f: FlatMapGroupsInPandasWithState if f.isStreaming => true
    case d: Deduplicate if d.isStreaming && d.keys.exists(hasEventTimeCol) => true
    case d: DeduplicateWithinWatermark if d.isStreaming => true
    case t: TransformWithState if t.isStreaming => true
    case t: TransformWithStateInPySpark if t.isStreaming => true
    case _ => false
  }

  /**
   * Checks for possible correctness issue in chained stateful operators. The behavior is
   * controlled by SQL config `spark.sql.streaming.statefulOperator.checkCorrectness.enabled`.
   * Once it is enabled, an analysis exception will be thrown. Otherwise, Spark will just
   * print a warning message.
   */
  def checkStreamingQueryGlobalWatermarkLimit(plan: LogicalPlan, outputMode: OutputMode): Unit = {
    val failWhenDetected = SQLConf.get.statefulOperatorCorrectnessCheckEnabled
    try {
      plan.foreach { subPlan =>
        if (isStatefulOperation(subPlan)) {
          subPlan.find { p =>
            (p ne subPlan) && ifCannotBeFollowedByStatefulOperation(p, outputMode)
          }.foreach { _ =>
            val errorMsg = "Detected pattern of possible 'correctness' issue " +
              "due to global watermark. " +
              "The query contains stateful operation which can emit rows older than " +
              "the current watermark plus allowed late record delay, which are \"late rows\"" +
              " in downstream stateful operations and these rows can be discarded. " +
              "Please refer the programming guide doc for more details. If you understand " +
              "the possible risk of correctness issue and still need to run the query, " +
              "you can disable this check by setting the config " +
              "`spark.sql.streaming.statefulOperator.checkCorrectness.enabled` to false."
            throwError(errorMsg)(plan)
          }
        }
      }
    } catch {
      case e: AnalysisException if !failWhenDetected =>
        logWarning(log"${MDC(ANALYSIS_ERROR, e.message)};\n${MDC(QUERY_PLAN, plan)}", e)
    }
  }

  /**
   * Checks for an operator that drops late rows after a stream-stream join, when its event time
   * can come from an input of the join that has a watermark but no state cutoff on its event time.
   * It runs in every output mode: aggregations drop late rows in update mode too, and a
   * stream-stream join fails analysis in complete mode. It takes the optimized plan, whose join
   * conditions eviction uses, and in which the optimizer has replaced every CTE reference,
   * MATERIALIZED ones included. It
   * only logs a warning with `STREAMING_JOIN_LEGACY_ALLOW_LATE_ROW_DROP_AFTER_JOIN`, which a
   * checkpoint written before it existed restores, or, as for the check of chained stateful
   * operators, with `STATEFUL_OPERATOR_CHECK_CORRECTNESS_ENABLED` false. For an input evicted by
   * a watermarked join key, it only logs a warning, and only when that key is the input's event
   * time plus a positive constant, which is above it; it does not decide other keys yet.
   */
  def checkStreamStreamJoinOutputWatermark(plan: LogicalPlan): Unit = {
    // Only a stream-stream join can be reported, and one without an equality predicate fails in
    // planning with its own error.
    val streamStreamJoins = plan.collect {
      case j @ Join(l, r, _, _, _) if l.isStreaming && r.isStreaming => j
    }
    if (streamStreamJoins.isEmpty ||
        streamStreamJoins.exists(ExtractEquiJoinKeys.unapply(_).isEmpty)) {
      return
    }
    val failWhenDetected = SQLConf.get.statefulOperatorCorrectnessCheckEnabled &&
      !SQLConf.get.getConf(SQLConf.STREAMING_JOIN_LEGACY_ALLOW_LATE_ROW_DROP_AFTER_JOIN)
    // One warning for each input evicted by a key above its event time, whichever operators read
    // it, and the first input without a cutoff, which the check reports after the warnings.
    val keyEvictedWarnings = mutable.LinkedHashSet.empty[String]
    var rejection: Option[(String, Join)] = None
    plan.foreach { subPlan =>
      if (dropsLateRows(subPlan) && !failsWithMultipleEventTimeColumns(subPlan)) {
        subPlan.foreach {
          case j: Join if (j ne subPlan) && !failsWithMultipleEventTimeColumns(j) =>
            lazy val sources = eventTimeSources(subPlan, j)
            joinInputFindings(j, sources).foreach {
              case WithoutCutoff(side, fix) if rejection.isEmpty =>
                rejection = Some(("Detected pattern of possible 'correctness' issue: the state " +
                  s"of the $side input of a stream-stream join has no cutoff on its event time, " +
                  "so the join can emit its old rows below its output watermark, and a later " +
                  s"stateful operator drops them as late. $fix.", j))
              case _: WithoutCutoff =>
              case KeyAboveEventTime(side, key, eventTime, otherKey, rewritten) =>
                keyEvictedWarnings += s"The state of the $side input of a stream-stream join is " +
                  s"evicted by its join key ${key.sql}, as the join keys have a watermark. That " +
                  s"key is above the event time ${eventTime.sql} of that input, so the join can " +
                  "emit its old rows below its output watermark, and a later stateful operator " +
                  "drops them as late. To avoid it, move the shift to the other input's side of " +
                  s"the condition: join on $rewritten instead of ${otherKey.sql} = ${key.sql}. " +
                  "This changes the join's keys, so start the changed query from a new " +
                  "checkpoint location."
            }
          case _ =>
        }
      }
    }
    keyEvictedWarnings.foreach(warning => logWarning(log"${MDC(MESSAGE, warning)}"))
    try {
      rejection.foreach { case (message, join) => throwError(message)(join) }
    } catch {
      case e: AnalysisException if !failWhenDetected =>
        val keepsRunning =
          if (SQLConf.get.getConf(SQLConf.STREAMING_JOIN_LEGACY_ALLOW_LATE_ROW_DROP_AFTER_JOIN)) {
            "The query keeps running, as it restarted from a checkpoint written before Spark " +
              "checked for this. To fix it, change the query as described and start it from a " +
              "new checkpoint location."
          } else {
            "The query keeps running, as the correctness checks of stateful operators are " +
              "turned off. To fix it, change the query as described."
          }
        logWarning(log"${MDC(ANALYSIS_ERROR, e.message)} ${MDC(MESSAGE, keepsRunning)};\n" +
          log"${MDC(QUERY_PLAN, plan)}", e)
    }
  }

  private sealed trait JoinInputFinding
  // An input without a cutoff on its event time, and how to give it one.
  private case class WithoutCutoff(side: String, fix: String) extends JoinInputFinding
  // An input evicted by its join key at the watermarked position, `key`, which is its event time
  // plus a positive constant, while the other input's key there is `otherKey`, and the condition
  // with the shift on that other side.
  private case class KeyAboveEventTime(
      side: String, key: Expression, eventTime: Attribute, otherKey: Expression,
      rewritten: String) extends JoinInputFinding

  // The inputs of a stream-stream join with an event time that the later operator's event times,
  // `sources`, can come from, as eviction treats them. With a watermark in the join keys, eviction
  // removes the rows of each input by its key at the position that
  // [[StreamingJoinHelper.findJoinKeyOrdinalForWatermark]] finds. The check only decides that key
  // when it is the input's event time plus a positive constant, as [[aboveEventTime]] finds it,
  // which is [[KeyAboveEventTime]] when the later operator reads that event time; other keys are
  // not decided yet. Otherwise, a range condition that bounds the input
  // by the watermark of the other input gives it a cutoff, and the first input without one is
  // [[WithoutCutoff]]. Eviction only uses a top-level event-time column, so an input whose event
  // time is only nested in a struct, array or map has no cutoff then.
  private def joinInputFindings(
      join: Join, sources: => AttributeSet): Seq[JoinInputFinding] = join match {
    case Join(left, right, _, condition, _) if left.isStreaming && right.isStreaming =>
      val evictionKeys = join match {
        case ExtractEquiJoinKeys(_, leftKeys, rightKeys, _, _, _, _, _) =>
          StreamingJoinHelper.findJoinKeyOrdinalForWatermark(leftKeys, rightKeys)
            .map(i => (leftKeys(i), rightKeys(i)))
        case _ => None
      }
      // The confs of the checkpoint are restored here, so this derives cutoffs as eviction does.
      val inexactTermsAsExact =
        SQLConf.get.getConf(SQLConf.STREAMING_JOIN_LEGACY_COUNT_INEXACT_CUTOFF_TERMS_AS_EXACT)
      val seesThroughUnixTimeFunctions = !SQLConf.get.getConf(
        SQLConf.STREAMING_JOIN_LEGACY_DERIVE_NO_CUTOFF_THROUGH_UNIX_TIME_FUNCTIONS)
      def counts(input: LogicalPlan) = sources.exists(input.outputSet.contains)
      def hasCutoff(input: LogicalPlan, other: LogicalPlan) =
        StreamingJoinHelper.getStateValueWatermark(input.outputSet, other.outputSet,
          condition, Some(1000000), inexactTermsAsExact, seesThroughUnixTimeFunctions).isDefined
      def nestsOnly(input: LogicalPlan) = !input.output.exists(hasEventTimeCol) &&
        input.output.exists(a => nestsEventTime(a.dataType))
      val inputs = Seq(("left", left, right, evictionKeys),
        ("right", right, left, evictionKeys.map(_.swap)))
      inputs.flatMap {
        case (side, input, _, Some((key, otherKey))) =>
          aboveEventTime(key, otherKey, input).collect {
            case (eventTime, rewritten) if sources.contains(eventTime) =>
              KeyAboveEventTime(side, key, eventTime, otherKey, rewritten)
          }
        case _ => None
      } ++ inputs.collectFirst {
        case (side, input, other, None) if input.output.exists(hasEventTimeCol) &&
            !hasCutoff(input, other) && counts(input) => WithoutCutoff(side, "Add a watermark " +
          "in the join keys or a range condition that bounds that input by the other input's " +
          "watermark")
        case (side, input, _, None) if nestsOnly(input) && counts(input) => WithoutCutoff(side,
          "Its event time is only inside a struct, array or map column, which state eviction " +
            "does not use, so keep it as a top-level column of that input and bound it by a " +
            "range condition on the other input's watermark, or add a watermark in the join keys")
      }
    case _ => Nil
  }

  // The event-time column of `input` that `key` is, plus a positive constant of a fixed length,
  // as the optimizer leaves the addition of an interval or a timestampadd quantity, and the
  // condition with the shift on the side of `otherKey`. Any other key is not decided.
  private def aboveEventTime(
      key: Expression, otherKey: Expression, input: LogicalPlan): Option[(Attribute, String)] = {
    def eventTimeOf(e: Expression): Option[Attribute] = e match {
      case a: Attribute => input.output.find(_.exprId == a.exprId).filter(hasEventTimeCol)
      case _ => None
    }
    def isPositive(interval: Literal): Boolean = (interval.value, interval.dataType) match {
      case (micros: Long, _: DayTimeIntervalType) => micros > 0
      // A calendar interval with months returns early below.
      case (c: CalendarInterval, CalendarIntervalType) =>
        c.days >= 0 && c.microseconds >= 0 && (c.days > 0 || c.microseconds > 0)
      case _ => false
    }
    // Spark adds months, and days in a time zone whose offset changes, in the session time zone,
    // and clamps to the end of a month, so moving such a shift, or a timestampadd quantity of a
    // day or a longer unit, to the other input's side can match other rows. The check gives no
    // warning for such a key (SPARK-62766).
    if (StreamingJoinHelper.hasCalendarInterval(key)) return None
    key match {
      case TimestampAddInterval(time, interval: Literal, _) if isPositive(interval) =>
        eventTimeOf(time).map(t => t -> s"${otherKey.sql} - ${interval.sql} = ${t.sql}")
      case TimestampAdd(unit, Literal(quantity: Long, _), time, _) if quantity > 0 =>
        eventTimeOf(time).map { t =>
          t -> s"timestampadd($unit, ${-quantity}, ${otherKey.sql}) = ${t.sql}"
        }
      case _ => None
    }
  }

  private def nestsEventTime(dataType: DataType): Boolean = dataType match {
    case s: StructType => s.fields.exists { f =>
      f.metadata.contains(EventTimeWatermark.delayKey) || nestsEventTime(f.dataType)
    }
    case a: ArrayType => nestsEventTime(a.elementType)
    case m: MapType => nestsEventTime(m.keyType) || nestsEventTime(m.valueType)
    case _ => false
  }

  // The part of a traced value that a later operator's event time is read from: the struct
  // fields, by ordinal, and the array elements, as `ElementStep`, that it is read through, from
  // the outside in, and below them the whole value, or, when `whole` is false, a part of it that
  // the check cannot tell.
  private case class ValuePart(steps: List[Int], whole: Boolean) {
    def under(step: Int): ValuePart = copy(steps = step :: steps)
  }
  private val ElementStep = -1
  private val WholeValue = ValuePart(Nil, whole = true)
  private val UnknownPart = ValuePart(Nil, whole = false)

  private def isComplex(dataType: DataType): Boolean = dataType match {
    case _: StructType | _: ArrayType | _: MapType => true
    case _ => false
  }

  /**
   * The columns, each with the part of its value, that `part` of the value of `e` is computed
   * from:
   *  - a read of a struct field or an array element goes on with the struct or the array, with
   *    that field or element before `part`; the index of an element is not traced, as it only
   *    picks the element;
   *  - a struct or an array that `e` builds goes on with the value of the field, or of each
   *    element, that `part` starts with, or with all of them for the whole value. For a part that
   *    the check cannot tell, it goes on with none of them, as it cannot tell which reaches the
   *    event time;
   *  - the whole session window column goes on with its start only: Spark drops a row as late by
   *    the end of its session window, and keeps only rows whose session ends after it starts;
   *  - any other expression is computed from all of its inputs: a scalar input goes on whole, and
   *    a struct, array or map input goes on with a part that the check cannot tell.
   */
  private def valueSources(e: Expression, part: ValuePart): Seq[(Attribute, ValuePart)] =
    e match {
      case a: Attribute => Seq(a -> part)
      case a @ Alias(window, _) if part == WholeValue && isSessionWindow(a) =>
        valueSources(window, ValuePart(List(0), whole = true))
      case Alias(child, _) => valueSources(child, part)
      case t: TaggingExpression => valueSources(t.child, part)
      case GetStructField(struct, ordinal, _) => valueSources(struct, part.under(ordinal))
      case GetArrayItem(array, _, _) => valueSources(array, part.under(ElementStep))
      case ElementAt(array, _, _, _) if array.dataType.isInstanceOf[ArrayType] =>
        valueSources(array, part.under(ElementStep))
      case GetArrayStructFields(array, _, ordinal, _, _) =>
        valueSources(array, ValuePart(ElementStep :: ordinal :: part.steps.drop(1), part.whole))
      case struct: CreateNamedStruct => part.steps match {
        case ordinal :: rest => valueSources(struct.valExprs(ordinal), ValuePart(rest, part.whole))
        case Nil if part.whole => struct.valExprs.flatMap(valueSources(_, WholeValue))
        case Nil => Nil
      }
      case CreateArray(elements, _) => part.steps match {
        case ElementStep :: rest => elements.flatMap(valueSources(_, ValuePart(rest, part.whole)))
        case Nil if part.whole => elements.flatMap(valueSources(_, WholeValue))
        case _ => Nil
      }
      case other => other.children.flatMap { child =>
        valueSources(child, if (isComplex(child.dataType)) UnknownPart else WholeValue)
      }
    }

  private def isSessionWindow(alias: Alias): Boolean =
    alias.metadata.contains(SessionWindow.marker) && alias.metadata.getBoolean(SessionWindow.marker)

  /**
   * Traces the event-time columns by which `operator` drops late rows, its `lateRowColumns` in
   * each of its inputs, down to the output of `join`. With each traced column goes the part of
   * its value that the event time is read from, which [[valueSources]] follows through
   * expressions. Each node on a path is handled by the first rule that applies:
   *  - the join itself: the path ends at the traced columns;
   *  - a node that the path reaches with no traced column, or that does not contain the join: the
   *    path ends at no column;
   *  - a projection, the expansion of a sliding window, or a generator: the path goes on with the
   *    columns that the traced values are computed from. A column that explode, posexplode or
   *    inline generates comes from an element of the array it reads, and for inline, from the
   *    field at the column's position in that element;
   *  - a union: the path goes on into each of its inputs, with the columns at the same positions;
   *  - the event-time column that transformWithState names: the path ends there for that column,
   *    as Spark fails the query when transformWithState emits a row at or below the watermark;
   *  - another operator that drops late rows, whose own check traces every traced column (each
   *    is one of its `lateRowColumns`, or for an aggregation, computed only from them): the path
   *    ends at no column;
   *  - any other node that is not stateful: the path goes on into each of its inputs with the
   *    traced columns that the input outputs. A traced column that the node computes, such as the
   *    output of a typed map or mapInPandas, counts no input of the join, as the check cannot see
   *    which input columns it comes from;
   *  - anything else, which is a stateful operator that does not drop late rows by the traced
   *    columns, such as flatMapGroupsWithState without an event-time timeout or transformWithState
   *    outside its event-time column: the check cannot decide which columns reach a later operator
   *    through it, so the path counts no input of the join.
   * Returns the columns of the join's output that the later operator's event times can come from.
   */
  private def eventTimeSources(operator: LogicalPlan, join: Join): AttributeSet = {
    // The nodes, by identity, that hold the join: the join and its ancestors below `operator`.
    val holdsJoin = java.util.Collections.newSetFromMap(
      new java.util.IdentityHashMap[LogicalPlan, java.lang.Boolean])
    def markHolders(p: LogicalPlan): Boolean = {
      val holds = (p eq join) || p.children.map(markHolders).contains(true)
      if (holds) holdsJoin.add(p)
      holds
    }
    markHolders(operator)
    type Traced = Seq[(Attribute, ValuePart)]
    def traceAll(paths: Seq[(LogicalPlan, Traced)]): AttributeSet =
      paths.foldLeft(AttributeSet.empty) { case (sources, (plan, traced)) =>
        sources ++ trace(plan, traced.distinctBy { case (a, part) => (a.exprId, part) })
      }
    def defined(output: Seq[Attribute], traced: Traced): Seq[(Int, ValuePart)] =
      traced.flatMap { case (a, part) =>
        Some(output.indexWhere(_.exprId == a.exprId)).filter(_ >= 0).map(_ -> part)
      }
    def trace(plan: LogicalPlan, traced: Traced): AttributeSet = {
      val attrs = AttributeSet(traced.map(_._1))
      plan match {
        case p if p eq join => attrs
        case p if traced.isEmpty || !holdsJoin.contains(p) => AttributeSet.empty
        case Project(list, child) =>
          traceAll(Seq(child -> defined(list.map(_.toAttribute), traced).flatMap {
            case (i, part) => valueSources(list(i), part)
          }))
        case Expand(projections, output, child) =>
          traceAll(Seq(child -> defined(output, traced).flatMap { case (i, part) =>
            projections.flatMap(projection => valueSources(projection(i), part))
          }))
        case g: Generate =>
          val generated = g.generatorOutput
          val read = defined(generated, traced).flatMap { case (i, part) =>
            g.generator match {
              case e: ExplodeBase if e.child.dataType.isInstanceOf[ArrayType] &&
                  !(e.position && i == 0) =>
                valueSources(e.child, part.under(ElementStep))
              case Inline(array) =>
                valueSources(array, ValuePart(ElementStep :: i :: part.steps, part.whole))
              case generator => valueSources(generator, WholeValue)
            }
          }
          traceAll(Seq(g.child ->
            (traced.filterNot(t => generated.exists(_.exprId == t._1.exprId)) ++ read)))
        case u: Union =>
          // Read once: without lazy set operator output, each read merges the children's output.
          val positions = defined(u.output, traced)
          traceAll(u.children.map { c =>
            c -> positions.map { case (i, part) => c.output(i) -> part }
          })
        case UpdateEventTimeWatermarkColumn(eventTime, _, child)
            if attrs.contains(eventTime) && isTransformWithStateOutput(child) =>
          traceAll(Seq(child -> traced.filterNot(_._1.exprId == eventTime.exprId)))
        case p if dropsLateRows(p) && {
            val own = AttributeSet(p.children.flatMap(lateRowColumns(p, _)))
            attrs.forall { a =>
              p match {
                case agg: Aggregate => agg.aggregateExpressions.exists { e =>
                  e.toAttribute.exprId == a.exprId && e.references.nonEmpty &&
                    e.references.subsetOf(own)
                }
                case _ => own.contains(a)
              }
            }
          } => AttributeSet.empty
        case p if !isStatefulOperation(p) =>
          traceAll(p.children.map(c => c -> traced.filter(t => c.outputSet.contains(t._1))))
        case _ => AttributeSet.empty
      }
    }
    traceAll(operator.children.map(c => c -> lateRowColumns(operator, c).map(_ -> WholeValue)))
  }

  // The output of transformWithState, whose event-time column `UpdateEventTimeColumnExec` checks
  // against transformWithState's watermark for late rows.
  private def isTransformWithStateOutput(plan: LogicalPlan): Boolean = plan match {
    case SerializeFromObject(_, _: TransformWithState) | _: TransformWithStateInPySpark => true
    case _ => false
  }

  // The event-time columns of `child` by which `operator` drops late rows: an aggregation's
  // grouping columns, or else that input's columns. As `WatermarkSupport.findEventTimeColumn`
  // does, only the first one counts when multiple stateful operators are not allowed.
  private def lateRowColumns(operator: LogicalPlan, child: LogicalPlan): Seq[Attribute] = {
    val columns = operator match {
      case a: Aggregate => a.groupingExpressions.flatMap(_.references).filter(hasEventTimeCol)
      case _ => child.output.filter(hasEventTimeCol)
    }
    if (SQLConf.get.getConf(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE)) columns else columns.take(1)
  }

  // A stateful operator that drops late rows by more than one distinct event-time column fails
  // with MULTIPLE_EVENT_TIME_COLUMNS when multiple stateful operators are allowed, so it can't
  // drop joined rows.
  private def failsWithMultipleEventTimeColumns(operator: LogicalPlan): Boolean =
    SQLConf.get.getConf(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE) && operator.children.exists {
      child => lateRowColumns(operator, child).map(_.exprId).distinct.size > 1
    }

  // A stateful operator that drops the input rows below its watermark for late rows, by an
  // event-time column of its input.
  private def dropsLateRows(p: LogicalPlan): Boolean = p.isStreaming && (p match {
      case _: Aggregate | _: Distinct | _: Deduplicate | _: DeduplicateWithinWatermark => true
      case Join(left, right, _, _, _) => left.isStreaming && right.isStreaming
      case f: FlatMapGroupsWithState => f.timeout == GroupStateTimeout.EventTimeTimeout
      case f: FlatMapGroupsInPandasWithState => f.timeout == GroupStateTimeout.EventTimeTimeout
      case t: TransformWithState => t.timeMode == EventTime
      case t: TransformWithStateInPySpark => t.timeMode == EventTime
      case _ => false
    })

  private def checkAvroSupportForStatefulOperator(p: LogicalPlan): Option[String] = p match {
    // TODO: remove operators from this list as support for avro encoding is added
    case s: Aggregate if s.isStreaming => Some("aggregation")
    // Since the Distinct node will be replaced to Aggregate in the optimizer rule
    // [[ReplaceDistinctWithAggregate]], here we also need to check all Distinct node by
    // assuming it as Aggregate.
    case d @ Distinct(_: LogicalPlan) if d.isStreaming => Some("distinct")
    case _ @ Join(left, right, _, _, _) if left.isStreaming && right.isStreaming => Some("join")
    case f: FlatMapGroupsWithState if f.isStreaming => Some("flatMapGroupsWithState")
    case f: FlatMapGroupsInPandasWithState if f.isStreaming =>
      Some("applyInPandasWithState")
    case d: Deduplicate if d.isStreaming => Some("dropDuplicates")
    case d: DeduplicateWithinWatermark if d.isStreaming => Some("dropDuplicatesWithinWatermark")
    case _ => None
  }

  // Rule to check that avro encoding format is not supported in case any
  // non-transformWithState stateful streaming operators are present in the query.
  def checkSupportedStoreEncodingFormats(plan: LogicalPlan): Unit = {
    val storeEncodingFormat = SQLConf.get.stateStoreEncodingFormat
    if (storeEncodingFormat.toLowerCase(Locale.ROOT) == "avro") {
      plan.foreach { subPlan =>
        val operatorOpt = checkAvroSupportForStatefulOperator(subPlan)
        if (operatorOpt.isDefined) {
          val errorMsg = "State store encoding format as avro is not supported for " +
            s"operator=${operatorOpt.get} used within the query"
          throwError(errorMsg)(plan)
        }
      }
    }
  }

  def checkForStreaming(plan: LogicalPlan, outputMode: OutputMode): Unit = {
    if (!plan.isStreaming) {
      throwError(
        "Queries without streaming sources cannot be executed with writeStream.start()")(plan)
    }

    /** Collect all the streaming aggregates in a sub plan */
    def collectStreamingAggregates(subplan: LogicalPlan): Seq[Aggregate] = {
      subplan.collect {
        case a: Aggregate if a.isStreaming => a
        // Since the Distinct node will be replaced to Aggregate in the optimizer rule
        // [[ReplaceDistinctWithAggregate]], here we also need to check all Distinct node by
        // assuming it as Aggregate.
        case d @ Distinct(c: LogicalPlan) if d.isStreaming => Aggregate(c.output, c.output, c)
      }
    }

    val mapGroupsWithStates = plan.collect {
      case f: FlatMapGroupsWithState if f.isStreaming && f.isMapGroupsWithState => f
    }

    // Disallow multiple `mapGroupsWithState`s.
    if (mapGroupsWithStates.size >= 2) {
      throwError(
        "Multiple mapGroupsWithStates are not supported on a streaming DataFrames/Datasets")(plan)
    }

    val flatMapGroupsWithStates = plan.collect {
      case f: FlatMapGroupsWithState if f.isStreaming && !f.isMapGroupsWithState => f
    }

    // Disallow mixing `mapGroupsWithState`s and `flatMapGroupsWithState`s
    if (mapGroupsWithStates.nonEmpty && flatMapGroupsWithStates.nonEmpty) {
      throwError(
        "Mixing mapGroupsWithStates and flatMapGroupsWithStates are not supported on a " +
          "streaming DataFrames/Datasets")(plan)
    }

    // Only allow multiple `FlatMapGroupsWithState(Append)`s in append mode.
    if (flatMapGroupsWithStates.size >= 2 && (
      outputMode != InternalOutputModes.Append ||
        flatMapGroupsWithStates.exists(_.outputMode != InternalOutputModes.Append)
      )) {
      throwError(
        "Multiple flatMapGroupsWithStates are not supported when they are not all in append mode" +
          " or the output mode is not append on a streaming DataFrames/Datasets")(plan)
    }

    val applyInPandasWithStates = plan.collect {
      case f: FlatMapGroupsInPandasWithState if f.isStreaming => f
    }

    // Disallow multiple `applyInPandasWithState`s.
    if (applyInPandasWithStates.size > 1) {
      throwError(
        "Multiple applyInPandasWithStates are not supported on a streaming " +
          "DataFrames/Datasets")(plan)
    }

    // check to see that if store encoding format is set to true, then we have no stateful
    // operators in the query or only variants of operators that support avro encoding such as
    // transformWithState.
    checkSupportedStoreEncodingFormats(plan)

    val aggregates = collectStreamingAggregates(plan)
    // Disallow some output mode
    outputMode match {
      case InternalOutputModes.Append if aggregates.nonEmpty =>
        val aggregate = aggregates.head

        // Find any attributes that are associated with an eventTime watermark.
        val watermarkAttributes = aggregate.groupingExpressions.collect {
          case a: Attribute if a.metadata.contains(EventTimeWatermark.delayKey) => a
        }

        // We can append rows to the sink once the group is under the watermark. Without this
        // watermark a group is never "finished" so we would never output anything.
        if (watermarkAttributes.isEmpty) {
          throw QueryCompilationErrors.unsupportedOutputModeForStreamingOperationError(
            outputMode, "streaming aggregations without watermark")
        }

      case InternalOutputModes.Update if aggregates.nonEmpty =>
        val aggregate = aggregates.head

        val existingSessionWindow = aggregate.groupingExpressions.exists {
          case attr: AttributeReference
            if attr.metadata.contains(SessionWindow.marker) &&
               attr.metadata.getBoolean(SessionWindow.marker) => true
          case _ => false
        }

        if (existingSessionWindow) {
          throw QueryCompilationErrors.unsupportedOutputModeForStreamingOperationError(
            outputMode, "session window streaming aggregations")
        }

      case InternalOutputModes.Complete if aggregates.isEmpty =>
        throw QueryCompilationErrors.unsupportedOutputModeForStreamingOperationError(
          outputMode, "no streaming aggregations")

      case _ =>
    }

    // The streaming Change Data Capture (CDC) post-processing rewrites in
    // [[ResolveChangelogTable]] are designed and validated only for Append output mode.
    // Two markers can identify a CDC-rewritten plan:
    //   - The row-level rewrite (`addStreamingRowLevelPostProcessing`) injects a
    //     streaming Aggregate whose `__spark_cdc_events` alias's output attribute
    //     carries the metadata marker
    //     `ResolveChangelogTable.streamingPostProcessingMarker` (mirrors
    //     `SessionWindow.marker` / `EventTimeWatermark.delayKey`).
    //   - The netChanges rewrite (`addStreamingNetChangeComputation`) injects a
    //     `TransformWithState` driven by `CdcNetChangesStatefulProcessor`.
    // Under Update or Complete the Aggregate / TransformWithState would re-emit
    // per-batch state changes or the full result table per batch, neither of which
    // matches batch CDC semantics. (Complete mode without any streaming Aggregate is
    // already rejected by the generic `aggregates.isEmpty` check above, so the
    // netChanges-only marker is needed here primarily to catch Update mode.) Reject
    // those modes at analysis time with a clear error rather than silently producing
    // a misleading change feed.
    val containsCdcRowLevelRewrite = aggregates.exists(a => a.aggregateExpressions.exists {
      case ne: NamedExpression if ne.resolved =>
        ne.metadata.contains(ResolveChangelogTable.streamingPostProcessingMarker) &&
          ne.metadata.getBoolean(ResolveChangelogTable.streamingPostProcessingMarker)
      case _ => false
    })
    val containsCdcNetChangesProcessor = plan.exists {
      case t: TransformWithState if t.isStreaming &&
        t.statefulProcessor.isInstanceOf[CdcNetChangesStatefulProcessor] => true
      case _ => false
    }
    if (outputMode != InternalOutputModes.Append &&
        (containsCdcRowLevelRewrite || containsCdcNetChangesProcessor)) {
      throw QueryCompilationErrors.unsupportedOutputModeForStreamingOperationError(
        outputMode, "Change Data Capture (CDC) streaming reads with post-processing")
    }

    /**
     * Whether the subplan will contain complete data or incremental data in every incremental
     * execution. Some operations may be allowed only when the child logical plan gives complete
     * data.
     */
    def containsCompleteData(subplan: LogicalPlan): Boolean = {
      val aggs = subplan.collect { case a@Aggregate(_, _, _, _) if a.isStreaming => a }
      // Either the subplan has no streaming source, or it has aggregation with Complete mode
      !subplan.isStreaming || (aggs.nonEmpty && outputMode == InternalOutputModes.Complete)
    }

    def checkUnsupportedExpressions(implicit operator: LogicalPlan): Unit = {
      val unsupportedExprs = operator.expressions.flatMap(_.collect {
        case m: MonotonicallyIncreasingID => m
      }).distinct
      if (unsupportedExprs.nonEmpty) {
        throwError("Expression(s): " + unsupportedExprs.map(_.sql).mkString(", ") +
          " is not supported with streaming DataFrames/Datasets")
      }
    }

    plan.foreachUp { implicit subPlan =>

      // Operations that cannot exists anywhere in a streaming plan
      subPlan match {

        case Aggregate(groupingExpressions, aggregateExpressions, child, _) =>
          val distinctAggExprs = aggregateExpressions.flatMap { expr =>
            expr.collect { case ae: AggregateExpression if ae.isDistinct => ae }
          }
          val haveGroupingSets = groupingExpressions.exists(_.isInstanceOf[GroupingSets])

          throwErrorIf(
            child.isStreaming && distinctAggExprs.nonEmpty,
            "Distinct aggregations are not supported on streaming DataFrames/Datasets. Consider " +
              "using approx_count_distinct() instead.")

          throwErrorIf(
            child.isStreaming && haveGroupingSets,
            "Grouping Sets is not supported on streaming DataFrames/Datasets"
          )

        case _: Command =>
          throwError("Commands like CreateTable*, AlterTable*, Show* are not supported with " +
            "streaming DataFrames/Datasets")

        case _: InsertIntoDir =>
          throwError("InsertIntoDir is not supported with streaming DataFrames/Datasets")

        // mapGroupsWithState and flatMapGroupsWithState
        case m: FlatMapGroupsWithState if m.isStreaming =>

          // Check compatibility with output modes and aggregations in query
          val aggsInQuery = collectStreamingAggregates(plan)

          if (m.initialState.isStreaming) {
            // initial state has to be a batch relation
            throwError("Non-streaming DataFrame/Dataset is not supported as the" +
              " initial state in [flatMap|map]GroupsWithState operation on a streaming" +
              " DataFrame/Dataset")
          }
          if (m.isMapGroupsWithState) {                       // check mapGroupsWithState
            // allowed only in update query output mode
            if (outputMode != InternalOutputModes.Update) {
              throwError(
                "mapGroupsWithState is not supported with " +
                  s"$outputMode output mode on a streaming DataFrame/Dataset")
            }
          } else {                                           // check flatMapGroupsWithState
            if (aggsInQuery.isEmpty) {
              // flatMapGroupsWithState without aggregation: operation's output mode must
              // match query output mode
              m.outputMode match {
                case InternalOutputModes.Update if outputMode != InternalOutputModes.Update =>
                  throwError(
                    "flatMapGroupsWithState in update mode is not supported with " +
                      s"$outputMode output mode on a streaming DataFrame/Dataset")

                case InternalOutputModes.Append if outputMode != InternalOutputModes.Append =>
                  throwError(
                    "flatMapGroupsWithState in append mode is not supported with " +
                      s"$outputMode output mode on a streaming DataFrame/Dataset")

                case _ =>
              }
            } else {
              // flatMapGroupsWithState with aggregation: update operation mode not allowed
              if (m.outputMode == InternalOutputModes.Update) {
                throwError(
                  "flatMapGroupsWithState in update mode is not supported with " +
                    "aggregation on a streaming DataFrame/Dataset")
              }
            }
          }

          // Check compatibility with timeout configs
          if (m.timeout == EventTimeTimeout) {
            // With event time timeout, watermark must be defined.
            val watermarkAttributes = m.child.output.collect {
              case a: Attribute if a.metadata.contains(EventTimeWatermark.delayKey) => a
            }
            if (watermarkAttributes.isEmpty) {
              throwError(
                "Watermark must be specified in the query using " +
                  "'[Dataset/DataFrame].withWatermark()' for using event-time timeout in a " +
                  "[map|flatMap]GroupsWithState. Event-time timeout not supported without " +
                  "watermark.")(plan)
            }
          }

        // applyInPandasWithState
        case m: FlatMapGroupsInPandasWithState if m.isStreaming =>
          // Check compatibility with output modes and aggregations in query
          val aggsInQuery = collectStreamingAggregates(plan)

          if (aggsInQuery.isEmpty) {
            // applyInPandasWithState without aggregation: operation's output mode must
            // match query output mode
            m.outputMode match {
              case InternalOutputModes.Update if outputMode != InternalOutputModes.Update =>
                throwError(
                  "applyInPandasWithState in update mode is not supported with " +
                    s"$outputMode output mode on a streaming DataFrame/Dataset")

              case InternalOutputModes.Append if outputMode != InternalOutputModes.Append =>
                throwError(
                  "applyInPandasWithState in append mode is not supported with " +
                    s"$outputMode output mode on a streaming DataFrame/Dataset")

              case _ =>
            }
          } else {
            // applyInPandasWithState with aggregation: update operation mode not allowed, and
            // *groupsWithState after aggregation not allowed
            if (m.outputMode == InternalOutputModes.Update) {
              throwError(
                "applyInPandasWithState in update mode is not supported with " +
                  "aggregation on a streaming DataFrame/Dataset")
            } else if (collectStreamingAggregates(m).nonEmpty) {
              throwError(
                "applyInPandasWithState in append mode is not supported after " +
                  "aggregation on a streaming DataFrame/Dataset")
            }
          }

          // Check compatibility with timeout configs
          if (m.timeout == EventTimeTimeout) {
            // With event time timeout, watermark must be defined.
            val watermarkAttributes = m.child.output.collect {
              case a: Attribute if a.metadata.contains(EventTimeWatermark.delayKey) => a
            }
            if (watermarkAttributes.isEmpty) {
              throwError(
                "Watermark must be specified in the query using " +
                  "'[Dataset/DataFrame].withWatermark()' for using event-time timeout in a " +
                  "applyInPandasWithState. Event-time timeout not supported without " +
                  "watermark.")(plan)
            }
          }

        // Allow stream-static ASOF joins: the streaming left side matches against the current
        // snapshot of the static right side. Reject static-stream and stream-stream ASOF joins:
        // a streaming right side would require state to account for future, better matches.
        case j: AsOfJoin if j.right.isStreaming =>
          throwError("ASOF join with a streaming DataFrame/Dataset on the right is not supported")

        case j @ Join(left, right, joinType, condition, _) =>
          if (left.isStreaming && right.isStreaming) {
            joinType match {
              // The behavior for unmatched rows in outer joins with update mode
              // hasn't been defined yet.
              case LeftOuter | RightOuter | FullOuter =>
                if (outputMode != InternalOutputModes.Append) {
                  throwError(s"$joinType join between two streaming DataFrames/Datasets" +
                    s" is not supported in ${outputMode} output mode, only in Append output mode")
                }
              case _: InnerLike | LeftSemi =>
                if (outputMode != InternalOutputModes.Append &&
                    outputMode != InternalOutputModes.Update) {
                  throwError(s"$joinType join between two streaming DataFrames/Datasets" +
                    s" is not supported in ${outputMode} output mode, only in Append and Update " +
                    "output modes")
                }
              case _ => // further unsupported cases will be checked in the next pattern match
            }
          }

          joinType match {
            case _: InnerLike =>
              // no further validations needed

            case FullOuter =>
              if (left.isStreaming && !right.isStreaming) {
                throwError("FullOuter joins with streaming DataFrames/Datasets on the left " +
                  "and a static DataFrame/Dataset on the right is not supported")
              } else if (!left.isStreaming && right.isStreaming) {
                throwError("FullOuter joins with streaming DataFrames/Datasets on the right " +
                  "and a static DataFrame/Dataset on the left is not supported")
              } else if (left.isStreaming && right.isStreaming) {
                checkForStreamStreamJoinWatermark(j)
              }

            case LeftAnti =>
              if (right.isStreaming) {
                throwError(s"$LeftAnti joins with a streaming DataFrame/Dataset " +
                    "on the right are not supported")
              }

            // We support streaming left outer and left semi joins with static on the right always,
            // and with stream on both sides under the appropriate conditions.
            case LeftOuter | LeftSemi =>
              if (!left.isStreaming && right.isStreaming) {
                throwError(s"$joinType join with a streaming DataFrame/Dataset " +
                  "on the right and a static DataFrame/Dataset on the left is not supported")
              } else if (left.isStreaming && right.isStreaming) {
                checkForStreamStreamJoinWatermark(j)
              }

            // We support streaming right outer joins with static on the left always, and with
            // stream on both sides under the appropriate conditions.
            case RightOuter =>
              if (left.isStreaming && !right.isStreaming) {
                throwError("RightOuter join with a streaming DataFrame/Dataset on the left and " +
                    "a static DataFrame/DataSet on the right not supported")
              } else if (left.isStreaming && right.isStreaming) {
                checkForStreamStreamJoinWatermark(j)
              }

            case NaturalJoin(_) | UsingJoin(_, _) =>
              // They should not appear in an analyzed plan.

            case _ =>
              throwError(s"Join type $joinType is not supported with streaming DataFrame/Dataset")
          }

        case d: DeduplicateWithinWatermark if d.isStreaming =>
          // Find any attributes that are associated with an eventTime watermark.
          val watermarkAttributes = d.child.output.collect {
            case a: Attribute if a.metadata.contains(EventTimeWatermark.delayKey) => a
          }

          // DeduplicateWithinWatermark requires event time column being set in the input DataFrame
          if (watermarkAttributes.isEmpty) {
            throwError(
              "dropDuplicatesWithinWatermark is not supported on streaming DataFrames/DataSets " +
                "without watermark")(plan)
          }

        case c: CoGroup if c.children.exists(_.isStreaming) =>
          throwError("CoGrouping with a streaming DataFrame/Dataset is not supported")

        case u: Union if u.children.map(_.isStreaming).distinct.size == 2 =>
          throwError("Union between streaming and batch DataFrames/Datasets is not supported")

        case Except(_, right, _) if right.isStreaming =>
          throwError("Except on a streaming DataFrame/Dataset on the right is not supported")

        case Except(left, _, _) if left.isStreaming &&
            !SQLConf.get.getConf(SQLConf.ALLOW_EXCEPT_ON_STREAMING_DATAFRAME) =>
          throwError("Except on a streaming DataFrame/Dataset on the left is not supported")

        case Intersect(left, right, _) if left.isStreaming || right.isStreaming =>
          throwError("Intersect of streaming DataFrames/Datasets is not supported")

        case GlobalLimit(_, _) | LocalLimit(_, _)
            if subPlan.children.forall(_.isStreaming) && outputMode == InternalOutputModes.Update =>
          throwError("Limits are not supported on streaming DataFrames/Datasets in Update " +
            "output mode")

        case Offset(_, _) => throwError("Offset is not supported on streaming DataFrames/Datasets")

        case Sort(_, _, _, _) if !containsCompleteData(subPlan) =>
          throwError("Sorting is not supported on streaming DataFrames/Datasets, unless it is on " +
            "aggregated DataFrame/Dataset in Complete output mode")

        case Sample(_, _, _, _, child, _) if child.isStreaming =>
          throwError("Sampling is not supported on streaming DataFrames/Datasets")

        case Window(windowExpression, _, _, child, _) if child.isStreaming =>
          val (windowFuncList, columnNameList, windowSpecList) = windowExpression.flatMap { e =>
            e.collect {
              case we: WindowExpression =>
                (we.windowFunction.toString, e.toAttribute.sql, we.windowSpec.sql)
              }
          }.unzip3
          throw QueryExecutionErrors.nonTimeWindowNotSupportedInStreamingError(
            windowFuncList,
            columnNameList,
            windowSpecList,
            subPlan.origin)

        case ReturnAnswer(child) if child.isStreaming =>
          throwError("Cannot return immediate result on streaming DataFrames/Dataset. Queries " +
            "with streaming DataFrames/Datasets must be executed with writeStream.start().")

        case _ =>
      }

      // Check if there are unsupported expressions in streaming query plan.
      checkUnsupportedExpressions(subPlan)
    }

    checkStreamingQueryGlobalWatermarkLimit(plan, outputMode)
  }

  def checkForContinuous(plan: LogicalPlan, outputMode: OutputMode): Unit = {
    checkForStreaming(plan, outputMode)

    plan.foreachUp { implicit subPlan =>
      subPlan match {
        case (_: Project | _: Filter | _: MapElements | _: MapPartitions |
              _: DeserializeToObject | _: SerializeFromObject | _: SubqueryAlias |
              _: TypedFilter) =>
        case v: View if v.isTempViewStoringAnalyzedPlan =>
        case node if node.nodeName == "StreamingRelationV2" =>
        case node =>
          throwError(s"Continuous processing does not support ${node.nodeName} operations.")
      }

      subPlan.expressions.foreach { e =>
        if (e.collectLeaves().exists {
          case (_: CurrentTimestampLike | _: CurrentDate | _: LocalTimestamp |
              _: LocalTimestampNanos) => true
          case _ => false
        }) {
          throwError(s"Continuous processing does not support current time operations.")
        }
      }
    }
  }

  // Verifies that a query using real-time mode is valid. It is meant to be used in addition to
  // the checkForStreaming method: for this reason, we call this method check *additional*
  // real-time mode constraints.
  //
  // It should be called during resolution of the WriteToStreamStatement if and only if
  // the query is using the real-time trigger.
  def checkAdditionalRealTimeModeConstraints(plan: LogicalPlan, outputMode: OutputMode): Unit = {
    if (outputMode != InternalOutputModes.Update) {
      throwRealTimeError("OUTPUT_MODE_NOT_SUPPORTED", Map("outputMode" -> outputMode.toString))
    }

    plan.foreachUp {
      case u: Union =>
        // Block stateful operators before union
        u.foreachUp {
          case statefulOp @ (_: Aggregate | _: TransformWithState |
               _: TransformWithStateInPySpark | _: Deduplicate |
               _: DeduplicateWithinWatermark) if statefulOp.isStateful =>
            throwRealTimeError("STATEFUL_OPERATORS_BEFORE_UNION_NOT_SUPPORTED", Map.empty)
          case _ =>
        }
      case _ =>
    }
  }

  private def throwRealTimeError(subClass: String, args: Map[String, String]): Unit = {
    throw new AnalysisException(
      errorClass = s"STREAMING_REAL_TIME_MODE.$subClass",
      messageParameters = args
    )
  }

  private def throwErrorIf(
      condition: Boolean,
      msg: String)(implicit operator: LogicalPlan): Unit = {
    if (condition) {
      throwError(msg)
    }
  }

  private def throwError(msg: String)(implicit operator: LogicalPlan): Nothing = {
    throw new ExtendedAnalysisException(
      new AnalysisException(
        errorClass = "_LEGACY_ERROR_TEMP_3102",
        messageParameters = Map("msg" -> msg)),
      plan = operator)
  }

  private def checkForStreamStreamJoinWatermark(join: Join): Unit = {
    val watermarkInJoinKeys = StreamingJoinHelper.isWatermarkInJoinKeys(join)

    // Check if the nullable side has a watermark, and there's a range condition which
    // implies a state value watermark on the first side.
    // Only whether a cutoff exists matters here. It is the same whether or not inexact terms
    // count as exact, but not for the unix time functions, so this check reads their rules as the
    // run will apply them: StreamingQueryManager restores them from the checkpoint first.
    val seesThroughUnixTimeFunctions = !SQLConf.get.getConf(
      SQLConf.STREAMING_JOIN_LEGACY_DERIVE_NO_CUTOFF_THROUGH_UNIX_TIME_FUNCTIONS)
    def hasCutoff(stateSide: LogicalPlan, otherSide: LogicalPlan): Boolean =
      StreamingJoinHelper.getStateValueWatermark(stateSide.outputSet, otherSide.outputSet,
        join.condition, Some(1000000), inexactTermsAsExact = false,
        seesThroughUnixTimeFunctions).isDefined
    val hasValidWatermarkRange = join.joinType match {
      case LeftOuter | LeftSemi => hasCutoff(join.left, join.right)
      case RightOuter => hasCutoff(join.right, join.left)
      case FullOuter => hasCutoff(join.left, join.right) || hasCutoff(join.right, join.left)
      case _ =>
        throwError(
          s"Join type ${join.joinType} is not supported with streaming DataFrame/Dataset")(join)
    }

    if (!watermarkInJoinKeys && !hasValidWatermarkRange) {
      // Explain a range condition that would bound the state but for a repeated column.
      val boundedInputs = join.joinType match {
        case LeftOuter | LeftSemi => Seq((join.left.outputSet, join.right.outputSet))
        case RightOuter => Seq((join.right.outputSet, join.left.outputSet))
        case _ => Seq((join.left.outputSet, join.right.outputSet),
          (join.right.outputSet, join.left.outputSet))
      }
      boundedInputs.iterator.flatMap { case (bounded, other) =>
        StreamingJoinHelper.findComparisonWithRepeatedColumn(
          bounded, other, join.condition, seesThroughUnixTimeFunctions)
      }.nextOption().foreach { case (comparison, column) =>
        throw new ExtendedAnalysisException(
          QueryCompilationErrors.streamStreamJoinRepeatedTimeColumnError(
            join.joinType, comparison, column),
          plan = join)
      }
      throwError(
        s"Stream-stream ${join.joinType} join between two streaming DataFrame/Datasets " +
          "is not supported without a watermark in the join keys, or a watermark on " +
          "the nullable side and an appropriate range condition")(join)
    }
  }

  /**
   * Checks each stream-stream join of the plan. When the join evicts an unmatched row of an input,
   * an outer join outputs it with NULLs and a left semi join drops it. Both are final only if
   * later rows of the other input cannot match the row. So the other input's watermark must
   * bound this input's state, through the equality key that eviction uses or through a range
   * condition. An inner join evicts both inputs the same way and loses the matches of later rows
   * that an evicted row misses, so with a watermarked equality key, the check also reads each
   * input of an inner join whose other input has a watermark, the one that declares how late the
   * rows of that input can be. The check rejects only the joins that it knows lose matches, see
   * [[checkJoinWatermarkDirection]].
   *
   * Unlike the checks in [[checkForStreaming]], which run when the query is analyzed, this one
   * runs when the execution of each run starts, or at its first micro-batch if that fails, on an
   * optimized plan, so its join keys and conditions are the ones eviction uses. It reads only the
   * join's keys and conditions and the watermarks of the join's inputs, which a source without
   * data in a micro-batch keeps, so its verdict does not depend on which sources have data. The
   * session has the confs that the checkpoint records, so a query restarted from a checkpoint
   * written before this check reads its legacy conf as true and only logs a warning.
   */
  def checkStreamStreamJoinWatermarkDirection(plan: LogicalPlan): Unit = {
    val failWhenDetected =
      !SQLConf.get.getConf(SQLConf.STREAMING_JOIN_LEGACY_ACCEPT_UNSAFE_WATERMARK_DIRECTION)
    plan.foreach {
      case join: Join if isJoinWithWatermarkDirectionCheck(join) =>
        try {
          checkJoinWatermarkDirection(join)
        } catch {
          case e: AnalysisException if !failWhenDetected =>
            // The join's state stores its rows by the values of its keys, so a query changed as
            // the message says matches stored rows only from a new checkpoint.
            logWarning(log"${MDC(ANALYSIS_ERROR, e.message)} The query keeps running as in " +
              log"earlier versions. Changing the join as described changes how it stores and " +
              log"matches its state, so start the changed query from a new checkpoint.;\n" +
              log"${MDC(QUERY_PLAN, join)}", e)
        }
      case _ =>
    }
  }

  /** Whether the plan has a join that [[checkStreamStreamJoinWatermarkDirection]] checks. */
  def hasStreamStreamJoinWithWatermarkDirectionCheck(plan: LogicalPlan): Boolean =
    plan.exists(isJoinWithWatermarkDirectionCheck)

  private def isJoinWithWatermarkDirectionCheck(plan: LogicalPlan): Boolean = plan match {
    case Join(left, right, LeftOuter | LeftSemi | RightOuter | FullOuter, _, _) =>
      left.isStreaming && right.isStreaming
    case Join(left, right, Inner, _, _) =>
      left.isStreaming && right.isStreaming && (hasWatermark(left) || hasWatermark(right))
    case _ => false
  }

  // Whether the input defines a watermark, also when column pruning drops its watermarked columns
  // before the join.
  private def hasWatermark(input: LogicalPlan): Boolean =
    input.output.exists(_.metadata.contains(EventTimeWatermark.delayKey)) ||
      input.exists(_.isInstanceOf[EventTimeWatermark])

  /**
   * Checks one join for [[checkStreamStreamJoinWatermarkDirection]].
   *
   * It rejects only joins whose eviction is known to lose matches or never output unmatched rows.
   * With a watermarked equality key, eviction removes a row of the input when its key at the
   * eviction ordinal is at or below the watermark, and ignores any range condition. So the check
   * rejects the input when the other input has no watermark, whose later rows are never late, and
   * the other input's side of that equality is a column, or a shift of one by constants; and when
   * that side is a strictly backward shift of the column that late-row filtering of the other
   * input compares, unless a condition bounds this input's side from below by that column, which
   * leaves no row to match. Without such a key, only a range condition on the other input's
   * watermark can bound the input.
   *
   * TODO: [SPARK-62794] Decide the other forms of the other input's side of the equality, such as
   *  a column that the other input computes from its event time before the join.
   * TODO: [SPARK-62002] [SPARK-61989] [SPARK-61990] The check still accepts, as earlier versions
   *  did, joins whose eviction can lose matches or never output unmatched rows: an input without
   *  its own watermark, whose state the other input's watermarked key evicts while its own later
   *  rows are not filtered, or, without such a key, is never evicted; a key at the eviction
   *  ordinal that its own input's watermark does not bound, such as `lt - INTERVAL 10 SECONDS =
   *  rt`; and, without a watermarked key, a range condition on a column other than the
   *  watermarked one, which eviction does not compare.
   * TODO: [SPARK-61989] When eviction picks a key per input, read that per-input ordinal here
   *  under the same conditions, so the check accepts joins such as `la = ra AND lb = rb` with
   *  watermarks on `la` and `rb`, whose left and right inputs such per-input eviction would
   *  evict by `lb` and `ra`, which the right and the left watermarks bound.
   */
  private def checkJoinWatermarkDirection(join: Join): Unit = {
    val (leftKeys, rightKeys) = join match {
      case ExtractEquiJoinKeys(_, leftKeys, rightKeys, _, _, _, _, _) => (leftKeys, rightKeys)
      case _ => (Nil, Nil)
    }
    val keyOrdinal = StreamingJoinHelper.findJoinKeyOrdinalForWatermark(leftKeys, rightKeys)

    def checkInput(
        stateSide: String,
        state: LogicalPlan,
        stateKeys: Seq[Expression],
        otherSide: String,
        other: LogicalPlan,
        otherKeys: Seq[Expression]): Unit = {
      val rejection = keyOrdinal match {
        case Some(ordinal) if !hasWatermark(other) &&
            StreamingJoinHelper.isColumnShiftedByConstants(otherKeys(ordinal), other) =>
          Some(("OTHER_INPUT_WITHOUT_WATERMARK", Map.empty[String, String]))
        case Some(ordinal) if StreamingJoinHelper.isBackwardShiftOfLateFilteredColumn(
              otherKeys(ordinal), other) &&
            !StreamingJoinHelper.isBoundedFromBelowByLateFilteredColumn(
              stateKeys(ordinal), join.condition, other) =>
          Some(("EQUALITY_KEY",
            Map("equality" -> toSQLExpr(EqualTo(leftKeys(ordinal), rightKeys(ordinal))))))
        case Some(_) => None
        // As in checkForStreamStreamJoinWatermark, only whether a cutoff exists matters, and the
        // conf is the one that the run restores from the checkpoint.
        case None if StreamingJoinHelper.getStateValueWatermark(
            state.outputSet, other.outputSet, join.condition, Some(1000000),
            inexactTermsAsExact = false,
            seesThroughUnixTimeFunctions = !SQLConf.get.getConf(
              SQLConf.STREAMING_JOIN_LEGACY_DERIVE_NO_CUTOFF_THROUGH_UNIX_TIME_FUNCTIONS))
            .isDefined =>
          None
        case None if !other.output.exists(_.metadata.contains(EventTimeWatermark.delayKey)) =>
          Some(("OTHER_INPUT_WITHOUT_WATERMARK", Map.empty[String, String]))
        case None => Some(("NO_EVICTION", Map.empty[String, String]))
      }
      rejection.foreach { case (subClass, equality) =>
        val parameters = Map(
          "joinType" -> toSQLStmt(join.joinType.sql),
          "stateSide" -> stateSide,
          "otherSide" -> otherSide)
        throw new ExtendedAnalysisException(
          new AnalysisException(
            errorClass = s"STREAM_STREAM_JOIN_WATERMARK_DOES_NOT_BOUND_STATE.$subClass",
            messageParameters = parameters ++ equality),
          plan = join)
      }
    }

    join.joinType match {
      case LeftOuter | LeftSemi =>
        checkInput("left", join.left, leftKeys, "right", join.right, rightKeys)
      case RightOuter => checkInput("right", join.right, rightKeys, "left", join.left, leftKeys)
      case FullOuter =>
        checkInput("left", join.left, leftKeys, "right", join.right, rightKeys)
        checkInput("right", join.right, rightKeys, "left", join.left, leftKeys)
      // A later row of an input without a watermark can be arbitrarily late, and without a
      // watermarked key, the join evicts by range conditions, whose gaps the TODO above defers.
      case Inner if keyOrdinal.isDefined =>
        if (hasWatermark(join.right)) {
          checkInput("left", join.left, leftKeys, "right", join.right, rightKeys)
        }
        if (hasWatermark(join.left)) {
          checkInput("right", join.right, rightKeys, "left", join.left, leftKeys)
        }
      case _ =>
    }
  }
}
