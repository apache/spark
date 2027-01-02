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
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, AttributeSet, CurrentDate, CurrentTimestampLike, EqualTo, Expression, Literal, LocalTimestamp, LocalTimestampNanos, MonotonicallyIncreasingID, NamedExpression, SessionWindow, WindowExpression}
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.streaming.InternalOutputModes
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryExecutionErrors}
import org.apache.spark.sql.errors.QueryCompilationErrors.{toSQLExpr, toSQLStmt}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.{GroupStateTimeout, OutputMode}
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StructType}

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
   * An operator that cannot be followed by any streaming stateful operator as defined in
   * isStatefulOperation, with what goes wrong downstream of it and the primary fix. The
   * SPARK-62617 entry of the Structured Streaming migration guide gives the other fixes and
   * their caveats.
   */
  private case class UnsafeUpstreamOperator(description: String, cause: String, fix: String)

  /**
   * This method, combined with isStatefulOperation, determines all disallowed
   * behaviors in multiple stateful operators.
   * @param p logical plan to be checked
   * @param outputMode query output mode
   * @return the problem if `p` cannot be followed by any streaming stateful operator as
   * defined in isStatefulOperation, or None.
   */
  private def unsafeUpstreamOperator(
      p: LogicalPlan, outputMode: OutputMode): Option[UnsafeUpstreamOperator] = p match {
    case f: FlatMapGroupsWithState
        if f.isStreaming && f.timeout == GroupStateTimeout.EventTimeTimeout =>
      val api = if (f.isMapGroupsWithState) "mapGroupsWithState" else "flatMapGroupsWithState"
      Some(withEventTimeTimeout(api))
    case f: FlatMapGroupsInPandasWithState
        if f.isStreaming && f.timeout == GroupStateTimeout.EventTimeTimeout =>
      Some(withEventTimeTimeout("applyInPandasWithState"))
    case a: Aggregate if a.isStreaming && outputMode != InternalOutputModes.Append =>
      Some(emittingUpdates(isDistinct = false, outputMode))
    // Since the Distinct node will be replaced to Aggregate in the optimizer rule
    // [[ReplaceDistinctWithAggregate]], here we also need to check all Distinct node by
    // assuming it as Aggregate.
    case d @ Distinct(_: LogicalPlan)
        if d.isStreaming && outputMode != InternalOutputModes.Append =>
      Some(emittingUpdates(isDistinct = true, outputMode))
    case _ => None
  }

  // Spark cannot check what the user function emits, in any output mode of the operator, so
  // the cause does not depend on that mode.
  private def withEventTimeTimeout(api: String): UnsafeUpstreamOperator =
    UnsafeUpstreamOperator(
      s"$api with an event time timeout",
      "Its function can emit rows older than the watermark, or a row for a key again in a " +
        "later trigger, which the downstream operator can drop as late or take as new rows.",
      "use transformWithState with an event time column instead")

  private def emittingUpdates(
      isDistinct: Boolean, outputMode: OutputMode): UnsafeUpstreamOperator = {
    val op = if (isDistinct) "distinct" else "aggregation"
    UnsafeUpstreamOperator(
      s"a streaming $op in $outputMode output mode",
      "It emits rows again in later triggers, which the downstream operator takes as new rows.",
      "run the query in Append output mode")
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
   * Checks for chained stateful operators that can return wrong results: a stateful operator
   * after an aggregation or distinct in Update or Complete output mode, whose re-emitted rows
   * it takes as new rows, or after an operator with an event time timeout, whose user function
   * can emit rows older than the watermark, which it can drop as late, or a row for a key again,
   * which it takes as a new row. Spark cannot check what such a function emits, in any output
   * mode. Such a query always fails, unless all streaming unsupported-operation checks are
   * turned off with `spark.sql.streaming.unsupportedOperationCheck`.
   *
   * The config `spark.sql.streaming.statefulOperator.checkCorrectness.enabled`, deprecated in
   * Spark 4.5 and removed in Spark 5.0, used to turn this check into a warning. Do not
   * reintroduce a way to skip this check.
   */
  def checkStreamingQueryGlobalWatermarkLimit(plan: LogicalPlan, outputMode: OutputMode): Unit = {
    plan.foreach { subPlan =>
      if (isStatefulOperation(subPlan)) {
        subPlan.find { p =>
          (p ne subPlan) && unsafeUpstreamOperator(p, outputMode).isDefined
        }.flatMap(unsafeUpstreamOperator(_, outputMode)).foreach { upstream =>
          val errorMsg = "Detected chained stateful operators that can return wrong results. " +
            s"The query has a stateful operator after ${upstream.description}. " +
            s"${upstream.cause} To fix the query, ${upstream.fix}. For the other fixes and " +
            "their requirements, see the entry for SPARK-62617 in the Structured Streaming " +
            "migration guide."
          throwError(errorMsg)(plan)
        }
      }
    }
  }

  /**
   * Checks for an operator that drops late rows after a stream-stream join, when its event time
   * can come from an input of the join that has a watermark but no state cutoff on its event time,
   * such as an input that the join evicts by another column. It runs in every output mode:
   * aggregations drop late rows in update mode too, and a stream-stream join fails analysis in
   * complete mode. It takes the optimized plan, whose join conditions eviction uses, and in which
   * the optimizer has replaced every CTE reference, MATERIALIZED ones included. It only logs a
   * warning with `STREAMING_JOIN_LEGACY_ALLOW_LATE_ROW_DROP_AFTER_JOIN`, which a checkpoint
   * written before it existed restores. It does not decide an
   * input evicted by a watermarked join key: when that key is the input's event time plus one
   * constant that moves it forward, the join's output watermark accounts for the shift
   * (SPARK-62839), and other keys are not checked yet (SPARK-62766). The exception is a left input
   * that a new checkpoint evicts by the right input's watermarked key at another position, whose
   * side of that key [[StreamingJoinHelper.keyBoundsEventTime]] rejects, such as a shift of its
   * event time by months: it is rejected as `EVICTED_BY_ANOTHER_KEY`. For a query restarted from
   * a checkpoint that keeps the join reporting the watermark itself for a key that is the input's
   * event time plus one constant that moves it forward, it logs a warning, as a later stateful
   * operator can drop joined rows of that input as late.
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
    val failWhenDetected =
      !SQLConf.get.getConf(SQLConf.STREAMING_JOIN_LEGACY_ALLOW_LATE_ROW_DROP_AFTER_JOIN)
    // The first input without a cutoff, which the check reports after the walk, and one warning
    // for each input evicted by a shifted key whose shift the restored checkpoint ignores.
    var rejection: Option[(WithoutCutoff, Join)] = None
    val keyShiftWarnings = mutable.LinkedHashSet.empty[String]
    plan.foreach { subPlan =>
      if (dropsLateRows(subPlan) && !failsWithMultipleEventTimeColumns(subPlan)) {
        subPlan.foreach {
          case j: Join if (j ne subPlan) && !failsWithMultipleEventTimeColumns(j) =>
            lazy val sources = eventTimeSources(subPlan, j)
            if (rejection.isEmpty) {
              inputWithoutCutoff(j, sources).foreach(finding => rejection = Some((finding, j)))
            }
            ignoredKeyShifts(j, sources).foreach { case (side, key, eventTime) =>
              keyShiftWarnings += s"The state of the $side input of a stream-stream join is " +
                s"evicted by its join key ${key.sql}, which is its event time ${eventTime.sql} " +
                "shifted forward. This query restarted from a checkpoint written before Spark " +
                "accounted for such a shift, so the join reports the watermark, rather than the " +
                "watermark minus the shift, as the state watermark of that input, and a later " +
                "stateful operator can drop its joined rows as late. To fix it, start the query " +
                "from a new checkpoint location."
            }
          case _ =>
        }
      }
    }
    keyShiftWarnings.foreach(warning => logWarning(log"${MDC(MESSAGE, warning)}"))
    try {
      rejection.foreach { case (WithoutCutoff(side, subClass, params), join) =>
        throw new ExtendedAnalysisException(
          new AnalysisException(
            errorClass = s"STREAM_STREAM_JOIN_OUTPUT_WATERMARK_NO_CUTOFF.$subClass",
            messageParameters = Map("side" -> side) ++ params),
          plan = join)
      }
    } catch {
      case e: AnalysisException if !failWhenDetected =>
        val keepsRunning = "The query keeps running, as it restarted from a checkpoint written " +
          "before Spark checked for this. To fix it, change the query as described and start it " +
          "from a new checkpoint location."
        // TODO(SPARK-63061): The advice follows the rules that the checkpoint restores, which can
        //  give no cutoff through unix time functions or take conjuncts of any sign. For an input
        //  that a new checkpoint would evict by the rules of this version, it asks for a change
        //  that a new checkpoint alone makes. Fixing it needs a second set of rules here, for a
        //  remedy that only changes the text of this warning.
        logWarning(log"${MDC(ANALYSIS_ERROR, e.message)} ${MDC(MESSAGE, keepsRunning)};\n" +
          log"${MDC(QUERY_PLAN, plan)}", e)
    }
  }

  // An input without a cutoff on its event time, the subclass of
  // STREAM_STREAM_JOIN_OUTPUT_WATERMARK_NO_CUTOFF that says how to give it one, and the
  // parameters of that subclass besides the side.
  private case class WithoutCutoff(
      side: String, subClass: String, params: Map[String, String] = Map.empty)

  // The first input of a stream-stream join with an event time that the later operator's event
  // times, `sources`, can come from, and that has no cutoff on that event time, as
  // StreamingJoinHelper.stateEviction decides it. With a watermark in the join keys, eviction
  // removes the rows of each input by its key at the position that
  // [[StreamingJoinHelper.stateKeyOrdinalForWatermark]] finds. At the position that
  // [[StreamingJoinHelper.findJoinKeyOrdinalForWatermark]] finds for both inputs, the check does
  // not decide such an input: when the key is the input's event time plus one constant, the
  // join's output watermark is lowered by the shift (SPARK-62839), and other keys are not checked
  // yet (SPARK-62766). A left input evicted by another key, the right input's watermarked one,
  // has no cutoff on its event time unless [[StreamingJoinHelper.keyBoundsEventTime]] accepts its
  // side of that key: a watermarked column of it, or its event time shifted by one constant that
  // never moves it forward or by which the join lowers the state watermark that it reports.
  // Otherwise, an input that eviction removes by its event time has a cutoff on it. One that
  // eviction removes by another column, which the condition bounds, has none, since
  // its state keeps rows of any event time, and neither has one that eviction never removes.
  // Eviction only uses a top-level event-time column, so an input whose event time is only
  // nested in a struct, array or map has no cutoff then.
  private def inputWithoutCutoff(
      join: Join, sources: => AttributeSet): Option[WithoutCutoff] = join match {
    case Join(left, right, _, condition, _) if left.isStreaming && right.isStreaming =>
      val (leftKeys, rightKeys) = join match {
        case ExtractEquiJoinKeys(_, leftKeys, rightKeys, _, _, _, _, _) => (leftKeys, rightKeys)
        case _ => (Nil, Nil)
      }
      val keyOrdinal = StreamingJoinHelper.findJoinKeyOrdinalForWatermark(leftKeys, rightKeys)
      // The confs of the checkpoint are restored here, so this follows eviction.
      val rules = JoinEvictionRules.fromConf(SQLConf.get)
      // As the join reports the state watermark, see StreamingSymmetricHashJoinExec.
      val accountsForKeyShift = !SQLConf.get.getConf(
        SQLConf.STREAMING_JOIN_LEGACY_IGNORE_KEY_SHIFT_IN_STATE_WATERMARK)
      def counts(input: LogicalPlan) = sources.exists(input.outputSet.contains)
      def finding(side: String, input: LogicalPlan, other: LogicalPlan): Option[WithoutCutoff] =
        if (input.output.exists(hasEventTimeCol)) {
          val keys = if (side == "left") leftKeys else rightKeys
          val inputKeyOrdinal = StreamingJoinHelper.stateKeyOrdinalForWatermark(
            side == "left", leftKeys, rightKeys, right.output, rules)
          StreamingJoinHelper.stateEviction(
              input.output, other.output, inputKeyOrdinal, condition, rules) match {
            case JoinStateEviction.ByKey(i) if !keyOrdinal.contains(i) &&
                !StreamingJoinHelper.keyBoundsEventTime(
                  keys(i), input.output, accountsForKeyShift) =>
              Some(WithoutCutoff(side, "EVICTED_BY_ANOTHER_KEY",
                Map("key" -> toSQLExpr(keys(i)))))
            case JoinStateEviction.ByKey(_) => None
            case JoinStateEviction.ByValue(column, _, _) if hasEventTimeCol(column) => None
            case JoinStateEviction.ByValue(column, _, _) =>
              Some(WithoutCutoff(side, "EVICTED_BY_ANOTHER_COLUMN",
                Map("column" -> QueryCompilationErrors.toSQLId(Seq(column.name)))))
            case JoinStateEviction.NotEvicted => Some(WithoutCutoff(side, "NO_CUTOFF"))
          }
        } else if (keyOrdinal.isEmpty && input.output.exists(a => nestsEventTime(a.dataType))) {
          Some(WithoutCutoff(side, "NESTED_EVENT_TIME"))
        } else {
          None
        }
      Seq(("left", left, right), ("right", right, left)).iterator
        .flatMap { case (side, input, other) =>
          finding(side, input, other).filter(_ => counts(input))
        }
        .nextOption()
    case _ => None
  }

  // The inputs of a stream-stream join, with their keys and event times, whose key at the
  // eviction position is their event time shifted forward, as
  // [[StreamingJoinHelper.forwardShiftOfEventTimeMicros]] finds it for the join's state watermark,
  // when the restored checkpoint keeps the join reporting the watermark itself for them and the
  // later operator's event times, `sources`, include that event time. With
  // `STATEFUL_OPERATOR_ALLOW_MULTIPLE` false, later operators use the global watermark instead of
  // the join's output watermark, so a new checkpoint would not change it, and none is reported.
  private def ignoredKeyShifts(
      join: Join, sources: => AttributeSet): Seq[(String, Expression, Attribute)] = join match {
    case ExtractEquiJoinKeys(_, leftKeys, rightKeys, _, _, left, right, _)
        if left.isStreaming && right.isStreaming &&
          SQLConf.get.getConf(SQLConf.STREAMING_JOIN_LEGACY_IGNORE_KEY_SHIFT_IN_STATE_WATERMARK) &&
          SQLConf.get.getConf(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE) =>
      StreamingJoinHelper.findJoinKeyOrdinalForWatermark(leftKeys, rightKeys).toSeq.flatMap { i =>
        Seq(("left", left, leftKeys(i)), ("right", right, rightKeys(i))).flatMap {
          case (side, input, key) =>
            val eventTime = key.children.collectFirst {
              case a: Attribute => input.output.find(_.semanticEquals(a))
            }.flatten
            StreamingJoinHelper.forwardShiftOfEventTimeMicros(key, input.output)
              .flatMap(_ => eventTime).filter(sources.contains).map(t => (side, key, t))
        }
      }
    case _ => Nil
  }

  private def nestsEventTime(dataType: DataType): Boolean = dataType match {
    case s: StructType => s.fields.exists { f =>
      f.metadata.contains(EventTimeWatermark.delayKey) || nestsEventTime(f.dataType)
    }
    case a: ArrayType => nestsEventTime(a.elementType)
    case m: MapType => nestsEventTime(m.keyType) || nestsEventTime(m.valueType)
    case _ => false
  }

  // The columns of a join's output that traced columns come from, and whether the value of a
  // traced column also depends on a value that the trace counts no input for, as it cannot tell
  // which input of the join that value comes from.
  private case class TracedSources(columns: AttributeSet, undecided: Boolean) {
    def ++(other: TracedSources): TracedSources =
      TracedSources(columns ++ other.columns, undecided || other.undecided)
  }
  private val NoColumn = TracedSources(AttributeSet.empty, undecided = false)
  private val Undecided = TracedSources(AttributeSet.empty, undecided = true)

  /**
   * Traces the event-time columns by which `operator` drops late rows, its `lateRowColumns` in
   * each of its inputs, down to the output of `join`. Each node on a path is handled by the first
   * rule that applies:
   *  - the join itself: the path ends at the traced columns;
   *  - a node that the path reaches with no traced column, or that does not contain the join: the
   *    path ends at no column;
   *  - a projection, the expansion of a sliding window, or a generator: each traced column that
   *    the node computes goes on with the columns that it is computed from, when they all come
   *    from one input of the join. A column computed from columns of both inputs is undecided and
   *    counts no input, as the check cannot tell which input's value its event time carries. So
   *    is a column computed from an undecided value, at any depth. A column that the node passes
   *    through goes on as it is;
   *  - a union: the path goes on into each of its inputs, with the columns at the same positions;
   *  - the event-time column that transformWithState names: the path ends there for that column,
   *    undecided, as Spark fails the query when transformWithState emits a row at or below the
   *    watermark;
   *  - another operator that drops late rows, whose own check traces every traced column (each
   *    is one of its `lateRowColumns`, or for an aggregation, computed only from them): the path
   *    ends there, undecided;
   *  - any other node that is not stateful: the path goes on into each of its inputs with the
   *    traced columns that the input outputs. A traced column that the node computes, such as the
   *    output of a typed map or mapInPandas, is undecided, as the check cannot see which input
   *    columns it comes from;
   *  - anything else, which is a stateful operator that does not drop late rows by the traced
   *    columns, such as flatMapGroupsWithState without an event-time timeout or transformWithState
   *    outside its event-time column: the check cannot decide which columns reach a later operator
   *    through it, so the path is undecided.
   * An undecided path counts no input of the join. Returns the columns of the join's output that
   * the later operator's event times can come from.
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
    // The result of each trace by node and traced columns, as columns that several computed
    // columns read are traced once for each of them.
    val traced =
      new java.util.IdentityHashMap[LogicalPlan, mutable.Map[AttributeSet, TracedSources]]
    def traceAll(paths: Seq[(LogicalPlan, Seq[Attribute])]): TracedSources =
      paths.foldLeft(NoColumn) { case (sources, (plan, attrs)) =>
        sources ++ trace(plan, AttributeSet(attrs))
      }
    // The sources of each traced column that a node computes from `columns` of `child`, each
    // traced on its own. A column is undecided when its sources are columns of both inputs of
    // the join, or when it is computed from an undecided value.
    def computed(child: LogicalPlan, columns: Seq[AttributeSet]): TracedSources =
      columns.map(trace(child, _)).map { sources =>
        if (sources.undecided || Seq(join.left, join.right).forall { input =>
            sources.columns.exists(input.outputSet.contains)
          }) {
          Undecided
        } else {
          sources
        }
      }.foldLeft(NoColumn)(_ ++ _)
    def trace(plan: LogicalPlan, attrs: AttributeSet): TracedSources = {
      val byColumns = traced.computeIfAbsent(plan, _ => mutable.HashMap.empty)
      byColumns.getOrElse(attrs, {
        val sources = traceNode(plan, attrs)
        byColumns(attrs) = sources
        sources
      })
    }
    def traceNode(plan: LogicalPlan, attrs: AttributeSet): TracedSources = plan match {
      case p if p eq join => TracedSources(attrs, undecided = false)
      case p if attrs.isEmpty || !holdsJoin.contains(p) => NoColumn
      case Project(list, child) =>
        computed(child, list.filter(e => attrs.contains(e.toAttribute)).map(_.references))
      case Expand(projections, output, child) =>
        computed(child, output.indices.filter(i => attrs.contains(output(i)))
          .map(i => AttributeSet(projections.flatMap(_(i).references))))
      case g: Generate =>
        val generated = g.generatorOutput
        trace(g.child, attrs -- generated) ++ computed(g.child,
          if (generated.exists(attrs.contains)) Seq(g.generator.references) else Nil)
      case u: Union =>
        // Read once: without lazy set operator output, each read merges the children's output.
        val output = u.output
        val positions = output.indices.filter(i => attrs.contains(output(i)))
        traceAll(u.children.map(c => c -> positions.map(c.output)))
      case UpdateEventTimeWatermarkColumn(eventTime, _, child)
          if attrs.contains(eventTime) && isTransformWithStateOutput(child) =>
        trace(child, attrs -- Seq(eventTime)) ++ Undecided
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
        } => Undecided
      case p if !isStatefulOperation(p) =>
        val passed = traceAll(p.children.map(c => c -> c.output.filter(attrs.contains)))
        if (attrs.forall(a => p.children.exists(_.outputSet.contains(a)))) {
          passed
        } else {
          passed ++ Undecided
        }
      case _ => Undecided
    }
    traceAll(operator.children.map(c => c -> lateRowColumns(operator, c))).columns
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

  /**
   * Whether the aggregate has grouping sets and groups by a column with a watermark, but at least
   * one of the sets does not contain such a column. The analyzer has replaced GROUPING SETS,
   * ROLLUP and CUBE by an [[Expand]] with one projection for each set, in which the grouping
   * columns that are not in the set are NULL literals. The watermark never passes a NULL.
   */
  private def hasGroupingSetWithoutWatermark(aggregate: Aggregate): Boolean = {
    aggregate.child match {
      case expand: Expand =>
        val groupingAttributes = AttributeSet(aggregate.groupingExpressions)
        val watermarkOrdinals = expand.output.zipWithIndex.collect {
          case (a, i) if groupingAttributes.contains(a) &&
              a.metadata.contains(EventTimeWatermark.delayKey) => i
        }
        watermarkOrdinals.nonEmpty && expand.projections.exists { projection =>
          watermarkOrdinals.forall { i =>
            projection(i) match {
              case Literal(null, _) => true
              case _ => false
            }
          }
        }
      case _ => false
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

        // With GROUPING SETS, ROLLUP or CUBE, this also holds for each grouping set on its own.
        if (aggregates.exists(hasGroupingSetWithoutWatermark)) {
          throw QueryCompilationErrors.unsupportedOutputModeForStreamingOperationError(
            outputMode, "streaming aggregations with a grouping set that does not contain the " +
              "event time column with the watermark")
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

        case Aggregate(_, aggregateExpressions, child, _) =>
          val distinctAggExprs = aggregateExpressions.flatMap { expr =>
            expr.collect { case ae: AggregateExpression if ae.isDistinct => ae }
          }

          throwErrorIf(
            child.isStreaming && distinctAggExprs.nonEmpty,
            "Distinct aggregations are not supported on streaming DataFrames/Datasets. Consider " +
              "using approx_count_distinct() instead.")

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
    // run will apply them: StreamingQueryManager restores them from the checkpoint first. It
    // takes every conjunct, as earlier versions do, whatever sign the other input's watermark has
    // in it; StreamingSymmetricHashJoinExec.checkStateEviction checks, at the first batch, the
    // conjuncts that the checkpoint restores.
    val seesThroughUnixTimeFunctions = !SQLConf.get.getConf(
      SQLConf.STREAMING_JOIN_LEGACY_DERIVE_NO_CUTOFF_THROUGH_UNIX_TIME_FUNCTIONS)
    def hasCutoff(stateSide: LogicalPlan, otherSide: LogicalPlan): Boolean =
      StreamingJoinHelper.getStateValueWatermark(stateSide.outputSet, otherSide.outputSet,
        join.condition, Some(1000000), inexactTermsAsExact = false,
        seesThroughUnixTimeFunctions, CutoffConjuncts.AnySign).isDefined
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
            // TODO(SPARK-63061): The advice follows the rules that the checkpoint restores, as
            //  that of the join output watermark check does, see there.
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
   * TODO: [SPARK-62002] [SPARK-62883] The check still accepts, as earlier versions did, joins
   *  whose eviction can lose matches or never output unmatched rows: an input without its own
   *  watermark, whose state the other input's watermarked key evicts while its own later rows
   *  are not filtered, or, without such a key and without a range condition that bounds it by
   *  the other input's watermark, is never evicted; a key at the eviction
   *  ordinal that its own input's watermark does not bound, such as `lt - INTERVAL 10 SECONDS =
   *  rt`; and, without a watermarked key, a range condition on a column other than the
   *  watermarked one, which eviction does not compare.
   * The check reads the ordinal that eviction uses for each input, see
   * [[StreamingJoinHelper.stateKeyOrdinalForWatermark]]. So on a new checkpoint it accepts a join
   * such as `lk = rk AND lt = rt - INTERVAL 10 SECONDS AND lb = rt` with watermarks on `lt` and
   * `rt`, whose left input is evicted by `lb = rt`, which the right watermark bounds, not by the
   * backward-shifted key at the position that
   * [[StreamingJoinHelper.findJoinKeyOrdinalForWatermark]] finds, by which a restored checkpoint
   * keeps evicting it and which the check rejects.
   */
  private def checkJoinWatermarkDirection(join: Join): Unit = {
    val (leftKeys, rightKeys) = join match {
      case ExtractEquiJoinKeys(_, leftKeys, rightKeys, _, _, _, _, _) => (leftKeys, rightKeys)
      case _ => (Nil, Nil)
    }
    val sharedKeyOrdinal =
      StreamingJoinHelper.findJoinKeyOrdinalForWatermark(leftKeys, rightKeys)
    // The confs of the checkpoint are restored here, so this follows eviction.
    val rules = JoinEvictionRules.fromConf(SQLConf.get)

    def checkInput(
        stateSide: String,
        state: LogicalPlan,
        stateKeys: Seq[Expression],
        otherSide: String,
        other: LogicalPlan,
        otherKeys: Seq[Expression]): Unit = {
      val keyOrdinal = StreamingJoinHelper.stateKeyOrdinalForWatermark(
        stateSide == "left", leftKeys, rightKeys, join.right.output, rules)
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
        // conf is the one that the run restores from the checkpoint. As there, every conjunct
        // counts: an outer join whose input only a conjunct that does not rise bounds fails at
        // its first micro-batch when that input has a watermark of its own, and logs a warning
        // when it has none, see StreamingSymmetricHashJoinExec.checkStateEviction.
        case None if StreamingJoinHelper.getStateValueWatermark(
            state.outputSet, other.outputSet, join.condition, Some(1000000),
            inexactTermsAsExact = false,
            seesThroughUnixTimeFunctions = !SQLConf.get.getConf(
              SQLConf.STREAMING_JOIN_LEGACY_DERIVE_NO_CUTOFF_THROUGH_UNIX_TIME_FUNCTIONS),
            cutoffConjuncts = CutoffConjuncts.AnySign)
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
      case Inner if sharedKeyOrdinal.isDefined =>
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
