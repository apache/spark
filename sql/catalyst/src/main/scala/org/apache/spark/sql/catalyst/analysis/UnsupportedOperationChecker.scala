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

import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys.{ANALYSIS_ERROR, QUERY_PLAN}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.ExtendedAnalysisException
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, AttributeSet, CurrentDate, CurrentTimestampLike, Expression, GetStructField, GroupingSets, LocalTimestamp, LocalTimestampNanos, MonotonicallyIncreasingID, NamedExpression, SessionWindow, WindowExpression}
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.streaming.InternalOutputModes
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryExecutionErrors}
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
   * Fails a stream-stream outer join without a watermark in the join keys when an input whose
   * unmatched rows it emits has an event time, but [[StreamingJoinHelper.stateEviction]] does not
   * evict it, with the rules that the checkpoint restores, because no conjunct in which the other
   * input's watermark has a positive sign bounds it: only constant-only conjuncts, or ones in which
   * that watermark has a negative sign, do. The check at query start, in
   * [[checkForStreamStreamJoinWatermark]], runs before the confs of the checkpoint are restored, so
   * it takes every range conjunct, as earlier versions do. The join itself fails an emitted input
   * that it does not evict for any other reason, see `StreamingSymmetricHashJoinExec`; this check
   * runs first and names this cause. It takes the optimized plan, whose join conditions eviction
   * uses.
   */
  def checkStreamStreamOuterJoinCutoffs(plan: LogicalPlan): Unit = {
    val rules = JoinEvictionRules.fromConf(SQLConf.get)
    if (rules.cutoffConjuncts == CutoffConjuncts.AnySign) {
      return
    }
    plan.foreach {
      case join @ Join(left, right, joinType @ (LeftOuter | RightOuter | FullOuter), condition, _)
          if left.isStreaming && right.isStreaming &&
            !StreamingJoinHelper.isWatermarkInJoinKeys(join) =>
        def hasCutoff(input: LogicalPlan, other: LogicalPlan, conjuncts: CutoffConjuncts): Boolean =
          StreamingJoinHelper.getStateValueWatermark(input.outputSet, other.outputSet, condition,
            Some(1000000), rules.inexactTermsAsExact, rules.seesThroughUnixTimeFunctions,
            conjuncts).isDefined
        val emitted = joinType match {
          case LeftOuter => Seq(("left", left, "right", right))
          case RightOuter => Seq(("right", right, "left", left))
          case _ => Seq(("left", left, "right", right), ("right", right, "left", left))
        }
        emitted.find { case (_, input, _, other) =>
          input.output.exists(hasEventTimeCol) &&
            StreamingJoinHelper.stateEviction(input.output, other.output, None, condition,
              rules) == JoinStateEviction.NotEvicted &&
            !hasCutoff(input, other, rules.cutoffConjuncts) &&
            hasCutoff(input, other, CutoffConjuncts.AnySign)
        }.foreach { case (side, _, otherSide, _) =>
          throwError(s"Stream-stream $joinType join between two streaming DataFrame/Datasets " +
            s"is not supported when its range condition bounds the $side input only through " +
            s"conjuncts whose bound does not rise with the $otherSide input's watermark: one " +
            "without that watermark, such as `CAST(leftTime AS LONG) > 10`, or one in which " +
            "it has a negative sign, such as " +
            "`CAST(leftTime AS LONG) + CAST(rightTime AS LONG) > 100`. The join would never " +
            s"evict the state of the $side input, so it would never output its unmatched " +
            s"rows. Add a range condition that bounds the $side input by the $otherSide " +
            "input's watermark, such as `leftTime > rightTime - INTERVAL 5 SECONDS`, or a " +
            "watermark in the join keys.")(join)
        }
      case _ =>
    }
  }

  /**
   * Checks for an operator that drops late rows after a stream-stream join, when its event time
   * can come from an input of the join that has a watermark but no state cutoff on that event
   * time, such as an input that the join evicts by another column. It runs in every
   * output mode: aggregations drop late rows in update mode too, and a stream-stream join fails
   * analysis in complete mode. It takes the optimized plan, whose join conditions eviction uses,
   * and in which the optimizer has replaced every CTE reference, MATERIALIZED ones included. It
   * only logs a warning with `STREAMING_JOIN_LEGACY_ALLOW_LATE_ROW_DROP_AFTER_JOIN`, which a
   * checkpoint written before it existed restores, or, as for the check of chained stateful
   * operators, with `STATEFUL_OPERATOR_CHECK_CORRECTNESS_ENABLED` false.
   */
  def checkStreamStreamJoinOutputWatermark(plan: LogicalPlan): Unit = {
    // A stream-stream join without an equality predicate fails in planning with its own error.
    val hasJoinWithoutEquality = plan.exists {
      case j @ Join(l, r, _, _, _) => l.isStreaming && r.isStreaming &&
        ExtractEquiJoinKeys.unapply(j).isEmpty
      case _ => false
    }
    if (hasJoinWithoutEquality) {
      return
    }
    val failWhenDetected = SQLConf.get.statefulOperatorCorrectnessCheckEnabled &&
      !SQLConf.get.getConf(SQLConf.STREAMING_JOIN_LEGACY_ALLOW_LATE_ROW_DROP_AFTER_JOIN)
    try {
      plan.foreach { subPlan =>
        if (dropsLateRows(subPlan) && !failsWithMultipleEventTimeColumns(subPlan)) {
          subPlan.foreach {
            case j: Join if j ne subPlan =>
              lazy val sources = eventTimeSources(subPlan, j)
              joinInputWithoutStateCutoff(j, input => sources.includes(input)).foreach {
                case (side, fix) =>
                  val untraced = sources match {
                    case FromAnyJoinInput(node) => "The check counts every input of the join, " +
                      "as it cannot follow the event time of the later operator through " +
                      s"${node.nodeName}. "
                    case _ => ""
                  }
                  throwError("Detected pattern of possible 'correctness' issue: the state of " +
                    s"the $side input of a stream-stream join has no cutoff, so the join can " +
                    "emit its old rows below its output watermark, and a later stateful operator " +
                    s"drops them as late. $untraced$fix.")(j)
              }
            case _ =>
          }
        }
      }
    } catch {
      case e: AnalysisException if !failWhenDetected =>
        logWarning(log"${MDC(ANALYSIS_ERROR, e.message)};\n${MDC(QUERY_PLAN, plan)}", e)
    }
  }

  // An input of a stream-stream join with an event time but no state cutoff on it, as eviction
  // derives it. With a watermark in the join keys, eviction removes the rows of each input by its
  // key at the position that [[StreamingJoinHelper.findJoinKeyOrdinalForWatermark]] finds, so the
  // input has a cutoff on its event time only when that key is its event-time column, or the end
  // of its window. Otherwise, a range condition that bounds the input by the watermark of the
  // other input gives one. Eviction only uses a top-level event-time column, so an input whose
  // event time is only nested in a struct, array or map has no cutoff. An input that
  // StreamingJoinHelper.stateEviction evicts by another column than its event time has none on it
  // either, since its state keeps rows of any event time. A left semi join only emits left rows.
  // Returns the side, and how to give it a cutoff.
  private def joinInputWithoutStateCutoff(
      join: Join, counts: LogicalPlan => Boolean): Option[(String, String)] = join match {
    case Join(left, right, joinType, condition, _) if left.isStreaming && right.isStreaming =>
      val (leftKeys, rightKeys) = join match {
        case ExtractEquiJoinKeys(_, leftKeys, rightKeys, _, _, _, _, _) => (leftKeys, rightKeys)
        case _ => (Nil, Nil)
      }
      val keyOrdinal = StreamingJoinHelper.findJoinKeyOrdinalForWatermark(leftKeys, rightKeys)
      // The confs of the checkpoint are restored here, so this follows eviction.
      val rules = JoinEvictionRules.fromConf(SQLConf.get)
      Seq(("left", left, right, leftKeys), ("right", right, left, rightKeys))
        .take(if (joinType == LeftSemi) 1 else 2)
        .map { case (side, input, other, keys) =>
          (side, input, keys, StreamingJoinHelper.stateEviction(
            input.output, other.output, keyOrdinal, condition, rules))
        }
        .collectFirst {
          case (side, input, keys, eviction) if input.output.exists(hasEventTimeCol) &&
              !hasCutoffOnEventTime(eviction, keys, input) && counts(input) =>
            side -> (eviction match {
              case JoinStateEviction.ByKey(ordinal) =>
                s"Its state is evicted by its join key ${keys(ordinal).sql}, not by its event " +
                  "time, as the join keys have a watermark, so join that input on its event " +
                  "time there"
              case JoinStateEviction.ByValue(column, _) =>
                val name = QueryCompilationErrors.toSQLId(Seq(column.name))
                s"Its state is evicted by $name, which the join condition bounds, not by its " +
                  "event time, so add a range condition that bounds the event time of that " +
                  "input by the other input's watermark, or a watermark in the join keys"
              case JoinStateEviction.NotEvicted =>
                "Add a watermark in the join keys or a range condition that bounds the event " +
                  "time of that input by the other input's watermark"
            })
          case (side, input, _, _) if !input.output.exists(hasEventTimeCol) &&
              input.output.exists(a => nestsEventTime(a.dataType)) && counts(input) =>
            side -> ("Its event time is only inside a struct, array or map column, which state " +
              "eviction does not use, so keep it as a top-level column of that input and bound " +
              "it by a range condition on the other input's watermark, or add a watermark in " +
              "the join keys")
        }
    case _ => None
  }

  // Whether `key` is the event-time column of an input, or the end of its window, so that
  // evicting by the key bounds that event time. The watermark of a window tracks its end.
  private def isEventTimeOrWindowEnd(key: Expression, eventTimes: Seq[Attribute]): Boolean = {
    val column = key match {
      case a: Attribute => Some(a)
      case GetStructField(a: Attribute, ordinal, _) => a.dataType match {
        case s: StructType if s.fieldNames.indexOf("end") == ordinal => Some(a)
        case _ => None
      }
      case _ => None
    }
    column.exists(c => eventTimes.nonEmpty && eventTimes.forall(_.semanticEquals(c)))
  }

  // Whether eviction, as StreamingJoinHelper.stateEviction decides it, bounds the event time of
  // the input: by a watermarked join key that is its event time or the end of its window, or by
  // the event time itself.
  private def hasCutoffOnEventTime(
      eviction: JoinStateEviction, keys: Seq[Expression], input: LogicalPlan): Boolean =
    eviction match {
      case JoinStateEviction.ByKey(ordinal) =>
        isEventTimeOrWindowEnd(keys(ordinal), input.output.filter(hasEventTimeCol))
      case JoinStateEviction.ByValue(column, _) => hasEventTimeCol(column)
      case JoinStateEviction.NotEvicted => false
    }

  private def nestsEventTime(dataType: DataType): Boolean = dataType match {
    case s: StructType => s.fields.exists { f =>
      f.metadata.contains(EventTimeWatermark.delayKey) || nestsEventTime(f.dataType)
    }
    case a: ArrayType => nestsEventTime(a.elementType)
    case m: MapType => nestsEventTime(m.keyType) || nestsEventTime(m.valueType)
    case _ => false
  }

  /**
   * Where, in the output of a stream-stream join, a later operator's event times can come from.
   * An input of the join counts when its rows can carry one of them.
   */
  private sealed trait JoinEventTimeSources {
    def includes(input: LogicalPlan): Boolean
    def ++(other: JoinEventTimeSources): JoinEventTimeSources
  }

  /** Every path was traced: the event times come only from these columns of the join output. */
  private case class FromJoinColumns(columns: AttributeSet) extends JoinEventTimeSources {
    override def includes(input: LogicalPlan): Boolean = columns.exists(input.outputSet.contains)
    override def ++(other: JoinEventTimeSources): JoinEventTimeSources = other match {
      case FromJoinColumns(more) => FromJoinColumns(columns ++ more)
      case untraced: FromAnyJoinInput => untraced
    }
  }

  /**
   * A path could not be traced past `node`, so the event times can come from every input of the
   * join.
   */
  private case class FromAnyJoinInput(node: LogicalPlan) extends JoinEventTimeSources {
    override def includes(input: LogicalPlan): Boolean = true
    override def ++(other: JoinEventTimeSources): JoinEventTimeSources = this
  }

  /**
   * Traces the event-time columns by which `operator` drops late rows, its `lateRowColumns` in
   * each of its inputs, down to the output of `join`. Each node on a path is handled by the first
   * rule that applies:
   *  - the join itself: the path ends at the traced columns;
   *  - a node that the path reaches with no traced column, or that does not contain the join: the
   *    path ends at no column;
   *  - a projection, the expansion of a sliding window, or a generator: the path goes on with the
   *    columns that the traced columns are computed from;
   *  - a union: the path goes on into each of its inputs, with the columns at the same positions;
   *  - the event-time column that transformWithState names: the path ends there for that column,
   *    as Spark fails the query when transformWithState emits a row at or below the watermark;
   *  - another operator that drops late rows, whose own check traces every traced column (each
   *    is one of its `lateRowColumns`, or for an aggregation, computed only from them): the path
   *    ends at no column;
   *  - any other node that is not stateful: the path goes on into the one input that outputs all
   *    the traced columns, or else, for a node that computes them, such as a typed map or
   *    mapInPandas, into each of its inputs with all of that input's columns, as it computes each
   *    output row only from input rows of the same micro-batch;
   *  - anything else, which is a stateful operator that does not drop late rows by the traced
   *    columns, such as flatMapGroupsWithState without an event-time timeout: the trace gives up,
   *    with [[FromAnyJoinInput]] of that node.
   */
  private def eventTimeSources(operator: LogicalPlan, join: Join): JoinEventTimeSources = {
    def traceAll(paths: Seq[(LogicalPlan, Seq[Attribute])]): JoinEventTimeSources =
      paths.foldLeft[JoinEventTimeSources](FromJoinColumns(AttributeSet.empty)) {
        case (untraced: FromAnyJoinInput, _) => untraced
        case (sources, (plan, attrs)) => sources ++ trace(plan, AttributeSet(attrs))
      }
    def trace(plan: LogicalPlan, attrs: AttributeSet): JoinEventTimeSources = plan match {
      case p if p eq join => FromJoinColumns(attrs)
      case p if attrs.isEmpty || !p.exists(_ eq join) => FromJoinColumns(AttributeSet.empty)
      case Project(list, child) =>
        trace(child, AttributeSet(list.filter(e => attrs.contains(e.toAttribute))
          .flatMap(_.references)))
      case Expand(projections, output, child) =>
        trace(child, AttributeSet(output.indices.filter(i => attrs.contains(output(i)))
          .flatMap(i => projections.flatMap(_(i).references))))
      case g: Generate =>
        val generated = AttributeSet(g.generatorOutput)
        val read =
          if (attrs.exists(generated.contains)) g.generator.references else AttributeSet.empty
        trace(g.child, (attrs -- g.generatorOutput) ++ read)
      case u: Union =>
        val positions = u.output.indices.filter(i => attrs.contains(u.output(i)))
        traceAll(u.children.map(c => c -> positions.map(c.output)))
      case UpdateEventTimeWatermarkColumn(eventTime, _, child)
          if attrs.contains(eventTime) && isTransformWithStateOutput(child) =>
        trace(child, attrs -- Seq(eventTime))
      case p if dropsLateRows(p) && attrs.forall { a =>
          val own = AttributeSet(p.children.flatMap(lateRowColumns(p, _)))
          p match {
            case agg: Aggregate => agg.aggregateExpressions.exists { e =>
              e.toAttribute.exprId == a.exprId && e.references.nonEmpty &&
                e.references.subsetOf(own)
            }
            case _ => own.contains(a)
          }
        } => FromJoinColumns(AttributeSet.empty)
      case p if !isStatefulOperation(p) =>
        p.children.filter(c => attrs.subsetOf(c.outputSet)) match {
          case Seq(child) => trace(child, attrs)
          case _ => traceAll(p.children.map(c => c -> c.output))
        }
      case p => FromAnyJoinInput(p)
    }
    traceAll(operator.children.map(c => c -> lateRowColumns(operator, c)))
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
    // run will apply them: StreamingQueryManager restores them from the checkpoint first. It
    // takes every conjunct, as earlier versions do, whatever sign the other input's watermark has
    // in it; checkStreamStreamOuterJoinCutoffs checks the conjuncts that the checkpoint restores.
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
      throwError(
        s"Stream-stream ${join.joinType} join between two streaming DataFrame/Datasets " +
          "is not supported without a watermark in the join keys, or a watermark on " +
          "the nullable side and an appropriate range condition")(join)
    }
  }
}
