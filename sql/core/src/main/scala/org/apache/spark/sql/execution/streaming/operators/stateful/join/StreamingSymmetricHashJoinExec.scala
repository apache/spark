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

package org.apache.spark.sql.execution.streaming.operators.stateful.join

import java.util.concurrent.TimeUnit.NANOSECONDS

import scala.util.Try

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path

import org.apache.spark.{SparkException, SparkUnsupportedOperationException}
import org.apache.spark.internal.LogKeys.{EXPR, JOIN_SIDE, JOIN_TYPE, KEY}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.{JoinEvictionRules, JoinStateEviction, StreamingJoinHelper}
import org.apache.spark.sql.catalyst.analysis.WidenStatefulOpNullability
import org.apache.spark.sql.catalyst.expressions.{Attribute, BoundReference, Expression, GenericInternalRow, IsNull, JoinedRow, LessThanOrEqual, Literal, NamedExpression, Or, Predicate, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical.EventTimeWatermark
import org.apache.spark.sql.catalyst.plans.physical._
import org.apache.spark.sql.catalyst.streaming.InternalOutputModes
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.errors.QueryCompilationErrors.{toSQLExpr, toSQLId}
import org.apache.spark.sql.execution.{BinaryExecNode, SparkPlan}
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.execution.streaming.checkpointing.CheckpointFileManager
import org.apache.spark.sql.execution.streaming.operators.stateful.{SchemaValidationUtils, StatefulOperatorCustomMetric, StatefulOperatorCustomSumMetric, StatefulOperatorStateInfo, StatefulOperatorsUtils, StatefulOpStateStoreCheckpointInfo, StateStoreWriter, WatermarkSupport}
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinHelper._
import org.apache.spark.sql.execution.streaming.operators.stateful.join.SymmetricHashJoinStateManager.{KeyToValuePair, KeyWithTsToValuesType}
import org.apache.spark.sql.execution.streaming.state._
import org.apache.spark.sql.internal.{SessionState, SQLConf}
import org.apache.spark.sql.streaming.OutputMode
import org.apache.spark.sql.types.{StructType, TimestampType}
import org.apache.spark.util.{CompletionIterator, SerializableConfiguration}


/**
 * Performs stream-stream join using symmetric hash join algorithm. It works as follows.
 *
 *                             /-----------------------\
 *   left side input --------->|    left side state    |------\
 *                             \-----------------------/      |
 *                                                            |--------> joined output
 *                             /-----------------------\      |
 *   right side input -------->|    right side state   |------/
 *                             \-----------------------/
 *
 * Each join side buffers past input rows as streaming state so that the past input can be joined
 * with future input on the other side. This buffer state is effectively a multi-map:
 *    equi-join key -> list of past input rows received with the join key
 *
 * For each input row in each side, the following operations take place.
 * - Calculate join key from the row.
 * - Use the join key to append the row to the buffer state of the side that the row came from.
 * - Find past buffered values for the key from the other side. For each such value, emit the
 *   "joined row" (left-row, right-row)
 * - Apply the optional condition to filter the joined rows as the final output.
 *
 * If a timestamp column with event time watermark is present in the join keys or in the input
 * data, then it uses the watermark to figure out which rows in the buffer will not join with
 * the new data, and therefore can be discarded. Depending on the provided query conditions, we
 * can define thresholds on both state key (i.e. joining keys) and state value (i.e. input rows).
 * There are three kinds of queries possible regarding this as explained below.
 * Assume that watermark has been defined on both `leftTime` and `rightTime` columns used below.
 *
 * 1. When timestamp/time-window + watermark is in the join keys. Example (pseudo-SQL):
 *
 *      SELECT * FROM leftTable, rightTable
 *      ON
 *        leftKey = rightKey AND
 *        window(leftTime, "1 hour") = window(rightTime, "1 hour")    // 1hr tumbling windows
 *
 *    In this case, this operator will join rows newer than watermark which fall in the same
 *    1 hour window. Say the event-time watermark is "12:34" (both left and right input).
 *    Then input rows can only have time > 12:34. Hence, they can only join with buffered rows
 *    where window >= 12:00 - 1:00 and all buffered rows with join window < 12:00 can be
 *    discarded. In other words, the operator will discard all state where
 *    window in state key (i.e. join key) < event time watermark. This threshold is called
 *    State Key Watermark. On a new checkpoint outside the legacy mode, when the watermarks are on
 *    different join keys, as in `la = ra AND lb = rb` with watermarks on `la` and `rb`, the left
 *    state is discarded by `lb`, which the right watermark bounds, since only the right input's
 *    later rows can match it, and the right state by `ra`, the key that both inputs share. The
 *    legacy mode and a restored checkpoint discard both by the shared key, see
 *    StreamingJoinHelper.stateKeyOrdinalForWatermark.
 *
 * 2. When timestamp range conditions are provided (no time/window + watermark in join keys). E.g.
 *
 *      SELECT * FROM leftTable, rightTable
 *      ON
 *        leftKey = rightKey AND
 *        leftTime > rightTime - INTERVAL 8 MINUTES AND leftTime < rightTime + INTERVAL 1 HOUR
 *
 *   In this case, the event-time watermark and the BETWEEN condition can be used to calculate a
 *   state watermark, i.e., time threshold for the state rows that can be discarded.
 *   For example, say each join side has a time column, named "leftTime" and
 *   "rightTime", and there is a join condition "leftTime > rightTime - 8 min".
 *   While processing, say the watermark on right input is "12:34". This means that from henceforth,
 *   only right inputs rows with "rightTime > 12:34" will be processed, and any older rows will be
 *   considered as "too late" and therefore dropped. Then, the left side buffer only needs
 *   to keep rows where "leftTime > rightTime - 8 min > 12:34 - 8m > 12:26".
 *   That is, the left state watermark is 12:26, and any rows older than that can be dropped from
 *   the state. In other words, the operator will discard all state where
 *   timestamp in state value (input rows) < state watermark. This threshold is called
 *   State Value Watermark (to distinguish from the state key watermark).
 *
 *   Note:
 *   - The event watermark value of one side is used to calculate the
 *     state watermark of the other side. That is, a condition ~ "leftTime > rightTime + X" with
 *     right side event watermark is used to calculate the left side state watermark. Conversely,
 *     a condition ~ "left < rightTime + Y" with left side event watermark is used to calculate
 *     right side state watermark.
 *   - Depending on the conditions, the state watermark maybe different for the left and right
 *     side. In the above example, leftTime > 12:26 AND rightTime > 12:34 - 1 hour = 11:34.
 *   - State can be dropped from BOTH sides only when there are conditions of the above forms that
 *     define time bounds on timestamp in both directions.
 *
 * 3. When both window in join key and time range conditions are present, case 1 + 2.
 *    In this case, since window equality is a stricter condition than the time range, we can
 *    use the State Key Watermark = event time watermark to discard state (similar to case 1).
 *
 * @param leftKeys  Expression to generate key rows for joining from left input
 * @param rightKeys Expression to generate key rows for joining from right input
 * @param joinType  Type of join (inner, left outer, etc.)
 * @param condition Conditions to filter rows, split by left, right, and joined. See
 *                  [[JoinConditionSplitPredicates]]
 * @param stateInfo Version information required to read join state (buffered rows)
 * @param eventTimeWatermarkForLateEvents Watermark for filtering late events, same for both sides
 * @param eventTimeWatermarkForEviction Watermark for state eviction
 * @param stateWatermarkPredicates Predicates for removal of state, see
 *                                 [[JoinStateWatermarkPredicates]]
 * @param left      Left child plan
 * @param right     Right child plan
 */
case class StreamingSymmetricHashJoinExec(
    leftKeys: Seq[Expression],
    rightKeys: Seq[Expression],
    joinType: JoinType,
    condition: JoinConditionSplitPredicates,
    stateInfo: Option[StatefulOperatorStateInfo],
    eventTimeWatermarkForLateEvents: Option[Long],
    eventTimeWatermarkForEviction: Option[Long],
    stateWatermarkPredicates: JoinStateWatermarkPredicates,
    stateFormatVersion: Int,
    left: SparkPlan,
    right: SparkPlan,
    outputMode: Option[OutputMode])
    extends BinaryExecNode with StateStoreWriter with SchemaValidationUtils {

  def this(
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression],
      joinType: JoinType,
      condition: Option[Expression],
      stateFormatVersion: Int,
      left: SparkPlan,
      right: SparkPlan) = {

    this(
      leftKeys, rightKeys, joinType, JoinConditionSplitPredicates(condition, left, right),
      stateInfo = None,
      eventTimeWatermarkForLateEvents = None, eventTimeWatermarkForEviction = None,
      stateWatermarkPredicates = JoinStateWatermarkPredicates(), stateFormatVersion, left, right,
      None)
  }

  if (stateFormatVersion < 2 && joinType != Inner) {
    throw new IllegalArgumentException(
      s"The query is using stream-stream $joinType join with state" +
      s" format version ${stateFormatVersion} - correctness issue is discovered. Please discard" +
      " the checkpoint and rerun the query. See SPARK-26154 for more details.")
  }

  if (stateFormatVersion == 4) {
    val mergeOperatorVersion =
      conf.getConf(SQLConf.STATE_STORE_ROCKSDB_MERGE_OPERATOR_VERSION)
    SparkException.require(
      mergeOperatorVersion == 2,
      errorClass = "STREAM_STREAM_JOIN_INCOMPATIBLE_STATE_STORE_CONFIGS",
      messageParameters = Map(
        "stateFormatVersionConfig" -> SQLConf.STREAMING_JOIN_STATE_FORMAT_VERSION.key,
        "stateFormatVersion" -> stateFormatVersion.toString,
        "mergeOperatorVersionConfig" ->
          SQLConf.STATE_STORE_ROCKSDB_MERGE_OPERATOR_VERSION.key,
        "mergeOperatorVersion" -> mergeOperatorVersion.toString,
        "requiredMergeOperatorVersion" -> "2"))
  }

  private lazy val errorMessageForJoinType =
    s"${getClass.getSimpleName} should not take $joinType as the JoinType"

  private def throwBadJoinTypeException(): Nothing = {
    throw new IllegalArgumentException(errorMessageForJoinType)
  }

  private def throwBadStateFormatVersionException(): Nothing = {
    throw new IllegalStateException("Unexpected state format version! " +
      s"version $stateFormatVersion")
  }

  require(
    joinType == Inner || joinType == LeftOuter || joinType == RightOuter || joinType == FullOuter ||
    joinType == LeftSemi,
    errorMessageForJoinType)

  outputMode.foreach { mode =>
    if (mode == InternalOutputModes.Update) {
      require(joinType == Inner || joinType == LeftSemi,
        s"Update output mode is not supported for stream-stream $joinType join")
    }
  }

  // The assertion against join keys is same as hash join for batch query. It ignores nullability,
  // also of the attributes of an OBJECT, which the optimizer can make NOT NULL on one side.
  require(leftKeys.length == rightKeys.length &&
    leftKeys.map(_.dataType.asNullable)
      .zip(rightKeys.map(_.dataType.asNullable))
      .forall(types => DataTypeUtils.sameType(types._1, types._2)),
    "Join keys from two sides should have same length and types")

  // ExtractEquiJoinKeys rewrites both sides of `<=>` at the same ordinal, and both sides have the
  // same key types, so the left keys give the ordinals of both sides that a NULL makes
  // unmatchable.
  private val nullCheckedKeyOrdinals: Seq[Int] = {
    val alwaysNullKeys = ExtractEquiJoinKeys.nullSafeKeysWithNullDefault(leftKeys)
    leftKeys.indices.filterNot(alwaysNullKeys.contains)
  }

  private val storeConf = new StateStoreConf(conf)
  private val hadoopConfBcast =
    SerializableConfiguration.broadcast(
      sparkContext,
      SessionState.newHadoopConf(sparkContext.hadoopConfiguration, conf))
  // The confs below are read when the plan is built on the driver. The joiners in tasks use
  // these values, as a job that runs them need not have the confs of the query.
  // Unlike WatermarkSupport, the join keeps no read of allowMultiple in tasks for checkpoints
  // written before Spark 4.5: with true on the driver, the eviction rules already reject two
  // event time columns there, so another value in a task could only fail the query.
  private val allowMultipleStatefulOperators =
    conf.getConf(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE)
  private val skipNullEqualityKeys = conf.getConf(SQLConf.STREAMING_JOIN_SKIP_NULL_EQUALITY_KEYS)

  /**
   * The eviction rules of this join, read when the planner builds it on the driver, from the confs
   * that the checkpoint restores. They travel with the plan, so executors do not read them.
   */
  private[sql] val evictionRules: JoinEvictionRules = JoinEvictionRules.fromConf(conf)
  /** The value of [[SQLConf.STREAMING_WATERMARK_READ_WINDOW_END]], read as the eviction rules. */
  private[sql] val watermarkReadsWindowEnd: Boolean =
    conf.getConf(SQLConf.STREAMING_WATERMARK_READ_WINDOW_END)
  private val accountsForKeyShiftInStateWatermark =
    !conf.getConf(SQLConf.STREAMING_JOIN_LEGACY_IGNORE_KEY_SHIFT_IN_STATE_WATERMARK)


  // The equality key that state format 4 orders the state of both inputs by.
  private val joinKeyOrdinalForWatermark =
    StreamingSymmetricHashJoinHelper.findJoinKeyOrdinalForWatermark(leftKeys, rightKeys)

  // The equality key that evicts the state of each input, see
  // StreamingJoinHelper.stateKeyOrdinalForWatermark.
  private def evictionKeyOrdinal(side: JoinSide): Option[Int] =
    StreamingJoinHelper.stateKeyOrdinalForWatermark(
      side == LeftSide, leftKeys, rightKeys, right.output, evictionRules)

  private def inputsOf(side: JoinSide): (Seq[Attribute], Seq[Attribute]) = side match {
    case LeftSide => (left.output, right.output)
    case RightSide => (right.output, left.output)
  }

  private def stateEviction(side: JoinSide, rules: JoinEvictionRules): JoinStateEviction = {
    val (input, other) = inputsOf(side)
    StreamingJoinHelper.stateEviction(
      input, other,
      StreamingJoinHelper.stateKeyOrdinalForWatermark(
        side == LeftSide, leftKeys, rightKeys, right.output, rules),
      condition.full, rules)
  }

  /**
   * The offsets, from the event time of the input of `probingSide`, of the range of the other
   * input's event time whose state format 4 state that input's joiner scans for a match, see
   * StreamingJoinHelper.getRangeScanOffsets. The joiner uses them only while it evicts its own
   * input by a value predicate.
   */
  private def rangeScanOffsets(probingSide: JoinSide): Option[(Long, Long)] = {
    val (probing, probed) = inputsOf(probingSide)
    for {
      thisTime <- WatermarkSupport.findEventTimeColumn(probing, !allowMultipleStatefulOperators)
      otherTime <- WatermarkSupport.findEventTimeColumn(probed, !allowMultipleStatefulOperators)
      offsets <- StreamingJoinHelper.getRangeScanOffsets(condition.full, thisTime, otherTime)
    } yield offsets
  }

  private val useVirtualColumnFamilies = stateFormatVersion >= 3

  // Determine the store names and metadata version based on format version
  private val (numStoresPerPartition, _stateStoreNames, _operatorStateMetadataVersion) =
    if (useVirtualColumnFamilies) {
      // We have 1 state store using virtual column families
      (1, Seq(StateStoreId.DEFAULT_STORE_NAME), 2)
    } else {
      // We have 4 state stores (2 on either side of the join)
      val stateStoreNames = SymmetricHashJoinStateManager.allStateStoreNames(LeftSide, RightSide)
      (stateStoreNames.size, stateStoreNames, 1)
    }

  val nullLeft = new GenericInternalRow(left.output.map(_.withNullability(true)).length)
  val nullRight = new GenericInternalRow(right.output.map(_.withNullability(true)).length)

  // A filter added on restart can make a column non-nullable even though state still holds
  // nulls. Bind state values and the two-sided predicate (also for left semi joins) using the
  // execution setting pinned in the offset log, independently of the reported output schema.
  // TODO(SPARK-63373): Checkpoints with widening pinned off, including queries started before
  // 4.3.0, still use the current child nullability when reading stored rows.
  private val (leftStateAttributes, rightStateAttributes) = {
    if (WidenStatefulOpNullability.isEnabled) {
      (left.output.map(WidenStatefulOpNullability.deepWidenAttribute),
        right.output.map(WidenStatefulOpNullability.deepWidenAttribute))
    } else {
      (left.output, right.output)
    }
  }

  override def requiredChildDistribution: Seq[Distribution] =
    StatefulOpClusteredDistribution(leftKeys, getStateInfo.numPartitions) ::
      StatefulOpClusteredDistribution(rightKeys, getStateInfo.numPartitions) :: Nil

  override def output: Seq[Attribute] = {
    val base = joinType match {
      case _: InnerLike => left.output ++ right.output
      case LeftOuter => left.output ++ right.output.map(_.withNullability(true))
      case RightOuter => left.output.map(_.withNullability(true)) ++ right.output
      case FullOuter => (left.output ++ right.output).map(_.withNullability(true))
      case LeftSemi => left.output
      case _ => throwBadJoinTypeException()
    }
    WidenStatefulOpNullability.widenOutputForStatefulOp(base)
  }

  override def outputPartitioning: Partitioning = joinType match {
    case _: InnerLike =>
      PartitioningCollection.fromPartitionings(
        Seq(left.outputPartitioning, right.outputPartitioning))
    case LeftOuter => left.outputPartitioning
    case RightOuter => right.outputPartitioning
    case FullOuter => UnknownPartitioning(left.outputPartitioning.numPartitions)
    case LeftSemi => left.outputPartitioning
    case _ => throwBadJoinTypeException()
  }

  override def shortName: String = StatefulOperatorsUtils.SYMMETRIC_HASH_JOIN_EXEC_OP_NAME

  override val stateStoreNames: Seq[String] = _stateStoreNames

  override def operatorStateMetadataVersion: Int = _operatorStateMetadataVersion

  override def operatorStateMetadata(
      stateSchemaPaths: List[List[String]] = List.empty): OperatorStateMetadata = {
    val info = getStateInfo
    val operatorInfo = OperatorInfoV1(info.operatorId, shortName)
    if (useVirtualColumnFamilies) {
      // Use MetadataV2 for join operators that use virtual column families
      val stateStoreInfo = stateStoreNames.zip(stateSchemaPaths).map {
        case (storeName, schemaPath) =>
          StateStoreMetadataV2(storeName, 0, info.numPartitions, schemaPath)
      }.toArray
      val properties = if (stateFormatVersion == 4) {
        val orders = stateOrders
        StreamingJoinOperatorProperties(
          useVirtualColumnFamilies, orders.map(_._1), orders.map(_._2))
      } else {
        StreamingJoinOperatorProperties(useVirtualColumnFamilies)
      }
      OperatorStateMetadataV2(operatorInfo, stateStoreInfo, properties.json)
    } else {
      val stateStoreInfo =
        stateStoreNames.map(StateStoreMetadataV1(_, 0, info.numPartitions)).toArray
      OperatorStateMetadataV1(operatorInfo, stateStoreInfo)
    }
  }

  /**
   * Checks how [[StreamingJoinHelper.stateEviction]] evicts each input, in the first micro-batch
   * of a run. For an input with its own watermark:
   *  - it fails a join that would never emit the unmatched rows of an input, because the
   *    condition bounds that input only through a column or expression that eviction does not
   *    accept, or only through conjuncts whose bound does not rise with the other input's
   *    watermark, which earlier versions took;
   *  - it warns when such an input's unmatched rows are not emitted, as its state then grows
   *    without limit: the condition bounds it only through a column or expression that eviction
   *    does not accept, or only through conjuncts whose bound does not rise;
   *  - an input that the condition does not bound at all, which the analysis accepts for one
   *    input of a full outer join, is not evicted and gets neither, as in earlier versions;
   *  - it warns when a restored checkpoint keeps the earlier eviction of an input by its event
   *    time with a cutoff solved through another column, which can miss matches; an input whose
   *    event time the condition bounds gets no warning, as that cutoff is then at or below the
   *    event time's own one;
   *  - it warns when a restored checkpoint keeps evicting the left input by the shared
   *    watermarked key, where a new checkpoint would evict it by the right input's watermarked
   *    key, as the shared key can miss matches of that input.
   * For an input without a watermark of its own whose unmatched rows the join emits, it warns
   * when eviction never removes the input's rows although the other input has a watermark, as
   * the join then never emits them. The analysis accepts such a join, as earlier versions did.
   */
  private[sql] def checkStateEviction(): Unit = {
    Seq(LeftSide, RightSide).foreach { side =>
      val input = inputsOf(side)._1
      if (input.exists(_.metadata.contains(EventTimeWatermark.delayKey))) {
        stateEviction(side, evictionRules) match {
          // Only the cutoff solved over the whole input can evict it, through another column.
          // An input that the condition does not bound at all is not evicted either, which the
          // analysis accepts for one input of a full outer join, so it gets neither case.
          case JoinStateEviction.NotEvicted
              if stateEviction(side, evictionRules.copy(wholeInputFallback = true)) !=
                JoinStateEviction.NotEvicted =>
            if (emitsUnmatchedRows(side)) {
              throw new AnalysisException(
                errorClass = "STREAMING_JOIN_OUTER_INPUT_NOT_EVICTED.UNEVALUABLE_BOUND",
                messageParameters = Map("side" -> side.toString, "joinType" -> joinType.sql))
            }
            logWarning(log"The ${MDC(JOIN_SIDE, side.toString)} input of a stream-stream " +
              log"${MDC(JOIN_TYPE, joinType.sql)} join is never evicted, so its state grows " +
              log"without limit: its join condition bounds it only through a column or " +
              log"expression that state eviction cannot evaluate exactly, such as a numeric " +
              log"column, a cast to TIMESTAMP that can fail on a malformed value outside TRY " +
              log"mode, or arithmetic inside a cast. Bound the event time of that input, or a " +
              log"TIMESTAMP column of it, by the other input's watermark, for example a column " +
              log"that `timestamp_seconds` computes before the join, or use `try_cast` for a " +
              log"cast that can fail.")
          // Earlier versions took every conjunct, so the analysis accepts an input that the
          // condition bounds only through conjuncts whose cutoff does not rise with the other
          // input's watermark. With the rules of this run, no conjunct gives it a cutoff, also
          // over the whole input, so the join never emits its unmatched rows, and an input whose
          // unmatched rows the join does not emit is never evicted. The case above already took
          // an input that a cutoff that rises evicts through another column. A run that keeps the
          // any-sign cutoffs, as a restored checkpoint or the legacy mode does, evicts such an
          // input by those cutoffs, so it gets no warning here although its state grows the same.
          case JoinStateEviction.NotEvicted
              if stateEviction(side, evictionRules.copy(
                wholeInputFallback = true, anySignCutoffs = true)) !=
                JoinStateEviction.NotEvicted =>
            if (emitsUnmatchedRows(side)) {
              throw new AnalysisException(
                errorClass = "STREAMING_JOIN_OUTER_INPUT_NOT_EVICTED.NON_RISING_BOUND",
                messageParameters = Map("side" -> side.toString, "joinType" -> joinType.sql))
            }
            // The example names the event time of each input by its side, as the columns of the
            // inputs can share a name.
            val other = if (side == LeftSide) RightSide else LeftSide
            val example = s"${side}Time >= ${other}Time - INTERVAL 10 MINUTES"
            logWarning(log"The ${MDC(JOIN_SIDE, side.toString)} input of a stream-stream " +
              log"${MDC(JOIN_TYPE, joinType.sql)} join is never evicted, so its state grows " +
              log"without limit: its join condition bounds it only through conditions whose " +
              log"cutoff does not rise with the other input's watermark, such as a sum of both " +
              log"event times compared with a constant. Add a condition that bounds its event " +
              log"time from below by the other input's event time, such as " +
              log"${MDC(EXPR, example)}, where `leftTime` and `rightTime` stand for the event " +
              log"times of the left and right input, and the interval is how far the event " +
              log"time of a matching row of the other input can be ahead.")
          // A restored checkpoint evicts by the event time with the cutoff solved over the whole
          // input. That cutoff is at or below the event time's own one when the condition bounds
          // the event time, so only an input that a new checkpoint evicts otherwise can miss
          // matches.
          case JoinStateEviction.ByValue(column, false, _) if !evictionRules.legacyMode &&
              newEviction(side) != JoinStateEviction.ByValue(column, true) =>
            // With a new checkpoint, this input is not evicted either, so the query needs another
            // bound too. The warning names no cause, as the check of a new checkpoint names the
            // exact one, such as NON_RISING_BOUND or UNEVALUABLE_BOUND.
            val remedy = if (defaultNewEviction(side) == JoinStateEviction.NotEvicted) {
              log" A new checkpoint would not evict that input either, so also bound the event " +
                log"time of that input, or a TIMESTAMP column of it, by the other input's " +
                log"watermark."
            } else {
              log""
            }
            logWarning(log"The checkpoint keeps the earlier eviction of the " +
              log"${MDC(JOIN_SIDE, side.toString)} input of a stream-stream " +
              log"${MDC(JOIN_TYPE, joinType.sql)} join: its state is evicted by its event " +
              log"time with a cutoff that the join condition gives only through another " +
              log"column, so the join can miss matches of that input. Start the query from a " +
              log"new checkpoint to use the new eviction." + remedy)
          case _ =>
        }
      } else if (emitsUnmatchedRows(side) && joinKeyOrdinalForWatermark.isEmpty &&
          inputsOf(side)._2.exists(_.metadata.contains(EventTimeWatermark.delayKey)) &&
          stateEviction(side, evictionRules) == JoinStateEviction.NotEvicted) {
        // An input without a watermark of its own whose unmatched rows the join emits, and that
        // eviction never removes: the join never emits those rows.
        // A new checkpoint gets the default value of every conf that the offset log restores.
        val newCheckpointEvicts = !evictionRules.legacyMode &&
          defaultNewEviction(side) != JoinStateEviction.NotEvicted
        val remedy = if (evictionRules.legacyMode) {
          log"The legacy mode never evicts such an input, so add a watermark to that input."
        } else if (newCheckpointEvicts) {
          log"The checkpoint keeps the earlier behavior, which never evicts such an input. " +
            log"Start the query from a new checkpoint to evict it."
        } else {
          log"Bound a TIMESTAMP column of that input by the other input's watermark with a " +
            log"range condition whose bound on that column rises with the watermark, such as " +
            log"`leftTime > rightTime - INTERVAL 1 HOUR`, or add a watermark to that input."
        }
        logWarning(log"The ${MDC(JOIN_SIDE, side.toString)} input of a stream-stream " +
          log"${MDC(JOIN_TYPE, joinType.sql)} join has no watermark, and state eviction never " +
          log"removes its rows, so the join never emits its unmatched rows and its state grows " +
          log"without limit. " + remedy)
      }
    }
    // A restored checkpoint keeps evicting the left input by the shared key, which later right
    // rows are not late-filtered on when the right input's watermark is on another key.
    if (!evictionRules.legacyMode && !evictionRules.evictByOppositeKey) {
      StreamingJoinHelper.stateKeyOrdinalForWatermark(forLeftInput = true, leftKeys, rightKeys,
          right.output, evictionRules.copy(evictByOppositeKey = true))
        .filterNot(joinKeyOrdinalForWatermark.contains)
        .foreach { moved =>
          logWarning(log"The checkpoint keeps the earlier eviction of the left input of a " +
            log"stream-stream ${MDC(JOIN_TYPE, joinType.sql)} join by its join key " +
            log"${MDC(KEY, joinKeyOrdinalForWatermark.map(i => leftKeys(i).sql).getOrElse(""))}, " +
            log"which later rows of the right input are not late-filtered on, so the join can " +
            log"miss matches of that input. Start the query from a new checkpoint to evict the " +
            log"left input by its join key ${MDC(EXPR, leftKeys(moved).sql)}, which the right " +
            log"input's watermark bounds.")
        }
    }
  }

  /**
   * How a new checkpoint would evict the input, with this run's rules for which terms give a
   * cutoff. Whether a restored eviction can miss matches depends on the cutoffs of this run.
   */
  private def newEviction(side: JoinSide): JoinStateEviction = stateEviction(side,
    evictionRules.copy(evictByBoundedColumn = true, wholeInputFallback = false))

  /**
   * How a new checkpoint would evict the input, with every rule that a new checkpoint records by
   * default. A checkpoint of an earlier version restores earlier rules, such as no cutoff through
   * unix time functions or a cutoff from conjuncts of any sign, so the remedy for a restored
   * input follows the defaults, including those of rules added later.
   */
  private def defaultNewEviction(side: JoinSide): JoinStateEviction =
    stateEviction(side, JoinEvictionRules.fromConf(new SQLConf))

  private def emitsUnmatchedRows(side: JoinSide): Boolean = (side, joinType) match {
    case (_, FullOuter) | (LeftSide, LeftOuter) | (RightSide, RightOuter) => true
    case _ => false
  }

  override def getColFamilySchemas(
      shouldBeNullable: Boolean): Map[String, StateStoreColFamilySchema] = {
    assert(useVirtualColumnFamilies)
    val raw = SymmetricHashJoinStateManager
      .getSchemasForStateStoreWithColFamily(LeftSide, left.output, leftKeys, stateFormatVersion) ++
      SymmetricHashJoinStateManager
        .getSchemasForStateStoreWithColFamily(
          RightSide, right.output, rightKeys, stateFormatVersion)
    raw.map { case (name, cf) =>
      name -> cf.copy(
        keySchema = WidenStatefulOpNullability.widenStateSchema(cf.keySchema),
        valueSchema = WidenStatefulOpNullability.widenStateSchema(cf.valueSchema))
    }
  }

  override def shouldRunAnotherBatch(newInputWatermark: Long): Boolean = {
    val watermarkUsedForStateCleanup =
      stateWatermarkPredicates.left.nonEmpty || stateWatermarkPredicates.right.nonEmpty

    // Latest watermark value is more than that used in this previous executed plan
    val watermarkHasChanged =
      eventTimeWatermarkForEviction.isDefined &&
        newInputWatermark > eventTimeWatermarkForEviction.get

    watermarkUsedForStateCleanup && watermarkHasChanged
  }

  override def validateAndMaybeEvolveStateSchema(
      hadoopConf: Configuration,
      batchId: Long,
      stateSchemaVersion: Int): List[StateSchemaValidationResult] = {
    val valueSchemaValidator = Option.when(
      session.sessionState.conf.getConf(SQLConf.STREAMING_JOIN_PRESERVE_EVENT_TIME_COLUMNS)) {
      validateJoinValueSchema _
    }
    if (useVirtualColumnFamilies) {
      val info = getStateInfo
      val stateSchemaDir = stateSchemaDirPath()

      // V4 uses VCF like V3, which requires schema version 3. The stateSchemaVersion
      // parameter may carry the stateFormatVersion (e.g. 4) from IncrementalExecution,
      // so we hardcode 3 here for the VCF path.
      val effectiveSchemaVersion = 3
      validateAndWriteStateSchema(
        hadoopConf, batchId, effectiveSchemaVersion, info, stateSchemaDir, session,
        valueSchemaValidator = valueSchemaValidator
      )
    } else {
      var result: Map[String, (StructType, StructType)] = Map.empty
      // get state schema for state stores on left side of the join
      result ++= SymmetricHashJoinStateManager.getSchemaForStateStores(LeftSide,
        left.output, leftKeys, stateFormatVersion)

      // get state schema for state stores on right side of the join
      result ++= SymmetricHashJoinStateManager.getSchemaForStateStores(RightSide,
        right.output, rightKeys, stateFormatVersion)

      // validate and maybe evolve schema for all state stores across both sides of the join
      result.map { case (stateStoreName, (keySchema, valueSchema)) =>
        // we have to add the default column family schema because the RocksDBStateEncoder
        // expects this entry to be present in the stateSchemaProvider.
        val newStateSchema = List(StateStoreColFamilySchema(StateStore.DEFAULT_COL_FAMILY_NAME, 0,
          WidenStatefulOpNullability.widenStateSchema(keySchema), 0,
          WidenStatefulOpNullability.widenStateSchema(valueSchema)))
        StateSchemaCompatibilityChecker.validateAndMaybeEvolveStateSchema(getStateInfo, hadoopConf,
          newStateSchema, session.sessionState, stateSchemaVersion, storeName = stateStoreName,
          valueSchemaValidator = valueSchemaValidator)
      }.toList
    }
  }

  /**
   * Fails the restart of a state format version 4 join whose earlier run ordered the state of an
   * input otherwise than this query does, for example because the watermark moved to another
   * column, was added, or moved into or out of the join keys. The stored rows keep the
   * timestamps that the earlier order gave them, so this query would look them up and evict them
   * by the wrong values, see [[JoinStateOrder]].
   *
   * The operator metadata records each run's order, and this compares the query with the
   * previous run's record, which moves with the checkpoint. It runs when a run starts at a batch
   * other than 0. A re-run of a run's first micro-batch that never committed, at batch 0 or at a
   * later batch, is not compared with the record that an earlier attempt of the batch left, and
   * replaces it (see [[replacesUncommittedOperatorMetadata]]). That attempt may still have
   * committed the join's state, as the state stores commit in the batch's tasks before the batch
   * is written to the commit log. If the sink then skips the batch, as the file sink skips a batch
   * that it already wrote, the join does not run the batch again, and the next batch reads the
   * state that the attempt stored under its own order as if it followed this query's order,
   * without an error.
   * SPARK-63109 tracks failing such a restart.
   * It runs with the state schema check, spark.sql.streaming.stateStore.stateSchemaCheck. A run
   * with that check off records its own order at its first micro-batch, and the next run is
   * compared with it only once that batch committed: a run that stopped earlier leaves the
   * earlier order in force.
   *
   * A checkpoint written before the record existed has none. For it, the order comes from the
   * stored value schema of each input, which keeps which columns carried a watermark in the
   * query's first run, by the rule of state format version 4. Later runs do not update it, so a
   * restart that restores the first run's watermarks passes, although rows that a later run
   * stored may follow another order. This only decides when it can: not when the schema file
   * cannot be read at the location that the metadata records, nor when the rule does not give
   * this query's own order, as when a join key is a reference to the column taken before its
   * watermark was defined. It also assumes that the join keys are written as in the
   * checkpoint's query.
   *
   * Nothing is compared when the query orders an input by random buckets: that input has no
   * watermark and the join keys carry none, so neither input is evicted or probed by a range,
   * and the query reads every stored row of a key of either input. The next run is compared with
   * that order, so a later restart that restores the watermark fails. A query that reads no
   * stored row by its timestamp for another reason, as an inner join whose condition bounds no
   * event time, is still compared, as the record is built from the query's own order before this
   * check runs and cannot depend on it: such a restart fails, although it would read its stored
   * rows correctly.
   */
  private def checkStateOrderUnchanged(previous: OperatorStateMetadata): Unit = {
    if (!new StateStoreConf(session.sessionState.conf).stateSchemaCheckEnabled) return
    for ((queryLeft, queryRight) <- stateOrders) {
      if (queryLeft != JoinStateOrder.Unordered && queryRight != JoinStateOrder.Unordered) {
        val recorded = previous match {
          case v2: OperatorStateMetadataV2 =>
            Try(StreamingJoinOperatorProperties.fromJson(v2.operatorPropertiesJson)).toOption
              .flatMap(p => p.leftStateOrder.zip(p.rightStateOrder))
          case _ => None
        }
        val stored = recorded.orElse {
          if (stateOrdersFromColumns == (queryLeft, queryRight)) {
            storedStateOrders(previous)
          } else {
            None
          }
        }
        stored.foreach { case (storedLeft, storedRight) =>
          Seq((LeftSide, storedLeft, queryLeft), (RightSide, storedRight, queryRight)).foreach {
            case (side, stored, query) if stored != query =>
              throw JoinStateOrder.changedError(side, stored, query)
            case _ =>
          }
        }
      }
    }
  }

  override def replacesUncommittedOperatorMetadata: Boolean = stateFormatVersion == 4

  override def validateNewMetadata(
      oldMetadata: OperatorStateMetadata,
      newMetadata: OperatorStateMetadata): Unit = {
    if (stateFormatVersion == 4) {
      checkStateOrderUnchanged(oldMetadata)
    }
  }

  private def watermarkedColumns(input: Seq[Attribute]): Seq[(String, Boolean)] =
    input.map(a => a.name -> a.metadata.contains(EventTimeWatermark.delayKey))

  private def keyColumns(keys: Seq[Expression], input: Seq[Attribute]): Seq[Option[Int]] =
    keys.map {
      case a: Attribute => Some(input.indexWhere(_.exprId == a.exprId)).filter(_ >= 0)
      case _ => None
    }

  private def keyNames(keys: Seq[Expression]): Seq[String] = keys.map {
    case e: NamedExpression => toSQLId(Seq(e.name))
    case e => toSQLExpr(e)
  }

  /**
   * The order of each input in this plan, as state format version 4 picks it, or None when no join
   * key carries a watermark and an input has more than one distinct event-time column, a plan that
   * state format version 4 fails.
   */
  private lazy val stateOrders: Option[(JoinStateOrder, JoinStateOrder)] = {
    val keyOrdinal =
      StreamingSymmetricHashJoinHelper.findJoinKeyOrdinalForWatermark(leftKeys, rightKeys)
    // As in SymmetricHashJoinStateManagerV4.
    def order(input: Seq[Attribute], keys: Seq[Expression]): Option[JoinStateOrder] =
      keyOrdinal match {
        case Some(ordinal) => Some(JoinStateOrder.ByKey(ordinal)(keyNames(keys)(ordinal)))
        case None =>
          Try(WatermarkSupport.findEventTimeColumnIndex(
            input, allowMultipleEventTimeColumns = false)).toOption.map {
            case Some(ordinal) =>
              JoinStateOrder.ByEventTime(ordinal)(toSQLId(Seq(input(ordinal).name)))
            case None => JoinStateOrder.Unordered
          }
      }
    for {
      leftOrder <- order(left.output, leftKeys)
      rightOrder <- order(right.output, rightKeys)
    } yield (leftOrder, rightOrder)
  }

  /** The orders that the rule over the watermarks of this plan's input columns gives. */
  private def stateOrdersFromColumns: (JoinStateOrder, JoinStateOrder) =
    JoinStateOrder.fromWatermarkedColumns(
      watermarkedColumns(left.output), watermarkedColumns(right.output),
      keyColumns(leftKeys, left.output), keyColumns(rightKeys, right.output),
      keyNames(leftKeys), keyNames(rightKeys))

  /**
   * The order of each input in a checkpoint without a recorded order, from the state schema
   * file that its operator metadata lists last, if that file can be read where the metadata
   * records it and holds the value schema of both inputs. Each schema file that a later run
   * writes copies the flags of the one before.
   */
  private def storedStateOrders(
      previous: OperatorStateMetadata): Option[(JoinStateOrder, JoinStateOrder)] = {
    val path = previous match {
      case v2: OperatorStateMetadataV2 =>
        v2.stateStoreInfo.headOption.flatMap(_.stateSchemaFilePaths.lastOption)
      case _ => None
    }
    val schemas = path.flatMap { p =>
      Try {
        val file = new Path(p)
        val fm = CheckpointFileManager.create(
          file.getParent, session.sessionState.newHadoopConf())
        val in = fm.open(file)
        try StateSchemaCompatibilityChecker.readSchemaFile(in) finally in.close()
      }.toOption
    }
    // The value schema of an input is its columns and the matched flag.
    def columns(
        schemas: List[StateStoreColFamilySchema],
        side: JoinSide,
        input: Seq[Attribute]): Option[Seq[(String, Boolean)]] = schemas
      .find(_.colFamilyName ==
        SymmetricHashJoinStateManager.getStateStoreName(side, KeyWithTsToValuesType))
      .map(_.valueSchema.fields.toSeq)
      .filter(fields => fields.length == input.length + 1 && fields.last.name == "matched")
      .map(_.dropRight(1).map { field =>
        field.name -> field.metadata.contains(EventTimeWatermark.delayKey)
      })
    for {
      stored <- schemas
      leftColumns <- columns(stored, LeftSide, left.output)
      rightColumns <- columns(stored, RightSide, right.output)
    } yield JoinStateOrder.fromWatermarkedColumns(leftColumns, rightColumns,
      keyColumns(leftKeys, left.output), keyColumns(rightKeys, right.output),
      keyNames(leftKeys), keyNames(rightKeys))
  }

  private def validateJoinValueSchema(
      storeId: StateStoreId,
      storedSchema: StateStoreColFamilySchema,
      newSchema: StateStoreColFamilySchema): Unit = {
    // Changing join eligibility can swap a retained timestamp with another timestamp. The
    // ordinary compatibility check accepts this because it compares fields by position and type.
    // A rename that preserves the watermark is compatible. Detecting a swap between two
    // watermarked columns would require persisting column identity.
    storedSchema.valueSchema.fields.zip(newSchema.valueSchema.fields).find {
      case (stored, current) =>
        stored.dataType == TimestampType && stored.name != current.name &&
          stored.metadata.contains(EventTimeWatermark.delayKey) !=
            current.metadata.contains(EventTimeWatermark.delayKey)
    }.foreach { case (stored, current) =>
      val storeName = if (useVirtualColumnFamilies) newSchema.colFamilyName else storeId.storeName
      throw new SparkUnsupportedOperationException(
        errorClass = "STREAM_STREAM_JOIN_STATE_TIMESTAMP_COLUMN_CHANGED",
        messageParameters = Map(
          "storeName" -> storeName, "storedColumn" -> stored.name, "newColumn" -> current.name))
    }
  }

  protected override def doExecute(): RDD[InternalRow] = {
    val stateStoreCoord = session.sessionState.streamingQueryManager.stateStoreCoordinator
    metrics // initialize metrics
    left.execute().stateStoreAwareZipPartitions(
      right.execute(), stateInfo.get, stateStoreNames, stateStoreCoord)(processPartitions)
  }

  private def processPartitions(
      partitionId: Int,
      leftInputIter: Iterator[InternalRow],
      rightInputIter: Iterator[InternalRow]): Iterator[InternalRow] = {
    if (stateInfo.isEmpty) {
      throw new IllegalStateException(s"Cannot execute join as state info was not specified\n$this")
    }

    val numOutputRows = longMetric("numOutputRows")
    val numUpdatedStateRows = longMetric("numUpdatedStateRows")
    val numTotalStateRows = longMetric("numTotalStateRows")
    val allUpdatesTimeMs = longMetric("allUpdatesTimeMs")
    val numRemovedStateRows = longMetric("numRemovedStateRows")
    val allRemovalsTimeMs = longMetric("allRemovalsTimeMs")
    val commitTimeMs = longMetric("commitTimeMs")
    val stateMemory = longMetric("stateMemory")
    val skippedNullValueCount = if (storeConf.skipNullsForStreamStreamJoins) {
      Some(longMetric("skippedNullValueCount"))
    } else {
      None
    }

    val updateStartTimeNs = System.nanoTime
    val joinedRow = new JoinedRow

    assert(stateInfo.isDefined, "State info not defined")
    val checkpointIds = SymmetricHashJoinStateManager.getStateStoreCheckpointIds(
      partitionId, stateInfo.get.stateStoreCkptIds, useVirtualColumnFamilies)

    val inputSchema = leftStateAttributes ++ rightStateAttributes
    val postJoinFilter =
      Predicate.create(condition.bothSides.getOrElse(Literal(true)), inputSchema).eval _
    // Create left and right side hash joiners and store in the joiner manager.
    // Both sides should use the same store generator if we are re-using the same store instance.
    val joinStateManagerStoreGenerator = new JoinStateManagerStoreGenerator()
    val joinerManager = OneSideHashJoinerManager(
      new OneSideHashJoiner(
        LeftSide, left.output, leftKeys, leftInputIter,
        condition.leftSideOnly, postJoinFilter, stateWatermarkPredicates.left, partitionId,
        checkpointIds.left.keyToNumValues, checkpointIds.left.keyWithIndexToValue,
        skippedNullValueCount, joinStateManagerStoreGenerator, joinKeyOrdinalForWatermark,
        evictionKeyOrdinal(LeftSide)),
      new OneSideHashJoiner(
        RightSide, right.output, rightKeys, rightInputIter,
        condition.rightSideOnly, postJoinFilter, stateWatermarkPredicates.right, partitionId,
        checkpointIds.right.keyToNumValues, checkpointIds.right.keyWithIndexToValue,
        skippedNullValueCount, joinStateManagerStoreGenerator, joinKeyOrdinalForWatermark,
        evictionKeyOrdinal(RightSide)))

    //  Join one side input using the other side's buffered/state rows. Here is how it is done.
    //
    //  - `leftSideJoiner.storeAndJoinWithOtherSide(rightSideJoiner)`
    //    - Inner, Left Outer, Right Outer, Full Outer Join: generates all rows from matching
    //      new left input with stored right input, and also stores all the left input.
    //    - Left Semi Join: generates all new left input rows from matching new left input with
    //      stored right input, and also stores all the non-matched left input.
    //
    //  - `rightSideJoiner.storeAndJoinWithOtherSide(leftSideJoiner)`
    //    - Inner, Left Outer, Right Outer, Full Outer Join: generates all rows from matching
    //      new right input with stored left input, and also stores all the right input.
    //      It also generates all rows from matching new left input with new right input, since
    //      the new left input has become stored by that point. This tiny asymmetry is necessary
    //      to avoid duplication.
    //    - Left Semi Join: generates all stored left input rows, from matching new right input
    //      with stored left input, and also stores all the right input. Note only first-time
    //      matched left input rows will be generated, this is to guarantee left semi semantics.
    //
    //  For Left Semi Join, we process the right side first so that new right input is stored
    //  before left input probes against it. This way, new left rows that match new right rows
    //  in the same microbatch are emitted immediately without being buffered in state.
    val leftOutputIter =
      joinerManager.leftSideJoiner.storeAndJoinWithOtherSide(joinerManager.rightSideJoiner) {
        (input: InternalRow, matched: InternalRow) => joinedRow.withLeft(input).withRight(matched)
      }
    val rightOutputIter =
      joinerManager.rightSideJoiner.storeAndJoinWithOtherSide(joinerManager.leftSideJoiner) {
        (input: InternalRow, matched: InternalRow) => joinedRow.withLeft(matched).withRight(input)
      }

    // We need to save the time that the one side hash join output iterator completes, since
    // other join output counts as both update and removal time.
    var hashJoinOutputCompletionTimeNs: Long = 0
    def onHashJoinOutputCompletion(): Unit = {
      hashJoinOutputCompletionTimeNs = System.nanoTime
    }
    // This is the iterator which produces the inner and left semi join rows. For other joins,
    // this will be prepended to a second iterator producing other rows; for inner and left semi
    // joins, this is the full output.
    //
    // For left semi join, right side is processed first so new right rows are available in
    // state when left rows probe, avoiding unnecessary left-side state buffering.
    val hashJoinOutputIter = CompletionIterator[InternalRow, Iterator[InternalRow]](
      if (joinType == LeftSemi) rightOutputIter ++ leftOutputIter
      else leftOutputIter ++ rightOutputIter,
      onHashJoinOutputCompletion())

    val outputIter: Iterator[InternalRow] = joinType match {
      case Inner | LeftSemi =>
        hashJoinOutputIter
      case LeftOuter =>
        // We generate the outer join input by:
        // * Getting an iterator over the rows that have aged out on the left side. These rows are
        //   candidates for being null joined. Note that to avoid doing two passes, this iterator
        //   removes the rows from the state manager as they're processed.
        // * (state format version 1) Checking whether the current row matches a key in the
        //   right side state, and that key has any value which satisfies the filter function when
        //   joined. If it doesn't, we know we can join with null, since there was never
        //   (including this batch) a match within the watermark period. If it does, there must have
        //   been a match at some point, so we know we can't join with null.
        // * (state format version 2) We found edge-case of above approach which brings correctness
        //   issue, and had to take another approach (see SPARK-26154); now Spark stores 'matched'
        //   flag along with row, which is set to true when there's any matching row on the right.

        def matchesWithRightSideState(leftKeyValue: UnsafeRowPair) = {
          joinerManager.rightSideJoiner.get(leftKeyValue.key).exists { rightValue =>
            postJoinFilter(joinedRow.withLeft(leftKeyValue.value).withRight(rightValue))
          }
        }

        val initIterFn = { () =>
          val removedRowIter = joinerManager.leftSideJoiner.removeAndReturnOldState()
          removedRowIter.filterNot { kv =>
            stateFormatVersion match {
              case 1 => matchesWithRightSideState(new UnsafeRowPair(kv.key, kv.value))
              case 2 | 3 | 4 => kv.matched
              case _ => throwBadStateFormatVersionException()
            }
          }.map(pair => joinedRow.withLeft(pair.value).withRight(nullRight))
        }

        // NOTE: we need to make sure `outerOutputIter` is evaluated "after" exhausting all of
        // elements in `hashJoinOutputIter`, otherwise it may lead to out of sync according to
        // the interface contract on StateStore.iterator and end up with correctness issue.
        // Please refer SPARK-38684 for more details.
        val outerOutputIter = new LazilyInitializingJoinedRowIterator(initIterFn)

        hashJoinOutputIter ++ outerOutputIter
      case RightOuter =>
        // See comments for left outer case.
        def matchesWithLeftSideState(rightKeyValue: UnsafeRowPair) = {
          joinerManager.leftSideJoiner.get(rightKeyValue.key).exists { leftValue =>
            postJoinFilter(joinedRow.withLeft(leftValue).withRight(rightKeyValue.value))
          }
        }

        val initIterFn = { () =>
          val removedRowIter = joinerManager.rightSideJoiner.removeAndReturnOldState()
          removedRowIter.filterNot { kv =>
            stateFormatVersion match {
              case 1 => matchesWithLeftSideState(new UnsafeRowPair(kv.key, kv.value))
              case 2 | 3 | 4 => kv.matched
              case _ => throwBadStateFormatVersionException()
            }
          }.map(pair => joinedRow.withLeft(nullLeft).withRight(pair.value))
        }

        // NOTE: we need to make sure `outerOutputIter` is evaluated "after" exhausting all of
        // elements in `hashJoinOutputIter`, otherwise it may lead to out of sync according to
        // the interface contract on StateStore.iterator and end up with correctness issue.
        // Please refer SPARK-38684 for more details.
        val outerOutputIter = new LazilyInitializingJoinedRowIterator(initIterFn)

        hashJoinOutputIter ++ outerOutputIter
      case FullOuter =>
        lazy val isKeyToValuePairMatched = (kv: KeyToValuePair) =>
          stateFormatVersion match {
            case 2 | 3 | 4 => kv.matched
            case _ => throwBadStateFormatVersionException()
          }

        val leftSideInitIterFn = { () =>
          val removedRowIter = joinerManager.leftSideJoiner.removeAndReturnOldState()
          removedRowIter.filterNot(isKeyToValuePairMatched)
            .map(pair => joinedRow.withLeft(pair.value).withRight(nullRight))
        }

        val rightSideInitIterFn = { () =>
          val removedRowIter = joinerManager.rightSideJoiner.removeAndReturnOldState()
          removedRowIter.filterNot(isKeyToValuePairMatched)
            .map(pair => joinedRow.withLeft(nullLeft).withRight(pair.value))
        }

        // NOTE: we need to make sure both `leftSideOutputIter` and `rightSideOutputIter` are
        // evaluated "after" exhausting all of elements in `hashJoinOutputIter`, otherwise it may
        // lead to out of sync according to the interface contract on StateStore.iterator and
        // end up with correctness issue. Please refer SPARK-38684 for more details.
        val leftSideOutputIter = new LazilyInitializingJoinedRowIterator(leftSideInitIterFn)
        val rightSideOutputIter = new LazilyInitializingJoinedRowIterator(rightSideInitIterFn)

        hashJoinOutputIter ++ leftSideOutputIter ++ rightSideOutputIter
      case _ => throwBadJoinTypeException()
    }

    val outputProjection = if (joinType == LeftSemi) {
      UnsafeProjection.create(output, output)
    } else {
      UnsafeProjection.create(left.output ++ right.output, output)
    }
    val outputIterWithMetrics = outputIter.map { row =>
      numOutputRows += 1
      outputProjection(row)
    }

    // Function to remove old state after all the input has been consumed and output generated
    def onOutputCompletion = {
      // All processing time counts as update time.
      allUpdatesTimeMs += math.max(NANOSECONDS.toMillis(System.nanoTime - updateStartTimeNs), 0)

      // Processing time between one side hash join output completion and here comes from the
      // outer portion of a join, and thus counts as removal time as we remove old state from
      // one side while iterating.
      if (hashJoinOutputCompletionTimeNs != 0) {
        allRemovalsTimeMs +=
          math.max(NANOSECONDS.toMillis(System.nanoTime - hashJoinOutputCompletionTimeNs), 0)
      }

      // Count rows removed from the other side's state during the join phase
      // (e.g., left semi join optimization removes matched left-side rows while processing
      // right-side input, instead of a separate eviction pass).
      numRemovedStateRows += joinerManager.numRemovedFromOtherSideDuringJoin

      allRemovalsTimeMs += timeTakenMs {
        // Remove any remaining state rows which aren't needed because they're below the watermark.
        //
        // For inner and left semi joins, we have to remove unnecessary state rows from both sides
        // if possible.
        //
        // For left outer and right outer joins, we have already removed unnecessary state rows from
        // the outer side (e.g., left side for left outer join) while generating the outer "null"
        // outputs. Now, we have to remove unnecessary state rows from the other side (e.g., right
        // side for the left outer join) if possible. In all cases, nothing needs to be outputted,
        // hence the removal needs to be done greedily.
        //
        // For full outer joins, we have already removed unnecessary states from both sides, so
        // nothing needs to be outputted here.
        numRemovedStateRows += (
          joinType match {
            case Inner | LeftSemi => joinerManager.removeOldState()
            case LeftOuter => joinerManager.rightSideJoiner.removeOldState()
            case RightOuter => joinerManager.leftSideJoiner.removeOldState()
            case FullOuter => 0L
            case _ => throwBadJoinTypeException()
          }
        )
      }

      // Commit all state changes and update state store metrics
      commitTimeMs += timeTakenMs {
        joinerManager.commit()
        val combinedMetrics = joinerManager.metrics

        if (StatefulOperatorStateInfo.enableStateStoreCheckpointIds(conf)) {
          setStateStoreCheckpointInfo(joinerManager.getStateStoreCheckpointInfo)
        }

        // Update SQL metrics
        numUpdatedStateRows += joinerManager.totalNumUpdatedStateRows
        numTotalStateRows += combinedMetrics.numKeys
        stateMemory += combinedMetrics.memoryUsedBytes
        setStoreCustomMetrics(combinedMetrics.customMetrics)
        setStoreInstanceMetrics(combinedMetrics.instanceMetrics)
      }

      setOperatorMetrics(numStateStoreInstances = numStoresPerPartition)
    }

    CompletionIterator[InternalRow, Iterator[InternalRow]](
      outputIterWithMetrics, onOutputCompletion)
  }

  /**
   * Internal helper class to consume input rows, generate join output rows using other sides
   * buffered state rows, and finally clean up this sides buffered state rows
   *
   * @param joinSide The JoinSide - either left or right.
   * @param inputAttributes The input attributes for this side of the join.
   * @param joinKeys The join keys.
   * @param inputIter The iterator of input rows on this side to be joined.
   * @param preJoinFilterExpr A filter over rows on this side. This filter rejects rows that could
   *                          never pass the overall join condition no matter what other side row
   *                          they're joined with.
   * @param postJoinFilter A filter over joined rows. This filter completes the application of
   *                       the overall join condition, assuming that preJoinFilter on both sides
   *                       of the join has already been passed.
   *                       Passed as a function rather than expression to avoid creating the
   *                       predicate twice; we also need this filter later on in the parent exec.
   * @param stateWatermarkPredicate The state watermark predicate. See
   *                                [[StreamingSymmetricHashJoinExec]] for further description of
   *                                state watermarks.
   * @param oneSideStateInfo  Reconstructed state info for this side
   * @param partitionId A partition ID of source RDD.
   * @param joinStateManagerStoreGenerator The state store generator responsible for getting the
   *                                       state store for this join side. The generator will
   *                                       re-use the same store for both sides when the join
   *                                       implementation uses virtual column families for join
   *                                       version 3.
   */
  private class OneSideHashJoiner(
      joinSide: JoinSide,
      inputAttributes: Seq[Attribute],
      joinKeys: Seq[Expression],
      inputIter: Iterator[InternalRow],
      preJoinFilterExpr: Option[Expression],
      postJoinFilter: (InternalRow) => Boolean,
      stateWatermarkPredicate: Option[JoinStateWatermarkPredicate],
      partitionId: Int,
      keyToNumValuesStateStoreCkptId: Option[String],
      keyWithIndexToValueStateStoreCkptId: Option[String],
      skippedNullValueCount: Option[SQLMetric],
      joinStateManagerStoreGenerator: JoinStateManagerStoreGenerator,
      joinKeyOrdinalForWatermark: Option[Int],
      evictionKeyOrdinal: Option[Int]) {

    // Filter the joined rows based on the given condition.
    val preJoinFilter =
      Predicate.create(preJoinFilterExpr.getOrElse(Literal(true)), inputAttributes).eval _

    private val joinStateManager = SymmetricHashJoinStateManager(
      joinSide = joinSide,
      inputValueAttributes =
        if (joinSide == LeftSide) leftStateAttributes else rightStateAttributes,
      joinKeys = joinKeys,
      stateInfo = stateInfo,
      storeConf = storeConf,
      hadoopConf = hadoopConfBcast.value.value,
      partitionId = partitionId,
      keyToNumValuesStateStoreCkptId = keyToNumValuesStateStoreCkptId,
      keyWithIndexToValueStateStoreCkptId = keyWithIndexToValueStateStoreCkptId,
      stateFormatVersion = stateFormatVersion,
      skippedNullValueCount = skippedNullValueCount,
      joinStoreGenerator = joinStateManagerStoreGenerator,
      joinKeyOrdinalForWatermark = joinKeyOrdinalForWatermark,
      readWindowEnd = watermarkReadsWindowEnd)

    private[this] val keyGenerator = UnsafeProjection.create(joinKeys, inputAttributes)

    // Without the setting, only a NULL in a key that eviction reads is skipped: the watermarked key
    // that orders the state, as before Spark 4.5, and the key that evicts this input when it is
    // another one, see StreamingJoinHelper.stateKeyOrdinalForWatermark. A NULL there never
    // satisfies `key <= watermark`, so such a row is handled as one that fails the pre-join filter
    // instead of being stored. The predicates that evict by the other key also remove such a row
    // that the legacy mode stored, see anotherKeyValuePredicateFunc.
    private[this] val hasNullKey: UnsafeRow => Boolean =
      if (!skipNullEqualityKeys) {
        key => (joinKeyOrdinalForWatermark ++ evictionKeyOrdinal).exists(key.isNullAt)
      } else if (nullCheckedKeyOrdinals.size == joinKeys.size) {
        _.anyNull
      } else {
        key => nullCheckedKeyOrdinals.exists(key.isNullAt)
      }

    // A left input that the right input's watermarked key evicts, when that is not the key that
    // state format 4 orders the state of both inputs by, see
    // StreamingJoinHelper.stateKeyOrdinalForWatermark. State format 4 evicts it by a scan of its
    // whole state, which tests that key of each stored row.
    private[this] val evictsByAnotherKey: Boolean =
      evictionKeyOrdinal != joinKeyOrdinalForWatermark && (stateWatermarkPredicate match {
        case Some(_: JoinStateKeyWatermarkPredicate) => true
        case _ => false
      })

    // A key at that position can be NULL only in a row that the legacy mode stored, with
    // spark.sql.streaming.join.skipNullEqualityKeys.enabled false, before a switch to the default
    // mode: the legacy mode checks only the shared position for NULLs. Such a row can never match,
    // since ExtractEquiJoinKeys gives a null-safe equality a key that is never NULL, so eviction
    // removes it too.
    private[this] lazy val anotherKeyValuePredicateFunc: UnsafeRow => Boolean =
      stateWatermarkPredicate match {
        case Some(JoinStateKeyWatermarkPredicate(expr, _, _)) if evictsByAnotherKey =>
          val onValue = expr.transform { case b: BoundReference => joinKeys(b.ordinal) }
          val key = joinKeys(evictionKeyOrdinal.get)
          Predicate.create(Or(onValue, IsNull(key)), inputAttributes).eval _
        case _ => _ => false
      }

    private[this] val stateKeyWatermarkPredicateFunc = stateWatermarkPredicate match {
      case Some(JoinStateKeyWatermarkPredicate(expr, _, _)) if evictsByAnotherKey =>
        val key = expr.collectFirst { case b: BoundReference => b }.get
        Predicate.create(Or(expr, IsNull(key)), Seq.empty).eval _
      case Some(JoinStateKeyWatermarkPredicate(expr, _, _)) =>
        // inputSchema can be empty as expr should only have BoundReferences and does not require
        // the schema to generated predicate. See [[StreamingSymmetricHashJoinHelper]].
        Predicate.create(expr, Seq.empty).eval _
      case _ =>
        Predicate.create(Literal(false), Seq.empty).eval _ // false = do not remove if no predicate
    }

    private[this] var updatedStateRowsCount = 0
    private[this] var numRemovedFromOtherSideDuringJoinCount = 0

    // When the join condition bounds the column that the value predicate tests, a row with a NULL
    // in it can never match, and `column <= cutoff` never holds for it. For the exceptions, which
    // test the event time that the condition need not bound, see StreamingJoinHelper.stateEviction.
    private[this] val isEvictionColumnNull: UnsafeRow => Boolean = stateWatermarkPredicate match {
      case Some(JoinStateValueWatermarkPredicate(LessThanOrEqual(column, _), _, _, true)) =>
        Predicate.create(StreamingJoinHelper.evictionNullTest(column), inputAttributes).eval _
      case _ => _ => false
    }

    // Such a row is not stored, but an earlier version or the legacy mode can have stored one.
    // State format 4 evicts it through its index instead, which holds a NULL at timestamp 0: the
    // first micro-batch of each run scans the index from its beginning (SPARK-62038), as every
    // micro-batch in the legacy mode does, so it evicts such a row once its cutoff reaches 0.
    private[this] val stateValueWatermarkPredicateFunc = stateWatermarkPredicate match {
      case Some(JoinStateValueWatermarkPredicate(expr @ LessThanOrEqual(column, _), _, _, true)) =>
        Predicate.create(Or(expr, StreamingJoinHelper.evictionNullTest(column)), inputAttributes)
          .eval _
      case Some(JoinStateValueWatermarkPredicate(expr, _, _, _)) =>
        Predicate.create(expr, inputAttributes).eval _
      case _ =>
        Predicate.create(Literal(false), Seq.empty).eval _  // false = do not remove if no predicate
    }

    // For the right side of a left semi join: whether a cutoff at the late-events watermark that
    // is exact today shows that no left row passing late filtering can match a key and row.
    private[this] lazy val noLeftRowCanMatch: (UnsafeRow, UnsafeRow) => Boolean =
      if (joinType == LeftSemi && joinSide == RightSide) {
        val (keyCutoff, valueCutoff) = getLeftSemiExactRightCutoffs(left.output, right.output,
          leftKeys, rightKeys, condition.full, eventTimeWatermarkForLateEvents,
          useFirstEventTimeColumn = !allowMultipleStatefulOperators,
          readWindowEnd = watermarkReadsWindowEnd)
        val keyFunc = keyCutoff.map(Predicate.create(_, Seq.empty).eval _)
        val valueFunc = valueCutoff.map(Predicate.create(_, inputAttributes).eval _)
        (key, row) => keyFunc.exists(_(key)) || valueFunc.exists(_(row))
      } else {
        (_, _) => false
      }

    // V4 range scan for time-interval joins (SPARK-55147). Takes the offsets of the other side's
    // event time from the comparisons of the join condition that give them exactly; see
    // StreamingJoinHelper.getRangeScanOffsets. postJoinFilter handles exact bounds.
    private[this] val scanRangeOffsets: Option[(Long, Long)] = {
      val isV4TimeIntervalJoin = stateFormatVersion >= 4 && (stateWatermarkPredicate match {
        case Some(_: JoinStateValueWatermarkPredicate) => true
        case _ => false
      })

      if (!isV4TimeIntervalJoin) {
        None
      } else {
        // Scan bounds must constrain the event-time columns used by the index and probe.
        // Bounds on other columns cannot limit this scan. If either event-time bound is
        // missing, scan all rows for the join key.
        rangeScanOffsets(joinSide)
      }
    }

    private[this] val eventTimeIdxForRangeScan: Int = scanRangeOffsets.map { _ =>
      WatermarkSupport.findEventTimeColumnIndex(
        inputAttributes, !allowMultipleStatefulOperators).getOrElse(-1)
    }.getOrElse(-1)

    private def computeTimestampRange(thisRow: UnsafeRow): Option[(Long, Long)] = {
      scanRangeOffsets match {
        case Some((lowerOffset, upperOffset)) if eventTimeIdxForRangeScan >= 0 =>
          val eventTimeUs = thisRow.getLong(eventTimeIdxForRangeScan)
          Some((eventTimeUs + lowerOffset, eventTimeUs + upperOffset))
        case _ => None
      }
    }

    /**
     * Generate joined rows by consuming input from this side, and matching it with the buffered
     * rows (i.e. state) of the other side.
     * @param otherSideJoiner   Joiner of the other side
     * @param generateJoinedRow Function to generate the joined row from the
     *                          input row from this side and the matched row from the other side
     */
    def storeAndJoinWithOtherSide(
        otherSideJoiner: OneSideHashJoiner)(
        generateJoinedRow: (InternalRow, InternalRow) => JoinedRow)
      : Iterator[InternalRow] = {

      val watermarkAttribute = WatermarkSupport.findEventTimeColumn(inputAttributes,
        allowMultipleEventTimeColumns = !allowMultipleStatefulOperators)
      val nonLateRows =
        WatermarkSupport.watermarkExpression(
          watermarkAttribute, eventTimeWatermarkForLateEvents, watermarkReadsWindowEnd) match {
          case Some(watermarkExpr) =>
            val predicate = Predicate.create(watermarkExpr, inputAttributes)
            applyRemovingRowsOlderThanWatermark(inputIter, predicate)
          case None =>
            inputIter
        }

      val generateFilteredJoinedRow: InternalRow => Iterator[InternalRow] = joinSide match {
        case LeftSide if joinType == LeftOuter || joinType == FullOuter =>
          (row: InternalRow) => Iterator(generateJoinedRow(row, nullRight))
        case RightSide if joinType == RightOuter || joinType == FullOuter =>
          (row: InternalRow) => Iterator(generateJoinedRow(row, nullLeft))
        case _ => (_: InternalRow) => Iterator.empty
      }

      // For V4, skip updating the matched flag on the non-outer side to avoid unnecessary
      // state store writes. The matched flag is only needed on the outer side (for evicting
      // unmatched rows) and on the left side of left semi (for matched-rows removal).
      // For older versions, we do not apply the optimization as it is a behavioral change,
      // although the optimization is valid for all versions.
      val needToUpdateMatchedOnOtherSide = joinType match {
        case Inner => false
        case LeftOuter => joinSide == RightSide
        case RightOuter => joinSide == LeftSide
        case FullOuter => true
        case LeftSemi => joinSide == RightSide
        case _ => true
      }
      val skipUpdatingMatchedFlag = stateFormatVersion == 4 && !needToUpdateMatchedOnOtherSide

      val generateOutputIter: (InternalRow, Iterator[JoinedRow]) => Iterator[InternalRow] =
        joinSide match {
          case LeftSide if joinType == LeftSemi =>
            (input: InternalRow, joinedRowIter: Iterator[JoinedRow]) =>
              // For left side of left semi join, generate one left row if there is matched
              // rows from right side. Otherwise, generate nothing.
              if (joinedRowIter.nonEmpty) {
                Iterator.single(input)
              } else {
                Iterator.empty
              }
          case RightSide if joinType == LeftSemi =>
            (_: InternalRow, joinedRowIter: Iterator[JoinedRow]) =>
              // For right side of left semi join, generate matched left rows only.
              joinedRowIter.map(_.getLeft)
          case _ => (_: InternalRow, joinedRowIter: Iterator[JoinedRow]) => joinedRowIter
        }

      val removeMatchedFromOtherSideState =
        joinType == LeftSemi && joinSide == RightSide

      nonLateRows.flatMap { row =>
        val thisRow = row.asInstanceOf[UnsafeRow]
        // If this row fails the pre join filter, or its eviction column is NULL where the join
        // condition bounds that column, that means it can never satisfy the full join condition
        // no matter what other side row it's matched with. This allows us to avoid adding it to
        // the state, and generate an outer join row immediately (or do nothing in the case of
        // inner join).
        val key =
          if (preJoinFilter(thisRow) && !isEvictionColumnNull(thisRow)) keyGenerator(thisRow)
          else null
        // A row whose join key has a NULL can never match, as in a batch join, and eviction by a
        // NULL watermarked key may never reach it, so it is handled as a row that fails the pre
        // join filter. Null-safe equality compares keys that are not NULL, except for operands
        // whose type's default is NULL, whose coalesce keys `hasNullKey` leaves out.
        // Rows with a NULL watermarked key that a checkpoint already holds stay in state on state
        // formats V1 to V3, which never evict them, and they are not matched again. V4 evicts
        // them in the first batch of each run, whose eviction scan starts at the beginning of its
        // timestamp index.
        if (key != null && !hasNullKey(key)) {
          // If the join type is Left Semi and this is the right side, we can remove the matched
          // row from the other (left) side's state, since the row won't be produced anymore for
          // the following input rows.
          val joinedRowIter: Iterator[JoinedRow] = if (removeMatchedFromOtherSideState) {
            otherSideJoiner.joinStateManager.getJoinedRowsAndRemoveMatched(
              key,
              thatRow => generateJoinedRow(thisRow, thatRow),
              postJoinFilter).map { row =>
              numRemovedFromOtherSideDuringJoinCount += 1
              row
            }
          } else {
            otherSideJoiner.joinStateManager.getJoinedRows(
              key,
              thatRow => generateJoinedRow(thisRow, thatRow),
              postJoinFilter,
              timestampRange = computeTimestampRange(thisRow),
              skipUpdatingMatchedFlag)
          }
          val outputIter = generateOutputIter(thisRow, joinedRowIter)
          new AddingProcessedRowToStateCompletionIterator(key, thisRow, outputIter)
        } else {
          generateFilteredJoinedRow(thisRow)
        }
      }
    }

    private class AddingProcessedRowToStateCompletionIterator(
        key: UnsafeRow,
        thisRow: UnsafeRow,
        subIter: Iterator[InternalRow])
      extends CompletionIterator[InternalRow, Iterator[InternalRow]](subIter) {

      private val iteratorNotEmpty: Boolean = super.hasNext

      override def completion(): Unit = {
        // The criteria of whether the input has to be added into state store or not:
        // - Left side: input can be skipped to be added to the state store if it's already matched
        //   and the join type is left semi.
        //   For other cases, the input should be added, including the case it's going to be evicted
        //   in this batch. It hasn't yet evaluated with inputs from right side for this batch.
        //   Refer to the classdoc of SteramingSymmetricHashJoinExec about how stream-stream join
        //   works.
        // - Right side: for this side, the evaluation with inputs from left side for this batch
        //   is done at this point. That said, input can be skipped to be added to the state store
        //   if input is going to be evicted in this batch. Though, input should be added to the
        //   state store if it's right outer join or full outer join, as unmatched output is
        //   handled during state eviction. A left semi join processes the right side first, so
        //   the left input of this batch has not probed it yet: an input this batch evicts is
        //   added, and the eviction at the end of the batch removes it, unless a cutoff at the
        //   late-events watermark that is exact today shows no left row passing late filtering
        //   can match it (see getLeftSemiExactRightCutoffs). Those cutoffs use the earlier
        //   counting, which counts a day as 24 hours and reads truncating casts as exact, so they
        //   leave out whole days in a time zone with daylight saving time and truncating casts.
        //   Under either counting, a bound on another right column gives no exact cutoff, since
        //   the join applies it to the right event time.
        //   TODO(SPARK-61344): skip such inputs for a bound on another right column too once its
        //   cutoff is exact. Skipping them for whole days and casts with the lower cutoffs of new
        //   checkpoints is separate open work.
        val isLeftSemiWithMatch = joinType == LeftSemi && joinSide == LeftSide && iteratorNotEmpty
        val shouldAddToState = if (isLeftSemiWithMatch) {
          false
        } else if (joinSide == LeftSide) {
          true
        } else {
          // joinSide == RightSide

          // if the input is not evicted in this batch (hence need to be persisted)
          val isNotEvictingInThisBatch =
            !stateKeyWatermarkPredicateFunc(key) && !stateValueWatermarkPredicateFunc(thisRow)

          isNotEvictingInThisBatch ||
            // if a left row of this batch, which probes after this side, can still match it
            (joinType == LeftSemi && !noLeftRowCanMatch(key, thisRow)) ||
            // if the input is producing "unmatched row" in this batch
            (
              (joinType == RightOuter && !iteratorNotEmpty) ||
                (joinType == FullOuter && !iteratorNotEmpty)
            )
        }

        if (shouldAddToState) {
          joinStateManager.append(key, thisRow, matched = iteratorNotEmpty)
          updatedStateRowsCount += 1
        }
      }
    }

    /**
     * Get an iterator over the values stored in this joiner's state manager for the given key.
     *
     * Should not be interleaved with mutations.
     */
    def get(key: UnsafeRow): Iterator[UnsafeRow] = {
      joinStateManager.get(key)
    }

    /**
     * Whether the value predicate tests the column that state format 4 orders this input's state
     * by: its first watermarked column, see SymmetricHashJoinStateManagerV4. The state is then
     * evicted through its index. A predicate on another column, which the join condition bounds,
     * see StreamingJoinHelper.stateEviction, evicts it by a scan of the whole state instead.
     */
    private[this] lazy val evictsByStateTimestamp: Boolean = stateWatermarkPredicate match {
      case Some(JoinStateValueWatermarkPredicate(expr, _, _, _)) =>
        WatermarkSupport.findEventTimeColumnIndex(
          inputAttributes, allowMultipleEventTimeColumns = false)
          .contains(inputAttributes.indexWhere(expr.references.contains))
      case _ => true
    }

    /**
     * Remove the old state key-value pairs from this joiner's state manager based on the state
     * watermark predicate, and return the number of removed rows.
     */
    def removeOldState(): Long = {
      stateWatermarkPredicate match {
        case Some(JoinStateKeyWatermarkPredicate(_, stateWatermark, prevStateWatermark)) =>
          joinStateManager match {
            case s: SupportsEvictByCondition =>
              s.evictByKeyCondition(stateKeyWatermarkPredicateFunc)

            case s: SupportsEvictByValueScan if evictsByAnotherKey =>
              s.evictByValueScan(anotherKeyValuePredicateFunc)

            case s: SupportsEvictByTimestamp =>
              s.evictByTimestamp(
                watermarkMsToStateTimestamp(stateWatermark),
                prevStateWatermark.map(watermarkMsToStateTimestamp))
          }
        case Some(JoinStateValueWatermarkPredicate(_, stateWatermark, prevStateWatermark, _)) =>
          joinStateManager match {
            case s: SupportsEvictByCondition =>
              s.evictByValueCondition(stateValueWatermarkPredicateFunc)

            case s: SupportsEvictByValueScan if !evictsByStateTimestamp =>
              s.evictByValueScan(stateValueWatermarkPredicateFunc)

            case s: SupportsEvictByTimestamp =>
              s.evictByTimestamp(
                watermarkMsToStateTimestamp(stateWatermark),
                prevStateWatermark.map(watermarkMsToStateTimestamp))
          }
        case _ => 0L
      }
    }

    /**
     * Builds an iterator over old state key-value pairs, removing them lazily as they're produced.
     *
     * @note This iterator must be consumed fully before any other operations are made
     * against this joiner's join state manager. For efficiency reasons, the intermediate states of
     * the iterator leave the state manager in an undefined state.
     *
     * We do this to avoid requiring either two passes or full materialization when
     * processing the rows for outer join.
     */
    def removeAndReturnOldState(): Iterator[KeyToValuePair] = {
      val numRemovedStateRows = longMetric("numRemovedStateRows")
      val removedRowIter = stateWatermarkPredicate match {
        case Some(JoinStateKeyWatermarkPredicate(_, stateWatermark, prevStateWatermark)) =>
          joinStateManager match {
            case s: SupportsEvictByCondition =>
              s.evictAndReturnByKeyCondition(stateKeyWatermarkPredicateFunc)

            case s: SupportsEvictByValueScan if evictsByAnotherKey =>
              s.evictAndReturnByValueScan(anotherKeyValuePredicateFunc)

            case s: SupportsEvictByTimestamp =>
              s.evictAndReturnByTimestamp(
                watermarkMsToStateTimestamp(stateWatermark),
                prevStateWatermark.map(watermarkMsToStateTimestamp))
          }
        case Some(JoinStateValueWatermarkPredicate(_, stateWatermark, prevStateWatermark, _)) =>
          joinStateManager match {
            case s: SupportsEvictByCondition =>
              s.evictAndReturnByValueCondition(stateValueWatermarkPredicateFunc)

            case s: SupportsEvictByValueScan if !evictsByStateTimestamp =>
              s.evictAndReturnByValueScan(stateValueWatermarkPredicateFunc)

            case s: SupportsEvictByTimestamp =>
              s.evictAndReturnByTimestamp(
                watermarkMsToStateTimestamp(stateWatermark),
                prevStateWatermark.map(watermarkMsToStateTimestamp))
          }
        case _ => Iterator.empty
      }
      removedRowIter.map { row =>
        numRemovedStateRows += 1
        row
      }
    }

    /**
     * V4 stores timestamps in microseconds (TimestampType) while the watermark
     * is tracked in milliseconds. Convert ms to microseconds for eviction calls.
     */
    private def watermarkMsToStateTimestamp(watermarkMs: Long): Long =
      watermarkMs * 1000

    /** Commit changes to the buffer state */
    def commitState(): Unit = {
      joinStateManager.commit()
    }

    /** Return state store metrics for state committed */
    def getMetrics: StateStoreMetrics = {
      joinStateManager.metrics
    }

    def getLatestCheckpointInfo(): JoinerStateStoreCkptInfo = {
      joinStateManager.getLatestCheckpointInfo()
    }

    def numUpdatedStateRows: Long = updatedStateRowsCount

    def numRemovedFromOtherSideDuringJoin: Long = numRemovedFromOtherSideDuringJoinCount
  }

  /**
   * Case class used to manage both left and right side's joiners, combining
   * information from both sides when necessary.
   */
  private case class OneSideHashJoinerManager(
      leftSideJoiner: OneSideHashJoiner, rightSideJoiner: OneSideHashJoiner) {

    def numRemovedFromOtherSideDuringJoin: Long = {
      leftSideJoiner.numRemovedFromOtherSideDuringJoin +
        rightSideJoiner.numRemovedFromOtherSideDuringJoin
    }

    def removeOldState(): Long = {
      leftSideJoiner.removeOldState() + rightSideJoiner.removeOldState()
    }

    def removeAndReturnOldState(): Iterator[KeyToValuePair] = {
      leftSideJoiner.removeAndReturnOldState() ++ rightSideJoiner.removeAndReturnOldState()
    }

    def metrics: StateStoreMetrics = {
      if (useVirtualColumnFamilies) {
        // Since both sides use the same state store, the metrics are already combined
        leftSideJoiner.getMetrics
      } else {
        StateStoreMetrics.combine(
          Seq(leftSideJoiner.getMetrics, rightSideJoiner.getMetrics)
        )
      }
    }

    def commit(): Unit = {
      if (useVirtualColumnFamilies) {
        // We only have one state store for both sides to commit
        leftSideJoiner.commitState()
      } else {
        // We have to commit stores used on both sides
        leftSideJoiner.commitState()
        rightSideJoiner.commitState()
      }
    }

    def getStateStoreCheckpointInfo: StatefulOpStateStoreCheckpointInfo = {
      if (useVirtualColumnFamilies) {
        // No merging needed, both fields from getLatestCheckpointInfo() should be identical
        val storeCheckpointInfo = leftSideJoiner.getLatestCheckpointInfo().keyToNumValues
        StatefulOpStateStoreCheckpointInfo(
          storeCheckpointInfo.partitionId,
          storeCheckpointInfo.batchVersion,
          storeCheckpointInfo.stateStoreCkptId.map(Array(_)),
          storeCheckpointInfo.baseStateStoreCkptId.map(Array(_))
        )
      } else {
        // Merge checkpoint info from both sides
        SymmetricHashJoinStateManager.mergeStateStoreCheckpointInfo(
          JoinStateStoreCkptInfo(
            leftSideJoiner.getLatestCheckpointInfo(),
            rightSideJoiner.getLatestCheckpointInfo()
          )
        )
      }
    }

    def totalNumUpdatedStateRows: Long = {
      // Regardless of join implementation, combine the number of updated state rows
      // as these are maintained outside the state store
      leftSideJoiner.numUpdatedStateRows + rightSideJoiner.numUpdatedStateRows
    }
  }

  override protected def withNewChildrenInternal(
      newLeft: SparkPlan, newRight: SparkPlan): StreamingSymmetricHashJoinExec =
    copy(left = newLeft, right = newRight)

  private class LazilyInitializingJoinedRowIterator(
      initFn: () => Iterator[JoinedRow]) extends Iterator[JoinedRow] {
    private lazy val iter: Iterator[JoinedRow] = initFn()

    override def hasNext: Boolean = iter.hasNext
    override def next(): JoinedRow = iter.next()
  }

  // If `STATE_STORE_SKIP_NULLS_FOR_STREAM_STREAM_JOINS` is enabled, counting the number
  // of skipped null values as custom metric of stream join operator.
  override def customStatefulOperatorMetrics: Seq[StatefulOperatorCustomMetric] =
    if (storeConf.skipNullsForStreamStreamJoins) {
      Seq(StatefulOperatorCustomSumMetric("skippedNullValueCount",
        "number of skipped null values"))
    } else {
      Nil
    }

  // The output watermark bounds the event-time columns emitted by the join. State watermarks
  // bound buffered rows that can still be emitted, and the input watermark bounds new rows.
  // Joins emitting both sides take the minimum of both state watermarks and the input watermark.
  override def produceOutputWatermark(inputWatermarkMs: Long): Option[Long] = {
    val (leftStateWatermark, rightStateWatermark) =
      StreamingSymmetricHashJoinHelper.getStateWatermark(
        left.output, right.output, leftKeys, rightKeys, condition.full, Some(inputWatermarkMs),
        evictionRules, accountsForKeyShiftInStateWatermark)

    if (joinType == LeftSemi) {
      // Only left columns are output. Without a watermarked left column, the watermark is lost;
      // the right state watermark cannot replace it or constrain the emitted left event time.
      WatermarkSupport.findEventTimeColumn(output,
        allowMultipleEventTimeColumns = !allowMultipleStatefulOperators).map { _ =>
        (leftStateWatermark ++ Some(inputWatermarkMs)).min
      }
    } else {
      Some((leftStateWatermark ++ rightStateWatermark ++ Some(inputWatermarkMs)).min)
    }
  }
}
