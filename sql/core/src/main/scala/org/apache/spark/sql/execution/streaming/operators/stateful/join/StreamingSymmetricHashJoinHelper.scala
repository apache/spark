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

import scala.reflect.ClassTag

import org.json4s.{DefaultFormats, Formats, JInt, JObject, JString, JValue}
import org.json4s.jackson.JsonMethods.{compact, render}

import org.apache.spark.{Partition, SparkContext, SparkUnsupportedOperationException, TaskContext}
import org.apache.spark.internal.Logging
import org.apache.spark.rdd.{RDD, ZippedPartitionsBaseRDD, ZippedPartitionsPartition}
import org.apache.spark.sql.catalyst.analysis.{CutoffConjuncts, JoinEvictionRules, JoinStateEviction, StreamingJoinHelper}
import org.apache.spark.sql.catalyst.expressions.{And, Attribute, AttributeSet, Between, BinaryComparison, BoundReference, Cast, Expression, GreaterThanOrEqual, LessThanOrEqual, PredicateHelper, TimestampAddInterval}
import org.apache.spark.sql.catalyst.plans.logical.EventTimeWatermark._
import org.apache.spark.sql.catalyst.util.DateTimeConstants.MICROS_PER_MILLIS
import org.apache.spark.sql.errors.QueryCompilationErrors.toSQLId
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.streaming.operators.stateful.{StatefulOperatorStateInfo, WatermarkSupport}
import org.apache.spark.sql.execution.streaming.operators.stateful.WatermarkSupport.watermarkExpression
import org.apache.spark.sql.execution.streaming.state.{processUnreadOutputOnTaskCompletion, StateStoreCheckpointInfo, StateStoreCoordinatorRef, StateStoreProviderId}
import org.apache.spark.sql.types.TimestampType


/**
 * Helper object for [[StreamingSymmetricHashJoinExec]]. See that object for more details.
 */
object StreamingSymmetricHashJoinHelper extends Logging {

  sealed trait JoinSide
  case object LeftSide extends JoinSide { override def toString(): String = "left" }
  case object RightSide extends JoinSide { override def toString(): String = "right" }

  sealed trait JoinStateWatermarkPredicate {
    def expr: Expression
    def desc: String
    override def toString: String = s"$desc: $expr"
  }
  /**
   * Predicate for watermark on state keys.
   *
   * @param stateWatermark Current batch's eviction watermark. Entries with timestamp
   *                       at or below this value are eligible for eviction in this batch.
   * @param prevStateWatermark Safe exclusive lower bound in the same timestamp domain as
   *                           `stateWatermark`. It is derived from a prior eviction cutoff
   *                           only when prior eviction and late-input filtering prove that
   *                           the skipped range is empty: entries at or below this value
   *                           were already evicted, and newly admitted rows cannot land
   *                           there. The effective range of entries to evict in this batch
   *                           is `(prevStateWatermark, stateWatermark]`. State manager
   *                           implementations can leverage this lower bound to optimize
   *                           eviction (e.g. narrowing the scan range to skip already-evicted
   *                           entries). `None` means we do not have a known lower bound, or
   *                           cannot prove that late-input filtering excludes newly admitted
   *                           rows at or below it. In that case eviction must consider all
   *                           entries up to `stateWatermark`.
   */
  case class JoinStateKeyWatermarkPredicate(
      expr: Expression,
      stateWatermark: Long,
      prevStateWatermark: Option[Long] = None)
    extends JoinStateWatermarkPredicate {
    def desc: String = "key predicate"
  }
  /**
   * Predicate for watermark on state values. See [[JoinStateKeyWatermarkPredicate]] for
   * the semantics of `stateWatermark` and `prevStateWatermark`. `conditionBoundsColumn` is true
   * only when the join condition bounds the column that `expr` tests, so that a row with a NULL in
   * it can never match; see [[StreamingJoinHelper.stateEviction]] for when it is false.
   */
  case class JoinStateValueWatermarkPredicate(
      expr: Expression,
      stateWatermark: Long,
      prevStateWatermark: Option[Long] = None,
      conditionBoundsColumn: Boolean = false)
    extends JoinStateWatermarkPredicate {
    def desc: String = "value predicate"
  }

  case class JoinStateWatermarkPredicates(
    left: Option[JoinStateWatermarkPredicate] = None,
    right: Option[JoinStateWatermarkPredicate] = None) {
    override def toString(): String = {
      s"state cleanup [ left ${left.map(_.toString).getOrElse("= null")}, " +
        s"right ${right.map(_.toString).getOrElse("= null")} ]"
    }
  }

  /**
   * Wrapper around various useful splits of the join condition.
   * left AND right AND joined is equivalent to full.
   *
   * Note that left and right do not necessarily contain *all* conjuncts which satisfy
   * their condition.
   *
   * @param leftSideOnly Deterministic conjuncts which reference only the left side of the join.
   * @param rightSideOnly Deterministic conjuncts which reference only the right side of the join.
   * @param bothSides Conjuncts which are nondeterministic, occur after a nondeterministic conjunct,
   *                  or reference both left and right sides of the join.
   * @param full The full join condition.
   */
  case class JoinConditionSplitPredicates(
      leftSideOnly: Option[Expression],
      rightSideOnly: Option[Expression],
      bothSides: Option[Expression],
      full: Option[Expression]) {
    override def toString(): String = {
      s"condition = [ leftOnly = ${leftSideOnly.map(_.toString).getOrElse("null")}, " +
        s"rightOnly = ${rightSideOnly.map(_.toString).getOrElse("null")}, " +
        s"both = ${bothSides.map(_.toString).getOrElse("null")}, " +
        s"full = ${full.map(_.toString).getOrElse("null")} ]"
    }
  }

  object JoinConditionSplitPredicates extends PredicateHelper {
    def apply(condition: Option[Expression], left: SparkPlan, right: SparkPlan):
        JoinConditionSplitPredicates = {
      // Split the condition into 3 parts:
      // * Conjuncts that can be evaluated on only the left input.
      // * Conjuncts that can be evaluated on only the right input.
      // * Conjuncts that require both left and right input.
      //
      // Note that we treat nondeterministic conjuncts as though they require both left and right
      // input. To maintain their semantics, they need to be evaluated exactly once per joined row.
      val (leftCondition, rightCondition, joinedCondition) = {
        if (condition.isEmpty) {
          (None, None, None)
        } else {
          // Span rather than partition, because nondeterministic expressions don't commute
          // across AND.
          val (deterministicConjuncts, nonDeterministicConjuncts) =
            splitConjunctivePredicates(condition.get).partition(_.deterministic)

          val (leftConjuncts, nonLeftConjuncts) = deterministicConjuncts.partition { cond =>
            cond.references.subsetOf(left.outputSet)
          }

          val (rightConjuncts, nonRightConjuncts) = deterministicConjuncts.partition { cond =>
            cond.references.subsetOf(right.outputSet)
          }

          (
            leftConjuncts.reduceOption(And),
            rightConjuncts.reduceOption(And),
            (nonLeftConjuncts.intersect(nonRightConjuncts) ++ nonDeterministicConjuncts)
              .reduceOption(And)
          )
        }
      }

      JoinConditionSplitPredicates(leftCondition, rightCondition, joinedCondition, condition)
    }
  }

  /**
   * The state watermark of each input, from how [[StreamingJoinHelper.stateEviction]] evicts it:
   *  - an input evicted by its event time has that cutoff, so no row of the input that the join
   *    can still emit has its event time at or below it. In the legacy mode and in a restored
   *    checkpoint, that is the cutoff solved over the whole input, as in earlier versions;
   *  - an input evicted by a watermarked join key has the key's watermark. When its side of the
   *    key is its event time plus one constant that moves it forward, it has the watermark minus
   *    that shift, unless `accountsForKeyShift` is off for a restored checkpoint that ignores it;
   *  - an input that is not evicted, or is evicted by another column, can keep rows of any event
   *    time, so it has none.
   */
  def getStateWatermark(
      leftAttributes: Seq[Attribute],
      rightAttributes: Seq[Attribute],
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression],
      condition: Option[Expression],
      eventTimeWatermarkForEviction: Option[Long],
      rules: JoinEvictionRules,
      accountsForKeyShift: Boolean): (Option[Long], Option[Long]) = {

    // Perform assertions against multiple event time columns in the same DataFrame. This method
    // assumes there is only one event time column per each side (left / right) and it is not very
    // clear to reason about the correctness if there are multiple event time columns. Disallow to
    // be conservative.
    WatermarkSupport.findEventTimeColumn(leftAttributes,
      allowMultipleEventTimeColumns = rules.legacyMode)
    WatermarkSupport.findEventTimeColumn(rightAttributes,
      allowMultipleEventTimeColumns = rules.legacyMode)

    def getOneSideStateWatermark(
        forLeftInput: Boolean,
        oneSideInputAttributes: Seq[Attribute],
        otherSideInputAttributes: Seq[Attribute],
        oneSideKeys: Seq[Expression]): Option[Long] = {
      val joinKeyOrdinalForWatermark = StreamingJoinHelper.stateKeyOrdinalForWatermark(
        forLeftInput, leftKeys, rightKeys, rightAttributes, rules)
      StreamingJoinHelper.stateEviction(oneSideInputAttributes, otherSideInputAttributes,
          joinKeyOrdinalForWatermark, condition, rules) match {
        // case 1 and 3 in the StreamingSymmetricHashJoinExec docs
        case JoinStateEviction.ByKey(keyOrdinal) =>
          // Eviction removes a row once its key is at or below the watermark. When the key is the
          // event time shifted forward, the state still holds rows with the event time down to
          // the watermark minus the shift, and the join can still emit them.
          val shiftMicros = if (accountsForKeyShift) {
            StreamingJoinHelper.forwardShiftOfEventTimeMicros(
              oneSideKeys(keyOrdinal), oneSideInputAttributes)
          } else {
            None
          }
          // Rounded up to whole milliseconds, so that the reported watermark stays a lower bound.
          val shiftMillis = shiftMicros.map(micros => -Math.floorDiv(-micros, MICROS_PER_MILLIS))
          eventTimeWatermarkForEviction.map(_ - shiftMillis.getOrElse(0L))
        // case 2 in the StreamingSymmetricHashJoinExec docs
        case eviction @ JoinStateEviction.ByValue(column, _, _)
            if column.metadata.contains(delayKey) =>
          StreamingJoinHelper.stateValueCutoff(eviction, oneSideInputAttributes,
            otherSideInputAttributes, condition, eventTimeWatermarkForEviction, rules)
        case _ => None
      }
    }

    val leftStateWatermark =
      getOneSideStateWatermark(forLeftInput = true, leftAttributes, rightAttributes, leftKeys)
    val rightStateWatermark =
      getOneSideStateWatermark(forLeftInput = false, rightAttributes, leftAttributes, rightKeys)

    (leftStateWatermark, rightStateWatermark)
  }

  /** Get the predicates defining the state watermarks for both sides of the join */
  def getStateWatermarkPredicates(
      leftAttributes: Seq[Attribute],
      rightAttributes: Seq[Attribute],
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression],
      condition: Option[Expression],
      eventTimeWatermarkForEviction: Option[Long],
      eventTimeWatermarkForLateEvents: Option[Long],
      rules: JoinEvictionRules,
      readWindowEnd: Boolean): JoinStateWatermarkPredicates = {

    // Perform assertions against multiple event time columns in the same DataFrame. This method
    // assumes there is only one event time column per each side (left / right) and it is not very
    // clear to reason about the correctness if there are multiple event time columns. Disallow to
    // be conservative.
    WatermarkSupport.findEventTimeColumn(leftAttributes,
      allowMultipleEventTimeColumns = rules.legacyMode)
    WatermarkSupport.findEventTimeColumn(rightAttributes,
      allowMultipleEventTimeColumns = rules.legacyMode)

    def getOneSideStateWatermarkPredicate(
        forLeftInput: Boolean,
        oneSideInputAttributes: Seq[Attribute],
        oneSideJoinKeys: Seq[Expression],
        otherSideInputAttributes: Seq[Attribute]): Option[JoinStateWatermarkPredicate] = {
      val joinKeyOrdinalForWatermark = StreamingJoinHelper.stateKeyOrdinalForWatermark(
        forLeftInput, leftKeys, rightKeys, rightAttributes, rules)
      StreamingJoinHelper.stateEviction(oneSideInputAttributes, otherSideInputAttributes,
          joinKeyOrdinalForWatermark, condition, rules) match {
        // case 1 and 3 in the StreamingSymmetricHashJoinExec docs
        case JoinStateEviction.ByKey(keyOrdinal) =>
          val keyExprWithWatermark = BoundReference(
            keyOrdinal,
            oneSideJoinKeys(keyOrdinal).dataType,
            oneSideJoinKeys(keyOrdinal).nullable)
          val expr = watermarkExpression(
            Some(keyExprWithWatermark), eventTimeWatermarkForEviction, readWindowEnd)
          expr.map { e =>
            // V4 can skip keys at or below the previous watermark only if late-input filtering
            // rejects new rows in that range on this same key. A watermark on the other input's
            // equality key can drive eviction even when this input has no watermark, or has one
            // on a different column. New rows can then pass late-input filtering with keys
            // already eligible for eviction. V4 must scan from the beginning to find them;
            // otherwise, outer joins can fail to emit null rows for these unmatched inputs.
            val prevStateKeyWatermark =
              if (oneSideInputAttributes.find(_.metadata.contains(delayKey))
                .exists(oneSideJoinKeys(keyOrdinal).semanticEquals)) {
                eventTimeWatermarkForLateEvents
              } else {
                None
              }
            // watermarkExpression only provides the expression when eventTimeWatermarkForEviction
            // is defined.
            JoinStateKeyWatermarkPredicate(
              e,
              eventTimeWatermarkForEviction.get,
              prevStateKeyWatermark)
          }
        // case 2 in the StreamingSymmetricHashJoinExec docs
        // A cast of arithmetic over a column, such as CAST(expirySec + 3600 AS TIMESTAMP), and a
        // cast that can fail outside TRY mode are not picked, so such an input is not evicted.
        // Only the legacy mode and a restored checkpoint keep evicting it by its event time with
        // the cutoff solved over the whole input; see StreamingJoinHelper.stateEviction.
        case eviction @ JoinStateEviction.ByValue(column, bounds, cast) =>
          val eventTime = oneSideInputAttributes.find(_.metadata.contains(delayKey))
          def cutoff(watermark: Option[Long]): Option[Long] = StreamingJoinHelper.stateValueCutoff(
            eviction, oneSideInputAttributes, otherSideInputAttributes, condition, watermark, rules)
          cutoff(eventTimeWatermarkForEviction).flatMap { stateValueWatermark =>
            // A row can pass late-input filtering but already be eligible for eviction in this
            // batch: when the previous join-derived cutoff is ahead of the late-input watermark, a
            // new row can fall at or below that cutoff. So the V4 scan must start at or below the
            // late-input watermark. Late-input filtering bounds only the event time. A cutoff on
            // another column, or on a cast, needs no start: the input is then evicted by a scan
            // of its whole state, see SupportsEvictByValueScan. The caller gives a late-input
            // watermark only after the first micro-batch of a run, whose scan starts at the
            // beginning (SPARK-62038), and that watermark is the previous micro-batch's eviction
            // watermark in this run. That micro-batch evicted the event time up to its cutoff at
            // it, so the scan starts there, capped at the late-input watermark.
            val prevStateValueWatermark = eventTimeWatermarkForLateEvents.filter { _ =>
              cast.isEmpty && eventTime.exists(_.semanticEquals(column))
            }.flatMap { lateWatermark =>
              // With the whole-input fallback, a row whose event time is NULL is kept and indexed
              // at time 0, so the scan starts at the beginning when the cutoff is above the
              // late-input watermark, as in earlier versions.
              val previousCutoff = cutoff(Some(lateWatermark))
              if (bounds) previousCutoff.map(math.min(_, lateWatermark))
              else previousCutoff.filter(_ <= lateWatermark)
            }
            // TODO: For a cast from DATE outside TRY mode, every state format converts every
            //  stored row's date in each eviction. The start of a day never decreases with the
            //  date, so `date <= d`, with d the latest date whose start of day in the cast's time
            //  zone is at or below the cutoff, computed once per micro-batch, evicts the same rows.
            watermarkExpression(
              Some(eviction.evicted), Some(stateValueWatermark), readWindowEnd).map { e =>
              JoinStateValueWatermarkPredicate(
                e, stateValueWatermark, prevStateValueWatermark, conditionBoundsColumn = bounds)
            }
          }
        case JoinStateEviction.NotEvicted => None
      }
    }

    val leftStateWatermarkPredicate =
      getOneSideStateWatermarkPredicate(forLeftInput = true, leftAttributes, leftKeys,
        rightAttributes)
    val rightStateWatermarkPredicate =
      getOneSideStateWatermarkPredicate(forLeftInput = false, rightAttributes, rightKeys,
        leftAttributes)
    JoinStateWatermarkPredicates(leftStateWatermarkPredicate, rightStateWatermarkPredicate)
  }

  /**
   * For the right input of a left semi join, cutoffs at the late-events watermark that are exact
   * today: no left row that passes late filtering can match a right row at or below them. Returns
   * a predicate on the right join key and a predicate on the right input row, either of which
   * can be absent.
   *
   * The key cutoff applies when the left input's late-filtered column is the left join key at an
   * ordinal: the right key at that ordinal must then be above the late-events watermark. The
   * value cutoff is on the right event time, solved only from conjuncts that compare it with the
   * left input's late-filtered column, each shifted only by literal intervals without a month
   * part, and with no cast other than one from timestamp to timestamp. A day part counts only in
   * a time zone with a fixed offset, such as UTC, where Spark adds a day as 24 hours. These
   * cutoffs use the earlier counting, which counts every day as 24 hours and reads a truncating
   * cast as exact, so an interval with whole days in a time zone with daylight saving time, or a
   * truncating cast, gives none here. Under either counting, a bound on another right column
   * gives none either, since the join applies it to the right event time.
   * TODO(SPARK-61344): derive an exact cutoff from a bound on another right column. Using the
   * lower cutoffs of new checkpoints for whole days and casts here is separate open work.
   */
  def getLeftSemiExactRightCutoffs(
      leftAttributes: Seq[Attribute],
      rightAttributes: Seq[Attribute],
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression],
      condition: Option[Expression],
      eventTimeWatermarkForLateEvents: Option[Long],
      useFirstEventTimeColumn: Boolean,
      readWindowEnd: Boolean): (Option[Expression], Option[Expression]) = {
    // The column the left input's late filter compares with the late-events watermark.
    val leftLateFiltered = WatermarkSupport.findEventTimeColumn(leftAttributes,
      allowMultipleEventTimeColumns = useFirstEventTimeColumn)
    val rightEventTime = WatermarkSupport.findEventTimeColumn(rightAttributes,
      allowMultipleEventTimeColumns = useFirstEventTimeColumn)

    val keyCutoff = leftLateFiltered.flatMap { column =>
      leftKeys.indexWhere(_.semanticEquals(column)) match {
        case ordinal if ordinal >= 0 =>
          val rightKey = BoundReference(
            ordinal, rightKeys(ordinal).dataType, rightKeys(ordinal).nullable)
          watermarkExpression(Some(rightKey), eventTimeWatermarkForLateEvents, readWindowEnd)
        case _ => None
      }
    }

    // Whether the expression is the column shifted only by intervals that the solver counts
    // exactly, those whose shift StreamingJoinHelper.constantTimeShiftMicros knows exactly: no
    // months, and whole days only where the zone that the shift adds them in has a fixed offset.
    // Elsewhere a day can be 23 or 25 hours, but the solver counts 24.
    def isExactShiftOf(e: Expression, column: Attribute): Boolean = e match {
      case a: Attribute => a.semanticEquals(column)
      case Cast(child, TimestampType, _, _) if child.dataType == TimestampType =>
        isExactShiftOf(child, column)
      case s @ TimestampAddInterval(start, _, _, _) =>
        StreamingJoinHelper.constantTimeShiftMicros(s).exists { case (least, most) =>
          least == most
        } && isExactShiftOf(start, column)
      case _ => false
    }
    def conjuncts(e: Expression): Seq[Expression] = e match {
      case And(left, right) => conjuncts(left) ++ conjuncts(right)
      case Between(input, lower, upper, _) =>
        Seq(GreaterThanOrEqual(input, lower), LessThanOrEqual(input, upper))
      case other => Seq(other)
    }
    val valueCutoff = for {
      left <- leftLateFiltered
      right <- rightEventTime
      watermark <- eventTimeWatermarkForLateEvents
      cutoff <- condition.toSeq.flatMap(conjuncts).filter {
        case c: BinaryComparison =>
          isExactShiftOf(c.left, right) && isExactShiftOf(c.right, left) ||
            isExactShiftOf(c.left, left) && isExactShiftOf(c.right, right)
        case _ => false
      }.flatMap { conjunct =>
        // These conjuncts shift a column only by literal intervals without months, add whole
        // days only in a zone with a fixed offset, where a day is 24 hours, and cast only from
        // TIMESTAMP to TIMESTAMP, so the earlier counting is exact for them. They go through
        // no unix time function.
        StreamingJoinHelper.getStateValueWatermark(AttributeSet(Seq(right)),
          AttributeSet(Seq(left)), Some(conjunct), Some(watermark), inexactTermsAsExact = true,
          seesThroughUnixTimeFunctions = false, cutoffConjuncts = CutoffConjuncts.RisingOnly)
      }.maxOption
      expr <- watermarkExpression(Some(right), Some(cutoff), readWindowEnd)
    } yield expr

    (keyCutoff, valueCutoff)
  }

  /**
   * What state format version 4 orders the state of an input by. It stores each row of the input
   * under a timestamp: the value of the watermarked join key, else of the input's event time,
   * else a random bucket. It indexes the rows by that timestamp to evict them, and a probe of a
   * time-interval join scans a range of them, so a restart must keep the order. The operator
   * metadata records the order of each run. Two orders are equal when they have the same kind and
   * position: `name`, the SQL text of the key or column, only appears in error messages. So an
   * order by a watermarked join key and an order by the event-time column that the key refers to
   * are not equal, although both store each row under the same value: a restart that only
   * switches a join key between a reference to the column taken before its `withWatermark` and
   * one taken after it fails, although it would read the stored rows correctly.
   */
  sealed trait JoinStateOrder {
    def json: JValue
  }

  object JoinStateOrder {
    /** By the watermarked join key at `keyOrdinal`, named by this input's key there. */
    case class ByKey(keyOrdinal: Int)(val name: String) extends JoinStateOrder {
      override def json: JValue = JObject(
        "by" -> JString("key"), "keyOrdinal" -> JInt(keyOrdinal), "name" -> JString(name))
    }

    /** By the event time, at `ordinal` of the input. */
    case class ByEventTime(ordinal: Int)(val name: String) extends JoinStateOrder {
      override def json: JValue = JObject(
        "by" -> JString("eventTime"), "ordinal" -> JInt(ordinal), "name" -> JString(name))
    }

    /** By a random bucket, for an input with neither an event time nor a watermarked key. */
    case object Unordered extends JoinStateOrder {
      override def json: JValue = JObject("by" -> JString("none"))
    }

    /** An order that this version does not know, which it never uses. */
    case class Unrecognized(override val json: JValue) extends JoinStateOrder

    /**
     * The error for a restart whose query orders the state of the input on `side` by `query`,
     * while the checkpoint orders it by `stored`. `query` orders by a key or an event time, as
     * the check compares only such orders.
     */
    def changedError(
        side: JoinSide,
        stored: JoinStateOrder,
        query: JoinStateOrder): SparkUnsupportedOperationException = {
      def describe(order: JoinStateOrder): (String, Map[String, String]) = order match {
        case k: ByKey => "JOIN_KEY" ->
          Map("OrderBy" -> k.name, "OrderPosition" -> (k.keyOrdinal + 1).toString)
        case e: ByEventTime => "EVENT_TIME" ->
          Map("OrderBy" -> e.name, "OrderPosition" -> (e.ordinal + 1).toString)
        case Unordered => "RANDOM_BUCKETS" -> Map.empty
        case Unrecognized(json) => "UNRECOGNIZED" -> Map("Record" -> compact(render(json)))
      }
      val (queryKind, queryParams) = describe(query)
      assert(queryParams.contains("OrderBy"), s"The query's order is $query")
      val (storedKind, storedParams) = describe(stored)
      new SparkUnsupportedOperationException(
        errorClass = s"STREAM_STREAM_JOIN_STATE_ORDER_CHANGED.$storedKind",
        messageParameters = Map("side" -> side.toString, "queryOrderKind" -> queryKind) ++
          queryParams.map { case (k, v) => s"query$k" -> v } ++
          storedParams.map { case (k, v) => s"checkpoint$k" -> v })
    }

    def fromJson(json: JValue): JoinStateOrder = {
      implicit val formats: Formats = DefaultFormats
      def name: String = (json \ "name").extractOrElse[String]("")
      json \ "by" match {
        case JString("key") => ByKey((json \ "keyOrdinal").extract[Int])(name)
        case JString("eventTime") => ByEventTime((json \ "ordinal").extract[Int])(name)
        case JString("none") => Unordered
        case _ => Unrecognized(json)
      }
    }

    /**
     * The orders of both inputs by the rule of state format version 4, from which columns of
     * each input carry a watermark: as [[findJoinKeyOrdinalForWatermark]], the first join key
     * that carries one, on the left input and then on the right, else the input's first column
     * that carries one, else random buckets.
     *
     * @param leftColumns the name of each column of the left input, and whether it carries a
     *                    watermark
     * @param rightColumns the same for the right input
     * @param leftKeyColumns for each join key of the left input, the ordinal of the column that
     *                       it is, or None for a key that is not a column of the input
     * @param rightKeyColumns the same for the right input
     * @param leftKeyNames the SQL text of each join key of the left input, for error messages
     * @param rightKeyNames the same for the right input
     */
    def fromWatermarkedColumns(
        leftColumns: Seq[(String, Boolean)],
        rightColumns: Seq[(String, Boolean)],
        leftKeyColumns: Seq[Option[Int]],
        rightKeyColumns: Seq[Option[Int]],
        leftKeyNames: Seq[String],
        rightKeyNames: Seq[String]): (JoinStateOrder, JoinStateOrder) = {
      def watermarkedKey(keyColumns: Seq[Option[Int]], columns: Seq[(String, Boolean)]) =
        Some(keyColumns.indexWhere(_.exists(columns(_)._2))).filter(_ >= 0)
      val keyOrdinal = watermarkedKey(leftKeyColumns, leftColumns)
        .orElse(watermarkedKey(rightKeyColumns, rightColumns))
      def order(columns: Seq[(String, Boolean)], keyNames: Seq[String]): JoinStateOrder =
        keyOrdinal match {
          case Some(ordinal) => ByKey(ordinal)(keyNames(ordinal))
          case None => columns.indexWhere(_._2) match {
            case -1 => Unordered
            case ordinal => ByEventTime(ordinal)(toSQLId(Seq(columns(ordinal)._1)))
          }
        }
      (order(leftColumns, leftKeyNames), order(rightColumns, rightKeyNames))
    }
  }

  private[join] def findJoinKeyOrdinalForWatermark(
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression]): Option[Int] =
    StreamingJoinHelper.findJoinKeyOrdinalForWatermark(leftKeys, rightKeys)

  /**
   * A custom RDD that allows partitions to be "zipped" together, while ensuring the tasks'
   * preferred location is based on which executors have the required join state stores already
   * loaded. This class is a variant of [[org.apache.spark.rdd.ZippedPartitionsRDD2]] which only
   * changes signature of `f`.
   */
  class StateStoreAwareZipPartitionsRDD[A: ClassTag, B: ClassTag, V: ClassTag](
      sc: SparkContext,
      var f: (Int, Iterator[A], Iterator[B]) => Iterator[V],
      var rdd1: RDD[A],
      var rdd2: RDD[B],
      stateInfo: StatefulOperatorStateInfo,
      stateStoreNames: Seq[String],
      @transient private val storeCoordinator: Option[StateStoreCoordinatorRef],
      readUnreadOutput: Boolean)
      extends ZippedPartitionsBaseRDD[V](sc, List(rdd1, rdd2)) {

    /**
     * Set the preferred location of each partition using the executor that has the related
     * [[StateStoreProvider]] already loaded.
     */
    override def getPreferredLocations(partition: Partition): Seq[String] = {
      stateStoreNames.flatMap { storeName =>
        val stateStoreProviderId = StateStoreProviderId(stateInfo, partition.index, storeName)
        storeCoordinator.flatMap(_.getLocation(stateStoreProviderId))
      }.distinct
    }

    override def compute(s: Partition, context: TaskContext): Iterator[V] = {
      val partitions = s.asInstanceOf[ZippedPartitionsPartition].partitions
      if (partitions(0).index != partitions(1).index) {
        throw new IllegalStateException(s"Partition ID should be same in both side: " +
          s"left ${partitions(0).index} , right ${partitions(1).index}")
      }

      val partitionId = partitions(0).index
      val output =
        f(partitionId, rdd1.iterator(partitions(0), context), rdd2.iterator(partitions(1), context))
      if (readUnreadOutput) {
        // The join commits its state stores when its output is fully read. The operator above it
        // may not read all of it, so read the rest when the task completes.
        processUnreadOutputOnTaskCompletion(context, output, () => false)
      } else {
        output
      }
    }

    override def clearDependencies(): Unit = {
      super.clearDependencies()
      rdd1 = null
      rdd2 = null
      f = null
    }
  }

  implicit class StateStoreAwareZipPartitionsHelper[T: ClassTag](dataRDD: RDD[T]) {
    /**
     * Function used by `StreamingSymmetricHashJoinExec` to zip together the partitions of two
     * child RDDs for joining the data in corresponding partitions, while ensuring the tasks'
     * preferred location is based on which executors have the required join state stores already
     * loaded.
     *
     * @param readUnreadOutput whether to read the rest of the output when the task completes, so
     *                         that the state stores are committed even if the operator above does
     *                         not read all of the output. Only a streaming query needs it.
     */
    def stateStoreAwareZipPartitions[U: ClassTag, V: ClassTag](
        dataRDD2: RDD[U],
        stateInfo: StatefulOperatorStateInfo,
        storeNames: Seq[String],
        storeCoordinator: StateStoreCoordinatorRef,
        readUnreadOutput: Boolean
      )(f: (Int, Iterator[T], Iterator[U]) => Iterator[V]): RDD[V] = {
      new StateStoreAwareZipPartitionsRDD(
        dataRDD.sparkContext, f, dataRDD, dataRDD2, stateInfo, storeNames, Some(storeCoordinator),
        readUnreadOutput)
    }
  }

  case class JoinerStateStoreCkptInfo(
      keyToNumValues: StateStoreCheckpointInfo,
      keyWithIndexToValue: StateStoreCheckpointInfo)

  case class JoinStateStoreCkptInfo(
      left: JoinerStateStoreCkptInfo,
      right: JoinerStateStoreCkptInfo)

  case class JoinerStateStoreCheckpointId(
      keyToNumValues: Option[String],
      keyWithIndexToValue: Option[String])

  case class JoinStateStoreCheckpointId(
       left: JoinerStateStoreCheckpointId,
       right: JoinerStateStoreCheckpointId)

}
