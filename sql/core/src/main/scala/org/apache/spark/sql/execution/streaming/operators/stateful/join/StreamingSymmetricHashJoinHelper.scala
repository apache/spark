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

import org.json4s.{DefaultFormats, Formats, JField, JInt, JObject, JString, JValue}
import org.json4s.jackson.JsonMethods.{compact, render}

import org.apache.spark.{Partition, SparkContext, TaskContext}
import org.apache.spark.internal.Logging
import org.apache.spark.rdd.{RDD, ZippedPartitionsBaseRDD, ZippedPartitionsPartition}
import org.apache.spark.sql.catalyst.analysis.{JoinEvictionRules, JoinStateEviction, StreamingJoinHelper}
import org.apache.spark.sql.catalyst.expressions.{And, Attribute, AttributeSet, Between, BinaryComparison, BoundReference, Cast, Expression, GreaterThanOrEqual, LessThanOrEqual, Literal, NamedExpression, PredicateHelper, TimestampAddInterval}
import org.apache.spark.sql.catalyst.plans.logical.EventTimeWatermark._
import org.apache.spark.sql.catalyst.util.DateTimeConstants.MICROS_PER_DAY
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.errors.QueryCompilationErrors.toSQLId
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.streaming.operators.stateful.{StatefulOperatorStateInfo, WatermarkSupport}
import org.apache.spark.sql.execution.streaming.operators.stateful.WatermarkSupport.watermarkExpression
import org.apache.spark.sql.execution.streaming.state.{StateStoreCheckpointInfo, StateStoreCoordinatorRef, StateStoreProviderId}
import org.apache.spark.sql.types.{CalendarIntervalType, DayTimeIntervalType, TimestampType}
import org.apache.spark.unsafe.types.CalendarInterval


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
   * The state watermark of each input: a time at or below which no row of the input that the
   * join can still emit has its event time, as [[StreamingJoinHelper.stateEviction]] evicts it.
   * An input evicted by a watermarked join key has the key's watermark, and one evicted by its
   * event time has that cutoff. An input that is not evicted, or is evicted by another column,
   * can keep rows of any event time, so it has none.
   */
  def getStateWatermark(
      leftAttributes: Seq[Attribute],
      rightAttributes: Seq[Attribute],
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression],
      condition: Option[Expression],
      eventTimeWatermarkForEviction: Option[Long],
      rules: JoinEvictionRules): (Option[Long], Option[Long]) = {

    // Perform assertions against multiple event time columns in the same DataFrame. This method
    // assumes there is only one event time column per each side (left / right) and it is not very
    // clear to reason about the correctness if there are multiple event time columns. Disallow to
    // be conservative.
    WatermarkSupport.findEventTimeColumn(leftAttributes,
      allowMultipleEventTimeColumns = rules.legacyMode)
    WatermarkSupport.findEventTimeColumn(rightAttributes,
      allowMultipleEventTimeColumns = rules.legacyMode)

    val joinKeyOrdinalForWatermark: Option[Int] = findJoinKeyOrdinalForWatermark(
      leftKeys, rightKeys)

    def getOneSideStateWatermark(
        oneSideInputAttributes: Seq[Attribute],
        otherSideInputAttributes: Seq[Attribute]): Option[Long] = {
      StreamingJoinHelper.stateEviction(oneSideInputAttributes, otherSideInputAttributes,
          joinKeyOrdinalForWatermark, condition, rules) match {
        // case 1 and 3 in the StreamingSymmetricHashJoinExec docs
        case JoinStateEviction.ByKey(_) => eventTimeWatermarkForEviction
        // case 2 in the StreamingSymmetricHashJoinExec docs
        case eviction @ JoinStateEviction.ByValue(column, _, _)
            if column.metadata.contains(delayKey) =>
          StreamingJoinHelper.stateValueCutoff(eviction, oneSideInputAttributes,
            otherSideInputAttributes, condition, eventTimeWatermarkForEviction, rules)
        case _ => None
      }
    }

    val leftStateWatermark = getOneSideStateWatermark(leftAttributes, rightAttributes)
    val rightStateWatermark = getOneSideStateWatermark(rightAttributes, leftAttributes)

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
      rules: JoinEvictionRules): JoinStateWatermarkPredicates = {

    // Perform assertions against multiple event time columns in the same DataFrame. This method
    // assumes there is only one event time column per each side (left / right) and it is not very
    // clear to reason about the correctness if there are multiple event time columns. Disallow to
    // be conservative.
    WatermarkSupport.findEventTimeColumn(leftAttributes,
      allowMultipleEventTimeColumns = rules.legacyMode)
    WatermarkSupport.findEventTimeColumn(rightAttributes,
      allowMultipleEventTimeColumns = rules.legacyMode)

    val joinKeyOrdinalForWatermark: Option[Int] = findJoinKeyOrdinalForWatermark(
      leftKeys, rightKeys)

    def getOneSideStateWatermarkPredicate(
        oneSideInputAttributes: Seq[Attribute],
        oneSideJoinKeys: Seq[Expression],
        otherSideInputAttributes: Seq[Attribute]): Option[JoinStateWatermarkPredicate] = {
      StreamingJoinHelper.stateEviction(oneSideInputAttributes, otherSideInputAttributes,
          joinKeyOrdinalForWatermark, condition, rules) match {
        // case 1 and 3 in the StreamingSymmetricHashJoinExec docs
        case JoinStateEviction.ByKey(keyOrdinal) =>
          val keyExprWithWatermark = BoundReference(
            keyOrdinal,
            oneSideJoinKeys(keyOrdinal).dataType,
            oneSideJoinKeys(keyOrdinal).nullable)
          val expr = watermarkExpression(Some(keyExprWithWatermark), eventTimeWatermarkForEviction)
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
            // late-input watermark. Late-input filtering bounds only the event time, so a cutoff
            // on another column always scans from the beginning. The caller gives a late-input
            // watermark only after the first micro-batch of a run, whose scan starts at the
            // beginning (SPARK-62038), and that watermark is the previous micro-batch's eviction
            // watermark in this run. That micro-batch evicted the event time up to its cutoff at
            // it, so the scan starts there, capped at the late-input watermark.
            // TODO: An input evicted by a column other than its event time, or by a cast, scans
            //  its index from the beginning in every micro-batch, through the entries that earlier
            //  micro-batches deleted. A start just below the lower of the previous cutoff and the
            //  smallest value of that column or cast appended since the previous eviction needs
            //  bookkeeping of that value in each micro-batch.
            val prevStateValueWatermark = eventTimeWatermarkForLateEvents.filter { _ =>
              cast.isEmpty && eventTime.exists(_.semanticEquals(column))
            }.flatMap { lateWatermark =>
              cutoff(Some(lateWatermark)).map(math.min(_, lateWatermark))
            }
            // TODO: For a cast from DATE outside TRY mode, state formats 1 to 3 convert every
            //  stored row's date in each eviction. The start of a day never decreases with the
            //  date, so `date <= d`, with d the latest date whose start of day in the cast's time
            //  zone is at or below the cutoff, computed once per micro-batch, evicts the same rows.
            watermarkExpression(Some(eviction.evicted), Some(stateValueWatermark)).map { e =>
              JoinStateValueWatermarkPredicate(
                e, stateValueWatermark, prevStateValueWatermark, conditionBoundsColumn = bounds)
            }
          }
        case JoinStateEviction.NotEvicted => None
      }
    }

    val leftStateWatermarkPredicate =
      getOneSideStateWatermarkPredicate(leftAttributes, leftKeys, rightAttributes)
    val rightStateWatermarkPredicate =
      getOneSideStateWatermarkPredicate(rightAttributes, rightKeys, leftAttributes)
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
      useFirstEventTimeColumn: Boolean): (Option[Expression], Option[Expression]) = {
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
          watermarkExpression(Some(rightKey), eventTimeWatermarkForLateEvents)
        case _ => None
      }
    }

    // Whether the expression is the column shifted only by literal intervals that the solver
    // counts exactly: no months, and whole days only where the zone that the shift adds them in
    // has a fixed offset. Elsewhere a day can be 23 or 25 hours, but the solver counts 24.
    def addsDaysExactly(shift: TimestampAddInterval): Boolean =
      shift.timeZoneId.exists(zone => DateTimeUtils.getZoneId(zone).getRules.isFixedOffset)
    def isExactShiftOf(e: Expression, column: Attribute): Boolean = e match {
      case a: Attribute => a.semanticEquals(column)
      case Cast(child, TimestampType, _, _) if child.dataType == TimestampType =>
        isExactShiftOf(child, column)
      case s @ TimestampAddInterval(start, Literal(micros: Long, _: DayTimeIntervalType), _) =>
        (-MICROS_PER_DAY < micros && micros < MICROS_PER_DAY || addsDaysExactly(s)) &&
          isExactShiftOf(start, column)
      case s @ TimestampAddInterval(start, Literal(i: CalendarInterval, CalendarIntervalType), _) =>
        i.months == 0 && (i.days == 0 || addsDaysExactly(s)) && isExactShiftOf(start, column)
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
          seesThroughUnixTimeFunctions = false)
      }.maxOption
      expr <- watermarkExpression(Some(right), Some(cutoff))
    } yield expr

    (keyCutoff, valueCutoff)
  }

  /**
   * What state format version 4 orders the state of an input by. It follows from how the input is
   * evicted, see [[JoinStateOrder.apply]], so it depends on the plan and on the join's
   * [[JoinEvictionRules]]: the legacy mode, which the session's
   * `spark.sql.streaming.statefulOperator.allowMultiple` sets, and the confs that the offset log
   * restores, such as `spark.sql.streaming.join.legacy.evictByEventTime`. The operator metadata
   * records it for each input, and a restart whose query orders the state otherwise fails, see
   * [[StreamingSymmetricHashJoinExec.validateNewMetadata]]. The one exception is a change to random
   * buckets, which index nothing, on an input whose unmatched rows the join does not emit: the
   * restarted query still reads every stored row of a key, so it only logs a warning, since those
   * rows only stay in state. Only the order of an input evicted by a cast whose value depends on
   * the session time zone, such as a cast from DATE or TIMESTAMP_NTZ, records that zone, so a
   * restart in another zone fails; the other orders record no zone, since the zone changes the
   * value of their cutoff, never whether a column has one. Two orders are equal when they order the
   * state the same way: `name` only appears in error messages.
   *
   * A checkpoint's state is stored in this order, so any change to how the order or the eviction
   * column is picked must ship with a legacy conf that the offset log records, so that restored
   * checkpoints keep their order. The test "state order of state format version 4 for each query
   * shape" in `StreamingSymmetricHashJoinHelperSuite` pins the order of each shape.
   */
  sealed trait JoinStateOrder {
    /** The ordinal of the input column whose value orders the state, if a column does. */
    def valueOrdinal: Option[Int] = None
    def json: JValue
    /** Describes the order in an error message. */
    def sql: String
  }

  object JoinStateOrder {
    /** By the watermarked join key at `keyOrdinal`. */
    case class ByKey(keyOrdinal: Int)(val name: String) extends JoinStateOrder {
      override def json: JValue = JObject(
        "by" -> JString("key"), "keyOrdinal" -> JInt(keyOrdinal), "name" -> JString(name))
      override def sql: String = s"the watermarked join key ${toSQLId(Seq(name))}"
    }

    /** By the event time, at `ordinal` of the input. */
    case class ByEventTime(ordinal: Int)(val name: String) extends JoinStateOrder {
      override def valueOrdinal: Option[Int] = Some(ordinal)
      override def json: JValue = JObject(
        "by" -> JString("eventTime"), "ordinal" -> JInt(ordinal), "name" -> JString(name))
      override def sql: String = s"the event time ${toSQLId(Seq(name))}"
    }

    /** By another column of the input, at `ordinal`. */
    case class ByColumn(ordinal: Int)(val name: String) extends JoinStateOrder {
      override def valueOrdinal: Option[Int] = Some(ordinal)
      override def json: JValue = JObject(
        "by" -> JString("column"), "ordinal" -> JInt(ordinal), "name" -> JString(name))
      override def sql: String = s"the column ${toSQLId(Seq(name))}"
    }

    /**
     * By the value of a cast to TIMESTAMP of the input column at `ordinal`, whose type is
     * `fromType`. `timeZone` is set when the value of the cast depends on the session time zone,
     * as from DATE or TIMESTAMP_NTZ, so that a restart in another zone, which the checkpoint does
     * not record otherwise, orders the state differently.
     */
    case class ByCast(
        ordinal: Int,
        fromType: String,
        timeZone: Option[String])(val name: String) extends JoinStateOrder {
      override def valueOrdinal: Option[Int] = Some(ordinal)
      override def json: JValue = JObject(
        List[JField]("by" -> JString("cast"), "ordinal" -> JInt(ordinal),
          "fromType" -> JString(fromType)) ++
          timeZone.map(z => ("timeZone", JString(z)): JField) ++
          List[JField]("name" -> JString(name)))
      override def sql: String = s"the cast of ${toSQLId(Seq(name))} from $fromType to TIMESTAMP" +
        timeZone.map(z => s" in the time zone $z").getOrElse("")
    }

    /** By a random bucket, for an input with neither an event time nor a watermarked key. */
    case object Unordered extends JoinStateOrder {
      override def json: JValue = JObject("by" -> JString("none"))
      override def sql: String = "random buckets"
    }

    /** An order that this version does not know, which it never uses. */
    case class Unrecognized(override val json: JValue) extends JoinStateOrder {
      override def sql: String = compact(render(json))
    }

    /**
     * The order of the state of an input that `eviction` evicts. The state of an input that is
     * not evicted is still ordered by its event time.
     */
    def apply(
        eviction: JoinStateEviction,
        inputAttributes: Seq[Attribute],
        joinKeys: Seq[Expression]): JoinStateOrder = {
      val eventTime = inputAttributes.indexWhere(_.metadata.contains(delayKey))
      eviction match {
        case JoinStateEviction.ByKey(keyOrdinal) =>
          ByKey(keyOrdinal)(joinKeys(keyOrdinal) match {
            case e: NamedExpression => e.name
            case e => e.sql
          })
        case JoinStateEviction.ByValue(column, _, Some(cast)) =>
          ByCast(
            inputAttributes.indexWhere(_.semanticEquals(column)),
            column.dataType.catalogString,
            cast.timeZoneId.filter(_ => Cast.needsTimeZone(column.dataType, TimestampType)))(
            column.name)
        case JoinStateEviction.ByValue(column, _, _) if column.metadata.contains(delayKey) =>
          ByEventTime(eventTime)(column.name)
        case JoinStateEviction.ByValue(column, _, _) =>
          ByColumn(inputAttributes.indexWhere(_.semanticEquals(column)))(column.name)
        case JoinStateEviction.NotEvicted if eventTime >= 0 =>
          ByEventTime(eventTime)(inputAttributes(eventTime).name)
        case JoinStateEviction.NotEvicted => Unordered
      }
    }

    def fromJson(json: JValue): JoinStateOrder = {
      implicit val formats: Formats = DefaultFormats
      def name: String = (json \ "name").extractOrElse[String]("")
      json \ "by" match {
        case JString("key") => ByKey((json \ "keyOrdinal").extract[Int])(name)
        case JString("eventTime") => ByEventTime((json \ "ordinal").extract[Int])(name)
        case JString("column") => ByColumn((json \ "ordinal").extract[Int])(name)
        case JString("cast") => ByCast(
          (json \ "ordinal").extract[Int],
          (json \ "fromType").extract[String],
          (json \ "timeZone").toOption.map(_.extract[String]))(name)
        case JString("none") => Unordered
        case _ => Unrecognized(json)
      }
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
      @transient private val storeCoordinator: Option[StateStoreCoordinatorRef])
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
      f(partitionId, rdd1.iterator(partitions(0), context), rdd2.iterator(partitions(1), context))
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
     */
    def stateStoreAwareZipPartitions[U: ClassTag, V: ClassTag](
        dataRDD2: RDD[U],
        stateInfo: StatefulOperatorStateInfo,
        storeNames: Seq[String],
        storeCoordinator: StateStoreCoordinatorRef
      )(f: (Int, Iterator[T], Iterator[U]) => Iterator[V]): RDD[V] = {
      new StateStoreAwareZipPartitionsRDD(
        dataRDD.sparkContext, f, dataRDD, dataRDD2, stateInfo, storeNames, Some(storeCoordinator))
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
