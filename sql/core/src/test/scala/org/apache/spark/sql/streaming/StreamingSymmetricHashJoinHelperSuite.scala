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

package org.apache.spark.sql.streaming

import java.time.Duration

import org.json4s.jackson.JsonMethods.{compact, render}

import org.apache.spark.sql.catalyst.analysis.{JoinEvictionRules, StreamingJoinHelper}
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, AttributeSet, Cast, Expression, Literal, TimestampAdd, TimestampAddInterval, TimestampAddYMInterval}
import org.apache.spark.sql.catalyst.plans.logical.EventTimeWatermark
import org.apache.spark.sql.execution.LocalTableScanExec
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinHelper
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinHelper.{JoinConditionSplitPredicates, JoinStateKeyWatermarkPredicate, JoinStateOrder, JoinStateValueWatermarkPredicate}
import org.apache.spark.sql.execution.streaming.state.StreamingJoinOperatorProperties
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.CalendarInterval

class StreamingSymmetricHashJoinHelperSuite extends StreamTest {

  private object WatermarkColumn extends Enumeration {
    val NoWatermark, JoinKey, Other = Value
  }

  val leftAttributeA = AttributeReference("a", IntegerType)()
  val leftAttributeB = AttributeReference("b", IntegerType)()
  val rightAttributeC = AttributeReference("c", IntegerType)()
  val rightAttributeD = AttributeReference("d", IntegerType)()

  val left = new LocalTableScanExec(Seq(leftAttributeA, leftAttributeB), Seq(), None)
  val right = new LocalTableScanExec(Seq(rightAttributeC, rightAttributeD), Seq(), None)

  private val defaultRules = JoinEvictionRules(legacyMode = false, evictByBoundedColumn = true,
    inexactTermsAsExact = false, seesThroughUnixTimeFunctions = true, wholeInputFallback = false)
  // The rules that a checkpoint of an earlier version restores.
  private val restoredRules =
    defaultRules.copy(evictByBoundedColumn = false, wholeInputFallback = true)
  private def rules(legacyMode: Boolean): JoinEvictionRules =
    if (legacyMode) JoinEvictionRules.legacy else defaultRules

  test("value predicate tests the column that the condition bounds, except in the legacy mode") {
    val watermark = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 0L).build()
    val leftTime = AttributeReference("leftTime", TimestampType, metadata = watermark)()
    val expiry = AttributeReference("expiry", TimestampType)()
    val rightTime = AttributeReference("rightTime", TimestampType, metadata = watermark)()
    val condition = rightTime >= leftTime && rightTime <= expiry
    // The legacy mode with a single global watermark applies the bound to the event time.
    Seq(false -> expiry, true -> leftTime).foreach { case (legacyMode, column) =>
      val predicates = StreamingSymmetricHashJoinHelper.getStateWatermarkPredicates(
        Seq(leftTime, expiry), Seq(rightTime), Nil, Nil, Some(condition), Some(100000L), None,
        rules(legacyMode))
      assert(predicates.left.get.expr.references === AttributeSet(column))
    }
  }

  test("previous value watermark of an input evicted by its event time is its own cutoff, " +
      "capped at the late watermark") {
    val watermark = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 0L).build()
    val leftTime = AttributeReference("leftTime", TimestampType, metadata = watermark)()
    val expiry = AttributeReference("expiry", TimestampType)()
    val rightTime = AttributeReference("rightTime", TimestampType, metadata = watermark)()
    // The previous micro-batch evicted leftTime up to its own cutoff at the late watermark, 110 s,
    // which is above that watermark.
    val condition = leftTime > TimestampAddInterval(rightTime, Literal(Duration.ofSeconds(10))) &&
      rightTime <= expiry
    val predicates = StreamingSymmetricHashJoinHelper.getStateWatermarkPredicates(
      Seq(leftTime, expiry), Seq(rightTime), Nil, Nil, Some(condition), Some(200000L),
      Some(100000L), defaultRules)
    val predicate = predicates.left.get.asInstanceOf[JoinStateValueWatermarkPredicate]
    assert(predicate.expr.references === AttributeSet(leftTime))
    assert(predicate.prevStateWatermark === Some(100000L))
  }

  test("value predicate bounds its column only when the default mode picks the column") {
    val watermark = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 0L).build()
    val leftTime = AttributeReference("leftTime", TimestampType, metadata = watermark)()
    val expiry = AttributeReference("expiry", TimestampType)()
    val leftDate = AttributeReference("leftDate", DateType)()
    val rightTime = AttributeReference("rightTime", TimestampType, metadata = watermark)()
    def predicate(condition: Expression, rules: JoinEvictionRules)
        : Option[JoinStateValueWatermarkPredicate] =
      StreamingSymmetricHashJoinHelper.getStateWatermarkPredicates(
        Seq(leftTime, expiry, leftDate), Seq(rightTime), Nil, Nil, Some(condition),
        Some(200000L), Some(100000L), rules)
        .left.map(_.asInstanceOf[JoinStateValueWatermarkPredicate])
    assert(predicate(rightTime <= expiry, defaultRules).get.conditionBoundsColumn)
    assert(!predicate(rightTime <= expiry, JoinEvictionRules.legacy).get.conditionBoundsColumn)
    // The condition bounds only leftDate, so the input is not evicted. A restored checkpoint
    // keeps the earlier eviction by its event time, with the scan start solved over the whole
    // input.
    val castBounded = Cast(leftDate, TimestampType, Some("UTC")) >= rightTime
    assert(predicate(castBounded, defaultRules).isEmpty)
    val p = predicate(castBounded, restoredRules).get
    assert(p.expr.references === AttributeSet(leftTime))
    assert(!p.conditionBoundsColumn)
    assert(p.prevStateWatermark === Some(99999L))
  }

  test("a checkpoint that restores the earlier eviction evicts by the event time at the cutoff " +
      "over the whole input") {
    val watermark = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 0L).build()
    val leftTime = AttributeReference("leftTime", TimestampType, metadata = watermark)()
    val expiry = AttributeReference("expiry", TimestampType)()
    val rightTime = AttributeReference("rightTime", TimestampType, metadata = watermark)()
    def predicate(condition: Expression): JoinStateValueWatermarkPredicate =
      StreamingSymmetricHashJoinHelper.getStateWatermarkPredicates(
        Seq(leftTime, expiry), Seq(rightTime), Nil, Nil, Some(condition), Some(200000L), None,
        restoredRules)
        .left.get.asInstanceOf[JoinStateValueWatermarkPredicate]
    // Even when the condition bounds the event time, as earlier versions did, so that a batch
    // that the restart runs again evicts what its first attempt evicted.
    val bothBounded = predicate(
      leftTime > TimestampAddInterval(rightTime, Literal(Duration.ofSeconds(10))) &&
        rightTime <= expiry)
    assert(bothBounded.expr.references === AttributeSet(leftTime))
    assert(bothBounded.stateWatermark === 199999L)
    assert(!bothBounded.conditionBoundsColumn)
    val expiryBounded = predicate(rightTime >= leftTime && rightTime <= expiry)
    assert(expiryBounded.expr.references === AttributeSet(leftTime))
    assert(expiryBounded.stateWatermark === 199999L)
    assert(!expiryBounded.conditionBoundsColumn)
  }

  test("state watermark of an input evicted by its event time under each set of rules") {
    val watermark = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 0L).build()
    val leftTime = AttributeReference("leftTime", TimestampType, metadata = watermark)()
    val expiry = AttributeReference("expiry", TimestampType)()
    val rightTime = AttributeReference("rightTime", TimestampType, metadata = watermark)()
    val condition = leftTime > TimestampAddInterval(rightTime, Literal(Duration.ofSeconds(10))) &&
      rightTime <= expiry
    def stateWatermark(rules: JoinEvictionRules): Option[Long] =
      StreamingSymmetricHashJoinHelper.getStateWatermark(Seq(leftTime, expiry), Seq(rightTime),
        Nil, Nil, Some(condition), Some(200000L), rules, accountsForKeyShift = true)._1
    // The event time's own cutoff, which the join also evicts by.
    assert(stateWatermark(defaultRules) === Some(210000L))
    assert(stateWatermark(restoredRules.copy(evictByBoundedColumn = true)) === Some(210000L))
    // The cutoff over the whole input, by which a restored checkpoint and the legacy mode evict
    // too, as earlier versions did.
    assert(stateWatermark(restoredRules) === Some(199999L))
    assert(stateWatermark(JoinEvictionRules.legacy) === Some(199999L))
  }

  // GUARD: the state order that state format version 4 records for each shape, under the rules of
  // earlier versions and under the current default rules. A checkpoint stores its state in this
  // order and fails to restart when a query orders it otherwise, so a change to this table means
  // that the rule changed. A change under the legacy rules, or for a query that an existing
  // checkpoint restores, breaks that checkpoint: it must ship with a legacy conf that the offset
  // log records, so that restored checkpoints keep their order. Only the default column
  // may change otherwise, for new checkpoints only, with a new legacy conf for the old behavior.
  test("state order of state format version 4 for each query shape") {
    val watermark = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 0L).build()
    val lk = AttributeReference("lk", IntegerType)()
    val lt = AttributeReference("lt", TimestampType, metadata = watermark)()
    val le = AttributeReference("le", TimestampType)()
    val ln = AttributeReference("ln", LongType)()
    val ls = AttributeReference("ls", StringType)()
    val rk = AttributeReference("rk", IntegerType)()
    val rt = AttributeReference("rt", TimestampType, metadata = watermark)()
    val left = Seq(lk, lt, le, ln, ls)
    val right = Seq(rk, rt)
    def minusSeconds(t: Expression, seconds: Long): Expression =
      TimestampAddInterval(t, Literal(Duration.ofSeconds(-seconds)), Some("UTC"))
    val byEventTime = """{"by":"eventTime","ordinal":1,"name":"lt"}"""
    // (shape, input, condition, watermarked key ordinal, order under the legacy rules, order under
    // the default rules)
    val shapes = Seq[(String, Seq[AttributeReference], Expression, Option[Int], String, String)](
      ("an event-time bound", left, lt >= minusSeconds(rt, 10), None, byEventTime, byEventTime),
      ("a bound through another TIMESTAMP column", left, rt <= le, None, byEventTime,
        """{"by":"column","ordinal":2,"name":"le"}"""),
      ("both bounds", left, lt >= minusSeconds(rt, 10) && rt <= le, None, byEventTime,
        byEventTime),
      ("a watermarked join key", left, rt <= le, Some(0),
        """{"by":"key","keyOrdinal":0,"name":"lk"}""",
        """{"by":"key","keyOrdinal":0,"name":"lk"}"""),
      ("no event time", Seq(lk, le), rt <= le, None, """{"by":"none"}""", """{"by":"none"}"""),
      ("a bound through a number", left, rt.cast(LongType) <= ln, None, byEventTime,
        byEventTime),
      ("a bound through a cast that can fail", left, rt <= Cast(ls, TimestampType, Some("UTC")),
        None, byEventTime, byEventTime),
      ("a bound through arithmetic inside a cast", left,
        rt <= Cast(ln + 60L, TimestampType, Some("UTC")), None, byEventTime, byEventTime),
      ("no bound", left, rt >= lt, None, byEventTime, byEventTime))
    val defaultRules = JoinEvictionRules.fromConf(new SQLConf)
    shapes.foreach { case (shape, input, condition, keyOrdinal, legacyOrder, defaultOrder) =>
      Seq(JoinEvictionRules.legacy -> legacyOrder, defaultRules -> defaultOrder).foreach {
        case (rules, expected) =>
          val order = JoinStateOrder(StreamingJoinHelper.stateEviction(
            input, right, keyOrdinal, Some(lk === rk && condition), rules), input, Seq(lk))
          assert(compact(render(order.json)) == expected, s"$shape under $rules")
      }
    }
  }

  test("operator properties record the state order of each input") {
    import JoinStateOrder._
    val orders = Seq(ByKey(0)("window"), ByEventTime(1)("leftTime"), ByColumn(2)("expiry"),
      Unordered)
    for (left <- orders; right <- orders) {
      val properties = StreamingJoinOperatorProperties(true, Some(left), Some(right))
      assert(StreamingJoinOperatorProperties.fromJson(properties.json) === properties)
    }
    // `==`: the expression DSL gives strings another `===`.
    assert(StreamingJoinOperatorProperties(true, Some(ByColumn(2)("expiry"))).json ==
      """{"useVirtualColumnFamilies":true,""" +
        """"leftStateOrder":{"by":"column","ordinal":2,"name":"expiry"}}""")
    // Earlier versions record no order. Two orders are equal when they have the same kind and
    // ordinal; the name, which the JSON records too, is only used in messages.
    assert(StreamingJoinOperatorProperties.fromJson("""{"useVirtualColumnFamilies":true}""") ===
      StreamingJoinOperatorProperties(true))
    assert(ByColumn(2)("expiry") === ByColumn(2)("deadline"))
    assert(ByColumn(2)("expiry") !== ByEventTime(2)("expiry"))
    // An order of a later version never equals one of this version.
    val later = StreamingJoinOperatorProperties.fromJson("""{"useVirtualColumnFamilies":true,""" +
      """"leftStateOrder":{"by":"cast","ordinal":2,"fromType":"date"}}""")
    assert(later.leftStateOrder.get.isInstanceOf[Unrecognized])
    assert(!orders.contains(later.leftStateOrder.get))
  }

  test("empty") {
    val split = JoinConditionSplitPredicates(None, left, right)
    assert(split.leftSideOnly.isEmpty)
    assert(split.rightSideOnly.isEmpty)
    assert(split.bothSides.isEmpty)
    assert(split.full.isEmpty)
  }

  test("only literals") {
    // Literal-only conjuncts end up on the left side because that's the first bucket they fit in.
    // There's no semantic reason they couldn't be in any bucket.
    val predicate = Literal(1) < Literal(5) && Literal(6) < Literal(7) && Literal(0) === Literal(-1)
    val split = JoinConditionSplitPredicates(Some(predicate), left, right)

    assert(split.leftSideOnly.contains(predicate))
    assert(split.rightSideOnly.contains(predicate))
    assert(split.bothSides.isEmpty)
    assert(split.full.contains(predicate))
  }

  test("only left") {
    val predicate =
      leftAttributeA > Literal(1) && leftAttributeB > Literal(5) && leftAttributeA < leftAttributeB
    val split = JoinConditionSplitPredicates(Some(predicate), left, right)

    assert(split.leftSideOnly.contains(predicate))
    assert(split.rightSideOnly.isEmpty)
    assert(split.bothSides.isEmpty)
    assert(split.full.contains(predicate))
  }

  test("only right") {
    val predicate = rightAttributeC > Literal(1) && rightAttributeD > Literal(5) &&
      rightAttributeD < rightAttributeC
    val split = JoinConditionSplitPredicates(Some(predicate), left, right)

    assert(split.leftSideOnly.isEmpty)
    assert(split.rightSideOnly.contains(predicate))
    assert(split.bothSides.isEmpty)
    assert(split.full.contains(predicate))
  }

  test("mixed conjuncts") {
    val predicate =
      (leftAttributeA > leftAttributeB
        && rightAttributeC > rightAttributeD
        && leftAttributeA === rightAttributeC
        && Literal(1) === Literal(1))
    val split = JoinConditionSplitPredicates(Some(predicate), left, right)

    assert(split.leftSideOnly.contains(
      leftAttributeA > leftAttributeB && Literal(1) === Literal(1)))
    assert(split.rightSideOnly.contains(
      rightAttributeC > rightAttributeD && Literal(1) === Literal(1)))
    assert(split.bothSides.contains((leftAttributeA === rightAttributeC)))
    assert(split.full.contains(predicate))
  }

  test("conjuncts after nondeterministic") {
    val predicate =
      (rand(9) > Literal(0)
        && leftAttributeA > leftAttributeB
        && rightAttributeC > rightAttributeD
        && leftAttributeA === rightAttributeC
        && Literal(1) === Literal(1))
    val split = JoinConditionSplitPredicates(Some(predicate), left, right)

    assert(split.leftSideOnly.contains(
      leftAttributeA > leftAttributeB && Literal(1) === Literal(1)))
    assert(split.rightSideOnly.contains(
      rightAttributeC > rightAttributeD && Literal(1) === Literal(1)))
    assert(split.bothSides.contains(
      leftAttributeA === rightAttributeC && rand(9).expr > Literal(0)))
    assert(split.full.contains(predicate))
  }


  test("conjuncts before nondeterministic") {
    val randAttribute = rand(0)
    val predicate =
      (leftAttributeA > leftAttributeB
        && rightAttributeC > rightAttributeD
        && leftAttributeA === rightAttributeC
        && Literal(1) === Literal(1)
        && randAttribute > Literal(0))
    val split = JoinConditionSplitPredicates(Some(predicate), left, right)

    assert(split.leftSideOnly.contains(
      leftAttributeA > leftAttributeB && Literal(1) === Literal(1)))
    assert(split.rightSideOnly.contains(
      rightAttributeC > rightAttributeD && Literal(1) === Literal(1)))
    assert(split.bothSides.contains(
      leftAttributeA === rightAttributeC && randAttribute > Literal(0)))
    assert(split.full.contains(predicate))
  }

  for (watermarkColumn <- WatermarkColumn.values) {
    test(s"SPARK-60378: previous key scan bound with watermark on $watermarkColumn") {
      val watermark = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 1000L).build()
      val key = AttributeReference("key", TimestampType,
        metadata = if (watermarkColumn == WatermarkColumn.JoinKey) watermark else Metadata.empty)()
      val other = AttributeReference("other", TimestampType,
        metadata = if (watermarkColumn == WatermarkColumn.Other) watermark else Metadata.empty)()
      val rightKey = AttributeReference("rightKey", TimestampType, metadata = watermark)()
      val predicates = StreamingSymmetricHashJoinHelper.getStateWatermarkPredicates(
        Seq(key, other), Seq(rightKey), Seq(key), Seq(rightKey), None,
        Some(20000L), Some(10000L), defaultRules)
      val expectedPrevious =
        if (watermarkColumn == WatermarkColumn.JoinKey) Some(10000L) else None
      assert(predicates.left.exists {
        case JoinStateKeyWatermarkPredicate(_, 20000L, previous) => previous == expectedPrevious
        case _ => false
      })
    }
  }

  private val watermarked =
    new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 10000L).build()
  private val leftTime = AttributeReference("leftTime", TimestampType, metadata = watermarked)()
  private val rightTime = AttributeReference("rightTime", TimestampType, metadata = watermarked)()
  private val rightOther = AttributeReference("rightOther", TimestampType)()
  private def seconds(n: Long): Literal = Literal(n * 1000000L, DayTimeIntervalType())

  private def days(n: Long): Literal = seconds(n * 86400L)
  private def inZone(zone: String)(key: TimestampAddInterval): TimestampAddInterval =
    key.copy(timeZoneId = Some(zone))
  private val hour = 3600000L

  // The state watermarks of a join on `leftKey = rightKey` over the inputs `leftTime` and
  // `rightTime`, `rightOther`, evicted by the watermarked key, at watermark 50 s.
  private def stateWatermarks(
      leftKey: Expression,
      rightKey: Expression,
      accountsForKeyShift: Boolean = true): (Option[Long], Option[Long]) =
    StreamingSymmetricHashJoinHelper.getStateWatermark(
      Seq(leftTime), Seq(rightTime, rightOther), Seq(leftKey), Seq(rightKey), None,
      Some(50000L), defaultRules, accountsForKeyShift = accountsForKeyShift)

  Seq(
    "rightTime + INTERVAL 1 SECOND" ->
      (TimestampAddInterval(rightTime, seconds(1)), 49000L),
    "rightTime + INTERVAL 2 HOURS" ->
      (TimestampAddInterval(rightTime, seconds(7200)), 50000L - 2 * hour),
    "timestampadd(SECOND, 1, rightTime)" ->
      (TimestampAdd("SECOND", Literal(1L), rightTime), 49000L),
    "timestampadd(minute, 1, rightTime)" ->
      (TimestampAdd("minute", Literal(1L), rightTime), 50000L - 60000L),
    "timestampadd(HOUR, 1, rightTime)" ->
      (TimestampAdd("HOUR", Literal(1L), rightTime), 50000L - hour),
    // Rounded up to whole milliseconds, so that the watermark stays below the held rows.
    "timestampadd(MICROSECOND, 1500, rightTime)" ->
      (TimestampAdd("MICROSECOND", Literal(1500L), rightTime), 49998L),
    "timestampadd(MILLISECOND, 1500, rightTime)" ->
      (TimestampAdd("MILLISECOND", Literal(1500L), rightTime), 48500L),
    "rightTime + a CalendarInterval of 1 second" -> (TimestampAddInterval(rightTime,
      Literal(new CalendarInterval(0, 0, 1000000L), CalendarIntervalType)), 49000L),
    // Spark adds whole days in the time zone, where a day can last 23 or 25 hours, so a shift
    // with days also counts the zone's range of UTC offsets: none in UTC, an hour in
    // America/Los_Angeles, and 36 hours in a zone that is not known.
    "rightTime + INTERVAL 1 DAY in UTC" ->
      (inZone("UTC")(TimestampAddInterval(rightTime, days(1))), 50000L - 24 * hour),
    "rightTime + INTERVAL 1 DAY in America/Los_Angeles" -> (inZone("America/Los_Angeles")(
      TimestampAddInterval(rightTime, days(1))), 50000L - 25 * hour),
    "rightTime + INTERVAL 36 HOURS in America/Los_Angeles" -> (inZone("America/Los_Angeles")(
      TimestampAddInterval(rightTime, seconds(36 * 3600))), 50000L - 37 * hour),
    "rightTime + INTERVAL 2 HOURS in America/Los_Angeles" -> (inZone("America/Los_Angeles")(
      TimestampAddInterval(rightTime, seconds(7200))), 50000L - 2 * hour),
    "rightTime + INTERVAL 1 DAY in a time zone that is not known" ->
      (TimestampAddInterval(rightTime, days(1)), 50000L - 60 * hour),
    "rightTime + a CalendarInterval of 1 day in America/Los_Angeles" ->
      (inZone("America/Los_Angeles")(TimestampAddInterval(rightTime,
        Literal(new CalendarInterval(0, 1, 0L), CalendarIntervalType))), 50000L - 25 * hour),
    // Keys that the change does not count keep the watermark, as before: a shift by months or
    // by TIMESTAMPADD in DAY or longer units, no forward shift of the event time, a shape left
    // for later (more than one constant), or a column without a watermark.
    "rightTime + INTERVAL 1 MONTH" ->
      (TimestampAddYMInterval(rightTime, Literal(1, YearMonthIntervalType())), 50000L),
    "rightTime + a CalendarInterval of 1 month" -> (TimestampAddInterval(rightTime,
      Literal(new CalendarInterval(1, 0, 0L), CalendarIntervalType)), 50000L),
    "timestampadd(DAY, 1, rightTime)" -> (TimestampAdd("DAY", Literal(1L), rightTime), 50000L),
    "timestampadd(MONTH, 1, rightTime)" ->
      (TimestampAdd("MONTH", Literal(1L), rightTime), 50000L),
    "rightTime" -> (rightTime, 50000L),
    "rightTime + INTERVAL 0 SECONDS" -> (TimestampAddInterval(rightTime, seconds(0)), 50000L),
    "rightTime - INTERVAL 1 SECOND" -> (TimestampAddInterval(rightTime, seconds(-1)), 50000L),
    "timestampadd(SECOND, -1, rightTime)" ->
      (TimestampAdd("SECOND", Literal(-1L), rightTime), 50000L),
    "rightTime + INTERVAL 1 SECOND + INTERVAL 1 SECOND" -> (TimestampAddInterval(
      TimestampAddInterval(rightTime, seconds(1)), seconds(1)), 50000L),
    "rightOther + INTERVAL 1 SECOND, without a watermark" ->
      (TimestampAddInterval(rightOther, seconds(1)), 50000L)
  ).foreach { case (rightKey, (key, expected)) =>
    test(s"SPARK-62839: the right state watermark of a join on leftTime = $rightKey") {
      assert(stateWatermarks(leftTime, key) === ((Some(50000L), Some(expected))))
    }
  }

  // The watermark comes from the input's column, not from the key's reference to it, which a
  // DataFrame query can take before withWatermark, or from another watermarked copy.
  test("SPARK-62839: a key whose reference to the event time has no watermark is shifted") {
    val reference = rightTime.withMetadata(Metadata.empty)
    assert(stateWatermarks(leftTime, TimestampAddInterval(reference, seconds(1))) ===
      ((Some(50000L), Some(49000L))))
  }

  test("SPARK-62839: a key whose reference carries a watermark that its column does not have " +
      "is not shifted") {
    val reference = rightOther.withMetadata(watermarked)
    assert(stateWatermarks(leftTime, TimestampAddInterval(reference, seconds(1))) ===
      ((Some(50000L), Some(50000L))))
  }

  test("SPARK-62839: the left state watermark of a join on leftTime + INTERVAL 1 SECOND = " +
      "rightTime") {
    assert(stateWatermarks(TimestampAddInterval(leftTime, seconds(1)), rightTime) ===
      ((Some(49000L), Some(50000L))))
  }

  test("SPARK-62839: a checkpoint without the key shift in the state watermark reports the " +
      "watermark") {
    assert(stateWatermarks(leftTime, TimestampAddInterval(rightTime, seconds(1)),
      accountsForKeyShift = false) === ((Some(50000L), Some(50000L))))
  }
}
