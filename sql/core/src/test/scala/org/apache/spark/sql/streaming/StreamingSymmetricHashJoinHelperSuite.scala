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

import org.apache.spark.sql.catalyst.analysis.{JoinEvictionRules, JoinStateEviction, StreamingJoinHelper}
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, AttributeSet, Cast, EvalMode, Expression, Literal, TimestampAdd, TimestampAddInterval, TimestampAddYMInterval}
import org.apache.spark.sql.catalyst.plans.logical.EventTimeWatermark
import org.apache.spark.sql.execution.LocalTableScanExec
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinHelper
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinHelper.{JoinConditionSplitPredicates, JoinStateKeyWatermarkPredicate, JoinStateValueWatermarkPredicate, JoinStateWatermarkPredicate, LeftSide}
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
    evictByOppositeKey = true, inexactTermsAsExact = false, seesThroughUnixTimeFunctions = true,
    wholeInputFallback = false, anySignCutoffs = false, evictWithoutOwnWatermark = true)
  // The rules that a checkpoint of an earlier version restores.
  private val restoredRules =
    defaultRules.copy(evictByBoundedColumn = false, wholeInputFallback = true,
      evictByOppositeKey = false)
  private def rules(legacyMode: Boolean): JoinEvictionRules =
    if (legacyMode) JoinEvictionRules.legacy else defaultRules

  // The state watermark of an input is the cutoff by which the join evicts it, so it bounds the
  // rows that the input can still emit, for the output watermark.
  test("state watermark of an input that no rising cutoff bounds") {
    val watermark = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 0L).build()
    val leftTime = AttributeReference("leftTime", TimestampType, metadata = watermark)()
    val rightTime = AttributeReference("rightTime", TimestampType, metadata = watermark)()
    def leftStateWatermark(condition: Expression, rules: JoinEvictionRules): Option[Long] =
      StreamingSymmetricHashJoinHelper.getStateWatermark(Seq(leftTime), Seq(rightTime), Nil, Nil,
        Some(condition), Some(200000L), rules, accountsForKeyShift = true)._1
    // The casts count as exact here, so the values show only which conjuncts give a cutoff.
    val newRules = defaultRules.copy(inexactTermsAsExact = true)
    val earlierRules = newRules.copy(anySignCutoffs = true)
    // Neither conjunct evicts the left input, so it has no state watermark. Earlier versions
    // evicted it up to 10 s, or up to 100 s minus the watermark.
    val constantOnly = leftTime.cast(LongType) > 10
    val negativeSign = leftTime.cast(LongType) + rightTime.cast(LongType) > 100
    assert(leftStateWatermark(constantOnly, newRules) === None)
    assert(leftStateWatermark(constantOnly, earlierRules) === Some(10000L))
    assert(leftStateWatermark(negativeSign, newRules) === None)
    assert(leftStateWatermark(negativeSign, earlierRules) === Some(-100000L))
    // A rising cutoff is not capped by a constant-only conjunct.
    val rising = leftTime > TimestampAddInterval(rightTime, Literal(Duration.ofSeconds(-5)))
    assert(leftStateWatermark(rising && constantOnly, newRules) === Some(195000L))
    assert(leftStateWatermark(rising && constantOnly, earlierRules) === Some(10000L))
  }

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
        rules(legacyMode), readWindowEnd = true)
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
      Some(100000L), defaultRules, readWindowEnd = true)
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
        Some(200000L), Some(100000L), rules, readWindowEnd = true)
        .left.map(_.asInstanceOf[JoinStateValueWatermarkPredicate])
    assert(predicate(rightTime <= expiry, defaultRules).get.conditionBoundsColumn)
    assert(!predicate(rightTime <= expiry, JoinEvictionRules.legacy).get.conditionBoundsColumn)
    // The condition bounds only leftDate cast to TIMESTAMP, which evicts the input. Late-input
    // filtering does not bound the cast, so the scan starts from the beginning. A restored
    // checkpoint keeps the earlier eviction by its event time, with the scan start solved over
    // the whole input.
    val castBounded = Cast(leftDate, TimestampType, Some("UTC")) >= rightTime
    val p = predicate(castBounded, defaultRules).get
    assert(p.expr.references === AttributeSet(leftDate))
    assert(p.conditionBoundsColumn)
    assert(p.prevStateWatermark === None)
    val restored = predicate(castBounded, restoredRules).get
    assert(restored.expr.references === AttributeSet(leftTime))
    assert(!restored.conditionBoundsColumn)
    assert(restored.prevStateWatermark === Some(99999L))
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
        restoredRules, readWindowEnd = true)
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

  test("a cast that can fail outside TRY mode gives no cutoff") {
    val watermark = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 0L).build()
    val leftTime = AttributeReference("leftTime", TimestampType, metadata = watermark)()
    val leftEnd = AttributeReference("leftEnd", StringType)()
    val rightTime = AttributeReference("rightTime", TimestampType, metadata = watermark)()
    def predicate(mode: EvalMode.Value): Option[JoinStateWatermarkPredicate] =
      StreamingSymmetricHashJoinHelper.getStateWatermarkPredicates(
        Seq(leftTime, leftEnd), Seq(rightTime), Nil, Nil,
        Some(rightTime >= leftTime && rightTime <= Cast(leftEnd, TimestampType, Some("UTC"), mode)),
        Some(200000L), Some(100000L), defaultRules, readWindowEnd = true).left
    Seq(EvalMode.ANSI, EvalMode.LEGACY).foreach { mode =>
      assert(predicate(mode) === None, mode)
    }
    assert(predicate(EvalMode.TRY).exists(_.expr.references === AttributeSet(leftEnd)))
  }

  // A constant-only or negative-sign conjunct gives the event time a cutoff only under the legacy
  // rules, so the default rules evict by the column that a rising bound bounds, and never by a
  // column that only such a conjunct bounds.
  test("state eviction next to conjuncts whose cutoff does not rise") {
    import JoinStateEviction._
    val watermark = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 0L).build()
    val lk = AttributeReference("lk", IntegerType)()
    val lt = AttributeReference("lt", TimestampType, metadata = watermark)()
    val le = AttributeReference("le", TimestampType)()
    val rk = AttributeReference("rk", IntegerType)()
    val rt = AttributeReference("rt", TimestampType, metadata = watermark)()
    def eviction(condition: Expression, rules: JoinEvictionRules): JoinStateEviction =
      StreamingJoinHelper.stateEviction(
        Seq(lk, lt, le), Seq(rk, rt), None, Some(lk === rk && condition), rules)
    // (shape, condition, eviction under the default rules)
    Seq[(String, Expression, JoinStateEviction)](
      ("a bound through another column next to a negative-sign conjunct",
        rt <= le && lt.cast(LongType) + rt.cast(LongType) > 100, ByValue(le, true)),
      ("a bound through another column next to a constant-only conjunct",
        rt <= le && lt.cast(LongType) > 10, ByValue(le, true)),
      ("only a negative-sign conjunct on another column",
        le.cast(LongType) + rt.cast(LongType) > 100, NotEvicted)
    ).foreach { case (shape, condition, expected) =>
      assert(eviction(condition, JoinEvictionRules.legacy) === ByValue(lt, false), shape)
      assert(eviction(condition, JoinEvictionRules.fromConf(new SQLConf)) === expected, shape)
    }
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
        Some(20000L), Some(10000L), defaultRules, readWindowEnd = true)
      val expectedPrevious =
        if (watermarkColumn == WatermarkColumn.JoinKey) Some(10000L) else None
      assert(predicates.left.exists {
        case JoinStateKeyWatermarkPredicate(_, 20000L, previous) => previous == expectedPrevious
        case _ => false
      })
    }
  }

  test("SPARK-62842: the recorded state orders of state format version 4 read back") {
    import StreamingSymmetricHashJoinHelper.JoinStateOrder._
    val orders = Seq(ByKey(1)("lw"), ByEventTime(2)("lt1"), Unordered)
    orders.foreach { order =>
      assert(StreamingSymmetricHashJoinHelper.JoinStateOrder.fromJson(order.json) === order)
    }
    val properties = StreamingJoinOperatorProperties(
      useVirtualColumnFamilies = true, Some(ByKey(1)("lw")), Some(ByEventTime(2)("rt")))
    assert(StreamingJoinOperatorProperties.fromJson(properties.json) === properties)
    // A record written before the orders were recorded has none.
    assert(StreamingJoinOperatorProperties.fromJson("""{"useVirtualColumnFamilies":true}""") ===
      StreamingJoinOperatorProperties(useVirtualColumnFamilies = true))
    // An order that a later version records is not mistaken for a known one.
    val later = StreamingJoinOperatorProperties.fromJson(
      """{"useVirtualColumnFamilies":true,"leftStateOrder":{"by":"column","ordinal":2}}""")
    assert(later.leftStateOrder.get.isInstanceOf[Unrecognized])
    assert(!orders.contains(later.leftStateOrder.get))
  }

  test("SPARK-62842: the state order error has a sub-condition for each checkpoint order") {
    import StreamingSymmetricHashJoinHelper.JoinStateOrder._
    val query = ByEventTime(2)("`lt2`")
    val later = fromJson(org.json4s.jackson.JsonMethods.parse("""{"by":"column","ordinal":2}"""))
    Seq(
      ByKey(1)("`lw`") -> ("JOIN_KEY",
        Map("checkpointOrderBy" -> "`lw`", "checkpointOrderPosition" -> "2")),
      ByEventTime(1)("`lt1`") -> ("EVENT_TIME",
        Map("checkpointOrderBy" -> "`lt1`", "checkpointOrderPosition" -> "2")),
      Unordered -> ("RANDOM_BUCKETS", Map.empty[String, String]),
      later -> ("UNRECOGNIZED", Map("checkpointRecord" -> """{"by":"column","ordinal":2}"""))
    ).foreach { case (stored, (subClass, storedParams)) =>
      val e = changedError(LeftSide, stored, query)
      checkError(
        e,
        condition = s"STREAM_STREAM_JOIN_STATE_ORDER_CHANGED.$subClass",
        parameters = Map("side" -> "left", "queryOrderKind" -> "EVENT_TIME",
          "queryOrderBy" -> "`lt2`", "queryOrderPosition" -> "3") ++ storedParams)
      assert(!e.getMessage.contains("<"), e.getMessage)
      if (subClass == "UNRECOGNIZED") {
        assert(e.getMessage.contains("a later version of Spark wrote"), e.getMessage)
        assert(e.getMessage.contains("Restart the query with the version of Spark that wrote"))
        assert(!e.getMessage.contains("the watermark or the join keys changed the order"))
        assert(!e.getMessage.contains("Revert the watermark change"))
      } else {
        assert(e.getMessage.contains("the watermark or the join keys changed the order"))
        assert(e.getMessage.contains("read and evict the stored rows by the wrong timestamps"))
        assert(e.getMessage.contains("Revert the watermark change or start the query from a new " +
          "checkpoint"))
      }
    }
  }

  // The recorded orders are persisted in the operator metadata of a checkpoint, so their form is
  // pinned: a rename of a field in both the writer and the reader would keep the round trips
  // above green, but a checkpoint that this release wrote would lose its recorded order. The
  // names are compared explicitly, since equality of the orders ignores them.
  test("SPARK-62842: the persisted form of the recorded state orders is fixed") {
    import StreamingSymmetricHashJoinHelper.JoinStateOrder._
    val fixed = """{"useVirtualColumnFamilies":true,""" +
      """"leftStateOrder":{"by":"key","keyOrdinal":1,"name":"lw"},""" +
      """"rightStateOrder":{"by":"eventTime","ordinal":2,"name":"rt"}}"""
    val properties = StreamingJoinOperatorProperties(
      useVirtualColumnFamilies = true, Some(ByKey(1)("lw")), Some(ByEventTime(2)("rt")))
    assert(properties.json == fixed)
    assert(org.json4s.jackson.JsonMethods.compact(
      org.json4s.jackson.JsonMethods.render(Unordered.json)) == """{"by":"none"}""")
    val read = StreamingJoinOperatorProperties.fromJson(fixed)
    (read.leftStateOrder, read.rightStateOrder) match {
      case (Some(left @ ByKey(1)), Some(right @ ByEventTime(2))) =>
        assert(left.name == "lw")
        assert(right.name == "rt")
      case other => fail(s"unexpected orders: $other")
    }
    val withNone = StreamingJoinOperatorProperties.fromJson(
      fixed.replace(""""rightStateOrder":{"by":"eventTime","ordinal":2,"name":"rt"}""",
        """"rightStateOrder":{"by":"none"}"""))
    (withNone.leftStateOrder, withNone.rightStateOrder) match {
      case (Some(left @ ByKey(1)), Some(Unordered)) => assert(left.name == "lw")
      case other => fail(s"unexpected orders: $other")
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
  // The left input of `la = ra AND la + INTERVAL 10 SECONDS = rb`, with watermarks on la and rb,
  // is evicted by its key at the second position, so its state watermark accounts for that key's
  // shift. A checkpoint that keeps the shared key evicts it by la and reports the watermark.
  test("SPARK-61989: the state watermark of a left input evicted by a forward-shifted key") {
    val watermark = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 0L).build()
    val la = AttributeReference("la", TimestampType, metadata = watermark)()
    val ra = AttributeReference("ra", TimestampType)()
    val rb = AttributeReference("rb", TimestampType, metadata = watermark)()
    val shifted = TimestampAddInterval(la, Literal(Duration.ofSeconds(10)), Some("UTC"))
    def stateWatermarks(rules: JoinEvictionRules): (Option[Long], Option[Long]) =
      StreamingSymmetricHashJoinHelper.getStateWatermark(Seq(la), Seq(ra, rb), Seq(la, shifted),
        Seq(ra, rb), None, Some(50000L), rules, accountsForKeyShift = true)
    assert(stateWatermarks(defaultRules) === ((Some(40000L), Some(50000L))))
    assert(stateWatermarks(defaultRules.copy(evictByOppositeKey = false)) ===
      ((Some(50000L), Some(50000L))))
  }
}
