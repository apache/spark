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

import org.apache.spark.sql.catalyst.analysis.{JoinEvictionRules, JoinStateEviction, StreamingJoinHelper}
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, AttributeSet, Cast, EvalMode, Expression, Literal, TimestampAddInterval}
import org.apache.spark.sql.catalyst.plans.logical.EventTimeWatermark
import org.apache.spark.sql.execution.LocalTableScanExec
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinHelper
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinHelper.{JoinConditionSplitPredicates, JoinStateKeyWatermarkPredicate, JoinStateOrder, JoinStateValueWatermarkPredicate, JoinStateWatermarkPredicate}
import org.apache.spark.sql.execution.streaming.state.StreamingJoinOperatorProperties
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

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
    evictByCast = true, inexactTermsAsExact = false, seesThroughUnixTimeFunctions = true,
    wholeInputFallback = false)
  // The rules that a checkpoint of an earlier version restores.
  private val restoredRules = defaultRules.copy(evictByBoundedColumn = false, evictByCast = false,
    wholeInputFallback = true)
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

  test("a checkpoint without the join output watermark check keeps only a pick of the event " +
      "time") {
    val watermark = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 0L).build()
    val leftTime = AttributeReference("leftTime", TimestampType, metadata = watermark)()
    val expiry = AttributeReference("expiry", TimestampType)()
    val rightTime = AttributeReference("rightTime", TimestampType, metadata = watermark)()
    def predicate(condition: Expression): JoinStateValueWatermarkPredicate =
      StreamingSymmetricHashJoinHelper.getStateWatermarkPredicates(
        Seq(leftTime, expiry), Seq(rightTime), Nil, Nil, Some(condition), Some(200000L), None,
        restoredRules)
        .left.get.asInstanceOf[JoinStateValueWatermarkPredicate]
    // The event time keeps its own cutoff, above the one from expiry.
    val bothBounded = predicate(
      leftTime > TimestampAddInterval(rightTime, Literal(Duration.ofSeconds(10))) &&
        rightTime <= expiry)
    assert(bothBounded.expr.references === AttributeSet(leftTime))
    assert(bothBounded.stateWatermark === 210000L)
    assert(bothBounded.conditionBoundsColumn)
    // Only expiry is bounded, so the event time takes the cutoff solved over the whole input.
    val expiryBounded = predicate(rightTime >= leftTime && rightTime <= expiry)
    assert(expiryBounded.expr.references === AttributeSet(leftTime))
    assert(expiryBounded.stateWatermark === 199999L)
    assert(!expiryBounded.conditionBoundsColumn)
  }

  // GUARD: the state order that state format version 4 records for each shape, under the rules of
  // earlier versions and under the current default rules. A checkpoint stores its state in this
  // order and fails to restart when a query orders it otherwise, so a change to this table means
  // that the rule changed. A change under the legacy rules, or for a query that an existing
  // checkpoint restores, breaks that checkpoint: it must ship with a legacy conf that the offset
  // log records, so that restored checkpoints keep their order (rule R2). Only the default column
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
      ByCast(2, "date", None, Some("UTC"))("leftDate"),
      ByCast(2, "string", Some("LEGACY"), Some("UTC"))("leftEnd"),
      ByCast(2, "bigint", None, None)("expirySec"), Unordered)
    for (left <- orders; right <- orders) {
      val properties = StreamingJoinOperatorProperties(true, Some(left), Some(right))
      assert(StreamingJoinOperatorProperties.fromJson(properties.json) === properties)
    }
    // `==`: the expression DSL gives strings another `===`.
    assert(StreamingJoinOperatorProperties(true, Some(ByColumn(2)("expiry"))).json ==
      """{"useVirtualColumnFamilies":true,""" +
        """"leftStateOrder":{"by":"column","ordinal":2,"name":"expiry"}}""")
    // Earlier versions record no order, and only the ordinals tell two orders apart.
    assert(StreamingJoinOperatorProperties.fromJson("""{"useVirtualColumnFamilies":true}""") ===
      StreamingJoinOperatorProperties(true))
    assert(ByColumn(2)("expiry") === ByColumn(2)("deadline"))
    assert(ByColumn(2)("expiry") !== ByEventTime(2)("expiry"))
    assert(StreamingJoinOperatorProperties(true,
        Some(ByCast(2, "string", Some("LEGACY"), Some("UTC"))("leftEnd"))).json ==
      """{"useVirtualColumnFamilies":true,"leftStateOrder":{"by":"cast","ordinal":2,""" +
        """"fromType":"string","evalMode":"LEGACY","timeZone":"UTC","name":"leftEnd"}}""")
    // A cast differs from its column, and in its time zone or eval mode.
    assert(ByCast(2, "date", None, Some("UTC"))("leftDate") !== ByColumn(2)("leftDate"))
    assert(ByCast(2, "date", None, Some("UTC"))("leftDate") !==
      ByCast(2, "date", None, Some("America/Los_Angeles"))("leftDate"))
    assert(ByCast(2, "string", Some("LEGACY"), None)("leftEnd") !==
      ByCast(2, "string", Some("TRY"), None)("leftEnd"))
    // An order of a later version never equals one of this version.
    val later = StreamingJoinOperatorProperties.fromJson("""{"useVirtualColumnFamilies":true,""" +
      """"leftStateOrder":{"by":"expression","ordinal":2}}""")
    assert(later.leftStateOrder.get.isInstanceOf[Unrecognized])
    assert(!orders.contains(later.leftStateOrder.get))
  }

  test("the state order of an input evicted by a cast records what its value depends on") {
    import JoinStateOrder._
    val watermark = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 0L).build()
    val leftTime = AttributeReference("leftTime", TimestampType, metadata = watermark)()
    def order(source: AttributeReference, mode: EvalMode.Value): JoinStateOrder = {
      val cast = Cast(source, TimestampType, Some("UTC"), mode)
      JoinStateOrder(JoinStateEviction.ByValue(source, conditionBoundsColumn = true, Some(cast)),
        Seq(leftTime, source), Nil)
    }
    // The zone, for a cast whose value depends on it, and the eval mode, for a cast that can fail
    // in some mode.
    Seq(
      (DateType, EvalMode.ANSI) -> ByCast(1, "date", None, Some("UTC"))("s"),
      (TimestampNTZType, EvalMode.ANSI) -> ByCast(1, "timestamp_ntz", None, Some("UTC"))("s"),
      (StringType, EvalMode.LEGACY) -> ByCast(1, "string", Some("LEGACY"), Some("UTC"))("s"),
      (DoubleType, EvalMode.LEGACY) -> ByCast(1, "double", Some("LEGACY"), None)("s"),
      (LongType, EvalMode.ANSI) -> ByCast(1, "bigint", None, None)("s")).foreach {
      case ((dataType, mode), expected) =>
        assert(order(AttributeReference("s", dataType)(), mode) === expected)
    }
  }

  test("a cast that can fail in ANSI mode is not evaluated by eviction") {
    val watermark = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 0L).build()
    val leftTime = AttributeReference("leftTime", TimestampType, metadata = watermark)()
    val leftEnd = AttributeReference("leftEnd", StringType)()
    val rightTime = AttributeReference("rightTime", TimestampType, metadata = watermark)()
    def predicate(mode: EvalMode.Value): Option[JoinStateWatermarkPredicate] =
      StreamingSymmetricHashJoinHelper.getStateWatermarkPredicates(
        Seq(leftTime, leftEnd), Seq(rightTime), Nil, Nil,
        Some(rightTime >= leftTime && rightTime <= Cast(leftEnd, TimestampType, Some("UTC"), mode)),
        Some(200000L), Some(100000L), defaultRules).left
    assert(predicate(EvalMode.ANSI).forall(!_.expr.references.contains(leftEnd)))
    assert(predicate(EvalMode.LEGACY).exists(_.expr.references === AttributeSet(leftEnd)))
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
}
