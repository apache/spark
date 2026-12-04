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

import org.apache.spark.sql.catalyst.analysis.JoinEvictionRules
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, AttributeSet, Cast, Expression, Literal, TimestampAddInterval}
import org.apache.spark.sql.catalyst.plans.logical.EventTimeWatermark
import org.apache.spark.sql.execution.LocalTableScanExec
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinHelper
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinHelper.{JoinConditionSplitPredicates, JoinStateKeyWatermarkPredicate, JoinStateOrder, JoinStateValueWatermarkPredicate}
import org.apache.spark.sql.execution.streaming.state.StreamingJoinOperatorProperties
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

  private val defaultRules =
    JoinEvictionRules(legacyMode = false, evictByBoundedColumn = true, inexactTermsAsExact = false)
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

  test("previous value watermark of an input evicted by its event time covers the whole input") {
    val watermark = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 0L).build()
    val leftTime = AttributeReference("leftTime", TimestampType, metadata = watermark)()
    val expiry = AttributeReference("expiry", TimestampType)()
    val rightTime = AttributeReference("rightTime", TimestampType, metadata = watermark)()
    // The cutoff on leftTime is above the late watermark, but the cutoff from expiry is not.
    val condition = leftTime > TimestampAddInterval(rightTime, Literal(Duration.ofSeconds(10))) &&
      rightTime <= expiry
    val predicates = StreamingSymmetricHashJoinHelper.getStateWatermarkPredicates(
      Seq(leftTime, expiry), Seq(rightTime), Nil, Nil, Some(condition), Some(200000L),
      Some(100000L), defaultRules)
    val predicate = predicates.left.get.asInstanceOf[JoinStateValueWatermarkPredicate]
    assert(predicate.expr.references === AttributeSet(leftTime))
    assert(predicate.prevStateWatermark === Some(99999L))
  }

  test("value predicate bounds its column only when the default mode picks the column") {
    val watermark = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 0L).build()
    val leftTime = AttributeReference("leftTime", TimestampType, metadata = watermark)()
    val expiry = AttributeReference("expiry", TimestampType)()
    val leftDate = AttributeReference("leftDate", DateType)()
    val rightTime = AttributeReference("rightTime", TimestampType, metadata = watermark)()
    def predicate(condition: Expression, legacyMode: Boolean): JoinStateValueWatermarkPredicate =
      StreamingSymmetricHashJoinHelper.getStateWatermarkPredicates(
        Seq(leftTime, expiry, leftDate), Seq(rightTime), Nil, Nil, Some(condition),
        Some(200000L), Some(100000L), rules(legacyMode))
        .left.get.asInstanceOf[JoinStateValueWatermarkPredicate]
    assert(predicate(rightTime <= expiry, legacyMode = false).conditionBoundsColumn)
    assert(!predicate(rightTime <= expiry, legacyMode = true).conditionBoundsColumn)
    // The condition bounds only leftDate, so the input falls back to its event time and keeps the
    // scan start solved over the whole input.
    val p = predicate(Cast(leftDate, TimestampType, Some("UTC")) >= rightTime, legacyMode = false)
    assert(p.expr.references === AttributeSet(leftTime))
    assert(!p.conditionBoundsColumn)
    assert(p.prevStateWatermark === Some(99999L))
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
        defaultRules.copy(evictByBoundedColumn = false))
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
    // Earlier versions record no order, and only the ordinals tell two orders apart.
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
        Some(20000L), Some(10000L), false, inexactTermsAsExact = false,
        seesThroughUnixTimeFunctions = false)
      val expectedPrevious =
        if (watermarkColumn == WatermarkColumn.JoinKey) Some(10000L) else None
      assert(predicates.left.exists {
        case JoinStateKeyWatermarkPredicate(_, 20000L, previous) => previous == expectedPrevious
        case _ => false
      })
    }
  }
}
