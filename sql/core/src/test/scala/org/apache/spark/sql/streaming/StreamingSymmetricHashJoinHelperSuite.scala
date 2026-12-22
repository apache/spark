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

import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, Literal}
import org.apache.spark.sql.catalyst.plans.logical.EventTimeWatermark
import org.apache.spark.sql.execution.LocalTableScanExec
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinHelper
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinHelper.{JoinConditionSplitPredicates, JoinStateKeyWatermarkPredicate, LeftSide}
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
        Some(20000L), Some(10000L), false, readWindowEnd = true)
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
}
