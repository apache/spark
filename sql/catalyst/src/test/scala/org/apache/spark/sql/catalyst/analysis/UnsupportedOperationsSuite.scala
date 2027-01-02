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

import java.time.{Duration, Period}
import java.util.Locale

import scala.jdk.CollectionConverters._

import org.apache.logging.log4j.Level

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.encoders.ExpressionEncoder
import org.apache.spark.sql.catalyst.expressions.{Alias, ArrayMax, Attribute, AttributeReference, CaseWhen, Cast, Coalesce, CreateArray, CreateNamedStruct, Explode, Expression, GetArrayItem, GetMapValue, GetStructField, Greatest, Inline, Least, Literal, MonotonicallyIncreasingID, NamedExpression, Subtract, TimestampAdd, TimestampAddInterval, TimestampAddYMInterval, UnixMicros, UnixSeconds}
import org.apache.spark.sql.catalyst.expressions.aggregate.Count
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.streaming.InternalOutputModes._
import org.apache.spark.sql.catalyst.util.DateTimeConstants.MICROS_PER_SECOND
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.{GroupStateTimeout, OutputMode, StatefulProcessor, TimeMode, TimerValues}
import org.apache.spark.sql.types.{ArrayType, DayTimeIntervalType, DoubleType, IntegerType, LongType, MapType, Metadata, MetadataBuilder, StringType, StructType, TimestampType}
import org.apache.spark.unsafe.types.CalendarInterval

/** A dummy command for testing unsupported operations. */
case class DummyCommand() extends LeafCommand

class UnsupportedOperationsSuite extends SparkFunSuite with SQLHelper {

  val attribute = AttributeReference("a", IntegerType, nullable = true)()
  val watermarkMetadata = new MetadataBuilder()
    .withMetadata(attribute.metadata)
    .putLong(EventTimeWatermark.delayKey, 1000L)
    .build()
  val attributeWithWatermark = attribute.withMetadata(watermarkMetadata)
  val batchRelation = LocalRelation(attribute)
  val streamRelation = new TestStreamingRelation(attribute)
  // A stream whose output has the watermark, which the stream-stream join check reads.
  val streamRelationWithWatermark = new TestStreamingRelation(attributeWithWatermark)

  /*
    =======================================================================================
                                     BATCH QUERIES
    =======================================================================================
   */

  assertSupportedInBatchPlan("local relation", batchRelation)

  assertNotSupportedInBatchPlan(
    "streaming source",
    streamRelation,
    Seq("with streaming source", "start"))

  assertNotSupportedInBatchPlan(
    "select on streaming source",
    streamRelation.select($"`count(*)`"),
    Seq("with streaming source", "start"))

  private val emptyTableSpec = TableSpec(
    properties = Map.empty,
    provider = None,
    options = Map.empty,
    location = None,
    comment = None,
    collation = None,
    serde = None,
    external = false)

  assertSupportedInBatchPlan(
    "streaming table definition with streaming source",
    CreateStreamingTableAsSelect(
      name = batchRelation,
      columns = Nil,
      partitioning = Nil,
      tableSpec = emptyTableSpec,
      query = streamRelation,
      originalText = "",
      ifNotExists = false))

  assertSupportedInBatchPlan(
    "flow definition with streaming source",
    CreateFlowCommand(batchRelation, streamRelation, comment = None))

  assertSupportedInBatchPlan(
    "AUTO CDC streaming table definition with streaming source",
    CreateStreamingTableAutoCdc(
      name = batchRelation,
      columns = Nil,
      partitioning = Nil,
      tableSpec = emptyTableSpec,
      ifNotExists = false,
      source = streamRelation,
      keys = Nil,
      deleteCondition = None,
      sequenceByExpr = attribute,
      includeColumns = None,
      excludeColumns = None,
      storedAsScdType = 1,
      trackHistoryColumns = None,
      trackHistoryExceptColumns = None,
      ignoreNullUpdates = false,
      ignoreNullUpdatesColumns = None,
      ignoreNullUpdatesExceptColumns = None))

  /*
    =======================================================================================
                                     STREAMING QUERIES
    =======================================================================================
   */

  // Batch plan in streaming query
  testError(
    "streaming plan - no streaming source",
    Seq("without streaming source", "start")) {
    UnsupportedOperationChecker.checkForStreaming(batchRelation.select($"`count(*)`"), Append)
  }

  // Commands
  assertNotSupportedInStreamingPlan(
    "commmands",
    DummyCommand(),
    outputMode = Append,
    expectedMsgs = "commands" :: Nil)

  // Aggregation: Multiple streaming aggregations not supported
  def aggExprs(name: String): Seq[NamedExpression] = Seq(Count("*").as(name))

  assertSupportedInStreamingPlan(
    "aggregate - multiple batch aggregations",
    Aggregate(Nil, aggExprs("c"), Aggregate(Nil, aggExprs("d"), batchRelation)),
    Append)

  assertSupportedInStreamingPlan(
    "aggregate - multiple aggregations but only one streaming aggregation",
    Aggregate(Nil, aggExprs("c"), batchRelation).join(
      Aggregate(Nil, aggExprs("d"), streamRelation), joinType = Inner),
    Update)

  assertSupportedInStreamingPlan(
    "aggregate - streaming aggregations in update mode",
    Aggregate(Nil, aggExprs("d"), streamRelation),
    outputMode = Update)

  assertSupportedInStreamingPlan(
    "aggregate - streaming aggregations in complete mode",
    Aggregate(Nil, aggExprs("d"), streamRelation),
    outputMode = Complete)

  assertSupportedInStreamingPlan(
    "aggregate - streaming aggregations with watermark in append mode",
    Aggregate(Seq(attributeWithWatermark), aggExprs("d"), streamRelation),
    outputMode = Append)

  assertOutputModeNotSupportedInStreamingPlan(
    "aggregate - streaming aggregations without watermark in append mode",
    Aggregate(Nil, aggExprs("d"), streamRelation),
    Append,
    "streaming aggregations without watermark")

  // Aggregation: Distinct aggregates not supported on streaming relation
  val distinctAggExprs = Seq(Count("*").toAggregateExpression(isDistinct = true).as("c"))
  assertSupportedInStreamingPlan(
    "distinct aggregate - aggregate on batch relation",
    Aggregate(Nil, distinctAggExprs, batchRelation),
    outputMode = Append)

  assertNotSupportedInStreamingPlan(
    "distinct aggregate - aggregate on streaming relation",
    Aggregate(Nil, distinctAggExprs, streamRelation),
    outputMode = Complete,
    expectedMsgs = Seq("distinct aggregation"))

  val att = new AttributeReference(name = "a", dataType = LongType)()
  // FlatMapGroupsWithState: Both function modes equivalent and supported in batch.
  for (funcMode <- Seq(Append, Update)) {
    assertSupportedInBatchPlan(
      s"flatMapGroupsWithState - flatMapGroupsWithState($funcMode) on batch relation",
      TestFlatMapGroupsWithState(
        null, att, att, Seq(att), Seq(att), att, null, funcMode, isMapGroupsWithState = false, null,
        batchRelation))

    assertSupportedInBatchPlan(
      s"flatMapGroupsWithState - multiple flatMapGroupsWithState($funcMode)s on batch relation",
      TestFlatMapGroupsWithState(
        null, att, att, Seq(att), Seq(att), att, null, funcMode, isMapGroupsWithState = false, null,
        TestFlatMapGroupsWithState(
          null, att, att, Seq(att), Seq(att), att, null, funcMode, isMapGroupsWithState = false,
          null, batchRelation)))
  }

  // FlatMapGroupsWithState(Update) in streaming without aggregation
  assertSupportedInStreamingPlan(
    "flatMapGroupsWithState - flatMapGroupsWithState(Update) " +
      "on streaming relation without aggregation in update mode",
    TestFlatMapGroupsWithState(
      null, att, att, Seq(att), Seq(att), att, null, Update, isMapGroupsWithState = false, null,
      streamRelation),
    outputMode = Update)

  assertNotSupportedInStreamingPlan(
    "flatMapGroupsWithState - flatMapGroupsWithState(Update) " +
      "on streaming relation without aggregation in append mode",
    TestFlatMapGroupsWithState(
      null, att, att, Seq(att), Seq(att), att, null, Update, isMapGroupsWithState = false, null,
      streamRelation),
    outputMode = Append,
    expectedMsgs = Seq("flatMapGroupsWithState in update mode", "Append"))

  assertNotSupportedInStreamingPlan(
    "flatMapGroupsWithState - flatMapGroupsWithState(Update) " +
      "on streaming relation without aggregation in complete mode",
    TestFlatMapGroupsWithState(
      null, att, att, Seq(att), Seq(att), att, null, Update, isMapGroupsWithState = false, null,
      streamRelation),
    outputMode = Complete,
    // Disallowed by the aggregation check but let's still keep this test in case it's broken in
    // future.
    expectedMsgs = Seq("Complete"))

  // FlatMapGroupsWithState(Update) in streaming with aggregation
  for (outputMode <- Seq(Append, Update, Complete)) {
    assertNotSupportedInStreamingPlan(
      "flatMapGroupsWithState - flatMapGroupsWithState(Update) on streaming relation " +
        s"with aggregation in $outputMode mode",
      TestFlatMapGroupsWithState(
        null, att, att, Seq(att), Seq(att), att, null, Update, isMapGroupsWithState = false, null,
        Aggregate(Seq(attributeWithWatermark), aggExprs("c"), streamRelation)),
      outputMode = outputMode,
      expectedMsgs = Seq("flatMapGroupsWithState in update mode", "with aggregation"))
  }

  // FlatMapGroupsWithState(Append) in streaming without aggregation
  assertSupportedInStreamingPlan(
    "flatMapGroupsWithState - flatMapGroupsWithState(Append) " +
      "on streaming relation without aggregation in append mode",
    TestFlatMapGroupsWithState(
      null, att, att, Seq(att), Seq(att), att, null, Append, isMapGroupsWithState = false, null,
      streamRelation),
    outputMode = Append)

  assertNotSupportedInStreamingPlan(
    "flatMapGroupsWithState - flatMapGroupsWithState(Append) " +
      "on streaming relation without aggregation in update mode",
    TestFlatMapGroupsWithState(
      null, att, att, Seq(att), Seq(att), att, null, Append, isMapGroupsWithState = false, null,
      streamRelation),
    outputMode = Update,
    expectedMsgs = Seq("flatMapGroupsWithState in append mode", "update"))

  // FlatMapGroupsWithState(Append) in streaming with aggregation
  for (outputMode <- Seq(Append, Update, Complete)) {
    assertSupportedInStreamingPlan(
      "flatMapGroupsWithState - flatMapGroupsWithState(Append) " +
        s"on streaming relation before aggregation in $outputMode mode",
      Aggregate(
        Seq(attributeWithWatermark),
        aggExprs("c"),
        TestFlatMapGroupsWithState(
          null, att, att, Seq(att), Seq(att), att, null, Append, isMapGroupsWithState = false, null,
          streamRelation)),
      outputMode = outputMode)
  }

  assertNotSupportedInStreamingPlan(
    "flatMapGroupsWithState - " +
      "flatMapGroupsWithState(Update) on streaming relation in complete mode",
    TestFlatMapGroupsWithState(
      null, att, att, Seq(att), Seq(att), att, null, Append, isMapGroupsWithState = false, null,
      streamRelation),
    outputMode = Complete,
    // Disallowed by the aggregation check but let's still keep this test in case it's broken in
    // future.
    expectedMsgs = Seq("Complete"))

  // FlatMapGroupsWithState inside batch relation should always be allowed
  for (funcMode <- Seq(Append, Update)) {
    for (outputMode <- Seq(Append, Update)) { // Complete is not supported without aggregation
      assertSupportedInStreamingPlan(
        s"flatMapGroupsWithState - flatMapGroupsWithState($funcMode) on batch relation inside " +
          s"streaming relation in $outputMode output mode",
        TestFlatMapGroupsWithState(
          null, att, att, Seq(att), Seq(att), att, null, funcMode, isMapGroupsWithState = false,
          null, batchRelation),
        outputMode = outputMode
      )
    }
  }

  // multiple FlatMapGroupsWithStates
  assertSupportedInStreamingPlan(
    "flatMapGroupsWithState - multiple flatMapGroupsWithStates on streaming relation and all are " +
      "in append mode",
    TestFlatMapGroupsWithState(null, att, att, Seq(att), Seq(att), att, null, Append,
      isMapGroupsWithState = false, null,
      TestFlatMapGroupsWithState(null, att, att, Seq(att), Seq(att), att, null, Append,
        isMapGroupsWithState = false, null, streamRelation)),
    outputMode = Append)

  assertNotSupportedInStreamingPlan(
    "flatMapGroupsWithState -  multiple flatMapGroupsWithStates on s streaming relation but some" +
      " are not in append mode",
    TestFlatMapGroupsWithState(
      null, att, att, Seq(att), Seq(att), att, null, Update, isMapGroupsWithState = false, null,
      TestFlatMapGroupsWithState(
        null, att, att, Seq(att), Seq(att), att, null, Append, isMapGroupsWithState = false, null,
        streamRelation)),
    outputMode = Append,
    expectedMsgs = Seq("multiple flatMapGroupsWithState", "append"))

  // mapGroupsWithState
  assertNotSupportedInStreamingPlan(
    "mapGroupsWithState - mapGroupsWithState " +
      "on streaming relation without aggregation in append mode",
    TestFlatMapGroupsWithState(
      null, att, att, Seq(att), Seq(att), att, null, Update, isMapGroupsWithState = true, null,
      streamRelation),
    outputMode = Append,
    // Disallowed by the aggregation check but let's still keep this test in case it's broken in
    // future.
    expectedMsgs = Seq("mapGroupsWithState", "append"))

  assertNotSupportedInStreamingPlan(
    "mapGroupsWithState - mapGroupsWithState " +
      "on streaming relation without aggregation in complete mode",
    TestFlatMapGroupsWithState(
      null, att, att, Seq(att), Seq(att), att, null, Update, isMapGroupsWithState = true, null,
      streamRelation),
    outputMode = Complete,
    // Disallowed by the aggregation check but let's still keep this test in case it's broken in
    // future.
    expectedMsgs = Seq("Complete"))

  // multiple mapGroupsWithStates
  assertNotSupportedInStreamingPlan(
    "mapGroupsWithState - multiple mapGroupsWithStates on streaming relation and all are " +
      "in append mode",
    TestFlatMapGroupsWithState(
      null, att, att, Seq(att), Seq(att), att, null, Update, isMapGroupsWithState = true, null,
      TestFlatMapGroupsWithState(
        null, att, att, Seq(att), Seq(att), att, null, Update, isMapGroupsWithState = true, null,
        streamRelation)),
    outputMode = Append,
    expectedMsgs = Seq("multiple mapGroupsWithStates"))

  // mixing mapGroupsWithStates and flatMapGroupsWithStates
  assertNotSupportedInStreamingPlan(
    "mapGroupsWithState - " +
      "mixing mapGroupsWithStates and flatMapGroupsWithStates on streaming relation",
    TestFlatMapGroupsWithState(
      null, att, att, Seq(att), Seq(att), att, null, Update, isMapGroupsWithState = true, null,
      TestFlatMapGroupsWithState(
        null, att, att, Seq(att), Seq(att), att, null, Update, isMapGroupsWithState = false, null,
        streamRelation)
      ),
    outputMode = Append,
    expectedMsgs = Seq("Mixing mapGroupsWithStates and flatMapGroupsWithStates"))

  // mapGroupsWithState with event time timeout + watermark
  assertNotSupportedInStreamingPlan(
    "mapGroupsWithState - mapGroupsWithState with event time timeout without watermark",
    TestFlatMapGroupsWithState(
      null, att, att, Seq(att), Seq(att), att, null, Update, isMapGroupsWithState = true,
      EventTimeTimeout, streamRelation),
    outputMode = Update,
    expectedMsgs = Seq("watermark"))

  assertSupportedInStreamingPlan(
    "mapGroupsWithState - mapGroupsWithState with event time timeout with watermark",
    TestFlatMapGroupsWithState(
      null, att, att, Seq(att), Seq(att), att, null, Update, isMapGroupsWithState = true,
      EventTimeTimeout, new TestStreamingRelation(attributeWithWatermark)),
    outputMode = Update)

  // Deduplicate
  assertSupportedInStreamingPlan(
    "Deduplicate - Deduplicate on streaming relation before aggregation - append",
    Aggregate(
      Seq(attributeWithWatermark),
      aggExprs("c"),
      Deduplicate(Seq(att), streamRelation)),
    outputMode = Append)

  assertSupportedInStreamingPlan(
    "Deduplicate - Deduplicate on batch relation inside a streaming query",
    Deduplicate(Seq(att), batchRelation),
    outputMode = Append
  )

  def asOfJoin(left: LogicalPlan, right: LogicalPlan): AsOfJoin = {
    AsOfJoin(
      left,
      right,
      left.output.head >= right.output.head,
      condition = None,
      joinType = Inner,
      tolerance = None,
      direction = Backward,
      leftSortExprs = Seq(left.output.head),
      rightSortExprs = Seq(right.output.head),
      orderExpression = Some(left.output.head - right.output.head))
  }

  assertSupportedInStreamingPlan(
    "ASOF join with stream-static relations",
    asOfJoin(streamRelation, batchRelation),
    outputMode = Append)

  assertNotSupportedInStreamingPlan(
    "ASOF join with static-stream relations",
    asOfJoin(batchRelation, streamRelation),
    outputMode = Append,
    expectedMsgs = Seq("ASOF join", "streaming DataFrame/Dataset on the right"))

  assertNotSupportedInStreamingPlan(
    "ASOF join with stream-stream relations",
    asOfJoin(streamRelation, streamRelation),
    outputMode = Append,
    expectedMsgs = Seq("ASOF join", "streaming DataFrame/Dataset on the right"))

  // Inner joins: Multiple stream-stream joins supported only in append mode
  testBinaryOperationInStreamingPlan(
    "single inner join in append mode",
    _.join(_, joinType = Inner),
    outputMode = Append)

  testBinaryOperationInStreamingPlan(
    "multiple inner joins in append mode",
    (x: LogicalPlan, y: LogicalPlan) => {
      x.join(y, joinType = Inner).join(streamRelation, joinType = Inner)
    },
    outputMode = Append)

  testBinaryOperationInStreamingPlan(
    "inner join in update mode",
    _.join(_, joinType = Inner),
    outputMode = Update)

  // Full outer joins: stream-batch/batch-stream join are not allowed,
  // and stream-stream join is allowed 'conditionally' - see below check
  testBinaryOperationInStreamingPlan(
    "FullOuter join",
    _.join(_, joinType = FullOuter),
    streamStreamSupported = false,
    batchStreamSupported = false,
    streamBatchSupported = false,
    expectedMsg = "FullOuter join")

  // Left outer, left semi, left anti join: *-stream not allowed
  Seq((LeftOuter, "LeftOuter join"), (LeftSemi, "LeftSemi join"), (LeftAnti, "LeftAnti join"))
    .foreach { case (joinType, name) =>
      testBinaryOperationInStreamingPlan(
        name,
        _.join(_, joinType = joinType),
        batchStreamSupported = false,
        streamStreamSupported = false,
        expectedMsg = name)
    }

  // Right outer joins: stream-* not allowed
  testBinaryOperationInStreamingPlan(
    "RightOuter join",
    _.join(_, joinType = RightOuter),
    streamBatchSupported = false,
    streamStreamSupported = false,
    expectedMsg = "RightOuter join")

  // Left outer, right outer, full outer joins: Update mode not allowed
  Seq(LeftOuter, RightOuter, FullOuter).foreach { joinType =>
    assertNotSupportedInStreamingPlan(
      s"$joinType join with stream-stream relations and update mode",
      streamRelation.join(streamRelation, joinType = joinType,
        condition = Some(attribute === attribute)),
      OutputMode.Update(),
      Seq("is not supported in Update output mode"))
  }

  // LeftSemi join: Update mode allowed (equivalent to Append mode for non-outer joins)
  assertSupportedInStreamingPlan(
    s"LeftSemi join with stream-stream relations and update mode",
    streamRelation.join(streamRelationWithWatermark, joinType = LeftSemi,
      condition = Some(attribute === attributeWithWatermark)),
    OutputMode.Update())

  // Complete mode not allowed for stream-stream joins. The error message also indicates
  // which output modes are actually supported for the given join type.
  Seq(
    (Inner, "only in Append and Update output modes"),
    (LeftSemi, "only in Append and Update output modes"),
    (LeftOuter, "only in Append output mode"),
    (RightOuter, "only in Append output mode"),
    (FullOuter, "only in Append output mode")
  ).foreach { case (joinType, allowedModesMsg) =>
    assertNotSupportedInStreamingPlan(
      s"$joinType join with stream-stream relations and complete mode",
      Aggregate(Nil, aggExprs("d"), streamRelation.join(streamRelation, joinType = joinType,
        condition = Some(attributeWithWatermark === attribute))),
      OutputMode.Complete(),
      Seq("is not supported in Complete output mode", allowedModesMsg))
  }

  // Left outer, right outer, full outer, left semi joins
  Seq(LeftOuter, RightOuter, FullOuter, LeftSemi).foreach { joinType =>
    // Stream-stream allowed with join on watermark attribute if the watermark is on the right
    // input of a left outer or left semi join, or on the left input of a right outer join.
    Seq(
      ("left", attributeWithWatermark === attribute, joinType == RightOuter),
      ("right", attribute === attributeWithWatermark, joinType == LeftOuter || joinType == LeftSemi)
    ).foreach { case (side, condition, supported) =>
      val name = s"$joinType join with stream-stream relations and join on attribute with " +
        s"$side watermark"
      val (left, right) = if (side == "left") {
        (streamRelationWithWatermark, streamRelation)
      } else {
        (streamRelation, streamRelationWithWatermark)
      }
      val plan = left.join(right, joinType = joinType, condition = Some(condition))
      if (supported) {
        assertSupportedInStreamingPlan(name, plan, OutputMode.Append())
      } else {
        // The rejected input is the one whose key has the watermark.
        val otherSide = if (side == "left") "right" else "left"
        assertNotSupportedInStreamingPlan(name, plan, OutputMode.Append(),
          Seq(s"without a watermark on the $otherSide input that bounds the state of the " +
            s"$side input"))
      }
      assertSupportedInStreamingPlan(s"$name, restored from a checkpoint of an earlier version",
        plan, OutputMode.Append(),
        SQLConf.STREAMING_JOIN_LEGACY_ACCEPT_UNSAFE_WATERMARK_DIRECTION.key -> "true")
    }
    assertSupportedInStreamingPlan(
      s"$joinType join with stream-stream relations and join on attribute with both watermarks",
      streamRelationWithWatermark.join(streamRelationWithWatermark, joinType = joinType,
        condition = Some(attributeWithWatermark === attributeWithWatermark)),
      OutputMode.Append())
    assertNotSupportedInStreamingPlan(
      s"$joinType join with stream-stream relations and join on non-watermarked attribute",
      streamRelation.join(streamRelation, joinType = joinType,
        condition = Some(attribute === attribute)),
      OutputMode.Append(),
      Seq("without a watermark in the join keys"))

    val timeWithWatermark =
      AttributeReference("b", IntegerType)().withMetadata(watermarkMetadata)
    val relationWithWatermark = new TestStreamingRelation(timeWithWatermark)
    val (leftRelation, rightRelation) =
      if (joinType == RightOuter) {
        (relationWithWatermark, streamRelation)
      } else {
        (streamRelation, relationWithWatermark)
      }

    // stream-stream allowed with range condition yielding state value watermark
    val rangeJoin = leftRelation.join(rightRelation, joinType = joinType,
      condition = Some(attribute > timeWithWatermark + 10))
    if (joinType == FullOuter) {
      // The left input has no watermark to bound the right input's state.
      assertNotSupportedInStreamingPlan(
        s"$joinType join with stream-stream relations and state value watermark on one side",
        rangeJoin, OutputMode.Append(), Seq("without a watermark on the left input",
          "The left input has no watermark", "the join never evicts the right input's state"),
        condition = "STREAM_STREAM_JOIN_WATERMARK_DOES_NOT_BOUND_STATE." +
          "OTHER_INPUT_WITHOUT_WATERMARK")
    } else {
      assertSupportedInStreamingPlan(
        s"$joinType join with stream-stream relations and state value watermark",
        rangeJoin, OutputMode.Append())
    }

    // stream-stream not allowed with insufficient range condition
    assertNotSupportedInStreamingPlan(
      s"$joinType join with stream-stream relations and state value watermark",
      leftRelation.join(rightRelation, joinType = joinType,
        condition = Some(attribute < timeWithWatermark + 10)),
      OutputMode.Append(),
      Seq("is not supported without a watermark in the join keys, or a watermark on " +
        "the nullable side and an appropriate range condition"))

    // A range condition bounds state only if it can be rearranged to `attribute > watermark + c`.
    // The check at query start runs before the confs of a checkpoint are restored, so it takes
    // every conjunct, as earlier versions do. An outer join fails at its first batch when the
    // restored confs leave such an input, with its own watermark and unmatched rows that the join
    // emits, without eviction; a left semi join keeps that input's state.
    // A full outer join is rejected whatever its range condition, as its left input has no
    // watermark (SPARK-61987).
    def assertSupportedUnlessFullOuter(name: String, plan: LogicalPlan): Unit =
      if (joinType == FullOuter) {
        assertNotSupportedInStreamingPlan(name, plan, OutputMode.Append(),
          Seq("without a watermark on the left input"),
          condition = "STREAM_STREAM_JOIN_WATERMARK_DOES_NOT_BOUND_STATE." +
            "OTHER_INPUT_WITHOUT_WATERMARK")
      } else {
        assertSupportedInStreamingPlan(name, plan, OutputMode.Append())
      }
    assertSupportedUnlessFullOuter(
      s"$joinType join with stream-stream relations and an extra constant-only bound",
      leftRelation.join(rightRelation, joinType = joinType,
        condition = Some(attribute > timeWithWatermark + 10 && attribute > 10)))
    Seq(
      "constant-only bound" -> (attribute > 10),
      "negative watermark term" -> (attribute + timeWithWatermark > 10)
    ).foreach { case (name, condition) =>
      assertSupportedUnlessFullOuter(s"$joinType join with stream-stream relations and $name",
        leftRelation.join(rightRelation, joinType = joinType, condition = Some(condition)))
    }
    // SPARK-62622: a range condition that repeats a column gives no state cutoff
    Seq(
      (attribute + attribute > timeWithWatermark + 10, "\"((a + a) > (b + 10))\"", "`a`"),
      (attribute > timeWithWatermark + timeWithWatermark, "\"(a > (b + b))\"", "`b`")
    ).foreach { case (comparison, comparisonSql, column) =>
      test(s"streaming plan - $joinType join with stream-stream relations and the range " +
          s"condition $comparisonSql: not supported") {
        checkError(
          exception = intercept[AnalysisException] {
            UnsupportedOperationChecker.checkForStreaming(
              wrapInStreaming(leftRelation.join(rightRelation, joinType = joinType,
                condition = Some(comparison))),
              OutputMode.Append())
          },
          condition = "STREAM_STREAM_JOIN_REPEATED_TIME_COLUMN",
          sqlState = "0A000",
          parameters = Map(
            "joinType" -> joinType.toString,
            "comparison" -> comparisonSql,
            "column" -> column))
      }
    }

    // SPARK-62622: writing each column once would not give a cutoff either, so the generic error
    assertNotSupportedInStreamingPlan(
      s"$joinType join with stream-stream relations and a range condition that repeats a " +
        "column and bounds it only from above",
      leftRelation.join(rightRelation, joinType = joinType,
        condition = Some(attribute + attribute < timeWithWatermark + 10)),
      OutputMode.Append(),
      Seq("is not supported without a watermark in the join keys"),
      condition = "_LEGACY_ERROR_TEMP_3102")

    // SPARK-62622: another comparison bounds the state, so a repeated one is no reason to reject
    val alsoRepeated = leftRelation.join(rightRelation, joinType = joinType,
      condition = Some(attribute > timeWithWatermark + 10 &&
        attribute + attribute > timeWithWatermark + 10))
    if (joinType == FullOuter) {
      // The left input has no watermark to bound the right input's state.
      assertNotSupportedInStreamingPlan(
        s"$joinType join with stream-stream relations and a range condition that also repeats " +
          "a column, with a watermark on one side",
        alsoRepeated, OutputMode.Append(), Seq("without a watermark on the left input"),
        condition = "STREAM_STREAM_JOIN_WATERMARK_DOES_NOT_BOUND_STATE." +
          "OTHER_INPUT_WITHOUT_WATERMARK")
    } else {
      assertSupportedInStreamingPlan(
        s"$joinType join with stream-stream relations and a range condition that also repeats " +
          "a column",
        alsoRepeated, OutputMode.Append())
    }

    // SPARK-62622: so does a watermark in the join keys
    val keyedAndRepeated = leftRelation.join(rightRelation, joinType = joinType,
      condition = Some(attribute === timeWithWatermark &&
        attribute + attribute > timeWithWatermark + 10))
    if (joinType == FullOuter) {
      // The left input has no watermark, so its later rows can match evicted right rows.
      assertNotSupportedInStreamingPlan(
        s"$joinType join with stream-stream relations, a watermark in the join keys and a " +
          "range condition that repeats a column, with a watermark on one side",
        keyedAndRepeated, OutputMode.Append(), Seq("without a watermark on the left input"),
        condition = "STREAM_STREAM_JOIN_WATERMARK_DOES_NOT_BOUND_STATE." +
          "OTHER_INPUT_WITHOUT_WATERMARK")
    } else {
      assertSupportedInStreamingPlan(
        s"$joinType join with stream-stream relations, a watermark in the join keys and a " +
          "range condition that repeats a column",
        keyedAndRepeated, OutputMode.Append())
    }
  }

  // SPARK-62622: cases of the repeated-column error that the loop above does not cover
  {
    val timeWithWatermark =
      AttributeReference("b", IntegerType)().withMetadata(watermarkMetadata)
    val relationWithWatermark = new TestStreamingRelation(timeWithWatermark)
    def check(join: LogicalPlan): AnalysisException = intercept[AnalysisException] {
      UnsupportedOperationChecker.checkForStreaming(wrapInStreaming(join), OutputMode.Append())
    }

    test("streaming plan - FullOuter join watermarked only on its left input, with a range " +
        "condition that repeats a column: not supported") {
      checkError(
        exception = check(relationWithWatermark.join(streamRelation, joinType = FullOuter,
          condition = Some(attribute + attribute > timeWithWatermark + 10))),
        condition = "STREAM_STREAM_JOIN_REPEATED_TIME_COLUMN",
        sqlState = "0A000",
        parameters = Map(
          "joinType" -> "FullOuter",
          "comparison" -> "\"((a + a) > (b + 10))\"",
          "column" -> "`a`"))
    }

    test("streaming plan - LeftOuter join with a range condition that repeats a column and " +
        "compares it with a column without a watermark: not supported") {
      val other = AttributeReference("c", IntegerType)()
      val e = check(streamRelation.join(TestStreamingRelation(Seq(timeWithWatermark, other)),
        joinType = LeftOuter, condition = Some(attribute + attribute > other + 10)))
      assert(e.getCondition == "_LEGACY_ERROR_TEMP_3102")
    }

    test("streaming plan - LeftOuter join with two range conditions that repeat a column: " +
        "not supported, naming the one that would give a cutoff") {
      checkError(
        exception = check(streamRelation.join(relationWithWatermark, joinType = LeftOuter,
          condition = Some(attribute + attribute < timeWithWatermark + 100 &&
            attribute + attribute > timeWithWatermark + 10))),
        condition = "STREAM_STREAM_JOIN_REPEATED_TIME_COLUMN",
        sqlState = "0A000",
        parameters = Map(
          "joinType" -> "LeftOuter",
          "comparison" -> "\"((a + a) > (b + 10))\"",
          "column" -> "`a`"))
    }

    // A literal that the solver cannot read under a cast keeps the generic error; reading it
    // must not fail the check with another error.
    Seq(Literal("10").cast(IntegerType), Literal(null).cast(IntegerType)).foreach { literal =>
      test(s"streaming plan - LeftOuter join with a range condition that repeats a column and " +
          s"adds ${literal.sql}: not supported") {
        val e = check(streamRelation.join(relationWithWatermark, joinType = LeftOuter,
          condition = Some(attribute + attribute > timeWithWatermark + literal)))
        assert(e.getCondition == "_LEGACY_ERROR_TEMP_3102")
      }
    }

    // A one-sided join searches only the input it needs bounded. Both inputs are watermarked
    // here, so a search of the other input would find the repeated column.
    {
      def bothWatermarked(joinType: JoinType, condition: Expression): LogicalPlan =
        TestStreamingRelation(Seq(attributeWithWatermark)).join(relationWithWatermark,
          joinType = joinType, condition = Some(condition))
      Seq(
        (LeftOuter, timeWithWatermark + timeWithWatermark > attributeWithWatermark + 10),
        (LeftSemi, timeWithWatermark + timeWithWatermark > attributeWithWatermark + 10),
        (RightOuter, attributeWithWatermark + attributeWithWatermark > timeWithWatermark + 10)
      ).foreach { case (joinType, condition) =>
        test(s"streaming plan - $joinType join of two watermarked inputs with a range condition " +
            "that repeats a column of the input it does not need bounded: not supported") {
          val e = check(bothWatermarked(joinType, condition))
          assert(e.getCondition == "_LEGACY_ERROR_TEMP_3102")
        }
      }
    }

    // Through a unix time function, the check follows the legacy rule for them, as restored from
    // the checkpoint: without them, writing each column once would not give a cutoff either.
    Seq(false -> "STREAM_STREAM_JOIN_REPEATED_TIME_COLUMN", true -> "_LEGACY_ERROR_TEMP_3102")
      .foreach { case (legacy, expected) =>
        test(s"streaming plan - LeftOuter join with a range condition that repeats a column " +
            s"through unix_seconds, with the legacy unix time function rule $legacy: " +
            "not supported") {
          val leftTime = AttributeReference("leftTime", TimestampType)()
          val rightTime =
            AttributeReference("rightTime", TimestampType)().withMetadata(watermarkMetadata)
          withSQLConf(
            SQLConf.STREAMING_JOIN_LEGACY_DERIVE_NO_CUTOFF_THROUGH_UNIX_TIME_FUNCTIONS.key ->
              legacy.toString) {
            val e = check(new TestStreamingRelation(leftTime).join(
              new TestStreamingRelation(rightTime), joinType = LeftOuter,
              condition = Some(UnixSeconds(leftTime) + UnixSeconds(leftTime) >
                UnixSeconds(rightTime) + 10)))
            assert(e.getCondition == expected)
            if (!legacy) assert(e.getMessageParameters.get("column") == "`leftTime`")
          }
        }
      }

    Seq("event.time" -> "`event.time`", "t`1" -> "`t``1`").foreach { case (name, quoted) =>
      test(s"streaming plan - LeftOuter join with a range condition that repeats the column " +
          s"$name: not supported, quoting the column as one part") {
        val time = AttributeReference(name, IntegerType)()
        checkError(
          exception = check(new TestStreamingRelation(time).join(relationWithWatermark,
            joinType = LeftOuter, condition = Some(time + time > timeWithWatermark + 10))),
          condition = "STREAM_STREAM_JOIN_REPEATED_TIME_COLUMN",
          sqlState = Some("0A000"),
          parameters = Map(
            "joinType" -> "LeftOuter",
            "comparison" -> ".*",
            "column" -> java.util.regex.Pattern.quote(quoted)),
          matchPVals = true)
      }
    }
  }

  {
    val leftKey = AttributeReference("lk", IntegerType)()
    val rightKey = AttributeReference("rk", IntegerType)()
    val leftTime = AttributeReference("lt", TimestampType)()
    val rightTime = AttributeReference("rt", TimestampType)()
    val lt = leftTime.withMetadata(watermarkMetadata)
    val rt = rightTime.withMetadata(watermarkMetadata)
    def withWatermark(time: Attribute, watermark: Boolean): Attribute =
      if (watermark) time.withMetadata(watermarkMetadata) else time
    def plusSeconds(time: Expression, seconds: Int): Expression =
      TimestampAddInterval(time, Literal(Duration.ofSeconds(seconds)), Some("UTC"))
    def plusInterval(time: Expression, months: Int, days: Int, seconds: Int): Expression =
      TimestampAddInterval(time,
        Literal(new CalendarInterval(months, days, seconds * MICROS_PER_SECOND)), Some("UTC"))
    val equalityKeyRejection = "STREAM_STREAM_JOIN_WATERMARK_DOES_NOT_BOUND_STATE.EQUALITY_KEY"
    val otherInputRejection =
      "STREAM_STREAM_JOIN_WATERMARK_DOES_NOT_BOUND_STATE.OTHER_INPUT_WITHOUT_WATERMARK"

    // (name, left watermark, right watermark, key shift of rightTime in seconds, rejection)
    def cases(joinType: JoinType): Seq[(String, Boolean, Boolean, Int, Option[String])] = {
      joinType match {
        case LeftOuter | LeftSemi => Seq(
          ("left watermark only", true, false, 0, Some(otherInputRejection)),
          ("right watermark only", false, true, 0, None),
          ("forward shifted key", true, true, 10, None),
          ("backward shifted key", true, true, -10, Some(equalityKeyRejection)))
        case RightOuter => Seq(
          ("left watermark only", true, false, 0, None),
          ("right watermark only", false, true, 0, Some(otherInputRejection)))
        case _ => Seq(
          ("left watermark only", true, false, 0, Some(otherInputRejection)),
          ("right watermark only", false, true, 0, Some(otherInputRejection)),
          ("forward shifted key", true, true, 10, None),
          ("backward shifted key", true, true, -10, Some(equalityKeyRejection)))
      }
    }

    Seq(LeftOuter, LeftSemi, RightOuter, FullOuter).foreach { joinType =>
      cases(joinType).foreach { case (name, leftWatermark, rightWatermark, seconds, rejection) =>
        val left = withWatermark(leftTime, leftWatermark)
        val right = withWatermark(rightTime, rightWatermark)
        val key = if (seconds == 0) right else plusSeconds(right, seconds)
        val plan = new TestStreamingRelation(Seq(leftKey, left)).join(
          new TestStreamingRelation(Seq(rightKey, right)), joinType = joinType,
          condition = Some(leftKey === rightKey && left === key))
        val testName = s"$joinType join on event time with $name"
        // A full outer join checks the left input first.
        val stateSide = joinType match {
          case RightOuter => "right"
          case FullOuter if rightWatermark && !leftWatermark => "right"
          case _ => "left"
        }
        val otherSide = if (stateSide == "left") "right" else "left"
        rejection match {
          case None => assertSupportedInStreamingPlan(testName, plan, OutputMode.Append())
          case Some(condition) =>
            assertNotSupportedInStreamingPlan(testName, plan, OutputMode.Append(),
              Seq(s"without a watermark on the $otherSide input that bounds the state of the " +
                s"$stateSide input"), condition = condition)
        }
      }
    }

    // The right key in other forms, with watermarks on both inputs. Only a strictly backward
    // shift of the column that late-row filtering compares, or of the end of such a window, is
    // rejected; the other forms are not checked yet, see SPARK-62794.
    val windowType = new StructType().add("start", TimestampType).add("end", TimestampType)
    val rw = AttributeReference("rw", windowType)().withMetadata(watermarkMetadata)
    val rightOther = AttributeReference("ro", TimestampType)()
    val rightQuantity = AttributeReference("rq", IntegerType)()
    val computed = Alias(plusSeconds(rt, -10), "rs")()
    val rightWithComputedKey =
      Project(Seq(rightKey, rt, computed), new TestStreamingRelation(Seq(rightKey, rt)))
    Seq(
      ("a day-time interval of -10 seconds", plusSeconds(rt, -10), true),
      ("a calendar interval of -10 seconds", plusInterval(rt, 0, 0, -10), true),
      ("a calendar interval of -1 day", plusInterval(rt, 0, -1, 0), true),
      ("a calendar interval of -1 month", plusInterval(rt, -1, 0, 0), true),
      ("a year-month interval of -1 month",
        TimestampAddYMInterval(rt, Literal(Period.ofMonths(-1))), true),
      ("TIMESTAMPADD of -10 seconds", TimestampAdd("SECOND", Literal(-10), rt), true),
      ("two backward shifts", plusSeconds(plusSeconds(rt, -5), -5), true),
      ("the end of a watermarked window shifted backward",
        plusSeconds(GetStructField(rw, 1, Some("end")), -10), true),
      ("a calendar interval of 1 month and -40 days", plusInterval(rt, 1, -40, 0), false),
      ("a forward shift, then a backward one", plusSeconds(plusSeconds(rt, 10), -5), false),
      ("a shift of zero", plusSeconds(rt, 0), false),
      ("TIMESTAMPADD by a column", TimestampAdd("SECOND", rightQuantity, rt), false),
      ("the start of a watermarked window shifted backward",
        plusSeconds(GetStructField(rw, 0, Some("start")), -10), false),
      ("a column without a watermark shifted backward", plusSeconds(rightOther, -10), false)
    ).foreach { case (name, key, rejected) =>
      val plan = new TestStreamingRelation(Seq(leftKey, lt)).join(
        new TestStreamingRelation(Seq(rightKey, rt, rw, rightOther, rightQuantity)),
        joinType = LeftOuter, condition = Some(leftKey === rightKey && lt === key))
      val testName = s"LeftOuter join on a right key from $name"
      if (rejected) {
        assertNotSupportedInStreamingPlan(testName, plan, OutputMode.Append(),
          Seq("without a watermark on the right input", "shifts the right input's event-time " +
            "column backward", "move the shift to the left side"), condition = equalityKeyRejection)
      } else {
        assertSupportedInStreamingPlan(testName, plan, OutputMode.Append())
      }
    }
    assertSupportedInStreamingPlan(
      "LeftOuter join on a right key that the right input computes as a backward shift",
      new TestStreamingRelation(Seq(leftKey, lt)).join(rightWithComputedKey, joinType = LeftOuter,
        condition = Some(leftKey === rightKey && lt === computed.toAttribute)),
      OutputMode.Append())

    // Without a right watermark, later right rows are never late, so a right key that is a right
    // column, shifted by constants or not, can match an evicted left row.
    Seq(
      ("a right column", rightTime, true),
      ("a forward shift of a right column", plusSeconds(rightTime, 10), true),
      ("TIMESTAMPADD by a column", TimestampAdd("SECOND", rightQuantity, rightTime), false)
    ).foreach { case (name, key, rejected) =>
      val plan = new TestStreamingRelation(Seq(leftKey, lt)).join(
        new TestStreamingRelation(Seq(rightKey, rightTime, rightQuantity)), joinType = LeftOuter,
        condition = Some(leftKey === rightKey && lt === key))
      val testName = s"LeftOuter join without a right watermark on $name"
      if (rejected) {
        assertNotSupportedInStreamingPlan(testName, plan, OutputMode.Append(),
          Seq("The right input has no watermark"), condition = otherInputRejection)
      } else {
        assertSupportedInStreamingPlan(testName, plan, OutputMode.Append())
      }
    }

    test("watermark direction check raises named error conditions") {
      def check(right: Attribute, key: Expression): AnalysisException =
        intercept[AnalysisException] {
          UnsupportedOperationChecker.checkStreamStreamJoinWatermarkDirection(
            new TestStreamingRelation(Seq(leftKey, lt)).join(
              new TestStreamingRelation(Seq(rightKey, right)), joinType = LeftOuter,
              condition = Some(leftKey === rightKey && lt === key)))
        }
      val sides = Map("joinType" -> "LEFT OUTER", "stateSide" -> "left", "otherSide" -> "right")
      checkError(
        exception = check(rightTime, rightTime),
        condition = otherInputRejection,
        sqlState = "0A000",
        parameters = sides)
      val e = check(rt, plusSeconds(rt, -10))
      assert(e.getCondition == equalityKeyRejection)
      assert(e.getSqlState == "0A000")
      val parameters = e.getMessageParameters.asScala.toMap
      assert(parameters - "equality" == sides)
      assert(parameters("equality").startsWith("\"(lt = "), parameters("equality"))
    }

    // With a watermarked equality key, eviction uses only the key and ignores range conditions,
    // except for a lower bound that leaves no row to match the backward key.
    val (lbw, rbw) = (AttributeReference("lb", TimestampType)().withMetadata(watermarkMetadata),
      AttributeReference("rb", TimestampType)().withMetadata(watermarkMetadata))
    val (rd, ld, lo) = (AttributeReference("rd", TimestampType)(),
      AttributeReference("ld", TimestampType)(), AttributeReference("lo", TimestampType)())
    def keyedJoin(joinType: JoinType, condition: Expression): LogicalPlan =
      new TestStreamingRelation(Seq(leftKey, lbw, ld, lo)).join(
        new TestStreamingRelation(Seq(rightKey, rbw, rd)), joinType = joinType,
        condition = Some(leftKey === rightKey && condition))
    val backwardKey = lbw === plusSeconds(rbw, -10)
    Seq(
      ("lb >= rb", lbw >= rbw),
      ("lb > rb", lbw > rbw),
      ("rb <= lb", rbw <= lbw),
      ("lb >= rb + 5 seconds", lbw >= plusSeconds(rbw, 5))
    ).foreach { case (bound, condition) =>
      assertSupportedInStreamingPlan(
        s"LeftOuter join on a backward-shifted key with $bound, which no row satisfies",
        keyedJoin(LeftOuter, backwardKey && condition), OutputMode.Append())
    }
    Seq(
      ("lb >= rb - 20 seconds", lbw >= plusSeconds(rbw, -20)),
      ("lb between rb - 20 seconds and rb", lbw >= plusSeconds(rbw, -20) && lbw <= rbw),
      ("lb <= rb only", lbw <= rbw),
      ("lo >= rb, on another column", lo >= rbw)
    ).foreach { case (bound, condition) =>
      assertNotSupportedInStreamingPlan(
        s"LeftOuter join on a backward-shifted key with $bound",
        keyedJoin(LeftOuter, backwardKey && condition), OutputMode.Append(),
        Seq("without a watermark on the right input"), condition = equalityKeyRejection)
    }

    // Eviction derives a cutoff through the unix time functions unless the checkpoint restores
    // the legacy conf, and the check reads them the same way.
    test("watermark direction check derives a cutoff through unix_seconds as eviction does") {
      def check(): Unit = UnsupportedOperationChecker.checkStreamStreamJoinWatermarkDirection(
        new TestStreamingRelation(Seq(leftKey, lbw)).join(
          new TestStreamingRelation(Seq(rightKey, rbw)), joinType = LeftOuter,
          condition = Some(leftKey === rightKey &&
            UnixSeconds(lbw) >= Subtract(UnixSeconds(rbw), Literal(3600L)))))
      check()
      val noCutoffConf = SQLConf.STREAMING_JOIN_LEGACY_DERIVE_NO_CUTOFF_THROUGH_UNIX_TIME_FUNCTIONS
      withSQLConf(noCutoffConf.key -> "true") {
        val e = intercept[AnalysisException](check())
        assert(e.getCondition == "STREAM_STREAM_JOIN_WATERMARK_DOES_NOT_BOUND_STATE.NO_EVICTION",
          e.getMessage)
      }
    }

    // Without a watermarked equality key, a range condition that bounds only the left input
    // leaves the right input of a full outer join without eviction.
    assertNotSupportedInStreamingPlan(
      "FullOuter join on a range condition that bounds only the left input",
      new TestStreamingRelation(Seq(leftKey, lbw)).join(
        new TestStreamingRelation(Seq(rightKey, rbw)),
        joinType = FullOuter, condition = Some(leftKey === rightKey && lbw > plusSeconds(rbw, 10))),
      OutputMode.Append(), Seq("without a watermark on the left input that bounds the state of " +
        "the right input", "No range condition bounds the right input by the left input's " +
        "watermark"),
      condition = "STREAM_STREAM_JOIN_WATERMARK_DOES_NOT_BOUND_STATE.NO_EVICTION")

    // An inner join evicts both inputs by the eviction key, so the check reads each input whose
    // other input has a watermark, and without a watermarked equality key, nothing.
    Seq(
      ("lb = rb", lbw === rbw, None),
      ("lb = rb + 10 seconds", lbw === plusSeconds(rbw, 10), None),
      ("lo within 10 seconds before rb, without a watermarked equality key",
        lo >= plusSeconds(rbw, -10) && lo <= rbw, None),
      ("equalities only on columns without one", ld === rd, None),
      ("only an upper bound on lb", lbw <= rbw, None),
      ("lb = rb - 10 seconds", backwardKey, Some(("right", "left"))),
      ("lb - 10 seconds = rb", plusSeconds(lbw, -10) === rbw, Some(("left", "right")))
    ).foreach { case (name, conditionExpr, rejection) =>
      val testName = s"Inner join with watermarks on both inputs on $name"
      rejection match {
        case None =>
          assertSupportedInStreamingPlan(testName, keyedJoin(Inner, conditionExpr),
            OutputMode.Append())
        case Some((otherSide, stateSide)) =>
          assertNotSupportedInStreamingPlan(testName, keyedJoin(Inner, conditionExpr),
            OutputMode.Append(), Seq("Stream-stream INNER join", s"without a watermark on the " +
              s"$otherSide input that bounds the state of the $stateSide input"),
            condition = equalityKeyRejection)
      }
    }
    // An input without a watermark declares no delay, so the check reads no input of the join.
    Seq(
      ("without watermarks on ld = rd - 10 seconds", Seq(leftKey, ld), Seq(rightKey, rd),
        ld === plusSeconds(rd, -10)),
      ("with a watermark only on the left input on lb = rd - 10 seconds", Seq(leftKey, lbw),
        Seq(rightKey, rd), lbw === plusSeconds(rd, -10))
    ).foreach { case (name, leftColumns, rightColumns, condition) =>
      assertSupportedInStreamingPlan(s"Inner join $name",
        new TestStreamingRelation(leftColumns).join(new TestStreamingRelation(rightColumns),
          joinType = Inner, condition = Some(leftKey === rightKey && condition)),
        OutputMode.Append())
    }

    // With spark.sql.streaming.statefulOperator.allowMultiple false, late-row filtering compares
    // only the first watermarked column, here the window that the right input outputs before rt.
    test("watermark direction check reads only the first watermarked column with " +
        "allowMultiple false") {
      val rightInput = new TestStreamingRelation(Seq(rightKey, rw, rt))
      def check(rightKeyColumn: Expression): Unit =
        UnsupportedOperationChecker.checkStreamStreamJoinWatermarkDirection(
          new TestStreamingRelation(Seq(leftKey, lt)).join(rightInput, joinType = LeftOuter,
            condition = Some(leftKey === rightKey && lt === rightKeyColumn)))
      val backwardEnd = plusSeconds(GetStructField(rw, 1, Some("end")), -10)
      intercept[AnalysisException](check(plusSeconds(rt, -10)))
      withSQLConf(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> "false") {
        check(plusSeconds(rt, -10))
        intercept[AnalysisException](check(backwardEnd))
      }
    }

    // The check judges every checked join of the plan, not only the top one.
    test("watermark direction check rejects a checked join below another checked join") {
      val (lowerKey, lowerTime) = (AttributeReference("k", IntegerType)(),
        AttributeReference("t", TimestampType)())
      val lower = new TestStreamingRelation(Seq(leftKey, lt)).join(
        new TestStreamingRelation(Seq(lowerKey, lowerTime)), joinType = LeftOuter,
        condition = Some(leftKey === lowerKey && lt === lowerTime))
      def upper(left: LogicalPlan): LogicalPlan = left.join(
        new TestStreamingRelation(Seq(rightKey, rt)), joinType = LeftOuter,
        condition = Some(leftKey === rightKey && lt === rt))
      // The upper join alone is accepted.
      UnsupportedOperationChecker.checkStreamStreamJoinWatermarkDirection(
        upper(new TestStreamingRelation(lower.output)))
      val e = intercept[AnalysisException] {
        UnsupportedOperationChecker.checkStreamStreamJoinWatermarkDirection(upper(lower))
      }
      assert(e.getCondition == otherInputRejection, e.getMessage)
    }

    // Late-row filtering reads the first field of a watermarked struct named `end`, or the second
    // field when spark.sql.streaming.watermark.readWindowEnd is false, see
    // WatermarkSupport.windowEndField.
    test("watermark direction check reads the struct field that late-row filtering compares") {
      val endFirst = new StructType().add("end", TimestampType).add("start", TimestampType)
      val rightStruct = AttributeReference("w", endFirst)().withMetadata(watermarkMetadata)
      def check(field: Int): Unit = UnsupportedOperationChecker
        .checkStreamStreamJoinWatermarkDirection(new TestStreamingRelation(Seq(leftKey, lt)).join(
          new TestStreamingRelation(Seq(rightKey, rightStruct)), joinType = LeftOuter,
          condition = Some(leftKey === rightKey && lt === plusSeconds(
            GetStructField(rightStruct, field, Some(endFirst.fieldNames(field))), -10))))
      intercept[AnalysisException](check(0))
      check(1)
      withSQLConf(SQLConf.STREAMING_WATERMARK_READ_WINDOW_END.key -> "false") {
        intercept[AnalysisException](check(1))
        check(0)
      }
    }

    // A new checkpoint evicts the left input by `lb = rb` and the right input by `la = ra`, which
    // the check accepts. A checkpoint that keeps the shared key evicts both inputs by `la = ra`,
    // which can lose matches of the left input; for such a checkpoint the check does not decide
    // the key on `ra`, a column without a watermark, yet, see SPARK-62794.
    val la = AttributeReference("la", TimestampType)().withMetadata(watermarkMetadata)
    val lb = AttributeReference("lb", TimestampType)()
    val ra = AttributeReference("ra", TimestampType)()
    val rb = AttributeReference("rb", TimestampType)().withMetadata(watermarkMetadata)
    assertSupportedInStreamingPlan(
      "FullOuter join on two keys with watermarks on different ones",
      new TestStreamingRelation(Seq(la, lb)).join(new TestStreamingRelation(Seq(ra, rb)),
        joinType = FullOuter, condition = Some(la === ra && lb === rb)),
      OutputMode.Append())
  }

  // multi-aggregations only supported in Append mode
  assertPassOnGlobalWatermarkLimit(
    "aggregate - multiple streaming aggregations - append",
    Aggregate(Nil, aggExprs("c"), Aggregate(Nil, aggExprs("d"), streamRelation)),
    outputMode = Append)

  assertFailOnGlobalWatermarkLimit(
    "aggregate - multiple streaming aggregations - update",
    Aggregate(Nil, aggExprs("c"), Aggregate(Nil, aggExprs("d"), streamRelation)),
    outputMode = Update)

  assertFailOnGlobalWatermarkLimit(
    "aggregate - multiple streaming aggregations - complete",
    Aggregate(Nil, aggExprs("c"), Aggregate(Nil, aggExprs("d"), streamRelation)),
    outputMode = Complete)

  {
    def ref(d: CTERelationDef): CTERelationRef =
      CTERelationRef(d.id, d.resolved, d.output, d.isStreaming)

    val counts = CTERelationDef(Aggregate(Nil, aggExprs("n"), streamRelation))
    val chained = WithCTE(Aggregate(Nil, aggExprs("users"), ref(counts)), Seq(counts))
    assertFailOnGlobalWatermarkLimit(
      "SPARK-63340: aggregation over a CTE in Complete mode", chained, Complete)
    assertFailOnGlobalWatermarkLimit(
      "SPARK-63340: aggregation over a CTE in Update mode", chained, Update)
    assertPassOnGlobalWatermarkLimit(
      "SPARK-63340: aggregation over a CTE in Append mode", chained, Append)

    val repeated = CTERelationDef(Union(Seq(ref(counts), ref(counts).newInstance())))
    assertFailOnGlobalWatermarkLimit(
      "SPARK-63340: aggregation over nested and repeated CTE references",
      WithCTE(Aggregate(Nil, aggExprs("users"), ref(repeated)), Seq(counts, repeated)),
      Complete)
    assertPassOnGlobalWatermarkLimit(
      "SPARK-63340: repeated CTE references without a downstream stateful operator",
      WithCTE(ref(repeated), Seq(counts, repeated)),
      Complete)
    assertPassOnGlobalWatermarkLimit(
      "SPARK-63340: independent aggregations in separate union branches",
      WithCTE(Union(Seq(ref(counts), Aggregate(Nil, aggExprs("n"), streamRelation))), Seq(counts)),
      Complete)

    val users = CTERelationDef(Aggregate(Nil, aggExprs("users"), ref(counts)))
    for (outputMode <- Seq(Complete, Update)) {
      assertFailOnGlobalWatermarkLimit(
        s"SPARK-63340: a CTE that aggregates an aggregating CTE in $outputMode mode",
        WithCTE(ref(users), Seq(counts, users)),
        outputMode)
      assertFailOnGlobalWatermarkLimit(
        s"SPARK-63340: aggregation over a subquery with a CTE in $outputMode mode",
        Aggregate(Nil, aggExprs("users"), WithCTE(ref(counts), Seq(counts))),
        outputMode)
    }
    assertPassOnGlobalWatermarkLimit(
      "SPARK-63340: an unused CTE aggregates a referenced CTE",
      WithCTE(ref(counts), Seq(counts, users)),
      Complete)
    val branches = Seq(ref(counts), users.child)
    Seq(branches, branches.reverse).zipWithIndex.foreach { case (children, index) =>
      assertFailOnGlobalWatermarkLimit(
        s"SPARK-63340: only union branch $index reads a CTE directly",
        WithCTE(Union(children), Seq(counts)),
        Complete)
    }
  }

  test("Global watermark limit - the error names the upstream operator and the fix") {
    def eventTimeTimeoutFmgws(isMapGroupsWithState: Boolean, operatorMode: OutputMode)
        : LogicalPlan =
      TestFlatMapGroupsWithState(null, att, att, Seq(att), Seq(att), att, null, operatorMode,
        isMapGroupsWithState, GroupStateTimeout.EventTimeTimeout(), streamRelation)
    val eventTimeTimeoutPandas = FlatMapGroupsInPandasWithState(att, Seq(att), Seq(att),
      new StructType(), Append, GroupStateTimeout.EventTimeTimeout(), streamRelation)
    val reEmits = "emits rows again in later triggers"
    val functionCause = "Its function can emit rows older than the watermark, or a row for a " +
      "key again in a later trigger"
    val appendOutputMode = "To fix the query, run the query in Append output mode."
    val tws = "To fix the query, use transformWithState with an event time column instead."
    // (plan, output mode, upstream operator, phrases of the cause and the fix)
    val cases = Seq(
      (Aggregate(Nil, aggExprs("c"), Aggregate(Nil, aggExprs("d"), streamRelation)), Update,
        "a streaming aggregation in Update output mode", Seq(reEmits, appendOutputMode)),
      (Aggregate(Nil, aggExprs("c"), Distinct(streamRelation)), Update,
        "a streaming distinct in Update output mode", Seq(reEmits, appendOutputMode)),
      (Aggregate(Nil, aggExprs("c"), Distinct(streamRelation)), Complete,
        "a streaming distinct in Complete output mode", Seq(reEmits, appendOutputMode)),
      (TestFlatMapGroupsWithState(null, att, att, Seq(att), Seq(att), att, null, Update,
        isMapGroupsWithState = true, null,
        Aggregate(Seq(attributeWithWatermark), aggExprs("c"), streamRelation)), Update,
        "a streaming aggregation in Update output mode", Seq(reEmits, appendOutputMode)),
      (Aggregate(Nil, aggExprs("c"), eventTimeTimeoutFmgws(isMapGroupsWithState = false, Append)),
        Append, "flatMapGroupsWithState with an event time timeout", Seq(functionCause, tws)),
      (Aggregate(Nil, aggExprs("c"), eventTimeTimeoutPandas), Append,
        "applyInPandasWithState with an event time timeout", Seq(functionCause, tws)),
      (Aggregate(Nil, aggExprs("c"), eventTimeTimeoutFmgws(isMapGroupsWithState = true, Update)),
        Update, "mapGroupsWithState with an event time timeout", Seq(functionCause, tws)),
      (Deduplicate(Seq(attributeWithWatermark),
        eventTimeTimeoutFmgws(isMapGroupsWithState = false, Update)), Update,
        "flatMapGroupsWithState with an event time timeout", Seq(functionCause, tws)))
    cases.foreach { case (plan, outputMode, upstream, phrases) =>
      val e = intercept[AnalysisException] {
        UnsupportedOperationChecker.checkStreamingQueryGlobalWatermarkLimit(
          wrapInStreaming(plan), outputMode)
      }
      assert(e.message.contains("Detected chained stateful operators that can return " +
        s"wrong results. The query has a stateful operator after $upstream."), e.message)
      phrases.foreach(phrase => assert(e.message.contains(phrase), e.message))
      assert(e.message.contains("see the entry for SPARK-62617 in the Structured Streaming " +
        "migration guide"), e.message)
      // Spark cannot check what a user function emits, so no output mode avoids the cause.
      Seq("checkCorrectness", "global watermark", "programming guide", "in Update mode",
        "every trigger")
        .foreach(phrase => assert(!e.message.contains(phrase), e.message))
    }
  }

  // flatMapGroupsWithState in Append mode with a processing time timeout, which the migration
  // guide suggests, passes the other checks only when the query also runs in Append output mode.
  assertSupportedInStreamingPlan(
    "flatMapGroupsWithState(Append) with processing time timeout followed by dedup " +
      "(with event-time) in Append mode",
    Deduplicate(Seq(attributeWithWatermark),
      TestFlatMapGroupsWithState(null, att, att, Seq(att), Seq(att), att, null, Append,
        isMapGroupsWithState = false, GroupStateTimeout.ProcessingTimeTimeout(),
        streamRelation)),
    outputMode = Append)

  assertNotSupportedInStreamingPlan(
    "flatMapGroupsWithState(Append) with processing time timeout followed by dedup " +
      "(with event-time) in Update mode",
    Deduplicate(Seq(attributeWithWatermark),
      TestFlatMapGroupsWithState(null, att, att, Seq(att), Seq(att), att, null, Append,
        isMapGroupsWithState = false, GroupStateTimeout.ProcessingTimeTimeout(),
        streamRelation)),
    outputMode = Update,
    expectedMsgs = Seq("flatMapGroupsWithState in append mode is not supported with Update"))

  test("Global watermark limit - the removed config cannot skip the check") {
    val key = "spark.sql.streaming.statefulOperator.checkCorrectness.enabled"
    val conf = new SQLConf
    // The old default is accepted and has no effect.
    conf.setConfString(key, "true")
    val e = intercept[AnalysisException] {
      conf.setConfString(key, "false")
    }
    checkError(
      exception = e,
      condition = "_LEGACY_ERROR_TEMP_1226",
      parameters = Map(
        "configName" -> key,
        "version" -> "5.0.0",
        "comment" -> SQLConf.removedSQLConfigs(key).comment))
    val plan = Aggregate(Nil, aggExprs("c"), Aggregate(Nil, aggExprs("d"), streamRelation))
    withSQLConf(key -> "true") {
      val rejection = intercept[AnalysisException] {
        UnsupportedOperationChecker.checkStreamingQueryGlobalWatermarkLimit(
          wrapInStreaming(plan), Update)
      }
      assert(rejection.message.contains(
        "Detected chained stateful operators that can return wrong"))
    }
  }

  assertPassOnGlobalWatermarkLimit(
    "flatMapGroupsWithState - flatMapGroupsWithState(Append) " +
      s"on streaming relation after aggregation in Append mode",
    TestFlatMapGroupsWithState(null, att, att, Seq(att), Seq(att), att, null, Append,
      isMapGroupsWithState = false, null,
      Aggregate(Seq(attributeWithWatermark), aggExprs("c"), streamRelation)),
    outputMode = Append)

  // Aggregation not in Append mode followed by any stateful operators is disallowed
  assertFailOnGlobalWatermarkLimit(
    "flatMapGroupsWithState - flatMapGroupsWithState(Append) " +
      s"on streaming relation after aggregation in Update mode",
    TestFlatMapGroupsWithState(null, att, att, Seq(att), Seq(att), att, null, Append,
      isMapGroupsWithState = false, null,
      Aggregate(Seq(attributeWithWatermark), aggExprs("c"), streamRelation)),
    outputMode = Update)

  // Aggregation not in Append mode followed by any stateful operators is disallowed
  assertFailOnGlobalWatermarkLimit(
    "mapGroupsWithState - mapGroupsWithState on streaming relation " +
      "after aggregation in Update mode",
    TestFlatMapGroupsWithState(null, att, att, Seq(att), Seq(att), att, null, Update,
      isMapGroupsWithState = true, null,
      Aggregate(Seq(attributeWithWatermark), aggExprs("c"), streamRelation)),
    outputMode = Update)

  // FlatMapGroupsWithState followed by any stateful op not allowed, here test aggregation
  assertFailOnGlobalWatermarkLimit(
    "multiple stateful ops - FlatMapGroupsWithState followed by agg",
    Aggregate(Nil, aggExprs("c"),
      TestFlatMapGroupsWithState(null, att, att, Seq(att), Seq(att), att, null, Append,
        isMapGroupsWithState = false, GroupStateTimeout.EventTimeTimeout(), streamRelation)),
    outputMode = Append)

  // But allows if the FlatMapGroupsWithState has timeout on processing time
  assertPassOnGlobalWatermarkLimit(
    "multiple stateful ops - FlatMapGroupsWithState(process time) followed by agg",
    Aggregate(Nil, aggExprs("c"),
      TestFlatMapGroupsWithState(null, att, att, Seq(att), Seq(att), att, null, Append,
        isMapGroupsWithState = false, GroupStateTimeout.ProcessingTimeTimeout(), streamRelation)),
    outputMode = Append)

  // MapGroupsWithState followed by any stateful op not allowed, here test aggregation
  assertFailOnGlobalWatermarkLimit(
    "multiple stateful ops - MapGroupsWithState followed by agg",
    Aggregate(Nil, aggExprs("c"),
      TestFlatMapGroupsWithState(null, att, att, Seq(att), Seq(att), att, null, Update,
        isMapGroupsWithState = true, GroupStateTimeout.EventTimeTimeout(), streamRelation)),
    outputMode = Append)

  // But allows if the MapGroupsWithState has timeout on processing time
  assertPassOnGlobalWatermarkLimit(
    "multiple stateful ops - MapGroupsWithState(process time) followed by agg",
    Aggregate(Nil, aggExprs("c"),
      TestFlatMapGroupsWithState(null, att, att, Seq(att), Seq(att), att, null, Update,
        isMapGroupsWithState = true, GroupStateTimeout.ProcessingTimeTimeout(), streamRelation)),
    outputMode = Append)

  // stream-stream relation, time interval join can be followed by any stateful operators
  assertPassOnGlobalWatermarkLimit(
    "multiple stateful ops - stream-stream time-interval join followed by agg",
    Aggregate(Nil, aggExprs("c"),
      streamRelation.join(streamRelation, joinType = Inner,
        condition = Some(attribute === attribute &&
          attributeWithWatermark > attributeWithWatermark + 10))),
    outputMode = Append)

  // stream-stream relation, equality join can be followed by any stateful operators
  assertPassOnGlobalWatermarkLimit(
    "multiple stateful ops - stream-stream equality join followed by agg",
    Aggregate(Nil, aggExprs("c"),
      streamRelation.join(streamRelation, joinType = Inner,
        condition = Some(attribute === attribute))),
    outputMode = Append)

  // Deduplication checks:
  // Deduplication, if on event time column, is a stateful operator
  // and cannot be placed after FlatMapGroupsWithState
  assertFailOnGlobalWatermarkLimit(
    "multiple stateful ops - FlatMapGroupsWithState followed by " +
      "dedup (with event-time)",
    Deduplicate(Seq(attributeWithWatermark),
      TestFlatMapGroupsWithState(null, att, att, Seq(att), Seq(att), att, null, Append,
        isMapGroupsWithState = false, GroupStateTimeout.EventTimeTimeout(), streamRelation)),
    outputMode = Append)

  // Deduplication, if not on event time column,
  // although it is still a stateful operator,
  // it can be placed after FlatMapGroupsWithState
  assertPassOnGlobalWatermarkLimit(
    "multiple stateful ops - FlatMapGroupsWithState followed by " +
      "dedup (without event-time)",
    Deduplicate(Seq(att),
      TestFlatMapGroupsWithState(null, att, att, Seq(att), Seq(att), att, null, Append,
        isMapGroupsWithState = false, null, streamRelation)),
    outputMode = Append)

  // Deduplication, if on event time column, is a stateful operator
  // and cannot be placed after aggregation
  for (outputMode <- Seq(Update, Complete)) {
    assertFailOnGlobalWatermarkLimit(
      s"multiple stateful ops - aggregation($outputMode mode) followed by " +
        "dedup (with event-time)",
      Deduplicate(Seq(attributeWithWatermark),
        Aggregate(Seq(attributeWithWatermark), aggExprs("c"), streamRelation)),
      outputMode = outputMode)

    // Deduplication, if not on event time column,
    // although it is still a stateful operator,
    // it can be placed after aggregation
    assertPassOnGlobalWatermarkLimit(
      s"multiple stateful ops - aggregation($outputMode mode) followed by " +
        "dedup (without event-time)",
      Deduplicate(Seq(att),
        Aggregate(Seq(attributeWithWatermark), aggExprs("c"), streamRelation)),
      outputMode = outputMode)
  }

  assertPassOnGlobalWatermarkLimit(
    "multiple stateful ops - stream-stream time interval join followed by " +
      "dedup (with event-time)",
    Deduplicate(Seq(attributeWithWatermark),
      streamRelation.join(streamRelation, joinType = Inner,
        condition = Some(attribute === attribute &&
          attributeWithWatermark > attributeWithWatermark + 10))),
    outputMode = Append)

  assertPassOnGlobalWatermarkLimit(
    "multiple stateful ops - stream-stream time interval join followed by " +
      "dedup (without event-time)",
    Deduplicate(Seq(att),
      streamRelation.join(streamRelation, joinType = Inner,
        condition = Some(attribute === attribute &&
          attributeWithWatermark > attributeWithWatermark + 10))),
    outputMode = Append)

  Seq(Inner, LeftOuter, RightOuter, FullOuter).foreach {
    joinType =>
      assertPassOnGlobalWatermarkLimit(
        s"streaming aggregation after " +
          s"stream-stream $joinType join keyed on time interval in Append mode are not supported",
        streamRelation.join(streamRelation, joinType = joinType,
          condition = Some(attributeWithWatermark === attribute &&
            attributeWithWatermark < attributeWithWatermark + 10))
          .groupBy("a")(count("*")),
        outputMode = Append)

      assertPassOnGlobalWatermarkLimit(
        s"single $joinType join in Append mode",
        streamRelation.join(streamRelation, joinType = RightOuter,
          condition = Some(attributeWithWatermark === attribute)),
        outputMode = Append)

      assertPassOnGlobalWatermarkLimit(
        s"streaming aggregation after " +
          s"stream-stream $joinType join keyed on time equality in Append mode are supported",
        streamRelation.join(streamRelation, joinType = joinType,
          condition = Some(attributeWithWatermark === attribute))
          .groupBy("a")(count("*")),
        outputMode = Append)

      Seq(Inner, LeftOuter, RightOuter).foreach { joinType2 =>
        assertPassOnGlobalWatermarkLimit(
          s"streaming-stream $joinType2 after stream-stream $joinType join in Append mode",
          streamRelation.join(
            streamRelation.join(streamRelation, joinType = joinType,
              condition = Some(attributeWithWatermark === attribute)),
            joinType = joinType2,
            condition = Some(attributeWithWatermark === attribute)),
          outputMode = Append)
      }

      assertPassOnGlobalWatermarkLimit(
        s"FlatMapGroupsWithState after stream-stream $joinType join in Append mode",
        TestFlatMapGroupsWithState(
          null, att, att, Seq(att), Seq(att), att, null, Append,
          isMapGroupsWithState = false, null,
          streamRelation.join(streamRelation, joinType = joinType,
            condition = Some(attributeWithWatermark === attribute))),
        outputMode = Append)

      assertPassOnGlobalWatermarkLimit(
        s"deduplicate after stream-stream $joinType join in Append mode",
        Deduplicate(Seq(attribute), streamRelation.join(streamRelation, joinType = joinType,
          condition = Some(attributeWithWatermark === attribute))),
        outputMode = Append)
  }

  assertPassOnGlobalWatermarkLimit(
    "streaming aggregation after stream-stream inner join in Update mode",
    streamRelation.join(streamRelation, joinType = Inner,
      condition = Some(attributeWithWatermark === attribute))
      .groupBy("a")(count("*")),
    outputMode = Update)

  assertFailOnGlobalWatermarkLimit(
    "streaming aggregation on both sides followed by stream-stream inner join in Update mode",
    streamRelation.groupBy("a")(count("*")).join(
      streamRelation.groupBy("a")(count("*")),
      joinType = Inner,
      condition = Some(attributeWithWatermark === attribute)),
    outputMode = Update)

  // Cogroup: only batch-batch is allowed
  testBinaryOperationInStreamingPlan(
    "cogroup",
    genCogroup,
    streamStreamSupported = false,
    batchStreamSupported = false,
    streamBatchSupported = false)

  def genCogroup(left: LogicalPlan, right: LogicalPlan): LogicalPlan = {
    def func(k: Int, left: Iterator[Int], right: Iterator[Int]): Iterator[Int] = {
      Iterator.empty
    }
    implicit val intEncoder = ExpressionEncoder[Int]()

    left.cogroup[Int, Int, Int, Int](
      right,
      func,
      AppendColumns[Int, Int]((x: Int) => x, left).newColumns,
      AppendColumns[Int, Int]((x: Int) => x, right).newColumns,
      left.output,
      right.output)
  }

  // Union: Mixing between stream and batch not supported
  testBinaryOperationInStreamingPlan(
    "union",
    _.union(_),
    streamBatchSupported = false,
    batchStreamSupported = false)

  // Except: by default, streaming input on either side is not supported
  testBinaryOperationInStreamingPlan(
    "except",
    _.except(_, isAll = false),
    streamStreamSupported = false,
    streamBatchSupported = false,
    batchStreamSupported = false)

  testBinaryOperationInStreamingPlan(
    "except all",
    _.except(_, isAll = true),
    streamStreamSupported = false,
    streamBatchSupported = false,
    batchStreamSupported = false)

  assertSupportedInStreamingPlan(
    "except with stream-batch relations and legacy compatibility enabled",
    streamRelation.except(batchRelation, isAll = false),
    Append,
    SQLConf.ALLOW_EXCEPT_ON_STREAMING_DATAFRAME.key -> "true")

  assertSupportedInStreamingPlan(
    "except all with stream-batch relations and legacy compatibility enabled",
    streamRelation.except(batchRelation, isAll = true),
    Append,
    SQLConf.ALLOW_EXCEPT_ON_STREAMING_DATAFRAME.key -> "true")

  // Intersect: not supported
  testBinaryOperationInStreamingPlan(
    "intersect",
    _.intersect(_, isAll = false),
    batchStreamSupported = false,
    streamBatchSupported = false,
    streamStreamSupported = false)

  // Sort: supported only on batch subplans and after aggregation on streaming plan + complete mode
  testUnaryOperatorInStreamingPlan("sort", Sort(Nil, true, _))
  assertSupportedInStreamingPlan(
    "sort - sort after aggregation in Complete output mode",
    streamRelation.groupBy()(Count("*")).sortBy(),
    Complete)
  assertNotSupportedInStreamingPlan(
    "sort - sort before aggregation in Complete output mode",
    streamRelation.sortBy().groupBy()(Count("*")),
    Complete,
    Seq("sort", "aggregat", "complete"))
  assertNotSupportedInStreamingPlan(
    "sort - sort over aggregated data in Update output mode",
    streamRelation.groupBy()(Count("*")).sortBy(),
    Update,
    Seq("sort", "aggregat", "complete")) // sort on aggregations is supported on Complete mode only


  // Other unary operations
  testUnaryOperatorInStreamingPlan(
    "sample", Sample(0.1, 1, true, 1L, _), expectedMsg = "sampling")
  testUnaryOperatorInStreamingPlan(
    "window",
    Window(Nil, Nil, Nil, _),
    condition = "NON_TIME_WINDOW_NOT_SUPPORTED_IN_STREAMING")

  // BinBy: supported, it keeps no state across rows
  {
    val rangeStart = AttributeReference("ts_start", TimestampType)()
    val rangeEnd = AttributeReference("ts_end", TimestampType)()
    val value = AttributeReference("value", DoubleType)()
    assertSupportedInStreamingPlan(
      "bin by with stream relation",
      TestStreamingRelation(Seq(rangeStart, rangeEnd, value)).binBy(
        rangeStart = rangeStart,
        rangeEnd = rangeEnd,
        distributeColumns = Seq(value),
        scaledDistributeColumns = Seq(value.newInstance()),
        appendedAttributes = Seq(
          AttributeReference("bin_start", TimestampType)(),
          AttributeReference("bin_end", TimestampType)(),
          AttributeReference("bin_distribute_ratio", DoubleType)())),
      Append)
  }

  // Output modes with aggregation and non-aggregation plans
  testOutputMode(Append, shouldSupportAggregation = false, shouldSupportNonAggregation = true)
  testOutputMode(Update, shouldSupportAggregation = true, shouldSupportNonAggregation = true)
  testOutputMode(Complete, shouldSupportAggregation = true, shouldSupportNonAggregation = false)

  // Unsupported expressions in streaming plan
  assertNotSupportedInStreamingPlan(
    "MonotonicallyIncreasingID",
    streamRelation.select(MonotonicallyIncreasingID()),
    outputMode = Append,
    expectedMsgs = Seq("monotonically_increasing_id"))

  assertSupportedForContinuousProcessing(
    "TypedFilter", TypedFilter(
      null,
      null,
      null,
      null,
      new TestStreamingRelationV2(attribute)), outputMode = Append)

  // streaming aggregation
  {
    assertPassOnGlobalWatermarkLimit(
      "single streaming aggregation in Append mode",
      streamRelation.groupBy("a")(count("*")), outputMode = Append)

    assertPassOnGlobalWatermarkLimit(
      "chained streaming aggregations in Append mode",
      streamRelation.groupBy("a")(count("*")).groupBy()(count("*")), outputMode = Append)

    Seq(Inner, LeftOuter, RightOuter).foreach { joinType =>
      val plan = streamRelation.join(streamRelation.groupBy("a")(count("*")), joinType = joinType)
      assertPassOnGlobalWatermarkLimit(
        s"$joinType join after streaming aggregation in Append mode",
        streamRelation.join(streamRelation.groupBy("a")(count("*")), joinType = joinType),
        OutputMode.Append())
    }

    assertPassOnGlobalWatermarkLimit(
      "deduplicate after streaming aggregation in Append mode",
      Deduplicate(Seq(attribute), streamRelation.groupBy("a")(count("*"))), OutputMode.Append())

    assertPassOnGlobalWatermarkLimit(
      "FlatMapGroupsWithState after streaming aggregation in Append mode",
      TestFlatMapGroupsWithState(
        null, att, att, Seq(att), Seq(att), att, null, Append,
        isMapGroupsWithState = false, null,
        streamRelation.groupBy("a")(count("*"))), outputMode = Append)
  }

  // FlatMapGroupsWithState
  {
    assertPassOnGlobalWatermarkLimit(
      "single FlatMapGroupsWithState in Append mode",
      TestFlatMapGroupsWithState(
        null, att, att, Seq(att), Seq(att), att, null, Append,
        isMapGroupsWithState = false, null, streamRelation), outputMode = Append)

    assertFailOnGlobalWatermarkLimit(
      "streaming aggregation after FlatMapGroupsWithState in Append mode",
      TestFlatMapGroupsWithState(
        null, att, att, Seq(att), Seq(att), att, null, Append,
        isMapGroupsWithState = false, GroupStateTimeout.EventTimeTimeout(),
        streamRelation).groupBy("*")(count("*")), outputMode = Append)

    Seq(Inner, LeftOuter, RightOuter).foreach { joinType =>
      assertFailOnGlobalWatermarkLimit(
        s"stream-stream $joinType after FlatMapGroupsWithState in Append mode",
        streamRelation.join(
          TestFlatMapGroupsWithState(null, att, att, Seq(att), Seq(att), att, null, Append,
          isMapGroupsWithState = false, GroupStateTimeout.EventTimeTimeout(),
            streamRelation), joinType = joinType,
          condition = Some(attributeWithWatermark === attribute)), outputMode = Append)
    }

    assertFailOnGlobalWatermarkLimit(
      "FlatMapGroupsWithState after FlatMapGroupsWithState in Append mode",
      TestFlatMapGroupsWithState(null, att, att, Seq(att), Seq(att), att, null, Append,
        isMapGroupsWithState = false, null,
        TestFlatMapGroupsWithState(null, att, att, Seq(att), Seq(att), att, null, Append,
          isMapGroupsWithState = false, GroupStateTimeout.EventTimeTimeout(), streamRelation)),
      outputMode = Append)

    assertPassOnGlobalWatermarkLimit(
      s"deduplicate after FlatMapGroupsWithState in Append mode",
      Deduplicate(Seq(attribute),
        TestFlatMapGroupsWithState(null, att, att, Seq(att), Seq(att), att, null, Append,
          isMapGroupsWithState = false, null, streamRelation)), outputMode = Append)
  }

  // deduplicate
  {
    assertPassOnGlobalWatermarkLimit(
      "streaming aggregation after deduplicate in Append mode",
      Deduplicate(Seq(attribute), streamRelation).groupBy("a")(count("*")), outputMode = Append)

    Seq(Inner, LeftOuter, RightOuter).foreach { joinType =>
      assertPassOnGlobalWatermarkLimit(
        s"$joinType join after deduplicate in Append mode",
        streamRelation.join(Deduplicate(Seq(attribute), streamRelation), joinType = joinType,
          condition = Some(attributeWithWatermark === attribute)), outputMode = Append)
    }

    assertPassOnGlobalWatermarkLimit(
      "FlatMapGroupsWithState after deduplicate in Append mode",
      TestFlatMapGroupsWithState(
        null, att, att, Seq(att), Seq(att), att, null, Append,
        isMapGroupsWithState = false, null,
        Deduplicate(Seq(attribute), streamRelation)), outputMode = Append)

    Seq(Append, Update).foreach { outputMode =>
      assertPassOnGlobalWatermarkLimit(
        s"stream-stream inner join with deduplicate on both sides " +
          s"(with event-time) in ${outputMode} mode",
        Deduplicate(Seq(attributeWithWatermark), streamRelation).join(
          Deduplicate(Seq(attributeWithWatermark), streamRelation),
          joinType = Inner,
          condition = Some(attributeWithWatermark === attribute)),
        outputMode = outputMode)

      assertPassOnGlobalWatermarkLimit(
        s"stream-stream inner join with deduplicate on both sides " +
          s"(without event-time) in ${outputMode} mode",
        Deduplicate(Seq(attribute), streamRelation).join(
          Deduplicate(Seq(attribute), streamRelation),
          joinType = Inner,
          condition = Some(attributeWithWatermark === attribute)),
        outputMode = outputMode)
    }
  }

  /*
    =======================================================================================
                                 REAL-TIME STREAMING
    =======================================================================================
  */

  {
    assertNotSupportedForRealTime(
      "real-time without operators - append mode",
      streamRelation,
      Append,
      "STREAMING_REAL_TIME_MODE.OUTPUT_MODE_NOT_SUPPORTED"
    )

    assertSupportedForRealTime(
      "real-time with stream-batch join - update mode",
      streamRelation.join(batchRelation, joinType = Inner),
      Update
    )
  }

  assertSupportedForRealTime(
    "real-time with Scala transformWithState - update mode",
    scalaTransformWithState(streamRelation),
    Update
  )

  assertSupportedForRealTime(
    "real-time with deduplicate within watermark - update mode",
    DeduplicateWithinWatermark(Seq(attribute), streamRelation),
    Update
  )

  assertSupportedForRealTime(
    "real-time with deduplicate within watermark after union - update mode",
    DeduplicateWithinWatermark(
      Seq(attribute),
      streamRelation.union(new TestStreamingRelation(attribute.newInstance()))),
    Update
  )

  assertNotSupportedForRealTime(
    "real-time with Scala transformWithState on both sides of union - update mode",
    scalaTransformWithState(streamRelation)
      .union(scalaTransformWithState(new TestStreamingRelation(attribute.newInstance()))),
    Update,
    "STREAMING_REAL_TIME_MODE.STATEFUL_OPERATORS_BEFORE_UNION_NOT_SUPPORTED"
  )

  assertNotSupportedForRealTime(
    "real-time with deduplicate within watermark before union - update mode",
    DeduplicateWithinWatermark(Seq(attribute), streamRelation)
      .union(new TestStreamingRelation(attribute.newInstance())),
    Update,
    "STREAMING_REAL_TIME_MODE.STATEFUL_OPERATORS_BEFORE_UNION_NOT_SUPPORTED"
  )

  assertSupportedForRealTime(
    "real-time with batch aggregate before union - update mode",
    streamRelation
      .join(Aggregate(Nil, aggExprs("c"), batchRelation), joinType = Inner)
      .select(attribute)
      .union(new TestStreamingRelation(attribute.newInstance())),
    Update
  )

  // A key-only join of two watermarked inputs, so the state of either input has no cutoff.
  private val (leftKey, rightKey, thirdKey) = (
    AttributeReference("lk", IntegerType)(), AttributeReference("rk", IntegerType)(),
    AttributeReference("tk", IntegerType)())
  private val Seq(leftTime, rightTime, thirdTime) = Seq("lt", "rt", "tt").map(
    AttributeReference(_, TimestampType, metadata = watermarkMetadata)())
  private def joinOf(left: Seq[Attribute], right: Seq[Attribute], condition: Expression) =
    Join(TestStreamingRelation(left), TestStreamingRelation(right), Inner, Some(condition),
      JoinHint.NONE)
  private val keyOnlyJoin =
    joinOf(Seq(leftKey, leftTime), Seq(rightKey, rightTime), leftKey === rightKey)
      .select(leftKey, leftTime)

  // Each operator that drops late rows rejects the key-only join, naming its left input.
  Seq[(String, LogicalPlan => LogicalPlan, Boolean)](
    ("flatMapGroupsWithState with an event-time timeout", child => TestFlatMapGroupsWithState(
      null, att, att, Seq(att), Seq(att), att, null, Append, isMapGroupsWithState = false,
      GroupStateTimeout.EventTimeTimeout, child), true),
    ("flatMapGroupsWithState without a timeout", child => TestFlatMapGroupsWithState(
      null, att, att, Seq(att), Seq(att), att, null, Append, isMapGroupsWithState = false,
      GroupStateTimeout.NoTimeout, child), false),
    ("applyInPandasWithState with an event-time timeout", FlatMapGroupsInPandasWithState(
      Literal(1), Seq(leftKey), Seq(att), new StructType(), Append,
      GroupStateTimeout.EventTimeTimeout, _), true),
    ("applyInPandasWithState without a timeout", FlatMapGroupsInPandasWithState(
      Literal(1), Seq(leftKey), Seq(att), new StructType(), Append,
      GroupStateTimeout.NoTimeout, _), false),
    ("transformWithState in event-time mode", scalaTransformWithState(_, EventTime), true),
    ("transformWithState in processing-time mode",
      scalaTransformWithState(_, ProcessingTime), false),
    ("transformWithStateInPandas in event-time mode", pythonTransformWithState(_, EventTime),
      true),
    ("transformWithStateInPandas in processing-time mode",
      pythonTransformWithState(_, ProcessingTime), false),
    ("dropDuplicatesWithinWatermark", DeduplicateWithinWatermark(Seq(leftKey), _), true),
    ("a deduplication", Deduplicate(Seq(leftKey), _), true),
    ("a stream-stream join",
      Join(_, TestStreamingRelation(Seq(thirdKey, thirdTime)), Inner,
        Some(leftKey === thirdKey), JoinHint.NONE), true)
  ).foreach { case (name, operator, rejected) =>
    test(s"join output watermark: key-only join before $name") {
      val check = () => UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(
        operator(keyOnlyJoin))
      if (rejected) {
        val e = intercept[AnalysisException](check())
        assertNoCutoff(e, "left")
      } else {
        check()
      }
    }
  }

  // Neither conjunct evicts the left input, so its old rows can come out of the join below its
  // output watermark, and the deduplication drops them as late.
  Seq(
    "a negative watermark term" -> (leftTime.cast(LongType) + rightTime.cast(LongType) > 100),
    "a constant-only bound" -> (leftTime.cast(LongType) > 10)
  ).foreach { case (name, bound) =>
    test(s"join output watermark: inner join bounded only by $name before deduplication") {
      val join = joinOf(Seq(leftKey, leftTime), Seq(rightKey, rightTime),
        leftKey === rightKey && bound)
      val check = () => UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(
        DeduplicateWithinWatermark(Seq(leftKey), join.select(leftKey, leftTime)))
      val e = intercept[AnalysisException](check())
      assert(e.getMessage.contains(
        "the state of the left input of a stream-stream join has no cutoff"))
      // A checkpoint that keeps the rule of earlier versions takes every conjunct.
      withSQLConf(SQLConf.STREAMING_JOIN_LEGACY_USE_ANY_SIGN_CUTOFFS.key -> "true") {
        check()
      }
    }
  }

  // Each of these is accepted although an input of its join has no cutoff: the right input of a
  // left semi join, whose columns the join does not emit, under an aggregation on the left time
  // that a range bounds; a key-only join under a deduplication whose input has no event-time
  // column, so it drops no joined row as late; and a join of inputs without a watermarked column.
  Seq[(String, LogicalPlan)](
    "a left semi join bounded on its left input" -> Aggregate(Seq(leftTime), Seq(leftTime),
      Join(TestStreamingRelation(Seq(leftKey, leftTime)),
        TestStreamingRelation(Seq(rightKey, rightTime)), LeftSemi,
        Some(leftKey === rightKey && leftTime > rightTime), JoinHint.NONE)),
    "an operator whose input has no event time" ->
      Deduplicate(Seq(leftKey), Project(Seq(leftKey), keyOnlyJoin)),
    "a watermark above a join of inputs without one" -> {
      val (lt, rt) = (leftTime.withMetadata(Metadata.empty), rightTime.withMetadata(Metadata.empty))
      val watermarked = EventTimeWatermark(java.util.UUID.randomUUID(), lt,
        new CalendarInterval(0, 0, 1000000L),
        joinOf(Seq(leftKey, lt), Seq(rightKey, rt), leftKey === rightKey))
      val time = watermarked.output.find(_.semanticEquals(lt)).get
      Aggregate(Seq(time), Seq(time), watermarked)
    }
  ).foreach { case (name, plan) =>
    test(s"join output watermark: accept $name") {
      UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(plan)
    }
  }

  // A path that carries no event time of the join counts no input, wherever it leaves the join:
  // a time computed from a literal, or one that only a static relation outputs.
  private val (dimKey, dimTime) = (AttributeReference("dk", IntegerType)(),
    AttributeReference("dt", TimestampType, metadata = watermarkMetadata)())
  private val joinWithStatic = Join(keyOnlyJoin, LocalRelation(dimKey, dimTime), Inner,
    Some(leftKey === dimKey), JoinHint.NONE)
  private def groupByLiteralTime(child: LogicalPlan): LogicalPlan = {
    val time = Alias(Literal(0L, TimestampType), "lit")(explicitMetadata = Some(watermarkMetadata))
    Aggregate(Seq(time.toAttribute), Seq(time.toAttribute), Project(child.output :+ time, child))
  }
  Seq[(String, LogicalPlan)](
    "a literal time above a join with a static relation" -> groupByLiteralTime(joinWithStatic),
    "a literal time above transformWithState in processing-time mode" ->
      groupByLiteralTime(scalaTransformWithState(keyOnlyJoin, ProcessingTime)),
    "a time that only a static relation outputs" ->
      Aggregate(Seq(dimTime), Seq(dimTime), joinWithStatic)
  ).foreach { case (name, plan) =>
    test(s"join output watermark: key-only join before $name") {
      UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(plan)
    }
  }

  // A join with a static relation on a range is not a stream-stream join, so it does not skip the
  // check.
  test("join output watermark: key-only join before a range join with a static relation") {
    val (start, end) = (AttributeReference("s", TimestampType)(),
      AttributeReference("e", TimestampType)())
    val e = intercept[AnalysisException](
      UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(Aggregate(Seq(leftTime),
        Seq(leftTime), Join(keyOnlyJoin, LocalRelation(start, end), Inner,
          Some(leftTime >= start && leftTime < end), JoinHint.NONE))))
    assertNoCutoff(e, "left")
  }

  // Planning rejects this join with its own error. The right input has no cutoff, so the check
  // would reject the plan without its early return.
  test("join output watermark: a stream-stream join without an equality predicate") {
    UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(Aggregate(Seq(rightTime),
      Seq(rightTime), joinOf(Seq(leftTime), Seq(rightTime), leftTime > rightTime)))
  }

  // By default the check fails the query, and its message names no conf to turn it off.
  test("join output watermark: a key-only join before an aggregation fails by default") {
    val e = intercept[AnalysisException](UnsupportedOperationChecker
      .checkStreamStreamJoinOutputWatermark(Aggregate(Seq(leftTime), Seq(leftTime), keyOnlyJoin)))
    assertNoCutoff(e, "left")
    assert(!e.getMessage.contains("checkCorrectness"))
    assert(!e.getMessage.contains("allowLateRowDropAfterJoin"))
  }

  // With watermarks on la and rb, the left input is evicted by lb = rb, which the right
  // watermark bounds, so its state keeps rows of any la. A checkpoint that keeps evicting both
  // inputs by la = ra, and the legacy mode, flag nothing, as earlier versions did.
  test("join output watermark: a left input evicted by the right input's watermarked key") {
    val lb = AttributeReference("lb", TimestampType)()
    val ra = AttributeReference("ra", TimestampType)()
    val crossed = joinOf(Seq(leftTime, lb), Seq(ra, rightTime), leftTime === ra && lb === rightTime)
    val check = () => UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(
      Aggregate(Seq(leftTime), Seq(leftTime), crossed))
    checkError(intercept[AnalysisException](check()),
      condition = "STREAM_STREAM_JOIN_OUTPUT_WATERMARK_NO_CUTOFF.EVICTED_BY_ANOTHER_KEY",
      sqlState = Some("0A000"), parameters = Map("side" -> "left", "key" -> "\"lb\""))
    withSQLConf(SQLConf.STREAMING_JOIN_LEGACY_EVICT_BOTH_INPUTS_BY_SHARED_KEY.key -> "true") {
      check()
    }
    withSQLConf(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> "false") {
      check()
    }
    // The left input's side of that key is its event time, so it has a cutoff on it.
    val sameKey = joinOf(Seq(leftTime, lb), Seq(ra, rightTime), lb === ra && leftTime === rightTime)
    UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(
      Aggregate(Seq(leftTime), Seq(leftTime), sameKey))
  }

  // With watermarks on lt and rt, the left input of `lt = ra AND <key> = rt` is evicted by its key
  // at the second position. The state watermark that the join reports for it accounts for that
  // key only when it is the left event time shifted by one constant that
  // StreamingJoinHelper.forwardShiftOfEventTimeMicros bounds, or never moves it forward. Any
  // other key keeps left rows whose event time is below that watermark.
  test("join output watermark: a left input evicted by another key that shifts its event time") {
    val ra = AttributeReference("ra", TimestampType)()
    val lc = AttributeReference("lc", TimestampType)()
    def shifted(interval: Any): Expression = TimestampAddInterval(leftTime, Literal(interval),
      Some("UTC"))
    def check(key: Expression): Unit = UnsupportedOperationChecker
      .checkStreamStreamJoinOutputWatermark(Aggregate(Seq(leftTime), Seq(leftTime),
        joinOf(Seq(leftTime, lc), Seq(ra, rightTime), leftTime === ra && key === rightTime)))
    Seq(shifted(Duration.ofSeconds(10)), shifted(Duration.ofSeconds(-10))).foreach(check)
    Seq(shifted(new CalendarInterval(1, 0, 0L)), Coalesce(Seq(lc, leftTime))).foreach { key =>
      checkError(intercept[AnalysisException](check(key)),
        condition = "STREAM_STREAM_JOIN_OUTPUT_WATERMARK_NO_CUTOFF.EVICTED_BY_ANOTHER_KEY",
        sqlState = Some("0A000"),
        parameters = Map("side" -> "left", "key" -> ".*"), matchPVals = true)
    }
  }

  // With watermarks on la and rb, the left input of `lb = rb AND la = rb` keeps the shared key
  // la = rb, as the right key there is the right watermarked column: a later right row matches
  // only left rows above the watermark, so the left input has a cutoff on la and the check
  // accepts the aggregation, as earlier versions did. The same holds when that right key is
  // the watermarked column shifted forward, but not shifted backward.
  test("join output watermark: a left input that keeps the shared key") {
    val lb = AttributeReference("lb", TimestampType)()
    def shifted(seconds: Long): Expression =
      TimestampAddInterval(rightTime, Literal(Duration.ofSeconds(seconds)), Some("UTC"))
    def check(leftOutput: Seq[Attribute], condition: Expression): Unit =
      UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(Aggregate(
        Seq(leftTime), Seq(leftTime), joinOf(leftOutput, Seq(rightTime), condition)))
    check(Seq(lb, leftTime), lb === rightTime && leftTime === rightTime)
    check(Seq(leftTime, lb), leftTime === shifted(10) && lb === rightTime)
    val e = intercept[AnalysisException](
      check(Seq(leftTime, lb), leftTime === shifted(-10) && lb === rightTime))
    checkError(e,
      condition = "STREAM_STREAM_JOIN_OUTPUT_WATERMARK_NO_CUTOFF.EVICTED_BY_ANOTHER_KEY",
      sqlState = Some("0A000"), parameters = Map("side" -> "left", "key" -> "\"lb\""))
  }

  // The join reports the state watermark with a forward shift of the key only without
  // spark.sql.streaming.join.legacy.ignoreKeyShiftInStateWatermark. With the conf true, the left
  // input evicted by la + 10 s keeps rows with la down to 10 s below the reported watermark, so
  // the check must not count that key as bounding the event time. A key that is the event time
  // itself, or shifted backward, still does.
  test("join output watermark: a forward-shifted key with the key shift ignored") {
    val ra = AttributeReference("ra", TimestampType)()
    val lc = AttributeReference("lc", TimestampType)()
    def shifted(seconds: Long): Expression =
      TimestampAddInterval(leftTime, Literal(Duration.ofSeconds(seconds)), Some("UTC"))
    def check(key: Expression): Unit = UnsupportedOperationChecker
      .checkStreamStreamJoinOutputWatermark(Aggregate(Seq(leftTime), Seq(leftTime),
        joinOf(Seq(leftTime, lc), Seq(ra, rightTime), leftTime === ra && key === rightTime)))
    check(shifted(10))
    withSQLConf(SQLConf.STREAMING_JOIN_LEGACY_IGNORE_KEY_SHIFT_IN_STATE_WATERMARK.key -> "true") {
      checkError(intercept[AnalysisException](check(shifted(10))),
        condition = "STREAM_STREAM_JOIN_OUTPUT_WATERMARK_NO_CUTOFF.EVICTED_BY_ANOTHER_KEY",
        sqlState = Some("0A000"),
        parameters = Map("side" -> "left", "key" -> ".*"), matchPVals = true)
      Seq(shifted(-10), leftTime).foreach(check)
    }
  }

  // The watermark direction check reads the key that evicts each input. In
  // `lk = rk AND lt = rt - INTERVAL 10 SECONDS AND lb = rt` with watermarks on lt and rt, a new
  // checkpoint evicts the left input by `lb = rt`, which the right watermark bounds, so the left
  // outer join runs; a checkpoint that keeps the shared key evicts it by the backward-shifted
  // `lt = rt - INTERVAL 10 SECONDS`, which the check rejects.
  test("watermark direction check reads the key that evicts each input") {
    val lk = AttributeReference("lk", IntegerType)()
    val rk = AttributeReference("rk", IntegerType)()
    val lb = AttributeReference("lb", TimestampType)()
    val shiftedBack =
      TimestampAddInterval(rightTime, Literal(Duration.ofSeconds(-10)), Some("UTC"))
    val join = Join(TestStreamingRelation(Seq(lk, leftTime, lb)),
      TestStreamingRelation(Seq(rk, rightTime)), LeftOuter,
      Some(lk === rk && leftTime === shiftedBack && lb === rightTime), JoinHint.NONE)
    UnsupportedOperationChecker.checkStreamStreamJoinWatermarkDirection(join)
    withSQLConf(SQLConf.STREAMING_JOIN_LEGACY_EVICT_BOTH_INPUTS_BY_SHARED_KEY.key -> "true") {
      val e = intercept[AnalysisException](
        UnsupportedOperationChecker.checkStreamStreamJoinWatermarkDirection(join))
      assert(e.getCondition == "STREAM_STREAM_JOIN_WATERMARK_DOES_NOT_BOUND_STATE.EQUALITY_KEY")
    }
  }

  // The warnings that the join output watermark check logs for `plan`, which it does not reject.
  private def assertNoCutoff(
      e: AnalysisException, side: String, subClass: String = "NO_CUTOFF"): Unit =
    checkError(e, condition = s"STREAM_STREAM_JOIN_OUTPUT_WATERMARK_NO_CUTOFF.$subClass",
      sqlState = Some("0A000"), parameters = Map("side" -> side))

  private def joinOutputWatermarkWarnings(plan: LogicalPlan): Seq[String] = {
    val logAppender = new LogAppender("join output watermark")
    withLogAppender(logAppender, level = Some(Level.WARN)) {
      UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(plan)
    }
    logAppender.loggingEvents.map(_.getMessage.getFormattedMessage).toSeq
  }

  // The check only logs its rejection as a warning with the conf that a checkpoint written before
  // this check existed restores. The warning says why the query keeps running and how to fix it.
  test("join output watermark: only a warning with the restored legacy conf") {
    val warnings = withSQLConf(
        SQLConf.STREAMING_JOIN_LEGACY_ALLOW_LATE_ROW_DROP_AFTER_JOIN.key -> "true") {
      joinOutputWatermarkWarnings(Aggregate(Seq(leftTime), Seq(leftTime), keyOnlyJoin))
    }
    assert(warnings.exists(w => w.contains(
      "the state of the left input of a stream-stream join has no cutoff") &&
      w.contains("The query keeps running, as it restarted from a checkpoint written before " +
        "Spark checked for this. To fix it, change the query as described and start it from a " +
        "new checkpoint location.")), warnings)
  }

  // The condition bounds only expiry of the left input, so eviction picks it and the state keeps
  // left rows of any event time. A checkpoint that restores the earlier eviction by the event time
  // keeps that cutoff on it, and so does a condition that bounds the event time too.
  test("join output watermark: an input evicted by another column") {
    val expiry = AttributeReference("ex", TimestampType)()
    def plan(condition: Expression): LogicalPlan = Aggregate(Seq(leftTime), Seq(leftTime),
      joinOf(Seq(leftKey, leftTime, expiry), Seq(rightKey, rightTime), condition))
    val byExpiry = leftKey === rightKey && rightTime >= leftTime && rightTime <= expiry
    val e = intercept[AnalysisException](
      UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(plan(byExpiry)))
    checkError(e,
      condition = "STREAM_STREAM_JOIN_OUTPUT_WATERMARK_NO_CUTOFF.EVICTED_BY_ANOTHER_COLUMN",
      sqlState = Some("0A000"), parameters = Map("side" -> "left", "column" -> "`ex`"))
    withSQLConf(SQLConf.STREAMING_JOIN_LEGACY_EVICT_BY_EVENT_TIME.key -> "true") {
      UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(plan(byExpiry))
    }
    UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(
      plan(byExpiry && leftTime >= rightTime))
  }

  // Only the right input has no cutoff. A union maps the traced columns by position into each of
  // its inputs that holds the join, and a later join traces each of its inputs.
  private val oneSidedJoin = joinOf(Seq(leftKey, leftTime), Seq(rightKey, rightTime),
    leftKey === rightKey && rightTime <= leftTime)
  private val (otherKey, otherTime) = (AttributeReference("ok", IntegerType)(),
    AttributeReference("ot", TimestampType, metadata = watermarkMetadata)())
  Seq[(String, Attribute => LogicalPlan)](
    "a union with a watermarked stream" -> (time => Aggregate(Seq(otherTime), Seq(otherTime),
      Union(Seq(TestStreamingRelation(Seq(otherKey, otherTime)),
        oneSidedJoin.select(leftKey, time))))),
    "a projection to the attributes of a union" -> (time => Aggregate(Seq(otherTime),
      Seq(otherTime), Project(Seq(Alias(leftKey, "ok")(otherKey.exprId),
        Alias(time, "ot")(otherTime.exprId)), oneSidedJoin))),
    "a later join of two projections of one join" -> (time => Join(
      oneSidedJoin.select(leftKey, leftTime), oneSidedJoin.select(rightKey, time), Inner,
      Some(leftKey === rightKey), JoinHint.NONE))
  ).foreach { case (name, plan) =>
    test(s"join output watermark: one-sided range join through $name") {
      UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(plan(leftTime))
      val e = intercept[AnalysisException](
        UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(plan(rightTime)))
      assertNoCutoff(e, "right")
    }
  }
  // Through a stateful operator that does not drop late rows by the traced columns, the check
  // cannot decide which columns of the join reach the later operator, so that path counts no input
  // of the join, and the query runs as before. A path through a deduplication, which drops late
  // rows and is checked itself, ends there.
  Seq[(String, LogicalPlan => LogicalPlan)](
    ("transformWithState without a time mode", scalaTransformWithState(_)),
    ("transformWithState in processing-time mode", scalaTransformWithState(_, ProcessingTime)),
    ("transformWithStateInPandas without a time mode", pythonTransformWithState(_, NoTime)),
    ("flatMapGroupsWithState without a timeout", TestFlatMapGroupsWithState(null, att, att,
      Seq(att), Seq(att), att, null, Append, isMapGroupsWithState = false,
      GroupStateTimeout.NoTimeout, _)),
    ("applyInPandasWithState without a timeout", FlatMapGroupsInPandasWithState(Literal(1),
      Seq(leftKey), Seq(att), new StructType(), Append, GroupStateTimeout.NoTimeout, _))
  ).foreach { case (name, operator) =>
    test(s"join output watermark: one-sided range join through $name") {
      UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(
        Aggregate(Seq(leftTime), Seq(leftTime), Deduplicate(Seq(leftTime),
          oneSidedJoin.select(leftKey, leftTime))))
      Seq(oneSidedJoin.select(leftKey, leftTime), oneSidedJoin.select(rightKey, rightTime))
        .foreach { narrowed =>
          // The union reads the operator's output as a TIMESTAMP.
          val output = operator(narrowed)
          UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(
            Aggregate(Seq(otherTime), Seq(otherTime), Union(Seq(
              TestStreamingRelation(Seq(otherTime)), Project(Seq(Alias(Cast(
                output.output.head, TimestampType, Some("UTC")), "ot")()), output)))))
        }
    }
  }

  // A generated column is computed only from the columns its generator reads, so the trace goes
  // on through them: a time generated from the left time, which the output watermark covers, is
  // accepted, and one generated from the right time is rejected, naming the right input.
  test("join output watermark: one-sided range join through a generator") {
    val generatedTime = AttributeReference("gt", TimestampType, metadata = watermarkMetadata)()
    def generatedFrom(time: Attribute): LogicalPlan = Aggregate(Seq(generatedTime),
      Seq(generatedTime), Generate(Explode(CreateArray(Seq(time))), Nil, outer = false, None,
        Seq(generatedTime), oneSidedJoin.select(leftKey, leftTime, rightTime)))
    UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(generatedFrom(leftTime))
    val e = intercept[AnalysisException](
      UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(generatedFrom(rightTime)))
    assertNoCutoff(e, "right")
  }

  // A generator passes the columns it does not generate through, so the trace goes on with them
  // as they are: a passed-through right time is rejected, naming the right input, and a
  // passed-through left time is accepted, whichever input's key the generator reads.
  test("join output watermark: one-sided range join through a generator that passes a time") {
    val generated = AttributeReference("g", IntegerType)()
    def passing(time: Attribute, key: Attribute, inline: Boolean): LogicalPlan = {
      val generator = if (inline) {
        Inline(CreateArray(Seq(CreateNamedStruct(Seq(Literal("g"), key)))))
      } else {
        Explode(CreateArray(Seq(key)))
      }
      Aggregate(Seq(time), Seq(time), Generate(generator, Nil, outer = false, None,
        Seq(generated), oneSidedJoin.select(leftKey, rightKey, time)))
    }
    Seq(false, true).foreach { inline =>
      UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(
        passing(leftTime, rightKey, inline))
      val e = intercept[AnalysisException](UnsupportedOperationChecker
        .checkStreamStreamJoinOutputWatermark(passing(rightTime, leftKey, inline)))
      assertNoCutoff(e, "right")
    }
  }

  private def rejectedOnRight(plan: LogicalPlan): Unit = {
    val e = intercept[AnalysisException](
      UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(plan))
    assertNoCutoff(e, "right")
  }

  // A window on a time that a projection computes from a value that a lower projection builds
  // over `join`.
  private def windowOnBuiltValue(
      join: LogicalPlan, value: Expression, read: Expression => Expression): LogicalPlan = {
    val built = Alias(value, "v")()
    val time = Alias(read(built.toAttribute), "t")(explicitMetadata = Some(watermarkMetadata))
    Aggregate(Seq(time.toAttribute), Seq(time.toAttribute),
      Project(Seq(time), Project(Seq(built), join)))
  }
  private def struct(values: Expression*): Expression =
    CreateNamedStruct(values.zipWithIndex.flatMap { case (v, i) => Seq(Literal(s"f$i"), v) })
  private def field(ordinal: Int)(value: Expression): Expression =
    GetStructField(value, ordinal, None)
  private def element(value: Expression): Expression = GetArrayItem(value, Literal(0))

  // A time computed only from the columns of one input of the join counts that input, however
  // it is computed: through a struct or an array that the query builds, a shift, or a function
  // over a struct or array column of the input. A time computed from columns of both inputs counts
  // no input, as the check cannot tell which input's value it carries, even when the right time
  // is one of those columns, and so does a time computed from such a value.
  test("join output watermark: a value computed from columns of both inputs") {
    val second = Literal(1000000L, DayTimeIntervalType())
    val rightTimes = AttributeReference("rts", ArrayType(TimestampType))()
    val join = joinOf(Seq(leftKey, leftTime), Seq(rightKey, rightTime, rightTimes),
      leftKey === rightKey && rightTime <= leftTime)
    Seq[(Expression, Expression => Expression)](
      (struct(leftTime, rightKey), field(0)),
      (struct(leftTime, rightTime), field(1)),
      (CreateArray(Seq(leftTime, rightTime)), element),
      (CreateArray(Seq(leftTime, rightTime)), ArrayMax(_)),
      (Greatest(Seq(leftTime, rightTime)), identity),
      (CaseWhen(Seq((rightKey === Literal(1)) -> leftTime),
        TimestampAddInterval(leftTime, second, Some("UTC"))), identity)
    ).foreach { case (value, read) =>
      UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(
        windowOnBuiltValue(join, value, read))
    }
    Seq[(Expression, Expression => Expression)](
      (TimestampAddInterval(rightTime, second, Some("UTC")), identity),
      (struct(rightTime, rightKey), field(0)),
      (CreateArray(Seq(rightTime)), element),
      (rightTimes, ArrayMax(_))
    ).foreach { case (value, read) =>
      rejectedOnRight(windowOnBuiltValue(join, value, read))
    }
    // A value computed from an undecided value is undecided too, also when a generator keeps the
    // two computations apart, so that the later one reads the right time directly.
    val generated = AttributeReference("g", TimestampType)()
    def throughGenerator(inner: Expression): LogicalPlan = {
      val time = Alias(Greatest(Seq(generated, rightTime)), "t")(
        explicitMetadata = Some(watermarkMetadata))
      Aggregate(Seq(time.toAttribute), Seq(time.toAttribute), Project(Seq(time),
        Generate(Explode(CreateArray(Seq(inner))), Nil, outer = false, None, Seq(generated), join)))
    }
    UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(
      throughGenerator(Greatest(Seq(leftTime, rightTime))))
    rejectedOnRight(throughGenerator(TimestampAddInterval(rightTime, second, Some("UTC"))))
  }

  // A column that inline generates comes from the array it reads, so it counts the input whose
  // columns build that array, or the input that outputs an array column, and none when the array
  // is built from columns of both inputs.
  test("join output watermark: one-sided range join through inline over built structs") {
    val generatedTime = AttributeReference("gt", TimestampType, metadata = watermarkMetadata)()
    val generatedKey = AttributeReference("gk", IntegerType)()
    def inlined(time: Attribute, key: Attribute): LogicalPlan = Aggregate(Seq(generatedTime),
      Seq(generatedTime), Generate(Inline(CreateArray(Seq(CreateNamedStruct(Seq(
        Literal("t"), time, Literal("k"), key))))), Nil, outer = false, None,
        Seq(generatedTime, generatedKey), oneSidedJoin))
    Seq(inlined(leftTime, rightKey), inlined(rightTime, leftKey), inlined(leftTime, leftKey))
      .foreach(UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark)
    val structType = new StructType().add("t", TimestampType, nullable = true, watermarkMetadata)
    val rightArray = AttributeReference("ra", ArrayType(structType))()
    Seq(inlined(rightTime, rightKey),
      Aggregate(Seq(generatedTime), Seq(generatedTime), Generate(Inline(rightArray), Nil,
        outer = false, None, Seq(generatedTime), joinOf(Seq(leftKey, leftTime),
          Seq(rightKey, rightTime, rightArray), leftKey === rightKey && rightTime <= leftTime)))
    ).foreach(rejectedOnRight)
  }

  // Spark fails the query when transformWithState emits a row at or below the watermark in the
  // event-time column it names, so the path ends there. transformWithState's own check still
  // traces its input: over a key-only join, it is rejected, naming the left input.
  test("join output watermark: the event-time column that transformWithState names") {
    val delay = new CalendarInterval(0, 0, 1000000L)
    def countByNamedTime(transformWithState: LogicalPlan, named: Attribute): LogicalPlan = {
      val update = UpdateEventTimeWatermarkColumn(named, Some(delay), transformWithState)
      val time = update.output.find(_.exprId == named.exprId).get
      Aggregate(Seq(time), Seq(time), update)
    }
    val outTime = Alias(Literal(0L, TimestampType), "outTime")()
    def scalaPlan(child: LogicalPlan): LogicalPlan = countByNamedTime(
      SerializeFromObject(Seq(outTime), scalaTransformWithState(child, EventTime)),
      outTime.toAttribute)
    val narrowed = oneSidedJoin.select(leftKey, leftTime)
    UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(scalaPlan(narrowed))
    UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(
      countByNamedTime(pythonTransformWithState(narrowed, EventTime), att))
    val e = intercept[AnalysisException](
      UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(scalaPlan(keyOnlyJoin)))
    assertNoCutoff(e, "left")
  }

  // The check cannot see which input columns an operator that computes new columns, here
  // mapInPandas, computes them from, so a computed time counts no input of the join, whichever
  // input the operator reads. A column it does not compute is still traced.
  test("join output watermark: one-sided range join through an operator that computes columns") {
    val mappedTime = AttributeReference("mt", TimestampType, metadata = watermarkMetadata)()
    def countMapped(child: LogicalPlan): LogicalPlan = Aggregate(Seq(mappedTime),
      Seq(mappedTime), MapInPandas(Literal(1), Seq(mappedTime), child, isBarrier = false, None))
    Seq(oneSidedJoin.select(leftKey, leftTime), oneSidedJoin.select(rightKey, rightTime))
      .foreach(narrowed =>
        UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(countMapped(narrowed)))
    val e = intercept[AnalysisException](UnsupportedOperationChecker
      .checkStreamStreamJoinOutputWatermark(Aggregate(Seq(rightTime), Seq(rightTime),
        Filter(Literal(true), oneSidedJoin))))
    assertNoCutoff(e, "right")
  }

  // With a watermark in the join keys, eviction removes the rows of each input by its key at the
  // position that eviction uses, and the check does not decide such an input, whatever the key:
  // for the input's event time plus one constant that moves it forward, the join's output
  // watermark accounts for the shift (SPARK-62839), and other keys are not checked yet
  // (SPARK-62766). So none of these joins is rejected or warned about, although no range bounds
  // the right input, including a join whose only equality is the shifted key.
  test("join output watermark: a join with a watermark in its keys") {
    val utc = Some("UTC")
    val second = Literal(1000000L, DayTimeIntervalType())
    val windowType = new StructType().add("start", TimestampType).add("end", TimestampType)
    val rightWindow = AttributeReference("rw", windowType, metadata = watermarkMetadata)()
    val rightTs = AttributeReference("rs", TimestampType)()
    def accepted(right: Seq[Attribute], condition: Expression, time: Attribute): Unit =
      assert(joinOutputWatermarkWarnings(Aggregate(Seq(time), Seq(time),
        joinOf(Seq(leftKey, leftTime), right, condition))).isEmpty)
    Seq[Expression](rightTime, TimestampAddInterval(rightTime, second, utc),
      TimestampAdd("SECOND", Literal(1L), rightTime, utc),
      TimestampAdd("HOUR", Literal(24L), rightTime, Some("America/Los_Angeles")),
      TimestampAddInterval(rightTime, Literal(new CalendarInterval(1, 0, 0)), utc),
      TimestampAddInterval(rightTime, Literal(-1000000L, DayTimeIntervalType()), utc)
    ).foreach { key =>
      accepted(Seq(rightKey, rightTime), leftKey === rightKey && leftTime === key, rightTime)
    }
    accepted(Seq(rightKey, rightTime, rightTs), leftKey === rightKey && leftTime === rightTs,
      rightTime)
    Seq("start", "end").foreach { field =>
      val key = GetStructField(rightWindow, windowType.fieldIndex(field), Some(field))
      accepted(Seq(rightKey, rightWindow), leftKey === rightKey && leftTime === key, rightWindow)
    }
    accepted(Seq(rightKey, rightTime), leftTime === TimestampAddInterval(rightTime, second, utc),
      rightTime)
  }

  // A checkpoint written before SPARK-62839 restores its legacy conf as true, which keeps the join
  // reporting the watermark itself as the state watermark of an input evicted by its event time
  // shifted forward. For such an input, the check logs a warning exactly where the join would
  // otherwise have lowered that state watermark, and only when the later operator reads that
  // event time and takes its watermark from the join's output watermark.
  test("join output watermark: a shifted key under a restored checkpoint") {
    val utc = Some("UTC")
    val second = Literal(1000000L, DayTimeIntervalType())
    val shifted = TimestampAddInterval(rightTime, second, utc)
    def warnings(key: Expression, time: Attribute = rightTime): Seq[String] =
      joinOutputWatermarkWarnings(Aggregate(Seq(time), Seq(time), joinOf(Seq(leftKey, leftTime),
        Seq(rightKey, rightTime), leftKey === rightKey && leftTime === key))).filter(_.contains(
          "This query restarted from a checkpoint written before Spark accounted for such a shift"))
    withSQLConf(SQLConf.STREAMING_JOIN_LEGACY_IGNORE_KEY_SHIFT_IN_STATE_WATERMARK.key -> "true") {
      Seq[Expression](shifted, TimestampAdd("SECOND", Literal(1L), rightTime, utc),
        TimestampAddInterval(rightTime, Literal(86400000000L, DayTimeIntervalType()),
          Some("America/Los_Angeles"))
      ).foreach { key =>
        val keyWarnings = warnings(key)
        assert(keyWarnings.size == 1 && keyWarnings.head.contains(
          s"The state of the right input of a stream-stream join is evicted by its join key " +
            s"${key.sql}, which is its event time rt shifted forward") &&
          keyWarnings.head.contains("start the query from a new checkpoint location"),
          keyWarnings)
      }
      Seq[Expression](rightTime, TimestampAdd("DAY", Literal(1L), rightTime, utc),
        TimestampAddInterval(rightTime, Literal(new CalendarInterval(1, 0, 0)), utc),
        TimestampAddInterval(rightTime, Literal(-1000000L, DayTimeIntervalType()), utc)
      ).foreach(key => assert(warnings(key).isEmpty))
      assert(warnings(shifted, time = leftTime).isEmpty)
      withSQLConf(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> "false") {
        assert(warnings(shifted).isEmpty)
      }
    }
    assert(warnings(shifted).isEmpty)
  }

  // An input whose event time is only nested, joined on a watermarked key, is evicted by that
  // key, so the check does not decide it: it neither rejects it nor logs anything.
  test("join output watermark: a nested event time with a watermarked key") {
    val structType = new StructType().add("rt", TimestampType, nullable = true, watermarkMetadata)
    val payload = AttributeReference("payload", structType)()
    val nestedTime = GetStructField(payload, 0, Some("rt"))
    val join = joinOf(Seq(leftKey, leftTime), Seq(rightKey, payload), leftKey === rightKey &&
      leftTime === TimestampAddInterval(nestedTime, Literal(1000000L, DayTimeIntervalType()),
        Some("UTC")))
    val time = Alias(nestedTime, "t")(explicitMetadata = Some(watermarkMetadata))
    assert(joinOutputWatermarkWarnings(Aggregate(Seq(time.toAttribute), Seq(time.toAttribute),
      Project(Seq(time), join))).isEmpty)
  }

  // Each level of the stack computes the least and the greatest of the two columns below, so two
  // computed columns read each column below. The trace traces each node and column set once, so
  // it takes time linear in the depth, and it keeps its verdicts: the stack over both inputs
  // counts no input, and the stack over the right input only counts the right input.
  test("join output watermark: a deep stack of projections that read shared columns") {
    def stack(first: Attribute, second: Attribute): LogicalPlan = {
      var plan: LogicalPlan = oneSidedJoin
      var columns = (first, second)
      (1 to 30).foreach { level =>
        val least = Alias(Least(Seq(columns._1, columns._2)), s"least$level")()
        val greatest = Alias(Greatest(Seq(columns._1, columns._2)), s"greatest$level")()
        plan = Project(Seq(least, greatest), plan)
        columns = (least.toAttribute, greatest.toAttribute)
      }
      val time = Alias(columns._1, "t")(explicitMetadata = Some(watermarkMetadata))
      Aggregate(Seq(time.toAttribute), Seq(time.toAttribute), Project(Seq(time), plan))
    }
    UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(stack(leftTime, rightTime))
    rejectedOnRight(stack(rightTime, rightTime))
  }

  // A later stream-stream join whose input keeps two event-time columns fails in planning with
  // MULTIPLE_EVENT_TIME_COLUMNS, so the check leaves it to that error. With only the first
  // event-time column counting, the later join is checked, and as its keys have a watermark, the
  // check does not decide its input.
  test("join output watermark: a later join whose input has two event-time columns") {
    val plan = Aggregate(Seq(leftTime), Seq(leftTime), Join(joinOf(Seq(leftKey, leftTime),
        Seq(rightKey, rightTime), leftKey === rightKey && leftTime === rightTime),
      TestStreamingRelation(Seq(thirdKey, thirdTime)), Inner,
      Some(leftKey === thirdKey && TimestampAddInterval(leftTime,
        Literal(1000000L, DayTimeIntervalType()), Some("UTC")) === thirdTime), JoinHint.NONE))
    assert(joinOutputWatermarkWarnings(plan).isEmpty)
    withSQLConf(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> "false") {
      assert(joinOutputWatermarkWarnings(plan).isEmpty)
    }
  }

  // Eviction derives no cutoff through unix_micros under the rule that a checkpoint written before
  // SPARK-62662 restores, and neither does the check.
  test("join output watermark: a range through unix_micros under the restored legacy rule") {
    val plan = Aggregate(Seq(rightTime), Seq(rightTime), joinOf(Seq(leftKey, leftTime),
      Seq(rightKey, rightTime), leftKey === rightKey &&
        UnixMicros(rightTime) > UnixMicros(leftTime) - Literal(3600000000L)))
    UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(plan)
    withSQLConf(
        SQLConf.STREAMING_JOIN_LEGACY_DERIVE_NO_CUTOFF_THROUGH_UNIX_TIME_FUNCTIONS.key -> "true") {
      val e = intercept[AnalysisException](
        UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(plan))
      assertNoCutoff(e, "right")
    }
  }

  // The left input has its time only in a struct: eviction only uses a top-level event-time
  // column, so that input has no cutoff, even when a range bounds an unwatermarked copy of its
  // time. With no watermark metadata in the struct, the input has no event time. The time read
  // above the join is an event time either way.
  private def timeFromStruct(fieldMetadata: Metadata, holder: String, withCopy: Boolean) = {
    val structType = new StructType().add("lt", TimestampType, nullable = true, fieldMetadata)
    val payload = AttributeReference("payload", holder match {
      case "an array" => ArrayType(structType)
      case "a map" => MapType(StringType, structType)
      case "a struct" => new StructType().add("inner", structType)
      case _ => structType
    })()
    val struct = holder match {
      case "an array" => GetArrayItem(payload, Literal(0))
      case "a map" => GetMapValue(payload, Literal("k"))
      case "a struct" => GetStructField(payload, 0, Some("inner"))
      case _ => payload
    }
    val copy = AttributeReference("lc", TimestampType)()
    val join = joinOf(Seq(leftKey, payload) ++ Seq(copy).filter(_ => withCopy),
      Seq(rightKey, rightTime),
      if (withCopy) leftKey === rightKey && copy > rightTime else leftKey === rightKey)
    val time = Alias(GetStructField(struct, 0, Some("lt")), "t")(
      explicitMetadata = Some(watermarkMetadata))
    Aggregate(Seq(time.toAttribute), Seq(time.toAttribute), Project(Seq(time), join))
  }
  Seq(("a struct", "", false), ("a struct inside an array", "an array", false),
    ("a struct inside a map", "a map", false), ("a struct inside a struct", "a struct", false),
    ("a struct next to an unwatermarked copy that a range bounds", "", true)
  ).foreach { case (name, holder, withCopy) =>
    test(s"join output watermark: key-only join of an input with its time only in $name") {
      val e = intercept[AnalysisException](
        UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(
          timeFromStruct(watermarkMetadata, holder, withCopy)))
      assertNoCutoff(e, "left", "NESTED_EVENT_TIME")
    }
  }
  test("join output watermark: accept a join of an input with a struct without an event time") {
    UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(
      timeFromStruct(Metadata.empty, holder = "", withCopy = false))
  }

  // A path ends at another operator that drops late rows only if its own check traces the
  // columns of the path. A time in a struct through a deduplication, which passes its input's
  // columns through, is still traced. Through an aggregation that extracts the time from a struct
  // it groups by, a stateful operator that does not drop late rows by the traced columns, the
  // path counts no input.
  test("join output watermark: an event time in a struct past another late-dropping operator") {
    def struct(time: Attribute, name: String): Alias =
      Alias(CreateNamedStruct(Seq(Literal(time.name), time)), name)()
    def field(struct: Attribute): Alias = Alias(GetStructField(struct, 0, None), "t")()
    def groupBy(time: NamedExpression, child: LogicalPlan): Aggregate =
      Aggregate(Seq(time.toAttribute), Seq(time.toAttribute), Project(Seq(time), child))
    val payload = struct(leftTime, "payload")
    val deduplicated = Deduplicate(Seq(leftKey), Project(Seq(leftKey, payload), keyOnlyJoin))
    val s = struct(rightTime, "s")
    val extracted = field(s.toAttribute)
    val aggregated = Aggregate(Seq(leftTime, s.toAttribute), Seq(leftTime, extracted),
      Project(Seq(leftTime, s), oneSidedJoin))
    val e = intercept[AnalysisException](UnsupportedOperationChecker
      .checkStreamStreamJoinOutputWatermark(groupBy(field(payload.toAttribute), deduplicated)))
    assertNoCutoff(e, "left")
    UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(
      Aggregate(Seq(extracted.toAttribute), Seq(extracted.toAttribute), aggregated))
  }

  private def pythonTransformWithState(child: LogicalPlan, timeMode: TimeMode) =
    TransformWithStateInPySpark(Literal(1), 1, Seq(att), Append, timeMode,
      TransformWithStateInPySpark.UserFacingDataType.PANDAS, child, hasInitialState = false,
      LocalRelation(Seq.empty[Attribute]), 0, new StructType())

  private def scalaTransformWithState(
      child: LogicalPlan, timeMode: TimeMode = NoTime): TransformWithState = {
    val statefulProcessor = new StatefulProcessor[Any, Any, Any] {
      override def init(outputMode: OutputMode, timeMode: TimeMode): Unit = {}

      override def handleInputRows(
          key: Any,
          inputRows: Iterator[Any],
          timerValues: TimerValues): Iterator[Any] = Iterator.empty
    }
    val keyEncoder = ExpressionEncoder(new StructType().add("a", IntegerType))
      .asInstanceOf[ExpressionEncoder[Any]]
    new TransformWithState(
      keyDeserializer = attribute,
      valueDeserializer = attribute,
      groupingAttributes = Seq(attribute),
      dataAttributes = Seq(attribute),
      statefulProcessor = statefulProcessor,
      timeMode = timeMode,
      outputMode = Update,
      keyEncoder = keyEncoder,
      outputObjAttr = attribute,
      child = child,
      hasInitialState = false,
      initialStateGroupingAttrs = Seq(attribute),
      initialStateDataAttrs = Seq(attribute),
      initialStateDeserializer = attribute,
      initialState = LocalRelation(Seq.empty[Attribute]))
  }

  /*
    =======================================================================================
                                     TESTING FUNCTIONS
    =======================================================================================
   */

  /**
   * Test that an unary operator correctly fails support check when it has a streaming child plan,
   * but not when it has batch child plan. There can be batch sub-plans inside a streaming plan,
   * so it is valid for the operator to have a batch child plan.
   *
   * This test wraps the logical plan in a fake operator that makes the whole plan look like
   * a streaming plan even if the child plan is a batch plan. This is to test that the operator
   * supports having a batch child plan, forming a batch subplan inside a streaming plan.
   */
  def testUnaryOperatorInStreamingPlan(
      operationName: String,
      logicalPlanGenerator: LogicalPlan => LogicalPlan,
      outputMode: OutputMode = Append,
      expectedMsg: String = "",
      condition: String = ""): Unit = {

    val expectedMsgs = if (expectedMsg.isEmpty) Seq(operationName) else Seq(expectedMsg)

    assertNotSupportedInStreamingPlan(
      s"$operationName with stream relation",
      wrapInStreaming(logicalPlanGenerator(streamRelation)),
      outputMode,
      expectedMsgs,
      condition)

    assertSupportedInStreamingPlan(
      s"$operationName with batch relation",
      wrapInStreaming(logicalPlanGenerator(batchRelation)),
      outputMode)
  }


  /**
   * Test that a binary operator correctly fails support check when it has combinations of
   * streaming and batch child plans. There can be batch sub-plans inside a streaming plan,
   * so it is valid for the operator to have a batch child plan.
   */
  def testBinaryOperationInStreamingPlan(
      operationName: String,
      planGenerator: (LogicalPlan, LogicalPlan) => LogicalPlan,
      outputMode: OutputMode = Append,
      streamStreamSupported: Boolean = true,
      streamBatchSupported: Boolean = true,
      batchStreamSupported: Boolean = true,
      expectedMsg: String = ""): Unit = {

    val expectedMsgs = if (expectedMsg.isEmpty) Seq(operationName) else Seq(expectedMsg)

    if (streamStreamSupported) {
      assertSupportedInStreamingPlan(
        s"$operationName with stream-stream relations",
        planGenerator(streamRelation, streamRelation),
        outputMode)
    } else {
      // Only the checks at query start, which also reject such a join for a query restarted
      // from a checkpoint of an earlier version, for which the watermark direction check warns.
      assertNotSupportedInStreamingPlan(
        s"$operationName with stream-stream relations",
        planGenerator(streamRelation, streamRelation),
        outputMode,
        expectedMsgs,
        atStartOnly = true)
    }

    if (streamBatchSupported) {
      assertSupportedInStreamingPlan(
        s"$operationName with stream-batch relations",
        planGenerator(streamRelation, batchRelation),
        outputMode)
    } else {
      assertNotSupportedInStreamingPlan(
        s"$operationName with stream-batch relations",
        planGenerator(streamRelation, batchRelation),
        outputMode,
        expectedMsgs)
    }

    if (batchStreamSupported) {
      assertSupportedInStreamingPlan(
        s"$operationName with batch-stream relations",
        planGenerator(batchRelation, streamRelation),
        outputMode)
    } else {
      assertNotSupportedInStreamingPlan(
        s"$operationName with batch-stream relations",
        planGenerator(batchRelation, streamRelation),
        outputMode,
        expectedMsgs)
    }

    assertSupportedInStreamingPlan(
      s"$operationName with batch-batch relations",
      planGenerator(batchRelation, batchRelation),
      outputMode)
  }

  /** Test output mode with and without aggregation in the streaming plan */
  def testOutputMode(
      outputMode: OutputMode,
      shouldSupportAggregation: Boolean,
      shouldSupportNonAggregation: Boolean): Unit = {

    // aggregation
    if (shouldSupportAggregation) {
      assertSupportedInStreamingPlan(
        s"$outputMode output mode - aggregation",
        streamRelation.groupBy("a")("count(*)"),
        outputMode = outputMode)
    } else {
      assertOutputModeNotSupportedInStreamingPlan(
        s"$outputMode output mode - aggregation without watermark",
        streamRelation.groupBy("a")("count(*)"),
        outputMode,
        "streaming aggregations without watermark")
    }

    // non aggregation
    if (shouldSupportNonAggregation) {
      assertSupportedInStreamingPlan(
        s"$outputMode output mode - no aggregation",
        streamRelation.where($"a" > 1),
        outputMode = outputMode)
    } else {
      assertOutputModeNotSupportedInStreamingPlan(
        s"$outputMode output mode - no aggregation",
        streamRelation.where($"a" > 1),
        outputMode,
        "no streaming aggregations")
    }
  }

  /**
   * Assert that the logical plan is supported as subplan insider a streaming plan.
   *
   * To test this correctly, the given logical plan is wrapped in a fake operator that makes the
   * whole plan look like a streaming plan. Otherwise, a batch plan may throw not supported
   * exception simply for not being a streaming plan, even though that plan could exist as batch
   * subplan inside some streaming plan.
   */
  def assertSupportedInStreamingPlan(
      name: String,
      plan: LogicalPlan,
      outputMode: OutputMode,
      configs: (String, String)*): Unit = {
    test(s"streaming plan - $name: supported") {
      withSQLConf(configs: _*) {
        checkStreamingPlan(plan, outputMode)
      }
    }
  }

  // The checks at query start, and the watermark direction check, which runs when the execution
  // of each run starts, see StreamStreamJoinWatermarkDirectionStartupCheck, or at the run's first
  // micro-batch when that optimization fails, see IncrementalExecution.
  private def checkStreamingPlan(plan: LogicalPlan, outputMode: OutputMode): Unit = {
    UnsupportedOperationChecker.checkForStreaming(wrapInStreaming(plan), outputMode)
    UnsupportedOperationChecker.checkStreamStreamJoinWatermarkDirection(plan)
  }

  /** Assert that the logical plan is supported for continuous processing mode */
  def assertSupportedForContinuousProcessing(
    name: String,
    plan: LogicalPlan,
    outputMode: OutputMode): Unit = {
    test(s"continuous processing - $name: supported") {
      UnsupportedOperationChecker.checkForContinuous(plan, outputMode)
    }
  }

  /** Assert that the logical plan is supported for real-time mode */
  def assertSupportedForRealTime(name: String, plan: LogicalPlan, outputMode: OutputMode): Unit = {
    test(s"real-time trigger - $name: supported") {
      UnsupportedOperationChecker.checkAdditionalRealTimeModeConstraints(plan, outputMode)
    }
  }

  /**
   * Assert that the logical plan is not supported inside a streaming plan with the
   * real-time trigger.
   */
  def assertNotSupportedForRealTime(
      name: String,
      plan: LogicalPlan,
      outputMode: OutputMode,
      condition: String): Unit = {
    testError(
      s"real-time trigger - $name: not supported",
      Seq("Streaming real-time mode"),
      condition
    ) {
      UnsupportedOperationChecker.checkAdditionalRealTimeModeConstraints(plan, outputMode)
    }
  }

  /**
   * Assert that the logical plan is not supported inside a streaming plan.
   *
   * To test this correctly, the given logical plan is wrapped in a fake operator that makes the
   * whole plan look like a streaming plan. Otherwise, a batch plan may throw not supported
   * exception simply for not being a streaming plan, even though that plan could exist as batch
   * subplan inside some streaming plan.
   */
  def assertNotSupportedInStreamingPlan(
      name: String,
      plan: LogicalPlan,
      outputMode: OutputMode,
      expectedMsgs: Seq[String],
      condition: String = "",
      atStartOnly: Boolean = false): Unit = {
    testError(
      s"streaming plan - $name: not supported",
      expectedMsgs :+ "streaming" :+ "DataFrame" :+ "Dataset" :+ "not supported",
      condition) {
      if (atStartOnly) {
        UnsupportedOperationChecker.checkForStreaming(wrapInStreaming(plan), outputMode)
      } else {
        checkStreamingPlan(plan, outputMode)
      }
    }
  }

  /**
   * Assert that output model is not supported in streaming plan.
   */
  def assertOutputModeNotSupportedInStreamingPlan(
      name: String,
      plan: LogicalPlan,
      outputMode: OutputMode,
      operation: String): Unit = {
    test(s"streaming plan - $name: not supported") {
      checkError(
        exception = intercept[AnalysisException] {
          UnsupportedOperationChecker.checkForStreaming(wrapInStreaming(plan), outputMode)
        },
        condition = "STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION",
        sqlState = "42KDE",
        parameters = Map(
          "outputMode" -> outputMode.toString.toLowerCase(Locale.ROOT),
          "operation" -> operation))
    }
  }

  /** Assert that the logical plan is supported as a batch plan */
  def assertSupportedInBatchPlan(name: String, plan: LogicalPlan): Unit = {
    test(s"batch plan - $name: supported") {
      UnsupportedOperationChecker.checkForBatch(plan)
    }
  }

  /** Assert that the logical plan is not supported as a batch plan */
  def assertNotSupportedInBatchPlan(
      name: String,
      plan: LogicalPlan,
      expectedMsgs: Seq[String]): Unit = {
    testError(s"batch plan - $name: not supported", expectedMsgs) {
      UnsupportedOperationChecker.checkForBatch(plan)
    }
  }


  def assertPassOnGlobalWatermarkLimit(
      testNamePostfix: String,
      plan: LogicalPlan,
      outputMode: OutputMode): Unit = {
    testGlobalWatermarkLimit(testNamePostfix, plan, expectFailure = false, outputMode)
  }

  def assertFailOnGlobalWatermarkLimit(
      testNamePostfix: String,
      plan: LogicalPlan,
      outputMode: OutputMode): Unit = {
    testGlobalWatermarkLimit(testNamePostfix, plan, expectFailure = true, outputMode)
  }

  def testGlobalWatermarkLimit(
      testNamePostfix: String,
      plan: LogicalPlan,
      expectFailure: Boolean,
      outputMode: OutputMode): Unit = {
    test(s"Global watermark limit - $testNamePostfix") {
      if (expectFailure) {
        val e = intercept[AnalysisException] {
          UnsupportedOperationChecker.checkStreamingQueryGlobalWatermarkLimit(
            wrapInStreaming(plan), outputMode)
        }
        assert(e.message.contains("Detected chained stateful operators that can return wrong"))
        assert(e.message.contains("To fix the query"))
      } else {
        UnsupportedOperationChecker.checkStreamingQueryGlobalWatermarkLimit(
          wrapInStreaming(plan), outputMode)
      }
    }
  }

  /**
   * Test whether the body of code will fail. If it does fail, then check if it has expected
   * messages.
   */
  def testError(
      testName: String,
      expectedMsgs: Seq[String],
      condition: String = "")(testBody: => Unit): Unit = {

    test(testName) {
      val e = intercept[AnalysisException] {
        testBody
      }
      expectedMsgs.foreach { m =>
        if (!e.getMessage.toLowerCase(Locale.ROOT).contains(m.toLowerCase(Locale.ROOT))) {
          fail(s"Exception message should contain: '$m', " +
            s"actual exception message:\n\t'${e.getMessage}'")
        }
      }
      if (!condition.isEmpty) {
        assert(e.getCondition == condition)
      }
    }
  }

  def wrapInStreaming(plan: LogicalPlan): LogicalPlan = {
    new StreamingPlanWrapper(plan)
  }

  case class StreamingPlanWrapper(child: LogicalPlan) extends UnaryNode {
    override def output: Seq[Attribute] = child.output
    override def isStreaming: Boolean = true
    override protected def withNewChildInternal(newChild: LogicalPlan): StreamingPlanWrapper =
      copy(child = newChild)
  }

  case class TestStreamingRelation(output: Seq[Attribute]) extends LeafNode {
    def this(attribute: Attribute) = this(Seq(attribute))
    override def isStreaming: Boolean = true
  }

  case class TestStreamingRelationV2(output: Seq[Attribute]) extends LeafNode {
    def this(attribute: Attribute) = this(Seq(attribute))
    override def isStreaming: Boolean = true
    override def nodeName: String = "StreamingRelationV2"
  }
}

object TestFlatMapGroupsWithState {

  // scalastyle:off
  // Creating an apply constructor here as we changed the class by adding more fields
  def apply(func: (Any, Iterator[Any], LogicalGroupState[Any]) => Iterator[Any],
      keyDeserializer: Expression,
      valueDeserializer: Expression,
      groupingAttributes: Seq[Attribute],
      dataAttributes: Seq[Attribute],
      outputObjAttr: Attribute,
      stateEncoder: ExpressionEncoder[Any],
      outputMode: OutputMode,
      isMapGroupsWithState: Boolean = false,
      timeout: GroupStateTimeout,
      child: LogicalPlan): FlatMapGroupsWithState = {

    val attribute = AttributeReference("a", IntegerType, nullable = true)()
    val batchRelation = LocalRelation(attribute)
    new FlatMapGroupsWithState(
      func,
      keyDeserializer,
      valueDeserializer,
      groupingAttributes,
      dataAttributes,
      outputObjAttr,
      stateEncoder,
      outputMode,
      isMapGroupsWithState,
      timeout,
      false,
      groupingAttributes,
      dataAttributes,
      valueDeserializer,
      batchRelation,
      child
    )
  }
  // scalastyle:on
}
