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
import java.util.{Locale, UUID}

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.{CatalogStorageFormat, CatalogTable, CatalogTableType}
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.encoders.ExpressionEncoder
import org.apache.spark.sql.catalyst.expressions.{Add, Alias, Attribute, AttributeReference, CaseWhen, CreateNamedStruct, Expression, GetStructField, KnownNullable, LessThan, Literal, MonotonicallyIncreasingID, NamedExpression, PreciseTimestampConversion, Remainder, Subtract, TimestampAdd, TimestampAddInterval, TimestampAddYMInterval, UnixSeconds}
import org.apache.spark.sql.catalyst.expressions.aggregate.Count
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.streaming.InternalOutputModes._
import org.apache.spark.sql.catalyst.util.DateTimeConstants.MICROS_PER_SECOND
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.{GroupStateTimeout, OutputMode, StatefulProcessor, TimeMode, TimerValues}
import org.apache.spark.sql.types.{DoubleType, IntegerType, LongType, MetadataBuilder, StructType, TimestampType}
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
  // Only supported when `spark.sql.streaming.statefulOperator.correctnessCheck` is disabled.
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
      outputMode = outputMode,
      SQLConf.STATEFUL_OPERATOR_CHECK_CORRECTNESS_ENABLED.key -> "false")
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
  // Only supported when `spark.sql.streaming.statefulOperator.correctnessCheck` is disabled.
  assertSupportedInStreamingPlan(
    "flatMapGroupsWithState - multiple flatMapGroupsWithStates on streaming relation and all are " +
      "in append mode",
    TestFlatMapGroupsWithState(null, att, att, Seq(att), Seq(att), att, null, Append,
      isMapGroupsWithState = false, null,
      TestFlatMapGroupsWithState(null, att, att, Seq(att), Seq(att), att, null, Append,
        isMapGroupsWithState = false, null, streamRelation)),
    outputMode = Append,
    SQLConf.STATEFUL_OPERATOR_CHECK_CORRECTNESS_ENABLED.key -> "false")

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
    def withWatermark(time: Attribute, watermark: Boolean): Attribute =
      if (watermark) time.withMetadata(watermarkMetadata) else time
    def shift(time: Expression, seconds: Int): Expression = {
      val interval = new CalendarInterval(0, 0, seconds * MICROS_PER_SECOND)
      if (seconds == 0) time else TimestampAddInterval(time, Literal(interval))
    }

    // (name, left watermark, right watermark, key shift of rightTime in seconds, supported)
    def cases(joinType: JoinType): Seq[(String, Boolean, Boolean, Int, Boolean)] = {
      joinType match {
        case LeftOuter | LeftSemi => Seq(
          ("left watermark only", true, false, 0, false),
          ("right watermark only", false, true, 0, true),
          ("forward shifted key", true, true, 10, true),
          ("backward shifted key", true, true, -10, false))
        case RightOuter => Seq(
          ("left watermark only", true, false, 0, true),
          ("right watermark only", false, true, 0, false))
        case _ => Seq(
          ("left watermark only", true, false, 0, false),
          ("right watermark only", false, true, 0, false),
          ("forward shifted key", true, true, 10, true),
          ("backward shifted key", true, true, -10, false))
      }
    }

    Seq(LeftOuter, LeftSemi, RightOuter, FullOuter).foreach { joinType =>
      cases(joinType).foreach { case (name, leftWatermark, rightWatermark, seconds, supported) =>
        val lt = withWatermark(leftTime, leftWatermark)
        val rt = withWatermark(rightTime, rightWatermark)
        val plan = new TestStreamingRelation(Seq(leftKey, lt)).join(
          new TestStreamingRelation(Seq(rightKey, rt)), joinType = joinType,
          condition = Some(leftKey === rightKey && lt === shift(rt, seconds)))
        val testName = s"$joinType join on event time with $name"
        // A full outer join checks the left input first, which needs the right key bounded.
        val stateSide = joinType match {
          case RightOuter => "right"
          case FullOuter if rightWatermark && seconds >= 0 => "right"
          case _ => "left"
        }
        val otherSide = if (stateSide == "left") "right" else "left"
        if (supported) {
          assertSupportedInStreamingPlan(testName, plan, OutputMode.Append())
        } else {
          assertNotSupportedInStreamingPlan(testName, plan, OutputMode.Append(),
            Seq(s"without a watermark on the $otherSide input that bounds the state of the " +
              s"$stateSide input", "can match a", "that the join already evicted"))
        }
      }
    }

    // The right key in other forms, with watermarks on both inputs.
    val lt = leftTime.withMetadata(watermarkMetadata)
    val rt = rightTime.withMetadata(watermarkMetadata)
    val windowType = new StructType().add("start", TimestampType).add("end", TimestampType)
    val rw = AttributeReference("rw", windowType)().withMetadata(watermarkMetadata)
    // The optimizer replaces an interval subtraction by an addition of the negated interval.
    def plusDuration(duration: Duration): Expression = TimestampAddInterval(rt, Literal(duration))
    val rightQuantity = AttributeReference("rq", IntegerType)()
    Seq(
      ("TIMESTAMPADD forward", TimestampAdd("SECOND", Literal(10), rt), true),
      ("TIMESTAMPADD backward", TimestampAdd("SECOND", Literal(-10), rt), false),
      ("month interval forward", TimestampAddYMInterval(rt, Literal(Period.ofMonths(1))), true),
      ("month interval subtraction", TimestampAddYMInterval(rt, Literal(Period.ofMonths(-1))),
        false),
      ("calendar interval of -1 day",
        TimestampAddInterval(rt, Literal(new CalendarInterval(0, -1, 0))), false),
      ("calendar interval of -1 month",
        TimestampAddInterval(rt, Literal(new CalendarInterval(-1, 0, 0))), false),
      ("TIMESTAMPADD by a column", TimestampAdd("SECOND", rightQuantity, rt), false),
      ("window end", GetStructField(rw, 1, Some("end")), true),
      ("window start", GetStructField(rw, 0, Some("start")), false),
      ("interval addition", plusDuration(Duration.ofSeconds(10)), true),
      ("interval subtraction", plusDuration(Duration.ofSeconds(-10)), false),
      ("1 microsecond backward", plusDuration(Duration.ofNanos(-1000)), false)
    ).foreach { case (name, rightKey, supported) =>
      val plan = new TestStreamingRelation(Seq(leftKey, lt)).join(
        new TestStreamingRelation(rightKey.references.toSeq), joinType = LeftOuter,
        condition = Some(lt === rightKey))
      val testName = s"LeftOuter join on event time with key $name"
      if (supported) {
        assertSupportedInStreamingPlan(testName, plan, OutputMode.Append())
      } else {
        assertNotSupportedInStreamingPlan(testName, plan, OutputMode.Append(),
          Seq("without a watermark on the right input"))
      }
    }

    // The forward forms above are not bounded when the right input has no watermark.
    val rightWindow = AttributeReference("rw", windowType)()
    Seq(
      ("TIMESTAMPADD forward", TimestampAdd("SECOND", Literal(10), rightTime)),
      ("month interval forward", TimestampAddYMInterval(rightTime, Literal(Period.ofMonths(1)))),
      ("window end", GetStructField(rightWindow, 1, Some("end"))),
      ("interval addition", TimestampAddInterval(rightTime, Literal(Duration.ofSeconds(10))))
    ).foreach { case (name, rightKey) =>
      assertNotSupportedInStreamingPlan(
        s"LeftOuter join on event time with key $name, without a right watermark",
        new TestStreamingRelation(Seq(leftKey, lt)).join(
          new TestStreamingRelation(rightKey.references.toSeq), joinType = LeftOuter,
          condition = Some(lt === rightKey)),
        OutputMode.Append(), Seq("without a watermark on the right input"))
    }

    // A right key that the right input computes before the join, in a Project.
    val rtWithWatermark = rightTime.withMetadata(watermarkMetadata)
    val rwWithWatermark = rightWindow.withMetadata(watermarkMetadata)
    val rightColumns = Seq(rightKey, rtWithWatermark)
    val rightInput = new TestStreamingRelation(rightColumns)
    val rightOther = AttributeReference("ro", TimestampType)()
    val rightColumnsWithOther = rightColumns :+ rightOther
    val rightInputWithOther = new TestStreamingRelation(rightColumnsWithOther)
    val windowColumns = Seq(rightKey, rwWithWatermark)
    val windowInput = new TestStreamingRelation(windowColumns)
    // With a time zone, so that the Project and its column `rc` are resolved.
    def forward(time: Expression, seconds: Int): Expression =
      TimestampAddInterval(time, Literal(Duration.ofSeconds(seconds)), Some("UTC"))
    // Returns the name, the right input that adds the key column `rc`, that column, and whether
    // the join is supported.
    def computed(
        name: String,
        column: Expression,
        supported: Boolean,
        columns: Seq[Attribute] = rightColumns,
        below: LogicalPlan = rightInput): (String, LogicalPlan, Attribute, Boolean) = {
      val alias = Alias(column, "rc")()
      (name, Project(columns :+ alias, below), alias.toAttribute, supported)
    }
    val forwardShift = computed("a forward shift", forward(rtWithWatermark, 10), true)
    // The end of a window of rt in microseconds, as TimeWindowResolution.buildTimeWindowRewrite
    // builds it, and as the optimizer inlines it for a key that reads only that field.
    def windowEnd(
        size: Long,
        slide: Long,
        offset: Long = 0L,
        elseValue: Expression => Expression = identity,
        windowTime: Expression = rtWithWatermark,
        startTime: Long = 0L): Expression = {
      val time = PreciseTimestampConversion(windowTime, TimestampType, LongType)
      val remainder = Remainder(Subtract(time, Literal(startTime)), Literal(slide))
      val lastStart = Subtract(time, CaseWhen(
        Seq((LessThan(remainder, Literal(0L)), Add(remainder, Literal(slide)))),
        Some(elseValue(remainder))))
      KnownNullable(PreciseTimestampConversion(
        Add(Subtract(lastStart, Literal(offset)), Literal(size)), LongType, TimestampType))
    }
    def tumblingWindowEnd(
        size: Long,
        slide: Long,
        elseValue: Expression => Expression = identity): Expression =
      windowEnd(size, slide, elseValue = elseValue)
    val tenSeconds = 10 * MICROS_PER_SECOND
    // The windows of a sliding window of rt, one Expand projection per offset, below a key that
    // reads the end of the window. `time` is the value that the Expand outputs as rt.
    val slidingWindow = AttributeReference("window", windowType)()
    def slidingWindowEnd(
        name: String,
        size: Long,
        slide: Long,
        supported: Boolean,
        withFilter: Boolean = false,
        time: Expression = rtWithWatermark,
        windowTime: Expression = rtWithWatermark): (String, LogicalPlan, Attribute, Boolean) = {
      val offsets = (0L until size by slide).toSeq
      val expand = Expand(offsets.map { offset =>
        Seq(CreateNamedStruct(Seq(Literal("start"), rtWithWatermark, Literal("end"),
          windowEnd(size, slide, offset, windowTime = windowTime))), rightKey, time, rightOther)
      }, slidingWindow +: rightColumnsWithOther, rightInputWithOther)
      val below = if (withFilter) {
        Filter(LessThan(rtWithWatermark, GetStructField(slidingWindow, 1, Some("end"))), expand)
      } else {
        expand
      }
      computed(name, GetStructField(slidingWindow, 1, Some("end")), supported,
        columns = rightColumnsWithOther, below = below)
    }
    // A window built from ro, a right column that late-row filtering does not compare.
    def fromOther(name: String, column: Expression): (String, LogicalPlan, Attribute, Boolean) =
      computed(name, column, false, rightColumnsWithOther, rightInputWithOther)
    // A second right input with the same columns, which a Union adds to the first one.
    val (rightKey2, rightTime2) = (AttributeReference("rk", IntegerType)(),
      AttributeReference("rt", TimestampType)().withMetadata(watermarkMetadata))
    val rightOther2 = AttributeReference("ro", TimestampType)()
    def unionWith(column: Expression): LogicalPlan = Union(forwardShift._2,
      Project(Seq(rightKey2, rightTime2, Alias(column, "rc")()),
        new TestStreamingRelation(Seq(rightKey2, rightTime2, rightOther2))))
    Seq(
      forwardShift,
      computed("a window end", GetStructField(rwWithWatermark, 1, Some("end")), true,
        windowColumns, windowInput),
      computed("the inlined end of a tumbling window", tumblingWindowEnd(tenSeconds, tenSeconds),
        true),
      computed("an inlined window end shorter than its slide",
        tumblingWindowEnd(tenSeconds / 2, tenSeconds), false),
      computed("an inlined window end with another remainder adjustment",
        tumblingWindowEnd(tenSeconds, tenSeconds, Subtract(_, Literal(tenSeconds))), false),
      computed("the inlined end of a session window", KnownNullable(PreciseTimestampConversion(
        PreciseTimestampConversion(forward(rtWithWatermark, 10), TimestampType, LongType),
        LongType, TimestampType)), true),
      forwardShift.copy(_1 = "a forward shift below a Filter and a SubqueryAlias",
        _2 = SubqueryAlias("r", Filter(Literal(true), forwardShift._2))),
      computed("a backward shift", forward(rtWithWatermark, -10), false),
      computed("a forward shift of a column without a watermark", forward(rightTime, 10), false,
        Seq(rightKey, rightTime), new TestStreamingRelation(Seq(rightKey, rightTime))),
      computed("a forward shift in a projection that drops rt", forward(rtWithWatermark, 10),
        false, Seq(rightKey)),
      // Late-row filtering compares rt for the rows of each Union child, at its position.
      forwardShift.copy(_1 = "a forward shift below a Union",
        _2 = Union(forwardShift._2, forwardShift._2)),
      forwardShift.copy(_1 = "a forward shift in each child of a Union",
        _2 = unionWith(forward(rightTime2, 10))),
      forwardShift.copy(_1 = "a forward shift in one child of a Union and a backward one in the " +
        "other", _2 = unionWith(forward(rightTime2, -10)), _4 = false),
      forwardShift.copy(_1 = "a forward shift in one child of a Union and one of another column " +
        "in the other", _2 = unionWith(forward(rightOther2, 10)), _4 = false),
      slidingWindowEnd("the end of a sliding window", tenSeconds, tenSeconds / 2, true),
      slidingWindowEnd("the end of a sliding window whose length is not a multiple of its slide, " +
        "below its Filter", tenSeconds, 4 * MICROS_PER_SECOND, true, withFilter = true),
      slidingWindowEnd("the end of a sliding window whose length is not a multiple of its slide, " +
        "without its Filter", tenSeconds, 4 * MICROS_PER_SECOND, false),
      slidingWindowEnd("the end of a sliding window below an Expand that changes rt", tenSeconds,
        tenSeconds / 2, false, time = forward(rtWithWatermark, -10)),
      // Each window form must be built from the column that late-row filtering compares.
      fromOther("the inlined end of a tumbling window of another column",
        windowEnd(tenSeconds, tenSeconds, windowTime = rightOther)),
      fromOther("the inlined end of a session window of another column",
        KnownNullable(PreciseTimestampConversion(PreciseTimestampConversion(
          forward(rightOther, 10), TimestampType, LongType), LongType, TimestampType))),
      slidingWindowEnd("the end of a sliding window of another column", tenSeconds,
        tenSeconds / 2, false, windowTime = rightOther),
      computed("the inlined end of a tumbling window with a start time",
        windowEnd(tenSeconds, tenSeconds, startTime = 5 * MICROS_PER_SECOND), true)
    ).foreach { case (name, right, key, supported) =>
      assert(key.resolved, name)
      val plan = new TestStreamingRelation(Seq(leftKey, lt)).join(right, joinType = LeftOuter,
        condition = Some(lt === key))
      val testName = s"LeftOuter join on event time with a right key computed as $name"
      if (supported) {
        assertSupportedInStreamingPlan(testName, plan, OutputMode.Append())
      } else {
        assertNotSupportedInStreamingPlan(testName, plan, OutputMode.Append(),
          Seq("without a watermark on the right input"),
          condition = "STREAM_STREAM_JOIN_WATERMARK_DOES_NOT_BOUND_STATE.EQUALITY_KEY")
      }
    }

    // An input can rename its watermarked column after computing a key from it, and reach the
    // join through a View or below an EventTimeWatermark. It can also have more than one
    // watermarked column, such as a window over its event time, or both event times of an inner
    // join, of which only the one the join condition names reaches the join.
    val rtime = Alias(rtWithWatermark, "rtime")()
    val rbWithWatermark = AttributeReference("rb", TimestampType)().withMetadata(watermarkMetadata)
    val view = CatalogTable(
      identifier = TableIdentifier("v"),
      tableType = CatalogTableType.VIEW,
      storage = CatalogStorageFormat.empty,
      schema = forwardShift._2.schema)
    val (_, rightBeforeWatermark, keyBeforeWatermark, _) = computed("", forward(rightTime, 10),
      true, Seq(rightKey, rightTime), new TestStreamingRelation(Seq(rightKey, rightTime)))
    val innerJoin = new TestStreamingRelation(Seq(rightKey, rtWithWatermark)).join(
      new TestStreamingRelation(Seq(rbWithWatermark)), joinType = Inner,
      condition = Some(rtWithWatermark === rbWithWatermark))
    val shiftedBesideRename = Alias(forward(rtWithWatermark, 10), "rc")()
    val shiftedFromSecond = Alias(forward(rbWithWatermark, 10), "rc")()
    val shiftedInAggregate = Alias(forward(rtWithWatermark, 10), "rc")()
    // rt, watermarked by an EventTimeWatermark, which a projection above it drops, as column
    // pruning does when only a key computed from rt reaches the join.
    val rightWatermark = EventTimeWatermark(UUID.randomUUID(), rightTime,
      new CalendarInterval(0, 0, MICROS_PER_SECOND),
      new TestStreamingRelation(Seq(rightKey, rightTime)))
    val rtBelow = rightWatermark.output(1)
    def withoutEventTime(name: String, seconds: Int, time: Attribute = rtBelow,
        below: LogicalPlan = rightWatermark): (String, LogicalPlan, Attribute, Boolean) = {
      val alias = Alias(forward(time, seconds), "rc")()
      (name, Project(Seq(rightKey, alias), below), alias.toAttribute, seconds >= 0)
    }
    val renamedBelow = Alias(rtBelow, "rtime")()
    // A second right input like the first, with its own EventTimeWatermark.
    def otherWithoutEventTime(seconds: Int): LogicalPlan = {
      val (otherKey, otherTime) = (AttributeReference("rk", IntegerType)(),
        AttributeReference("rt", TimestampType)())
      val otherWatermark = EventTimeWatermark(UUID.randomUUID(), otherTime,
        new CalendarInterval(0, 0, MICROS_PER_SECOND),
        new TestStreamingRelation(Seq(otherKey, otherTime)))
      Project(Seq(otherKey, Alias(forward(otherWatermark.output(1), seconds), "rc")()),
        otherWatermark)
    }
    val pruned = withoutEventTime("a forward shift of an event time that is dropped", 10)
    Seq(
      // The join filters no late right rows, but a right row that can match an evicted left row
      // is late by rt.
      pruned,
      withoutEventTime("a backward shift of an event time that is dropped", -10),
      withoutEventTime("a forward shift of a renamed event time that is dropped", 10,
        renamedBelow.toAttribute, Project(Seq(rightKey, renamedBelow), rightWatermark)),
      // Each child of a Union computes the key from its own event time.
      pruned.copy(_1 = "a forward shift of an event time that is dropped in each child of a Union",
        _2 = Union(pruned._2, otherWithoutEventTime(10))),
      pruned.copy(_1 = "a forward shift of an event time that is dropped in one child of a Union " +
        "and a backward one in the other", _2 = Union(pruned._2, otherWithoutEventTime(-10)),
        _4 = false),
      // A node that keeps the values and expression IDs of its child's columns.
      ("a forward shift below a Repartition", Repartition(4, shuffle = true, forwardShift._2),
        forwardShift._3, true),
      ("a forward shift, then a rename of rt",
        Project(Seq(rightKey, rtime, forwardShift._3), forwardShift._2), forwardShift._3, true),
      ("a forward shift and a rename of rt in one projection",
        Project(Seq(rightKey, rtime, shiftedBesideRename), rightInput),
        shiftedBesideRename.toAttribute, true),
      ("a forward shift below a View", View(view, isTempView = true, forwardShift._2),
        forwardShift._3, true),
      ("a forward shift below an EventTimeWatermark", EventTimeWatermark(UUID.randomUUID(),
        rightTime, new CalendarInterval(0, 0, MICROS_PER_SECOND), rightBeforeWatermark),
        keyBeforeWatermark, true),
      ("the end of a window beside its time column",
        new TestStreamingRelation(Seq(rightKey, rtWithWatermark, rwWithWatermark)),
        GetStructField(rwWithWatermark, 1, Some("end")), true),
      ("the second event time of an inner join", innerJoin, rbWithWatermark, true),
      ("a forward shift in an Aggregate", Aggregate(Seq(rightKey, rtWithWatermark),
        Seq(rightKey, rtWithWatermark, shiftedInAggregate), rightInput),
        shiftedInAggregate.toAttribute, true),
      // An Expand can give a column other values per row under the same expression ID.
      ("a forward shift below an Expand", Expand(Seq(forwardShift._2.output),
        forwardShift._2.output, forwardShift._2), forwardShift._3, false),
      ("a forward shift of a watermarked column that is not the first",
        Project(Seq(rightKey, rtWithWatermark, rbWithWatermark, shiftedFromSecond),
          new TestStreamingRelation(Seq(rightKey, rtWithWatermark, rbWithWatermark))),
        shiftedFromSecond.toAttribute, false)
    ).foreach { case (name, right, key, supported) =>
      assert(key.resolved, name)
      val plan = new TestStreamingRelation(Seq(leftKey, lt)).join(right, joinType = LeftOuter,
        condition = Some(lt === key))
      val testName = s"LeftOuter join on event time with a right key from $name"
      if (supported) {
        assertSupportedInStreamingPlan(testName, plan, OutputMode.Append())
      } else {
        assertNotSupportedInStreamingPlan(testName, plan, OutputMode.Append(),
          Seq("without a watermark on the right input"),
          condition = "STREAM_STREAM_JOIN_WATERMARK_DOES_NOT_BOUND_STATE.EQUALITY_KEY")
      }
    }

    test("watermark direction check raises a named error condition") {
      val plan = new TestStreamingRelation(Seq(leftKey, lt)).join(
        new TestStreamingRelation(Seq(rightKey, rightTime)), joinType = LeftOuter,
        condition = Some(leftKey === rightKey && lt === rightTime))
      checkError(
        exception = intercept[AnalysisException] {
          UnsupportedOperationChecker.checkStreamStreamJoinWatermarkDirection(plan)
        },
        condition = "STREAM_STREAM_JOIN_WATERMARK_DOES_NOT_BOUND_STATE.EQUALITY_KEY",
        sqlState = "0A000",
        parameters = Map(
          "joinType" -> "LEFT OUTER",
          "stateSide" -> "left",
          "otherSide" -> "right",
          "equality" -> "\"(lt = rt)\"",
          "acceptConfig" ->
            "\"spark.sql.streaming.join.legacy.acceptUnsafeWatermarkDirection\""))
    }

    // With a watermarked equality key, eviction uses only the key, so a range condition that
    // bounds the left input does not make up for a backward-shifted key.
    val (lbw, rbw) = (AttributeReference("lb", TimestampType)().withMetadata(watermarkMetadata),
      AttributeReference("rb", TimestampType)().withMetadata(watermarkMetadata))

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
    def plusSeconds(time: Expression, seconds: Int): Expression =
      TimestampAddInterval(time, Literal(Duration.ofSeconds(seconds)), Some("UTC"))
    assertNotSupportedInStreamingPlan(
      "LeftOuter join on a backward-shifted watermarked key and a range condition",
      new TestStreamingRelation(Seq(leftKey, lbw)).join(
        new TestStreamingRelation(Seq(rightKey, rbw)),
        joinType = LeftOuter, condition = Some(leftKey === rightKey &&
          lbw === plusSeconds(rbw, -10) && lbw >= plusSeconds(rbw, -20) && lbw <= rbw)),
      OutputMode.Append(), Seq("without a watermark on the right input"),
      condition = "STREAM_STREAM_JOIN_WATERMARK_DOES_NOT_BOUND_STATE.EQUALITY_KEY")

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

    // A window of rt that the right input computes before its watermark on rt. The window copies
    // rt without the watermark, so only its definition shows that its end is above rt.
    def beforeWatermark(window: Expression, below: LogicalPlan = new TestStreamingRelation(
        Seq(rightKey, rightTime, rightOther))): (LogicalPlan, Attribute) = {
      val alias = Alias(window, "w")()
      val watermarked = EventTimeWatermark(UUID.randomUUID(), rightTime,
        new CalendarInterval(0, 0, MICROS_PER_SECOND),
        Project(Seq(rightKey, rightTime, alias), below))
      (watermarked, watermarked.output(2))
    }
    def windowOf(end: Expression): Expression =
      CreateNamedStruct(Seq(Literal("start"), rightTime, Literal("end"), end))
    def endOf(window: Attribute): Expression = GetStructField(window, 1, Some("end"))
    val (tumbling, tumblingWindow) = beforeWatermark(windowOf(
      windowEnd(tenSeconds, tenSeconds, windowTime = rightTime)))
    val (session, sessionWindow) = beforeWatermark(windowOf(KnownNullable(
      PreciseTimestampConversion(PreciseTimestampConversion(forward(rightTime, 10),
        TimestampType, LongType), LongType, TimestampType))))
    // A sliding window of `time` from an Expand, one projection per offset, which a projection
    // renames to w.
    def slidingBeforeWatermark(length: Long, slide: Long, time: Attribute = rightTime)
        : (LogicalPlan, Attribute) = {
      val sliding = AttributeReference("window", windowType)()
      beforeWatermark(sliding, Expand(
        (0L until length by slide).map { offset =>
          Seq(windowOf(windowEnd(length, slide, offset, windowTime = time)),
            rightKey, rightTime, rightOther)
        }, Seq(sliding, rightKey, rightTime, rightOther),
        new TestStreamingRelation(Seq(rightKey, rightTime, rightOther))))
    }
    val (renamedSliding, renamedSlidingWindow) = slidingBeforeWatermark(tenSeconds, tenSeconds / 2)
    // Without a Filter on its end, the last window of a row can end at or before the row's rt.
    val (unfilteredSliding, unfilteredSlidingWindow) =
      slidingBeforeWatermark(tenSeconds, 4 * MICROS_PER_SECOND)
    val (slidingOfOther, slidingOfOtherWindow) =
      slidingBeforeWatermark(tenSeconds, tenSeconds / 2, rightOther)
    val (shorter, shorterWindow) = beforeWatermark(windowOf(
      windowEnd(tenSeconds / 2, tenSeconds, windowTime = rightTime)))
    val (ofOther, ofOtherWindow) = beforeWatermark(windowOf(
      windowEnd(tenSeconds, tenSeconds, windowTime = rightOther)))
    val (backward, backwardWindow) = beforeWatermark(windowOf(forward(rightTime, -10)))
    val readEnd = Alias(endOf(tumblingWindow), "rc")()
    val leftWindow = AttributeReference("lw", windowType)().withMetadata(watermarkMetadata)
    Seq(
      ("the end of a tumbling window", tumbling, endOf(tumblingWindow), true, Seq(leftKey, lt)),
      ("the end of a session window", session, endOf(sessionWindow), true, Seq(leftKey, lt)),
      ("the end of a renamed sliding window", renamedSliding, endOf(renamedSlidingWindow), true,
        Seq(leftKey, lt)),
      ("a whole tumbling window", tumbling, tumblingWindow, true, Seq(leftKey, leftWindow)),
      ("a whole renamed sliding window", renamedSliding, renamedSlidingWindow, true,
        Seq(leftKey, leftWindow)),
      ("a column that reads the end of a tumbling window after the watermark",
        Project(Seq(rightKey, readEnd), tumbling), readEnd.toAttribute, true, Seq(leftKey, lt)),
      ("the end of a window shorter than its slide", shorter, endOf(shorterWindow), false,
        Seq(leftKey, lt)),
      ("the end of a window of another column", ofOther, endOf(ofOtherWindow), false,
        Seq(leftKey, lt)),
      ("the end of a window shifted backward", backward, endOf(backwardWindow), false,
        Seq(leftKey, lt)),
      ("a whole sliding window whose length is not a multiple of its slide, without a Filter",
        unfilteredSliding, unfilteredSlidingWindow, false, Seq(leftKey, leftWindow)),
      ("a whole sliding window of another column", slidingOfOther, slidingOfOtherWindow, false,
        Seq(leftKey, leftWindow))
    ).foreach { case (name, right, key, supported, leftColumns) =>
      val plan = new TestStreamingRelation(leftColumns).join(right, joinType = LeftOuter,
        condition = Some(leftColumns(1) === key))
      val testName = s"LeftOuter join on a right key from $name that the right input computes " +
        "before its watermark"
      if (supported) {
        assertSupportedInStreamingPlan(testName, plan, OutputMode.Append())
      } else {
        assertNotSupportedInStreamingPlan(testName, plan, OutputMode.Append(),
          Seq("without a watermark on the right input"),
          condition = "STREAM_STREAM_JOIN_WATERMARK_DOES_NOT_BOUND_STATE.EQUALITY_KEY")
      }
    }

    // The right input computes its event time et and a copy of et's definition in one
    // projection, below its watermark on et, so the copy has et's value in every row.
    val rawTime = AttributeReference("raw", TimestampType)()
    def copyBeforeWatermark(copyOf: Expression => Expression): (LogicalPlan, Attribute) = {
      val eventTime = Alias(forward(rawTime, 1), "et")()
      val copy = Alias(copyOf(forward(rawTime, 1)), "c")()
      val watermarked = EventTimeWatermark(UUID.randomUUID(), eventTime.toAttribute,
        new CalendarInterval(0, 0, MICROS_PER_SECOND),
        Project(Seq(rightKey, eventTime, copy), new TestStreamingRelation(Seq(rightKey, rawTime))))
      (watermarked, watermarked.output(2))
    }
    Seq(
      ("an exact copy", (e: Expression) => e, true),
      ("a forward-shifted copy", (e: Expression) => forward(e, 10), true),
      ("a backward-shifted copy", (e: Expression) => forward(e, -10), false)
    ).foreach { case (name, copyOf, supported) =>
      val (right, key) = copyBeforeWatermark(copyOf)
      val plan = new TestStreamingRelation(Seq(leftKey, lt)).join(right, joinType = LeftOuter,
        condition = Some(leftKey === rightKey && lt === key))
      val testName = s"LeftOuter join on a right key from $name of the event time that the right " +
        "input computes beside it"
      if (supported) {
        assertSupportedInStreamingPlan(testName, plan, OutputMode.Append())
      } else {
        assertNotSupportedInStreamingPlan(testName, plan, OutputMode.Append(),
          Seq("without a watermark on the right input"),
          condition = "STREAM_STREAM_JOIN_WATERMARK_DOES_NOT_BOUND_STATE.EQUALITY_KEY")
      }
    }

    // With a watermarked equality key, eviction removes a left row when its key lbw is at or below
    // the watermark. A condition that bounds lbw from below by the right watermark keeps every
    // later right row that passes late-row filtering from matching such a row.
    val (rd, ld, lo) = (AttributeReference("rd", TimestampType)(),
      AttributeReference("ld", TimestampType)(), AttributeReference("lo", TimestampType)())
    def keyedJoin(joinType: JoinType, condition: Expression): LogicalPlan =
      new TestStreamingRelation(Seq(leftKey, lbw, ld, lo)).join(
        new TestStreamingRelation(Seq(rightKey, rbw, rd)), joinType = joinType,
        condition = Some(leftKey === rightKey && condition))
    Seq(
      ("lb >= rb", LeftOuter, lbw === rd && lbw >= rbw),
      ("lb > rb + 1 second", LeftOuter, lbw === rd && lbw > plusSeconds(rbw, 1)),
      ("rb <= lb", LeftOuter, lbw === rd && rbw <= lbw),
      ("rb < lb", LeftOuter, lbw === rd && rbw < lbw),
      ("lb between rb and rb + 1 hour", LeftOuter,
        lbw === rd && lbw >= rbw && lbw <= plusSeconds(rbw, 3600)),
      ("lb >= rb", LeftSemi, lbw === rd && lbw >= rbw),
      ("lb >= rb and rd >= lb", FullOuter, lbw === rd && lbw >= rbw && rd >= lbw),
      ("rb >= lb", RightOuter, ld === rbw && rbw >= lbw)
    ).foreach { case (bound, joinType, condition) =>
      assertSupportedInStreamingPlan(
        s"$joinType join on a key that the other input does not bound, with $bound",
        keyedJoin(joinType, condition), OutputMode.Append())
    }
    Seq(
      ("lb >= rb - 1 second", lbw === rd && lbw >= plusSeconds(rbw, -1)),
      ("lb >= rd, a column without a watermark", lbw === rd && lbw >= rd),
      ("lb <= rb only", lbw === rd && lbw <= rbw),
      ("lb < rb only", lbw === rd && lbw < rbw),
      ("lo >= rb, on another column", lbw === rd && lo >= rbw)
    ).foreach { case (bound, condition) =>
      assertNotSupportedInStreamingPlan(
        s"LeftOuter join on a key that the other input does not bound, with $bound",
        keyedJoin(LeftOuter, condition), OutputMode.Append(),
        Seq("without a watermark on the right input"),
        condition = "STREAM_STREAM_JOIN_WATERMARK_DOES_NOT_BOUND_STATE.EQUALITY_KEY")
    }
    // An inner join evicts both inputs by the eviction key, so the check reads each input whose
    // other input has a watermark, and without a watermarked equality key, nothing.
    Seq(
      ("lb = rb", lbw === rbw, true),
      ("lb = rb + 10 seconds", lbw === plusSeconds(rbw, 10), true),
      ("lo within 10 seconds before rb, without a watermarked equality key",
        lo >= plusSeconds(rbw, -10) && lo <= rbw, true),
      ("lb = rb - 10 seconds", lbw === plusSeconds(rbw, -10), false)
    ).foreach { case (condition, conditionExpr, supported) =>
      val testName = s"Inner join with watermarks on both inputs on $condition"
      if (supported) {
        assertSupportedInStreamingPlan(testName, keyedJoin(Inner, conditionExpr),
          OutputMode.Append())
      } else {
        assertNotSupportedInStreamingPlan(testName, keyedJoin(Inner, conditionExpr),
          OutputMode.Append(), Seq("Stream-stream INNER join", "without a watermark on the " +
            "right input that bounds the state of the left input"),
          condition = "STREAM_STREAM_JOIN_WATERMARK_DOES_NOT_BOUND_STATE.EQUALITY_KEY")
      }
    }
    // An inner join that never evicts an input keeps its state without bound but loses no match,
    // so neither NO_EVICTION nor OTHER_INPUT_WITHOUT_WATERMARK applies to it.
    Seq(
      ("watermarks on both inputs and equalities only on columns without one", ld === rd),
      ("watermarks on both inputs and only an upper bound on lb", lbw <= rbw)
    ).foreach { case (name, conditionExpr) =>
      assertSupportedInStreamingPlan(s"Inner join with $name",
        keyedJoin(Inner, conditionExpr), OutputMode.Append())
    }
    assertSupportedInStreamingPlan("Inner join without watermarks on ld = rd - 10 seconds",
      new TestStreamingRelation(Seq(leftKey, ld)).join(
        new TestStreamingRelation(Seq(rightKey, rd)), joinType = Inner,
        condition = Some(leftKey === rightKey && ld === plusSeconds(rd, -10))),
      OutputMode.Append())
    // Eviction takes its ordinal from rb, the first watermarked right key, so the left watermark
    // must bound the right state.
    assertNotSupportedInStreamingPlan(
      "Inner join with watermarks on both inputs on lb - 10 seconds = rb",
      keyedJoin(Inner, plusSeconds(lbw, -10) === rbw), OutputMode.Append(),
      Seq("Stream-stream INNER join",
        "without a watermark on the left input that bounds the state of the right input"),
      condition = "STREAM_STREAM_JOIN_WATERMARK_DOES_NOT_BOUND_STATE.EQUALITY_KEY")
    // Later right rows without a watermark can be arbitrarily late, which the query accepts.
    assertSupportedInStreamingPlan(
      "Inner join with a watermark only on the left input on lb = rd - 10 seconds",
      new TestStreamingRelation(Seq(leftKey, lbw)).join(
        new TestStreamingRelation(Seq(rightKey, rd)), joinType = Inner,
        condition = Some(leftKey === rightKey && lbw === plusSeconds(rd, -10))),
      OutputMode.Append())

    // Eviction compares a struct key by its end, while a bound on the whole struct compares it
    // from its start: a later right row with rw = [0, 100) and rd = [10, 20) passes late-row
    // filtering by rw's end but can match an evicted left row with lw = [10, 20).
    val rightWindowWithoutWatermark = AttributeReference("rd", windowType)()
    assertNotSupportedInStreamingPlan(
      "LeftOuter join on a window key that the other input does not bound, with lw >= rw",
      new TestStreamingRelation(Seq(leftKey, leftWindow)).join(
        new TestStreamingRelation(Seq(rightKey, rwWithWatermark, rightWindowWithoutWatermark)),
        joinType = LeftOuter, condition = Some(leftKey === rightKey &&
          leftWindow === rightWindowWithoutWatermark && leftWindow >= rwWithWatermark)),
      OutputMode.Append(), Seq("without a watermark on the right input"),
      condition = "STREAM_STREAM_JOIN_WATERMARK_DOES_NOT_BOUND_STATE.EQUALITY_KEY")

    // With spark.sql.streaming.statefulOperator.allowMultiple false, late-row filtering compares
    // only the first watermarked column, here the window that the right input outputs before rt.
    test("watermark direction check credits only the first watermarked column with " +
        "allowMultiple false") {
      val rightInput = new TestStreamingRelation(Seq(rightKey, rwWithWatermark, rtWithWatermark))
      def check(rightKeyColumn: Expression): Unit =
        UnsupportedOperationChecker.checkStreamStreamJoinWatermarkDirection(
          new TestStreamingRelation(Seq(leftKey, lt)).join(rightInput, joinType = LeftOuter,
            condition = Some(leftKey === rightKey && lt === rightKeyColumn)))
      val windowEndColumn = GetStructField(rwWithWatermark, 1, Some("end"))
      check(rtWithWatermark)
      withSQLConf(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> "false") {
        intercept[AnalysisException](check(rtWithWatermark))
        check(windowEndColumn)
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
        new TestStreamingRelation(Seq(rightKey, rtWithWatermark)), joinType = LeftOuter,
        condition = Some(leftKey === rightKey && lt === rtWithWatermark))
      // The upper join alone is accepted.
      UnsupportedOperationChecker.checkStreamStreamJoinWatermarkDirection(
        upper(new TestStreamingRelation(lower.output)))
      val e = intercept[AnalysisException] {
        UnsupportedOperationChecker.checkStreamStreamJoinWatermarkDirection(upper(lower))
      }
      assert(e.getMessage.contains("by the equality \"(lt = t)\""), e.getMessage)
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
          condition = Some(leftKey === rightKey &&
            lt === GetStructField(rightStruct, field, Some(endFirst.fieldNames(field))))))
      check(0)
      intercept[AnalysisException](check(1))
      withSQLConf(SQLConf.STREAMING_WATERMARK_READ_WINDOW_END.key -> "false") {
        check(1)
        intercept[AnalysisException](check(0))
      }
    }

    test("watermark direction check fails with the correctness check disabled") {
      val plan = new TestStreamingRelation(Seq(leftKey, lt)).join(
        new TestStreamingRelation(Seq(rightKey, rightTime)), joinType = LeftOuter,
        condition = Some(leftKey === rightKey && lt === rightTime))
      withSQLConf(SQLConf.STATEFUL_OPERATOR_CHECK_CORRECTNESS_ENABLED.key -> "false") {
        intercept[AnalysisException] {
          UnsupportedOperationChecker.checkStreamStreamJoinWatermarkDirection(plan)
        }
      }
    }

    // Eviction evicts both inputs by `la`, the first watermarked key, so a later right row with
    // `rb` above the watermark can match an evicted left row. SPARK-61989, which evicts each
    // input by the opposite input's watermarked key, makes this join sound.
    val la = AttributeReference("la", TimestampType)().withMetadata(watermarkMetadata)
    val lb = AttributeReference("lb", TimestampType)()
    val ra = AttributeReference("ra", TimestampType)()
    val rb = AttributeReference("rb", TimestampType)().withMetadata(watermarkMetadata)
    assertNotSupportedInStreamingPlan(
      "FullOuter join on two keys with watermarks on different ones",
      new TestStreamingRelation(Seq(la, lb)).join(new TestStreamingRelation(Seq(ra, rb)),
        joinType = FullOuter, condition = Some(la === ra && lb === rb)),
      OutputMode.Append(),
      Seq("without a watermark on the right input that bounds the state of the left input"),
      condition = "STREAM_STREAM_JOIN_WATERMARK_DOES_NOT_BOUND_STATE.EQUALITY_KEY")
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

  private def scalaTransformWithState(child: LogicalPlan): TransformWithState = {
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
      timeMode = NoTime,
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
        withSQLConf(SQLConf.STATEFUL_OPERATOR_CHECK_CORRECTNESS_ENABLED.key -> "true") {
          val e = intercept[AnalysisException] {
            UnsupportedOperationChecker.checkStreamingQueryGlobalWatermarkLimit(
              wrapInStreaming(plan), outputMode)
          }
          assert(e.message.contains("Detected pattern of possible 'correctness' issue"))
        }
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
