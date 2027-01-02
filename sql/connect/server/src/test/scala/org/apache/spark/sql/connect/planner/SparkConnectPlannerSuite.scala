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

package org.apache.spark.sql.connect.planner

import java.io.{ByteArrayInputStream, File}
import java.net.URI
import java.nio.charset.StandardCharsets
import java.util.concurrent.atomic.AtomicInteger

import scala.jdk.CollectionConverters._

import com.google.protobuf.{Any, ByteString, StringValue}
import org.apache.arrow.vector.ipc.ArrowStreamReader
import org.apache.arrow.vector.types.pojo.ArrowType

import org.apache.spark.{SparkException, SparkFunSuite, TestUtils}
import org.apache.spark.connect.proto
import org.apache.spark.connect.proto.Expression.{Alias, ExpressionString, UnresolvedStar}
import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart}
import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.{NamedStreamingRelation, NameStreamingSources, RelationChanges, RelationTimeTravel, UnresolvedAlias, UnresolvedFunction, UnresolvedRelation}
import org.apache.spark.sql.catalyst.encoders.{AgnosticEncoders, ExpressionEncoder}
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, GenericInternalRow, UnsafeProjection}
import org.apache.spark.sql.catalyst.plans.logical
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, LogicalPlan}
import org.apache.spark.sql.catalyst.streaming.{Unassigned, UserProvided}
import org.apache.spark.sql.catalyst.trees.{CurrentOrigin, TreePattern}
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.util.{ArrayBasedMapData, GenericArrayData}
import org.apache.spark.sql.classic.Dataset
import org.apache.spark.sql.connect.SparkConnectTestUtils
import org.apache.spark.sql.connect.common.{DataTypeProtoConverter, InvalidPlanInput, UdfPacket}
import org.apache.spark.sql.connect.common.LiteralValueProtoConverter.toLiteralProto
import org.apache.spark.sql.connect.service.SessionHolder
import org.apache.spark.sql.execution.arrow.ArrowConverters
import org.apache.spark.sql.functions.{col, udf}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.ArrowUtils
import org.apache.spark.unsafe.types.UTF8String

/**
 * Testing trait for SparkConnect tests with some helper methods to make it easier to create new
 * test cases.
 */
trait SparkConnectPlanTest extends SharedSparkSession {
  def transform(rel: proto.Relation): logical.LogicalPlan = {
    SparkConnectPlannerTestUtils.transform(spark, rel)
  }

  def transform(cmd: proto.Command): Unit = {
    SparkConnectPlannerTestUtils.transform(spark, cmd)
  }

  def readRel: proto.Relation =
    proto.Relation
      .newBuilder()
      .setRead(
        proto.Read
          .newBuilder()
          .setNamedTable(proto.Read.NamedTable.newBuilder().setUnparsedIdentifier("table"))
          .build())
      .build()

  /**
   * Creates a local relation for testing purposes. The local relation is mapped to it's
   * equivalent in Catalyst and can be easily used for planner testing.
   *
   * @param schema
   *   the schema of LocalRelation
   * @param data
   *   the data of LocalRelation
   * @return
   */
  def createLocalRelationProto(schema: StructType, data: Seq[InternalRow]): proto.Relation = {
    createLocalRelationProto(DataTypeUtils.toAttributes(schema), data)
  }

  /**
   * Creates a local relation for testing purposes. The local relation is mapped to it's
   * equivalent in Catalyst and can be easily used for planner testing.
   *
   * @param attrs
   *   the attributes of LocalRelation
   * @param data
   *   the data of LocalRelation
   * @return
   */
  def createLocalRelationProto(
      attrs: Seq[AttributeReference],
      data: Seq[InternalRow],
      timeZoneId: String = "UTC",
      schema: Option[StructType] = None): proto.Relation = {
    val localRelationBuilder = proto.LocalRelation.newBuilder()

    val bytes = ArrowConverters
      .toBatchWithSchemaIterator(
        data.iterator,
        DataTypeUtils.fromAttributes(attrs.map(_.toAttribute)),
        Long.MaxValue,
        Long.MaxValue,
        timeZoneId,
        true,
        false)
      .next()

    localRelationBuilder.setData(ByteString.copyFrom(bytes))
    schema.foreach(s => localRelationBuilder.setSchema(s.json))
    proto.Relation.newBuilder().setLocalRelation(localRelationBuilder.build()).build()
  }
}

/**
 * This is a rudimentary test class for SparkConnect. The main goal of these basic tests is to
 * ensure that the transformation from Proto to LogicalPlan works and that the right nodes are
 * generated.
 */
class SparkConnectPlannerSuite extends SparkFunSuite with SparkConnectPlanTest {

  test("Simple Limit") {
    assertThrows[InvalidPlanInput] {
      new SparkConnectPlanner(SparkConnectTestUtils.createDummySessionHolder(None.orNull))
        .transformRelation(
          proto.Relation.newBuilder
            .setLimit(proto.Limit.newBuilder.setLimit(10))
            .build())
    }
  }

  test("InvalidInputs") {
    // No Relation Set
    val notSetException = intercept[InvalidPlanInput](
      new SparkConnectPlanner(SparkConnectTestUtils.createDummySessionHolder(None.orNull))
        .transformRelation(proto.Relation.newBuilder().build()))
    assert(
      notSetException.getMessage.contains(
        "This oneOf field in spark.connect.Relation is not set: RELTYPE_NOT_SET"))

    val notSupportedException = intercept[InvalidPlanInput](
      new SparkConnectPlanner(SparkConnectTestUtils.createDummySessionHolder(None.orNull))
        .transformRelation(
          proto.Relation.newBuilder.setUnknown(proto.Unknown.newBuilder().build()).build()))
    assert(
      notSupportedException.getMessage.contains(
        "This oneOf field message in spark.connect.Relation is not supported: UNKNOWN(999)"))
  }

  test("Simple Read") {
    val read = proto.Read.newBuilder().build()
    // Invalid read without Table name.
    intercept[InvalidPlanInput](transform(proto.Relation.newBuilder.setRead(read).build()))
    val readWithTable = read.toBuilder
      .setNamedTable(proto.Read.NamedTable.newBuilder.setUnparsedIdentifier("name").build())
      .build()
    val res = transform(proto.Relation.newBuilder.setRead(readWithTable).build())
    assert(res !== null)
    assert(res.nodeName == "UnresolvedRelation")
  }

  test("changelog context preserves batch and streaming query modes") {
    for (isStreaming <- Seq(false, true)) {
      val changes = proto.RelationChanges
        .newBuilder()
        .setUnparsedIdentifier("db.orders")
        .setIsStreaming(isStreaming)
        .putOptions("startingVersion", "1")
      val plan = transform(proto.Relation.newBuilder().setRelationChanges(changes).build())
        .asInstanceOf[RelationChanges]
      assert(plan.relation.asInstanceOf[UnresolvedRelation].isStreaming == isStreaming)
      assert(plan.changelogContext.isStreaming == isStreaming)
    }
  }

  test("streaming table source name") {
    for {
      isStreaming <- Seq(false, true)
      sourceName <- Seq(None, Some("orders_source"))
    } {
      val table = proto.Read.NamedTable
        .newBuilder()
        .setUnparsedIdentifier("db.orders")
        .putOptions("maxFilesPerTrigger", "1")
      sourceName.foreach(table.setSourceName)
      val read = proto.Read.newBuilder().setNamedTable(table).setIsStreaming(isStreaming)
      val plan = transform(proto.Relation.newBuilder().setRead(read).build())
      val relation = plan match {
        case NamedStreamingRelation(child: UnresolvedRelation, UserProvided(name)) =>
          assert(isStreaming && sourceName.contains(name))
          child
        case NamedStreamingRelation(child: UnresolvedRelation, Unassigned) =>
          assert(isStreaming && sourceName.isEmpty)
          child
        case child: UnresolvedRelation =>
          assert(!isStreaming)
          child
        case other => fail(s"Unexpected table read: $other")
      }
      assert(relation.multipartIdentifier == Seq("db", "orders"))
      assert(relation.options.get("maxFilesPerTrigger") == "1")
      assert(relation.isStreaming == isStreaming)
    }
  }

  test("unnamed streaming table sources obey source naming enforcement") {
    val read = proto.Read
      .newBuilder()
      .setNamedTable(proto.Read.NamedTable.newBuilder().setUnparsedIdentifier("db.orders"))
      .setIsStreaming(true)
    val plan = transform(proto.Relation.newBuilder().setRead(read).build())
    withSQLConf(SQLConf.ENABLE_STREAMING_SOURCE_EVOLUTION.key -> "true") {
      checkError(
        exception = intercept[AnalysisException] {
          NameStreamingSources(plan)
        },
        condition = "STREAMING_QUERY_EVOLUTION_ERROR.UNNAMED_STREAMING_SOURCES_WITH_ENFORCEMENT",
        parameters = Map("sourceInfo" -> "Leaf position 0 - UnresolvedRelation"))
    }
  }

  test("streaming table source names are validated") {
    val table = proto.Read.NamedTable
      .newBuilder()
      .setUnparsedIdentifier("db.orders")
      .setSourceName("orders-source")
    val read = proto.Read.newBuilder().setNamedTable(table).setIsStreaming(true)
    checkError(
      exception = intercept[AnalysisException] {
        transform(proto.Relation.newBuilder().setRead(read).build())
      },
      condition = "STREAMING_QUERY_EVOLUTION_ERROR.INVALID_SOURCE_NAME",
      parameters = Map("sourceName" -> "orders-source"))

    read.setNamedTable(table.setSourceName(""))
    intercept[IllegalArgumentException] {
      transform(proto.Relation.newBuilder().setRead(read).build())
    }
  }

  test("Read with at syntax time travel") {
    // Version time travel
    val read = proto.Read
      .newBuilder()
      .setNamedTable(proto.Read.NamedTable.newBuilder.setUnparsedIdentifier("name@v1").build())
      .build()
    val res = transform(proto.Relation.newBuilder.setRead(read).build())
    res match {
      case RelationTimeTravel(relation: UnresolvedRelation, timestamp, version) =>
        assert(relation.multipartIdentifier === Seq("name"))
        assert(timestamp.isEmpty)
        assert(version === Some("1"))
      case other => fail(s"Expected RelationTimeTravel but got: $other")
    }

    // Timestamp time travel
    val tsRead = read.toBuilder
      .setNamedTable(
        proto.Read.NamedTable.newBuilder.setUnparsedIdentifier("name@20190129003758000").build())
      .build()
    transform(proto.Relation.newBuilder.setRead(tsRead).build()) match {
      case RelationTimeTravel(relation: UnresolvedRelation, timestamp, version) =>
        assert(relation.multipartIdentifier === Seq("name"))
        assert(timestamp.isDefined)
        assert(version.isEmpty)
      case other => fail(s"Expected RelationTimeTravel but got: $other")
    }

    // Streaming reads do not support time travel.
    val streamingRead = read.toBuilder.setIsStreaming(true).build()
    val e = intercept[AnalysisException] {
      transform(proto.Relation.newBuilder.setRead(streamingRead).build())
    }
    assert(e.getCondition === "UNSUPPORTED_FEATURE.TIME_TRAVEL")
    val streamingTsRead = tsRead.toBuilder.setIsStreaming(true).build()
    val tsErr = intercept[AnalysisException] {
      transform(proto.Relation.newBuilder.setRead(streamingTsRead).build())
    }
    assert(tsErr.getCondition === "UNSUPPORTED_FEATURE.TIME_TRAVEL")

    // A non-time-travel '@' suffix is a parse error.
    val badRead = read.toBuilder
      .setNamedTable(proto.Read.NamedTable.newBuilder.setUnparsedIdentifier("name@foo").build())
      .build()
    val pe = intercept[AnalysisException] {
      transform(proto.Relation.newBuilder.setRead(badRead).build())
    }
    assert(pe.getCondition === "PARSE_SYNTAX_ERROR")

    // A backticked '@' name stays a literal table name.
    val quotedRead = read.toBuilder
      .setNamedTable(proto.Read.NamedTable.newBuilder.setUnparsedIdentifier("`name@v1`").build())
      .build()
    transform(proto.Relation.newBuilder.setRead(quotedRead).build()) match {
      case u: UnresolvedRelation => assert(u.multipartIdentifier === Seq("name@v1"))
      case other => fail(s"Expected a literal UnresolvedRelation but got: $other")
    }
  }

  test("Simple Table with options") {
    val read = proto.Read.newBuilder().build()
    // Invalid read without Table name.
    intercept[InvalidPlanInput](transform(proto.Relation.newBuilder.setRead(read).build()))
    val readWithTable = read.toBuilder
      .setNamedTable(
        proto.Read.NamedTable.newBuilder
          .setUnparsedIdentifier("name")
          .putOptions("p1", "v1")
          .build())
      .build()
    val res = transform(proto.Relation.newBuilder.setRead(readWithTable).build())
    res match {
      case e: UnresolvedRelation => assert(e.options.get("p1") == "v1")
      case _ => assert(false, "Do not have expected options")
    }
  }

  test("Simple Project") {
    val readWithTable = proto.Read
      .newBuilder()
      .setNamedTable(proto.Read.NamedTable.newBuilder.setUnparsedIdentifier("name").build())
      .build()
    val project =
      proto.Project
        .newBuilder()
        .setInput(proto.Relation.newBuilder().setRead(readWithTable).build())
        .addExpressions(
          proto.Expression
            .newBuilder()
            .setUnresolvedStar(UnresolvedStar.newBuilder().build())
            .build())
        .build()
    val res = transform(proto.Relation.newBuilder.setProject(project).build())
    assert(res !== null)
    assert(res.nodeName == "Project")
  }

  test("Simple Sort") {
    val sort = proto.Sort.newBuilder
      .addAllOrder(Seq(proto.Expression.SortOrder.newBuilder().build()).asJava)
      .build()
    intercept[InvalidPlanInput](
      transform(proto.Relation.newBuilder().setSort(sort).build()),
      "No Input set.")

    val f = proto.Expression.SortOrder
      .newBuilder()
      .setNullOrdering(proto.Expression.SortOrder.NullOrdering.SORT_NULLS_LAST)
      .setDirection(proto.Expression.SortOrder.SortDirection.SORT_DIRECTION_DESCENDING)
      .setChild(
        proto.Expression.newBuilder
          .setUnresolvedAttribute(
            proto.Expression.UnresolvedAttribute.newBuilder.setUnparsedIdentifier("col").build())
          .build())
      .build()

    val res = transform(
      proto.Relation.newBuilder
        .setSort(
          proto.Sort.newBuilder
            .addAllOrder(Seq(f).asJava)
            .setInput(readRel)
            .setIsGlobal(true))
        .build())
    assert(res.nodeName == "Sort")
    assert(res.asInstanceOf[logical.Sort].global)

    val res2 = transform(
      proto.Relation.newBuilder
        .setSort(
          proto.Sort.newBuilder
            .addAllOrder(Seq(f).asJava)
            .setInput(readRel)
            .setIsGlobal(false))
        .build())
    assert(res2.nodeName == "Sort")
    assert(!res2.asInstanceOf[logical.Sort].global)
  }

  test("Simple Union") {
    intercept[InvalidPlanInput](
      transform(proto.Relation.newBuilder.setSetOp(proto.SetOperation.newBuilder.build()).build))
    val union = proto.Relation.newBuilder
      .setSetOp(
        proto.SetOperation.newBuilder.setLeftInput(readRel).setRightInput(readRel).build())
      .build()
    val msg = intercept[InvalidPlanInput] {
      transform(union)
    }
    assert(
      msg.getMessage.contains("This enum value of spark.connect.SetOperation.SetOpType " +
        "is invalid: SET_OP_TYPE_UNSPECIFIED(0)"))

    val res = transform(
      proto.Relation.newBuilder
        .setSetOp(
          proto.SetOperation.newBuilder
            .setLeftInput(readRel)
            .setRightInput(readRel)
            .setSetOpType(proto.SetOperation.SetOpType.SET_OP_TYPE_UNION)
            .setIsAll(true)
            .build())
        .build())
    assert(res.nodeName == "Union")
  }

  test("Union By Name") {
    val union = proto.Relation.newBuilder
      .setSetOp(
        proto.SetOperation.newBuilder
          .setLeftInput(readRel)
          .setRightInput(readRel)
          .setSetOpType(proto.SetOperation.SetOpType.SET_OP_TYPE_UNION)
          .setByName(false)
          .setAllowMissingColumns(true)
          .build())
      .build()
    val msg = intercept[InvalidPlanInput] {
      transform(union)
    }
    assert(
      msg.getMessage.contains(
        "UnionByName `allowMissingCol` can be true only if `byName` is true."))
  }

  test("Simple Join") {
    val incompleteJoin =
      proto.Relation.newBuilder.setJoin(proto.Join.newBuilder.setLeft(readRel)).build()
    intercept[InvalidPlanInput](transform(incompleteJoin))

    // Join type JOIN_TYPE_UNSPECIFIED is not supported.
    intercept[InvalidPlanInput] {
      val simpleJoin = proto.Relation.newBuilder
        .setJoin(proto.Join.newBuilder.setLeft(readRel).setRight(readRel))
        .build()
      transform(simpleJoin)
    }

    // Construct a simple Join.
    val unresolvedAttribute = proto.Expression
      .newBuilder()
      .setUnresolvedAttribute(
        proto.Expression.UnresolvedAttribute.newBuilder().setUnparsedIdentifier("left").build())
      .build()

    val joinCondition = proto.Expression.newBuilder.setUnresolvedFunction(
      proto.Expression.UnresolvedFunction.newBuilder
        .setFunctionName("==")
        .addArguments(unresolvedAttribute)
        .addArguments(unresolvedAttribute)
        .build())

    val simpleJoin = proto.Relation.newBuilder
      .setJoin(
        proto.Join.newBuilder
          .setLeft(readRel)
          .setRight(readRel)
          .setJoinType(proto.Join.JoinType.JOIN_TYPE_INNER)
          .setJoinCondition(joinCondition)
          .build())
      .build()

    val res = transform(simpleJoin)
    assert(res.nodeName == "Join")
    assert(res != null)

    val e = intercept[InvalidPlanInput] {
      val simpleJoin = proto.Relation.newBuilder
        .setJoin(
          proto.Join.newBuilder
            .setLeft(readRel)
            .setRight(readRel)
            .addUsingColumns("test_col")
            .setJoinCondition(joinCondition))
        .build()
      transform(simpleJoin)
    }
    assert(
      e.getMessage.contains(
        "Using columns or join conditions cannot be set at the same time in Join"))
  }

  test("Simple Projection") {
    val project = proto.Project.newBuilder
      .setInput(readRel)
      .addExpressions(
        proto.Expression.newBuilder
          .setLiteral(proto.Expression.Literal.newBuilder.setInteger(32))
          .build())
      .build()

    val res = transform(proto.Relation.newBuilder.setProject(project).build())
    assert(res.nodeName == "Project")
  }

  test("Simple Aggregation") {
    val unresolvedAttribute = proto.Expression
      .newBuilder()
      .setUnresolvedAttribute(
        proto.Expression.UnresolvedAttribute.newBuilder().setUnparsedIdentifier("left").build())
      .build()

    val sum =
      proto.Expression
        .newBuilder()
        .setUnresolvedFunction(
          proto.Expression.UnresolvedFunction
            .newBuilder()
            .setFunctionName("sum")
            .addArguments(unresolvedAttribute))
        .build()

    val agg = proto.Aggregate.newBuilder
      .setInput(readRel)
      .addAggregateExpressions(sum)
      .addGroupingExpressions(unresolvedAttribute)
      .setGroupType(proto.Aggregate.GroupType.GROUP_TYPE_GROUPBY)
      .build()

    val res = transform(proto.Relation.newBuilder.setAggregate(agg).build())
    assert(res.nodeName == "Aggregate")
  }

  // Builds a typed Scala UDF expression whose payload cannot be deserialized, optionally carrying
  // a JVM origin whose head frame reports `fragment` as the API method name and whose next frame
  // becomes the call site. `numArgs` controls how many `UnresolvedStar` arguments the UDF carries,
  // matching the client encoding of each operation (1 for groupByKey/filter, 2 for Dataset.reduce's
  // `udf(col("*"), col("*"))`).
  private def malformedTypedScalaUdf(
      includeOrigin: Boolean,
      fragment: String,
      numArgs: Int = 1): proto.Expression = {
    val udf = proto.CommonInlineUserDefinedFunction
      .newBuilder()
      .setScalarScalaUdf(
        proto.ScalarScalaUDF
          .newBuilder()
          .setPayload(ByteString.copyFromUtf8("invalid serialized function")))
    (1 to numArgs).foreach { _ =>
      udf.addArguments(
        proto.Expression
          .newBuilder()
          .setUnresolvedStar(proto.Expression.UnresolvedStar.newBuilder()))
    }
    val expr = proto.Expression.newBuilder().setCommonInlineUserDefinedFunction(udf)
    if (includeOrigin) {
      expr.setCommon(
        proto.ExpressionCommon
          .newBuilder()
          .setOrigin(
            proto.Origin
              .newBuilder()
              .setJvmOrigin(
                proto.JvmOrigin
                  .newBuilder()
                  .addStackTrace(
                    proto.StackTraceElement
                      .newBuilder()
                      .setDeclaringClass("org.apache.spark.sql.Dataset")
                      .setMethodName(fragment)
                      .setFileName("Dataset.scala")
                      .setLineNumber(1))
                  .addStackTrace(proto.StackTraceElement
                    .newBuilder()
                    .setDeclaringClass("example.AggregationJob")
                    .setMethodName("run")
                    .setFileName("AggregationJob.scala")
                    .setLineNumber(42)))))
    }
    expr.build()
  }

  private def rangeRelation: proto.Relation.Builder =
    proto.Relation
      .newBuilder()
      .setRange(proto.Range.newBuilder().setStart(0).setEnd(1).setStep(1))

  // name: test name; operation: the label expected in the failure message; fragment: the API
  // method name reported by the origin's head frame; udfArgs: number of UnresolvedStar arguments
  // in the client encoding; relation: wraps the typed UDF for the op.
  private case class TypedUdfUnpackScenario(
      name: String,
      operation: String,
      fragment: String,
      udfArgs: Int,
      relation: proto.Expression => proto.Relation)

  private val typedUdfUnpackScenarios: Seq[TypedUdfUnpackScenario] = Seq(
    TypedUdfUnpackScenario(
      "groupByKey",
      "Dataset.groupByKey",
      "groupByKey",
      1,
      udf =>
        proto.Relation
          .newBuilder()
          .setAggregate(
            proto.Aggregate
              .newBuilder()
              .setInput(rangeRelation)
              .setGroupType(proto.Aggregate.GroupType.GROUP_TYPE_GROUPBY)
              .addGroupingExpressions(udf))
          .build()),
    TypedUdfUnpackScenario(
      "filter",
      "Dataset.filter",
      "filter",
      1,
      udf =>
        proto.Relation
          .newBuilder()
          .setFilter(
            proto.Filter
              .newBuilder()
              .setInput(rangeRelation)
              .setCondition(udf))
          .build()),
    // Mirrors Dataset.reduce: a GROUP_TYPE_GROUPBY aggregate whose only aggregate expression is the
    // deprecated unresolved `reduce` function wrapping a two-argument scalar Scala UDF.
    TypedUdfUnpackScenario(
      "reduce",
      "Dataset.reduce",
      "reduce",
      2,
      udf =>
        proto.Relation
          .newBuilder()
          .setAggregate(
            proto.Aggregate
              .newBuilder()
              .setInput(rangeRelation)
              .setGroupType(proto.Aggregate.GroupType.GROUP_TYPE_GROUPBY)
              .addAggregateExpressions(
                proto.Expression
                  .newBuilder()
                  .setUnresolvedFunction(proto.Expression.UnresolvedFunction
                    .newBuilder()
                    .setFunctionName("reduce")
                    .addArguments(udf))))
          .build()))

  for {
    scenario <- typedUdfUnpackScenarios
    includeOrigin <- Seq(false, true)
  } {
    test(
      s"${scenario.name} unpacking failure includes operation context " +
        s"(origin=$includeOrigin)") {
      val udf = malformedTypedScalaUdf(includeOrigin, scenario.fragment, scenario.udfArgs)
      val originalOrigin = CurrentOrigin.get
      val error = intercept[SparkException] {
        transform(scenario.relation(udf))
      }
      assert(error.getCondition == "INTERNAL_ERROR")
      assert(
        error.getMessageParameters.get("message") ==
          s"Failed to unpack scala udf for ${scenario.operation}.")
      assert(error.getCause.isInstanceOf[java.io.StreamCorruptedException])
      if (includeOrigin) {
        assert(error.getQueryContext.length == 1)
        assert(error.getQueryContext.head.fragment() == scenario.fragment)
        assert(
          error.getQueryContext.head.callSite() ==
            "example.AggregationJob.run(AggregationJob.scala:42)")
        assert(error.getMessage.contains("AggregationJob.scala:42"))
      } else {
        assert(error.getQueryContext.isEmpty)
      }
      assert(CurrentOrigin.get == originalOrigin)
    }
  }

  test("Scala UDF unpacking without operation context preserves the existing message") {
    val planner = new SparkConnectPlanner(SparkConnectTestUtils.createDummySessionHolder(spark))
    val error = intercept[SparkException] {
      planner.unpackScalaUDF[AnyRef](
        proto.ScalarScalaUDF
          .newBuilder()
          .setPayload(ByteString.copyFromUtf8("invalid serialized function"))
          .build())
    }
    assert(error.getMessageParameters.get("message") == "Failed to unpack scala udf.")
    assert(error.getCause.isInstanceOf[java.io.StreamCorruptedException])
    assert(error.getQueryContext.isEmpty)
  }

  test("Test invalid deduplicate") {
    val deduplicate = proto.Deduplicate
      .newBuilder()
      .setInput(readRel)
      .setAllColumnsAsKeys(true)
      .addColumnNames("test")

    val e = intercept[InvalidPlanInput] {
      transform(proto.Relation.newBuilder.setDeduplicate(deduplicate).build())
    }
    assert(
      e.getMessage.contains("Cannot deduplicate on both all columns and a subset of columns"))

    val deduplicate2 = proto.Deduplicate
      .newBuilder()
      .setInput(readRel)
    val e2 = intercept[InvalidPlanInput] {
      transform(proto.Relation.newBuilder.setDeduplicate(deduplicate2).build())
    }
    assert(e2.getMessage.contains("either deduplicate on all columns or a subset of columns"))
  }

  test("Test invalid deduplicateWithinWatermark") {
    val deduplicateWithinWatermark = proto.Deduplicate
      .newBuilder()
      .setInput(readRel)
      .setAllColumnsAsKeys(true)
      .addColumnNames("test")
      .setWithinWatermark(true)

    val e = intercept[InvalidPlanInput] {
      transform(
        proto.Relation.newBuilder
          .setDeduplicate(deduplicateWithinWatermark)
          .build())
    }
    assert(
      e.getMessage.contains("Cannot deduplicate on both all columns and a subset of columns"))

    val deduplicateWithinWatermark2 = proto.Deduplicate
      .newBuilder()
      .setInput(readRel)
      .setWithinWatermark(true)
    val e2 = intercept[InvalidPlanInput] {
      transform(
        proto.Relation.newBuilder
          .setDeduplicate(deduplicateWithinWatermark2)
          .build())
    }
    assert(e2.getMessage.contains("either deduplicate on all columns or a subset of columns"))
  }

  test("Test invalid intersect, except") {
    // Except with union_by_name=true
    val except = proto.SetOperation
      .newBuilder()
      .setLeftInput(readRel)
      .setRightInput(readRel)
      .setByName(true)
      .setSetOpType(proto.SetOperation.SetOpType.SET_OP_TYPE_EXCEPT)
    val e =
      intercept[InvalidPlanInput](transform(proto.Relation.newBuilder.setSetOp(except).build()))
    assert(e.getMessage.contains("Except does not support union_by_name"))

    // Intersect with union_by_name=true
    val intersect = proto.SetOperation
      .newBuilder()
      .setLeftInput(readRel)
      .setRightInput(readRel)
      .setByName(true)
      .setSetOpType(proto.SetOperation.SetOpType.SET_OP_TYPE_INTERSECT)
    val e2 = intercept[InvalidPlanInput](
      transform(proto.Relation.newBuilder.setSetOp(intersect).build()))
    assert(e2.getMessage.contains("Intersect does not support union_by_name"))
  }

  test("transform LocalRelation") {
    val rows = (0 until 10).map { i =>
      InternalRow(i, UTF8String.fromString(s"str-$i"), InternalRow(i))
    }

    val schema = StructType(
      Seq(
        StructField("int", IntegerType),
        StructField("str", StringType),
        StructField("struct", StructType(Seq(StructField("inner", IntegerType))))))
    val inputRows = rows.map { row =>
      val proj = UnsafeProjection.create(schema)
      proj(row).copy()
    }

    val localRelation = createLocalRelationProto(schema, inputRows)
    val df = Dataset.ofRows(spark, transform(localRelation))
    val array = df.collect()
    assertResult(10)(array.length)
    assert(schema == df.schema)
    for (i <- 0 until 10) {
      assert(i == array(i).getInt(0))
      assert(s"str-$i" == array(i).getString(1))
      assert(i == array(i).getStruct(2).getInt(0))
    }
  }

  private val fileRows = Seq(
    new FileRef("s3://bucket/dir/doc.pdf", 10L, 2048L, "application/pdf", "MD5:abc"),
    new FileRef("/data/b.txt", null, null, null, null),
    null)

  private def fileInternalRows(schema: StructType): Seq[InternalRow] = {
    val toInternal = ExpressionEncoder(AgnosticEncoders.FileRefEncoder()).createSerializer()
    fileRows.map(f => UnsafeProjection.create(schema)(toInternal(f)).copy())
  }

  test("transform LocalRelation with FILE values") {
    Seq(FileType(), FileType.external).foreach { ft =>
      val schema = StructType(Seq(StructField("f", ft)))
      val localRelation = createLocalRelationProto(schema, fileInternalRows(schema))
      val df = Dataset.ofRows(spark, transform(localRelation))
      assert(df.schema === schema)
      assert(df.collect().map(_.getFile(0)).toSeq === fileRows)

      // The requested schema may carry the same mode.
      val withSchema = createLocalRelationProto(
        DataTypeUtils.toAttributes(schema),
        fileInternalRows(schema),
        schema = Some(schema))
      val df2 = Dataset.ofRows(spark, transform(withSchema))
      assert(df2.schema === schema)
      assert(df2.collect().map(_.getFile(0)).toSeq === fileRows)
    }
  }

  test("type-name functions read a FILE from a Connect expression") {
    val bytes = "contents".getBytes(StandardCharsets.UTF_8)
    val file = FileRefInternals.create(null, null, null, null, null, bytes)
    val schema = StructType(Seq(StructField("f", FileType.external)))
    val serialize = ExpressionEncoder(AgnosticEncoders.FileRefEncoder()).createSerializer()
    val row = UnsafeProjection.create(schema)(serialize(file)).copy()
    val input = createLocalRelationProto(schema, Seq(row))
    val argument = proto.Expression
      .newBuilder()
      .setUnresolvedAttribute(
        proto.Expression.UnresolvedAttribute.newBuilder().setUnparsedIdentifier("f"))
      .build()
    val project = proto.Project.newBuilder().setInput(input)
    Seq("string", "binary").foreach { name =>
      val function = proto.Expression.UnresolvedFunction
        .newBuilder()
        .setFunctionName(name)
        .addArguments(argument)
      project.addExpressions(proto.Expression.newBuilder().setUnresolvedFunction(function))
    }
    withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "true", SQLConf.ANSI_ENABLED.key -> "true") {
      val df =
        Dataset.ofRows(spark, transform(proto.Relation.newBuilder().setProject(project).build()))
      assert(df.columns.toSeq === Seq("f", "f"))
      val result = df.collect().head
      assert(result.getString(0) === "contents")
      assert(result.getAs[Array[Byte]](1) === bytes)
    }
  }

  test("the FILE mode of a LocalRelation comes from the Arrow data") {
    // The Arrow layout carries the mode, so the schema read from it matches the schema the
    // client requests. Without the mode in the Arrow data, a FILE of unknown mode would have to be
    // converted to a FILE EXTERNAL, which analysis rejects.
    val unknown = StructType(Seq(StructField("f", FileType())))
    val external = StructType(Seq(StructField("f", FileType.external)))
    val relation = createLocalRelationProto(
      DataTypeUtils.toAttributes(unknown),
      fileInternalRows(unknown),
      schema = Some(external))
    val e = intercept[AnalysisException](Dataset.ofRows(spark, transform(relation)))
    assert(e.getCondition === "INVALID_COLUMN_OR_FIELD_DATA_TYPE")
  }

  test("SPARK-62609: a cached projection cannot hide a UUID upload after disabling UUID") {
    val holder = SparkConnectTestUtils.createDummySessionHolder(spark)
    try {
      val planner = new SparkConnectPlanner(holder)
      val schema = new StructType().add("id", UuidType)
      val input = createLocalRelationProto(schema, Seq(InternalRow(new Array[Byte](16))))
      val projection = proto.Project.newBuilder().setInput(input)
      projection.addExpressionsBuilder().getExpressionStringBuilder.setExpression("id IS NULL")
      val query = proto.Relation
        .newBuilder()
        .setCommon(proto.RelationCommon.newBuilder().setPlanId(1L))
        .setProject(projection)
        .build()
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
        val plan = planner.transformRelation(query, cachePlan = true)
        assert(planner.transformRelation(query, cachePlan = true) eq plan)
      }
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
        val fresh =
          query.toBuilder.setCommon(proto.RelationCommon.newBuilder().setPlanId(2L)).build()
        Seq(fresh, query).foreach { rel =>
          checkError(
            exception = intercept[AnalysisException] {
              planner.transformRelation(rel, cachePlan = true)
            },
            condition = "UNSUPPORTED_UUID_TYPE")
        }
      }
    } finally {
      holder.close()
    }
  }

  test("SPARK-62609: a UUID upload cannot be cached as disabled during resolution") {
    val holder = SparkConnectTestUtils.createDummySessionHolder(spark)
    try {
      val planner = new SparkConnectPlanner(holder)
      val flag = SQLConf.UUID_TYPE_ENABLED.key
      val schema = new StructType().add("id", UuidType)
      val rows = Seq(InternalRow(new Array[Byte](16)))
      val requested =
        new StructType().add("id", new PythonUserDefinedType(UuidType, "test.Id", "serialized"))
      val wrapped =
        createLocalRelationProto(
          DataTypeUtils.toAttributes(schema),
          rows,
          schema = Some(requested))
      val plain = createLocalRelationProto(schema, rows)
      val nested =
        new StructType().add("id", new StructType().add("n", IntegerType).add("u", UuidType))
      val projected = new StructType().add("id", new StructType().add("n", IntegerType))
      val dropped = createLocalRelationProto(
        DataTypeUtils.toAttributes(nested),
        Seq(InternalRow(InternalRow(1, new Array[Byte](16)))),
        schema = Some(projected))

      // Change the setting inside the cache miss callback to control the order without sleeps.
      def check(input: proto.Relation, id: Long, restore: Boolean): Unit = {
        val project = proto.Project.newBuilder().setInput(input)
        project.addExpressionsBuilder().getExpressionStringBuilder.setExpression("id IS NULL")
        val query = proto.Relation
          .newBuilder()
          .setCommon(proto.RelationCommon.newBuilder().setPlanId(id))
          .setProject(project)
          .build()
        withSQLConf(flag -> "false") {
          holder.usePlanCache(query, cachePlan = true) { rel =>
            spark.conf.set(flag, "true")
            val plan = planner.transformRelation(rel)
            if (restore) spark.conf.set(flag, "false")
            plan
          }
          spark.conf.set(flag, "false")
          checkError(
            exception = intercept[AnalysisException] {
              planner.transformRelation(query, cachePlan = true)
            },
            condition = "UNSUPPORTED_UUID_TYPE")
        }
      }

      check(plain, 1L, restore = false)
      check(dropped, 2L, restore = false)
      check(plain, 3L, restore = true)
      check(wrapped, 4L, restore = true)
      withSQLConf(flag -> "false") {
        val ordinary = createLocalRelationProto(
          new StructType().add("n", IntegerType),
          Seq(InternalRow(1))).toBuilder
          .setCommon(proto.RelationCommon.newBuilder().setPlanId(5L))
          .build()
        val plan = planner.transformRelation(ordinary, cachePlan = true)
        assert(planner.transformRelation(ordinary, cachePlan = true) eq plan)
      }
    } finally {
      holder.close()
    }
  }

  test("SPARK-62609: the cache checks declared result types of unresolved Scala UDFs") {
    import AgnosticEncoders.{ArrayEncoder, PrimitiveIntEncoder, UuidEncoder}

    val holder = SparkConnectTestUtils.createDummySessionHolder(spark)
    try {
      val planner = new SparkConnectPlanner(holder)
      val flag = SQLConf.UUID_TYPE_ENABLED.key
      val input =
        createLocalRelationProto(new StructType().add("i", IntegerType), Seq(InternalRow(1)))
      def project(id: Long, packet: UdfPacket): proto.Relation = {
        val call = proto.CommonInlineUserDefinedFunction
          .newBuilder()
          .setScalarScalaUdf(
            proto.ScalarScalaUDF
              .newBuilder()
              .setPayload(packet.toByteString)
              .setOutputType(
                DataTypeProtoConverter.toConnectProtoType(packet.outputEncoder.dataType)))
          .addArguments(
            proto.Expression
              .newBuilder()
              .setUnresolvedAttribute(
                proto.Expression.UnresolvedAttribute.newBuilder().setUnparsedIdentifier("i")))
        val isNull = proto.Expression.UnresolvedFunction
          .newBuilder()
          .setFunctionName("isnull")
          .addArguments(proto.Expression.newBuilder().setCommonInlineUserDefinedFunction(call))
        proto.Relation
          .newBuilder()
          .setCommon(proto.RelationCommon.newBuilder().setPlanId(id))
          .setProject(
            proto.Project
              .newBuilder()
              .setInput(input)
              .addExpressions(proto.Expression.newBuilder().setUnresolvedFunction(isNull)))
          .build()
      }

      val args = Seq(PrimitiveIntEncoder)
      val ordinary = project(1L, UdfPacket((i: Int) => i + 1, args, PrimitiveIntEncoder))
      val scalar =
        project(2L, UdfPacket((i: Int) => new java.util.UUID(0L, i), args, UuidEncoder))
      val nested = project(
        3L,
        UdfPacket(
          (i: Int) => Array(new java.util.UUID(0L, i)),
          args,
          ArrayEncoder(UuidEncoder, containsNull = true)))

      withSQLConf(flag -> "false") {
        val plan = planner.transformRelation(ordinary, cachePlan = true)
        assert(planner.transformRelation(ordinary, cachePlan = true) eq plan)
        Seq(scalar, nested).foreach { rel =>
          holder.usePlanCache(rel, cachePlan = true) { r =>
            withSQLConf(flag -> "true") { planner.transformRelation(r) }
          }
          val err = intercept[AnalysisException](planner.transformRelation(rel, cachePlan = true))
          assert(err.getCondition === "UNSUPPORTED_UUID_TYPE")
        }
      }
      withSQLConf(flag -> "true") {
        val plan = planner.transformRelation(scalar, cachePlan = true)
        assert(planner.transformRelation(scalar, cachePlan = true) eq plan)
      }
    } finally {
      holder.close()
    }
  }

  test("SPARK-62609: the cache checks UUID expressions inside scalar subqueries") {
    val holder = SparkConnectTestUtils.createDummySessionHolder(spark)
    try {
      val rel = readRel.toBuilder
        .setCommon(proto.RelationCommon.newBuilder().setPlanId(1L))
        .build()
      val flag = SQLConf.UUID_TYPE_ENABLED.key
      withSQLConf(flag -> "false") {
        holder.usePlanCache(rel, cachePlan = true) { _ =>
          withSQLConf(flag -> "true") {
            spark.sql("SELECT (SELECT uuidv4(1) IS NULL)").queryExecution.analyzed
          }
        }
        val replacement = spark.range(1).queryExecution.analyzed
        assert(holder.usePlanCache(rel, cachePlan = true)(_ => replacement) eq replacement)
      }
    } finally {
      holder.close()
    }
  }

  test("SPARK-62609: plan cache checks window inputs without reading the type of a window") {
    val holder = SparkConnectTestUtils.createDummySessionHolder(spark)
    try {
      val flag = SQLConf.UUID_TYPE_ENABLED.key
      val rel = readRel.toBuilder
        .setCommon(proto.RelationCommon.newBuilder().setPlanId(1L))
        .build()
      withSQLConf(flag -> "false") {
        val window = spark.sql("SELECT avg(id) OVER () FROM range(3)").queryExecution.analyzed
        holder.usePlanCache(rel, cachePlan = true)(_ => window)
        assert(holder.usePlanCache(rel, cachePlan = true)(_ => fail("expected a hit")) eq window)

        val other = rel.toBuilder
          .setCommon(proto.RelationCommon.newBuilder().setPlanId(2L))
          .build()
        holder.usePlanCache(other, cachePlan = true) { _ =>
          withSQLConf(flag -> "true") {
            spark
              .sql("SELECT count(*) OVER (PARTITION BY uuidv4(7)) FROM range(3)")
              .queryExecution
              .analyzed
          }
        }
        assert(holder.usePlanCache(other, cachePlan = true)(_ => window) eq window)
      }
    } finally {
      holder.close()
    }
  }

  test("SPARK-62609: struct field operations do not have a value type in the plan cache") {
    val holder = SparkConnectTestUtils.createDummySessionHolder(spark)
    try {
      val rel = readRel.toBuilder
        .setCommon(proto.RelationCommon.newBuilder().setPlanId(1L))
        .build()
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
        val df = spark.sql("SELECT named_struct('x', 1, 'y', 2) AS s")
        val plan =
          df.select(col("s").withField("x", col("s.y")).dropFields("y")).queryExecution.analyzed
        holder.usePlanCache(rel, cachePlan = true)(_ => plan)
        assert(holder.usePlanCache(rel, cachePlan = true)(_ => fail("expected a hit")) eq plan)
      }
    } finally {
      holder.close()
    }
  }

  test("SPARK-62609: parsed SQL and lazy projections retain UUID literals in the cache") {
    val holder = SparkConnectTestUtils.createDummySessionHolder(spark)
    try {
      val planner = new SparkConnectPlanner(holder)
      val flag = SQLConf.UUID_TYPE_ENABLED.key
      val literal = "UUID '00112233-4455-6677-8899-aabbccddeeff'"
      def sqlRelation(query: String): proto.Relation =
        proto.Relation.newBuilder().setSql(proto.SQL.newBuilder().setQuery(query)).build()

      def project(expression: String): proto.Relation = {
        val input =
          createLocalRelationProto(new StructType().add("n", IntegerType), Seq(InternalRow(1)))
        val proj = proto.Project.newBuilder().setInput(input)
        proj.addExpressionsBuilder().getExpressionStringBuilder.setExpression(expression)
        proto.Relation.newBuilder().setProject(proj).build()
      }

      def withId(rel: proto.Relation, id: Long): proto.Relation =
        rel.toBuilder.setCommon(proto.RelationCommon.newBuilder().setPlanId(id)).build()

      withSQLConf(flag -> "false") {
        val inputs = Seq(
          sqlRelation(s"SELECT $literal IS NULL"),
          sqlRelation(s"WITH c AS (SELECT $literal AS u) SELECT u IS NULL FROM c"),
          sqlRelation(
            s"SELECT count(*) OVER w FROM range(3) WINDOW w AS (PARTITION BY $literal)"),
          sqlRelation(
            s"SELECT count(*) OVER w FROM range(3) WINDOW w AS (ORDER BY (SELECT $literal))"),
          sqlRelation(
            s"SELECT (WITH c AS (WITH d AS (SELECT $literal AS u) SELECT * FROM d) " +
              "SELECT u IS NULL FROM c)"),
          project(s"$literal IS NULL"))
        inputs.zipWithIndex.foreach { case (input, index) =>
          val rel = withId(input, index)
          // The parser sees the preview enabled, but both cache reads see it disabled.
          holder.usePlanCache(rel, cachePlan = true) { r =>
            withSQLConf(flag -> "true") { planner.transformRelation(r) }
          }
          withClue(s"Input $index: ") {
            val err =
              intercept[AnalysisException](planner.transformRelation(rel, cachePlan = true))
            assert(err.getCondition === "UNSUPPORTED_TYPED_LITERAL")
          }
        }

        val ordinary = withId(project("n IS NULL"), inputs.length)
        val plan = planner.transformRelation(ordinary, cachePlan = true)
        assert(planner.transformRelation(ordinary, cachePlan = true) eq plan)

        val window = withId(
          sqlRelation("SELECT count(*) OVER w FROM range(3) WINDOW w AS (PARTITION BY id)"),
          inputs.length + 1)
        val disabled = planner.transformRelation(window, cachePlan = true)
        assert(planner.transformRelation(window, cachePlan = true) eq disabled)
        withSQLConf(flag -> "true") {
          val enabled = planner.transformRelation(window, cachePlan = true)
          assert(!(enabled eq disabled))
          assert(planner.transformRelation(window, cachePlan = true) eq enabled)
        }
      }
    } finally {
      holder.close()
    }
  }

  test("SPARK-62609: an untyped MERGE action cannot fail cache insertion") {
    val holder = SparkConnectTestUtils.createDummySessionHolder(spark)
    try {
      val planner = new SparkConnectPlanner(holder)
      val rel = proto.Relation
        .newBuilder()
        .setCommon(proto.RelationCommon.newBuilder().setPlanId(1L))
        .setSql(
          proto.SQL
            .newBuilder()
            .setQuery("MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE"))
        .build()
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
        val first = planner.transformRelation(rel, cachePlan = true)
        assert(!(planner.transformRelation(rel, cachePlan = true) eq first))
      }
    } finally {
      holder.close()
    }
  }

  test("SPARK-62609: UUID in the requested schema alone requires the preview") {
    val schema = new StructType().add("id", StringType)
    val rows = Seq(InternalRow(UTF8String.fromString("00112233-4455-6677-8899-aabbccddeeff")))
    val requested = new StructType().add("id", UuidType)
    val relation =
      createLocalRelationProto(DataTypeUtils.toAttributes(schema), rows, schema = Some(requested))
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
      checkError(
        exception = intercept[AnalysisException](transform(relation)),
        condition = "UNSUPPORTED_UUID_TYPE")
    }
  }

  test("SPARK-62609: UUID uploads require the preview before projection") {
    val schema = new StructType().add("ids", ArrayType(UuidType))
    val rows = Seq(InternalRow(new GenericArrayData(Array[scala.Any](new Array[Byte](16), null))))
    val relations = Seq(
      createLocalRelationProto(schema, rows),
      createLocalRelationProto(DataTypeUtils.toAttributes(schema), rows, schema = Some(schema)),
      proto.Relation
        .newBuilder()
        .setLocalRelation(proto.LocalRelation.newBuilder().setSchema(schema.json))
        .build())
    relations.foreach { relation =>
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
        checkError(
          exception = intercept[AnalysisException](transform(relation)),
          condition = "UNSUPPORTED_UUID_TYPE")
      }
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
        assert(transform(relation).schema === schema)
      }
    }
  }

  test("SPARK-63465: a LocalRelation with OBJECT values") {
    def objectType(names: String*): SqlObjectType =
      SqlObjectType(names.map(StructField(_, IntegerType)).toArray)
    def schemaOf(dt: DataType): StructType =
      new StructType().add("o", dt).add("arr", ArrayType(dt))
    val rows = Seq(
      InternalRow(
        InternalRow(1, 2),
        new GenericArrayData(Array[scala.Any](InternalRow(3, 4), null))),
      InternalRow(null, null))
    def relation(uploaded: DataType, requested: Option[DataType]): proto.Relation =
      createLocalRelationProto(
        DataTypeUtils.toAttributes(schemaOf(uploaded)),
        rows,
        schema = requested.map(schemaOf))
    def withoutData(requested: DataType): proto.Relation =
      proto.Relation
        .newBuilder()
        .setLocalRelation(proto.LocalRelation.newBuilder().setSchema(schemaOf(requested).json))
        .build()

    val obj = objectType("a", "b")
    val struct = StructType(obj.fields)
    val expectedRows = Seq(Row(Row(1, 2), Seq(Row(3, 4), null)), Row(null, null))
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      // The requested schema applies, whether the data is marked as an OBJECT or not.
      Seq(
        (obj, None, obj),
        (obj, Some(obj), obj),
        (struct, Some(obj), obj),
        (obj, Some(struct), struct),
        (objectType("x", "y"), Some(obj), obj)).foreach { case (uploaded, requested, expected) =>
        val df = Dataset.ofRows(spark, transform(relation(uploaded, requested)))
        assert(df.schema === schemaOf(expected))
        assert(df.collect().toSeq === expectedRows)
      }
      assert(transform(withoutData(obj)).schema === schemaOf(obj))
    }

    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "false") {
      val storedAsObject = new PythonUserDefinedType(obj, "test.ObjectUDT", "serialized")
      Seq(
        relation(obj, None),
        relation(struct, Some(obj)),
        withoutData(obj),
        withoutData(storedAsObject)).foreach { rel =>
        checkError(
          exception = intercept[SparkException](transform(rel)),
          condition = "FEATURE_NOT_ENABLED",
          parameters = Map(
            "featureName" -> "OBJECT type",
            "configKey" -> SQLConf.OBJECT_TYPE_ENABLED.key,
            "configValue" -> "true"))
      }
    }

    val differInCase = objectType("a", "A")
    Seq(relation(differInCase, None), withoutData(differInCase)).foreach { rel =>
      withSQLConf(
        SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
        SQLConf.CASE_SENSITIVE.key -> "false") {
        assert(
          intercept[AnalysisException](transform(rel)).getCondition ==
            "OBJECT_DUPLICATE_ATTRIBUTE")
      }
      withSQLConf(
        SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
        SQLConf.CASE_SENSITIVE.key -> "true") {
        assert(transform(rel).schema === schemaOf(differInCase))
      }
    }
  }

  test("a LocalRelation with FILE values needs the FILE type flag") {
    // A FILE at the top level and nested in a struct field, an array element and a map value.
    val file = FileType.external
    val schemas = Seq(
      StructType(Seq(StructField("f", file))),
      StructType(Seq(StructField("s", StructType(Seq(StructField("f", file)))))),
      StructType(Seq(StructField("a", ArrayType(file)))),
      StructType(Seq(StructField("m", MapType(StringType, file)))))
    def nestedRows(schema: StructType): Seq[InternalRow] = {
      val toInternal = ExpressionEncoder(AgnosticEncoders.FileRefEncoder()).createSerializer()
      val f = toInternal(fileRows.head).copy().getStruct(0, FileType.FIELDS.length)
      val value: scala.Any = schema.head.dataType match {
        case _: FileType => f
        case _: StructType => new GenericInternalRow(Array[scala.Any](f))
        case _: ArrayType => new GenericArrayData(Array[scala.Any](f, null))
        case _: MapType =>
          new ArrayBasedMapData(
            new GenericArrayData(Array[scala.Any](UTF8String.fromString("k"))),
            new GenericArrayData(Array[scala.Any](f)))
      }
      Seq(UnsafeProjection.create(schema)(new GenericInternalRow(Array[scala.Any](value))).copy())
    }
    schemas.foreach { schema =>
      val relations = Seq(
        createLocalRelationProto(schema, nestedRows(schema)),
        createLocalRelationProto(
          DataTypeUtils.toAttributes(schema),
          nestedRows(schema),
          schema = Some(schema)),
        proto.Relation
          .newBuilder()
          .setLocalRelation(proto.LocalRelation.newBuilder().setSchema(schema.json))
          .build())
      relations.foreach { relation =>
        withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "false") {
          checkError(
            exception = intercept[AnalysisException](transform(relation)),
            condition = "UNSUPPORTED_FILE_TYPE")
        }
        assert(Dataset.ofRows(spark, transform(relation)).schema === schema)
      }
    }
  }

  test("the Arrow batches of FILE values carry the FILE tags") {
    val schema = StructType(Seq(StructField("f", FileType.external)))
    val bytes = ArrowConverters
      .toBatchWithSchemaIterator(
        fileInternalRows(schema).iterator,
        schema,
        Long.MaxValue,
        Long.MaxValue,
        "UTC",
        true,
        false)
      .next()
    val reader = new ArrowStreamReader(new ByteArrayInputStream(bytes), ArrowUtils.rootAllocator)
    try {
      val field = reader.getVectorSchemaRoot.getSchema.findField("f")
      assert(field.getType === ArrowType.Struct.INSTANCE)
      assert(
        field.getChildren.asScala.map(_.getName) ===
          Seq("uri", "offset", "size", "content_type", "checksum", "inline"))
      assert(
        field.getChildren.get(0).getMetadata.asScala ===
          Map("file" -> "true", "file_mode" -> "external"))
    } finally {
      reader.close()
    }
  }

  test("SPARK-59276: restore an ordinary requested UDT in a local relation") {
    val ordinaryUdt = new PythonUserDefinedType(
      ArrayType(DoubleType, containsNull = false),
      "pyspark.testing.objects.PythonOnlyUDT",
      "serialized")
    val requestedSchema = StructType(StructField("value", ordinaryUdt) :: Nil)
    val relation = proto.Relation
      .newBuilder()
      .setLocalRelation(proto.LocalRelation.newBuilder().setSchema(requestedSchema.json))
      .build()
    assert(Dataset.ofRows(spark, transform(relation)).schema("value").dataType === ordinaryUdt)
  }

  test("Empty ArrowBatch") {
    val schema = StructType(Seq(StructField("int", IntegerType)))
    val data = ArrowConverters.createEmptyArrowBatch(schema, null, true, false)
    val localRelation = proto.Relation
      .newBuilder()
      .setLocalRelation(
        proto.LocalRelation
          .newBuilder()
          .setData(ByteString.copyFrom(data))
          .build())
      .build()
    val df = Dataset.ofRows(spark, transform(localRelation))
    assert(schema == df.schema)
    assert(df.isEmpty)
  }

  test("Illegal LocalRelation data") {
    intercept[Exception] {
      transform(
        proto.Relation
          .newBuilder()
          .setLocalRelation(
            proto.LocalRelation
              .newBuilder()
              .setData(ByteString.copyFrom("illegal".getBytes()))
              .build())
          .build())
    }
  }

  test("Test duplicated names in WithColumns") {
    val logical = transform(
      proto.Relation
        .newBuilder()
        .setWithColumns(
          proto.WithColumns
            .newBuilder()
            .setInput(readRel)
            .addAliases(
              proto.Expression.Alias
                .newBuilder()
                .addName("test")
                .setExpr(proto.Expression.newBuilder
                  .setLiteral(proto.Expression.Literal.newBuilder.setInteger(32))))
            .addAliases(proto.Expression.Alias
              .newBuilder()
              .addName("test")
              .setExpr(proto.Expression.newBuilder
                .setLiteral(proto.Expression.Literal.newBuilder.setInteger(32)))))
        .build())

    intercept[AnalysisException](Dataset.ofRows(spark, logical))
  }

  test("Test multi nameparts for column names in WithColumns") {
    val e = intercept[InvalidPlanInput] {
      transform(
        proto.Relation
          .newBuilder()
          .setWithColumns(
            proto.WithColumns
              .newBuilder()
              .setInput(readRel)
              .addAliases(
                proto.Expression.Alias
                  .newBuilder()
                  .addName("part1")
                  .addName("part2")
                  .setExpr(proto.Expression.newBuilder
                    .setLiteral(proto.Expression.Literal.newBuilder.setInteger(32)))))
          .build())
    }
    assert(e.getMessage.contains("part1, part2"))
  }

  test("transform UnresolvedStar and ExpressionString") {
    val sql =
      "SELECT * FROM VALUES (1,'spark',1), (2,'hadoop',2), (3,'kafka',3) AS tab(id, name, value)"
    val input = proto.Relation
      .newBuilder()
      .setSql(
        proto.SQL
          .newBuilder()
          .setQuery(sql)
          .build())

    val project =
      proto.Project
        .newBuilder()
        .setInput(input)
        .addExpressions(
          proto.Expression
            .newBuilder()
            .setUnresolvedStar(UnresolvedStar.newBuilder().build())
            .build())
        .addExpressions(
          proto.Expression
            .newBuilder()
            .setExpressionString(ExpressionString.newBuilder().setExpression("name").build())
            .build())
        .build()

    val df =
      Dataset.ofRows(spark, transform(proto.Relation.newBuilder.setProject(project).build()))
    val array = df.collect()
    assert(array.length == 3)
    assert(array(0).toString == InternalRow(1, "spark", 1, "spark").toString)
    assert(array(1).toString == InternalRow(2, "hadoop", 2, "hadoop").toString)
    assert(array(2).toString == InternalRow(3, "kafka", 3, "kafka").toString)
  }

  test("SPARK-58341: transform SQL with 5 or more positional arguments binds in order") {
    val sql = proto.SQL
      .newBuilder()
      .setQuery("SELECT ?, ?, ?, ?, ?, ?")
    (1 to 6).foreach { v =>
      sql.addPosArguments(proto.Expression.newBuilder().setLiteral(toLiteralProto(v)))
    }

    val df = Dataset.ofRows(spark, transform(proto.Relation.newBuilder.setSql(sql).build()))
    assert(df.collect() === Array(Row(1, 2, 3, 4, 5, 6)))
  }

  test("transform UnresolvedStar with target field") {
    val rows = (0 until 10).map { i =>
      InternalRow(InternalRow(InternalRow(i, i + 1)))
    }

    val schema = StructType(
      Seq(
        StructField(
          "a",
          StructType(Seq(StructField(
            "b",
            StructType(Seq(StructField("c", IntegerType), StructField("d", IntegerType)))))))))
    val inputRows = rows.map { row =>
      val proj = UnsafeProjection.create(schema)
      proj(row).copy()
    }

    val localRelation = createLocalRelationProto(schema, inputRows)

    val project =
      proto.Project
        .newBuilder()
        .setInput(localRelation)
        .addExpressions(
          proto.Expression
            .newBuilder()
            .setUnresolvedStar(UnresolvedStar.newBuilder().setUnparsedTarget("a.b.*").build())
            .build())
        .build()

    val df =
      Dataset.ofRows(spark, transform(proto.Relation.newBuilder.setProject(project).build()))
    assertResult(df.schema)(
      StructType(Seq(StructField("c", IntegerType), StructField("d", IntegerType))))

    val array = df.collect()
    assert(array.length == 10)
    for (i <- 0 until 10) {
      assert(i == array(i).getInt(0))
      assert(i + 1 == array(i).getInt(1))
    }
  }

  test("transform Project with Alias") {
    val input = proto.Expression
      .newBuilder()
      .setLiteral(
        proto.Expression.Literal
          .newBuilder()
          .setInteger(1)
          .build())

    val project =
      proto.Project
        .newBuilder()
        .addExpressions(
          proto.Expression
            .newBuilder()
            .setAlias(Alias.newBuilder().setExpr(input).addName("id").build())
            .build())
        .build()

    val df =
      Dataset.ofRows(spark, transform(proto.Relation.newBuilder.setProject(project).build()))
    assert(df.schema.fields.toSeq.map(_.name) == Seq("id"))
  }

  test("Hint") {
    val input = proto.Relation
      .newBuilder()
      .setSql(
        proto.SQL
          .newBuilder()
          .setQuery("select id from range(10)")
          .build())

    val logical = transform(
      proto.Relation
        .newBuilder()
        .setHint(proto.Hint
          .newBuilder()
          .setInput(input)
          .setName("REPARTITION")
          .addParameters(proto.Expression.newBuilder().setLiteral(toLiteralProto(10000)).build()))
        .build())

    val df = Dataset.ofRows(spark, logical)
    assert(df.rdd.partitions.length == 10000)
  }

  test("Hint with illegal name will be ignored") {
    val input = proto.Relation
      .newBuilder()
      .setSql(
        proto.SQL
          .newBuilder()
          .setQuery("select id from range(10)")
          .build())

    val logical = transform(
      proto.Relation
        .newBuilder()
        .setHint(
          proto.Hint
            .newBuilder()
            .setInput(input)
            .setName("illegal"))
        .build())
    assert(10 === Dataset.ofRows(spark, logical).count())
  }

  test("Hint with string attribute parameters") {
    val input = proto.Relation
      .newBuilder()
      .setSql(
        proto.SQL
          .newBuilder()
          .setQuery("select id from range(10)")
          .build())

    val logical = transform(
      proto.Relation
        .newBuilder()
        .setHint(proto.Hint
          .newBuilder()
          .setInput(input)
          .setName("REPARTITION")
          .addParameters(proto.Expression.newBuilder().setLiteral(toLiteralProto("id")).build()))
        .build())
    assert(10 === Dataset.ofRows(spark, logical).count())
  }

  test("Hint with wrong parameters") {
    val input = proto.Relation
      .newBuilder()
      .setSql(
        proto.SQL
          .newBuilder()
          .setQuery("select id from range(10)")
          .build())

    val logical = transform(
      proto.Relation
        .newBuilder()
        .setHint(proto.Hint
          .newBuilder()
          .setInput(input)
          .setName("REPARTITION")
          .addParameters(proto.Expression.newBuilder().setLiteral(toLiteralProto(true)).build()))
        .build())
    intercept[AnalysisException](Dataset.ofRows(spark, logical))
  }

  test("transform SortOrder") {
    val input = proto.Relation
      .newBuilder()
      .setSql(
        proto.SQL
          .newBuilder()
          .setQuery("SELECT id FROM VALUES (5),(1),(2),(6),(4),(3),(7),(9),(8),(null) AS tab(id)")
          .build())

    val relation = proto.Relation
      .newBuilder()
      .setSort(
        proto.Sort
          .newBuilder()
          .setInput(input)
          .setIsGlobal(false)
          .addOrder(
            proto.Expression.SortOrder
              .newBuilder()
              .setDirectionValue(
                proto.Expression.SortOrder.SortDirection.SORT_DIRECTION_ASCENDING_VALUE)
              .setNullOrdering(proto.Expression.SortOrder.NullOrdering.SORT_NULLS_FIRST)
              .setChild(proto.Expression
                .newBuilder()
                .setExpressionString(
                  proto.Expression.ExpressionString.newBuilder().setExpression("id")))))
      .build()
    val df = Dataset.ofRows(spark, transform(relation))
    df.foreachPartition { p: Iterator[Row] =>
      var previousValue: Int = -1
      p.foreach { r =>
        val v = r.getAs[Int](0)
        // null will be converted to 0
        if (v == 0) {
          assert(previousValue == -1, "null should be first")
        }
        if (previousValue != -1) {
          assert(v > previousValue, "Partition is not ordered.")
        }
        previousValue = v
      }
    }
  }

  test("RepartitionByExpression") {
    val input = proto.Relation
      .newBuilder()
      .setSql(
        proto.SQL
          .newBuilder()
          .setQuery("select id from range(10)")
          .build())

    val logical = transform(
      proto.Relation
        .newBuilder()
        .setRepartitionByExpression(
          proto.RepartitionByExpression
            .newBuilder()
            .setInput(input)
            .setNumPartitions(3)
            .addPartitionExprs(proto.Expression.newBuilder
              .setExpressionString(proto.Expression.ExpressionString.newBuilder
                .setExpression("id % 2"))))
        .build())

    val df = Dataset.ofRows(spark, logical)
    assert(df.rdd.partitions.length == 3)
    val valueToPartition = df
      .selectExpr("id", "spark_partition_id()")
      .rdd
      .map(row => (row.getLong(0), row.getInt(1)))
      .collectAsMap()
    for ((value, partition) <- valueToPartition) {
      if (value % 2 == 0) {
        assert(partition == valueToPartition(0), "dataframe is not partitioned by `id % 2`")
      } else {
        assert(partition == valueToPartition(1), "dataframe is not partitioned by `id % 2`")
      }
    }
  }

  test("Repartition by range") {
    val input = proto.Relation
      .newBuilder()
      .setSql(
        proto.SQL
          .newBuilder()
          .setQuery("select id from range(10)")
          .build())

    val logical = transform(
      proto.Relation
        .newBuilder()
        .setRepartitionByExpression(
          proto.RepartitionByExpression
            .newBuilder()
            .setInput(input)
            .setNumPartitions(3)
            .addPartitionExprs(
              proto.Expression.newBuilder
                .setSortOrder(
                  proto.Expression.SortOrder.newBuilder
                    .setDirectionValue(
                      proto.Expression.SortOrder.SortDirection.SORT_DIRECTION_ASCENDING_VALUE)
                    .setNullOrdering(proto.Expression.SortOrder.NullOrdering.SORT_NULLS_FIRST)
                    .setChild(proto.Expression
                      .newBuilder()
                      .setExpressionString(
                        proto.Expression.ExpressionString.newBuilder().setExpression("id"))))))
        .build())

    val df = Dataset.ofRows(spark, logical)
    assert(df.rdd.partitions.length == 3)
    df.rdd.foreachPartition { p =>
      var previousValue = -1L
      p.foreach { r =>
        val v = r.getLong(0)
        if (previousValue != -1L) {
          assert(previousValue < v, "partition is not ordered.")
        }
        previousValue = v
      }
    }
  }

  test("RepartitionByExpression with wrong parameters") {
    val input = proto.Relation
      .newBuilder()
      .setSql(
        proto.SQL
          .newBuilder()
          .setQuery("select id from range(10)")
          .build())

    val logical = transform(
      proto.Relation
        .newBuilder()
        .setRepartitionByExpression(
          proto.RepartitionByExpression
            .newBuilder()
            .setInput(input)
            .addPartitionExprs(proto.Expression.newBuilder
              .setExpressionString(proto.Expression.ExpressionString.newBuilder
                .setExpression("illegal"))))
        .build())

    intercept[AnalysisException](Dataset.ofRows(spark, logical))
  }

  test("Internal functions") {
    def getProjectRelationWithFn(name: String, isInternal: Option[Boolean]): proto.Relation = {
      val fn = proto.Expression.UnresolvedFunction.newBuilder.setFunctionName(name)
      isInternal.foreach(fn.setIsInternal)
      val proj = proto.Project.newBuilder
        .setInput(readRel)
        .addExpressions(proto.Expression.newBuilder.setUnresolvedFunction(fn))
      proto.Relation.newBuilder.setProject(proj).build()
    }

    def getUnresolvedFunction(plan: LogicalPlan): UnresolvedFunction =
      plan.expressions.head.asInstanceOf[UnresolvedAlias].child.asInstanceOf[UnresolvedFunction]

    // "bloom_filter_agg" is an internal function.
    val plan1 = transform(getProjectRelationWithFn("bloom_filter_agg", isInternal = None))
    val fn1 = getUnresolvedFunction(plan1)
    assert(fn1.nameParts.head == "bloom_filter_agg")
    assert(fn1.isInternal)

    // "abcde" is not an internal function.
    val plan2 = transform(getProjectRelationWithFn("abcde", isInternal = None))
    val fn2 = getUnresolvedFunction(plan2)
    assert(fn2.nameParts.head == "abcde")
    assert(!fn2.isInternal)

    // "abcde" is not an internal function but we could set it to be internal.
    val plan3 = transform(getProjectRelationWithFn("abcde", isInternal = Some(true)))
    val fn3 = getUnresolvedFunction(plan3)
    assert(fn3.nameParts.head == "abcde")
    assert(fn3.isInternal)
  }

  test("SPARK-51820 aggregate list should not contain UnresolvedOrdinal") {
    val ordinal = proto.Expression
      .newBuilder()
      .setLiteral(proto.Expression.Literal.newBuilder().setInteger(1).build())
      .build()

    val sum =
      proto.Expression
        .newBuilder()
        .setUnresolvedFunction(
          proto.Expression.UnresolvedFunction
            .newBuilder()
            .setFunctionName("sum")
            .addArguments(ordinal))
        .build()

    val aggregate = proto.Aggregate.newBuilder
      .setInput(readRel)
      .addAggregateExpressions(sum)
      .addGroupingExpressions(ordinal)
      .setGroupType(proto.Aggregate.GroupType.GROUP_TYPE_ROLLUP)
      .build()

    val plan =
      transform(proto.Relation.newBuilder.setAggregate(aggregate).build()).asInstanceOf[Aggregate]

    assert(plan.aggregateExpressions.forall(aggregateExpression =>
      !aggregateExpression.containsPattern(TreePattern.UNRESOLVED_ORDINAL)))
  }

  test("SPARK-51820 Literals in SortOrder should only be replaced under Sort node") {
    val schema = StructType(Seq(StructField("col1", IntegerType)))
    val data = Seq(InternalRow(1))
    val inputRows = data.map { row =>
      val proj = UnsafeProjection.create(schema)
      proj(row).copy()
    }
    val localRelation = createLocalRelationProto(schema, inputRows)

    val sumFunction = proto.Expression
      .newBuilder()
      .setUnresolvedFunction(
        proto.Expression.UnresolvedFunction
          .newBuilder()
          .setFunctionName("sum")
          .addArguments(
            proto.Expression
              .newBuilder()
              .setUnresolvedAttribute(proto.Expression.UnresolvedAttribute
                .newBuilder()
                .setUnparsedIdentifier("col1"))))
      .build()

    val windowExpression = proto.Expression
      .newBuilder()
      .setWindow(
        proto.Expression.Window
          .newBuilder()
          .setWindowFunction(sumFunction)
          .addOrderSpec(
            proto.Expression.SortOrder
              .newBuilder()
              .setChild(proto.Expression
                .newBuilder()
                .setLiteral(proto.Expression.Literal.newBuilder().setInteger(4)))
              .setDirection(proto.Expression.SortOrder.SortDirection.SORT_DIRECTION_ASCENDING)
              .setNullOrdering(proto.Expression.SortOrder.NullOrdering.SORT_NULLS_FIRST)))
      .build()

    val aliasedWindowExpression = proto.Expression
      .newBuilder()
      .setAlias(
        proto.Expression.Alias
          .newBuilder()
          .setExpr(windowExpression)
          .addName("sum_over"))
      .build()

    val project = proto.Project
      .newBuilder()
      .setInput(localRelation)
      .addExpressions(aliasedWindowExpression)
      .build()

    val result = transform(proto.Relation.newBuilder().setProject(project).build())
    val df = Dataset.ofRows(spark, result)

    val collected = df.collect()
    assert(collected.length == 1)
    assert(df.schema.fields.head.name == "sum_over")
    assert(collected(0).getAs[Long]("sum_over") == 1L)
  }

  test("Time literal") {
    val project = proto.Project.newBuilder
      .addExpressions(
        proto.Expression.newBuilder
          .setLiteral(proto.Expression.Literal.newBuilder.setTime(
            proto.Expression.Literal.newBuilder.getTimeBuilder
              .setNano(86399999999999L)
              .setPrecision(TimeType.MIN_PRECISION)))
          .build())
      .addExpressions(
        proto.Expression.newBuilder
          .setLiteral(
            proto.Expression.Literal.newBuilder.setTime(
              proto.Expression.Literal.newBuilder.getTimeBuilder
                .setNano(86399999999999L)
                .setPrecision(TimeType.MAX_PRECISION)))
          .build())
      .addExpressions(
        proto.Expression.newBuilder
          .setLiteral(
            proto.Expression.Literal.newBuilder.setTime(
              proto.Expression.Literal.newBuilder.getTimeBuilder
                .setNano(86399999999999L)
                .setPrecision(TimeType.DEFAULT_PRECISION)))
          .build())
      .addExpressions(proto.Expression.newBuilder
        .setLiteral(proto.Expression.Literal.newBuilder.setTime(
          proto.Expression.Literal.newBuilder.getTimeBuilder.setNano(86399999999999L)))
        .build())
      .build()

    val logical = transform(proto.Relation.newBuilder.setProject(project).build())
    val df = Dataset.ofRows(spark, logical)
    assertResult(df.schema.fields(0).dataType)(TimeType(TimeType.MIN_PRECISION))
    assertResult(df.schema.fields(1).dataType)(TimeType(TimeType.MAX_PRECISION))
    assertResult(df.schema.fields(2).dataType)(TimeType(TimeType.DEFAULT_PRECISION))
    assertResult(df.schema.fields(3).dataType)(TimeType(TimeType.DEFAULT_PRECISION))
    assertResult(df.collect()(0).toString)(
      InternalRow(
        "23:59:59.999999999",
        "23:59:59.999999999",
        "23:59:59.999999999",
        "23:59:59.999999999").toString)
  }

  test("No handler found for extension shows extension type URL - Relation extension") {
    val extension = StringValue
      .newBuilder()
      .setValue("unknown-relation")
      .build()
    val relation = proto.Relation
      .newBuilder()
      .setExtension(Any.pack(extension))
      .build()

    val intercepted = intercept[InvalidPlanInput] {
      transform(relation)
    }

    assert(
      intercepted.getMessage.contains("No handler found for extension type: " +
        "type.googleapis.com/google.protobuf.StringValue"))
  }

  test("SPARK-62683: a Python data source keeps the lookup support that the client sends") {
    def register(name: String, setFields: proto.PythonDataSource.Builder => Unit): Unit = {
      val dataSource = proto.PythonDataSource
        .newBuilder()
        .setCommand(ByteString.EMPTY)
        .setPythonVer("3")
      setFields(dataSource)
      transform(
        proto.Command
          .newBuilder()
          .setRegisterDataSource(
            proto.CommonInlineUserDefinedDataSource
              .newBuilder()
              .setName(name)
              .setPythonDataSource(dataSource))
          .build())
    }
    val manager = spark.sessionState.dataSourceManager

    // A client that predates the lookup fields sets neither.
    register("no_lookup_fields", _ => ())
    val withoutFields = manager.lookupDataSource("no_lookup_fields")
    assert(!withoutFields.implementsLookupReader && !withoutFields.implementsReader)

    register("lookup_only", _.setImplementsLookupReader(true))
    val lookupOnly = manager.lookupDataSource("lookup_only")
    assert(lookupOnly.implementsLookupReader && !lookupOnly.implementsReader)

    register("hint_mode", _.setImplementsLookupReader(true).setImplementsReader(true))
    val hintMode = manager.lookupDataSource("hint_mode")
    assert(hintMode.implementsLookupReader && hintMode.implementsReader)
  }

  private def runCheckpoint(
      sessionHolder: SessionHolder,
      relation: proto.Relation,
      relationId: String,
      local: Boolean): Unit = {
    val command = proto.Command
      .newBuilder()
      .setCheckpointCommand(
        proto.CheckpointCommand
          .newBuilder()
          .setRelation(relation)
          .setLocal(local)
          .setEager(true)
          .setRelationId(relationId))
      .build()
    val executeHolder = SparkConnectTestUtils.createDummyExecuteHolder(sessionHolder, command)
    new SparkConnectPlanner(executeHolder).processWithoutResponseObserverForTesting(command)
  }

  private def checkDuplicateCheckpointId(
      sessionHolder: SessionHolder,
      relation: proto.Relation,
      relationId: String,
      local: Boolean): Unit = {
    checkError(
      exception = intercept[InvalidPlanInput] {
        runCheckpoint(sessionHolder, relation, relationId, local)
      },
      condition = "CONNECT_INVALID_PLAN.DATAFRAME_ALREADY_EXISTS",
      parameters = Map("dfId" -> relationId, "sessionId" -> sessionHolder.sessionId))
  }

  private def withCheckpointDir(f: File => Unit): Unit = {
    val sc = spark.sparkContext
    val previous = sc.checkpointDir
    withTempDir { dir =>
      try {
        sc.setCheckpointDir(dir.getCanonicalPath)
        f(new File(new URI(sc.getCheckpointDir.get).getPath))
      } finally {
        sc.checkpointDir = previous
      }
    }
  }

  Seq(true, false).foreach { local =>
    val kind = if (local) "local" else "reliable"

    test(s"SPARK-63158: $kind checkpoint with an ID in use fails without running a job") {
      withCheckpointDir { checkpointDir =>
        val sc = spark.sparkContext
        val sessionHolder = SparkConnectTestUtils.createDummySessionHolder(spark)
        val relation = proto.Relation
          .newBuilder()
          .setRange(proto.Range.newBuilder().setStart(0).setEnd(10).setStep(1))
          .build()

        val jobs = new AtomicInteger()
        val listener = new SparkListener {
          override def onJobStart(jobStart: SparkListenerJobStart): Unit = {
            jobs.incrementAndGet()
          }
        }
        def numJobs: Int = {
          sc.listenerBus.waitUntilEmpty()
          jobs.get()
        }

        TestUtils.withListener(sc, listener) { _ =>
          runCheckpoint(sessionHolder, relation, "id", local)
          val checkpointed = sessionHolder.getDataFrameOrThrow("id")
          val jobsBefore = numJobs
          assert(jobsBefore > 0)
          val filesBefore = checkpointDir.list().toSet
          assert(filesBefore.isEmpty == local)

          checkDuplicateCheckpointId(sessionHolder, relation, "id", local)
          assert(numJobs == jobsBefore)
          assert(checkpointDir.list().toSet == filesBefore)
          assert(sessionHolder.getDataFrameOrThrow("id") eq checkpointed)
        }
      }
    }
  }

  test("SPARK-63158: checkpoint with an ID in use fails before transforming the relation") {
    val sessionHolder = SparkConnectTestUtils.createDummySessionHolder(spark)
    val cached = spark.range(1).toDF()
    sessionHolder.cacheDataFrameById("id", cached)
    // Transforming this relation fails with CONNECT_INVALID_PLAN.DATAFRAME_NOT_FOUND.
    val relation = proto.Relation
      .newBuilder()
      .setCachedRemoteRelation(proto.CachedRemoteRelation.newBuilder().setRelationId("missing"))
      .build()

    checkDuplicateCheckpointId(sessionHolder, relation, "id", local = true)
    assert(sessionHolder.getDataFrameOrThrow("id") eq cached)
  }

  test("SPARK-63158: checkpoint does not replace a DataFrame cached while it runs") {
    val sessionHolder = SparkConnectTestUtils.createDummySessionHolder(spark)
    val winner = spark.range(1).toDF()
    // The task runs in this JVM, so it can cache the ID after the checkpoint has started.
    SparkConnectPlannerSuite.taskHook = () => sessionHolder.cacheDataFrameById("id", winner)
    try {
      val callHook = udf { (i: Long) =>
        SparkConnectPlannerSuite.taskHook()
        i
      }
      val input = spark.range(0, 1, 1, 1).select(callHook(col("id")))
      sessionHolder.cacheDataFrameById("input", input)
      val relation = proto.Relation
        .newBuilder()
        .setCachedRemoteRelation(proto.CachedRemoteRelation.newBuilder().setRelationId("input"))
        .build()

      checkDuplicateCheckpointId(sessionHolder, relation, "id", local = true)
      assert(sessionHolder.getDataFrameOrThrow("id") eq winner)
    } finally {
      SparkConnectPlannerSuite.taskHook = () => ()
    }
  }
}

object SparkConnectPlannerSuite {
  // Called from a task, which can not capture non-serializable state in its closure.
  @volatile private var taskHook: () => Unit = () => ()
}
