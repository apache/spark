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

import java.io.File
import java.nio.file.Files

import scala.jdk.CollectionConverters._

import com.google.protobuf.{Any, ByteString, StringValue}
import org.apache.logging.log4j.Level

import org.apache.spark.{SparkException, SparkFunSuite}
import org.apache.spark.api.python.{PythonEvalType, PythonUtils}
import org.apache.spark.connect.proto
import org.apache.spark.connect.proto.Expression.{Alias, ExpressionString, UnresolvedStar}
import org.apache.spark.sql.{AnalysisException, IntegratedUDFTestUtils, Row}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.{NamedStreamingRelation, NameStreamingSources, RelationTimeTravel, UnresolvedAlias, UnresolvedFunction, UnresolvedRelation}
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, PythonUDF, PythonUDTF, UnsafeProjection}
import org.apache.spark.sql.catalyst.plans.logical
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, LogicalPlan}
import org.apache.spark.sql.catalyst.streaming.{Unassigned, UserProvided}
import org.apache.spark.sql.catalyst.trees.{CurrentOrigin, TreePattern}
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.classic.Dataset
import org.apache.spark.sql.connect.SparkConnectTestUtils
import org.apache.spark.sql.connect.common.{DataTypeProtoConverter, InvalidPlanInput}
import org.apache.spark.sql.connect.common.LiteralValueProtoConverter.toLiteralProto
import org.apache.spark.sql.connect.service.SessionHolder
import org.apache.spark.sql.execution.arrow.ArrowConverters
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.Utils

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

  // A Spark Connect client checks its own Python before it sends an Arrow-optimized Python UDF,
  // so the server checks the Python that runs the UDF.

  private def pythonUdf(evalType: Int): proto.CommonInlineUserDefinedFunction =
    proto.CommonInlineUserDefinedFunction
      .newBuilder()
      .setFunctionName("f")
      .setPythonUdf(
        proto.PythonUDF
          .newBuilder()
          .setEvalType(evalType)
          .setOutputType(DataTypeProtoConverter.toConnectProtoType(IntegerType))
          .setPythonVer(IntegratedUDFTestUtils.pythonVer))
      .addArguments(proto.Expression.newBuilder().setLiteral(toLiteralProto(1)))
      .build()

  private def plannedEvalType(evalType: Int, sessionHolder: SessionHolder): Int = {
    val expression = proto.Expression
      .newBuilder()
      .setCommonInlineUserDefinedFunction(pythonUdf(evalType))
      .build()
    new SparkConnectPlanner(sessionHolder)
      .transformExpression(expression)
      .asInstanceOf[PythonUDF]
      .evalType
  }

  private def notInstalled(module: String): String =
    s"""raise ModuleNotFoundError("No module named '$module'", name="$module")"""

  // Runs `f` with the Python of `IntegratedUDFTestUtils` as the Python that runs Python UDFs, and
  // `modules` written to a directory, passed to `f`, in front of its path.
  private def withPythonModules(modules: (String, String)*)(f: File => Unit): Unit = {
    withTempDir { dir =>
      modules.foreach { case (name, code) =>
        Files.writeString(new File(dir, s"$name.py").toPath, code)
      }
      withSQLConf(
        SQLConf.PYSPARK_WORKER_PYTHON_EXECUTABLE.key -> IntegratedUDFTestUtils.pythonExec,
        "spark.pythonWorkerEnv.PYTHONPATH" -> PythonUtils.mergePythonPaths(
          dir.getAbsolutePath,
          IntegratedUDFTestUtils.pysparkPythonPath,
          IntegratedUDFTestUtils.pythonPath)) {
        f(dir)
      }
    }
  }

  test("SPARK-60241: Arrow-optimized Python UDF falls back without PyArrow") {
    assume(IntegratedUDFTestUtils.shouldTestPythonUDFs)
    withPythonModules("pyarrow" -> notInstalled("pyarrow")) { _ =>
      val sessionHolder = SparkConnectTestUtils.createDummySessionHolder(spark)
      assert(
        plannedEvalType(PythonEvalType.SQL_ARROW_BATCHED_UDF, sessionHolder) ===
          PythonEvalType.SQL_BATCHED_UDF)
    }
  }

  test("SPARK-60241: other Python UDFs are left alone without PyArrow") {
    assume(IntegratedUDFTestUtils.shouldTestPythonUDFs)
    withPythonModules("pyarrow" -> notInstalled("pyarrow")) { _ =>
      val sessionHolder = SparkConnectTestUtils.createDummySessionHolder(spark)
      Seq(PythonEvalType.SQL_BATCHED_UDF, PythonEvalType.SQL_SCALAR_PANDAS_UDF).foreach {
        evalType => assert(plannedEvalType(evalType, sessionHolder) === evalType)
      }
    }
  }

  test("SPARK-60241: Arrow-optimized Python UDF stays Arrow-optimized without pandas") {
    assume(IntegratedUDFTestUtils.shouldTestPandasUDFs)
    withPythonModules("pandas" -> notInstalled("pandas")) { _ =>
      val sessionHolder = SparkConnectTestUtils.createDummySessionHolder(spark)
      assert(
        plannedEvalType(PythonEvalType.SQL_ARROW_BATCHED_UDF, sessionHolder) ===
          PythonEvalType.SQL_ARROW_BATCHED_UDF)
    }
  }

  test("SPARK-60241: Arrow-optimized Python UDF falls back without pandas in legacy mode") {
    assume(IntegratedUDFTestUtils.shouldTestPandasUDFs)
    withPythonModules("pandas" -> notInstalled("pandas")) { _ =>
      val sessionHolder = SparkConnectTestUtils.createDummySessionHolder(spark)
      assert(
        plannedEvalType(PythonEvalType.SQL_ARROW_BATCHED_UDF, sessionHolder) ===
          PythonEvalType.SQL_ARROW_BATCHED_UDF)
      withSQLConf(SQLConf.PYTHON_UDF_LEGACY_PANDAS_CONVERSION_ENABLED.key -> "true") {
        assert(
          plannedEvalType(PythonEvalType.SQL_ARROW_BATCHED_UDF, sessionHolder) ===
            PythonEvalType.SQL_BATCHED_UDF)
      }
    }
  }

  test("SPARK-60241: Arrow-optimized Python UDF stays Arrow-optimized if the check cannot run") {
    assume(IntegratedUDFTestUtils.shouldTestPythonUDFs)
    withPythonModules("pyarrow" -> notInstalled("pyarrow")) { dir =>
      withSQLConf(
        SQLConf.PYSPARK_WORKER_PYTHON_EXECUTABLE.key -> new File(
          dir,
          "missing").getAbsolutePath) {
        val sessionHolder = SparkConnectTestUtils.createDummySessionHolder(spark)
        assert(
          plannedEvalType(PythonEvalType.SQL_ARROW_BATCHED_UDF, sessionHolder) ===
            PythonEvalType.SQL_ARROW_BATCHED_UDF)
      }
    }
  }

  test("SPARK-60241: Arrow-optimized Python UDF is left alone with an invalid worker env") {
    assume(IntegratedUDFTestUtils.shouldTestPythonUDFs)
    withPythonModules("pyarrow" -> notInstalled("pyarrow")) { _ =>
      // A reserved name, which only fails the launch of the worker, with its own error.
      withSQLConf("spark.pythonWorkerEnv.SPARK_SPARK60241" -> "1") {
        val sessionHolder = SparkConnectTestUtils.createDummySessionHolder(spark)
        assert(
          plannedEvalType(PythonEvalType.SQL_ARROW_BATCHED_UDF, sessionHolder) ===
            PythonEvalType.SQL_ARROW_BATCHED_UDF)
        assert(sessionHolder.arrowOptimizationChecks.isEmpty)
      }
    }
  }

  test("SPARK-60241: the check runs the Python that runs Python UDFs") {
    assume(IntegratedUDFTestUtils.shouldTestPythonUDFs && !Utils.isWindows)
    withTempDir { dir =>
      Files.writeString(new File(dir, "pyarrow.py").toPath, notInstalled("pyarrow"))
      // A Python without PyArrow, which records that it ran.
      val ran = new File(dir, "ran")
      val python = new File(dir, "python")
      Files.writeString(
        python.toPath,
        s"""#!/bin/sh
           |touch "$ran"
           |export PYTHONPATH="$dir:$$PYTHONPATH"
           |exec "${IntegratedUDFTestUtils.pythonExec}" "$$@"
           |""".stripMargin)
      assert(python.setExecutable(true))
      withSQLConf(
        SQLConf.PYSPARK_WORKER_PYTHON_EXECUTABLE.key -> python.getAbsolutePath,
        "spark.pythonWorkerEnv.PYTHONPATH" -> PythonUtils.mergePythonPaths(
          IntegratedUDFTestUtils.pysparkPythonPath,
          IntegratedUDFTestUtils.pythonPath)) {
        val sessionHolder = SparkConnectTestUtils.createDummySessionHolder(spark)
        assert(
          plannedEvalType(PythonEvalType.SQL_ARROW_BATCHED_UDF, sessionHolder) ===
            PythonEvalType.SQL_BATCHED_UDF)
        assert(ran.exists())
      }
    }
  }

  test("SPARK-60241: the check runs, and warns, once per session") {
    assume(IntegratedUDFTestUtils.shouldTestPythonUDFs)
    withPythonModules("pyarrow" -> notInstalled("pyarrow")) { dir =>
      val logAppender = new LogAppender("Arrow optimization fallback warning")
      withLogAppender(logAppender, level = Some(Level.WARN)) {
        val sessionHolder = SparkConnectTestUtils.createDummySessionHolder(spark)
        assert(
          plannedEvalType(PythonEvalType.SQL_ARROW_BATCHED_UDF, sessionHolder) ===
            PythonEvalType.SQL_BATCHED_UDF)
        // A check would pass now, but the session keeps the result of its first one.
        Files.writeString(new File(dir, "pyarrow.py").toPath, "__version__ = '99.0.0'")
        assert(
          plannedEvalType(PythonEvalType.SQL_ARROW_BATCHED_UDF, sessionHolder) ===
            PythonEvalType.SQL_BATCHED_UDF)
        val newSessionHolder = SparkConnectTestUtils.createDummySessionHolder(spark)
        assert(
          plannedEvalType(PythonEvalType.SQL_ARROW_BATCHED_UDF, newSessionHolder) ===
            PythonEvalType.SQL_ARROW_BATCHED_UDF)
      }
      val warnings = logAppender.loggingEvents
        .map(_.getMessage.getFormattedMessage)
        .filter(_.contains("Arrow optimization failed to enable"))
      assert(warnings.size === 1)
      assert(warnings.head.contains("[PACKAGE_NOT_INSTALLED] PyArrow >= "))
    }
  }

  test("SPARK-60241: the session checks again for another Python or environment") {
    assume(IntegratedUDFTestUtils.shouldTestPythonUDFs && !Utils.isWindows)
    withPythonModules("pyarrow" -> notInstalled("pyarrow")) { noPyArrow =>
      val sessionHolder = SparkConnectTestUtils.createDummySessionHolder(spark)
      assert(
        plannedEvalType(PythonEvalType.SQL_ARROW_BATCHED_UDF, sessionHolder) ===
          PythonEvalType.SQL_BATCHED_UDF)
      // Another environment, whose path has a PyArrow.
      withPythonModules("pyarrow" -> "__version__ = '99.0.0'") { _ =>
        assert(
          plannedEvalType(PythonEvalType.SQL_ARROW_BATCHED_UDF, sessionHolder) ===
            PythonEvalType.SQL_ARROW_BATCHED_UDF)
        // Another Python, which puts the directory without PyArrow in front of that path.
        val python = new File(noPyArrow, "python")
        Files.writeString(
          python.toPath,
          s"""#!/bin/sh
             |export PYTHONPATH="$noPyArrow:$$PYTHONPATH"
             |exec "${IntegratedUDFTestUtils.pythonExec}" "$$@"
             |""".stripMargin)
        assert(python.setExecutable(true))
        withSQLConf(SQLConf.PYSPARK_WORKER_PYTHON_EXECUTABLE.key -> python.getAbsolutePath) {
          assert(
            plannedEvalType(PythonEvalType.SQL_ARROW_BATCHED_UDF, sessionHolder) ===
              PythonEvalType.SQL_BATCHED_UDF)
        }
      }
    }
  }

  test("SPARK-60241: registered Arrow-optimized Python UDF falls back without PyArrow") {
    assume(IntegratedUDFTestUtils.shouldTestPythonUDFs)
    withPythonModules("pyarrow" -> notInstalled("pyarrow")) { _ =>
      try {
        transform(
          proto.Command
            .newBuilder()
            .setRegisterFunction(pythonUdf(PythonEvalType.SQL_ARROW_BATCHED_UDF))
            .build())
        val evalTypes = spark
          .sql("SELECT f(1)")
          .queryExecution
          .analyzed
          .expressions
          .flatMap(_.collect { case udf: PythonUDF => udf.evalType })
        assert(evalTypes === Seq(PythonEvalType.SQL_BATCHED_UDF))
      } finally {
        spark.sessionState.catalog.dropTempFunction("f", ignoreIfNotExists = true)
      }
    }
  }

  // The same check for Arrow-optimized Python UDTFs.

  private def pythonUdtf(evalType: Int): proto.CommonInlineUserDefinedTableFunction =
    proto.CommonInlineUserDefinedTableFunction
      .newBuilder()
      .setFunctionName("t")
      .setPythonUdtf(
        proto.PythonUDTF
          .newBuilder()
          .setEvalType(evalType)
          .setReturnType(DataTypeProtoConverter.toConnectProtoType(
            StructType(Seq(StructField("i", IntegerType)))))
          .setPythonVer(IntegratedUDFTestUtils.pythonVer))
      .addArguments(proto.Expression.newBuilder().setLiteral(toLiteralProto(1)))
      .build()

  private def udtfEvalTypes(plan: LogicalPlan): Seq[Int] =
    plan.flatMap(_.expressions.flatMap(_.collect { case udtf: PythonUDTF => udtf.evalType }))

  private def plannedUdtfEvalType(evalType: Int, sessionHolder: SessionHolder): Int = {
    val relation = proto.Relation
      .newBuilder()
      .setCommonInlineUserDefinedTableFunction(pythonUdtf(evalType))
      .build()
    val evalTypes = udtfEvalTypes(
      new SparkConnectPlanner(sessionHolder).transformRelation(relation))
    assert(evalTypes.size === 1)
    evalTypes.head
  }

  test("SPARK-60828: Arrow-optimized Python UDTF falls back without PyArrow") {
    assume(IntegratedUDFTestUtils.shouldTestPythonUDFs)
    withPythonModules("pyarrow" -> notInstalled("pyarrow")) { _ =>
      val sessionHolder = SparkConnectTestUtils.createDummySessionHolder(spark)
      assert(
        plannedUdtfEvalType(PythonEvalType.SQL_ARROW_TABLE_UDF, sessionHolder) ===
          PythonEvalType.SQL_TABLE_UDF)
    }
  }

  test("SPARK-60828: other Python UDTFs are left alone without PyArrow") {
    assume(IntegratedUDFTestUtils.shouldTestPythonUDFs)
    withPythonModules("pyarrow" -> notInstalled("pyarrow")) { _ =>
      val sessionHolder = SparkConnectTestUtils.createDummySessionHolder(spark)
      Seq(PythonEvalType.SQL_TABLE_UDF, PythonEvalType.SQL_ARROW_UDTF).foreach { evalType =>
        assert(plannedUdtfEvalType(evalType, sessionHolder) === evalType)
      }
    }
  }

  test("SPARK-60828: Arrow-optimized Python UDTF falls back without pandas in legacy mode") {
    assume(IntegratedUDFTestUtils.shouldTestPandasUDFs)
    withPythonModules("pandas" -> notInstalled("pandas")) { _ =>
      val sessionHolder = SparkConnectTestUtils.createDummySessionHolder(spark)
      assert(
        plannedUdtfEvalType(PythonEvalType.SQL_ARROW_TABLE_UDF, sessionHolder) ===
          PythonEvalType.SQL_ARROW_TABLE_UDF)
      // The legacy conversion for Python UDFs does not apply to UDTFs.
      withSQLConf(SQLConf.PYTHON_UDF_LEGACY_PANDAS_CONVERSION_ENABLED.key -> "true") {
        assert(
          plannedUdtfEvalType(PythonEvalType.SQL_ARROW_TABLE_UDF, sessionHolder) ===
            PythonEvalType.SQL_ARROW_TABLE_UDF)
      }
      withSQLConf(SQLConf.PYTHON_TABLE_UDF_LEGACY_PANDAS_CONVERSION_ENABLED.key -> "true") {
        assert(
          plannedUdtfEvalType(PythonEvalType.SQL_ARROW_TABLE_UDF, sessionHolder) ===
            PythonEvalType.SQL_TABLE_UDF)
      }
    }
  }

  test("SPARK-60828: Python UDFs and UDTFs share the check of the session") {
    assume(IntegratedUDFTestUtils.shouldTestPythonUDFs)
    withPythonModules("pyarrow" -> notInstalled("pyarrow")) { _ =>
      val logAppender = new LogAppender("Arrow optimization fallback warning")
      withLogAppender(logAppender, level = Some(Level.WARN)) {
        val sessionHolder = SparkConnectTestUtils.createDummySessionHolder(spark)
        assert(
          plannedEvalType(PythonEvalType.SQL_ARROW_BATCHED_UDF, sessionHolder) ===
            PythonEvalType.SQL_BATCHED_UDF)
        assert(
          plannedUdtfEvalType(PythonEvalType.SQL_ARROW_TABLE_UDF, sessionHolder) ===
            PythonEvalType.SQL_TABLE_UDF)
        assert(sessionHolder.arrowOptimizationChecks.size === 1)
      }
      val warnings = logAppender.loggingEvents
        .map(_.getMessage.getFormattedMessage)
        .filter(_.contains("Arrow optimization failed to enable"))
      assert(warnings.size === 1)
    }
  }

  test("SPARK-60828: registered Arrow-optimized Python UDTF falls back without PyArrow") {
    assume(IntegratedUDFTestUtils.shouldTestPythonUDFs)
    withPythonModules("pyarrow" -> notInstalled("pyarrow")) { _ =>
      try {
        transform(
          proto.Command
            .newBuilder()
            .setRegisterTableFunction(pythonUdtf(PythonEvalType.SQL_ARROW_TABLE_UDF))
            .build())
        assert(
          udtfEvalTypes(spark.sql("SELECT * FROM t(1)").queryExecution.analyzed) ===
            Seq(PythonEvalType.SQL_TABLE_UDF))
      } finally {
        spark.sessionState.catalog.dropTempFunction("t", ignoreIfNotExists = true)
      }
    }
  }
}
