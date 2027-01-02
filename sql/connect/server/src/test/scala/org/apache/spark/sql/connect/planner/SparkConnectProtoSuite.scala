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

import java.nio.file.{Files, Paths}
import java.util.concurrent.ConcurrentLinkedQueue

import scala.jdk.CollectionConverters._

import com.google.protobuf.ByteString

import org.apache.spark.{SparkClassNotFoundException, SparkException, SparkIllegalArgumentException}
import org.apache.spark.connect.proto
import org.apache.spark.connect.proto.Expression
import org.apache.spark.connect.proto.Join.JoinType
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent}
import org.apache.spark.sql.{AnalysisException, Column, Observation, Row, SaveMode}
import org.apache.spark.sql.catalyst.analysis
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, GenericInternalRow, UnresolvedInSubqueryPlanId, UnsafeProjection}
import org.apache.spark.sql.catalyst.optimizer.RewriteAsOfJoin
import org.apache.spark.sql.catalyst.plans.{FullOuter, Inner, LeftAnti, LeftOuter, LeftSemi, PlanTest, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical
import org.apache.spark.sql.catalyst.plans.logical.{AsOfJoin, CollectMetrics, Deduplicate, DeduplicateWithinWatermark, Distinct, LocalRelation, LogicalPlan}
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.classic.ClassicConversions._
import org.apache.spark.sql.classic.DataFrame
import org.apache.spark.sql.connect.common.InvalidPlanInput
import org.apache.spark.sql.connect.common.LiteralValueProtoConverter.toLiteralProto
import org.apache.spark.sql.connect.dsl.MockRemoteSession
import org.apache.spark.sql.connect.dsl.commands._
import org.apache.spark.sql.connect.dsl.expressions._
import org.apache.spark.sql.connect.dsl.plans._
import org.apache.spark.sql.connector.catalog.{Column => ColumnV2, Identifier, InMemoryTableCatalog, TableCatalog}
import org.apache.spark.sql.connector.catalog.CatalogV2Implicits.CatalogHelper
import org.apache.spark.sql.execution.arrow.ArrowConverters
import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.Utils

/**
 * This suite is based on connect DSL and test that given same dataframe operations, whether
 * connect could construct a proto plan that can be translated back, and after analyzed, be the
 * same as Spark dataframe's generated plan.
 */
class SparkConnectProtoSuite extends PlanTest with SparkConnectPlanTest {
  lazy val connect = new MockRemoteSession()

  lazy val connectTestRelation =
    createLocalRelationProto(
      Seq(AttributeReference("id", IntegerType)(), AttributeReference("name", StringType)()),
      Seq.empty)

  lazy val connectTestRelation2 =
    createLocalRelationProto(
      Seq(AttributeReference("id", IntegerType)(), AttributeReference("name", StringType)()),
      Seq.empty)

  lazy val connectTestRelation3 =
    createLocalRelationProto(
      Seq(AttributeReference("id", IntegerType)(), AttributeReference("date", TimestampType)()),
      Seq.empty)

  lazy val connectTestRelationMap =
    createLocalRelationProto(
      Seq(AttributeReference("id", MapType(StringType, StringType))()),
      Seq.empty)

  lazy val sparkTestRelation: DataFrame =
    spark.createDataFrame(
      new java.util.ArrayList[Row](),
      StructType(Seq(StructField("id", IntegerType), StructField("name", StringType))))

  lazy val sparkTestRelation2: DataFrame =
    spark.createDataFrame(
      new java.util.ArrayList[Row](),
      StructType(Seq(StructField("id", IntegerType), StructField("name", StringType))))

  lazy val sparkTestRelation3: DataFrame =
    spark.createDataFrame(
      new java.util.ArrayList[Row](),
      StructType(Seq(StructField("id", IntegerType), StructField("date", TimestampType))))

  lazy val sparkTestRelationMap: DataFrame =
    spark.createDataFrame(
      new java.util.ArrayList[Row](),
      StructType(Seq(StructField("id", MapType(StringType, StringType)))))

  lazy val localRelation =
    createLocalRelationProto(Seq(AttributeReference("id", IntegerType)()), Seq.empty)

  test("Basic select") {
    val connectPlan = connectTestRelation.select("id".protoAttr)
    val sparkPlan = sparkTestRelation.select("id")
    comparePlans(connectPlan, sparkPlan)
  }

  test("Basic select timestamp") {
    val connectPlan = connectTestRelation3.select("date".protoAttr)
    val sparkPlan = sparkTestRelation3.select("date")
    comparePlans(connectPlan, sparkPlan)
  }

  test("Test select expression in strings") {
    val connectPlan = connectTestRelation.selectExpr("abs(id)", "name")
    val sparkPlan = sparkTestRelation.selectExpr("abs(id)", "name")
    comparePlans(connectPlan, sparkPlan)
  }

  test("UnresolvedFunction resolution.") {
    val connectPlan =
      connectTestRelation.select(callFunction(Seq("default", "hex"), Seq("id".protoAttr)))

    assertThrows[UnsupportedOperationException] {
      analyzePlan(transform(connectPlan))
    }

    val validPlan = connectTestRelation.select(callFunction(Seq("hex"), Seq("id".protoAttr)))
    assert(analyzePlan(transform(validPlan)) != null)
  }

  test("Basic filter") {
    val connectPlan = connectTestRelation.where("id".protoAttr < 0)
    val sparkPlan = sparkTestRelation.where(Column("id") < 0)
    comparePlans(connectPlan, sparkPlan)
  }

  test("Basic joins with different join types") {
    val connectPlan = connectTestRelation.join(connectTestRelation2)
    val sparkPlan = sparkTestRelation.join(sparkTestRelation2)
    comparePlans(connectPlan, sparkPlan)

    val connectPlan2 = connectTestRelation.join(connectTestRelation2)
    val sparkPlan2 = sparkTestRelation.join(sparkTestRelation2)
    comparePlans(connectPlan2, sparkPlan2)

    for ((t, y) <- Seq(
        (JoinType.JOIN_TYPE_LEFT_OUTER, LeftOuter),
        (JoinType.JOIN_TYPE_RIGHT_OUTER, RightOuter),
        (JoinType.JOIN_TYPE_FULL_OUTER, FullOuter),
        (JoinType.JOIN_TYPE_LEFT_ANTI, LeftAnti),
        (JoinType.JOIN_TYPE_LEFT_SEMI, LeftSemi),
        (JoinType.JOIN_TYPE_INNER, Inner))) {

      val connectPlan3 = connectTestRelation.join(connectTestRelation2, t, Seq("id"))
      val sparkPlan3 = sparkTestRelation.join(sparkTestRelation2, Seq("id"), y.toString)
      comparePlans(connectPlan3, sparkPlan3)
    }

    val connectPlan4 =
      connectTestRelation.join(connectTestRelation2, JoinType.JOIN_TYPE_INNER, Seq("name"))
    val sparkPlan4 = sparkTestRelation.join(sparkTestRelation2, Seq("name"), Inner.toString)
    comparePlans(connectPlan4, sparkPlan4)
  }

  test("Test sample") {
    val connectPlan = connectTestRelation.sample(0, 0.2, false, 1)
    val sparkPlan = sparkTestRelation.sample(false, 0.2 - 0, 1)
    comparePlans(connectPlan, sparkPlan)
  }

  test("SPARK-56503: Test sample with a sample method") {
    import proto.Sample.SampleMethod._
    // Clients that predate the sample method leave it unset, which means BERNOULLI.
    comparePlans(
      connectTestRelation.sample(0, 0.2, false, 1, SAMPLE_METHOD_UNSPECIFIED),
      sparkTestRelation.sample(false, 0.2, 1))
    comparePlans(
      connectTestRelation.sample(0, 0.2, false, 1, SAMPLE_METHOD_BERNOULLI),
      sparkTestRelation.sample(0.2, 1L, "bernoulli"))
    comparePlans(
      connectTestRelation.sample(0, 0.2, false, 1, SAMPLE_METHOD_SYSTEM),
      sparkTestRelation.sample(0.2, 1L, "system"))
    val sample = transform(connectTestRelation.sample(0, 0.2, false, 1, SAMPLE_METHOD_SYSTEM))
    assert(
      sample === logical.Sample(
        0.0,
        0.2,
        withReplacement = false,
        Some(1L),
        sample.children.head,
        logical.SampleMethod.System))
  }

  test("SPARK-56503: Test SYSTEM sample with replacement") {
    // The clients do not send it, as SYSTEM sampling selects each block at most once.
    val relation =
      connectTestRelation.sample(0, 0.5, true, 1, proto.Sample.SampleMethod.SAMPLE_METHOD_SYSTEM)
    val e = intercept[IllegalArgumentException](transform(relation))
    assert(e.getMessage.contains("SYSTEM sampling does not support sampling with replacement"))
  }

  test("SPARK-56503: Test SYSTEM sample with a deterministic order") {
    // The clients do not send it: only randomSplit asks for a deterministic order, and it
    // samples rows. The input is not cached for it, as the plan fails.
    val relation =
      connectTestRelation.sample(0, 0.5, false, 1, proto.Sample.SampleMethod.SAMPLE_METHOD_SYSTEM)
    val withOrder = relation.toBuilder
    withOrder.getSampleBuilder.setDeterministicOrder(true)
    checkError(
      exception = intercept[AnalysisException](transform(withOrder.build())),
      condition = "UNSUPPORTED_FEATURE.TABLESAMPLE_SYSTEM_NO_SCAN")
  }

  test("SPARK-56503: Test sample with an unknown sample method") {
    val relation = proto.Relation
      .newBuilder()
      .setSample(
        proto.Sample
          .newBuilder()
          .setInput(connectTestRelation)
          .setUpperBound(0.2)
          .setSeed(1)
          .setSampleMethodValue(99))
      .build()
    // E.g. a sample method of a newer client.
    val e = intercept[InvalidPlanInput](transform(relation))
    assert(e.getCondition === "CONNECT_INVALID_PLAN.INVALID_ENUM")
    assert(
      e.getMessageParameters.asScala === Map(
        "fullName" -> "spark.connect.Sample.SampleMethod",
        "name" -> "UNRECOGNIZED",
        "number" -> "99"))
  }

  test("Test sort") {
    val connectPlan = connectTestRelation.sort("id", "name")
    val sparkPlan = sparkTestRelation.sort("id", "name")
    comparePlans(connectPlan, sparkPlan)

    val connectPlan2 = connectTestRelation.sortWithinPartitions("id", "name")
    val sparkPlan2 = sparkTestRelation.sortWithinPartitions("id", "name")
    comparePlans(connectPlan2, sparkPlan2)
  }

  test("SPARK-41169: Test drop") {
    // single column
    val connectPlan = connectTestRelation.drop("id")
    val sparkPlan = sparkTestRelation.drop("id")
    comparePlans(connectPlan, sparkPlan)

    // all columns
    val connectPlan2 = connectTestRelation.drop("id", "name")
    val sparkPlan2 = sparkTestRelation.drop("id", "name")
    comparePlans(connectPlan2, sparkPlan2)

    // non-existing column
    val connectPlan3 = connectTestRelation.drop("id2", "name")
    val sparkPlan3 = sparkTestRelation.drop("id2", "name")
    comparePlans(connectPlan3, sparkPlan3)
  }

  test("SPARK-40809: column alias") {
    // Simple Test.
    val connectPlan = connectTestRelation.select("id".protoAttr.as("id2"))
    val sparkPlan = sparkTestRelation.select(Column("id").alias("id2"))
    comparePlans(connectPlan, sparkPlan)

    // Scalar columns with metadata
    val mdJson = "{\"max\": 99}"
    comparePlans(
      connectTestRelation.select("id".protoAttr.as("id2", mdJson)),
      sparkTestRelation.select(Column("id").as("id2", Metadata.fromJson(mdJson))))

    comparePlans(
      connectTestRelationMap.select(proto_explode("id".protoAttr).as(Seq("a", "b"))),
      sparkTestRelationMap.select(explode(Column("id")).as(Seq("a", "b"))))

    // Metadata must only be specified for regular Aliases.
    assertThrows[InvalidPlanInput] {
      val attr = proto_explode("id".protoAttr)
      val alias = proto.Expression.Alias
        .newBuilder()
        .setExpr(attr)
        .addName("a")
        .addName("b")
        .setMetadata(mdJson)
        .build()
      transform(
        connectTestRelationMap.select(proto.Expression.newBuilder().setAlias(alias).build()))
    }
  }

  test("Aggregate with more than 1 grouping expressions") {
    val connectPlan =
      connectTestRelation.groupBy("id".protoAttr, "name".protoAttr)()
    val sparkPlan =
      sparkTestRelation.groupBy(Column("id"), Column("name")).agg(Map.empty[String, String])
    comparePlans(connectPlan, sparkPlan)
  }

  test("Aggregate expressions") {
    val connectPlan =
      connectTestRelation.groupBy("id".protoAttr)(proto_min("name".protoAttr))
    val sparkPlan =
      sparkTestRelation.groupBy(Column("id")).agg(min(Column("name")))
    comparePlans(connectPlan, sparkPlan)

    val connectPlan2 =
      connectTestRelation.groupBy("id".protoAttr)(proto_min("name".protoAttr).as("agg1"))
    val sparkPlan2 =
      sparkTestRelation.groupBy(Column("id")).agg(min(Column("name")).as("agg1"))
    comparePlans(connectPlan2, sparkPlan2)
  }

  test("Rollup expressions") {
    val connectPlan1 =
      connectTestRelation.rollup("id".protoAttr)(proto_min("name".protoAttr))
    val sparkPlan1 =
      sparkTestRelation.rollup(Column("id")).agg(min(Column("name")))
    comparePlans(connectPlan1, sparkPlan1)

    val connectPlan2 =
      connectTestRelation.rollup("id".protoAttr)(proto_min("name".protoAttr).as("agg1"))
    val sparkPlan2 =
      sparkTestRelation.rollup(Column("id")).agg(min(Column("name")).as("agg1"))
    comparePlans(connectPlan2, sparkPlan2)

    val connectPlan3 =
      connectTestRelation.rollup("id".protoAttr, "name".protoAttr)(
        proto_min(proto.Expression.newBuilder().setLiteral(toLiteralProto(1)).build())
          .as("agg1"))
    val sparkPlan3 =
      sparkTestRelation
        .rollup(Column("id"), Column("name"))
        .agg(min(lit(1)).as("agg1"))
    comparePlans(connectPlan3, sparkPlan3)
  }

  test("Cube expressions") {
    val connectPlan1 =
      connectTestRelation.cube("id".protoAttr)(proto_min("name".protoAttr))
    val sparkPlan1 =
      sparkTestRelation.cube(Column("id")).agg(min(Column("name")))
    comparePlans(connectPlan1, sparkPlan1)

    val connectPlan2 =
      connectTestRelation.cube("id".protoAttr)(proto_min("name".protoAttr).as("agg1"))
    val sparkPlan2 =
      sparkTestRelation.cube(Column("id")).agg(min(Column("name")).as("agg1"))
    comparePlans(connectPlan2, sparkPlan2)

    val connectPlan3 =
      connectTestRelation.cube("id".protoAttr, "name".protoAttr)(
        proto_min(proto.Expression.newBuilder().setLiteral(toLiteralProto(1)).build())
          .as("agg1"))
    val sparkPlan3 =
      sparkTestRelation
        .cube(Column("id"), Column("name"))
        .agg(min(lit(1)).as("agg1"))
    comparePlans(connectPlan3, sparkPlan3)
  }

  test("Pivot expressions") {
    val connectPlan1 =
      connectTestRelation.pivot("id".protoAttr)(
        "name".protoAttr,
        Seq("a", "b", "c").map(toLiteralProto))(
        proto_min(proto.Expression.newBuilder().setLiteral(toLiteralProto(1)).build())
          .as("agg1"))
    val sparkPlan1 =
      sparkTestRelation
        .groupBy(Column("id"))
        .pivot(Column("name"), Seq("a", "b", "c"))
        .agg(min(lit(1)).as("agg1"))
    comparePlans(connectPlan1, sparkPlan1)

    val connectPlan2 =
      connectTestRelation.pivot("name".protoAttr)(
        "id".protoAttr,
        Seq(1, 2, 3).map(toLiteralProto))(
        proto_min(proto.Expression.newBuilder().setLiteral(toLiteralProto(1)).build())
          .as("agg1"))
    val sparkPlan2 =
      sparkTestRelation
        .groupBy(Column("name"))
        .pivot(Column("id"), Seq(1, 2, 3))
        .agg(min(lit(1)).as("agg1"))
    comparePlans(connectPlan2, sparkPlan2)
  }

  test("GroupingSets expressions") {
    val connectPlan1 =
      connectTestRelation.groupingSets(Seq(Seq("id".protoAttr), Seq.empty), "id".protoAttr)(
        proto_min(proto.Expression.newBuilder().setLiteral(toLiteralProto(1)).build())
          .as("agg1"))
    val sparkPlan1 =
      sparkTestRelation
        .groupingSets(Seq(Seq(Column("id")), Seq.empty), Column("id"))
        .agg(min(lit(1)).as("agg1"))
    comparePlans(connectPlan1, sparkPlan1)
  }

  test("Test as(alias: String)") {
    val connectPlan = connectTestRelation.as("target_table")
    val sparkPlan = sparkTestRelation.as("target_table")
    comparePlans(connectPlan, sparkPlan)
  }

  test("Test StructType in LocalRelation") {
    val connectPlan = createLocalRelationProtoByAttributeReferences(
      Seq(AttributeReference("a", StructType(Seq(StructField("id", IntegerType))))()))
    val sparkPlan =
      LocalRelation(AttributeReference("a", StructType(Seq(StructField("id", IntegerType))))())
    comparePlans(connectPlan, sparkPlan)
  }

  test("Test limit offset") {
    val connectPlan = connectTestRelation.limit(10)
    val sparkPlan = sparkTestRelation.limit(10)
    comparePlans(connectPlan, sparkPlan)

    val connectPlan2 = connectTestRelation.offset(2)
    val sparkPlan2 = sparkTestRelation.offset(2)
    comparePlans(connectPlan2, sparkPlan2)

    val connectPlan3 = connectTestRelation.limit(10).offset(2)
    val sparkPlan3 = sparkTestRelation.limit(10).offset(2)
    comparePlans(connectPlan3, sparkPlan3)

    val connectPlan4 = connectTestRelation.offset(2).limit(10)
    val sparkPlan4 = sparkTestRelation.offset(2).limit(10)
    comparePlans(connectPlan4, sparkPlan4)
  }

  test("Test basic deduplicate") {
    val connectPlan = connectTestRelation.distinct()
    val sparkPlan = sparkTestRelation.distinct()
    comparePlans(connectPlan, sparkPlan)

    val connectPlan2 = connectTestRelation.deduplicate(Seq("id", "name"))
    val sparkPlan2 = sparkTestRelation.dropDuplicates(Seq("id", "name"))
    comparePlans(connectPlan2, sparkPlan2)
  }

  test("Test basic deduplicateWithinWatermark") {
    val connectPlan = connectTestRelation.distinct()
    val sparkPlan = sparkTestRelation.distinct()
    comparePlans(connectPlan, sparkPlan)

    val connectPlan2 = connectTestRelation.deduplicateWithinWatermark(Seq("id", "name"))
    val sparkPlan2 = sparkTestRelation.dropDuplicatesWithinWatermark(Seq("id", "name"))
    comparePlans(connectPlan2, sparkPlan2)
  }

  test("Test union, except, intersect") {
    val connectPlan1 = connectTestRelation.except(connectTestRelation, isAll = false)
    val sparkPlan1 = sparkTestRelation.except(sparkTestRelation)
    comparePlans(connectPlan1, sparkPlan1)

    val connectPlan2 = connectTestRelation.except(connectTestRelation, isAll = true)
    val sparkPlan2 = sparkTestRelation.exceptAll(sparkTestRelation)
    comparePlans(connectPlan2, sparkPlan2)

    val connectPlan3 = connectTestRelation.intersect(connectTestRelation, isAll = false)
    val sparkPlan3 = sparkTestRelation.intersect(sparkTestRelation)
    comparePlans(connectPlan3, sparkPlan3)

    val connectPlan4 = connectTestRelation.intersect(connectTestRelation, isAll = true)
    val sparkPlan4 = sparkTestRelation.intersectAll(sparkTestRelation)
    comparePlans(connectPlan4, sparkPlan4)

    val connectPlan5 = connectTestRelation.union(connectTestRelation, isAll = true)
    val sparkPlan5 = sparkTestRelation.union(sparkTestRelation)
    comparePlans(connectPlan5, sparkPlan5)

    val connectPlan6 = connectTestRelation.union(connectTestRelation, isAll = false)
    val sparkPlan6 = Distinct(sparkTestRelation.union(sparkTestRelation).logicalPlan)
    comparePlans(connectPlan6, sparkPlan6)

    val connectPlan7 =
      connectTestRelation.union(connectTestRelation2, isAll = true, byName = true)
    val sparkPlan7 = sparkTestRelation.unionByName(sparkTestRelation2)
    comparePlans(connectPlan7, sparkPlan7)

    val connectPlan8 =
      connectTestRelation.union(connectTestRelation2, isAll = false, byName = true)
    val sparkPlan8 = Distinct(sparkTestRelation.unionByName(sparkTestRelation2).logicalPlan)
    comparePlans(connectPlan8, sparkPlan8)
  }

  test("Test Range") {
    comparePlans(connect.range(None, 10, None, None), spark.range(10).toDF())
    comparePlans(connect.range(Some(2), 10, None, None), spark.range(2, 10).toDF())
    comparePlans(connect.range(Some(2), 10, Some(10), None), spark.range(2, 10, 10).toDF())
    comparePlans(
      connect.range(Some(2), 10, Some(10), Some(100)),
      spark.range(2, 10, 10, 100).toDF())
  }

  test("Test Session.sql") {
    comparePlans(connect.sql("SELECT 1"), spark.sql("SELECT 1"))
  }

  test("Test Repartition") {
    val connectPlan1 = connectTestRelation.repartition(12)
    val sparkPlan1 = sparkTestRelation.repartition(12)
    comparePlans(connectPlan1, sparkPlan1)

    val connectPlan2 = connectTestRelation.coalesce(2)
    val sparkPlan2 = sparkTestRelation.coalesce(2)
    comparePlans(connectPlan2, sparkPlan2)
  }

  test("Test RepartitionByExpression") {
    val connectPlan1 = connectTestRelation.repartition(12, "id".protoAttr)
    val sparkPlan1 = sparkTestRelation.repartition(12, sparkTestRelation.col("id"))
    comparePlans(connectPlan1, sparkPlan1)

    val connectPlan2 = connectTestRelation.repartition("id".protoAttr)
    val sparkPlan2 = sparkTestRelation.repartition(sparkTestRelation.col("id"))
    comparePlans(connectPlan2, sparkPlan2)
  }

  test("Test repartitionByRange") {
    val connectPlan1 = connectTestRelation.repartitionByRange(12, "id".protoAttr)
    val sparkPlan1 = sparkTestRelation.repartitionByRange(12, sparkTestRelation.col("id"))
    comparePlans(connectPlan1, sparkPlan1)

    val connectPlan2 = connectTestRelation.repartitionByRange("id".protoAttr)
    val sparkPlan2 = sparkTestRelation.repartitionByRange(sparkTestRelation.col("id"))
    comparePlans(connectPlan2, sparkPlan2)

    val connectPlan3 = connectTestRelation.repartitionByRange(12, "id".asc)
    val sparkPlan3 = sparkTestRelation.repartitionByRange(12, sparkTestRelation.col("id").asc)
    comparePlans(connectPlan3, sparkPlan3)
  }

  test("SPARK-41128: Test fill na") {
    comparePlans(connectTestRelation.na.fillValue(1L), sparkTestRelation.na.fill(1L))
    comparePlans(connectTestRelation.na.fillValue(1.5), sparkTestRelation.na.fill(1.5))
    comparePlans(connectTestRelation.na.fillValue("str"), sparkTestRelation.na.fill("str"))
    comparePlans(
      connectTestRelation.na.fillColumns(1L, Seq("id")),
      sparkTestRelation.na.fill(1L, Seq("id")))
    comparePlans(
      connectTestRelation.na.fillValueMap(Map("id" -> 1L)),
      sparkTestRelation.na.fill(Map("id" -> 1L)))
    comparePlans(
      connectTestRelation.na.fillValueMap(Map("id" -> 1L, "name" -> "xyz")),
      sparkTestRelation.na.fill(Map("id" -> 1L, "name" -> "xyz")))
  }

  test("SPARK-41148: Test drop na") {
    comparePlans(connectTestRelation.na.drop(), sparkTestRelation.na.drop())
    comparePlans(
      connectTestRelation.na.drop(cols = Seq("id")),
      sparkTestRelation.na.drop(cols = Seq("id")))
    comparePlans(
      connectTestRelation.na.drop(how = Some("all")),
      sparkTestRelation.na.drop(how = "all"))
    comparePlans(
      connectTestRelation.na.drop(how = Some("all"), cols = Seq("id", "name")),
      sparkTestRelation.na.drop(how = "all", cols = Seq("id", "name")))
    comparePlans(
      connectTestRelation.na.drop(minNonNulls = Some(1)),
      sparkTestRelation.na.drop(minNonNulls = 1))
    comparePlans(
      connectTestRelation.na.drop(minNonNulls = Some(1), cols = Seq("id", "name")),
      sparkTestRelation.na.drop(minNonNulls = 1, cols = Seq("id", "name")))
  }

  test("SPARK-41315: Test replace") {
    comparePlans(
      connectTestRelation.na.replace(cols = Seq("id"), replacement = Map(1.0 -> 2.0)),
      sparkTestRelation.na.replace(cols = Seq("id"), replacement = Map(1.0 -> 2.0)))
    comparePlans(
      connectTestRelation.na.replace(cols = Seq("name"), replacement = Map("a" -> "b")),
      sparkTestRelation.na.replace(cols = Seq("name"), replacement = Map("a" -> "b")))
    comparePlans(
      connectTestRelation.na.replace(cols = Seq("*"), replacement = Map("a" -> "b")),
      sparkTestRelation.na.replace(col = "*", replacement = Map("a" -> "b")))
  }

  test("Test summary") {
    comparePlans(
      connectTestRelation.summary("count", "mean", "stddev"),
      sparkTestRelation.summary("count", "mean", "stddev"))
  }

  test("Test describe") {
    comparePlans(
      connectTestRelation.describe("id", "name"),
      sparkTestRelation.describe("id", "name"))
  }

  test("Test crosstab") {
    comparePlans(
      connectTestRelation.stat.crosstab("id", "name"),
      sparkTestRelation.stat.crosstab("id", "name"))
  }

  test("Test freqItems") {
    comparePlans(
      connectTestRelation.stat.freqItems(Seq("id", "name"), 1),
      sparkTestRelation.stat.freqItems(Seq("id", "name"), 1))

    comparePlans(
      connectTestRelation.stat.freqItems(Seq("id", "name")),
      sparkTestRelation.stat.freqItems(Seq("id", "name")))
  }

  test("Test to") {
    val dataTypes: Seq[DataType] = Seq(
      StringType,
      DateType,
      BooleanType,
      ByteType,
      ShortType,
      IntegerType,
      LongType,
      FloatType,
      DoubleType,
      DecimalType.SYSTEM_DEFAULT,
      DecimalType.USER_DEFAULT,
      ArrayType(IntegerType, true),
      MapType(StringType, IntegerType, false),
      new StructType().add("f1", IntegerType))

    val schema = StructType(dataTypes.map(t => StructField(t.getClass.getName, t)))
    comparePlans(connectTestRelation.to(schema), sparkTestRelation.to(schema))
  }

  test("Test toDF") {
    comparePlans(connectTestRelation.toDF("col1", "col2"), sparkTestRelation.toDF("col1", "col2"))
  }

  test("Test withColumnsRenamed") {
    comparePlans(
      connectTestRelation.withColumnsRenamed(Map("id" -> "id1")),
      sparkTestRelation.withColumnsRenamed(Map("id" -> "id1")))
    comparePlans(
      connectTestRelation.withColumnsRenamed(Map("id" -> "id1", "name" -> "name1")),
      sparkTestRelation.withColumnsRenamed(Map("id" -> "id1", "name" -> "name1")))
    comparePlans(
      connectTestRelation.withColumnsRenamed(Map("id" -> "id1", "col1" -> "col2")),
      sparkTestRelation.withColumnsRenamed(Map("id" -> "id1", "col1" -> "col2")))
    comparePlans(
      connectTestRelation.withColumnsRenamed(Map("id" -> "id1", "id" -> "id2")),
      sparkTestRelation.withColumnsRenamed(Map("id" -> "id1", "id" -> "id2")))
  }

  test("Writes fails without path or table") {
    assertThrows[SparkIllegalArgumentException] {
      transform(localRelation.write())
    }
  }

  test("Writes without path or table") {
    transform(localRelation.write(format = Some("noop"), mode = Some("Append")))
  }

  test("Write fails with unknown table - AnalysisException") {
    val cmd = readRel.write(tableName = Some("dest"))
    assertThrows[AnalysisException] {
      transform(cmd)
    }
  }

  test("Write with partitions") {
    val cmd = localRelation.write(
      tableName = Some("testtable"),
      tableSaveMethod = Some("save_as_table"),
      format = Some("parquet"),
      partitionByCols = Seq("noid"))
    assertThrows[AnalysisException] {
      transform(cmd)
    }
  }

  test("Write with clustering") {
    // Cluster by existing column.
    withTable("testtable") {
      transform(
        localRelation.write(
          tableName = Some("testtable"),
          tableSaveMethod = Some("save_as_table"),
          format = Some("parquet"),
          clusterByCols = Seq("id")))
    }

    // Cluster by non-existing column.
    assertThrows[AnalysisException](
      transform(
        localRelation
          .write(
            tableName = Some("testtable"),
            tableSaveMethod = Some("save_as_table"),
            format = Some("parquet"),
            clusterByCols = Seq("noid"))))
  }

  test("Write V2 with clustering") {
    // Cluster by existing column.
    withTable("testtable") {
      transform(
        localRelation.writeV2(
          tableName = Some("testtable"),
          mode = Some("MODE_CREATE"),
          clusterByCols = Seq("id")))
    }

    // Cluster by non-existing column.
    assertThrows[AnalysisException](
      transform(
        localRelation
          .writeV2(
            tableName = Some("testtable"),
            mode = Some("MODE_CREATE"),
            clusterByCols = Seq("noid"))))
  }

  test("Write with invalid bucketBy configuration") {
    val cmd = localRelation.write(
      tableName = Some("testtable"),
      tableSaveMethod = Some("save_as_table"),
      format = Some("parquet"),
      bucketByCols = Seq("id"),
      numBuckets = Some(0))
    checkError(
      exception = intercept[AnalysisException] {
        transform(cmd)
      },
      condition = "INVALID_BUCKET_COUNT",
      parameters = Map("bucketingMaxBuckets" -> "100000", "numBuckets" -> "0"))
  }

  test("Write to Path") {
    withTempDir { f =>
      val cmd = localRelation.write(
        format = Some("parquet"),
        path = Some(f.getPath),
        mode = Some("Overwrite"))
      transform(cmd)
      assert(Files.exists(Paths.get(f.getPath)), s"Output file must exist: ${f.getPath}")
    }

    // should work if format is not set
    withTempPath { f =>
      transform(localRelation.write(path = Some(f.getCanonicalPath)))
      assert(Files.exists(Paths.get(f.getPath)), s"Output file must exist: ${f.getPath}")
    }
  }

  test("Write to Path with invalid input") {
    // Wrong data source.
    assertThrows[SparkClassNotFoundException](
      transform(
        localRelation.write(path = Some("/tmp/tmppath"), format = Some("ThisAintNoFormat"))))
  }

  test("Write with sortBy") {
    // Sort by existing column.
    withTable("testtable") {
      transform(
        localRelation.write(
          tableName = Some("testtable"),
          tableSaveMethod = Some("save_as_table"),
          format = Some("parquet"),
          sortByColumns = Seq("id"),
          bucketByCols = Seq("id"),
          numBuckets = Some(10)))
    }

    // Sort by non-existing column
    assertThrows[AnalysisException](
      transform(
        localRelation
          .write(
            tableName = Some("testtable"),
            tableSaveMethod = Some("save_as_table"),
            format = Some("parquet"),
            sortByColumns = Seq("noid"),
            bucketByCols = Seq("id"),
            numBuckets = Some(10))))
  }

  test("Write to Table") {
    withTable("testtable") {
      val cmd = localRelation.write(
        format = Some("parquet"),
        tableName = Some("testtable"),
        tableSaveMethod = Some("save_as_table"))
      transform(cmd)
      // Check that we can find and drop the table.
      spark.sql(s"select count(*) from testtable").collect()
    }
  }

  test("SaveMode conversion tests") {
    assertThrows[IllegalArgumentException](
      SaveModeConverter.toSaveMode(proto.WriteOperation.SaveMode.SAVE_MODE_UNSPECIFIED))

    val combinations = Seq(
      (SaveMode.Append, proto.WriteOperation.SaveMode.SAVE_MODE_APPEND),
      (SaveMode.Ignore, proto.WriteOperation.SaveMode.SAVE_MODE_IGNORE),
      (SaveMode.Overwrite, proto.WriteOperation.SaveMode.SAVE_MODE_OVERWRITE),
      (SaveMode.ErrorIfExists, proto.WriteOperation.SaveMode.SAVE_MODE_ERROR_IF_EXISTS))
    combinations.foreach { a =>
      assert(SaveModeConverter.toSaveModeProto(a._1) == a._2)
      assert(SaveModeConverter.toSaveMode(a._2) == a._1)
    }
  }

  test("TableSaveMethod conversion tests") {
    assertThrows[IllegalArgumentException](
      TableSaveMethodConverter.toTableSaveMethodProto("unknown"))

    val combinations = Seq(
      (
        "save_as_table",
        proto.WriteOperation.SaveTable.TableSaveMethod.TABLE_SAVE_METHOD_SAVE_AS_TABLE),
      (
        "insert_into",
        proto.WriteOperation.SaveTable.TableSaveMethod.TABLE_SAVE_METHOD_INSERT_INTO))
    combinations.foreach { a =>
      assert(TableSaveMethodConverter.toTableSaveMethodProto(a._1) == a._2)
    }
  }

  test("WriteTo with create") {
    withTable("testcat.table_name") {
      spark.conf.set("spark.sql.catalog.testcat", classOf[InMemoryTableCatalog].getName)

      val rows = Seq(
        new GenericInternalRow(Array(1L, UTF8String.fromString("a"))),
        new GenericInternalRow(Array(2L, UTF8String.fromString("b"))),
        new GenericInternalRow(Array(3L, UTF8String.fromString("c"))))

      val schema = StructType(Array(StructField("id", LongType), StructField("data", StringType)))
      val inputRows = rows.map { row =>
        val proj = UnsafeProjection.create(schema)
        proj(row).copy()
      }

      val localRelationV2 = createLocalRelationProto(schema, inputRows)

      val cmd = localRelationV2.writeV2(
        tableName = Some("testcat.table_name"),
        mode = Some("MODE_CREATE"))
      transform(cmd)

      val outputRows = spark.table("testcat.table_name").collect()
      assert(outputRows.length == 3)
    }
  }

  test("WriteTo with create and using") {
    val defaultOwnership = Map(TableCatalog.PROP_OWNER -> Utils.getCurrentUserName())
    withTable("testcat.table_name") {
      spark.conf.set("spark.sql.catalog.testcat", classOf[InMemoryTableCatalog].getName)

      val rows = Seq(
        new GenericInternalRow(Array(1L, UTF8String.fromString("a"))),
        new GenericInternalRow(Array(2L, UTF8String.fromString("b"))),
        new GenericInternalRow(Array(3L, UTF8String.fromString("c"))))

      val schema = StructType(Array(StructField("id", LongType), StructField("data", StringType)))
      val inputRows = rows.map { row =>
        val proj = UnsafeProjection.create(schema)
        proj(row).copy()
      }

      val localRelationV2 = createLocalRelationProto(schema, inputRows)

      val cmd = localRelationV2.writeV2(
        tableName = Some("testcat.table_name"),
        provider = Some("foo"),
        mode = Some("MODE_CREATE"))
      transform(cmd)

      val outputRows = spark.table("testcat.table_name").collect()
      assert(outputRows.length == 3)
      val table = spark.sessionState.catalogManager
        .catalog("testcat")
        .asTableCatalog
        .loadTable(Identifier.of(Array(), "table_name"))
      assert(table.name === "testcat.table_name")
      assert(
        table.columns sameElements
          Array(ColumnV2.create("id", LongType), ColumnV2.create("data", StringType)))
      assert(table.partitioning.isEmpty)
      assert(table.properties === (Map("provider" -> "foo") ++ defaultOwnership).asJava)
    }
  }

  test("WriteTo with append") {
    withTable("testcat.table_name") {
      spark.conf.set("spark.sql.catalog.testcat", classOf[InMemoryTableCatalog].getName)

      val rows = Seq(
        new GenericInternalRow(Array(1L, UTF8String.fromString("a"))),
        new GenericInternalRow(Array(2L, UTF8String.fromString("b"))),
        new GenericInternalRow(Array(3L, UTF8String.fromString("c"))))

      val schema = StructType(Array(StructField("id", LongType), StructField("data", StringType)))
      val inputRows = rows.map { row =>
        val proj = UnsafeProjection.create(schema)
        proj(row).copy()
      }

      val localRelationV2 = createLocalRelationProto(schema, inputRows)

      spark.sql("CREATE TABLE testcat.table_name (id bigint, data string) USING foo")

      assert(spark.table("testcat.table_name").collect().isEmpty)

      val cmd = localRelationV2.writeV2(
        tableName = Some("testcat.table_name"),
        mode = Some("MODE_APPEND"))
      transform(cmd)

      val outputRows = spark.table("testcat.table_name").collect()
      assert(outputRows.length == 3)
    }
  }

  test("WriteTo with overwrite") {
    withTable("testcat.table_name") {
      spark.conf.set("spark.sql.catalog.testcat", classOf[InMemoryTableCatalog].getName)

      val rows1 = (1L to 3L).map { i =>
        new GenericInternalRow(Array(i, UTF8String.fromString("" + (i - 1 + 'a').toChar)))
      }
      val rows2 = (4L to 7L).map { i =>
        new GenericInternalRow(Array(i, UTF8String.fromString("" + (i - 1 + 'a').toChar)))
      }

      val schema = StructType(Array(StructField("id", LongType), StructField("data", StringType)))
      val inputRows1 = rows1.map { row =>
        val proj = UnsafeProjection.create(schema)
        proj(row).copy()
      }
      val inputRows2 = rows2.map { row =>
        val proj = UnsafeProjection.create(schema)
        proj(row).copy()
      }

      val localRelation1V2 = createLocalRelationProto(schema, inputRows1)
      val localRelation2V2 = createLocalRelationProto(schema, inputRows2)

      spark.sql(
        "CREATE TABLE testcat.table_name (id bigint, data string) USING foo PARTITIONED BY (id)")

      assert(spark.table("testcat.table_name").collect().isEmpty)

      val cmd1 = localRelation1V2.writeV2(
        tableName = Some("testcat.table_name"),
        mode = Some("MODE_APPEND"))
      transform(cmd1)

      val outputRows1 = spark.table("testcat.table_name").collect()
      assert(outputRows1.length == 3)

      val overwriteCondition = Expression
        .newBuilder()
        .setLiteral(Expression.Literal.newBuilder().setBoolean(true))
        .build()

      val cmd2 = localRelation2V2.writeV2(
        tableName = Some("testcat.table_name"),
        mode = Some("MODE_OVERWRITE"),
        overwriteCondition = Some(overwriteCondition))
      transform(cmd2)

      val outputRows2 = spark.table("testcat.table_name").collect()
      assert(outputRows2.length == 4)
    }
  }

  test("WriteTo with overwritePartitions") {
    withTable("testcat.table_name") {
      spark.conf.set("spark.sql.catalog.testcat", classOf[InMemoryTableCatalog].getName)

      val rows = (4L to 7L).map { i =>
        new GenericInternalRow(Array(i, UTF8String.fromString("" + (i - 1 + 'a').toChar)))
      }

      val schema = StructType(Array(StructField("id", LongType), StructField("data", StringType)))
      val inputRows = rows.map { row =>
        val proj = UnsafeProjection.create(schema)
        proj(row).copy()
      }

      val localRelationV2 = createLocalRelationProto(schema, inputRows)

      spark.sql(
        "CREATE TABLE testcat.table_name (id bigint, data string) USING foo PARTITIONED BY (id)")

      assert(spark.table("testcat.table_name").collect().isEmpty)

      val cmd = localRelationV2.writeV2(
        tableName = Some("testcat.table_name"),
        mode = Some("MODE_OVERWRITE_PARTITIONS"))
      transform(cmd)

      val outputRows = spark.table("testcat.table_name").collect()
      assert(outputRows.length == 4)
    }
  }

  test("Test CreateView") {
    withView("view1", "view2", "view3", "view4") {
      transform(localRelation.createView("view1", global = true, replace = true))
      assert(spark.catalog.tableExists("global_temp.view1"))

      transform(localRelation.createView("view2", global = false, replace = true))
      assert(spark.catalog.tableExists("view2"))

      transform(localRelation.createView("view3", global = true, replace = false))
      assertThrows[AnalysisException] {
        transform(localRelation.createView("view3", global = true, replace = false))
      }

      transform(localRelation.createView("view4", global = false, replace = false))
      assertThrows[AnalysisException] {
        transform(localRelation.createView("view4", global = false, replace = false))
      }
    }
  }

  test("Project does not require an input") {
    comparePlans(select(1), spark.sql("SELECT 1"))
  }

  test("Test withColumns") {
    comparePlans(
      connectTestRelation.withColumns(Map("id" -> 1024, "col_not_exist" -> 2048)),
      sparkTestRelation.withColumns(Map("id" -> lit(1024), "col_not_exist" -> lit(2048))))
  }

  test("SPARK-60096: IN-subquery with an unattached plan id is an invalid Connect plan") {
    // A Connect `col.isin(<subquery>)` inside `when(...)` whose plan id is not attached by any
    // WithRelations leaves an UnresolvedInSubqueryPlanId in the plan.
    val unattachedPlanId = 42L
    val inSubquery = Expression
      .newBuilder()
      .setSubqueryExpression(
        proto.SubqueryExpression
          .newBuilder()
          .setPlanId(unattachedPlanId)
          .setSubqueryType(proto.SubqueryExpression.SubqueryType.SUBQUERY_TYPE_IN)
          .addInSubqueryValues("id".protoAttr))
      .build()
    val caseWhen = Expression
      .newBuilder()
      .setUnresolvedFunction(
        Expression.UnresolvedFunction
          .newBuilder()
          .setFunctionName("when")
          .addArguments(inSubquery)
          .addArguments(Expression.newBuilder().setLiteral(toLiteralProto(1)).build())
          .addArguments(Expression.newBuilder().setLiteral(toLiteralProto(0)).build()))
      .build()
    val connectPlan = connectTestRelation.select(caseWhen.as("x"))

    val transformed = transform(connectPlan)

    // The planner leaves an UnresolvedInSubqueryPlanId in the tree: no analyzer rule resolves
    // it (plan-id references are wired up only at proto-transform time via WithRelations).
    val survivingInSubqueries = transformed.collect { case plan =>
      plan.expressions.flatMap(_.collect { case u: UnresolvedInSubqueryPlanId => u })
    }.flatten
    assert(survivingInSubqueries.map(_.planId) == Seq(unattachedPlanId))
    assert(!transformed.resolved)

    // CheckAnalysis now rejects the surviving plan-id subquery as an invalid Spark Connect plan
    // instead of the previous INTERNAL_ERROR / XX000 "Found the unresolved operator".
    checkError(
      exception = intercept[AnalysisException] {
        analyzePlan(transformed)
      },
      condition = "CONNECT_INVALID_PLAN.SUBQUERY_PLAN_NOT_ATTACHED",
      sqlState = Some("56K00"),
      parameters = Map("planId" -> unattachedPlanId.toString))
  }

  // `id IN <plan id>`: a Connect IN-subquery whose plan is referenced by plan id.
  private def inSubqueryProto(planId: Long): Expression = {
    Expression
      .newBuilder()
      .setSubqueryExpression(
        proto.SubqueryExpression
          .newBuilder()
          .setPlanId(planId)
          .setSubqueryType(proto.SubqueryExpression.SubqueryType.SUBQUERY_TYPE_IN)
          .addInSubqueryValues("id".protoAttr))
      .build()
  }

  // Wraps `root` in a WithRelations that attaches a range plan with the given plan id.
  private def withAttachedRange(root: proto.Relation, attachedPlanId: Long): proto.Relation = {
    val reference = proto.Relation
      .newBuilder()
      .setCommon(proto.RelationCommon.newBuilder().setPlanId(attachedPlanId))
      .setRange(proto.Range.newBuilder().setStart(0).setEnd(3).setStep(1))
      .build()
    proto.Relation
      .newBuilder()
      .setWithRelations(proto.WithRelations.newBuilder().setRoot(root).addReferences(reference))
      .build()
  }

  // `rootWithSubquery` builds a root that analyzes an IN-subquery on the given plan id eagerly,
  // before WithRelations substitutes the referenced plans.
  private def checkEagerlyAnalyzedSubquery(rootWithSubquery: Long => proto.Relation): Unit = {
    // The plan id is attached, so the failure is a server-side issue.
    val attachedPlanId = 7L
    val e = intercept[SparkException] {
      transform(withAttachedRange(rootWithSubquery(attachedPlanId), attachedPlanId))
    }
    assert(e.getCondition == "INTERNAL_ERROR")
    assert(e.getMessage.contains(s"plan id $attachedPlanId is attached in WithRelations"))
    assert(
      e.getCause.asInstanceOf[AnalysisException].getCondition ==
        "CONNECT_INVALID_PLAN.SUBQUERY_PLAN_NOT_ATTACHED")

    // The plan id is not attached, so the failure remains an invalid Spark Connect plan.
    val unattachedPlanId = 8L
    checkError(
      exception = intercept[AnalysisException] {
        transform(withAttachedRange(rootWithSubquery(unattachedPlanId), attachedPlanId))
      },
      condition = "CONNECT_INVALID_PLAN.SUBQUERY_PLAN_NOT_ATTACHED",
      sqlState = Some("56K00"),
      parameters = Map("planId" -> unattachedPlanId.toString))
  }

  test("SPARK-60096: sampleBy with an attached IN-subquery is an internal error") {
    // sampleBy(when(id IN <plan id>, 'a').otherwise('b'), {'a': 0.5}) runs a filter, which
    // analyzes the column eagerly.
    checkEagerlyAnalyzedSubquery { planId =>
      val caseWhen = Expression
        .newBuilder()
        .setUnresolvedFunction(
          Expression.UnresolvedFunction
            .newBuilder()
            .setFunctionName("when")
            .addArguments(inSubqueryProto(planId))
            .addArguments(Expression.newBuilder().setLiteral(toLiteralProto("a")).build())
            .addArguments(Expression.newBuilder().setLiteral(toLiteralProto("b")).build()))
        .build()
      proto.Relation
        .newBuilder()
        .setSampleBy(
          proto.StatSampleBy
            .newBuilder()
            .setInput(connectTestRelation)
            .setCol(caseWhen)
            .setSeed(1)
            .addFractions(proto.StatSampleBy.Fraction
              .newBuilder()
              .setStratum(toLiteralProto("a"))
              .setFraction(0.5)))
        .build()
    }
  }

  gridTest("joinAsOf resolves Connect keys with both analyzers")(Seq(false, true)) { singlePass =>
    withSQLConf(
      SQLConf.SORT_MERGE_AS_OF_JOIN_ENABLED.key -> "true",
      SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass.toString,
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLE_ASOF_JOIN_RESOLUTION.key -> "true") {
      for ((leftType, rightType, comparisonType) <- Seq(
          (IntegerType, LongType, LongType),
          (TimestampNTZType, TimestampType, TimestampType),
          (TimestampType, TimestampNTZType, TimestampType),
          (StringType, StringType, StringType))) {
        val left = createLocalRelationProto(
          attrs = Seq(AttributeReference("lk", leftType)()),
          data = Seq.empty)
        val right = createLocalRelationProto(
          attrs = Seq(AttributeReference("rk", rightType)()),
          data = Seq.empty)
        val relation = proto.Relation
          .newBuilder()
          .setAsOfJoin(
            proto.AsOfJoin
              .newBuilder()
              .setLeft(left)
              .setRight(right)
              .setLeftAsOf("lk".protoAttr)
              .setRightAsOf("rk".protoAttr)
              .setJoinType("inner")
              .setAllowExactMatches(true)
              .setDirection("backward"))
          .build()
        val analyzed = spark.sessionState.executePlan(transform(relation)).analyzed
        val join = analyzed.collectFirst { case j: AsOfJoin => j }.get
        assert(join.leftSortExprs.head.dataType == leftType)
        val rightSortType = if (comparisonType == TimestampType) TimestampType else rightType
        assert(join.rightSortExprs.head.dataType == rightSortType)
        assert(join.asOfCondition.children.map(_.dataType) == Seq(comparisonType, comparisonType))

        withSQLConf(SQLConf.SORT_MERGE_AS_OF_JOIN_ENABLED.key -> "false") {
          comparePlans(RewriteAsOfJoin(analyzed), analyzed)
        }
      }
    }
  }

  // A streaming join keeps the key column of both sides, so a restarted query keeps the schema
  // of its state. Fails if a Connect streaming join gets one column per name.
  test("joinAsOf with using columns keeps both key columns for a streaming input in Connect") {
    val streamingLeft = proto.Relation
      .newBuilder()
      .setRead(
        proto.Read
          .newBuilder()
          .setIsStreaming(true)
          .setDataSource(proto.Read.DataSource.newBuilder().setFormat("rate")))
      .build()
    val right = createLocalRelationProto(
      attrs =
        Seq(AttributeReference("value", LongType)(), AttributeReference("ts", TimestampType)()),
      data = Seq.empty)
    val relation = proto.Relation
      .newBuilder()
      .setAsOfJoin(
        proto.AsOfJoin
          .newBuilder()
          .setLeft(streamingLeft)
          .setRight(right)
          .setLeftAsOf("timestamp".protoAttr)
          .setRightAsOf("ts".protoAttr)
          .addUsingColumns("value")
          .setJoinType("left")
          .setAllowExactMatches(true)
          .setDirection("backward"))
      .build()
    val analyzed = spark.sessionState.executePlan(transform(relation)).analyzed
    assert(analyzed.isStreaming)
    assert(analyzed.output.map(_.name) == Seq("timestamp", "value", "value", "ts"))
  }

  gridTest("joinAsOf with using columns returns one column per name in Connect")(for {
    singlePass <- Seq(false, true)
    sortMerge <- Seq(false, true)
    joinType <- Seq("inner", "left")
  } yield (singlePass, sortMerge, joinType)) { case (singlePass, sortMerge, joinType) =>
    withSQLConf(
      SQLConf.SORT_MERGE_AS_OF_JOIN_ENABLED.key -> sortMerge.toString,
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass.toString,
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLE_ASOF_JOIN_RESOLUTION.key -> "true") {
      val left = createLocalRelationProto(
        attrs =
          Seq(AttributeReference("lts", IntegerType)(), AttributeReference("k", IntegerType)()),
        data = Seq.empty)
      val right = createLocalRelationProto(
        attrs =
          Seq(AttributeReference("k", IntegerType)(), AttributeReference("rts", IntegerType)()),
        data = Seq.empty)
      def relation(usingColumns: String*): proto.Relation = proto.Relation
        .newBuilder()
        .setAsOfJoin(
          proto.AsOfJoin
            .newBuilder()
            .setLeft(left)
            .setRight(right)
            .setLeftAsOf("lts".protoAttr)
            .setRightAsOf("rts".protoAttr)
            .addAllUsingColumns(usingColumns.asJava)
            .setJoinType(joinType)
            .setAllowExactMatches(true)
            .setDirection("backward"))
        .build()

      val analyzed = spark.sessionState.executePlan(transform(relation("k"))).analyzed
      // The key comes first, then the other left columns, then the other right columns.
      assert(analyzed.output.map(_.name) == Seq("k", "lts", "rts"))
      // A streaming query that restarts from a checkpoint with both key columns finds the join
      // by this mark, so the state above it gets both key columns back.
      assert(
        analyzed
          .collectFirst { case j: AsOfJoin => j.fromDataFrameUsingColumns }
          .contains(true))
      assert(AsOfJoin.keepBothUsingColumns(analyzed).map(_.output) == Right(analyzed.output))
      val e = intercept[AnalysisException] {
        spark.sessionState.executePlan(transform(relation("missing"))).analyzed
      }
      assert(e.getCondition == "UNRESOLVED_USING_COLUMN_FOR_JOIN")
      assert(e.getMessageParameters.get("colName") == "`missing`")
    }
  }

  // The PySpark client refers to a key as a column of its DataFrame: a plan id on the name.
  gridTest("joinAsOf with using columns resolves plan-id keys in Connect")(Seq(false, true)) {
    singlePass =>
      withSQLConf(
        SQLConf.SORT_MERGE_AS_OF_JOIN_ENABLED.key -> "true",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass.toString,
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLE_ASOF_JOIN_RESOLUTION.key -> "true") {
        def row(values: Int*): GenericInternalRow = new GenericInternalRow(values.toArray[Any])
        def withPlanId(relation: proto.Relation, id: Long): proto.Relation =
          relation.toBuilder.setCommon(proto.RelationCommon.newBuilder().setPlanId(id)).build()
        def key(name: String, id: Long): proto.Expression = proto.Expression
          .newBuilder()
          .setUnresolvedAttribute(
            proto.Expression.UnresolvedAttribute
              .newBuilder()
              .setUnparsedIdentifier(name)
              .setPlanId(id))
          .build()
        val left = withPlanId(
          createLocalRelationProto(
            attrs = Seq(
              AttributeReference("lts", IntegerType)(),
              AttributeReference("k", IntegerType)()),
            data = Seq(row(5, 1), row(5, 2))),
          1L)
        val right = withPlanId(
          createLocalRelationProto(
            attrs = Seq(
              AttributeReference("k", IntegerType)(),
              AttributeReference("rts", IntegerType)()),
            data = Seq(row(1, 4))),
          2L)
        def relation(
            l: proto.Relation,
            r: proto.Relation,
            lk: proto.Expression,
            rk: proto.Expression): proto.Relation = proto.Relation
          .newBuilder()
          .setAsOfJoin(
            proto.AsOfJoin
              .newBuilder()
              .setLeft(l)
              .setRight(r)
              .setLeftAsOf(lk)
              .setRightAsOf(rk)
              .addUsingColumns("k")
              .setJoinType("left")
              .setAllowExactMatches(true)
              .setDirection("backward"))
          .build()
        def rows(rel: proto.Relation): Seq[Row] = {
          val analyzed = spark.sessionState.executePlan(transform(rel)).analyzed
          org.apache.spark.sql.classic.Dataset
            .ofRows(spark, analyzed)
            .collect()
            .toSeq
            .sortBy(_.toString)
        }
        // Fails if the plan-id keys do not resolve against the analyzed inputs.
        assert(
          rows(relation(left, right, key("lts", 1L), key("rts", 2L))).map(_.toString) ==
            Seq("[1,5,4]", "[2,5,null]"))
      }
  }

  test("SPARK-60096: joinAsOf with an attached IN-subquery is an internal error") {
    // joinAsOf(right, id, rid, joinExprs = id IN <plan id>) analyzes the join condition eagerly.
    val right = createLocalRelationProto(Seq(AttributeReference("rid", IntegerType)()), Seq.empty)
    checkEagerlyAnalyzedSubquery { planId =>
      proto.Relation
        .newBuilder()
        .setAsOfJoin(
          proto.AsOfJoin
            .newBuilder()
            .setLeft(connectTestRelation)
            .setRight(right)
            .setLeftAsOf("id".protoAttr)
            .setRightAsOf("rid".protoAttr)
            .setJoinExpr(inSubqueryProto(planId))
            .setJoinType("inner")
            .setAllowExactMatches(true)
            .setDirection("backward"))
        .build()
    }
  }

  // Transforms `rel` and returns the SQL executions started meanwhile.
  private def sqlExecutionsStartedDuring(rel: proto.Relation): (LogicalPlan, Seq[String]) = {
    val started = new ConcurrentLinkedQueue[String]()
    val listener = new SparkListener {
      override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
        case e: SparkListenerSQLExecutionStart => started.add(e.description)
        case _ =>
      }
    }
    spark.sparkContext.listenerBus.waitUntilEmpty()
    spark.sparkContext.addSparkListener(listener)
    try {
      val plan = transform(rel)
      spark.sparkContext.listenerBus.waitUntilEmpty()
      (plan, started.asScala.toSeq)
    } finally {
      spark.sparkContext.removeSparkListener(listener)
    }
  }

  test("SPARK-60096: withColumns with an attached subquery does not analyze eagerly") {
    // withColumns(x = <scalar subquery on plan id>) cannot be analyzed before WithRelations
    // substitutes the plan id. A failed eager attempt would post a failed SQL execution.
    val planId = 9L
    val scalarSubquery = Expression
      .newBuilder()
      .setSubqueryExpression(
        proto.SubqueryExpression
          .newBuilder()
          .setPlanId(planId)
          .setSubqueryType(proto.SubqueryExpression.SubqueryType.SUBQUERY_TYPE_SCALAR))
      .build()
    val withColumns = proto.Relation
      .newBuilder()
      .setWithColumns(
        proto.WithColumns
          .newBuilder()
          .setInput(connectTestRelation)
          .addAliases(Expression.Alias.newBuilder().addName("x").setExpr(scalarSubquery)))
      .build()

    val (plan, started) = sqlExecutionsStartedDuring(withAttachedRange(withColumns, planId))
    assert(started.isEmpty)
    val analyzed = spark.sessionState.executePlan(plan).analyzed
    assert(analyzed.output.map(_.name) == Seq("id", "name", "x"))
  }

  test("SPARK-60096: withColumnsRenamed over an attached subquery does not analyze eagerly") {
    // withColumnsRenamed over filter(id IN <plan id>) cannot be analyzed before WithRelations
    // substitutes the plan id. A failed eager attempt would post a failed SQL execution.
    val planId = 10L
    val renamed = proto.Relation
      .newBuilder()
      .setWithColumnsRenamed(
        proto.WithColumnsRenamed
          .newBuilder()
          .setInput(connectTestRelation.where(inSubqueryProto(planId)))
          .addRenames(
            proto.WithColumnsRenamed.Rename.newBuilder().setColName("id").setNewColName("id2")))
      .build()

    val (plan, started) = sqlExecutionsStartedDuring(withAttachedRange(renamed, planId))
    assert(started.isEmpty)
    val analyzed = spark.sessionState.executePlan(plan).analyzed
    assert(analyzed.output.map(_.name) == Seq("id2", "name"))
  }

  test("Test cast") {
    comparePlans(
      connectTestRelation.select("id".protoAttr.cast(
        proto.DataType.newBuilder().setString(proto.DataType.String.getDefaultInstance).build())),
      sparkTestRelation.select(col("id").cast(StringType)))

    comparePlans(
      connectTestRelation.select("id".protoAttr.cast("string")),
      sparkTestRelation.select(col("id").cast("string")))
  }

  test("SPARK-62171: TRY_CAST of an OBJECT") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      // This needs the tag of a cast that the user wrote, as it reorders the attributes.
      val (value, dataType) = ("object('a', 'x', 'b', '2')", "OBJECT<b INT, a INT>")
      val tryCast = proto.Expression
        .newBuilder()
        .setCast(
          proto.Expression.Cast
            .newBuilder()
            .setExpr(proto.Expression
              .newBuilder()
              .setExpressionString(
                proto.Expression.ExpressionString.newBuilder().setExpression(value)))
            .setTypeStr(dataType)
            .setEvalMode(proto.Expression.Cast.EvalMode.EVAL_MODE_TRY))
        .build()
      comparePlans(
        connectTestRelation.select(tryCast),
        sparkTestRelation.select(expr(value).try_cast(dataType)))
    }
  }

  test("SPARK-57618: cast TIMESTAMP_NTZ to TIME") {
    // The cast logic itself lives in Catalyst (covered by CastSuite*); this confirms the
    // TIMESTAMP_NTZ -> TIME pair round-trips through the Connect planner. The target TIME type is
    // carried as a type string and parsed server-side, so this does not depend on TIME being
    // serializable in the Connect schema proto (only the NTZ column is). The reverse direction
    // (TIME -> TIMESTAMP_NTZ) is not exercisable here until the TIME type is supported by the
    // Connect DataType proto converter; it is covered by the Catalyst suites.
    val connectRel =
      createLocalRelationProto(Seq(AttributeReference("ts", TimestampNTZType)()), Seq.empty)
    val sparkRel = spark.createDataFrame(
      new java.util.ArrayList[Row](),
      StructType(Seq(StructField("ts", TimestampNTZType))))
    comparePlans(
      connectRel.select("ts".protoAttr.cast("time")),
      sparkRel.select(col("ts").cast("time")))
  }

  test("Test colRegex") {
    comparePlans(
      connectTestRelation.select("id".colRegex),
      sparkTestRelation.select(sparkTestRelation.colRegex("id")))

    comparePlans(
      connectTestRelation.select("`(_1)?+.+`".colRegex),
      sparkTestRelation.select(sparkTestRelation.colRegex("`(_1)?+.+`")))
  }

  test("Test Hint") {
    comparePlans(connectTestRelation.hint("COALESCE", 3), sparkTestRelation.hint("COALESCE", 3))
  }

  test("Test BIN BY") {
    withSQLConf(SQLConf.BIN_BY_ENABLED.key -> "true") {
      val schema = new StructType()
        .add("start", TimestampNTZType)
        .add("end", TimestampNTZType)
        .add("value", DoubleType)
        .add("value2", FloatType)
      val input = createLocalRelationProto(DataTypeUtils.toAttributes(schema), Seq.empty)
      val classic = spark.createDataFrame(new java.util.ArrayList[Row](), schema)
      val binBy = proto.BinBy
        .newBuilder()
        .setInput(input)
        .setRangeStart("start".protoAttr)
        .setRangeEnd("end".protoAttr)
        .setBinWidth(
          proto.Expression
            .newBuilder()
            .setExpressionString(
              proto.Expression.ExpressionString.newBuilder().setExpression("INTERVAL 5 MINUTES")))
        .addDistributeUniform("value".protoAttr)
        .addDistributeUniform("value2".protoAttr)
      comparePlans(
        proto.Relation.newBuilder().setBinBy(binBy).build(),
        classic.binBy(
          rangeStart = col("start"),
          rangeEnd = col("end"),
          binWidth = expr("INTERVAL 5 MINUTES"),
          distributeUniform = Array(col("value"), col("value2"))))

      val origin = "TIMESTAMP_NTZ '2024-01-01 00:02:00'"
      binBy
        .setAlignTo(
          proto.Expression
            .newBuilder()
            .setExpressionString(
              proto.Expression.ExpressionString.newBuilder().setExpression(origin)))
        .setBinStartName("bin.start")
        .setBinEndName("bin`end")
        .setBinDistributeRatioName("")
      comparePlans(
        proto.Relation.newBuilder().setBinBy(binBy).build(),
        classic.binBy(
          rangeStart = col("start"),
          rangeEnd = col("end"),
          binWidth = expr("INTERVAL 5 MINUTES"),
          distributeUniform = Array(col("value"), col("value2")),
          alignTo = expr(origin),
          binStartName = "bin.start",
          binEndName = "bin`end",
          binDistributeRatioName = ""))
    }
  }

  test("Test Unpivot") {
    val connectPlan0 =
      connectTestRelation.unpivot(Seq("id".protoAttr), Seq("name".protoAttr), "variable", "value")
    val sparkPlan0 =
      sparkTestRelation.unpivot(Array(Column("id")), Array(Column("name")), "variable", "value")
    comparePlans(connectPlan0, sparkPlan0)

    val connectPlan1 =
      connectTestRelation.unpivot(Seq("id".protoAttr), "variable", "value")
    val sparkPlan1 =
      sparkTestRelation.unpivot(Array(Column("id")), "variable", "value")
    comparePlans(connectPlan1, sparkPlan1)
  }

  test("Test Melt") {
    val connectPlan0 =
      connectTestRelation.melt(Seq("id".protoAttr), Seq("name".protoAttr), "variable", "value")
    val sparkPlan0 =
      sparkTestRelation.melt(Array(Column("id")), Array(Column("name")), "variable", "value")
    comparePlans(connectPlan0, sparkPlan0)

    val connectPlan1 =
      connectTestRelation.melt(Seq("id".protoAttr), "variable", "value")
    val sparkPlan1 =
      sparkTestRelation.melt(Array(Column("id")), "variable", "value")
    comparePlans(connectPlan1, sparkPlan1)
  }

  test("Test observe") {
    val connectPlan0 =
      connectTestRelation.observe(
        "my_metric",
        proto_min("id".protoAttr).as("min_val"),
        proto_max("id".protoAttr).as("max_val"),
        proto_sum("id".protoAttr))
    val sparkPlan0 =
      sparkTestRelation.observe(
        "my_metric",
        min(Column("id")).as("min_val"),
        max(Column("id")).as("max_val"),
        sum(Column("id")))
    comparePlans(connectPlan0, sparkPlan0)

    val connectPlan1 =
      connectTestRelation.observe("my_metric", proto_min("id".protoAttr).as("min_val"))
    val sparkPlan1 =
      sparkTestRelation.observe("my_metric", min(Column("id")).as("min_val"))
    comparePlans(connectPlan1, sparkPlan1)

    checkError(
      exception = intercept[AnalysisException] {
        analyzePlan(
          transform(connectTestRelation.observe("my_metric", "id".protoAttr.cast("string"))))
      },
      condition = "INVALID_OBSERVED_METRICS.NON_AGGREGATE_FUNC_ARG_IS_ATTRIBUTE",
      parameters = Map("expr" -> "\"CAST(id AS STRING) AS id\""))

    val connectPlan2 =
      connectTestRelation.observe(
        Observation("my_metric"),
        proto_min("id".protoAttr).as("min_val"),
        proto_max("id".protoAttr).as("max_val"),
        proto_sum("id".protoAttr))
    val sparkPlan2 =
      sparkTestRelation.observe(
        Observation("my_metric"),
        min(Column("id")).as("min_val"),
        max(Column("id")).as("max_val"),
        sum(Column("id")))
    comparePlans(connectPlan2, sparkPlan2)

    val connectPlan3 =
      connectTestRelation.observe(
        Observation("my_metric"),
        proto_min("id".protoAttr).as("min_val"))
    val sparkPlan3 =
      sparkTestRelation.observe(Observation("my_metric"), min(Column("id")).as("min_val"))
    comparePlans(connectPlan3, sparkPlan3)

    checkError(
      exception = intercept[AnalysisException] {
        analyzePlan(
          transform(
            connectTestRelation.observe(Observation("my_metric"), "id".protoAttr.cast("string"))))
      },
      condition = "INVALID_OBSERVED_METRICS.NON_AGGREGATE_FUNC_ARG_IS_ATTRIBUTE",
      parameters = Map("expr" -> "\"CAST(id AS STRING) AS id\""))
  }

  test("Test RandomSplit") {
    val splitRelations0 = connectTestRelation.randomSplit(Array[Double](1, 2, 3), 1)
    val splits0 = sparkTestRelation.randomSplit(Array[Double](1, 2, 3), 1)
    assert(splitRelations0.length == splits0.length)
    splitRelations0.zip(splits0).foreach { case (connectPlan, sparkPlan) =>
      comparePlans(connectPlan, sparkPlan)
    }

    val splitRelations1 = connectTestRelation.randomSplit(Array[Double](1, 2, 3))
    val splits1 = sparkTestRelation.randomSplit(Array[Double](1, 2, 3))
    assert(splitRelations1.length == splits1.length)
    splitRelations1.zip(splits1).foreach { case (connectPlan, sparkPlan) =>
      comparePlans(connectPlan, sparkPlan)
    }
  }

  test("SPARK-47144: Collated string") {
    Seq("UTF8_BINARY", "UTF8_LCASE", "UNICODE", "UNICODE_CI").map(collationName =>
      Seq(
        s"select 'abc' collate $collationName",
        s"select collation('abc' collate $collationName)").map(query =>
        comparePlans(connect.sql(query), spark.sql(query))))
  }

  private def createLocalRelationProtoByAttributeReferences(
      attrs: Seq[AttributeReference]): proto.Relation = {
    val localRelationBuilder = proto.LocalRelation.newBuilder()

    val attributes = attrs.map(exp => AttributeReference(exp.name, exp.dataType)())
    val buffer = ArrowConverters
      .toBatchWithSchemaIterator(
        Iterator.empty,
        DataTypeUtils.fromAttributes(attributes),
        Long.MaxValue,
        Long.MaxValue,
        null,
        true,
        false)
      .next()
    proto.Relation
      .newBuilder()
      .setLocalRelation(localRelationBuilder.setData(ByteString.copyFrom(buffer)).build())
      .build()
  }

  // This is a function for testing only. This is used when the plan is ready and it only waits
  // analyzer to analyze attribute references within the plan.
  private def analyzePlan(plan: LogicalPlan): LogicalPlan = {
    val connectAnalyzed = analysis.SimpleAnalyzer.execute(plan)
    analysis.SimpleAnalyzer.checkAnalysis(connectAnalyzed)
    connectAnalyzed
  }

  // Compares proto plan with DataFrame.
  private def comparePlans(connectPlan: proto.Relation, sparkPlan: DataFrame): Unit = {
    comparePlans(connectPlan, sparkPlan.queryExecution.analyzed)
  }

  // Compares proto plan with LogicalPlan.
  private def comparePlans(connectPlan: proto.Relation, sparkPlan: LogicalPlan): Unit = {
    def normalizeForComparison(plan: LogicalPlan): LogicalPlan = plan transform {
      case cm: CollectMetrics => cm.copy(dataframeId = 0)
      // Spark Connect and Spark Classic record different DeduplicateSpec.viaSparkClassic; it only
      // drives the legacy key-order fallback for streaming restarts, not the resolved plan, so
      // ignore it when comparing the two engines.
      case d: Deduplicate => d.copy(dedupSpec = None)
      case d: DeduplicateWithinWatermark => d.copy(dedupSpec = None)
    }
    val connectAnalyzed = analyzePlan(transform(connectPlan))
    comparePlans(
      normalizeForComparison(connectAnalyzed),
      normalizeForComparison(sparkPlan),
      false)
  }
}
