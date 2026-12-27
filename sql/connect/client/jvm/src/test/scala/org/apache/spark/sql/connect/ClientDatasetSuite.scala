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
package org.apache.spark.sql.connect

import java.util.Properties
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong

import scala.jdk.CollectionConverters._

import io.grpc.Server
import io.grpc.inprocess.{InProcessChannelBuilder, InProcessServerBuilder}

import org.apache.spark.connect.proto
import org.apache.spark.sql.{AnalysisException, Column}
import org.apache.spark.sql.connect.client.{DummySparkConnectService, SparkConnectClient}
import org.apache.spark.sql.connect.test.ConnectFunSuite
import org.apache.spark.sql.functions._
import org.apache.spark.util.SparkSerDeUtils

// Add sample tests.
// - sample fraction: simple.sample(0.1)
// - sample withReplacement_fraction: simple.sample(withReplacement = true, 0.11)
// Add tests for exceptions thrown
class ClientDatasetSuite extends ConnectFunSuite {

  private var server: Server = _
  private var service: DummySparkConnectService = _
  private var ss: SparkSession = _

  private def newSparkSession(): SparkSession = {
    val client = SparkConnectClient(
      InProcessChannelBuilder.forName(getClass.getName).directExecutor().build())
    new SparkSession(client, planIdGenerator = new AtomicLong)
  }

  private def startDummyServer(): Unit = {
    service = new DummySparkConnectService()
    server = InProcessServerBuilder
      .forName(getClass.getName)
      .addService(service)
      .build()
    server.start()
  }

  override def beforeEach(): Unit = {
    super.beforeEach()
    startDummyServer()
    ss = newSparkSession()
  }

  override def afterEach(): Unit = {
    if (server != null) {
      server.shutdownNow()
      assert(server.awaitTermination(5, TimeUnit.SECONDS), "server failed to shutdown")
    }
  }

  test("write") {
    val df = ss.newDataFrame(_ => ()).limit(10)

    def toPlan(builder: proto.WriteOperation.Builder): proto.Plan = {
      proto.Plan
        .newBuilder()
        .setCommand(proto.Command.newBuilder().setWriteOperation(builder))
        .build()
    }

    val builder = proto.WriteOperation
      .newBuilder()
      .setInput(df.plan.getRoot)
      .setPath("my/test/path")
      .setMode(proto.WriteOperation.SaveMode.SAVE_MODE_ERROR_IF_EXISTS)
      .setSource("parquet")

    val partitionedPlan = toPlan(
      builder
        .clone()
        .addSortColumnNames("col1")
        .addPartitioningColumns("col99")
        .setBucketBy(
          proto.WriteOperation.BucketBy
            .newBuilder()
            .setNumBuckets(2)
            .addBucketColumnNames("col1")
            .addBucketColumnNames("col2")))

    df.write
      .sortBy("col1")
      .partitionBy("col99")
      .bucketBy(2, "col1", "col2")
      .parquet("my/test/path")
    val actualPartionedPlan = service.getAndClearLatestInputPlan()
    assert(actualPartionedPlan.equals(partitionedPlan))

    val clusteredPlan = toPlan(builder.clone().addClusteringColumns("col3"))
    df.write
      .clusterBy("col3")
      .parquet("my/test/path")
    val actualClusteredPlan = service.getAndClearLatestInputPlan()
    assert(actualClusteredPlan.equals(clusteredPlan))
  }

  test("write jdbc") {
    val df = ss.newDataFrame(_ => ()).limit(10)

    val builder = proto.WriteOperation.newBuilder()
    builder
      .setInput(df.plan.getRoot)
      .setMode(proto.WriteOperation.SaveMode.SAVE_MODE_ERROR_IF_EXISTS)
      .setSource("jdbc")
      .putOptions("a", "b")
      .putOptions("1", "2")
      .putOptions("url", "url")
      .putOptions("dbtable", "table")

    val expectedPlan = proto.Plan
      .newBuilder()
      .setCommand(proto.Command.newBuilder().setWriteOperation(builder))
      .build()

    val connectionProperties = new Properties
    connectionProperties.put("a", "b")
    connectionProperties.put("1", "2")
    df.write.jdbc("url", "table", connectionProperties)

    val actualPlan = service.getAndClearLatestInputPlan()
    assert(actualPlan.equals(expectedPlan))
  }

  test("write V2") {
    val df = ss.newDataFrame(_ => ()).limit(10)

    val partCol = col("col99")
    val builder = proto.WriteOperationV2.newBuilder()
    builder
      .setInput(df.plan.getRoot)
      .setTableName("t1")
      .addPartitioningColumns(toExpr(partCol))
      .setProvider("json")
      .addClusteringColumns("col3")
      .putTableProperties("key", "value")
      .putOptions("key2", "value2")
      .setMode(proto.WriteOperationV2.Mode.MODE_CREATE_OR_REPLACE)

    val expectedPlan = proto.Plan
      .newBuilder()
      .setCommand(proto.Command.newBuilder().setWriteOperationV2(builder))
      .build()

    df.writeTo("t1")
      .partitionedBy(partCol)
      .clusterBy("col3")
      .using("json")
      .tableProperty("key", "value")
      .options(Map("key2" -> "value2"))
      .createOrReplace()
    val actualPlan = service.getAndClearLatestInputPlan()
    assert(actualPlan.equals(expectedPlan))
  }

  test("SPARK-56503: sample with the SYSTEM sample method") {
    val df = ss.newDataFrame(_ => ())
    Seq("system", "SYSTEM", "System").foreach { method =>
      val sampled = df.sample(0.3, method)
      val sample = sampled.plan.getRoot.getSample
      assert(sample.getInput == df.plan.getRoot)
      assert(sample.getSampleMethod == proto.Sample.SampleMethod.SAMPLE_METHOD_SYSTEM)
      assert(sample.getLowerBound == 0.0)
      assert(sample.getUpperBound == 0.3)
      assert(sample.hasWithReplacement && !sample.getWithReplacement)
      assert(!sample.getDeterministicOrder)
      // Like the other samples of this client, the seed is set when the Dataset is created, so
      // that every execution of the Dataset picks the same sample. It is non-negative, like the
      // seeds Spark generates.
      assert(sample.hasSeed && sample.getSeed >= 0)
      assert(sampled.plan.getRoot.getSample.getSeed == sample.getSeed)
    }
    // Every Dataset gets its own seed.
    val seeds = Seq.fill(100)(df.sample(0.3, "system").plan.getRoot.getSample.getSeed)
    assert(seeds.forall(_ >= 0) && seeds.distinct.size > 1)
  }

  test("SPARK-56503: sample with the BERNOULLI sample method is the same as sample(fraction)") {
    val df = ss.newDataFrame(_ => ())
    def withoutSeed(ds: Dataset[_]): proto.Sample =
      ds.plan.getRoot.getSample.toBuilder.clearSeed().build()
    val default = df.sample(0.3)
    Seq("bernoulli", "BERNOULLI", "Bernoulli").foreach { method =>
      val bernoulli = df.sample(0.3, method)
      // The sample method is left unset, so the plan also runs on servers that predate it.
      assert(
        !bernoulli.plan.getRoot.getSample
          .hasField(proto.Sample.getDescriptor.findFieldByName("sample_method")))
      assert(bernoulli.plan.getRoot.getSample.getSampleMethodValue == 0)
      assert(withoutSeed(bernoulli) == withoutSeed(default))
      assert(bernoulli.plan.getRoot.getSample.hasSeed)
    }
    // The existing sample API does not set the sample method either.
    Seq(
      df.sample(0.3),
      df.sample(0.3, 1L),
      df.sample(withReplacement = true, 0.3),
      df.sample(withReplacement = true, 0.3, 1L)).foreach { ds =>
      assert(
        ds.plan.getRoot.getSample.getSampleMethod ==
          proto.Sample.SampleMethod.SAMPLE_METHOD_UNSPECIFIED)
    }
  }

  test("SPARK-56503: sample rejects unsupported sample methods") {
    val df = ss.newDataFrame(_ => ())
    Seq("row", "block", "percent", "", " system", null).foreach { method =>
      val e = intercept[AnalysisException](df.sample(0.3, method))
      assert(e.getCondition == "UNSUPPORTED_SAMPLE_METHOD")
      assert(e.getSqlState == "0A000")
      assert(
        e.getMessageParameters.asScala == Map(
          "method" -> String.valueOf(method),
          "supported" -> "'bernoulli', 'system'"))
    }
  }

  test("Pivot") {
    val df = ss.newDataFrame(_ => ())
    intercept[IllegalArgumentException] {
      df.groupBy().pivot(Column("c"), Seq(Column("col")))
    }
  }

  test("BIN BY preserves bound columns and optional fields") {
    val df = ss.newDataFrame(_ => ())
    val end = df("end")
    val binWidth = expr("INTERVAL 5 MINUTES")
    val values = Array(df("value"), df("value2"))
    val default = df
      .binBy(
        rangeStart = df("start"),
        rangeEnd = end,
        binWidth = binWidth,
        distributeUniform = values)
      .plan
      .getRoot
      .getBinBy
    assert(default.getInput == df.plan.getRoot)
    assert(
      default.getRangeStart.getUnresolvedAttribute.getPlanId == df.plan.getRoot.getCommon.getPlanId)
    assert(default.getRangeEnd == toExpr(end))
    assert(default.getBinWidth == toExpr(binWidth))
    assert(default.getDistributeUniformCount == 2)
    assert(default.getDistributeUniform(0) == toExpr(values(0)))
    assert(default.getDistributeUniform(1) == toExpr(values(1)))
    assert(
      !default.hasAlignTo && !default.hasBinStartName && !default.hasBinEndName &&
        !default.hasBinDistributeRatioName)

    val renamed = df
      .binBy(
        rangeStart = df("start"),
        rangeEnd = end,
        binWidth = binWidth,
        distributeUniform = values,
        alignTo = null,
        binStartName = "bin.start",
        binEndName = "bin`end",
        binDistributeRatioName = "")
      .plan
      .getRoot
      .getBinBy
    assert(renamed.getBinStartName == "bin.start")
    assert(renamed.getBinEndName == "bin`end")
    assert(renamed.hasBinDistributeRatioName && renamed.getBinDistributeRatioName.isEmpty)
    assert(!renamed.hasAlignTo)

    val origin = lit(null).cast("timestamp")
    val aligned = df
      .binBy(
        rangeStart = df("start"),
        rangeEnd = end,
        binWidth = binWidth,
        distributeUniform = Array(df("value")),
        alignTo = origin)
      .plan
      .getRoot
      .getBinBy
    assert(aligned.hasAlignTo && aligned.getAlignTo == toExpr(origin))
  }

  test("serialize as null") {
    val session = newSparkSession()
    val ds = session.range(10)
    val bytes = SparkSerDeUtils.serialize(ds)
    assert(SparkSerDeUtils.deserialize[Dataset[Long]](bytes) == null)
  }
}
