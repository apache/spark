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

import java.io.SequenceInputStream
import java.util.UUID
import java.util.concurrent.{CountDownLatch, Semaphore, TimeUnit}
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}

import scala.collection.mutable
import scala.jdk.CollectionConverters._

import com.google.protobuf
import com.google.protobuf.ByteString
import io.grpc.StatusRuntimeException
import io.grpc.stub.StreamObserver
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.{BigIntVector, Float8Vector}
import org.apache.arrow.vector.ipc.ArrowStreamReader
import org.mockito.Mockito.when
import org.scalatest.concurrent.Eventually
import org.scalatest.time.SpanSugar.convertIntToGrainOfTime
import org.scalatestplus.mockito.MockitoSugar

import org.apache.spark.{SparkContext, SparkEnv, SparkException}
import org.apache.spark.connect.proto
import org.apache.spark.connect.proto.CreateDataFrameViewCommand
import org.apache.spark.internal.Logging
import org.apache.spark.ml.linalg.SQLDataTypes
import org.apache.spark.rdd.RDD
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, GenericInternalRow, UnsafeProjection}
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Project}
import org.apache.spark.sql.connect.SparkConnectTestUtils
import org.apache.spark.sql.connect.client.SparkConnectClient
import org.apache.spark.sql.connect.common.{DataTypeProtoConverter, ProtoDataTypes}
import org.apache.spark.sql.connect.config.Connect
import org.apache.spark.sql.connect.dsl.MockRemoteSession
import org.apache.spark.sql.connect.dsl.expressions._
import org.apache.spark.sql.connect.dsl.plans._
import org.apache.spark.sql.connect.plugin.SparkConnectPluginRegistry
import org.apache.spark.sql.connect.service.{ExecuteHolder, ExecuteKey, ExecuteStatus, SessionStatus, SparkConnectAnalyzeHandler, SparkConnectService, SparkListenerConnectOperationStarted}
import org.apache.spark.sql.connect.service.SharedSparkConnectSession
import org.apache.spark.sql.connector.catalog.InMemoryPartitionTableCatalog
import org.apache.spark.sql.execution.{ProjectExec, QueryExecution, SparkPlan, SparkStrategy, UnaryExecNode}
import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.StreamingQuery
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.QueryExecutionListener
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.Utils

/**
 * Testing Connect Service implementation.
 */
class SparkConnectServiceSuite
    extends SharedSparkSession
    with SharedSparkConnectSession
    with MockitoSugar
    with Logging
    with SparkConnectPlanTest {

  private def sparkSessionHolder = SparkConnectTestUtils.createDummySessionHolder(spark)
  private def DEFAULT_UUID = UUID.fromString("89ea6117-1f45-4c03-ae27-f47c6aded093")

  test("Spark version advertises server-side Maven resolution") {
    val request = proto.AnalyzePlanRequest
      .newBuilder()
      .setSparkVersion(proto.AnalyzePlanRequest.SparkVersion.newBuilder())
      .build()
    val response = new SparkConnectAnalyzeHandler(null).process(request, sparkSessionHolder)

    assert(
      response.getSparkVersion.getCapabilitiesList.asScala
        .contains(SparkConnectClient.SERVER_SIDE_MAVEN_ARTIFACTS_CAPABILITY))
  }

  test("SPARK-62990: VECTOR descriptors round-trip independently of the SQL feature flag") {
    def roundTrip(dataType: DataType): proto.DataType = {
      val encoded = DataTypeProtoConverter.toConnectProtoType(dataType)
      val decoded = proto.DataType.parseFrom(encoded.toByteArray)
      assert(DataTypeProtoConverter.toCatalystType(decoded) == dataType)
      decoded
    }

    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
      assert(roundTrip(SQLDataTypes.VectorType) == ProtoDataTypes.VectorUDT)
      val coordinates =
        Seq(FloatType -> ProtoDataTypes.FloatType, DoubleType -> ProtoDataTypes.DoubleType)
      for ((elementType, expected) <- coordinates) {
        for (dimension <- Seq(1, 768, 16384)) {
          val vector = VectorDataType(elementType, dimension)
          val encoded = roundTrip(vector)
          assert(encoded.hasVector)
          assert(encoded.getVector.getDimension == dimension)
          assert(encoded.getVector.getElementType == expected)
        }
        for (nullable <- Seq(false, true)) {
          val array = roundTrip(ArrayType(elementType, containsNull = nullable))
          assert(array.hasArray && array.getArray.getContainsNull == nullable)
          val vector = VectorDataType(elementType, 3)
          val nested = new StructType().add("v", vector, nullable)
          val schema = new StructType()
            .add("embedding", vector, nullable)
            .add("items", ArrayType(nested, containsNull = nullable))
            .add("mapping", MapType(StringType, vector, valueContainsNull = nullable))
          assert(DataType.fromJson(schema.json) == schema)
          roundTrip(schema)
        }
      }
    }
  }

  test("SPARK-62990: DDL_PARSE respects the VECTOR grammar setting") {
    val request = proto.AnalyzePlanRequest
      .newBuilder()
      .setDdlParse(
        proto.AnalyzePlanRequest.DDLParse
          .newBuilder()
          .setDdlString("v VECTOR(3, FLOAT) NOT NULL, items ARRAY<VECTOR(2, DOUBLE)>"))
      .build()
    val handler = new SparkConnectAnalyzeHandler(null)
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      val response = handler.process(request, sparkSessionHolder)
      val expected = new StructType()
        .add("v", VectorDataType(FloatType, 3), nullable = false)
        .add("items", ArrayType(VectorDataType(DoubleType, 2)))
      assert(DataTypeProtoConverter.toCatalystType(response.getDdlParse.getParsed) == expected)
    }
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
      val error = intercept[ParseException](handler.process(request, sparkSessionHolder))
      assert(error.getCondition == "PARSE_SYNTAX_ERROR")
    }
  }

  test("SPARK-62990: SCHEMA preserves VECTOR metadata but rejects disabled data operations") {
    val connect = new MockRemoteSession()
    val schema = new StructType().add("items", ArrayType(VectorDataType(FloatType, 3)))
    val input = connect.range(None, 0L, None, None)
    val typed = input.to(schema)

    def analyze(relation: proto.Relation): DataType = {
      val plan = proto.Plan.newBuilder().setRoot(relation)
      val request = proto.AnalyzePlanRequest
        .newBuilder()
        .setSchema(proto.AnalyzePlanRequest.Schema.newBuilder().setPlan(plan))
        .build()
      val response = new SparkConnectAnalyzeHandler(null).process(request, sparkSessionHolder)
      DataTypeProtoConverter.toCatalystType(response.getSchema.getSchema)
    }

    def checkDisabled(relation: proto.Relation): Unit = {
      checkError(
        exception = intercept[SparkException](analyze(relation)),
        condition = "FEATURE_NOT_ENABLED",
        sqlState = Some("56038"),
        parameters = Map(
          "featureName" -> "VECTOR data type",
          "configKey" -> SQLConf.VECTOR_TYPE_ENABLED.key,
          "configValue" -> "true"))
    }

    withTempView("vector_view") {
      withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
        assert(analyze(typed) == schema)
        spark.range(0).to(schema).createOrReplaceTempView("vector_view")
      }
      withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
        assert(analyze(typed) == schema)
        assert(analyze(connect.table("vector_view")) == schema)
      }
    }

    withSQLConf(
      SQLConf.VECTOR_TYPE_ENABLED.key -> "false",
      SQLConf.FILE_TYPE_ENABLED.key -> "false",
      SQLConf.USE_V1_SOURCE_LIST.key -> "json") {
      val ordinary = new StructType().add("items", ArrayType(FloatType))
      assert(analyze(input.to(ordinary)) == ordinary)

      def local(userSchema: StructType): proto.Relation = {
        proto.Relation
          .newBuilder()
          .setLocalRelation(proto.LocalRelation.newBuilder().setSchema(userSchema.json))
          .build()
      }
      assert(analyze(local(ordinary)) == ordinary)
      checkDisabled(local(schema))
      checkError(
        exception = intercept[AnalysisException](analyze(local(schema.add("f", FileType())))),
        condition = "UNSUPPORTED_FILE_TYPE")

      withTempDir { path =>
        def read(userSchema: StructType): proto.Relation = {
          val source = proto.Read.DataSource
            .newBuilder()
            .setFormat("json")
            .setSchema(userSchema.json)
            .addPaths(path.getPath)
          proto.Relation
            .newBuilder()
            .setRead(proto.Read.newBuilder().setDataSource(source))
            .build()
        }
        assert(analyze(read(ordinary)) == ordinary)
        checkDisabled(read(schema))
      }
    }
  }

  test("Test schema in analyze response") {
    withTable("test") {
      spark.sql("""
          | CREATE TABLE test (col1 INT, col2 STRING)
          | USING parquet
          |""".stripMargin)

      val plan = proto.Plan
        .newBuilder()
        .setRoot(
          proto.Relation
            .newBuilder()
            .setRead(
              proto.Read
                .newBuilder()
                .setNamedTable(
                  proto.Read.NamedTable.newBuilder.setUnparsedIdentifier("test").build())
                .build())
            .build())
        .build()

      val handler = new SparkConnectAnalyzeHandler(null)

      val request1 = proto.AnalyzePlanRequest
        .newBuilder()
        .setSchema(proto.AnalyzePlanRequest.Schema.newBuilder().setPlan(plan).build())
        .build()
      val response1 = handler.process(request1, sparkSessionHolder)
      assert(response1.hasSchema)
      assert(response1.getSchema.getSchema.hasStruct)
      val schema = response1.getSchema.getSchema.getStruct
      assert(schema.getFieldsCount == 2)
      assert(
        schema.getFields(0).getName == "col1"
          && schema.getFields(0).getDataType.getKindCase == proto.DataType.KindCase.INTEGER)
      assert(
        schema.getFields(1).getName == "col2"
          && schema.getFields(1).getDataType.getKindCase == proto.DataType.KindCase.STRING)

      val request2 = proto.AnalyzePlanRequest
        .newBuilder()
        .setExplain(
          proto.AnalyzePlanRequest.Explain
            .newBuilder()
            .setPlan(plan)
            .setExplainMode(proto.AnalyzePlanRequest.Explain.ExplainMode.EXPLAIN_MODE_SIMPLE)
            .build())
        .build()
      val response2 = handler.process(request2, sparkSessionHolder)
      assert(response2.hasExplain)
      assert(response2.getExplain.getExplainString.length > 0)

      val request3 = proto.AnalyzePlanRequest
        .newBuilder()
        .setIsLocal(proto.AnalyzePlanRequest.IsLocal.newBuilder().setPlan(plan).build())
        .build()
      val response3 = handler.process(request3, sparkSessionHolder)
      assert(response3.hasIsLocal)
      assert(!response3.getIsLocal.getIsLocal)

      val request4 = proto.AnalyzePlanRequest
        .newBuilder()
        .setIsStreaming(proto.AnalyzePlanRequest.IsStreaming.newBuilder().setPlan(plan).build())
        .build()
      val response4 = handler.process(request4, sparkSessionHolder)
      assert(response4.hasIsStreaming)
      assert(!response4.getIsStreaming.getIsStreaming)

      val request5 = proto.AnalyzePlanRequest
        .newBuilder()
        .setTreeString(proto.AnalyzePlanRequest.TreeString.newBuilder().setPlan(plan).build())
        .build()
      val response5 = handler.process(request5, sparkSessionHolder)
      assert(response5.hasTreeString)
      val treeString = response5.getTreeString.getTreeString
      assert(treeString.contains("root"))
      assert(treeString.contains("|-- col1: integer (nullable = true)"))
      assert(treeString.contains("|-- col2: string (nullable = true)"))

      val request6 = proto.AnalyzePlanRequest
        .newBuilder()
        .setInputFiles(proto.AnalyzePlanRequest.InputFiles.newBuilder().setPlan(plan).build())
        .build()
      val response6 = handler.process(request6, sparkSessionHolder)
      assert(response6.hasInputFiles)
      assert(response6.getInputFiles.getFilesCount === 0)
    }
  }

  test("SPARK-41224: collect data using arrow") {
    withEvents { verifyEvents =>
      val instance = new SparkConnectService(false)
      val connect = new MockRemoteSession()
      val context = proto.UserContext
        .newBuilder()
        .setUserId("c1")
        .build()
      val plan = proto.Plan
        .newBuilder()
        .setRoot(connect.sql("select id, exp(id) as eid from range(0, 100, 1, 4)"))
        .build()
      val request = proto.ExecutePlanRequest
        .newBuilder()
        .setPlan(plan)
        .setUserContext(context)
        .setSessionId(UUID.randomUUID.toString())
        .build()

      // Execute plan.
      @volatile var done = false
      val responses = mutable.Buffer.empty[proto.ExecutePlanResponse]
      instance.executePlan(
        request,
        new StreamObserver[proto.ExecutePlanResponse] {
          override def onNext(v: proto.ExecutePlanResponse): Unit = {
            responses += v
            verifyEvents.onNext(v)
          }

          override def onError(throwable: Throwable): Unit = {
            verifyEvents.onError(throwable)
            throw throwable
          }

          override def onCompleted(): Unit = {
            verifyEvents.onCompleted(Some(100))
            done = true
          }
        })
      verifyEvents.assertClosed()
      // The current implementation is expected to be blocking. This is here to make sure it is.
      assert(done)

      // 4 Partitions + Metrics + optional progress messages
      val filteredResponses = responses.filter(!_.hasExecutionProgress)
      assert(filteredResponses.size == 6)

      // Make sure the first response is schema only
      val head = filteredResponses.head
      assert(head.hasSchema && !head.hasArrowBatch && !head.hasMetrics)

      // Make sure the last response is metrics only
      val last = filteredResponses.last
      assert(last.hasMetrics && !last.hasSchema && !last.hasArrowBatch)

      val allocator = new RootAllocator()

      // Check the 'data' batches
      var expectedId = 0L
      var previousEId = 0.0d
      filteredResponses.tail.dropRight(1).foreach { response =>
        assert(response.hasArrowBatch)
        val batch = response.getArrowBatch
        assert(batch.getData != null)
        assert(batch.getRowCount == 25)

        val reader = new ArrowStreamReader(batch.getData.newInput(), allocator)
        while (reader.loadNextBatch()) {
          val root = reader.getVectorSchemaRoot
          val idVector = root.getVector(0).asInstanceOf[BigIntVector]
          val eidVector = root.getVector(1).asInstanceOf[Float8Vector]
          val numRows = root.getRowCount
          var i = 0
          while (i < numRows) {
            assert(idVector.get(i) == expectedId)
            expectedId += 1
            val eid = eidVector.get(i)
            assert(eid > previousEId)
            previousEId = eid
            i += 1
          }
        }
        reader.close()
      }
      allocator.close()
    }
  }

  test("SPARK-44776: LocalTableScanExec") {
    withEvents { verifyEvents =>
      val instance = new SparkConnectService(false)
      val connect = new MockRemoteSession()
      val context = proto.UserContext
        .newBuilder()
        .setUserId("c1")
        .build()

      val rows = (0L to 5L).map { i =>
        new GenericInternalRow(Array(i, UTF8String.fromString("" + (i - 1 + 'a').toChar)))
      }

      val schema = StructType(Array(StructField("id", LongType), StructField("data", StringType)))
      val inputRows = rows.map { row =>
        val proj = UnsafeProjection.create(schema)
        proj(row).copy()
      }

      val localRelation = createLocalRelationProto(schema, inputRows)
      val plan = proto.Plan
        .newBuilder()
        .setRoot(localRelation)
        .build()

      val request = proto.ExecutePlanRequest
        .newBuilder()
        .setPlan(plan)
        .setUserContext(context)
        .setSessionId(UUID.randomUUID.toString())
        .build()

      // Execute plan.
      @volatile var done = false
      val responses = mutable.Buffer.empty[proto.ExecutePlanResponse]
      instance.executePlan(
        request,
        new StreamObserver[proto.ExecutePlanResponse] {
          override def onNext(v: proto.ExecutePlanResponse): Unit = {
            responses += v
            verifyEvents.onNext(v)
          }

          override def onError(throwable: Throwable): Unit = {
            verifyEvents.onError(throwable)
            throw throwable
          }

          override def onCompleted(): Unit = {
            verifyEvents.onCompleted(Some(6))
            done = true
          }
        })
      verifyEvents.assertClosed()
      // The current implementation is expected to be blocking. This is here to make sure it is.
      assert(done)

      // 1 Partitions + Metrics
      val filteredResponses = responses.filter(!_.hasExecutionProgress)
      assert(filteredResponses.size == 3)

      // Make sure the first response is schema only
      val head = filteredResponses.head
      assert(head.hasSchema && !head.hasArrowBatch && !head.hasMetrics)

      // Make sure the last response is metrics only
      val last = filteredResponses.last
      assert(last.hasMetrics && !last.hasSchema && !last.hasArrowBatch)
    }
  }

  test("SPARK-44657: Arrow batches respect max batch size limit") {
    // Set 10 KiB as the batch size limit
    val batchSize = 10 * 1024
    withSparkConf("spark.connect.grpc.arrow.maxBatchSize" -> batchSize.toString) {
      val instance = new SparkConnectService(false)
      val connect = new MockRemoteSession()
      val context = proto.UserContext
        .newBuilder()
        .setUserId("c1")
        .build()
      val plan = proto.Plan
        .newBuilder()
        .setRoot(connect.sql("select * from range(0, 15000, 1, 1)"))
        .build()
      val request = proto.ExecutePlanRequest
        .newBuilder()
        .setPlan(plan)
        .setUserContext(context)
        .setSessionId(UUID.randomUUID.toString())
        .build()

      // Execute plan.
      @volatile var done = false
      val responses = mutable.Buffer.empty[proto.ExecutePlanResponse]
      instance.executePlan(
        request,
        new StreamObserver[proto.ExecutePlanResponse] {
          override def onNext(v: proto.ExecutePlanResponse): Unit = {
            responses += v
          }

          override def onError(throwable: Throwable): Unit = {
            throw throwable
          }

          override def onCompleted(): Unit = {
            done = true
          }
        })
      // The current implementation is expected to be blocking. This is here to make sure it is.
      assert(done)

      // 1 schema + 1 metric + at least 2 data batches
      val filteredResponses = responses.filter(!_.hasExecutionProgress)
      assert(filteredResponses.size > 3)

      val allocator = new RootAllocator()

      // Check the 'data' batches
      filteredResponses.tail.dropRight(1).foreach { response =>
        assert(response.hasArrowBatch)
        val batch = response.getArrowBatch
        assert(batch.getData != null)
        // Batch size must be <= 70% since we intentionally use this multiplier for the size
        // estimator.
        assert(batch.getData.size() <= batchSize * 0.7)
      }
    }
  }

  Seq((Some(1024), None), (None, Some(1024))).foreach {
    // Two cases are tested here:
    // (a) client preferred chunk size is set: the server should respect it
    // (b) client preferred chunk size is not set: the server should use its own max chunk size
    case (preferredChunkSizeOption, maxChunkSizeOption) =>
      test(
        s"Arrow batch chunking with preferredMaxChunkSize=$preferredChunkSizeOption, " +
          s"maxChunkSize=$maxChunkSizeOption") {
        withEvents { verifyEvents =>
          val maxChunkSizeConfigValue = maxChunkSizeOption match {
            case Some(maxChunkSize) => maxChunkSize.toString
            case None => Connect.CONNECT_SESSION_RESULT_CHUNKING_MAX_CHUNK_SIZE.defaultValueString
          }
          withSparkConf(
            Connect.CONNECT_SESSION_RESULT_CHUNKING_MAX_CHUNK_SIZE.key ->
              maxChunkSizeConfigValue) {
            val instance = new SparkConnectService(false)
            val connect = new MockRemoteSession()
            val context = proto.UserContext
              .newBuilder()
              .setUserId("c1")
              .build()
            val plan = proto.Plan
              .newBuilder()
              .setRoot(
                connect.sql("select id, CAST(id + 0.5 AS DOUBLE) from range(0, 2000, 1, 4)"))
              .build()
            val request = proto.ExecutePlanRequest
              .newBuilder()
              .setPlan(plan)
              .addRequestOptions(
                proto.ExecutePlanRequest.RequestOption
                  .newBuilder()
                  .setResultChunkingOptions({
                    val builder = proto.ResultChunkingOptions
                      .newBuilder()
                      .setAllowArrowBatchChunking(true)
                    preferredChunkSizeOption.foreach { size =>
                      builder.setPreferredArrowChunkSize(size.toLong)
                    }
                    builder.build()
                  })
                  .build())
              .setUserContext(context)
              .setSessionId(UUID.randomUUID.toString())
              .build()

            // Execute plan.
            var done = false
            val responses = mutable.Buffer.empty[proto.ExecutePlanResponse]
            instance.executePlan(
              request,
              new StreamObserver[proto.ExecutePlanResponse] {
                override def onNext(v: proto.ExecutePlanResponse): Unit = {
                  responses += v
                  verifyEvents.onNext(v)
                }

                override def onError(throwable: Throwable): Unit = {
                  verifyEvents.onError(throwable)
                  throw throwable
                }

                override def onCompleted(): Unit = {
                  done = true
                }
              })
            verifyEvents.onCompleted(Some(2000))
            // The current implementation is expected to be blocking. This is here to make sure it
            // is.
            assert(done)

            // ArrowBatch chunks of 4 partitions + Metrics + optional progress messages
            val filteredResponses = responses.filter(!_.hasExecutionProgress)

            // Make sure the first response is schema only
            val head = filteredResponses.head
            assert(head.hasSchema && !head.hasArrowBatch && !head.hasMetrics)

            // Make sure the last response is metrics only
            val last = filteredResponses.last
            assert(last.hasMetrics && !last.hasSchema && !last.hasArrowBatch)

            val allocator = new RootAllocator()

            // Check the 'data' batches
            val arrowResponseQueue = mutable.Queue(filteredResponses.tail.dropRight(1).toSeq: _*)

            def dequeueNextBatch(): List[proto.ExecutePlanResponse] = {
              if (arrowResponseQueue.isEmpty) return Nil
              val n = arrowResponseQueue.front.getArrowBatch.getNumChunksInBatch.toInt
              List.fill(n)(arrowResponseQueue.dequeue())
            }

            var batchCount = 0
            var expectedId = 0L
            var previousEId = 0.0d
            while (arrowResponseQueue.nonEmpty) {
              val batch = dequeueNextBatch()
              // In this example, the max chunk size is set to a small value, so each Arrow batch
              // should be split into multiple chunks.
              assert(batch.size > 5)
              batchCount += 1

              val rowCount = batch.head.getArrowBatch.getRowCount
              val rowStartOffset = batch.head.getArrowBatch.getStartOffset
              batch.zipWithIndex.foreach { case (chunk, chunkIndex) =>
                assert(chunk.getArrowBatch.getChunkIndex == chunkIndex)
                assert(chunk.getArrowBatch.getNumChunksInBatch == batch.size)
                assert(chunk.getArrowBatch.getRowCount == rowCount)
                assert(chunk.getArrowBatch.getStartOffset == rowStartOffset)
                assert(chunk.getArrowBatch.getData != null)
                assert(!chunk.getArrowBatch.getData.isEmpty)
                assert(
                  chunk.getArrowBatch.getData.size() <= preferredChunkSizeOption.getOrElse(
                    maxChunkSizeOption.get))
              }

              // Reassemble the chunks into a single Arrow batch and validate its content.
              val input = new SequenceInputStream(
                batch.iterator.map(_.getArrowBatch.getData.newInput()).asJavaEnumeration)
              val reader = new ArrowStreamReader(input, allocator)
              while (reader.loadNextBatch()) {
                val root = reader.getVectorSchemaRoot
                val idVector = root.getVector(0).asInstanceOf[BigIntVector]
                val eidVector = root.getVector(1).asInstanceOf[Float8Vector]
                val numRows = root.getRowCount
                var i = 0
                while (i < numRows) {
                  assert(idVector.get(i) == expectedId)
                  expectedId += 1
                  val eid = eidVector.get(i)
                  assert(eid > previousEId)
                  previousEId = eid
                  i += 1
                }
              }
              reader.close()
            }
            // There are 4 batches (partitions) in total.
            assert(batchCount == 4)
            allocator.close()
          }
        }
      }
  }

  gridTest("SPARK-43923: commands send events")(
    Seq(
      (
        proto.Command
          .newBuilder()
          .setSqlCommand(proto.SqlCommand.newBuilder().setSql("select 1").build()),
        Some(0L)),
      (
        proto.Command
          .newBuilder()
          .setSqlCommand(proto.SqlCommand.newBuilder().setSql("show databases").build()),
        Some(1L)),
      (
        proto.Command
          .newBuilder()
          .setWriteOperation(
            proto.WriteOperation
              .newBuilder()
              .setInput(
                proto.Relation.newBuilder().setSql(proto.SQL.newBuilder().setQuery("select 1")))
              .setPath(Utils.createTempDir().getAbsolutePath)
              .setMode(proto.WriteOperation.SaveMode.SAVE_MODE_OVERWRITE)),
        None),
      (
        proto.Command
          .newBuilder()
          .setWriteOperationV2(
            proto.WriteOperationV2
              .newBuilder()
              .setInput(proto.Relation.newBuilder.setRange(
                proto.Range.newBuilder().setStart(0).setEnd(2).setStep(1L)))
              .setTableName("testcat.testtable")
              .setMode(proto.WriteOperationV2.Mode.MODE_CREATE)),
        None),
      (
        proto.Command
          .newBuilder()
          .setCreateDataframeView(
            CreateDataFrameViewCommand
              .newBuilder()
              .setName("testview")
              .setInput(
                proto.Relation.newBuilder().setSql(proto.SQL.newBuilder().setQuery("select 1")))),
        None),
      (
        proto.Command
          .newBuilder()
          .setGetResourcesCommand(proto.GetResourcesCommand.newBuilder()),
        None),
      (
        proto.Command
          .newBuilder()
          .setExtension(
            protobuf.Any.pack(
              proto.ExamplePluginCommand
                .newBuilder()
                .setCustomField("SPARK-43923")
                .build())),
        None),
      (
        proto.Command
          .newBuilder()
          .setWriteStreamOperationStart(
            proto.WriteStreamOperationStart
              .newBuilder()
              .setInput(
                proto.Relation
                  .newBuilder()
                  .setRead(proto.Read
                    .newBuilder()
                    .setIsStreaming(true)
                    .setDataSource(proto.Read.DataSource.newBuilder().setFormat("rate").build())
                    .build())
                  .build())
              .setOutputMode("Append")
              .setAvailableNow(true)
              .setQueryName("test")
              .setFormat("memory")
              .putOptions("checkpointLocation", Utils.createTempDir().getAbsolutePath)
              .setPath("test-path")
              .build()),
        None),
      (
        proto.Command
          .newBuilder()
          .setStreamingQueryCommand(
            proto.StreamingQueryCommand
              .newBuilder()
              .setQueryId(
                proto.StreamingQueryInstanceId
                  .newBuilder()
                  .setId(DEFAULT_UUID.toString)
                  .setRunId(DEFAULT_UUID.toString)
                  .build())
              .setStop(true)),
        None),
      (
        proto.Command
          .newBuilder()
          .setStreamingQueryManagerCommand(proto.StreamingQueryManagerCommand
            .newBuilder()
            .setListListeners(true)),
        None),
      (
        proto.Command
          .newBuilder()
          .setRegisterFunction(
            proto.CommonInlineUserDefinedFunction
              .newBuilder()
              .setFunctionName("function")
              .setPythonUdf(
                proto.PythonUDF
                  .newBuilder()
                  .setEvalType(100)
                  .setOutputType(DataTypeProtoConverter.toConnectProtoType(IntegerType))
                  .setCommand(ByteString.copyFrom("command".getBytes()))
                  .setPythonVer("3.10")
                  .build())),
        None))) { case (command, producedNumRows) =>
    val sessionId = UUID.randomUUID.toString()
    withCommandTest(sessionId) { verifyEvents =>
      val instance = new SparkConnectService(false)
      val context = proto.UserContext
        .newBuilder()
        .setUserId("c1")
        .build()
      val plan = proto.Plan
        .newBuilder()
        .setCommand(command)
        .build()

      val request = proto.ExecutePlanRequest
        .newBuilder()
        .setPlan(plan)
        .setSessionId(sessionId)
        .setUserContext(context)
        .build()

      // Execute plan.
      @volatile var done = false
      val responses = mutable.Buffer.empty[proto.ExecutePlanResponse]
      instance.executePlan(
        request,
        new StreamObserver[proto.ExecutePlanResponse] {
          override def onNext(v: proto.ExecutePlanResponse): Unit = {
            responses += v
            verifyEvents.onNext(v)
          }

          override def onError(throwable: Throwable): Unit = {
            verifyEvents.onError(throwable)
            throw throwable
          }

          override def onCompleted(): Unit = {
            verifyEvents.onCompleted(producedNumRows)
            done = true
          }
        })
      verifyEvents.assertClosed()
      // The current implementation is expected to be blocking.
      // This is here to make sure it is.
      assert(done)

      // Result + Metrics
      val filteredResponses = responses.filter(!_.hasExecutionProgress)
      if (filteredResponses.size > 1) {
        assert(filteredResponses.size == 2)

        // Make sure the first response result only
        val head = filteredResponses.head
        assert(head.hasSqlCommandResult && !head.hasMetrics)

        // Make sure the last response is metrics only
        val last = filteredResponses.last
        assert(last.hasMetrics && !last.hasSqlCommandResult)
      }
    }
  }

  test("SPARK-43923: canceled request send events") {
    val sessionId = UUID.randomUUID.toString
    withEvents { verifyEvents =>
      val instance = new SparkConnectService(false)

      // Add an always crashing UDF
      val session = SparkConnectService.getOrCreateIsolatedSession("c1", sessionId, None).session
      val sleep: Long => Long = { time =>
        Thread.sleep(time)
        time
      }
      session.udf.register("sleep", sleep)

      val connect = new MockRemoteSession()
      val context = proto.UserContext
        .newBuilder()
        .setUserId("c1")
        .build()
      val plan = proto.Plan
        .newBuilder()
        .setRoot(connect.sql("select sleep(10000)"))
        .build()
      val request = proto.ExecutePlanRequest
        .newBuilder()
        .setPlan(plan)
        .setUserContext(context)
        .setSessionId(sessionId)
        .build()

      val thread = new Thread {
        override def run: Unit = {
          verifyEvents.listener.semaphoreStarted.acquire()
          instance.interrupt(
            proto.InterruptRequest
              .newBuilder()
              .setSessionId(sessionId)
              .setUserContext(context)
              .setInterruptType(proto.InterruptRequest.InterruptType.INTERRUPT_TYPE_ALL)
              .build(),
            new StreamObserver[proto.InterruptResponse] {
              override def onNext(v: proto.InterruptResponse): Unit = {}

              override def onError(throwable: Throwable): Unit = {}

              override def onCompleted(): Unit = {}
            })
        }
      }
      thread.start()
      // The observer is executed inside this thread. So
      // we can perform the checks inside the observer.
      instance.executePlan(
        request,
        new StreamObserver[proto.ExecutePlanResponse] {
          override def onNext(v: proto.ExecutePlanResponse): Unit = {
            logInfo(s"$v")
          }

          override def onError(throwable: Throwable): Unit = {
            verifyEvents.onCanceled()
          }

          override def onCompleted(): Unit = {
            fail("this should not complete")
          }
        })
      thread.join()
      verifyEvents.assertClosed()
    }
  }

  test("SPARK-41165: failures in the arrow collect path should not cause hangs") {
    val sessionId = UUID.randomUUID.toString
    withEvents { verifyEvents =>
      val instance = new SparkConnectService(false)

      // Add an always crashing UDF
      val session = SparkConnectService.getOrCreateIsolatedSession("c1", sessionId, None).session
      val instaKill: Long => Long = { _ =>
        throw new Exception("Kaboom")
      }
      session.udf.register("insta_kill", instaKill)

      val connect = new MockRemoteSession()
      val context = proto.UserContext
        .newBuilder()
        .setUserId("c1")
        .build()
      val plan = proto.Plan
        .newBuilder()
        .setRoot(connect.sql("select insta_kill(id) from range(10)"))
        .build()
      val request = proto.ExecutePlanRequest
        .newBuilder()
        .setPlan(plan)
        .setUserContext(context)
        .setSessionId(sessionId)
        .build()

      // Even though the observer is executed inside this thread, this thread is also executing
      // the SparkConnectService. If we throw an exception inside it, it will be caught by
      // the ErrorUtils.handleError wrapping instance.executePlan and turned into an onError
      // call with StatusRuntimeException, which will be eaten here.
      val failures: mutable.ArrayBuffer[String] = new mutable.ArrayBuffer[String]()
      instance.executePlan(
        request,
        new StreamObserver[proto.ExecutePlanResponse] {
          override def onNext(v: proto.ExecutePlanResponse): Unit = {
            // The query receives some pre-execution responses such as schema, but should
            // never proceed to execution and get query results.
            if (v.hasArrowBatch) {
              failures += s"this should not receive query results but got $v"
            }
          }

          override def onError(throwable: Throwable): Unit = {
            try {
              assert(throwable.isInstanceOf[StatusRuntimeException])
              verifyEvents.onError(throwable)
            } catch {
              case t: Throwable =>
                failures += s"assertion $t validating processing onError($throwable)."
            }
          }

          override def onCompleted(): Unit = {
            failures += "this should not complete"
          }
        })
      assert(failures.isEmpty, s"this should have no failures but got $failures")
      verifyEvents.assertClosed()
    }
  }

  test("SPARK-51818: AnalyzePlanRequest does not execute the command") {
    withTable("test") {
      spark.sql("""
                  | CREATE TABLE test (col1 INT, col2 STRING)
                  |""".stripMargin)
      val sqlString = "DROP TABLE test"
      val plan = proto.Plan
        .newBuilder()
        .setRoot(
          proto.Relation
            .newBuilder()
            .setCommon(proto.RelationCommon.newBuilder().setPlanId(1))
            .setSql(proto.SQL.newBuilder().setQuery(sqlString).build())
            .build())
        .build()

      val handler = new SparkConnectAnalyzeHandler(null)

      val request = proto.AnalyzePlanRequest
        .newBuilder()
        .setExplain(
          proto.AnalyzePlanRequest.Explain
            .newBuilder()
            .setPlan(plan)
            .setExplainMode(proto.AnalyzePlanRequest.Explain.ExplainMode.EXPLAIN_MODE_EXTENDED)
            .build())
        .build()

      handler.process(request, sparkSessionHolder)

      // assert that table was not dropped
      val tableExists = spark.catalog.tableExists("test")
      assert(tableExists, "Table test should still exist after analyze request of DROP TABLE")
    }
  }

  test("SPARK-59689: AnalyzePlanRequest does not execute an EXECUTE IMMEDIATE command payload") {
    withTable("ei_analyze") {
      spark.sql("CREATE TABLE ei_analyze (col1 INT, col2 STRING)")
      // The command payload is deferred to the execution level, so analyzing the EXECUTE IMMEDIATE
      // via the Connect analyze path (CommandExecutionMode.SKIP) must not run the DROP.
      val sqlString = "EXECUTE IMMEDIATE 'DROP TABLE ei_analyze'"
      val plan = proto.Plan
        .newBuilder()
        .setRoot(
          proto.Relation
            .newBuilder()
            .setCommon(proto.RelationCommon.newBuilder().setPlanId(1))
            .setSql(proto.SQL.newBuilder().setQuery(sqlString).build())
            .build())
        .build()

      val handler = new SparkConnectAnalyzeHandler(null)

      val request = proto.AnalyzePlanRequest
        .newBuilder()
        .setExplain(
          proto.AnalyzePlanRequest.Explain
            .newBuilder()
            .setPlan(plan)
            .setExplainMode(proto.AnalyzePlanRequest.Explain.ExplainMode.EXPLAIN_MODE_EXTENDED)
            .build())
        .build()

      handler.process(request, sparkSessionHolder)

      assert(
        spark.catalog.tableExists("ei_analyze"),
        "EXECUTE IMMEDIATE command payload must not run during a Connect analyze request")
    }
  }

  test("Test explain mode in analyze response") {
    withTable("test") {
      spark.sql("""
          | CREATE TABLE test (col1 INT, col2 STRING)
          | USING parquet
          |""".stripMargin)
      val relation = proto.Relation
        .newBuilder()
        .setProject(
          proto.Project
            .newBuilder()
            .addExpressions(
              proto.Expression
                .newBuilder()
                .setUnresolvedFunction(
                  proto.Expression.UnresolvedFunction
                    .newBuilder()
                    .setFunctionName("abs")
                    .addArguments(proto.Expression
                      .newBuilder()
                      .setLiteral(proto.Expression.Literal.newBuilder().setInteger(-1)))))
            .setInput(
              proto.Relation
                .newBuilder()
                .setRead(proto.Read
                  .newBuilder()
                  .setNamedTable(
                    proto.Read.NamedTable.newBuilder.setUnparsedIdentifier("test").build()))))
        .build()

      val plan = proto.Plan.newBuilder().setRoot(relation).build()

      val handler = new SparkConnectAnalyzeHandler(null)

      val request = proto.AnalyzePlanRequest
        .newBuilder()
        .setExplain(
          proto.AnalyzePlanRequest.Explain
            .newBuilder()
            .setPlan(plan)
            .setExplainMode(proto.AnalyzePlanRequest.Explain.ExplainMode.EXPLAIN_MODE_EXTENDED)
            .build())
        .build()

      val response = handler.process(request, sparkSessionHolder)

      assert(response.getExplain.getExplainString.contains("Parsed Logical Plan"))
      assert(response.getExplain.getExplainString.contains("Analyzed Logical Plan"))
      assert(response.getExplain.getExplainString.contains("Optimized Logical Plan"))
      assert(response.getExplain.getExplainString.contains("Physical Plan"))
    }
  }

  test("Test observe response") {
    withTable("test") {
      spark.sql("""
                  | CREATE TABLE test (col1 INT, col2 STRING)
                  | USING parquet
                  |""".stripMargin)

      val instance = new SparkConnectService(false)

      val connect = new MockRemoteSession()
      val context = proto.UserContext
        .newBuilder()
        .setUserId("c1")
        .build()
      val collectMetrics = proto.Relation
        .newBuilder()
        .setCollectMetrics(
          proto.CollectMetrics
            .newBuilder()
            .setInput(connect.sql("select id, exp(id) as eid from range(0, 100, 1, 4)"))
            .setName("my_metric")
            .addAllMetrics(Seq(
              proto_min("id".protoAttr).as("min_val"),
              proto_max("id".protoAttr).as("max_val")).asJava))
        .build()
      val plan = proto.Plan
        .newBuilder()
        .setRoot(collectMetrics)
        .build()
      val request = proto.ExecutePlanRequest
        .newBuilder()
        .setPlan(plan)
        .setUserContext(context)
        .setSessionId(UUID.randomUUID.toString())
        .build()

      // Execute plan.
      @volatile var done = false
      val responses = mutable.Buffer.empty[proto.ExecutePlanResponse]
      instance.executePlan(
        request,
        new StreamObserver[proto.ExecutePlanResponse] {
          override def onNext(v: proto.ExecutePlanResponse): Unit = responses += v

          override def onError(throwable: Throwable): Unit = throw throwable

          override def onCompleted(): Unit = done = true
        })

      // The current implementation is expected to be blocking. This is here to make sure it is.
      assert(done)

      val filteredResponses = responses.filter(!_.hasExecutionProgress)
      assert(filteredResponses.size == 7)

      // Make sure the first response is schema only
      val head = filteredResponses.head
      assert(head.hasSchema && !head.hasArrowBatch && !head.hasMetrics)

      // Make sure the last response is observed metrics only
      val last = filteredResponses.last
      assert(last.getObservedMetricsCount == 1 && !last.hasSchema && !last.hasArrowBatch)

      val observedMetricsList = last.getObservedMetricsList.asScala
      val observedMetric = observedMetricsList.head
      assert(observedMetric.getName == "my_metric")
      assert(observedMetric.getValuesCount == 2)
      val valuesList = observedMetric.getValuesList.asScala
      assert(valuesList.head.hasLong && valuesList.head.getLong == 0)
      assert(valuesList.last.hasLong && valuesList.last.getLong == 99)
    }
  }

  test("SPARK-55887: Use executeCollect for limit to avoid full scan") {
    // Create a range with 100 partitions
    val numPartitions = 100
    val plan = proto.Plan
      .newBuilder()
      .setRoot(
        proto.Relation
          .newBuilder()
          .setRange(
            proto.Range
              .newBuilder()
              .setStart(0L)
              .setEnd(10000L)
              .setStep(1L)
              .setNumPartitions(numPartitions)))
      .build()

    // Apply limit(1) - this corresponds to head(1)
    val limitRelation = proto.Relation
      .newBuilder()
      .setLimit(
        proto.Limit
          .newBuilder()
          .setInput(plan.getRoot)
          .setLimit(1))
      .build()
    val limitPlan = proto.Plan.newBuilder().setRoot(limitRelation).build()

    val sessionId = UUID.randomUUID.toString
    val context = proto.UserContext.newBuilder().setUserId("c1").build()
    val request = proto.ExecutePlanRequest
      .newBuilder()
      .setPlan(limitPlan)
      .setUserContext(context)
      .setSessionId(sessionId)
      .build()

    // Capture job execution metrics
    val numTasks = new AtomicInteger(0)
    val listener = new SparkListener {
      override def onTaskEnd(taskEnd: org.apache.spark.scheduler.SparkListenerTaskEnd): Unit = {
        numTasks.incrementAndGet()
      }
    }
    spark.sparkContext.addSparkListener(listener)

    try {
      val instance = new SparkConnectService(false)
      val responses = mutable.Buffer.empty[proto.ExecutePlanResponse]
      @volatile var done = false
      instance.executePlan(
        request,
        new StreamObserver[proto.ExecutePlanResponse] {
          override def onNext(v: proto.ExecutePlanResponse): Unit = responses += v
          override def onError(t: Throwable): Unit = throw t
          override def onCompleted(): Unit = { done = true }
        })

      // Wait for completion
      Eventually.eventually(timeout(10.seconds)) {
        assert(done)
      }

      // Verify result
      assert(responses.exists(_.hasArrowBatch))

      // Wait for listener bus to process all events
      spark.sparkContext.listenerBus.waitUntilEmpty()

      // Verify optimization:
      // If executeCollect/executeTake is used, it should only scan the first partition (1 task).
      // If execute() is used, it might scan all partitions (100 tasks) for LocalLimit
      // or trigger Shuffle.
      // We expect significantly fewer tasks than numPartitions.
      assert(
        numTasks.get() < numPartitions,
        s"Expected fewer tasks than partitions ($numPartitions), but got ${numTasks.get()}")
      assert(numTasks.get() >= 1)
    } finally {
      spark.sparkContext.removeSparkListener(listener)
    }
  }

  test("SPARK-55887: Use executeCollect for tail to avoid full scan") {
    // Create a range with 100 partitions
    val numPartitions = 100
    val plan = proto.Plan
      .newBuilder()
      .setRoot(
        proto.Relation
          .newBuilder()
          .setRange(
            proto.Range
              .newBuilder()
              .setStart(0L)
              .setEnd(10000L)
              .setStep(1L)
              .setNumPartitions(numPartitions)))
      .build()

    // Apply tail(1)
    val tailRelation = proto.Relation
      .newBuilder()
      .setTail(
        proto.Tail
          .newBuilder()
          .setInput(plan.getRoot)
          .setLimit(1))
      .build()
    val tailPlan = proto.Plan.newBuilder().setRoot(tailRelation).build()

    val sessionId = UUID.randomUUID.toString
    val context = proto.UserContext.newBuilder().setUserId("c1").build()
    val request = proto.ExecutePlanRequest
      .newBuilder()
      .setPlan(tailPlan)
      .setUserContext(context)
      .setSessionId(sessionId)
      .build()

    // Capture job execution metrics
    val numTasks = new AtomicInteger(0)
    val listener = new SparkListener {
      override def onTaskEnd(taskEnd: org.apache.spark.scheduler.SparkListenerTaskEnd): Unit = {
        numTasks.incrementAndGet()
      }
    }
    spark.sparkContext.addSparkListener(listener)

    try {
      val instance = new SparkConnectService(false)
      val responses = mutable.Buffer.empty[proto.ExecutePlanResponse]
      @volatile var done = false
      instance.executePlan(
        request,
        new StreamObserver[proto.ExecutePlanResponse] {
          override def onNext(v: proto.ExecutePlanResponse): Unit = responses += v
          override def onError(t: Throwable): Unit = throw t
          override def onCompleted(): Unit = { done = true }
        })

      // Wait for completion
      Eventually.eventually(timeout(10.seconds)) {
        assert(done)
      }

      // Verify result
      assert(responses.exists(_.hasArrowBatch))

      // Wait for listener bus to process all events
      spark.sparkContext.listenerBus.waitUntilEmpty()

      // Verify optimization:
      // If executeCollect/executeTail is used, it should only scan the last partition (1 task).
      // If execute() is used, it might scan all partitions (100 tasks) or trigger Shuffle.
      // We expect significantly fewer tasks than numPartitions.
      assert(
        numTasks.get() < numPartitions,
        s"Expected fewer tasks than partitions ($numPartitions), but got ${numTasks.get()}")
      assert(numTasks.get() >= 1)
    } finally {
      spark.sparkContext.removeSparkListener(listener)
    }
  }

  private case class AdaptiveRootResult(
      executionName: String,
      numTasks: Int,
      numShuffleStages: Int,
      numBatches: Int,
      values: Seq[Long])

  // Executes `root` applied on top of the query `inputSql` with AQE enabled, and returns the
  // name of the SQL execution, the number of launched tasks and shuffle map stages, the number
  // of Arrow batches sent, and the values of the first (bigint) result column.
  // `inputSql` must contain a shuffle or a subquery, so that the executed plan root is an
  // AdaptiveSparkPlanExec rather than the CollectLimitExec/CollectTailExec itself.
  private def runWithAdaptiveRoot(
      inputSql: String,
      root: proto.Relation => proto.Relation): AdaptiveRootResult = {
    val input = proto.Relation
      .newBuilder()
      .setSql(proto.SQL.newBuilder().setQuery(inputSql))
      .build()
    val plan = proto.Plan.newBuilder().setRoot(root(input)).build()

    val sessionId = UUID.randomUUID.toString
    val context = proto.UserContext.newBuilder().setUserId("c1").build()
    val request = proto.ExecutePlanRequest
      .newBuilder()
      .setPlan(plan)
      .setUserContext(context)
      .setSessionId(sessionId)
      .build()

    val session = SparkConnectService.getOrCreateIsolatedSession("c1", sessionId, None).session
    session.conf.set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, "true")
    // Keep the shuffle partitions as they are, otherwise AQE coalesces them into one.
    session.conf.set(SQLConf.COALESCE_PARTITIONS_ENABLED.key, "false")
    session.conf.set(SQLConf.SHUFFLE_PARTITIONS.key, numShufflePartitions.toString)
    // executeTake starts with this number of partitions.
    session.conf.set(SQLConf.LIMIT_INITIAL_NUM_PARTITIONS.key, "1")

    val executionNames = new java.util.concurrent.CopyOnWriteArrayList[String]()
    val queryListener = new QueryExecutionListener {
      override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit = {
        executionNames.add(funcName)
      }
      override def onFailure(funcName: String, qe: QueryExecution, e: Exception): Unit = {}
    }
    session.listenerManager.register(queryListener)

    val numTasks = new AtomicInteger(0)
    val numShuffleStages = new AtomicInteger(0)
    val rootNodeNames = new java.util.concurrent.CopyOnWriteArrayList[String]()
    val listener = new SparkListener {
      override def onTaskEnd(taskEnd: org.apache.spark.scheduler.SparkListenerTaskEnd): Unit = {
        numTasks.incrementAndGet()
      }
      override def onStageCompleted(
          stageCompleted: org.apache.spark.scheduler.SparkListenerStageCompleted): Unit = {
        if (stageCompleted.stageInfo.shuffleDepId.isDefined) {
          numShuffleStages.incrementAndGet()
        }
      }
      override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
        case e: SparkListenerSQLExecutionStart => rootNodeNames.add(e.sparkPlanInfo.nodeName)
        case _ =>
      }
    }
    spark.sparkContext.addSparkListener(listener)

    try {
      val instance = new SparkConnectService(false)
      val responses = new java.util.concurrent.CopyOnWriteArrayList[proto.ExecutePlanResponse]()
      @volatile var done = false
      instance.executePlan(
        request,
        new StreamObserver[proto.ExecutePlanResponse] {
          override def onNext(v: proto.ExecutePlanResponse): Unit = responses.add(v)
          override def onError(t: Throwable): Unit = throw t
          override def onCompleted(): Unit = { done = true }
        })

      Eventually.eventually(timeout(10.seconds)) {
        assert(done)
      }
      spark.sparkContext.listenerBus.waitUntilEmpty()

      // The test is only meaningful if AQE wrapped the plan.
      assert(rootNodeNames.asScala.toSeq == Seq("AdaptiveSparkPlan"))
      assert(executionNames.size == 1)

      // At least one batch is sent, even for an empty result.
      val batches = responses.asScala.toSeq.filter(_.hasArrowBatch).map(_.getArrowBatch)
      assert(batches.nonEmpty)

      val values = mutable.Buffer.empty[Long]
      val allocator = new RootAllocator()
      try {
        batches.foreach { batch =>
          val reader = new ArrowStreamReader(batch.getData.newInput(), allocator)
          try {
            while (reader.loadNextBatch()) {
              val vector = reader.getVectorSchemaRoot.getVector(0).asInstanceOf[BigIntVector]
              (0 until vector.getValueCount).foreach(i => values += vector.get(i))
            }
          } finally {
            reader.close()
          }
        }
      } finally {
        allocator.close()
      }
      assert(values.size == batches.map(_.getRowCount).sum)
      AdaptiveRootResult(
        executionNames.get(0),
        numTasks.get(),
        numShuffleStages.get(),
        batches.size,
        values.toSeq)
    } finally {
      spark.sparkContext.removeSparkListener(listener)
      session.listenerManager.unregister(queryListener)
    }
  }

  private val numShufflePartitions = 100

  private val repartitionedSql =
    s"SELECT /*+ REPARTITION($numShufflePartitions) */ id FROM range(0, 10000, 1, 10)"

  // The sort is descending, because an ascending one is removed as redundant over a range.
  private val sortedSql = "SELECT id FROM range(0, 1000, 1, 10) ORDER BY id DESC"

  // The query runs as the given SQL execution only if it is collected with executeCollect().
  // With execute(), CollectLimitExec and CollectTailExec add a shuffle to gather all the
  // partitions into a single one, on top of the shuffles of the input query.
  private def assertExecuteCollect(
      result: AdaptiveRootResult,
      executionName: String,
      numInputShuffles: Int): Unit = {
    assert(result.executionName == executionName)
    assert(result.numShuffleStages == numInputShuffles)
  }

  // executeTake reads the partitions in rounds from the first one and executeTail from the last,
  // stopping once they have enough rows, while execute() reads all of them.
  private def assertFewerTasksThanShufflePartitions(result: AdaptiveRootResult): Unit = {
    assert(
      result.numTasks < numShufflePartitions,
      s"Expected fewer tasks than shuffle partitions ($numShufflePartitions), " +
        s"but got ${result.numTasks}")
    assert(result.numTasks >= 1)
  }

  test("SPARK-62612: Use executeCollect for limit under an adaptive plan root") {
    val result = runWithAdaptiveRoot(repartitionedSql, _.limit(1))
    assert(result.values.size == 1)
    assert(result.values.head >= 0 && result.values.head < 10000)
    assertExecuteCollect(result, "collectLimitArrow", numInputShuffles = 1)
    assertFewerTasksThanShufflePartitions(result)
  }

  test("SPARK-62612: Use executeCollect for limit under an adaptive plan root with a subquery") {
    // The subquery makes the plan adaptive, while neither the query nor the subquery shuffles.
    val result = runWithAdaptiveRoot(
      s"SELECT id FROM range(0, 10000, 1, $numShufflePartitions) " +
        "WHERE id >= (SELECT min(id) FROM range(0, 10, 1, 1))",
      _.limit(1))
    assert(result.values == Seq(0L))
    assertExecuteCollect(result, "collectLimitArrow", numInputShuffles = 0)
    assertFewerTasksThanShufflePartitions(result)
  }

  test("SPARK-62612: Use executeCollect for tail under an adaptive plan root") {
    val result = runWithAdaptiveRoot(sortedSql, _.tail(3))
    assert(result.values == Seq(2L, 1L, 0L))
    assertExecuteCollect(result, "collectTailArrow", numInputShuffles = 1)
    assertFewerTasksThanShufflePartitions(result)
  }

  test("SPARK-62612: Use executeCollect for offset under an adaptive plan root") {
    // Offset without limit is planned as CollectLimitExec(limit = -1).
    // All the partitions are read either way, so the number of tasks is not checked.
    val result = runWithAdaptiveRoot(sortedSql, _.offset(990))
    assert(result.values == (9L to 0L by -1))
    assertExecuteCollect(result, "collectLimitArrow", numInputShuffles = 1)
  }

  // AQE turns the final plan into an empty local relation once the shuffle of the input query
  // turns out to be empty, so neither the tasks nor the shuffles differ from execute().
  test(
    "SPARK-62612: Use executeCollect for limit of an empty result under an adaptive plan root") {
    val result = runWithAdaptiveRoot(s"$repartitionedSql WHERE id < 0", _.limit(1))
    assert(result.values.isEmpty)
    assert(result.executionName == "collectLimitArrow")
  }

  test("SPARK-62612: Stream the result of an adaptive plan root without a limit or tail") {
    val result = runWithAdaptiveRoot(repartitionedSql, identity)
    assert(result.values.sorted == (0L until 10000L))
    assert(result.executionName == "collectArrow")
    assert(result.numShuffleStages == 1)
    // Executors convert each shuffle partition into its own Arrow batch.
    assert(result.numBatches == numShufflePartitions)
  }

  test("SPARK-62612: Stream the result when AQE removes the limit under an adaptive plan root") {
    // The planner keeps the limit, as the range has 10000 rows, but the shuffle of the partial
    // aggregate has only 100 rows, so AQE removes the limit at runtime.
    val aggregatedSql = "SELECT id % 10 AS k, count(*) FROM range(0, 10000, 1, 10) GROUP BY k"
    val withoutLimit = runWithAdaptiveRoot(aggregatedSql, identity)
    val withLimit = runWithAdaptiveRoot(aggregatedSql, _.limit(1000))
    assert(withLimit.values.sorted == (0L until 10L))
    assert(withLimit.executionName == "collectLimitArrow")
    assert(withLimit.numShuffleStages == 1)
    // Without the limit, executors convert each non-empty partition into its own Arrow batch,
    // which a collect on the driver would send as a single batch.
    assert(withoutLimit.numBatches > 1)
    assert(withLimit.numBatches == withoutLimit.numBatches)
  }

  Seq[(String, proto.Relation => proto.Relation)](("limit", _.limit(1)), ("tail", _.tail(1)))
    .foreach { case (name, root) =>
      test(s"SPARK-62612: Interrupt the collection of a $name under an adaptive plan root") {
        val sessionId = UUID.randomUUID.toString
        val context = proto.UserContext.newBuilder().setUserId("c1").build()
        val input = proto.Relation
          .newBuilder()
          .setSql(
            proto.SQL
              .newBuilder()
              .setQuery(s"SELECT id AS ${LatchBlockingExec.marker} FROM ($repartitionedSql)"))
          .build()
        val request = proto.ExecutePlanRequest
          .newBuilder()
          .setPlan(proto.Plan.newBuilder().setRoot(root(input)))
          .setUserContext(context)
          .setSessionId(sessionId)
          .build()

        val session =
          SparkConnectService.getOrCreateIsolatedSession("c1", sessionId, None).session
        session.conf.set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, "true")
        // Plans LatchBlockingExec in the final stage, above the shuffle of the input query, so that
        // the thread that collects the result blocks with no job running.
        session.experimental.extraStrategies = Seq(LatchBlockingStrategy)
        LatchBlockingExec.reset()

        val instance = new SparkConnectService(false)
        @volatile var error = Option.empty[Throwable]
        // executePlan sends the responses on the calling thread until the operation ends.
        val client = new Thread {
          override def run(): Unit = instance.executePlan(
            request,
            new StreamObserver[proto.ExecutePlanResponse] {
              override def onNext(v: proto.ExecutePlanResponse): Unit = {}
              override def onError(t: Throwable): Unit = error = Some(t)
              override def onCompleted(): Unit = {}
            })
        }
        try {
          client.start()
          assert(LatchBlockingExec.entered.await(10, TimeUnit.SECONDS))

          instance.interrupt(
            proto.InterruptRequest
              .newBuilder()
              .setSessionId(sessionId)
              .setUserContext(context)
              .setInterruptType(proto.InterruptRequest.InterruptType.INTERRUPT_TYPE_ALL)
              .build(),
            new StreamObserver[proto.InterruptResponse] {
              override def onNext(v: proto.InterruptResponse): Unit = {}
              override def onError(t: Throwable): Unit = {}
              override def onCompleted(): Unit = {}
            })
          Eventually.eventually(timeout(10.seconds)) {
            assert(error.exists(_.getMessage.contains("OPERATION_CANCELED")))
          }
        } finally {
          LatchBlockingExec.release.countDown()
          client.join(10000)
        }

        // The interrupt must reach the thread that collects the result. Otherwise that thread
        // submits the collection job after the operation has been reported as cancelled.
        Eventually.eventually(timeout(10.seconds)) {
          assert(LatchBlockingExec.outcome.get() != null)
        }
        assert(LatchBlockingExec.outcome.get() == "interrupted")
      }
    }

  protected def withCommandTest(sessionId: String)(f: VerifyEvents => Unit): Unit = {
    withView("testview") {
      withTable("testcat.testtable") {
        withSparkConf(
          "spark.sql.catalog.testcat" -> classOf[InMemoryPartitionTableCatalog].getName,
          Connect.CONNECT_EXTENSIONS_COMMAND_CLASSES.key ->
            "org.apache.spark.sql.connect.plugin.ExampleCommandPlugin") {
          withEvents { verifyEvents =>
            val restartedQuery = mock[StreamingQuery]
            when(restartedQuery.id).thenReturn(DEFAULT_UUID)
            when(restartedQuery.runId).thenReturn(DEFAULT_UUID)
            SparkConnectService.streamingSessionManager.registerNewStreamingQuery(
              SparkConnectService.getOrCreateIsolatedSession("c1", sessionId, None),
              restartedQuery,
              Set.empty[String],
              "")
            f(verifyEvents)
          }
        }
      }
    }
  }

  protected def withSparkConf(pairs: (String, String)*)(f: => Unit): Unit = {
    val conf = SparkEnv.get.conf
    pairs.foreach { kv => conf.set(kv._1, kv._2) }
    try f
    finally {
      pairs.foreach { kv => conf.remove(kv._1) }
    }
  }

  protected def withEvents(f: VerifyEvents => Unit): Unit = {
    val verifyEvents = new VerifyEvents(spark.sparkContext)
    spark.sparkContext.addSparkListener(verifyEvents.listener)
    Utils.tryWithSafeFinally({
      f(verifyEvents)
      SparkConnectService.sessionManager.invalidateAllSessions()
      verifyEvents.onSessionClosed()
    }) {
      verifyEvents.waitUntilEmpty()
      spark.sparkContext.removeSparkListener(verifyEvents.listener)
      SparkConnectService.sessionManager.invalidateAllSessions()
      SparkConnectPluginRegistry.reset()
    }
  }

  class VerifyEvents(val sparkContext: SparkContext) {
    val listener: MockSparkListener = new MockSparkListener()
    val listenerBus = sparkContext.listenerBus
    val EVENT_WAIT_TIMEOUT = timeout(10.seconds)
    val LISTENER_BUS_TIMEOUT = 30000
    def executeHolder: ExecuteHolder = {
      // An ExecuteHolder shall be set eventually through MockSparkListener
      Eventually.eventually(EVENT_WAIT_TIMEOUT) {
        assert(
          listener.executeHolder.isDefined,
          s"No events have been posted in $EVENT_WAIT_TIMEOUT")
        listener.executeHolder.get
      }
    }
    def onNext(v: proto.ExecutePlanResponse): Unit = {
      if (v.hasMetrics) {
        assert(executeHolder.eventsManager.status == ExecuteStatus.Finished)
      }
    }
    def onError(throwable: Throwable): Unit = {
      assert(executeHolder.eventsManager.hasCanceled.isEmpty)
      Eventually.eventually(EVENT_WAIT_TIMEOUT) {
        assert(
          executeHolder.eventsManager.hasError.isDefined,
          s"Error has not been recorded in events manager within $EVENT_WAIT_TIMEOUT")
      }
    }
    def onCompleted(producedRowCount: Option[Long] = None): Unit = {
      assert(executeHolder.eventsManager.getProducedRowCount == producedRowCount)
    }
    def assertClosed(): Unit = {
      // The eventsManager is closed asynchronously
      Eventually.eventually(EVENT_WAIT_TIMEOUT) {
        assert(
          executeHolder.eventsManager.status == ExecuteStatus.Closed,
          s"Execution has not been completed in $EVENT_WAIT_TIMEOUT")
      }
    }
    def onCanceled(): Unit = {
      assert(executeHolder.eventsManager.hasCanceled.contains(true))
      assert(executeHolder.eventsManager.hasError.isEmpty)
    }
    def onSessionClosed(): Unit = {
      assert(executeHolder.sessionHolder.eventManager.status == SessionStatus.Closed)
    }
    def onSessionStarted(): Unit = {
      assert(executeHolder.sessionHolder.eventManager.status == SessionStatus.Started)
    }
    def waitUntilEmpty(): Unit = {
      listenerBus.waitUntilEmpty(LISTENER_BUS_TIMEOUT)
    }
  }
  class MockSparkListener() extends SparkListener {
    val semaphoreStarted = new Semaphore(0)
    // Accessed by multiple threads in parallel.
    @volatile var executeHolder = Option.empty[ExecuteHolder]
    override def onOtherEvent(event: SparkListenerEvent): Unit = {
      event match {
        case e: SparkListenerConnectOperationStarted =>
          semaphoreStarted.release()
          val sessionHolder =
            SparkConnectService.getOrCreateIsolatedSession(e.userId, e.sessionId, None)
          val executeKey =
            ExecuteKey(sessionHolder.userId, sessionHolder.sessionId, e.operationId)
          executeHolder = SparkConnectService.executionManager.getExecuteHolder(executeKey)
        case _ =>
      }
    }
  }
}

/**
 * Blocks `doExecute()` until `release` is counted down, and records whether the wait ended by an
 * interrupt. Its RDD is the child's, so it only changes which thread runs it and when.
 */
private case class LatchBlockingExec(child: SparkPlan) extends UnaryExecNode {
  override def output: Seq[Attribute] = child.output

  override protected def doExecute(): RDD[InternalRow] = {
    LatchBlockingExec.entered.countDown()
    try {
      val released = LatchBlockingExec.release.await(1, TimeUnit.MINUTES)
      LatchBlockingExec.outcome.compareAndSet(null, if (released) "released" else "timed out")
    } catch {
      case e: InterruptedException =>
        LatchBlockingExec.outcome.compareAndSet(null, "interrupted")
        throw e
    }
    child.execute()
  }

  override protected def withNewChildInternal(newChild: SparkPlan): LatchBlockingExec =
    copy(child = newChild)
}

private object LatchBlockingExec {
  // The projected column name that LatchBlockingStrategy plans a LatchBlockingExec for.
  val marker = "latch_blocking"

  @volatile var entered = new CountDownLatch(1)
  @volatile var release = new CountDownLatch(1)
  val outcome = new AtomicReference[String]()

  def reset(): Unit = {
    entered = new CountDownLatch(1)
    release = new CountDownLatch(1)
    outcome.set(null)
  }
}

private object LatchBlockingStrategy extends SparkStrategy {
  override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case p @ Project(projectList, child) if p.output.exists(_.name == LatchBlockingExec.marker) =>
      LatchBlockingExec(ProjectExec(projectList, planLater(child))) :: Nil
    case _ => Nil
  }
}
