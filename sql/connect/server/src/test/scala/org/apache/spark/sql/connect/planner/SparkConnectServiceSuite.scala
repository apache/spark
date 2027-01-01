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
import java.util.Collections
import java.util.UUID
import java.util.concurrent.Semaphore
import java.util.concurrent.atomic.AtomicInteger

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
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent}
import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{GenericInternalRow, UnsafeProjection}
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.classic.{Dataset, SparkSession}
import org.apache.spark.sql.connect.SparkConnectTestUtils
import org.apache.spark.sql.connect.client.SparkConnectClient
import org.apache.spark.sql.connect.common.{DataTypeProtoConverter, InvalidPlanInput, ProtoDataTypes}
import org.apache.spark.sql.connect.config.Connect
import org.apache.spark.sql.connect.dsl.MockRemoteSession
import org.apache.spark.sql.connect.dsl.expressions._
import org.apache.spark.sql.connect.dsl.plans._
import org.apache.spark.sql.connect.plugin.SparkConnectPluginRegistry
import org.apache.spark.sql.connect.service.{ExecuteHolder, ExecuteKey, ExecuteStatus, SessionStatus, SparkConnectAnalyzeHandler, SparkConnectService, SparkListenerConnectOperationStarted}
import org.apache.spark.sql.connect.service.SessionHolder
import org.apache.spark.sql.connect.service.SharedSparkConnectSession
import org.apache.spark.sql.connector.catalog.{Identifier, InMemoryCatalog, InMemoryPartitionTableCatalog}
import org.apache.spark.sql.connector.catalog.procedures.{BoundProcedure, ProcedureParameter, UnboundProcedure}
import org.apache.spark.sql.connector.read.{LocalScan, Scan}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.StreamingQuery
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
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

  // A procedure that counts its invocations, so the tests can check how often a CALL runs.
  private val countingCatalog = "count_cat"

  private def countingCallSql: String = s"CALL $countingCatalog.ns.count_calls(7)"

  private def countingSchema: StructType =
    new StructType().add("calls", IntegerType).add("arg", IntegerType)

  private object CountingProcedure extends UnboundProcedure {
    val invocations = new AtomicInteger(0)
    override def name: String = "count_calls"
    override def description: String = "counts its invocations"
    override def bind(inputType: StructType): BoundProcedure = new CountingBoundProcedure
  }

  private class CountingBoundProcedure extends BoundProcedure {
    override def name: String = "count_calls"
    override def description: String = "counts its invocations"
    override def isDeterministic: Boolean = false
    override def parameters: Array[ProcedureParameter] = Array(
      ProcedureParameter.in("arg", DataTypes.IntegerType).build())
    override def call(input: InternalRow): java.util.Iterator[Scan] = {
      val calls = CountingProcedure.invocations.incrementAndGet()
      val result = CountingResult(countingSchema, Array(InternalRow(calls, input.getInt(0))))
      Collections.singleton[Scan](result).iterator()
    }
  }

  private case class CountingResult(readSchema: StructType, rows: Array[InternalRow])
      extends LocalScan

  /** Registers [[CountingProcedure]] in `session` for the duration of `body`. */
  private def withCountingProcedure(session: SparkSession)(body: => Unit): Unit = {
    session.withActive {
      val catalogConf = s"spark.sql.catalog.$countingCatalog"
      CountingProcedure.invocations.set(0)
      session.conf.set(catalogConf, classOf[InMemoryCatalog].getName)
      session.sessionState.catalogManager
        .catalog(countingCatalog)
        .asInstanceOf[InMemoryCatalog]
        .createProcedure(Identifier.of(Array("ns"), "count_calls"), CountingProcedure)
      try {
        body
      } finally {
        session.sessionState.catalogManager.reset()
        session.conf.unset(catalogConf)
      }
    }
  }

  private def sqlRelation(query: String): proto.Relation =
    proto.Relation
      .newBuilder()
      .setCommon(proto.RelationCommon.newBuilder().setPlanId(1))
      .setSql(proto.SQL.newBuilder().setQuery(query).build())
      .build()

  private def analyzeSchema(
      relation: proto.Relation,
      holder: SessionHolder = sparkSessionHolder): StructType = {
    val request = proto.AnalyzePlanRequest
      .newBuilder()
      .setSchema(
        proto.AnalyzePlanRequest.Schema
          .newBuilder()
          .setPlan(proto.Plan.newBuilder().setRoot(relation).build())
          .build())
      .build()
    val response = new SparkConnectAnalyzeHandler(null).process(request, holder)
    DataTypeProtoConverter
      .toCatalystType(response.getSchema.getSchema)
      .asInstanceOf[StructType]
  }

  private def fieldsOf(schema: StructType): Seq[(String, DataType)] =
    schema.map(field => field.name -> field.dataType)

  test("SCHEMA analyze of a direct CALL runs the procedure once and returns its schema") {
    withCountingProcedure(spark) {
      Seq(countingCallSql, s"EXECUTE IMMEDIATE '$countingCallSql'").foreach { query =>
        CountingProcedure.invocations.set(0)
        val schema = analyzeSchema(sqlRelation(query))
        assert(CountingProcedure.invocations.get() == 1)
        assert(schema == countingSchema)
      }
    }
  }

  test("EXPLAIN analyze of a direct CALL does not run the procedure") {
    withCountingProcedure(spark) {
      Seq(countingCallSql, s"EXECUTE IMMEDIATE '$countingCallSql'").foreach { query =>
        val request = proto.AnalyzePlanRequest
          .newBuilder()
          .setExplain(
            proto.AnalyzePlanRequest.Explain
              .newBuilder()
              .setPlan(proto.Plan.newBuilder().setRoot(sqlRelation(query)).build())
              .setExplainMode(proto.AnalyzePlanRequest.Explain.ExplainMode.EXPLAIN_MODE_EXTENDED)
              .build())
          .build()
        val response = new SparkConnectAnalyzeHandler(null).process(request, sparkSessionHolder)
        assert(CountingProcedure.invocations.get() == 0)
        assert(response.getExplain.getExplainString.contains("Call"))
      }
    }
  }

  test("a SQL stored procedure runs once for a CALL and not for EXPLAIN") {
    val enabled = Seq(SQLConf.SQL_STORED_PROCEDURE_ENABLED.key, SQLConf.SQL_SCRIPTING_ENABLED.key)
    enabled.foreach(spark.conf.set(_, "true"))
    try {
      spark.sql("CREATE TABLE sql_proc_calls(x INT) USING parquet")
      spark.sql(
        "CREATE PROCEDURE sql_proc_connect(x INT) " +
          "BEGIN INSERT INTO sql_proc_calls VALUES (x); SELECT x AS arg; END")
      val call = "CALL sql_proc_connect(7)"
      // EXPLAIN plans the CALL and does not run it.
      val explain = proto.AnalyzePlanRequest
        .newBuilder()
        .setExplain(
          proto.AnalyzePlanRequest.Explain
            .newBuilder()
            .setPlan(proto.Plan.newBuilder().setRoot(sqlRelation(call)).build())
            .setExplainMode(proto.AnalyzePlanRequest.Explain.ExplainMode.EXPLAIN_MODE_EXTENDED)
            .build())
        .build()
      new SparkConnectAnalyzeHandler(null).process(explain, sparkSessionHolder)
      assert(spark.table("sql_proc_calls").count() == 0)
      // The schema of a CALL is known only after the procedure ran, once.
      val schema = analyzeSchema(sqlRelation(call))
      assert(fieldsOf(schema) == Seq("arg" -> IntegerType))
      assert(spark.table("sql_proc_calls").count() == 1)
    } finally {
      spark.sql("DROP PROCEDURE IF EXISTS sql_proc_connect")
      spark.sql("DROP TABLE IF EXISTS sql_proc_calls")
      enabled.foreach(spark.conf.unset)
    }
  }

  test("EXPLAIN does not execute CALL in SQL with references") {
    withCountingProcedure(spark) {
      def withReference(root: String, input: proto.Relation): proto.Relation = {
        val reference = proto.Relation
          .newBuilder()
          .setSubqueryAlias(proto.SubqueryAlias.newBuilder().setAlias("source").setInput(input))
        proto.Relation
          .newBuilder()
          .setWithRelations(
            proto.WithRelations.newBuilder().setRoot(sqlRelation(root)).addReferences(reference))
          .build()
      }
      val nestedCall = proto.Relation
        .newBuilder()
        .setLimit(proto.Limit.newBuilder().setLimit(1).setInput(sqlRelation(countingCallSql)))
        .build()
      Seq(
        withReference(countingCallSql, sqlRelation("SELECT 1")),
        withReference(s"EXECUTE IMMEDIATE '$countingCallSql'", sqlRelation("SELECT 1")),
        withReference("SELECT * FROM source", sqlRelation(countingCallSql)),
        withReference("SELECT * FROM source", nestedCall)).foreach { relation =>
        val request = proto.AnalyzePlanRequest
          .newBuilder()
          .setExplain(
            proto.AnalyzePlanRequest.Explain
              .newBuilder()
              .setPlan(proto.Plan.newBuilder().setRoot(relation))
              .setExplainMode(proto.AnalyzePlanRequest.Explain.ExplainMode.EXPLAIN_MODE_EXTENDED))
          .build()
        new SparkConnectAnalyzeHandler(null).process(request, sparkSessionHolder)
        assert(CountingProcedure.invocations.get() == 0)
      }
    }
  }

  test("EXPLAIN EXECUTE IMMEDIATE resolves references for a non-CALL query") {
    withTempView("source") {
      val relation = withSqlReference(
        sqlRelation("EXECUTE IMMEDIATE 'SELECT n FROM source'"),
        sqlRelation("SELECT 42 AS n"))
      val request = proto.AnalyzePlanRequest
        .newBuilder()
        .setExplain(
          proto.AnalyzePlanRequest.Explain
            .newBuilder()
            .setPlan(proto.Plan.newBuilder().setRoot(relation))
            .setExplainMode(proto.AnalyzePlanRequest.Explain.ExplainMode.EXPLAIN_MODE_EXTENDED))
        .build()
      val response = new SparkConnectAnalyzeHandler(null).process(request, sparkSessionHolder)
      assert(response.getExplain.getExplainString.contains("== Physical Plan =="))
      assert(response.getExplain.getExplainString.contains("n#"))
    }
  }

  test("EXPLAIN preserves SQL with references execution for non-CALL commands") {
    withTable("explain_result") {
      withTempView("source") {
        val reference = proto.Relation
          .newBuilder()
          .setSubqueryAlias(
            proto.SubqueryAlias
              .newBuilder()
              .setAlias("source")
              .setInput(sqlRelation("SELECT 42 AS n")))
        val relation = proto.Relation
          .newBuilder()
          .setCommon(proto.RelationCommon.newBuilder().setPlanId(8217))
          .setWithRelations(
            proto.WithRelations
              .newBuilder()
              .setRoot(
                sqlRelation("CREATE TABLE explain_result USING parquet AS SELECT * FROM source"))
              .addReferences(reference))
          .build()
        val request = proto.AnalyzePlanRequest
          .newBuilder()
          .setExplain(
            proto.AnalyzePlanRequest.Explain
              .newBuilder()
              .setPlan(proto.Plan.newBuilder().setRoot(relation))
              .setExplainMode(proto.AnalyzePlanRequest.Explain.ExplainMode.EXPLAIN_MODE_EXTENDED))
          .build()
        val holder = sparkSessionHolder
        withSQLConf(Connect.CONNECT_SESSION_PLAN_CACHE_ENABLED.key -> "true") {
          new SparkConnectAnalyzeHandler(null).process(request, holder)
          holder.usePlanCache(relation, cachePlan = false) { _ =>
            fail("EXPLAIN should retain the non-CALL plan in the session cache")
          }
        }
        assert(spark.table("explain_result").collect().map(_.getInt(0)).toSeq == Seq(42))
      }
    }
  }

  test("EXPLAIN uses the normal SQL path for a non-CALL root with a CALL reference") {
    withCountingProcedure(spark) {
      withTempView("explain_call_ref", "source") {
        val reference = proto.Relation
          .newBuilder()
          .setSubqueryAlias(
            proto.SubqueryAlias
              .newBuilder()
              .setAlias("source")
              .setInput(sqlRelation(countingCallSql)))
        val relation = proto.Relation
          .newBuilder()
          .setWithRelations(
            proto.WithRelations
              .newBuilder()
              .setRoot(
                sqlRelation("CREATE OR REPLACE TEMP VIEW explain_call_ref AS SELECT 42 AS n"))
              .addReferences(reference))
          .build()
        val request = proto.AnalyzePlanRequest
          .newBuilder()
          .setExplain(
            proto.AnalyzePlanRequest.Explain
              .newBuilder()
              .setPlan(proto.Plan.newBuilder().setRoot(relation))
              .setExplainMode(proto.AnalyzePlanRequest.Explain.ExplainMode.EXPLAIN_MODE_EXTENDED))
          .build()
        new SparkConnectAnalyzeHandler(null).process(request, sparkSessionHolder)
        // EXPLAIN runs the command with its references, as their execution would.
        assert(CountingProcedure.invocations.get() == 1)
        assert(spark.table("explain_call_ref").collect().map(_.getInt(0)).toSeq == Seq(42))
      }
    }
  }

  test("persist rejects unexecuted SQL CALL relations without invoking the procedure") {
    withCountingProcedure(spark) {
      val handler = new SparkConnectAnalyzeHandler(null)
      val holder = sparkSessionHolder
      val reference = proto.Relation
        .newBuilder()
        .setSubqueryAlias(
          proto.SubqueryAlias.newBuilder().setAlias("source").setInput(sqlRelation("SELECT 1")))
      val parameterized = proto.Relation
        .newBuilder()
        .setSql(
          proto.SQL
            .newBuilder()
            .setQuery("EXECUTE IMMEDIATE :stmt")
            .putArgs(
              "stmt",
              proto.Expression.Literal.newBuilder().setString(countingCallSql).build()))
        .build()
      val roots = Seq(
        sqlRelation(countingCallSql),
        sqlRelation(s"EXECUTE IMMEDIATE '$countingCallSql'"),
        parameterized)
      Seq("true", "false").foreach { cacheEnabled =>
        withSQLConf(Connect.CONNECT_SESSION_PLAN_CACHE_ENABLED.key -> cacheEnabled) {
          roots.foreach { root =>
            val withRefs = proto.Relation
              .newBuilder()
              .setWithRelations(
                proto.WithRelations.newBuilder().setRoot(root).addReferences(reference))
              .build()
            Seq(root, withRefs).foreach { relation =>
              val request = proto.AnalyzePlanRequest
                .newBuilder()
                .setPersist(proto.AnalyzePlanRequest.Persist.newBuilder().setRelation(relation))
                .build()
              val cacheSize = spark.sharedState.cacheManager.numCachedEntries
              val error = intercept[AnalysisException] { handler.process(request, holder) }
              checkError(
                exception = error,
                condition = "UNSUPPORTED_FEATURE.PERSIST_UNEXECUTED_CALL",
                sqlState = "0A000",
                parameters = Map.empty)
              assert(
                error.getMessage.contains(
                  "Cannot persist an unexecuted CALL. Execute the CALL first, then persist the " +
                    "returned DataFrame."))
              assert(CountingProcedure.invocations.get() == 0)
              assert(spark.sharedState.cacheManager.numCachedEntries == cacheSize)
            }
          }
        }
      }
    }
  }

  private def limitOf(input: proto.Relation): proto.Relation =
    proto.Relation
      .newBuilder()
      .setLimit(proto.Limit.newBuilder().setLimit(1).setInput(input))
      .build()

  /** A SQL-with-references relation: `root` reads `input` through the name `source`. */
  private def withSqlReference(root: proto.Relation, input: proto.Relation): proto.Relation = {
    val reference = proto.Relation
      .newBuilder()
      .setSubqueryAlias(proto.SubqueryAlias.newBuilder().setAlias("source").setInput(input))
    proto.Relation
      .newBuilder()
      .setWithRelations(proto.WithRelations.newBuilder().setRoot(root).addReferences(reference))
      .build()
  }

  private def persistRequest(relation: proto.Relation): proto.AnalyzePlanRequest =
    proto.AnalyzePlanRequest
      .newBuilder()
      .setPersist(proto.AnalyzePlanRequest.Persist.newBuilder().setRelation(relation))
      .build()

  private def unpersistRequest(relation: proto.Relation): proto.AnalyzePlanRequest =
    proto.AnalyzePlanRequest
      .newBuilder()
      .setUnpersist(
        proto.AnalyzePlanRequest.Unpersist.newBuilder().setRelation(relation).setBlocking(true))
      .build()

  test("persist rejects a nested CALL, including through references, without invoking it") {
    withCountingProcedure(spark) {
      val handler = new SparkConnectAnalyzeHandler(null)
      val holder = sparkSessionHolder
      val calls = Seq(
        countingCallSql,
        s"EXECUTE IMMEDIATE '$countingCallSql'",
        s"EXECUTE IMMEDIATE 'EXECUTE IMMEDIATE ''$countingCallSql'''",
        // The statement text is computed, so it is found by analyzing the statement.
        "EXECUTE IMMEDIATE concat('CALL count_cat.ns.', 'count_calls(7)')")
      val select = sqlRelation("SELECT * FROM source")
      val one = sqlRelation("SELECT 1")
      val relations = calls.flatMap { call =>
        val callRelation = sqlRelation(call)
        Seq(
          // A CALL under another relation.
          limitOf(callRelation),
          // A CALL as a reference, which transforming the relation would run.
          withSqlReference(select, callRelation),
          withSqlReference(select, limitOf(callRelation)))
      }
      Seq("true", "false").foreach { cacheEnabled =>
        withSQLConf(Connect.CONNECT_SESSION_PLAN_CACHE_ENABLED.key -> cacheEnabled) {
          relations.foreach { relation =>
            val cacheSize = spark.sharedState.cacheManager.numCachedEntries
            checkError(
              exception = intercept[AnalysisException] {
                handler.process(persistRequest(relation), holder)
              },
              condition = "UNSUPPORTED_FEATURE.PERSIST_UNEXECUTED_CALL",
              sqlState = "0A000",
              parameters = Map.empty)
            assert(CountingProcedure.invocations.get() == 0)
            assert(spark.sharedState.cacheManager.numCachedEntries == cacheSize)
          }
        }
      }
      // A CALL that reads a reference in a subquery argument fails analysis before it would run.
      Seq(
        "EXECUTE IMMEDIATE 'CALL count_cat.ns.count_calls((SELECT n FROM source))'",
        "EXECUTE IMMEDIATE concat('CALL count_cat.ns.count_calls', '((SELECT n FROM source))')")
        .foreach { call =>
          val relation = withSqlReference(sqlRelation(call), sqlRelation("SELECT 7 AS n"))
          val cacheSize = spark.sharedState.cacheManager.numCachedEntries
          val e = intercept[AnalysisException](handler.process(persistRequest(relation), holder))
          assert(e.getCondition == "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.SUBQUERY_IN_CALL")
          assert(spark.sharedState.cacheManager.numCachedEntries == cacheSize)
        }
      // A relation with references whose root is not SQL is invalid input, so it fails before
      // it is analyzed, and the CALL in its reference does not run.
      calls.foreach { call =>
        val invalid = proto.Relation
          .newBuilder()
          .setWithRelations(
            proto.WithRelations
              .newBuilder()
              .setRoot(limitOf(one))
              .addReferences(limitOf(sqlRelation(call))))
          .build()
        intercept[InvalidPlanInput](handler.process(persistRequest(invalid), holder))
      }
      assert(CountingProcedure.invocations.get() == 0)
    }
  }

  test("persist fails with the error of invalid dynamic SQL without invoking a CALL") {
    withCountingProcedure(spark) {
      val handler = new SparkConnectAnalyzeHandler(null)
      Seq(
        "EXECUTE IMMEDIATE concat('CALL ', missing_sql)",
        "EXECUTE IMMEDIATE CAST(NULL AS STRING)",
        "EXECUTE IMMEDIATE concat('SELECT ', CAST(rand() AS STRING))").foreach { query =>
        val relation = withSqlReference(sqlRelation(query), sqlRelation("SELECT 42 AS n"))
        val cacheSize = spark.sharedState.cacheManager.numCachedEntries
        val e = intercept[AnalysisException] {
          handler.process(persistRequest(relation), sparkSessionHolder)
        }
        // The statement is analyzed as it would run, so it fails with its own error.
        assert(e.getCondition != "UNSUPPORTED_FEATURE.PERSIST_UNEXECUTED_CALL", e.getMessage)
        assert(CountingProcedure.invocations.get() == 0)
        assert(spark.sharedState.cacheManager.numCachedEntries == cacheSize)
      }
    }
  }

  test("persist classifies mutable EXECUTE IMMEDIATE text by the statement it runs") {
    withCountingProcedure(spark) {
      withSessionVariable("persist_stmt") {
        spark.sql("DECLARE VARIABLE persist_stmt = 'SELECT 1'")
        val handler = new SparkConnectAnalyzeHandler(null)
        val holder = sparkSessionHolder
        val reference = sqlRelation("SELECT 42 AS n")
        Seq("SELECT n FROM source", countingCallSql).foreach { query =>
          spark.sql(s"SET VAR persist_stmt = '$query'")
          Seq("persist_stmt", "concat(persist_stmt, ' ')").foreach { text =>
            val relation = withSqlReference(sqlRelation(s"EXECUTE IMMEDIATE $text"), reference)
            val cacheSize = spark.sharedState.cacheManager.numCachedEntries
            if (query == countingCallSql) {
              checkError(
                exception = intercept[AnalysisException] {
                  handler.process(persistRequest(relation), holder)
                },
                condition = "UNSUPPORTED_FEATURE.PERSIST_UNEXECUTED_CALL",
                sqlState = "0A000",
                parameters = Map.empty)
            } else {
              // The statement that the variable holds when PERSIST runs is a query, so it is
              // persisted. The plan is analyzed once, so a later change cannot affect what is
              // cached.
              try {
                handler.process(persistRequest(relation), holder)
                assert(spark.sharedState.cacheManager.numCachedEntries == cacheSize + 1)
              } finally {
                handler.process(unpersistRequest(relation), holder)
              }
            }
            assert(CountingProcedure.invocations.get() == 0)
            assert(spark.sharedState.cacheManager.numCachedEntries == cacheSize)
          }
        }
      }
    }
  }

  test("persist still accepts nested SQL and references of SQL and dynamic SQL queries") {
    val handler = new SparkConnectAnalyzeHandler(null)
    val holder = sparkSessionHolder
    val query = sqlRelation("SELECT 42 AS n")
    val dynamicQuery = sqlRelation("EXECUTE IMMEDIATE 'SELECT 42 AS n'")
    val select = sqlRelation("SELECT n FROM source")
    withSQLConf(Connect.CONNECT_SESSION_PLAN_CACHE_ENABLED.key -> "true") {
      Seq(
        limitOf(query),
        limitOf(dynamicQuery),
        withSqlReference(sqlRelation("EXECUTE IMMEDIATE 'SELECT n FROM source'"), query),
        withSqlReference(
          sqlRelation("EXECUTE IMMEDIATE concat('SELECT n FROM ', 'source')"),
          query),
        withSqlReference(select, dynamicQuery),
        withSqlReference(select, limitOf(query)),
        withSqlReference(select, limitOf(dynamicQuery))).foreach { relation =>
        val cacheSize = spark.sharedState.cacheManager.numCachedEntries
        try {
          handler.process(persistRequest(relation), holder)
          assert(spark.sharedState.cacheManager.numCachedEntries == cacheSize + 1)
          val plan = new SparkConnectPlanner(holder).transformRelation(relation, cachePlan = true)
          assert(Dataset.ofRows(spark, plan).collect().toSeq == Seq(Row(42)))
        } finally {
          handler.process(unpersistRequest(relation), holder)
        }
        assert(spark.sharedState.cacheManager.numCachedEntries == cacheSize)
      }
    }
  }

  test("persist still accepts SQL queries and EXECUTE IMMEDIATE queries") {
    val handler = new SparkConnectAnalyzeHandler(null)
    val holder = sparkSessionHolder
    withSQLConf(Connect.CONNECT_SESSION_PLAN_CACHE_ENABLED.key -> "false") {
      Seq("SELECT 42 AS n", "EXECUTE IMMEDIATE 'SELECT 42 AS n'").foreach { query =>
        val relation = sqlRelation(query)
        val persist = proto.AnalyzePlanRequest
          .newBuilder()
          .setPersist(proto.AnalyzePlanRequest.Persist.newBuilder().setRelation(relation))
          .build()
        val unpersist = proto.AnalyzePlanRequest
          .newBuilder()
          .setUnpersist(
            proto.AnalyzePlanRequest.Unpersist
              .newBuilder()
              .setRelation(relation)
              .setBlocking(true))
          .build()
        val cacheSize = spark.sharedState.cacheManager.numCachedEntries
        try {
          handler.process(persist, holder)
          assert(spark.sharedState.cacheManager.numCachedEntries == cacheSize + 1)
          val plan = new SparkConnectPlanner(holder).transformRelation(relation)
          assert(Dataset.ofRows(spark, plan).collect().toSeq == Seq(Row(42)))
        } finally {
          handler.process(unpersist, holder)
        }
        assert(spark.sharedState.cacheManager.numCachedEntries == cacheSize)
      }
    }
  }

  test("persist classifies EXECUTE IMMEDIATE of a session variable by the plan it caches") {
    withCountingProcedure(spark) {
      withSessionVariable("persist_query") {
        spark.sql("DECLARE VARIABLE persist_query = 'SELECT 42 AS n'")
        val handler = new SparkConnectAnalyzeHandler(null)
        val holder = sparkSessionHolder
        val relation = sqlRelation("EXECUTE IMMEDIATE persist_query")
        val cacheSize = spark.sharedState.cacheManager.numCachedEntries
        try {
          // The variable holds a query, so the analyzed plan that is cached has no CALL.
          handler.process(persistRequest(relation), holder)
          assert(spark.sharedState.cacheManager.numCachedEntries == cacheSize + 1)
          val plan = new SparkConnectPlanner(holder).transformRelation(relation)
          assert(Dataset.ofRows(spark, plan).collect().toSeq == Seq(Row(42)))
        } finally {
          handler.process(unpersistRequest(relation), holder)
        }
        assert(spark.sharedState.cacheManager.numCachedEntries == cacheSize)
        // With a CALL in the variable, the analyzed plan has a staged CALL, which is rejected.
        spark.sql(s"SET VAR persist_query = '$countingCallSql'")
        Seq(relation, limitOf(relation)).foreach { persisted =>
          checkError(
            exception = intercept[AnalysisException] {
              handler.process(persistRequest(persisted), holder)
            },
            condition = "UNSUPPORTED_FEATURE.PERSIST_UNEXECUTED_CALL",
            sqlState = "0A000",
            parameters = Map.empty)
        }
        assert(spark.sharedState.cacheManager.numCachedEntries == cacheSize)
        assert(CountingProcedure.invocations.get() == 0)
      }
    }
  }

  test("persist rejects a CALL under a relation transform that builds a DataFrame") {
    withCountingProcedure(spark) {
      withSessionVariable("persist_call") {
        spark.sql(s"DECLARE VARIABLE persist_call = '$countingCallSql'")
        val handler = new SparkConnectAnalyzeHandler(null)
        val holder = sparkSessionHolder
        def drop(input: proto.Relation): proto.Relation = proto.Relation
          .newBuilder()
          .setDrop(proto.Drop.newBuilder().setInput(input).addColumnNames("arg"))
          .build()
        def fillNa(input: proto.Relation): proto.Relation = proto.Relation
          .newBuilder()
          .setFillNa(
            proto.NAFill
              .newBuilder()
              .setInput(input)
              .addValues(proto.Expression.Literal.newBuilder().setLong(0)))
          .build()
        def describe(input: proto.Relation): proto.Relation = proto.Relation
          .newBuilder()
          .setDescribe(proto.StatDescribe.newBuilder().setInput(input))
          .build()
        for {
          call <- Seq(countingCallSql, "EXECUTE IMMEDIATE persist_call")
          wrap <- Seq[proto.Relation => proto.Relation](drop, fillNa, describe)
        } {
          val relation = wrap(sqlRelation(call))
          val cacheSize = spark.sharedState.cacheManager.numCachedEntries
          checkError(
            exception = intercept[AnalysisException] {
              handler.process(persistRequest(relation), holder)
            },
            condition = "UNSUPPORTED_FEATURE.PERSIST_UNEXECUTED_CALL",
            sqlState = "0A000",
            parameters = Map.empty)
          assert(spark.sharedState.cacheManager.numCachedEntries == cacheSize)
        }
        assert(CountingProcedure.invocations.get() == 0)
      }
    }
  }

  test("a CALL under a relation transform that builds a DataFrame fails with NESTED_CALL") {
    withCountingProcedure(spark) {
      withSessionVariable("nested_call") {
        spark.sql(s"DECLARE VARIABLE nested_call = '$countingCallSql'")
        def drop(input: proto.Relation): proto.Relation = proto.Relation
          .newBuilder()
          .setDrop(proto.Drop.newBuilder().setInput(input).addColumnNames("arg"))
          .build()
        def fillNa(input: proto.Relation): proto.Relation = proto.Relation
          .newBuilder()
          .setFillNa(
            proto.NAFill
              .newBuilder()
              .setInput(input)
              .addValues(proto.Expression.Literal.newBuilder().setLong(0)))
          .build()
        def describe(input: proto.Relation): proto.Relation = proto.Relation
          .newBuilder()
          .setDescribe(proto.StatDescribe.newBuilder().setInput(input))
          .build()
        for {
          call <- Seq(countingCallSql, "EXECUTE IMMEDIATE nested_call")
          wrap <- Seq[proto.Relation => proto.Relation](drop, fillNa, describe)
        } {
          val relation = wrap(sqlRelation(call))
          // The transform builds a DataFrame of the CALL to compute its plan, for SCHEMA too.
          Seq(
            () => analyzeSchema(relation),
            () => {
              val plan = new SparkConnectPlanner(sparkSessionHolder).transformRelation(relation)
              Dataset.ofRows(spark, plan).collect()
            }).foreach { run =>
            val e = intercept[AnalysisException](run())
            assert(e.getCondition == "UNSUPPORTED_FEATURE.NESTED_CALL", e.getMessage)
          }
        }
        assert(CountingProcedure.invocations.get() == 0)
      }
    }
  }

  test("persist rejects a parameterized dynamic CALL with either parameter binding") {
    withCountingProcedure(spark) {
      val handler = new SparkConnectAnalyzeHandler(null)
      val holder = sparkSessionHolder
      Seq("true", "false").foreach { constantsOnly =>
        withSQLConf(SQLConf.LEGACY_PARAMETER_SUBSTITUTION_CONSTANTS_ONLY.key -> constantsOnly) {
          val call = withSqlReference(
            sqlRelation(s"EXECUTE IMMEDIATE 'CALL $countingCatalog.ns.count_calls(?)' USING 7"),
            sqlRelation("SELECT 1"))
          val cacheSize = spark.sharedState.cacheManager.numCachedEntries
          checkError(
            exception = intercept[AnalysisException] {
              handler.process(persistRequest(call), holder)
            },
            condition = "UNSUPPORTED_FEATURE.PERSIST_UNEXECUTED_CALL",
            sqlState = "0A000",
            parameters = Map.empty)
          assert(spark.sharedState.cacheManager.numCachedEntries == cacheSize)
          val query = withSqlReference(
            sqlRelation("EXECUTE IMMEDIATE 'SELECT ? AS n' USING 7"),
            sqlRelation("SELECT 1"))
          try {
            handler.process(persistRequest(query), holder)
            assert(spark.sharedState.cacheManager.numCachedEntries == cacheSize + 1)
          } finally {
            handler.process(unpersistRequest(query), holder)
          }
        }
      }
      assert(CountingProcedure.invocations.get() == 0)
    }
  }

  test("EXPLAIN of a SQL script does not run a CALL in it") {
    withCountingProcedure(spark) {
      val handler = new SparkConnectAnalyzeHandler(null)
      Seq("false", "true").foreach { legacy =>
        withSQLConf(SQLConf.LEGACY_RUN_CALL_DURING_ANALYSIS.key -> legacy) {
          Seq(
            s"BEGIN $countingCallSql; END",
            s"BEGIN DECLARE EXIT HANDLER FOR SQLEXCEPTION BEGIN $countingCallSql; END; " +
              s"$countingCallSql; END").foreach { script =>
            handler.process(explainRequest(sqlRelation(script)), sparkSessionHolder)
          }
        }
      }
      assert(CountingProcedure.invocations.get() == 0)
    }
  }

  test(
    "EXPLAIN of a SQL script keeps its branches and exception handlers when it stages a CALL") {
    withCountingProcedure(spark) {
      val handler = new SparkConnectAnalyzeHandler(null)
      Seq("false", "true").foreach { legacy =>
        withSQLConf(SQLConf.LEGACY_RUN_CALL_DURING_ANALYSIS.key -> legacy) {
          Seq(
            // The CALL in the ELSE body is staged, and the THEN body must still not run.
            s"BEGIN IF FALSE THEN SELECT raise_error('wrong branch'); " +
              s"ELSE $countingCallSql; END IF; END",
            s"BEGIN CASE WHEN FALSE THEN SELECT raise_error('wrong branch'); " +
              s"ELSE $countingCallSql; END CASE; END",
            s"BEGIN CASE 1 WHEN 2 THEN SELECT raise_error('wrong branch'); " +
              s"ELSE $countingCallSql; END CASE; END",
            // The CALL in the body is staged, and the handler must still handle the error.
            "BEGIN DECLARE EXIT HANDLER FOR SQLEXCEPTION BEGIN SELECT 1; END; " +
              s"$countingCallSql; SELECT raise_error('handled'); END").foreach { script =>
            handler.process(explainRequest(sqlRelation(script)), sparkSessionHolder)
          }
        }
      }
      assert(CountingProcedure.invocations.get() == 0)
    }
  }

  test("persist still accepts SQL with references, including dynamic SQL") {
    val handler = new SparkConnectAnalyzeHandler(null)
    val holder = sparkSessionHolder
    val reference = proto.Relation
      .newBuilder()
      .setSubqueryAlias(
        proto.SubqueryAlias
          .newBuilder()
          .setAlias("source")
          .setInput(sqlRelation("SELECT 42 AS n")))
    withSQLConf(Connect.CONNECT_SESSION_PLAN_CACHE_ENABLED.key -> "true") {
      Seq("SELECT n FROM source", "EXECUTE IMMEDIATE 'SELECT n FROM source'")
        .foreach { query =>
          val relation = proto.Relation
            .newBuilder()
            .setWithRelations(
              proto.WithRelations
                .newBuilder()
                .setRoot(sqlRelation(query))
                .addReferences(reference))
            .build()
          val persist = proto.AnalyzePlanRequest
            .newBuilder()
            .setPersist(proto.AnalyzePlanRequest.Persist.newBuilder().setRelation(relation))
            .build()
          val unpersist = proto.AnalyzePlanRequest
            .newBuilder()
            .setUnpersist(
              proto.AnalyzePlanRequest.Unpersist
                .newBuilder()
                .setRelation(relation)
                .setBlocking(true))
            .build()
          val cacheSize = spark.sharedState.cacheManager.numCachedEntries
          try {
            handler.process(persist, holder)
            assert(spark.sharedState.cacheManager.numCachedEntries == cacheSize + 1)
            val plan =
              new SparkConnectPlanner(holder).transformRelation(relation, cachePlan = true)
            assert(Dataset.ofRows(spark, plan).collect().toSeq == Seq(Row(42)))
          } finally {
            handler.process(unpersist, holder)
          }
          assert(spark.sharedState.cacheManager.numCachedEntries == cacheSize)
        }
    }
  }

  test("spark.sql CALL runs the procedure once and returns an executed local relation") {
    withCountingProcedure(spark) {
      val sessionHolder = sparkSessionHolder
      val command = proto.Command
        .newBuilder()
        .setSqlCommand(proto.SqlCommand.newBuilder().setSql(countingCallSql).build())
        .build()
      val executeHolder = SparkConnectTestUtils.createDummyExecuteHolder(sessionHolder, command)
      val responses = mutable.Buffer.empty[proto.ExecutePlanResponse]
      new SparkConnectPlanner(executeHolder).process(
        command,
        new StreamObserver[proto.ExecutePlanResponse] {
          override def onNext(v: proto.ExecutePlanResponse): Unit = responses += v
          override def onError(t: Throwable): Unit = throw t
          override def onCompleted(): Unit = {}
        })
      assert(CountingProcedure.invocations.get() == 1)

      val sqlResult = responses.find(_.hasSqlCommandResult).get.getSqlCommandResult
      assert(sqlResult.getIsCommand)
      assert(sqlResult.getRelation.hasLocalRelation)
      // The CALL has already run, so analyzing the returned relation must not run it again.
      val relation = sqlResult.getRelation
      assert(fieldsOf(analyzeSchema(relation)) == fieldsOf(countingSchema))
      assert(CountingProcedure.invocations.get() == 1)

      val handler = new SparkConnectAnalyzeHandler(null)
      val persist = proto.AnalyzePlanRequest
        .newBuilder()
        .setPersist(proto.AnalyzePlanRequest.Persist.newBuilder().setRelation(relation))
        .build()
      val unpersist = proto.AnalyzePlanRequest
        .newBuilder()
        .setUnpersist(
          proto.AnalyzePlanRequest.Unpersist.newBuilder().setRelation(relation).setBlocking(true))
        .build()
      val cacheSize = spark.sharedState.cacheManager.numCachedEntries
      try {
        handler.process(persist, sessionHolder)
        assert(spark.sharedState.cacheManager.numCachedEntries == cacheSize + 1)
        val plan = new SparkConnectPlanner(sessionHolder).transformRelation(relation)
        val result = Dataset.ofRows(spark, plan)
        assert(result.collect().toSeq == Seq(Row(1, 7)))
        assert(result.collect().toSeq == Seq(Row(1, 7)))
        assert(CountingProcedure.invocations.get() == 1)
      } finally {
        handler.process(unpersist, sessionHolder)
      }
      assert(spark.sharedState.cacheManager.numCachedEntries == cacheSize)
    }
  }

  test("ExecutePlanRequest of a direct CALL runs the procedure once") {
    val sessionId = UUID.randomUUID().toString()
    val session = SparkConnectService.getOrCreateIsolatedSession("c1", sessionId, None).session
    withCountingProcedure(session) {
      val request = proto.ExecutePlanRequest
        .newBuilder()
        .setPlan(proto.Plan.newBuilder().setRoot(sqlRelation(countingCallSql)).build())
        .setSessionId(sessionId)
        .setUserContext(proto.UserContext.newBuilder().setUserId("c1").build())
        .build()
      val responses = mutable.Buffer.empty[proto.ExecutePlanResponse]
      val errors = mutable.Buffer.empty[Throwable]
      new SparkConnectService(false).executePlan(
        request,
        new StreamObserver[proto.ExecutePlanResponse] {
          override def onNext(v: proto.ExecutePlanResponse): Unit = responses += v
          override def onError(t: Throwable): Unit = errors += t
          override def onCompleted(): Unit = {}
        })
      assert(errors.isEmpty, s"ExecutePlan failed: ${errors.headOption}")
      assert(CountingProcedure.invocations.get() == 1)
      val schema =
        DataTypeProtoConverter.toCatalystType(responses.find(_.hasSchema).get.getSchema)
      assert(schema == countingSchema)
    }
  }

  private def intArg(value: Int): proto.Expression =
    proto.Expression
      .newBuilder()
      .setLiteral(proto.Expression.Literal.newBuilder().setInteger(value))
      .build()

  private def stringArg(value: String): proto.Expression =
    proto.Expression
      .newBuilder()
      .setLiteral(proto.Expression.Literal.newBuilder().setString(value))
      .build()

  private def explainRequest(relation: proto.Relation): proto.AnalyzePlanRequest =
    proto.AnalyzePlanRequest
      .newBuilder()
      .setExplain(
        proto.AnalyzePlanRequest.Explain
          .newBuilder()
          .setPlan(proto.Plan.newBuilder().setRoot(relation).build())
          .setExplainMode(proto.AnalyzePlanRequest.Explain.ExplainMode.EXPLAIN_MODE_EXTENDED)
          .build())
      .build()

  test("EXPLAIN and PERSIST bind the arguments of a SQL relation") {
    val handler = new SparkConnectAnalyzeHandler(null)
    val holder = sparkSessionHolder
    val named = proto.Relation
      .newBuilder()
      .setCommon(proto.RelationCommon.newBuilder().setPlanId(1))
      .setSql(
        proto.SQL
          .newBuilder()
          .setQuery("SELECT CAST(:value AS DECIMAL(:precision, :scale)) AS d")
          .putNamedArguments("value", intArg(5))
          .putNamedArguments("precision", intArg(10))
          .putNamedArguments("scale", intArg(2)))
      .build()
    val positional = proto.Relation
      .newBuilder()
      .setCommon(proto.RelationCommon.newBuilder().setPlanId(2))
      .setSql(
        proto.SQL
          .newBuilder()
          .setQuery("SELECT CAST('hello' AS VARCHAR(?)) AS v")
          .addPosArguments(intArg(10)))
      .build()
    Seq("true", "false").foreach { cacheEnabled =>
      withSQLConf(Connect.CONNECT_SESSION_PLAN_CACHE_ENABLED.key -> cacheEnabled) {
        Seq(named, positional).foreach { relation =>
          val explain = handler.process(explainRequest(relation), holder)
          assert(explain.getExplain.getExplainString.contains("== Physical Plan =="))
          val cacheSize = spark.sharedState.cacheManager.numCachedEntries
          try {
            handler.process(persistRequest(relation), holder)
            assert(spark.sharedState.cacheManager.numCachedEntries == cacheSize + 1)
          } finally {
            handler.process(unpersistRequest(relation), holder)
          }
        }
      }
    }
  }

  test("legacy: persist and a nested CALL run the procedure during analysis") {
    withCountingProcedure(spark) {
      withSQLConf(SQLConf.LEGACY_RUN_CALL_DURING_ANALYSIS.key -> "true") {
        val handler = new SparkConnectAnalyzeHandler(null)
        val holder = sparkSessionHolder
        val relation = sqlRelation(countingCallSql)
        val cacheSize = spark.sharedState.cacheManager.numCachedEntries
        try {
          handler.process(persistRequest(relation), holder)
          assert(spark.sharedState.cacheManager.numCachedEntries == cacheSize + 1)
          assert(CountingProcedure.invocations.get() == 1)
        } finally {
          // As before Spark 4.5, which spark.sql.legacy.runCallDuringAnalysis restores,
          // unpersisting analyzes the relation again, which runs the CALL again.
          handler.process(unpersistRequest(relation), holder)
        }
        CountingProcedure.invocations.set(0)
        assert(analyzeSchema(limitOf(sqlRelation(countingCallSql))) == countingSchema)
        assert(CountingProcedure.invocations.get() == 1)
      }
    }
  }

  test("persist binds the USING arguments of EXECUTE IMMEDIATE to classify it") {
    withCountingProcedure(spark) {
      val handler = new SparkConnectAnalyzeHandler(null)
      val holder = sparkSessionHolder
      val query =
        sqlRelation("EXECUTE IMMEDIATE 'SELECT 5::DECIMAL(:p, :s) AS d' USING 10 AS p, 5 AS s")
      val cacheSize = spark.sharedState.cacheManager.numCachedEntries
      try {
        handler.process(persistRequest(query), holder)
        assert(spark.sharedState.cacheManager.numCachedEntries == cacheSize + 1)
        val plan = new SparkConnectPlanner(holder).transformRelation(query)
        assert(
          Dataset.ofRows(spark, plan).collect().toSeq == Seq(
            Row(new java.math.BigDecimal("5.00000"))))
      } finally {
        handler.process(unpersistRequest(query), holder)
      }
      val call =
        sqlRelation(s"EXECUTE IMMEDIATE 'CALL $countingCatalog.ns.count_calls(?)' USING 7")
      checkError(
        exception = intercept[AnalysisException] {
          handler.process(persistRequest(call), holder)
        },
        condition = "UNSUPPORTED_FEATURE.PERSIST_UNEXECUTED_CALL",
        sqlState = "0A000",
        parameters = Map.empty)
      assert(spark.sharedState.cacheManager.numCachedEntries == cacheSize)
      assert(CountingProcedure.invocations.get() == 0)
    }
  }

  test("a CALL on the right side of a lateral join fails with NESTED_CALL without running it") {
    withCountingProcedure(spark) {
      def sql(query: String): proto.Relation =
        proto.Relation.newBuilder().setSql(proto.SQL.newBuilder().setQuery(query)).build()
      val lateral = proto.Relation
        .newBuilder()
        .setLateralJoin(
          proto.LateralJoin
            .newBuilder()
            .setLeft(sql("SELECT 1 AS x"))
            .setRight(sql(countingCallSql))
            .setJoinType(proto.Join.JoinType.JOIN_TYPE_INNER))
        .build()
      val callContext =
        ExpectedContext(fragment = countingCallSql, start = 0, stop = countingCallSql.length - 1)
      checkError(
        exception = intercept[AnalysisException](analyzeSchema(lateral)),
        condition = "UNSUPPORTED_FEATURE.NESTED_CALL",
        sqlState = "0A000",
        parameters = Map.empty,
        context = callContext)
      checkError(
        exception = intercept[AnalysisException] {
          val plan = new SparkConnectPlanner(sparkSessionHolder).transformRelation(lateral)
          Dataset.ofRows(spark, plan).collect()
        },
        condition = "UNSUPPORTED_FEATURE.NESTED_CALL",
        sqlState = "0A000",
        parameters = Map.empty,
        context = callContext)
      assert(CountingProcedure.invocations.get() == 0)
    }
  }

  test("EXPLAIN stages a CALL from the plan cache, also nested and in a lateral join") {
    withCountingProcedure(spark) {
      withSQLConf(Connect.CONNECT_SESSION_PLAN_CACHE_ENABLED.key -> "true") {
        val holder = sparkSessionHolder
        val handler = new SparkConnectAnalyzeHandler(null)
        val call = sqlRelation(countingCallSql)
        // Builds a DataFrame of `Limit(call)` in its transform, before the plan is staged.
        val dropped = proto.Relation
          .newBuilder()
          .setDrop(proto.Drop.newBuilder().setInput(limitOf(call)).addColumnNames("x"))
          .build()
        val lateral = proto.Relation
          .newBuilder()
          .setLateralJoin(
            proto.LateralJoin
              .newBuilder()
              .setLeft(sqlRelation("SELECT 1 AS x"))
              .setRight(call)
              .setJoinType(proto.Join.JoinType.JOIN_TYPE_INNER))
          .build()
        def explainAll(): Unit = Seq(dropped, lateral).foreach { relation =>
          handler.process(explainRequest(relation), holder)
        }
        explainAll()
        assert(CountingProcedure.invocations.get() == 0)
        // SCHEMA runs the CALL and caches its unstaged plan; EXPLAIN then reads it from the cache.
        val schemaRequest = proto.AnalyzePlanRequest
          .newBuilder()
          .setSchema(
            proto.AnalyzePlanRequest.Schema
              .newBuilder()
              .setPlan(proto.Plan.newBuilder().setRoot(call)))
          .build()
        handler.process(schemaRequest, holder)
        assert(CountingProcedure.invocations.get() == 1)
        holder.usePlanCache(call, cachePlan = false) { _ =>
          fail("SCHEMA should cache the plan of the CALL relation")
        }
        explainAll()
        assert(CountingProcedure.invocations.get() == 1)
      }
    }
  }

  test("a CALL nested under another relation fails with NESTED_CALL without running it") {
    withCountingProcedure(spark) {
      val holder = sparkSessionHolder
      val nested = limitOf(sqlRelation(countingCallSql))
      val callContext =
        ExpectedContext(fragment = countingCallSql, start = 0, stop = countingCallSql.length - 1)
      checkError(
        exception = intercept[AnalysisException](analyzeSchema(nested)),
        condition = "UNSUPPORTED_FEATURE.NESTED_CALL",
        sqlState = "0A000",
        parameters = Map.empty,
        context = callContext)
      checkError(
        exception = intercept[AnalysisException] {
          val plan = new SparkConnectPlanner(holder).transformRelation(nested)
          Dataset.ofRows(spark, plan).collect()
        },
        condition = "UNSUPPORTED_FEATURE.NESTED_CALL",
        sqlState = "0A000",
        parameters = Map.empty,
        context = callContext)
      withSessionVariable("nested_stmt") {
        spark.sql("DECLARE VARIABLE nested_stmt = 'SELECT 1 AS x'")
        val dynamic = limitOf(sqlRelation("EXECUTE IMMEDIATE nested_stmt"))
        val plan = new SparkConnectPlanner(holder).transformRelation(dynamic)
        spark.sql(s"SET VAR nested_stmt = '$countingCallSql'")
        checkError(
          exception = intercept[AnalysisException](Dataset.ofRows(spark, plan).collect()),
          condition = "UNSUPPORTED_FEATURE.NESTED_CALL",
          sqlState = "0A000",
          parameters = Map.empty,
          // The context points into the dynamic text of the EXECUTE IMMEDIATE.
          context = ExpectedContext(
            objectType = "EXECUTE IMMEDIATE",
            objectName = "",
            startIndex = 0,
            stopIndex = countingCallSql.length - 1,
            fragment = countingCallSql))
      }
      // A staged CALL under EXPLAIN may be nested.
      val explain = new SparkConnectAnalyzeHandler(null).process(explainRequest(nested), holder)
      assert(explain.getExplain.getExplainString.contains("Call"))
      assert(CountingProcedure.invocations.get() == 0)
    }
  }

  test("TREE_STRING of a direct CALL runs it and prints its columns") {
    withCountingProcedure(spark) {
      val request = proto.AnalyzePlanRequest
        .newBuilder()
        .setTreeString(
          proto.AnalyzePlanRequest.TreeString
            .newBuilder()
            .setPlan(proto.Plan.newBuilder().setRoot(sqlRelation(countingCallSql)).build()))
        .build()
      val treeString = new SparkConnectAnalyzeHandler(null)
        .process(request, sparkSessionHolder)
        .getTreeString
        .getTreeString
      assert(treeString.contains("calls") && treeString.contains("arg"), treeString)
      assert(CountingProcedure.invocations.get() == 1)
    }
  }

  test("EXPLAIN of a CALL does not leave a staged plan in the session plan cache") {
    withCountingProcedure(spark) {
      withSQLConf(Connect.CONNECT_SESSION_PLAN_CACHE_ENABLED.key -> "true") {
        val holder = sparkSessionHolder
        val handler = new SparkConnectAnalyzeHandler(null)
        val relation = sqlRelation(countingCallSql)
        handler.process(explainRequest(relation), holder)
        assert(CountingProcedure.invocations.get() == 0)
        val schemaRequest = proto.AnalyzePlanRequest
          .newBuilder()
          .setSchema(
            proto.AnalyzePlanRequest.Schema
              .newBuilder()
              .setPlan(proto.Plan.newBuilder().setRoot(relation).build()))
          .build()
        val schema = DataTypeProtoConverter
          .toCatalystType(handler.process(schemaRequest, holder).getSchema.getSchema)
        assert(schema == countingSchema)
        assert(CountingProcedure.invocations.get() == 1)
        val plan = new SparkConnectPlanner(holder).transformRelation(relation, cachePlan = true)
        assert(Dataset.ofRows(spark, plan).collect().toSeq == Seq(Row(2, 7)))
        assert(CountingProcedure.invocations.get() == 2)
      }
    }
  }

  test("persist rejects a SQL script with a CALL, also in an exception handler") {
    withCountingProcedure(spark) {
      val handler = new SparkConnectAnalyzeHandler(null)
      val holder = sparkSessionHolder
      Seq(
        s"BEGIN $countingCallSql; END",
        s"BEGIN DECLARE EXIT HANDLER FOR SQLEXCEPTION BEGIN $countingCallSql; END; " +
          "SELECT 1; END").foreach { script =>
        val cacheSize = spark.sharedState.cacheManager.numCachedEntries
        checkError(
          exception = intercept[AnalysisException] {
            handler.process(persistRequest(sqlRelation(script)), holder)
          },
          condition = "UNSUPPORTED_FEATURE.PERSIST_UNEXECUTED_CALL",
          sqlState = "0A000",
          parameters = Map.empty)
        assert(spark.sharedState.cacheManager.numCachedEntries == cacheSize)
      }
      assert(CountingProcedure.invocations.get() == 0)
    }
  }

  test("persist rejects a CALL before running a write that follows or reads it") {
    withCountingProcedure(spark) {
      withTable("sink") {
        spark.sql("CREATE TABLE sink (n BIGINT) USING parquet")
        val handler = new SparkConnectAnalyzeHandler(null)
        Seq(
          // A write after the CALL in a SQL script.
          sqlRelation(s"BEGIN $countingCallSql; INSERT INTO sink VALUES (1); END"),
          // A write that reads the result of the CALL through a reference.
          withSqlReference(
            sqlRelation("INSERT INTO sink SELECT count(*) FROM source"),
            sqlRelation(countingCallSql))).foreach { relation =>
          val cacheSize = spark.sharedState.cacheManager.numCachedEntries
          checkError(
            exception = intercept[AnalysisException] {
              handler.process(persistRequest(relation), sparkSessionHolder)
            },
            condition = "UNSUPPORTED_FEATURE.PERSIST_UNEXECUTED_CALL",
            sqlState = "0A000",
            parameters = Map.empty)
          assert(spark.sharedState.cacheManager.numCachedEntries == cacheSize)
          assert(spark.table("sink").count() == 0)
        }
        assert(CountingProcedure.invocations.get() == 0)
      }
    }
  }

  test("persist rejects a CALL that a SQL script would handle as an error") {
    withCountingProcedure(spark) {
      withTable("sink") {
        spark.sql("CREATE TABLE sink (n BIGINT) USING parquet")
        val handler = new SparkConnectAnalyzeHandler(null)
        withSQLConf(SQLConf.SQL_SCRIPTING_CONTINUE_HANDLER_ENABLED.key -> "true") {
          Seq("EXIT", "CONTINUE").foreach { handlerType =>
            // The CALL is found only when the script runs EXECUTE IMMEDIATE.
            val relation = sqlRelation(s"""BEGIN
                 |  DECLARE $handlerType HANDLER FOR SQLEXCEPTION
                 |  BEGIN
                 |    INSERT INTO sink VALUES (1);
                 |  END;
                 |  EXECUTE IMMEDIATE '$countingCallSql';
                 |END""".stripMargin)
            checkError(
              exception = intercept[AnalysisException] {
                handler.process(persistRequest(relation), sparkSessionHolder)
              },
              condition = "UNSUPPORTED_FEATURE.PERSIST_UNEXECUTED_CALL",
              sqlState = "0A000",
              parameters = Map.empty)
            assert(spark.table("sink").count() == 0)
          }
        }
        assert(CountingProcedure.invocations.get() == 0)
      }
    }
  }

  test("EXPLAIN runs the command or script of SQL with references with its CALLs") {
    withCountingProcedure(spark) {
      val handler = new SparkConnectAnalyzeHandler(null)
      val insert = "INSERT INTO sink SELECT count(*) FROM source"
      // Each root, and what `sink` holds after EXPLAIN ran it with the CALL's row.
      Seq(
        insert -> Seq(Row(1L)),
        s"EXECUTE IMMEDIATE '$insert'" -> Seq(Row(1L)),
        "CREATE TABLE sink USING parquet AS SELECT count(*) AS n FROM source" -> Seq(Row(1L)),
        // A condition of the script reads the CALL.
        """BEGIN
          |  IF (SELECT count(*) = 0 FROM source) THEN
          |    INSERT INTO audit VALUES (1);
          |  END IF;
          |END""".stripMargin -> Nil,
        // A column of the CALL resolves, so the handler does not run.
        """BEGIN
          |  DECLARE EXIT HANDLER FOR SQLEXCEPTION
          |  BEGIN
          |    INSERT INTO audit VALUES (1);
          |  END;
          |  INSERT INTO sink SELECT arg FROM source;
          |END""".stripMargin -> Seq(Row(7L))).foreach { case (root, sinkRows) =>
        withTable("sink", "audit") {
          if (!root.startsWith("CREATE TABLE")) {
            spark.sql("CREATE TABLE sink (n BIGINT) USING parquet")
          }
          spark.sql("CREATE TABLE audit (n BIGINT) USING parquet")
          CountingProcedure.invocations.set(0)
          val relation = withSqlReference(sqlRelation(root), sqlRelation(countingCallSql))
          withClue(root) {
            handler.process(explainRequest(relation), sparkSessionHolder)
            assert(CountingProcedure.invocations.get() == 1)
            assert(spark.table("sink").collect().toSeq == sinkRows)
            assert(spark.table("audit").count() == 0)
          }
        }
      }
    }
  }

  test("EXPLAIN of a SQL script runs a CALL that it assigns INTO variables") {
    withCountingProcedure(spark) {
      withTable("audit") {
        spark.sql("CREATE TABLE audit (n BIGINT) USING parquet")
        val handler = new SparkConnectAnalyzeHandler(null)
        Seq(
          s"""BEGIN
             |  DECLARE calls INT;
             |  DECLARE arg INT;
             |  DECLARE EXIT HANDLER FOR SQLEXCEPTION
             |  BEGIN
             |    INSERT INTO audit VALUES (1);
             |  END;
             |  EXECUTE IMMEDIATE '$countingCallSql' INTO calls, arg;
             |END""".stripMargin,
          s"""BEGIN
             |  DECLARE calls INT;
             |  DECLARE arg INT;
             |  EXECUTE IMMEDIATE '$countingCallSql' INTO calls, arg;
             |  IF calls IS NULL THEN
             |    INSERT INTO audit VALUES (2);
             |  END IF;
             |END""".stripMargin).foreach { script =>
          // The script acts on the variables, so the CALL runs, as when the script runs.
          withClue(script) {
            CountingProcedure.invocations.set(0)
            handler.process(explainRequest(sqlRelation(script)), sparkSessionHolder)
            assert(CountingProcedure.invocations.get() == 1)
            assert(spark.table("audit").count() == 0)
          }
        }
      }
    }
  }

  test("EXPLAIN, SCHEMA and PERSIST of SQL with references do what its execution does") {
    // What a request did: procedure invocations, rows written and the condition it failed with.
    case class Outcome(
        invocations: Int,
        sink: Seq[Row],
        refSink: Seq[Row],
        ctasSink: Option[Seq[Row]],
        error: Option[String])
    val read = "SELECT count(*) FROM source"
    val unexecutedCall = "UNSUPPORTED_FEATURE.PERSIST_UNEXECUTED_CALL"
    val roots = Seq(
      "query" -> s"$read AS n",
      "call" -> countingCallSql,
      "dynamic call" -> s"EXECUTE IMMEDIATE '$countingCallSql'",
      "insert" -> s"INSERT INTO sink $read",
      "ctas" -> s"CREATE TABLE ctas_sink USING parquet AS $read AS n",
      "script" -> s"BEGIN INSERT INTO sink $read; END",
      "script with call" -> s"BEGIN $countingCallSql; INSERT INTO sink $read; END")
    val references = Seq(
      "query" -> sqlRelation("SELECT 1 AS x"),
      "call" -> sqlRelation(countingCallSql),
      "command" -> sqlRelation("INSERT INTO ref_sink VALUES (1)"),
      "nested" -> withSqlReference(
        sqlRelation("INSERT INTO ref_sink SELECT x FROM source"),
        sqlRelation("SELECT 1 AS x")))
    val commandRoots = Set("insert", "ctas", "script", "script with call")
    val callRoots = Set("call", "dynamic call", "script with call")
    val commandReferences = Set("command", "nested")

    // Runs `request` on `relation` with new tables and a new session holder, so with an empty
    // plan cache.
    def outcome(relation: proto.Relation)(request: SessionHolder => Unit): Outcome = {
      var result: Outcome = null
      withTable("sink", "ref_sink", "ctas_sink") {
        spark.sql("CREATE TABLE sink (n BIGINT) USING parquet")
        spark.sql("CREATE TABLE ref_sink (x INT) USING parquet")
        CountingProcedure.invocations.set(0)
        val error =
          try {
            request(sparkSessionHolder)
            None
          } catch {
            case e: AnalysisException => Some(e.getCondition)
          } finally {
            spark.catalog.clearCache()
          }
        def rows(table: String) = spark.table(table).collect().toSeq
        result = Outcome(
          CountingProcedure.invocations.get(),
          rows("sink"),
          rows("ref_sink"),
          if (spark.catalog.tableExists("ctas_sink")) Some(rows("ctas_sink")) else None,
          error)
      }
      result
    }

    withCountingProcedure(spark) {
      val handler = new SparkConnectAnalyzeHandler(null)
      for ((rootKind, root) <- roots; (referenceKind, reference) <- references) {
        val relation = withSqlReference(sqlRelation(root), reference)
        withClue(s"root: $rootKind, reference: $referenceKind:") {
          val executed = outcome(relation) { holder =>
            val plan = new SparkConnectPlanner(holder).transformRelation(relation)
            Dataset.ofRows(spark, plan).collect()
          }
          assert(executed.error.isEmpty)
          // EXPLAIN runs nothing, unless a command or SQL script runs: then it runs the relation
          // as its execution does, CALLs included.
          val explained =
            outcome(relation)(handler.process(explainRequest(relation), _))
          if (commandRoots(rootKind) || commandReferences(referenceKind)) {
            assert(explained == executed)
          } else {
            assert(explained == Outcome(0, Nil, Nil, None, None))
          }
          // SCHEMA runs the relation, as before.
          assert(outcome(relation)(holder => analyzeSchema(relation, holder)) == executed)
          // PERSIST rejects a CALL before it runs, and before what follows it runs.
          val persisted = outcome(relation)(handler.process(persistRequest(relation), _))
          if (referenceKind == "call") {
            assert(persisted == Outcome(0, Nil, Nil, None, Some(unexecutedCall)))
          } else if (callRoots(rootKind)) {
            assert(
              persisted == executed
                .copy(invocations = 0, sink = Nil, ctasSink = None, error = Some(unexecutedCall)))
          } else {
            assert(persisted == executed)
          }
        }
      }
      // A query that reads a column of a CALL reference cannot be explained, as the staged CALL
      // has no columns. Clients execute a CALL before they reference its result.
      val readsColumn =
        withSqlReference(sqlRelation("SELECT arg FROM source"), sqlRelation(countingCallSql))
      val e = intercept[AnalysisException] {
        handler.process(explainRequest(readsColumn), sparkSessionHolder)
      }
      assert(e.getCondition.startsWith("UNRESOLVED_COLUMN"), e.getMessage)
      assert(CountingProcedure.invocations.get() == 0)
    }
  }

  test("ExecutePlan reuses the command of SQL with references that EXPLAIN ran") {
    withCountingProcedure(spark) {
      withTable("sink") {
        spark.sql("CREATE TABLE sink (n BIGINT) USING parquet")
        // The command does not read the CALL reference.
        val reference = proto.Relation
          .newBuilder()
          .setSubqueryAlias(
            proto.SubqueryAlias
              .newBuilder()
              .setAlias("source")
              .setInput(sqlRelation(countingCallSql)))
        val relation = proto.Relation
          .newBuilder()
          .setCommon(proto.RelationCommon.newBuilder().setPlanId(8218))
          .setWithRelations(
            proto.WithRelations
              .newBuilder()
              .setRoot(sqlRelation("INSERT INTO sink VALUES (42)"))
              .addReferences(reference))
          .build()
        val holder = sparkSessionHolder
        withSQLConf(Connect.CONNECT_SESSION_PLAN_CACHE_ENABLED.key -> "true") {
          new SparkConnectAnalyzeHandler(null).process(explainRequest(relation), holder)
          val plan = new SparkConnectPlanner(holder).transformRelation(relation, cachePlan = true)
          Dataset.ofRows(spark, plan).collect()
        }
        assert(spark.table("sink").collect().toSeq == Seq(Row(42L)))
        assert(CountingProcedure.invocations.get() == 1)
      }
    }
  }

  test(
    "a CALL at the root of SQL with references under another relation fails with NESTED_CALL") {
    withCountingProcedure(spark) {
      val sqlWithReference =
        withSqlReference(sqlRelation(countingCallSql), sqlRelation("SELECT 1"))
      val drop = proto.Relation
        .newBuilder()
        .setDrop(proto.Drop.newBuilder().setInput(sqlWithReference).addColumnNames("arg"))
        .build()
      Seq(drop, limitOf(sqlWithReference)).foreach { relation =>
        Seq(
          () => analyzeSchema(relation),
          () => {
            val plan = new SparkConnectPlanner(sparkSessionHolder).transformRelation(relation)
            Dataset.ofRows(spark, plan).collect()
          }).foreach { run =>
          val e = intercept[AnalysisException](run())
          assert(e.getCondition == "UNSUPPORTED_FEATURE.NESTED_CALL", e.getMessage)
        }
      }
      assert(CountingProcedure.invocations.get() == 0)
      // As the root of the request, it runs the CALL.
      val plan = new SparkConnectPlanner(sparkSessionHolder).transformRelation(sqlWithReference)
      assert(Dataset.ofRows(spark, plan).collect().toSeq == Seq(Row(1, 7)))
      assert(CountingProcedure.invocations.get() == 1)
    }
  }

  test("a CALL statement of a SQL script under another relation runs") {
    withCountingProcedure(spark) {
      val script = sqlRelation(s"BEGIN $countingCallSql; SELECT 1 AS arg, 2 AS b; END")
      Seq(
        proto.Relation
          .newBuilder()
          .setDrop(proto.Drop.newBuilder().setInput(script).addColumnNames("arg"))
          .build(),
        limitOf(withSqlReference(script, sqlRelation("SELECT 1")))).zipWithIndex.foreach {
        case (relation, i) =>
          val plan = new SparkConnectPlanner(sparkSessionHolder).transformRelation(relation)
          Dataset.ofRows(spark, plan).collect()
          assert(CountingProcedure.invocations.get() == i + 1)
      }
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
