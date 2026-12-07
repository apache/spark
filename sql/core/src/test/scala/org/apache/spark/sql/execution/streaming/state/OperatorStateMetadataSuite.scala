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

package org.apache.spark.sql.execution.streaming.state

import org.apache.hadoop.fs.Path

import org.apache.spark.SparkRuntimeException
import org.apache.spark.sql.{Column, Row}
import org.apache.spark.sql.execution.datasources.v2.state.{StateDataSourceUnspecifiedRequiredOption, StateSourceOptions, WriteProtectedCheckpointTestMixin}
import org.apache.spark.sql.execution.streaming.checkpointing.{CheckpointFileManager, OffsetSeq, OffsetSeqLog}
import org.apache.spark.sql.execution.streaming.runtime.{LongOffset, MemoryStream}
import org.apache.spark.sql.execution.streaming.runtime.StreamingCheckpointConstants.DIR_NAME_OFFSETS
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.{OutputMode, RunningCountStatefulProcessor, StreamTest, TimeMode}
import org.apache.spark.sql.streaming.OutputMode.{Complete, Update}

class OperatorStateMetadataSuite extends StreamTest with WriteProtectedCheckpointTestMixin {
  import testImplicits._

  private lazy val hadoopConf = spark.sessionState.newHadoopConf()

  private def numShufflePartitions = spark.sessionState.conf.numShufflePartitions

  private def checkOperatorStateMetadata(
      checkpointDir: String,
      operatorId: Int,
      expectedMetadata: OperatorStateMetadata,
      expectedVersion: Int = 1,
      batchId: Option[Long] = None): Unit = {
    val statePath = new Path(checkpointDir, s"state/$operatorId")
    val operatorMetadata = OperatorStateMetadataReader.createReader(statePath,
      hadoopConf, expectedVersion, batchId.getOrElse(
        OperatorStateMetadataUtils.getLastOffsetBatch(spark, checkpointDir))).read()
    assert(operatorMetadata.isDefined)
    assert(operatorMetadata.get.version == expectedVersion)

    if (expectedVersion == 1) {
      val operatorMetadataV1 = operatorMetadata.get.asInstanceOf[OperatorStateMetadataV1]
      val expectedMetadataV1 = expectedMetadata.asInstanceOf[OperatorStateMetadataV1]
      assert(operatorMetadataV1.operatorInfo == expectedMetadata.operatorInfo &&
        operatorMetadataV1.stateStoreInfo.sameElements(expectedMetadataV1.stateStoreInfo))
    } else {
      val operatorMetadataV2 = operatorMetadata.get.asInstanceOf[OperatorStateMetadataV2]
      val expectedMetadataV2 = expectedMetadata.asInstanceOf[OperatorStateMetadataV2]
      assert(operatorMetadataV2.operatorInfo == expectedMetadataV2.operatorInfo)
      assert(operatorMetadataV2.operatorPropertiesJson.nonEmpty)
      val stateStoreInfo = operatorMetadataV2.stateStoreInfo.head
      val expectedStateStoreInfo = expectedMetadataV2.stateStoreInfo.head
      assert(stateStoreInfo.stateSchemaFilePaths.nonEmpty)
      assert(stateStoreInfo.storeName == expectedStateStoreInfo.storeName)
      assert(stateStoreInfo.numPartitions == expectedStateStoreInfo.numPartitions)
    }
  }

  test("Serialize and deserialize stateful operator metadata") {
    withTempDir { checkpointDir =>
      // Test setup writes the offset log and operator metadata directly to the checkpoint.
      val operatorMetadata = withWritableCheckpoint {
        val offsetLog = new OffsetSeqLog(spark,
          new Path(checkpointDir.toString, DIR_NAME_OFFSETS).toString)
        val batch0 = OffsetSeq.fill(LongOffset(0), LongOffset(1), LongOffset(2))
        offsetLog.add(0, batch0)
        val statePath = new Path(checkpointDir.toString, "state/0")
        val stateStoreInfo = (1 to 4).map(i => StateStoreMetadataV1(s"store$i", 1, 200))
        val operatorInfo = OperatorInfoV1(1, "Join")
        val metadata = OperatorStateMetadataV1(operatorInfo, stateStoreInfo.toArray)
        new OperatorStateMetadataV1Writer(statePath, hadoopConf).write(metadata)
        metadata
      }
      checkOperatorStateMetadata(checkpointDir.toString, 0, operatorMetadata)
      val df = spark.read.format("state-metadata").load(checkpointDir.toString)
      // Commit log is empty, there is no available batch id.
      checkAnswer(df, Seq(Row(1, "Join", "store1", 200, -1L, -1L, null),
          Row(1, "Join", "store2", 200, -1L, -1L, null),
          Row(1, "Join", "store3", 200, -1L, -1L, null),
          Row(1, "Join", "store4", 200, -1L, -1L, null)
        ))
      checkAnswer(df.select(df.metadataColumn("_numColsPrefixKey")),
        Seq(Row(1), Row(1), Row(1), Row(1)))

      // verify that explicitly passing batchId has no effect if the operator is written with
      // schema version v1
      val testBatchId = OperatorStateMetadataUtils.getLastOffsetBatch(spark,
        checkpointDir.toString) + 1
      val testDf = spark.read.format("state-metadata")
        .option("batchId", testBatchId).load(checkpointDir.toString)
      checkAnswer(testDf, Seq(Row(1, "Join", "store1", 200, -1L, -1L, null),
          Row(1, "Join", "store2", 200, -1L, -1L, null),
          Row(1, "Join", "store3", 200, -1L, -1L, null),
          Row(1, "Join", "store4", 200, -1L, -1L, null)
        ))
      checkAnswer(testDf.select(testDf.metadataColumn("_numColsPrefixKey")),
        Seq(Row(1), Row(1), Row(1), Row(1)))
    }
  }

  test("V2 metadata writer keeps an existing record unless it replaces it") {
    withTempDir { checkpointDir =>
      val statePath = new Path(checkpointDir.toString, "state/0")
      def metadata(name: String): OperatorStateMetadataV2 = OperatorStateMetadataV2(
        OperatorInfoV1(0, name), Array(StateStoreMetadataV2("default", 0, 5, List("schema"))), "{}")
      def recordedName(): String = {
        val fm = CheckpointFileManager.create(statePath, hadoopConf)
        val in = fm.open(OperatorStateMetadataV2.metadataFilePath(statePath, 0))
        try {
          OperatorStateMetadataUtils.readMetadata(in, 2).get.operatorInfo.operatorName
        } finally {
          in.close()
        }
      }
      withWritableCheckpoint {
        new OperatorStateMetadataV2Writer(statePath, hadoopConf, 0).write(metadata("first"))
        new OperatorStateMetadataV2Writer(statePath, hadoopConf, 0).write(metadata("second"))
      }
      assert(recordedName() === "first")
      withWritableCheckpoint {
        new OperatorStateMetadataV2Writer(statePath, hadoopConf, 0, replaceExisting = true)
          .write(metadata("third"))
      }
      assert(recordedName() === "third")
    }
  }

  test("Stateful operator metadata for streaming aggregation") {
    withTempDir { checkpointDir =>
      val inputData = MemoryStream[Int]
      val aggregated =
        inputData.toDF()
          .groupBy($"value")
          .agg(count("*"))
          .as[(Int, Long)]

      testStream(aggregated, Complete)(
        StartStream(checkpointLocation = checkpointDir.toString),
        AddData(inputData, 3),
        CheckLastBatch((3, 1)),
        StopStream
      )

      val expectedMetadata = OperatorStateMetadataV1(OperatorInfoV1(0, "stateStoreSave"),
        Array(StateStoreMetadataV1("default", 0, numShufflePartitions)))
      checkOperatorStateMetadata(checkpointDir.toString, 0, expectedMetadata)
    }
  }

  test("Stateful operator metadata for streaming transformWithState") {
    withTempDir { checkpointDir =>
      withSQLConf(SQLConf.STATE_STORE_PROVIDER_CLASS.key ->
        classOf[RocksDBStateStoreProvider].getName,
        SQLConf.SHUFFLE_PARTITIONS.key -> numShufflePartitions.toString) {
        val inputData = MemoryStream[String]
        val result = inputData.toDS()
          .groupByKey(x => x)
          .transformWithState(new RunningCountStatefulProcessor(),
            TimeMode.None(),
            OutputMode.Update())

        testStream(result, OutputMode.Update())(
          StartStream(checkpointLocation = checkpointDir.toString),
          AddData(inputData, "a"),
          CheckNewAnswer(("a", "1")),
          StopStream
        )
      }

      // Assign some placeholder values to the state store metadata since they are generated
      // dynamically by the operator.
      val expectedMetadata = OperatorStateMetadataV2(OperatorInfoV1(0, "transformWithStateExec"),
        Array(StateStoreMetadataV2(
          "default", 0, numShufflePartitions, List.empty)),
        "")
      checkOperatorStateMetadata(checkpointDir.toString, 0, expectedMetadata, 2)

      // Verify that the state store metadata is not available for invalid batches.
      val ex = intercept[Exception] {
        val invalidBatchId = OperatorStateMetadataUtils.getLastOffsetBatch(spark,
          checkpointDir.toString) + 1
        checkOperatorStateMetadata(checkpointDir.toString, 0, expectedMetadata, 2,
          Some(invalidBatchId))
      }

      checkError(
        ex.asInstanceOf[SparkRuntimeException],
        "STDS_FAILED_TO_READ_OPERATOR_METADATA",
        Some("42K03"),
        Map(
          "checkpointLocation" -> ".*",
          "batchId" -> ".*"),
        matchPVals = true)

      val ex1 = intercept[Exception] {
        checkOperatorStateMetadata(checkpointDir.toString, 0, expectedMetadata, 2,
          Some(-1))
      }

      checkError(
        ex1.asInstanceOf[SparkRuntimeException],
        "STDS_FAILED_TO_READ_OPERATOR_METADATA",
        Some("42K03"),
        Map(
          "checkpointLocation" -> ".*",
          "batchId" -> ".*"),
        matchPVals = true)
    }
  }

  test("Stateful operator metadata for streaming join") {
    withTempDir { checkpointDir =>
      val input1 = MemoryStream[Int]
      val input2 = MemoryStream[Int]

      val df1 = input1.toDF().select($"value" as "key", ($"value" * 2) as "leftValue")
      val df2 = input2.toDF().select($"value" as "key", ($"value" * 3) as "rightValue")
      val joined = df1.join(df2, "key")

      testStream(joined)(
        StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
        AddData(input1, 1),
        CheckAnswer(),
        AddData(input2, 1, 10), // 1 arrived on input1 first, then input2, should join
        CheckNewAnswer((1, 2, 3)),
        StopStream
      )

      val expectedStateStoreInfo = Array(
        StateStoreMetadataV1("left-keyToNumValues", 0, numShufflePartitions),
        StateStoreMetadataV1("left-keyWithIndexToValue", 0, numShufflePartitions),
        StateStoreMetadataV1("right-keyToNumValues", 0, numShufflePartitions),
        StateStoreMetadataV1("right-keyWithIndexToValue", 0, numShufflePartitions))

      val expectedMetadata = OperatorStateMetadataV1(
        OperatorInfoV1(0, "symmetricHashJoin"), expectedStateStoreInfo)
      checkOperatorStateMetadata(checkpointDir.toString, 0, expectedMetadata)

      val df = spark.read.format("state-metadata")
        .load(checkpointDir.toString)
      checkAnswer(df, Seq(Row(0, "symmetricHashJoin", "left-keyToNumValues", 5, 0L, 1L, null),
          Row(0, "symmetricHashJoin", "left-keyWithIndexToValue", 5, 0L, 1L, null),
          Row(0, "symmetricHashJoin", "right-keyToNumValues", 5, 0L, 1L, null),
          Row(0, "symmetricHashJoin", "right-keyWithIndexToValue", 5, 0L, 1L, null)
        ))
      checkAnswer(df.select(df.metadataColumn("_numColsPrefixKey")),
        Seq(Row(0), Row(0), Row(0), Row(0)))
    }
  }

  test(
    "SPARK-51779 Stateful operator metadata v2 for streaming join with virtual column families") {
    withTempDir { checkpointDir =>
      withSQLConf(
        SQLConf.STATE_STORE_PROVIDER_CLASS.key -> classOf[RocksDBStateStoreProvider].getName,
        SQLConf.STREAMING_JOIN_STATE_FORMAT_VERSION.key -> "3"
      ) {
        val input1 = MemoryStream[Int]
        val input2 = MemoryStream[Int]

        val df1 = input1.toDF().select($"value" as "key", ($"value" * 2) as "leftValue")
        val df2 = input2.toDF().select($"value" as "key", ($"value" * 3) as "rightValue")
        val joined = df1.join(df2, "key")

        testStream(joined)(
          StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
          AddData(input1, 1),
          CheckAnswer(),
          AddData(input2, 1, 10),
          CheckNewAnswer((1, 2, 3)),
          StopStream
        )

        val expectedStateStoreInfo =
          Array(StateStoreMetadataV2("default", 0, numShufflePartitions, List.empty))

        val expectedProperties =
          StreamingJoinOperatorProperties(useVirtualColumnFamilies = true)

        val expectedMetadata = OperatorStateMetadataV2(
          OperatorInfoV1(0, "symmetricHashJoin"),
          expectedStateStoreInfo,
          expectedProperties.json
        )
        checkOperatorStateMetadata(checkpointDir.toString, 0, expectedMetadata, 2)

        // Verify that the state store metadata is not available for invalid batches.
        val ex = intercept[Exception] {
          val invalidBatchId = OperatorStateMetadataUtils.getLastOffsetBatch(
            spark,
            checkpointDir.toString
          ) + 1
          checkOperatorStateMetadata(
            checkpointDir.toString,
            0,
            expectedMetadata,
            2,
            Some(invalidBatchId)
          )
        }

        checkError(
          ex.asInstanceOf[SparkRuntimeException],
          "STDS_FAILED_TO_READ_OPERATOR_METADATA",
          Some("42K03"),
          Map("checkpointLocation" -> ".*", "batchId" -> ".*"),
          matchPVals = true
        )

        val ex1 = intercept[Exception] {
          checkOperatorStateMetadata(checkpointDir.toString, 0, expectedMetadata, 2, Some(-1))
        }

        checkError(
          ex1.asInstanceOf[SparkRuntimeException],
          "STDS_FAILED_TO_READ_OPERATOR_METADATA",
          Some("42K03"),
          Map("checkpointLocation" -> ".*", "batchId" -> ".*"),
          matchPVals = true
        )

        val df = spark.read.format("state-metadata").load(checkpointDir.toString)
        checkAnswer(
          df,
          Seq(Row(0, "symmetricHashJoin", "default", 5, 0L, 1L, expectedProperties.json))
        )
      }
    }
  }

  test("Stateful operator metadata for streaming session window") {
    withTempDir { checkpointDir =>
      val input = MemoryStream[(String, Long)]
      val sessionWindow: Column = session_window($"eventTime", "10 seconds")

      val events = input.toDF()
        .select($"_1".as("value"), $"_2".as("timestamp"))
        .withColumn("eventTime", $"timestamp".cast("timestamp"))
        .withWatermark("eventTime", "30 seconds")
        .selectExpr("explode(split(value, ' ')) AS sessionId", "eventTime")

      val streamingDf = events
        .groupBy(sessionWindow as Symbol("session"), $"sessionId")
        .agg(count("*").as("numEvents"))
        .selectExpr("sessionId", "CAST(session.start AS LONG)", "CAST(session.end AS LONG)",
          "CAST(session.end AS LONG) - CAST(session.start AS LONG) AS durationMs",
          "numEvents")

      testStream(streamingDf, OutputMode.Complete())(
        StartStream(checkpointLocation = checkpointDir.toString),
        AddData(input,
          ("hello world spark streaming", 40L),
          ("world hello structured streaming", 41L)
        ),
        CheckNewAnswer(
          ("hello", 40, 51, 11, 2),
          ("world", 40, 51, 11, 2),
          ("streaming", 40, 51, 11, 2),
          ("spark", 40, 50, 10, 1),
          ("structured", 41, 51, 10, 1)
        ),
        StopStream
      )

      val expectedMetadata = OperatorStateMetadataV1(
        OperatorInfoV1(0, "sessionWindowStateStoreSaveExec"),
        Array(StateStoreMetadataV1("default", 1, spark.sessionState.conf.numShufflePartitions))
      )
      checkOperatorStateMetadata(checkpointDir.toString, 0, expectedMetadata)

      val df = spark.read.format("state-metadata").load(checkpointDir.toString)
      checkAnswer(df, Seq(Row(0, "sessionWindowStateStoreSaveExec", "default", 5, 0L, 0L, null)))
      checkAnswer(df.select(df.metadataColumn("_numColsPrefixKey")), Seq(Row(1)))
    }
  }

  test("Stateful operator metadata for multiple operators") {
    withTempDir { checkpointDir =>
      val inputData = MemoryStream[Int]

      val stream = inputData.toDF()
        .withColumn("eventTime", timestamp_seconds($"value"))
        .withWatermark("eventTime", "0 seconds")
        .groupBy(window($"eventTime", "5 seconds").as("window"))
        .agg(count("*").as("count"))
        .groupBy(window($"window", "10 seconds"))
        .agg(count("*").as("count"), sum("count").as("sum"))
        .select($"window".getField("start").cast("long").as[Long],
          $"count".as[Long], $"sum".as[Long])

      testStream(stream)(
        StartStream(checkpointLocation = checkpointDir.toString),
        AddData(inputData, 10 to 21: _*),
        CheckNewAnswer((10, 2, 10)),
        StopStream
      )
      val expectedMetadata0 = OperatorStateMetadataV1(OperatorInfoV1(0, "stateStoreSave"),
        Array(StateStoreMetadataV1("default", 0, numShufflePartitions)))
      val expectedMetadata1 = OperatorStateMetadataV1(OperatorInfoV1(1, "stateStoreSave"),
        Array(StateStoreMetadataV1("default", 0, numShufflePartitions)))
      checkOperatorStateMetadata(checkpointDir.toString, 0, expectedMetadata0)
      checkOperatorStateMetadata(checkpointDir.toString, 1, expectedMetadata1)

      val df = spark.read.format("state-metadata").load(checkpointDir.toString)
      checkAnswer(df, Seq(Row(0, "stateStoreSave", "default", 5, 0L, 1L, null),
          Row(1, "stateStoreSave", "default", 5, 0L, 1L, null)))
      checkAnswer(df.select(df.metadataColumn("_numColsPrefixKey")), Seq(Row(0), Row(0)))
    }
  }

  test("State metadata data source handle missing argument") {
    val exc = intercept[StateDataSourceUnspecifiedRequiredOption] {
      spark.read.format("state-metadata").load().collect()
    }
    checkError(exc, "STDS_REQUIRED_OPTION_UNSPECIFIED", "42601",
      Map("optionName" -> StateSourceOptions.PATH))
  }

  test("Operator metadata path non-existence should not fail query") {
    withTempDir { checkpointDir =>
      val inputData = MemoryStream[Int]
      val aggregated =
        inputData.toDF()
          .groupBy($"value")
          .agg(count("*"))
          .as[(Int, Long)]

      testStream(aggregated, Complete)(
        StartStream(checkpointLocation = checkpointDir.toString),
        AddData(inputData, 3),
        CheckLastBatch((3, 1)),
        StopStream
      )

      // Delete operator metadata path (test setup mutates the checkpoint).
      withWritableCheckpoint {
        val metadataPath = new Path(checkpointDir.toString, s"state/0/_metadata/metadata")
        val fm = CheckpointFileManager.create(new Path(checkpointDir.getCanonicalPath), hadoopConf)
        fm.delete(metadataPath)
      }

      // Restart the query
      testStream(aggregated, Complete)(
        StartStream(checkpointLocation = checkpointDir.toString),
        AddData(inputData, 3),
        CheckLastBatch((3, 2)),
        StopStream
      )
    }
  }

  Seq("Replace", "Add", "Remove").foreach { operation =>
    test(s"$operation stateful operator will trigger error with guidance") {
      withTempDir { checkpointDir =>
        val inputData = MemoryStream[Int]
        val stream = inputData.toDF().withColumn("eventTime", timestamp_seconds($"value"))

        testStream(stream.dropDuplicates())(
          StartStream(checkpointLocation = checkpointDir.toString),
          AddData(inputData, 1),
          ProcessAllAvailable(),
          StopStream)

        val (opsInMetadataSeq, opsInCurBatchSeq, restartStream) = operation match {
          case "Add" =>
            (
              Map(0L -> "dedupe"),
              Map(0L -> "stateStoreSave", 1L -> "dedupe"),
              stream.dropDuplicates().groupBy("value").count())
          case "Replace" =>
            (Map(0L -> "dedupe"), Map(0L -> "stateStoreSave"), stream.groupBy("value").count())
          case "Remove" =>
            (Map(0L -> "dedupe"), Map.empty[Long, String], stream)
        }

        testStream(restartStream, Update)(
          StartStream(checkpointLocation = checkpointDir.toString),
          AddData(inputData, 3),
          ExpectFailure[SparkRuntimeException] { t =>
            def formatPairString(pair: (Long, String)): String =
              s"(OperatorId: ${pair._1} -> OperatorName: ${pair._2})"

            checkError(
              t.asInstanceOf[SparkRuntimeException],
              "STREAMING_STATEFUL_OPERATOR_NOT_MATCH_IN_STATE_METADATA",
              "42K03",
              Map(
                "OpsInMetadataSeq" -> opsInMetadataSeq.map(formatPairString).mkString(", "),
                "OpsInCurBatchSeq" -> opsInCurBatchSeq.map(formatPairString).mkString(", ")))
          }
        )
      }
    }
  }

  test("Restart with stateful operator but empty state directory triggers error") {
    withTempDir { checkpointDir =>
      val inputData = MemoryStream[Int]
      val stream = inputData.toDF()

      // Run a streaming query with stateful operator
      testStream(stream.dropDuplicates())(
        StartStream(checkpointLocation = checkpointDir.toString),
        AddData(inputData, 1, 2, 3),
        ProcessAllAvailable(),
        StopStream)

      // Delete the state directory to simulate deleted state files (test setup mutates
      // the checkpoint).
      withWritableCheckpoint {
        val stateDir = new Path(checkpointDir.toString, "state")
        val fileManager = CheckpointFileManager.create(stateDir, hadoopConf)
        fileManager.delete(stateDir)
      }

      // Restart the query - should fail with empty state directory error
      testStream(stream.dropDuplicates())(
        StartStream(checkpointLocation = checkpointDir.toString),
        AddData(inputData, 4),
        ExpectFailure[SparkRuntimeException] { t =>
          def formatPairString(pair: (Long, String)): String =
            s"(OperatorId: ${pair._1} -> OperatorName: ${pair._2})"

          checkError(
            t.asInstanceOf[SparkRuntimeException],
            "STREAMING_STATEFUL_OPERATOR_MISSING_STATE_DIRECTORY",
            "42K03",
            Map("OpsInCurBatchSeq" -> formatPairString(0L -> "dedupe")))
        }
      )
    }
  }

  test("Restart with stateful operator added to previously stateless query triggers error") {
    withTempDir { checkpointDir =>
      val inputData = MemoryStream[Int]

      // Run a stateless streaming query first
      testStream(inputData.toDF().select($"value" * 2 as "doubled"))(
        StartStream(checkpointLocation = checkpointDir.toString),
        AddData(inputData, 1, 2, 3),
        ProcessAllAvailable(),
        AddData(inputData, 1, 2, 3),
        ProcessAllAvailable(),
        StopStream)

      // Delete the state directory if it exists (it shouldn't for stateless query).
      // Wrapped so the test-setup delete bypasses write protection.
      withWritableCheckpoint {
        val stateDir = new Path(checkpointDir.toString, "state")
        val fileManager = CheckpointFileManager.create(stateDir, hadoopConf)
        if (fileManager.exists(stateDir)) {
          fileManager.delete(stateDir)
        }
      }

      // Restart with a stateful operator added - should fail
      testStream(inputData.toDF().dropDuplicates())(
        StartStream(checkpointLocation = checkpointDir.toString),
        AddData(inputData, 4),
        ExpectFailure[SparkRuntimeException] { t =>
          def formatPairString(pair: (Long, String)): String =
            s"(OperatorId: ${pair._1} -> OperatorName: ${pair._2})"

          checkError(
            t.asInstanceOf[SparkRuntimeException],
            "STREAMING_STATEFUL_OPERATOR_MISSING_STATE_DIRECTORY",
            "42K03",
            Map("OpsInCurBatchSeq" -> formatPairString(0L -> "dedupe")))
        }
      )
    }
  }
}
