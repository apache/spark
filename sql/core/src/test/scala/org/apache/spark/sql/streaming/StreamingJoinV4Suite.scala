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

import java.io.File
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files

import org.apache.hadoop.fs.Path
import org.scalatest.Tag

import org.apache.spark.SparkIllegalArgumentException
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.execution.datasources.v2.state.StateSourceOptions
import org.apache.spark.sql.execution.streaming.checkpointing.CheckpointFileManager
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinExec
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinHelper.{JoinStateKeyWatermarkPredicate, JoinStateValueWatermarkPredicate}
import org.apache.spark.sql.execution.streaming.runtime.{MemoryStream, StreamExecution}
import org.apache.spark.sql.execution.streaming.state._
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.tags.StreamingSQLTest
import org.apache.spark.util.Utils

/**
 * Trait that overrides test execution to run with state format version 4.
 * V4 uses timestamp-based indexing with a secondary index and requires
 * RocksDB with virtual column families. The innermost withSQLConf wins,
 * so wrapping the test body overrides the V3 setting from the parent trait.
 */
trait TestWithV4StateFormat extends StreamingJoinSuite {
  override protected def testMode: Mode = Mode.WithVCF

  override def testWithVirtualColumnFamilyJoins(
      testName: String, testTags: Tag*)(testBody: => Any): Unit = {
    super.testWithVirtualColumnFamilyJoins(testName, testTags: _*) {
      withSQLConf(
        SQLConf.STREAMING_JOIN_STATE_FORMAT_VERSION.key -> "4"
      ) {
        testBody
      }
    }
  }
}

@StreamingSQLTest
class StreamingInnerJoinV4Suite
  extends StreamingInnerJoinBase
  with TestWithV4StateFormat {

  import testImplicits._

  test("SPARK-62479: V4 retains an end-first window in a join key") {
    withSQLConf(SQLConf.STREAMING_WATERMARK_READ_WINDOW_END.key -> "true") {
      val leftInput = MemoryStream[(Int, Int)]
      val rightInput = MemoryStream[(Int, Int)]
      val endFirst = struct(
        (timestamp_seconds($"t") + expr("INTERVAL 10 SECONDS")).as("end"),
        timestamp_seconds($"t").as("start"))
      val left = leftInput.toDF().toDF("lk", "t")
        .select($"lk", endFirst.as("lw"))
        .withWatermark("lw", "15 seconds")
      val right = rightInput.toDF().toDF("rk", "t")
        .select($"rk", endFirst.as("rw"))
        .withWatermark("rw", "15 seconds")
      val joined = left.join(right, expr("lk = rk AND lw = rw")).select($"lk", $"rk")

      testStream(joined)(
        AddData(leftInput, (1, 100001)),
        CheckNewAnswer(),
        AddData(rightInput, (9, 100012)),
        CheckNewAnswer(),
        AddData(leftInput, (8, 100012)),
        CheckNewAnswer(),
        AddData(rightInput, (1, 100001)),
        CheckNewAnswer((1, 1)))
    }
  }

  test("SPARK-63077: V4 in foreachBatch that runs a batch in a job of another session keeps " +
      "the readWindowEnd value of the query") {
    val key = SQLConf.STREAMING_WATERMARK_READ_WINDOW_END.key
    val leftInput = MemoryStream[(Int, Int)]
    val rightInput = MemoryStream[(Int, Int)]
    // The end comes first, so the old read takes the start as the event time.
    val endFirst = struct(
      (timestamp_seconds($"t") + expr("INTERVAL 10 SECONDS")).as("end"),
      timestamp_seconds($"t").as("start"))
    val left = leftInput.toDF().toDF("lk", "t")
      .select($"lk", endFirst.as("lw"))
      .withWatermark("lw", "15 seconds")
    val right = rightInput.toDF().toDF("rk", "t")
      .select($"rk", endFirst.as("rw"))
      .withWatermark("rw", "15 seconds")
    val joined = left.join(right, expr("lk = rk AND lw = rw")).select($"lk", $"rk")
    val output = new java.util.concurrent.ConcurrentLinkedQueue[(Int, Int)]()
    withTempDir { checkpoint =>
      // A new query records true in its checkpoint.
      val query = withSQLConf(key -> "true") {
        joined.writeStream
          .option("checkpointLocation", checkpoint.getCanonicalPath)
          .foreachBatch { (batch: DataFrame, _: Long) =>
            // The tasks of the batch run in a job of `spark`, which has the other value.
            spark.createDataFrame(batch.rdd, batch.schema).collect().foreach { row =>
              output.add((row.getInt(0), row.getInt(1)))
            }
          }
          .start()
      }
      try {
        withSQLConf(key -> "false") {
          Seq(leftInput -> (1, 100001), rightInput -> (9, 100012), leftInput -> (8, 100012),
              rightInput -> (1, 100001)).foreach { case (input, row) =>
            input.addData(row)
            query.processAllAvailable()
          }
        }
      } finally {
        query.stop()
      }
    }
    // The watermark is 100007, before the end of window [100001, 100011), so the left row is
    // kept and the right row is not late.
    assert(output.toArray.toSeq === Seq((1, 1)))
  }

  test("SPARK-62479: V4 retains a join key with a null window end") {
    withSQLConf(SQLConf.STREAMING_WATERMARK_READ_WINDOW_END.key -> "true") {
      val leftInput = MemoryStream[(Int, Int)]
      val rightInput = MemoryStream[(Int, Int)]
      val end = when($"t" < 0, lit(null).cast("timestamp")).otherwise(timestamp_seconds($"t"))
      val window = struct(end.as("end"), timestamp_seconds(lit(100)).as("start"))
      val left = leftInput.toDF().toDF("lk", "t")
        .select($"lk", window.as("lw"))
        .withWatermark("lw", "10 seconds")
      val right = rightInput.toDF().toDF("rk", "t")
        .select($"rk", window.as("rw"))
        .withWatermark("rw", "10 seconds")
      val joined = left.join(right, expr("lk = rk AND lw = rw")).select($"lk", $"rk")

      testStream(joined)(
        AddData(leftInput, (1, -1)),
        CheckNewAnswer(),
        AddData(rightInput, (9, 1000)),
        CheckNewAnswer(),
        AddData(leftInput, (8, 1000)),
        CheckNewAnswer(),
        AddData(rightInput, (1, -1)),
        CheckNewAnswer((1, 1)))
    }
  }

  Seq("inner", "left_semi").foreach { joinType =>
    testWithVirtualColumnFamilyJoins(
        s"V4 reusable probes keep the $joinType join matches across batches and a restart") {
      val leftInput = MemoryStream[(Int, Int)]
      val rightInput = MemoryStream[(Int, Int)]
      val left = leftInput.toDF().toDF("leftKey", "time")
        .select($"leftKey", timestamp_seconds($"time").as("leftTime"))
        .withWatermark("leftTime", "1 hour")
      val right = rightInput.toDF().toDF("rightKey", "time")
        .select($"rightKey", timestamp_seconds($"time").as("rightTime"))
        .withWatermark("rightTime", "1 hour")
      val joined = left.join(right,
        expr("leftKey = rightKey AND leftTime >= rightTime - INTERVAL 5 SECONDS " +
          "AND leftTime <= rightTime + INTERVAL 5 SECONDS"), joinType).select($"leftKey")
      val matches = if (joinType == "inner") Seq(Row(3), Row(3), Row(3), Row(3))
        else Seq(Row(3), Row(3))
      withSQLConf(SQLConf.STATE_STORE_ROCKSDB_REUSE_JOIN_PROBE_ITERATORS.key -> "true") {
        testStream(joined)(
          AddData(leftInput, (3, 10), (1, 10), (3, 11)), CheckNewAnswer(),
          AddData(rightInput, (3, 10), (3, 11)), CheckNewAnswer(matches: _*),
          StopStream, StartStream(),
          AddData(rightInput, (1, 10)), CheckNewAnswer(Row(1)),
          AddData(leftInput, (3, 12)),
          CheckNewAnswer((if (joinType == "inner") Seq(Row(3), Row(3)) else Seq(Row(3))): _*)
        )
      }
    }
  }

  test("SPARK-55628: V4 state format is active in execution plan") {
    val input1 = MemoryStream[Int]
    val input2 = MemoryStream[Int]

    val df1 = input1.toDF()
      .select($"value" as "key", timestamp_seconds($"value") as "ts",
        ($"value" * 2) as "leftValue")
      .withWatermark("ts", "10 seconds")
    val df2 = input2.toDF()
      .select($"value" as "key", timestamp_seconds($"value") as "ts",
        ($"value" * 3) as "rightValue")
      .withWatermark("ts", "10 seconds")

    val joined = df1.join(df2, Seq("key"), "inner")

    testStream(joined)(
      AddData(input1, 1),
      CheckAnswer(),
      Execute { q =>
        val joinNodes = q.lastExecution.executedPlan.collect {
          case j: StreamingSymmetricHashJoinExec => j
        }
        assert(joinNodes.length == 1)
        assert(joinNodes.head.stateFormatVersion == 4)
      },
      StopStream
    )
  }

  test("state format version 4 promotes RocksDB merge operator version 1 for new joins") {
    withTempDir { checkpointDir =>
      withSQLConf(SQLConf.STATE_STORE_ROCKSDB_MERGE_OPERATOR_VERSION.key -> "1") {
        val input1 = MemoryStream[Int]
        val input2 = MemoryStream[Int]
        val df1 = input1.toDF().select($"value" as "key", ($"value" * 2) as "leftValue")
        val df2 = input2.toDF().select($"value" as "key", ($"value" * 3) as "rightValue")
        val joined = df1.join(df2, "key")

        def checkMergeOperatorVersion(query: StreamExecution): Unit = {
          val join = query.lastExecution.executedPlan.collectFirst {
            case join: StreamingSymmetricHashJoinExec => join
          }.getOrElse(fail("StreamingSymmetricHashJoinExec not found"))
          assert(join.stateFormatVersion == 4)
          assert(SQLConf.get.getConf(SQLConf.STATE_STORE_ROCKSDB_MERGE_OPERATOR_VERSION) == 1,
            "the guardrail must not mutate the caller's session")
        }

        testStream(joined)(
          StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
          AddData(input1, 1),
          AddData(input2, 1),
          CheckAnswer((1, 2, 3)),
          Execute { query =>
            checkMergeOperatorVersion(query)
            assert(query.offsetLog.getLatest().flatMap(_._2.metadataOpt)
              .flatMap(_.conf.get(SQLConf.STATE_STORE_ROCKSDB_MERGE_OPERATOR_VERSION.key))
              .contains("2"))
          },
          StopStream,
          StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
          AddData(input1, 2),
          AddData(input2, 2),
          CheckNewAnswer((2, 4, 6)),
          Execute(checkMergeOperatorVersion),
          StopStream
        )
      }
    }
  }

  test("state format version 4 rejects an incompatible merge operator in a physical plan") {
    val input1 = MemoryStream[Int]
    val input2 = MemoryStream[Int]
    val joined = input1.toDF().join(input2.toDF(), "value")

    testStream(joined)(
      AddData(input1, 1),
      CheckAnswer(),
      Execute { query =>
        val join = query.lastExecution.executedPlan.collectFirst {
          case join: StreamingSymmetricHashJoinExec => join
        }.getOrElse(fail("StreamingSymmetricHashJoinExec not found"))
        withSQLConf(SQLConf.STATE_STORE_ROCKSDB_MERGE_OPERATOR_VERSION.key -> "1") {
          // New streams promote v1 to v2 before planning. copy() rebuilds this join with the
          // caller's v1 setting so the incompatible-plan validation remains covered.
          val error = intercept[SparkIllegalArgumentException] {
            join.copy()
          }
          checkError(
            exception = error,
            condition = "STREAM_STREAM_JOIN_INCOMPATIBLE_STATE_STORE_CONFIGS",
            sqlState = Some("42K06"),
            parameters = Map(
              "stateFormatVersionConfig" -> SQLConf.STREAMING_JOIN_STATE_FORMAT_VERSION.key,
              "stateFormatVersion" -> "4",
              "mergeOperatorVersionConfig" ->
                SQLConf.STATE_STORE_ROCKSDB_MERGE_OPERATOR_VERSION.key,
              "mergeOperatorVersion" -> "1",
              "requiredMergeOperatorVersion" -> "2"))
        }
      },
      StopStream
    )
  }

  // V4 uses different column families (keyWithTsToValues, tsWithKey)
  // with timestamp-based key encoder specs instead of V3's
  // keyToNumValues/keyWithIndexToValue.
  testWithVirtualColumnFamilyJoins(
    "SPARK-55628: verify V4 state schema writes correct key and " +
      "value schemas for join operator") {
    withTempDir { checkpointDir =>
      val input1 = MemoryStream[Int]
      val input2 = MemoryStream[Int]

      val df1 = input1.toDF()
        .select($"value" as "key", ($"value" * 2) as "leftValue")
      val df2 = input2.toDF()
        .select($"value" as "key", ($"value" * 3) as "rightValue")
      val joined = df1.join(df2, "key")

      val metadataPathPostfix = "state/0/_stateSchema/default"
      val stateSchemaPath =
        new Path(checkpointDir.toString, s"$metadataPathPostfix")
      val hadoopConf = spark.sessionState.newHadoopConf()
      val fm =
        CheckpointFileManager.create(stateSchemaPath, hadoopConf)

      val keySchemaWithTimestamp = new StructType()
        .add("field0", IntegerType)
        .add("__event_time", LongType)

      val leftValueSchema: StructType = new StructType()
        .add("key", IntegerType)
        .add("leftValue", IntegerType)
        .add("matched", BooleanType)
      val rightValueSchema: StructType = new StructType()
        .add("key", IntegerType)
        .add("rightValue", IntegerType)
        .add("matched", BooleanType)

      val dummyValueSchema =
        StructType(Array(StructField("__dummy__", NullType)))

      val schemaLeftPrimary = StateStoreColFamilySchema(
        "left-keyWithTsToValues", 0,
        keySchemaWithTimestamp, 0, leftValueSchema,
        Some(TimestampAsPostfixKeyStateEncoderSpec(
          keySchemaWithTimestamp)),
        None
      )
      val schemaLeftSecondary = StateStoreColFamilySchema(
        "left-tsWithKey", 0,
        keySchemaWithTimestamp, 0, dummyValueSchema,
        Some(TimestampAsPrefixKeyStateEncoderSpec(
          keySchemaWithTimestamp)),
        None
      )
      val schemaRightPrimary = StateStoreColFamilySchema(
        "right-keyWithTsToValues", 0,
        keySchemaWithTimestamp, 0, rightValueSchema,
        Some(TimestampAsPostfixKeyStateEncoderSpec(
          keySchemaWithTimestamp)),
        None
      )
      val schemaRightSecondary = StateStoreColFamilySchema(
        "right-tsWithKey", 0,
        keySchemaWithTimestamp, 0, dummyValueSchema,
        Some(TimestampAsPrefixKeyStateEncoderSpec(
          keySchemaWithTimestamp)),
        None
      )

      testStream(joined)(
        StartStream(
          checkpointLocation = checkpointDir.getCanonicalPath),
        AddData(input1, 1),
        CheckAnswer(),
        AddData(input2, 1, 10),
        CheckNewAnswer((1, 2, 3)),
        Execute { q =>
          val schemaFilePath =
            fm.list(stateSchemaPath).toSeq.head.getPath
          val providerId = StateStoreProviderId(
            StateStoreId(checkpointDir.getCanonicalPath, 0, 0),
            q.lastProgress.runId
          )
          val checker = new StateSchemaCompatibilityChecker(
            providerId,
            hadoopConf,
            List(schemaFilePath)
          )
          val colFamilySeq = checker.readSchemaFile()
          assert(colFamilySeq.length == 4)
          assert(colFamilySeq.map(_.toString).toSet == Set(
            schemaLeftPrimary, schemaLeftSecondary,
            schemaRightPrimary, schemaRightSecondary
          ).map(_.toString))
        },
        StopStream
      )
    }
  }

  private def readStateStore(checkpointLoc: String, storeName: String): Long = {
    spark.read.format("statestore")
      .option(StateSourceOptions.PATH, checkpointLoc)
      .option(StateSourceOptions.STORE_NAME, storeName)
      .load()
      .count()
  }

  testWithVirtualColumnFamilyJoins(
    "SPARK-56406: secondary index is not populated for join without event time") {
    withTempDir { checkpointDir =>
      val input1 = MemoryStream[Int]
      val input2 = MemoryStream[Int]

      val df1 = input1.toDF()
        .select($"value" as "key", ($"value" * 2) as "leftValue")
      val df2 = input2.toDF()
        .select($"value" as "key", ($"value" * 3) as "rightValue")
      val joined = df1.join(df2, "key")

      testStream(joined)(
        StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
        AddData(input1, 1, 2, 3),
        CheckAnswer(),
        AddData(input2, 1, 2),
        CheckNewAnswer((1, 2, 3), (2, 4, 6)),
        Execute { _ =>
          val checkpointLoc = checkpointDir.getCanonicalPath

          assert(readStateStore(checkpointLoc, "left-keyWithTsToValues") > 0,
            "left primary store should have rows")
          assert(readStateStore(checkpointLoc, "right-keyWithTsToValues") > 0,
            "right primary store should have rows")

          assert(readStateStore(checkpointLoc, "left-tsWithKey") === 0,
            "left secondary index should be empty without event time")
          assert(readStateStore(checkpointLoc, "right-tsWithKey") === 0,
            "right secondary index should be empty without event time")
        },
        StopStream
      )
    }
  }

  testWithVirtualColumnFamilyJoins(
    "SPARK-56406: secondary index populated on both sides when watermark is on join key") {
    withTempDir { checkpointDir =>
      val input1 = MemoryStream[(Int, Int)]
      val input2 = MemoryStream[(Int, Int)]

      val df1 = input1.toDF().toDF("key", "time")
        .select($"key", timestamp_seconds($"time") as "ts", ($"key" * 2) as "leftValue")
        .withWatermark("ts", "10 seconds")
      val df2 = input2.toDF().toDF("key", "time")
        .select($"key", timestamp_seconds($"time") as "ts", ($"key" * 3) as "rightValue")
      // Only left side has watermark; ts is part of the join key, so
      // joinKeyOrdinalForWatermark is defined -> hasEventTime = true for both sides.

      val joined = df1.join(df2, Seq("key", "ts"))
        .select($"key", $"ts".cast("long"), $"leftValue", $"rightValue")

      testStream(joined)(
        StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
        // Use ts=20 for the row we expect to join against input2.
        // withWatermark("ts", "10 seconds") causes batch 0 to advance the watermark to
        // max(ts) - 10s = 10s. Because watermark-based cleanup is enabled,
        // MicroBatchExecution fires a no-data batch (shouldRunAnotherBatch) after
        // batch 0 that evicts any state rows with ts <= 10 (inclusive). Keeping
        // ts=20 > 10 ensures the row survives that eviction so the input2 row in
        // the following batch can match it.
        AddData(input1, (1, 20), (2, 10)),
        CheckAnswer(),
        AddData(input2, (1, 20)),
        CheckNewAnswer((1, 20, 2, 3)),
        Execute { _ =>
          val checkpointLoc = checkpointDir.getCanonicalPath

          assert(readStateStore(checkpointLoc, "left-keyWithTsToValues") > 0,
            "left primary store should have rows")
          assert(readStateStore(checkpointLoc, "right-keyWithTsToValues") > 0,
            "right primary store should have rows")

          // Both secondary indexes should be populated because joinKeyOrdinalForWatermark
          // is defined (watermark on join key applies to both sides).
          assert(readStateStore(checkpointLoc, "left-tsWithKey") > 0,
            "left secondary index should be populated when watermark is on join key")
          assert(readStateStore(checkpointLoc, "right-tsWithKey") > 0,
            "right secondary index should be populated when watermark is on join key")
        },
        StopStream
      )
    }
  }

  testWithVirtualColumnFamilyJoins(
    "SPARK-56406: secondary index only populated on watermarked side for time interval join") {
    withTempDir { checkpointDir =>
      val leftInput = MemoryStream[(Int, Int)]
      val rightInput = MemoryStream[(Int, Int)]

      val df1 = leftInput.toDF().toDF("leftKey", "time")
        .select($"leftKey", timestamp_seconds($"time") as "leftTime",
          ($"leftKey" * 2) as "leftValue")
        .withWatermark("leftTime", "10 seconds")
      val df2 = rightInput.toDF().toDF("rightKey", "time")
        .select($"rightKey", timestamp_seconds($"time") as "rightTime",
          ($"rightKey" * 3) as "rightValue")
      // Only left side has watermark; watermark is on a value column, not the join key.
      // joinKeyOrdinalForWatermark is None -> only left has hasEventTime = true.
      // Neither side can actually evict: the left state watermark is derived from the right
      // side's watermark via the join condition, which is absent here. The left secondary
      // index is populated but never used for eviction.

      val joined = df1.join(df2,
        expr("leftKey = rightKey AND " +
          "leftTime BETWEEN rightTime - interval 5 seconds AND rightTime + interval 5 seconds"))
        .select($"leftKey", $"leftTime".cast("int"), $"rightTime".cast("int"))

      testStream(joined)(
        StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
        AddData(leftInput, (1, 10), (2, 20)),
        CheckAnswer(),
        AddData(rightInput, (1, 12)),
        CheckNewAnswer((1, 10, 12)),
        Execute { _ =>
          val checkpointLoc = checkpointDir.getCanonicalPath

          assert(readStateStore(checkpointLoc, "left-keyWithTsToValues") > 0,
            "left primary store should have rows")
          assert(readStateStore(checkpointLoc, "right-keyWithTsToValues") > 0,
            "right primary store should have rows")

          // Left has watermark on a value column -> hasEventTime = true, secondary index populated.
          assert(readStateStore(checkpointLoc, "left-tsWithKey") > 0,
            "left secondary index should be populated (watermark on left value column)")
          // Right has no watermark -> hasEventTime = false, secondary index empty.
          assert(readStateStore(checkpointLoc, "right-tsWithKey") === 0,
            "right secondary index should be empty (no watermark on right side)")
        },
        StopStream
      )
    }
  }

  test("prevStateWatermark must be None in the first batch") {
    // Regression test for the IncrementalExecution guard: in the first batch of a run
    // isFirstBatch is true, so eventTimeWatermarkForLateEvents must NOT be passed to
    // getStateWatermarkPredicates.  Without the guard the watermark
    // propagation framework yields Some(0) even in batch 0, which would cause
    // scanEvictedKeys to skip state entries at timestamp 0.
    val input1 = MemoryStream[(Int, Int)]
    val input2 = MemoryStream[(Int, Int)]

    val df1 = input1.toDF().toDF("key", "time")
      .select($"key", timestamp_seconds($"time") as "leftTime",
        ($"key" * 2) as "leftValue")
      .withWatermark("leftTime", "10 seconds")
    val df2 = input2.toDF().toDF("key", "time")
      .select($"key", timestamp_seconds($"time") as "rightTime",
        ($"key" * 3) as "rightValue")
      .withWatermark("rightTime", "10 seconds")

    val joined = df1.join(df2,
      df1("key") === df2("key") &&
        expr("leftTime >= rightTime - interval 5 seconds " +
          "AND leftTime <= rightTime + interval 5 seconds"),
      "inner")
      .select(df1("key"), $"leftTime".cast("long"), $"leftValue", $"rightValue")

    def extractPrevWatermarks(q: StreamExecution): (Option[Long], Option[Long]) = {
      val joinExec = q.lastExecution.executedPlan.collect {
        case j: StreamingSymmetricHashJoinExec => j
      }.head
      val leftPrev = joinExec.stateWatermarkPredicates.left.flatMap {
        case p: JoinStateKeyWatermarkPredicate => p.prevStateWatermark
        case p: JoinStateValueWatermarkPredicate => p.prevStateWatermark
      }
      val rightPrev = joinExec.stateWatermarkPredicates.right.flatMap {
        case p: JoinStateKeyWatermarkPredicate => p.prevStateWatermark
        case p: JoinStateValueWatermarkPredicate => p.prevStateWatermark
      }
      (leftPrev, rightPrev)
    }

    testStream(joined)(
      // First batch: prevStateWatermark must be None on both sides.
      MultiAddData(input1, (1, 5))(input2, (1, 5)),
      CheckNewAnswer((1, 5, 2, 3)),
      Execute { q =>
        val (leftPrev, rightPrev) = extractPrevWatermarks(q)
        assert(leftPrev.isEmpty,
          s"Left prevStateWatermark should be None in the first batch, got $leftPrev")
        assert(rightPrev.isEmpty,
          s"Right prevStateWatermark should be None in the first batch, got $rightPrev")
      },

      // Second batch: after watermark advances, prevStateWatermark should be set.
      MultiAddData(input1, (2, 30))(input2, (2, 30)),
      CheckNewAnswer((2, 30, 4, 6)),
      Execute { q =>
        val (leftPrev, rightPrev) = extractPrevWatermarks(q)
        assert(leftPrev.isDefined,
          "Left prevStateWatermark should be defined after the first batch")
        assert(rightPrev.isDefined,
          "Right prevStateWatermark should be defined after the first batch")
      },
      StopStream
    )
  }

  test("SPARK-56402: prevStateWatermark must be None under legacy single-watermark propagator " +
    "(STATEFUL_OPERATOR_ALLOW_MULTIPLE = false)") {
    // Guards against the propagator-type bug: in legacy single-watermark mode
    // (STATEFUL_OPERATOR_ALLOW_MULTIPLE = false), lateEvents == eviction for the
    // same batch. If we naively thread `eventTimeWatermarkForLateEvents` as
    // `prevStateWatermark`, the eviction scan range collapses to (wm, wm] = empty
    // from batch 2 onward, silently skipping every eligible eviction.
    // IncrementalExecution must fall back to None in legacy mode.
    withSQLConf(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> "false") {
      val input1 = MemoryStream[(Int, Int)]
      val input2 = MemoryStream[(Int, Int)]

      val df1 = input1.toDF().toDF("key", "time")
        .select($"key", timestamp_seconds($"time") as "leftTime",
          ($"key" * 2) as "leftValue")
        .withWatermark("leftTime", "10 seconds")
      val df2 = input2.toDF().toDF("key", "time")
        .select($"key", timestamp_seconds($"time") as "rightTime",
          ($"key" * 3) as "rightValue")
        .withWatermark("rightTime", "10 seconds")

      val joined = df1.join(df2,
        df1("key") === df2("key") &&
          expr("leftTime >= rightTime - interval 5 seconds " +
            "AND leftTime <= rightTime + interval 5 seconds"),
        "inner")
        .select(df1("key"), $"leftTime".cast("long"), $"leftValue", $"rightValue")

      def extractPrevWatermarks(q: StreamExecution): (Option[Long], Option[Long]) = {
        val joinExec = q.lastExecution.executedPlan.collect {
          case j: StreamingSymmetricHashJoinExec => j
        }.head
        val leftPrev = joinExec.stateWatermarkPredicates.left.flatMap {
          case p: JoinStateKeyWatermarkPredicate => p.prevStateWatermark
          case p: JoinStateValueWatermarkPredicate => p.prevStateWatermark
        }
        val rightPrev = joinExec.stateWatermarkPredicates.right.flatMap {
          case p: JoinStateKeyWatermarkPredicate => p.prevStateWatermark
          case p: JoinStateValueWatermarkPredicate => p.prevStateWatermark
        }
        (leftPrev, rightPrev)
      }

      testStream(joined)(
        MultiAddData(input1, (1, 5))(input2, (1, 5)),
        CheckNewAnswer((1, 5, 2, 3)),

        // Batch 2+: even though this is no longer the first batch of the run, legacy
        // mode must keep prevStateWatermark = None to avoid collapsing the eviction
        // scan range.
        MultiAddData(input1, (2, 30))(input2, (2, 30)),
        CheckNewAnswer((2, 30, 4, 6)),
        Execute { q =>
          val (leftPrev, rightPrev) = extractPrevWatermarks(q)
          assert(leftPrev.isEmpty,
            s"Left prevStateWatermark must be None under legacy propagator, got $leftPrev")
          assert(rightPrev.isEmpty,
            s"Right prevStateWatermark must be None under legacy propagator, got $rightPrev")
        },
        StopStream
      )
    }
  }
}

@StreamingSQLTest
class StreamingOuterJoinV4Suite
  extends StreamingOuterJoinBase
  with TestWithV4StateFormat {

  import testImplicits._

  for (history <- Seq("continuous", "restart")) {
    test(s"V4 eviction includes newly admitted rows below the previous bound, $history") {
      val leftInput = MemoryStream[(Int, Int)]
      val rightInput = MemoryStream[(Int, Int)]
      val left = leftInput.toDF().toDF("leftKey", "time")
        .select($"leftKey", timestamp_seconds($"time").as("leftTime"))
        .withWatermark("leftTime", "0 seconds")
      val right = rightInput.toDF().toDF("rightKey", "time")
        .select($"rightKey", timestamp_seconds($"time").as("rightTime"))
        .withWatermark("rightTime", "0 seconds")
      val joined = left.join(right,
        expr("leftKey = rightKey AND leftTime > rightTime + INTERVAL 5 SECONDS"),
        "left_outer")
        .select($"leftKey", $"rightKey", $"leftTime".cast("long"), $"rightTime".cast("long"))

      withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
        withTempDir { checkpointDir =>
          val start = StartStream(checkpointLocation = checkpointDir.getCanonicalPath)
          // All watermarks below are in seconds. inputW is the minimum of the two sides'
          // maximum event times before the batch and drives eviction. Late input uses the
          // previous batch's inputW. The condition gives leftStateW = inputW + 5, but no
          // rightStateW: old right rows can still match future left rows.
          val setup = Seq(start,
            // Batch 1: inputW = 0, leftStateW = 5, rightStateW = None.
            MultiAddData(leftInput, (9, 20))(rightInput, (9, 10)),
            CheckNewAnswer(Row(9, 9, 20, 10)),
            // Batch 2: inputW = 10, leftStateW = 15, rightStateW = None.
            AddData(rightInput, (2, 20)), CheckNewAnswer()) ++
            (if (history == "restart") Seq(StopStream, start) else Nil)
          // Batch 3: inputW = 20, leftStateW = 25, rightStateW = None.
          // Late input uses inputW = 10 from batch 2, so the 12-second row is accepted.
          // The old scan started above batch 2's leftStateW = 15, skipping this row.
          testStream(joined)((setup ++ Seq(
            MultiAddData(leftInput, (1, 12))(rightInput, (2, 30)),
            CheckNewAnswer(Row(1, null, 12, null)),
            // Batch 4: inputW = 20, leftStateW = 25, rightStateW = None. No duplicate output.
            AddData(rightInput, (2, 50)), CheckNewAnswer(), StopStream)): _*)
        }
      }
    }
  }

  // Spark 4.3.0 wrote this checkpoint with state format 4, the RocksDB state store and 1 shuffle
  // partition, in two micro-batches of the left input: key 1 at t + 1, then key 2 at t + 5,
  // where t = 1700000000. Its window struct has end first, as JSON schema inference orders the
  // fields, and 4.3.0 indexed each row by the second field, start. Its offset log has no
  // readWindowEnd, so the restart reads false, keeps that index and gives the 4.3.0 answer: both
  // keys match. Reading the window end instead would look the rows up by end, miss both matches
  // and later emit all four rows as unmatched.
  test("SPARK-62947: a join on an end-first window struct restarts from a Spark 4.3.0 " +
      "checkpoint as Spark 4.3.0 does") {
    val t = 1700000000
    withTempDir { checkpoint =>
      val resource = getClass.getResource(
        "/structured-streaming/checkpoint-version-4.3.0-window-watermark-join-v4-end-first/").toURI
      Utils.copyDirectory(new File(resource), checkpoint)
      // The bundled operator metadata names its state schema file under the placeholder directory
      // /checkpoint. Point it at the schema file of the copy, so that the restart checks the state
      // against the Spark 4.3.0 schema.
      val root = new Path(checkpoint.toURI).toString.stripSuffix("/")
      val bundledSchema =
        s"$root/state/0/_stateSchema/default/0_f594a6a0-bed7-4176-a7ac-f935c6fef388"
      val metadataDir = new File(checkpoint, "state/0/_metadata/v2")
      def metadataFiles: Seq[File] =
        metadataDir.listFiles().filter(f => f.isFile && !f.getName.startsWith(".")).toSeq
      metadataFiles.foreach { file =>
        val metadata = new String(Files.readAllBytes(file.toPath), UTF_8)
        val updated = metadata.replace("file:/checkpoint/", s"$root/")
        assert(updated != metadata, s"No state schema file is named in $file")
        Files.write(file.toPath, updated.getBytes(UTF_8))
      }
      // Each operator metadata file names exactly the bundled state schema file.
      def assertBundledSchema(): Unit = metadataFiles.foreach { file =>
        val metadata = new String(Files.readAllBytes(file.toPath), UTF_8)
        val schemaFiles = """"stateSchemaFilePaths":\[([^\]]*)\]""".r
          .findAllMatchIn(metadata).flatMap(_.group(1).split(",")).map(_.trim.stripPrefix("\"")
          .stripSuffix("\"")).toSeq
        assert(schemaFiles == Seq(bundledSchema), s"$file names $schemaFiles")
      }
      assertBundledSchema()
      val leftInput = MemoryStream[(Int, Int)]
      val rightInput = MemoryStream[(Int, Int)]
      def side(input: MemoryStream[(Int, Int)], p: String): DataFrame = {
        val start = timestamp_seconds($"t" - $"t" % 10)
        input.toDF().toDF(s"${p}k", "t")
          .select($"${p}k", struct((start + expr("INTERVAL 10 SECONDS")).as("end"),
            start.as("start")).as(s"${p}w"), $"t".as(s"${p}t"))
          .withWatermark(s"${p}w", "20 seconds")
      }
      val joined = side(leftInput, "l").join(side(rightInput, "r"),
          expr("lk = rk AND lw = rw"), "full_outer")
        .select($"lk", $"lt", $"rk", $"rt")
      leftInput.addData((1, t + 1))
      leftInput.addData((2, t + 5))
      testStream(joined)(
        StartStream(checkpointLocation = checkpoint.getCanonicalPath),
        AddData(rightInput, (1, t + 3), (2, t + 7)),
        CheckNewAnswer(Row(1, t + 1, 1, t + 3), Row(2, t + 5, 2, t + 7)),
        MultiAddData(leftInput, (9, t + 100))(rightInput, (8, t + 100)),
        CheckNewAnswer(),
        AddData(leftInput, (7, t + 101)),
        CheckNewAnswer(),
        AddData(leftInput, (6, t + 300)),
        CheckNewAnswer(),
        Execute { q =>
          val metadata = q.offsetLog.getLatest().get._2.metadataOpt.get
          assert(metadata.conf.get(SQLConf.STREAMING_WATERMARK_READ_WINDOW_END.key)
            .contains("false"))
        },
        StopStream)
      // The restart kept the bundled schema, as the state is unchanged since Spark 4.3.0.
      assertBundledSchema()
    }
  }
}

@StreamingSQLTest
class StreamingFullOuterJoinV4Suite
  extends StreamingFullOuterJoinBase
  with TestWithV4StateFormat

@StreamingSQLTest
class StreamingLeftSemiJoinV4Suite
  extends StreamingLeftSemiJoinBase
    with TestWithV4StateFormat
