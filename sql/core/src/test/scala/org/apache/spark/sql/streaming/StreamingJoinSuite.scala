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
import java.lang.{Integer => JInteger}
import java.sql.Timestamp
import java.time.{LocalDateTime, ZoneId}
import java.util.{Locale, UUID}

import scala.util.Random

import org.apache.hadoop.fs.Path
import org.scalactic.source.Position
import org.scalatest.{BeforeAndAfter, Tag}

import org.apache.spark.SparkUnsupportedOperationException
import org.apache.spark.scheduler.ExecutorCacheTaskLocation
import org.apache.spark.sql.{AnalysisException, Column, DataFrame, Row, SparkSession}
import org.apache.spark.sql.TestingUDT.NullUDT
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, Expression}
import org.apache.spark.sql.catalyst.plans.{LeftOuter, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical.EventTimeWatermark
import org.apache.spark.sql.catalyst.plans.physical.HashPartitioning
import org.apache.spark.sql.catalyst.util.stringToFile
import org.apache.spark.sql.execution.datasources.v2.state.StateSourceOptions
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.execution.streaming.checkpointing.{CheckpointFileManager, OffsetMap, OffsetSeq, OffsetSeqLog}
import org.apache.spark.sql.execution.streaming.operators.stateful.{StatefulOperatorStateInfo, StateStoreSaveExec}
import org.apache.spark.sql.execution.streaming.operators.stateful.join.{StreamingSymmetricHashJoinExec, StreamingSymmetricHashJoinHelper}
import org.apache.spark.sql.execution.streaming.runtime.{MemoryStream, StreamExecution}
import org.apache.spark.sql.execution.streaming.state._
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BooleanType, IntegerType, LongType, StructType}
import org.apache.spark.tags.StreamingSQLTest
import org.apache.spark.util.Utils

abstract class StreamingJoinSuite
  extends StreamTest with StateStoreMetricsTest with BeforeAndAfter {

  sealed trait Mode
  object Mode {
    case object WithVCF extends Mode
    case object WithoutVCF extends Mode
  }

  protected def testMode: Mode

  /** Dispatches each test to VCF or non-VCF mode based on [[testMode]]. */
  override protected def test(testName: String, testTags: Tag*)(testBody: => Any)(
    implicit pos: Position): Unit = {
    testMode match {
      case Mode.WithVCF =>
        // Test with VCF with changelog checkpointing enabled and disabled.
        // Since VCF requires RocksDB, we only test with RocksDB here.
        Seq("false", "true").foreach { enabled =>
          testWithVirtualColumnFamilyJoins(
            testName + s" (with changelog checkpointing = $enabled)", testTags: _*) {
            withSQLConf(
              "spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled" -> enabled
            ) {
              testBody
            }
          }
        }
      case Mode.WithoutVCF =>
        // Test with both RocksDB and HDFS state store providers without VCF.
        val providers = Seq(
          classOf[RocksDBStateStoreProvider].getName,
          classOf[HDFSBackedStateStoreProvider].getName
        )
        providers.foreach { provider =>
          testWithoutVirtualColumnFamilyJoins(testName + s" (with $provider)", testTags: _*) {
            withSQLConf(
              SQLConf.STATE_STORE_PROVIDER_CLASS.key -> provider
            ) {
              testBody
            }
          }
        }
    }
  }

  def testWithVirtualColumnFamilyJoins(testName: String, testTags: Tag*)(
    testBody: => Any): Unit = {
    if (testMode == Mode.WithVCF) {
      super.test(testName + " (with virtual column family joins)", testTags: _*) {
        withSQLConf(
          SQLConf.STREAMING_JOIN_STATE_FORMAT_VERSION.key -> "3",
          SQLConf.STATE_STORE_PROVIDER_CLASS.key -> classOf[RocksDBStateStoreProvider].getName
        ) {
          testBody
        }
      }
    }
  }

  def testWithoutVirtualColumnFamilyJoins(testName: String, testTags: Tag*)(
    testBody: => Any): Unit = {
    if (testMode == Mode.WithoutVCF) {
      super.test(testName + " (without virtual column family joins)", testTags: _*) {
        withSQLConf(SQLConf.STREAMING_JOIN_STATE_FORMAT_VERSION.key -> "2") {
          testBody
        }
      }
    }
  }

  protected def testWithAppendAndUpdate(testName: String, testTags: Tag*)(
      testBody: OutputMode => Any): Unit = {
    Seq(OutputMode.Append(), OutputMode.Update()).foreach { outputMode =>
      test(s"$testName - $outputMode", testTags: _*)(testBody(outputMode))
    }
  }

  import testImplicits._

  before {
    SparkSession.setActiveSession(spark)  // set this before force initializing 'joinExec'
    spark.streams.stateStoreCoordinator   // initialize the lazy coordinator
  }

  after {
    StateStore.stop()
  }

  protected def setupStream(prefix: String, multiplier: Int): (MemoryStream[Int], DataFrame) = {
    val input = MemoryStream[Int]
    val df = input.toDF()
      .select(
        $"value" as "key",
        timestamp_seconds($"value")  as s"${prefix}Time",
        ($"value" * multiplier) as s"${prefix}Value")
      .withWatermark(s"${prefix}Time", "10 seconds")

    (input, df)
  }

  protected def setupWindowedJoin(joinType: String)
    : (MemoryStream[Int], MemoryStream[Int], DataFrame) = {

    val (input1, df1) = setupStream("left", 2)
    val (input2, df2) = setupStream("right", 3)
    val windowed1 = df1
      .select($"key", window($"leftTime", "10 second"), $"leftValue")
    val windowed2 = df2
      .select($"key", window($"rightTime", "10 second"), $"rightValue")
    val joined = windowed1.join(windowed2, Seq("key", "window"), joinType)
    val select = if (joinType == "left_semi") {
      joined.select($"key", $"window.end".cast("long"), $"leftValue")
    } else {
      joined.select($"key", $"window.end".cast("long"), $"leftValue",
        $"rightValue")
    }

    (input1, input2, select)
  }

  protected def setupWindowedJoinWithLeftCondition(joinType: String)
    : (MemoryStream[Int], MemoryStream[Int], DataFrame) = {

    val (leftInput, df1) = setupStream("left", 2)
    val (rightInput, df2) = setupStream("right", 3)
    // Use different schemas to ensure the null row is being generated from the correct side.
    val left = df1.select($"key", window($"leftTime", "10 second"),
      $"leftValue")
    val right = df2.select($"key", window($"rightTime", "10 second"),
      $"rightValue".cast("string"))

    val joined = left.join(
      right,
      left("key") === right("key")
        && left("window") === right("window")
        && $"leftValue" > 4,
      joinType)

    val select = if (joinType == "left_semi") {
      joined.select(left("key"), left("window.end").cast("long"), $"leftValue")
    } else if (joinType == "left_outer") {
      joined.select(left("key"), left("window.end").cast("long"), $"leftValue",
        $"rightValue")
    } else if (joinType == "right_outer") {
      joined.select(right("key"), right("window.end").cast("long"), $"leftValue",
        $"rightValue")
    } else {
      joined.select(left("key"), left("window.end").cast("long"), $"leftValue",
        right("key"), right("window.end").cast("long"), $"rightValue")
    }

    (leftInput, rightInput, select)
  }

  protected def setupWindowedJoinWithRightCondition(joinType: String)
    : (MemoryStream[Int], MemoryStream[Int], DataFrame) = {

    val (leftInput, df1) = setupStream("left", 2)
    val (rightInput, df2) = setupStream("right", 3)
    // Use different schemas to ensure the null row is being generated from the correct side.
    val left = df1.select($"key", window($"leftTime", "10 second"),
      $"leftValue")
    val right = df2.select($"key", window($"rightTime", "10 second"),
      $"rightValue".cast("string"))

    val joined = left.join(
      right,
      left("key") === right("key")
        && left("window") === right("window")
        && $"rightValue".cast("int") > 7,
      joinType)

    val select = if (joinType == "left_semi") {
      joined.select(left("key"), left("window.end").cast("long"), $"leftValue")
    } else if (joinType == "left_outer") {
      joined.select(left("key"), left("window.end").cast("long"), $"leftValue",
        $"rightValue")
    } else if (joinType == "right_outer") {
      joined.select(right("key"), right("window.end").cast("long"), $"leftValue",
        $"rightValue")
    } else {
      joined.select(left("key"), left("window.end").cast("long"), $"leftValue",
        right("key"), right("window.end").cast("long"), $"rightValue")
    }

    (leftInput, rightInput, select)
  }

  protected def setupJoinWithRangeCondition(
      joinType: String,
      watermark: String = "10 seconds",
      lowerBound: String = "interval 5 seconds",
      upperBound: String = "interval 5 seconds")
    : (MemoryStream[(Int, Int)], MemoryStream[(Int, Int)], DataFrame) = {

    val leftInput = MemoryStream[(Int, Int)]
    val rightInput = MemoryStream[(Int, Int)]

    val df1 = leftInput.toDF().toDF("leftKey", "time")
      .select($"leftKey", timestamp_seconds($"time") as "leftTime",
        ($"leftKey" * 2) as "leftValue")
      .withWatermark("leftTime", watermark)

    val df2 = rightInput.toDF().toDF("rightKey", "time")
      .select($"rightKey", timestamp_seconds($"time") as "rightTime",
        ($"rightKey" * 3) as "rightValue")
      .withWatermark("rightTime", watermark)

    val joined =
      df1.join(
        df2,
        expr("leftKey = rightKey AND " +
          s"leftTime BETWEEN rightTime - $lowerBound AND rightTime + $upperBound"),
        joinType)

    val select = if (joinType == "left_semi") {
      joined.select($"leftKey", $"leftTime".cast("int"))
    } else {
      joined.select($"leftKey", $"rightKey", $"leftTime".cast("int"),
        $"rightTime".cast("int"))
    }

    (leftInput, rightInput, select)
  }

  protected def setupSelfJoin(joinType: String)
    : (MemoryStream[(Int, Long)], DataFrame) = {

    val inputStream = MemoryStream[(Int, Long)]

    val df = inputStream.toDS()
      .select(col("_1").as("value"), timestamp_seconds($"_2").as("timestamp"))

    val leftStream = df.select(col("value").as("leftId"), col("timestamp").as("leftTime"))

    val rightStream = df
      // Introduce misses for ease of debugging
      .where(col("value") % 2 === 0)
      .select(col("value").as("rightId"), col("timestamp").as("rightTime"))

    val joined = leftStream
      .withWatermark("leftTime", "5 seconds")
      .join(
        rightStream.withWatermark("rightTime", "5 seconds"),
        expr("leftId = rightId AND rightTime >= leftTime AND " +
          "rightTime <= leftTime + interval 5 seconds"),
        joinType)

    val select = if (joinType == "left_semi") {
      joined.select(col("leftId"), col("leftTime").cast("int"))
    } else {
      joined.select(col("leftId"), col("leftTime").cast("int"),
        col("rightId"), col("rightTime").cast("int"))
    }

    (inputStream, select)
  }

  protected class JoinRestartInput(dir: File, keyType: String = "INT") {
    private val leftDir = new File(dir, "left")
    private val rightDir = new File(dir, "right")
    assert(leftDir.mkdir() && rightDir.mkdir())
    val left: DataFrame = spark.readStream.schema(s"lk $keyType, lv INT").csv(leftDir.toString)
    val right: DataFrame = spark.readStream.schema(s"rk $keyType, rv INT").csv(rightDir.toString)

    def start(widen: Boolean = true): StartStream = StartStream(
      checkpointLocation = new File(dir, "checkpoint").getCanonicalPath,
      additionalConfs = Map(SQLConf.STATEFUL_OPERATOR_ALWAYS_NULLABLE_OUTPUT.key -> widen.toString))

    def addBatch(leftRows: String, rightRows: String): Unit = {
      val file = UUID.randomUUID().toString
      stringToFile(new File(leftDir, file), leftRows)
      stringToFile(new File(rightDir, file), rightRows)
    }
  }

  protected def assertStateStoreRows(
      opId: Long,
      joinSide: String,
      expectedRows: Seq[Row])(projFn: DataFrame => DataFrame): AssertOnQuery = Execute { q =>
    val checkpointLoc = q.resolvedCheckpointRoot

    // just make sure the query have no leftover data
    q.processAllAvailable()

    // By default, it reads the state store from latest committed batch.
    val stateStoreDf = spark.read.format("statestore")
      .option(StateSourceOptions.JOIN_SIDE, joinSide)
      .option(StateSourceOptions.PATH, checkpointLoc)
      .option(StateSourceOptions.OPERATOR_ID, opId)
      .load()

    val projectedDf = projFn(stateStoreDf)
    checkAnswer(projectedDf, expectedRows)
  }
}

abstract class StreamingInnerJoinBase extends StreamingJoinSuite {

  import testImplicits._

  for (widen <- Seq(true, false)) {
    test(s"SPARK-63373: filter on restart with join state nullability widening pinned $widen") {
      withTempDir { dir =>
        val input = new JoinRestartInput(dir)
        def joined(right: DataFrame): DataFrame = input.left
          .join(right, expr("lk = rk AND (lv > rv OR lv = 2)")).select("lv", "rv")

        input.addBatch("7,1", "7,\n7,0")
        testStream(joined(input.right))(
          input.start(widen), ProcessAllAvailable(), CheckNewAnswer(Row(1, 0)), StopStream)

        input.addBatch("7,3\n7,2", "8,1")
        val expected = if (widen) {
          Seq(Row(3, 0), Row(2, 0), Row(2, null))
        } else {
          // The legacy binding reads the stored null as a second zero.
          Seq(Row(3, 0), Row(3, 0), Row(2, 0), Row(2, 0))
        }
        // Request the opposite value on restart to verify that the batch 0 setting wins.
        testStream(joined(input.right.filter($"rv".isNotNull)))(
          input.start(!widen), ProcessAllAvailable(), CheckNewAnswerRows(expected), StopStream)
      }
    }
  }

  test("SPARK-63373: a stored left null survives a match and a subsequent state read") {
    withTempDir { dir =>
      val input = new JoinRestartInput(dir)
      def joined(left: DataFrame): DataFrame = left
        .join(input.right, expr("lk = rk AND (rv > lv OR rv = 2)")).select("lv", "rv")

      input.addBatch("7,\n7,0", "7,1")
      testStream(joined(input.left))(
        input.start(), ProcessAllAvailable(), CheckNewAnswer(Row(0, 1)), StopStream)

      input.addBatch("8,1", "7,3\n7,2")
      testStream(joined(input.left.filter($"lv".isNotNull)))(
        input.start(), ProcessAllAvailable(), CheckNewAnswer(Row(0, 3), Row(0, 2), Row(null, 2)),
        // Formats 2 and 3 rewrite the previously unmatched null row to set its matched flag.
        StreamProgressLockedActions(Seq(Execute { _ => input.addBatch("9,1", "7,2") })),
        ProcessAllAvailable(), CheckNewAnswer(Row(null, 2), Row(0, 2)), StopStream)
    }
  }

  Seq((false, false), (false, true), (true, false)).foreach { case (enabled, missing) =>
    test(s"SPARK-60850: pinned join event time (enabled=$enabled, missing=$missing)") {
      withTempDir { checkpoint =>
        val entry = SQLConf.STREAMING_JOIN_PRESERVE_EVENT_TIME_COLUMNS
        val leftInput = MemoryStream[(Int, Int)]
        val rightInput = MemoryStream[(Int, Int)]
        val left = leftInput.toDF().toDF("key", "seconds")
          .select($"key", timestamp_seconds($"seconds").as("leftTime"),
            $"seconds".as("unusedLeft"))
          .withWatermark("leftTime", "5 seconds")
        val right = rightInput.toDF().toDF("key", "seconds")
          .select($"key", timestamp_seconds($"seconds").as("rightTime"),
            $"seconds".as("unusedRight"))
          .withWatermark("rightTime", "5 seconds")
        val joined = left.join(right, "key").select("key")

        def checkRetention(query: StreamExecution): Unit = {
          val join = query.lastExecution.executedPlan.collectFirst {
            case join: StreamingSymmetricHashJoinExec => join
          }.get
          assert(join.left.output.map(_.name) ==
            (if (enabled) Seq("key", "leftTime") else Seq("key")))
          assert(join.right.output.map(_.name) ==
            (if (enabled) Seq("key", "rightTime") else Seq("key")))
          assert(query.sparkSessionForStream.conf.get(entry.key) == enabled.toString)
          assert(query.offsetLog.getLatest().get._2.metadataOpt.get
            .conf.get(entry.key).contains(enabled.toString))
        }

        testStream(joined)(
          StartStream(
            additionalConfs = Map(entry.key -> enabled.toString),
            checkpointLocation = checkpoint.getCanonicalPath),
          AddData(leftInput, (1, 20), (2, 20)),
          CheckAnswer(),
          AddData(rightInput, (9, 20)),
          CheckAnswer(),
          AddData(leftInput, (8, 100)),
          CheckAnswer(),
          AddData(rightInput, (7, 100)),
          CheckAnswer(),
          Execute(checkRetention),
          StopStream)

        if (missing) {
          val offsetsPath = checkpoint.getCanonicalPath + "/offsets"
          val offsetLog = new OffsetSeqLog(spark, offsetsPath)
          val latestBatch = offsetLog.getLatest().get._1
          (0L to latestBatch).foreach { batchId =>
            val updated = offsetLog.get(batchId).get match {
              case offsets: OffsetSeq =>
                offsets.copy(metadataOpt = offsets.metadataOpt.map { metadata =>
                  metadata.copy(conf = metadata.conf - entry.key)
                })
              case offsets: OffsetMap =>
                offsets.copy(metadata = offsets.metadata.copy(
                  conf = offsets.metadata.conf - entry.key))
            }
            val batchFile = new Path(offsetsPath, batchId.toString)
            val fs = batchFile.getFileSystem(spark.sessionState.newHadoopConf())
            assert(fs.delete(batchFile, false))
            assert(offsetLog.add(batchId, updated))
          }
        }

        val lateLeft = if (enabled) Seq.empty[Row] else Seq(Row(9))
        val lateRight = if (enabled) Seq.empty[Row] else Seq(Row(2))
        testStream(joined)(
          StartStream(
            additionalConfs = Map(entry.key -> (!enabled).toString),
            checkpointLocation = checkpoint.getCanonicalPath),
          AddData(rightInput, (1, 100)),
          CheckNewAnswer(1),
          Execute(checkRetention),
          AddData(leftInput, (9, 0)),
          CheckNewAnswer(lateLeft: _*),
          AddData(rightInput, (2, 0)),
          CheckNewAnswer(lateRight: _*),
          StopStream)
      }
    }
  }

  Seq("left", "right").foreach { side =>
    test(s"SPARK-60850: reject a timestamp replacement in $side join state on restart") {
      withTempDir { checkpoint =>
        val leftInput = MemoryStream[(Int, Int, Int)]
        val rightInput = MemoryStream[(Int, Int, Int)]
        def watermarked(input: MemoryStream[(Int, Int, Int)], prefix: String): DataFrame = {
          input.toDF().toDF(s"${prefix}Key", "eventSeconds", "joinSeconds")
            .select(col(s"${prefix}Key"), timestamp_seconds($"eventSeconds").as(s"${prefix}Time"),
              timestamp_seconds($"joinSeconds").as(s"${prefix}JoinTime"))
            .withWatermark(s"${prefix}Time", "5 seconds")
        }
        val left = watermarked(leftInput, "left")
        val right = watermarked(rightInput, "right")
        val keysEqual = left("leftKey") === right("rightKey")
        val equalityJoin = left.join(right, keysEqual)
        val replacesLeft = side == "left"
        val changedJoin = if (replacesLeft) {
          equalityJoin.where(left("leftJoinTime") > right("rightTime"))
        } else {
          left.join(right, keysEqual && right("rightJoinTime") > left("leftTime"))
        }
        val start = StartStream(checkpointLocation = checkpoint.getCanonicalPath)
        val buffer = if (replacesLeft) leftInput else rightInput
        val probe = if (replacesLeft) rightInput else leftInput

        testStream(equalityJoin.select("leftKey"))(
          start,
          AddData(buffer, (1, 20, 200)),
          CheckAnswer(),
          StopStream)

        testStream(changedJoin.select("leftKey"))(
          start,
          AddData(probe, (1, 150, 150)),
          ExpectFailure[SparkUnsupportedOperationException] { cause =>
            val error = cause.asInstanceOf[SparkUnsupportedOperationException]
            assert(error.getCondition == "STREAM_STREAM_JOIN_STATE_TIMESTAMP_COLUMN_CHANGED")
            assert(error.getMessageParameters.get("storeName").startsWith(s"$side-"))
            assert(error.getMessageParameters.get("storedColumn") == s"${side}Time")
            assert(error.getMessageParameters.get("newColumn") == s"${side}JoinTime")
          })

        testStream(equalityJoin.select("leftKey"))(
          start,
          ProcessAllAvailable(),
          CheckAnswer(1))
      }
    }
  }

  Seq(true, false).foreach { oneSidedPredicate =>
    test(s"SPARK-60850: retention after predicate pushdown (one-sided=$oneSidedPredicate)") {
      val leftInput = MemoryStream[(Int, Int)]
      val rightInput = MemoryStream[(Int, Int)]
      val left = leftInput.toDF().toDF("leftKey", "leftValue")
        .withColumn("leftTime", timestamp_seconds($"leftValue"))
        .withWatermark("leftTime", "5 seconds")
      val right = rightInput.toDF().toDF("rightKey", "rightValue")
        .withColumn("rightTime", timestamp_seconds($"rightValue"))
        .withWatermark("rightTime", "5 seconds")
      val keysEqual = left("leftKey") === right("rightKey")
      val joined = if (oneSidedPredicate) {
        left.join(right, keysEqual && left("leftValue") > 0)
      } else {
        left.join(right, keysEqual).where(left("leftValue") > right("rightValue"))
      }

      testStream(joined.select("leftKey"))(
        MultiAddData((leftInput, Seq((1, 30))), (rightInput, Seq((1, 20)))),
        CheckAnswer(1),
        Execute { query =>
          val join = query.lastExecution.executedPlan.collectFirst {
            case join: StreamingSymmetricHashJoinExec => join
          }.get
          assert(join.left.output.exists(_.name == "leftTime") == oneSidedPredicate)
          assert(join.right.output.exists(_.name == "rightTime") == oneSidedPredicate)
        })
    }
  }

  test("SPARK-60850: range join keeps legacy event-time pruning") {
    withSQLConf(SQLConf.STREAMING_JOIN_PRESERVE_EVENT_TIME_COLUMNS.key -> "true") {
      val leftInput = MemoryStream[(Int, Int, Int)]
      val rightInput = MemoryStream[(Int, Int)]
      val left = leftInput.toDF().toDF("key", "eventSeconds", "joinSeconds")
        .select($"key", timestamp_seconds($"eventSeconds").as("leftEventTime"),
          timestamp_seconds($"joinSeconds").as("leftJoinTime"))
        .withWatermark("leftEventTime", "5 seconds")
      val right = rightInput.toDF().toDF("key", "eventSeconds")
        .select($"key", timestamp_seconds($"eventSeconds").as("rightEventTime"))
        .withWatermark("rightEventTime", "5 seconds")
      val joined = left.join(right,
        left("key") === right("key") && left("leftJoinTime") > right("rightEventTime"))
        .select(left("key"))

      testStream(joined)(
        AddData(leftInput, (1, 20, 200)),
        CheckAnswer(),
        AddData(rightInput, (9, 20)),
        CheckAnswer(),
        AddData(leftInput, (8, 100, 100)),
        CheckAnswer(),
        AddData(rightInput, (7, 100)),
        CheckAnswer(),
        AddData(rightInput, (1, 150)),
        CheckNewAnswer(1),
        Execute { query =>
          val join = query.lastExecution.executedPlan.collectFirst {
            case join: StreamingSymmetricHashJoinExec => join
          }.get
          assert(!join.left.output.exists(_.name == "leftEventTime"))
        })
    }
  }

  test("SPARK-60850: chained joins keep legacy event-time pruning") {
    withSQLConf(SQLConf.STREAMING_JOIN_PRESERVE_EVENT_TIME_COLUMNS.key -> "true") {
      val leftInput = MemoryStream[(Int, Int)]
      val middleInput = MemoryStream[Int]
      val rightInput = MemoryStream[Int]
      val left = leftInput.toDF().toDF("key", "seconds")
        .select($"key", timestamp_seconds($"seconds").as("eventTime"))
        .withWatermark("eventTime", "5 seconds")
      val middle = middleInput.toDF().toDF("key")
      val right = rightInput.toDF().toDF("key")
      val joined = left.join(middle, "key").join(right, "key").select("key")

      testStream(joined)(
        AddData(leftInput, (1, 20)),
        CheckAnswer(),
        AddData(rightInput, 1),
        CheckAnswer(),
        AddData(leftInput, (9, 100)),
        CheckAnswer(),
        AddData(middleInput, 1),
        CheckNewAnswer(1),
        Execute { query =>
          val joins = query.lastExecution.executedPlan.collect {
            case join: StreamingSymmetricHashJoinExec => join
          }
          assert(joins.size == 2)
          assert(joins.flatMap(_.children).forall { child =>
            !child.output.exists(_.metadata.contains(EventTimeWatermark.delayKey))
          })
        })
    }
  }

  testWithAppendAndUpdate("stream stream inner join on non-time column") { outputMode =>
    val input1 = MemoryStream[Int]
    val input2 = MemoryStream[Int]

    val df1 = input1.toDF().select($"value" as "key", ($"value" * 2) as "leftValue")
    val df2 = input2.toDF().select($"value" as "key", ($"value" * 3) as "rightValue")
    val joined = df1.join(df2, "key")

    testStream(joined, outputMode)(
      AddData(input1, 1),
      CheckAnswer(),
      AddData(input2, 1, 10),       // 1 arrived on input1 first, then input2, should join
      CheckNewAnswer((1, 2, 3)),
      AddData(input1, 10),          // 10 arrived on input2 first, then input1, should join
      CheckNewAnswer((10, 20, 30)),
      AddData(input2, 1),           // another 1 in input2 should join with 1 input1
      CheckNewAnswer((1, 2, 3)),
      StopStream,
      StartStream(),
      AddData(input1, 1), // multiple 1s should be kept in state causing multiple (1, 2, 3)
      CheckNewAnswer((1, 2, 3), (1, 2, 3)),
      StopStream,
      StartStream(),
      AddData(input1, 100),
      AddData(input2, 100),
      CheckNewAnswer((100, 200, 300))
    )
  }

  testWithAppendAndUpdate("stream stream inner join on windows - without watermark") { outputMode =>
    val input1 = MemoryStream[Int]
    val input2 = MemoryStream[Int]

    val df1 = input1.toDF()
      .select($"value" as "key", timestamp_seconds($"value") as "timestamp",
        ($"value" * 2) as "leftValue")
      .select($"key", window($"timestamp", "10 second"), $"leftValue")

    val df2 = input2.toDF()
      .select($"value" as "key", timestamp_seconds($"value") as "timestamp",
        ($"value" * 3) as "rightValue")
      .select($"key", window($"timestamp", "10 second"), $"rightValue")

    val joined = df1.join(df2, Seq("key", "window"))
      .select($"key", $"window.end".cast("long"), $"leftValue", $"rightValue")

    testStream(joined, outputMode)(
      AddData(input1, 1),
      CheckNewAnswer(),
      AddData(input2, 1),
      CheckNewAnswer((1, 10, 2, 3)),
      StopStream,
      StartStream(),
      AddData(input1, 25),
      CheckNewAnswer(),
      StopStream,
      StartStream(),
      AddData(input2, 25),
      CheckNewAnswer((25, 30, 50, 75)),
      AddData(input1, 1),
      CheckNewAnswer((1, 10, 2, 3)),      // State for 1 still around as there is no watermark
      StopStream,
      StartStream(),
      AddData(input1, 5),
      CheckNewAnswer(),
      AddData(input2, 5),
      CheckNewAnswer((5, 10, 10, 15))     // No filter by any watermark
    )
  }

  testWithAppendAndUpdate("stream stream inner join with time range - with watermark" +
      " - one side condition") { outputMode =>
    import org.apache.spark.sql.functions._

    val leftInput = MemoryStream[(Int, Int)]
    val rightInput = MemoryStream[(Int, Int)]

    val df1 = leftInput.toDF().toDF("leftKey", "time")
      .select($"leftKey", timestamp_seconds($"time") as "leftTime",
        ($"leftKey" * 2) as "leftValue")
      .withWatermark("leftTime", "10 seconds")

    val df2 = rightInput.toDF().toDF("rightKey", "time")
      .select($"rightKey", timestamp_seconds($"time") as "rightTime",
        ($"rightKey" * 3) as "rightValue")
      .withWatermark("rightTime", "10 seconds")

    val joined =
      df1.join(df2, expr("leftKey = rightKey AND leftTime < rightTime - interval 5 seconds"))
        .select($"leftKey", $"leftTime".cast("int"), $"rightTime".cast("int"))

    testStream(joined, outputMode)(
      AddData(leftInput, (1, 5)),
      CheckAnswer(),
      AddData(rightInput, (1, 11)),
      CheckNewAnswer((1, 5, 11)),
      AddData(rightInput, (1, 10)),
      CheckNewAnswer(), // no match as leftTime 5 is not < rightTime 10 - 5
      assertNumStateRows(total = 3, updated = 3),

      // Increase event time watermark to 20s by adding data with time = 30s on both inputs
      AddData(leftInput, (1, 3), (1, 30)),
      CheckNewAnswer((1, 3, 10), (1, 3, 11)),
      assertNumStateRows(total = 5, updated = 2),
      AddData(rightInput, (0, 30)),
      CheckNewAnswer(),

      // event time watermark:    max event time - 10   ==>   30 - 10 = 20
      // so left side going to only receive data where leftTime > 20
      // right side state constraint:    20 < leftTime < rightTime - 5   ==>   rightTime > 25
      // right state where rightTime <= 25 will be cleared, (1, 11) and (1, 10) removed
      assertNumStateRows(total = 4, updated = 1),

      // New data to right input should match with left side (1, 3) and (1, 5), as left state should
      // not be cleared. But rows rightTime <= 20 should be filtered due to event time watermark and
      // state rows with rightTime <= 25 should be removed from state.
      // (1, 20) ==> filtered by event time watermark = 20
      // (1, 21) ==> passed filter, matched with left (1, 3) and (1, 5), not added to state
      //             as 21 < state watermark = 25
      // (1, 28) ==> passed filter, matched with left (1, 3) and (1, 5), added to state
      AddData(rightInput, (1, 20), (1, 21), (1, 28)),
      CheckNewAnswer((1, 3, 21), (1, 5, 21), (1, 3, 28), (1, 5, 28)),
      assertNumStateRows(total = 5, updated = 1, droppedByWatermark = 1),

      // New data to left input with leftTime <= 20 should be filtered due to event time watermark
      AddData(leftInput, (1, 20), (1, 21)),
      CheckNewAnswer((1, 21, 28)),
      assertNumStateRows(total = 6, updated = 1, droppedByWatermark = 1)
    )
  }

  // Under the earlier rules the state cutoff is 10 - 2 - 2 = 6 s, and deduplicating the constants
  // gives 8 s, which evicts the left row at 8 s although it still matches an on-time right row.
  // The two casts each lower the cutoff by a second under the rules for new checkpoints, to 4 s,
  // and that regression then gives 6 s, which these rows do not tell apart.
  Seq(true, false).foreach { inexactTermsAsExact =>
    test("stream stream inner join preserves repeated subtraction terms, " +
        s"countInexactCutoffTermsAsExact = $inexactTermsAsExact") {
      withSQLConf(SQLConf.STREAMING_JOIN_LEGACY_COUNT_INEXACT_CUTOFF_TERMS_AS_EXACT.key ->
          inexactTermsAsExact.toString) {
        val leftInput = MemoryStream[(Int, Int)]
        val rightInput = MemoryStream[(Int, Int)]
        val left = leftInput.toDF().toDF("leftKey", "time")
          .select($"leftKey", timestamp_seconds($"time").as("leftTime"))
          .withWatermark("leftTime", "10 seconds")
        val right = rightInput.toDF().toDF("rightKey", "time")
          .select($"rightKey", timestamp_seconds($"time").as("rightTime"))
          .withWatermark("rightTime", "10 seconds")
        val joined = left.join(right, expr("leftKey = rightKey AND " +
          "CAST(leftTime AS BIGINT) > CAST(rightTime AS BIGINT) - 2 - 2"))
          .select($"leftKey", $"leftTime".cast("int"), $"rightTime".cast("int"))

        testStream(joined)(
          MultiAddData(leftInput, (1, 8))(rightInput, (1, 9)),
          CheckNewAnswer((1, 8, 9)),
          // Advance both input watermarks to 10s using keys that cannot match.
          MultiAddData(leftInput, (2, 20))(rightInput, (3, 20)),
          CheckNewAnswer(),
          Execute { query =>
            assert(query.lastProgress.eventTime.get("watermark") == "1970-01-01T00:00:10.000Z")
          },
          AddData(rightInput, (1, 11)),
          CheckNewAnswer((1, 8, 11))
        )
      }
    }
  }

  testWithAppendAndUpdate("stream stream inner join with time range - with watermark" +
      " - two side conditions") { outputMode =>
    import org.apache.spark.sql.functions._

    val leftInput = MemoryStream[(Int, Int)]
    val rightInput = MemoryStream[(Int, Int)]

    val df1 = leftInput.toDF().toDF("leftKey", "time")
      .select($"leftKey", timestamp_seconds($"time") as "leftTime",
        ($"leftKey" * 2) as "leftValue")
      .withWatermark("leftTime", "20 seconds")

    val df2 = rightInput.toDF().toDF("rightKey", "time")
      .select($"rightKey", timestamp_seconds($"time") as "rightTime",
        ($"rightKey" * 3) as "rightValue")
      .withWatermark("rightTime", "30 seconds")

    val condition = expr(
      "leftKey = rightKey AND " +
        "leftTime BETWEEN rightTime - interval 10 seconds AND rightTime + interval 5 seconds")

    // This translates to leftTime <= rightTime + 5 seconds AND leftTime >= rightTime - 10 seconds
    // So given leftTime, rightTime has to be BETWEEN leftTime - 5 seconds AND leftTime + 10 seconds
    //
    //  =============== * ======================== * ============================== * ==> leftTime
    //                  |                          |                                |
    //     |<---- 5s -->|<------ 10s ------>|      |<------ 10s ------>|<---- 5s -->|
    //     |                                |                          |
    //  == * ============================== * =========>============== * ===============> rightTime
    //
    // E.g.
    //      if rightTime = 60, then it matches only leftTime = [50, 65]
    //      if leftTime = 20, then it match only with rightTime = [15, 30]
    //
    // State value predicates
    //   left side:
    //     values allowed:  leftTime >= rightTime - 10s   ==>   leftTime > eventTimeWatermark - 10
    //     drop state where leftTime < eventTime - 10
    //   right side:
    //     values allowed:  rightTime >= leftTime - 5s   ==>   rightTime > eventTimeWatermark - 5
    //     drop state where rightTime < eventTime - 5

    val joined =
      df1.join(df2, condition).select($"leftKey", $"leftTime".cast("int"),
        $"rightTime".cast("int"))

    testStream(joined, outputMode)(
      // If leftTime = 20, then it match only with rightTime = [15, 30]
      AddData(leftInput, (1, 20)),
      CheckAnswer(),
      AddData(rightInput, (1, 14), (1, 15), (1, 25), (1, 26), (1, 30), (1, 31)),
      CheckNewAnswer((1, 20, 15), (1, 20, 25), (1, 20, 26), (1, 20, 30)),
      assertNumStateRows(total = 7, updated = 7),

      // If rightTime = 60, then it matches only leftTime = [50, 65]
      AddData(rightInput, (1, 60)),
      CheckNewAnswer(),                // matches with nothing on the left
      AddData(leftInput, (1, 49), (1, 50), (1, 65), (1, 66)),
      CheckNewAnswer((1, 50, 60), (1, 65, 60)),

      // Event time watermark = min(left: 66 - delay 20 = 46, right: 60 - delay 30 = 30) = 30
      // Left state value watermark = 30 - 10 = slightly less than 20 (since condition has <=)
      //    Should drop < 20 from left, i.e., none
      // Right state value watermark = 30 - 5 = slightly less than 25 (since condition has <=)
      //    Should drop < 25 from the right, i.e., 14 and 15
      assertNumStateRows(total = 10, updated = 5), // 12 - 2 removed

      AddData(leftInput, (1, 30), (1, 31)),     // 30 should not be processed or added to state
      CheckNewAnswer((1, 31, 26), (1, 31, 30), (1, 31, 31)),
      assertNumStateRows(total = 11, updated = 1, droppedByWatermark = 1),  // only 31 added

      // Advance the watermark
      AddData(rightInput, (1, 80)),
      CheckNewAnswer(),
      // Event time watermark = min(left: 66 - delay 20 = 46, right: 80 - delay 30 = 50) = 46
      // Left state value watermark = 46 - 10 = slightly less than 36 (since condition has <=)
      //    Should drop < 36 from left, i.e., 20, 31 (30 was not added)
      // Right state value watermark = 46 - 5 = slightly less than 41 (since condition has <=)
      //    Should drop < 41 from the right, i.e., 25, 26, 30, 31
      assertNumStateRows(total = 6, updated = 1),  // 12 - 6 removed

      AddData(rightInput, (1, 46), (1, 50)),     // 46 should not be processed or added to state
      CheckNewAnswer((1, 49, 50), (1, 50, 50)),
      assertNumStateRows(total = 7, updated = 1, droppedByWatermark = 1)   // 50 added
    )
  }

  private object MatchingScanArrival extends Enumeration {
    val Together, LeftFirst, RightFirst, LeftRestart, RightRestart = Value
  }

  private object MatchingScanShape extends Enumeration {
    val Between, Conjunction, FixedInterval = Value
  }

  for {
    arrival <- MatchingScanArrival.values
    shape <- MatchingScanShape.values
  } {
    test(s"stream stream inner join matching scan on event time, $arrival $shape") {
      val leftInput = MemoryStream[(Int, Long)]
      val rightInput = MemoryStream[(Int, Long)]
      val left = leftInput.toDF().toDF("leftKey", "time")
        .select($"leftKey", timestamp_millis($"time").as("leftTime"))
        .withColumn("expiry", $"leftTime" + expr("INTERVAL 10 SECONDS"))
        .withWatermark("leftTime", "60 seconds")
      val right = rightInput.toDF().toDF("rightKey", "time")
        .select($"rightKey", timestamp_millis($"time").as("rightTime"))
        .withWatermark("rightTime", "60 seconds")
      val range = shape match {
        case MatchingScanShape.Between => "rightTime BETWEEN leftTime AND expiry"
        case MatchingScanShape.Conjunction => "rightTime >= leftTime AND rightTime <= expiry"
        case MatchingScanShape.FixedInterval =>
          "rightTime BETWEEN leftTime AND leftTime + INTERVAL 10 SECONDS"
      }
      val joined = left.join(right, expr(s"leftKey = rightKey AND $range"))
        .select(unix_millis($"rightTime") - 100000L)
      val offsets = Seq(0L, 1L, 2L, 1000L, 5000L, 10000L)
      // Include nonmatching rows immediately outside both inclusive boundaries.
      val rows = (Seq(-1L) ++ offsets ++ Seq(10001L)).map(t => (1, 100000L + t))
      val input = arrival match {
        case MatchingScanArrival.Together =>
          Seq(MultiAddData(leftInput, (1, 100000L))(rightInput, rows: _*))
        case MatchingScanArrival.LeftFirst =>
          Seq(AddData(leftInput, (1, 100000L)), CheckNewAnswer(),
            AddData(rightInput, rows: _*))
        case MatchingScanArrival.RightFirst =>
          Seq(AddData(rightInput, rows: _*), CheckNewAnswer(),
            AddData(leftInput, (1, 100000L)))
        case MatchingScanArrival.LeftRestart =>
          Seq(AddData(leftInput, (1, 100000L)), CheckNewAnswer(),
            StopStream, StartStream(), AddData(rightInput, rows: _*))
        case MatchingScanArrival.RightRestart =>
          Seq(AddData(rightInput, rows: _*), CheckNewAnswer(),
            StopStream, StartStream(), AddData(leftInput, (1, 100000L)))
      }
      testStream(joined)((input :+ CheckNewAnswer(offsets.map(Row(_)): _*)): _*)
    }
  }

  testQuietly("stream stream inner join without equality predicate") {
    val input1 = MemoryStream[Int]
    val input2 = MemoryStream[Int]

    val df1 = input1.toDF()
      .select($"value" as "leftKey", ($"value" * 2) as "leftValue")
    val df2 = input2.toDF()
      .select($"value" as "rightKey", ($"value" * 3) as "rightValue")
    val joined = df1.join(df2, expr("leftKey < rightKey"))
    val e = intercept[Exception] {
      val q = joined.writeStream.format("memory").queryName("test").start()
      input1.addData(1)
      q.awaitTermination(10000)
    }
    assert(e.toString.contains("Stream-stream join without equality predicate is not supported"))
  }

  for (leftFirst <- Seq(true, false)) {
    test(s"stream stream inner join through truncating casts of event times, " +
        s"left first = $leftFirst") {
      val leftInput = MemoryStream[(Int, Long)]
      val rightInput = MemoryStream[(Int, Long)]
      val left = leftInput.toDF().toDF("leftKey", "time")
        .select($"leftKey", timestamp_millis($"time").as("leftTime"))
        .withWatermark("leftTime", "60 seconds")
      val right = rightInput.toDF().toDF("rightKey", "time")
        .select($"rightKey", timestamp_millis($"time").as("rightTime"))
        .withWatermark("rightTime", "60 seconds")
      // The casts drop the fraction of a second, so a left row at 100.6 seconds matches a
      // right row at 160.2 seconds: 160 >= 100 + 60.
      val condition = "leftKey = rightKey AND " +
        "CAST(rightTime AS BIGINT) >= CAST(leftTime AS BIGINT) + 60 AND " +
        "CAST(rightTime AS BIGINT) <= CAST(leftTime AS BIGINT) + 120"
      val joined = left.join(right, expr(condition))
        .select($"leftKey", unix_millis($"leftTime"), unix_millis($"rightTime"))
      val leftData = AddData(leftInput, (1, 100600L))
      val rightData = AddData(rightInput, (1, 160200L))
      val (first, second) = if (leftFirst) (leftData, rightData) else (rightData, leftData)
      testStream(joined)(
        first,
        CheckNewAnswer(),
        second,
        CheckNewAnswer((1, 100600L, 160200L)))
    }
  }

  test("stream stream inner join on a range of whole days across a daylight saving change") {
    val zone = ZoneId.of("America/Los_Angeles")
    // Daylight saving time ends on 2026-11-01, so the day after the left row has 25 hours,
    // and a right row 24.5 hours later is within one day of it.
    val leftTimeMs = LocalDateTime.of(2026, 10, 31, 12, 0).atZone(zone).toInstant.toEpochMilli
    val rightTimeMs = leftTimeMs + 24L * 3600 * 1000 + 1800 * 1000
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> zone.getId) {
      for (leftFirst <- Seq(true, false)) {
        val leftInput = MemoryStream[(Int, Long)]
        val rightInput = MemoryStream[(Int, Long)]
        val left = leftInput.toDF().toDF("leftKey", "time")
          .select($"leftKey", timestamp_millis($"time").as("leftTime"))
          .withWatermark("leftTime", "2 days")
        val right = rightInput.toDF().toDF("rightKey", "time")
          .select($"rightKey", timestamp_millis($"time").as("rightTime"))
          .withWatermark("rightTime", "2 days")
        val joined = left.join(right, expr("leftKey = rightKey AND " +
            "rightTime BETWEEN leftTime AND leftTime + INTERVAL 1 DAY"))
          .select(unix_millis($"leftTime"), unix_millis($"rightTime"))
        val leftData = AddData(leftInput, (1, leftTimeMs))
        val rightData = AddData(rightInput, (1, rightTimeMs))
        val (first, second) = if (leftFirst) (leftData, rightData) else (rightData, leftData)
        withClue(s"left first = $leftFirst") {
          testStream(joined)(
            first,
            CheckNewAnswer(),
            second,
            CheckNewAnswer((leftTimeMs, rightTimeMs)))
        }
      }
    }
  }

  for (leftFirst <- Seq(true, false)) {
    test(s"stream stream inner join on a sub-millisecond interval bound, left first = $leftFirst") {
      val leftInput = MemoryStream[(Int, Long)]
      val rightInput = MemoryStream[(Int, Long)]
      val left = leftInput.toDF().toDF("leftKey", "time")
        .select($"leftKey", timestamp_micros($"time").as("leftTime"))
        .withWatermark("leftTime", "10 seconds")
      val right = rightInput.toDF().toDF("rightKey", "time")
        .select($"rightKey", timestamp_micros($"time").as("rightTime"))
        .withWatermark("rightTime", "10 seconds")
      // A right row 0.3 ms before the left row matches: rightTime > leftTime - 0.5 ms.
      val joined = left.join(right, expr("leftKey = rightKey AND " +
          "rightTime > leftTime - INTERVAL 500 MICROSECONDS AND " +
          "rightTime < leftTime + INTERVAL 1 SECOND"))
        .select($"leftKey", unix_micros($"leftTime"), unix_micros($"rightTime"))
      val leftData = AddData(leftInput, (1, 100000000L))
      val rightData = AddData(rightInput, (1, 99999700L))
      val (first, second) = if (leftFirst) (leftData, rightData) else (rightData, leftData)
      testStream(joined)(
        first,
        CheckNewAnswer(),
        second,
        CheckNewAnswer((1, 100000000L, 99999700L)))
    }
  }

  for (leftFirst <- Seq(true, false)) {
    test(s"stream stream inner join through DOUBLE casts far from 1970, left first = $leftFirst") {
      val leftInput = MemoryStream[(Int, Long)]
      val rightInput = MemoryStream[(Int, Long)]
      val left = leftInput.toDF().toDF("leftKey", "time")
        .select($"leftKey", timestamp_micros($"time").as("leftTime"))
        .withWatermark("leftTime", "1 hour")
      val right = rightInput.toDF().toDF("rightKey", "time")
        .select($"rightKey", timestamp_micros($"time").as("rightTime"))
        .withWatermark("rightTime", "1 hour")
      // In 2831 the casts round by microseconds: for a right row 6002 us before the left row,
      // CAST(rightTime AS DOUBLE) - CAST(leftTime AS DOUBLE) is -0.0059967 seconds, so the
      // comparison holds, although the exact difference is below -0.005999 seconds.
      val joined = left.join(right, expr("leftKey = rightKey AND " +
          "CAST(rightTime AS DOUBLE) > CAST(leftTime AS DOUBLE) - 0.005999 AND " +
          "rightTime <= leftTime + INTERVAL 10 SECONDS"))
        .select($"leftKey", unix_micros($"leftTime"), unix_micros($"rightTime"))
      // 2831-09-23 20:48:48.580325 UTC
      val leftTime = 27193524528580325L
      val leftData = AddData(leftInput, (1, leftTime))
      val rightData = AddData(rightInput, (1, leftTime - 6002L))
      val (first, second) = if (leftFirst) (leftData, rightData) else (rightData, leftData)
      testStream(joined)(
        first,
        CheckNewAnswer(),
        second,
        CheckNewAnswer((1, leftTime, leftTime - 6002L)))
    }
  }

  testWithAppendAndUpdate("stream stream self join") { outputMode =>
    val input = MemoryStream[Int]
    val df = input.toDF()
    val join =
      df.select($"value" % 5 as "key", $"value").join(
        df.select($"value" % 5 as "key", $"value"), "key")

    testStream(join, outputMode)(
      AddData(input, 1, 2),
      CheckAnswer((1, 1, 1), (2, 2, 2)),
      StopStream,
      StartStream(),
      AddData(input, 3, 6),
      /*
      (1, 1)     (1, 1)
      (2, 2)  x  (2, 2)  =  (1, 1, 1), (1, 1, 6), (2, 2, 2), (1, 6, 1), (1, 6, 6)
      (1, 6)     (1, 6)
      */
      CheckAnswer((3, 3, 3), (1, 1, 1), (1, 1, 6), (2, 2, 2), (1, 6, 1), (1, 6, 6)))
  }

  test("locality preferences of StateStoreAwareZippedRDD") {
    import StreamingSymmetricHashJoinHelper._

    withTempDir { tempDir =>
      val queryId = UUID.randomUUID
      val opId = 0
      val path =
        Utils.createDirectory(tempDir.getAbsolutePath, Random.nextFloat().toString).toString
      val stateInfo = StatefulOperatorStateInfo(path, queryId, opId, 0L, 5, None)

      implicit val sqlContext = spark.sqlContext
      val coordinatorRef = spark.streams.stateStoreCoordinator
      val numPartitions = 5
      val storeNames = Seq("name1", "name2")

      val partitionAndStoreNameToLocation = {
        for (partIndex <- 0 until numPartitions; storeName <- storeNames) yield {
          (partIndex, storeName) -> s"host-$partIndex-$storeName"
        }
      }.toMap
      partitionAndStoreNameToLocation.foreach { case ((partIndex, storeName), hostName) =>
        val providerId = StateStoreProviderId(stateInfo, partIndex, storeName)
        coordinatorRef.reportActiveInstance(providerId, hostName, s"exec-$hostName", Seq.empty)
        require(
          coordinatorRef.getLocation(providerId) ===
            Some(ExecutorCacheTaskLocation(hostName, s"exec-$hostName").toString))
      }

      val rdd1 = spark.sparkContext.makeRDD(1 to 10, numPartitions)
      val rdd2 = spark.sparkContext.makeRDD((1 to 10).map(_.toString), numPartitions)
      val rdd = rdd1.stateStoreAwareZipPartitions(rdd2, stateInfo, storeNames, coordinatorRef) {
        (_, left, right) => left.zip(right)
      }
      require(rdd.partitions.length === numPartitions)
      for (partIndex <- 0 until numPartitions) {
        val expectedLocations = storeNames.map { storeName =>
          val hostName = partitionAndStoreNameToLocation((partIndex, storeName))
          ExecutorCacheTaskLocation(hostName, s"exec-$hostName").toString
        }.toSet
        assert(rdd.preferredLocations(rdd.partitions(partIndex)).toSet === expectedLocations)
      }
    }
  }

  test("join between three streams") {
    val input1 = MemoryStream[Int]
    val input2 = MemoryStream[Int]
    val input3 = MemoryStream[Int]

    val df1 = input1.toDF().select($"value" as "leftKey", ($"value" * 2) as "leftValue")
    val df2 = input2.toDF()
      .select($"value" as "middleKey", ($"value" * 3) as "middleValue")
    val df3 = input3.toDF()
      .select($"value" as "rightKey", ($"value" * 5) as "rightValue")

    val joined = df1.join(df2, expr("leftKey = middleKey")).join(df3, expr("rightKey = middleKey"))

    testStream(joined)(
      AddData(input1, 1, 5),
      AddData(input2, 1, 5, 10),
      AddData(input3, 5, 10),
      CheckNewAnswer((5, 10, 5, 15, 5, 25)))
  }

  test("streaming join should require StatefulOpClusteredDistribution from children") {
    val input1 = MemoryStream[Int]
    val input2 = MemoryStream[Int]

    val df1 = input1.toDF()
      .select($"value" as Symbol("a"), $"value" * 2 as Symbol("b"))
    val df2 = input2.toDF()
      .select($"value" as Symbol("a"), $"value" * 2 as Symbol("b"))
      .repartition($"b")
    val joined = df1.join(df2, Seq("a", "b")).select($"a")

    testStream(joined)(
      AddData(input1, 1.to(1000): _*),
      AddData(input2, 1.to(1000): _*),
      CheckAnswer(1.to(1000): _*),
      Execute { query =>
        // Verify the query plan
        def partitionExpressionsColumns(expressions: Seq[Expression]): Seq[String] = {
          expressions.flatMap {
            case ref: AttributeReference => Some(ref.name)
          }
        }

        val numPartitions = spark.sessionState.conf.getConf(SQLConf.SHUFFLE_PARTITIONS)

        assert(query.lastExecution.executedPlan.collect {
          case j @ StreamingSymmetricHashJoinExec(_, _, _, _, _, _, _, _, _,
            ShuffleExchangeExec(opA: HashPartitioning, _, _, _, _),
            ShuffleExchangeExec(opB: HashPartitioning, _, _, _, _), _)
              if partitionExpressionsColumns(opA.expressions) === Seq("a", "b")
                && partitionExpressionsColumns(opB.expressions) === Seq("a", "b")
                && opA.numPartitions == numPartitions && opB.numPartitions == numPartitions => j
        }.size == 1)
      })
  }

  test(
    "SPARK-26187 restore the stream-stream inner join query from Spark 2.4") {
    val inputStream = MemoryStream[(Int, Long)]
    val df = inputStream.toDS()
      .select(col("_1").as("value"), timestamp_seconds($"_2").as("timestamp"))

    val leftStream = df.select(col("value").as("leftId"), col("timestamp").as("leftTime"))

    val rightStream = df
      // Introduce misses for ease of debugging
      .where(col("value") % 2 === 0)
      .select(col("value").as("rightId"), col("timestamp").as("rightTime"))

    val query = leftStream
      .withWatermark("leftTime", "5 seconds")
      .join(
        rightStream.withWatermark("rightTime", "5 seconds"),
        expr("rightId = leftId AND rightTime >= leftTime AND " +
          "rightTime <= leftTime + interval 5 seconds"),
        joinType = "inner")
      .select(col("leftId"), col("leftTime").cast("int"),
        col("rightId"), col("rightTime").cast("int"))

    val resourceUri = this.getClass.getResource(
      "/structured-streaming/checkpoint-version-2.4.0-streaming-join/").toURI
    val checkpointDir = Utils.createTempDir().getCanonicalFile
    // Copy the checkpoint to a temp dir to prevent changes to the original.
    // Not doing this will lead to the test passing on the first run, but fail subsequent runs.
    Utils.copyDirectory(new File(resourceUri), checkpointDir)
    inputStream.addData((1, 1L), (2, 2L), (3, 3L), (4, 4L), (5, 5L))

    testStream(query)(
      StartStream(checkpointLocation = checkpointDir.getAbsolutePath),
      /*
      Note: The checkpoint was generated using the following input in Spark version 2.4.0
      AddData(inputStream, (1, 1L), (2, 2L), (3, 3L), (4, 4L), (5, 5L)),
      // batch 1 - global watermark = 0
      // states
      // left: (1, 1L), (2, 2L), (3, 3L), (4, 4L), (5, 5L)
      // right: (2, 2L), (4, 4L)
      CheckNewAnswer((2, 2L, 2, 2L), (4, 4L, 4, 4L)),
      assertNumStateRows(7, 7),
      */
      AddData(inputStream, (6, 6L), (7, 7L), (8, 8L), (9, 9L), (10, 10L)),
      // batch 2: same result as above test
      CheckNewAnswer((6, 6L, 6, 6L), (8, 8L, 8, 8L), (10, 10L, 10, 10L)),
      assertNumStateRows(11, 6),
      Execute { query =>
        // Verify state format = 1
        val f = query.lastExecution.executedPlan.collect {
          case f: StreamingSymmetricHashJoinExec => f
        }
        assert(f.size == 1)
        assert(f.head.stateFormatVersion == 1)
      }
    )
  }

  test("SPARK-48687 - restore the stream-stream inner join query from Spark 3.5 and " +
   "changing the join condition (key schema) should fail the query") {
    // NOTE: We are also changing the schema of input compared to the checkpoint.
    // In the checkpoint we define the input schema as (Int, Long), which does not have name
    // in both left and right.
    val inputStream = MemoryStream[(Int, Long, String)]
    val df = inputStream.toDS()
      .select(col("_1").as("value"), timestamp_seconds($"_2").as("timestamp"),
        col("_3").as("name"))

    val leftStream = df.select(col("value").as("leftId"),
      col("timestamp").as("leftTime"), col("name").as("leftName"))

    val rightStream = df
      // Introduce misses for ease of debugging
      .where(col("value") % 2 === 0)
      .select(col("value").as("rightId"),
        col("timestamp").as("rightTime"), col("name").as("rightName"))

    val query = leftStream
      .withWatermark("leftTime", "5 seconds")
      .join(
        rightStream.withWatermark("rightTime", "5 seconds"),
        expr("rightId = leftId AND leftName = rightName AND rightTime >= leftTime AND " +
          "rightTime <= leftTime + interval 5 seconds"),
        joinType = "inner")
      .select(col("leftId"), col("leftTime").cast("int"),
        col("leftName"),
        col("rightId"), col("rightTime").cast("int"),
        col("rightName"))

    val resourceUri = this.getClass.getResource(
      "/structured-streaming/checkpoint-version-3.5.1-streaming-join/").toURI
    val checkpointDir = Utils.createTempDir().getCanonicalFile
    // Copy the checkpoint to a temp dir to prevent changes to the original.
    // Not doing this will lead to the test passing on the first run, but fail subsequent runs.
    Utils.copyDirectory(new File(resourceUri), checkpointDir)
    inputStream.addData((1, 1L, "a"), (2, 2L, "b"), (3, 3L, "c"), (4, 4L, "d"), (5, 5L, "e"))

    val ex = intercept[StreamingQueryException] {
      testStream(query)(
        StartStream(checkpointLocation = checkpointDir.getAbsolutePath),
        /*
        Note: The checkpoint was generated using the following input in Spark version 3.5.1
        The base query is different because it does not use the leftName/rightName columns
        as part of the join keys/condition that is used as part of the key schema.

        AddData(inputStream, (1, 1L), (2, 2L), (3, 3L), (4, 4L), (5, 5L)),
        // batch 1 - global watermark = 0
        // states
        // left: (1, 1L), (2, 2L), (3, 3L), (4, 4L), (5, 5L)
        // right: (2, 2L), (4, 4L)
        CheckNewAnswer((2, 2L, 2, 2L), (4, 4L, 4, 4L)),
        */
        AddData(inputStream, (6, 6L, "a"), (7, 7L, "a"), (8, 8L, "a"), (9, 9L, "a"),
          (10, 10L, "a")),
        CheckNewAnswer((6, 6L, "a", 6, 6L, "a"), (8, 8L, "a", 8, 8L, "a"),
          (10, 10L, "a", 10, 10L, "a"))
      )
    }

    checkError(
      ex.getCause.asInstanceOf[SparkUnsupportedOperationException],
      condition = "STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE",
      parameters = Map("storedKeySchema" -> ".*",
        "newKeySchema" -> ".*"),
      matchPVals = true
    )
  }

  test("SPARK-48687 - restore the stream-stream inner join query from Spark 3.5 and " +
   "changing the value schema should fail the query") {
    // NOTE: We are also changing the schema of input compared to the checkpoint.
    // In the checkpoint we define the input schema as (Int, Long), which does not have name
    // in both left and right.
    val inputStream = MemoryStream[(Int, Long, String)]
    val df = inputStream.toDS()
      .select(col("_1").as("value"), timestamp_seconds($"_2").as("timestamp"),
        col("_3").as("name"))

    val leftStream = df.select(col("value").as("leftId"),
      col("timestamp").as("leftTime"), col("name").as("leftName"))

    val rightStream = df
      // Introduce misses for ease of debugging
      .where(col("value") % 2 === 0)
      .select(col("value").as("rightId"),
        col("timestamp").as("rightTime"), col("name").as("rightName"))

    val query = leftStream
      .withWatermark("leftTime", "5 seconds")
      .join(
        rightStream.withWatermark("rightTime", "5 seconds"),
        expr("rightId = leftId AND rightTime >= leftTime AND " +
          "rightTime <= leftTime + interval 5 seconds"),
        joinType = "inner")
      .select(col("leftId"), col("leftTime").cast("int"),
        col("leftName"),
        col("rightId"), col("rightTime").cast("int"),
        col("rightName"))

    val resourceUri = this.getClass.getResource(
      "/structured-streaming/checkpoint-version-3.5.1-streaming-join/").toURI
    val checkpointDir = Utils.createTempDir().getCanonicalFile
    // Copy the checkpoint to a temp dir to prevent changes to the original.
    // Not doing this will lead to the test passing on the first run, but fail subsequent runs.
    Utils.copyDirectory(new File(resourceUri), checkpointDir)
    inputStream.addData((1, 1L, "a"), (2, 2L, "b"), (3, 3L, "c"), (4, 4L, "d"), (5, 5L, "e"))

    val ex = intercept[StreamingQueryException] {
      testStream(query)(
        StartStream(checkpointLocation = checkpointDir.getAbsolutePath),
        /*
        Note: The checkpoint was generated using the following input in Spark version 3.5.1
        The base query is different because it does not use the leftName/rightName columns
        as part of the generated output that is used as part of the value schema.

        AddData(inputStream, (1, 1L), (2, 2L), (3, 3L), (4, 4L), (5, 5L)),
        // batch 1 - global watermark = 0
        // states
        // left: (1, 1L), (2, 2L), (3, 3L), (4, 4L), (5, 5L)
        // right: (2, 2L), (4, 4L)
        CheckNewAnswer((2, 2L, 2, 2L), (4, 4L, 4, 4L)),
        */
        AddData(inputStream, (6, 6L, "a"), (7, 7L, "a"), (8, 8L, "a"), (9, 9L, "a"),
          (10, 10L, "a")),
        CheckNewAnswer((6, 6L, "a", 6, 6L, "a"), (8, 8L, "a", 8, 8L, "a"),
          (10, 10L, "a", 10, 10L, "a"))
      )
    }

    checkError(
      ex.getCause.asInstanceOf[SparkUnsupportedOperationException],
      condition = "STATE_STORE_VALUE_SCHEMA_NOT_COMPATIBLE",
      parameters = Map("storedValueSchema" -> ".*",
        "newValueSchema" -> ".*"),
      matchPVals = true
    )
  }

  testWithAppendAndUpdate("joining non-nullable left join key with nullable right join key") {
    outputMode =>
    val input1 = MemoryStream[Int]
    val input2 = MemoryStream[JInteger]

    val joined = testForJoinKeyNullability(input1.toDF(), input2.toDF())
    testStream(joined, outputMode)(
      AddData(input1, 1, 5),
      AddData(input2, JInteger.valueOf(1), JInteger.valueOf(5), JInteger.valueOf(10), null),
      CheckNewAnswer(Row(1, 1, 2, 3), Row(5, 5, 10, 15))
    )
  }

  testWithAppendAndUpdate("joining nullable left join key with non-nullable right join key") {
    outputMode =>
    val input1 = MemoryStream[JInteger]
    val input2 = MemoryStream[Int]

    val joined = testForJoinKeyNullability(input1.toDF(), input2.toDF())
    testStream(joined, outputMode)(
      AddData(input1, JInteger.valueOf(1), JInteger.valueOf(5), JInteger.valueOf(10), null),
      AddData(input2, 1, 5),
      CheckNewAnswer(Row(1, 1, 2, 3), Row(5, 5, 10, 15))
    )
  }

  testWithAppendAndUpdate("joining nullable left join key with nullable right join key") {
    outputMode =>
    val input1 = MemoryStream[JInteger]
    val input2 = MemoryStream[JInteger]

    val joined = testForJoinKeyNullability(input1.toDF(), input2.toDF())
    testStream(joined, outputMode)(
      AddData(input1, JInteger.valueOf(1), JInteger.valueOf(5), JInteger.valueOf(10), null),
      AddData(input2, JInteger.valueOf(1), JInteger.valueOf(5), null),
      CheckNewAnswer(
        Row(JInteger.valueOf(1), JInteger.valueOf(1), JInteger.valueOf(2), JInteger.valueOf(3)),
        Row(JInteger.valueOf(5), JInteger.valueOf(5), JInteger.valueOf(10), JInteger.valueOf(15)),
        Row(null, null, null, null))
    )
  }

  testWithVirtualColumnFamilyJoins(
    "SPARK-51779 Restart streaming join query with virtual column families") {
    withTempDir { checkpointDir =>
      val input1 = MemoryStream[Int]
      val input2 = MemoryStream[Int]

      val df1 = input1.toDF().select($"value" as "key", ($"value" * 2) as "leftValue")
      val df2 = input2.toDF().select($"value" as "key", ($"value" * 3) as "rightValue")
      val joined = df1.join(df2, "key")

      testStream(joined)(
        StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
        AddData(input1, 1, 2),
        CheckAnswer(),
        AddData(input2, 1, 10),
        CheckNewAnswer((1, 2, 3)),
        Execute { query =>
          val numInternalCfs =
            query.lastProgress
              .stateOperators(0)
              .customMetrics
              .get("rocksdbNumInternalColumnFamilies")
          // The V4 virtual-column-family join uses internal column families for the
          // secondary index, so the CF count should be nonzero for this join implementation.
          // Note: we intentionally check the CF count (not the key count), because for joins
          // without event time the secondary index is created but never populated.
          assert(numInternalCfs.longValue() > 0)
        },
        StopStream,
        // Restart the query from the same checkpoint
        StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
        AddData(input1, 2, 10), // Should join with previous run's data
        CheckNewAnswer((10, 20, 30)),
        AddData(input2, 2), // Should also join with previous run's data
        CheckNewAnswer((2, 4, 6), (2, 4, 6)),
        Execute { query =>
          // The join implementation should not have changed between runs
          val numInternalCfs =
            query.lastProgress
              .stateOperators(0)
              .customMetrics
              .get("rocksdbNumInternalColumnFamilies")
          // Number of internal column families should still be nonzero for this join
          assert(numInternalCfs.longValue() > 0)
        },
        StopStream
      )
    }
  }

  testWithVirtualColumnFamilyJoins(
    "Join query with a non-RocksDB provider uses compatible format") {
    withTempDir { checkpointDir =>
      withSQLConf(
        SQLConf.STATE_STORE_PROVIDER_CLASS.key -> classOf[HDFSBackedStateStoreProvider].getName
      ) {
        val input1 = MemoryStream[Int]
        val input2 = MemoryStream[Int]

        val df1 = input1.toDF().select($"value" as "key", ($"value" * 2) as "leftValue")
        val df2 = input2.toDF().select($"value" as "key", ($"value" * 3) as "rightValue")
        val joined = df1.join(df2, "key")
        val configuredVersion =
          SQLConf.get.getConf(SQLConf.STREAMING_JOIN_STATE_FORMAT_VERSION)

        def checkJoinStateFormat(query: StreamExecution): Unit = {
          val join = query.lastExecution.executedPlan.collectFirst {
            case join: StreamingSymmetricHashJoinExec => join
          }.getOrElse(fail("StreamingSymmetricHashJoinExec not found"))
          assert(join.stateFormatVersion == 2)
          assert(SQLConf.get.getConf(SQLConf.STREAMING_JOIN_STATE_FORMAT_VERSION) ==
            configuredVersion, "the guardrail must not mutate the caller's session")
        }

        assert(Set(3, 4).contains(configuredVersion))
        testStream(joined)(
          StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
          AddData(input1, 1),
          AddData(input2, 1),
          CheckAnswer((1, 2, 3)),
          Execute { query =>
            checkJoinStateFormat(query)
            assert(query.offsetLog.getLatest().flatMap(_._2.metadataOpt)
              .flatMap(_.conf.get(SQLConf.STREAMING_JOIN_STATE_FORMAT_VERSION.key))
              .contains("2"))
          },
          StopStream,
          StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
          AddData(input1, 2),
          AddData(input2, 2),
          CheckNewAnswer((2, 4, 6)),
          Execute(checkJoinStateFormat),
          StopStream
        )
      }
    }
  }

  testWithVirtualColumnFamilyJoins("SPARK-51779 Restart the join query and changing " +
    "state format versions should reuse the version from offset log") {
    withTempDir { checkpointDir =>
      val input1 = MemoryStream[Int]
      val input2 = MemoryStream[Int]

      val df1 = input1.toDF().select($"value" as "key", ($"value" * 2) as "leftValue")
      val df2 = input2.toDF().select($"value" as "key", ($"value" * 3) as "rightValue")
      val joined = df1.join(df2, "key")

      withSQLConf(SQLConf.STREAMING_JOIN_STATE_FORMAT_VERSION.key -> "3") {
        testStream(joined)(
          StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
          AddData(input1, 1, 2),
          CheckAnswer(),
          AddData(input2, 1, 10),
          CheckNewAnswer((1, 2, 3)),
          Execute { query =>
            val numInternalKeys =
              query.lastProgress
                .stateOperators(0)
                .customMetrics
                .get("rocksdbNumInternalColFamiliesKeys")
            // Number of internal column family keys should be nonzero for this join implementation
            assert(numInternalKeys.longValue() > 0)
          },
          StopStream
        )
      }

      // Switch join versions to disable the virtual column family join implementation
      withSQLConf(SQLConf.STREAMING_JOIN_STATE_FORMAT_VERSION.key -> "2") {
        // Restart the query from the original checkpoint
        testStream(joined)(
          StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
          AddData(input1, 2, 10),
          CheckAnswer((10, 20, 30)),
          StopStream
        )
      }
    }
  }

  private def testForJoinKeyNullability(left: DataFrame, right: DataFrame): DataFrame = {
    val df1 = left.selectExpr("value as leftKey", "value * 2 as leftValue")
    val df2 = right.selectExpr("value as rightKey", "value * 3 as rightValue")

    df1.join(df2, expr("leftKey <=> rightKey"))
      .select("leftKey", "rightKey", "leftValue", "rightValue")
  }

  test("SPARK-62022: NULL window watermark column outside the join keys") {
    val leftInput = MemoryStream[(Int, Int)]
    val rightInput = MemoryStream[(Int, Int)]
    val lt = timestamp_seconds($"t")
    // The watermark is on a window struct that is NULL for a negative input.
    val left = leftInput.toDF().toDF("lk", "t")
      .select($"lk", $"t", when($"t" >= 0,
        struct(lt.as("start"), (lt + expr("INTERVAL 10 SECONDS")).as("end"))).as("lw"))
      .withWatermark("lw", "10 seconds")
    val right = rightInput.toDF().toDF("rk", "s")
    // Reference lw as a whole, so that nested column pruning keeps the struct in the join state.
    val joined = left.join(right, expr("lk = rk")).select($"lk", $"t", $"lw".isNull, $"s")

    testStream(joined)(
      AddData(leftInput, (1, -1), (1, 5)),
      CheckNewAnswer(),
      AddData(rightInput, (1, 7)),
      CheckNewAnswer(Row(1, -1, true, 7), Row(1, 5, false, 7)))
  }

  test("SPARK-62022: NULL window watermark column is kept while a range can still match it") {
    // The default rules evict the left input by lt2, which the range bounds. The legacy mode and
    // a restored checkpoint apply lt2's cutoff to the window lw instead, which reads its NULL.
    Seq(
      Nil,
      Seq(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> "false"),
      Seq(SQLConf.STREAMING_JOIN_LEGACY_EVICT_BY_EVENT_TIME.key -> "true")).foreach { confs =>
      val leftInput = MemoryStream[(Int, Int, Int)]
      val rightInput = MemoryStream[(Int, Int)]
      val lt = timestamp_seconds($"t")
      val left = leftInput.toDF().toDF("lk", "t", "u")
        .select($"lk", when($"t" >= 0,
          struct(lt.as("start"), (lt + expr("INTERVAL 10 SECONDS")).as("end"))).as("lw"),
          timestamp_seconds($"u").as("lt2"))
        .withWatermark("lw", "10 seconds")
      val right = rightInput.toDF().toDF("rk", "s")
        .select($"rk", timestamp_seconds($"s").as("rt"))
        .withWatermark("rt", "10 seconds")
      val joined = left.join(right,
        expr("lk = rk AND lt2 BETWEEN rt + INTERVAL 5 SECONDS AND rt + INTERVAL 15 SECONDS"))
        .select($"lk", $"lw".isNull, $"rt".cast("long"))

      withSQLConf(confs :+ (SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false"): _*) {
        testStream(joined)(
          AddData(leftInput, (1, -1, 100)),
          CheckNewAnswer(),
          AddData(rightInput, (1, 88)),
          CheckNewAnswer(Row(1, true, 88L)))
      }
    }
  }

  test("SPARK-63077: an end-first window in a join key is kept until its end passes the " +
      "watermark") {
    withSQLConf(SQLConf.STREAMING_WATERMARK_READ_WINDOW_END.key -> "true") {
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

      testStream(joined)(
        AddData(leftInput, (1, 100001)),
        CheckNewAnswer(),
        AddData(rightInput, (9, 100012)),
        CheckNewAnswer(),
        AddData(leftInput, (8, 100012)),
        CheckNewAnswer(),
        // The watermark is 100007, before the end of window [100001, 100011), so the state key
        // predicate keeps the left row, and the right row is not late.
        AddData(rightInput, (1, 100001)),
        CheckNewAnswer((1, 1)))
    }
  }
}

/** Adds tests that are specific to state format V1-V3 (not compatible with V4). */
abstract class StreamingInnerJoinSuite extends StreamingInnerJoinBase {
  import testImplicits._

  test("SPARK-63110: foreachBatch that runs a batch in a job of another session keeps the " +
      "allowMultiple value of the query") {
    val key = SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key
    val leftInput = MemoryStream[(Int, Int)]
    val rightInput = MemoryStream[(Int, Int)]
    // Two event time columns on the left input, which only the legacy mode allows. The state
    // manager of state format 4 does not accept such an input.
    val left = leftInput.toDF().toDF("lk", "t")
      .select($"lk", timestamp_seconds($"t").as("lt"))
      .withWatermark("lt", "10 seconds")
      .select($"lk", $"lt", $"lt".as("lt2"))
    val right = rightInput.toDF().toDF("rk", "t")
      .select($"rk", timestamp_seconds($"t").as("rt"))
      .withWatermark("rt", "10 seconds")
    val joined = left.join(right,
        expr("lk = rk AND rt BETWEEN lt - INTERVAL 5 SECONDS AND lt + INTERVAL 5 SECONDS"))
      .select($"lk", $"rk", $"lt2".cast("long"))
    // The legacy mode for the query, and the other value for the tasks of each batch.
    val output = outputOfForeachBatchInAnotherSession(
        joined, key, queryValue = "false", sessionValue = "true") { query =>
      leftInput.addData((1, 100), (2, 100))
      rightInput.addData((1, 101))
      query.processAllAvailable()
      rightInput.addData((2, 102))
      query.processAllAvailable()
    }.map(row => (row.getInt(0), row.getInt(1)))
    // With the value of `spark`, the late-row filter in tasks would fail the query with
    // MULTIPLE_EVENT_TIME_COLUMNS.
    assert(output.sortBy(_.toString) === Seq((1, 1), (2, 2)))
  }

  test("SPARK-63443: with allowMultiple set to true for the query, the driver rejects two event " +
      "time columns of a join input whatever the value of the job of each batch") {
    val key = SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key
    val readOnDriverKey = SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE_READ_ON_DRIVER.key
    // The join keeps no read of allowMultiple in tasks for checkpoints written before Spark 4.5,
    // as an earlier version could only fail the query there: with true for the query, the
    // eviction rules reject two event time columns on the driver, so the value in tasks never
    // changed rows. A checkpoint written before Spark 4.5 reads false for readOnDriver.
    Seq("false", "true").foreach { sessionValue =>
      val leftInput = MemoryStream[(Int, Int)]
      val rightInput = MemoryStream[(Int, Int)]
      val left = leftInput.toDF().toDF("lk", "t")
        .select($"lk", timestamp_seconds($"t").as("lt"))
        .withWatermark("lt", "10 seconds")
        .select($"lk", $"lt", $"lt".as("lt2"))
      val right = rightInput.toDF().toDF("rk", "t")
        .select($"rk", timestamp_seconds($"t").as("rt"))
        .withWatermark("rt", "10 seconds")
      // The output keeps lt2, so that column pruning does not remove the second event time
      // column from the left input.
      val joined = left.join(right,
          expr("lk = rk AND rt BETWEEN lt - INTERVAL 5 SECONDS AND lt + INTERVAL 5 SECONDS"))
        .select($"lk", $"rk", $"lt2".cast("long"))
      val e = intercept[StreamingQueryException] {
        outputOfForeachBatchInAnotherSession(
            joined, key, queryValue = "true", sessionValue = sessionValue,
            otherQueryConfs = Seq(readOnDriverKey -> "false")) { query =>
          leftInput.addData((1, 100))
          rightInput.addData((1, 101))
          query.processAllAvailable()
        }
      }
      assert(e.getMessage.contains("MULTIPLE_EVENT_TIME_COLUMNS"))
      // It is thrown when the driver builds the state watermark predicates, not in a task.
      val trace = e.getCause.getStackTrace.map(_.toString).mkString("\n")
      assert(trace.contains("getStateWatermarkPredicates"), trace)
    }
  }

  test("SPARK-62676: an exact decimal equi-join restarts from a rounding join's checkpoint") {
    // The rounding cast equality of earlier versions and the exact equality have the same
    // join key, and the exact equality's bound checks apply to the rows stored before the
    // restart, whether or not b is nullable.
    Seq(false, true).foreach { notNullRight =>
      withSQLConf(SQLConf.LEGACY_RETAIN_FRACTION_DIGITS_FIRST.key -> "false") {
        withTempDir { checkpointDir =>
          val leftInput = MemoryStream[(Int, String)]
          val rightInput = MemoryStream[(Int, String)]
          val left = leftInput.toDF()
            .select($"_1".as("lid"), $"_2".cast("decimal(38,6)").as("a"))
          val rightValue = $"_2".cast("decimal(38,3)")
          val right = rightInput.toDF().select($"_1".as("rid"),
            (if (notNullRight) coalesce(rightValue, lit(0).cast("decimal(38,3)")) else rightValue)
              .as("b"))
          def joined(condition: Column): DataFrame =
            left.join(right, condition).select($"lid", $"rid")

          testStream(joined(left("a").cast("decimal(38,3)") === right("b")))(
            StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
            AddData(leftInput, (1, "1.0005")),
            CheckAnswer(),
            StopStream)
          testStream(joined(left("a") === right("b")))(
            StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
            // The rounding equality would join the stored 1.0005 with 1.001.
            AddData(rightInput, (2, "1.001")),
            CheckNewAnswer(),
            AddData(leftInput, (3, "1.001")),
            CheckNewAnswer((3, 2)),
            StopStream)
        }
      }
    }
  }

  test("SPARK-62676: an exact decimal IN between join sides restarts from a rounding " +
      "join's checkpoint") {
    // The exact check of an IN whose value alone is rounded refers to the items of the other
    // side, so it applies to the rows stored before the restart even for NOT NULL items. A
    // one-item IN adds no equi-join key, so the state schema does not change.
    Seq(true, false).foreach { twoItems =>
      withSQLConf(SQLConf.LEGACY_RETAIN_FRACTION_DIGITS_FIRST.key -> "false") {
        withTempDir { checkpointDir =>
          val leftInput = MemoryStream[(Int, Int, String)]
          val rightInput = MemoryStream[(Int, Int, String, String)]
          val left = leftInput.toDF()
            .select($"_1".as("lk"), $"_2".as("lid"), $"_3".cast("decimal(38,6)").as("a"))
          def notNull(column: Column): Column =
            coalesce(column.cast("decimal(38,3)"), lit(0).cast("decimal(38,3)"))
          val right = rightInput.toDF().select($"_1".as("rk"), $"_2".as("rid"),
            notNull($"_3").as("b"), notNull($"_4").as("c"))
          val items = if (twoItems) Seq(right("b"), right("c")) else Seq(right("b"))
          def joined(value: Column): DataFrame =
            left.join(right, left("lk") === right("rk") && value.isin(items: _*))
              .select($"lid", $"rid")

          testStream(joined(left("a").cast("decimal(38,3)")))(
            StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
            AddData(leftInput, (1, 1, "1.0005")),
            CheckAnswer(),
            StopStream)
          testStream(joined(left("a")))(
            StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
            // The rounding IN would join the stored 1.0005 with 1.001.
            AddData(rightInput, (1, 2, "1.001", "2")),
            CheckNewAnswer(),
            AddData(leftInput, (1, 3, "1.001")),
            CheckNewAnswer((3, 2)),
            StopStream)
        }
      }
    }
  }

  testWithAppendAndUpdate("stream stream inner join on windows - with watermark") { outputMode =>
    val input1 = MemoryStream[Int]
    val input2 = MemoryStream[Int]

    val df1 = input1.toDF()
      .select($"value" as "key", timestamp_seconds($"value") as "timestamp",
        ($"value" * 2) as "leftValue")
      .withWatermark("timestamp", "10 seconds")
      .select($"key", window($"timestamp", "10 second"), $"leftValue")

    val df2 = input2.toDF()
      .select($"value" as "key", timestamp_seconds($"value") as "timestamp",
        ($"value" * 3) as "rightValue")
      .select($"key", window($"timestamp", "10 second"), $"rightValue")

    val joined = df1.join(df2, Seq("key", "window"))
      .select($"key", $"window.end".cast("long"), $"leftValue", $"rightValue")

    testStream(joined, outputMode)(
      AddData(input1, 1),
      CheckAnswer(),
      assertNumStateRows(total = 1, updated = 1),

      AddData(input2, 1),
      CheckAnswer((1, 10, 2, 3)),
      assertNumStateRows(total = 2, updated = 1),
      StopStream,
      StartStream(),

      AddData(input1, 25),
      CheckNewAnswer(),   // watermark = 15, no-data-batch should remove 2 rows having window=[0,10]
      assertNumStateRows(total = 1, updated = 1),

      AddData(input2, 25),
      CheckNewAnswer((25, 30, 50, 75)),
      assertNumStateRows(total = 2, updated = 1),
      StopStream,
      StartStream(),

      AddData(input2, 1),
      CheckNewAnswer(),                             // Should not join as < 15 removed
      assertNumStateRows(total = 2, updated = 0),   // row not add as 1 < state key watermark = 15

      AddData(input1, 5),
      CheckNewAnswer(),                             // Same reason as above
      assertNumStateRows(total = 2, updated = 0, droppedByWatermark = 1)
    )
  }

  test("SPARK-35896: metrics in StateOperatorProgress are output correctly") {
    val input1 = MemoryStream[Int]
    val input2 = MemoryStream[Int]

    val df1 = input1.toDF()
      .select($"value" as "key", timestamp_seconds($"value") as "timestamp",
        ($"value" * 2) as "leftValue")
      .withWatermark("timestamp", "10 seconds")
      .select($"key", window($"timestamp", "10 second"), $"leftValue")

    val df2 = input2.toDF()
      .select($"value" as "key", timestamp_seconds($"value") as "timestamp",
        ($"value" * 3) as "rightValue")
      .select($"key", window($"timestamp", "10 second"), $"rightValue")

    val joined = df1.join(df2, Seq("key", "window"))
      .select($"key", $"window.end".cast("long"), $"leftValue", $"rightValue")

    val useVirtualColumnFamilies =
      spark.sessionState.conf.getConf(SQLConf.STREAMING_JOIN_STATE_FORMAT_VERSION) >= 3
    // Number of shuffle partitions being used is 3
    val numStateStoreInstances = if (useVirtualColumnFamilies) {
      // Only one state store is created per partition if we're using virtual column families
      3
    } else {
      // Four state stores are created per partition otherwise
      3 * 4
    }

    testStream(joined)(
      StartStream(additionalConfs = Map(SQLConf.SHUFFLE_PARTITIONS.key -> "3")),
      AddData(input1, 1),
      CheckAnswer(),
      assertStateOperatorProgressMetric(operatorName = "symmetricHashJoin",
        numShufflePartitions = 3, numStateStoreInstances = numStateStoreInstances),

      AddData(input2, 1),
      CheckAnswer((1, 10, 2, 3)),
      assertNumStateRows(
        total = Seq(2), updated = Seq(1), droppedByWatermark = Seq(0), removed = Some(Seq(0))),

      AddData(input1, 25),
      CheckNewAnswer(),   // watermark = 15, no-data-batch should remove 2 rows having window=[0,10]
      assertNumStateRows(
        total = Seq(1), updated = Seq(1), droppedByWatermark = Seq(0), removed = Some(Seq(2))),

      AddData(input2, 25),
      CheckNewAnswer((25, 30, 50, 75)),
      assertNumStateRows(
        total = Seq(2), updated = Seq(1), droppedByWatermark = Seq(0), removed = Some(Seq(0)))
    )
  }

  // Only ran with virtual column family joins as the previous join version uses different schemas
  testWithVirtualColumnFamilyJoins(
    "SPARK-51779 Verify StateSchemaV3 writes correct key and value schemas for join operator") {
    withTempDir { checkpointDir =>
      val input1 = MemoryStream[Int]
      val input2 = MemoryStream[Int]

      val df1 = input1.toDF().select($"value" as "key", ($"value" * 2) as "leftValue")
      val df2 = input2.toDF().select($"value" as "key", ($"value" * 3) as "rightValue")
      val joined = df1.join(df2, "key")

      val metadataPathPostfix = "state/0/_stateSchema/default"
      val stateSchemaPath = new Path(checkpointDir.toString, s"$metadataPathPostfix")
      val hadoopConf = spark.sessionState.newHadoopConf()
      val fm = CheckpointFileManager.create(stateSchemaPath, hadoopConf)

      val keySchemaForNums = new StructType().add("field0", IntegerType)
      val keySchemaForIndex = keySchemaForNums.add("index", LongType)
      val numSchema: StructType = new StructType().add("value", LongType)
      val leftIndexSchema: StructType = new StructType()
        .add("key", IntegerType)
        .add("leftValue", IntegerType)
        .add("matched", BooleanType)
      val rightIndexSchema: StructType = new StructType()
        .add("key", IntegerType)
        .add("rightValue", IntegerType)
        .add("matched", BooleanType)

      val schemaLeftIndex = StateStoreColFamilySchema(
        "left-keyWithIndexToValue", 0,
        keySchemaForIndex, 0,
        leftIndexSchema,
        Some(NoPrefixKeyStateEncoderSpec(keySchemaForIndex)),
        None
      )
      val schemaLeftNum = StateStoreColFamilySchema(
        "left-keyToNumValues", 0,
        keySchemaForNums, 0,
        numSchema,
        Some(NoPrefixKeyStateEncoderSpec(keySchemaForNums)),
        None
      )
      val schemaRightIndex = StateStoreColFamilySchema(
        "right-keyWithIndexToValue", 0,
        keySchemaForIndex, 0,
        rightIndexSchema,
        Some(NoPrefixKeyStateEncoderSpec(keySchemaForIndex)),
        None
      )
      val schemaRightNum = StateStoreColFamilySchema(
        "right-keyToNumValues", 0,
        keySchemaForNums, 0,
        numSchema,
        Some(NoPrefixKeyStateEncoderSpec(keySchemaForNums)),
        None
      )

      testStream(joined)(
        StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
        AddData(input1, 1),
        CheckAnswer(),
        AddData(input2, 1, 10),
        CheckNewAnswer((1, 2, 3)),
        Execute { q =>
          val schemaFilePath = fm.list(stateSchemaPath).toSeq.head.getPath
          val providerId = StateStoreProviderId(
            StateStoreId(checkpointDir.getCanonicalPath, 0, 0), q.lastProgress.runId
          )
          val checker = new StateSchemaCompatibilityChecker(
            providerId,
            hadoopConf,
            List(schemaFilePath)
          )
          val colFamilySeq = checker.readSchemaFile()
          // Verify schema count and contents
          assert(colFamilySeq.length == 4)
          assert(colFamilySeq.map(_.toString).toSet == Set(
            schemaLeftIndex, schemaLeftNum, schemaRightIndex, schemaRightNum
          ).map(_.toString))
        },
        StopStream
      )
    }
  }
}

abstract class StreamingOuterJoinBase extends StreamingJoinSuite {

  import testImplicits._
  import org.apache.spark.sql.functions._

  test("SPARK-63373: left outer join emits a stored null as unmatched on eviction") {
    withTempDir { dir =>
      val input = new JoinRestartInput(dir, keyType = "TIMESTAMP")
      val left = input.left.withWatermark("lk", "5 seconds")
      val right = input.right.withWatermark("rk", "5 seconds")
      def joined(l: DataFrame): DataFrame = l.join(right,
        expr("lk = rk AND (rv > lv OR rv = 2)"), "left_outer")
        .select(unix_seconds($"lk"), $"lv", $"rv")

      val t7 = "1970-01-01T00:00:07Z"
      val t30 = "1970-01-01T00:00:30Z"
      input.addBatch(s"$t7,", s"$t7,1")
      testStream(joined(left))(input.start(), ProcessAllAvailable(), CheckNewAnswer(), StopStream)

      // The right row at 7 cannot match the stored null. Advancing the watermark evicts it.
      input.addBatch(s"$t30,0", s"$t7,3\n$t30,2")
      testStream(joined(left.filter($"lv".isNotNull)))(
        input.start(), ProcessAllAvailable(), CheckNewAnswer(Row(30L, 0, 2), Row(7L, null, null)),
        StopStream)
    }
  }

  private object RestartMode extends Enumeration {
    val WithoutRestart, WithRestart = Value
  }

  test("SPARK-62622: outer and semi joins bounded only by a repeated column fail analysis") {
    val leftInput = MemoryStream[(Int, Int)]
    val rightInput = MemoryStream[(Int, Int)]
    val left = leftInput.toDF().toDF("leftKey", "time")
      .select($"leftKey", timestamp_seconds($"time").as("leftTime"))
      .withWatermark("leftTime", "10 seconds")
    val right = rightInput.toDF().toDF("rightKey", "time")
      .select($"rightKey", timestamp_seconds($"time").as("rightTime"))
      .withWatermark("rightTime", "10 seconds")
    Seq("left_outer" -> "LeftOuter", "left_semi" -> "LeftSemi").foreach { case (how, joinType) =>
      val joined = left.join(right, expr("leftKey = rightKey AND " +
        "CAST(leftTime AS BIGINT) + CAST(leftTime AS BIGINT) > CAST(rightTime AS BIGINT)"), how)
      checkError(
        exception = intercept[AnalysisException] {
          joined.writeStream.format("noop").start()
        },
        condition = "STREAM_STREAM_JOIN_REPEATED_TIME_COLUMN",
        sqlState = "0A000",
        parameters = Map(
          "joinType" -> joinType,
          "comparison" -> ("\"((CAST(leftTime AS BIGINT) + CAST(leftTime AS BIGINT)) > " +
            "CAST(rightTime AS BIGINT))\""),
          "column" -> "`leftTime`"))
    }
  }

  test("SPARK-62622: a repeated column next to a literal the solver cannot read keeps the " +
      "generic error") {
    val leftInput = MemoryStream[(Int, Int)]
    val rightInput = MemoryStream[(Int, Int)]
    val left = leftInput.toDF().toDF("leftKey", "time")
      .select($"leftKey", timestamp_seconds($"time").as("leftTime"))
      .withWatermark("leftTime", "10 seconds")
    val right = rightInput.toDF().toDF("rightKey", "time")
      .select($"rightKey", timestamp_seconds($"time").as("rightTime"))
      .withWatermark("rightTime", "10 seconds")
    val joined = left.join(right, expr("leftKey = rightKey AND " +
      "CAST(leftTime AS BIGINT) + CAST(leftTime AS BIGINT) > " +
      "CAST(rightTime AS BIGINT) + CAST('10' AS BIGINT)"), "left_outer")
    checkError(
      exception = intercept[AnalysisException] {
        joined.writeStream.format("noop").start()
      },
      condition = "_LEGACY_ERROR_TEMP_3102",
      parameters = Map("msg" -> ("Stream-stream LeftOuter join between two streaming " +
        "DataFrame/Datasets is not supported without a watermark in the join keys, or a " +
        "watermark on the nullable side and an appropriate range condition")))
  }

  for {
    joinType <- Seq(LeftOuter, RightOuter)
    restartMode <- RestartMode.values
  } {
    test(s"SPARK-60378: $joinType eviction includes old unwatermarked keys, $restartMode") {
      val leftInput = MemoryStream[(Int, Int)]
      val rightInput = MemoryStream[(Int, Int)]
      val leftOuter = joinType == LeftOuter
      val left = {
        val df = leftInput.toDF().toDF("leftKey", "time")
          .select($"leftKey", timestamp_seconds($"time").as("leftTime"))
        if (leftOuter) df else df.withWatermark("leftTime", "10 seconds")
      }
      val right = {
        val df = rightInput.toDF().toDF("rightKey", "time")
          .select($"rightKey", timestamp_seconds($"time").as("rightTime"))
        if (leftOuter) df.withWatermark("rightTime", "10 seconds") else df
      }
      val joined = left.join(right,
        expr("leftKey = rightKey AND leftTime = rightTime"), joinType.toString)
        .select($"leftKey", $"rightKey", $"leftTime".cast("int"), $"rightTime".cast("int"))
      val unwatermarkedInput = if (leftOuter) leftInput else rightInput
      val watermarkedInput = if (leftOuter) rightInput else leftInput
      val expected = if (leftOuter) Row(2, null, 5, null) else Row(null, 2, null, 5)

      withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
        withTempDir { checkpointDir =>
          val start = StartStream(checkpointLocation = checkpointDir.getCanonicalPath)
          val setup = Seq(start,
            AddData(watermarkedInput, (9, 20)), CheckNewAnswer(),
            AddData(watermarkedInput, (9, 30)), CheckNewAnswer()) ++
            (if (restartMode == RestartMode.WithRestart) Seq(StopStream, start) else Nil)
          testStream(joined)((setup ++ Seq(
            // The setup batches advance the watermark to 10s and then 20s. This batch uses
            // 10s for late-input filtering and 20s for eviction. Reusing the previous 10s cutoff
            // as a scan bound would miss time=5s, which the unwatermarked input accepts.
            // Eviction must find this row and emit its unmatched outer-join result.
            AddData(unwatermarkedInput, (2, 5)), CheckNewAnswer(expected),
            AddData(watermarkedInput, (9, 40)), CheckNewAnswer(), StopStream)): _*)
        }
      }
    }
  }

  Seq("left_outer", "right_outer").foreach { joinType =>
    test(s"stream-stream $joinType join does not support Update mode") {
      val input1 = MemoryStream[Int]
      val input2 = MemoryStream[Int]

      val df1 = input1.toDF().select($"value" as "key", ($"value" * 2) as "leftValue")
      val df2 = input2.toDF().select($"value" as "key", ($"value" * 3) as "rightValue")
      val joined = df1.join(df2, Seq("key"), joinType)

      val e = intercept[AnalysisException] {
        testStream(joined, OutputMode.Update())(
          AddData(input1, 1),
          CheckAnswer()
        )
      }
      assert(e.getMessage.contains("is not supported in Update output mode"))
    }
  }

  test("left outer early state exclusion on left") {
    withTempDir { checkpointDir =>
      val (leftInput, rightInput, joined) = setupWindowedJoinWithLeftCondition("left_outer")

      testStream(joined)(
        StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
        MultiAddData(leftInput, 1, 2, 3)(rightInput, 3, 4, 5),
        // The left rows with leftValue <= 4 should generate their outer join row now and
        // not get added to the state.
        CheckNewAnswer(Row(3, 10, 6, "9"), Row(1, 10, 2, null), Row(2, 10, 4, null)),
        assertNumStateRows(total = 4, updated = 4),
        // We shouldn't get more outer join rows when the watermark advances.
        MultiAddData(leftInput, 20)(rightInput, 21),
        CheckNewAnswer(),
        StopStream,
        // Restart the query from the same checkpoint
        StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
        AddData(rightInput, 20),
        CheckNewAnswer((20, 30, 40, "60"))
      )
    }
  }

  test("left outer early state exclusion on right") {
    val (leftInput, rightInput, joined) = setupWindowedJoinWithRightCondition("left_outer")

    testStream(joined)(
      MultiAddData(leftInput, 3, 4, 5)(rightInput, 1, 2, 3),
      // The right rows with rightValue <= 7 should never be added to the state.
      CheckNewAnswer(Row(3, 10, 6, "9")),     // rightValue = 9 > 7 hence joined and added to state
      assertNumStateRows(total = 4, updated = 4),
      // When the watermark advances, we get the outer join rows just as we would if they
      // were added but didn't match the full join condition.
      MultiAddData(leftInput, 20)(rightInput, 21),  // watermark = 10, no-data-batch computes nulls
      CheckNewAnswer(Row(4, 10, 8, null), Row(5, 10, 10, null)),
      AddData(rightInput, 20),
      CheckNewAnswer(Row(20, 30, 40, "60"))
    )
  }

  test("right outer early state exclusion on left") {
    val (leftInput, rightInput, joined) = setupWindowedJoinWithLeftCondition("right_outer")

    testStream(joined)(
      MultiAddData(leftInput, 1, 2, 3)(rightInput, 3, 4, 5),
      // The left rows with leftValue <= 4 should never be added to the state.
      CheckNewAnswer(Row(3, 10, 6, "9")),     // leftValue = 7 > 4 hence joined and added to state
      assertNumStateRows(total = 4, updated = 4),
      // When the watermark advances, we get the outer join rows just as we would if they
      // were added but didn't match the full join condition.
      MultiAddData(leftInput, 20)(rightInput, 21), // watermark = 10, no-data-batch computes nulls
      CheckNewAnswer(Row(4, 10, null, "12"), Row(5, 10, null, "15")),
      AddData(rightInput, 20),
      CheckNewAnswer(Row(20, 30, 40, "60"))
    )
  }

  test("right outer early state exclusion on right") {
    val (leftInput, rightInput, joined) = setupWindowedJoinWithRightCondition("right_outer")

    testStream(joined)(
      MultiAddData(leftInput, 3, 4, 5)(rightInput, 1, 2, 3),
      // The right rows with rightValue <= 7 should generate their outer join row now and
      // not get added to the state.
      CheckNewAnswer(Row(3, 10, 6, "9"), Row(1, 10, null, "3"), Row(2, 10, null, "6")),
      assertNumStateRows(total = 4, updated = 4),
      // We shouldn't get more outer join rows when the watermark advances.
      MultiAddData(leftInput, 20)(rightInput, 21),
      CheckNewAnswer(),
      AddData(rightInput, 20),
      CheckNewAnswer((20, 30, 40, "60"))
    )
  }

  test("windowed left outer join") {
    val (leftInput, rightInput, joined) = setupWindowedJoin("left_outer")

    testStream(joined)(
      // Test inner part of the join.
      MultiAddData(leftInput, 1, 2, 3, 4, 5)(rightInput, 3, 4, 5, 6, 7),
      CheckNewAnswer((3, 10, 6, 9), (4, 10, 8, 12), (5, 10, 10, 15)),

      MultiAddData(leftInput, 21)(rightInput, 22), // watermark = 11, no-data-batch computes nulls
      CheckNewAnswer(Row(1, 10, 2, null), Row(2, 10, 4, null)),
      assertNumStateRows(total = 2, updated = 12),

      AddData(leftInput, 22),
      CheckNewAnswer(Row(22, 30, 44, 66)),
      assertNumStateRows(total = 3, updated = 1)
    )
  }

  test("windowed right outer join") {
    val (leftInput, rightInput, joined) = setupWindowedJoin("right_outer")

    testStream(joined)(
      // Test inner part of the join.
      MultiAddData(leftInput, 1, 2, 3, 4, 5)(rightInput, 3, 4, 5, 6, 7),
      CheckNewAnswer((3, 10, 6, 9), (4, 10, 8, 12), (5, 10, 10, 15)),

      MultiAddData(leftInput, 21)(rightInput, 22), // watermark = 11, no-data-batch computes nulls
      CheckNewAnswer(Row(6, 10, null, 18), Row(7, 10, null, 21)),
      assertNumStateRows(total = 2, updated = 12),

      AddData(leftInput, 22),
      CheckNewAnswer(Row(22, 30, 44, 66)),
      assertNumStateRows(total = 3, updated = 1)
    )
  }

  Seq(
    ("left_outer", Row(3, null, 5, null)),
    ("right_outer", Row(null, 2, null, 5))
  ).foreach { case (joinType: String, outerResult) =>
    test(s"${joinType.replace("_", " ")} with watermark range condition") {
      val (leftInput, rightInput, joined) = setupJoinWithRangeCondition(joinType)

      testStream(joined)(
        AddData(leftInput, (1, 5), (3, 5)),
        CheckAnswer(),
        AddData(rightInput, (1, 10), (2, 5)),
        CheckNewAnswer((1, 1, 5, 10)),
        AddData(rightInput, (1, 11)),
        CheckNewAnswer(), // no match as left time is too low
        assertNumStateRows(total = 5, updated = 5),

        // Increase event time watermark to 20s by adding data with time = 30s on both inputs
        AddData(leftInput, (1, 7), (1, 30)),
        CheckNewAnswer((1, 1, 7, 10), (1, 1, 7, 11)),
        assertNumStateRows(total = 7, updated = 2),
        AddData(rightInput, (0, 30)), // watermark = 30 - 10 = 20, no-data-batch computes nulls
        CheckNewAnswer(outerResult),
        assertNumStateRows(
          total = Seq(2), updated = Seq(1), droppedByWatermark = Seq(0),
          removed = Some(Seq(6)))
      )

      Seq(
        ("10 minutes",
          "interval 3 minutes 30 seconds"),
        ("10 minutes",
          "interval '3:30' minute to second")).foreach { case (watermark, bound) =>
        val (leftInput2, rightInput2, joined2) =
          setupJoinWithRangeCondition(
            joinType,
            watermark,
            bound,
            bound)

        testStream(joined2)(
          AddData(leftInput2, (1, 210), (3, 5)),
          CheckAnswer(),
          AddData(rightInput2, (1, 300), (2, 5)),
          CheckNewAnswer((1, 1, 210, 300)),
          AddData(rightInput2, (1, 450)),
          CheckNewAnswer(),
          assertNumStateRows(total = 5, updated = 5),
          AddData(leftInput2, (1, 260), (1, 1800)),
          CheckNewAnswer((1, 1, 260, 300), (1, 1, 260, 450)),
          assertNumStateRows(total = 7, updated = 2),
          AddData(rightInput2, (0, 1800)),
          CheckNewAnswer(outerResult),
          assertNumStateRows(
            total = Seq(2), updated = Seq(1), droppedByWatermark = Seq(0),
            removed = Some(Seq(6)))
        )
      }
    }
  }

  for (leftFirst <- Seq(true, false)) {
    test(s"left outer join with a constant bound on the left event time, left first = $leftFirst") {
      val leftInput = MemoryStream[(Int, Long)]
      val rightInput = MemoryStream[(Int, Long)]
      val left = leftInput.toDF().toDF("leftKey", "time")
        .select($"leftKey", timestamp_millis($"time").as("leftTime"))
        .withWatermark("leftTime", "1 hour")
      val right = rightInput.toDF().toDF("rightKey", "time")
        .select($"rightKey", timestamp_millis($"time").as("rightTime"))
        .withWatermark("rightTime", "1 hour")
      // The constant bound on leftTime is an absolute time, not an offset from either row.
      val joined = left.join(right, expr("leftKey = rightKey AND rightTime >= leftTime AND " +
          "CAST(leftTime AS DOUBLE) >= 1700000000"), "left_outer")
        .select($"leftKey", unix_millis($"leftTime"), unix_millis($"rightTime"))
      val leftData = AddData(leftInput, (1, 1800000000000L))
      val rightData = AddData(rightInput, (1, 1800000005000L))
      val (first, second) = if (leftFirst) (leftData, rightData) else (rightData, leftData)
      // The constant bound gives the left input no cutoff that rises with the right watermark, so
      // a new query fails (SPARK-61985). A checkpoint of an earlier version keeps running it.
      withSQLConf(SQLConf.STREAMING_JOIN_LEGACY_USE_ANY_SIGN_CUTOFFS.key -> "true") {
        testStream(joined)(
          first,
          CheckNewAnswer(),
          second,
          CheckNewAnswer((1, 1800000000000L, 1800000005000L)))
      }
    }
  }

  // When the join condition isn't true, the outer null rows must be generated, even if the join
  // keys themselves have a match.
  test("left outer join with non-key condition violated") {
    val (leftInput, simpleLeftDf) = setupStream("left", 2)
    val (rightInput, simpleRightDf) = setupStream("right", 3)

    val left = simpleLeftDf
      .select($"key", window($"leftTime", "10 second"), $"leftValue")
    val right = simpleRightDf
      .select($"key", window($"rightTime", "10 second"), $"rightValue")

    val joined = left.join(
        right,
        left("key") === right("key") && left("window") === right("window") &&
          $"leftValue" > 10 &&
          ($"rightValue" < 300 || $"rightValue" > 1000),
        "left_outer")
      .select(left("key"), left("window.end").cast("long"), $"leftValue",
        $"rightValue")

    testStream(joined)(
      // leftValue <= 10 should generate outer join rows even though it matches right keys
      MultiAddData(leftInput, 1, 2, 3)(rightInput, 1, 2, 3),
      CheckNewAnswer(Row(1, 10, 2, null), Row(2, 10, 4, null), Row(3, 10, 6, null)),
      assertNumStateRows(total = 3, updated = 3), // only right 1, 2, 3 added

      MultiAddData(leftInput, 20)(rightInput, 21), // watermark = 10, no-data-batch cleared < 10
      CheckNewAnswer(),
      assertNumStateRows(total = 2, updated = 2),  // only 20 and 21 left in state

      AddData(rightInput, 20),
      CheckNewAnswer(Row(20, 30, 40, 60)),
      assertNumStateRows(total = 3, updated = 1),

      // leftValue and rightValue both satisfying condition should not generate outer join rows
      MultiAddData(leftInput, 40, 41)(rightInput, 40, 41), // watermark = 31
      CheckNewAnswer((40, 50, 80, 120), (41, 50, 82, 123)),
      assertNumStateRows(total = 4, updated = 4),   // only left 40, 41 + right 40,41 left in state

      MultiAddData(leftInput, 70)(rightInput, 71), // watermark = 60
      CheckNewAnswer(),
      assertNumStateRows(total = 2, updated = 2), // only 70, 71 left in state

      AddData(rightInput, 70),
      CheckNewAnswer((70, 80, 140, 210)),
      assertNumStateRows(total = 3, updated = 1),

      // rightValue between 300 and 1000 should generate outer join rows even though it matches left
      MultiAddData(leftInput, 101, 102, 103)(rightInput, 101, 102, 103), // watermark = 91
      CheckNewAnswer(),
      assertNumStateRows(total = 6, updated = 3), // only 101 - 103 left in state

      MultiAddData(leftInput, 1000)(rightInput, 1001),
      CheckNewAnswer(
        Row(101, 110, 202, null),
        Row(102, 110, 204, null),
        Row(103, 110, 206, null)),
      assertNumStateRows(total = 2, updated = 2)
    )
  }

  test("SPARK-26187 self left outer join should not return outer nulls for already matched rows") {
    val (inputStream, query) = setupSelfJoin("left_outer")

    testStream(query)(
      AddData(inputStream, (1, 1L), (2, 2L), (3, 3L), (4, 4L), (5, 5L)),
      // batch 1 - global watermark = 0
      // states
      // left: (1, 1L), (2, 2L), (3, 3L), (4, 4L), (5, 5L)
      // right: (2, 2L), (4, 4L)
      CheckNewAnswer((2, 2L, 2, 2L), (4, 4L, 4, 4L)),
      assertNumStateRows(7, 7),

      AddData(inputStream, (6, 6L), (7, 7L), (8, 8L), (9, 9L), (10, 10L)),
      // batch 2 - global watermark = 5
      // states
      // left: (1, 1L), (2, 2L), (3, 3L), (4, 4L), (5, 5L), (6, 6L), (7, 7L), (8, 8L),
      //       (9, 9L), (10, 10L)
      // right: (6, 6L), (8, 8L), (10, 10L)
      // states evicted
      // left: nothing (it waits for 5 seconds more than watermark due to join condition)
      // right: (2, 2L), (4, 4L)
      // NOTE: look for evicted rows in right which are not evicted from left - they were
      // properly joined in batch 1
      CheckNewAnswer((6, 6L, 6, 6L), (8, 8L, 8, 8L), (10, 10L, 10, 10L)),
      assertNumStateRows(13, 8),

      AddData(inputStream, (11, 11L), (12, 12L), (13, 13L), (14, 14L), (15, 15L)),
      // batch 3
      // - global watermark = 9 <= min(9, 10)
      // states
      // left: (4, 4L), (5, 5L), (6, 6L), (7, 7L), (8, 8L), (9, 9L), (10, 10L), (11, 11L),
      //       (12, 12L), (13, 13L), (14, 14L), (15, 15L)
      // right: (10, 10L), (12, 12L), (14, 14L)
      // states evicted
      // left: (1, 1L), (2, 2L), (3, 3L)
      // right: (6, 6L), (8, 8L)
      CheckNewAnswer(
        Row(12, 12L, 12, 12L), Row(14, 14L, 14, 14L),
        Row(1, 1L, null, null), Row(3, 3L, null, null)),
      assertNumStateRows(15, 7)
    )
  }

  test("SPARK-26187 self right outer join should not return outer nulls for already matched rows") {
    val inputStream = MemoryStream[(Int, Long)]

    val df = inputStream.toDS()
      .select(col("_1").as("value"), timestamp_seconds($"_2").as("timestamp"))

    // we're just flipping "left" and "right" from left outer join and apply right outer join

    val leftStream = df
      // Introduce misses for ease of debugging
      .where(col("value") % 2 === 0)
      .select(col("value").as("leftId"), col("timestamp").as("leftTime"))

    val rightStream = df.select(col("value").as("rightId"), col("timestamp").as("rightTime"))

    val query = leftStream
      .withWatermark("leftTime", "5 seconds")
      .join(
        rightStream.withWatermark("rightTime", "5 seconds"),
        expr("leftId = rightId AND leftTime >= rightTime AND " +
          "leftTime <= rightTime + interval 5 seconds"),
        joinType = "rightOuter")
      .select(col("leftId"), col("leftTime").cast("int"),
        col("rightId"), col("rightTime").cast("int"))

    // we can just flip left and right in the explanation of left outer query test
    // to assume the status of right outer query, hence skip explaining here
    testStream(query)(
      AddData(inputStream, (1, 1L), (2, 2L), (3, 3L), (4, 4L), (5, 5L)),
      CheckNewAnswer((2, 2L, 2, 2L), (4, 4L, 4, 4L)),
      assertNumStateRows(7, 7),

      AddData(inputStream, (6, 6L), (7, 7L), (8, 8L), (9, 9L), (10, 10L)),
      CheckNewAnswer((6, 6L, 6, 6L), (8, 8L, 8, 8L), (10, 10L, 10, 10L)),
      assertNumStateRows(13, 8),

      AddData(inputStream, (11, 11L), (12, 12L), (13, 13L), (14, 14L), (15, 15L)),
      CheckNewAnswer(
        Row(12, 12L, 12, 12L), Row(14, 14L, 14, 14L),
        Row(null, null, 1, 1L), Row(null, null, 3, 3L)),
      assertNumStateRows(15, 7)
    )
  }

  test(
    "SPARK-26187 restore the stream-stream outer join query from Spark 2.4") {
    val inputStream = MemoryStream[(Int, Long)]
    val df = inputStream.toDS()
      .select(col("_1").as("value"), timestamp_seconds($"_2").as("timestamp"))

    val leftStream = df.select(col("value").as("leftId"), col("timestamp").as("leftTime"))

    val rightStream = df
      // Introduce misses for ease of debugging
      .where(col("value") % 2 === 0)
      .select(col("value").as("rightId"), col("timestamp").as("rightTime"))

    val query = leftStream
      .withWatermark("leftTime", "5 seconds")
      .join(
        rightStream.withWatermark("rightTime", "5 seconds"),
        expr("rightId = leftId AND rightTime >= leftTime AND " +
          "rightTime <= leftTime + interval 5 seconds"),
        joinType = "leftOuter")
      .select(col("leftId"), col("leftTime").cast("int"),
        col("rightId"), col("rightTime").cast("int"))

    val resourceUri = this.getClass.getResource(
      "/structured-streaming/checkpoint-version-2.4.0-streaming-join/").toURI
    val checkpointDir = Utils.createTempDir().getCanonicalFile
    // Copy the checkpoint to a temp dir to prevent changes to the original.
    // Not doing this will lead to the test passing on the first run, but fail subsequent runs.
    Utils.copyDirectory(new File(resourceUri), checkpointDir)
    inputStream.addData((1, 1L), (2, 2L), (3, 3L), (4, 4L), (5, 5L))

    /*
      Note: The checkpoint was generated using the following input in Spark version 2.4.0
      AddData(inputStream, (1, 1L), (2, 2L), (3, 3L), (4, 4L), (5, 5L)),
      // batch 1 - global watermark = 0
      // states
      // left: (1, 1L), (2, 2L), (3, 3L), (4, 4L), (5, 5L)
      // right: (2, 2L), (4, 4L)
      CheckNewAnswer((2, 2L, 2, 2L), (4, 4L, 4, 4L)),
      assertNumStateRows(7, 7),
      */

    // we just fail the query if the checkpoint was create from less than Spark 3.0
    val e = intercept[StreamingQueryException] {
      val writer = query.writeStream.format("console")
        .option("checkpointLocation", checkpointDir.getAbsolutePath).start()
      inputStream.addData((7, 7L), (8, 8L))
      eventually(timeout(streamingTimeout)) {
        assert(writer.exception.isDefined)
      }
      throw writer.exception.get
    }
    assert(e.getMessage.toLowerCase(Locale.ROOT)
      .contains("the query is using stream-stream leftouter join with state format version 1"))
  }

  test("SPARK-29438: ensure UNION doesn't lead stream-stream join to use shifted partition IDs") {
    def constructUnionDf(desiredPartitionsForInput1: Int)
        : (MemoryStream[Int], MemoryStream[Int], MemoryStream[Int], DataFrame) = {
      val input1 = MemoryStream[Int](spark, desiredPartitionsForInput1)
      val df1 = input1.toDF()
        .select(
          $"value" as "key",
          $"value" as "leftValue",
          $"value" as "rightValue")
      val (input2, df2) = setupStream("left", 2)
      val (input3, df3) = setupStream("right", 3)

      val joined = df2
        .join(df3,
          df2("key") === df3("key") && df2("leftTime") === df3("rightTime"),
          "inner")
        .select(df2("key"), $"leftValue", $"rightValue")

      (input1, input2, input3, df1.union(joined))
    }

    withTempDir { tempDir =>
      val (input1, input2, input3, unionDf) = constructUnionDf(2)

      testStream(unionDf)(
        StartStream(checkpointLocation = tempDir.getAbsolutePath),
        MultiAddData(
          (input1, Seq(11, 12, 13)),
          (input2, Seq(11, 12, 13, 14, 15)),
          (input3, Seq(13, 14, 15, 16, 17))),
        CheckNewAnswer(Row(11, 11, 11), Row(12, 12, 12), Row(13, 13, 13), Row(13, 26, 39),
          Row(14, 28, 42), Row(15, 30, 45)),
        StopStream
      )

      // We're restoring the query with different number of partitions in left side of UNION,
      // which leads right side of union to have mismatched partition IDs if it relies on
      // TaskContext.partitionId(). SPARK-29438 fixes this issue to not rely on it.

      val (newInput1, newInput2, newInput3, newUnionDf) = constructUnionDf(3)

      newInput1.addData(11, 12, 13)
      newInput2.addData(11, 12, 13, 14, 15)
      newInput3.addData(13, 14, 15, 16, 17)

      testStream(newUnionDf)(
        StartStream(checkpointLocation = tempDir.getAbsolutePath),
        MultiAddData(
          (newInput1, Seq(21, 22, 23)),
          (newInput2, Seq(21, 22, 23, 24, 25)),
          (newInput3, Seq(23, 24, 25, 26, 27))),
        CheckNewAnswer(Row(21, 21, 21), Row(22, 22, 22), Row(23, 23, 23), Row(23, 46, 69),
          Row(24, 48, 72), Row(25, 50, 75))
      )
    }
  }

  test("SPARK-32148 stream-stream join regression on Spark 3.0.0") {
    val input1 = MemoryStream[(Timestamp, String, String)]
    val df1 = input1.toDF()
      .selectExpr("_1 as eventTime", "_2 as id", "_3 as comment")
      .withWatermark(s"eventTime", "2 minutes")

    val input2 = MemoryStream[(Timestamp, String, String)]
    val df2 = input2.toDF()
      .selectExpr("_1 as eventTime", "_2 as id", "_3 as name")
      .withWatermark(s"eventTime", "4 minutes")

    val joined = df1.as("left")
      .join(df2.as("right"),
        expr("""
               |left.id = right.id AND left.eventTime BETWEEN
               |  right.eventTime - INTERVAL 30 seconds AND
               |  right.eventTime + INTERVAL 30 seconds
             """.stripMargin),
        joinType = "leftOuter")

    val inputDataForInput1 = Seq(
      (Timestamp.valueOf("2020-01-01 00:00:00"), "abc", "has no join partner"),
      (Timestamp.valueOf("2020-01-02 00:00:00"), "abc", "joined with A"),
      (Timestamp.valueOf("2020-01-02 01:00:00"), "abc", "joined with B"))

    val inputDataForInput2 = Seq(
      (Timestamp.valueOf("2020-01-02 00:00:10"), "abc", "A"),
      (Timestamp.valueOf("2020-01-02 00:59:59"), "abc", "B"),
      (Timestamp.valueOf("2020-01-02 02:00:00"), "abc", "C"))

    val expectedOutput = Seq(
      (Timestamp.valueOf("2020-01-01 00:00:00"), "abc", "has no join partner", null, null, null),
      (Timestamp.valueOf("2020-01-02 00:00:00"), "abc", "joined with A",
        Timestamp.valueOf("2020-01-02 00:00:10"), "abc", "A"),
      (Timestamp.valueOf("2020-01-02 01:00:00"), "abc", "joined with B",
        Timestamp.valueOf("2020-01-02 00:59:59"), "abc", "B"))

    testStream(joined)(
      MultiAddData((input1, inputDataForInput1), (input2, inputDataForInput2)),
      CheckNewAnswer(expectedOutput.head, expectedOutput.tail: _*)
    )
  }

  test("left-outer: joining non-nullable left join key with nullable right join key") {
    val input1 = MemoryStream[(Int, Int)]
    val input2 = MemoryStream[(JInteger, Int)]

    val joined = testForLeftOuterJoinKeyNullability(input1.toDF(), input2.toDF())

    testStream(joined)(
      AddData(input1, (1, 1), (1, 2), (1, 3), (1, 4), (1, 5)),
      AddData(input2,
        (JInteger.valueOf(1), 3),
        (JInteger.valueOf(1), 4),
        (JInteger.valueOf(1), 5),
        (JInteger.valueOf(1), 6)
      ),
      CheckNewAnswer(
        Row(1, 1, 3, 3, 10, 6, 9),
        Row(1, 1, 4, 4, 10, 8, 12),
        Row(1, 1, 5, 5, 10, 10, 15)),
      AddData(input1, (1, 21)),
      // right-null join
      AddData(input2, (JInteger.valueOf(1), 22)), // watermark = 11, no-data-batch computes nulls
      CheckNewAnswer(
        Row(1, null, 1, null, 10, 2, null),
        Row(1, null, 2, null, 10, 4, null)
      )
    )
  }

  test("left-outer: joining nullable left join key with non-nullable right join key") {
    val input1 = MemoryStream[(JInteger, Int)]
    val input2 = MemoryStream[(Int, Int)]

    val joined = testForLeftOuterJoinKeyNullability(input1.toDF(), input2.toDF())

    testStream(joined)(
      AddData(input1,
        (JInteger.valueOf(1), 1),
        (null, 2),
        (JInteger.valueOf(1), 3),
        (JInteger.valueOf(1), 4),
        (JInteger.valueOf(1), 5)),
      AddData(input2, (1, 3), (1, 4), (1, 5), (1, 6)),
      CheckNewAnswer(
        Row(1, 1, 3, 3, 10, 6, 9),
        Row(1, 1, 4, 4, 10, 8, 12),
        Row(1, 1, 5, 5, 10, 10, 15)),
      // right-null join
      AddData(input1, (JInteger.valueOf(1), 21)),
      AddData(input2, (1, 22)), // watermark = 11, no-data-batch computes nulls
      CheckNewAnswer(
        Row(1, null, 1, null, 10, 2, null),
        Row(null, null, 2, null, 10, 4, null)
      )
    )
  }

  test("left-outer: joining nullable left join key with nullable right join key") {
    val input1 = MemoryStream[(JInteger, Int)]
    val input2 = MemoryStream[(JInteger, Int)]

    val joined = testForLeftOuterJoinKeyNullability(input1.toDF(), input2.toDF())

    testStream(joined)(
      AddData(input1,
        (JInteger.valueOf(1), 1),
        (null, 2),
        (JInteger.valueOf(1), 3),
        (null, 4),
        (JInteger.valueOf(1), 5)),
      AddData(input2,
        (JInteger.valueOf(1), 3),
        (null, 4),
        (JInteger.valueOf(1), 5),
        (JInteger.valueOf(1), 6)),
      CheckNewAnswer(
        Row(1, 1, 3, 3, 10, 6, 9),
        Row(null, null, 4, 4, 10, 8, 12),
        Row(1, 1, 5, 5, 10, 10, 15)),
      // right-null join
      AddData(input1, (JInteger.valueOf(1), 21)),
      AddData(input2, (JInteger.valueOf(1), 22)), // watermark = 11, no-data-batch computes nulls
      CheckNewAnswer(
        Row(1, null, 1, null, 10, 2, null),
        Row(null, null, 2, null, 10, 4, null)
      )
    )
  }

  private def testForLeftOuterJoinKeyNullability(left: DataFrame, right: DataFrame): DataFrame = {
    val df1 = left
      .selectExpr("_1 as leftKey1", "_2 as leftKey2", "timestamp_seconds(_2) as leftTime",
        "_2 * 2 as leftValue")
      .withWatermark("leftTime", "10 seconds")
    val df2 = right
      .selectExpr(
        "_1 as rightKey1", "_2 as rightKey2", "timestamp_seconds(_2) as rightTime",
        "_2 * 3 as rightValue")
      .withWatermark("rightTime", "10 seconds")

    val windowed1 = df1.select($"leftKey1", $"leftKey2",
      window($"leftTime", "10 second").as(Symbol("leftWindow")), $"leftValue")
    val windowed2 = df2.select($"rightKey1", $"rightKey2",
      window($"rightTime", "10 second").as(Symbol("rightWindow")), $"rightValue")
    windowed1.join(windowed2,
      expr("leftKey1 <=> rightKey1 AND leftKey2 = rightKey2 AND leftWindow = rightWindow"),
      "left_outer"
    ).select($"leftKey1", $"rightKey1", $"leftKey2", $"rightKey2",
      $"leftWindow.end".cast("long"), $"leftValue", $"rightValue")
  }

  test("SPARK-38684: outer join works correctly even if processing input rows and " +
    "evicting state rows for same grouping key happens in the same micro-batch") {

    // The test is to demonstrate the correctness issue in outer join before SPARK-38684.
    withSQLConf(
      SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false",
      SQLConf.STATE_STORE_PROVIDER_CLASS.key -> classOf[RocksDBStateStoreProvider].getName) {

      val input1 = MemoryStream[(Timestamp, String, String)]
      val df1 = input1.toDF()
        .selectExpr("_1 as eventTime", "_2 as id", "_3 as comment")
        .withWatermark("eventTime", "0 second")

      val input2 = MemoryStream[(Timestamp, String, String)]
      val df2 = input2.toDF()
        .selectExpr("_1 as eventTime", "_2 as id", "_3 as comment")
        .withWatermark("eventTime", "0 second")

      val joined = df1.as("left")
        .join(df2.as("right"),
          expr("""
                 |left.id = right.id AND left.eventTime BETWEEN
                 |  right.eventTime - INTERVAL 30 seconds AND
                 |  right.eventTime + INTERVAL 30 seconds
             """.stripMargin),
          joinType = "leftOuter")

      testStream(joined)(
        MultiAddData(
          (input1, Seq((Timestamp.valueOf("2020-01-02 00:00:00"), "abc", "left in batch 1"))),
          (input2, Seq((Timestamp.valueOf("2020-01-02 00:01:00"), "abc", "right in batch 1")))
        ),
        CheckNewAnswer(),
        MultiAddData(
          (input1, Seq((Timestamp.valueOf("2020-01-02 01:00:00"), "abc", "left in batch 2"))),
          (input2, Seq((Timestamp.valueOf("2020-01-02 01:01:00"), "abc", "right in batch 2")))
        ),
        // watermark advanced to "2020-01-02 00:00:00"
        CheckNewAnswer(),
        AddData(input1, (Timestamp.valueOf("2020-01-02 01:30:00"), "abc", "left in batch 3")),
        // watermark advanced to "2020-01-02 01:00:00"
        CheckNewAnswer(
          (Timestamp.valueOf("2020-01-02 00:00:00"), "abc", "left in batch 1", null, null, null)
        ),
        // left side state should still contain "left in batch 2" and "left in batch 3"
        // we should see both rows in the left side since
        // - "left in batch 2" is going to be evicted in this batch
        // - "left in batch 3" is going to be matched with new row in right side
        AddData(input2,
          (Timestamp.valueOf("2020-01-02 01:30:10"), "abc", "match with left in batch 3")),
        // watermark advanced to "2020-01-02 01:01:00"
        CheckNewAnswer(
          (Timestamp.valueOf("2020-01-02 01:00:00"), "abc", "left in batch 2",
            null, null, null),
          (Timestamp.valueOf("2020-01-02 01:30:00"), "abc", "left in batch 3",
            Timestamp.valueOf("2020-01-02 01:30:10"), "abc", "match with left in batch 3")
        )
      )
    }
  }

  test("SPARK-62038: restart evicts state that the cutoff of the previous run kept") {
    val leftInput = MemoryStream[(Int, Long)]
    val rightInput = MemoryStream[(Int, Long)]
    val left = leftInput.toDF().toDF("leftKey", "time")
      .select($"leftKey", timestamp_seconds($"time").as("lt"))
      .withWatermark("lt", "1 second")
    val right = rightInput.toDF().toDF("rightKey", "time")
      .select($"rightKey", timestamp_seconds($"time").as("rt"))
      .withWatermark("rt", "1 second")
    def joined(seconds: Int): DataFrame = left
      .join(right, expr(s"leftKey = rightKey AND lt > rt - INTERVAL $seconds SECONDS"),
        "left_outer")
      .select($"leftKey", $"lt".cast("long"), $"rt".cast("long"))

    withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
      withTempDir { checkpointDir =>
        val start = StartStream(checkpointLocation = checkpointDir.getCanonicalPath)
        testStream(joined(10))(
          start,
          MultiAddData(leftInput, (1, 20L))(rightInput, (9, 20L)),
          CheckNewAnswer(),
          MultiAddData(leftInput, (8, 27L))(rightInput, (9, 27L)),
          CheckNewAnswer(),
          // The watermark is 26 and the cutoff 16, so lt = 20 stays in state.
          AddData(rightInput, (9, 28L)),
          CheckNewAnswer(),
          StopStream)
        // The restarted query cuts off at 21, above the 16 of the previous run. An upgrade that
        // raises a cutoff, such as SPARK-61985, restarts the same way.
        testStream(joined(5))(
          start,
          AddData(rightInput, (9, 29L)),
          CheckNewAnswer(Row(1, 20L, null)))
      }
    }
  }

  for {
    joinType <- Seq("inner", "left_outer", "full_outer")
    windowKey <- Seq(true, false)
    nullsInFirstBatch <- Seq(true, false)
  } {
    val keyType = if (windowKey) "window" else "timestamp"
    val batch = if (nullsInFirstBatch) "the first" else "a later"
    test(s"SPARK-62046: $joinType join with NULL watermarked $keyType keys in $batch batch") {
      val leftInput = MemoryStream[(Int, Int)]
      val nullInput = MemoryStream[Int]
      val rightInput = MemoryStream[(Int, Int)]
      val leftWithTime = leftInput.toDF().toDF("lk", "t")
        .select($"lk", timestamp_seconds($"t").as("lt"))
        .withWatermark("lt", "10 seconds")
      val keyed = leftWithTime.select($"lk",
        (if (windowKey) window($"lt", "10 seconds") else $"lt").as("lw"))
      // A union keeps the watermark on lw, which is NULL for the rows of nullInput.
      val left = keyed.union(nullInput.toDF().toDF("lk")
        .select($"lk", lit(null).cast(keyed.schema("lw").dataType).as("lw")))
      // The right key has no watermark and is NULL for a negative input.
      val rightTime = when($"s" >= 0, timestamp_seconds($"s"))
      val rightKey = if (windowKey) {
        when($"s" >= 0, struct(rightTime.as("start"),
          (rightTime + expr("INTERVAL 10 SECONDS")).as("end")))
      } else {
        rightTime
      }
      val right = rightInput.toDF().toDF("rk", "s").select($"rk", rightKey.as("rw"))
      val (leftEnd, rightEnd) = if (windowKey) ($"lw.end", $"rw.end") else ($"lw", $"rw")
      // In half of the cases, a conjunct on a preserved input, which all rows pass, stays in the
      // join as a pre join filter.
      val sideConjunct = joinType match {
        case "left_outer" if !nullsInFirstBatch => " AND lk > 0"
        case "full_outer" if !nullsInFirstBatch => " AND lk > 0 AND rk > 0"
        case _ => ""
      }
      val joined = left.join(right, expr(s"lk = rk AND lw = rw$sideConjunct"), joinType)
        .select($"lk", leftEnd.cast("long"), $"rk", rightEnd.cast("long"))

      // Left time 5 is in window [0, 10).
      val (rightStart, end) = if (windowKey) (0, 10) else (5, 5)
      val matched = Row(1, end, 1, end)
      // NULL keys never match, so an outer join outputs them at once, padded with NULLs.
      val nullRows = joinType match {
        case "left_outer" => Seq(Row(7, null, null, null))
        case "full_outer" => Seq(Row(7, null, null, null), Row(null, null, 7, null))
        case _ => Nil
      }
      val addMatching = Seq(AddData(leftInput, (1, 5)), AddData(rightInput, (1, rightStart)))
      val addNulls = Seq(AddData(nullInput, 7), AddData(rightInput, (7, -1)))
      val firstBatches = if (nullsInFirstBatch) {
        Seq(StreamProgressLockedActions(addMatching ++ addNulls),
          CheckNewAnswer(matched +: nullRows: _*))
      } else {
        Seq(StreamProgressLockedActions(addMatching), CheckNewAnswer(matched),
          StreamProgressLockedActions(addNulls), CheckNewAnswer(nullRows: _*))
      }

      // Without constraint propagation, no inferred IS NOT NULL filter removes the NULL keys
      // before the join, so every side of each join type sees them. The watermark direction
      // check rejects an outer join with a right input without a watermark, so the test runs it
      // as a query restarted from a checkpoint of an earlier version, which only warns.
      withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false",
          SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false",
          SQLConf.STREAMING_JOIN_LEGACY_ACCEPT_UNSAFE_WATERMARK_DIRECTION.key -> "true") {
        testStream(joined)(firstBatches ++ Seq(
          // The watermark moves to 90 seconds, and the next batch evicts the rows at 5 and 10.
          AddData(leftInput, (2, 100)),
          CheckNewAnswer(),
          AddData(leftInput),
          CheckNewAnswer(),
          // Only the left row at 100 stays in state; the NULL-key rows were never stored.
          AssertOnQuery { q =>
            q.lastProgress.stateOperators.head.numRowsTotal == 1
          }): _*)
      }
    }
  }

  // A negative input is NULL.
  private def nullIfNegative(name: String): Column = when(col(name) >= 0, col(name))

  private def nullableKeyed(input: MemoryStream[(Int, Int)], side: String): DataFrame =
    input.toDF().toDF("k", "t")
      .select(nullIfNegative("k").as(s"${side}k"), timestamp_seconds($"t").as(s"${side}t"))
      .withWatermark(s"${side}t", "10 seconds")

  private val timeRange = "rt BETWEEN lt - INTERVAL 5 SECONDS AND lt + INTERVAL 5 SECONDS"

  // As in a batch join, a row whose join key has a NULL never matches, so an outer join outputs
  // it at once, padded with NULLs, and it is not stored. Null-safe equality still matches NULLs,
  // also on columns whose type's default is NULL, whose rewritten keys are NULL on every row.
  for ((operator, nullsMatch, nullTypedKey, nullTypedColumn) <- Seq(
      ("=", false, "", None),
      ("<=>", true, "", None),
      ("<=>", true, " next to a null-safe key on NULL-typed columns", Some(lit(null))),
      ("=", false, " next to a null-safe key on columns of a user-defined type stored as NullType",
        Some(lit(null).cast(new NullUDT()))))) {
    test(s"SPARK-61382: full outer join on nullable keys compared by $operator$nullTypedKey") {
      val leftInput = MemoryStream[(Int, Int)]
      val rightInput = MemoryStream[(Int, Int)]
      val (left, right) = (nullableKeyed(leftInput, "l"), nullableKeyed(rightInput, "r"))
      val joined = (nullTypedColumn match {
          case Some(c) =>
            left.withColumn("ln", c).join(right.withColumn("rn", c),
              expr(s"lk $operator rk AND ln <=> rn AND $timeRange"), "full_outer")
          case None =>
            left.join(right, expr(s"lk $operator rk AND $timeRange"), "full_outer")
        }).select($"lk", $"lt".cast("long"), $"rk", $"rt".cast("long"))
      val nullRows = if (nullsMatch) {
        Seq(Row(null, 5L, null, 6L))
      } else {
        Seq(Row(null, 5L, null, null), Row(null, null, null, 6L))
      }
      withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
        testStream(joined)(
          MultiAddData(leftInput, (1, 5), (-1, 5))(rightInput, (1, 6), (-1, 6)),
          CheckNewAnswer(Row(1, 5L, 1, 6L) +: nullRows: _*),
          // Both inputs have a watermark, so the watermark moves to 90 seconds only once both
          // reach time 100, and the next batch evicts the rows at 5 and 6 without output.
          MultiAddData(leftInput, (2, 100))(rightInput, (3, 100)),
          CheckNewAnswer(),
          AddData(leftInput),
          CheckNewAnswer(),
          // Only the two rows at 100 remain in state.
          AssertOnQuery { q =>
            q.lastProgress.stateOperators.head.numRowsTotal == 2
          })
      }
    }
  }

  test("SPARK-61382: NULL equality keys match each other when the setting is disabled") {
    val leftInput = MemoryStream[(Int, Int)]
    val rightInput = MemoryStream[(Int, Int)]
    val joined = nullableKeyed(leftInput, "l").join(nullableKeyed(rightInput, "r"),
        expr(s"lk = rk AND $timeRange"), "full_outer")
      .select($"lk", $"lt".cast("long"), $"rk", $"rt".cast("long"))
    withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false",
        SQLConf.STREAMING_JOIN_SKIP_NULL_EQUALITY_KEYS.key -> "false") {
      testStream(joined)(
        MultiAddData(leftInput, (1, 5), (-1, 5))(rightInput, (1, 6), (-1, 6)),
        CheckNewAnswer(Row(1, 5L, 1, 6L), Row(null, 5L, null, 6L)),
        // Every row is stored, including the two with a NULL key.
        AssertOnQuery { q =>
          q.lastProgress.stateOperators.head.numRowsTotal == 4
        })
    }
  }

  test("SPARK-61382: NULL-key rows stored before a restart that enables the setting") {
    val leftInput = MemoryStream[(Int, Int)]
    val rightInput = MemoryStream[(Int, Int)]
    val joined = nullableKeyed(leftInput, "l").join(nullableKeyed(rightInput, "r"),
        expr(s"lk = rk AND $timeRange"), "full_outer")
      .select($"lk", $"lt".cast("long"), $"rk", $"rt".cast("long"))
    val skipNullKeys = SQLConf.STREAMING_JOIN_SKIP_NULL_EQUALITY_KEYS.key
    // withSQLConf restores the setting afterwards, which StartStream alone does not do when two
    // starts set it.
    withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false",
        skipNullKeys -> "true") {
      testStream(joined)(
        // With the setting off, the left row with a NULL key is stored.
        StartStream(additionalConfs = Map(skipNullKeys -> "false")),
        MultiAddData(leftInput, (1, 5), (-1, 5))(rightInput, (1, 6)),
        CheckNewAnswer(Row(1, 5L, 1, 6L)),
        AssertOnQuery { q =>
          q.lastProgress.stateOperators.head.numRowsTotal == 3
        },
        StopStream,
        // After the restart, the new right row with a NULL key does not match the stored left
        // row, comes out at once, padded with NULLs, and is not stored.
        StartStream(additionalConfs = Map(skipNullKeys -> "true")),
        AddData(rightInput, (-1, 6)),
        CheckNewAnswer(Row(null, null, null, 6L)),
        AssertOnQuery { q =>
          q.lastProgress.stateOperators.head.numRowsTotal == 3
        },
        // Eviction outputs the stored left row, which never matched, padded with NULLs.
        MultiAddData(leftInput, (2, 100))(rightInput, (3, 100)),
        CheckNewAnswer(),
        AddData(leftInput),
        CheckNewAnswer(Row(null, 5L, null, null)),
        AssertOnQuery { q =>
          q.lastProgress.stateOperators.head.numRowsTotal == 2
        })
    }
  }

  test("SPARK-63276: full outer join in foreachBatch that runs a batch in a job of another " +
      "session keeps the skipNullEqualityKeys value of the query") {
    val leftInput = MemoryStream[(Int, Int)]
    val rightInput = MemoryStream[(Int, Int)]
    val joined = nullableKeyed(leftInput, "l").join(nullableKeyed(rightInput, "r"),
        expr(s"lk = rk AND $timeRange"), "full_outer")
      .select($"lk", $"lt".cast("long"), $"rk", $"rt".cast("long"))
    // The query skips NULL keys, and the tasks of each batch get the other value.
    val output = outputOfForeachBatchInAnotherSession(joined,
        SQLConf.STREAMING_JOIN_SKIP_NULL_EQUALITY_KEYS.key, queryValue = "true",
        sessionValue = "false",
        otherQueryConfs = Seq(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false")) {
      query =>
        leftInput.addData((1, 5), (-1, 5))
        rightInput.addData((1, 6), (-1, 6))
        query.processAllAvailable()
    }
    // As in a batch join, the rows with a NULL key do not match each other.
    assert(output.toSet ===
      Set(Row(1, 5L, 1, 6L), Row(null, 5L, null, null), Row(null, null, null, 6L)))
  }

  test("SPARK-63276: full outer join in foreachBatch that runs a batch in a job of another " +
      "session keeps the legacy skipNullEqualityKeys value of the query") {
    val leftInput = MemoryStream[(Int, Int)]
    val rightInput = MemoryStream[(Int, Int)]
    val joined = nullableKeyed(leftInput, "l").join(nullableKeyed(rightInput, "r"),
        expr(s"lk = rk AND $timeRange"), "full_outer")
      .select($"lk", $"lt".cast("long"), $"rk", $"rt".cast("long"))
    // The query matches NULL keys, as before the setting, and the tasks of each batch get the
    // default value.
    val output = outputOfForeachBatchInAnotherSession(joined,
        SQLConf.STREAMING_JOIN_SKIP_NULL_EQUALITY_KEYS.key, queryValue = "false",
        sessionValue = "true",
        otherQueryConfs = Seq(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false")) {
      query =>
        leftInput.addData((1, 5), (-1, 5))
        rightInput.addData((1, 6), (-1, 6))
        query.processAllAvailable()
    }
    assert(output.toSet === Set(Row(1, 5L, 1, 6L), Row(null, 5L, null, 6L)))
  }

  // coalesce is not null intolerant, so the optimizer infers no IS NOT NULL filter on its inputs,
  // and the NULL keys reach the join of every join type.
  Seq("inner", "left_outer", "left_semi").foreach { joinType =>
    test(s"SPARK-61382: $joinType join on coalesce keys with a time range") {
      val leftInput = MemoryStream[(Int, Int, Int)]
      val rightInput = MemoryStream[(Int, Int, Int)]
      def keyed(input: MemoryStream[(Int, Int, Int)], side: String): DataFrame =
        input.toDF().toDF("x", "y", "t")
          .select(nullIfNegative("x").as(s"${side}x"), nullIfNegative("y").as(s"${side}y"),
            timestamp_seconds($"t").as(s"${side}t"))
          .withWatermark(s"${side}t", "10 seconds")
      val joined = keyed(leftInput, "l").join(keyed(rightInput, "r"),
        expr(s"coalesce(lx, ly) = coalesce(rx, ry) AND $timeRange"), joinType)
      val leftColumns = Seq($"lx", $"ly", $"lt".cast("long"))
      // A left semi join outputs the left columns only.
      val (output, expectedRows, storedRows) = joinType match {
        case "left_semi" =>
          // The right side goes first, and a matched left row is not stored.
          (joined.select(leftColumns: _*), Seq(Row(1, null, 5L)), 1)
        case _ =>
          val nullRows =
            if (joinType == "left_outer") Seq(Row(null, null, 5L, null, null, null)) else Nil
          (joined.select(leftColumns ++ Seq($"rx", $"ry", $"rt".cast("long")): _*),
            Row(1, null, 5L, null, 1, 6L) +: nullRows, 2)
      }
      withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
        testStream(output)(
          MultiAddData(leftInput, (1, -1, 5), (-1, -1, 5))(rightInput, (-1, 1, 6), (-1, -1, 6)),
          CheckNewAnswer(expectedRows: _*),
          // Only the rows without a NULL key are stored.
          AssertOnQuery { q =>
            q.lastProgress.stateOperators.head.numRowsTotal == storedRows
          })
      }
    }
  }

  // The key column next to the watermarked one is NULL.
  Seq("inner", "left_outer", "full_outer").foreach { joinType =>
    test(s"SPARK-61382: $joinType join with a NULL key next to a watermarked key") {
      val leftInput = MemoryStream[(Int, Int)]
      val rightInput = MemoryStream[(Int, Int)]
      val right = rightInput.toDF().toDF("k", "t")
        .select(nullIfNegative("k").as("rk"), timestamp_seconds($"t").as("rt"))
      val joined = nullableKeyed(leftInput, "l").join(right, expr("lk = rk AND lt = rt"), joinType)
        .select($"lk", $"lt".cast("long"), $"rk", $"rt".cast("long"))
      val nullRows = joinType match {
        case "left_outer" => Seq(Row(null, 5L, null, null))
        case "full_outer" => Seq(Row(null, 5L, null, null), Row(null, null, null, 5L))
        case _ => Nil
      }
      // Without constraint propagation, no inferred IS NOT NULL filter removes the NULL keys
      // before the join. The watermark direction check rejects an outer join with a right input
      // without a watermark, so the test runs it as a query restarted from a checkpoint of an
      // earlier version, which only warns.
      withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false",
          SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false",
          SQLConf.STREAMING_JOIN_LEGACY_ACCEPT_UNSAFE_WATERMARK_DIRECTION.key -> "true") {
        testStream(joined)(
          MultiAddData(leftInput, (1, 5), (-1, 5))(rightInput, (1, 5), (-1, 5)),
          CheckNewAnswer(Row(1, 5L, 1, 5L) +: nullRows: _*),
          // Only the two rows without a NULL key, one per input, are stored.
          AssertOnQuery { q =>
            q.lastProgress.stateOperators.head.numRowsTotal == 2
          },
          AddData(leftInput, (2, 100)),
          CheckNewAnswer(),
          AddData(leftInput),
          CheckNewAnswer())
      }
    }
  }
}

/** Adds tests that are specific to state format V1-V3 (not compatible with V4). */
abstract class StreamingOuterJoinSuite extends StreamingOuterJoinBase {
  import testImplicits._

  test(
    "SPARK-49829 left-outer join, input being unmatched is between WM for late event and " +
    "WM for eviction") {

    withTempDir { checkpoint =>
      // This config needs to be set, otherwise no-data batch will be triggered and after
      // no-data batch, WM for late event and WM for eviction would be same.
      withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
        val memoryStream1 = MemoryStream[(String, Int)]
        val memoryStream2 = MemoryStream[(String, Int)]

        val data1 = memoryStream1.toDF()
          .selectExpr("_1 AS key", "timestamp_seconds(_2) AS eventTime")
          .withWatermark("eventTime", "0 seconds")
        val data2 = memoryStream2.toDF()
          .selectExpr("_1 AS key", "timestamp_seconds(_2) AS eventTime")
          .withWatermark("eventTime", "0 seconds")

        val joinedDf = data1.join(data2, Seq("key", "eventTime"), "leftOuter")
          .selectExpr("key", "CAST(eventTime AS long) AS eventTime")

        def assertLeftRows(expected: Seq[Row]): AssertOnQuery = {
          assertStateStoreRows(0L, "left", expected) { df =>
            df.selectExpr("value.key", "CAST(value.eventTime AS long)")
          }
        }

        def assertRightRows(expected: Seq[Row]): AssertOnQuery = {
          assertStateStoreRows(0L, "right", expected) { df =>
            df.selectExpr("value.key", "CAST(value.eventTime AS long)")
          }
        }

        testStream(joinedDf)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          // batch 0
          // WM: late record = 0, eviction = 0
          MultiAddData(
            (memoryStream1, Seq(("a", 1), ("b", 2))),
            (memoryStream2, Seq(("b", 2), ("c", 1)))
          ),
          CheckNewAnswer(("b", 2)),
          assertLeftRows(Seq(Row("a", 1), Row("b", 2))),
          assertRightRows(Seq(Row("b", 2), Row("c", 1))),
          // batch 1
          // WM: late record = 0, eviction = 2
          // Before Spark introduces multiple stateful operator, WM for late record was same as
          // WM for eviction, hence ("d", 1) was treated as late record.
          // With the multiple state operator, ("d", 1) is added in batch 1 but also evicted in
          // batch 1. Note that the eviction is happening with state watermark: for this join,
          // state watermark = state eviction under join condition. Before SPARK-49829, this
          // wasn't producing unmatched row, and it is fixed.
          AddData(memoryStream1, ("d", 1)),
          CheckNewAnswer(("a", 1), ("d", 1)),
          assertLeftRows(Seq()),
          assertRightRows(Seq())
        )
      }
    }
  }
}

abstract class StreamingFullOuterJoinBase extends StreamingJoinSuite {

  import testImplicits._

  test("stream-stream full outer join does not support Update mode") {
    val input1 = MemoryStream[Int]
    val input2 = MemoryStream[Int]

    val df1 = input1.toDF().select($"value" as "key", ($"value" * 2) as "leftValue")
    val df2 = input2.toDF().select($"value" as "key", ($"value" * 3) as "rightValue")
    val joined = df1.join(df2, Seq("key"), "full_outer")

    val e = intercept[AnalysisException] {
      testStream(joined, OutputMode.Update())(
        AddData(input1, 1),
        CheckAnswer()
      )
    }
    assert(e.getMessage.contains("is not supported in Update output mode"))
  }

  test("windowed full outer join") {
    withTempDir { checkpointDir =>
      val (leftInput, rightInput, joined) = setupWindowedJoin("full_outer")

      testStream(joined)(
        StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
        MultiAddData(leftInput, 1, 2, 3, 4, 5)(rightInput, 3, 4, 5, 6, 7),
        CheckNewAnswer(Row(3, 10, 6, 9), Row(4, 10, 8, 12), Row(5, 10, 10, 15)),
        // states
        // left: 1, 2, 3, 4 ,5
        // right: 3, 4, 5, 6, 7
        assertNumStateRows(total = 10, updated = 10),
        StopStream,
        // Restart the query from the same checkpoint
        StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
        MultiAddData(leftInput, 21)(rightInput, 22),
        // Watermark = 11, should remove rows having window=[0,10].
        CheckNewAnswer(
          Row(1, 10, 2, null),
          Row(2, 10, 4, null),
          Row(6, 10, null, 18),
          Row(7, 10, null, 21)
        ),
        // states
        // left: 21
        // right: 22
        //
        // states evicted
        // left: 1, 2, 3, 4 ,5 (below watermark)
        // right: 3, 4, 5, 6, 7 (below watermark)
        // Count matched rows too: only four of the ten removed rows produce null output.
        assertNumStateRows(
          total = Seq(2), updated = Seq(2), droppedByWatermark = Seq(0),
          removed = Some(Seq(10))),
        StopStream,
        // Restart the query from the same checkpoint
        StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
        AddData(leftInput, 22),
        CheckNewAnswer(Row(22, 30, 44, 66)),
        // states
        // left: 21, 22
        // right: 22
        assertNumStateRows(total = 3, updated = 1),
        StopStream,
        // Restart the query from the same checkpoint
        StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
        AddData(leftInput, 1),
        // Row not add as 1 < state key watermark = 12.
        CheckNewAnswer(),
        // states
        // left: 21, 22
        // right: 22
        assertNumStateRows(total = 3, updated = 0, droppedByWatermark = 1),
        AddData(rightInput, 5),
        // Row not add as 5 < state key watermark = 12.
        CheckNewAnswer(),
        // states
        // left: 21, 22
        // right: 22
        assertNumStateRows(total = 3, updated = 0, droppedByWatermark = 1)
      )
    }
  }

  test("full outer early state exclusion on left") {
    val (leftInput, rightInput, joined) = setupWindowedJoinWithLeftCondition("full_outer")

    testStream(joined)(
      MultiAddData(leftInput, 1, 2, 3)(rightInput, 3, 4, 5),
      // The left rows with leftValue <= 4 should generate their outer join rows now and
      // not get added to the state.
      CheckNewAnswer(Row(1, 10, 2, null, null, null), Row(2, 10, 4, null, null, null),
        Row(3, 10, 6, 3, 10, "9")),
      // states
      // left: 3
      // right: 3, 4, 5
      assertNumStateRows(total = 4, updated = 4),
      // Generate outer join result for all non-matched rows when the watermark advances.
      MultiAddData(leftInput, 20)(rightInput, 21),
      CheckNewAnswer(Row(null, null, null, 4, 10, "12"), Row(null, null, null, 5, 10, "15")),
      // states
      // left: 20
      // right: 21
      //
      // states evicted
      // left: 3 (below watermark)
      // right: 3, 4, 5 (below watermark)
      assertNumStateRows(total = 2, updated = 2),
      AddData(rightInput, 20),
      CheckNewAnswer(Row(20, 30, 40, 20, 30, "60")),
      // states
      // left: 20
      // right: 21, 20
      assertNumStateRows(total = 3, updated = 1)
    )
  }

  test("full outer early state exclusion on right") {
    val (leftInput, rightInput, joined) = setupWindowedJoinWithRightCondition("full_outer")

    testStream(joined)(
      MultiAddData(leftInput, 3, 4, 5)(rightInput, 1, 2, 3),
      // The right rows with rightValue <= 7 should generate their outer join rows now,
      // and never be added to the state.
      // The right row with rightValue = 9 > 7, hence joined and added to state.
      CheckNewAnswer(Row(null, null, null, 1, 10, "3"), Row(null, null, null, 2, 10, "6"),
        Row(3, 10, 6, 3, 10, "9")),
      // states
      // left: 3, 4, 5
      // right: 3
      assertNumStateRows(total = 4, updated = 4),
      // Generate outer join result for all non-matched rows when the watermark advances.
      MultiAddData(leftInput, 20)(rightInput, 21),
      CheckNewAnswer(Row(4, 10, 8, null, null, null), Row(5, 10, 10, null, null, null)),
      // states
      // left: 20
      // right: 21
      //
      // states evicted
      // left: 3, 4, 5 (below watermark)
      // right: 3 (below watermark)
      assertNumStateRows(total = 2, updated = 2),
      AddData(rightInput, 20),
      CheckNewAnswer(Row(20, 30, 40, 20, 30, "60")),
      // states
      // left: 20
      // right: 21, 20
      assertNumStateRows(total = 3, updated = 1)
    )
  }

  test("full outer join with watermark range condition") {
    val (leftInput, rightInput, joined) = setupJoinWithRangeCondition("full_outer")

    testStream(joined)(
      AddData(leftInput, (1, 5), (3, 5)),
      CheckNewAnswer(),
      // states
      // left: (1, 5), (3, 5)
      // right: nothing
      assertNumStateRows(total = 2, updated = 2),
      AddData(rightInput, (1, 10), (2, 5)),
      // Match left row in the state.
      CheckNewAnswer(Row(1, 1, 5, 10)),
      // states
      // left: (1, 5), (3, 5)
      // right: (1, 10), (2, 5)
      assertNumStateRows(total = 4, updated = 2),
      AddData(rightInput, (1, 9)),
      // Match left row in the state.
      CheckNewAnswer(Row(1, 1, 5, 9)),
      // states
      // left: (1, 5), (3, 5)
      // right: (1, 10), (2, 5), (1, 9)
      assertNumStateRows(total = 5, updated = 1),
      // Increase event time watermark to 20s by adding data with time = 30s on both inputs.
      AddData(leftInput, (1, 7), (1, 30)),
      CheckNewAnswer(Row(1, 1, 7, 9), Row(1, 1, 7, 10)),
      // states
      // left: (1, 5), (3, 5), (1, 7), (1, 30)
      // right: (1, 10), (2, 5), (1, 9)
      assertNumStateRows(total = 7, updated = 2),
      // Watermark = 30 - 10 = 20, no matched row.
      // Generate outer join result for all non-matched rows when the watermark advances.
      AddData(rightInput, (0, 30)),
      CheckNewAnswer(Row(3, null, 5, null), Row(null, 2, null, 5)),
      // states
      // left: (1, 30)
      // right: (0, 30)
      //
      // states evicted
      // left: (1, 5), (3, 5), (1, 5) (below watermark = 20)
      // right: (1, 10), (2, 5), (1, 9) (below watermark = 20)
      assertNumStateRows(total = 2, updated = 1)
    )
  }

  test("self full outer join") {
    val (inputStream, query) = setupSelfJoin("full_outer")

    testStream(query)(
      AddData(inputStream, (1, 1L), (2, 2L), (3, 3L), (4, 4L), (5, 5L)),
      CheckNewAnswer(Row(2, 2L, 2, 2L), Row(4, 4L, 4, 4L)),
      // batch 1 - global watermark = 0
      // states
      // left: (1, 1L), (2, 2L), (3, 3L), (4, 4L), (5, 5L)
      // right: (2, 2L), (4, 4L)
      assertNumStateRows(total = 7, updated = 7),
      AddData(inputStream, (6, 6L), (7, 7L), (8, 8L), (9, 9L), (10, 10L)),
      CheckNewAnswer(Row(6, 6L, 6, 6L), Row(8, 8L, 8, 8L), Row(10, 10L, 10, 10L)),
      // batch 2 - global watermark = 5
      // states
      // left: (1, 1L), (2, 2L), (3, 3L), (4, 4L), (5, 5L), (6, 6L), (7, 7L), (8, 8L),
      //       (9, 9L), (10, 10L)
      // right: (6, 6L), (8, 8L), (10, 10L)
      //
      // states evicted
      // left: nothing (it waits for 5 seconds more than watermark due to join condition)
      // right: (2, 2L), (4, 4L)
      assertNumStateRows(total = 13, updated = 8),
      AddData(inputStream, (11, 11L), (12, 12L), (13, 13L), (14, 14L), (15, 15L)),
      CheckNewAnswer(Row(12, 12L, 12, 12L), Row(14, 14L, 14, 14L), Row(1, 1L, null, null),
        Row(3, 3L, null, null)),
      // batch 3 - global watermark = 9
      // states
      // left: (4, 4L), (5, 5L), (6, 6L), (7, 7L), (8, 8L), (9, 9L), (10, 10L), (11, 11L),
      //       (12, 12L), (13, 13L), (14, 14L), (15, 15L)
      // right: (10, 10L), (12, 12L), (14, 14L)
      //
      // states evicted
      // left: (1, 1L), (2, 2L), (3, 3L)
      // right: (6, 6L), (8, 8L)
      assertNumStateRows(total = 15, updated = 7)
    )
  }

  Seq(true, false).foreach { windowKey =>
    val keyType = if (windowKey) "window" else "timestamp"
    test(s"NULL $keyType event-time join key") {
      val leftInput = MemoryStream[(Int, Int)]
      val rightInput = MemoryStream[(Int, Int)]
      val leftWithTime = leftInput.toDF().toDF("lk", "t")
        .select($"lk", timestamp_seconds($"t").as("lt"))
        .withWatermark("lt", "10 seconds")
      val rightWithInput = rightInput.toDF().toDF("rk", "s")
      // The right key has no watermark and is NULL for a negative input.
      val rightTime = when($"s" >= 0, timestamp_seconds($"s"))
      val (left, right) = if (windowKey) {
        (leftWithTime.select($"lk", window($"lt", "10 seconds").as("lw")),
          rightWithInput.select($"rk", when($"s" >= 0, struct(rightTime.as("start"),
            (rightTime + expr("INTERVAL 10 SECONDS")).as("end"))).as("rw")))
      } else {
        (leftWithTime.select($"lk", $"lt".as("lw")),
          rightWithInput.select($"rk", rightTime.as("rw")))
      }
      val keyEnd = if (windowKey) Seq("lw.end", "rw.end") else Seq("lw", "rw")
      val joined = left.join(right, expr("lk = rk AND lw = rw"), "full_outer")
        .select($"lk", col(keyEnd(0)).cast("long"), $"rk", col(keyEnd(1)).cast("long"))
      // Left time 5 is in window [0, 10).
      val (matchingStart, length) = if (windowKey) (0, 10L) else (5, 0L)

      // The watermark direction check rejects a full outer join with a right input without a
      // watermark, so the test runs it as a query restarted from a checkpoint of an earlier
      // version, which only warns.
      withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false",
          SQLConf.STREAMING_JOIN_LEGACY_ACCEPT_UNSAFE_WATERMARK_DIRECTION.key -> "true") {
        testStream(joined)(
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (1, 5)),
            AddData(rightInput, (1, -1), (1, matchingStart), (4, 20)))),
          // The NULL-key row can never match, so it is output at once and not stored.
          CheckNewAnswer(Row(1, matchingStart + length, 1, matchingStart + length),
            Row(null, null, 1, null)),
          // The watermark moves to 90 seconds.
          AddData(leftInput, (2, 100)),
          CheckNewAnswer(),
          AddData(leftInput),
          CheckNewAnswer(Row(null, null, 4, 20 + length)),
          assertNumStateRows(total = 1, updated = 4))
      }
    }
  }
}

/** No V3-specific tests for full outer joins. */
abstract class StreamingFullOuterJoinSuite extends StreamingFullOuterJoinBase

abstract class StreamingLeftSemiJoinBase extends StreamingJoinSuite {

  import testImplicits._

  test("SPARK-63373: left semi join checks both inputs when the right state holds a null") {
    withTempDir { dir =>
      val input = new JoinRestartInput(dir, keyType = "TIMESTAMP")
      val left = input.left.withWatermark("lk", "5 seconds")
      val right = input.right.withWatermark("rk", "5 seconds")
      def joined(r: DataFrame): DataFrame = left.join(r,
        expr("lk = rk AND (lv > rv OR unix_seconds(lk) > rv OR lv = 2)"), "left_semi")
        .select("lv")

      val t7 = "1970-01-01T00:00:07Z"
      val t8 = "1970-01-01T00:00:08Z"
      input.addBatch(s"$t8,1", s"$t7,")
      testStream(joined(right))(input.start(), ProcessAllAvailable(), CheckNewAnswer(), StopStream)

      input.addBatch(s"$t7,-1\n$t7,2", s"$t8,9")
      testStream(joined(right.filter($"rv".isNotNull)))(
        input.start(), ProcessAllAvailable(), CheckNewAnswer(2), StopStream)
    }
  }

  test("SPARK-63077: left semi join in foreachBatch that runs a batch in a job of another " +
      "session keeps the readWindowEnd value of the query") {
    val key = SQLConf.STREAMING_WATERMARK_READ_WINDOW_END.key
    // One input for both sides, so that the rows of a batch arrive together.
    val input = MemoryStream[(String, Int, Int)]
    // The end comes first, so the old read takes the start as the event time. The fields are
    // nullable, as the join key that the join makes of the window column is, so that the join
    // finds the left input's window column among its keys and has a cutoff on the right key.
    val time = timestamp_seconds($"t")
    val endFirst = struct(
      when($"t" >= 0, time + expr("INTERVAL 10 SECONDS")).as("end"),
      when($"t" >= 0, time).as("start"))
    def side(name: String, k: String, w: String): DataFrame =
      input.toDF().toDF("side", "k", "t").where($"side" === name)
        .select($"k".as(k), endFirst.as(w))
        .withWatermark(w, "15 seconds")
    val joined = side("L", "lk", "lw")
      .join(side("R", "rk", "rw"), expr("lk = rk AND lw = rw"), "left_semi")
      .select($"lk")
    // A new query records true in its checkpoint, and the tasks of each batch get false.
    val noDataBatches = SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key
    val output = outputOfForeachBatchInAnotherSession(joined, key, queryValue = "true",
        sessionValue = "false", otherQueryConfs = Seq(noDataBatches -> "false")) { query =>
      Seq(Seq(("L", 8, 100012), ("R", 9, 100012)), Seq(("L", 7, 100020), ("R", 6, 100020)),
          Seq(("R", 1, 100001), ("L", 1, 100001))).foreach { rows =>
        input.addData(rows: _*)
        query.processAllAvailable()
      }
    }.map(row => row.getInt(0))
    // In the third batch, the late-events watermark is 100007 and the eviction watermark is
    // 100015. The right row of window [100001, 100011) is evicted in this batch, but its end is
    // after the late-events watermark, so the left row of this batch can still match it, and
    // the join keeps it for that row.
    assert(output === Seq(1))
  }

  for (leftWatermark <- Seq(false, true); joinOnTime <- Seq(false, true)) {
    test(s"left semi output watermark follows output event time: " +
        s"left watermark=$leftWatermark, equality=$joinOnTime") {
      val leftInput = MemoryStream[(Int, Int)]
      val rightInput = MemoryStream[(Int, Int)]
      val leftWithoutWatermark = leftInput.toDF()
        .select($"_1".as("leftKey"), timestamp_seconds($"_2").as("leftTime"))
      val left = if (leftWatermark) {
        leftWithoutWatermark.withWatermark("leftTime", "0 seconds")
      } else {
        leftWithoutWatermark
      }
      val right = rightInput.toDF()
        .select($"_1".as("rightKey"), timestamp_seconds($"_2").as("rightTime"))
        .withWatermark("rightTime", "0 seconds")
      val timeCondition = if (joinOnTime) {
        "leftTime = rightTime"
      } else {
        "leftTime > rightTime - INTERVAL 5 SECONDS AND " +
          "leftTime < rightTime + INTERVAL 30 SECONDS"
      }
      val joined = left.join(right, expr(s"leftKey = rightKey AND $timeCondition"), "left_semi")
        .select($"leftKey", $"leftTime".cast("int"))
      val expectedWatermark = if (leftWatermark) {
        Some(if (joinOnTime) 120000L else 115000L)
      } else {
        None
      }

      testStream(joined)(
        MultiAddData(leftInput, (1, 5))(rightInput, (1, 5)),
        CheckNewAnswer((1, 5)),
        Execute { query =>
          val joinOperator = query.lastExecution.executedPlan.collect {
            case j: StreamingSymmetricHashJoinExec => j
          }.head
          assert(joinOperator.produceOutputWatermark(120000L) === expectedWatermark)
        })
    }
  }

  // A left semi join processes the right input before the left input. A right row at or below
  // its eviction cutoff passes late filtering when it is above the late-events watermark, and
  // the left rows of the same batch must still find it. Each case runs a batch whose
  // late-events watermark is 100 seconds and whose eviction watermark is `watermark` seconds.
  // (name, condition, left time, right time, watermark, state rows after the second batch and
  // after the third)
  for ((name, condition, leftTime, rightTime, watermark, rowsBefore, rowsAfter) <- Seq(
      ("equal event times", "leftTime = rightTime", 102, 102, 105, 2L, 0L),
      // The left key leftTime + 10 seconds of (7, 100) stays above the 100-second cutoff.
      ("a key shifted by less than the watermark step",
        "leftTime + INTERVAL 10 SECONDS = rightTime", 120, 130, 150, 3L, 1L),
      // A value cutoff of the watermark less 10 seconds and 1 ms: (1, 130) is below 139.999 s.
      ("a time interval",
        "leftTime BETWEEN rightTime - INTERVAL 10 SECONDS AND rightTime + INTERVAL 10 SECONDS",
        125, 130, 150, 4L, 2L))) {
    test(s"left semi join keeps a same-batch match between the watermarks: $name") {
      withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
        val leftInput = MemoryStream[(Int, Int)]
        val rightInput = MemoryStream[(Int, Int)]
        val left = leftInput.toDF()
          .select($"_1".as("leftKey"), timestamp_seconds($"_2").as("leftTime"))
          .withWatermark("leftTime", "0 seconds")
        val right = rightInput.toDF()
          .select($"_1".as("rightKey"), timestamp_seconds($"_2").as("rightTime"))
          .withWatermark("rightTime", "0 seconds")
        val joined = left.join(right, expr(s"leftKey = rightKey AND $condition"), "left_semi")
          .select($"leftKey", $"leftTime".cast("int"))

        testStream(joined)(
          MultiAddData(leftInput, (7, 100))(rightInput, (8, 100)),
          CheckNewAnswer(),
          MultiAddData(leftInput, (7, watermark))(rightInput, (8, watermark)),
          CheckNewAnswer(),
          assertNumStateRows(total = rowsBefore, updated = 4),
          MultiAddData(leftInput, (1, leftTime))(rightInput, (1, rightTime)),
          CheckNewAnswer((1, leftTime)),
          // The right row is stored for the left row to probe and removed at the end of the
          // batch, together with the other rows at or below the cutoffs.
          assertNumStateRows(total = rowsAfter, updated = 1))
      }
    }
  }

  // The right cutoff comes from a bound on rightExpiry but is applied to rightTime, so a right
  // row can be at or below the cutoff at the late-events watermark and still match a left row
  // of the same batch. Storing only the right rows above that cutoff would drop this match.
  // Each right row is evicted in the same batch whether the cutoff is applied to rightTime or
  // to rightExpiry, so the state rows stay the same when SPARK-61344 applies it to rightExpiry.
  test("left semi join keeps a same-batch match bounded by another right column") {
    withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
      val leftInput = MemoryStream[(Int, Int, Int)]
      val rightInput = MemoryStream[(Int, Int, Int)]
      val left = leftInput.toDF()
        .select($"_1".as("leftKey"), timestamp_seconds($"_2").as("leftTime"))
        .withWatermark("leftTime", "0 seconds")
      val right = rightInput.toDF()
        .select($"_1".as("rightKey"), timestamp_seconds($"_2").as("rightTime"),
          timestamp_seconds($"_3").as("rightExpiry"))
        .withWatermark("rightTime", "0 seconds")
      val joined = left.join(right, expr("leftKey = rightKey AND " +
        "rightExpiry >= leftTime + INTERVAL 30 SECONDS AND " +
        "leftTime >= rightTime - INTERVAL 1 HOUR"), "left_semi")
        .select($"leftKey", $"leftTime".cast("int"))

      testStream(joined)(
        MultiAddData(leftInput, (7, 100, 0))(rightInput, (8, 100, 100)),
        CheckNewAnswer(),
        MultiAddData(leftInput, (7, 150, 0))(rightInput, (8, 150, 150)),
        CheckNewAnswer(),
        assertNumStateRows(total = 3, updated = 4),
        // The late-events watermark is 100 seconds, and the right cutoff at it is 130 seconds
        // less 1 ms: above the right row's rightTime of 110 seconds, below its rightExpiry.
        MultiAddData(leftInput, (1, 120, 0))(rightInput, (1, 110, 160)),
        CheckNewAnswer((1, 120)),
        assertNumStateRows(total = 2, updated = 1))
    }
  }

  test("left semi join keeps a same-batch match bounded by another right column when both " +
      "watermarks are equal") {
    withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false",
        SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> "false") {
      val leftInput = MemoryStream[(Int, Int, Int)]
      val rightInput = MemoryStream[(Int, Int, Int)]
      val left = leftInput.toDF()
        .select($"_1".as("leftKey"), timestamp_seconds($"_2").as("leftTime"))
        .withWatermark("leftTime", "0 seconds")
      val right = rightInput.toDF()
        .select($"_1".as("rightKey"), timestamp_seconds($"_2").as("rightTime"),
          timestamp_seconds($"_3").as("rightExpiry"))
        .withWatermark("rightTime", "0 seconds")
      val joined = left.join(right, expr("leftKey = rightKey AND " +
        "rightExpiry >= leftTime + INTERVAL 30 SECONDS AND " +
        "leftTime >= rightTime - INTERVAL 1 HOUR"), "left_semi")
        .select($"leftKey", $"leftTime".cast("int"))

      testStream(joined)(
        MultiAddData(leftInput, (7, 100, 0))(rightInput, (8, 100, 100)),
        CheckNewAnswer(),
        // Both watermarks are 100 seconds, and the right cutoff is 130 seconds less 1 ms. The
        // right row passes late filtering but is at or below the cutoff on rightTime, and the
        // left row of the same batch must still find it. The output stays the same when
        // SPARK-61344 applies the cutoff to rightExpiry and the row is no longer evicted.
        MultiAddData(leftInput, (1, 120, 0))(rightInput, (1, 110, 1000)),
        CheckNewAnswer((1, 120)))
    }
  }

  private def leftSemiJoin(
      condition: String,
      leftWatermark: Boolean = true,
      rightWatermark: Boolean = true): (MemoryStream[(Int, Int)], MemoryStream[(Int, Int)],
      DataFrame) = {
    val leftInput = MemoryStream[(Int, Int)]
    val rightInput = MemoryStream[(Int, Int)]
    val leftData = leftInput.toDF()
      .select($"_1".as("leftKey"), timestamp_seconds($"_2").as("leftTime"))
    val rightData = rightInput.toDF()
      .select($"_1".as("rightKey"), timestamp_seconds($"_2").as("rightTime"))
    val left = if (leftWatermark) leftData.withWatermark("leftTime", "0 seconds") else leftData
    val right =
      if (rightWatermark) rightData.withWatermark("rightTime", "0 seconds") else rightData
    val joined = left.join(right, expr(s"leftKey = rightKey AND $condition"), "left_semi")
      .select($"leftKey", $"leftTime".cast("int"))
    (leftInput, rightInput, joined)
  }

  // An exact cutoff at the late-events watermark shows that no left row passing late filtering
  // can match an evicted right row at or below it, so such a row is not stored, although the
  // join otherwise stores the right rows a batch evicts.
  // The same bound with the right event time first, and with the left event time first.
  private val minuteToHourBounds = Seq(
    "" -> "rightTime BETWEEN leftTime + INTERVAL 1 MINUTE AND leftTime + INTERVAL 1 HOUR",
    ", left-first bound" ->
      "leftTime + INTERVAL 1 MINUTE <= rightTime AND leftTime + INTERVAL 1 HOUR >= rightTime")

  for ((orientation, minuteToHour) <- minuteToHourBounds) {
    test("left semi join skips evicted right rows below an exact cutoff when both " +
        s"watermarks are equal$orientation") {
      withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false",
          SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> "false") {
        val (leftInput, rightInput, joined) = leftSemiJoin(minuteToHour)
        testStream(joined)(
          MultiAddData(leftInput, (1, 100))(rightInput, (9, 100)),
          CheckNewAnswer(),
          assertNumStateRows(Seq(2L), Seq(2L), Seq(0L), Some(Seq(0L))),
          // Both watermarks are 100 seconds, so the right cutoff is 160 seconds less 1 ms. A left
          // row matching (2, 130) needs a time of at most 70 seconds, which is late.
          AddData(rightInput, (2, 130)),
          CheckNewAnswer(),
          assertNumStateRows(Seq(1L), Seq(0L), Seq(0L), Some(Seq(1L))))
      }
    }

    test(s"left semi join skips evicted right rows below an exact value cutoff$orientation") {
      withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
        val (leftInput, rightInput, joined) = leftSemiJoin(minuteToHour)
        testStream(joined)(
          MultiAddData(leftInput, (7, 100))(rightInput, (8, 100)),
          CheckNewAnswer(),
          MultiAddData(leftInput, (7, 150))(rightInput, (8, 150)),
          CheckNewAnswer(),
          assertNumStateRows(total = 2, updated = 4),
          // Late-events watermark 100 seconds, so the exact cutoff is 160 seconds less 1 ms, and
          // eviction watermark 150 seconds. (2, 130) is below the exact cutoff and is not stored;
          // (1, 190) is above it but evicted, so it is stored for the left row (1, 125).
          MultiAddData(leftInput, (1, 125))(rightInput, (2, 130), (1, 190)),
          CheckNewAnswer((1, 125)),
          assertNumStateRows(total = 2, updated = 1))
      }
    }
  }

  test("left semi join skips evicted right rows below an exact key cutoff") {
    // The right input has no watermark, so its rows are not late-filtered. The watermark
    // direction check rejects such a left semi join, so the test runs it as a query restarted
    // from a checkpoint of an earlier version, which only warns.
    withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false",
        SQLConf.STREAMING_JOIN_LEGACY_ACCEPT_UNSAFE_WATERMARK_DIRECTION.key -> "true") {
      val (leftInput, rightInput, joined) =
        leftSemiJoin("leftTime = rightTime", rightWatermark = false)
      testStream(joined)(
        MultiAddData(leftInput, (7, 100))(rightInput, (8, 100)),
        CheckNewAnswer(),
        MultiAddData(leftInput, (7, 105))(rightInput, (8, 105)),
        CheckNewAnswer(),
        assertNumStateRows(total = 2, updated = 4),
        // Every left row passing late filtering has a key above 100 seconds, so (3, 90) is not
        // stored, while (1, 102) is stored for the left row (1, 102).
        MultiAddData(leftInput, (1, 102))(rightInput, (3, 90), (1, 102)),
        CheckNewAnswer((1, 102)),
        assertNumStateRows(total = 0, updated = 1))
    }
  }

  // Each condition bounds rightTime below by leftTime plus a whole day, in a different form; the
  // last one writes the left event time first.
  private val wholeDayBounds = Seq(
    "rightTime BETWEEN leftTime + INTERVAL 1 DAY AND leftTime + INTERVAL 2 DAYS",
    "rightTime - INTERVAL 1 DAY >= leftTime AND rightTime <= leftTime + INTERVAL 2 DAYS",
    "rightTime >= leftTime + CAST('1 day' AS INTERVAL) AND " +
      "rightTime <= leftTime + INTERVAL 2 DAYS",
    "leftTime + INTERVAL 1 DAY <= rightTime AND leftTime + INTERVAL 2 DAYS >= rightTime")

  // America/Los_Angeles has daylight saving time, so a day there can be 23 or 25 hours, and UTC
  // has a fixed offset, so a day there is 24 hours, as the solver counts it.
  // In America/Los_Angeles the rules for new checkpoints lower the right cutoff by an hour, so
  // the right rows below are not evicted in the batch that stores them. Those cases use the
  // earlier rules, which still evict them there.
  for ((zone, exact) <- Seq("America/Los_Angeles" -> false, "UTC" -> true);
      (condition, index) <- wholeDayBounds.zipWithIndex) {
    val action = if (exact) "skips" else "stores"
    test(s"left semi join $action evicted right rows under whole days in $zone, " +
        s"bound ${index + 1}") {
      withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false",
          SQLConf.SESSION_LOCAL_TIMEZONE.key -> zone,
          SQLConf.STREAMING_JOIN_LEGACY_COUNT_INEXACT_CUTOFF_TERMS_AS_EXACT.key ->
            (!exact).toString) {
        val (leftInput, rightInput, joined) = leftSemiJoin(condition)
        val day = 86400
        testStream(joined)(
          // Each right row is evicted in its batch, as it is below a day. Only in UTC is the
          // cutoff at the late-events watermark exact, so only there it is not stored.
          MultiAddData(leftInput, (7, 100))(rightInput, (8, 100)),
          CheckNewAnswer(),
          MultiAddData(leftInput, (7, 150))(rightInput, (8, 150)),
          CheckNewAnswer(),
          assertNumStateRows(total = 2, updated = if (exact) 2 else 4),
          // Late-events watermark 100 seconds, so a left row passing late filtering needs a
          // rightTime above a day and 100 seconds: (2, day + 50) cannot match, and is stored only
          // outside UTC. (1, day + 135) is above that cutoff but evicted, so it is stored for the
          // left row (1, 125).
          MultiAddData(leftInput, (1, 125))(rightInput, (2, day + 50), (1, day + 135)),
          CheckNewAnswer((1, 125)),
          assertNumStateRows(total = 2, updated = if (exact) 1 else 2))
      }
    }
  }

  test("left semi join stores every evicted right row under a bound with a truncating cast") {
    withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
      val leftInput = MemoryStream[(Int, Long)]
      val rightInput = MemoryStream[(Int, Long)]
      val left = leftInput.toDF()
        .select($"_1".as("leftKey"), timestamp_millis($"_2").as("leftTime"))
        .withWatermark("leftTime", "0 seconds")
      val right = rightInput.toDF()
        .select($"_1".as("rightKey"), timestamp_millis($"_2").as("rightTime"))
        .withWatermark("rightTime", "0 seconds")
      val joined = left.join(right, expr("leftKey = rightKey AND " +
          "CAST(rightTime AS BIGINT) >= CAST(leftTime + INTERVAL 1 MINUTE AS BIGINT) AND " +
          "CAST(rightTime AS BIGINT) <= CAST(leftTime + INTERVAL 2 MINUTES AS BIGINT)"),
        "left_semi")
        .select($"leftKey", $"leftTime".cast("int"))
      testStream(joined)(
        MultiAddData(leftInput, (7, 100500L))(rightInput, (8, 100500L)),
        CheckNewAnswer(),
        MultiAddData(leftInput, (7, 150500L))(rightInput, (8, 150500L)),
        CheckNewAnswer(),
        // The late-events watermark is 100.5 seconds. Truncating to seconds, the left row at
        // 100.6 seconds matches the right row at 160.2 seconds, so a cutoff of 160.5 seconds
        // less 1 ms from the solver is not exact and must not skip storing that right row.
        MultiAddData(leftInput, (1, 100600L))(rightInput, (1, 160200L)),
        CheckNewAnswer((1, 100)))
    }
  }

  testWithAppendAndUpdate("windowed left semi join") { outputMode =>
    withTempDir { checkpointDir =>
      val (leftInput, rightInput, joined) = setupWindowedJoin("left_semi")

      testStream(joined, outputMode)(
        StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
        MultiAddData(leftInput, 1, 2, 3, 4, 5)(rightInput, 3, 4, 5, 6, 7),
        CheckNewAnswer(Row(3, 10, 6), Row(4, 10, 8), Row(5, 10, 10)),
        // states
        // left: 1, 2 (left 3, 4, 5 matched right in the same batch, emitted without storing)
        // right: 3, 4, 5, 6, 7
        assertNumStateRows(
          total = Seq(7), updated = Seq(7),
          droppedByWatermark = Seq(0), removed = Some(Seq(0))),
        MultiAddData(leftInput, 21)(rightInput, 22),
        // Watermark = 11, should remove rows having window=[0,10].
        CheckNewAnswer(),
        // states
        // left: 21
        // right: 22
        //
        // states evicted
        // left: 1, 2 (below watermark)
        // right: 3, 4, 5, 6, 7 (below watermark)
        assertNumStateRows(
          total = Seq(2), updated = Seq(2),
          droppedByWatermark = Seq(0), removed = Some(Seq(7))),
        StopStream,
        // Restart join query from the same checkpoint
        StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
        AddData(leftInput, 22),
        CheckNewAnswer(Row(22, 30, 44)),
        // Unlike inner/outer joins, given left input row matches with right input row,
        // we don't buffer the matched left input row to the state store.
        //
        // states
        // left: 21
        // right: 22
        assertNumStateRows(
          total = Seq(2), updated = Seq(0),
          droppedByWatermark = Seq(0), removed = Some(Seq(0))),
        StopStream,
        // Restart the query from the same checkpoint
        StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
        AddData(leftInput, 1),
        // Row not add as 1 < state key watermark = 12.
        CheckNewAnswer(),
        // states
        // left: 21
        // right: 22
        assertNumStateRows(
          total = Seq(2), updated = Seq(0),
          droppedByWatermark = Seq(1), removed = Some(Seq(0))),
        AddData(rightInput, 5),
        // Row not add as 5 < state key watermark = 12.
        CheckNewAnswer(),
        // states
        // left: 21
        // right: 22
        assertNumStateRows(
          total = Seq(2), updated = Seq(0),
          droppedByWatermark = Seq(1), removed = Some(Seq(0)))
      )
    }
  }

  testWithAppendAndUpdate("left semi early state exclusion on left") { outputMode =>
    val (leftInput, rightInput, joined) = setupWindowedJoinWithLeftCondition("left_semi")

    testStream(joined, outputMode)(
      MultiAddData(leftInput, 1, 2, 3)(rightInput, 3, 4, 5),
      // The left rows with leftValue <= 4 should not generate their semi join rows and
      // not get added to the state.
      CheckNewAnswer(Row(3, 10, 6)),
      // states
      // left: (none - left 3 matched right in the same batch, emitted without storing)
      // right: 3, 4, 5
      assertNumStateRows(
        total = Seq(3), updated = Seq(3),
        droppedByWatermark = Seq(0), removed = Some(Seq(0))),
      // We shouldn't get more semi join rows when the watermark advances.
      MultiAddData(leftInput, 20)(rightInput, 21),
      CheckNewAnswer(),
      // states
      // left: 20
      // right: 21
      //
      // states evicted
      // right: 3, 4, 5 (below watermark)
      assertNumStateRows(
        total = Seq(2), updated = Seq(2),
        droppedByWatermark = Seq(0), removed = Some(Seq(3))),
      AddData(rightInput, 20),
      CheckNewAnswer((20, 30, 40)),
      // states
      // left: (empty -- 20 removed after matching right 20 via getJoinedRowsAndRemoveMatched)
      // right: 21, 20
      assertNumStateRows(
        total = Seq(2), updated = Seq(1),
        droppedByWatermark = Seq(0), removed = Some(Seq(1)))
    )
  }

  testWithAppendAndUpdate("left semi early state exclusion on right") { outputMode =>
    val (leftInput, rightInput, joined) = setupWindowedJoinWithRightCondition("left_semi")

    testStream(joined, outputMode)(
      MultiAddData(leftInput, 3, 4, 5)(rightInput, 1, 2, 3),
      // The right rows with rightValue <= 7 should never be added to the state.
      // The right row with rightValue = 9 > 7, hence joined and added to state.
      CheckNewAnswer(Row(3, 10, 6)),
      // states
      // left: 4, 5 (left 3 matched right in the same batch, emitted without storing)
      // right: 3
      assertNumStateRows(
        total = Seq(3), updated = Seq(3),
        droppedByWatermark = Seq(0), removed = Some(Seq(0))),
      // We shouldn't get more semi join rows when the watermark advances.
      MultiAddData(leftInput, 20)(rightInput, 21),
      CheckNewAnswer(),
      // states
      // left: 20
      // right: 21
      //
      // states evicted
      // left: 4, 5 (below watermark)
      // right: 3 (below watermark)
      assertNumStateRows(
        total = Seq(2), updated = Seq(2),
        droppedByWatermark = Seq(0), removed = Some(Seq(3))),
      AddData(rightInput, 20),
      CheckNewAnswer((20, 30, 40)),
      // states
      // left: (empty -- 20 removed after matching right 20 via getJoinedRowsAndRemoveMatched)
      // right: 21, 20
      assertNumStateRows(
        total = Seq(2), updated = Seq(1),
        droppedByWatermark = Seq(0), removed = Some(Seq(1)))
    )
  }

  testWithAppendAndUpdate("left semi join with watermark range condition") { outputMode =>
    val (leftInput, rightInput, joined) = setupJoinWithRangeCondition("left_semi")

    testStream(joined, outputMode)(
      AddData(leftInput, (1, 5), (3, 5)),
      CheckNewAnswer(),
      // states
      // left: (1, 5), (3, 5)
      // right: nothing
      assertNumStateRows(
        total = Seq(2), updated = Seq(2),
        droppedByWatermark = Seq(0), removed = Some(Seq(0))),
      AddData(rightInput, (1, 10), (2, 5)),
      // Match left row in the state. Matched left row (1, 5) is immediately removed from state
      // via getJoinedRowsAndRemoveMatched.
      CheckNewAnswer((1, 5)),
      // states
      // left: (3, 5) -- (1, 5) removed after matching right (1, 10)
      // right: (1, 10), (2, 5)
      assertNumStateRows(
        total = Seq(3), updated = Seq(2),
        droppedByWatermark = Seq(0), removed = Some(Seq(1))),
      AddData(rightInput, (1, 9)),
      // No match as left row (1, 5) was already removed from state.
      CheckNewAnswer(),
      // states
      // left: (3, 5)
      // right: (1, 10), (2, 5), (1, 9)
      assertNumStateRows(
        total = Seq(4), updated = Seq(1),
        droppedByWatermark = Seq(0), removed = Some(Seq(0))),
      // Increase event time watermark to 20s by adding data with time = 30s on both inputs.
      AddData(leftInput, (1, 7), (1, 30)),
      CheckNewAnswer((1, 7)),
      // states
      // left: (3, 5), (1, 30)
      // right: (1, 10), (2, 5), (1, 9)
      assertNumStateRows(
        total = Seq(5), updated = Seq(1),
        droppedByWatermark = Seq(0), removed = Some(Seq(0))),
      // Watermark = 30 - 10 = 20, no matched row.
      AddData(rightInput, (0, 30)),
      CheckNewAnswer(),
      // states
      // left: (1, 30)
      // right: (0, 30)
      //
      // states evicted
      // left: (3, 5) (below watermark = 20)
      // right: (1, 10), (2, 5), (1, 9) (below watermark = 20)
      assertNumStateRows(
        total = Seq(2), updated = Seq(1),
        droppedByWatermark = Seq(0), removed = Some(Seq(4)))
    )
  }

  testWithAppendAndUpdate("self left semi join") { outputMode =>
    val (inputStream, query) = setupSelfJoin("left_semi")

    testStream(query, outputMode)(
      AddData(inputStream, (1, 1L), (2, 2L), (3, 3L), (4, 4L), (5, 5L)),
      CheckNewAnswer((2, 2), (4, 4)),
      // batch 1 - global watermark = 0
      // states
      // left: (none - left 2, 4 matched right in the same batch, emitted without storing)
      //       (left rows with value % 2 != 0 is filtered per [[PushPredicateThroughJoin]])
      // right: (2, 2L), (4, 4L)
      //       (right rows with value % 2 != 0 is filtered per [[PushPredicateThroughJoin]])
      assertNumStateRows(
        total = Seq(2), updated = Seq(2),
        droppedByWatermark = Seq(0), removed = Some(Seq(0))),
      AddData(inputStream, (6, 6L), (7, 7L), (8, 8L), (9, 9L), (10, 10L)),
      CheckNewAnswer((6, 6), (8, 8), (10, 10)),
      // batch 2 - global watermark = 5
      // states
      // left: (none - left 6, 8, 10 matched right in the same batch, emitted without storing)
      // right: (6, 6L), (8, 8L), (10, 10L)
      //
      // states evicted
      // right: (2, 2L), (4, 4L)
      assertNumStateRows(
        total = Seq(3), updated = Seq(3),
        droppedByWatermark = Seq(0), removed = Some(Seq(2))),
      AddData(inputStream, (11, 11L), (12, 12L), (13, 13L), (14, 14L), (15, 15L)),
      CheckNewAnswer((12, 12), (14, 14)),
      // batch 3 - global watermark = 9
      // states
      // left: (none - left 12, 14 matched right in the same batch, emitted without storing)
      // right: (10, 10L), (12, 12L), (14, 14L)
      //
      // states evicted
      // right: (6, 6L), (8, 8L)
      assertNumStateRows(
        total = Seq(3), updated = Seq(2),
        droppedByWatermark = Seq(0), removed = Some(Seq(2)))
    )
  }

  // A left semi join over a union. Only the first union input has a watermark, so the second
  // one, when it has no data in a micro-batch, is an empty relation the optimizer could prune.
  // The watermark on rt bounds the state of the left input, as a left semi join requires.
  private def leftSemiJoinOverUnion(): (MemoryStream[(Int, Int)], MemoryStream[(Int, Int)],
      MemoryStream[(Int, Int)], DataFrame) = {
    val input1 = MemoryStream[(Int, Int)]
    val input2 = MemoryStream[(Int, Int)]
    val rightInput = MemoryStream[(Int, Int)]
    def withTime(input: MemoryStream[(Int, Int)]): DataFrame =
      input.toDF().toDF("lk", "t").select($"lk", timestamp_seconds($"t").as("lt"))
    val left = withTime(input1).withWatermark("lt", "10 seconds").union(withTime(input2))
    val right = rightInput.toDF().toDF("rk", "s")
      .select($"rk", timestamp_seconds($"s").as("rt"))
      .withWatermark("rt", "10 seconds")
    val joined = left.join(right, expr("lk = rk AND lt = rt"), "left_semi")
      .select($"lk", $"lt".cast("long"))
    (input1, input2, rightInput, joined)
  }

  private def assertNumJoins(expected: Int): AssertOnQuery = AssertOnQuery { q =>
    val plan = q.lastExecution.executedPlan
    assert(plan.collect { case j: StreamingSymmetricHashJoinExec => j }.size == expected, plan)
    true
  }

  test("SPARK-62057: left semi join over a union whose input starts late") {
    val (input1, input2, rightInput, joined) = leftSemiJoinOverUnion()
    withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false",
        SQLConf.CAN_PUSH_STATEFUL_JOIN_THROUGH_STREAMING_UNION.key -> "true") {
      testStream(joined)(
        MultiAddData(input1, (1, 5))(rightInput, (1, 5)),
        CheckNewAnswer((1, 5L)),
        // The join is pushed below the union, one per input, also while input2 has no data.
        assertNumJoins(2),
        MultiAddData(input2, (2, 6))(rightInput, (2, 6)),
        CheckNewAnswer((2, 6L)),
        MultiAddData(input1, (3, 7))(rightInput, (3, 7)),
        CheckNewAnswer((3, 7L)),
        assertNumJoins(2),
        MultiAddData(input2, (4, 8))(rightInput, (4, 8)),
        CheckNewAnswer((4, 8L)))
    }
  }

  test("SPARK-62057: a checkpoint without the conf keeps pruning empty union inputs") {
    val key = SQLConf.PROPAGATE_EMPTY_RELATION_CAN_PRUNE_STREAMING_UNION_CHILDREN.key
    withTempDir { checkpointDir =>
      val (input1, _, rightInput, joined) = leftSemiJoinOverUnion()
      // The join is pushed below the union, so pruning the empty input2 changes the number of
      // joins.
      withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false",
          SQLConf.CAN_PUSH_STATEFUL_JOIN_THROUGH_STREAMING_UNION.key -> "true") {
        // Write the checkpoint as earlier versions do: the empty input2 is pruned.
        testStream(joined)(
          StartStream(checkpointLocation = checkpointDir.getCanonicalPath,
            additionalConfs = Map(key -> "true")),
          MultiAddData(input1, (1, 5))(rightInput, (1, 5)),
          CheckNewAnswer((1, 5L)),
          assertNumJoins(1),
          StopStream)

        // Remove the conf from the offset log, as in a checkpoint written before it existed.
        removeConfFromOffsetLog(checkpointDir, key, "true")

        // The legacy value applies, so the plan keeps a single join and finds its state.
        testStream(joined)(
          StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
          MultiAddData(input1, (3, 7))(rightInput, (3, 7)),
          CheckNewAnswer((3, 7L)),
          assertNumJoins(1))
      }
    }
  }

  test("SPARK-62478: a checkpoint with one stream-stream join over a union keeps it") {
    val (input1, input2, rightInput, joined) = leftSemiJoinOverUnion()
    // As a checkpoint written by a build with SPARK-62478 but not SPARK-62903 reads it.
    withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false",
        SQLConf.CAN_PUSH_STATEFUL_LEFT_SEMI_JOIN_THROUGH_STREAMING_UNION.key -> "false") {
      testStream(joined)(
        MultiAddData(input1, (1, 5))(rightInput, (1, 5)),
        CheckNewAnswer((1, 5L)),
        assertNumJoins(1),
        // The left row waits in the state of the one join for its match.
        AddData(input2, (2, 6)),
        CheckNewAnswer(),
        AddData(rightInput, (2, 6)),
        CheckNewAnswer((2, 6L)),
        assertNumJoins(1))
    }
  }

  test("SPARK-62478: a checkpoint without the conf keeps one join per union input") {
    val key = SQLConf.CAN_PUSH_STATEFUL_JOIN_THROUGH_STREAMING_UNION.key
    withTempDir { checkpointDir =>
      val (input1, input2, rightInput, joined) = leftSemiJoinOverUnion()
      withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
        // Write the checkpoint as earlier versions do: one join per union input. The row of
        // input2 waits in the state of the second join.
        testStream(joined)(
          StartStream(checkpointLocation = checkpointDir.getCanonicalPath,
            additionalConfs = Map(key -> "true")),
          MultiAddData((input1, Seq((1, 5))), (input2, Seq((2, 6))), (rightInput, Seq((1, 5)))),
          CheckNewAnswer((1, 5L)),
          assertNumJoins(2),
          StopStream)

        // Remove the conf from the offset log, as in a checkpoint written before it existed.
        removeConfFromOffsetLog(checkpointDir, key, "true")

        // The legacy value applies, so the plan keeps both joins and the second one finds the
        // row of input2 in its state.
        testStream(joined)(
          StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
          AddData(rightInput, (2, 6)),
          CheckNewAnswer((2, 6L)),
          assertNumJoins(2))
      }
    }
  }

  /** A left semi join of a streaming aggregation of `left` with `right`, streaming or batch. */
  private def leftSemiJoinOverAggregate(left: DataFrame, right: DataFrame): DataFrame = {
    val aggregated = left.toDF("lk", "t")
      .select($"lk", timestamp_seconds($"t").as("lt"))
      .withWatermark("lt", "0 seconds")
      .groupBy("lk", "lt").count()
    val rightWithTime = right.toDF("rk", "s")
      .select($"rk", timestamp_seconds($"s").as("rt"))
      .withWatermark("rt", "0 seconds")
    aggregated.join(rightWithTime, expr("lk = rk AND lt = rt"), "left_semi")
      .select($"lk", $"lt".cast("long"), $"count")
  }

  private def assertJoinAboveAggregate(above: Boolean): AssertOnQuery = AssertOnQuery { q =>
    val plan = q.lastExecution.executedPlan
    val joins = plan.collect { case j: StreamingSymmetricHashJoinExec => j }
    assert(joins.size == 1, plan)
    assert(joins.head.exists(_.isInstanceOf[StateStoreSaveExec]) == above, plan)
    true
  }

  test("SPARK-63142: left semi join over an aggregation in a micro-batch without right data") {
    val leftRows = Seq((1, 5), (2, 10), (3, 15), (4, 20), (5, 100), (6, 200))
    val rightRows = Seq((1, 5), (2, 10), (4, 20), (5, 100), (6, 200))
    val leftInput = MemoryStream[(Int, Int)]
    val rightInput = MemoryStream[(Int, Int)]
    val joined = leftSemiJoinOverAggregate(leftInput.toDF(), rightInput.toDF())
    val batchAnswer = leftSemiJoinOverAggregate(leftRows.toDF(), rightRows.toDF()).collect()
    withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
      testStream(joined)(
        MultiAddData(leftInput, leftRows(0))(rightInput, rightRows(0)),
        CheckNewAnswer(),
        assertJoinAboveAggregate(above = true),
        // The right input has no data, so its plan is an empty relation, which can be broadcast.
        AddData(leftInput, leftRows(1)),
        CheckNewAnswer((1, 5L, 1L)),
        assertJoinAboveAggregate(above = true),
        MultiAddData(leftInput, leftRows(2))(rightInput, rightRows(1)),
        CheckNewAnswer(),
        MultiAddData(leftInput, leftRows(3))(rightInput, rightRows(2)),
        CheckNewAnswer((2, 10L, 1L)),
        MultiAddData(leftInput, leftRows(4))(rightInput, rightRows(3)),
        CheckNewAnswer((4, 20L, 1L)),
        MultiAddData(leftInput, leftRows(5))(rightInput, rightRows(4)),
        CheckNewAnswer((5, 100L, 1L)),
        assertJoinAboveAggregate(above = true),
        // The watermark has not passed the last group yet, so it is still in the state.
        CheckAnswer(batchAnswer.filter(_.getInt(0) != 6).toSeq: _*))
    }
  }

  test("SPARK-63142: a checkpoint without the conf keeps the join below the aggregation") {
    val key = SQLConf.CAN_PUSH_STATEFUL_JOIN_THROUGH_STREAMING_AGGREGATE.key
    withTempDir { checkpointDir =>
      val leftInput = MemoryStream[(Int, Int)]
      val rightInput = MemoryStream[(Int, Int)]
      val joined = leftSemiJoinOverAggregate(leftInput.toDF(), rightInput.toDF())
      // A small default size lets the right input be broadcast in every micro-batch, with data
      // or not, so earlier versions push the join below the aggregation in every micro-batch.
      withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false",
          SQLConf.DEFAULT_SIZE_IN_BYTES.key -> "1") {
        // Write the checkpoint as earlier versions do.
        testStream(joined)(
          StartStream(checkpointLocation = checkpointDir.getCanonicalPath,
            additionalConfs = Map(key -> "true")),
          MultiAddData(leftInput, (1, 5))(rightInput, (1, 5)),
          CheckNewAnswer(),
          assertJoinAboveAggregate(above = false),
          StopStream)

        // Remove the conf from the offset log, as in a checkpoint written before it existed.
        removeConfFromOffsetLog(checkpointDir, key, "true")

        // The legacy value applies, so the join stays below the aggregation, which counts the
        // row of the first micro-batch from its state.
        testStream(joined)(
          StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
          MultiAddData(leftInput, (1, 5), (2, 10))(rightInput, (2, 10)),
          CheckNewAnswer((1, 5L, 2L)),
          assertJoinAboveAggregate(above = false))
      }
    }
  }

  test("SPARK-63142: left semi join over an aggregation with right micro-batches of any size") {
    withTempDir { rightDir =>
      val leftRows = Seq((1, 10), (2, 20), (3, 30))
      // One file per micro-batch: small, large, then small again.
      val rightFiles = Seq(Seq((1, 10)), (2 to 301).map(i => (i, i * 10)), Seq((302, 3020)))
      def writeRightFile(i: Int): Unit = stringToFile(new File(rightDir, s"$i.json"),
        rightFiles(i).map { case (k, t) => s"""{"rk":$k,"rs":$t}""" }.mkString("\n"))
      val leftInput = MemoryStream[(Int, Int)]
      val rightInput = spark.readStream.schema("rk INT, rs INT").json(rightDir.getCanonicalPath)
      val joined = leftSemiJoinOverAggregate(leftInput.toDF(), rightInput)
      val batchAnswer =
        leftSemiJoinOverAggregate(leftRows.toDF(), rightFiles.flatten.toDF()).collect()
      // The file and the left row of a micro-batch are added together, so that they land in it.
      def microBatch(i: Int): StreamAction = StreamProgressLockedActions(Seq(
        Execute { _ => writeRightFile(i) },
        AddData(leftInput, leftRows(i))))
      // The file source reports the size of its files, so a small micro-batch of the right input
      // can be broadcast, and a large one cannot.
      withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "1000") {
        testStream(joined)(
          microBatch(0),
          CheckNewAnswer(),
          assertJoinAboveAggregate(above = true),
          microBatch(1),
          CheckNewAnswer((1, 10L, 1L)),
          assertJoinAboveAggregate(above = true),
          microBatch(2),
          CheckNewAnswer((2, 20L, 1L)),
          assertJoinAboveAggregate(above = true),
          // The watermark has not passed the last group yet, so it is still in the state.
          CheckAnswer(batchAnswer.filter(_.getInt(0) != 3).toSeq: _*))
      }
    }
  }
}

/** Adds tests that are specific to state format V1-V3 (not compatible with V4). */
abstract class StreamingLeftSemiJoinSuite extends StreamingLeftSemiJoinBase {
  import testImplicits._

  test(
    "SPARK-49829 two chained stream-stream left outer joins among three input streams") {
    withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
      val memoryStream1 = MemoryStream[(Long, Int)]
      val memoryStream2 = MemoryStream[(Long, Int)]
      val memoryStream3 = MemoryStream[(Long, Int)]

      val data1 = memoryStream1.toDF()
        .selectExpr("timestamp_seconds(_1) AS eventTime", "_2 AS v1")
        .withWatermark("eventTime", "0 seconds")
      val data2 = memoryStream2.toDF()
        .selectExpr("timestamp_seconds(_1) AS eventTime", "_2 AS v2")
        .withWatermark("eventTime", "0 seconds")
      val data3 = memoryStream3.toDF()
        .selectExpr("timestamp_seconds(_1) AS eventTime", "_2 AS v3")
        .withWatermark("eventTime", "0 seconds")

      val join = data1
        .join(data2, Seq("eventTime"), "leftOuter")
        .join(data3, Seq("eventTime"), "leftOuter")
        .selectExpr("CAST(eventTime AS long) AS eventTime", "v1", "v2", "v3")

      def assertLeftRowsFor1stJoin(expected: Seq[Row]): AssertOnQuery = {
        assertStateStoreRows(1L, "left", expected) { df =>
          df.selectExpr("CAST(value.eventTime AS long)", "value.v1")
        }
      }

      def assertRightRowsFor1stJoin(expected: Seq[Row]): AssertOnQuery = {
        assertStateStoreRows(1L, "right", expected) { df =>
          df.selectExpr("CAST(value.eventTime AS long)", "value.v2")
        }
      }

      def assertLeftRowsFor2ndJoin(expected: Seq[Row]): AssertOnQuery = {
        assertStateStoreRows(0L, "left", expected) { df =>
          df.selectExpr("CAST(value.eventTime AS long)", "value.v1", "value.v2")
        }
      }

      def assertRightRowsFor2ndJoin(expected: Seq[Row]): AssertOnQuery = {
        assertStateStoreRows(0L, "right", expected) { df =>
          df.selectExpr("CAST(value.eventTime AS long)", "value.v3")
        }
      }

      testStream(join)(
        // batch 0
        // WM: late event = 0, eviction = 0
        MultiAddData(
          (memoryStream1, Seq((20L, 1))),
          (memoryStream2, Seq((20L, 1))),
          (memoryStream3, Seq((20L, 1)))
        ),
        CheckNewAnswer((20, 1, 1, 1)),
        assertLeftRowsFor1stJoin(Seq(Row(20, 1))),
        assertRightRowsFor1stJoin(Seq(Row(20, 1))),
        assertLeftRowsFor2ndJoin(Seq(Row(20, 1, 1))),
        assertRightRowsFor2ndJoin(Seq(Row(20, 1))),
        // batch 1
        // WM: late event = 0, eviction = 20
        MultiAddData(
          (memoryStream1, Seq((21L, 2))),
          (memoryStream2, Seq((21L, 2)))
        ),
        CheckNewAnswer(),
        assertLeftRowsFor1stJoin(Seq(Row(21, 2))),
        assertRightRowsFor1stJoin(Seq(Row(21, 2))),
        assertLeftRowsFor2ndJoin(Seq(Row(21, 2, 2))),
        assertRightRowsFor2ndJoin(Seq()),
        // batch 2
        // WM: late event = 20, eviction = 20 (slowest: inputStream3)
        MultiAddData(
          (memoryStream1, Seq((22L, 3))),
          (memoryStream3, Seq((22L, 3)))
        ),
        CheckNewAnswer(),
        assertLeftRowsFor1stJoin(Seq(Row(21, 2), Row(22, 3))),
        assertRightRowsFor1stJoin(Seq(Row(21, 2))),
        assertLeftRowsFor2ndJoin(Seq(Row(21, 2, 2))),
        assertRightRowsFor2ndJoin(Seq(Row(22, 3))),
        // batch 3
        // WM: late event = 20, eviction = 21 (slowest: inputStream2)
        AddData(memoryStream1, (23L, 4)),
        CheckNewAnswer(Row(21, 2, 2, null)),
        assertLeftRowsFor1stJoin(Seq(Row(22, 3), Row(23, 4))),
        assertRightRowsFor1stJoin(Seq()),
        assertLeftRowsFor2ndJoin(Seq()),
        assertRightRowsFor2ndJoin(Seq(Row(22, 3))),
        // batch 4
        // WM: late event = 21, eviction = 21 (slowest: inputStream2)
        MultiAddData(
          (memoryStream1, Seq((24L, 5))),
          (memoryStream2, Seq((24L, 5))),
          (memoryStream3, Seq((24L, 5)))
        ),
        CheckNewAnswer(Row(24, 5, 5, 5)),
        assertLeftRowsFor1stJoin(Seq(Row(22, 3), Row(23, 4), Row(24, 5))),
        assertRightRowsFor1stJoin(Seq(Row(24, 5))),
        assertLeftRowsFor2ndJoin(Seq(Row(24, 5, 5))),
        assertRightRowsFor2ndJoin(Seq(Row(22, 3), Row(24, 5))),
        // batch 5
        // WM: late event = 21, eviction = 24
        // just trigger a new batch with arbitrary data as the original test relies on no-data
        // batch, and we need to check with remaining unmatched outputs
        AddData(memoryStream1, (100L, 6)),
        // Before SPARK-49829, the test fails because (23, 4, null, null) wasn't produced.
        // (The assertion of state for left inputs & right inputs weren't included on the test
        // before SPARK-49829.)
        CheckNewAnswer(Row(22, 3, null, 3), Row(23, 4, null, null))
      )

      /*
      // The collection of the above new answers is the same with below in original test:
      val expected = Array(
        Row(Timestamp.valueOf("2024-02-10 10:20:00"), 1, 1, 1),
        Row(Timestamp.valueOf("2024-02-10 10:21:00"), 2, 2, null),
        Row(Timestamp.valueOf("2024-02-10 10:22:00"), 3, null, 3),
        Row(Timestamp.valueOf("2024-02-10 10:23:00"), 4, null, null),
        Row(Timestamp.valueOf("2024-02-10 10:24:00"), 5, 5, 5),
      )
       */
    }
  }
}

// Concrete single-mode suites for parallel CI execution and failure isolation.

@StreamingSQLTest
class StreamingInnerJoinWithVCFSuite extends StreamingInnerJoinSuite {
  override protected def testMode = Mode.WithVCF
}

@StreamingSQLTest
class StreamingInnerJoinWithoutVCFSuite extends StreamingInnerJoinSuite {
  override protected def testMode = Mode.WithoutVCF
}

@StreamingSQLTest
class StreamingOuterJoinWithVCFSuite extends StreamingOuterJoinSuite {
  override protected def testMode = Mode.WithVCF
}

@StreamingSQLTest
class StreamingOuterJoinWithoutVCFSuite extends StreamingOuterJoinSuite {
  override protected def testMode = Mode.WithoutVCF
}

@StreamingSQLTest
class StreamingFullOuterJoinWithVCFSuite extends StreamingFullOuterJoinSuite {
  override protected def testMode = Mode.WithVCF
}

@StreamingSQLTest
class StreamingFullOuterJoinWithoutVCFSuite extends StreamingFullOuterJoinSuite {
  override protected def testMode = Mode.WithoutVCF
}

@StreamingSQLTest
class StreamingLeftSemiJoinWithVCFSuite extends StreamingLeftSemiJoinSuite {
  override protected def testMode = Mode.WithVCF
}

@StreamingSQLTest
class StreamingLeftSemiJoinWithoutVCFSuite extends StreamingLeftSemiJoinSuite {
  override protected def testMode = Mode.WithoutVCF
}
