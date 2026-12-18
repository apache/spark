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
import java.sql.Timestamp
import java.util.concurrent.ConcurrentLinkedQueue

import scala.jdk.CollectionConverters._

import org.apache.hadoop.fs.Path

import org.apache.spark.SparkConf
import org.apache.spark.sql.{AnalysisException, DataFrame, Row}
import org.apache.spark.sql.execution.streaming.checkpointing.{OffsetMap, OffsetSeq, OffsetSeqLog}
import org.apache.spark.sql.execution.streaming.operators.stateful.StatefulOperator
import org.apache.spark.sql.execution.streaming.operators.stateful.transformwithstate.TransformWithStateExec
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider
import org.apache.spark.sql.functions.{broadcast, count, sum, window}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.util.StreamManualClock

/**
 * Tests a mapGroupsWithState, flatMapGroupsWithState or transformWithState on a static input of a
 * streaming query. Each test puts it on the static side of a stream-static join, where it counts
 * the rows of each key of a static Dataset that has one row per key.
 */
class StatefulOperationOnStaticInputSuite extends StreamTest {
  import testImplicits._

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.STATE_STORE_PROVIDER_CLASS.key, classOf[RocksDBStateStoreProvider].getName)

  private val legacyKey = SQLConf.STATEFUL_OPERATOR_LEGACY_PLAN_STATIC_INPUT_AS_STREAMING.key

  private val operations = Seq("mapGroupsWithState", "flatMapGroupsWithState", "transformWithState")

  private def staticCounts(
      operation: String,
      initialCountOfA: Option[Long] = None,
      timeMode: TimeMode = TimeMode.None()): DataFrame = {
    val keys = Seq("a", "b").toDS().groupByKey(identity)
    val initialState = initialCountOfA.map { count =>
      Seq(("a", count)).toDS().groupByKey(_._1).mapValues(_._2)
    }
    val count = (key: String, rows: Iterator[String], state: GroupState[Long]) => {
      val updated = state.getOption.getOrElse(0L) + rows.size
      state.update(updated)
      (key, updated)
    }
    val counts = (operation, initialState) match {
      case ("mapGroupsWithState", None) =>
        keys.mapGroupsWithState(count)
      case ("flatMapGroupsWithState", None) =>
        keys.flatMapGroupsWithState(OutputMode.Update(), GroupStateTimeout.NoTimeout()) {
          (key: String, rows: Iterator[String], state: GroupState[Long]) =>
            Iterator(count(key, rows, state))
        }
      case ("flatMapGroupsWithState", Some(state)) =>
        keys.flatMapGroupsWithState(OutputMode.Update(), GroupStateTimeout.NoTimeout(), state) {
          (key: String, rows: Iterator[String], state: GroupState[Long]) =>
            Iterator(count(key, rows, state))
        }
      case ("transformWithState", None) =>
        keys.transformWithState(new RunningCountProcessor[String], timeMode, OutputMode.Update())
      case ("transformWithState", Some(state)) =>
        keys.transformWithState(
          new RunningCountProcessor[String], timeMode, OutputMode.Update(), state)
      case other =>
        throw new IllegalArgumentException(s"Unsupported test operation $other")
    }
    counts.toDF("key", "count")
  }

  private def joinedWithStaticCounts(input: MemoryStream[String], staticSide: DataFrame) =
    input.toDF().toDF("key").join(broadcast(staticSide), Seq("key"))

  private def assertNoStreamingState: StreamAction = Execute { q =>
    val statefulOperators = q.lastExecution.executedPlan.collect {
      case s: StatefulOperator if s.holdsStreamingState => s.nodeName
    }
    assert(statefulOperators.isEmpty, s"Planned as streaming state: $statefulOperators")
    assert(q.lastProgress.stateOperators.isEmpty)
    assert(!new File(new Path(q.resolvedCheckpointRoot, "state").toUri.getPath).exists())
  }

  // Removes the conf from the latest offset log entry, as versions without it wrote it.
  private def removeConfFromOffsetLog(checkpoint: File, key: String): Unit = {
    val offsetsPath = new File(checkpoint, "offsets").getCanonicalPath
    val log = new OffsetSeqLog(spark, offsetsPath)
    val (batchId, offsets) = log.getLatest().get
    val updated = offsets match {
      case o: OffsetSeq =>
        o.copy(metadataOpt = o.metadataOpt.map(m => m.copy(conf = m.conf - key)))
      case o: OffsetMap =>
        o.copy(metadata = o.metadata.copy(conf = o.metadata.conf - key))
    }
    val path = new Path(offsetsPath, batchId.toString)
    assert(path.getFileSystem(spark.sessionState.newHadoopConf()).delete(path, false))
    assert(log.add(batchId, updated))
  }

  private def recordedConf(checkpoint: File): Option[String] = {
    val log = new OffsetSeqLog(spark, new File(checkpoint, "offsets").getCanonicalPath)
    log.getLatest().get._2.metadataOpt.flatMap(_.conf.get(legacyKey))
  }

  for (operation <- operations) {
    test(s"SPARK-XXXXX: $operation on a static input processes it afresh in every micro-batch") {
      withSQLConf(legacyKey -> "false") {
        val input = MemoryStream[String]
        testStream(joinedWithStaticCounts(input, staticCounts(operation)), OutputMode.Update())(
          AddData(input, "a"),
          CheckNewAnswer(Row("a", 1L)),
          AddData(input, "a"),
          CheckNewAnswer(Row("a", 1L)),
          AddData(input, "a", "b"),
          CheckNewAnswer(Row("a", 1L), Row("b", 1L)),
          assertNoStreamingState)
      }
    }

    test(s"SPARK-XXXXX: $operation on a static input keeps its state across micro-batches " +
        "in the legacy planning") {
      withSQLConf(legacyKey -> "true") {
        val input = MemoryStream[String]
        testStream(joinedWithStaticCounts(input, staticCounts(operation)), OutputMode.Update())(
          AddData(input, "a"),
          CheckNewAnswer(Row("a", 1L)),
          AddData(input, "a"),
          CheckNewAnswer(Row("a", 2L)))
      }
    }

    test(s"SPARK-XXXXX: a checkpoint written before the conf existed keeps the legacy " +
        s"planning of $operation on a static input") {
      withTempDir { checkpoint =>
        val input = MemoryStream[String]
        val joined = joinedWithStaticCounts(input, staticCounts(operation))
        withSQLConf(legacyKey -> "true") {
          testStream(joined, OutputMode.Update())(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            AddData(input, "a"),
            CheckNewAnswer(Row("a", 1L)),
            StopStream)
        }
        removeConfFromOffsetLog(checkpoint, legacyKey)

        withSQLConf(legacyKey -> "false") {
          testStream(joined, OutputMode.Update())(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            AddData(input, "a"),
            CheckNewAnswer(Row("a", 2L)),
            StopStream)
        }
      }
    }
  }

  for (timeMode <- Seq(TimeMode.ProcessingTime(), TimeMode.EventTime())) {
    test(s"SPARK-XXXXX: a static transformWithState with the time mode $timeMode fails") {
      withSQLConf(legacyKey -> "false") {
        val input = MemoryStream[String]
        val staticSide = staticCounts("transformWithState", timeMode = timeMode)
        testStream(joinedWithStaticCounts(input, staticSide), OutputMode.Update())(
          AddData(input, "a"),
          ExpectFailure[AnalysisException] { e =>
            checkError(
              exception = e.asInstanceOf[AnalysisException],
              condition = "UNSUPPORTED_FEATURE.TRANSFORM_WITH_STATE_TIME_MODE_ON_STATIC_INPUT",
              parameters = Map(
                "timeMode" -> timeMode.toString,
                "config" -> ("\"" + legacyKey + "\"")))
          })
      }
    }

    test(s"SPARK-XXXXX: a static transformWithState with the time mode $timeMode runs in the " +
        "legacy planning") {
      withSQLConf(legacyKey -> "true") {
        val input = MemoryStream[String]
        val clock = new StreamManualClock
        val staticSide = staticCounts("transformWithState", timeMode = timeMode)
        testStream(joinedWithStaticCounts(input, staticSide), OutputMode.Update())(
          StartStream(Trigger.ProcessingTime("1 second"), triggerClock = clock),
          AddData(input, "a"),
          AdvanceManualClock(1000),
          CheckNewAnswer(Row("a", 1L)),
          AddData(input, "a"),
          AdvanceManualClock(1000),
          CheckNewAnswer(Row("a", 2L)),
          StopStream)
      }
    }
  }

  for (operation <- Seq("flatMapGroupsWithState", "transformWithState")) {
    test(s"SPARK-XXXXX: $operation with initial state on a static input starts from the " +
        "initial state in every micro-batch") {
      withSQLConf(legacyKey -> "false") {
        val input = MemoryStream[String]
        val staticSide = staticCounts(operation, initialCountOfA = Some(10L))
        testStream(joinedWithStaticCounts(input, staticSide), OutputMode.Update())(
          AddData(input, "a"),
          CheckNewAnswer(Row("a", 11L)),
          AddData(input, "a"),
          CheckNewAnswer(Row("a", 11L)),
          assertNoStreamingState)
      }
    }
  }

  test("SPARK-XXXXX: a new query records the batch planning and keeps it after a restart") {
    withTempDir { checkpoint =>
      val input = MemoryStream[String]
      val joined = joinedWithStaticCounts(input, staticCounts("transformWithState"))
      testStream(joined, OutputMode.Update())(
        StartStream(checkpointLocation = checkpoint.getCanonicalPath),
        AddData(input, "a"),
        CheckNewAnswer(Row("a", 1L)),
        StopStream)
      assert(recordedConf(checkpoint).contains("false"))

      withSQLConf(legacyKey -> "true") {
        testStream(joined, OutputMode.Update())(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(input, "a"),
          CheckNewAnswer(Row("a", 1L)),
          assertNoStreamingState,
          StopStream)
      }
    }
  }

  test("SPARK-XXXXX: a checkpoint that records the legacy planning keeps it after a restart") {
    withTempDir { checkpoint =>
      val input = MemoryStream[String]
      val joined = joinedWithStaticCounts(input, staticCounts("transformWithState"))
      withSQLConf(legacyKey -> "true") {
        testStream(joined, OutputMode.Update())(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(input, "a"),
          CheckNewAnswer(Row("a", 1L)),
          StopStream)
      }
      assert(recordedConf(checkpoint).contains("true"))

      withSQLConf(legacyKey -> "false") {
        testStream(joined, OutputMode.Update())(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(input, "a"),
          CheckNewAnswer(Row("a", 2L)),
          StopStream)
      }
    }
  }

  for (checkpointFormatVersion <- Seq(1, 2)) {
    test("SPARK-XXXXX: a streaming transformWithState keeps its state across a restart beside a " +
        s"static one, with checkpoint format version $checkpointFormatVersion") {
      withSQLConf(
          legacyKey -> "false",
          SQLConf.STATE_STORE_CHECKPOINT_FORMAT_VERSION.key -> checkpointFormatVersion.toString) {
        withTempDir { checkpoint =>
          val input = MemoryStream[String]
          val streamingCounts = input.toDS().groupByKey(identity)
            .transformWithState(
              new RunningCountProcessor[String], TimeMode.None(), OutputMode.Update())
            .toDF("key", "streamingCount")
          val joined = streamingCounts.join(
            broadcast(staticCounts("transformWithState")), Seq("key"))
          testStream(joined, OutputMode.Update())(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            AddData(input, "a"),
            CheckNewAnswer(Row("a", 1L, 1L)),
            Execute { q =>
              val transformWithStates = q.lastExecution.executedPlan.collect {
                case t: TransformWithStateExec => t.isStreaming
              }
              assert(transformWithStates.sorted == Seq(false, true))
              assert(q.lastProgress.stateOperators.length == 1)
            },
            StopStream)
          testStream(joined, OutputMode.Update())(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            AddData(input, "a"),
            CheckNewAnswer(Row("a", 2L, 1L)),
            StopStream)
        }
      }
    }
  }

  test("SPARK-XXXXX: a static transformWithState under a foreachBatch sink") {
    withSQLConf(legacyKey -> "false") {
      withTempDir { checkpoint =>
        val input = MemoryStream[String]
        val batches = new ConcurrentLinkedQueue[Seq[Row]]()
        val query = joinedWithStaticCounts(input, staticCounts("transformWithState"))
          .writeStream
          .option("checkpointLocation", checkpoint.getCanonicalPath)
          .foreachBatch { (batch: DataFrame, _: Long) =>
            batches.add(batch.collect().toSeq)
            ()
          }
          .start()
        try {
          input.addData("a")
          query.processAllAvailable()
          input.addData("a")
          query.processAllAvailable()
        } finally {
          query.stop()
        }
        assert(batches.asScala.toSeq == Seq(Seq(Row("a", 1L)), Seq(Row("a", 1L))))
      }
    }
  }

  test("SPARK-XXXXX: a streaming aggregation in append mode beside a static transformWithState") {
    withSQLConf(legacyKey -> "false") {
      val input = MemoryStream[(Timestamp, String)]
      val windowCounts = input.toDF().toDF("time", "key")
        .withWatermark("time", "10 seconds")
        .groupBy(window($"time", "10 seconds"), $"key")
        .agg(count("*").as("windowCount"))
        .select($"key", $"window.start".as("start"), $"windowCount")
      val joined = windowCounts.join(broadcast(staticCounts("transformWithState")), Seq("key"))
      testStream(joined, OutputMode.Append())(
        AddData(input, (new Timestamp(1000L), "a"), (new Timestamp(2000L), "a")),
        CheckNewAnswer(),
        AddData(input, (new Timestamp(25000L), "b")),
        CheckNewAnswer(Row("a", new Timestamp(0L), 2L, 1L)))
    }
  }

  test("SPARK-XXXXX: a static transformWithState deletes the temp directories of its stores") {
    def tempDirs(): Set[String] =
      Option(new File(System.getProperty("java.io.tmpdir")).listFiles()).toSeq.flatten
        .filter(dir => dir.isDirectory && dir.getName.startsWith("spark-"))
        .map(_.getName)
        .toSet
    withSQLConf(legacyKey -> "false", SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
      val input = MemoryStream[String]
      // With one partition for both keys, the limit stops reading the store's output early.
      val staticSide = staticCounts("transformWithState").limit(1)
      val dirsBefore = tempDirs()
      testStream(joinedWithStaticCounts(input, staticSide), OutputMode.Update())(
        AddData(input, "a"),
        ProcessAllAvailable(),
        AddData(input, "a"),
        ProcessAllAvailable(),
        Execute { _ =>
          val leftOver = tempDirs() -- dirsBefore
          assert(leftOver.isEmpty, s"Temp directories left over: $leftOver")
        })
    }
  }

  test("SPARK-XXXXX: a static transformWithState beside a watermark on the stream") {
    withSQLConf(legacyKey -> "false") {
      val input = MemoryStream[(Timestamp, String)]
      val joined = input.toDF().toDF("time", "key")
        .withWatermark("time", "1 minute")
        .join(broadcast(staticCounts("transformWithState")), Seq("key"))
        .select("key", "count")
      testStream(joined, OutputMode.Update())(
        AddData(input, (new Timestamp(1000000L), "a")),
        CheckNewAnswer(Row("a", 1L)),
        AddData(input, (new Timestamp(2000000L), "a")),
        CheckNewAnswer(Row("a", 1L)),
        AddData(input, (new Timestamp(3000000L), "a")),
        CheckNewAnswer(Row("a", 1L)),
        assertNoStreamingState)
    }
  }

  test("SPARK-XXXXX: a static transformWithState under a watermark and a downstream " +
      "streaming aggregation") {
    withSQLConf(legacyKey -> "false") {
      val input = MemoryStream[(Timestamp, String)]
      val totals = input.toDF().toDF("time", "key")
        .withWatermark("time", "1 minute")
        .join(broadcast(staticCounts("transformWithState")), Seq("key"))
        .groupBy("key")
        .agg(sum("count").as("total"))
      testStream(totals, OutputMode.Update())(
        AddData(input, (new Timestamp(1000000L), "a")),
        CheckNewAnswer(Row("a", 1L)),
        AddData(input, (new Timestamp(2000000L), "a")),
        CheckNewAnswer(Row("a", 2L)),
        AddData(input, (new Timestamp(3000000L), "a")),
        CheckNewAnswer(Row("a", 3L)),
        Execute { q =>
          assert(q.lastProgress.stateOperators.map(_.operatorName).toSeq ==
            Seq("stateStoreSave"))
        })
    }
  }
}
