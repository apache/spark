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

import org.apache.hadoop.fs.Path
import org.apache.logging.log4j.Level

import org.apache.spark.sql.{AnalysisException, DataFrame, Row}
import org.apache.spark.sql.execution.streaming.checkpointing.{OffsetMap, OffsetSeq, OffsetSeqLog}
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.tags.SlowSQLTest

@SlowSQLTest
class StreamingJoinEqualityWatermarkSuite extends StreamTest {
  import testImplicits._

  private val sharedKeyConf = SQLConf.STREAMING_JOIN_LEGACY_EVICT_BOTH_INPUTS_BY_SHARED_KEY.key

  private def withJoinConf(version: Int)(f: => Unit): Unit = {
    withSQLConf(
      SQLConf.STREAMING_JOIN_STATE_FORMAT_VERSION.key -> version.toString,
      SQLConf.STATE_STORE_PROVIDER_CLASS.key -> classOf[RocksDBStateStoreProvider].getName,
      SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false")(f)
  }

  // The watermarks are on different equality keys: la on the left and rb on the right. A
  // negative left b gives a NULL lb. With `lbFirst`, the left input outputs lb before la, so its
  // columns are not in join-key order.
  private def crossedKeyJoin(joinType: String = "full_outer", lbFirst: Boolean = false)
      : (MemoryStream[(Int, Int)], MemoryStream[(Int, Int)], DataFrame) = {
    val leftInput = MemoryStream[(Int, Int)]
    val rightInput = MemoryStream[(Int, Int)]
    val la = timestamp_seconds($"a").as("la")
    val lb = when($"b" >= 0, timestamp_seconds($"b")).as("lb")
    val left = leftInput.toDF().toDF("a", "b")
      .select((if (lbFirst) Seq(lb, la) else Seq(la, lb)): _*)
      .withWatermark("la", "10 seconds")
    val right = rightInput.toDF().toDF("a", "b")
      .select(timestamp_seconds($"a").as("ra"), timestamp_seconds($"b").as("rb"))
      .withWatermark("rb", "10 seconds")
    val joined = left.join(right, expr("la = ra AND lb = rb"), joinType)
      .select($"la".cast("int"), $"lb".cast("int"), $"ra".cast("int"), $"rb".cast("int"))
    (leftInput, rightInput, joined)
  }

  // Removes `key` from the latest offset log entry, as a version without it wrote that entry.
  private def removeConf(checkpoint: File, key: String): Unit = {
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

  private def latestConf(checkpoint: File, key: String): Option[String] = {
    val log = new OffsetSeqLog(spark, new File(checkpoint, "offsets").getCanonicalPath)
    log.getLatest().get._2 match {
      case o: OffsetSeq => o.metadataOpt.flatMap(_.conf.get(key))
      case o: OffsetMap => o.metadata.conf.get(key)
    }
  }

  // Later right rows are late-filtered on rb, so the left input is evicted by lb = rb, and the
  // right input by la = ra. Earlier versions evicted both by la = ra, and so evicted left
  // (5, 50) at watermark 40, although a later right row (5, 50) still matches it. The restart
  // variant matters only for state format 4, whose first micro-batch after a restart reads its
  // state differently, see SPARK-62038; state formats 2 and 3 read their state the same way.
  // State format 4 evicts the left input by a scan that tests lb in each stored row, which the
  // variant whose left input outputs lb before la tells apart from testing the second column.
  for {
    (version, restart, lbFirst) <- Seq((2, false, false), (3, false, false), (4, false, false),
      (4, true, false), (4, false, true))
  } {
    val order = if (lbFirst) " lbFirst" else ""
    test(s"equality eviction follows the opposite watermark, V$version restart=$restart$order") {
      withJoinConf(version) {
        val (leftInput, rightInput, joined) = crossedKeyJoin(lbFirst = lbFirst)
        withTempDir { checkpoint =>
          val restartActions = if (restart) {
            Seq(StopStream, StartStream(checkpointLocation = checkpoint.getCanonicalPath))
          } else {
            Nil
          }
          testStream(joined)((Seq(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            MultiAddData(leftInput, (5, 50))(rightInput, (80, 50)),
            CheckNewAnswer(),
            MultiAddData(leftInput, (60, 100))(rightInput, (70, 50)),
            CheckNewAnswer(),
            AddData(leftInput, (70, 100)),
            // At watermark 40, left (5, 50) can still match a later right row on rb = 50.
            CheckNewAnswer()) ++ restartActions ++ Seq(
            AddData(rightInput, (5, 50)),
            CheckNewAnswer(Row(5, 50, 5, 50)),
            // Not late on la, but already below the cutoff on lb: state format 4, which orders
            // the left state by la, finds it by a scan of the whole state.
            AddData(leftInput, (90, 10)),
            CheckNewAnswer(Row(90, 10, null, null)),
            MultiAddData(leftInput, (200, 200))(rightInput, (200, 200)),
            CheckNewAnswer(Row(200, 200, 200, 200)),
            MultiAddData(leftInput, (210, 210))(rightInput, (210, 210)),
            CheckNewAnswer(Row(210, 210, 210, 210), Row(60, 100, null, null),
              Row(70, 100, null, null), Row(null, null, 80, 50), Row(null, null, 70, 50))
          )): _*)
        }
      }
    }
  }

  // The right input is evicted by la = ra, the left input's watermarked key, not by its own
  // watermarked rb: at eviction watermark 60, right (80, 50) stays, and the later left row
  // (80, 50), which is not late on la, matches it. Eviction by rb would have emitted that right
  // row as unmatched and lost the match.
  for (version <- Seq(2, 3)) {
    test(s"the right input is evicted by the left input's watermarked key, V$version") {
      withJoinConf(version) {
        val (leftInput, rightInput, joined) = crossedKeyJoin()
        testStream(joined)(
          MultiAddData(leftInput, (70, 70))(rightInput, (80, 50), (90, 70)),
          CheckNewAnswer(),
          // The watermark is 60 here, so this micro-batch evicts with it.
          AddData(leftInput, (75, 75)),
          CheckNewAnswer(),
          AddData(leftInput, (80, 50)),
          CheckNewAnswer(Row(80, 50, 80, 50)))
      }
    }
  }

  // The loss is easiest to see in an inner join: the later right row (5, 50) matches left
  // (5, 50) only when the left input is evicted by lb.
  for (version <- Seq(2, 4)) {
    test(s"inner join with crossed watermarked keys keeps the match, V$version") {
      withJoinConf(version) {
        val (leftInput, rightInput, joined) = crossedKeyJoin("inner")
        testStream(joined)(
          MultiAddData(leftInput, (5, 50))(rightInput, (80, 50)),
          CheckNewAnswer(),
          MultiAddData(leftInput, (60, 100))(rightInput, (70, 50)),
          CheckNewAnswer(),
          AddData(leftInput, (70, 100)),
          CheckNewAnswer(),
          AddData(rightInput, (5, 50)),
          CheckNewAnswer(Row(5, 50, 5, 50)))
      }
    }
  }

  // The legacy mode evicts both inputs by la = ra, as earlier versions did.
  private def earlierEviction(
      leftInput: MemoryStream[(Int, Int)],
      rightInput: MemoryStream[(Int, Int)]): Seq[StreamAction] = Seq(
    AddData(leftInput, (70, 100)),
    CheckNewAnswer(Row(5, 50, null, null)),
    AddData(rightInput, (5, 50)),
    CheckNewAnswer(Row(null, null, 5, 50)),
    MultiAddData(leftInput, (200, 200))(rightInput, (200, 200)),
    CheckNewAnswer(Row(200, 200, 200, 200)))

  for (version <- Seq(2, 4)) {
    test(s"equality eviction in the legacy mode keeps the earlier behavior, V$version") {
      withJoinConf(version) {
        withSQLConf(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> "false") {
          val (leftInput, rightInput, joined) = crossedKeyJoin()
          testStream(joined)((Seq(
            MultiAddData(leftInput, (5, 50))(rightInput, (80, 50)),
            CheckNewAnswer(),
            MultiAddData(leftInput, (60, 100))(rightInput, (70, 50)),
            CheckNewAnswer()) ++ earlierEviction(leftInput, rightInput)): _*)
        }
      }
    }

    // A checkpoint written before evictBothInputsBySharedKey existed restores it as true, records
    // it, and keeps evicting both inputs by la = ra, as the run that wrote it did.
    test(s"restart from a checkpoint without evictBothInputsBySharedKey keeps the shared key, " +
        s"V$version") {
      withJoinConf(version) {
        val (leftInput, rightInput, joined) = crossedKeyJoin()
        withTempDir { checkpoint =>
          withSQLConf(sharedKeyConf -> "true") {
            testStream(joined)(
              StartStream(checkpointLocation = checkpoint.getCanonicalPath),
              MultiAddData(leftInput, (5, 50))(rightInput, (80, 50)),
              CheckNewAnswer(),
              MultiAddData(leftInput, (60, 100))(rightInput, (70, 50)),
              CheckNewAnswer(),
              StopStream)
          }
          removeConf(checkpoint, sharedKeyConf)
          val logAppender = new LogAppender("restored shared key")
          withLogAppender(logAppender, level = Some(Level.WARN)) {
            testStream(joined)((StartStream(checkpointLocation = checkpoint.getCanonicalPath) +:
              earlierEviction(leftInput, rightInput)): _*)
          }
          assert(latestConf(checkpoint, sharedKeyConf) === Some("true"))
          // The first micro-batch says that a new checkpoint evicts the left input by lb.
          assert(logAppender.loggingEvents.map(_.getMessage.getFormattedMessage).exists { w =>
            w.contains("keeps the earlier eviction of the left input") &&
              w.contains("Start the query from a new checkpoint to evict the left input by its " +
                "join key") && w.contains("lb")
          })
        }
      }
    }
  }

  test("a new checkpoint records evictBothInputsBySharedKey as false") {
    withJoinConf(2) {
      val (leftInput, rightInput, joined) = crossedKeyJoin()
      withTempDir { checkpoint =>
        testStream(joined)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          MultiAddData(leftInput, (5, 50))(rightInput, (80, 50)),
          CheckNewAnswer(),
          StopStream)
        assert(latestConf(checkpoint, sharedKeyConf) === Some("false"))
      }
    }
  }

  // The legacy mode with skipNullEqualityKeys false checks only the shared key la for NULLs, so it
  // stores a left row with a NULL lb. After a restart in the default mode, the left input is
  // evicted by lb, and the first eviction removes that row and emits it, as it can never match.
  for (version <- Seq(2, 4)) {
    test(s"a row that the legacy mode stored with a NULL moved key is evicted, V$version") {
      withJoinConf(version) {
        val (leftInput, rightInput, joined) = crossedKeyJoin()
        withTempDir { checkpoint =>
          withSQLConf(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> "false",
              SQLConf.STREAMING_JOIN_SKIP_NULL_EQUALITY_KEYS.key -> "false") {
            testStream(joined)(
              StartStream(checkpointLocation = checkpoint.getCanonicalPath),
              MultiAddData(leftInput, (100, -1))(rightInput, (80, 50)),
              CheckNewAnswer(),
              StopStream)
          }
          testStream(joined)(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            MultiAddData(leftInput, (200, 200))(rightInput, (200, 200)),
            CheckNewAnswer(Row(200, 200, 200, 200), Row(100, null, null, null)))
        }
      }
    }
  }

  // With skipNullEqualityKeys false, a NULL in a key that eviction reads is still skipped: the
  // left row's lb, by which a new checkpoint evicts the left input, is NULL, so the row is
  // emitted at once and not stored. Only the right row is stored.
  test("a row whose moved eviction key is NULL is skipped with skipNullEqualityKeys false") {
    withJoinConf(2) {
      withSQLConf(SQLConf.STREAMING_JOIN_SKIP_NULL_EQUALITY_KEYS.key -> "false") {
        val (leftInput, rightInput, joined) = crossedKeyJoin()
        testStream(joined)(
          MultiAddData(leftInput, (6, -1))(rightInput, (80, 50)),
          CheckNewAnswer(Row(6, null, null, null)),
          AssertOnQuery { q =>
            q.lastProgress.stateOperators.head.numRowsUpdated == 1
          })
      }
    }
  }

  // A row whose eviction key lb is NULL can never match, so it is not stored and is emitted at
  // once. Only the two rows with key 6 are stored.
  for (version <- Seq(2, 4)) {
    test(s"a row whose eviction key is NULL is emitted on arrival, V$version") {
      withJoinConf(version) {
        val (leftInput, rightInput, joined) = crossedKeyJoin()
        testStream(joined)(
          MultiAddData(leftInput, (5, -1), (6, 60))(rightInput, (6, 60)),
          CheckNewAnswer(Row(5, null, null, null), Row(6, 60, 6, 60)),
          AssertOnQuery { q =>
            q.lastProgress.stateOperators.head.numRowsUpdated == 2
          })
      }
    }
  }

  // A window aggregation on la after a join on la = ra AND lb = rb, or on la = ra only.
  private def countJoined(
      crossed: Boolean,
      conditionOverride: Option[(String, String)] = None)
      : (MemoryStream[(Int, Int)], DataFrame) = {
    val leftInput = MemoryStream[(Int, Int)]
    val rightInput = MemoryStream[(Int, Int)]
    val left = leftInput.toDF().toDF("a", "b")
      .select(timestamp_seconds($"a").as("la"), timestamp_seconds($"b").as("lb"))
      .withWatermark("la", "10 seconds")
    val right = rightInput.toDF().toDF("a", "b")
      .select(timestamp_seconds($"a").as("ra"), timestamp_seconds($"b").as("rb"))
      .withWatermark(if (crossed || conditionOverride.nonEmpty) "rb" else "ra", "10 seconds")
    val condition = conditionOverride.map(_._1)
      .getOrElse(if (crossed) "la = ra AND lb = rb" else "la = ra")
    val result = left.join(right, expr(condition))
      .groupBy(window($"la", "10 seconds")).count()
      .select($"window.start".cast("long"), $"count")
    (leftInput, result)
  }

  // The left input is evicted by lb, so its state keeps rows of any la.
  for (version <- Seq(2, 4)) {
    test(s"reject a window aggregation after a join with crossed watermarked keys, V$version") {
      withJoinConf(version) {
        val (leftInput, result) = countJoined(crossed = true)
        testStream(result)(
          AddData(leftInput, (1, 5)),
          ExpectFailure[AnalysisException]({ e =>
            checkError(e.asInstanceOf[AnalysisException],
              condition = "STREAM_STREAM_JOIN_OUTPUT_WATERMARK_NO_CUTOFF.EVICTED_BY_ANOTHER_KEY",
              sqlState = "0A000",
              parameters = Map("side" -> "left", "key" -> "\"lb\""))
          }, typeIsSuperClass = true))
      }
    }

    test(s"accept a window aggregation after a join on one watermarked key, V$version") {
      withJoinConf(version) {
        val (leftInput, result) = countJoined(crossed = false)
        testStream(result)(AddData(leftInput, (1, 5)), CheckNewAnswer())
      }
    }

    // The right key at the shared position is the right watermarked column, or that column
    // shifted forward, so the left input keeps the shared key and has a cutoff on la.
    Seq("lb = rb AND la = rb", "la = rb + INTERVAL 10 SECONDS AND lb = rb").foreach { cond =>
      test(s"accept a window aggregation after a join on `$cond`, V$version") {
        withJoinConf(version) {
          val (leftInput, result) = countJoined(crossed = true, Some((cond, "rb")))
          testStream(result)(AddData(leftInput, (1, 5)), CheckNewAnswer())
        }
      }
    }
  }
}
