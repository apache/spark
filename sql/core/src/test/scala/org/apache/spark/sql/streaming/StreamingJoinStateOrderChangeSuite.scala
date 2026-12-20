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
import java.nio.file.Files

import org.apache.spark.SparkUnsupportedOperationException
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.expressions.NamedExpression
import org.apache.spark.sql.catalyst.plans.logical.EventTimeWatermark
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinExec
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.Utils

/**
 * Restarts of a stream-stream join from a checkpoint after its watermark changed. State format
 * version 4 stores each row under the value of the column that orders its state, so a restart
 * that orders it by another column must fail; the other state formats read every stored row of
 * a key and evict by value, so they keep the batch answer.
 */
class StreamingJoinStateOrderChangeSuite extends StreamTest {
  import testImplicits._

  // (side, key, t1, t2, w): side 0 is the left input, side 1 the right one, times in seconds.
  private type Event = (Int, Int, Long, Long, Long)
  private def l(k: Int, t1: Long, t2: Long = 0, w: Long = 0): Event = (0, k, t1, t2, w)
  private def r(k: Int, t: Long, w: Long = 0): Event = (1, k, t, 0L, w)

  private def range(column: String, other: String): String =
    s"$column BETWEEN $other - INTERVAL 10 SECONDS AND $other + INTERVAL 10 SECONDS"

  /**
   * @param leftWatermark the column of the left input with the watermark in each run, if any
   * @param rightWatermark the same for the right input
   * @param run1 the micro-batches before the restart, which emit nothing
   * @param run2 the micro-batches after it
   * @param expected the batch answer of all events, which run 2 emits
   */
  private case class Scenario(
      name: String,
      condition: String,
      leftWatermark: (Option[String], Option[String]),
      rightWatermark: (Option[String], Option[String]),
      run1: Seq[Seq[Event]],
      run2: Seq[Seq[Event]],
      expected: Seq[Row],
      joinType: String = "inner")

  private def row(lk: Int, lt1: Long, lt2: Long, lw: Long, rk: Int, rt: Long, rw: Long): Row =
    Row(lk, lt1, lt2, lw, rk, rt, rw)

  private val movedToAnotherColumn = Scenario("moved to another column",
    s"lk = rk AND ${range("lt2", "rt")}",
    (Some("lt1"), Some("lt2")), (Some("rt"), Some("rt")),
    Seq(Seq(l(1, 100, 1100), r(9, 100))),
    Seq(Seq(r(1, 1100), l(2, 1200, 1200), r(2, 1200))),
    Seq(row(1, 100, 1100, 0, 1, 1100, 0), row(2, 1200, 1200, 0, 2, 1200, 0)))

  private val added = Scenario("added",
    s"lk = rk AND ${range("lt1", "rt")}",
    (None, Some("lt1")), (Some("rt"), Some("rt")),
    Seq(Seq(l(1, 100), r(9, 50))),
    Seq(Seq(r(1, 105), l(2, 200), r(2, 205))),
    Seq(row(1, 100, 0, 0, 1, 105, 0), row(2, 200, 0, 0, 2, 205, 0)))

  private val addedOuter = Scenario("added, left outer join",
    s"lk = rk AND ${range("lt1", "rt")}",
    (None, Some("lt1")), (Some("rt"), Some("rt")),
    Seq(Seq(l(1, 100), l(3, 100), r(9, 50))),
    Seq(Seq(r(1, 105), l(2, 200), r(2, 205)), Seq(l(9, 1000), r(9, 1000)),
      Seq(l(9, 1010), r(9, 1010))),
    Seq(row(1, 100, 0, 0, 1, 105, 0), row(2, 200, 0, 0, 2, 205, 0),
      Row(3, 100L, 0L, 0L, null, null, null), row(9, 1000, 0, 0, 9, 1000, 0),
      row(9, 1000, 0, 0, 9, 1010, 0), row(9, 1010, 0, 0, 9, 1000, 0),
      row(9, 1010, 0, 0, 9, 1010, 0)),
    joinType = "left_outer")

  private val removed = Scenario("removed",
    s"lk = rk AND ${range("lt1", "rt")}",
    (Some("lt1"), None), (Some("rt"), Some("rt")),
    Seq(Seq(l(1, 100), r(9, 50))),
    Seq(Seq(r(1, 105)), Seq(r(9, 1000)), Seq(r(9, 1010))),
    Seq(row(1, 100, 0, 0, 1, 105, 0)))

  private val movedIntoKeys = Scenario("moved into the join keys",
    "lk = rk AND lw = rw",
    (Some("lt1"), Some("lw")), (Some("rt"), Some("rw")),
    Seq(Seq(l(1, 100, w = 1100), r(9, 50, 50))),
    Seq(Seq(l(8, 600, w = 600), r(8, 600, 600)), Seq(r(7, 700, 700)), Seq(r(1, 105, 1100))),
    Seq(row(1, 100, 0, 1100, 1, 105, 1100), row(8, 600, 0, 600, 8, 600, 600)))

  private val movedOutOfKeys = Scenario("moved out of the join keys",
    s"lk = rk AND lw = rw AND ${range("lt1", "rt")}",
    (Some("lw"), Some("lt1")), (Some("rw"), Some("rt")),
    Seq(Seq(l(1, 1100, w = 100), r(9, 50, 50))),
    Seq(Seq(r(1, 1100, 100), l(2, 1200, w = 1200), r(2, 1200, 1200))),
    Seq(row(1, 1100, 0, 100, 1, 1100, 100), row(2, 1200, 0, 1200, 2, 1200, 1200)))

  private val movedOnTheRight = Scenario("moved to another column of the right input",
    s"lk = rk AND ${range("rw", "lt1")}",
    (Some("lt1"), Some("lt1")), (Some("rt"), Some("rw")),
    Seq(Seq(r(1, 100, 1100), l(9, 100))),
    Seq(Seq(l(1, 1100), l(2, 1200), r(2, 1200, 1200))),
    Seq(row(1, 1100, 0, 0, 1, 100, 1100), row(2, 1200, 0, 0, 2, 1200, 1200)))

  // The watermark on the left join key orders both inputs by that key. Without it, no input has
  // a watermarked key, the left input has no watermark, so neither input is evicted or probed by
  // a range, and each lookup reads every stored row of a key.
  private val removedFromKey = Scenario("removed from the left join key",
    "lk = rk AND lw = rw",
    (Some("lw"), None), (Some("rt"), Some("rt")),
    Seq(Seq(l(1, 100, w = 100), r(9, 50, 50))),
    Seq(Seq(r(1, 105, 100))),
    Seq(row(1, 100, 0, 100, 1, 105, 100)))

  // Without the left watermark, the right watermark on the key at rt orders both inputs by it.
  private val removedFromKeyToAnotherKey = Scenario(
    "removed from the left join key, with the right one on another join key",
    "lk = rk AND lw = rw AND lt1 = rt",
    (Some("lw"), None), (Some("rt"), Some("rt")),
    Seq(Seq(l(1, 100, w = 100), r(9, 50, 50))),
    Seq(Seq(r(1, 100, 100))),
    Seq(row(1, 100, 0, 100, 1, 100, 100)))

  private val movedIntoRightKey = Scenario("moved into the right join key",
    "lk = rk AND lw = rw",
    (Some("lt1"), Some("lt1")), (Some("rt"), Some("rw")),
    Seq(Seq(l(1, 100, w = 1100), r(9, 50, 50))),
    Seq(Seq(r(1, 105, 1100))),
    Seq(row(1, 100, 0, 1100, 1, 105, 1100)))

  private val removedOuter = Scenario("removed, left outer join",
    s"lk = rk AND ${range("lt1", "rt")}",
    (Some("lt1"), None), (Some("rt"), Some("rt")),
    Seq(Seq(l(1, 100), r(9, 50))), Seq(Seq(r(1, 105))), Seq(row(1, 100, 0, 0, 1, 105, 0)),
    joinType = "left_outer")

  private val removedRightOuter = Scenario("removed, right outer join",
    s"lk = rk AND ${range("rt", "lt1")}",
    (Some("lt1"), Some("lt1")), (Some("rt"), None),
    Seq(Seq(r(1, 100), l(9, 50))), Seq(Seq(l(1, 105))), Seq(row(1, 105, 0, 0, 1, 100, 0)),
    joinType = "right_outer")

  private def query(
      events: DataFrame,
      s: Scenario,
      leftWatermark: Option[String],
      rightWatermark: Option[String],
      leftDelay: String = "10 seconds",
      leftT1Name: String = "lt1",
      longLeftKey: Boolean = false): DataFrame = {
    var left = events.filter($"_1" === 0).select(
      (if (longLeftKey) $"_2".cast("long") else $"_2").as("lk"),
      timestamp_seconds($"_3").as(leftT1Name), timestamp_seconds($"_4").as("lt2"),
      timestamp_seconds($"_5").as("lw"))
    var right = events.filter($"_1" === 1).select($"_2".as("rk"),
      timestamp_seconds($"_3").as("rt"), timestamp_seconds($"_5").as("rw"))
    leftWatermark.foreach(c => left = left.withWatermark(c, leftDelay))
    rightWatermark.foreach(c => right = right.withWatermark(c, "10 seconds"))
    val condition = if (leftT1Name == "lt1") s.condition else {
      s.condition.replace("lt1", leftT1Name)
    }
    left.join(right, expr(condition), s.joinType).select($"lk",
      col(leftT1Name).cast("long").as("lt1"), $"lt2".cast("long"), $"lw".cast("long"), $"rk",
      $"rt".cast("long"), $"rw".cast("long"))
  }

  private def stateFormat(version: Int): Seq[(String, String)] =
    Seq(SQLConf.STREAMING_JOIN_STATE_FORMAT_VERSION.key -> version.toString,
      SQLConf.STATE_STORE_PROVIDER_CLASS.key -> classOf[RocksDBStateStoreProvider].getName,
      SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false")

  private def addAll(src: MemoryStream[Event], batches: Seq[Seq[Event]]): Seq[StreamAction] =
    batches.flatMap(batch => Seq(AddData(src, batch: _*), ProcessAllAvailable()))

  /** An order as the error names it: its kind, and the column or key and its position. */
  private case class Order(kind: String, by: Option[(String, Int)] = None)
  private def eventTime(name: String, position: Int): Order =
    Order("EVENT_TIME", Some((s"`$name`", position)))
  private def joinKey(name: String, position: Int): Order =
    Order("JOIN_KEY", Some((s"`$name`", position)))
  private val randomBuckets = Order("RANDOM_BUCKETS")

  private def expectOrderChange(side: String, checkpointOrder: Order, queryOrder: Order)
      : StreamAction =
    ExpectFailure[SparkUnsupportedOperationException] { e =>
      def params(prefix: String, order: Order): Map[String, String] = order.by.map {
        case (by, position) =>
          Map(s"${prefix}OrderBy" -> by, s"${prefix}OrderPosition" -> position.toString)
      }.getOrElse(Map.empty)
      checkError(
        e.asInstanceOf[SparkUnsupportedOperationException],
        condition = s"STREAM_STREAM_JOIN_STATE_ORDER_CHANGED.${checkpointOrder.kind}",
        parameters = Map("side" -> side, "queryOrderKind" -> queryOrder.kind) ++
          params("query", queryOrder) ++ params("checkpoint", checkpointOrder))
    }

  private val runsWithoutError: StreamAction = AssertOnQuery { q =>
    q.processAllAvailable()
    q.exception.isEmpty
  }

  /**
   * Runs `s.run1` with the first watermarks, which emits nothing, then restarts from the same
   * checkpoint with `run2Query` and runs `afterRestart`.
   */
  private def restart(
      s: Scenario,
      version: Int,
      afterRestart: MemoryStream[Event] => Seq[StreamAction],
      run2Query: (DataFrame, Scenario) => DataFrame = (events, s) =>
        query(events, s, s.leftWatermark._2, s.rightWatermark._2),
      beforeRestart: File => Unit = _ => (),
      run2Confs: Seq[(String, String)] = Nil): Unit = {
    withSQLConf(stateFormat(version): _*) {
      withTempDir { checkpoint =>
        val src = MemoryStream[Event]
        testStream(query(src.toDF(), s, s.leftWatermark._1, s.rightWatermark._1))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath) +:
            addAll(src, s.run1) :+ CheckAnswer() :+ StopStream: _*)
        beforeRestart(checkpoint)
        withSQLConf(run2Confs: _*) {
          testStream(run2Query(src.toDF(), s))(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath) +:
              afterRestart(src): _*)
        }
      }
    }
  }

  private def keepsTheBatchAnswer(s: Scenario): MemoryStream[Event] => Seq[StreamAction] =
    src => addAll(src, s.run2) :+ CheckAnswer(s.expected: _*)

  private def failsAtTheFirstBatch(s: Scenario, failure: StreamAction)
      : MemoryStream[Event] => Seq[StreamAction] =
    src => Seq(AddData(src, s.run2.head: _*), failure)

  private val scenarios = Seq(movedToAnotherColumn, added, addedOuter, removed, movedIntoKeys,
    movedOutOfKeys, movedOnTheRight, removedFromKey, removedFromKeyToAnotherKey,
    movedIntoRightKey, removedOuter, removedRightOuter)

  test("each scenario's expected rows are the batch answer") {
    scenarios.foreach { s =>
      val batch = query((s.run1 ++ s.run2).flatten.toDF(), s, None, None).collect()
      assert(batch.map(_.toString).sorted.toSeq === s.expected.map(_.toString).sorted, s.name)
    }
  }

  scenarios.foreach { s =>
    test(s"state format 2: a restart with the watermark ${s.name} keeps the batch answer") {
      restart(s, 2, keepsTheBatchAnswer(s))
    }
  }

  private val orderChanges = Seq(
    (movedToAnotherColumn, "left", eventTime("lt1", 2), eventTime("lt2", 3)),
    (added, "left", randomBuckets, eventTime("lt1", 2)),
    (addedOuter, "left", randomBuckets, eventTime("lt1", 2)),
    (movedIntoKeys, "left", eventTime("lt1", 2), joinKey("lw", 2)),
    (movedOutOfKeys, "left", joinKey("lw", 2), eventTime("lt1", 2)),
    (movedOnTheRight, "right", eventTime("rt", 2), eventTime("rw", 3)),
    (removedFromKeyToAnotherKey, "left", joinKey("lw", 2), joinKey("lt1", 3)),
    (movedIntoRightKey, "left", eventTime("lt1", 2), joinKey("lw", 2)))

  orderChanges.foreach { case (s, side, checkpointOrder, queryOrder) =>
    test(s"state format 4: a restart with the watermark ${s.name} fails") {
      restart(s, 4, failsAtTheFirstBatch(s, expectOrderChange(side, checkpointOrder, queryOrder)))
    }
  }

  // For a checkpoint written before the record, the check takes each input's order from the
  // watermarks of the columns in its state schema, which give the same orders here.
  orderChanges.foreach { case (s, side, checkpointOrder, queryOrder) =>
    test(s"state format 4: a restart with the watermark ${s.name} fails for a checkpoint " +
        "without a recorded order") {
      restart(s, 4, failsAtTheFirstBatch(s, expectOrderChange(side, checkpointOrder, queryOrder)),
        beforeRestart = removeRecordedOrders)
    }
  }

  // The query reads every stored row of a key, and the join emits no unmatched rows of the
  // input that lost its watermark, which is no longer evicted.
  Seq(removed, removedOuter, removedRightOuter).foreach { s =>
    test(s"state format 4: a restart with the watermark ${s.name} keeps the batch answer") {
      restart(s, 4, keepsTheBatchAnswer(s))
    }
  }

  // The run without the watermark records random buckets, so the restart that restores it is
  // compared with that run, whose rows are in random buckets, not under the restored order.
  test("state format 4: a restart that restores a removed watermark fails") {
    val s = removed
    withSQLConf(stateFormat(4): _*) {
      withTempDir { checkpoint =>
        val src = MemoryStream[Event]
        testStream(query(src.toDF(), s, Some("lt1"), Some("rt")))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath) +:
            addAll(src, s.run1) :+ CheckAnswer() :+ StopStream: _*)
        testStream(query(src.toDF(), s, None, Some("rt")))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(src, l(2, 200)),
          ProcessAllAvailable(),
          StopStream)
        testStream(query(src.toDF(), s, Some("lt1"), Some("rt")))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(src, r(2, 205)),
          expectOrderChange("left", randomBuckets, eventTime("lt1", 2)))
      }
    }
  }

  // The left input loses its watermark, and with it the right input loses the watermarked key
  // that ordered it. Neither input is then evicted or probed by a range, so the right input is
  // not read by its new order either. The same holds for an input whose unmatched rows the join
  // emits, which is then never evicted, as with state format 2.
  test("state format 4: a restart with the watermark removed from the left join key keeps " +
      "the batch answer") {
    restart(removedFromKey, 4, keepsTheBatchAnswer(removedFromKey))
  }

  test("state format 4: a restart of a left semi join with the left watermark removed keeps " +
      "the batch answer") {
    def leftSemi(events: DataFrame, leftWatermark: Option[String]): DataFrame = {
      var left = events.filter($"_1" === 0)
        .select($"_2".as("lk"), timestamp_seconds($"_3").as("lt1"))
      leftWatermark.foreach(c => left = left.withWatermark(c, "10 seconds"))
      val right = events.filter($"_1" === 1)
        .select($"_2".as("rk"), timestamp_seconds($"_3").as("rt"))
        .withWatermark("rt", "10 seconds")
      left.join(right, expr(s"lk = rk AND ${range("lt1", "rt")}"), "left_semi")
        .select($"lk", $"lt1".cast("long"))
    }
    withSQLConf(stateFormat(4): _*) {
      withTempDir { checkpoint =>
        val src = MemoryStream[Event]
        testStream(leftSemi(src.toDF(), Some("lt1")))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(src, l(1, 100), r(9, 50)),
          CheckNewAnswer(),
          StopStream)
        testStream(leftSemi(src.toDF(), None))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(src, r(1, 105)),
          CheckNewAnswer(Row(1, 100L)))
      }
    }
  }

  // A restart with the check off records its own order, so the next restart with the check on
  // is compared with that run and passes: turning the check off accepts the change, and any row
  // stored under the earlier order before it is read by the new order. Without the record, the
  // stored schema would still show the first run's watermark here.
  test("state format 4: a restart with the check on after one that moved the watermark with " +
      "the check off runs") {
    val s = movedToAnotherColumn
    withSQLConf(stateFormat(4): _*) {
      withTempDir { checkpoint =>
        val src = MemoryStream[Event]
        testStream(query(src.toDF(), s, Some("lt1"), Some("rt")))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath) +:
            addAll(src, s.run1) :+ CheckAnswer() :+ StopStream: _*)
        withSQLConf(SQLConf.STATE_SCHEMA_CHECK_ENABLED.key -> "false") {
          testStream(query(src.toDF(), s, Some("lt2"), Some("rt")))(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            AddData(src, l(5, 500, 500)),
            ProcessAllAvailable(),
            StopStream)
        }
        testStream(query(src.toDF(), s, Some("lt2"), Some("rt")))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(src, r(5, 500)),
          CheckNewAnswer(row(5, 500, 500, 0, 5, 500, 0)))
      }
    }
  }

  // The operator metadata, which records each run's order, moves with the checkpoint, unlike
  // the absolute paths of the state schema files that it lists.
  test("state format 4: the first restart after a checkpoint moved fails when it moves the " +
      "watermark") {
    val s = movedToAnotherColumn
    withSQLConf(stateFormat(4): _*) {
      withTempDir { dir =>
        val original = new File(dir, "original")
        val moved = new File(dir, "moved")
        val src = MemoryStream[Event]
        testStream(query(src.toDF(), s, Some("lt1"), Some("rt")))(
          StartStream(checkpointLocation = original.getCanonicalPath) +:
            addAll(src, s.run1) :+ CheckAnswer() :+ StopStream: _*)
        Utils.copyDirectory(original, moved)
        Utils.deleteRecursively(original)
        testStream(query(src.toDF(), s, Some("lt2"), Some("rt")))(
          StartStream(checkpointLocation = moved.getCanonicalPath),
          AddData(src, r(1, 1100)),
          expectOrderChange("left", eventTime("lt1", 2), eventTime("lt2", 3)))
      }
    }
  }

  // Batch 0 never committed, so the state is empty: the re-run is not checked, and it replaces
  // the record that the first attempt left. Later restarts are compared with the re-run.
  test("state format 4: a re-run of a first micro-batch that never committed takes the edited " +
      "watermark") {
    val s = movedToAnotherColumn
    withSQLConf(stateFormat(4): _*) {
      withTempDir { checkpoint =>
        val src = MemoryStream[Event]
        testStream(query(src.toDF(), s, Some("lt1"), Some("rt")))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath) +:
            addAll(src, s.run1) :+ CheckAnswer() :+ StopStream: _*)
        new File(checkpoint, "commits").listFiles().foreach(f => assert(f.delete()))
        testStream(query(src.toDF(), s, Some("lt2"), Some("rt")))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          ProcessAllAvailable(),
          StopStream)
        testStream(query(src.toDF(), s, Some("lt2"), Some("rt")))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(src, r(1, 1100)),
          CheckNewAnswer(row(1, 100, 1100, 0, 1, 1100, 0)),
          StopStream)
        // The rows are now stored under lt2, so going back to the first attempt's lt1 fails.
        testStream(query(src.toDF(), s, Some("lt1"), Some("rt")))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(src, r(2, 1200)),
          expectOrderChange("left", eventTime("lt2", 3), eventTime("lt1", 2)))
      }
    }
  }

  // The record of a run's first micro-batch is replaced at any batch, not only at batch 0. Run 2
  // records lt2 at batch 1 with the check off and its commit is removed, so run 3 re-runs batch
  // 1 with lt1 and the check on, against run 1's record, and replaces run 2's record. Run 4 is
  // then compared with lt1, under which the rows are stored.
  test("state format 4: a re-run of a later first micro-batch that never committed replaces " +
      "its record") {
    val s = movedToAnotherColumn
    withSQLConf(stateFormat(4): _*) {
      withTempDir { checkpoint =>
        val src = MemoryStream[Event]
        testStream(query(src.toDF(), s, Some("lt1"), Some("rt")))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath) +:
            addAll(src, s.run1) :+ CheckAnswer() :+ StopStream: _*)
        withSQLConf(SQLConf.STATE_SCHEMA_CHECK_ENABLED.key -> "false") {
          testStream(query(src.toDF(), s, Some("lt2"), Some("rt")))(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            AddData(src, l(5, 500, 500)),
            ProcessAllAvailable(),
            StopStream)
        }
        val commits = new File(checkpoint, "commits")
        Seq("1", ".1.crc").foreach(name => assert(new File(commits, name).delete(), name))
        testStream(query(src.toDF(), s, Some("lt1"), Some("rt")))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          ProcessAllAvailable(),
          AssertOnQuery(_.lastProgress.batchId == 1),
          StopStream)
        testStream(query(src.toDF(), s, Some("lt2"), Some("rt")))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(src, r(5, 500)),
          expectOrderChange("left", eventTime("lt1", 2), eventTime("lt2", 3)))
      }
    }
  }

  // After the checkpoint moved, the schema files that the records list no longer resolve, so the
  // first micro-batch of a run writes a new one, and its record lists it. A re-run of that batch,
  // which never committed, replaces the record, and the replacing record must still list that
  // file. Otherwise the next restart finds no schema file that it can read and runs unchecked,
  // although the join key type changed.
  test("state format 4: a re-run of a first micro-batch that never committed after the " +
      "checkpoint moved keeps the schema files of its record") {
    val s = movedToAnotherColumn
    withSQLConf(stateFormat(4): _*) {
      withTempDir { dir =>
        val original = new File(dir, "original")
        val moved = new File(dir, "moved")
        val src = MemoryStream[Event]
        def q(longKey: Boolean = false): DataFrame =
          query(src.toDF(), s, Some("lt1"), Some("rt"), longLeftKey = longKey)
        testStream(q())(
          StartStream(checkpointLocation = original.getCanonicalPath) +:
            addAll(src, s.run1) :+ CheckAnswer() :+ StopStream: _*)
        Utils.copyDirectory(original, moved)
        Utils.deleteRecursively(original)
        // The first batch after the move writes its record, and never commits.
        testStream(q())(
          StartStream(checkpointLocation = moved.getCanonicalPath),
          AddData(src, l(5, 500, 500)),
          ProcessAllAvailable(),
          StopStream)
        val commits = new File(moved, "commits")
        Seq("1", ".1.crc").foreach(name => assert(new File(commits, name).delete(), name))
        // The unchanged query re-runs the batch and replaces the record.
        testStream(q())(
          StartStream(checkpointLocation = moved.getCanonicalPath),
          ProcessAllAvailable(),
          AssertOnQuery(_.lastProgress.batchId == 1),
          StopStream)
        // A change of the join key type is still found.
        val e = intercept[Throwable] {
          testStream(q(longKey = true))(
            StartStream(checkpointLocation = moved.getCanonicalPath),
            AddData(src, r(1, 1100)),
            ProcessAllAvailable(),
            StopStream)
        }
        val causes = Iterator.iterate(e)(_.getCause).takeWhile(_ != null).toSeq
        assert(causes.exists {
          case s: SparkUnsupportedOperationException =>
            s.getCondition == "STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE"
          case _ => false
        }, causes.toString)
      }
    }
  }

  test("state format 4: an unchanged restart keeps the batch answer") {
    restart(movedToAnotherColumn, 4, keepsTheBatchAnswer(movedToAnotherColumn),
      run2Query = (events, s) => query(events, s, Some("lt1"), Some("rt")))
  }

  test("state format 4: a restart with another watermark delay keeps the batch answer") {
    restart(movedToAnotherColumn, 4, keepsTheBatchAnswer(movedToAnotherColumn),
      run2Query = (events, s) =>
        query(events, s, Some("lt1"), Some("rt"), leftDelay = "20 seconds"))
  }

  test("state format 4: a restart that renames the watermarked column keeps the batch answer") {
    restart(movedToAnotherColumn, 4, keepsTheBatchAnswer(movedToAnotherColumn),
      run2Query = (events, s) =>
        query(events, s, Some("eventTime"), Some("rt"), leftT1Name = "eventTime"))
  }

  // Each join key refers to the column as it was before withWatermark, so the key carries no
  // watermark and state format 4 orders each input by its event time, although that column is a
  // key. The rule over the columns' watermarks would order them by the key, so the check cannot
  // tell how the checkpoint's query wrote its keys, and does not decide.
  test("state format 4: a restart of a join on key references taken before the watermark") {
    def keyRefsBeforeWatermark(events: DataFrame): DataFrame = {
      val left0 = events.filter($"_1" === 0)
        .select($"_2".as("lk"), timestamp_seconds($"_5").as("lw"))
      val right0 = events.filter($"_1" === 1)
        .select($"_2".as("rk"), timestamp_seconds($"_5").as("rw"))
      val left = left0.withWatermark("lw", "10 seconds")
      val right = right0.withWatermark("rw", "10 seconds")
      left.join(right, left0("lk") === right0("rk") && left0("lw") === right0("rw"))
        .select($"lk", $"lw".cast("long"), $"rk", $"rw".cast("long"))
    }
    withSQLConf(stateFormat(4): _*) {
      withTempDir { checkpoint =>
        val src = MemoryStream[Event]
        testStream(keyRefsBeforeWatermark(src.toDF()))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(src, l(1, 0, w = 100), r(9, 0, 100)),
          CheckNewAnswer(),
          AssertOnQuery { q =>
            val join = q.lastExecution.executedPlan.collect {
              case j: StreamingSymmetricHashJoinExec => j
            }.head
            // No join key carries the watermark, as findJoinKeyOrdinalForWatermark reads it.
            !(join.leftKeys ++ join.rightKeys).exists {
              case k: NamedExpression => k.metadata.contains(EventTimeWatermark.delayKey)
              case _ => false
            }
          },
          StopStream)
        // As a checkpoint written before the record: only the stored schema can tell its order.
        removeRecordedOrders(checkpoint)
        testStream(keyRefsBeforeWatermark(src.toDF()))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(src, r(1, 0, 100)),
          CheckNewAnswer(Row(1, 100L, 1, 100L)))
      }
    }
  }

  // Removes the recorded orders from the operator metadata, as in a checkpoint written before
  // they were recorded.
  private def removeRecordedOrders(checkpoint: File): Unit = {
    new File(checkpoint, "state/0/_metadata/v2").listFiles().foreach { file =>
      if (file.getName.endsWith(".crc")) {
        assert(file.delete())
      } else {
        val content = Files.readString(file.toPath)
        val updated = content.replaceAll(
          ",\\\\\"leftStateOrder\\\\\":\\{[^}]*\\},\\\\\"rightStateOrder\\\\\":\\{[^}]*\\}", "")
        assert(content.contains("leftStateOrder") && !updated.contains("StateOrder"))
        Files.writeString(file.toPath, updated)
      }
    }
  }

  test("state format 4: a checkpoint without a recorded order whose state schema file is " +
      "missing is not checked") {
    restart(movedToAnotherColumn, 4, src => Seq(AddData(src, movedToAnotherColumn.run2.head: _*),
      runsWithoutError),
      beforeRestart = checkpoint => {
        removeRecordedOrders(checkpoint)
        val schemaDir = new File(checkpoint, "state/0/_stateSchema/default")
        schemaDir.listFiles().foreach(f => assert(f.delete()))
      })
  }

  test("state format 4: the check does not run with the state schema check off") {
    restart(movedToAnotherColumn, 4, src => Seq(AddData(src, movedToAnotherColumn.run2.head: _*),
      runsWithoutError),
      run2Confs = Seq(SQLConf.STATE_SCHEMA_CHECK_ENABLED.key -> "false"))
  }

  // The checkpoint was written by Spark 4.3.0 with state format version 4, two shuffle
  // partitions and no-data micro-batches off, by the query of `fixtureQuery` with the watermark
  // on lt1, from MemoryStream events. It ran one micro-batch, with the left row (1, 100 s,
  // 1100 s) and the right row (9, 100 s), which emit nothing.
  private def fixtureQuery(events: DataFrame, leftWatermark: String): DataFrame = {
    val left = events.filter($"_1" === 0)
      .select($"_2".as("lk"), timestamp_seconds($"_3").as("lt1"),
        timestamp_seconds($"_4").as("lt2"))
      .withWatermark(leftWatermark, "10 seconds")
    val right = events.filter($"_1" === 1)
      .select($"_2".as("rk"), timestamp_seconds($"_3").as("rt"))
      .withWatermark("rt", "10 seconds")
    left.join(right, expr(s"lk = rk AND ${range("lt2", "rt")}"))
      .select($"lk", $"lt1".cast("long"), $"lt2".cast("long"), $"rk", $"rt".cast("long"))
  }

  private def restartFromSpark430(leftWatermark: String, actions: MemoryStream[Event] =>
      Seq[StreamAction]): Unit = {
    withSQLConf(SQLConf.STATE_STORE_PROVIDER_CLASS.key ->
        classOf[RocksDBStateStoreProvider].getName) {
      val resource = getClass.getResource(
        "/structured-streaming/checkpoint-version-4.3.0-streaming-join-v4/").toURI
      val checkpoint = Utils.createTempDir().getCanonicalFile
      // Copy the checkpoint so that the test does not change the resource, and point its
      // operator metadata at the copy's schema file, as for a checkpoint read where it was
      // written. It records no order, so the check reads that file.
      Utils.copyDirectory(new File(resource), checkpoint)
      new File(checkpoint, "state/0/_metadata/v2").listFiles().foreach { file =>
        if (file.getName.endsWith(".crc")) {
          assert(file.delete())
        } else {
          Files.writeString(file.toPath, Files.readString(file.toPath).replace(
            "file:/tmp/checkpoint-version-4.3.0-streaming-join-v4", checkpoint.toURI.toString
              .stripSuffix("/")))
        }
      }
      val src = MemoryStream[Event]
      // The checkpoint committed this micro-batch, so the restart starts after it.
      src.addData(l(1, 100, 1100), r(9, 100))
      testStream(fixtureQuery(src.toDF(), leftWatermark))(
        StartStream(checkpointLocation = checkpoint.getAbsolutePath) +: actions(src): _*)
    }
  }

  test("a state format 4 checkpoint of Spark 4.3.0 restarts with the same watermark") {
    restartFromSpark430("lt1", src => Seq(
      AddData(src, r(1, 1100)),
      CheckNewAnswer(Row(1, 100L, 1100L, 1, 1100L))))
  }

  test("a state format 4 checkpoint of Spark 4.3.0 fails to restart with the watermark moved") {
    restartFromSpark430("lt2", src => Seq(
      AddData(src, r(1, 1100)),
      expectOrderChange("left", eventTime("lt1", 2), eventTime("lt2", 3))))
  }
}
