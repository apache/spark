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

import java.util.concurrent.ConcurrentLinkedQueue

import scala.jdk.CollectionConverters._

import org.apache.spark.TaskContext
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.execution.joins.SortMergeJoinExec
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.Utils

/**
 * Tests that a stateful operator commits its state in every micro-batch when the operator above
 * it does not read all of its output. A sort-merge join with a static left side does not read its
 * right side in a shuffle partition in which the static side has no rows, and a broadcast or
 * shuffled hash join with an empty build side does not read its streamed side.
 */
class StatefulOperatorUnreadOutputSuite extends StreamTest {
  import testImplicits._

  // The static table has one key, so with 5 shuffle partitions at most one partition of the static
  // side has rows. The broadcast threshold is off so that the join is a sort-merge join.
  private def withSortMergeJoin(f: => Unit): Unit = {
    withSQLConf(
        SQLConf.SHUFFLE_PARTITIONS.key -> "5",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
      f
    }
  }

  private def static: DataFrame = Seq((1, 100L)).toDF("sk", "sv")

  test("SPARK-63433: streaming aggregation below the right side of a sort-merge join") {
    withSortMergeJoin {
      val a = MemoryStream[(Int, Long)]
      val df = static.join(a.toDF().toDF("k", "v").groupBy("k").count(), $"sk" === $"k")
      testStream(df, OutputMode.Update)(
        AddData(a, (1, 1L)),
        CheckNewAnswer((1, 100L, 1, 1L)),
        assertJoinIsSortMerge,
        AddData(a, (1, 2L)),
        CheckNewAnswer((1, 100L, 1, 2L)),
        AddData(a, (1, 3L)),
        CheckNewAnswer((1, 100L, 1, 3L)))
    }
  }

  test("SPARK-63433: streaming deduplication below the right side of a sort-merge join") {
    withSortMergeJoin {
      val a = MemoryStream[(Int, Long)]
      val df = static.join(a.toDF().toDF("k", "v").dropDuplicates("k"), $"sk" === $"k")
      testStream(df)(
        AddData(a, (1, 1L)),
        CheckNewAnswer((1, 100L, 1, 1L)),
        assertJoinIsSortMerge,
        AddData(a, (1, 2L)),
        CheckNewAnswer(),
        AddData(a, (1, 3L)),
        CheckNewAnswer())
    }
  }

  test("SPARK-63433: stream-stream join below the right side of a sort-merge join") {
    withSortMergeJoin {
      val a = MemoryStream[(Int, Long)]
      val b = MemoryStream[(Int, Long)]
      val streamJoin = a.toDF().toDF("k", "v").join(b.toDF().toDF("k2", "v2"), $"k" === $"k2")
        .select($"k", $"v", $"v2")
      val df = static.join(streamJoin, $"sk" === $"k")
      testStream(df)(
        AddData(a, (1, 1L)),
        AddData(b, (1, 10L)),
        CheckNewAnswer((1, 100L, 1, 1L, 10L)),
        assertJoinIsSortMerge,
        AddData(a, (1, 2L)),
        CheckNewAnswer((1, 100L, 1, 2L, 10L)),
        AddData(a, (1, 3L)),
        CheckNewAnswer((1, 100L, 1, 3L, 10L)))
    }
  }

  test("SPARK-63433: flatMapGroupsWithState below the right side of a sort-merge join") {
    withSortMergeJoin {
      val a = MemoryStream[(Int, Long)]
      val stateful = a.toDF().toDF("k", "v").as[(Int, Long)].groupByKey(_._1)
        .flatMapGroupsWithState(OutputMode.Update, GroupStateTimeout.NoTimeout) {
          (k: Int, rows: Iterator[(Int, Long)], state: GroupState[Int]) =>
            val count = state.getOption.getOrElse(0) + rows.size
            state.update(count)
            Iterator((k, count))
        }.toDF("k", "count")
      val df = static.join(stateful, $"sk" === $"k")
      testStream(df, OutputMode.Update)(
        AddData(a, (1, 1L)),
        CheckNewAnswer((1, 100L, 1, 1)),
        assertJoinIsSortMerge,
        AddData(a, (1, 2L)),
        CheckNewAnswer((1, 100L, 1, 2)),
        AddData(a, (1, 3L)),
        CheckNewAnswer((1, 100L, 1, 3)))
    }
  }

  test("SPARK-63433: a static side on the right of the join is not affected") {
    withSortMergeJoin {
      val a = MemoryStream[(Int, Long)]
      val df = a.toDF().toDF("k", "v").dropDuplicates("k").join(static, $"k" === $"sk")
      testStream(df)(
        AddData(a, (1, 1L)),
        CheckNewAnswer((1, 1L, 1, 100L)),
        AddData(a, (1, 2L)),
        CheckNewAnswer())
    }
  }

  // Runs the query with foreachBatch, adds the data of each element of `batches` in its own
  // micro-batch and returns the rows that `batchAction` returns for each micro-batch.
  private def runBatches(
      df: DataFrame,
      mode: OutputMode,
      batches: Seq[() => Unit])(batchAction: DataFrame => Seq[Row]): Seq[Seq[Row]] = {
    val dir = Utils.createTempDir()
    val out = new ConcurrentLinkedQueue[(Long, Seq[Row])]()
    val query = df.writeStream.outputMode(mode)
      .option("checkpointLocation", dir.getCanonicalPath)
      .foreachBatch { (batch: DataFrame, id: Long) =>
        out.add((id, batchAction(batch)))
        ()
      }.start()
    try {
      batches.foreach { addData =>
        addData()
        query.processAllAvailable()
      }
    } finally {
      query.stop()
    }
    out.asScala.toSeq.sortBy(_._1).map(_._2.sortBy(_.toString))
  }

  test("SPARK-63433: a broadcast hash join with an empty static side does not lose the state") {
    withSQLConf(
        SQLConf.SHUFFLE_PARTITIONS.key -> "5",
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false") {
      val a = MemoryStream[(Int, Long)]
      val emptyStatic = spark.range(10).filter($"id" > 100).select($"id".cast("int") as "sk")
      val df = a.toDF().toDF("k", "v").dropDuplicates("k")
        .join(broadcast(emptyStatic), $"k" === $"sk")
      val res = runBatches(df, OutputMode.Append, Seq(
        () => a.addData((1, 1L)),
        () => a.addData((2, 2L)),
        () => a.addData((3, 3L))))(_.collect().toSeq)
      assert(res.size == 3 && res.flatten.isEmpty)
    }
  }

  test("SPARK-63433: a shuffled hash join with the static build side does not lose the state") {
    withSQLConf(
        SQLConf.SHUFFLE_PARTITIONS.key -> "5",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false") {
      val a = MemoryStream[(Int, Long)]
      val df = Seq(1).toDF("sk").hint("shuffle_hash")
        .join(a.toDF().toDF("k", "v").dropDuplicates("k"), $"sk" === $"k")
      val res = runBatches(df, OutputMode.Append, Seq(
        () => a.addData((1, 1L), (2, 2L), (3, 3L)),
        () => a.addData((4, 4L), (5, 5L)),
        () => a.addData((6, 6L))))(_.collect().toSeq)
      assert(res.flatten.map(_.getInt(0)) == Seq(1))
    }
  }

  test("SPARK-63433: a stream-stream left outer join under a sort-merge join gives the " +
      "answer of a broadcast join") {
    def run(broadcastJoin: Boolean): Seq[Row] = {
      withSQLConf(
          SQLConf.SHUFFLE_PARTITIONS.key -> "5",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> (if (broadcastJoin) "10485760" else "-1")) {
        val a = MemoryStream[(Int, Long)]
        val b = MemoryStream[(Int, Long)]
        val left = a.toDF().toDF("k", "t").select($"k", timestamp_seconds($"t") as "lt")
          .withWatermark("lt", "10 seconds")
        val right = b.toDF().toDF("k2", "t2").select($"k2", timestamp_seconds($"t2") as "rt")
          .withWatermark("rt", "10 seconds")
        val streamJoin = left.join(right,
          expr("k = k2 AND rt BETWEEN lt - interval 5 seconds AND lt + interval 5 seconds"),
          "left_outer").select($"k", $"lt", $"rt")
        val df = Seq(1, 3).toDF("sk").join(streamJoin, $"sk" === $"k")
        runBatches(df, OutputMode.Append, Seq(
          () => { a.addData((1 to 10).map(k => (k, 1L)): _*); b.addData((1, 2L)) },
          () => { a.addData((11, 100L)); b.addData((11, 100L)) },
          () => { a.addData((12, 200L)); b.addData((12, 200L)) }))(_.collect().toSeq).flatten
      }
    }
    val sortMerge = run(broadcastJoin = false)
    assert(sortMerge.nonEmpty)
    assert(sortMerge.sortBy(_.toString) == run(broadcastJoin = true).sortBy(_.toString))
  }

  test("SPARK-63433: foreachBatch with a partial action then a full action on a codegen " +
      "aggregate in the same stage") {
    // The hash aggregate creates its map when its first row is read, so its listener that frees
    // the map is registered after the listeners of the operators above it. A partial action
    // leaves the output of the deduplication unread, and the remaining output must be read
    // before that listener frees the map.
    val n = 2000
    withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
      val input = MemoryStream[(Int, Long)]
      val agg = input.toDF().toDF("k", "t")
        .select($"k", timestamp_seconds($"t") as "ts")
        .withWatermark("ts", "0 seconds")
        .groupBy(window($"ts", "10 seconds"), $"k").count()
      val df = agg.dropDuplicates("window", "k")
      val res = runBatches(df, OutputMode.Append, Seq(
        () => input.addData((1 to n).map(k => (k, 1L)): _*),
        () => input.addData((1, 100L)))) { batch =>
        assert(batch.take(1).length <= 1)
        batch.collect().toSeq
      }
      // The watermark of the second micro-batch closes the windows, which outputs all rows.
      val rows = res.flatten
      assert(rows.size == n)
      assert(rows.map(_.getAs[Int]("k")).sorted == (1 to n))
      assert(rows.forall(_.getAs[Long]("count") == 1L))
    }
  }

  test("SPARK-63433: foreachBatch with a partial action then a full action commits the " +
      "state once more") {
    withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
      val input = MemoryStream[Int]
      val df = input.toDS().dropDuplicates().map(x => (x, x)).toDF("a", "b")
      val res = runBatches(df, OutputMode.Append, Seq(
        () => input.addData(1 to 200), () => input.addData(1 to 200))) { batch =>
        batch.take(1)
        batch.collect().toSeq
      }
      assert(res.size == 2 && res.head.size == 200 && res(1).isEmpty)
    }
  }

  test("SPARK-63433: the upstream operators run before the task is marked as completed") {
    // The remaining output is read by a task pre-completion listener, while the task is not
    // completed. The upstream code can check it, as the Python input of a stateful Python
    // operator does.
    withSortMergeJoin {
      val guard = udf { (v: Long) =>
        if (TaskContext.get().isCompleted()) {
          throw new IllegalStateException("The upstream ran after the task completed")
        }
        v
      }
      val a = MemoryStream[(Int, Long)]
      val stateful = a.toDF().toDF("k", "v").repartition($"k")
        .select($"k", guard($"v") as "v").dropDuplicates("k")
      val df = static.join(stateful, $"sk" === $"k")
      val res = runBatches(df, OutputMode.Append, Seq(
        () => a.addData((1, 1L), (2, 2L), (3, 3L)),
        () => a.addData((4, 4L)),
        () => a.addData((5, 5L))))(_.collect().toSeq)
      assert(res.flatten.size == 1)
    }
  }

  test("SPARK-63433: an error that only the remaining output has fails the micro-batch with " +
      "that error") {
    withSortMergeJoin {
      val boom = udf { (v: Long) =>
        if (v < 0) throw new IllegalStateException(s"UDF failure for $v")
        v
      }
      val a = MemoryStream[(Int, Long)]
      val stateful = a.toDF().toDF("k", "v").repartition($"k")
        .select($"k", boom($"v") as "v").dropDuplicates("k")
      val df = static.join(stateful, $"sk" === $"k")
      // Keys whose shuffle partition has no static row, so that only the remaining output
      // reads them.
      val partitions = (1 to 20).toDF("k").select($"k", pmod(hash($"k"), lit(5)) as "p")
        .collect().map(r => r.getInt(0) -> r.getInt(1)).toMap
      val bad = (2 to 20).filter(k => partitions(k) != partitions(1))
      assert(bad.nonEmpty)
      val e = intercept[Exception] {
        runBatches(df, OutputMode.Append, Seq(
          () => a.addData(((1, 1L)) +: bad.map(k => (k, -k.toLong)): _*)))(_.collect().toSeq)
      }
      assert(Utils.exceptionString(e).contains("UDF failure"), Utils.exceptionString(e))
    }
  }

  private def failWithoutFix(commitValidation: Boolean): Exception = {
    var failure: Option[Exception] = None
    withSortMergeJoin {
      withSQLConf(
          SQLConf.STREAMING_STATEFUL_OPERATOR_READ_REMAINING_OUTPUT.key -> "false",
          SQLConf.STATE_STORE_COMMIT_VALIDATION_ENABLED.key -> commitValidation.toString) {
        val a = MemoryStream[(Int, Long)]
        val df = static.join(a.toDF().toDF("k", "v").dropDuplicates("k"), $"sk" === $"k")
        failure = Some(intercept[Exception] {
          runBatches(df, OutputMode.Append, Seq(
            () => a.addData((1, 1L)), () => a.addData((1, 2L))))(_.collect().toSeq)
        })
      }
    }
    failure.get
  }

  test("SPARK-63433: with the setting off, the commit validation rejects the micro-batch") {
    val message = Utils.exceptionString(failWithoutFix(commitValidation = true))
    assert(message.contains("STATE_STORE_COMMIT_VALIDATION_FAILED"), message)
    assert(!message.contains("CANNOT_READ_DELTA_FILE_NOT_EXISTS"), message)
  }

  test("SPARK-63433: with the setting off and no commit validation, the next micro-batch " +
      "fails to read the delta file") {
    val message = Utils.exceptionString(failWithoutFix(commitValidation = false))
    assert(message.contains("CANNOT_READ_DELTA_FILE_NOT_EXISTS"), message)
    assert(!message.contains("STATE_STORE_COMMIT_VALIDATION_FAILED"), message)
  }

  test("SPARK-63433: a foreachBatch that only reads part of the batch commits the state of " +
      "the partitions that it reads, so the commit validation does not reject it") {
    // With one shuffle partition, the partial action runs the only partition. Without the fix
    // the commit validation rejects a foreachBatch that does not read all the rows; with it the
    // partition commits its state. With more partitions that the action does not run, the
    // commit validation still rejects the micro-batch.
    def run(readRemainingOutput: Boolean): Seq[Seq[Row]] = {
      withSQLConf(
          SQLConf.SHUFFLE_PARTITIONS.key -> "1",
          SQLConf.STATE_STORE_COMMIT_VALIDATION_ENABLED.key -> "true",
          SQLConf.STREAMING_STATEFUL_OPERATOR_READ_REMAINING_OUTPUT.key ->
            readRemainingOutput.toString) {
        val input = MemoryStream[Int]
        val df = input.toDS().dropDuplicates().toDF("a")
        runBatches(df, OutputMode.Append, Seq(
          () => input.addData(1 to 10), () => input.addData(1 to 10)))(_.take(1).toSeq)
      }
    }
    val res = run(readRemainingOutput = true)
    // The second micro-batch has no new key, because the first one committed its state.
    assert(res.size == 2 && res.head.size == 1 && res(1).isEmpty)
    val e = intercept[Exception](run(readRemainingOutput = false))
    assert(Utils.exceptionString(e).contains("STATE_STORE_COMMIT_VALIDATION_FAILED"))
  }

  private def assertJoinIsSortMerge: AssertOnQuery = Execute("assert a sort-merge join") { q =>
    val joins = q.lastExecution.executedPlan.collect {
      case j: SortMergeJoinExec => j
    }
    assert(joins.size == 1, q.lastExecution.executedPlan.toString)
  }
}
