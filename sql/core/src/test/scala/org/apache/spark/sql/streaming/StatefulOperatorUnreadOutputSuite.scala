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

import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch}

import scala.jdk.CollectionConverters._

import org.apache.spark.TaskContext
import org.apache.spark.api.python.PipelinedWriterTestHelper
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.execution.{LocalTableScanExec, SparkPlan}
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.execution.joins.{BroadcastHashJoinExec, BroadcastNestedLoopJoinExec, SortMergeJoinExec}
import org.apache.spark.sql.execution.streaming.operators.stateful.transformwithstate.TransformWithStateExec
import org.apache.spark.sql.execution.streaming.runtime.{MemoryStream, StreamingQueryWrapper}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.Utils

/**
 * Tests that a stateful operator commits its state in every micro-batch when the join above it
 * does not read all of its output. A sort-merge join with a static left side does not read its
 * right side in a shuffle partition in which the static side has no rows, and a broadcast or
 * shuffled hash join with an empty build side does not read its streamed side. The join then
 * reads the rest of its inputs, as the streaming local limit does.
 *
 * Only the sort-merge cases with generated code, and the hash and nested-loop cases with the
 * interpreted join, fail without the change. The others check that the answers stay as they
 * were. The interpreted sort-merge join, for example, reads one row of each input when it
 * starts, and the sort below the join, which a stateful operator needs, reads the whole output
 * of that operator.
 */
class StatefulOperatorUnreadOutputSuite extends StreamTest {
  import testImplicits._

  // The static table has one key, so with 5 shuffle partitions at most one partition of the static
  // side has rows. The broadcast threshold is off so that the join is a sort-merge join.
  private def withSortMergeJoin(codegen: Boolean)(f: => Unit): Unit = {
    withSQLConf(
        SQLConf.SHUFFLE_PARTITIONS.key -> "5",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString,
        SQLConf.STATE_STORE_COMMIT_VALIDATION_ENABLED.key -> "true",
        SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
      f
    }
  }

  private def static: DataFrame = Seq((1, 100L)).toDF("sk", "sv")

  private def dedup(ms: MemoryStream[(Int, Long)]): DataFrame =
    ms.toDF().toDF("k", "v").dropDuplicates("k")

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

  for (codegen <- Seq(true, false)) {
    val suffix = s"(codegen $codegen)"

    test(s"SPARK-63433: streaming aggregation below the right side of a sort-merge join " +
        suffix) {
      withSortMergeJoin(codegen) {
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

    test(s"SPARK-63433: streaming deduplication below the right side of a sort-merge join " +
        suffix) {
      withSortMergeJoin(codegen) {
        val a = MemoryStream[(Int, Long)]
        val df = static.join(dedup(a), $"sk" === $"k")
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

    test(s"SPARK-63433: stream-stream join below the right side of a sort-merge join " +
        suffix) {
      withSortMergeJoin(codegen) {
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

    // A compatibility test: the exchange that flatMapGroupsWithState needs below it puts the
    // operator and the join in different stages, so the join does not read it, with or without
    // the rest of its input.
    test(s"SPARK-63433: flatMapGroupsWithState below the right side of a sort-merge join " +
        suffix + " keeps its rows") {
      withSortMergeJoin(codegen) {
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

    test(s"SPARK-63433: a session window below the right side of a sort-merge join $suffix") {
      withSortMergeJoin(codegen) {
        val a = MemoryStream[(Int, Long)]
        val sessions = a.toDF().toDF("k", "t")
          .select($"k", timestamp_seconds($"t") as "ts")
          .withWatermark("ts", "10 seconds")
          .groupBy($"k", session_window($"ts", "5 seconds")).count()
          .select($"k", $"count")
        val df = static.join(sessions, $"sk" === $"k")
        // The sessions of the first micro-batch close in the third one, when the watermark has
        // passed their end. The state of the sessions of every partition must be there by then.
        val res = runBatches(df, OutputMode.Append, Seq(
          () => a.addData((1, 1L), (2, 1L), (3, 1L), (4, 1L), (5, 1L)),
          () => a.addData((6, 100L)),
          () => a.addData((7, 200L))))(_.collect().toSeq)
        assert(res.flatten.map(_.getInt(2)) == Seq(1), res.toString)
      }
    }

    test(s"SPARK-63433: a static join below the stateful operator under a sort-merge join " +
        suffix) {
      // The sort-merge join above a stateful deduplication that reads a sort-merge join of its
      // own: the first join stops without reading its right side, and the second one frees
      // the sorters of the operators below it, which the deduplication reads.
      withSortMergeJoin(codegen) {
        val a = MemoryStream[(Int, Long)]
        val dim = (1 to 10).map(i => (i, s"d$i")).toDF("dk", "dv")
        val inner = a.toDF().toDF("k", "v").join(dim, $"k" === $"dk").dropDuplicates("k")
        val df = static.join(inner, $"sk" === $"k")
        val res = runBatches(df, OutputMode.Append, Seq(
          () => a.addData((1 to 10).map(i => (i, i.toLong)): _*),
          () => a.addData((1 to 10).map(i => (i, i.toLong)): _*),
          () => a.addData((1 to 10).map(i => (i, i.toLong)): _*)))(_.collect().toSeq)
        // Key 1 is the only one in the static table, and it is deduplicated by the first one.
        assert(res.map(_.size) == Seq(1, 0, 0), res.toString)
      }
    }

    test(s"SPARK-63433: a union of deduplications below the right side of a sort-merge join " +
        suffix) {
      withSortMergeJoin(codegen) {
        val a = MemoryStream[(Int, Long)]
        val b = MemoryStream[(Int, Long)]
        val df = static.join(dedup(a).union(dedup(b)), $"sk" === $"k")
        val res = runBatches(df, OutputMode.Append, Seq(
          () => { a.addData((1, 1L), (2, 2L), (3, 3L)); b.addData((4, 4L), (5, 5L)) },
          () => { a.addData((1, 1L), (2, 2L), (3, 3L)); b.addData((4, 4L), (5, 5L)) },
          () => b.addData((1, 6L))))(_.collect().toSeq)
        // Every key is deduplicated per input by the micro-batch that first has it, so only the
        // new key 1 of the second input gives a row after the first one. The data of the first
        // elements can fall into two micro-batches, so the rows are compared across them.
        assert(res.flatten.map(_.getLong(3)) == Seq(1L, 6L), res.toString)
      }
    }
  }

  test("SPARK-63433: a static side on the right of the join is not affected") {
    withSortMergeJoin(codegen = true) {
      val a = MemoryStream[(Int, Long)]
      val df = dedup(a).join(static, $"k" === $"sk")
      testStream(df)(
        AddData(a, (1, 1L)),
        CheckNewAnswer((1, 1L, 1, 100L)),
        AddData(a, (1, 2L)),
        CheckNewAnswer())
    }
  }

  for (codegen <- Seq(true, false)) {
    test(s"SPARK-63433: a broadcast hash join with an empty static side does not lose the " +
        s"state (codegen $codegen)") {
      withSQLConf(
          SQLConf.SHUFFLE_PARTITIONS.key -> "5",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString) {
        val a = MemoryStream[(Int, Long)]
        val emptyStatic = spark.range(10).filter($"id" > 100).select($"id".cast("int") as "sk")
        val df = dedup(a).join(broadcast(emptyStatic), $"k" === $"sk")
        val res = runBatches(df, OutputMode.Append, Seq(
          () => a.addData((1, 1L)),
          () => a.addData((2, 2L)),
          () => a.addData((3, 3L))))(_.collect().toSeq)
        assert(res.size == 3 && res.flatten.isEmpty)
      }
    }

    test(s"SPARK-63433: a broadcast left semi join with an empty static side does not lose " +
        s"the state (codegen $codegen)") {
      withSQLConf(
          SQLConf.SHUFFLE_PARTITIONS.key -> "5",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString) {
        val a = MemoryStream[(Int, Long)]
        val emptyStatic = spark.range(10).filter($"id" > 100).select($"id".cast("int") as "sk")
        val df = dedup(a).join(broadcast(emptyStatic), $"k" === $"sk", "left_semi")
        val res = runBatches(df, OutputMode.Append, Seq(
          () => a.addData((1, 1L)),
          () => a.addData((2, 2L))))(_.collect().toSeq)
        assert(res.size == 2 && res.flatten.isEmpty)
      }
    }

    test(s"SPARK-63433: a broadcast nested loop left semi join with an empty static side does " +
        s"not lose the state (codegen $codegen)") {
      withSQLConf(
          SQLConf.SHUFFLE_PARTITIONS.key -> "5",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString) {
        val a = MemoryStream[(Int, Long)]
        val emptyStatic = spark.range(10).filter($"id" > 100).select($"id".cast("int") as "sk")
        val df = dedup(a).join(broadcast(emptyStatic), lit(true), "left_semi")
        val res = runBatches(df, OutputMode.Append, Seq(
          () => a.addData((1, 1L)),
          () => a.addData((2, 2L))))(_.collect().toSeq)
        assert(res.size == 2 && res.flatten.isEmpty)
      }
    }

    test(s"SPARK-63433: a shuffled hash join with the static build side does not lose the " +
        s"state (codegen $codegen)") {
      withSQLConf(
          SQLConf.SHUFFLE_PARTITIONS.key -> "5",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString) {
        val a = MemoryStream[(Int, Long)]
        val df = Seq(1).toDF("sk").hint("shuffle_hash").join(dedup(a), $"sk" === $"k")
        val res = runBatches(df, OutputMode.Append, Seq(
          () => a.addData((1, 1L), (2, 2L), (3, 3L)),
          () => a.addData((4, 4L), (5, 5L)),
          () => a.addData((6, 6L))))(_.collect().toSeq)
        assert(res.flatten.map(_.getInt(0)) == Seq(1))
      }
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

  test("SPARK-63433: an error that only the rest of the input has fails the micro-batch with " +
      "that error") {
    withSortMergeJoin(codegen = true) {
      val boom = udf { (v: Long) =>
        if (v < 0) throw new IllegalStateException(s"UDF failure for $v")
        v
      }
      val a = MemoryStream[(Int, Long)]
      val stateful = a.toDF().toDF("k", "v").repartition($"k")
        .select($"k", boom($"v") as "v").dropDuplicates("k")
      val df = static.join(stateful, $"sk" === $"k")
      // Keys whose shuffle partition has no static row, so that only the join's reading of the
      // rest of its input reads them.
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

  // The partial actions of a foreachBatch behave as without this change: the stateful operator
  // runs as often as the query asks, and the commit validation of the micro-batch decides.

  test("SPARK-63433: a partial action then a full action in foreachBatch commits the state") {
    withSQLConf(
        SQLConf.SHUFFLE_PARTITIONS.key -> "1",
        SQLConf.STATE_STORE_COMMIT_VALIDATION_ENABLED.key -> "true") {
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

  test("SPARK-63433: a union of deduplications under take(1) then collect keeps its rows") {
    withSQLConf(
        SQLConf.SHUFFLE_PARTITIONS.key -> "1",
        SQLConf.STATE_STORE_COMMIT_VALIDATION_ENABLED.key -> "true") {
      val a = MemoryStream[(Int, Long)]
      val b = MemoryStream[(Int, Long)]
      val df = dedup(a).union(dedup(b)).dropDuplicates("k")
      val res = runBatches(df, OutputMode.Append, Seq(
        () => a.addData((1 to 6).map(i => (i, i.toLong)): _*),
        () => b.addData((1 to 6).map(i => (i, i.toLong)): _*))) { batch =>
        batch.take(1)
        batch.collect().toSeq
      }
      assert(res.map(_.size) == Seq(6, 0), res.toString)
    }
  }

  test("SPARK-63433: a limit that does not run every partition still fails the commit " +
      "validation") {
    // A foreachBatch that stops reading the batch early leaves the state of the partitions that
    // it did not run uncommitted. The commit validation rejects it, and nothing reads the rest.
    withSQLConf(
        SQLConf.SHUFFLE_PARTITIONS.key -> "5",
        SQLConf.STATE_STORE_COMMIT_VALIDATION_ENABLED.key -> "true",
        SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
      val a = MemoryStream[(Int, Long)]
      val e = intercept[Exception] {
        runBatches(dedup(a), OutputMode.Append, Seq(
          () => a.addData((1 to 100).map(i => (i, i.toLong)): _*)))(_.limit(3).collect().toSeq)
      }
      assert(Utils.exceptionString(e).contains("STATE_STORE_COMMIT_VALIDATION_FAILED"),
        Utils.exceptionString(e))
    }
  }

  test("SPARK-63433: RDD.pipe over the batch then a count") {
    // The writer thread of RDD.pipe reads the batch of the partial job on its own thread.
    withSQLConf(
        SQLConf.SHUFFLE_PARTITIONS.key -> "1",
        SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
      val a = MemoryStream[(Int, Long)]
      val res = runBatches(dedup(a), OutputMode.Append, Seq(
        () => a.addData((1 to 60000).map(i => (i, i.toLong)): _*),
        () => a.addData((1 to 60000).map(i => (i, i.toLong)): _*))) { batch =>
        batch.rdd.pipe("cat").take(3)
        Seq(Row(batch.count()))
      }
      assert(res == Seq(Seq(Row(60000L)), Seq(Row(0L))), res.toString)
    }
  }

  test("SPARK-63433: a pipelined writer that computes the stateful partition under a " +
      "coalesce") {
    // With the pipelined Python runner, a writer thread computes the stateful partition when it
    // is under a coalesce, and the task does not read the output of the operator itself.
    val n = 200000
    withSQLConf(
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        SQLConf.STATE_STORE_COMMIT_VALIDATION_ENABLED.key -> "true",
        SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
      val input = MemoryStream[(Int, Long)]
      var batchId = 0
      val res = runBatches(dedup(input), OutputMode.Append, Seq(
        () => input.addData((1 to n).map(i => (i, i.toLong))),
        () => input.addData((1 to n).map(i => (i, i.toLong))))) { batch =>
        if (batchId == 0) {
          batch.rdd.coalesce(1).mapPartitions { iter =>
            val ctx = TaskContext.get()
            val started = new CountDownLatch(1)
            PipelinedWriterTestHelper.start(ctx) {
              while (!Thread.currentThread().isInterrupted && iter.hasNext) {
                iter.next()
                started.countDown()
              }
            }
            started.await()
            Iterator.single(0)
          }.collect()
        }
        batchId += 1
        Seq(Row(batch.count()))
      }
      // The first micro-batch commits through the full count, and the second one has no new key.
      assert(res == Seq(Seq(Row(n.toLong)), Seq(Row(0L))), res.toString)
    }
  }

  // A join does not read the input of its other side that master does not read, when the
  // stateful operator is on the side that it reads: the other input has a user function that
  // fails if it is evaluated.
  // The interpreted sort-merge join reads the static input too, through the sort below it, and a
  // generated shuffled hash join builds the other side, so they read the static input before.
  for ((hint, codegen) <- Seq(("merge", true), ("shuffle_hash", false))) {
    test(s"SPARK-63433: a $hint join does not read a static input that it skipped before " +
        s"(codegen $codegen)") {
      withSQLConf(
          SQLConf.SHUFFLE_PARTITIONS.key -> "1",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString,
          SQLConf.STATE_STORE_COMMIT_VALIDATION_ENABLED.key -> "true",
          SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
        val input = MemoryStream[(Long, Int)]
        // The deduplication has no output, as every row fails the filter below it.
        val left = input.toDF().toDF("k", "v").where($"v" < 0).dropDuplicates("k")
        val boom = udf { (v: Long) =>
          if (v == 0L) throw new IllegalStateException(s"static branch $v")
          v
        }
        val right = spark.range(1).repartition(1, $"id")
          .select($"id" as "sk", boom($"id") as "sv")
        val joined = left.hint(hint).join(right, $"k" === $"sk")
        val res = runBatches(joined, OutputMode.Append(), Seq(
          () => input.addData((0L, 1)),
          () => input.addData((0L, 2))))(_.collect().toSeq)
        assert(res == Seq(Seq.empty, Seq.empty), res.toString)
      }
    }
  }

  private def checkAntiJoinCommitsState(
      makePlan: DataFrame => DataFrame,
      hasJoin: SparkPlan => Boolean): Unit = {
    withSQLConf(
        SQLConf.SHUFFLE_PARTITIONS.key -> "3",
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
        SQLConf.STATE_STORE_COMMIT_VALIDATION_ENABLED.key -> "true",
        SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
      val input = MemoryStream[Long]
      val left = input.toDF().toDF("k").dropDuplicates("k")
      val dir = Utils.createTempDir()
      val query = makePlan(left).writeStream
        .option("checkpointLocation", dir.getCanonicalPath)
        .foreachBatch { (batch: DataFrame, _: Long) =>
          assert(batch.collect().isEmpty)
          ()
        }.start().asInstanceOf[StreamingQueryWrapper]
      try {
        input.addData(0L, 1L, 2L)
        query.processAllAvailable()
        val plan = query.streamingQuery.lastExecution.executedPlan
        assert(plan.exists(hasJoin), plan.toString)
        input.addData(3L)
        query.processAllAvailable()
      } finally {
        query.stop()
      }
    }
  }

  test("SPARK-63433: an interpreted null-aware anti join with an all-null build side does not " +
      "lose the state") {
    withTempView("stream63433", "static63433") {
      checkAntiJoinCommitsState({ left =>
        left.createOrReplaceTempView("stream63433")
        spark.range(4L).select(when($"id" > 10L, $"id").as("sk"))
          .createOrReplaceTempView("static63433")
        spark.sql("select k from stream63433 where k not in (select sk from static63433)")
      }, {
        case j: BroadcastHashJoinExec => j.isNullAwareAntiJoin
        case _ => false
      })
    }
  }

  test("SPARK-63433: a generated sort-merge join does not read a static input in a partition " +
      "that its stateful input has no rows in") {
    withSortMergeJoin(codegen = true) {
      val a = MemoryStream[(Int, Long)]
      val staticRows = (1 to 1000).map(i => (i, i.toLong)).toDF("sk", "sv")
      val df = dedup(a).join(staticRows, $"k" === $"sk")
      val dir = Utils.createTempDir()
      val query = df.writeStream.format("noop")
        .option("checkpointLocation", dir.getCanonicalPath).start()
      try {
        // The same key in each micro-batch, so that the stateful input has no row after the first.
        Seq(1, 2, 3).foreach { _ =>
          a.addData((1, 1L))
          query.processAllAvailable()
        }
        val plan = query.asInstanceOf[StreamingQueryWrapper].streamingQuery
          .lastExecution.executedPlan
        val staticReads = plan.collect {
          case e: ShuffleExchangeExec if e.child.exists(_.isInstanceOf[LocalTableScanExec]) =>
            e.metrics("recordsRead").value
        }
        assert(staticReads == Seq(0L), plan.toString)
      } finally {
        query.stop()
      }
    }
  }

  test("SPARK-63433: a generated sort-merge join over a static partition with only null keys " +
      "does not lose the state") {
    withSortMergeJoin(codegen = true) {
      val a = MemoryStream[(Int, Long)]
      val staticRows = Seq[(Option[Int], Long)]((None, 1L), (None, 2L), (Some(1), 3L))
        .toDF("sk", "sv")
      val df = staticRows.join(dedup(a), $"sk" === $"k")
      val res = runBatches(df, OutputMode.Append, Seq(
        () => a.addData((1 to 30).map(i => (i, i.toLong)): _*),
        () => a.addData((1 to 30).map(i => (i, i.toLong)): _*),
        () => a.addData((31, 1L))))(_.collect().toSeq)
      assert(res.flatten.size == 1, res.toString)
    }
  }

  test("SPARK-63433: an interpreted null-aware anti join with a null key on the static side " +
      "does not lose the state") {
    withTempView("stream63433", "static63433") {
      checkAntiJoinCommitsState({ left =>
        left.createOrReplaceTempView("stream63433")
        Seq(Some(1), None).toDF("sk").createOrReplaceTempView("static63433")
        spark.sql("select k from stream63433 where k not in (select sk from static63433)")
      }, {
        case j: BroadcastHashJoinExec => j.isNullAwareAntiJoin
        case _ => false
      })
    }
  }

  test("SPARK-63433: an interpreted nested loop anti join without a condition and with a " +
      "nonempty build side does not lose the state") {
    checkAntiJoinCommitsState(
      left => left.join(broadcast(spark.range(2L)), Seq.empty[String], "left_anti"), {
        case j: BroadcastNestedLoopJoinExec => j.condition.isEmpty
        case _ => false
      })
  }

  test("SPARK-63433: a batch transformWithState below a join is not read to the end") {
    withSQLConf(
        SQLConf.SHUFFLE_PARTITIONS.key -> "1",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false") {
      val stateful = spark.range(2L).map(_.longValue).groupByKey(identity)
        .transformWithState(new ThrowingBatchProcessor, TimeMode.None(), OutputMode.Append())
        .toDF("k")
      val empty = spark.range(10L).where($"id" > 100L).toDF("sk")
      val joined = stateful.join(broadcast(empty), $"k" === $"sk")
      val plan = joined.queryExecution.executedPlan
      assert(plan.exists(_.isInstanceOf[BroadcastHashJoinExec]), plan.toString)
      assert(plan.exists {
        case t: TransformWithStateExec => !t.isStreaming
        case _ => false
      }, plan.toString)
      // The join knows its result from the empty build side, and the processor never runs.
      assert(joined.collect().isEmpty)
    }
  }

  test("SPARK-63433: a batch query with no stateful streaming operator reads no more than " +
      "before") {
    for (codegen <- Seq(true, false); hint <- Seq("merge", "shuffle_hash")) {
      withSQLConf(
          SQLConf.SHUFFLE_PARTITIONS.key -> "1",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString) {
        val boom = udf { (v: Long) =>
          if (v == 0L) throw new IllegalStateException(s"input $v")
          v
        }
        val empty = spark.range(1).where($"id" < 0).repartition(1, $"id")
          .select($"id" as "k", $"id" as "v")
        val other = spark.range(1).repartition(1, $"id")
          .select($"id" as "sk", boom($"id") as "sv")
        assert(empty.hint(hint).join(other, $"k" === $"sk").collect().isEmpty,
          s"$hint codegen $codegen")
      }
    }
  }

  private def assertJoinIsSortMerge: AssertOnQuery = Execute("assert a sort-merge join") { q =>
    val joins = q.lastExecution.executedPlan.collect {
      case j: SortMergeJoinExec => j
    }
    assert(joins.size == 1, q.lastExecution.executedPlan.toString)
  }
}

class ThrowingBatchProcessor extends StatefulProcessor[Long, Long, Long] {
  override def init(outputMode: OutputMode, timeMode: TimeMode): Unit = {}

  override def handleInputRows(
      key: Long,
      rows: Iterator[Long],
      timerValues: TimerValues): Iterator[Long] = {
    throw new IllegalStateException(s"batch stateful processor $key")
  }
}
