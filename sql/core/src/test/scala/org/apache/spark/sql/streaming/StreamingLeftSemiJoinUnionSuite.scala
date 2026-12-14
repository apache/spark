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

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.execution.datasources.v2.StreamingDataSourceV2ScanRelation
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinExec
import org.apache.spark.sql.execution.streaming.runtime.{MemoryStream, StreamExecution, StreamingExecutionRelation, StreamingQueryWrapper}
import org.apache.spark.sql.execution.streaming.sources.MemorySink
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.Utils

/**
 * SPARK-62903: a new query plans a stream-stream left semi join over a streaming union as one
 * join per union input, as Spark 4.3 does, so that each join judges its input's rows by that
 * input's own watermark. Each input of the union is its own source: `a`, watermarked on `t1`,
 * `b`, watermarked on `t2` unless a test says otherwise, `c` without a watermark, and the right
 * input `r`, watermarked on `rt`. After the warm-up the watermark is 210, and `b`'s row
 * `(1, t1 = 150, t2 = 400)` arrives: late by `t1`, the first input's watermarked column, but on
 * time by its own `t2`. Two final micro-batches with keys that match nothing move the watermark
 * far ahead. Each case compares the rows of the streaming query with the batch answer of the same
 * query, and counts the stateful joins in each micro-batch.
 */
class StreamingLeftSemiJoinUnionSuite extends StreamTest {
  import testImplicits._

  // (k, t1, t2) in seconds; for r, (rk, rt, _).
  private type Row3 = (Int, Long, Long)

  private case class Streams(
      a: MemoryStream[Row3] = MemoryStream[Row3],
      b: MemoryStream[Row3] = MemoryStream[Row3],
      c: MemoryStream[Row3] = MemoryStream[Row3],
      r: MemoryStream[Row3] = MemoryStream[Row3])

  private case class Batch(
      a: Seq[Row3] = Nil, b: Seq[Row3] = Nil, c: Seq[Row3] = Nil, r: Seq[Row3] = Nil)

  // The inputs of a query, by name: "a" on t1, "b" on t2, "c" and "b-" without a watermark, and
  // "r" on rt.
  private type Inputs = String => DataFrame

  private def inputs(a: DataFrame, b: DataFrame, c: DataFrame, r: DataFrame): Inputs = {
    def side(df: DataFrame) = df.toDF("k", "s1", "s2")
      .select($"k", timestamp_seconds($"s1").as("t1"), timestamp_seconds($"s2").as("t2"))
    Map(
      "a" -> side(a).withWatermark("t1", "0 seconds"),
      "b" -> side(b).withWatermark("t2", "0 seconds"),
      "b-" -> side(b),
      "c" -> side(c),
      "r" -> side(r).select($"k".as("rk"), $"t1".as("rt")).withWatermark("rt", "0 seconds"))
  }

  private val warmup = Seq(
    Batch(a = Seq((8, 200L, 200L)), b = Seq((9, 0L, 200L)), r = Seq((7, 200L, 0L))),
    Batch(a = Seq((6, 210L, 210L)), b = Seq((2, 0L, 210L)), r = Seq((10, 210L, 0L))))
  private val flush = Seq(
    Batch(a = Seq((-1, 5000L, 5000L)), b = Seq((-2, 0L, 5000L)), r = Seq((-4, 5000L, 0L))),
    Batch(a = Seq((-5, 6000L, 6000L)), b = Seq((-6, 0L, 6000L)), r = Seq((-8, 6000L, 0L))))
  // For a query that reads c too.
  private val flushWithC = flush.zip(Seq(-3, -7)).map { case (b, k) =>
    b.copy(c = Seq((k, 0L, b.a.head._2)))
  }
  private val lateByT1 = Batch(b = Seq((1, 150L, 400L)), r = Seq((1, 350L, 0L)))
  private val allBatches = warmup ++ Seq(lateByT1) ++ flush

  private case class Run(rows: Seq[Row], joinsPerBatch: Seq[Int])

  private def streamingJoins(q: StreamExecution): Int =
    q.lastExecution.executedPlan.collect { case j: StreamingSymmetricHashJoinExec => j }.size

  private def run(
      query: Inputs => DataFrame,
      streams: Streams,
      batches: Seq[Batch],
      checkpoint: Option[String]): Run = {
    val joins = ArrayBuffer[Int]()
    var rows = Seq.empty[Row]
    val actions = checkpoint.map(c => StartStream(checkpointLocation = c)).toSeq ++
      batches.flatMap { batch =>
        val added = Seq(streams.a -> batch.a, streams.b -> batch.b, streams.c -> batch.c,
          streams.r -> batch.r)
          .collect { case (stream, data) if data.nonEmpty => AddDataMemory(stream, data) }
        Seq(StreamProgressLockedActions(added), ProcessAllAvailable(),
          Execute(q => joins += streamingJoins(q)))
      } ++
      Seq(Execute { q => rows = q.sink.asInstanceOf[MemorySink].allData.toSeq }) ++
      checkpoint.map(_ => StopStream).toSeq
    testStream(query(inputs(streams.a.toDF(), streams.b.toDF(), streams.c.toDF(),
      streams.r.toDF())))(actions: _*)
    Run(rows, joins.toSeq)
  }

  // The rows of the keys that the final micro-batches add, which match nothing, are left out.
  private def visible(rows: Seq[Row]): Seq[String] = rows.filterNot(_.toSeq.exists {
    case i: Int => i < 0
    case _ => false
  }).map(_.toString).sorted

  private def batchAnswer(query: Inputs => DataFrame, batches: Seq[Batch]): Seq[String] =
    visible(query(inputs(batches.flatMap(_.a).toDF(), batches.flatMap(_.b).toDF(),
      batches.flatMap(_.c).toDF(), batches.flatMap(_.r).toDF())).collect().toSeq)

  private def withBaseConfs(confs: (String, String)*)(f: => Unit): Unit =
    withSQLConf((SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") +: confs: _*)(f)

  private def newQuery(
      query: Inputs => DataFrame, batches: Seq[Batch], confs: (String, String)*): Run = {
    var result: Run = null
    withBaseConfs(confs: _*) {
      result = run(query, Streams(), batches, checkpoint = None)
    }
    result
  }

  // Runs a new query and checks it against the batch answer, with `joins` joins in every
  // micro-batch.
  private def checkSplit(query: Inputs => DataFrame, batches: Seq[Batch], joins: Int): Run = {
    val result = newQuery(query, batches)
    assert(result.joinsPerBatch.forall(_ == joins), result.joinsPerBatch)
    assert(visible(result.rows) === batchAnswer(query, batches))
    result
  }

  private def semi(condition: String, union: Inputs => DataFrame = in => in("a").union(in("b")))(
      in: Inputs): DataFrame =
    union(in).join(in("r"), expr(condition), "left_semi")
      .select($"k", $"t1".cast("long"), $"t2".cast("long"))

  test("a left semi join over the union is planned once per union input") {
    // For rt < t1, r's row (1, 100) comes first, and b's row matches it from r's state.
    val boundT1 = Seq(warmup.head.copy(r = warmup.head.r :+ ((1, 100L, 0L)))) ++ warmup.tail ++
      Seq(Batch(b = Seq((1, 150L, 400L)))) ++ flush
    Seq(
      (semi("k = rk AND rt < t2") _, allBatches),
      (semi("k = rk AND rt < t1") _, boundT1),
      (semi("k = rk AND rt < t1", in => in("a").union(in("b-"))) _, boundT1)).foreach {
      case (query, batches) =>
        val result = checkSplit(query, batches, joins = 2)
        assert(visible(result.rows).contains("[1,150,400]"), result.rows)
    }
  }

  test("through projections, filters, hints and repartitions") {
    val queries: Seq[Inputs => DataFrame] = Seq(
      in => in("a").union(in("b")).select($"k", $"t1".as("u1"), $"t2".as("u2"))
        .filter($"k" =!= 42).join(in("r"), expr("k = rk AND rt < u2"), "left_semi")
        .select($"k", $"u1".cast("long"), $"u2".cast("long")),
      in => in("a").union(in("b")).select($"k", $"t1", $"t2",
          ($"t2" + expr("INTERVAL 1 SECOND")).as("t3"))
        .join(in("r"), expr("k = rk AND rt < t3"), "left_semi")
        .select($"k", $"t1".cast("long"), $"t2".cast("long")),
      in => in("a").union(in("b")).filter(expr("nullif(k + 100, 0) IS NOT NULL"))
        .join(in("r"), expr("k = rk AND rt < t2"), "left_semi")
        .select($"k", $"t1".cast("long"), $"t2".cast("long")),
      in => in("a").union(in("b")).hint("coalesce", 2)
        .join(in("r"), expr("k = rk AND rt < t2"), "left_semi")
        .select($"k", $"t1".cast("long"), $"t2".cast("long")),
      in => in("a").union(in("b")).repartition($"k")
        .join(in("r"), expr("k = rk AND rt < t2"), "left_semi")
        .select($"k", $"t1".cast("long"), $"t2".cast("long")))
    queries.foreach { query =>
      val result = newQuery(query, allBatches)
      assert(visible(result.rows).contains("[1,150,400]"), result.rows)
      assert(visible(result.rows) === batchAnswer(query, allBatches))
    }
  }

  test("a match in the same micro-batch, with a renamed column and a computed bound") {
    val later = Seq(Batch(b = Seq((1, 100L, 400L)), r = Seq((1, 250L, 0L)))) ++ flush
    Seq[Inputs => DataFrame](
      semi("k = rk AND t1 + INTERVAL 100 SECONDS < rt AND rt < t2"),
      in => in("a").union(in("b"))
        .select($"k", $"t1".as("u1"), $"t2", ($"t2" + expr("INTERVAL 1 SECOND")).as("t3"))
        .join(in("r"), expr("k = rk AND u1 + INTERVAL 100 SECONDS < rt AND rt < t3"),
          "left_semi")
        .select($"k", $"u1".cast("long"), $"t2".cast("long"))).foreach { query =>
      val result = checkSplit(query, warmup ++ later, joins = 2)
      assert(visible(result.rows) === Seq("[1,100,400]"))
    }
  }

  test("an input that computes the first input's column from its own watermarked column") {
    // b aligns its timestamp to a's schema, so t1 has no watermark in b's own join, which keeps
    // r's row (1, 50) for b's row (1, t1 = 1100) that arrives later.
    val batches = Seq(
      Batch(a = Seq((8, 1200L, 0L)), b = Seq((9, 0L, 1200L)),
        r = Seq((7, 1200L, 0L), (1, 50L, 0L))),
      Batch(a = Seq((6, 1400L, 0L)), b = Seq((1, 0L, 1400L)), r = Seq((10, 1400L, 0L)))) ++
      flush
    val query = (in: Inputs) => in("a").select($"k", $"t1")
      .union(in("b").select($"k", ($"t2" - expr("INTERVAL 300 SECONDS")).as("t1")))
      .join(in("r"), expr("k = rk AND rt < t1"), "left_semi")
      .select($"k", $"t1".cast("long"))
    val result = checkSplit(query, batches, joins = 2)
    assert(visible(result.rows) === Seq("[1,1100]"))
  }

  test("three inputs, and nested unions") {
    val batches = Seq(
      Batch(a = Seq((8, 200L, 200L)), b = Seq((9, 200L, 200L)), c = Seq((5, 0L, 200L)),
        r = Seq((7, 200L, 0L))),
      Batch(a = Seq((6, 210L, 210L)), b = Seq((2, 210L, 210L)), c = Seq((3, 0L, 210L)),
        r = Seq((10, 210L, 0L))),
      Batch(c = Seq((1, 150L, 400L)), r = Seq((1, 350L, 0L)))) ++ flushWithC
    Seq[Inputs => DataFrame](
      semi("k = rk AND rt < t2", in => in("a").union(in("b")).union(in("c"))),
      semi("k = rk AND rt < t2", in => in("a").union(in("b").union(in("c"))))).foreach { query =>
      checkSplit(query, batches, joins = 3)
    }
  }

  test("a deduplicated right input") {
    val query = (in: Inputs) => in("a").union(in("b"))
      .join(in("r").dropDuplicates("rk", "rt"), expr("k = rk AND rt < t2"), "left_semi")
      .select($"k", $"t1".cast("long"), $"t2".cast("long"))
    checkSplit(query, allBatches, joins = 2)
  }

  test("keeps its joins in a micro-batch in which an input has no data") {
    val batches = Seq(warmup.head, warmup(1).copy(b = Nil)) ++ Seq(lateByT1) ++ flush
    checkSplit(semi("k = rk AND rt < t2"), batches, joins = 2)
  }

  test("keeps all its joins when two union inputs have no data, under a dedup") {
    // b and c declare no watermark. In a micro-batch without data for either, their joins with r
    // are equal plans, and the dedup above the union must not merge them.
    val batches = Seq(
      Batch(a = Seq((1, 100L, 100L)), b = Seq((2, 100L, 100L)), c = Seq((3, 100L, 100L)),
        r = Seq((1, 100L, 0L), (2, 100L, 0L), (3, 100L, 0L))),
      Batch(a = Seq((4, 110L, 110L)), r = Seq((4, 110L, 0L))),
      Batch(a = Seq((5, 120L, 120L)), r = Seq((5, 120L, 0L)))) ++ flushWithC
    Seq[DataFrame => DataFrame](_.dropDuplicates("k"), _.distinct()).foreach { dedup =>
      // The dedup reads the joins' output directly, so the union's children are the joins.
      val query = (in: Inputs) => dedup(in("a").union(in("b-")).union(in("c"))
        .join(in("r"), expr("k = rk AND t1 = rt"), "left_semi"))
        .select($"k", $"t1".cast("long"), $"t2".cast("long"))
      checkSplit(query, batches, joins = 3)
    }
  }

  test("reads each source once and keeps one offset per source, also across a restart") {
    val query = semi("k = rk AND rt < t2") _
    def checkSources(q: StreamExecution): Unit = {
      assert(streamingJoins(q) === 2)
      // The copies of r in the split plan read one source: one instance, one offset-log entry
      // and one progress entry for it.
      val instances = q.logicalPlan.collect {
        case s: StreamingExecutionRelation => s.source
        case s: StreamingDataSourceV2ScanRelation => s.stream
      }
      assert(instances.map(System.identityHashCode).distinct.size === 3)
      assert(q.offsetLog.getLatest().get._2.offsets.size === 3)
      assert(q.lastProgress.sources.length === 3)
    }
    withTempDir { dir =>
      val streams = Streams()
      Seq(warmup, Seq(lateByT1)).foreach { batches =>
        withBaseConfs() {
          testStream(query(inputs(streams.a.toDF(), streams.b.toDF(), streams.c.toDF(),
              streams.r.toDF())))(
            Seq(StartStream(checkpointLocation = dir.getCanonicalPath)) ++ batches.flatMap { b =>
              Seq(StreamProgressLockedActions(
                  Seq(streams.a -> b.a, streams.b -> b.b, streams.r -> b.r).collect {
                    case (stream, data) if data.nonEmpty => AddDataMemory(stream, data)
                  }),
                ProcessAllAvailable(),
                Execute(checkSources(_)))
            } :+ StopStream: _*)
        }
      }
    }
    withTempDir { dir =>
      def in(n: String): File = new File(dir, s"in-$n")
      def source(n: String): DataFrame = {
        in(n).mkdirs()
        spark.readStream.schema("k INT, s1 LONG, s2 LONG").json(in(n).getCanonicalPath)
      }
      withBaseConfs() {
        val q = query(inputs(source("a"), source("b"), source("c"), source("r"))).writeStream
          .format("memory").queryName("left_semi_union_file_sources")
          .option("checkpointLocation", new File(dir, "checkpoint").getCanonicalPath).start()
        try {
          (warmup :+ lateByT1).zipWithIndex.foreach { case (batch, i) =>
            Seq("a" -> batch.a, "b" -> batch.b, "r" -> batch.r).foreach { case (n, rows) =>
              if (rows.nonEmpty) {
                Files.writeString(new File(in(n), s"part-$i.json").toPath, rows.map {
                  case (k, s1, s2) => s"""{"k":$k,"s1":$s1,"s2":$s2}"""
                }.mkString("\n"))
              }
            }
            q.processAllAvailable()
            checkSources(q.asInstanceOf[StreamingQueryWrapper].streamingQuery)
            assert(q.lastProgress.sources.map(_.numInputRows).sum ===
              batch.a.size + batch.b.size + batch.r.size)
          }
          assert(spark.table("left_semi_union_file_sources").collect().map(_.toString)
            .contains("[1,150,400]"))
        } finally {
          q.stop()
        }
      }
    }
  }

  // Restarts the query from a checkpoint resource that `version` wrote with 5 shuffle partitions
  // and the HDFS state store, through the two warm-up micro-batches.
  private def restartFrom(resourceName: String): Run = {
    val resource = getClass.getResource(s"/structured-streaming/$resourceName/").toURI
    var result: Run = null
    withTempDir { checkpoint =>
      Utils.copyDirectory(new File(resource), checkpoint)
      val streams = Streams()
      warmup.foreach { batch =>
        streams.a.addData(batch.a: _*)
        streams.b.addData(batch.b: _*)
        streams.r.addData(batch.r: _*)
      }
      withBaseConfs(SQLConf.SHUFFLE_PARTITIONS.key -> "5") {
        result = run(semi("k = rk AND rt < t2"), streams, Seq(lateByT1) ++ flush,
          Some(checkpoint.getCanonicalPath))
      }
    }
    result
  }

  test("restarts from a Spark 4.3.0 checkpoint with one join per union input") {
    // Its offset log has neither pin, so it reads canPushStatefulJoinThroughStreamingUnion as true
    // and keeps the two joins, which find b's row by its own watermark.
    val result = restartFrom("checkpoint-version-4.3.0-left-semi-join-union")
    assert(result.joinsPerBatch.forall(_ == 2), result.joinsPerBatch)
    assert(visible(result.rows) === Seq("[1,150,400]"))
  }

  test("restarts from a checkpoint with one join over the union") {
    // A build with SPARK-62478 wrote it: its offset log records
    // canPushStatefulJoinThroughStreamingUnion as false, and has no
    // canPushStatefulLeftSemiJoinThroughStreamingUnion, which it reads as false. The plan keeps
    // its one join, and that join keeps judging b's rows by a's watermarked column.
    val result = restartFrom("checkpoint-left-semi-join-union-one-join")
    assert(result.joinsPerBatch.forall(_ == 1), result.joinsPerBatch)
    assert(visible(result.rows).isEmpty, result.rows)
  }

  test("other joins over the union stay one join, and judge it by the first input's column") {
    // A known limitation: b's row is dropped as late by t1, although it is on time by its own t2.
    Seq("inner", "left_outer").foreach { joinType =>
      val query = (in: Inputs) => in("a").union(in("b"))
        .join(in("r"), expr("k = rk AND rt < t2"), joinType)
        .select($"k", $"t1".cast("long"), $"t2".cast("long"), $"rk", $"rt".cast("long"))
      val result = newQuery(query, allBatches)
      assert(result.joinsPerBatch.forall(_ == 1), result.joinsPerBatch)
      assert(!visible(result.rows).exists(_.startsWith("[1,")), result.rows)
      assert(batchAnswer(query, allBatches).contains("[1,150,400,1,350]"))
    }
    // Right and full outer joins whose other input depends on the union's watermark fail at start
    // as before; with an equality on t2 they run as one join.
    Seq("right_outer", "full_outer").foreach { joinType =>
      val query = (in: Inputs) => in("a").union(in("b"))
        .join(in("r"), expr("k = rk AND t1 = rt"), joinType)
        .select($"k", $"t1".cast("long"), $"t2".cast("long"), $"rk", $"rt".cast("long"))
      val batches = Seq(warmup.head.copy(r = warmup.head.r :+ ((1, 150L, 0L)))) ++
        warmup.tail ++ Seq(Batch(b = Seq((1, 150L, 400L)))) ++ flush
      val result = newQuery(query, batches)
      assert(result.joinsPerBatch.forall(_ == 1), result.joinsPerBatch)
      assert(!visible(result.rows).exists(_.startsWith("[1,")), result.rows)
    }
  }
}
