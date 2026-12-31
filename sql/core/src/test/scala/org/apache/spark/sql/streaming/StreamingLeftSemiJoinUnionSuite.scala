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
import java.nio.file.{Files, StandardCopyOption}

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.sql.{Column, DataFrame, Row}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.classic.{Dataset, SparkSession}
import org.apache.spark.sql.connector.catalog.InMemoryTableCatalog
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.execution.datasources.v2.StreamingDataSourceV2ScanRelation
import org.apache.spark.sql.execution.streaming.{Offset, Source}
import org.apache.spark.sql.execution.streaming.checkpointing.OffsetSeqLog
import org.apache.spark.sql.execution.streaming.operators.stateful.StateStoreWriter
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinExec
import org.apache.spark.sql.execution.streaming.runtime.{LongOffset, MemoryStream, StreamExecution, StreamingExecutionRelation, StreamingQueryWrapper}
import org.apache.spark.sql.execution.streaming.sources.MemorySink
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{IntegerType, StructType, TimestampType}
import org.apache.spark.tags.StreamingSQLTest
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
@StreamingSQLTest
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
      a: Seq[Row3] = Nil, b: Seq[Row3] = Nil, c: Seq[Row3] = Nil, r: Seq[Row3] = Nil,
      before: () => Unit = () => ())

  // The inputs of a query, by name: "a" on t1, "b" on t2, "c", "a-" and "b-" without a watermark,
  // "r" on rt, and "raw-r" as its source gives it.
  private type Inputs = String => DataFrame

  private def inputs(a: DataFrame, b: DataFrame, c: DataFrame, r: DataFrame): Inputs = {
    def side(df: DataFrame) = df.toDF("k", "s1", "s2")
      .select($"k", timestamp_seconds($"s1").as("t1"), timestamp_seconds($"s2").as("t2"))
    Map(
      "a" -> side(a).withWatermark("t1", "0 seconds"),
      "b" -> side(b).withWatermark("t2", "0 seconds"),
      "a-" -> side(a),
      "b-" -> side(b),
      "c" -> side(c),
      "r" -> side(r).select($"k".as("rk"), $"t1".as("rt")).withWatermark("rt", "0 seconds"),
      "raw-r" -> r.toDF("k", "s1", "s2"))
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

  private case class Run(rows: Seq[Row], joinsPerBatch: Seq[Int], statefulPerBatch: Seq[Int])

  private def streamingJoins(q: StreamExecution): Int =
    q.lastExecution.executedPlan.collect { case j: StreamingSymmetricHashJoinExec => j }.size

  private def statefulOperators(q: StreamExecution): Int =
    q.lastExecution.executedPlan.collect { case s: StateStoreWriter => s }.size

  private def run(
      query: Inputs => DataFrame,
      streams: Streams,
      batches: Seq[Batch],
      checkpoint: Option[String]): Run = {
    val joins = ArrayBuffer[Int]()
    val stateful = ArrayBuffer[Int]()
    var rows = Seq.empty[Row]
    val actions = checkpoint.map(c => StartStream(checkpointLocation = c)).toSeq ++
      batches.flatMap { batch =>
        val added = Seq(streams.a -> batch.a, streams.b -> batch.b, streams.c -> batch.c,
          streams.r -> batch.r)
          .collect { case (stream, data) if data.nonEmpty => AddDataMemory(stream, data) }
        Seq(Execute { _ => batch.before() }, StreamProgressLockedActions(added),
          ProcessAllAvailable(),
          Execute { q =>
            joins += streamingJoins(q)
            stateful += statefulOperators(q)
          })
      } ++
      Seq(Execute { q => rows = q.sink.asInstanceOf[MemorySink].allData.toSeq }) ++
      checkpoint.map(_ => StopStream).toSeq
    testStream(query(inputs(streams.a.toDF(), streams.b.toDF(), streams.c.toDF(),
      streams.r.toDF())))(actions: _*)
    Run(rows, joins.toSeq, stateful.toSeq)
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

  // Runs a new query, with one join in every micro-batch, and returns its visible rows.
  private def checkOneJoin(query: Inputs => DataFrame, batches: Seq[Batch]): Seq[String] = {
    val result = newQuery(query, batches)
    assert(result.joinsPerBatch.forall(_ == 1), result.joinsPerBatch)
    visible(result.rows)
  }

  test("a limit or a sample on the right input keeps the split, as in Spark 4.3") {
    // A limit and a sample have no single correct answer, and each copy gives a valid one.
    val limitBatches = Seq(
      Batch(a = Seq((1, 100L, 100L)), b = Seq((1, 100L, 100L)), r = Seq((1, 100L, 0L))),
      Batch(a = Seq((2, 110L, 110L)), b = Seq((2, 110L, 110L)), r = Seq((2, 110L, 0L))))
    val limit = (in: Inputs) => in("a").union(in("b"))
      .join(in("r").limit(1), expr("k = rk AND t1 = rt"), "left_semi")
      .select($"k", $"t1".cast("long"), $"t2".cast("long"))
    checkSplit(limit, limitBatches, joins = 2)
    assert(batchAnswer(limit, limitBatches) === Seq("[1,100,100]", "[1,100,100]"))
    // The limit and the sample of a static input.
    val dimension = (1 to 20).map(k => (k, 0L, 0L)).toDF("sk", "x", "y")
    Seq(dimension.limit(10), dimension.sample(withReplacement = false, 0.5, seed = 3L))
      .foreach { static =>
        val query = (in: Inputs) => in("a").union(in("b"))
          .join(in("r").join(static.select($"sk"), $"rk" === $"sk").drop("sk"),
            expr("k = rk AND rt < t2"), "left_semi")
          .select($"k", $"t1".cast("long"), $"t2".cast("long"))
        val result = newQuery(query, allBatches)
        assert(result.joinsPerBatch.forall(_ == 2), result.joinsPerBatch)
      }
  }

  test("one join when the copies of the right input can give different rows") {
    // A random sample of the right input: each copy would keep its own sample, and a key could
    // then match a's row but not b's. In the batch answer, and with one join, every key matches
    // the rows of both inputs or of neither.
    val keys = Seq(Batch(a = (1 to 100).map(k => (k, 300L, 300L)),
      b = (1 to 100).map(k => (k, 300L, 300L)), r = (1 to 100).map(k => (k, 300L, 0L))))
    val sampled = (in: Inputs) => in("a").withColumn("src", lit("a"))
      .union(in("b").withColumn("src", lit("b")))
      .join(in("r").filter(rand() > 0.5), expr("k = rk AND t1 = rt"), "left_semi")
      .select($"k", $"src")
    def matchedByOneInput(rows: Seq[String]): Int =
      rows.groupBy(_.takeWhile(_ != ',')).count(_._2.size == 1)
    assert(matchedByOneInput(checkOneJoin(sampled, keys)) === 0)
    assert(matchedByOneInput(batchAnswer(sampled, keys)) === 0)
  }

  test("one join in every micro-batch, also when the right input has no data") {
    // The non-deterministic column sits below r's watermark. In a micro-batch in which r has no
    // data, the optimizer removes it before it plans the join, so the query decides the split
    // once, from its analyzed plan.
    val query = (in: Inputs) => in("a").union(in("b"))
      .join(in("raw-r").select($"k".as("rk"), timestamp_seconds($"s1").as("rt"),
          rand().as("x")).withWatermark("rt", "0 seconds"),
        expr("k = rk AND rt < t2"), "left_semi")
      .select($"k", $"t1".cast("long"), $"t2".cast("long"))
    val batches = Seq(warmup.head, warmup(1).copy(r = Nil), Batch(b = Seq((9, 0L, 220L))),
      lateByT1) ++ flush
    val rows = checkOneJoin(query, batches)
    assert(rows.toSet.subsetOf(batchAnswer(query, batches).toSet))
  }

  test("the current time on the right input keeps the split, also when it has no data") {
    // A micro-batch reads current_timestamp() and current_date() as its batch timestamp, the same
    // in every copy of the right input. The right inputs filter by it or compute a column from
    // it, above or below r's watermark. r has no data in the second micro-batch, in which the
    // optimizer removes the operators below the watermark, and the query restarts after the
    // third, with no-data micro-batches on and off.
    def below(condition: Column): Inputs => DataFrame = in => in("raw-r").filter(condition)
      .select($"k".as("rk"), timestamp_seconds($"s1").as("rt")).withWatermark("rt", "0 seconds")
    val rights = Seq[(Inputs => DataFrame, String)](
      (in => in("r").filter($"rt" < current_timestamp()), "k = rk AND rt < t2"),
      (in => in("r").withColumn("proc", current_timestamp()), "k = rk AND rt < t2 AND proc > t2"),
      (in => in("r"), "k = rk AND rt < t2"),
      (below(timestamp_seconds($"s1") < current_timestamp()), "k = rk AND rt < t2"),
      (below(to_date(timestamp_seconds($"s1")) < current_date()), "k = rk AND rt < t2"))
    for ((right, condition) <- rights) {
      checkSplitWithoutRData(right, condition)
    }
  }

  // A right input that gives the same rows in every copy keeps the split: r has no data in the
  // second micro-batch, and the query restarts after the third, with no-data micro-batches on and
  // off. Every micro-batch has 2 joins, and the rows are the batch answer's.
  private def checkSplitWithoutRData(
      right: Inputs => DataFrame,
      condition: String,
      stateful: Option[Int] = None,
      batchRight: Option[Inputs => DataFrame] = None): Unit = {
    val batches = Seq(warmup.head, warmup(1).copy(r = Nil), lateByT1) ++ flush
    for (noData <- Seq("true", "false")) {
      val query = (in: Inputs) => in("a").union(in("b"))
        .join(right(in), expr(condition), "left_semi")
        .select($"k", $"t1".cast("long"), $"t2".cast("long"))
      val batchQuery = (in: Inputs) => in("a").union(in("b"))
        .join(batchRight.getOrElse(right)(in), expr(condition), "left_semi")
        .select($"k", $"t1".cast("long"), $"t2".cast("long"))
      withTempDir { dir =>
        val streams = Streams()
        val runs = Seq(batches.take(3), batches.drop(3)).map { part =>
          var result: Run = null
          withBaseConfs(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> noData) {
            result = run(query, streams, part, Some(dir.getCanonicalPath))
          }
          result
        }
        val joins = runs.flatMap(_.joinsPerBatch)
        assert(joins.forall(_ == 2), (condition, noData, joins))
        stateful.foreach { n =>
          assert(runs.flatMap(_.statefulPerBatch).forall(_ == n), (condition, noData, runs))
        }
        assert(visible(runs.flatMap(_.rows)) === batchAnswer(batchQuery, batches),
          (condition, noData))
        assert(visible(runs.flatMap(_.rows)).contains("[1,150,400]"))
      }
    }
  }

  test("a deduplicated right input keeps the split, with its own state in each copy") {
    // Each copy deduplicates the same rows in the same micro-batches, so it builds the same
    // state: 2 joins and 2 deduplications in every micro-batch.
    Seq[(Inputs => DataFrame, String)](
      (in => in("r").dropDuplicates("rk", "rt"), "k = rk AND rt < t2"),
      (in => in("r").dropDuplicates("rk"), "k = rk AND rt < t2"),
      (in => in("r").dropDuplicates("rk", "rt").filter($"rk" > 0), "k = rk AND rt < t2"),
      (in => in("raw-r").select($"k".as("rk"), timestamp_seconds($"s1").as("rt"))
        .withWatermark("rt", "0 seconds").dropDuplicates("rk", "rt"), "k = rk AND rt < t2"))
      .foreach { case (right, condition) =>
        checkSplitWithoutRData(right, condition, stateful = Some(4))
      }
    // The batch answer has no dropDuplicatesWithinWatermark; r has one row for each key, so
    // dropDuplicates gives the same rows.
    checkSplitWithoutRData(in => in("r").dropDuplicatesWithinWatermark("rk"),
      "k = rk AND rt < t2", stateful = Some(4),
      batchRight = Some(in => in("r").dropDuplicates("rk")))
  }

  test("a stream-static join on the right input keeps the split") {
    // A static side that is in the plan: every copy reads the same rows.
    val dimension = (1 to 20).map(k => (k, 0L, 0L)).toDF("sk", "x", "y")
    Seq("inner", "left_outer").foreach { joinType =>
      checkSplitWithoutRData(
        in => in("r").join(dimension.select($"sk"), $"rk" === $"sk", joinType).drop("sk"),
        "k = rk AND rt < t2")
    }
  }

  test("a static relation over a path keeps the split: both copies read the same files") {
    // The static side lacks key 3 when the query starts. A file with key 3 is added before the
    // micro-batch that has rows with key 3, so rows with key 3 have a match only if a copy
    // lists the path again.
    withTempDir { dir =>
      val path = new File(dir, "static").getCanonicalPath
      (Seq(1, 2, 6, 7, 8, 9, 10) ++ (11 to 20)).toDF("sk").write.parquet(path)
      val static = spark.read.parquet(path)
      val query = (in: Inputs) => in("a").union(in("b"))
        .join(in("r").join(static, $"rk" === $"sk").drop("sk"), expr("k = rk AND rt < t2"),
          "left_semi")
        .select($"k", $"t1".cast("long"), $"t2".cast("long"))
      def scans(q: StreamExecution): Seq[FileSourceScanExec] =
        q.lastExecution.executedPlan.collect { case f: FileSourceScanExec => f }
      val addKey3 = () => Seq(3).toDF("sk").write.mode("append").parquet(path)
      val keyThree = Batch(a = Seq((3, 400L, 400L)), b = Seq((3, 300L, 500L)),
        r = Seq((3, 350L, 0L)), before = addKey3)
      val batches = Seq(warmup.head, warmup(1), lateByT1, keyThree) ++ flush
      val result = newQuery(query, batches)
      assert(result.joinsPerBatch.forall(_ == 2), result.joinsPerBatch)
      assert(visible(result.rows).contains("[1,150,400]"), result.rows)
      assert(!visible(result.rows).exists(_.startsWith("[3,")), result.rows)
      assert(visible(result.rows) === batchAnswer(query, batches))
      // A listing of the path now has key 3, so a copy that listed it again would have matched.
      assert(spark.read.parquet(path).filter($"sk" === 3).count() === 1)
      // Both copies read one relation, with one file listing: with exchange reuse, as one scan,
      // and without it, as two scans.
      Seq(("true", 1), ("false", 2)).foreach { case (reuse, scanCount) =>
        val streams = Streams()
        var found = Seq.empty[FileSourceScanExec]
        withBaseConfs("spark.sql.exchange.reuse" -> reuse) {
          testStream(query(inputs(streams.a.toDF(), streams.b.toDF(), streams.c.toDF(),
            streams.r.toDF())))(
            AddDataMemory(streams.a, Seq((1, 100L, 100L))), ProcessAllAvailable(),
            Execute { q => found = scans(q) })
        }
        assert(found.size === scanCount, (reuse, found))
        assert(found.map(f => System.identityHashCode(f.relation.location)).distinct.size === 1,
          found)
      }
    }
  }

  // Runs a new query whose right input is joined with `static`, which has the keys 1 to 20, and
  // checks that it plans 2 joins in every micro-batch and gives the batch answer.
  private def checkSplitWithStatic(static: => DataFrame): Unit = {
    val query = (in: Inputs) => in("a").union(in("b"))
      .join(in("r").join(static.select($"sk"), $"rk" === $"sk").drop("sk"),
        expr("k = rk AND rt < t2"), "left_semi")
      .select($"k", $"t1".cast("long"), $"t2".cast("long"))
    val result = checkSplit(query, allBatches, joins = 2)
    assert(visible(result.rows).contains("[1,150,400]"), result.rows)
  }

  test("static tables of every kind on the right input keep the split") {
    // Spark 4.3 plans one join per union input for these too, and each copy reads the table
    // when it executes. The check does not tell a table from a path.
    val rows = (1 to 20).map(k => (k, 0L, 0L)).toDF("sk", "x", "y")
    withTable("static_t", "static_p") {
      rows.write.saveAsTable("static_t")
      rows.withColumn("p", $"sk" % 2).write.partitionBy("p").saveAsTable("static_p")
      Seq("static_t", "static_p").foreach(table => checkSplitWithStatic(spark.table(table)))
    }
    // A file sink's output, read through its metadata log.
    withTempDir { dir =>
      val sinkPath = new File(dir, "sink").getCanonicalPath
      val input = MemoryStream[Int]
      val writer = input.toDF().toDF("sk").writeStream.format("parquet")
        .option("checkpointLocation", new File(dir, "cp").getCanonicalPath).start(sinkPath)
      input.addData(1 to 20)
      writer.processAllAvailable()
      writer.stop()
      checkSplitWithStatic(spark.read.parquet(sinkPath))
    }
    // A table of a DataSource v2 catalog.
    withSQLConf("spark.sql.catalog.testcat" -> classOf[InMemoryTableCatalog].getName) {
      withTable("testcat.ns.static_v2") {
        sql("CREATE TABLE testcat.ns.static_v2 (sk INT) USING foo")
        sql(s"INSERT INTO testcat.ns.static_v2 VALUES ${(1 to 20).map(k => s"($k)").mkString(",")}")
        checkSplitWithStatic(spark.table("testcat.ns.static_v2"))
      }
    }
    // A table of a database, read over JDBC.
    val url = "jdbc:h2:mem:splitstatic"
    val connection = java.sql.DriverManager.getConnection(url)
    try {
      connection.createStatement().executeUpdate("CREATE TABLE static_j (sk INT)")
      (1 to 20).foreach(k =>
        connection.createStatement().executeUpdate(s"INSERT INTO static_j VALUES ($k)"))
      checkSplitWithStatic(spark.read.jdbc(url, "static_j", new java.util.Properties()).toDF("sk"))
    } finally {
      connection.close()
    }
  }

  test("a static table that changes between micro-batches keeps the split, as in Spark 4.3") {
    withTable("static_c") {
      (Seq(1, 2, 6, 7, 8, 9, 10) ++ (11 to 20)).toDF("sk").write.saveAsTable("static_c")
      val query = (in: Inputs) => in("a").union(in("b"))
        .join(in("r").join(spark.table("static_c"), $"rk" === $"sk").drop("sk"),
          expr("k = rk AND rt < t2"), "left_semi")
        .select($"k", $"t1".cast("long"), $"t2".cast("long"))
      val batches = Seq(warmup.head, warmup(1), lateByT1.copy(before = () =>
        sql("INSERT INTO static_c VALUES (1)"))) ++ flush
      val result = newQuery(query, batches)
      assert(result.joinsPerBatch.forall(_ == 2), result.joinsPerBatch)
      // The copies read the table that has the key 1, and find the late row by its own input.
      assert(visible(result.rows).contains("[1,150,400]"), result.rows)
    }
  }

  test("a stream-stream join on the right input keeps the split") {
    // Each copy joins the same rows in the same micro-batches, and builds the same state. The
    // right input's join has a state of its own in each copy: 4 joins in a micro-batch.
    val batches = allBatches.map(b => if (b == lateByT1) b.copy(c = Seq((1, 350L, 0L))) else b)
    val query = (in: Inputs) => in("a").union(in("b"))
      .join(in("r").join(in("c").select($"k".as("ck"), $"t1".as("ct"))
        .withWatermark("ct", "0 seconds"), expr("rk = ck AND rt = ct")).drop("ck", "ct"),
        expr("k = rk AND rt < t2"), "left_semi")
      .select($"k", $"t1".cast("long"), $"t2".cast("long"))
    val result = newQuery(query, batches)
    assert(result.joinsPerBatch.forall(_ == 4), result.joinsPerBatch)
    assert(visible(result.rows).contains("[1,150,400]"), result.rows)
    assert(visible(result.rows).toSet.subsetOf(batchAnswer(query, batches).toSet))
  }

  test("an aggregation on the right input keeps the split, as in Spark 4.3") {
    // With one join, a left semi join over inputs that watermark different columns drops the
    // second input's on-time rows, also when the right input is an aggregation. Each copy of the
    // aggregation owns its state: 2 joins and 2 aggregations in a micro-batch.
    val query = (in: Inputs) => in("a").union(in("b"))
      .join(in("r").groupBy($"rk", $"rt").agg(count(lit(1)).as("n"), min($"rk").as("lo")),
        expr("k = rk AND rt < t2"), "left_semi")
      .select($"k", $"t1".cast("long"), $"t2".cast("long"))
    val result = newQuery(query, allBatches)
    assert(result.joinsPerBatch.forall(_ == 2), result.joinsPerBatch)
    assert(result.statefulPerBatch.forall(_ == 4), result.statefulPerBatch)
    assert(visible(result.rows).contains("[1,150,400]"), result.rows)
    assert(visible(result.rows).toSet.subsetOf(batchAnswer(query, allBatches).toSet))
    // An aggregation of doubles, or first(), which can differ between two copies, is split too,
    // as in Spark 4.3.
    val doubles = (in: Inputs) => in("a").union(in("b"))
      .join(in("r").groupBy($"rk", $"rt").agg(sum($"rk".cast("double")).as("s")),
        expr("k = rk AND rt < t2"), "left_semi")
      .select($"k", $"t1".cast("long"), $"t2".cast("long"))
    assert(newQuery(doubles, allBatches).joinsPerBatch.forall(_ == 2))
    val firstQuery = (in: Inputs) => in("a").union(in("b"))
      .join(in("r").groupBy($"rk", $"rt").agg(first($"rk").as("f")),
        expr("k = rk AND rt < t2"), "left_semi")
      .select($"k", $"t1".cast("long"), $"t2".cast("long"))
    assert(newQuery(firstQuery, allBatches).joinsPerBatch.forall(_ == 2))
  }

  test("non-deterministic expressions on the right input keep one join") {
    // For each: the same expression as a predicate of the right input gives rows that each copy
    // draws on its own.
    Seq[Column](
      substring(expr("uuid()"), 1, 1) < lit("8"),
      expr("shuffle(array(rk, rk + 1))[0] = rk"),
      rand(7L) > 0.5).foreach { predicate =>
      val query = (in: Inputs) => in("a").union(in("b"))
        .join(in("r").filter(predicate), expr("k = rk AND rt < t2"), "left_semi")
        .select($"k", $"t1".cast("long"), $"t2".cast("long"))
      val result = newQuery(query, allBatches)
      assert(result.joinsPerBatch.forall(_ == 1), (predicate, result.joinsPerBatch))
    }
  }

  // A v1 source that returns one DataFrame per part of its data, unioned, as a source does that
  // reads its data in parts, for example a change feed (a part is a list of keys).
  private class PartsSource(spark: SparkSession) extends Source {
    private val parts = ArrayBuffer[Seq[Int]]()
    override def schema: StructType =
      new StructType().add("k", IntegerType).add("t", TimestampType)
    def add(newParts: Seq[Int]*): Unit = synchronized { parts ++= newParts }
    override def getOffset: Option[Offset] = synchronized {
      if (parts.isEmpty) None else Some(LongOffset(parts.size.toLong))
    }
    override def getBatch(start: Option[Offset], end: Offset): DataFrame = synchronized {
      val from = start.map(_.asInstanceOf[LongOffset].offset.toInt).getOrElse(0)
      val to = end.asInstanceOf[LongOffset].offset.toInt
      parts.slice(from, to).map { keys =>
        val rdd = spark.sparkContext.parallelize(keys.map(k => InternalRow(k, k * 1000000L)), 1)
        spark.internalCreateDataFrame(rdd, schema, isStreaming = true)
      }.reduce(_ union _)
    }
    override def stop(): Unit = {}
  }

  test("a Union that a source returns in a micro-batch does not change the number of joins") {
    // Each case is a list of micro-batches: the parts that the source returns, and the keys of
    // the right input. The number of Union branches that the source returns changes between
    // micro-batches, 1 then 2, and 2 then 1 with the matches for the second micro-batch's keys
    // arriving there. A join per branch would fail to load its state, or lose rows.
    val cases = Seq(
      Seq((Seq(Seq(1)), Seq(1)), (Seq(Seq(2), Seq(3)), Seq(2, 3))),
      Seq((Seq(Seq(1), Seq(2, 3)), Seq(1)), (Seq(Seq(4)), Seq(2, 3, 4))))
    // The number of stream-stream left semi joins of each query: one when the source is the left
    // input, and one per input when the user unions it with another source (here without data),
    // with the watermark below the union, or on the right input only.
    Seq("the source", "a union of the source and another source",
      "a union of the source and another source, without a watermark").zipWithIndex
      .foreach {
      case (name, variant) =>
        cases.zipWithIndex.foreach { case (batches, i) =>
          val source = new PartsSource(spark)
          val right = MemoryStream[Int]
          val other = MemoryStream[Int]
          def withEventTime(df: DataFrame): DataFrame = df.toDF("k", "t")
            .withWatermark("t", "0 seconds")
          val sourceDf: DataFrame = Dataset.ofRows(spark, StreamingExecutionRelation(source, spark))
          val otherDf = other.toDF().select($"value", timestamp_seconds($"value"))
          val left = variant match {
            case 0 | 1 => withEventTime(sourceDf)
            case _ => sourceDf.union(otherDf.toDF("k", "t"))
          }
          val otherSide = withEventTime(otherDf)
          val rightSide = right.toDF()
            .select($"value".as("k2"), timestamp_seconds($"value").as("t2"))
            .withWatermark("t2", "0 seconds")
          val table = s"parts_source_${variant}_$i"
          withBaseConfs() {
            val query = (if (variant == 1) left.union(otherSide) else left)
              .join(rightSide, expr("k = k2 AND t >= t2 AND t <= t2 + interval 1 seconds"),
                "left_semi").select($"k")
              .writeStream.format("memory").queryName(table).outputMode("append").start()
            try {
              batches.foreach { case (parts, rightKeys) =>
                source.add(parts: _*)
                right.addData(rightKeys: _*)
                query.processAllAvailable()
                assert(query.exception.isEmpty, (name, i, query.exception))
                val joins = streamingJoins(query.asInstanceOf[StreamingQueryWrapper].streamingQuery)
                assert(joins === (if (variant == 0) 1 else 2), (name, i))
              }
            } finally {
              query.stop()
            }
            val expected = batches.flatMap(_._1).flatten.sorted
            assert(spark.table(table).collect().map(_.getInt(0)).sorted.toSeq === expected,
              (name, i))
          }
        }
    }
  }

  test("a union input that is a stream-stream join keeps one join, as before") {
    // A split semi join would be pushed below the input's join, also for a full outer join, which
    // the not-null filter that the semi join's condition gives a's columns narrows to a left
    // outer join. The split semi join would evict a by t2
    // while the input's join drops a's late rows by t1, and the new query would fail when its
    // first micro-batch is planned with STREAM_STREAM_JOIN_OUTPUT_WATERMARK_NO_CUTOFF. One join
    // over the union runs, as before, and finds b's row by its own t2.
    val mirrored = (warmup ++ Seq(lateByT1) ++ flush).map { batch =>
      batch.copy(c = batch.a.map { case (k, _, t) => (k, 0L, t) })
    }
    Seq("inner", "left_outer", "full_outer").foreach { joinType =>
      val query = semi("k = rk AND rt < t2", in => {
        val c = in("c").select($"k".as("ck"), $"t2".as("ct2")).withWatermark("ct2", "0 seconds")
        in("a").join(c, expr("k = ck AND ct2 >= t1 - interval 1000 seconds AND ct2 <= t1"),
          joinType).select($"k", $"t1", $"t2").union(in("b"))
      }) _
      val result = newQuery(query, mirrored)
      // The join of the input, and one semi join.
      assert(result.joinsPerBatch.forall(_ == 2), (joinType, result.joinsPerBatch))
      assert(visible(result.rows) === batchAnswer(query, mirrored), joinType)
      assert(visible(result.rows).contains("[1,150,400]"), (joinType, result.rows))
    }
  }

  // A stream-stream join of x with the union, and the left semi join of that with r, with no
  // select after it: b keeps its watermarked column t2 in its output. The split semi join would
  // be pushed below the join onto the union and evict b by t1, which the join condition bounds,
  // while the join drops late rows by t1 of a, so planning the first micro-batch would fail with
  // STREAM_STREAM_JOIN_OUTPUT_WATERMARK_NO_CUTOFF.EVICTED_BY_ANOTHER_COLUMN, where one join runs.
  // The query checks the plan that splits the join when it starts, and keeps one join then.
  for (joinType <- Seq("inner", "left_outer", "right_outer", "full_outer");
      unionFirst <- Seq(false, true)) {
    test(s"a $joinType join with the union ${if (unionFirst) "first" else "second"} between " +
        "the left semi join and the union keeps one join") {
      val query = (in: Inputs) => {
        val x = in("c").select($"k".as("xk"), $"t1".as("xt")).withWatermark("xt", "0 seconds")
        val union = in("a").union(in("b"))
        val condition = expr(
          "xk = k AND xt BETWEEN t1 - interval 100 seconds AND t1 + interval 100 seconds")
        val joined = if (unionFirst) {
          union.join(x, condition, joinType)
        } else {
          x.join(union, condition, joinType)
        }
        joined.join(in("r"), expr("k = rk AND rt < t1"), "left_semi")
      }
      val batches = Seq(
        Batch(a = Seq((1, 100L, 100L)), b = Seq((1, 100L, 100L)), c = Seq((1, 100L, 100L)),
          r = Seq((1, 90L, 0L))),
        Batch(a = Seq((1, 150L, 150L)), b = Seq((1, 150L, 150L)), c = Seq((1, 150L, 150L)),
          r = Seq((1, 140L, 0L))))
      val result = newQuery(query, batches)
      // The join above the union and one semi join.
      assert(result.joinsPerBatch.forall(_ == 2), (joinType, result.joinsPerBatch))
      assert(visible(result.rows).toSet.subsetOf(batchAnswer(query, batches).toSet),
        (joinType, result.rows))
      if (joinType == "inner") {
        assert(visible(result.rows) === batchAnswer(query, batches))
        assert(visible(result.rows).nonEmpty)
      }
    }
  }

  private val splitKey = SQLConf.CAN_PUSH_STATEFUL_LEFT_SEMI_JOIN_THROUGH_STREAMING_UNION.key

  private def recordedSplit(checkpoint: File): Option[String] = {
    val offsetLog = new OffsetSeqLog(spark, new File(checkpoint, "offsets").getCanonicalPath)
    offsetLog.getLatest().get._2.metadataOpt.get.conf.get(splitKey)
  }

  // Registers the inputs as the views `a_v`, `b_v` and `r_v`, for a query in SQL.
  private def sqlQuery(sql: String)(in: Inputs): DataFrame = {
    in("a").createOrReplaceTempView("a_v")
    in("b").createOrReplaceTempView("b_v")
    in("r").createOrReplaceTempView("r_v")
    spark.sql(sql)
  }

  // The micro-batches of the aggregation tests: r has no data in the second and the fourth one,
  // and a's and b's aggregations emit their rows when the later keys move the watermarks.
  private val aggBatches = Seq(
    Batch(a = Seq((8, 200L, 200L)), b = Seq((9, 0L, 200L)),
      r = Seq((7, 200L, 0L), (9, 200L, 0L))),
    // r has no data.
    Batch(a = Seq((6, 210L, 210L)), b = Seq((2, 0L, 210L))),
    Batch(a = Seq((3, 220L, 220L)), b = Seq((4, 0L, 220L)), r = Seq((3, 220L, 0L))),
    // r has no data.
    Batch(a = Seq((5, 230L, 230L)), b = Seq((1, 0L, 230L)))) ++ flush

  private val aggregateKey = SQLConf.CAN_PUSH_STATEFUL_JOIN_THROUGH_STREAMING_AGGREGATE.key

  private val aggregations = (in: Inputs) => in("a").groupBy($"k", $"t1")
    .agg(count(lit(1)).as("n"))
    .union(in("b").groupBy($"k", $"t2").agg(count(lit(1)).as("n")))
    .join(in("r"), expr("k = rk AND t1 = rt"), "left_semi")
    .select($"k", $"t1".cast("long"), $"n")

  test("a union input that is a streaming aggregation is split, also when r has no data") {
    // The Aggregate case of PushDownLeftSemiAntiJoin moves a stateful join below an aggregate
    // only when the query allows it (SPARK-63142), so a micro-batch in which r has no data, and
    // its plan is an empty relation that can be broadcast, does not move a split join below its
    // aggregation, and the stateful operators do not change between micro-batches.
    val result = newQuery(aggregations, aggBatches)
    // Two aggregations and two joins in every micro-batch.
    assert(result.joinsPerBatch.forall(_ == 2), result.joinsPerBatch)
    assert(result.statefulPerBatch.forall(_ == 4), result.statefulPerBatch)
    assert(visible(result.rows) === batchAnswer(aggregations, aggBatches))
    assert(visible(result.rows).contains("[9,200,1]"), result.rows)
    assert(visible(result.rows).contains("[3,220,1]"), result.rows)
  }

  test("a union input that is a streaming aggregation keeps one join when a join can move " +
      "below an aggregation") {
    // The split join would reach the Aggregate case in a micro-batch in which r has no data, so
    // the query keeps one join over the union, as before, and runs.
    val result = newQuery(aggregations, aggBatches, aggregateKey -> "true")
    assert(result.joinsPerBatch.forall(_ == 1), result.joinsPerBatch)
    assert(result.statefulPerBatch.forall(_ == 3), result.statefulPerBatch)
    assert(visible(result.rows).toSet.subsetOf(batchAnswer(aggregations, aggBatches).toSet),
      result.rows)
  }

  test("a query that kept one join over aggregations restarts with one join and finds the " +
      "rows that wait for r") {
    withTempDir { dir =>
      val streams = Streams()
      // r's rows for (3, 100) and (9, 100) wait in the join. a's and b's aggregations of these
      // keys emit their rows in the first micro-batch after the restart, when the watermark has
      // passed 100, and the rows meet the waiting rows of r.
      val first = Seq(
        Batch(a = Seq((3, 100L, 100L)), b = Seq((9, 0L, 100L)),
          r = Seq((3, 100L, 0L), (9, 100L, 0L))))
      val second = Seq(
        Batch(a = Seq((50, 200L, 200L)), b = Seq((60, 0L, 200L)), r = Seq((70, 200L, 0L))))
      withBaseConfs(aggregateKey -> "true") {
        val written = run(aggregations, streams, first, Some(dir.getCanonicalPath))
        assert(written.joinsPerBatch.forall(_ == 1), written.joinsPerBatch)
      }
      assert(recordedSplit(dir) === Some("false"))
      // The restart has the default confs, and the checkpoint keeps its one join.
      withBaseConfs() {
        val restarted = run(aggregations, streams, second, Some(dir.getCanonicalPath))
        assert(restarted.joinsPerBatch.forall(_ == 1), restarted.joinsPerBatch)
        assert(visible(restarted.rows).toSet === Set("[3,100,1]", "[9,100,1]"), restarted.rows)
      }
    }
  }

  test("a left semi join without a union does not make the join over a union keep one join") {
    // The second join has a non-deterministic right input, which only matters for a join over a
    // union: it has nothing to split, so the query records true and splits the first join.
    val query = (in: Inputs) => {
      val overUnion = in("a").union(in("b"))
        .join(in("r"), expr("k = rk AND rt < t2"), "left_semi")
      val single = in("a").join(in("r").filter(rand() > 0.5), expr("k = rk AND rt < t2"),
        "left_semi")
      overUnion.union(single).select($"k", $"t1".cast("long"), $"t2".cast("long"))
    }
    withTempDir { dir =>
      withBaseConfs() {
        val result = run(query, Streams(), warmup, Some(dir.getCanonicalPath))
        // Two joins for the first, and one for the second.
        assert(result.joinsPerBatch.forall(_ == 3), result.joinsPerBatch)
      }
      assert(recordedSplit(dir) === Some("true"))
    }
  }

  test("a SQL DISTINCT union input is split, and keeps one join when a join can move below " +
      "an aggregation") {
    // A SQL `SELECT DISTINCT` is a Distinct in the analyzed plan, and an aggregation in the
    // optimized plan. Only when the query allows a stateful join below an aggregation would a
    // split semi join move below it in a micro-batch in which r has no data, and the query would
    // fail to load its state (CANNOT_LOAD_STATE_STORE).
    withTempView("a_v", "b_v", "r_v") {
      val query = sqlQuery(
        """SELECT u.k, u.t1 FROM
          |  (SELECT DISTINCT k, t1 FROM a_v UNION ALL SELECT DISTINCT k, t2 FROM b_v) u
          |LEFT SEMI JOIN r_v ON u.k = r_v.rk AND u.t1 = r_v.rt""".stripMargin) _
      val split = newQuery(query, aggBatches)
      assert(split.joinsPerBatch.forall(_ == 2), split.joinsPerBatch)
      assert(visible(split.rows) === batchAnswer(query, aggBatches))
      val one = newQuery(query, aggBatches, aggregateKey -> "true")
      assert(one.joinsPerBatch.forall(_ == 1), one.joinsPerBatch)
      assert(visible(one.rows).toSet.subsetOf(batchAnswer(query, aggBatches).toSet), one.rows)
    }
  }

  test("a CTE in SQL is judged like the same query without it") {
    withTempView("a_v", "b_v", "r_v") {
      // The right input is a CTE reference: it is inlined before the copy check, so the join is
      // split, and b's row, which is late by t1 but on time by its own t2, is joined.
      val rightInCte = sqlQuery(
        """WITH r AS (SELECT rk, rt FROM r_v WHERE rk > 0)
          |SELECT k, CAST(t1 AS BIGINT) AS t1, CAST(t2 AS BIGINT) AS t2 FROM
          |  (SELECT k, t1, t2 FROM a_v UNION ALL SELECT k, t1, t2 FROM b_v) u
          |LEFT SEMI JOIN r ON u.k = r.rk AND r.rt < u.t2""".stripMargin) _
      val result = checkSplit(rightInCte, allBatches, joins = 2)
      assert(visible(result.rows).contains("[1,150,400]"), result.rows)
      // A union input that is a streaming aggregation in a CTE is not hidden by the reference: it
      // is split by default, and keeps one join when a join can move below an aggregation.
      val aggregateInCte = sqlQuery(
        """WITH ga AS (SELECT k, t1, count(*) AS n FROM a_v GROUP BY k, t1),
          |     gb AS (SELECT k, t2, count(*) AS n FROM b_v GROUP BY k, t2)
          |SELECT u.k, u.t1, u.n FROM
          |  (SELECT k, t1, n FROM ga UNION ALL SELECT k, t2, n FROM gb) u
          |LEFT SEMI JOIN r_v ON u.k = r_v.rk AND u.t1 = r_v.rt""".stripMargin) _
      val aggregates = newQuery(aggregateInCte, aggBatches)
      assert(aggregates.joinsPerBatch.forall(_ == 2), aggregates.joinsPerBatch)
      assert(visible(aggregates.rows) === batchAnswer(aggregateInCte, aggBatches))
      val one = newQuery(aggregateInCte, aggBatches, aggregateKey -> "true")
      assert(one.joinsPerBatch.forall(_ == 1), one.joinsPerBatch)
    }
  }

  // The right input r has the key 1 in each of three micro-batches, and a has the row for 1 in the
  // first one. A split semi join that moved onto the static side would output the static row in
  // each of them, and the stream-stream join above it the row of a each time.
  for (joinType <- Seq("inner", "left_outer")) {
    test(s"a union input that is a stream-static $joinType join keeps one join") {
      val static = Seq((1, 100L)).toDF("sk", "sv")
        .select($"sk", timestamp_seconds($"sv").as("st"))
      val query = (in: Inputs) => {
        val joined = in("a-").join(static, $"k" === $"sk", joinType)
          .select($"sk".as("k"), $"st".as("t1"), $"t2")
        joined.union(in("b")).join(in("r"), expr("k = rk AND t1 = rt"), "left_semi")
          .select($"k", $"t1".cast("long"), $"t2".cast("long"))
      }
      val batches = Seq(
        Batch(a = Seq((1, 0L, 100L)), r = Seq((1, 100L, 0L))),
        Batch(r = Seq((1, 100L, 0L))),
        Batch(r = Seq((1, 100L, 0L))))
      val result = newQuery(query, batches)
      assert(result.joinsPerBatch.forall(_ == 1), result.joinsPerBatch)
      assert(visible(result.rows) === batchAnswer(query, batches))
      assert(visible(result.rows).size === 1, result.rows)
    }
  }

  // A union input that reads a static table in a LATERAL subquery or a correlated scalar
  // subquery: each micro-batch's optimizer rewrites it into a join with the table, which the
  // analyzed plan does not show as a join, so the split semi join could move onto the table
  // and output its row in each micro-batch in which r has the key.
  Seq(
    "a LATERAL subquery" ->
      """SELECT a_nw.k, l.st AS t1, a_nw.t2 FROM a_nw,
        |  LATERAL (SELECT st FROM dim_v WHERE dim_v.sk = a_nw.k) l""",
    "a correlated scalar subquery" ->
      """SELECT a_nw.k, (SELECT max(st) FROM dim_v WHERE dim_v.sk = a_nw.k) AS t1, a_nw.t2
        |  FROM a_nw""").foreach { case (name, input) =>
    test(s"a union input with $name over a static table keeps one join") {
      Seq((1, 100L)).toDF("sk", "sv").select($"sk", timestamp_seconds($"sv").as("st"))
        .createOrReplaceTempView("dim_v")
      val query = (in: Inputs) => {
        in("a-").createOrReplaceTempView("a_nw")
        in("b").createOrReplaceTempView("b_v")
        in("r").createOrReplaceTempView("r_v")
        spark.sql(
          s"""SELECT u.k, CAST(u.t1 AS BIGINT), CAST(u.t2 AS BIGINT) FROM (
             |  ${input.stripMargin}
             |  UNION ALL SELECT k, t1, t2 FROM b_v) u
             |LEFT SEMI JOIN r_v ON u.k = r_v.rk AND u.t1 = r_v.rt""".stripMargin)
      }
      val batches = Seq(
        Batch(a = Seq((1, 0L, 100L)), r = Seq((1, 100L, 0L))),
        Batch(r = Seq((1, 100L, 0L))),
        Batch(r = Seq((1, 100L, 0L))))
      val result = newQuery(query, batches)
      assert(result.joinsPerBatch.forall(_ == 1), result.joinsPerBatch)
      assert(visible(result.rows) === batchAnswer(query, batches))
      assert(visible(result.rows).size === 1, result.rows)
    }
  }

  test("a union of static tables outside the streaming union does not keep one join") {
    // The static side of the stream-static join is a union of two tables. No input of the
    // streaming union reads a static relation, so the query splits, as with one static table.
    val dimA = Seq(1).toDF("sk")
    val dimB = Seq(2).toDF("sk")
    val withUnion = (in: Inputs) => in("a").union(in("b"))
      .join(dimA.union(dimB), $"k" === $"sk")
      .join(in("r"), expr("k = rk AND rt < t2"), "left_semi")
      .select($"k", $"t1".cast("long"), $"t2".cast("long"))
    val result = checkSplit(withUnion, allBatches, joins = 2)
    assert(visible(result.rows).contains("[1,150,400]"), result.rows)
  }

  test("a query that lets the optimizer prune a union input without data keeps one join") {
    // With the setting, PropagateEmptyRelation removes a union input that has no data in a
    // micro-batch before the split, so the split would plan another number of joins in each
    // micro-batch. b declares no watermark, so its branch is not kept by a watermark, and has no
    // data in the second micro-batch.
    val query = semi("k = rk AND rt < t1", in => in("a").union(in("b-"))) _
    val batches = Seq(
      Batch(a = Seq((8, 200L, 200L)), b = Seq((9, 0L, 200L)), r = Seq((7, 200L, 0L))),
      // b has no data.
      Batch(a = Seq((6, 210L, 210L)), r = Seq((9, 150L, 0L))),
      Batch(a = Seq((3, 220L, 220L)), b = Seq((4, 0L, 220L)), r = Seq((3, 150L, 0L)))) ++ flush
    val pruneKey = SQLConf.PROPAGATE_EMPTY_RELATION_CAN_PRUNE_STREAMING_UNION_CHILDREN.key
    withTempDir { dir =>
      withBaseConfs(pruneKey -> "true") {
        val result = run(query, Streams(), batches, Some(dir.getCanonicalPath))
        assert(result.joinsPerBatch.forall(_ == 1), result.joinsPerBatch)
        assert(visible(result.rows).toSet.subsetOf(batchAnswer(query, batches).toSet), result.rows)
      }
      assert(recordedSplit(dir) === Some("false"))
    }
    // Without the setting, the same query splits.
    val split = newQuery(query, batches)
    assert(split.joinsPerBatch.forall(_ == 2), split.joinsPerBatch)
  }

  test("a right input with a generator is copied: one join per union input") {
    val query = (in: Inputs) => {
      // The generator runs before the watermark of the right input.
      val right = in("raw-r").select($"k".as("rk"), timestamp_seconds($"s1").as("rt"),
        explode(array(lit(1), lit(2))).as("e")).select($"rk", $"rt")
        .withWatermark("rt", "0 seconds")
      in("a").union(in("b")).join(right, expr("k = rk AND rt < t2"), "left_semi")
        .select($"k", $"t1".cast("long"), $"t2".cast("long"))
    }
    withTempDir { dir =>
      withBaseConfs() {
        val result = run(query, Streams(), allBatches, Some(dir.getCanonicalPath))
        assert(result.joinsPerBatch.forall(_ == 2), result.joinsPerBatch)
        assert(visible(result.rows) === batchAnswer(query, allBatches))
        assert(visible(result.rows).contains("[1,150,400]"), result.rows)
      }
      assert(recordedSplit(dir) === Some("true"))
    }
  }

  test("a right input with a subquery over a ranked static table keeps one join") {
    // The subquery holds a window function, and each split join would get its own copy of it, so
    // the copies could give different rows.
    withTempView("a_v", "b_v", "r_v", "s_v") {
      Seq((1, 1), (2, 2)).toDF("sk", "sv")
        .withColumn("rn", row_number().over(org.apache.spark.sql.expressions.Window.orderBy("sv")))
        .createOrReplaceTempView("s_v")
      val query = sqlQuery(
        """SELECT k, CAST(t1 AS BIGINT) AS t1, CAST(t2 AS BIGINT) AS t2 FROM
          |  (SELECT * FROM a_v UNION ALL SELECT * FROM b_v) u
          |LEFT SEMI JOIN
          |  (SELECT * FROM r_v WHERE rk IN (SELECT sk FROM s_v WHERE rn > 0)) r
          |ON u.k = r.rk AND r.rt < u.t2""".stripMargin) _
      withTempDir { dir =>
        withBaseConfs() {
          val result = run(query, Streams(), warmup, Some(dir.getCanonicalPath))
          assert(result.joinsPerBatch.forall(_ == 1), result.joinsPerBatch)
        }
        assert(recordedSplit(dir) === Some("false"))
      }
    }
  }

  test("a right input with a typed map or a window function keeps one join") {
    val mapped = (in: Inputs) => {
      val right = in("raw-r").as[(Int, Long, Long)].map(identity).toDF("rk", "s1", "s2")
        .select($"rk", timestamp_seconds($"s1").as("rt")).withWatermark("rt", "0 seconds")
      in("a").union(in("b")).join(right, expr("k = rk AND rt < t2"), "left_semi")
        .select($"k", $"t1".cast("long"), $"t2".cast("long"))
    }
    val ranked = (in: Inputs) => {
      val batch = Seq((1, 1), (2, 2)).toDF("sk", "sv")
        .withColumn("rn", row_number().over(org.apache.spark.sql.expressions.Window.orderBy("sv")))
      val right = in("r").join(batch, $"rk" === $"sk").select($"rk", $"rt", $"rn")
      in("a").union(in("b")).join(right, expr("k = rk AND rt < t2"), "left_semi")
        .select($"k", $"t1".cast("long"), $"t2".cast("long"))
    }
    Seq("typed map" -> mapped, "window function" -> ranked).foreach { case (name, query) =>
      withTempDir { dir =>
        withBaseConfs() {
          val result = run(query, Streams(), warmup, Some(dir.getCanonicalPath))
          assert(result.joinsPerBatch.forall(_ == 1), (name, result.joinsPerBatch))
        }
        assert(recordedSplit(dir) === Some("false"), name)
      }
    }
  }

  test("keeps one join across a restart") {
    val query = (in: Inputs) => in("a").union(in("b"))
      .join(in("r").filter(rand() > -1.0), expr("k = rk AND rt < t2"), "left_semi")
      .select($"k", $"t1".cast("long"), $"t2".cast("long"))
    withTempDir { dir =>
      val streams = Streams()
      Seq(warmup, Seq(lateByT1) ++ flush).foreach { batches =>
        withBaseConfs() {
          val result = run(query, streams, batches, Some(dir.getCanonicalPath))
          assert(result.joinsPerBatch.forall(_ == 1), result.joinsPerBatch)
        }
      }
      val offsetLog = new OffsetSeqLog(spark, new File(dir, "offsets").getCanonicalPath)
      val key = SQLConf.CAN_PUSH_STATEFUL_LEFT_SEMI_JOIN_THROUGH_STREAMING_UNION.key
      assert(offsetLog.getLatest().get._2.metadataOpt.get.conf.get(key) === Some("false"))
    }
  }

  test("a union of a join with itself under a dedup, with a random column") {
    // Each copy of the join would draw its own random column, so RemoveNoopUnion keeps one of the
    // two equal children of the Union: one join and one row for each key, as in the batch answer.
    val batches = Seq(Batch(a = (1 to 100).map(k => (k, 300L, 300L)),
      r = (1 to 100).map(k => (k, 250L, 0L)))) ++ flush.map(_.copy(b = Nil))
    val query = (in: Inputs) => {
      val joined = in("a").join(in("r"), expr("k = rk AND rt < t1"), "inner")
        .select($"k", (rand() > 0.5).as("flag"))
      joined.union(joined).dropDuplicates("k", "flag")
    }
    val result = newQuery(query, batches)
    assert(result.joinsPerBatch.forall(_ == 1), result.joinsPerBatch)
    def keys(rows: Seq[String]): Seq[String] = rows.map(_.takeWhile(_ != ','))
    val streamed = keys(visible(result.rows))
    assert(streamed.distinct.size === streamed.size)
    assert(streamed.sorted === keys(batchAnswer(query, batches)).sorted)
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
          var written = 0
          (warmup :+ lateByT1).zipWithIndex.foreach { case (batch, i) =>
            Seq("a" -> batch.a, "b" -> batch.b, "r" -> batch.r).foreach { case (n, rows) =>
              if (rows.nonEmpty) {
                // Write the file outside the directory that the source lists, and move it in
                // when it is complete, so that a trigger never reads a half-written file.
                val staged = new File(dir, s"staged-$n-$i.json").toPath
                Files.writeString(staged, rows.map {
                  case (k, s1, s2) => s"""{"k":$k,"s1":$s1,"s2":$s2}"""
                }.mkString("\n"))
                Files.move(staged, new File(in(n), s"part-$i.json").toPath,
                  StandardCopyOption.ATOMIC_MOVE)
              }
            }
            written += batch.a.size + batch.b.size + batch.r.size
            q.processAllAvailable()
            checkSources(q.asInstanceOf[StreamingQueryWrapper].streamingQuery)
            // The files of an iteration can be read over two micro-batches, so count the rows of
            // every micro-batch so far, which are each read once.
            assert(q.recentProgress.flatMap(_.sources).map(_.numInputRows).sum === written)
          }
          assert(spark.table("left_semi_union_file_sources").collect().map(_.toString)
            .contains("[1,150,400]"))
        } finally {
          q.stop()
        }
      }
    }
  }

  // Restarts the query from a checkpoint resource that Spark 4.3.0 wrote with 5 shuffle
  // partitions and the HDFS state store, through the two warm-up micro-batches.
  private def restartFrom43Checkpoint(): Run = {
    val resource = getClass.getResource(
      "/structured-streaming/checkpoint-version-4.3.0-left-semi-join-union/").toURI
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
    val result = restartFrom43Checkpoint()
    assert(result.joinsPerBatch.forall(_ == 2), result.joinsPerBatch)
    assert(visible(result.rows) === Seq("[1,150,400]"))
  }

  test("restarts from a checkpoint with one join over the union") {
    // A build with SPARK-62478 wrote such a checkpoint: its offset log records
    // canPushStatefulJoinThroughStreamingUnion as false, and has no
    // canPushStatefulLeftSemiJoinThroughStreamingUnion, which it reads as false. The plan keeps
    // its one join, and that join keeps judging b's rows by a's watermarked column.
    val key = SQLConf.CAN_PUSH_STATEFUL_LEFT_SEMI_JOIN_THROUGH_STREAMING_UNION.key
    withTempDir { checkpoint =>
      val streams = Streams()
      withBaseConfs(key -> "false") {
        val written = run(semi("k = rk AND rt < t2"), streams, warmup,
          Some(checkpoint.getCanonicalPath))
        assert(written.joinsPerBatch.forall(_ == 1), written.joinsPerBatch)
      }
      removeConfFromOffsetLog(checkpoint, key, "false")
      withBaseConfs() {
        val result = run(semi("k = rk AND rt < t2"), streams, Seq(lateByT1) ++ flush,
          Some(checkpoint.getCanonicalPath))
        assert(result.joinsPerBatch.forall(_ == 1), result.joinsPerBatch)
        assert(visible(result.rows).isEmpty, result.rows)
      }
    }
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
    // Right and full outer joins on `k = rk AND t1 = rt`, which equates the first input's t1, run
    // as one join in every micro-batch, and b's row, which is on time by its own t2 but late by
    // t1, is not joined.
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
