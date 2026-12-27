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

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation
import org.apache.spark.sql.classic.{Dataset, SparkSession}
import org.apache.spark.sql.execution.streaming.{Offset, Source}
import org.apache.spark.sql.execution.streaming.checkpointing.OffsetSeqLog
import org.apache.spark.sql.execution.streaming.operators.stateful.StateStoreWriter
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinExec
import org.apache.spark.sql.execution.streaming.runtime.{LongOffset, MemoryStream, StreamExecution, StreamingExecutionRelation, StreamingQueryWrapper}
import org.apache.spark.sql.execution.streaming.sources.MemorySink
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{IntegerType, StructType}
import org.apache.spark.tags.StreamingSQLTest

/**
 * SPARK-63113: the plan that replaces a source without data in a micro-batch names the source, so
 * that stateful children of a streaming Union over different sources are not equal plans in a
 * micro-batch in which their sources have no data, and RemoveNoopUnion does not remove one of
 * them: it would change the stateful operators from one micro-batch to the next. The cases check:
 *  - the joins case: the rows against the batch answer of the same query, and the joins in every
 *    micro-batch;
 *  - the deduplications case, the non-deterministic stateless input case and the limits case: the
 *    rows against the batch answer, and the stateful operators in every micro-batch;
 *  - the v1 sources case and the copies of one source case: the stateful operators in every
 *    micro-batch, and the rows against fixed values (the copies case checks only their number);
 *  - the restart case: the stateful operators in every micro-batch, and the value of the conf that
 *    the checkpoint records, with no comparison of rows.
 * The cases that assert kept stateful operators or joins pin the conf to false, except the first
 * run of the restart case, which reads its default to check the value that a new query records,
 * and the limits case also pins `canRemoveStreamingLimit` to false.
 */
@StreamingSQLTest
class StreamingUnionStatefulChildrenSuite extends StreamTest {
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

  // The inputs of a query, by name: "a" on t1, "c", "a-" and "b-" without a watermark, and "r" on
  // rt.
  private type Inputs = String => DataFrame

  private def inputs(a: DataFrame, b: DataFrame, c: DataFrame, r: DataFrame): Inputs = {
    def side(df: DataFrame) = df.toDF("k", "s1", "s2")
      .select($"k", timestamp_seconds($"s1").as("t1"), timestamp_seconds($"s2").as("t2"))
    Map(
      "a" -> side(a).withWatermark("t1", "0 seconds"),
      "a-" -> side(a),
      "b-" -> side(b),
      "c" -> side(c),
      "r" -> side(r).select($"k".as("rk"), $"t1".as("rt")).withWatermark("rt", "0 seconds"))
  }

  private val flush = Seq(
    Batch(a = Seq((-1, 5000L, 5000L)), b = Seq((-2, 0L, 5000L)), r = Seq((-4, 5000L, 0L))),
    Batch(a = Seq((-5, 6000L, 6000L)), b = Seq((-6, 0L, 6000L)), r = Seq((-8, 6000L, 0L))))
  // For a query that reads c too.
  private val flushWithC = flush.zip(Seq(-3, -7)).map { case (b, k) =>
    b.copy(c = Seq((k, 0L, b.a.head._2)))
  }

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
        Seq(StreamProgressLockedActions(added),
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
    withBaseConfs((key -> "false") +: confs: _*) {
      result = run(query, Streams(), batches, checkpoint = None)
    }
    result
  }

  // Runs a new query and checks it against the batch answer, with `joins` joins in every
  // micro-batch.
  private def checkJoins(query: Inputs => DataFrame, batches: Seq[Batch], joins: Int): Run = {
    val result = newQuery(query, batches)
    assert(result.joinsPerBatch.forall(_ == joins), result.joinsPerBatch)
    assert(visible(result.rows) === batchAnswer(query, batches))
    result
  }

  // A v1 source whose batch plan is `wrap(rows)`, for example with a sample or a non-deterministic
  // filter in the micro-batches in which it has data.
  private class WrappedSource(spark: SparkSession, wrap: DataFrame => DataFrame) extends Source {
    private val data = ArrayBuffer[Int]()
    override def schema: StructType = new StructType().add("k", IntegerType)
    def add(ks: Int*): Unit = synchronized { data ++= ks }
    override def getOffset: Option[Offset] = synchronized {
      if (data.isEmpty) None else Some(LongOffset(data.size.toLong))
    }
    override def getBatch(start: Option[Offset], end: Offset): DataFrame = synchronized {
      val from = start.map(_.asInstanceOf[LongOffset].offset.toInt).getOrElse(0)
      val rdd = spark.sparkContext.parallelize(
        data.slice(from, end.asInstanceOf[LongOffset].offset.toInt).map(i => InternalRow(i)).toSeq,
        1)
      wrap(spark.internalCreateDataFrame(rdd, schema, isStreaming = true))
    }
    override def stop(): Unit = {}
  }

  private val key = SQLConf.REMOVE_NOOP_UNION_CAN_REMOVE_STATEFUL_STREAMING_CHILDREN.key

  private def recorded(checkpoint: File, key: String): Option[String] = {
    val offsetLog = new OffsetSeqLog(spark, new File(checkpoint, "offsets").getCanonicalPath)
    offsetLog.getLatest().get._2.metadataOpt.get.conf.get(key)
  }

  // Runs a query that unions the deduplicated `sources`, under a deduplication, and returns the
  // rows, and the stateful operators in each micro-batch. A micro-batch adds the keys that it
  // lists, to the source of the hundred that each key is in. With `dedupSelf`, the first source
  // is in the union twice.
  private def runSources(
      sources: Seq[WrappedSource],
      queryName: String,
      micro: Seq[Seq[Int]],
      dedupSelf: Boolean = false): (Seq[Int], Seq[Int]) = {
    var result: (Seq[Int], Seq[Int]) = null
    withSQLConf(key -> "false") {
      val children = sources.map { source =>
        Dataset.ofRows(spark, StreamingExecutionRelation(source, spark)).dropDuplicates("k")
      }
      val unioned = if (dedupSelf) children.head +: children else children
      val query = unioned.reduce(_ union _).dropDuplicates("k").writeStream.format("memory")
        .queryName(queryName).outputMode("append").start()
      val operators = ArrayBuffer[Int]()
      try {
        micro.foreach { added =>
          added.foreach { k => sources(k / 100).add(k) }
          query.processAllAvailable()
          operators += query.asInstanceOf[StreamingQueryWrapper].streamingQuery
            .lastExecution.executedPlan.collect { case s: StateStoreWriter => s }.size
        }
        assert(query.exception.isEmpty, query.exception)
      } finally {
        query.stop()
      }
      result = (spark.table(queryName).collect().map(_.getInt(0)).sorted.toSeq, operators.toSeq)
    }
    result
  }

  // Keys 0 to 99 go to the first source, 100 to 199 to the second, and 200 to 299 to the third.
  private val sourceMicroBatches = Seq(Seq(1, 101, 201), Seq(202), Seq(2, 203), Seq(204))

  test("v1 sources without data in a micro-batch keep their deduplications") {
    // a and b have no data in the second and the fourth micro-batch, and c drives them.
    def sources: Seq[WrappedSource] = Seq.fill(3)(new WrappedSource(spark, identity))
    val (rows, operators) = runSources(sources, "v1_sources", sourceMicroBatches)
    // Three deduplications of the inputs and one of the union in every micro-batch.
    assert(operators.forall(_ == 4), operators)
    assert(rows === Seq(1, 2, 101, 201, 202, 203, 204).sorted)
  }

  test("copies of one source are still merged, with a sample or a non-deterministic filter") {
    // The union of a deduplicated source with itself and another source, under a deduplication.
    // The copies are equal plans in every micro-batch, also when the source is a sample or a
    // non-deterministic filter in the micro-batches in which it has data, so the query keeps one
    // copy, as before.
    Seq[(String, DataFrame => DataFrame)](
      ("plain", identity),
      ("sample", _.sample(withReplacement = false, 0.9999, seed = 42L)),
      ("non-deterministic filter", _.filter(rand() >= 0))).foreach { case (name, wrap) =>
      val first = new WrappedSource(spark, wrap)
      val second = new WrappedSource(spark, identity)
      val (rows, operators) = runSources(Seq(first, second), s"copies_${name.hashCode.abs}",
        Seq(Seq(1, 101), Seq(102), Seq(2, 103), Seq(104)), dedupSelf = true)
      // One deduplication of the first source, one of the second, and one of the union.
      assert(operators.forall(_ == 3), (name, operators))
      assert(rows.size >= 6, (name, rows))
    }
  }

  test("a non-deterministic stateless input does not change the stateful operators") {
    // c is stateless. A non-deterministic filter or column on it must not change what the query
    // does with a and b, which were equal plans before the change in a micro-batch in which only
    // c has data.
    Seq[(String, DataFrame => DataFrame)](
      ("filter", _.filter(rand() >= 0)),
      ("uuid column", _.withColumn("u", expr("uuid()")).drop("u"))).foreach {
      case (name, nonDeterministic) =>
        val dedups = (in: Inputs) => in("a-").dropDuplicates("k", "t1")
          .union(in("b-").dropDuplicates("k", "t1")).union(nonDeterministic(in("c")))
          .dropDuplicates("k").select($"k", $"t1".cast("long"), $"t2".cast("long"))
        val batches = Seq(
          Batch(a = Seq((1, 100L, 100L)), b = Seq((2, 100L, 100L)), c = Seq((3, 100L, 100L))),
          Batch(c = Seq((4, 110L, 110L))),
          Batch(c = Seq((5, 120L, 120L))),
          Batch(a = Seq((6, 130L, 130L)), b = Seq((7, 130L, 130L)), c = Seq((8, 130L, 130L))))
        val result = newQuery(dedups, batches)
        assert(result.statefulPerBatch.forall(_ == 3), (name, result.statefulPerBatch))
        assert(visible(result.rows) === batchAnswer(dedups, batches), name)
    }
  }

  test("SPARK-63143: limits over union inputs without data are kept") {
    // a and b are limited, which makes each a stateful operator (SPARK-63143), and were equal
    // plans before the change in a micro-batch in which neither has data; c drives such
    // micro-batches. Both fixes are needed:
    // without the first, the optimizer removes each limit over its empty relation, which holds
    // only while `canRemoveStreamingLimit` is false, as the case pins it, and without the
    // second, RemoveNoopUnion merges the two equal children.
    val query = (in: Inputs) => in("a-").limit(3).union(in("b-").limit(3)).union(in("c"))
      .dropDuplicates("k").select($"k", $"t1".cast("long"), $"t2".cast("long"))
    val batches = Seq(
      Batch(a = Seq((1, 100L, 100L)), b = Seq((2, 100L, 100L)), c = Seq((3, 100L, 100L))),
      Batch(c = Seq((4, 110L, 110L))),
      Batch(c = Seq((5, 120L, 120L))),
      Batch(a = Seq((6, 130L, 130L)), b = Seq((7, 130L, 130L))),
      Batch(c = Seq((8, 140L, 140L))))
    // ConvertToLocalRelation, which the tests exclude by default, can also evaluate a limit over
    // an empty relation.
    Seq(ConvertToLocalRelation.ruleName, "").foreach { excludedRules =>
      val result = newQuery(query, batches, SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> excludedRules,
        SQLConf.CAN_REMOVE_STREAMING_LIMIT.key -> "false")
      // The two limits and the deduplication in every micro-batch.
      assert(result.statefulPerBatch.forall(_ == 3), (excludedRules, result.statefulPerBatch))
      assert(visible(result.rows) === batchAnswer(query, batches), excludedRules)
    }
  }

  test("a new query records the conf, and a checkpoint without it keeps the earlier plan") {
    // a and b are deduplicated, and equal plans before the change in a micro-batch in which
    // neither has data; c drives such micro-batches.
    val dedups = (in: Inputs) => in("a-").dropDuplicates("k", "t1")
      .union(in("b-").dropDuplicates("k", "t1")).union(in("c")).dropDuplicates("k")
      .select($"k", $"t1".cast("long"), $"t2".cast("long"))
    val onlyC = Seq(Batch(c = Seq((4, 110L, 110L))), Batch(c = Seq((5, 120L, 120L))))
    // A new query records false, and keeps both deduplications when neither source has data.
    withTempDir { dir =>
      withBaseConfs() {
        val result = run(dedups, Streams(), onlyC, Some(dir.getCanonicalPath))
        assert(result.statefulPerBatch.forall(_ == 3), result.statefulPerBatch)
      }
      assert(recorded(dir, key).contains("false"))
    }
    // A checkpoint written before the change has no entry, and reads it as true: the micro-batches
    // without data of a and b still remove one deduplication, as when it was written.
    withTempDir { dir =>
      val streams = Streams()
      withBaseConfs(key -> "true") {
        val written = run(dedups, streams, onlyC.take(1), Some(dir.getCanonicalPath))
        assert(written.statefulPerBatch.forall(_ == 2), written.statefulPerBatch)
      }
      assert(recorded(dir, key).contains("true"))
      removeConfFromOffsetLog(dir, key, "true")
      assert(recorded(dir, key).isEmpty)
      withBaseConfs() {
        val restarted = run(dedups, streams, onlyC.drop(1), Some(dir.getCanonicalPath))
        assert(restarted.statefulPerBatch.forall(_ == 2), restarted.statefulPerBatch)
      }
      assert(recorded(dir, key).contains("true"))
    }
  }

  // b and c declare no watermark, and have no data in the second and third micro-batches, so
  // their stateful children of the Union were equal plans there before the change.
  private val noDataBatches = Seq(
    Batch(a = Seq((1, 100L, 100L)), b = Seq((2, 100L, 100L)), c = Seq((3, 100L, 100L)),
      r = Seq((1, 100L, 0L), (2, 100L, 0L), (3, 100L, 0L))),
    Batch(a = Seq((4, 110L, 110L)), r = Seq((4, 110L, 0L))),
    Batch(a = Seq((5, 120L, 120L)), r = Seq((5, 120L, 0L))),
    Batch(a = Seq((7, 130L, 130L)), b = Seq((6, 130L, 130L)), c = Seq((6, 130L, 130L)),
      r = Seq((6, 130L, 0L), (7, 130L, 0L)))) ++ flushWithC

  test("keeps the joins of a union of joins with one shared right input, when inputs have " +
      "no data") {
    // Inner joins of each input with one shared right input, unioned under a dedup.
    val joins = (in: Inputs) => {
      val r = in("r")
      def joined(n: String) = in(n).join(r, expr("k = rk AND t1 = rt"), "inner")
        .select($"k", $"t1".cast("long"), $"rk", $"rt".cast("long"))
      joined("a").union(joined("b-")).union(joined("c")).dropDuplicates("k")
    }
    checkJoins(joins, noDataBatches, joins = 3)
  }

  test("keeps the deduplications of a union of deduplicated inputs, when inputs have no data") {
    // Deduplicated inputs without a join, unioned under a dedup.
    val dedups = (in: Inputs) => in("a-").dropDuplicates("k", "t1")
      .union(in("b-").dropDuplicates("k", "t1")).union(in("c")).dropDuplicates("k")
      .select($"k", $"t1".cast("long"), $"t2".cast("long"))
    // a and b, which are deduplicated, have no data in the second and third micro-batches, and c
    // drives them.
    val batches = Seq(
      Batch(a = Seq((1, 100L, 100L)), b = Seq((2, 100L, 100L)), c = Seq((3, 100L, 100L))),
      Batch(c = Seq((4, 110L, 110L))),
      Batch(c = Seq((5, 120L, 120L))),
      Batch(a = Seq((6, 130L, 130L)), b = Seq((7, 130L, 130L)), c = Seq((8, 130L, 130L))))
    val result = newQuery(dedups, batches)
    assert(result.statefulPerBatch.forall(_ == 3), result.statefulPerBatch)
    assert(visible(result.rows) === batchAnswer(dedups, batches))
  }
}
