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
 * SPARK-63113: a streaming Union keeps its equal children that hold stateful operators. In a
 * micro-batch in which the sources of two such children have no data they are equal plans, and
 * removing one would change the stateful operators from one micro-batch to the next. Each case
 * compares the rows of the streaming query with the batch answer of the same query, and counts the
 * stateful operators and joins in each micro-batch.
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

  test("a source whose batch plan differs between micro-batches keeps the union children") {
    // The union of a deduplicated source with itself and another source, under a dedup. The
    // source builds its batch plan with a sample or a non-deterministic filter, but has an empty
    // relation in a micro-batch without data. The query decides to keep the equal children once,
    // from its analyzed plan, in which the source is a leaf: a decision made in each micro-batch
    // would keep them only in the micro-batches without data, and change the stateful operators.
    Seq[(String, DataFrame => DataFrame)](
      ("sample", _.sample(withReplacement = false, 0.9999, seed = 42L)),
      ("non-deterministic filter", _.filter(rand() >= 0))).foreach { case (name, wrap) =>
      // The rows of a run with the rule of Spark 4.3, which removes equal children.
      val runs = Seq("true", "false").map { keep =>
        var result: (Seq[Int], Seq[Int], Option[String]) = null
        withSQLConf(SQLConf.KEEP_STATEFUL_STREAMING_UNION_CHILDREN.key -> keep) {
          withTempDir { checkpoint =>
            val source = new WrappedSource(spark, wrap)
            val other = new WrappedSource(spark, identity)
            val deduplicated = Dataset.ofRows(spark, StreamingExecutionRelation(source, spark))
              .dropDuplicates("k")
            val otherDeduplicated = Dataset.ofRows(spark,
              StreamingExecutionRelation(other, spark)).dropDuplicates("k")
            val table = s"flip_${name.hashCode.abs}_$keep"
            val query = deduplicated.union(deduplicated).union(otherDeduplicated)
              .dropDuplicates("k").writeStream.format("memory").queryName(table)
              .option("checkpointLocation", checkpoint.getCanonicalPath).outputMode("append")
              .start()
            val operators = ArrayBuffer[Int]()
            try {
              Seq(Seq(1, 2), Nil, Seq(3), Nil, Seq(4)).foreach { keys =>
                source.add(keys: _*)
                other.add(100 + operators.size)
                query.processAllAvailable()
                operators += query.asInstanceOf[StreamingQueryWrapper].streamingQuery
                  .lastExecution.executedPlan.collect { case s: StateStoreWriter => s }.size
              }
              assert(query.exception.isEmpty, query.exception)
            } finally {
              query.stop()
            }
            result = (spark.table(table).collect().map(_.getInt(0)).sorted.toSeq,
              operators.toSeq,
              recorded(checkpoint, SQLConf.KEEP_STATEFUL_STREAMING_UNION_CHILDREN.key))
          }
        }
        result
      }
      val Seq((keptRows, keptOperators, _), (removedRows, removedOperators, _)) = runs
      // The same rows as with the rule of Spark 4.3, and the same stateful operators in every
      // micro-batch, with the equal children kept (4) or removed (3).
      assert(keptRows === removedRows, name)
      assert(keptRows.size >= 8, (name, keptRows))
      assert(keptOperators.forall(_ == 4), (name, keptOperators))
      assert(removedOperators.forall(_ == 3), (name, removedOperators))
    }
  }

  test("a new query decides the union children once, and keeps the decision across a restart") {
    val key = SQLConf.KEEP_STATEFUL_STREAMING_UNION_CHILDREN.key
    // a and b are deduplicated, and equal plans in a micro-batch in which neither has data; c
    // drives such micro-batches. With the same seed, the non-deterministic filter is in both.
    def query(randomChildren: Boolean)(in: Inputs): DataFrame = {
      def child(name: String) = {
        val source = if (randomChildren) in(name).filter(rand(1L) >= 0) else in(name)
        source.dropDuplicates("k", "t1")
      }
      child("a-").union(child("b-")).union(in("c")).dropDuplicates("k")
        .select($"k", $"t1".cast("long"), $"t2".cast("long"))
    }
    val all = Seq(Batch(a = Seq((1, 100L, 100L)), b = Seq((2, 100L, 100L)),
      c = Seq((3, 100L, 100L))))
    val onlyC = Seq(Batch(c = Seq((4, 110L, 110L))), Batch(c = Seq((5, 120L, 120L))))
    val noB = Seq(Batch(a = Seq((6, 130L, 130L)), c = Seq((7, 130L, 130L))))
    // A safe query records true and keeps both children when neither has data, also after a
    // restart that adds a non-deterministic filter. A query with the filter records false, and
    // keeps that after a restart without it.
    Seq((false, true, "true", onlyC), (true, false, "false", noB)).foreach {
      case (randomFirst, randomSecond, recordedValue, secondBatches) =>
        withTempDir { dir =>
          val streams = Streams()
          val runs = Seq((randomFirst, all), (randomSecond, secondBatches)).map {
            case (random, batches) =>
              var result: Run = null
              withBaseConfs() {
                result = run(query(random), streams, batches, Some(dir.getCanonicalPath))
              }
              assert(recorded(dir, key).contains(recordedValue), (randomFirst, recordedValue))
              result
          }
          assert(runs.flatMap(_.statefulPerBatch).forall(_ == 3),
            (randomFirst, runs.map(_.statefulPerBatch)))
        }
    }
  }

  private def recorded(checkpoint: File, key: String): Option[String] = {
    val offsetLog = new OffsetSeqLog(spark, new File(checkpoint, "offsets").getCanonicalPath)
    offsetLog.getLatest().get._2.metadataOpt.get.conf.get(key)
  }


  // b and c declare no watermark, and have no data in the second and third micro-batches, so
  // their stateful children of the Union are equal plans there.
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
