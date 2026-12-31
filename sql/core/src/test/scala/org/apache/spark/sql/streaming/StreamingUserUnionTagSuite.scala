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

import scala.jdk.CollectionConverters._

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.optimizer.PushDownLeftSemiAntiJoin
import org.apache.spark.sql.catalyst.plans.logical.Union
import org.apache.spark.sql.classic.{Dataset, SparkSession}
import org.apache.spark.sql.execution.{UnionExec, WholeStageCodegenExec}
import org.apache.spark.sql.execution.streaming.{Offset, Source}
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinExec
import org.apache.spark.sql.execution.streaming.runtime.{LongOffset, MemoryStream, MicroBatchExecution, StreamExecution, StreamingExecutionRelation, StreamingQueryWrapper}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{IntegerType, StructType, TimestampType}
import org.apache.spark.tags.StreamingSQLTest
import org.apache.spark.util.Utils

/**
 * SPARK-62903: the Unions that a streaming query tags as the Unions of the user's plan, which a
 * stream-stream left semi join is split over, and the plans that follow. The tag is written once
 * per start, on a copy of the plan that the run owns, and only when the query's decision splits.
 */
@StreamingSQLTest
class StreamingUserUnionTagSuite extends StreamTest {
  import testImplicits._

  private val tag = PushDownLeftSemiAntiJoin.USER_STREAMING_UNION
  private val noDataBatches = SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false"

  private type Row3 = (Int, Long, Long)

  private def exec(q: StreamingQuery): StreamExecution =
    q.asInstanceOf[StreamingQueryWrapper].streamingQuery

  private def joins(q: StreamingQuery): Int = exec(q).lastExecution.executedPlan.collect {
    case j: StreamingSymmetricHashJoinExec => j
  }.size

  /** The inputs of a union of two watermarked streams and a right stream. */
  private class UnionInputs {
    val a = MemoryStream[Row3]
    val b = MemoryStream[Row3]
    val r = MemoryStream[Row3]

    private def side(d: DataFrame) = d.toDF("k", "s1", "s2")
      .select($"k", timestamp_seconds($"s1").as("t1"), timestamp_seconds($"s2").as("t2"))

    def left: DataFrame = side(a.toDF()).withWatermark("t1", "0 seconds")
      .union(side(b.toDF()).withWatermark("t2", "0 seconds"))

    // `rx` carries no watermark.
    def right: DataFrame = r.toDF().toDF("k", "s1", "s2")
      .select($"k".as("rk"), timestamp_seconds($"s1").as("rt"), timestamp_seconds($"s2").as("rx"))
      .withWatermark("rt", "0 seconds")

    def semi(condition: String): DataFrame =
      left.join(right, expr(condition), "left_semi").select($"k", $"t1".cast("long"))

    def addData(i: Int): Unit = {
      a.addData((100 + i, i * 100L, i * 100L))
      b.addData((200 + i, 0L, i * 100L))
      r.addData((300 + i, i * 100L, 7L))
    }
  }

  private def startError(df: DataFrame): Throwable = intercept[Throwable] {
    val q = df.writeStream.format("memory").queryName("start_error").start()
    try q.processAllAvailable() finally q.stop()
  }

  test("a split join that the watermark direction check rejects fails the first start, and the " +
      "same DataFrame starts again with the same result") {
    withSQLConf(noDataBatches) {
      val in = new UnionInputs
      // `rx` has no watermark, so b's join does not bound its state by r's watermark.
      val df = in.semi("k = rk AND t1 = rx")
      Seq("first", "second").foreach { start =>
        val e = startError(df)
        assert(Utils.exceptionString(e).contains(
          "STREAM_STREAM_JOIN_WATERMARK_DOES_NOT_BOUND_STATE"), (start, e))
      }
    }
  }

  test("a query's start does not tag the DataFrame's own plan, and the next start of the " +
      "same DataFrame decides on its own") {
    withSQLConf(noDataBatches) {
      val in = new UnionInputs
      val df = in.semi("k = rk AND rt < t2")
      def planned(confs: (String, String)*): Int = {
        withSQLConf(confs: _*) {
          val q = df.writeStream.format("memory").queryName("own_plan").start()
          try {
            in.addData(1)
            q.processAllAvailable()
            joins(q)
          } finally {
            q.stop()
          }
        }
      }
      val splitKey = SQLConf.CAN_PUSH_STATEFUL_LEFT_SEMI_JOIN_THROUGH_STREAMING_UNION.key
      assert(planned() === 2)
      assert(df.queryExecution.analyzed.collect { case u: Union => u }
        .forall(_.getTagValue(tag).isEmpty))
      // A start that keeps one join leaves the next start unaffected, and the other way round.
      assert(planned(splitKey -> "false") === 1)
      assert(planned() === 2)
    }
  }

  /**
   * A v1 source whose data is a function of its offsets, so that a restarted query rebuilds the
   * same batches. Batch i returns `parts(i)` as one DataFrame per part, unioned.
   */
  private class DetSource(spark: SparkSession, parts: Int => Seq[Seq[Int]]) extends Source {
    @volatile var available = 0
    override def schema: StructType =
      new StructType().add("k", IntegerType).add("t", TimestampType)
    override def getOffset: Option[Offset] =
      if (available == 0) None else Some(LongOffset(available.toLong))
    override def getBatch(start: Option[Offset], end: Offset): DataFrame = {
      def off(o: Offset): Int = o match {
        case l: LongOffset => l.offset.toInt
        case other => other.json.toInt
      }
      val from = start.map(off).getOrElse(0)
      val dfs = (from + 1 to off(end)).flatMap(parts).map { keys =>
        val rdd = spark.sparkContext.parallelize(keys.map(k => InternalRow(k, k * 1000000L)), 1)
        spark.internalCreateDataFrame(rdd, schema, isStreaming = true)
      }
      if (dfs.isEmpty) {
        spark.internalCreateDataFrame(spark.sparkContext.emptyRDD[InternalRow], schema,
          isStreaming = true)
      } else {
        dfs.reduce(_ union _)
      }
    }
    override def stop(): Unit = {}
  }

  private def df(s: Source): DataFrame = Dataset.ofRows(spark, StreamingExecutionRelation(s, spark))

  test("a source's Union is flattened into the user's Union when the query splits no join") {
    withSQLConf(noDataBatches) {
      // A query without a left semi join: its source returns a Union of two parts in each batch.
      // All the data is there before the query starts, so the only batch has the two parts.
      val source = new DetSource(spark, i => Seq(Seq(10 * i + 1), Seq(10 * i + 2)))
      source.available = 1
      val other = MemoryStream[Int]
      other.addData(5)
      val otherDf = other.toDF().select($"value".as("k"), timestamp_seconds($"value").as("t"))
      val q = df(source).union(otherDf).select($"k" + 1 as "k1")
        .writeStream.format("memory").queryName("flat_union").start()
      try {
        q.processAllAvailable()
        val last = exec(q).lastExecution
        // One Union with the two parts and the other input, and no Union below it.
        val unions = last.optimizedPlan.collect { case u: Union => u }
        assert(unions.size === 1, last.optimizedPlan)
        assert(unions.head.children.size === 3, last.optimizedPlan)
        val codegenUnions = last.executedPlan.collect {
          case w: WholeStageCodegenExec => w.child.collect { case u: UnionExec => u }
        }.flatten
        assert(last.executedPlan.collect { case u: UnionExec => u }.size === 1)
        assert(codegenUnions.size === 1, last.executedPlan)
      } finally {
        q.stop()
      }
    }
  }

  test("a query that keeps one join does not tag its Unions either") {
    withSQLConf(noDataBatches) {
      val in = new UnionInputs
      // A right input with a non-deterministic filter fails the copy check, so the guardrail
      // keeps one join and records false.
      val q = in.left.join(in.right.filter(rand() > -1.0), expr("k = rk AND rt < t2"), "left_semi")
        .select($"k").writeStream.format("memory").queryName("one_join").start()
      try {
        in.addData(1)
        q.processAllAvailable()
        assert(joins(q) === 1)
        assert(exec(q).logicalPlan.collect { case u: Union => u }
          .forall(_.getTagValue(tag).isEmpty))
      } finally {
        q.stop()
      }
    }
  }

  private def cteQuery(references: Int, in: UnionInputs): DataFrame = {
    in.left.createOrReplaceTempView("cte_left")
    in.right.createOrReplaceTempView("cte_right")
    val one = "SELECT k FROM u LEFT SEMI JOIN cte_right ON u.k = cte_right.rk AND " +
      "cte_right.rt < u.t2"
    val body = Seq.fill(references)(one).mkString(" UNION ALL ")
    spark.sql(s"WITH u AS (SELECT * FROM cte_left) $body")
  }

  test("a Union in a WITH clause is split once for each reference") {
    withSQLConf(noDataBatches) {
      withTempView("cte_left", "cte_right") {
        Seq(1 -> 2, 2 -> 4).foreach { case (references, expected) =>
          val in = new UnionInputs
          val q = cteQuery(references, in).writeStream.format("memory")
            .queryName(s"cte_$references").start()
          try {
            in.addData(1)
            q.processAllAvailable()
            assert(joins(q) === expected, references)
          } finally {
            q.stop()
          }
        }
      }
    }
  }

  test("a query that splits restarts with the same number of joins") {
    withTempDir { dir =>
      val in = new UnionInputs
      val df = in.semi("k = rk AND rt < t2")
      val splitKey = SQLConf.CAN_PUSH_STATEFUL_LEFT_SEMI_JOIN_THROUGH_STREAMING_UNION.key
      withSQLConf(noDataBatches) {
        Seq(1, 2).foreach { i =>
          val q = df.writeStream.foreachBatch { (b: DataFrame, _: Long) => b.collect(); () }
            .option("checkpointLocation", dir.getCanonicalPath).start()
          try {
            in.addData(i)
            q.processAllAvailable()
            assert(joins(q) === 2, i)
          } finally {
            q.stop()
          }
        }
      }
      val offsetLog = new org.apache.spark.sql.execution.streaming.checkpointing.OffsetSeqLog(
        spark, new File(dir, "offsets").getCanonicalPath)
      assert(offsetLog.getLatest().get._2.metadataOpt.get.conf.get(splitKey) === Some("true"))
    }
  }

  // a.union(src) left outer joined with a broadcast r. src returns two parts in every micro-batch.
  // Batch i: a gets 100i, src gets 100i+1 and 100i+2, and r gets the keys of batch i-1, so every
  // left row waits one micro-batch in the state of its join.
  private def partsQuery(a: Source, src: Source, r: Source): DataFrame = {
    val left = df(a).withWatermark("t", "0 seconds").union(df(src))
    val right = df(r).select($"k".as("rk"), $"t".as("rt")).withWatermark("rt", "0 seconds")
    left.join(broadcast(right),
      expr("k = rk AND t >= rt - interval 1000 seconds AND t <= rt + interval 1000 seconds"),
      "left_outer").select($"k", $"rk")
  }

  private class PartsSources {
    val a = new DetSource(spark, i => Seq(Seq(100 * i)))
    val src = new DetSource(spark, i => Seq(Seq(100 * i + 1), Seq(100 * i + 2)))
    val r = new DetSource(spark, i => if (i == 1) Nil else {
      val p = i - 1
      Seq(Seq(100 * p, 100 * p + 1, 100 * p + 2))
    })
    def query: DataFrame = partsQuery(a, src, r)
    def available(i: Int): Unit = { a.available = i; src.available = i; r.available = i }
  }

  // Runs batches `batches` of a query over `PartsSources` from `checkpoint`, with the confs of
  // a checkpoint that was written before SPARK-62478 and a join pushdown through unions. Returns
  // the joins in each micro-batch and the rows of the micro-batches.
  private def runParts(checkpoint: File, batches: Range, confs: (String, String)*)
      : (Seq[Int], Seq[String]) = {
    val sources = new PartsSources
    val rows = new java.util.concurrent.ConcurrentLinkedQueue[String]()
    withSQLConf((Seq(
      SQLConf.PUSH_DOWN_JOIN_THROUGH_UNION_ENABLED.key -> "true",
      SQLConf.SHUFFLE_PARTITIONS.key -> "1", noDataBatches) ++ confs): _*) {
      val q = sources.query.writeStream
        .foreachBatch { (batch: DataFrame, _: Long) =>
          batch.collect().foreach(row => rows.add(row.toString))
        }
        .option("checkpointLocation", checkpoint.getCanonicalPath).start()
      try {
        val n = batches.map { i =>
          // All three sources get their data while the query holds its progress lock, so that a
          // micro-batch sees all of it.
          exec(q).asInstanceOf[MicroBatchExecution].withProgressLocked { sources.available(i) }
          q.processAllAvailable()
          joins(q)
        }
        (n, rows.asScala.toSeq.sorted)
      } finally {
        q.stop()
      }
    }
  }

  test("a query restored from a checkpoint written before SPARK-62478 keeps its joins over a " +
      "source's Union") {
    val legacy = SQLConf.CAN_PUSH_STATEFUL_JOIN_THROUGH_STREAMING_UNION.key
    val split = SQLConf.CAN_PUSH_STATEFUL_LEFT_SEMI_JOIN_THROUGH_STREAMING_UNION.key
    withTempDir { dir =>
      // A checkpoint with the plan of Spark 4.3: the user's Union and the source's two parts are
      // one Union, so there is one join per part. Both pins are then removed from its offset log,
      // as a checkpoint written before SPARK-62478 has none.
      val (written, _) = runParts(dir, 1 to 2, legacy -> "true")
      assert(written.forall(_ == 3), written)
      removeConfFromOffsetLog(dir, legacy, "true")
      removeConfFromOffsetLog(dir, split, "true")
      val (restarted, rows) = runParts(dir, 3 to 4)
      assert(restarted.forall(_ == 3), restarted)
      // The left rows that waited in the state of each of the three joins are found.
      assert(rows.contains("[200,200]") && rows.contains("[201,201]") &&
        rows.contains("[202,202]"), rows)
    }
  }

  test("a query restarts from a Spark 4.3.0 checkpoint with one join for each part of a " +
      "source's Union") {
    // Written by Spark 4.3.0 with the join pushdown through unions on: its offset log has neither
    // pin, so a restart plans the same three joins, and finds the rows that waited in their state.
    val resource = getClass.getResource(
      "/structured-streaming/checkpoint-version-4.3.0-left-outer-join-source-union/").toURI
    withTempDir { checkpoint =>
      Utils.copyDirectory(new File(resource), checkpoint)
      val (restarted, rows) = runParts(checkpoint, 3 to 4)
      assert(restarted.forall(_ == 3), restarted)
      assert(rows.contains("[200,200]") && rows.contains("[201,201]") &&
        rows.contains("[202,202]"), rows)
      // The restored decision rules out the SPARK-62903 split per union input: the legacy conf
      // reads true, so no union is tagged and every union gets Spark 4.3's plan, and the split
      // conf stays false, whatever the pruning conf of such a checkpoint is.
      val offsetLog = new org.apache.spark.sql.execution.streaming.checkpointing.OffsetSeqLog(
        spark, new File(checkpoint, "offsets").getCanonicalPath)
      val conf = offsetLog.getLatest().get._2.metadataOpt.get.conf
      val pruneKey = SQLConf.PROPAGATE_EMPTY_RELATION_CAN_PRUNE_STREAMING_UNION_CHILDREN.key
      // Such a checkpoint also restores the pruning conf as true, as Spark 4.3 pruned a union
      // input without data, and keeps the plan of that version.
      assert(conf.get(pruneKey) === Some("true"))
      assert(conf.get(SQLConf.CAN_PUSH_STATEFUL_JOIN_THROUGH_STREAMING_UNION.key) === Some("true"))
      assert(!conf.get(SQLConf.CAN_PUSH_STATEFUL_LEFT_SEMI_JOIN_THROUGH_STREAMING_UNION.key)
        .contains("true"))
    }
  }
}
