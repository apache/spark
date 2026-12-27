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

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.analysis.UnsupportedOperationChecker
import org.apache.spark.sql.execution.streaming.checkpointing.OffsetSeqLog
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinExec
import org.apache.spark.sql.execution.streaming.runtime.{LeftSemiJoinSplitStartupCheck, MemoryStream, StreamingQueryWrapper}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf

/**
 * SPARK-62903: a new query that splits a stream-stream left semi join over a union checks the
 * plan that splits it when it starts, and keeps one join if the output watermark check of
 * stream-stream joins would reject that plan; a query that one join rejects too still fails at
 * its first micro-batch.
 */
class StreamingLeftSemiJoinSplitCheckSuite extends StreamTest {
  import testImplicits._

  private type Row3 = (Int, Long, Long)

  private val splitKey = SQLConf.CAN_PUSH_STATEFUL_LEFT_SEMI_JOIN_THROUGH_STREAMING_UNION.key

  /**
   * The streams of a query: a, b and x with a key and two times, and r. `a` watermarks `t1`; `b`
   * watermarks `t2` unless `sameColumn`, and both keep `k`, `t1` and `t2`.
   */
  private class Inputs(sameColumn: Boolean = false) {
    val a = MemoryStream[Row3]
    val b = MemoryStream[Row3]
    val x = MemoryStream[Row3]
    val r = MemoryStream[Row3]

    private def side(m: MemoryStream[Row3]): DataFrame = m.toDF().toDF("k", "s1", "s2")
      .select($"k", timestamp_seconds($"s1").as("t1"), timestamp_seconds($"s2").as("t2"))

    def left: DataFrame = side(a).withWatermark("t1", "0 seconds").union(
      side(b).withWatermark(if (sameColumn) "t1" else "t2", "0 seconds"))
    def right: DataFrame = side(r).select($"k".as("rk"), $"t1".as("rt"))
      .withWatermark("rt", "0 seconds")
    def other: DataFrame = side(x).select($"k".as("xk"), $"t1".as("xt"), $"t2".as("xu"))
      .withWatermark("xt", "0 seconds")
    def semi(condition: String = "k = rk AND rt < t1"): DataFrame =
      left.join(right, expr(condition), "left_semi")

    def add(time: Long, key: Int = 1): Unit = {
      a.addData((key, time, time)); b.addData((key, time, time)); x.addData((key, time, time))
      r.addData((key, time - 10, 0L))
    }
  }

  private case class Result(rows: Seq[String], joins: Int, recorded: Option[String])

  private def run(
      query: Inputs => DataFrame,
      sameColumn: Boolean = false,
      confs: Seq[(String, String)] = Nil): Result = {
    val rows = ArrayBuffer[String]()
    var joins = 0
    var recorded: Option[String] = None
    withSQLConf((SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") +: confs: _*) {
      withTempDir { dir =>
        val in = new Inputs(sameColumn)
        val q = query(in).writeStream.option("checkpointLocation", dir.getCanonicalPath)
          .foreachBatch { (d: DataFrame, _: Long) =>
            rows ++= d.collect().map(_.toString)
            ()
          }.start()
        try {
          Seq(100L, 150L, 200L, 260L).foreach { t => in.add(t); q.processAllAvailable() }
          joins = q.asInstanceOf[StreamingQueryWrapper].streamingQuery.lastExecution
            .executedPlan.collect { case j: StreamingSymmetricHashJoinExec => j }.size
        } finally {
          q.stop()
        }
        recorded = recordedSplit(dir)
      }
    }
    Result(rows.sorted.toSeq, joins, recorded)
  }

  private def recordedSplit(checkpoint: File): Option[String] = {
    val offsetLog = new OffsetSeqLog(spark, new File(checkpoint, "offsets").getCanonicalPath)
    offsetLog.getLatest().get._2.metadataOpt.get.conf.get(splitKey)
  }

  // The shapes that the check rejects: a stateful operator or a join after the semi join, or a
  // join between it and the union, that drops late rows by a column that b does not watermark.
  private val rejected: Seq[(String, Inputs => DataFrame)] = Seq(
    "a deduplication on t2 after the join" -> (in => in.semi().dropDuplicates("k", "t2")),
    "a deduplication on t1 after the join" -> (in => in.semi().dropDuplicates("k", "t1")),
    "a stream-stream join on t1 after the join" -> (in => in.semi().join(in.other,
      expr("k = xk AND xt BETWEEN t1 - interval 100 seconds AND t1 + interval 100 seconds"))),
    "a stream-stream join on t2 after the join" -> (in => in.semi().join(in.other,
      expr("k = xk AND xu BETWEEN t2 - interval 100 seconds AND t2 + interval 100 seconds"))),
    "a stream-stream join between the semi join and the union" -> (in => in.other.join(
      in.left,
      expr("xk = k AND xt BETWEEN t1 - interval 100 seconds AND t1 + interval 100 seconds"))
      .join(in.right, expr("k = rk AND rt < t1"), "left_semi")))

  rejected.foreach { case (name, query) =>
    test(s"$name keeps one join, with the rows of one join") {
      val checked = run(query)
      val oneJoin = run(query, confs = Seq(splitKey -> "false"))
      assert(checked.recorded === Some("false"))
      assert(checked.joins === oneJoin.joins)
      assert(checked.rows === oneJoin.rows)
      assert(checked.rows.nonEmpty)
    }
  }

  test("a deduplication after the semi join that drops late rows by the first input's " +
      "column splits when every input watermarks that column") {
    val query = (in: Inputs) => in.semi().dropDuplicates("k", "t1")
    val result = run(query, sameColumn = true)
    assert(result.recorded === Some("true"))
    // One semi join per union input.
    assert(result.joins === 2)
  }

  test("a semi join that no stateful operator follows splits") {
    val result = run(in => in.semi().select($"k", $"t1".cast("long")))
    assert(result.recorded === Some("true"))
    assert(result.joins === 2)
  }

  test("a windowed aggregation after the semi join splits") {
    val query = (in: Inputs) => in.semi().groupBy(window($"t1", "10 seconds")).count()
    val result = run(query)
    assert(result.recorded === Some("true"))
    assert(result.joins === 2)
  }

  test("a query that one join rejects too keeps the behavior of one join") {
    // The semi join's condition bounds t2, which a does not watermark, so the one join evicts by
    // the column t2 and the later deduplication on t1 has no cutoff in either plan.
    val query = (in: Inputs) => in.semi("k = rk AND rt < t2").dropDuplicates("k", "t1")
    def start(confs: Seq[(String, String)]): Throwable = intercept[Throwable] {
      run(query, confs = confs)
    }
    val split = start(Nil)
    val oneJoin = start(Seq(splitKey -> "false"))
    assert(split.getMessage.contains("STREAM_STREAM_JOIN_OUTPUT_WATERMARK_NO_CUTOFF"), split)
    assert(oneJoin.getMessage.contains("STREAM_STREAM_JOIN_OUTPUT_WATERMARK_NO_CUTOFF"), oneJoin)
  }

  test("the legacy setting keeps the split: the check only warns") {
    val query = (in: Inputs) => in.semi().dropDuplicates("k", "t1")
    val result = run(query, confs = Seq(
      SQLConf.STREAMING_JOIN_LEGACY_ALLOW_LATE_ROW_DROP_AFTER_JOIN.key -> "true"))
    assert(result.recorded === Some("true"))
  }

  // Whether the output watermark check rejects the plan of the first micro-batch of the query
  // that splits the join: the legacy setting keeps the split and makes the start-time check
  // skip, then the check runs on the plan that the first micro-batch executed.
  private def firstBatchRejectsSplit(query: Inputs => DataFrame): Boolean = {
    var plan: org.apache.spark.sql.catalyst.plans.logical.LogicalPlan = null
    withSQLConf(
        SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false",
        SQLConf.STREAMING_JOIN_LEGACY_ALLOW_LATE_ROW_DROP_AFTER_JOIN.key -> "true") {
      val in = new Inputs()
      val q = query(in).writeStream.foreachBatch { (d: DataFrame, _: Long) => d.collect(); () }
        .start()
      try {
        in.add(100L)
        q.processAllAvailable()
        plan = q.asInstanceOf[StreamingQueryWrapper].streamingQuery.lastExecution.optimizedPlan
      } finally {
        q.stop()
      }
    }
    withSQLConf(SQLConf.STREAMING_JOIN_LEGACY_ALLOW_LATE_ROW_DROP_AFTER_JOIN.key -> "false") {
      val e = intercept[Throwable] {
        UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(plan)
        throw new IllegalStateException("not rejected")
      }
      e.getMessage.contains("STREAM_STREAM_JOIN_OUTPUT_WATERMARK_NO_CUTOFF")
    }
  }

  test("the start-time verdict equals the verdict on the plan of the first micro-batch") {
    val classicSession = spark.asInstanceOf[org.apache.spark.sql.classic.SparkSession]
    val accepted: Seq[(String, Inputs => DataFrame)] = Seq(
      "no stateful operator" -> (in => in.semi().select($"k", $"t1".cast("long"))),
      "a windowed aggregation" -> (in => in.semi().groupBy(window($"t1", "10 seconds")).count()))
    (rejected ++ accepted).foreach { case (name, query) =>
      val startVerdict = LeftSemiJoinSplitStartupCheck.rejectionOfSplit(
        classicSession, query(new Inputs()).queryExecution.analyzed, System.currentTimeMillis())
      assert(startVerdict.isDefined === firstBatchRejectsSplit(query), name)
      assert(startVerdict.forall(_.contains("NO_CUTOFF")), name)
    }
    assert(rejected.nonEmpty && accepted.nonEmpty)
  }

  test("a restarted query keeps the value that its checkpoint records") {
    withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
      Seq(
        ((in: Inputs) => in.semi().dropDuplicates("k", "t2"), "false", 1),
        ((in: Inputs) => in.semi().select($"k", $"t1".cast("long")), "true", 2)).foreach {
        case (query, expected, joins) =>
          withTempDir { dir =>
            val in = new Inputs()
            def start(): StreamingQuery = query(in).writeStream
              .option("checkpointLocation", dir.getCanonicalPath)
              .foreachBatch { (d: DataFrame, _: Long) => d.collect(); () }.start()
            var q = start()
            try {
              in.add(100L); q.processAllAvailable()
            } finally {
              q.stop()
            }
            assert(recordedSplit(dir) === Some(expected))
            q = start()
            try {
              in.add(150L); q.processAllAvailable()
              val plan = q.asInstanceOf[StreamingQueryWrapper].streamingQuery.lastExecution
                .executedPlan
              assert(plan.collect { case j: StreamingSymmetricHashJoinExec => j }.size >= 1)
            } finally {
              q.stop()
            }
            assert(recordedSplit(dir) === Some(expected))
          }
      }
    }
  }
}
