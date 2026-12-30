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

package org.apache.spark.graph.lib

import java.io.File

import scala.collection.mutable

import org.apache.hadoop.fs.Path
import org.apache.logging.log4j.Level

import org.apache.spark.{SparkContext, SparkException, SparkIllegalArgumentException, SparkRuntimeException}
import org.apache.spark.graph.{GraphFrame, GraphFrameTestBase}
import org.apache.spark.graph.GraphFrame.{DST, ID, SRC}
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent, SparkListenerJobStart, SparkListenerStageCompleted}
import org.apache.spark.sql.{AnalysisException, Column, DataFrame, QueryTest, Row}
import org.apache.spark.sql.execution.{LogicalRDD, QueryExecution, SparkPlan}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.command.DataWritingCommandExec
import org.apache.spark.sql.execution.datasources.InsertIntoHadoopFsRelationCommand
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.execution.ui.{SparkListenerSQLExecutionEnd, SparkListenerSQLExecutionStart}
import org.apache.spark.sql.functions.{coalesce, col, element_at, last, lit, make_interval, max, min, raise_error, sum, when}
import org.apache.spark.sql.graph.{CacheTestUtils, GraphCheckpointer, GraphConf}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.util.QueryExecutionListener
import org.apache.spark.storage.StorageLevel

class PregelSuite extends QueryTest with GraphFrameTestBase with AdaptiveSparkPlanHelper {

  import testImplicits._

  // 0 -> 1 -> 2 -> 4, 2 -> 0, 3 -> 4, 4 -> 0, 4 -> 2: the PageRank graph of GraphFrames.
  private lazy val pageRankGraph = {
    val edges = Seq((0L, 1L), (1L, 2L), (2L, 4L), (2L, 0L), (3L, 4L), (4L, 0L), (4L, 2L))
      .toDF(SRC, DST)
    GraphFrame(GraphFrame((0L to 4L).toDF(ID), edges).outDegrees, edges)
  }

  // The ranks after 5 iterations.
  private val expectedRanks = Seq(0.245, 0.224, 0.303, 0.03, 0.197)

  private def pageRank(g: GraphFrame): Pregel = {
    val alpha = 0.15
    val numVertices = 5
    g.pregel
      .setMaxIter(5)
      .withVertexColumn(
        "rank",
        lit(1.0 / numVertices),
        coalesce(Pregel.msg, lit(0.0)) * (1.0 - alpha) + alpha / numVertices)
      .sendMsgToDst(Pregel.src("rank") / Pregel.src("outDegree"))
      .aggMsgs(sum(Pregel.msg))
  }

  private def checkRanks(result: DataFrame): Unit = {
    val ranks = result.sort(ID).select("rank").as[Double].collect()
    assert(math.abs(ranks.sum - 1.0) < 1e-6)
    ranks.zip(expectedRanks).foreach { case (rank, expected) =>
      assert(math.abs(rank - expected) < 1e-3, ranks.toSeq)
    }
  }

  // 1 -> 2 -> ... -> n.
  private def chain(n: Int): GraphFrame =
    GraphFrame((1 to n).toDF(ID).repartition(3), (1 until n).map(i => (i, i + 1)).toDF(SRC, DST))

  // Propagates the value 1 of the vertex 1 along the edges, and counts the updates.
  private def propagation(g: GraphFrame): Pregel = g.pregel
    .withVertexColumn(
      "value",
      when(col(ID) === 1, 1).otherwise(0),
      when(Pregel.msg > col("value"), Pregel.msg).otherwise(col("value")))
    .withVertexColumn("updates", lit(0), col("updates") + 1)
    .sendMsgToDst(when(Pregel.dst("value") =!= Pregel.src("value"), Pregel.src("value")))
    .aggMsgs(max(Pregel.msg))

  // Fails in the second iteration, after the lineage cut of the MEMORY mode with interval 1.
  private def failingInSecondIteration: Pregel = chain(5).pregel
    .setMaxIter(5)
    .withVertexColumn(
      "value",
      lit(0),
      when(col(ID) === 3 && Pregel.msg === 2, raise_error(lit("boom")))
        .otherwise(coalesce(Pregel.msg, col("value"))))
    .withVertexColumn("step", lit(0), col("step") + 1)
    .sendMsgToDst(Pregel.src("step") + 1)
    .aggMsgs(max(Pregel.msg))

  /**
   * Runs `pregel` and `check` on its result, checks that the result is checkpointed, and that
   * nothing else stays persisted after it is released.
   */
  private def withResult(pregel: => Pregel)(check: DataFrame => Unit): Unit = {
    assertNoPersistedDataLeak {
      val result = pregel.run()
      try {
        check(result)
      } finally {
        assert(
          result.queryExecution.analyzed.isInstanceOf[LogicalRDD],
          s"The result is not checkpointed:\n${result.queryExecution.analyzed}")
        GraphCheckpointer.releaseResult(result)
      }
    }
  }

  private def checkResult(pregel: => Pregel, expected: Seq[Row]): Unit =
    withResult(pregel)(result => checkAnswer(result, expected))

  for (mode <- GraphConf.StaticDataMode.values.toSeq) {
    test(s"PageRank with $mode static data") {
      withSQLConf(GraphConf.STATIC_DATA_MODE.key -> mode.toString) {
        withResult(pageRank(pageRankGraph))(checkRanks)
      }
    }

    test(s"chain propagation with $mode static data") {
      withSQLConf(GraphConf.STATIC_DATA_MODE.key -> mode.toString) {
        checkResult(propagation(chain(5)).setMaxIter(4), (1 to 5).map(i => Row(i, 1, 4)))
      }
    }
  }

  test("the result has the vertex IDs and the new columns only") {
    val g = GraphFrame(
      pageRankGraph.vertices.withColumn("name", lit("unused")),
      pageRankGraph.edges.withColumn("weight", lit(1.0)))
    withResult(pageRank(g)) { result =>
      assert(result.columns.toSeq === Seq(ID, "rank"))
      checkRanks(result)
    }
  }

  test("reverse chain propagation") {
    val g = GraphFrame((1 to 5).toDF(ID), (1 until 5).map(i => (i + 1, i)).toDF(SRC, DST))
    checkResult(
      g.pregel
        .setMaxIter(4)
        .withVertexColumn(
          "value",
          when(col(ID) === 1, 1).otherwise(0),
          when(Pregel.msg > col("value"), Pregel.msg).otherwise(col("value")))
        .sendMsgToSrc(when(Pregel.dst("value") =!= Pregel.src("value"), Pregel.dst("value")))
        .aggMsgs(max(Pregel.msg)),
      (1 to 5).map(i => Row(i, 1)))
  }

  test("early stopping does not apply the iteration without messages") {
    // The value reaches the vertex 5 in 4 iterations; the 5th sends no message.
    checkResult(
      propagation(chain(5)).setMaxIter(100).setEarlyStopping(true),
      (1 to 5).map(i => Row(i, 1, 4)))
    // NULL messages are not sent.
    checkResult(
      propagation(chain(5)).setMaxIter(100).setEarlyStopping(true).sendMsgToSrc(lit(null)),
      (1 to 5).map(i => Row(i, 1, 4)))
    // Without messages in the first iteration, the result is the initial state.
    val noMessages = GraphFrame((1 to 3).toDF(ID), Seq((1, 2)).toDF(SRC, DST)).pregel
      .withVertexColumn("updates", lit(0), col("updates") + 1)
      .sendMsgToDst(lit(null).cast("int"))
      .aggMsgs(max(Pregel.msg))
      .setEarlyStopping(true)
    checkResult(noMessages, (1 to 3).map(i => Row(i, 0)))
  }

  test("stop if all the vertices are not active applies the last iteration") {
    // The 5th iteration sends no message, so no vertex is active after it.
    checkResult(
      propagation(chain(5))
        .setMaxIter(100)
        .setUpdateActiveVertexExpression(Pregel.msg.isNotNull)
        .setStopIfAllNonActiveVertices(true),
      (1 to 5).map(i => Row(i, 1, 5)))
    // The initial flags are checked only after the first iteration.
    checkResult(
      propagation(chain(5))
        .setMaxIter(100)
        .setInitialActiveVertexExpression(lit(false))
        .setUpdateActiveVertexExpression(lit(null))
        .setStopIfAllNonActiveVertices(true),
      Row(1, 1, 1) +: Row(2, 1, 1) +: (3 to 5).map(i => Row(i, 0, 1)))
  }

  test("skip messages from non-active vertices") {
    // Only the vertex 2 is active: on 1 -> 2 -> 3 it is the source of 2 -> 3 and the destination
    // of 1 -> 2.
    val g = GraphFrame((1 to 3).toDF(ID), Seq((1, 2), (2, 3)).toDF(SRC, DST))
    def skipping: Pregel = g.pregel
      .setMaxIter(1)
      .withVertexColumn("received", lit(0), coalesce(Pregel.msg, col("received")))
      .aggMsgs(sum(Pregel.msg))
      .setSkipMessagesFromNonActiveVertices(true)
      .setInitialActiveVertexExpression(col(ID) === 2)
    // A message to the destination is sent by the source.
    checkResult(skipping.sendMsgToDst(lit(1)), Seq(Row(1, 0), Row(2, 0), Row(3, 1)))
    // A message to the source is sent by the destination, even if the destination state is not
    // referenced otherwise.
    checkResult(skipping.sendMsgToSrc(lit(10)), Seq(Row(1, 10), Row(2, 0), Row(3, 0)))
    checkResult(
      skipping.sendMsgToDst(lit(1)).sendMsgToSrc(lit(10)),
      Seq(Row(1, 10), Row(2, 0), Row(3, 1)))
    // NULL flags are false.
    checkResult(
      skipping.sendMsgToDst(lit(1)).setInitialActiveVertexExpression(lit(null)),
      Seq(Row(1, 0), Row(2, 0), Row(3, 0)))
  }

  test("skip messages with active flags updated in every iteration") {
    // Single-source shortest paths from the vertex 1: only the vertices whose distance changed
    // send messages.
    val g = GraphFrame(
      (1 to 5).toDF(ID),
      Seq((1, 2, 1), (2, 3, 1), (1, 3, 5), (3, 4, 1), (4, 5, 1), (1, 5, 10))
        .toDF(SRC, DST, "w"))
    val newDistance = when(col("distance").isNull || Pregel.msg < col("distance"), Pregel.msg)
      .otherwise(col("distance"))
    checkResult(
      g.pregel
        .setMaxIter(10)
        .withVertexColumn("distance", when(col(ID) === 1, 0), newDistance)
        .sendMsgToDst(Pregel.src("distance") + Pregel.edge("w"))
        .aggMsgs(min(Pregel.msg))
        .setInitialActiveVertexExpression(col(ID) === 1)
        .setUpdateActiveVertexExpression(
          Pregel.msg.isNotNull && (col("distance").isNull || Pregel.msg < col("distance")))
        .setSkipMessagesFromNonActiveVertices(true)
        .setStopIfAllNonActiveVertices(true),
      Seq(Row(1, 0), Row(2, 1), Row(3, 2), Row(4, 3), Row(5, 4)))
  }

  test("early stopping and stop if all the vertices are not active together") {
    // The 5th iteration sends no message: early stopping drops it, all the vertices are active.
    checkResult(
      propagation(chain(5))
        .setMaxIter(100)
        .setEarlyStopping(true)
        .setStopIfAllNonActiveVertices(true),
      (1 to 5).map(i => Row(i, 1, 4)))
    // No vertex is active after the 1st iteration, which sent messages: it is applied.
    checkResult(
      propagation(chain(5))
        .setMaxIter(100)
        .setEarlyStopping(true)
        .setStopIfAllNonActiveVertices(true)
        .setUpdateActiveVertexExpression(lit(false)),
      Row(1, 1, 1) +: Row(2, 1, 1) +: (3 to 5).map(i => Row(i, 0, 1)))
  }

  test("the updates see the values of the previous iteration") {
    // Each update reads the other column, so one iteration swaps the values.
    val swap = chain(2).pregel
      .withVertexColumn("a", lit(1), col("b"))
      .withVertexColumn("b", lit(10), col("a"))
      .sendMsgToDst(lit(1))
      .aggMsgs(sum(Pregel.msg))
    checkResult(swap.setMaxIter(1), Seq(Row(1, 10, 1), Row(2, 10, 1)))
    checkResult(swap.setMaxIter(2), Seq(Row(1, 1, 10), Row(2, 1, 10)))
  }

  test("vertex columns that only the updates read") {
    // A personalized propagation: only the update reads "source".
    val g = GraphFrame(
      (1 to 3).map(i => (i, i == 1)).toDF(ID, "source").withColumn("unused", lit("x")),
      Seq((1, 2), (2, 3)).toDF(SRC, DST))
    val pregel = g.pregel
      .setMaxIter(2)
      .withVertexColumn(
        "v",
        lit(0),
        when(col("source"), lit(100)).otherwise(coalesce(Pregel.msg, lit(0))))
      .sendMsgToDst(Pregel.src("v"))
      .aggMsgs(max(Pregel.msg))
    withSQLConf(GraphConf.STATIC_DATA_MODE.key -> GraphConf.StaticDataMode.DISK.toString) {
      val writes = stateWrites(checkResult(pregel, Seq(Row(1, 100), Row(2, 100), Row(3, 0))))
      assert(writes(0)._1 === Seq(ID, "source", "v"))
    }
  }

  for (mode <- GraphConf.StaticDataMode.values.toSeq) {
    test(s"column names with dots with $mode static data") {
      val g = GraphFrame(
        (1 to 3).toDF(ID).withColumn("a.b", col(ID) * 10),
        Seq((1, 2), (2, 3)).toDF(SRC, DST).withColumn("w.x", lit(1)))
      withSQLConf(GraphConf.STATIC_DATA_MODE.key -> mode.toString) {
        withResult(
          g.pregel
            .setMaxIter(2)
            .withVertexColumn("r.s", col("`a.b`"), coalesce(Pregel.msg, col("`r.s`")))
            // Reads the source, the edge and the destination.
            .sendMsgToDst(when(Pregel.dst("a.b") > 0, Pregel.src("r.s") + Pregel.edge("w.x")))
            .aggMsgs(max(Pregel.msg))) { result =>
          assert(result.columns.toSeq === Seq(ID, "r.s"))
          checkAnswer(result, Seq(Row(1, 10), Row(2, 11), Row(3, 12)))
        }
      }
    }
  }

  test("new vertex column based on a nullable column") {
    val vertices = Seq(1L, 2L, 3L, 4L)
      .toDF(ID)
      .withColumn("nullable", when(col(ID) % 2 === 0, lit(null)).otherwise(lit(1)))
    val g = GraphFrame(vertices, Seq((1L, 2L), (2L, 3L), (3L, 4L), (4L, 1L)).toDF(SRC, DST))
    checkResult(
      g.pregel
        .withVertexColumn(
          "new",
          when(col("nullable").isNull, lit(0)).otherwise(lit(1)),
          col("new") + Pregel.msg)
        .sendMsgToDst(lit(1))
        .aggMsgs(last(Pregel.msg))
        .setMaxIter(1),
      Seq(Row(1L, 2), Row(2L, 1), Row(3L, 2), Row(4L, 1)))
  }

  test("messages from edge columns only") {
    val g = GraphFrame(
      (0L to 3L).toDF(ID),
      Seq((0L, 1L, 1.0), (1L, 2L, 2.0), (2L, 3L, 3.0)).toDF(SRC, DST, "weight"))
    checkResult(
      g.pregel
        .setMaxIter(1)
        .withVertexColumn("balance", lit(0.0), coalesce(Pregel.msg, col("balance")))
        .sendMsgToDst(Pregel.edge("weight"))
        .sendMsgToSrc(-Pregel.edge("weight"))
        .aggMsgs(sum(Pregel.msg)),
      Seq(Row(0L, -1.0), Row(1L, -1.0), Row(2L, -1.0), Row(3L, 3.0)))
  }

  test("vertex IDs of the triplets") {
    val g = GraphFrame((0L to 3L).toDF(ID), Seq((0L, 1L), (1L, 2L), (2L, 3L)).toDF(SRC, DST))
    checkResult(
      g.pregel
        .setMaxIter(1)
        .withVertexColumn("received", lit(0L), coalesce(Pregel.msg, col("received")))
        .sendMsgToDst(Pregel.src(ID) + Pregel.dst(ID))
        .aggMsgs(sum(Pregel.msg)),
      Seq(Row(0L, 0L), Row(1L, 1L), Row(2L, 3L), Row(3L, 5L)))
  }

  test("destination columns in conditions, map keys, array indices and nested fields") {
    val vertices = Seq((0L, true, 10L, "a", 1), (1L, false, 20L, "b", 2), (2L, true, 30L, "a", 1))
      .toDF(ID, "flag", "value", "key", "idx")
      .selectExpr("*", "named_struct('x', value * 2, 'y', value * 3) AS location")
    val edges = Seq(
      (0L, 1L, Map("a" -> 10L, "b" -> 20L), Seq(100L, 200L)),
      (1L, 2L, Map("a" -> 30L, "b" -> 40L), Seq(300L, 400L)))
      .toDF(SRC, DST, "weights", "values")
    def received(message: Column): Pregel = GraphFrame(vertices, edges).pregel
      .setMaxIter(1)
      .withVertexColumn("received", lit(0L), coalesce(Pregel.msg, col("received")))
      .sendMsgToDst(message)
      .aggMsgs(sum(Pregel.msg))
    checkResult(
      received(when(Pregel.dst("flag"), Pregel.src("value"))),
      Seq(Row(0L, 0L), Row(1L, 0L), Row(2L, 20L)))
    checkResult(
      received(element_at(Pregel.edge("weights"), Pregel.dst("key"))),
      Seq(Row(0L, 0L), Row(1L, 20L), Row(2L, 30L)))
    checkResult(
      received(element_at(Pregel.edge("values"), Pregel.dst("idx"))),
      Seq(Row(0L, 0L), Row(1L, 200L), Row(2L, 300L)))
    checkResult(
      received(Pregel.dst("location")("x") + Pregel.src("location")("y")),
      Seq(Row(0L, 0L), Row(1L, 70L), Row(2L, 120L)))
  }

  test("SQL expressions") {
    checkResult(
      chain(3).pregel
        .setMaxIter(2)
        .withVertexColumn(
          "value",
          "CASE WHEN id = 1 THEN 1 ELSE 0 END",
          "coalesce(_pregel_msg_, value)")
        .sendMsgToDst("src.value")
        .aggMsgs("max(_pregel_msg_)")
        .setSkipMessagesFromNonActiveVertices(true)
        .setInitialActiveVertexExpression("id = 1")
        .setUpdateActiveVertexExpression("_pregel_msg_ IS NOT NULL"),
      Seq(Row(1, 1), Row(2, 1), Row(3, 1)))
  }

  test("new columns whose types change with the updates") {
    checkResult(
      chain(3).pregel
        .setMaxIter(3)
        .withVertexColumn("value", lit(null), coalesce(Pregel.msg, lit(0L)) + 1)
        .sendMsgToDst(lit(1L))
        .aggMsgs(sum(Pregel.msg)),
      Seq(Row(1, 1L), Row(2, 2L), Row(3, 2L)))
  }

  test("empty graph") {
    val g = GraphFrame(Seq.empty[Long].toDF(ID), Seq.empty[(Long, Long)].toDF(SRC, DST))
    checkResult(propagation(g).setEarlyStopping(true), Nil)
    checkResult(propagation(g), Nil)
  }

  test("missing parameters") {
    val g = chain(3)
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        g.pregel.sendMsgToDst(lit(1)).aggMsgs(sum(Pregel.msg)).run()
      },
      condition = "GRAPH_MISSING_PARAMETER",
      parameters = Map(
        "operation" -> "pregel",
        "parameter" -> "at least one new vertex column",
        "methods" -> "`withVertexColumn`"))
    checkError(
      exception = intercept[SparkRuntimeException] {
        g.pregel.withVertexColumn("v", lit(0), lit(0)).aggMsgs(sum(Pregel.msg)).run()
      },
      condition = "GRAPH_NO_MESSAGES",
      parameters = Map("operation" -> "pregel", "methods" -> "`sendMsgToSrc`, `sendMsgToDst`"))
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        g.pregel.withVertexColumn("v", lit(0), lit(0)).sendMsgToDst(lit(1)).run()
      },
      condition = "GRAPH_MISSING_PARAMETER",
      parameters = Map(
        "operation" -> "pregel",
        "parameter" -> "a message aggregation",
        "methods" -> "`aggMsgs`"))
    intercept[IllegalArgumentException](g.pregel.setMaxIter(0))
  }

  test("invalid column names fail before any Spark job") {
    val g = GraphFrame(Seq((1L, "a"), (2L, "b")).toDF(ID, "name"), Seq((1L, 2L)).toDF(SRC, DST))
    def withColumns(graph: GraphFrame, names: String*): Pregel =
      names.foldLeft(graph.pregel.sendMsgToDst(lit(1)).aggMsgs(sum(Pregel.msg))) { (p, name) =>
        p.withVertexColumn(name, lit(0), lit(0))
      }
    def run(graph: GraphFrame, names: String*): Unit = withColumns(graph, names: _*).run()
    val reservedNames = "`_pregel_msg_`, `_pregel_is_active`, `_pregel_received`"

    val descriptions = jobDescriptions {
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
        checkError(
          exception = intercept[AnalysisException](run(g, "NAME")),
          condition = "COLUMN_ALREADY_EXISTS",
          parameters = Map("columnName" -> "`NAME`"))
        checkError(
          exception = intercept[AnalysisException](run(g, "v", "V")),
          condition = "COLUMN_ALREADY_EXISTS",
          parameters = Map("columnName" -> "`V`"))
        checkError(
          exception = intercept[AnalysisException](run(g, "_PREGEL_MSG_")),
          condition = "GRAPH_RESERVED_NEW_COLUMN_NAME",
          parameters = Map(
            "columnName" -> "`_PREGEL_MSG_`",
            "operation" -> "pregel",
            "reservedNames" -> reservedNames))
        checkError(
          exception = intercept[AnalysisException] {
            run(GraphFrame(g.vertices.withColumn("_pregel_is_active", lit(1)), g.edges), "v")
          },
          condition = "GRAPH_RESERVED_COLUMN_NAME",
          parameters = Map(
            "dataFrameKind" -> "vertices",
            "columnName" -> "`_pregel_is_active`",
            "operation" -> "pregel",
            "reservedNames" -> reservedNames))
        intercept[AnalysisException] {
          g.pregel
            .withVertexColumn("v", lit(0), col("unknown"))
            .sendMsgToDst(lit(1))
            .aggMsgs(sum(Pregel.msg))
            .run()
        }
        intercept[AnalysisException] {
          g.pregel
            .withVertexColumn("v", lit(0), lit(0))
            .sendMsgToDst(Pregel.src("unknown"))
            .aggMsgs(sum(Pregel.msg))
            .run()
        }
      }
    }
    assert(descriptions.isEmpty)
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      checkResult(withColumns(g, "NAME", "v", "V"), Seq(Row(1L, 0, 0, 0), Row(2L, 0, 0, 0)))
    }
  }

  // The physical plans of the writes of the vertex states that `body` runs, by iteration.
  private def stateWrites(body: => Unit): Map[Int, (Seq[String], SparkPlan)] = {
    val writes = mutable.Map.empty[Int, (Seq[String], SparkPlan)]
    val state = ".*-state-(\\d+)".r
    val listener = new QueryExecutionListener {
      override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit =
        // The write is under an AdaptiveSparkPlanExec, which the AQE-aware `collect` enters.
        collect(qe.executedPlan) {
          case DataWritingCommandExec(c: InsertIntoHadoopFsRelationCommand, child) =>
            (c.outputPath.getName, c.outputColumnNames, child)
        }.foreach {
          case (state(i), columns, child) =>
            writes.synchronized(writes(i.toInt) = (columns, child))
          case _ =>
        }
      override def onFailure(funcName: String, qe: QueryExecution, error: Exception): Unit = ()
    }
    spark.listenerManager.register(listener)
    try {
      body
      spark.sparkContext.listenerBus.waitUntilEmpty()
    } finally {
      spark.listenerManager.unregister(listener)
    }
    writes.synchronized(writes.toMap)
  }

  private def numExchanges(plan: SparkPlan): Int =
    collect(plan) { case e: ShuffleExchangeExec => e }.length

  test("an iteration shuffles only the messages") {
    withSQLConf(
      GraphConf.STATIC_DATA_MODE.key -> GraphConf.StaticDataMode.DISK.toString,
      // A broadcast would hide the shuffles of the joins.
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      val g =
        GraphFrame(pageRankGraph.vertices.withColumn("name", lit("unused")), pageRankGraph.edges)
      val writes = stateWrites(withResult(pageRank(g))(checkRanks))
      assert(writes.keySet === (0 to 5).toSet)
      // Only the referenced vertex columns are stored.
      assert(writes(0)._1 === Seq(ID, "outDegree", "rank"))
      (1 to 5).foreach { i =>
        val plan = writes(i)._2
        assert(numExchanges(plan) === 1, plan)
      }
    }
  }

  test("destination columns cost a shuffle of the edges") {
    withSQLConf(
      GraphConf.STATIC_DATA_MODE.key -> GraphConf.StaticDataMode.DISK.toString,
      // A broadcast would hide the shuffles of the joins.
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      val writes = stateWrites(withResult(propagation(chain(5)).setMaxIter(2))(_ => ()))
      // The triplets for the join of the destination vertices, and the messages.
      assert(numExchanges(writes(2)._2) === 2, writes(2)._2)
    }
  }

  // The descriptions of the jobs that `body` starts, "null" for a job without a description.
  private def jobDescriptions(body: => Unit): Seq[String] = {
    val descriptions = mutable.ArrayBuffer.empty[String]
    val listener = new SparkListener {
      override def onJobStart(event: SparkListenerJobStart): Unit = descriptions.synchronized {
        descriptions += String.valueOf(
          Option(event.properties).map(_.getProperty(SparkContext.SPARK_JOB_DESCRIPTION)).orNull)
      }
    }
    spark.sparkContext.addSparkListener(listener)
    try {
      body
      spark.sparkContext.listenerBus.waitUntilEmpty()
    } finally {
      spark.sparkContext.removeSparkListener(listener)
    }
    descriptions.synchronized(descriptions.toSeq)
  }

  test("job descriptions") {
    val descriptions = jobDescriptions(withResult(propagation(chain(5)).setMaxIter(2))(_ => ()))
    assert(
      descriptions.toSet === Set(
        "Pregel: initialization",
        "Pregel: iteration 1 / 2",
        "Pregel: iteration 2 / 2",
        "Pregel: materializing final result"))
    val custom = jobDescriptions {
      withResult(propagation(chain(5)).setMaxIter(1).setJobDescriptionPrefix("my run"))(_ => ())
    }
    assert(
      custom.toSet === Set(
        "my run: initialization",
        "my run: iteration 1 / 1",
        "my run: materializing final result"))
  }

  test("the active flags are not checked after the last iteration") {
    // The number of jobs of each iteration.
    def jobsPerIteration(pregel: => Pregel): Seq[Int] = {
      val descriptions = jobDescriptions(withResult(pregel)(_ => ()))
      (1 to 3).map(i => descriptions.count(_ == s"Pregel: iteration $i / 3"))
    }
    def run: Pregel = propagation(chain(5)).setMaxIter(3)
    val plain = jobsPerIteration(run)
    // The check runs jobs in every iteration but the last; how many depends on AQE.
    val withActive = jobsPerIteration(run.setStopIfAllNonActiveVertices(true))
    assert(withActive.take(2).zip(plain).forall { case (n, p) => n > p }, (withActive, plain))
    assert(withActive(2) === plain(2), (withActive, plain))
    // The messages are still checked after the last iteration: they decide whether it is applied.
    val withMessages = jobsPerIteration(run.setEarlyStopping(true))
    assert(withMessages.zip(plain).forall { case (n, p) => n > p }, (withMessages, plain))
  }

  test("the job description of the caller is restored") {
    val sc = spark.sparkContext
    sc.setJobDescription("caller")
    try {
      withResult(propagation(chain(3)).setMaxIter(1))(_ => ())
      assert(sc.getLocalProperty(SparkContext.SPARK_JOB_DESCRIPTION) === "caller")
      // Fails before the iterations.
      intercept[AnalysisException](propagation(chain(3)).aggMsgs(col("unknown")).run())
      assert(sc.getLocalProperty(SparkContext.SPARK_JOB_DESCRIPTION) === "caller")
      // Fails in an iteration.
      assertNoPersistedDataLeak {
        intercept[Exception](failingInSecondIteration.run())
      }
      assert(sc.getLocalProperty(SparkContext.SPARK_JOB_DESCRIPTION) === "caller")
    } finally {
      sc.setJobDescription(null)
    }
  }

  test("a long lineage in the MEMORY mode logs a warning") {
    // The warnings of a run: interval 0 disables the lineage cuts.
    def warnings(
        mode: GraphConf.StaticDataMode.Value,
        interval: Int,
        maxIter: Int): Seq[String] = {
      val appender = new LogAppender("pregel lineage")
      withSQLConf(GraphConf.STATIC_DATA_MODE.key -> mode.toString) {
        withLogAppender(appender, level = Some(Level.WARN)) {
          withResult(propagation(chain(3)).setMaxIter(maxIter).setCheckpointInterval(interval)) {
            _ => ()
          }
        }
      }
      appender.loggingEvents
        .map(_.getMessage.getFormattedMessage)
        .filter(_.contains("without a lineage cut"))
        .toSeq
    }
    val memory = GraphConf.StaticDataMode.MEMORY
    val logged = warnings(memory, interval = 0, maxIter = 5)
    assert(logged.size === 1, logged)
    assert(logged.head.contains("up to 5 iterations"), logged)
    assert(warnings(memory, interval = 5, maxIter = 6).size === 1)
    // At most 4 iterations without a cut.
    assert(warnings(memory, interval = 4, maxIter = 6).isEmpty)
    assert(warnings(memory, interval = 0, maxIter = 4).isEmpty)
    assert(warnings(memory, interval = 10, maxIter = 4).isEmpty)
    // The DISK mode cuts the lineage in every iteration.
    assert(warnings(GraphConf.StaticDataMode.DISK, interval = 0, maxIter = 5).isEmpty)
  }

  test("setters take precedence over the configurations") {
    withSQLConf(
      GraphConf.CHECKPOINT_INTERVAL.key -> "3",
      GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.RELIABLE.toString,
      GraphConf.STORAGE_LEVEL.key -> "MEMORY_ONLY") {
      val pregel = chain(3).pregel
      assert(pregel.getCheckpointInterval === 3)
      assert(!pregel.getUseLocalCheckpoints)
      assert(pregel.getIntermediateStorageLevel === StorageLevel.MEMORY_ONLY)
      assert(pregel.getJobDescriptionPrefix === "Pregel")
      pregel
        .setCheckpointInterval(1)
        .setUseLocalCheckpoints(true)
        .setIntermediateStorageLevel(StorageLevel.DISK_ONLY)
      assert(pregel.getCheckpointInterval === 1)
      assert(pregel.getUseLocalCheckpoints)
      assert(pregel.getIntermediateStorageLevel === StorageLevel.DISK_ONLY)
    }
  }

  // The lineage cuts that `body` makes: the action, "checkpoint" or "localCheckpoint", and the
  // job description when it ran. The checkpoint of the result is not a lineage cut.
  private def lineageCuts(body: => Unit): Seq[(String, String)] = {
    val descriptions = mutable.Map.empty[Long, String]
    val cuts = mutable.ArrayBuffer.empty[(String, String)]
    val listener = new SparkListener {
      override def onOtherEvent(event: SparkListenerEvent): Unit = synchronized {
        event match {
          case e: SparkListenerSQLExecutionStart => descriptions(e.executionId) = e.description
          case e: SparkListenerSQLExecutionEnd =>
            val action = CacheTestUtils.executionName(e)
            action.filter(Set("checkpoint", "localCheckpoint")).foreach { action =>
              cuts += action -> descriptions(e.executionId)
            }
          case _ =>
        }
      }
    }
    spark.sparkContext.addSparkListener(listener)
    try {
      body
      spark.sparkContext.listenerBus.waitUntilEmpty()
    } finally {
      spark.sparkContext.removeSparkListener(listener)
    }
    listener.synchronized(cuts.toSeq.filter(_._2.contains("iteration")))
  }

  test("the lineage cuts of the MEMORY mode") {
    def cuts(
        mode: GraphConf.StaticDataMode.Value,
        interval: Int,
        useLocal: Boolean): Seq[(String, String)] = {
      withSQLConf(GraphConf.STATIC_DATA_MODE.key -> mode.toString) {
        lineageCuts {
          withResult(
            propagation(chain(8))
              .setMaxIter(6)
              .setCheckpointInterval(interval)
              .setUseLocalCheckpoints(useLocal)) { result =>
            checkAnswer(result, (1 to 8).map(i => Row(i, if (i <= 7) 1 else 0, 6)))
          }
        }
      }
    }
    val memory = GraphConf.StaticDataMode.MEMORY
    assert(
      cuts(memory, interval = 2, useLocal = true) ===
        Seq(2, 4, 6).map(i => "localCheckpoint" -> s"Pregel: iteration $i / 6"))
    assert(
      cuts(memory, interval = 3, useLocal = false) ===
        Seq(3, 6).map(i => "checkpoint" -> s"Pregel: iteration $i / 6"))
    assert(cuts(memory, interval = 0, useLocal = true).isEmpty)
    // The pushes of the DISK mode cut the lineage.
    assert(cuts(GraphConf.StaticDataMode.DISK, interval = 1, useLocal = true).isEmpty)
  }

  test("the storage level of the setter is used") {
    withSQLConf(
      GraphConf.STATIC_DATA_MODE.key -> GraphConf.StaticDataMode.MEMORY.toString,
      GraphConf.STORAGE_LEVEL.key -> "MEMORY_ONLY") {
      val levels = mutable.Set.empty[StorageLevel]
      val listener = new SparkListener {
        override def onStageCompleted(event: SparkListenerStageCompleted): Unit =
          levels.synchronized(
            event.stageInfo.rddInfos.foreach(info => levels += info.storageLevel))
      }
      spark.sparkContext.addSparkListener(listener)
      try {
        // The persisted states and edges, the local lineage cuts and the local result.
        withResult(
          propagation(chain(5))
            .setMaxIter(4)
            .setCheckpointInterval(1)
            .setUseLocalCheckpoints(true)
            .setIntermediateStorageLevel(StorageLevel.DISK_ONLY))(_ => ())
        spark.sparkContext.listenerBus.waitUntilEmpty()
      } finally {
        spark.sparkContext.removeSparkListener(listener)
      }
      assert(
        levels.synchronized(levels.toSet.diff(Set(StorageLevel.NONE))) ===
          Set(StorageLevel.DISK_ONLY))
    }
  }

  test("setWorkDir takes precedence over spark.graph.workDir") {
    withTempDir { dir =>
      // A file cannot contain the run directory, so a run that uses it fails.
      val file = new File(dir, "file")
      assert(file.createNewFile())
      val (valid, invalid) = (dir.getCanonicalPath, file.getCanonicalPath)
      withSQLConf(
        GraphConf.STATIC_DATA_MODE.key -> GraphConf.StaticDataMode.DISK.toString,
        GraphConf.WORK_DIR.key -> invalid) {
        checkResult(
          propagation(chain(3)).setMaxIter(2).setWorkDir(valid),
          (1 to 3).map(i => Row(i, 1, 2)))
        assert(dir.list().toSeq === Seq("file"))
      }
      withSQLConf(
        GraphConf.STATIC_DATA_MODE.key -> GraphConf.StaticDataMode.DISK.toString,
        GraphConf.WORK_DIR.key -> valid) {
        assertNoPersistedDataLeak {
          intercept[Exception](propagation(chain(3)).setWorkDir(invalid).run())
        }
      }
    }
    intercept[IllegalArgumentException](chain(3).pregel.setWorkDir(""))
  }

  test("getWorkDir falls back to spark.graph.workDir and the checkpoint directory") {
    assert(chain(3).pregel.getWorkDir === spark.sparkContext.getCheckpointDir)
    withSQLConf(GraphConf.WORK_DIR.key -> "/conf") {
      assert(chain(3).pregel.getWorkDir === Some("/conf"))
      assert(chain(3).pregel.setWorkDir("/given").getWorkDir === Some("/given"))
    }
  }

  // Runs `body` without the checkpoint directory of the SparkContext, which GraphFrameTestBase
  // sets for the whole suite.
  private def withoutCheckpointDir[T](body: => T): T = {
    val sc = spark.sparkContext
    val saved = sc.checkpointDir
    sc.checkpointDir = None
    try {
      body
    } finally {
      sc.checkpointDir = saved
    }
  }

  test("the directories that a run needs") {
    def failsWithoutCheckpointDir(pregel: => Pregel): Unit = assertNoPersistedDataLeak {
      checkError(
        exception = intercept[SparkException](pregel.run()),
        condition = "CHECKPOINT_DIRECTORY_NOT_SET",
        parameters = Map.empty)
    }
    def run: Pregel = propagation(chain(3)).setMaxIter(2).setCheckpointInterval(1)
    val expected = (1 to 3).map(i => Row(i, 1, 2))

    withTempDir { workDir =>
      val path = workDir.getCanonicalPath
      withoutCheckpointDir {
        withSQLConf(GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.LOCAL.toString) {
          withSQLConf(GraphConf.STATIC_DATA_MODE.key -> GraphConf.StaticDataMode.DISK.toString) {
            failsWithoutCheckpointDir(run)
            checkResult(run.setWorkDir(path), expected)
            failsWithoutCheckpointDir(run.setWorkDir(path).setUseLocalCheckpoints(false))
          }
          withSQLConf(
            GraphConf.STATIC_DATA_MODE.key -> GraphConf.StaticDataMode.MEMORY.toString) {
            checkResult(run, expected)
            failsWithoutCheckpointDir(run.setUseLocalCheckpoints(false))
          }
        }
      }
      assert(workDir.list().isEmpty)
    }
  }

  test("column types that Parquet cannot store fail the DISK mode only") {
    val g = chain(3)
    def run: Pregel = g.pregel
      .setMaxIter(2)
      .withVertexColumn("period", make_interval(lit(0), lit(1)), col("period"))
      .sendMsgToDst(lit(1))
      .aggMsgs(sum(Pregel.msg))
    withSQLConf(GraphConf.STATIC_DATA_MODE.key -> GraphConf.StaticDataMode.DISK.toString) {
      assertNoPersistedDataLeak {
        val e = intercept[AnalysisException](run.run())
        assert(e.getCondition === "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE", e.getMessage)
      }
    }
    withSQLConf(GraphConf.STATIC_DATA_MODE.key -> GraphConf.StaticDataMode.MEMORY.toString) {
      withResult(run)(result => assert(result.count() === 3))
    }
  }

  test("the checkpoint type of the setter is used for the result") {
    val checkpointDir = new File(new Path(spark.sparkContext.getCheckpointDir.get).toUri)

    // The number of new persisted RDDs and of new checkpoint files that the result keeps.
    def resultStorage(mode: GraphConf.CheckpointMode.Value, useLocal: Boolean): (Int, Int) = {
      withSQLConf(
        GraphConf.CHECKPOINT_MODE.key -> mode.toString,
        GraphConf.STATIC_DATA_MODE.key -> GraphConf.StaticDataMode.DISK.toString) {
        val rddsBefore = spark.sparkContext.getPersistentRDDs.keySet.toSet
        val filesBefore = numFiles(checkpointDir)
        val result = propagation(chain(3)).setMaxIter(2).setUseLocalCheckpoints(useLocal).run()
        try {
          (
            spark.sparkContext.getPersistentRDDs.keySet.count(!rddsBefore.contains(_)),
            numFiles(checkpointDir) - filesBefore)
        } finally {
          GraphCheckpointer.releaseResult(result)
        }
      }
    }

    assert(resultStorage(GraphConf.CheckpointMode.RELIABLE, useLocal = true) === (1, 0))
    assert(resultStorage(GraphConf.CheckpointMode.LOCAL, useLocal = false) === (0, 1))
  }

  private def numFiles(dir: File): Int = Option(dir.list()).map(_.length).getOrElse(0)

  for {
    staticDataMode <- GraphConf.StaticDataMode.values.toSeq
    checkpointMode <- GraphConf.CheckpointMode.values.toSeq
  } {
    test(s"no leaks with $staticDataMode static data and $checkpointMode checkpoints") {
      withTempDir { workDir =>
        withSQLConf(
          GraphConf.STATIC_DATA_MODE.key -> staticDataMode.toString,
          GraphConf.CHECKPOINT_MODE.key -> checkpointMode.toString,
          GraphConf.CHECKPOINT_INTERVAL.key -> "1",
          GraphConf.WORK_DIR.key -> workDir.getCanonicalPath) {
          val checkpointDir = new File(new Path(spark.sparkContext.getCheckpointDir.get).toUri)
          val checkpointFilesBefore = numFiles(checkpointDir)
          val persistedBefore = spark.sparkContext.getPersistentRDDs.size
          // The lineage cuts of the MEMORY mode do not pile up during the run.
          var maxPersisted = 0
          val listener = new SparkListener {
            override def onJobStart(event: SparkListenerJobStart): Unit = synchronized {
              maxPersisted = maxPersisted.max(spark.sparkContext.getPersistentRDDs.size)
            }
          }
          spark.sparkContext.addSparkListener(listener)
          try {
            // With early stopping, the last iteration is removed.
            checkResult(
              propagation(chain(5)).setMaxIter(100).setEarlyStopping(true),
              (1 to 5).map(i => Row(i, 1, 4)))
            spark.sparkContext.listenerBus.waitUntilEmpty()
          } finally {
            spark.sparkContext.removeSparkListener(listener)
          }
          assert(maxPersisted - persistedBefore <= 5, maxPersisted - persistedBefore)
          assert(numFiles(workDir) === 0)
          assert(numFiles(checkpointDir) === checkpointFilesBefore)
        }
      }
    }
  }

  test("no leaks when an iteration fails") {
    for (mode <- GraphConf.StaticDataMode.values.toSeq) {
      withTempDir { workDir =>
        withSQLConf(
          GraphConf.STATIC_DATA_MODE.key -> mode.toString,
          GraphConf.CHECKPOINT_INTERVAL.key -> "1",
          GraphConf.WORK_DIR.key -> workDir.getCanonicalPath) {
          val descriptions = jobDescriptions {
            assertNoPersistedDataLeak {
              val e = intercept[Exception](failingInSecondIteration.run())
              assert(e.getMessage.contains("boom"), e)
            }
          }
          assert(descriptions.contains("Pregel: iteration 2 / 5"), descriptions)
          assert(!descriptions.contains("Pregel: iteration 3 / 5"), descriptions)
          assert(numFiles(workDir) === 0)
        }
      }
    }
  }
}
