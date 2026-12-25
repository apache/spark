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

package org.apache.spark.graph.lib.clustering

import java.io.File

import scala.collection.mutable

import org.apache.hadoop.fs.Path

import org.apache.spark.{SparkContext, SparkException}
import org.apache.spark.graph.{GraphFrame, GraphFrameTestBase}
import org.apache.spark.graph.GraphFrame.{DST, ID, SRC}
import org.apache.spark.graph.lib.clustering.LabelPropagation.{ALGO_GRAPHFRAMES, ALGO_GRAPHX}
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent, SparkListenerJobStart}
import org.apache.spark.sql.{AnalysisException, DataFrame, QueryTest, Row}
import org.apache.spark.sql.execution.{LogicalRDD, QueryExecution, SparkPlan}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.command.DataWritingCommandExec
import org.apache.spark.sql.execution.datasources.InsertIntoHadoopFsRelationCommand
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.execution.ui.{SparkListenerSQLExecutionEnd, SparkListenerSQLExecutionStart}
import org.apache.spark.sql.functions.{col, lit, raise_error, when}
import org.apache.spark.sql.graph.{CacheTestUtils, GraphCheckpointer, GraphConf}
import org.apache.spark.sql.graph.GraphConf.StaticDataMode
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataType, IntegerType, LongType, StringType}
import org.apache.spark.sql.util.QueryExecutionListener
import org.apache.spark.storage.StorageLevel

class LabelPropagationSuite
    extends QueryTest
    with GraphFrameTestBase
    with AdaptiveSparkPlanHelper {

  import LabelPropagationSuite._
  import testImplicits._

  private val LABEL = "label"

  /**
   * An algorithm and the storage mode of the shared tests.
   *
   * @param staticDataMode
   *   the "spark.graph.staticDataMode" of the runs; `None` if the algorithm ignores it
   */
  private case class Variant(algorithm: String, staticDataMode: Option[StaticDataMode.Value]) {

    def name: String = algorithm + staticDataMode.fold("")(mode => s" ($mode)")

    def conf: Seq[(String, String)] =
      staticDataMode.map(mode => GraphConf.STATIC_DATA_MODE.key -> mode.toString).toSeq

    def lp(g: GraphFrame): LabelPropagation = g.labelPropagation.setAlgorithm(algorithm)
  }

  private val variants: Seq[Variant] = Seq(
    Variant(ALGO_GRAPHFRAMES, Some(StaticDataMode.DISK)),
    Variant(ALGO_GRAPHFRAMES, Some(StaticDataMode.MEMORY)),
    Variant(ALGO_GRAPHX, None))

  private def graph(vertices: Seq[Long], edges: Seq[(Long, Long)]): GraphFrame =
    GraphFrame(vertices.toDF(ID), edges.toDF(SRC, DST))

  // Two cliques of n vertices, 0 until n and n until 2n, linked by the edge from 0 to n.
  private def twoBlobs(n: Int): GraphFrame = {
    val blob = (from: Long) =>
      for (v1 <- from until from + n; v2 <- v1 + 1L until from + n) yield (v1, v2)
    graph(0L until 2L * n, blob(0L) ++ blob(n.toLong) :+ ((0L, n.toLong)))
  }

  /** Runs the algorithm, checks that the result is checkpointed and releases it after `check`. */
  private def withLabels(lp: => LabelPropagation)(check: DataFrame => Unit): Unit = {
    assertNoPersistedDataLeak {
      val labels = lp.run()
      try {
        assert(
          labels.queryExecution.analyzed.isInstanceOf[LogicalRDD],
          s"The result is not checkpointed:\n${labels.queryExecution.analyzed}")
        assert(labels.columns.toSeq === Seq(ID, LABEL))
        check(labels)
      } finally {
        GraphCheckpointer.releaseResult(labels)
      }
    }
  }

  /** The label of every vertex, checking that every vertex has one label. */
  private def labelsOf(lp: => LabelPropagation): Map[Any, Any] = {
    var result = Map.empty[Any, Any]
    withLabels(lp) { labels =>
      val rows = labels.collect()
      assert(rows.map(_.get(0)).distinct.length === rows.length, "A vertex has several labels.")
      result = rows.map(row => row.get(0) -> row.get(1)).toMap
    }
    result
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

  /** The number of iterations of a "graphframes" run, from its job descriptions. */
  private def numIterations(lp: => LabelPropagation): Int = {
    val descriptions = jobDescriptions(withLabels(lp)(_ => ()))
    descriptions.filter(_.contains("iteration")).distinct.length
  }

  // The checkpoints of the iterations that `body` runs: the action and the job description.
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

  // Shared tests: every algorithm, in every storage mode that changes how it runs.

  for (variant <- variants) {

    def sharedTest(name: String)(body: => Unit): Unit =
      test(s"${variant.name}: $name")(withSQLConf(variant.conf: _*)(body))

    import variant.lp

    sharedTest("two cliques linked by an edge get one label each") {
      val labels = labelsOf(lp(twoBlobs(5)).setMaxIter(20))
      val first = (0L until 5L).map(labels).toSet
      val second = (5L until 10L).map(labels).toSet
      assert(first.size === 1)
      assert(second.size === 1)
      assert(first !== second)
    }

    sharedTest("LDBC Graphalytics CDLP test graphs") {
      Seq(LDBC_CDLP_DIRECTED, LDBC_CDLP_UNDIRECTED).foreach { dataset =>
        // The order of the IDs is the same for these types, so are the ties. With "graphx", the
        // ties between non-integral IDs follow the order of their long IDs instead.
        val idTypes =
          Seq[(DataType, Long => Any)]((LongType, identity), (IntegerType, _.toInt)) ++
            (if (variant.algorithm == ALGO_GRAPHFRAMES) Seq((StringType, (_: Long).toString))
             else Nil)
        idTypes.foreach { case (idType, toId) =>
          val g = GraphFrame(
            dataset.vertices.toDF(ID).select(col(ID).cast(idType).as(ID)),
            dataset.edges
              .toDF(SRC, DST)
              .select(col(SRC).cast(idType).as(SRC), col(DST).cast(idType).as(DST)))
          withLabels(lp(g).setMaxIter(dataset.maxIter)) { labels =>
            checkColumnType(labels.schema, LABEL, idType)
            checkAnswer(labels, dataset.labels.map { case (v, l) => Row(toId(v), toId(l)) })
          }
        }
      }
    }

    sharedTest("the labels are vertex IDs of the type of the vertex IDs") {
      val g = GraphFrame(
        Seq("a", "b", "c", "d", "e").toDF(ID),
        Seq(("a", "b"), ("b", "c"), ("c", "a"), ("d", "e")).toDF(SRC, DST))
      withLabels(lp(g).setMaxIter(5)) { labels =>
        checkColumnType(labels.schema, LABEL, StringType)
        val collected = labels.collect().map(row => row.getString(0) -> row.getString(1))
        assert(collected.length === 5, collected.toSeq)
        val rows = collected.toMap
        assert(rows.keySet === Set("a", "b", "c", "d", "e"))
        // The triangle gets one label after 2 iterations, and stays so.
        assert(Set("a", "b", "c").map(rows) === Set(rows("a")))
        assert(Set("a", "b", "c").contains(rows("a")))
        // d and e swap their labels in every iteration, whatever the long IDs are.
        assert(rows("d") === "e")
        assert(rows("e") === "d")
      }
    }

    sharedTest("a vertex without neighbors keeps its own label") {
      val withoutEdges = graph(Seq(1L, 2L, 3L), Nil)
      assert(labelsOf(lp(withoutEdges)) === Map(1L -> 1L, 2L -> 2L, 3L -> 3L))
      val isolated = graph(Seq(1L, 2L, 3L, 4L), Seq((1L, 2L), (2L, 3L), (3L, 1L)))
      assert(labelsOf(lp(isolated).setMaxIter(3))(4L) === 4L)
    }

    sharedTest("the edge directions do not matter") {
      val forward = graph(Seq(1L, 2L, 3L, 4L), Seq((1L, 2L), (2L, 3L), (3L, 4L), (4L, 1L)))
      val backward =
        graph(Seq(1L, 2L, 3L, 4L), Seq((2L, 1L), (3L, 2L), (4L, 3L), (1L, 4L)))
      (1 to 3).foreach { maxIter =>
        assert(
          labelsOf(lp(forward).setMaxIter(maxIter)) ===
            labelsOf(lp(backward).setMaxIter(maxIter)))
      }
    }

    sharedTest("every edge counts: edges in both directions, parallel edges and self-loops") {
      // Vertex 1 has the neighbors 2, 3 and 4. A vertex without duplicates would take label 2.
      val vertices = Seq(1L, 2L, 3L, 4L)
      val star = Seq((1L, 2L), (1L, 3L), (1L, 4L))
      assert(labelsOf(lp(graph(vertices, star)).setMaxIter(1))(1L) === 2L)
      assert(labelsOf(lp(graph(vertices, star :+ ((4L, 1L)))).setMaxIter(1))(1L) === 4L)
      assert(labelsOf(lp(graph(vertices, star :+ ((1L, 3L)))).setMaxIter(1))(1L) === 3L)
      // A self-loop counts its own label twice.
      val withLoop = graph(Seq(2L, 3L, 4L, 5L), Seq((5L, 2L), (5L, 3L), (5L, 4L), (5L, 5L)))
      assert(labelsOf(lp(withLoop).setMaxIter(1))(5L) === 5L)
    }

    sharedTest("synchronous updates: exactly maxIter iterations") {
      // A star oscillates: the center takes the smallest leaf, the leaves take the center.
      val star = graph(Seq(0L, 1L, 2L, 3L), Seq((0L, 1L), (0L, 2L), (0L, 3L)))
      assert(labelsOf(lp(star).setMaxIter(1)) === Map(0L -> 1L, 1L -> 0L, 2L -> 0L, 3L -> 0L))
      assert(labelsOf(lp(star).setMaxIter(2)) === Map(0L -> 0L, 1L -> 1L, 2L -> 1L, 3L -> 1L))
      assert(labelsOf(lp(star).setMaxIter(3)) === Map(0L -> 1L, 1L -> 0L, 2L -> 0L, 3L -> 0L))
    }

    sharedTest("the vertex and edge columns are not in the result") {
      val g = GraphFrame(
        Seq((1L, "x", 1), (2L, "y", 2)).toDF(ID, "name", LABEL),
        Seq((1L, 2L, "e")).toDF(SRC, DST, "type"))
      withLabels(lp(g)) { labels =>
        checkAnswer(labels, Seq(Row(1L, 1L), Row(2L, 2L)))
      }
    }

    sharedTest("the working directory is empty after a run") {
      withTempDir { dir =>
        withLabels(lp(twoBlobs(3)).setWorkDir(dir.getCanonicalPath)) { labels =>
          assert(dir.list().isEmpty)
          assert(labels.count() === 6L)
        }
        assert(dir.list().isEmpty)
      }
    }

    sharedTest("the checkpoint type and the storage level of the setters are used") {
      val checkpointDir = new File(new Path(spark.sparkContext.getCheckpointDir.get).toUri)
      def numFiles: Int = Option(checkpointDir.list()).map(_.length).getOrElse(0)
      // The new persisted RDDs and the number of new checkpoint files that the result keeps.
      def resultStorage(lp: LabelPropagation): (Seq[StorageLevel], Int) =
        assertNoPersistedDataLeak {
          val rddsBefore = spark.sparkContext.getPersistentRDDs.keySet.toSet
          val filesBefore = numFiles
          val labels = lp.run()
          try {
            assert(labels.count() === 6L)
            val newRdds = spark.sparkContext.getPersistentRDDs.filter { case (id, _) =>
              !rddsBefore.contains(id)
            }
            (newRdds.values.map(_.getStorageLevel).toSeq, numFiles - filesBefore)
          } finally {
            GraphCheckpointer.releaseResult(labels)
          }
        }

      withSQLConf(GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.RELIABLE.toString) {
        assert(
          resultStorage(
            lp(twoBlobs(3))
              .setUseLocalCheckpoints(true)
              .setIntermediateStorageLevel(StorageLevel.DISK_ONLY)) ===
            ((Seq(StorageLevel.DISK_ONLY), 0)))
      }
      withSQLConf(GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.LOCAL.toString) {
        assert(resultStorage(lp(twoBlobs(3)).setUseLocalCheckpoints(false)) === ((Nil, 1)))
      }
    }

    if (!variant.staticDataMode.contains(StaticDataMode.MEMORY)) {
      sharedTest("setWorkDir takes precedence over spark.graph.workDir") {
        withTempDir { dir =>
          // A file cannot contain the run directory, so a run that uses it fails.
          val file = new File(dir, "file")
          assert(file.createNewFile())
          val (valid, invalid) = (dir.getCanonicalPath, file.getCanonicalPath)
          withSQLConf(GraphConf.WORK_DIR.key -> invalid) {
            withLabels(lp(twoBlobs(3)).setWorkDir(valid)) { labels =>
              assert(labels.count() === 6L)
            }
            assert(dir.list().toSeq === Seq("file"))
          }
          withSQLConf(GraphConf.WORK_DIR.key -> valid) {
            assertNoPersistedDataLeak {
              intercept[Exception](lp(twoBlobs(3)).setWorkDir(invalid).run())
            }
          }
        }
      }
    }

    sharedTest("reliable checkpoints without a checkpoint directory fail before any job") {
      withTempDir { dir =>
        val sc = spark.sparkContext
        val saved = sc.checkpointDir
        sc.checkpointDir = None
        try {
          assertNoPersistedDataLeak {
            val descriptions = jobDescriptions {
              checkError(
                exception = intercept[SparkException](
                  lp(twoBlobs(3))
                    .setWorkDir(dir.getCanonicalPath)
                    .setUseLocalCheckpoints(false)
                    .run()),
                condition = "CHECKPOINT_DIRECTORY_NOT_SET",
                parameters = Map.empty)
            }
            assert(descriptions.isEmpty, descriptions)
          }
          // Local checkpoints need no checkpoint directory.
          withLabels(
            lp(twoBlobs(3)).setWorkDir(dir.getCanonicalPath).setUseLocalCheckpoints(true)) {
            labels => assert(labels.count() === 6L)
          }
        } finally {
          sc.checkpointDir = saved
        }
        assert(dir.list().isEmpty)
      }
    }

    sharedTest("a failing run releases everything") {
      // With string IDs, "graphx" stores the long IDs before the failing job.
      Seq(LongType, StringType).foreach { idType =>
        val g = twoBlobs(3)
        val failing = GraphFrame(
          g.vertices.select(col(ID).cast(idType).as(ID)),
          g.edges.select(
            col(SRC).cast(idType).as(SRC),
            when(col(DST).isNotNull, raise_error(lit("boom")).cast(idType))
              .otherwise(col(DST).cast(idType))
              .as(DST)))
        withTempDir { dir =>
          assertNoPersistedDataLeak {
            val e = intercept[Exception](lp(failing).setWorkDir(dir.getCanonicalPath).run())
            assert(
              Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).exists { t =>
                Option(t.getMessage).exists(_.contains("boom"))
              },
              e)
          }
          assert(dir.list().isEmpty, s"$idType: ${dir.list().toSeq}")
        }
      }
    }

    sharedTest("job descriptions") {
      val descriptions =
        jobDescriptions(withLabels(lp(twoBlobs(3)).setJobDescriptionPrefix("my run"))(_ => ()))
      assert(descriptions.nonEmpty)
      assert(descriptions.forall(_.startsWith("my run: ")), descriptions)
    }

    sharedTest("the job description of the caller is restored") {
      val sc = spark.sparkContext
      val failing = GraphFrame(
        twoBlobs(3).vertices,
        twoBlobs(3).edges.select(
          col(SRC),
          when(col(DST).isNotNull, raise_error(lit("boom")).cast(LongType))
            .otherwise(col(DST))
            .as(DST)))
      sc.setJobDescription("caller")
      try {
        withLabels(lp(twoBlobs(3)))(_ => ())
        assert(sc.getLocalProperty(SparkContext.SPARK_JOB_DESCRIPTION) === "caller")
        // Fails in a Spark job, after the run set its own job descriptions.
        assertNoPersistedDataLeak {
          intercept[Exception](lp(failing).run())
        }
        assert(sc.getLocalProperty(SparkContext.SPARK_JOB_DESCRIPTION) === "caller")
      } finally {
        sc.setJobDescription(null)
      }
    }
  }

  // Tests of "graphframes" only.

  test("graphframes: the run ends after maxIter iterations without the convergence check") {
    // A triangle converges after 2 iterations: the third one changes nothing.
    val triangle = graph(Seq(0L, 1L, 2L), Seq((0L, 1L), (1L, 2L), (2L, 0L)))
    assert(numIterations(triangle.labelPropagation.setMaxIter(6)) === 6)
    assert(numIterations(triangle.labelPropagation.setMaxIter(6).setCheckConvergence(true)) === 3)
    assert(
      labelsOf(triangle.labelPropagation.setMaxIter(6).setCheckConvergence(true)) ===
        Map(0L -> 0L, 1L -> 0L, 2L -> 0L))
    // An oscillating star never converges.
    val star = graph(Seq(0L, 1L, 2L, 3L), Seq((0L, 1L), (0L, 2L), (0L, 3L)))
    assert(numIterations(star.labelPropagation.setMaxIter(5).setCheckConvergence(true)) === 5)
  }

  test("graphframes: the lineage cuts of the MEMORY mode follow setCheckpointInterval") {
    def cuts(interval: Int, useLocal: Boolean): Seq[(String, String)] = {
      withSQLConf(
        GraphConf.STATIC_DATA_MODE.key -> StaticDataMode.MEMORY.toString,
        // A different configuration, which the setter overrides.
        GraphConf.CHECKPOINT_INTERVAL.key -> "5") {
        lineageCuts {
          withLabels(
            twoBlobs(3).labelPropagation
              .setMaxIter(6)
              .setCheckpointInterval(interval)
              .setUseLocalCheckpoints(useLocal)) { labels =>
            assert(labels.count() === 6L)
          }
        }
      }
    }
    assert(
      cuts(interval = 2, useLocal = true) ===
        Seq(2, 4, 6).map(i => "localCheckpoint" -> s"LabelPropagation: iteration $i / 6"))
    assert(
      cuts(interval = 3, useLocal = false) ===
        Seq(3, 6).map(i => "checkpoint" -> s"LabelPropagation: iteration $i / 6"))
    assert(cuts(interval = 0, useLocal = true).isEmpty)
  }

  // The physical plans of the writes of the label states that `body` runs, by iteration.
  private def stateWrites(body: => Unit): Map[Int, SparkPlan] = {
    val writes = mutable.Map.empty[Int, SparkPlan]
    val state = ".*-state-(\\d+)".r
    val listener = new QueryExecutionListener {
      override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit =
        // The write is under an AdaptiveSparkPlanExec, which the AQE-aware `collect` enters.
        collect(qe.executedPlan) {
          case DataWritingCommandExec(c: InsertIntoHadoopFsRelationCommand, child) =>
            (c.outputPath.getName, child)
        }.foreach {
          case (state(i), child) => writes.synchronized(writes(i.toInt) = child)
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

  test("graphframes: an iteration shuffles only the labels, not the edges") {
    withSQLConf(
      GraphConf.STATIC_DATA_MODE.key -> StaticDataMode.DISK.toString,
      // A broadcast would hide the shuffles of the joins.
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      val writes = stateWrites(withLabels(twoBlobs(4).labelPropagation.setMaxIter(3))(_ => ()))
      (1 to 3).foreach { i =>
        val plan = writes(i)
        // The aggregation of the labels by receiving vertex.
        assert(collect(plan) { case e: ShuffleExchangeExec => e }.length === 1, plan)
      }
    }
  }

  test("graphframes: initial labels") {
    val g = GraphFrame(
      Seq[(Long, java.lang.Long)]((1L, 7L), (2L, 7L), (3L, null), (4L, 9L), (5L, null))
        .toDF(ID, "initial"),
      Seq((1L, 2L), (2L, 3L), (3L, 1L), (4L, 5L)).toDF(SRC, DST))
    // One iteration from the initial labels: NULL starts with the vertex's own ID.
    assert(
      labelsOf(g.labelPropagation.setInitialLabels(col("initial")).setMaxIter(1)) ===
        Map(1L -> 3L, 2L -> 3L, 3L -> 7L, 4L -> 5L, 5L -> 9L))
    // The same with a SQL expression.
    assert(
      labelsOf(g.labelPropagation.setInitialLabels("initial").setMaxIter(1)) ===
        Map(1L -> 3L, 2L -> 3L, 3L -> 7L, 4L -> 5L, 5L -> 9L))
    // Labels that are no vertex IDs stay so.
    assert(
      labelsOf(g.labelPropagation.setInitialLabels(col(ID) + 100L).setMaxIter(1)) ===
        Map(1L -> 102L, 2L -> 101L, 3L -> 101L, 4L -> 105L, 5L -> 104L))
  }

  test("graphframes: incremental run from the labels of a previous run") {
    val before = twoBlobs(4)
    val previous = labelsOf(before.labelPropagation.setMaxIter(10))
    // A new vertex linked to the first clique takes its label in one iteration, and nothing else
    // changes. The vertices have a "label" column, as after joinVertices with a result.
    val after = GraphFrame(
      (previous.toSeq.map { case (v, l) => (v.asInstanceOf[Long], Option(l.asInstanceOf[Long])) }
        :+ ((100L, None))).toDF(ID, LABEL),
      before.edges.union(Seq((100L, 1L), (100L, 2L)).toDF(SRC, DST)))
    val labels = labelsOf(after.labelPropagation.setInitialLabels(LABEL).setMaxIter(1))
    assert(labels === previous + (100L -> previous(1L)))
  }

  test("graphframes: initial labels must have the type of the vertex IDs") {
    val g = graph(Seq(1L, 2L), Seq((1L, 2L)))
    assertNoPersistedDataLeak {
      val descriptions = jobDescriptions {
        checkError(
          exception = intercept[AnalysisException](
            g.labelPropagation.setInitialLabels(col(ID).cast(IntegerType)).run()),
          condition = "GRAPH_PARAMETER_TYPE_MISMATCH",
          parameters = Map(
            "parameter" -> "initial label expression",
            "operation" -> "labelPropagation",
            "actualType" -> "\"INT\"",
            "expectedType" -> "\"BIGINT\""))
        intercept[AnalysisException](g.labelPropagation.setInitialLabels("missing").run())
      }
      assert(descriptions.isEmpty, descriptions)
    }
  }

  // Tests of "graphx" only.

  test("graphx: initial labels and the convergence check are rejected before any job") {
    val g = graph(Seq(1L, 2L), Seq((1L, 2L)))
    assertNoPersistedDataLeak {
      val descriptions = jobDescriptions {
        val labels = intercept[IllegalArgumentException](
          g.labelPropagation.setAlgorithm(ALGO_GRAPHX).setInitialLabels(col(ID)).run())
        assert(labels.getMessage.contains("initial labels"))
        val convergence = intercept[IllegalArgumentException](
          g.labelPropagation.setAlgorithm(ALGO_GRAPHX).setCheckConvergence(true).run())
        assert(convergence.getMessage.contains("convergence"))
      }
      assert(descriptions.isEmpty, descriptions)
    }
  }

  test("graphx: GraphX Pregel checkpoints are rejected before any job") {
    val conf = spark.sparkContext.conf
    val key = "spark.graphx.pregel.checkpointInterval"
    val g = twoBlobs(3)
    val expected = labelsOf(g.labelPropagation.setAlgorithm(ALGO_GRAPHX).setMaxIter(6))
    try {
      Seq("2", "0", "-2").foreach { interval =>
        conf.set(key, interval)
        assertNoPersistedDataLeak {
          val descriptions = jobDescriptions {
            val e = intercept[IllegalArgumentException](
              g.labelPropagation
                .setAlgorithm(ALGO_GRAPHX)
                .setMaxIter(6)
                .setUseLocalCheckpoints(false)
                .run())
            assert(e.getMessage.contains(s"$key = $interval"), e)
          }
          assert(descriptions.isEmpty, descriptions)
        }
        // "graphframes" does not use GraphX.
        assert(labelsOf(g.labelPropagation.setMaxIter(6)) === expected)
      }
      conf.set(key, "-1")
      assert(labelsOf(g.labelPropagation.setAlgorithm(ALGO_GRAPHX).setMaxIter(6)) === expected)
    } finally {
      conf.remove(key)
    }
  }

  test("graphx: same labels as graphframes for integral IDs") {
    Seq(twoBlobs(4), graph(0L until 20L, (0L until 19L).map(v => (v, (v * 7L + 3L) % 20L))))
      .foreach { g =>
        (1 to 4).foreach { maxIter =>
          assert(
            labelsOf(g.labelPropagation.setAlgorithm(ALGO_GRAPHX).setMaxIter(maxIter)) ===
              labelsOf(g.labelPropagation.setMaxIter(maxIter)))
        }
      }
  }

  // Parameters.

  test("parameters") {
    val lp = twoBlobs(2).labelPropagation
    assert(lp.getAlgorithm === ALGO_GRAPHFRAMES)
    assert(lp.setAlgorithm("GraphX").getAlgorithm === ALGO_GRAPHX)
    intercept[IllegalArgumentException](lp.setAlgorithm("two_phase"))
    intercept[IllegalArgumentException](lp.setAlgorithm(null))
    assert(lp.getMaxIter === 10)
    assert(lp.setMaxIter(3).getMaxIter === 3)
    intercept[IllegalArgumentException](lp.setMaxIter(0))
    assert(!lp.getCheckConvergence)
    assert(lp.setCheckConvergence(true).getCheckConvergence)
    assert(lp.getJobDescriptionPrefix === "LabelPropagation")
    withSQLConf(GraphConf.CHECKPOINT_INTERVAL.key -> "7") {
      assert(lp.getCheckpointInterval === 7)
      assert(lp.setCheckpointInterval(3).getCheckpointInterval === 3)
    }
    withSQLConf(GraphConf.WORK_DIR.key -> "/conf") {
      assert(twoBlobs(2).labelPropagation.getWorkDir === Some("/conf"))
      assert(twoBlobs(2).labelPropagation.setWorkDir("/given").getWorkDir === Some("/given"))
    }
    intercept[IllegalArgumentException](lp.setWorkDir(""))
  }

  test("the defaults of the settings come from the configurations") {
    withSQLConf(
      GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.RELIABLE.toString,
      GraphConf.STORAGE_LEVEL.key -> "MEMORY_ONLY") {
      val lp = twoBlobs(2).labelPropagation
      assert(!lp.getUseLocalCheckpoints)
      assert(lp.getIntermediateStorageLevel === StorageLevel.MEMORY_ONLY)
      lp.setUseLocalCheckpoints(true).setIntermediateStorageLevel(StorageLevel.DISK_ONLY)
      assert(lp.getUseLocalCheckpoints)
      assert(lp.getIntermediateStorageLevel === StorageLevel.DISK_ONLY)
    }
    withSQLConf(GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.LOCAL.toString) {
      val lp = twoBlobs(2).labelPropagation
      assert(lp.getUseLocalCheckpoints)
      assert(!lp.setUseLocalCheckpoints(false).getUseLocalCheckpoints)
    }
  }
}

object LabelPropagationSuite {

  /**
   * A test graph of LDBC Graphalytics with the expected result of its CDLP algorithm after
   * `maxIter` iterations.
   */
  private case class LdbcDataset(
      vertices: Seq[Long],
      edges: Seq[(Long, Long)],
      maxIter: Int,
      labels: Seq[(Long, Long)])

  // The "test-cdlp-directed" and "test-cdlp-undirected" graphs of LDBC Graphalytics, distributed
  // under the Apache License 2.0 at https://datasets.ldbcouncil.org/graphalytics/:
  // the vertex file (.v), the edge file (.e), the number of iterations (.properties) and the
  // expected output (-CDLP).

  private val LDBC_CDLP_DIRECTED = LdbcDataset(
    vertices = Seq(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L),
    edges = Seq(
      (1L, 2L),
      (1L, 3L),
      (1L, 7L),
      (2L, 1L),
      (2L, 3L),
      (3L, 1L),
      (3L, 2L),
      (4L, 5L),
      (4L, 6L),
      (5L, 4L),
      (5L, 6L),
      (5L, 7L),
      (6L, 5L),
      (6L, 7L),
      (7L, 5L),
      (7L, 6L),
      (7L, 8L),
      (8L, 6L)),
    maxIter = 5,
    labels = Seq((1L, 1L), (2L, 1L), (3L, 1L), (4L, 5L), (5L, 4L), (6L, 4L), (7L, 4L), (8L, 4L)))

  private val LDBC_CDLP_UNDIRECTED = LdbcDataset(
    vertices = Seq(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L),
    edges = Seq(
      (1L, 2L),
      (1L, 3L),
      (1L, 7L),
      (2L, 3L),
      (4L, 5L),
      (4L, 6L),
      (4L, 8L),
      (5L, 6L),
      (5L, 7L),
      (5L, 8L),
      (6L, 7L),
      (6L, 8L),
      (7L, 8L)),
    maxIter = 5,
    labels = Seq((1L, 1L), (2L, 1L), (3L, 1L), (4L, 4L), (5L, 4L), (6L, 4L), (7L, 4L), (8L, 4L)))
}
