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

package org.apache.spark.graph.lib.connectivity

import scala.collection.mutable
import scala.util.Random

import org.apache.spark.{SparkContext, SparkException}
import org.apache.spark.graph.{GraphFrame, GraphFrameTestBase}
import org.apache.spark.graph.GraphFrame.{DST, ID, SRC}
import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart}
import org.apache.spark.sql.{DataFrame, QueryTest}
import org.apache.spark.sql.execution.{LogicalRDD, QueryExecution, SparkPlan}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.command.DataWritingCommandExec
import org.apache.spark.sql.execution.datasources.InsertIntoHadoopFsRelationCommand
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.functions.{col, lit, raise_error, when}
import org.apache.spark.sql.graph.{GraphCheckpointer, GraphConf}
import org.apache.spark.sql.graph.GraphConf.StaticDataMode
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, LongType, StringType}
import org.apache.spark.sql.util.QueryExecutionListener
import org.apache.spark.storage.StorageLevel

class DetectingCyclesSuite
    extends QueryTest
    with GraphFrameTestBase
    with AdaptiveSparkPlanHelper {

  import testImplicits._

  private val CYCLE = "cycle"

  private def graph(vertices: Seq[Long], edges: Seq[(Long, Long)]): GraphFrame =
    GraphFrame(vertices.toDF(ID), edges.toDF(SRC, DST))

  // A triangle 1-2-3 with the tails 1-4 and 2-5, the first example of GraphFrames.
  private def triangleWithTails: GraphFrame =
    graph(1L to 5L, Seq((1L, 2L), (2L, 3L), (3L, 1L), (1L, 4L), (2L, 5L)))

  /** Runs the algorithm, checks that the result is checkpointed and releases it after `check`. */
  private def withCycles(dc: => DetectingCycles)(check: DataFrame => Unit): Unit = {
    assertNoPersistedDataLeak {
      val cycles = dc.run()
      try {
        assert(
          cycles.queryExecution.analyzed.isInstanceOf[LogicalRDD],
          s"The result is not checkpointed:\n${cycles.queryExecution.analyzed}")
        assert(cycles.columns.toSeq === Seq(CYCLE))
        check(cycles)
      } finally {
        GraphCheckpointer.releaseResult(cycles)
      }
    }
  }

  /** The found cycles, checking that none is found twice. */
  private def cyclesOf(dc: => DetectingCycles): Set[Seq[Long]] = {
    var result = Set.empty[Seq[Long]]
    withCycles(dc) { cycles =>
      val rows = cycles.collect().map(_.getSeq[Long](0))
      assert(rows.distinct.length === rows.length, s"A cycle is found twice: ${rows.toSeq}")
      result = rows.toSet
    }
    result
  }

  /**
   * The simple cycles of at most `maxLength` edges, from their smallest vertex, by a depth-first
   * search from every vertex through the greater vertices only.
   */
  private def expectedCycles(edges: Seq[(Long, Long)], maxLength: Int): Set[Seq[Long]] = {
    val out = edges.distinct.groupBy(_._1).map { case (v, es) => v -> es.map(_._2) }
    val cycles = mutable.Set.empty[Seq[Long]]
    def walk(path: List[Long]): Unit = {
      val start = path.last
      if (path.length <= maxLength) {
        out.getOrElse(path.head, Nil).foreach { next =>
          if (next == start) {
            cycles += (next :: path).reverse
          } else if (next > start && !path.contains(next)) {
            walk(next :: path)
          }
        }
      }
    }
    out.keys.foreach(v => walk(List(v)))
    cycles.toSet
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

  /** The number of iterations of a run, from its job descriptions. */
  private def numIterations(dc: => DetectingCycles): Int = {
    val descriptions = jobDescriptions(withCycles(dc)(_ => ()))
    descriptions.filter(_.contains("iteration")).distinct.length
  }

  // Shared tests: every storage mode.

  for (mode <- Seq(StaticDataMode.DISK, StaticDataMode.MEMORY)) {

    def sharedTest(name: String)(body: => Unit): Unit =
      test(s"$mode: $name")(withSQLConf(GraphConf.STATIC_DATA_MODE.key -> mode.toString)(body))

    sharedTest("each cycle is found once, from its smallest vertex") {
      assert(cyclesOf(triangleWithTails.detectingCycles) === Set(Seq(1L, 2L, 3L, 1L)))
      val threeCycles =
        graph(1L to 5L, Seq((1L, 2L), (2L, 1L), (1L, 3L), (3L, 1L), (2L, 5L), (5L, 1L)))
      assert(
        cyclesOf(threeCycles.detectingCycles) ===
          Set(Seq(1L, 2L, 1L), Seq(1L, 2L, 5L, 1L), Seq(1L, 3L, 1L)))
      // The smallest vertex is not the first vertex of the edges.
      val rotated = graph(1L to 4L, Seq((4L, 2L), (2L, 1L), (1L, 3L), (3L, 4L)))
      assert(cyclesOf(rotated.detectingCycles) === Set(Seq(1L, 3L, 4L, 2L, 1L)))
    }

    sharedTest("no cycles") {
      val chain = graph(1L to 5L, Seq((1L, 2L), (2L, 3L), (3L, 4L), (4L, 5L)))
      assert(cyclesOf(chain.detectingCycles).isEmpty)
      assert(cyclesOf(graph(Seq(1L, 2L), Nil).detectingCycles).isEmpty)
      assert(cyclesOf(graph(Nil, Nil).detectingCycles).isEmpty)
    }

    sharedTest("self-loops, parallel edges and both directions") {
      val g = graph(
        1L to 4L,
        Seq((1L, 1L), (1L, 2L), (1L, 2L), (2L, 1L), (2L, 3L), (3L, 1L), (4L, 4L), (4L, 4L)))
      assert(
        cyclesOf(g.detectingCycles) ===
          Set(Seq(1L, 1L), Seq(4L, 4L), Seq(1L, 2L, 1L), Seq(1L, 2L, 3L, 1L)))
    }

    sharedTest("same cycles as a depth-first search on random graphs") {
      val random = new Random(42)
      Seq((8, 16), (10, 25), (12, 20)).foreach { case (numVertices, numEdges) =>
        val edges = Seq.fill(numEdges)(
          (random.nextInt(numVertices).toLong, random.nextInt(numVertices).toLong))
        val g = graph(0L until numVertices.toLong, edges)
        Seq(3, numVertices).foreach { maxLength =>
          assert(
            cyclesOf(g.detectingCycles.setMaxCycleLength(maxLength)) ===
              expectedCycles(edges, maxLength),
            s"edges: $edges, maxCycleLength: $maxLength")
        }
      }
    }

    sharedTest("the cycles have the type of the vertex IDs") {
      val g = GraphFrame(
        Seq("b", "a", "c", "d").toDF(ID),
        Seq(("b", "c"), ("c", "a"), ("a", "b"), ("c", "d")).toDF(SRC, DST))
      withCycles(g.detectingCycles) { cycles =>
        assert(cycles.schema(CYCLE).dataType === ArrayType(StringType))
        assert(cycles.collect().map(_.getSeq[String](0)).toSeq === Seq(Seq("a", "b", "c", "a")))
      }
    }

    sharedTest("the cycles longer than maxCycleLength are not found") {
      // A cycle of every length from 1 to 4, through the vertex 0.
      val g = graph(
        0L to 6L,
        Seq((0L, 0L), (0L, 1L), (1L, 0L), (1L, 2L), (2L, 0L), (2L, 3L), (3L, 4L), (4L, 0L)))
      val all =
        Set(Seq(0L, 0L), Seq(0L, 1L, 0L), Seq(0L, 1L, 2L, 0L), Seq(0L, 1L, 2L, 3L, 4L, 0L))
      (1 to 6).foreach { maxLength =>
        assert(
          cyclesOf(g.detectingCycles.setMaxCycleLength(maxLength)) ===
            all.filter(_.length - 1 <= maxLength),
          s"maxCycleLength: $maxLength")
      }
    }

    sharedTest("the run stops when no path is left") {
      // The longest path, 1-2-3-4-5, dies in iteration 5.
      val chain = graph(1L to 5L, Seq((1L, 2L), (2L, 3L), (3L, 4L), (4L, 5L)))
      assert(numIterations(chain.detectingCycles.setMaxCycleLength(20)) === 5)
      assert(numIterations(chain.detectingCycles.setMaxCycleLength(2)) === 2)
      // The triangle closes in iteration 3, and nothing is left after it.
      assert(numIterations(triangleWithTails.detectingCycles.setMaxCycleLength(20)) === 3)
    }

    sharedTest("the vertex and edge columns are not in the result") {
      val g = GraphFrame(
        Seq((1L, "x", 1), (2L, "y", 2)).toDF(ID, "paths", "cycles"),
        Seq((1L, 2L, "e"), (2L, 1L, "f")).toDF(SRC, DST, CYCLE))
      assert(cyclesOf(g.detectingCycles) === Set(Seq(1L, 2L, 1L)))
    }

    sharedTest("the working directory is empty after a run") {
      withTempDir { dir =>
        withCycles(triangleWithTails.detectingCycles.setWorkDir(dir.getCanonicalPath)) { cycles =>
          assert(dir.list().isEmpty)
          assert(cycles.count() === 1L)
        }
        assert(dir.list().isEmpty)
      }
    }

    sharedTest("the checkpoint type and the storage level of the setters are used") {
      // The new persisted RDDs that the result keeps, and whether it is a reliable checkpoint.
      def resultStorage(dc: DetectingCycles): (Seq[StorageLevel], Boolean) =
        assertNoPersistedDataLeak {
          val rddsBefore = spark.sparkContext.getPersistentRDDs.keySet.toSet
          val cycles = dc.run()
          try {
            assert(cycles.count() === 1L)
            val newRdds = spark.sparkContext.getPersistentRDDs.filter { case (id, _) =>
              !rddsBefore.contains(id)
            }
            val reliable = cycles.queryExecution.analyzed match {
              case relation: LogicalRDD => relation.rdd.getCheckpointFile.isDefined
              case _ => false
            }
            (newRdds.values.map(_.getStorageLevel).toSeq, reliable)
          } finally {
            GraphCheckpointer.releaseResult(cycles)
          }
        }

      withSQLConf(GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.RELIABLE.toString) {
        assert(
          resultStorage(
            triangleWithTails.detectingCycles
              .setUseLocalCheckpoints(true)
              .setIntermediateStorageLevel(StorageLevel.DISK_ONLY)) ===
            ((Seq(StorageLevel.DISK_ONLY), false)))
      }
      withSQLConf(GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.LOCAL.toString) {
        assert(
          resultStorage(triangleWithTails.detectingCycles.setUseLocalCheckpoints(false)) ===
            ((Nil, true)))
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
                  triangleWithTails.detectingCycles
                    .setWorkDir(dir.getCanonicalPath)
                    .setUseLocalCheckpoints(false)
                    .run()),
                condition = "CHECKPOINT_DIRECTORY_NOT_SET",
                parameters = Map.empty)
            }
            assert(descriptions.isEmpty, descriptions)
          }
          // Local checkpoints need no checkpoint directory.
          withCycles(
            triangleWithTails.detectingCycles
              .setWorkDir(dir.getCanonicalPath)
              .setUseLocalCheckpoints(true)) { cycles => assert(cycles.count() === 1L) }
        } finally {
          sc.checkpointDir = saved
        }
        assert(dir.list().isEmpty)
      }
    }

    sharedTest("a failing run releases everything and restores the job description") {
      val g = triangleWithTails
      val failing = GraphFrame(
        g.vertices,
        g.edges.select(
          col(SRC),
          when(col(DST).isNotNull, raise_error(lit("boom")).cast(LongType))
            .otherwise(col(DST))
            .as(DST)))
      val sc = spark.sparkContext
      sc.setJobDescription("caller")
      try {
        withTempDir { dir =>
          assertNoPersistedDataLeak {
            val e =
              intercept[Exception](failing.detectingCycles.setWorkDir(dir.getCanonicalPath).run())
            assert(
              Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).exists { t =>
                Option(t.getMessage).exists(_.contains("boom"))
              },
              e)
          }
          assert(dir.list().isEmpty, dir.list().toSeq)
        }
        assert(sc.getLocalProperty(SparkContext.SPARK_JOB_DESCRIPTION) === "caller")
        withCycles(g.detectingCycles)(_ => ())
        assert(sc.getLocalProperty(SparkContext.SPARK_JOB_DESCRIPTION) === "caller")
      } finally {
        sc.setJobDescription(null)
      }
    }

    sharedTest("job descriptions") {
      val descriptions = jobDescriptions(
        withCycles(triangleWithTails.detectingCycles.setJobDescriptionPrefix("my run"))(_ => ()))
      assert(descriptions.nonEmpty)
      assert(descriptions.forall(_.startsWith("my run: ")), descriptions)
    }
  }

  // The physical plans of the writes of the vertex states that `body` runs, by iteration.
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

  test("an iteration shuffles only the paths, not the edges") {
    withSQLConf(
      GraphConf.STATIC_DATA_MODE.key -> StaticDataMode.DISK.toString,
      // A broadcast would hide the shuffles of the joins.
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      val writes = stateWrites(withCycles(triangleWithTails.detectingCycles)(_ => ()))
      assert(writes.keySet === Set(0, 1, 2, 3))
      (1 to 3).foreach { i =>
        val plan = writes(i)
        // The aggregation of the paths by receiving vertex.
        assert(collect(plan) { case e: ShuffleExchangeExec => e }.length === 1, plan)
      }
    }
  }

  test("parameters") {
    val dc = triangleWithTails.detectingCycles
    assert(dc.getMaxCycleLength === 10)
    assert(dc.setMaxCycleLength(3).getMaxCycleLength === 3)
    intercept[IllegalArgumentException](dc.setMaxCycleLength(0))
    assert(dc.getJobDescriptionPrefix === "DetectingCycles")
    withSQLConf(GraphConf.CHECKPOINT_INTERVAL.key -> "7") {
      assert(dc.getCheckpointInterval === 7)
      assert(dc.setCheckpointInterval(3).getCheckpointInterval === 3)
    }
    withSQLConf(GraphConf.WORK_DIR.key -> "/conf") {
      assert(triangleWithTails.detectingCycles.getWorkDir === Some("/conf"))
      assert(triangleWithTails.detectingCycles.setWorkDir("/given").getWorkDir === Some("/given"))
    }
    intercept[IllegalArgumentException](dc.setWorkDir(""))
  }

  test("the defaults of the settings come from the configurations") {
    withSQLConf(
      GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.RELIABLE.toString,
      GraphConf.STORAGE_LEVEL.key -> "MEMORY_ONLY") {
      val dc = triangleWithTails.detectingCycles
      assert(!dc.getUseLocalCheckpoints)
      assert(dc.getIntermediateStorageLevel === StorageLevel.MEMORY_ONLY)
      dc.setUseLocalCheckpoints(true).setIntermediateStorageLevel(StorageLevel.DISK_ONLY)
      assert(dc.getUseLocalCheckpoints)
      assert(dc.getIntermediateStorageLevel === StorageLevel.DISK_ONLY)
    }
  }
}
