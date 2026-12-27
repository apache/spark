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

import org.apache.spark.{SparkContext, SparkIllegalArgumentException}
import org.apache.spark.graph.{GraphFrame, GraphFrameTestBase}
import org.apache.spark.graph.GraphFrame.{DST, ID, SRC}
import org.apache.spark.graph.lib.AggregateNeighbors.{dstAttr, edgeAttr, srcAttr}
import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart, SparkListenerStageCompleted}
import org.apache.spark.sql.{AnalysisException, DataFrame, QueryTest, Row}
import org.apache.spark.sql.functions.{array, array_append, array_contains, col, concat, lit}
import org.apache.spark.sql.graph.{GraphCheckpointer, GraphConf}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.DecimalType
import org.apache.spark.storage.StorageLevel

class AggregateNeighborsSuite extends QueryTest with GraphFrameTestBase {

  // 1 -> 2 -> 3 -> 4 and 1 -> 3.
  private def chain: GraphFrame = GraphFrame(
    spark.createDataFrame(Seq((1L, "a"), (2L, "b"), (3L, "c"), (4L, "d"))).toDF(ID, "name"),
    spark
      .createDataFrame(Seq((1L, 2L, "e1"), (2L, 3L, "e2"), (3L, 4L, "e3"), (1L, 3L, "e4")))
      .toDF(SRC, DST, "label"))

  // Bus stops 1 and 5, cafes 3 and 4, and the vertex 2 with an unknown kind.
  private def transit: GraphFrame = GraphFrame(
    spark
      .createDataFrame(
        Seq[(Long, String)]((1L, "stop"), (2L, null), (3L, "cafe"), (4L, "cafe"), (5L, "stop")))
      .toDF(ID, "kind"),
    spark
      .createDataFrame(Seq((1L, 2L, 10), (2L, 3L, 10), (1L, 3L, 30), (3L, 4L, 1), (5L, 3L, 5)))
      .toDF(SRC, DST, "minutes"))

  private def pathsFrom(g: GraphFrame, start: Long): AggregateNeighbors = g.aggregateNeighbors
    .setStartingVertices(col(ID) === start)
    .addAccumulator(
      "path",
      col(ID).cast("string"),
      concat(col("path"), lit("->"), dstAttr(ID).cast("string")))

  test("all paths between two vertices") {
    val result = pathsFrom(chain, 1L)
      .setMaxHops(5)
      .setTargetCondition(dstAttr(ID) === 4L)
      .run()
    assert(result.columns.toSeq == Seq("path", ID, "hop"))
    checkAnswer(result, Seq(Row("1->2->3->4", 4L, 3), Row("1->3->4", 4L, 2)))
  }

  test("multiple accumulators") {
    val g = GraphFrame(
      spark.createDataFrame(Seq((1L, 10), (2L, 20), (3L, 30))).toDF(ID, "value"),
      spark
        .createDataFrame(Seq((1L, 2L, 5.0), (2L, 3L, 6.0), (1L, 3L, 7.0)))
        .toDF(SRC, DST, "weight"))
    val result = g.aggregateNeighbors
      .setStartingVertices(col(ID) === 1L)
      .setTargetCondition(dstAttr(ID) === 3L)
      .addAccumulator("sum_values", lit(0L), col("sum_values") + dstAttr("value"))
      .addAccumulator("product", lit(1.0), col("product") * edgeAttr("weight"))
      .setRequiredVertexAttributes(Seq(ID, "value"))
      .setRequiredEdgeAttributes(Seq("weight"))
      .run()
    checkAnswer(result, Seq(Row(30L, 7.0, 3L, 1), Row(50L, 30.0, 3L, 2)))
  }

  test("setAccumulators replaces the accumulators") {
    val result = chain.aggregateNeighbors
      .setStartingVertices(col(ID) === 1L)
      .addAccumulator("dropped", lit(0), lit(0))
      .setAccumulators(Seq("n"), Seq(lit(0)), Seq(col("n") + 1))
      .setTargetCondition(dstAttr(ID) === 2L)
      .run()
    checkAnswer(result, Row(1, 2L, 1))
    intercept[IllegalArgumentException] {
      chain.aggregateNeighbors.setAccumulators(Seq("a", "b"), Seq(lit(0)), Seq(lit(0)))
    }
  }

  test("stopping condition avoids cycles") {
    val g = GraphFrame(
      spark.createDataFrame(Seq(1L, 2L, 3L).map(Tuple1(_))).toDF(ID),
      spark
        .createDataFrame(Seq((1L, 2L), (2L, 3L), (3L, 1L), (1L, 3L), (2L, 1L)))
        .toDF(SRC, DST))
    val result = g.aggregateNeighbors
      .setStartingVertices(col(ID) === 1L)
      .setMaxHops(10)
      .setStoppingCondition(array_contains(col("visited"), dstAttr(ID)))
      .addAccumulator("visited", array(col(ID)), array_append(col("visited"), dstAttr(ID)))
      .run()
    // 1-2-1, 1-3-1 and 1-2-3-1.
    checkAnswer(
      result.select("visited", ID, "hop"),
      Seq(
        Row(Seq(1L, 2L, 1L), 1L, 2),
        Row(Seq(1L, 3L, 1L), 1L, 2),
        Row(Seq(1L, 2L, 3L, 1L), 1L, 3)))
  }

  test("only the walks that reach a target go to the result if both conditions are set") {
    val result = pathsFrom(chain, 1L)
      .setStoppingCondition(dstAttr(ID) === 3L)
      .setTargetCondition(dstAttr(ID) === 2L)
      .run()
    checkAnswer(result, Row("1->2", 2L, 1))
  }

  test("a target ends the walk") {
    val result = pathsFrom(chain, 1L)
      .setTargetCondition(dstAttr(ID) >= 3L)
      .run()
    // 1-3-4 and 1-2-3-4 are not in the result: the walks end at 3.
    checkAnswer(result, Seq(Row("1->3", 3L, 1), Row("1->2->3", 3L, 2)))
  }

  test("walks that do not stop in maxHops hops are dropped") {
    val result = pathsFrom(chain, 1L)
      .setMaxHops(1)
      .setTargetCondition(dstAttr(ID) === 4L)
      .run()
    checkAnswer(result, Seq.empty)
  }

  test("starting vertices are not in the result") {
    val result = pathsFrom(chain, 3L)
      .setTargetCondition(dstAttr(ID) >= 3L)
      .run()
    checkAnswer(result, Row("3->4", 4L, 1))
  }

  test("conditions see the accumulators as they were before the hop") {
    def run(isReachable: org.apache.spark.sql.Column): DataFrame = transit.aggregateNeighbors
      .setStartingVertices(col("kind") === "stop")
      .addAccumulator("stop", col(ID), col("stop"))
      .addAccumulator("minutes", lit(0), col("minutes") + edgeAttr("minutes"))
      .setStoppingCondition(!isReachable)
      .setTargetCondition(dstAttr("kind") === "cafe" && isReachable)
      .run()
      .select("stop", ID, "minutes")

    // 1-3 takes 30 minutes, but the condition sees 0.
    checkAnswer(run(col("minutes") <= 25), Seq(Row(1L, 3L, 30), Row(1L, 3L, 20), Row(5L, 3L, 5)))
    checkAnswer(
      run(col("minutes") + edgeAttr("minutes") <= 25),
      Seq(Row(1L, 3L, 20), Row(5L, 3L, 5)))
  }

  test("NULL conditions are false and do not drop the walks") {
    // The kind of the vertex 2 is NULL, so both conditions are NULL on the hop 1-2.
    val result = transit.aggregateNeighbors
      .setStartingVertices(col(ID) === 1L)
      .addAccumulator("minutes", lit(0), col("minutes") + edgeAttr("minutes"))
      .setStoppingCondition(dstAttr("kind") === "stop")
      .setTargetCondition(dstAttr("kind") === "cafe")
      .run()
    checkAnswer(result, Seq(Row(30, 3L, 1), Row(20, 3L, 2)))

    val stopped = transit.aggregateNeighbors
      .setStartingVertices(col(ID) === 1L)
      .addAccumulator("minutes", lit(0), col("minutes") + edgeAttr("minutes"))
      .setStoppingCondition(dstAttr("kind") === "cafe")
      .run()
    checkAnswer(stopped, Seq(Row(30, 3L, 1), Row(20, 3L, 2)))
  }

  test("edge filter") {
    val g = GraphFrame(
      chain.vertices,
      spark
        .createDataFrame(
          Seq(
            (1L, 2L, "allowed"),
            (2L, 3L, "allowed"),
            (3L, 4L, "allowed"),
            (1L, 3L, "blocked"),
            (2L, 4L, "blocked")))
        .toDF(SRC, DST, "type"))
    val result = pathsFrom(g, 1L)
      .setTargetCondition(dstAttr(ID) === 4L)
      .setEdgeFilter(edgeAttr("type") === "allowed")
      .setRequiredEdgeAttributes(Seq("type"))
      .run()
    checkAnswer(result, Row("1->2->3->4", 4L, 3))
  }

  test("edge filter can reference vertex attributes and accumulators") {
    val result = transit.aggregateNeighbors
      .setStartingVertices(col(ID) === 1L)
      .addAccumulator("minutes", lit(0), col("minutes") + edgeAttr("minutes"))
      .setTargetCondition(dstAttr("kind") === "cafe")
      .setEdgeFilter(srcAttr("kind") === "stop" && col("minutes") + edgeAttr("minutes") <= 25 ||
        srcAttr("kind").isNull)
      .run()
    checkAnswer(result, Row(20, 3L, 2))
  }

  test("self-loops") {
    val g = GraphFrame(
      spark.createDataFrame(Seq(1L, 2L, 3L).map(Tuple1(_))).toDF(ID),
      spark.createDataFrame(Seq((1L, 2L), (2L, 2L), (2L, 3L))).toDF(SRC, DST))
    def paths(removeLoops: Boolean): DataFrame = pathsFrom(g, 1L)
      .setTargetCondition(dstAttr(ID) === 3L)
      .setRemoveLoops(removeLoops)
      .run()
    checkAnswer(paths(removeLoops = false), Seq(Row("1->2->3", 3L, 2), Row("1->2->2->3", 3L, 3)))
    checkAnswer(paths(removeLoops = true), Row("1->2->3", 3L, 2))
  }

  test("disconnected vertices") {
    val g =
      GraphFrame(chain.vertices, spark.createDataFrame(Seq((1L, 2L), (3L, 4L))).toDF(SRC, DST))
    checkAnswer(pathsFrom(g, 1L).setTargetCondition(dstAttr(ID) === 4L).run(), Seq.empty)
    checkAnswer(pathsFrom(g, 1L).setTargetCondition(dstAttr(ID) === 2L).run(), Row("1->2", 2L, 1))
  }

  test("empty graph and no starting vertices") {
    val empty = GraphFrame(chain.vertices.limit(0), chain.edges.limit(0))
    val result = pathsFrom(empty, 1L).setStoppingCondition(lit(false)).run()
    assert(result.columns.toSeq == Seq("path", ID, "hop"))
    checkAnswer(result, Seq.empty)
    checkAnswer(pathsFrom(chain, 42L).setStoppingCondition(lit(true)).run(), Seq.empty)
  }

  test("high degree vertex") {
    val numLeaves = 100
    val leaves = 2L to numLeaves + 1L
    val g = GraphFrame(
      spark.createDataFrame((1L +: leaves).map(Tuple1(_))).toDF(ID),
      spark.createDataFrame(leaves.map(leaf => (1L, leaf))).toDF(SRC, DST))
    val result = g.aggregateNeighbors
      .setStartingVertices(col(ID) === 1L)
      .addAccumulator("count", lit(0L), col("count") + 1L)
      .setTargetCondition(dstAttr(ID).isInCollection(leaves))
      .run()
    checkAnswer(result, leaves.map(leaf => Row(1L, leaf, 1)))
  }

  test("accumulator types that change with every hop") {
    val g = GraphFrame(
      chain.vertices,
      chain.edges.withColumn("cost", lit(BigDecimal("1.5")).cast(DecimalType(4, 1))))
    val result = g.aggregateNeighbors
      .setStartingVertices(col(ID) === 1L)
      .addAccumulator(
        "cost",
        lit(BigDecimal(0)).cast(DecimalType(4, 1)),
        col("cost") + edgeAttr("cost"))
      .setTargetCondition(dstAttr(ID) === 3L)
      .run()
    checkAnswer(
      result,
      Seq(
        Row(new java.math.BigDecimal("1.5"), 3L, 1),
        Row(new java.math.BigDecimal("3.0"), 3L, 2)))
  }

  test("accumulator names with special characters") {
    val result = chain.aggregateNeighbors
      .setStartingVertices(col(ID) === 1L)
      .addAccumulator("a.b", lit(0), col("`a.b`") + 1)
      .setTargetCondition(dstAttr(ID) === 2L)
      .run()
    assert(result.columns.head == "a.b")
    checkAnswer(result, Row(1, 2L, 1))
  }

  test("missing parameters") {
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        chain.aggregateNeighbors.setStoppingCondition(lit(true)).run()
      },
      condition = "GRAPH_MISSING_PARAMETER",
      parameters = Map(
        "operation" -> "aggregateNeighbors",
        "parameter" -> "at least one accumulator",
        "methods" -> "`addAccumulator`, `setAccumulators`"))
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        chain.aggregateNeighbors.addAccumulator("n", lit(0), col("n") + 1).run()
      },
      condition = "GRAPH_MISSING_PARAMETER",
      parameters = Map(
        "operation" -> "aggregateNeighbors",
        "parameter" -> "a stopping or a target condition",
        "methods" -> "`setStoppingCondition`, `setTargetCondition`"))
    intercept[IllegalArgumentException](chain.aggregateNeighbors.setMaxHops(0))
  }

  test("invalid accumulator names") {
    def run(names: String*): Unit = {
      names
        .foldLeft(chain.aggregateNeighbors.setStoppingCondition(lit(true))) { (agg, name) =>
          agg.addAccumulator(name, lit(0), lit(0))
        }
        .run()
    }

    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      checkError(
        exception = intercept[AnalysisException](run("NAME")),
        condition = "GRAPH_INVALID_ACCUMULATOR_NAME.VERTEX_COLUMN",
        parameters = Map("accumulatorName" -> "`NAME`"))
      checkError(
        exception = intercept[AnalysisException](run("n", "N")),
        condition = "GRAPH_INVALID_ACCUMULATOR_NAME.DUPLICATE",
        parameters = Map("accumulatorName" -> "`N`"))
      checkError(
        exception = intercept[AnalysisException](run("Hop")),
        condition = "GRAPH_INVALID_ACCUMULATOR_NAME.RESERVED",
        parameters = Map(
          "accumulatorName" -> "`Hop`",
          "operation" -> "aggregateNeighbors",
          "reservedNames" -> ("`id`, `hop`, `src`, `dst`, `src_id`, `src_attributes`, " +
            "`dst_attributes`, `edge_attributes`, `_stopped`, `_is_target`")))
    }
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      run("NAME", "n", "N", "Hop")
    }
  }

  test("setters take precedence over the configurations") {
    withSQLConf(
      GraphConf.CHECKPOINT_INTERVAL.key -> "3",
      GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.RELIABLE.toString,
      GraphConf.STORAGE_LEVEL.key -> "MEMORY_ONLY") {
      val agg = chain.aggregateNeighbors
      assert(agg.getCheckpointInterval == 3)
      assert(!agg.getUseLocalCheckpoints)
      assert(agg.getIntermediateStorageLevel == StorageLevel.MEMORY_ONLY)
      agg
        .setCheckpointInterval(1)
        .setUseLocalCheckpoints(true)
        .setIntermediateStorageLevel(StorageLevel.DISK_ONLY)
      assert(agg.getCheckpointInterval == 1)
      assert(agg.getUseLocalCheckpoints)
      assert(agg.getIntermediateStorageLevel == StorageLevel.DISK_ONLY)
    }
  }

  test("setWorkDir takes precedence over spark.graph.workDir") {
    withTempDir { dir =>
      // A file cannot contain the run directory, so a run that uses it fails.
      val file = new File(dir, "file")
      assert(file.createNewFile())
      val (valid, invalid) = (dir.getCanonicalPath, file.getCanonicalPath)
      def walks: AggregateNeighbors =
        pathsFrom(chain, 1L).setMaxHops(5).setTargetCondition(dstAttr(ID) === 4L)
      withSQLConf(
        GraphConf.STATIC_DATA_MODE.key -> GraphConf.StaticDataMode.DISK.toString,
        GraphConf.WORK_DIR.key -> invalid) {
        val result = walks.setWorkDir(valid).run()
        checkAnswer(result, Seq(Row("1->2->3->4", 4L, 3), Row("1->3->4", 4L, 2)))
        GraphCheckpointer.releaseResult(result)
        assert(dir.list().toSeq == Seq("file"))
      }
      withSQLConf(
        GraphConf.STATIC_DATA_MODE.key -> GraphConf.StaticDataMode.DISK.toString,
        GraphConf.WORK_DIR.key -> valid) {
        intercept[Exception](walks.setWorkDir(invalid).run())
      }
    }
    intercept[IllegalArgumentException](chain.aggregateNeighbors.setWorkDir(""))
  }

  test("getWorkDir falls back to spark.graph.workDir and the checkpoint directory") {
    assert(chain.aggregateNeighbors.getWorkDir == spark.sparkContext.getCheckpointDir)
    withSQLConf(GraphConf.WORK_DIR.key -> "/conf") {
      assert(chain.aggregateNeighbors.getWorkDir == Some("/conf"))
      assert(chain.aggregateNeighbors.setWorkDir("/given").getWorkDir == Some("/given"))
    }
  }

  test("the checkpoint type of the setter is used") {
    val checkpointDir = new File(new Path(spark.sparkContext.getCheckpointDir.get).toUri)

    // The number of new persisted RDDs and of new checkpoint files that the result keeps.
    def resultStorage(mode: GraphConf.CheckpointMode.Value, useLocal: Boolean): (Int, Int) = {
      withSQLConf(GraphConf.CHECKPOINT_MODE.key -> mode.toString) {
        val rddsBefore = spark.sparkContext.getPersistentRDDs.keySet.toSet
        val filesBefore = numFiles(checkpointDir)
        val result = pathsFrom(chain, 1L)
          .setTargetCondition(dstAttr(ID) === 4L)
          .setUseLocalCheckpoints(useLocal)
          .run()
        try {
          (
            spark.sparkContext.getPersistentRDDs.keySet.count(!rddsBefore.contains(_)),
            numFiles(checkpointDir) - filesBefore)
        } finally {
          GraphCheckpointer.releaseResult(result)
        }
      }
    }

    assert(resultStorage(GraphConf.CheckpointMode.RELIABLE, useLocal = true) == (1, 0))
    assert(resultStorage(GraphConf.CheckpointMode.LOCAL, useLocal = false) == (0, 1))
  }

  test("the intermediate data uses the storage level of the setter") {
    withSQLConf(
      GraphConf.STATIC_DATA_MODE.key -> GraphConf.StaticDataMode.MEMORY.toString,
      // Local checkpoints are persisted too, with their own storage level.
      GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.RELIABLE.toString,
      GraphConf.STORAGE_LEVEL.key -> "MEMORY_ONLY") {
      val levels = mutable.Set.empty[StorageLevel]
      val listener = new SparkListener {
        override def onStageCompleted(event: SparkListenerStageCompleted): Unit =
          event.stageInfo.rddInfos.foreach(info => levels += info.storageLevel)
      }
      spark.sparkContext.addSparkListener(listener)
      try {
        pathsFrom(chain, 1L)
          .setTargetCondition(dstAttr(ID) === 4L)
          .setIntermediateStorageLevel(StorageLevel.DISK_ONLY)
          .run()
        spark.sparkContext.listenerBus.waitUntilEmpty()
      } finally {
        spark.sparkContext.removeSparkListener(listener)
      }
      assert(levels.toSet.diff(Set(StorageLevel.NONE)) == Set(StorageLevel.DISK_ONLY))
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
    val descriptions = jobDescriptions {
      pathsFrom(chain, 1L).setMaxHops(5).setTargetCondition(dstAttr(ID) === 4L).run()
    }
    // The walks end after 3 hops, and every job has a description.
    assert(
      descriptions.toSet == Set(
        "AggregateNeighbors: initialization",
        "AggregateNeighbors: iteration 1 / 5",
        "AggregateNeighbors: iteration 2 / 5",
        "AggregateNeighbors: iteration 3 / 5",
        "AggregateNeighbors: materializing final result"))

    val custom = jobDescriptions {
      pathsFrom(chain, 1L)
        .setMaxHops(1)
        .setTargetCondition(dstAttr(ID) === 2L)
        .setJobDescriptionPrefix("my run")
        .run()
    }
    assert(
      custom.toSet == Set(
        "my run: initialization",
        "my run: iteration 1 / 1",
        "my run: materializing final result"))
  }

  test("the job description of the caller is restored") {
    val sc = spark.sparkContext
    sc.setJobDescription("caller")
    try {
      pathsFrom(chain, 1L).setTargetCondition(dstAttr(ID) === 4L).run()
      assert(sc.getLocalProperty(SparkContext.SPARK_JOB_DESCRIPTION) == "caller")
      intercept[AnalysisException] {
        pathsFrom(chain, 1L)
          .setTargetCondition(dstAttr(ID) === 4L)
          .setEdgeFilter(col("unknown"))
          .run()
      }
      assert(sc.getLocalProperty(SparkContext.SPARK_JOB_DESCRIPTION) == "caller")
    } finally {
      sc.setJobDescription(null)
    }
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
          assertNoPersistedDataLeak {
            val result = pathsFrom(chain, 1L)
              .setMaxHops(5)
              .setTargetCondition(dstAttr(ID) === 4L)
              .run()
            // The result does not read the released intermediate data.
            checkAnswer(result, Seq(Row("1->2->3->4", 4L, 3), Row("1->3->4", 4L, 2)))
            GraphCheckpointer.releaseResult(result)
          }
          assert(numFiles(workDir) == 0)
          assert(numFiles(checkpointDir) == checkpointFilesBefore)
        }
      }
    }
  }
}
