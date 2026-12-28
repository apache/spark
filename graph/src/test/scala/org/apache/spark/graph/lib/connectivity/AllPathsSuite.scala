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

import java.io.File

import scala.collection.mutable

import org.apache.hadoop.fs.Path

import org.apache.spark.{SparkContext, SparkException, SparkIllegalArgumentException}
import org.apache.spark.graph.{GraphFrame, GraphFrameTestBase}
import org.apache.spark.graph.GraphFrame.{DST, ID, SRC}
import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart, SparkListenerStageCompleted}
import org.apache.spark.sql.{DataFrame, QueryTest, Row}
import org.apache.spark.sql.execution.LogicalRDD
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.graph.{GraphCheckpointer, GraphConf}
import org.apache.spark.sql.types.{ArrayType, IntegerType, LongType, StringType}
import org.apache.spark.storage.StorageLevel

class AllPathsSuite extends QueryTest with GraphFrameTestBase {

  // 1 -> 2 -> 4 and 1 -> 3 -> 4.
  private def diamond: GraphFrame = GraphFrame(
    spark.createDataFrame(Seq((1L, "A"), (2L, "B"), (3L, "C"), (4L, "D"))).toDF(ID, "name"),
    spark
      .createDataFrame(Seq((1L, 2L, "x"), (2L, 4L, "x"), (1L, 3L, "x"), (3L, 4L, "x")))
      .toDF(SRC, DST, "label"))

  // Runs `paths`, passes the result to `f` and releases the result.
  private def withPaths[T](paths: AllPaths)(f: DataFrame => T): T =
    assertNoPersistedDataLeak {
      val result = paths.run()
      try f(result)
      finally GraphCheckpointer.releaseResult(result)
    }

  private def checkPaths(paths: AllPaths, expected: Seq[Row]): Unit =
    withPaths(paths)(checkAnswer(_, expected))

  test("directed: enumerate all simple paths") {
    checkPaths(
      diamond.allPaths.setFromExpr(col(ID) === 1L).setToExpr(col(ID) === 4L),
      Seq(Row(Seq(1L, 2L, 4L), 2), Row(Seq(1L, 3L, 4L), 2)))
  }

  test("undirected: traverse both edge directions") {
    val paths = diamond.allPaths.setFromExpr(col(ID) === 4L).setToExpr(col(ID) === 1L)
    checkPaths(paths, Nil)
    checkPaths(paths.setIsDirected(false), Seq(Row(Seq(4L, 2L, 1L), 2), Row(Seq(4L, 3L, 1L), 2)))
  }

  test("edge filter excludes blocked edges") {
    val g = GraphFrame(
      diamond.vertices,
      spark
        .createDataFrame(
          Seq((1L, 2L, "allowed"), (2L, 4L, "allowed"), (1L, 3L, "blocked"), (3L, 4L, "allowed")))
        .toDF(SRC, DST, "label"))
    checkPaths(
      g.allPaths
        .setFromExpr("id = 1")
        .setToExpr("id = 4")
        .setEdgeFilter(col("label") =!= "blocked"),
      Seq(Row(Seq(1L, 2L, 4L), 2)))
    checkPaths(
      g.allPaths.setFromExpr("id = 1").setToExpr("id = 4").setEdgeFilter("label = 'blocked'"),
      Nil)
  }

  test("cycles keep paths simple") {
    val g = GraphFrame(
      spark.createDataFrame(Seq((1L, "A"), (2L, "B"), (3L, "C"))).toDF(ID, "name"),
      spark.createDataFrame(Seq((1L, 2L), (2L, 1L), (2L, 3L), (1L, 3L), (2L, 2L))).toDF(SRC, DST))
    checkPaths(
      g.allPaths.setFromExpr("id = 1").setToExpr("id = 3").setMaxPathLength(4),
      Seq(Row(Seq(1L, 3L), 1), Row(Seq(1L, 2L, 3L), 2)))
  }

  test("a start that is also a target gives no cycle") {
    val g = GraphFrame(
      spark.createDataFrame(Seq(1L, 2L, 3L).map(Tuple1(_))).toDF(ID),
      spark.createDataFrame(Seq((1L, 2L), (2L, 1L), (2L, 3L))).toDF(SRC, DST))
    checkPaths(
      g.allPaths.setFromExpr("id = 1").setToExpr("id IN (1, 3)"),
      Seq(Row(Seq(1L, 2L, 3L), 2)))
  }

  test("several start and target vertices") {
    // A start that is also a target is a target of the paths from the other starts.
    checkPaths(
      diamond.allPaths.setFromExpr("id IN (1, 2)").setToExpr("id IN (2, 4)"),
      Seq(Row(Seq(1L, 2L), 1), Row(Seq(1L, 3L, 4L), 2), Row(Seq(2L, 4L), 1)))
    checkPaths(
      starGraph(4).allPaths
        .setFromExpr("id IN (1, 2)")
        .setToExpr("id IN (2, 3)")
        .setIsDirected(false),
      Seq(Row(Seq(1L, 0L, 2L), 2), Row(Seq(1L, 0L, 3L), 2), Row(Seq(2L, 0L, 3L), 2)))
  }

  test("a path never goes through a missing vertex") {
    // The vertex 3 is missing, and the edges through it form a cycle.
    val g = GraphFrame(
      spark.createDataFrame(Seq(1L, 2L, 4L).map(Tuple1(_))).toDF(ID),
      spark
        .createDataFrame(Seq((1L, 2L), (2L, 4L), (1L, 3L), (3L, 4L), (3L, 5L), (5L, 3L)))
        .toDF(SRC, DST))
    checkPaths(
      g.allPaths.setFromExpr("id = 1").setToExpr("id = 4").setMaxPathLength(10),
      Seq(Row(Seq(1L, 2L, 4L), 2)))
  }

  test("an undirected traversal filters the edges before the reversal") {
    val g = GraphFrame(
      spark.createDataFrame(Seq(1L, 2L).map(Tuple1(_))).toDF(ID),
      spark.createDataFrame(Seq((1L, 2L))).toDF(SRC, DST))
    def paths(graph: GraphFrame): AllPaths =
      graph.allPaths.setFromExpr("id = 2").setToExpr("id = 1").setEdgeFilter("src != 1")
    checkPaths(paths(g).setIsDirected(false), Nil)
    // The filter sees the reversed copy of `asUndirected()`, whose "src" is 2.
    checkPaths(paths(g.asUndirected()), Seq(Row(Seq(2L, 1L), 1)))
  }

  test("a path ends at the first target") {
    checkPaths(
      diamond.allPaths.setFromExpr("id = 1").setToExpr("id IN (2, 4)"),
      Seq(Row(Seq(1L, 2L), 1), Row(Seq(1L, 3L, 4L), 2)))
  }

  test("setMaxPathLength limits the number of edges") {
    // 1 -> 2 -> 3 -> 4 and 1 -> 4.
    val g = GraphFrame(
      spark.createDataFrame(Seq(1L, 2L, 3L, 4L).map(Tuple1(_))).toDF(ID),
      spark.createDataFrame(Seq((1L, 2L), (2L, 3L), (3L, 4L), (1L, 4L))).toDF(SRC, DST))
    val paths = g.allPaths.setFromExpr("id = 1").setToExpr("id = 4")
    checkPaths(paths.setMaxPathLength(2), Seq(Row(Seq(1L, 4L), 1)))
    checkPaths(paths.setMaxPathLength(3), Seq(Row(Seq(1L, 4L), 1), Row(Seq(1L, 2L, 3L, 4L), 3)))
  }

  test("parallel and reversed edges do not duplicate paths") {
    val g = GraphFrame(
      spark.createDataFrame(Seq(1L, 2L, 3L).map(Tuple1(_))).toDF(ID),
      spark
        .createDataFrame(Seq((1L, 2L, "a"), (1L, 2L, "b"), (2L, 1L, "c"), (2L, 3L, "d")))
        .toDF(SRC, DST, "label"))
    val paths = g.allPaths.setFromExpr("id = 1").setToExpr("id = 3")
    checkPaths(paths, Seq(Row(Seq(1L, 2L, 3L), 2)))
    checkPaths(paths.setIsDirected(false), Seq(Row(Seq(1L, 2L, 3L), 2)))
  }

  test("vertex and edge columns do not conflict with the internal columns") {
    val g = GraphFrame(
      spark
        .createDataFrame(Seq((1L, "p", 0, true), (2L, "q", 1, false)))
        .toDF(ID, "path", "len", "is_target"),
      spark.createDataFrame(Seq((1L, 2L, 5))).toDF(SRC, DST, "hop"))
    checkPaths(
      g.allPaths.setFromExpr("path = 'p'").setToExpr("len = 1").setEdgeFilter("hop = 5"),
      Seq(Row(Seq(1L, 2L), 1)))
  }

  test("no matching path returns an empty result") {
    val g = GraphFrame(
      spark.createDataFrame(Seq(1L, 2L, 3L).map(Tuple1(_))).toDF(ID),
      spark.createDataFrame(Seq((1L, 2L))).toDF(SRC, DST))
    checkPaths(g.allPaths.setFromExpr("id = 1").setToExpr("id = 3"), Nil)
    checkPaths(g.allPaths.setFromExpr("id = 5").setToExpr("id = 3"), Nil)
  }

  test("schema, ID types and both static data modes") {
    Seq(GraphConf.StaticDataMode.MEMORY, GraphConf.StaticDataMode.DISK).foreach { mode =>
      withSQLConf(GraphConf.STATIC_DATA_MODE.key -> mode.toString) {
        val g = GraphFrame(
          spark.createDataFrame(Seq("a", "b").map(Tuple1(_))).toDF(ID),
          spark.createDataFrame(Seq(("a", "b"))).toDF(SRC, DST))
        withPaths(g.allPaths.setFromExpr("id = 'a'").setToExpr("id = 'b'")) { result =>
          assert(result.columns.toSeq == Seq("path", "len"))
          assert(result.schema("path").dataType.asInstanceOf[ArrayType].elementType == StringType)
          assert(result.schema("len").dataType == IntegerType)
          checkAnswer(result, Seq(Row(Seq("a", "b"), 1)))
        }
        withPaths(diamond.allPaths.setFromExpr("id = 1").setToExpr("id = 4")) { result =>
          assert(result.schema("path").dataType.asInstanceOf[ArrayType].elementType == LongType)
        }
      }
    }
  }

  test("required parameters") {
    assertNoPersistedDataLeak {
      checkError(
        exception = intercept[SparkIllegalArgumentException] {
          diamond.allPaths.setToExpr("id = 4").run()
        },
        condition = "GRAPH_MISSING_PARAMETER",
        parameters = Map(
          "operation" -> "allPaths",
          "parameter" -> "a start condition",
          "methods" -> "`setFromExpr`"))
    }
    assertNoPersistedDataLeak {
      checkError(
        exception = intercept[SparkIllegalArgumentException] {
          diamond.allPaths.setFromExpr("id = 1").run()
        },
        condition = "GRAPH_MISSING_PARAMETER",
        parameters = Map(
          "operation" -> "allPaths",
          "parameter" -> "a target condition",
          "methods" -> "`setToExpr`"))
    }
    intercept[IllegalArgumentException](diamond.allPaths.setMaxPathLength(0))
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
          withPaths(diamond.allPaths.setFromExpr("id = 1").setToExpr("id = 4")) { result =>
            // The result does not read the released checkpoint of the walks.
            checkAnswer(result, Seq(Row(Seq(1L, 2L, 4L), 2), Row(Seq(1L, 3L, 4L), 2)))
            assert(numFiles(checkpointDir) - checkpointFilesBefore <= 1)
          }
          assert(numFiles(workDir) == 0)
          assert(numFiles(checkpointDir) == checkpointFilesBefore)
        }
      }
    }
  }

  private def diamondPaths: AllPaths = diamond.allPaths.setFromExpr("id = 1").setToExpr("id = 4")

  private val diamondResult = Seq(Row(Seq(1L, 2L, 4L), 2), Row(Seq(1L, 3L, 4L), 2))

  test("setWorkDir takes precedence over spark.graph.workDir") {
    withTempDir { dir =>
      // A file cannot contain the run directory, so a run that uses it fails.
      val file = new File(dir, "file")
      assert(file.createNewFile())
      val (valid, invalid) = (dir.getCanonicalPath, file.getCanonicalPath)
      withSQLConf(
        GraphConf.STATIC_DATA_MODE.key -> GraphConf.StaticDataMode.DISK.toString,
        GraphConf.WORK_DIR.key -> invalid) {
        checkPaths(diamondPaths.setWorkDir(valid), diamondResult)
        assert(dir.list().toSeq === Seq("file"))
      }
      withSQLConf(
        GraphConf.STATIC_DATA_MODE.key -> GraphConf.StaticDataMode.DISK.toString,
        GraphConf.WORK_DIR.key -> valid) {
        // The walks fail after AggregateNeighbors has created its storage.
        assertNoPersistedDataLeak {
          intercept[Exception](diamondPaths.setWorkDir(invalid).run())
        }
        assert(dir.list().toSeq === Seq("file"))
      }
    }
    intercept[IllegalArgumentException](diamond.allPaths.setWorkDir(""))
  }

  test("getWorkDir falls back to spark.graph.workDir and the checkpoint directory") {
    assert(diamond.allPaths.getWorkDir === spark.sparkContext.getCheckpointDir)
    withSQLConf(GraphConf.WORK_DIR.key -> "/conf") {
      assert(diamond.allPaths.getWorkDir === Some("/conf"))
      assert(diamond.allPaths.setWorkDir("/given").getWorkDir === Some("/given"))
    }
  }

  test("the checkpoint settings of the setters are used for the result") {
    def resultRdd(paths: AllPaths): (Boolean, StorageLevel) = withPaths(paths) { result =>
      checkAnswer(result, diamondResult)
      val rdd = result.queryExecution.analyzed.asInstanceOf[LogicalRDD].rdd
      (rdd.getCheckpointFile.isDefined, rdd.getStorageLevel)
    }
    withSQLConf(
      GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.RELIABLE.toString,
      GraphConf.STORAGE_LEVEL.key -> "MEMORY_AND_DISK_SER") {
      assert(resultRdd(diamondPaths)._1)
      assert(
        resultRdd(
          diamondPaths
            .setUseLocalCheckpoints(true)
            .setIntermediateStorageLevel(StorageLevel.DISK_ONLY)) === ((
          false,
          StorageLevel.DISK_ONLY)))
    }
    withSQLConf(GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.LOCAL.toString) {
      assert(!resultRdd(diamondPaths)._1)
      assert(resultRdd(diamondPaths.setUseLocalCheckpoints(false))._1)
    }
  }

  test("the storage level of the setter is used for the result only") {
    withSQLConf(
      GraphConf.STATIC_DATA_MODE.key -> GraphConf.StaticDataMode.MEMORY.toString,
      GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.LOCAL.toString,
      GraphConf.CHECKPOINT_INTERVAL.key -> "1",
      // Local checkpoints add the disk to the storage level, so it has the disk already.
      GraphConf.STORAGE_LEVEL.key -> "MEMORY_AND_DISK_SER") {
      // The storage level of every RDD of the run, by RDD ID.
      val levels = mutable.Map.empty[Int, StorageLevel]
      val listener = new SparkListener {
        override def onStageCompleted(event: SparkListenerStageCompleted): Unit =
          levels.synchronized(
            event.stageInfo.rddInfos.foreach(info => levels(info.id) = info.storageLevel))
      }
      spark.sparkContext.addSparkListener(listener)
      val resultId =
        try {
          val paths = diamondPaths.setIntermediateStorageLevel(StorageLevel.DISK_ONLY)
          val id = withPaths(paths) { result =>
            checkAnswer(result, diamondResult)
            result.queryExecution.analyzed.asInstanceOf[LogicalRDD].rdd.id
          }
          spark.sparkContext.listenerBus.waitUntilEmpty()
          id
        } finally {
          spark.sparkContext.removeSparkListener(listener)
        }
      val stored = levels.synchronized(levels.toMap).filter(_._2 != StorageLevel.NONE)
      assert(stored.get(resultId) === Some(StorageLevel.DISK_ONLY))
      // The persisted walks and the checkpoints of AggregateNeighbors use the configuration.
      val others = stored - resultId
      assert(others.nonEmpty)
      assert(others.values.toSet === Set(StorageLevel.MEMORY_AND_DISK_SER), others)
    }
  }

  test("the defaults of the result settings come from the configurations") {
    withSQLConf(
      GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.RELIABLE.toString,
      GraphConf.STORAGE_LEVEL.key -> "MEMORY_ONLY") {
      val paths = diamond.allPaths
      assert(!paths.getUseLocalCheckpoints)
      assert(paths.getIntermediateStorageLevel === StorageLevel.MEMORY_ONLY)
      assert(paths.getJobDescriptionPrefix === "AllPaths")
      paths
        .setUseLocalCheckpoints(true)
        .setIntermediateStorageLevel(StorageLevel.DISK_ONLY)
        .setJobDescriptionPrefix("run 1")
      assert(paths.getUseLocalCheckpoints)
      assert(paths.getIntermediateStorageLevel === StorageLevel.DISK_ONLY)
      assert(paths.getJobDescriptionPrefix === "run 1")
    }
    withSQLConf(GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.LOCAL.toString) {
      assert(diamond.allPaths.getUseLocalCheckpoints)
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
    descriptions.synchronized(descriptions.toList)
  }

  test("job descriptions") {
    val sc = spark.sparkContext
    sc.setJobDescription("caller")
    try {
      Seq(diamondPaths -> "AllPaths", diamondPaths.setJobDescriptionPrefix("run 1") -> "run 1")
        .foreach { case (paths, prefix) =>
          val descriptions = jobDescriptions(withPaths(paths)(_ => ()))
          assert(descriptions.contains(s"$prefix: iteration 1 / 5"))
          assert(descriptions.last === s"$prefix: projecting result")
          assert(descriptions.forall(_.startsWith(s"$prefix: ")), descriptions)
          assert(sc.getLocalProperty(SparkContext.SPARK_JOB_DESCRIPTION) === "caller")
        }
    } finally {
      sc.setJobDescription(null)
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
    def failsWithoutCheckpointDir(paths: => AllPaths): Unit = assertNoPersistedDataLeak {
      checkError(
        exception = intercept[SparkException](paths.run()),
        condition = "CHECKPOINT_DIRECTORY_NOT_SET",
        parameters = Map.empty)
    }

    withTempDir { workDir =>
      val path = workDir.getCanonicalPath
      withoutCheckpointDir {
        withSQLConf(
          GraphConf.STATIC_DATA_MODE.key -> GraphConf.StaticDataMode.DISK.toString,
          GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.LOCAL.toString) {
          // The DISK mode needs a working directory.
          failsWithoutCheckpointDir(diamondPaths)
          checkPaths(diamondPaths.setWorkDir(path), diamondResult)
          // A reliable result needs the checkpoint directory.
          failsWithoutCheckpointDir(diamondPaths.setWorkDir(path).setUseLocalCheckpoints(false))
        }
        withSQLConf(
          GraphConf.STATIC_DATA_MODE.key -> GraphConf.StaticDataMode.MEMORY.toString,
          GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.RELIABLE.toString) {
          // The walks are reliable checkpoints, whatever the result is.
          failsWithoutCheckpointDir(diamondPaths.setUseLocalCheckpoints(true))
        }
      }
      assert(workDir.list().isEmpty)
    }
  }
}
