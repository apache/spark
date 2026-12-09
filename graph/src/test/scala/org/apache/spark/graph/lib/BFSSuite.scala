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

import org.apache.spark.{SparkContext, SparkException, SparkIllegalArgumentException}
import org.apache.spark.graph.{GraphFrame, GraphFrameTestBase}
import org.apache.spark.graph.GraphFrame.{DST, ID, SRC}
import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart, SparkListenerStageCompleted}
import org.apache.spark.sql.{AnalysisException, DataFrame, QueryTest, Row}
import org.apache.spark.sql.execution.LogicalRDD
import org.apache.spark.sql.functions.{array, col, lit, make_interval, raise_error, when}
import org.apache.spark.sql.graph.{GraphCheckpointer, GraphConf}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataType, StringType, StructField, StructType}
import org.apache.spark.storage.StorageLevel

class BFSSuite extends QueryTest with GraphFrameTestBase {

  import testImplicits._

  /*
    a -> b <-> c
    ^          ^
    |          |
    d <- e --> f  Also, self-edge for f
   */
  private lazy val g = GraphFrame(
    Seq(("a", "f"), ("b", "f"), ("c", "m"), ("d", "f"), ("e", "m"), ("f", "m"))
      .toDF("id", "gender"),
    Seq(
      ("a", "b", "friend"),
      ("b", "c", "follow"),
      ("c", "b", "follow"),
      ("f", "c", "follow"),
      ("e", "f", "follow"),
      ("e", "d", "friend"),
      ("d", "a", "friend"),
      ("f", "f", "self")).toDF("src", "dst", "relationship"))

  // 0 -> 1 -> 2 -> 3 and 2 -> 0.
  private lazy val g2 = GraphFrame(
    Seq((0L, "f"), (1L, "m"), (2L, "m"), (3L, "f")).toDF("id", "gender"),
    Seq((0L, 1L), (1L, 2L), (2L, 3L), (2L, 0L)).toDF("src", "dst"))

  // A 3 x 3 grid, vertex r * 3 + c at row r and column c, with edges in both directions between
  // the neighbors. Its corners are connected by 6 shortest paths and many longer ones.
  private lazy val grid = {
    val cells = for (r <- 0 until 3; c <- 0 until 3) yield (r, c)
    val id = (r: Int, c: Int) => (r * 3 + c).toLong
    val links = cells.flatMap { case (r, c) =>
      Seq((r, c + 1), (r + 1, c)).collect {
        case (r2, c2) if r2 < 3 && c2 < 3 => Seq((id(r, c), id(r2, c2)), (id(r2, c2), id(r, c)))
      }.flatten
    }
    GraphFrame(cells.map { case (r, c) => id(r, c) }.toDF("id"), links.toDF("src", "dst"))
  }

  // The schema of an empty result for `g`.
  private val pathSchema = {
    val vertex = StructType(Seq(StructField("id", StringType), StructField("gender", StringType)))
    StructType(
      Seq(
        StructField("from", vertex, nullable = false),
        StructField("to", vertex, nullable = false)))
  }

  /**
   * Runs `bfs` and `check` on its result, checks that the result is checkpointed, and that
   * nothing else stays persisted after it is released.
   */
  private def withPaths(bfs: => BFS)(check: DataFrame => Unit): Unit = {
    assertNoPersistedDataLeak {
      val paths = bfs.run()
      try {
        check(paths)
      } finally {
        release(paths)
      }
    }
  }

  private def release(df: DataFrame): Unit = {
    assert(
      df.queryExecution.analyzed.isInstanceOf[LogicalRDD],
      s"The result is not checkpointed:\n${df.queryExecution.analyzed}")
    GraphCheckpointer.releaseResult(df)
  }

  private def vertexIds(paths: DataFrame, length: Int): DataFrame = {
    val inner = (1 until length).map(i => col(s"v$i.id"))
    paths.select(array(Seq(col("from.id")) ++ inner ++ Seq(col("to.id")): _*))
  }

  test("unmatched queries should return nothing") {
    withPaths(g.bfs.setFromExpr(col("id") === "howdy").setToExpr(col("id") === "a")) { badStart =>
      assert(badStart.count() === 0)
      assert(badStart.schema === pathSchema)
    }
    withPaths(g.bfs.setFromExpr(col("id") === "a").setToExpr(col("id") === "howdy")) { badEnd =>
      assert(badEnd.count() === 0)
      assert(badEnd.schema === pathSchema)
    }
  }

  test("0 hops, aka from=to") {
    withPaths(g.bfs.setFromExpr(col("id") === "a").setToExpr(col("id") === "a")) { paths =>
      assert(paths.count() === 1)
      assert(paths.columns === Seq("from", "to"))
      assert(paths.select("from.id").head().getString(0) === "a")
      assert(paths.select("to.id").head().getString(0) === "a")
    }
  }

  test("1 hop, aka single edge paths") {
    withPaths(g.bfs.setFromExpr(col("id") === "a").setToExpr(col("id") === "b")) { paths =>
      assert(paths.count() === 1)
      assert(paths.columns === Seq("from", "e0", "to"))
      assert(paths.select("from.id", "to.id").head() === Row("a", "b"))
      // The structs have all the vertex and edge columns.
      checkAnswer(paths, Row(Row("a", "f"), Row("a", "b", "friend"), Row("b", "f")))
    }
  }

  test("ties") {
    withPaths(g.bfs.setFromExpr(col("id") === "e").setToExpr(col("id") === "b")) { paths =>
      assert(paths.count() === 2)
      assert(paths.columns === Seq("from", "e0", "v1", "e1", "v2", "e2", "to"))
      paths.select("to.id").collect().foreach {
        case Row(id: String) =>
          assert(id === "b")
        case row => fail(s"Unexpected row: $row")
      }
      checkAnswer(
        vertexIds(paths, 3),
        Seq(Row(Seq("e", "d", "a", "b")), Row(Seq("e", "f", "c", "b"))))
    }
  }

  test("maxPathLength: length 1") {
    withPaths(
      g.bfs.setFromExpr(col("id") === "e").setToExpr(col("id") === "f").setMaxPathLength(1)) {
      paths => assert(paths.count() === 1)
    }
    withPaths(
      g.bfs.setFromExpr(col("id") === "e").setToExpr(col("id") === "f").setMaxPathLength(0)) {
      paths0 => assert(paths0.count() === 0)
    }
  }

  test("maxPathLength: length > 1") {
    withPaths(
      g.bfs.setFromExpr(col("id") === "e").setToExpr(col("id") === "b").setMaxPathLength(3)) {
      paths => assert(paths.count() === 2)
    }
    withPaths(
      g.bfs.setFromExpr(col("id") === "e").setToExpr(col("id") === "b").setMaxPathLength(2)) {
      paths0 =>
        assert(paths0.count() === 0)
        assert(paths0.schema === pathSchema)
    }
  }

  test("maxPathLength must not be negative") {
    intercept[IllegalArgumentException] {
      g.bfs.setMaxPathLength(-1)
    }
  }

  test("edge filter") {
    withPaths(
      g.bfs
        .setFromExpr(col("id") === "e")
        .setToExpr(col("id") === "b")
        .setEdgeFilter(col("src") =!= "d")) { paths1 =>
      assert(paths1.count() === 1)
      paths1.select("e0.dst").collect().foreach {
        case Row(id: String) =>
          assert(id === "f")
        case row => fail(s"Unexpected row: $row")
      }
    }
    withPaths(
      g.bfs
        .setFromExpr(col("id") === "e")
        .setToExpr(col("id") === "b")
        .setEdgeFilter(col("relationship") === "friend")) { paths2 =>
      assert(paths2.count() === 1)
      paths2.select("e0.dst").collect().foreach {
        case Row(id: String) =>
          assert(id === "d")
        case row => fail(s"Unexpected row: $row")
      }
    }
  }

  test("string expressions") {
    withPaths(g.bfs.setFromExpr("id = 'e'").setToExpr("id = 'b'").setEdgeFilter("src != 'd'")) {
      paths1 =>
        assert(paths1.count() === 1)
        paths1.select("e0.dst").collect().foreach {
          case Row(id: String) =>
            assert(id === "f")
          case row => fail(s"Unexpected row: $row")
        }
    }
  }

  test("setFromExpr and setToExpr are required") {
    intercept[IllegalArgumentException] {
      g.bfs.run()
    }
    intercept[IllegalArgumentException] {
      g.bfs.setFromExpr("id = 'e'").run()
    }
    intercept[IllegalArgumentException] {
      g.bfs.setToExpr("id = 'b'").run()
    }
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        g.bfs.setToExpr("id = 'b'").run()
      },
      condition = "GRAPH_MISSING_PARAMETER",
      parameters = Map(
        "operation" -> "bfs",
        "parameter" -> "a start condition",
        "methods" -> "`setFromExpr`"))
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        g.bfs.setFromExpr("id = 'e'").run()
      },
      condition = "GRAPH_MISSING_PARAMETER",
      parameters = Map(
        "operation" -> "bfs",
        "parameter" -> "a target condition",
        "methods" -> "`setToExpr`"))
  }

  test("long IDs") {
    withPaths(g2.bfs.setFromExpr(col("id") === 0L).setToExpr(col("id") === 3L)) { paths =>
      checkAnswer(vertexIds(paths, 3), Row(Seq(0L, 1L, 2L, 3L)))
    }
    // The search ends before maxPathLength: vertex 3 has no outgoing edges.
    withPaths(g2.bfs.setFromExpr(col("id") === 3L).setToExpr(col("id") === 0L)) { paths =>
      assert(paths.isEmpty)
    }
  }

  test("all the shortest paths on a graph with cycles") {
    withPaths(grid.bfs.setFromExpr(col(ID) === 0L).setToExpr(col(ID) === 8L)) { paths =>
      checkAnswer(
        vertexIds(paths, 4),
        Seq(
          Row(Seq(0L, 1L, 2L, 5L, 8L)),
          Row(Seq(0L, 1L, 4L, 5L, 8L)),
          Row(Seq(0L, 1L, 4L, 7L, 8L)),
          Row(Seq(0L, 3L, 4L, 5L, 8L)),
          Row(Seq(0L, 3L, 4L, 7L, 8L)),
          Row(Seq(0L, 3L, 6L, 7L, 8L))))
    }
  }

  test("several start and target vertices") {
    // 1 -> 5 (two ties) and 0 -> 6 have length 2; 0 -> 5 and 1 -> 6 are longer and not returned.
    withPaths(grid.bfs.setFromExpr(col(ID).isin(0L, 1L)).setToExpr(col(ID).isin(5L, 6L))) {
      paths =>
        checkAnswer(
          vertexIds(paths, 2),
          Seq(Row(Seq(1L, 2L, 5L)), Row(Seq(1L, 4L, 5L)), Row(Seq(0L, 3L, 6L))))
    }
  }

  test("the default maxPathLength is 10") {
    // 0 -> 1 -> ... -> 11.
    val line =
      GraphFrame((0L to 11L).toDF(ID), (0L until 11L).map(i => (i, i + 1)).toDF(SRC, DST))
    withPaths(line.bfs.setFromExpr(col(ID) === 0L).setToExpr(col(ID) === 10L)) { paths =>
      checkAnswer(vertexIds(paths, 10), Row((0L to 10L).toSeq))
    }
    withPaths(line.bfs.setFromExpr(col(ID) === 0L).setToExpr(col(ID) === 11L)) { paths =>
      assert(paths.isEmpty)
    }
  }

  test("parallel edges give one path for each edge") {
    val multi = GraphFrame(
      Seq("a", "b", "c").toDF("id"),
      Seq(("a", "b", "x"), ("a", "b", "y"), ("b", "c", "z")).toDF("src", "dst", "label"))
    withPaths(multi.bfs.setFromExpr(col("id") === "a").setToExpr(col("id") === "c")) { paths =>
      checkAnswer(paths.select("e0.label", "e1.label"), Seq(Row("x", "z"), Row("y", "z")))
    }
    // The edge filter removes one of the parallel edges.
    withPaths(
      multi.bfs
        .setFromExpr(col("id") === "a")
        .setToExpr(col("id") === "c")
        .setEdgeFilter(col("label") =!= "x")) { paths =>
      checkAnswer(paths.select("e0.label", "e1.label"), Row("y", "z"))
    }
  }

  test("edges to missing vertices are ignored") {
    // "z" is not a vertex, so a -> z -> c is not a path.
    val dangling = GraphFrame(
      Seq("a", "b", "c").toDF("id"),
      Seq(("a", "z"), ("z", "c"), ("a", "b"), ("b", "c")).toDF("src", "dst"))
    withPaths(dangling.bfs.setFromExpr(col("id") === "a").setToExpr(col("id") === "c")) { paths =>
      checkAnswer(vertexIds(paths, 2), Row(Seq("a", "b", "c")))
    }
  }

  test("NULL in the conditions and in the edge filter is false") {
    // "b" has no kind, and the edge a -> c has no weight.
    val nulls = GraphFrame(
      Seq[(String, String)](("a", "start"), ("b", null), ("c", "end"), ("d", "end"))
        .toDF("id", "kind"),
      Seq[(String, String, Integer)](("a", "c", null), ("a", "b", 1), ("b", "d", 1))
        .toDF("src", "dst", "weight"))
    withPaths(nulls.bfs.setFromExpr(col("kind") === "start").setToExpr(col("kind") === "end")) {
      paths => checkAnswer(vertexIds(paths, 1), Row(Seq("a", "c")))
    }
    // a -> c is not used, and "b", with a NULL target condition, is not a target.
    withPaths(
      nulls.bfs
        .setFromExpr(col("kind") === "start")
        .setToExpr(col("kind") === "end")
        .setEdgeFilter(col("weight") > 0)) { paths =>
      checkAnswer(vertexIds(paths, 2), Row(Seq("a", "b", "d")))
    }
    // "b", with a NULL start condition, is not a start: b -> d would be shorter.
    withPaths(
      nulls.bfs
        .setFromExpr(col("kind") =!= "end")
        .setToExpr(col("kind") === "end")
        .setEdgeFilter(col("weight") > 0)) { paths =>
      checkAnswer(vertexIds(paths, 2), Row(Seq("a", "b", "d")))
    }
  }

  test("unresolved columns fail also when there is nothing to search") {
    Seq(
      g.bfs.setFromExpr(col("unknown") === 1).setToExpr(col("id") === "b"),
      g.bfs.setFromExpr(col("id") === "a").setToExpr(col("unknown") === 1),
      // No start vertex: the search would stop before it reads the edges.
      g.bfs
        .setFromExpr(col("id") === "none")
        .setToExpr(col("id") === "b")
        .setEdgeFilter(col("unknown") === 1)).foreach { bfs =>
      val e = intercept[AnalysisException](bfs.run())
      assert(e.getCondition.startsWith("UNRESOLVED_COLUMN"), e.getMessage)
    }
  }

  for {
    staticDataMode <- GraphConf.StaticDataMode.values.toSeq
    checkpointMode <- GraphConf.CheckpointMode.values.toSeq
  } {
    test(s"no leaks with $staticDataMode static data and $checkpointMode checkpoints") {
      val checkpointDir = new File(new Path(spark.sparkContext.getCheckpointDir.get).toUri)
      // The work directories of the DISK mode and the files of reliable checkpoints.
      def entries: Set[String] = Option(checkpointDir.list()).toSet.flatten
      def workDirs: Set[String] = entries.filter(_.startsWith("bfs-"))
      val entriesBefore = entries
      withSQLConf(
        GraphConf.STATIC_DATA_MODE.key -> staticDataMode.toString,
        GraphConf.CHECKPOINT_MODE.key -> checkpointMode.toString) {
        // Reads the result after all the intermediate data is released.
        withPaths(grid.bfs.setFromExpr(col(ID) === 0L).setToExpr(col(ID) === 8L)) { paths =>
          assert(paths.count() === 6)
          assert(paths.columns === Seq("from", "e0", "v1", "e1", "v2", "e2", "v3", "e3", "to"))
          assert(workDirs.isEmpty)
        }
        withPaths(g.bfs.setFromExpr(col("id") === "a").setToExpr(col("id") === "a")) { paths =>
          assert(paths.count() === 1)
        }
        withPaths(
          g.bfs.setFromExpr(col("id") === "e").setToExpr(col("id") === "b").setMaxPathLength(2)) {
          paths => assert(paths.isEmpty)
        }
        // Fails in the final join, which is the only step that reads all the vertex columns: the
        // edges, the paths of the last hop and the found paths are stored at that point.
        val failing = GraphFrame(
          grid.vertices.withColumn(
            "boom",
            when(col(ID).isNotNull, raise_error(lit("boom"))).otherwise(lit(1))),
          grid.edges)
        assertNoPersistedDataLeak {
          val e = intercept[Exception] {
            failing.bfs.setFromExpr(col(ID) === 0L).setToExpr(col(ID) === 8L).run()
          }
          assert(
            Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).exists { t =>
              Option(t.getMessage).exists(_.contains("boom"))
            },
            e)
        }
      }
      assert(entries === entriesBefore)
    }
  }

  test("setWorkDir takes precedence over spark.graph.workDir") {
    withTempDir { dir =>
      // A file cannot contain the run directory, so a run that uses it fails.
      val file = new File(dir, "file")
      assert(file.createNewFile())
      val (valid, invalid) = (dir.getCanonicalPath, file.getCanonicalPath)
      def search: BFS = grid.bfs.setFromExpr(col(ID) === 0L).setToExpr(col(ID) === 8L)
      withSQLConf(
        GraphConf.STATIC_DATA_MODE.key -> GraphConf.StaticDataMode.DISK.toString,
        GraphConf.WORK_DIR.key -> invalid) {
        withPaths(search.setWorkDir(valid)) { paths =>
          assert(paths.count() === 6)
        }
        assert(dir.list().toSeq === Seq("file"))
      }
      withSQLConf(
        GraphConf.STATIC_DATA_MODE.key -> GraphConf.StaticDataMode.DISK.toString,
        GraphConf.WORK_DIR.key -> valid) {
        intercept[Exception](search.setWorkDir(invalid).run())
      }
    }
    intercept[IllegalArgumentException](grid.bfs.setWorkDir(""))
  }

  test("getWorkDir falls back to spark.graph.workDir and the checkpoint directory") {
    assert(grid.bfs.getWorkDir === spark.sparkContext.getCheckpointDir)
    withSQLConf(GraphConf.WORK_DIR.key -> "/conf") {
      assert(grid.bfs.getWorkDir === Some("/conf"))
      assert(grid.bfs.setWorkDir("/given").getWorkDir === Some("/given"))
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
      release(grid.bfs.setFromExpr(col(ID) === 0L).setToExpr(col(ID) === 8L).run())
    }
    // The paths have 4 edges, and every job has a description.
    assert(
      descriptions.toSet === Set(
        "BFS: initialization",
        "BFS: iteration 1 / 10",
        "BFS: iteration 2 / 10",
        "BFS: iteration 3 / 10",
        "BFS: iteration 4 / 10",
        "BFS: materializing final result"))

    // A 0-hop path: no iteration.
    val custom = jobDescriptions {
      release(
        g.bfs
          .setFromExpr(col("id") === "a")
          .setToExpr(col("id") === "a")
          .setJobDescriptionPrefix("my run")
          .run())
    }
    assert(custom.toSet === Set("my run: initialization", "my run: materializing final result"))
  }

  test("the job description of the caller is restored") {
    val sc = spark.sparkContext
    sc.setJobDescription("caller")
    try {
      release(g.bfs.setFromExpr(col("id") === "e").setToExpr(col("id") === "b").run())
      assert(sc.getLocalProperty(SparkContext.SPARK_JOB_DESCRIPTION) === "caller")
      intercept[AnalysisException] {
        g.bfs.setFromExpr(col("id") === "e").setToExpr(col("unknown") === 1).run()
      }
      assert(sc.getLocalProperty(SparkContext.SPARK_JOB_DESCRIPTION) === "caller")
    } finally {
      sc.setJobDescription(null)
    }
  }

  test("the checkpoint type of the setter is used for the result") {
    val checkpointDir = new File(new Path(spark.sparkContext.getCheckpointDir.get).toUri)
    def numFiles: Int = Option(checkpointDir.list()).map(_.length).getOrElse(0)

    // The number of new persisted RDDs and of new checkpoint files that the result keeps. The
    // paths of every hop follow the configuration, and they are released by `run()`.
    def resultStorage(mode: GraphConf.CheckpointMode.Value, useLocal: Boolean): (Int, Int) = {
      withSQLConf(GraphConf.CHECKPOINT_MODE.key -> mode.toString) {
        val rddsBefore = spark.sparkContext.getPersistentRDDs.keySet.toSet
        val filesBefore = numFiles
        val paths = grid.bfs
          .setFromExpr(col(ID) === 0L)
          .setToExpr(col(ID) === 8L)
          .setUseLocalCheckpoints(useLocal)
          .run()
        try {
          assert(paths.count() === 6)
          (
            spark.sparkContext.getPersistentRDDs.keySet.count(!rddsBefore.contains(_)),
            numFiles - filesBefore)
        } finally {
          release(paths)
        }
      }
    }

    assert(resultStorage(GraphConf.CheckpointMode.RELIABLE, useLocal = true) === ((1, 0)))
    assert(resultStorage(GraphConf.CheckpointMode.LOCAL, useLocal = false) === ((0, 1)))
  }

  test("the storage level of the setter is used for the result only") {
    withSQLConf(
      GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.LOCAL.toString,
      // Local checkpoints add the disk to the storage level, so it has the disk already.
      GraphConf.STORAGE_LEVEL.key -> "MEMORY_AND_DISK_SER") {
      val levels = mutable.Set.empty[StorageLevel]
      val listener = new SparkListener {
        override def onStageCompleted(event: SparkListenerStageCompleted): Unit =
          levels.synchronized(
            event.stageInfo.rddInfos.foreach(info => levels += info.storageLevel))
      }
      spark.sparkContext.addSparkListener(listener)
      try {
        val paths = grid.bfs
          .setFromExpr(col(ID) === 0L)
          .setToExpr(col(ID) === 8L)
          .setIntermediateStorageLevel(StorageLevel.DISK_ONLY)
          .run()
        try {
          val rdd = paths.queryExecution.analyzed.asInstanceOf[LogicalRDD].rdd
          assert(rdd.getStorageLevel === StorageLevel.DISK_ONLY)
        } finally {
          release(paths)
        }
        spark.sparkContext.listenerBus.waitUntilEmpty()
      } finally {
        spark.sparkContext.removeSparkListener(listener)
      }
      // The local checkpoints of the paths of every hop use the configuration.
      assert(
        levels.synchronized(levels.toSet) - StorageLevel.NONE ===
          Set(StorageLevel.MEMORY_AND_DISK_SER, StorageLevel.DISK_ONLY))
    }
  }

  test("the defaults of the result settings come from the configurations") {
    withSQLConf(
      GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.RELIABLE.toString,
      GraphConf.STORAGE_LEVEL.key -> "MEMORY_ONLY") {
      val bfs = grid.bfs
      assert(!bfs.getUseLocalCheckpoints)
      assert(bfs.getIntermediateStorageLevel === StorageLevel.MEMORY_ONLY)
      assert(bfs.getJobDescriptionPrefix === "BFS")
      bfs.setUseLocalCheckpoints(true).setIntermediateStorageLevel(StorageLevel.DISK_ONLY)
      assert(bfs.getUseLocalCheckpoints)
      assert(bfs.getIntermediateStorageLevel === StorageLevel.DISK_ONLY)
    }
    withSQLConf(GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.LOCAL.toString) {
      assert(grid.bfs.getUseLocalCheckpoints)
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
    // Needs hops; a 0-hop path and no start vertex end before the first hop.
    def withHops: BFS = grid.bfs.setFromExpr(col(ID) === 0L).setToExpr(col(ID) === 8L)
    def zeroHops: BFS = grid.bfs.setFromExpr(col(ID) === 0L).setToExpr(col(ID) === 0L)
    def noStart: BFS = grid.bfs.setFromExpr(col(ID) === -1L).setToExpr(col(ID) === 8L)
    def failsWithoutCheckpointDir(bfs: => BFS): Unit = assertNoPersistedDataLeak {
      checkError(
        exception = intercept[SparkException](bfs.run()),
        condition = "CHECKPOINT_DIRECTORY_NOT_SET",
        parameters = Map.empty)
    }

    withTempDir { workDir =>
      val path = workDir.getCanonicalPath
      withoutCheckpointDir {
        withSQLConf(
          GraphConf.STATIC_DATA_MODE.key -> GraphConf.StaticDataMode.DISK.toString,
          GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.LOCAL.toString) {
          // The DISK mode needs a working directory for a search with hops only.
          failsWithoutCheckpointDir(withHops)
          withPaths(withHops.setWorkDir(path))(paths => assert(paths.count() === 6))
          withPaths(zeroHops)(paths => assert(paths.count() === 1))
          withPaths(noStart)(paths => assert(paths.isEmpty))
          // A reliable result needs the checkpoint directory, also without hops.
          failsWithoutCheckpointDir(withHops.setWorkDir(path).setUseLocalCheckpoints(false))
          failsWithoutCheckpointDir(zeroHops.setUseLocalCheckpoints(false))
        }
        withSQLConf(
          GraphConf.STATIC_DATA_MODE.key -> GraphConf.StaticDataMode.DISK.toString,
          GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.RELIABLE.toString) {
          // The paths of every hop are reliable checkpoints, whatever the result is.
          failsWithoutCheckpointDir(withHops.setWorkDir(path).setUseLocalCheckpoints(true))
          // The result is a reliable checkpoint by default.
          failsWithoutCheckpointDir(zeroHops)
          withPaths(zeroHops.setUseLocalCheckpoints(true))(paths => assert(paths.count() === 1))
        }
      }
      assert(workDir.list().isEmpty)
    }
  }

  test("column types that Parquet cannot store fail the DISK mode after the last hop") {
    val withInterval =
      GraphFrame(grid.vertices.withColumn("period", make_interval(lit(0), lit(1))), grid.edges)
    def search: BFS = withInterval.bfs.setFromExpr(col(ID) === 0L).setToExpr(col(ID) === 8L)
    withSQLConf(GraphConf.STATIC_DATA_MODE.key -> GraphConf.StaticDataMode.DISK.toString) {
      val descriptions = jobDescriptions {
        assertNoPersistedDataLeak {
          val e = intercept[AnalysisException](search.run())
          assert(e.getCondition === "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE", e.getMessage)
        }
      }
      assert(descriptions.contains("BFS: iteration 4 / 10"))
    }
    withSQLConf(GraphConf.STATIC_DATA_MODE.key -> GraphConf.StaticDataMode.MEMORY.toString) {
      withPaths(search) { paths =>
        assert(paths.count() === 6)
        assert(paths.select("from.period").head().get(0) != null)
      }
    }
  }

  for (interval <- Seq(0, 100)) {
    test(s"long paths with MEMORY static data and checkpoint interval $interval") {
      // 0 <-> 1 <-> ... <-> 8: a path of 8 hops, and every hop can go back.
      val line = GraphFrame(
        (0L to 8L).toDF(ID),
        (0L until 8L).flatMap(i => Seq((i, i + 1), (i + 1, i))).toDF(SRC, DST))
      withSQLConf(
        GraphConf.STATIC_DATA_MODE.key -> GraphConf.StaticDataMode.MEMORY.toString,
        GraphConf.CHECKPOINT_INTERVAL.key -> interval.toString) {
        withPaths(line.bfs.setFromExpr(col(ID) === 0L).setToExpr(col(ID) === 8L)) { paths =>
          checkAnswer(vertexIds(paths, 8), Row((0L to 8L).toSeq))
        }
      }
    }
  }

  test("reserved column names fail before any Spark job") {
    def search(g: GraphFrame): BFS = g.bfs.setFromExpr(col(ID) === 1L).setToExpr(col(ID) === 2L)
    val reservedVertex =
      GraphFrame(Seq((1L, "a"), (2L, "b")).toDF(ID, "_key_id"), Seq((1L, 2L)).toDF(SRC, DST))
    val descriptions = jobDescriptions {
      checkError(
        exception = intercept[AnalysisException](search(reservedVertex).run()),
        condition = "GRAPH_RESERVED_COLUMN_NAME",
        parameters = Map(
          "dataFrameKind" -> "vertices",
          "columnName" -> "`_key_id`",
          "operation" -> "bfs",
          "reservedNames" -> "`_key_id`"))
    }
    assert(descriptions.isEmpty)

    // Compared as the joins resolve the names.
    val reservedEdge =
      GraphFrame(Seq(1L, 2L).toDF(ID), Seq((1L, 2L, "x")).toDF(SRC, DST, "_KEY_SRC"))
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      checkError(
        exception = intercept[AnalysisException](search(reservedEdge).run()),
        condition = "GRAPH_RESERVED_COLUMN_NAME",
        parameters = Map(
          "dataFrameKind" -> "edges",
          "columnName" -> "`_KEY_SRC`",
          "operation" -> "bfs",
          "reservedNames" -> "`_key_src`, `_key_dst`"))
    }
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      withPaths(search(reservedEdge)) { paths =>
        checkAnswer(paths.select("e0._KEY_SRC"), Row("x"))
      }
    }
  }

  test("vertex and edge columns are kept with their names") {
    // Columns with the names of the result, and an "id" edge column.
    val named = GraphFrame(
      Seq((1L, "x", "y"), (2L, "z", "w")).toDF(ID, "from", "to"),
      Seq((1L, 2L, 7L)).toDF(SRC, DST, ID))
    withPaths(named.bfs.setFromExpr(col("from") === "x").setToExpr(col("to") === "w")) { paths =>
      def fields(schema: StructType): Seq[(String, DataType)] =
        schema.fields.map(f => f.name -> f.dataType).toSeq
      def structFields(column: String): Seq[(String, DataType)] =
        fields(paths.schema(column).dataType.asInstanceOf[StructType])
      assert(paths.columns === Seq("from", "e0", "to"))
      assert(structFields("from") === fields(named.vertices.schema))
      assert(structFields("to") === fields(named.vertices.schema))
      assert(structFields("e0") === fields(named.edges.schema))
      checkAnswer(paths, Row(Row(1L, "x", "y"), Row(1L, 2L, 7L), Row(2L, "z", "w")))
    }
  }
}
