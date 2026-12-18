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
import scala.util.Random

import org.apache.hadoop.fs.Path

import org.apache.spark.{SparkContext, SparkException}
import org.apache.spark.graph.{GraphFrame, GraphFrameTestBase}
import org.apache.spark.graph.GraphFrame.{DST, ID, SRC}
import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart}
import org.apache.spark.sql.{DataFrame, QueryTest, Row}
import org.apache.spark.sql.execution.LogicalRDD
import org.apache.spark.sql.functions.{col, lit, raise_error, when}
import org.apache.spark.sql.graph.{GraphCheckpointer, GraphConf}
import org.apache.spark.sql.types.{IntegerType, LongType, StringType}
import org.apache.spark.storage.StorageLevel

class ConnectedComponentsSuite extends QueryTest with GraphFrameTestBase {

  import testImplicits._

  private val COMPONENT = "component"

  private def chain(n: Long): GraphFrame = GraphFrame(
    spark.range(n).toDF(ID),
    spark.range(n - 1L).select(col("id").as(SRC), (col("id") + 1L).as(DST)))

  // Vertex 0 linked to the vertices 1 to n.
  private def star(n: Long): GraphFrame = GraphFrame(
    spark.range(n + 1L).toDF(ID),
    spark.range(1L, n + 1L).select(lit(0L).as(SRC), col("id").as(DST)))

  // Two cliques of n vertices with self-loops, linked by the edge from 0 to n.
  private def twoBlobs(n: Int): GraphFrame = {
    val blob = (from: Int) =>
      for (v1 <- from until from + n; v2 <- from until from + n)
        yield (v1.toLong, v2.toLong)
    GraphFrame(
      (0 until 2 * n).map(v => (v.toLong, s"$v")).toDF(ID, "attr"),
      (blob(0) ++ blob(n) :+ ((0L, n.toLong))).toDF(SRC, DST))
  }

  private lazy val friends = GraphFrame(
    Seq(
      ("a", "Alice", 34),
      ("b", "Bob", 36),
      ("c", "Charlie", 30),
      ("d", "David", 29),
      ("e", "Esther", 32),
      ("f", "Fanny", 36),
      ("g", "Gabby", 60)).toDF(ID, "name", "age"),
    Seq(
      ("a", "b", "friend"),
      ("b", "c", "follow"),
      ("c", "b", "follow"),
      ("f", "c", "follow"),
      ("e", "f", "follow"),
      ("e", "d", "friend"),
      ("d", "a", "friend"),
      ("a", "e", "friend")).toDF(SRC, DST, "relationship"))

  /** Runs the algorithm, checks that the result is checkpointed and releases it after `check`. */
  private def withComponents(cc: => ConnectedComponents)(check: DataFrame => Unit): Unit = {
    assertNoPersistedDataLeak {
      val components = cc.run()
      try {
        assert(
          components.queryExecution.analyzed.isInstanceOf[LogicalRDD],
          s"The result is not checkpointed:\n${components.queryExecution.analyzed}")
        check(components)
      } finally {
        GraphCheckpointer.releaseResult(components)
      }
    }
  }

  /** The vertex IDs of every component, checking that every vertex has one component. */
  private def groups(components: DataFrame): Set[Set[Any]] = {
    assert(components.columns.toSeq === Seq(ID, COMPONENT))
    val rows = components.collect()
    val ids = rows.map(_.get(0))
    assert(ids.distinct.length === ids.length, "A vertex is in several components.")
    rows.groupBy(_.get(1)).values.map(_.map(_.get(0)).toSet[Any]).toSet
  }

  private def assertComponents(components: DataFrame, expected: Set[Set[Any]]): Unit =
    assert(groups(components) === expected)

  // Ported from GraphFrames.

  test("empty graph") {
    Seq(LongType, IntegerType, StringType).foreach { idType =>
      val empty = GraphFrame(
        spark.emptyDataFrame.select(lit(null).cast(idType).as(ID)).limit(0),
        spark.emptyDataFrame
          .select(lit(null).cast(idType).as(SRC), lit(null).cast(idType).as(DST))
          .limit(0))
      withComponents(empty.connectedComponents) { components =>
        assert(components.isEmpty)
        checkColumnType(components.schema, ID, idType)
        checkColumnType(components.schema, COMPONENT, LongType)
      }
    }
  }

  test("single isolated vertex") {
    val vertices = Seq((0L, "a", "b")).toDF(ID, "vattr", "gender")
    val edges = Seq((0L, 0L, 1L)).toDF(SRC, DST, "test").filter("src > 10")
    // Without edges, the component is the vertex ID.
    withComponents(GraphFrame(vertices, edges).connectedComponents) { components =>
      checkAnswer(components, Row(0L, 0L))
    }
  }

  test("two connected vertices") {
    val vertices = Seq((0L, "a0", "b0"), (1L, "a1", "b1")).toDF(ID, "A", "B")
    val edges = Seq((0L, 1L, "a01", "b01")).toDF(SRC, DST, "A", "B")
    withComponents(GraphFrame(vertices, edges).connectedComponents) { components =>
      assertComponents(components, Set(Set(0L, 1L)))
    }
  }

  test("chain graph") {
    withComponents(chain(5L).connectedComponents) { components =>
      assertComponents(components, Set((0L until 5L).toSet))
    }
  }

  test("star graph") {
    withComponents(star(5L).connectedComponents) { components =>
      assertComponents(components, Set((0L to 5L).toSet))
    }
  }

  test("two blobs") {
    withComponents(twoBlobs(5).connectedComponents) { components =>
      assertComponents(components, Set((0L until 10L).toSet))
    }
  }

  test("disconnected vertices") {
    val g = GraphFrame(spark.range(5L).toDF(ID), Seq.empty[(Long, Long)].toDF(SRC, DST))
    withComponents(g.connectedComponents) { components =>
      assertComponents(components, (0L until 5L).map(Set[Any](_)).toSet)
    }
  }

  test("two components") {
    val g = GraphFrame(
      spark.range(6L).toDF(ID),
      Seq((0L, 1L), (1L, 2L), (2L, 0L), (3L, 4L), (4L, 5L), (5L, 3L)).toDF(SRC, DST))
    withComponents(g.connectedComponents) { components =>
      assertComponents(components, Set(Set(0L, 1L, 2L), Set(3L, 4L, 5L)))
    }
  }

  test("two components and two dangling vertices") {
    val g = GraphFrame(
      spark.range(8L).toDF(ID),
      Seq((0L, 1L), (1L, 2L), (2L, 0L), (3L, 4L), (4L, 5L), (5L, 3L)).toDF(SRC, DST))
    withComponents(g.connectedComponents) { components =>
      assertComponents(components, Set(Set(0L, 1L, 2L), Set(3L, 4L, 5L), Set(6L), Set(7L)))
    }
  }

  test("one component, differing edge directions") {
    // 0 -> 4 -> 3 <- 2 -> 1
    val g = GraphFrame(
      spark.range(5L).toDF(ID),
      Seq((0L, 4L), (4L, 3L), (2L, 3L), (2L, 1L)).toDF(SRC, DST))
    withComponents(g.connectedComponents) { components =>
      assertComponents(components, Set((0L until 5L).toSet))
    }
  }

  test("non trivial graph, graphframes#873") {
    val edges =
      Seq((1L, 2L), (2L, 3L), (3L, 4L), (4L, 5L), (5L, 1L), (6L, 7L), (7L, 8L), (8L, 6L))
        .toDF(SRC, DST)
    val vertices = edges.select(col(SRC).as(ID)).union(edges.select(col(DST))).distinct()
    withComponents(GraphFrame(vertices, edges).connectedComponents) { components =>
      assertComponents(components, Set((1L to 5L).toSet, (6L to 8L).toSet))
    }
  }

  test("really large long IDs") {
    // The IDs near Long.MaxValue and near Long.MinValue.
    Seq((x: String) => lit(Long.MaxValue) - col(x), (x: String) => col(x) - lit(Long.MaxValue))
      .foreach { shift =>
        val g = GraphFrame(
          chain(10L).vertices.select(shift(ID).as(ID)),
          chain(10L).edges.select(shift(SRC).as(SRC), shift(DST).as(DST)))
        withComponents(g.connectedComponents) { components =>
          assert(components.count() === 10L)
          assert(components.select(COMPONENT).distinct().count() === 1L)
        }
      }
  }

  test("string IDs: the components are LONG labels") {
    withComponents(friends.connectedComponents) { components =>
      checkColumnType(components.schema, ID, StringType)
      checkColumnType(components.schema, COMPONENT, LongType)
      assertComponents(components, Set(Set("a", "b", "c", "d", "e", "f"), Set("g")))
    }
  }

  test("useLabelsAsComponents with string IDs") {
    withComponents(friends.connectedComponents.setUseLabelsAsComponents(true)) { components =>
      checkColumnType(components.schema, COMPONENT, StringType)
      checkAnswer(components, Seq("a", "b", "c", "d", "e", "f").map(Row(_, "a")) :+ Row("g", "g"))
    }
    val g =
      GraphFrame(Seq("a", "b", "c", "d").toDF(ID), Seq(("a", "b"), ("b", "c")).toDF(SRC, DST))
    withComponents(g.connectedComponents.setUseLabelsAsComponents(true)) { components =>
      checkAnswer(components, Seq(Row("a", "a"), Row("b", "a"), Row("c", "a"), Row("d", "d")))
    }
  }

  test("useLabelsAsComponents with long and int IDs") {
    val g = GraphFrame(Seq(1L, 2L, 3L, 4L).toDF(ID), Seq((1L, 2L), (2L, 3L)).toDF(SRC, DST))
    withComponents(g.connectedComponents.setUseLabelsAsComponents(true)) { components =>
      checkAnswer(components, Seq(Row(1L, 1L), Row(2L, 1L), Row(3L, 1L), Row(4L, 4L)))
    }
    val ints = GraphFrame(Seq(1, 2, 3, 4).toDF(ID), Seq((1, 2), (2, 3)).toDF(SRC, DST))
    withComponents(ints.connectedComponents.setUseLabelsAsComponents(true)) { components =>
      checkColumnType(components.schema, COMPONENT, IntegerType)
      checkAnswer(components, Seq(Row(1, 1), Row(2, 1), Row(3, 1), Row(4, 4)))
    }
  }

  // New tests.

  test("the vertex and edge columns are not in the result") {
    withComponents(twoBlobs(3).connectedComponents) { components =>
      assert(components.columns.toSeq === Seq(ID, COMPONENT))
    }
  }

  test("the same graph gives the same components") {
    def labels: Array[Row] = {
      var rows = Array.empty[Row]
      withComponents(friends.connectedComponents)(c => rows = c.orderBy(ID).collect())
      rows
    }
    assert(labels === labels)
  }

  test("an isolated vertex never gets the label of another component") {
    // The label of the component of the chain.
    var label = 0L
    withComponents(chain(5L).connectedComponents) { components =>
      label = components.select(COMPONENT).distinct().as[Long].collect().toSeq match {
        case Seq(l) => l
        case other => fail(s"Expected one component, got $other")
      }
    }
    // An isolated vertex does not change the contraction, so the chain keeps its label. Without
    // the permutation of the isolated vertices, the vertex would join the chain.
    val g = GraphFrame(chain(5L).vertices.union(Seq(label).toDF(ID)), chain(5L).edges)
    withComponents(g.connectedComponents) { components =>
      assertComponents(components, Set((0L until 5L).toSet, Set(label)))
    }
  }

  test("parallel edges, self-loops and edges in both directions") {
    val g = GraphFrame(
      spark.range(6L).toDF(ID),
      Seq((0L, 1L), (0L, 1L), (1L, 0L), (1L, 1L), (2L, 3L), (3L, 2L), (4L, 4L)).toDF(SRC, DST))
    withComponents(g.connectedComponents) { components =>
      assertComponents(components, Set(Set(0L, 1L), Set(2L, 3L), Set(4L), Set(5L)))
    }
  }

  test("edges to missing vertices: linked with integral IDs, dropped with other IDs") {
    // An invalid graph: "x" is not a vertex. The behavior is documented, not a contract.
    val strings =
      GraphFrame(Seq("a", "b", "c").toDF(ID), Seq(("a", "x"), ("x", "b")).toDF(SRC, DST))
    withComponents(strings.connectedComponents) { components =>
      assertComponents(components, Set(Set("a"), Set("b"), Set("c")))
    }
    val longs = GraphFrame(Seq(1L, 2L, 3L).toDF(ID), Seq((1L, 9L), (9L, 2L)).toDF(SRC, DST))
    withComponents(longs.connectedComponents) { components =>
      assertComponents(components, Set(Set(1L, 2L), Set(3L)))
    }
  }

  test("contracted edges are stored once per unordered pair") {
    import RandomizedContraction.{REPRESENTATIVE, VERTEX}
    // 1 and 2 merge into 10, 3 and 4 into 20, 5 stays alone as 5.
    val representatives =
      Seq((1L, 10L), (2L, 10L), (3L, 20L), (4L, 20L), (5L, 5L)).toDF(VERTEX, REPRESENTATIVE)
    // Both directions of 1-3, 2-4 and 4-5, a link inside 10, and a reversed pair 5-3.
    val edges =
      Seq((1L, 3L), (3L, 1L), (2L, 4L), (4L, 2L), (1L, 2L), (4L, 5L), (5L, 4L), (5L, 3L))
        .toDF(SRC, DST)
    checkAnswer(
      RandomizedContraction.contractedEdges(edges, representatives),
      Seq(Row(10L, 20L), Row(5L, 20L)))
  }

  test("both directions of the edges give the same component IDs") {
    val random = new Random(23L)
    val links = Seq.fill(1500)((random.nextInt(1000).toLong, random.nextInt(1000).toLong))
    val vertices = (0L until 1000L).toDF(ID)
    def componentIds(edges: Seq[(Long, Long)]): Set[Row] = {
      var rows = Set.empty[Row]
      withComponents(GraphFrame(vertices, edges.toDF(SRC, DST)).connectedComponents) {
        components => rows = components.collect().toSet
      }
      rows
    }
    assert(componentIds(links) === componentIds(links ++ links.map(_.swap)))
  }

  test("random graphs give the components of union-find") {
    val random = new Random(17L)
    Seq((500, 300), (500, 450), (2000, 2500)).foreach { case (numVertices, numEdges) =>
      val links = Seq.fill(numEdges)((random.nextInt(numVertices), random.nextInt(numVertices)))
      val parent = Array.tabulate(numVertices)(identity)
      def find(v: Int): Int =
        if (parent(v) == v) v else { parent(v) = find(parent(v)); parent(v) }
      links.foreach { case (u, v) => parent(find(u)) = find(v) }
      val expected = (0 until numVertices).groupBy(find).values.map(_.toSet).toSet

      val longIds = GraphFrame(
        (0 until numVertices).map(_.toLong).toDF(ID),
        links.map { case (u, v) => (u.toLong, v.toLong) }.toDF(SRC, DST))
      withComponents(longIds.connectedComponents) { components =>
        assert(groups(components) === expected.map(_.map(_.toLong: Any)))
      }
      val stringIds = GraphFrame(
        (0 until numVertices).map(v => s"v$v").toDF(ID),
        links.map { case (u, v) => (s"v$u", s"v$v") }.toDF(SRC, DST))
      withComponents(stringIds.connectedComponents) { components =>
        assert(groups(components) === expected.map(_.map(v => s"v$v": Any)))
      }
    }
  }

  test("long chains need several contractions") {
    val n = 300L
    withComponents(chain(n).connectedComponents.setUseLabelsAsComponents(true)) { components =>
      checkAnswer(components, (0L until n).map(Row(_, 0L)))
    }
  }

  // API.

  test("setAlgorithm") {
    val cc = friends.connectedComponents
    assert(cc.getAlgorithm === ConnectedComponents.ALGO_RANDOMIZED_CONTRACTION)
    assert(cc.setAlgorithm("Randomized_Contraction").getAlgorithm === "randomized_contraction")
    Seq("graphx", "two_phase", "unknown", "", null).foreach { name =>
      val e = intercept[IllegalArgumentException](cc.setAlgorithm(name))
      assert(e.getMessage.contains("randomized_contraction"), e.getMessage)
    }
    assert(cc.getAlgorithm === "randomized_contraction")
  }

  test("setIsGraphPrepared is ignored by the randomized contraction") {
    withComponents(friends.connectedComponents.setIsGraphPrepared(true)) { components =>
      assertComponents(components, Set(Set("a", "b", "c", "d", "e", "f"), Set("g")))
    }
  }

  test("the defaults of the result settings come from the configurations") {
    withSQLConf(
      GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.RELIABLE.toString,
      GraphConf.STORAGE_LEVEL.key -> "MEMORY_ONLY") {
      val cc = friends.connectedComponents
      assert(!cc.getUseLocalCheckpoints)
      assert(cc.getIntermediateStorageLevel === StorageLevel.MEMORY_ONLY)
      assert(cc.getJobDescriptionPrefix === "ConnectedComponents")
      assert(!cc.getUseLabelsAsComponents)
      cc.setUseLocalCheckpoints(true)
        .setIntermediateStorageLevel(StorageLevel.DISK_ONLY)
        .setJobDescriptionPrefix("my run")
        .setUseLabelsAsComponents(true)
      assert(cc.getUseLocalCheckpoints)
      assert(cc.getIntermediateStorageLevel === StorageLevel.DISK_ONLY)
      assert(cc.getJobDescriptionPrefix === "my run")
      assert(cc.getUseLabelsAsComponents)
    }
    withSQLConf(GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.LOCAL.toString) {
      assert(friends.connectedComponents.getUseLocalCheckpoints)
    }
  }

  test("the checkpoint type and the storage level of the setters are used for the result") {
    val checkpointDir = new File(new Path(spark.sparkContext.getCheckpointDir.get).toUri)
    def numFiles: Int = Option(checkpointDir.list()).map(_.length).getOrElse(0)

    // The number of new persisted RDDs and of new checkpoint files that the result keeps.
    def resultStorage(cc: ConnectedComponents): (Int, Int) = assertNoPersistedDataLeak {
      val rddsBefore = spark.sparkContext.getPersistentRDDs.keySet.toSet
      val filesBefore = numFiles
      val components = cc.run()
      try {
        assert(components.count() === 7)
        (
          spark.sparkContext.getPersistentRDDs.keySet.count(!rddsBefore.contains(_)),
          numFiles - filesBefore)
      } finally {
        GraphCheckpointer.releaseResult(components)
      }
    }

    withSQLConf(GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.RELIABLE.toString) {
      assert(resultStorage(friends.connectedComponents.setUseLocalCheckpoints(true)) === ((1, 0)))
    }
    withSQLConf(GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.LOCAL.toString) {
      assert(
        resultStorage(friends.connectedComponents.setUseLocalCheckpoints(false)) === ((0, 1)))
      withComponents(
        friends.connectedComponents.setIntermediateStorageLevel(StorageLevel.DISK_ONLY)) {
        components =>
          val rdd = components.queryExecution.analyzed.asInstanceOf[LogicalRDD].rdd
          assert(rdd.getStorageLevel === StorageLevel.DISK_ONLY)
      }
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
      withComponents(chain(50L).connectedComponents)(_ => ())
    }
    val phases = descriptions.toSet
    assert(phases.contains("ConnectedComponents: preparing graph"))
    assert(phases.contains("ConnectedComponents: contraction 1"))
    assert(phases.contains("ConnectedComponents: contraction 2"))
    assert(phases.contains("ConnectedComponents: reverse step 1"))
    assert(phases.contains("ConnectedComponents: materializing final result"))
    assert(phases.forall(_.startsWith("ConnectedComponents: ")), phases)

    val custom = jobDescriptions {
      withComponents(chain(5L).connectedComponents.setJobDescriptionPrefix("my run"))(_ => ())
    }
    assert(custom.forall(_.startsWith("my run: ")), custom)
  }

  test("the job description of the caller is restored") {
    val sc = spark.sparkContext
    sc.setJobDescription("caller")
    try {
      withComponents(friends.connectedComponents)(_ => ())
      assert(sc.getLocalProperty(SparkContext.SPARK_JOB_DESCRIPTION) === "caller")
      assertNoPersistedDataLeak {
        intercept[Exception] {
          friends.connectedComponents.setWorkDir("/dev/null/not-a-dir").run()
        }
      }
      assert(sc.getLocalProperty(SparkContext.SPARK_JOB_DESCRIPTION) === "caller")
    } finally {
      sc.setJobDescription(null)
    }
  }

  // Storage.

  for (checkpointMode <- GraphConf.CheckpointMode.values.toSeq) {
    test(s"no leaks with $checkpointMode checkpoints") {
      val checkpointDir = new File(new Path(spark.sparkContext.getCheckpointDir.get).toUri)
      // The work directories and the files of reliable checkpoints.
      def entries: Set[String] = Option(checkpointDir.list()).toSet.flatten
      def workDirs: Set[String] = entries.filter(_.startsWith("connected-components-"))
      val entriesBefore = entries
      withSQLConf(GraphConf.CHECKPOINT_MODE.key -> checkpointMode.toString) {
        // Reads the result after all the intermediate data is released.
        withComponents(chain(20L).connectedComponents) { components =>
          assert(workDirs.isEmpty)
          assert(components.select(COMPONENT).distinct().count() === 1L)
        }
        withComponents(friends.connectedComponents.setUseLabelsAsComponents(true)) { components =>
          assert(workDirs.isEmpty)
          assert(components.count() === 7L)
        }
        // Fails when the edges are stored, after the long IDs of the string IDs are stored.
        val failing = GraphFrame(
          friends.vertices,
          friends.edges.select(
            col(SRC),
            when(col(DST).isNotNull, raise_error(lit("boom"))).otherwise(col(DST)).as(DST)))
        assertNoPersistedDataLeak {
          val e = intercept[Exception](failing.connectedComponents.run())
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
    def failsWithoutCheckpointDir(cc: => ConnectedComponents): Unit = assertNoPersistedDataLeak {
      checkError(
        exception = intercept[SparkException](cc.run()),
        condition = "CHECKPOINT_DIRECTORY_NOT_SET",
        parameters = Map.empty)
    }

    withTempDir { workDir =>
      val path = workDir.getCanonicalPath
      withoutCheckpointDir {
        withSQLConf(GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.LOCAL.toString) {
          // Every run needs a working directory, also without edges.
          failsWithoutCheckpointDir(friends.connectedComponents)
          failsWithoutCheckpointDir(
            GraphFrame(friends.vertices, friends.edges.limit(0)).connectedComponents)
          withComponents(friends.connectedComponents.setWorkDir(path)) { components =>
            assert(components.count() === 7L)
          }
          // A reliable result needs the checkpoint directory.
          failsWithoutCheckpointDir(
            friends.connectedComponents.setWorkDir(path).setUseLocalCheckpoints(false))
        }
      }
      assert(workDir.list().isEmpty)
    }
  }

  test("setWorkDir takes precedence over spark.graph.workDir") {
    withTempDir { dir =>
      // A file cannot contain the run directory, so a run that uses it fails.
      val file = new File(dir, "file")
      assert(file.createNewFile())
      val (valid, invalid) = (dir.getCanonicalPath, file.getCanonicalPath)
      withSQLConf(GraphConf.WORK_DIR.key -> invalid) {
        withComponents(friends.connectedComponents.setWorkDir(valid)) { components =>
          assert(components.count() === 7L)
        }
        assert(dir.list().toSeq === Seq("file"))
      }
      withSQLConf(GraphConf.WORK_DIR.key -> valid) {
        assertNoPersistedDataLeak {
          intercept[Exception](friends.connectedComponents.setWorkDir(invalid).run())
        }
      }
    }
    intercept[IllegalArgumentException](friends.connectedComponents.setWorkDir(""))
  }

  test("getWorkDir falls back to spark.graph.workDir and the checkpoint directory") {
    assert(friends.connectedComponents.getWorkDir === spark.sparkContext.getCheckpointDir)
    withSQLConf(GraphConf.WORK_DIR.key -> "/conf") {
      assert(friends.connectedComponents.getWorkDir === Some("/conf"))
      assert(friends.connectedComponents.setWorkDir("/given").getWorkDir === Some("/given"))
    }
  }

  test("staticDataMode does not matter") {
    GraphConf.StaticDataMode.values.foreach { mode =>
      withSQLConf(GraphConf.STATIC_DATA_MODE.key -> mode.toString) {
        withComponents(friends.connectedComponents) { components =>
          assertComponents(components, Set(Set("a", "b", "c", "d", "e", "f"), Set("g")))
        }
      }
    }
  }
}
