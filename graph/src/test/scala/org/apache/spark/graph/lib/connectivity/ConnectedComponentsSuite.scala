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
import org.apache.logging.log4j.Level

import org.apache.spark.{SparkContext, SparkException}
import org.apache.spark.graph.{GraphFrame, GraphFrameTestBase}
import org.apache.spark.graph.GraphFrame.{DST, ID, SRC}
import org.apache.spark.graph.lib.connectivity.ConnectedComponents.{ALGO_RANDOMIZED_CONTRACTION, ALGO_TWO_PHASE}
import org.apache.spark.scheduler.{SparkListener, SparkListenerBlockUpdated, SparkListenerJobStart}
import org.apache.spark.sql.{AnalysisException, DataFrame, QueryTest, Row}
import org.apache.spark.sql.execution.{LogicalRDD, QueryExecution}
import org.apache.spark.sql.functions.{col, lit, raise_error, when}
import org.apache.spark.sql.graph.{GraphCheckpointer, GraphConf}
import org.apache.spark.sql.graph.GraphConf.StaticDataMode
import org.apache.spark.sql.types.{DataType, IntegerType, LongType, StringType}
import org.apache.spark.sql.util.QueryExecutionListener
import org.apache.spark.storage.StorageLevel

class ConnectedComponentsSuite extends QueryTest with GraphFrameTestBase {

  import ConnectedComponentsSuite._
  import testImplicits._

  private val COMPONENT = "component"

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

    /** Whether the runs write files into the working directory. */
    def usesWorkDir: Boolean = !staticDataMode.contains(StaticDataMode.MEMORY)

    def cc(g: GraphFrame): ConnectedComponents = g.connectedComponents.setAlgorithm(algorithm)
  }

  private val variants: Seq[Variant] = Seq(
    Variant(ALGO_RANDOMIZED_CONTRACTION, None),
    Variant(ALGO_TWO_PHASE, Some(StaticDataMode.DISK)),
    Variant(ALGO_TWO_PHASE, Some(StaticDataMode.MEMORY)))

  private def chain(n: Long): GraphFrame = GraphFrame(
    spark.range(n).toDF(ID),
    spark.range(n - 1L).select(col("id").as(SRC), (col("id") + 1L).as(DST)))

  // Vertex 0 linked to the vertices 1 to n.
  private def star(n: Long): GraphFrame = GraphFrame(
    spark.range(n + 1L).toDF(ID),
    spark.range(1L, n + 1L).select(lit(0L).as(SRC), col("id").as(DST)))

  // A binary tree: vertex i is linked to its children 2i + 1 and 2i + 2.
  private def tree(n: Long): GraphFrame = GraphFrame(
    spark.range(n).toDF(ID),
    spark
      .range(1L, n)
      .select(((col("id") - 1L) / 2L).cast(LongType).as(SRC), col("id").as(DST)))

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

  // Fails when the edges are stored, after the long IDs of the string IDs are stored.
  private lazy val failingFriends = GraphFrame(
    friends.vertices,
    friends.edges.select(
      col(SRC),
      when(col(DST).isNotNull, raise_error(lit("boom"))).otherwise(col(DST)).as(DST)))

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

  /** Checks that `run` fails because of `failingFriends`. */
  private def assertFailsWithBoom(run: => Any): Unit = {
    val e = intercept[Exception](run)
    assert(
      Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).exists { t =>
        Option(t.getMessage).exists(_.contains("boom"))
      },
      e)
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

  // Shared tests: every algorithm, in every storage mode that changes how it runs.

  for (variant <- variants) {

    def sharedTest(name: String)(body: => Unit): Unit =
      test(s"${variant.name}: $name")(withSQLConf(variant.conf: _*)(body))

    def cc(g: GraphFrame): ConnectedComponents = variant.cc(g)

    // Ported from GraphFrames.

    sharedTest("empty graph") {
      Seq(LongType, IntegerType, StringType).foreach { idType =>
        val empty = GraphFrame(
          spark.emptyDataFrame.select(lit(null).cast(idType).as(ID)).limit(0),
          spark.emptyDataFrame
            .select(lit(null).cast(idType).as(SRC), lit(null).cast(idType).as(DST))
            .limit(0))
        withComponents(cc(empty)) { components =>
          assert(components.isEmpty)
          checkColumnType(components.schema, ID, idType)
          checkColumnType(components.schema, COMPONENT, LongType)
        }
      }
    }

    sharedTest("single isolated vertex") {
      val vertices = Seq((0L, "a", "b")).toDF(ID, "vattr", "gender")
      val edges = Seq((0L, 0L, 1L)).toDF(SRC, DST, "test").filter("src > 10")
      // Without edges, the component is the vertex ID.
      withComponents(cc(GraphFrame(vertices, edges))) { components =>
        checkAnswer(components, Row(0L, 0L))
      }
    }

    sharedTest("two connected vertices") {
      val vertices = Seq((0L, "a0", "b0"), (1L, "a1", "b1")).toDF(ID, "A", "B")
      val edges = Seq((0L, 1L, "a01", "b01")).toDF(SRC, DST, "A", "B")
      withComponents(cc(GraphFrame(vertices, edges))) { components =>
        assertComponents(components, Set(Set(0L, 1L)))
      }
    }

    sharedTest("chain graph") {
      withComponents(cc(chain(5L))) { components =>
        assertComponents(components, Set((0L until 5L).toSet))
      }
    }

    sharedTest("star graph") {
      withComponents(cc(star(5L))) { components =>
        assertComponents(components, Set((0L to 5L).toSet))
      }
    }

    sharedTest("two blobs") {
      withComponents(cc(twoBlobs(5))) { components =>
        assertComponents(components, Set((0L until 10L).toSet))
      }
    }

    sharedTest("disconnected vertices") {
      val g = GraphFrame(spark.range(5L).toDF(ID), Seq.empty[(Long, Long)].toDF(SRC, DST))
      withComponents(cc(g)) { components =>
        assertComponents(components, (0L until 5L).map(Set[Any](_)).toSet)
      }
    }

    sharedTest("two components") {
      val g = GraphFrame(
        spark.range(6L).toDF(ID),
        Seq((0L, 1L), (1L, 2L), (2L, 0L), (3L, 4L), (4L, 5L), (5L, 3L)).toDF(SRC, DST))
      withComponents(cc(g)) { components =>
        assertComponents(components, Set(Set(0L, 1L, 2L), Set(3L, 4L, 5L)))
      }
    }

    sharedTest("two components and two dangling vertices") {
      val g = GraphFrame(
        spark.range(8L).toDF(ID),
        Seq((0L, 1L), (1L, 2L), (2L, 0L), (3L, 4L), (4L, 5L), (5L, 3L)).toDF(SRC, DST))
      withComponents(cc(g)) { components =>
        assertComponents(components, Set(Set(0L, 1L, 2L), Set(3L, 4L, 5L), Set(6L), Set(7L)))
      }
    }

    sharedTest("one component, differing edge directions") {
      // 0 -> 4 -> 3 <- 2 -> 1
      val g = GraphFrame(
        spark.range(5L).toDF(ID),
        Seq((0L, 4L), (4L, 3L), (2L, 3L), (2L, 1L)).toDF(SRC, DST))
      withComponents(cc(g)) { components =>
        assertComponents(components, Set((0L until 5L).toSet))
      }
    }

    sharedTest("non trivial graph, graphframes#873") {
      val edges =
        Seq((1L, 2L), (2L, 3L), (3L, 4L), (4L, 5L), (5L, 1L), (6L, 7L), (7L, 8L), (8L, 6L))
          .toDF(SRC, DST)
      val vertices = edges.select(col(SRC).as(ID)).union(edges.select(col(DST))).distinct()
      withComponents(cc(GraphFrame(vertices, edges))) { components =>
        assertComponents(components, Set((1L to 5L).toSet, (6L to 8L).toSet))
      }
    }

    sharedTest("really large long IDs") {
      // Two chains, with the IDs near Long.MinValue and near Long.MaxValue.
      val g = GraphFrame(
        chain(10L).vertices
          .select((col(ID) + Long.MinValue).as(ID))
          .union(chain(10L).vertices.select((lit(Long.MaxValue) - col(ID)).as(ID))),
        chain(10L).edges
          .select((col(SRC) + Long.MinValue).as(SRC), (col(DST) + Long.MinValue).as(DST))
          .union(
            chain(10L).edges.select(
              (lit(Long.MaxValue) - col(SRC)).as(SRC),
              (lit(Long.MaxValue) - col(DST)).as(DST))))
      withComponents(cc(g).setUseLabelsAsComponents(true)) { components =>
        checkAnswer(
          components,
          (0L until 10L).map(i => Row(i + Long.MinValue, Long.MinValue)) ++
            (0L until 10L).map(i => Row(Long.MaxValue - i, Long.MaxValue - 9L)))
      }
    }

    sharedTest("string IDs: the components are LONG labels") {
      withComponents(cc(friends)) { components =>
        checkColumnType(components.schema, ID, StringType)
        checkColumnType(components.schema, COMPONENT, LongType)
        assertComponents(components, Set(Set("a", "b", "c", "d", "e", "f"), Set("g")))
      }
    }

    sharedTest("useLabelsAsComponents with string IDs") {
      withComponents(cc(friends).setUseLabelsAsComponents(true)) { components =>
        checkColumnType(components.schema, COMPONENT, StringType)
        checkAnswer(
          components,
          Seq("a", "b", "c", "d", "e", "f").map(Row(_, "a")) :+ Row("g", "g"))
      }
      val g =
        GraphFrame(Seq("a", "b", "c", "d").toDF(ID), Seq(("a", "b"), ("b", "c")).toDF(SRC, DST))
      withComponents(cc(g).setUseLabelsAsComponents(true)) { components =>
        checkAnswer(components, Seq(Row("a", "a"), Row("b", "a"), Row("c", "a"), Row("d", "d")))
      }
    }

    sharedTest("useLabelsAsComponents with long and int IDs") {
      val g = GraphFrame(Seq(1L, 2L, 3L, 4L).toDF(ID), Seq((1L, 2L), (2L, 3L)).toDF(SRC, DST))
      withComponents(cc(g).setUseLabelsAsComponents(true)) { components =>
        checkAnswer(components, Seq(Row(1L, 1L), Row(2L, 1L), Row(3L, 1L), Row(4L, 4L)))
      }
      val ints = GraphFrame(Seq(4, 2, 3, 1).toDF(ID), Seq((3, 2), (2, 4)).toDF(SRC, DST))
      withComponents(cc(ints).setUseLabelsAsComponents(true)) { components =>
        checkColumnType(components.schema, COMPONENT, IntegerType)
        checkAnswer(components, Seq(Row(1, 1), Row(2, 2), Row(3, 2), Row(4, 2)))
      }
    }

    // New tests.

    sharedTest("LDBC Graphalytics WCC test graphs") {
      Seq(LDBC_WCC_DIRECTED, LDBC_WCC_UNDIRECTED).foreach { dataset =>
        // Every supported kind of vertex ID: the minimal vertex ID is the same for these IDs.
        Seq[(DataType, Long => Any)](
          (LongType, identity),
          (IntegerType, _.toInt),
          (StringType, _.toString)).foreach { case (idType, toId) =>
          val g = GraphFrame(
            dataset.vertices.toDF(ID).select(col(ID).cast(idType).as(ID)),
            dataset.edges
              .toDF(SRC, DST)
              .select(col(SRC).cast(idType).as(SRC), col(DST).cast(idType).as(DST)))
          withComponents(cc(g).setUseLabelsAsComponents(true)) { components =>
            checkColumnType(components.schema, COMPONENT, idType)
            checkAnswer(
              components,
              dataset.components.map { case (v, c) => Row(toId(v), toId(c)) })
          }
        }
      }
    }

    sharedTest("the vertex and edge columns are not in the result") {
      withComponents(cc(twoBlobs(3))) { components =>
        assert(components.columns.toSeq === Seq(ID, COMPONENT))
      }
    }

    sharedTest("the same graph gives the same components") {
      def labels: Array[Row] = {
        var rows = Array.empty[Row]
        withComponents(cc(friends))(c => rows = c.orderBy(ID).collect())
        rows
      }
      assert(labels === labels)
    }

    sharedTest("parallel edges, self-loops and edges in both directions") {
      val g = GraphFrame(
        spark.range(6L).toDF(ID),
        Seq((0L, 1L), (0L, 1L), (1L, 0L), (1L, 1L), (2L, 3L), (3L, 2L), (4L, 4L))
          .toDF(SRC, DST))
      withComponents(cc(g)) { components =>
        assertComponents(components, Set(Set(0L, 1L), Set(2L, 3L), Set(4L), Set(5L)))
      }
    }

    sharedTest("edges to missing vertices: linked with integral IDs, dropped with other IDs") {
      // An invalid graph: "x" is not a vertex. The behavior is documented, not a contract.
      val strings =
        GraphFrame(Seq("a", "b", "c").toDF(ID), Seq(("a", "x"), ("x", "b")).toDF(SRC, DST))
      withComponents(cc(strings)) { components =>
        assertComponents(components, Set(Set("a"), Set("b"), Set("c")))
      }
      val longs = GraphFrame(Seq(1L, 2L, 3L).toDF(ID), Seq((1L, 9L), (9L, 2L)).toDF(SRC, DST))
      withComponents(cc(longs)) { components =>
        assertComponents(components, Set(Set(1L, 2L), Set(3L)))
      }
    }

    sharedTest("both directions of the edges give the same component IDs") {
      val random = new Random(23L)
      val links = Seq.fill(1500)((random.nextInt(1000).toLong, random.nextInt(1000).toLong))
      val vertices = (0L until 1000L).toDF(ID)
      def componentIds(edges: Seq[(Long, Long)]): Set[Row] = {
        var rows = Set.empty[Row]
        withComponents(cc(GraphFrame(vertices, edges.toDF(SRC, DST)))) { components =>
          rows = components.collect().toSet
        }
        rows
      }
      assert(componentIds(links) === componentIds(links ++ links.map(_.swap)))
    }

    sharedTest("random graphs give the components of union-find") {
      val random = new Random(17L)
      Seq((500, 300), (500, 450), (2000, 2500)).foreach { case (numVertices, numEdges) =>
        val links =
          Seq.fill(numEdges)((random.nextInt(numVertices), random.nextInt(numVertices)))
        val parent = Array.tabulate(numVertices)(identity)
        def find(v: Int): Int =
          if (parent(v) == v) v else { parent(v) = find(parent(v)); parent(v) }
        links.foreach { case (u, v) => parent(find(u)) = find(v) }
        val expected = (0 until numVertices).groupBy(find).values.map(_.toSet).toSet

        val longIds = GraphFrame(
          (0 until numVertices).map(_.toLong).toDF(ID),
          links.map { case (u, v) => (u.toLong, v.toLong) }.toDF(SRC, DST))
        withComponents(cc(longIds)) { components =>
          assert(groups(components) === expected.map(_.map(_.toLong: Any)))
        }
        val stringIds = GraphFrame(
          (0 until numVertices).map(v => s"v$v").toDF(ID),
          links.map { case (u, v) => (s"v$u", s"v$v") }.toDF(SRC, DST))
        withComponents(cc(stringIds)) { components =>
          assert(groups(components) === expected.map(_.map(v => s"v$v": Any)))
        }
      }
    }

    sharedTest("long chains and trees need several iterations") {
      val n = 300L
      withComponents(cc(chain(n)).setUseLabelsAsComponents(true)) { components =>
        checkAnswer(components, (0L until n).map(Row(_, 0L)))
      }
      withComponents(cc(tree(n)).setUseLabelsAsComponents(true)) { components =>
        checkAnswer(components, (0L until n).map(Row(_, 0L)))
      }
    }

    sharedTest(
      "the checkpoint type and the storage level of the setters are used for the result") {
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
        assert(resultStorage(cc(friends).setUseLocalCheckpoints(true)) === ((1, 0)))
      }
      withSQLConf(GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.LOCAL.toString) {
        assert(resultStorage(cc(friends).setUseLocalCheckpoints(false)) === ((0, 1)))
        withComponents(cc(friends).setIntermediateStorageLevel(StorageLevel.DISK_ONLY)) {
          components =>
            val rdd = components.queryExecution.analyzed.asInstanceOf[LogicalRDD].rdd
            assert(rdd.getStorageLevel === StorageLevel.DISK_ONLY)
        }
      }
    }

    sharedTest("the job description of the caller is restored") {
      val sc = spark.sparkContext
      sc.setJobDescription("caller")
      try {
        withComponents(cc(friends))(_ => ())
        assert(sc.getLocalProperty(SparkContext.SPARK_JOB_DESCRIPTION) === "caller")
        assertNoPersistedDataLeak(assertFailsWithBoom(cc(failingFriends).run()))
        assert(sc.getLocalProperty(SparkContext.SPARK_JOB_DESCRIPTION) === "caller")
      } finally {
        sc.setJobDescription(null)
      }
    }

    for (checkpointMode <- GraphConf.CheckpointMode.values.toSeq) {
      sharedTest(s"no leaks with $checkpointMode checkpoints") {
        val checkpointDir = new File(new Path(spark.sparkContext.getCheckpointDir.get).toUri)
        // The work directories and the files of reliable checkpoints.
        def entries: Set[String] = Option(checkpointDir.list()).toSet.flatten
        def workDirs: Set[String] = entries.filter(_.startsWith("connected-components-"))
        val entriesBefore = entries
        withSQLConf(GraphConf.CHECKPOINT_MODE.key -> checkpointMode.toString) {
          // Reads the result after all the intermediate data is released. Several lineage cuts
          // in the MEMORY mode of two_phase.
          withComponents(cc(chain(100L)).setCheckpointInterval(1)) { components =>
            assert(workDirs.isEmpty)
            assert(components.select(COMPONENT).distinct().count() === 1L)
          }
          withComponents(cc(friends).setUseLabelsAsComponents(true)) { components =>
            assert(workDirs.isEmpty)
            assert(components.count() === 7L)
          }
          assertNoPersistedDataLeak(assertFailsWithBoom(cc(failingFriends).run()))
        }
        assert(entries === entriesBefore)
      }
    }

    if (variant.usesWorkDir) {
      sharedTest("setWorkDir takes precedence over spark.graph.workDir") {
        withTempDir { dir =>
          // A file cannot contain the run directory, so a run that uses it fails.
          val file = new File(dir, "file")
          assert(file.createNewFile())
          val (valid, invalid) = (dir.getCanonicalPath, file.getCanonicalPath)
          withSQLConf(GraphConf.WORK_DIR.key -> invalid) {
            withComponents(cc(friends).setWorkDir(valid)) { components =>
              assert(components.count() === 7L)
            }
            assert(dir.list().toSeq === Seq("file"))
          }
          withSQLConf(GraphConf.WORK_DIR.key -> valid) {
            assertNoPersistedDataLeak {
              intercept[Exception](cc(friends).setWorkDir(invalid).run())
            }
          }
        }
      }
    }
  }

  // Randomized contraction.

  private def contraction(g: GraphFrame): ConnectedComponents =
    g.connectedComponents.setAlgorithm(ALGO_RANDOMIZED_CONTRACTION)

  test("randomized_contraction: an isolated vertex never gets the label of another component") {
    // The label of the component of the chain.
    var label = 0L
    withComponents(contraction(chain(5L))) { components =>
      label = components.select(COMPONENT).distinct().as[Long].collect().toSeq match {
        case Seq(l) => l
        case other => fail(s"Expected one component, got $other")
      }
    }
    // An isolated vertex does not change the contraction, so the chain keeps its label. Without
    // the permutation of the isolated vertices, the vertex would join the chain.
    val g = GraphFrame(chain(5L).vertices.union(Seq(label).toDF(ID)), chain(5L).edges)
    withComponents(contraction(g)) { components =>
      assertComponents(components, Set((0L until 5L).toSet, Set(label)))
    }
  }

  test("randomized_contraction: contracted edges are stored once per unordered pair") {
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

  test("randomized_contraction: setIsGraphPrepared is ignored") {
    withComponents(contraction(friends).setIsGraphPrepared(true)) { components =>
      assertComponents(components, Set(Set("a", "b", "c", "d", "e", "f"), Set("g")))
    }
  }

  test("randomized_contraction: job descriptions") {
    val descriptions = jobDescriptions {
      withComponents(contraction(chain(50L)))(_ => ())
    }
    val phases = descriptions.toSet
    assert(phases.contains("ConnectedComponents: preparing graph"))
    assert(phases.contains("ConnectedComponents: contraction 1"))
    assert(phases.contains("ConnectedComponents: contraction 2"))
    assert(phases.contains("ConnectedComponents: reverse step 1"))
    assert(phases.contains("ConnectedComponents: materializing final result"))
    assert(phases.forall(_.startsWith("ConnectedComponents: ")), phases)
  }

  test("randomized_contraction: the directories that a run needs") {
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
          // Every run needs a working directory, also without edges and in the MEMORY mode.
          failsWithoutCheckpointDir(contraction(friends))
          failsWithoutCheckpointDir(
            contraction(GraphFrame(friends.vertices, friends.edges.limit(0))))
          withSQLConf(GraphConf.STATIC_DATA_MODE.key -> StaticDataMode.MEMORY.toString) {
            failsWithoutCheckpointDir(contraction(friends))
          }
          withComponents(contraction(friends).setWorkDir(path)) { components =>
            assert(components.count() === 7L)
          }
          // A reliable result needs the checkpoint directory.
          failsWithoutCheckpointDir(
            contraction(friends).setWorkDir(path).setUseLocalCheckpoints(false))
        }
      }
      assert(workDir.list().isEmpty)
    }
  }

  test("randomized_contraction: staticDataMode does not matter") {
    StaticDataMode.values.foreach { mode =>
      withSQLConf(GraphConf.STATIC_DATA_MODE.key -> mode.toString) {
        withComponents(contraction(friends)) { components =>
          assertComponents(components, Set(Set("a", "b", "c", "d", "e", "f"), Set("g")))
        }
      }
    }
  }

  // Two-phase.

  private def twoPhase(g: GraphFrame): ConnectedComponents =
    g.connectedComponents.setAlgorithm(ALGO_TWO_PHASE)

  test("two_phase: minimal neighbors") {
    val edges = Seq((1L, 2L), (1L, 3L), (2L, 4L), (5L, 6L)).toDF(SRC, DST)
    checkAnswer(
      TwoPhase.minNeighbors(edges),
      Seq(
        Row(1L, 1L, 2L),
        Row(2L, 1L, 2L),
        Row(3L, 1L, 1L),
        Row(4L, 2L, 1L),
        Row(5L, 5L, 1L),
        Row(6L, 5L, 1L)))
  }

  test("two_phase: star steps") {
    // A chain 1 - 2 - 3 - 4.
    val edges = Seq((1L, 2L), (2L, 3L), (3L, 4L)).toDF(SRC, DST)
    val next = TwoPhase.starSteps(edges, TwoPhase.minNeighbors(edges))
    // Large star: (2, 1), (3, 1), (4, 2). Small star: 2 and 3 link to 1, 4 links to 2.
    checkAnswer(next, Seq(Row(1L, 2L), Row(1L, 3L), Row(2L, 4L)))
    // A star forest does not change.
    val stars = Seq((1L, 2L), (1L, 3L), (5L, 6L)).toDF(SRC, DST)
    checkAnswer(TwoPhase.starSteps(stars, TwoPhase.minNeighbors(stars)), stars.collect().toSeq)
    // A star around the largest vertex 4: every large-star row has SRC 4, and the one to the
    // minimum 0 becomes the edge from 0 to 4.
    val reversed = Seq((0L, 4L), (1L, 4L), (2L, 4L), (3L, 4L)).toDF(SRC, DST)
    checkAnswer(
      TwoPhase.starSteps(reversed, TwoPhase.minNeighbors(reversed)),
      Seq(Row(0L, 1L), Row(0L, 2L), Row(0L, 3L), Row(0L, 4L)))
  }

  test("two_phase: the leaves are pruned once and get the component of their neighbor") {
    // Two long chains with three leaves on every vertex: the leaves are pruned before the first
    // iteration, and the chains need several iterations after that.
    val n = 40L
    val leavesPerVertex = 3L
    val chains = spark
      .range(2L * n)
      .filter(col("id") % n =!= n - 1L)
      .select(col("id").as(SRC), (col("id") + 1L).as(DST))
    val leaves = spark
      .range(2L * n * leavesPerVertex)
      .select((col("id") / leavesPerVertex).cast(LongType).as(SRC), (col("id") + 1000L).as(DST))
    val g = GraphFrame(
      spark.range(2L * n).union(spark.range(1000L, 1000L + 2L * n * leavesPerVertex)).toDF(ID),
      chains.union(leaves))
    StaticDataMode.values.foreach { mode =>
      withSQLConf(GraphConf.STATIC_DATA_MODE.key -> mode.toString) {
        val descriptions = jobDescriptions {
          withComponents(twoPhase(g)) { components =>
            val expected = (0L until 2L * n).map(v => Row(v, v / n * n)) ++
              (0L until 2L * n * leavesPerVertex).map { i =>
                Row(i + 1000L, i / leavesPerVertex / n * n)
              }
            checkAnswer(components, expected)
          }
        }
        val pruning = descriptions.filter(_.contains("pruning leaves")).toSet
        assert(pruning === Set("ConnectedComponents: pruning leaves after iteration 0"))
        assert(descriptions.contains("ConnectedComponents: iteration 2"), descriptions)
      }
    }
  }

  test("two_phase: the iterations stop as soon as the edges are star forests") {
    // A star forest from the start: no iteration at all.
    val stars = jobDescriptions(withComponents(twoPhase(star(10L)))(_ => ()))
    assert(!stars.exists(_.contains("iteration")), stars)
    // 1 - 2 - 3: one iteration links 3 to 1 and gives a star.
    val path = GraphFrame(Seq(1L, 2L, 3L).toDF(ID), Seq((1L, 2L), (2L, 3L)).toDF(SRC, DST))
    val descriptions = jobDescriptions(withComponents(twoPhase(path))(_ => ()))
    assert(descriptions.contains("ConnectedComponents: iteration 1"), descriptions)
    assert(!descriptions.contains("ConnectedComponents: iteration 2"), descriptions)
  }

  test("two_phase: a prepared graph skips the preparation") {
    // Ordered edges with a duplicate, allowed in a prepared graph. With the duplicate, vertex 2
    // has two edges, so one iteration runs; the preparation removes the duplicate and leaves a
    // star, which needs no iteration.
    val g = GraphFrame(Seq(1, 2, 3).toDF(ID), Seq((1, 2), (1, 2), (1, 3)).toDF(SRC, DST))
    StaticDataMode.values.foreach { mode =>
      withSQLConf(GraphConf.STATIC_DATA_MODE.key -> mode.toString) {
        val prepared = jobDescriptions {
          withComponents(twoPhase(g).setIsGraphPrepared(true)) { components =>
            checkAnswer(components, Seq(Row(1, 1L), Row(2, 1L), Row(3, 1L)))
          }
        }
        assert(prepared.contains("ConnectedComponents: iteration 1"), prepared)
        val notPrepared = jobDescriptions {
          withComponents(twoPhase(g)) { components =>
            checkAnswer(components, Seq(Row(1, 1L), Row(2, 1L), Row(3, 1L)))
          }
        }
        assert(!notPrepared.exists(_.contains("iteration")), notPrepared)
      }
    }
  }

  test("two_phase: a prepared graph must have integral vertex IDs") {
    assertNoPersistedDataLeak {
      checkError(
        exception =
          intercept[AnalysisException](twoPhase(friends).setIsGraphPrepared(true).run()),
        condition = "GRAPH_UNSUPPORTED_ID_TYPE",
        parameters = Map(
          "dataFrameKind" -> "vertices",
          "columnName" -> "`id`",
          "columnType" -> "\"STRING\"",
          "supportedTypes" -> "\"TINYINT\", \"SMALLINT\", \"INT\", \"BIGINT\""))
    }
  }

  test("two_phase: job descriptions") {
    val descriptions = jobDescriptions {
      withComponents(twoPhase(chain(50L)))(_ => ())
    }
    val phases = descriptions.toSet
    assert(phases.contains("ConnectedComponents: preparing graph"))
    assert(phases.contains("ConnectedComponents: iteration 1"))
    assert(phases.contains("ConnectedComponents: iteration 2"))
    assert(phases.contains("ConnectedComponents: materializing final result"))
    assert(phases.forall(_.startsWith("ConnectedComponents: ")), phases)
  }

  test("two_phase: the MEMORY mode with local checkpoints needs no directory") {
    withoutCheckpointDir {
      withSQLConf(
        GraphConf.STATIC_DATA_MODE.key -> StaticDataMode.MEMORY.toString,
        GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.LOCAL.toString) {
        withComponents(twoPhase(friends)) { components =>
          assertComponents(components, Set(Set("a", "b", "c", "d", "e", "f"), Set("g")))
        }
        withComponents(twoPhase(chain(100L)).setCheckpointInterval(1)) { components =>
          assert(components.select(COMPONENT).distinct().count() === 1L)
        }
        // Reliable checkpoints and the DISK mode need a directory.
        assertNoPersistedDataLeak {
          checkError(
            exception = intercept[SparkException](
              twoPhase(chain(100L)).setUseLocalCheckpoints(false).run()),
            condition = "CHECKPOINT_DIRECTORY_NOT_SET",
            parameters = Map.empty)
        }
      }
      withSQLConf(GraphConf.STATIC_DATA_MODE.key -> StaticDataMode.DISK.toString) {
        assertNoPersistedDataLeak {
          checkError(
            exception = intercept[SparkException](twoPhase(friends).run()),
            condition = "CHECKPOINT_DIRECTORY_NOT_SET",
            parameters = Map.empty)
        }
      }
    }
  }

  // The number of iterations, of local checkpoints and of reliable checkpoints of a run.
  private def iterationsAndCheckpoints(cc: => ConnectedComponents): (Int, Int, Int) = {
    val actions = mutable.ArrayBuffer.empty[String]
    val listener = new QueryExecutionListener {
      override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit =
        actions.synchronized(actions += funcName)
      override def onFailure(funcName: String, qe: QueryExecution, e: Exception): Unit = ()
    }
    spark.listenerManager.register(listener)
    val descriptions =
      try {
        jobDescriptions(withComponents(cc)(_ => ()))
      } finally {
        spark.listenerManager.unregister(listener)
      }
    // AQE runs several jobs with the same description in every iteration.
    val iterations = descriptions.filter(_.contains(": iteration ")).distinct.length
    actions.synchronized {
      (iterations, actions.count(_ == "localCheckpoint"), actions.count(_ == "checkpoint"))
    }
  }

  test("two_phase: the lineage is cut every checkpoint interval in the MEMORY mode") {
    withSQLConf(
      GraphConf.STATIC_DATA_MODE.key -> StaticDataMode.MEMORY.toString,
      GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.LOCAL.toString) {
      // The chain needs 3 iterations: without cuts, the plans grow exponentially with the number
      // of iterations.
      def run(interval: Int): (Int, Int, Int) =
        iterationsAndCheckpoints(twoPhase(chain(12L)).setCheckpointInterval(interval))
      // Without lineage cuts, only the pruned leaves and the result are checkpoints: leaves
      // stored with a persist would fail this.
      assert(run(0) === ((3, 2, 0)))
      assert(run(1) === ((3, 2 + 3, 0)))
      assert(run(2) === ((3, 2 + 1, 0)))
    }
  }

  test("two_phase: setUseLocalCheckpoints sets the type of the checkpoints in the MEMORY mode") {
    withSQLConf(GraphConf.STATIC_DATA_MODE.key -> StaticDataMode.MEMORY.toString) {
      // 3 lineage cuts, the pruned leaves and the result.
      def run(useLocalCheckpoints: Boolean): (Int, Int, Int) = iterationsAndCheckpoints {
        twoPhase(chain(12L)).setCheckpointInterval(1).setUseLocalCheckpoints(useLocalCheckpoints)
      }
      withSQLConf(GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.LOCAL.toString) {
        assert(run(useLocalCheckpoints = false) === ((3, 0, 5)))
      }
      withSQLConf(GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.RELIABLE.toString) {
        assert(run(useLocalCheckpoints = true) === ((3, 5, 0)))
      }
    }
  }

  test("two_phase: setIntermediateStorageLevel sets the storage level of all the stored data") {
    // The storage levels of all the RDD blocks stored during the runs: the persisted edges,
    // minimal neighbors and long IDs, the lineage cuts, the leaves and the result.
    val levels = mutable.ArrayBuffer.empty[StorageLevel]
    val listener = new SparkListener {
      override def onBlockUpdated(event: SparkListenerBlockUpdated): Unit = {
        val info = event.blockUpdatedInfo
        if (info.blockId.isRDD && info.storageLevel.isValid) {
          levels.synchronized(levels += info.storageLevel)
        }
      }
    }
    withSQLConf(
      GraphConf.STATIC_DATA_MODE.key -> StaticDataMode.MEMORY.toString,
      GraphConf.STORAGE_LEVEL.key -> "MEMORY_AND_DISK",
      GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.LOCAL.toString) {
      spark.sparkContext.addSparkListener(listener)
      try {
        // Integral IDs with lineage cuts and pruned leaves, and string IDs with long IDs.
        withComponents(
          twoPhase(chain(12L))
            .setCheckpointInterval(2)
            .setIntermediateStorageLevel(StorageLevel.DISK_ONLY))(_ => ())
        val stringIds = twoPhase(friends).setIntermediateStorageLevel(StorageLevel.DISK_ONLY)
        withComponents(stringIds)(_ => ())
        spark.sparkContext.listenerBus.waitUntilEmpty()
      } finally {
        spark.sparkContext.removeSparkListener(listener)
      }
    }
    val stored = levels.synchronized(levels.toSeq)
    assert(stored.nonEmpty)
    assert(!stored.exists(_.useMemory), stored.distinct)
  }

  test("two_phase: a long lineage in the MEMORY mode logs a warning") {
    def warnings(mode: StaticDataMode.Value, interval: Int): Int = {
      val appender = new LogAppender("two_phase lineage")
      withLogAppender(appender, level = Some(Level.WARN)) {
        withSQLConf(GraphConf.STATIC_DATA_MODE.key -> mode.toString) {
          withComponents(twoPhase(chain(5L)).setCheckpointInterval(interval))(_ => ())
        }
      }
      // The advice must fit a non-positive interval too: a smaller one keeps the cuts disabled.
      appender.loggingEvents.count { event =>
        val message = event.getMessage.getFormattedMessage
        message.contains("lineage cut") && message.contains("Set a positive interval of at most")
      }
    }
    assert(warnings(StaticDataMode.MEMORY, 4) === 0)
    assert(warnings(StaticDataMode.MEMORY, 5) === 1)
    assert(warnings(StaticDataMode.MEMORY, 0) === 1)
    assert(warnings(StaticDataMode.DISK, 0) === 0)
  }

  // API.

  test("setAlgorithm") {
    val cc = friends.connectedComponents
    assert(cc.getAlgorithm === ALGO_RANDOMIZED_CONTRACTION)
    assert(cc.setAlgorithm("Two_Phase").getAlgorithm === ALGO_TWO_PHASE)
    assert(cc.setAlgorithm("Randomized_Contraction").getAlgorithm === "randomized_contraction")
    Seq("graphx", "unknown", "", null).foreach { name =>
      val e = intercept[IllegalArgumentException](cc.setAlgorithm(name))
      assert(e.getMessage.contains("randomized_contraction, two_phase"), e.getMessage)
    }
    assert(cc.getAlgorithm === "randomized_contraction")
  }

  test("the defaults of the settings come from the configurations") {
    withSQLConf(
      GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.RELIABLE.toString,
      GraphConf.STORAGE_LEVEL.key -> "MEMORY_ONLY",
      GraphConf.CHECKPOINT_INTERVAL.key -> "2") {
      val cc = friends.connectedComponents
      assert(!cc.getUseLocalCheckpoints)
      assert(cc.getIntermediateStorageLevel === StorageLevel.MEMORY_ONLY)
      assert(cc.getJobDescriptionPrefix === "ConnectedComponents")
      assert(!cc.getUseLabelsAsComponents)
      assert(cc.getCheckpointInterval === 2)
      cc.setUseLocalCheckpoints(true)
        .setIntermediateStorageLevel(StorageLevel.DISK_ONLY)
        .setJobDescriptionPrefix("my run")
        .setUseLabelsAsComponents(true)
        .setCheckpointInterval(5)
      assert(cc.getUseLocalCheckpoints)
      assert(cc.getIntermediateStorageLevel === StorageLevel.DISK_ONLY)
      assert(cc.getJobDescriptionPrefix === "my run")
      assert(cc.getUseLabelsAsComponents)
      assert(cc.getCheckpointInterval === 5)
    }
    withSQLConf(GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.LOCAL.toString) {
      assert(friends.connectedComponents.getUseLocalCheckpoints)
    }
  }

  test("a custom job description prefix") {
    variants.map(_.algorithm).distinct.foreach { algorithm =>
      val custom = jobDescriptions {
        withComponents(
          chain(5L).connectedComponents
            .setAlgorithm(algorithm)
            .setJobDescriptionPrefix("my run"))(_ => ())
      }
      assert(custom.forall(_.startsWith("my run: ")), custom)
    }
  }

  test("getWorkDir falls back to spark.graph.workDir and the checkpoint directory") {
    assert(friends.connectedComponents.getWorkDir === spark.sparkContext.getCheckpointDir)
    withSQLConf(GraphConf.WORK_DIR.key -> "/conf") {
      assert(friends.connectedComponents.getWorkDir === Some("/conf"))
      assert(friends.connectedComponents.setWorkDir("/given").getWorkDir === Some("/given"))
    }
    intercept[IllegalArgumentException](friends.connectedComponents.setWorkDir(""))
  }
}

object ConnectedComponentsSuite {

  /**
   * A test graph of LDBC Graphalytics with the expected result of its WCC algorithm: the minimal
   * vertex ID of every component.
   */
  private case class LdbcDataset(
      vertices: Seq[Long],
      edges: Seq[(Long, Long)],
      components: Seq[(Long, Long)])

  // The "test-wcc-directed" and "test-wcc-undirected" graphs of LDBC Graphalytics, distributed
  // under the Apache License 2.0 at https://datasets.ldbcouncil.org/graphalytics/ (see NOTICE):
  // the vertex file (.v), the edge file (.e) and the expected output (-WCC).

  private val LDBC_WCC_DIRECTED = LdbcDataset(
    vertices = Seq(1L, 2L, 3L, 4L, 6L, 7L, 8L, 9L),
    edges = Seq(
      (1L, 2L),
      (1L, 3L),
      (2L, 1L),
      (2L, 3L),
      (2L, 4L),
      (4L, 2L),
      (6L, 7L),
      (6L, 8L),
      (7L, 6L),
      (9L, 3L)),
    components =
      Seq((1L, 1L), (2L, 1L), (3L, 1L), (4L, 1L), (6L, 6L), (7L, 6L), (8L, 6L), (9L, 1L)))

  private val LDBC_WCC_UNDIRECTED = LdbcDataset(
    vertices = Seq(1L, 2L, 3L, 4L, 6L, 7L, 8L, 9L),
    edges = Seq((1L, 2L), (1L, 3L), (2L, 3L), (2L, 4L), (3L, 9L), (6L, 7L), (6L, 8L)),
    components =
      Seq((1L, 1L), (2L, 1L), (3L, 1L), (4L, 1L), (6L, 6L), (7L, 6L), (8L, 6L), (9L, 1L)))
}
