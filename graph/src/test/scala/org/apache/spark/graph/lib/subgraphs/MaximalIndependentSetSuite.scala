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

package org.apache.spark.graph.lib.subgraphs

import java.io.File

import scala.collection.mutable
import scala.util.Random

import org.apache.hadoop.fs.Path
import org.scalatest.concurrent.{Signaler, ThreadSignaler, TimeLimits}
import org.scalatest.time.SpanSugar._

import org.apache.spark.{SparkContext, SparkException}
import org.apache.spark.graph.{GraphFrame, GraphFrameTestBase}
import org.apache.spark.graph.GraphFrame.{DST, ID, SRC}
import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart}
import org.apache.spark.sql.{DataFrame, QueryTest, Row}
import org.apache.spark.sql.catalyst.expressions.XXH64
import org.apache.spark.sql.execution.{LogicalRDD, QueryExecution, SparkPlan}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.command.DataWritingCommandExec
import org.apache.spark.sql.execution.datasources.InsertIntoHadoopFsRelationCommand
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.functions.{col, lit, raise_error, when}
import org.apache.spark.sql.graph.{GraphCheckpointer, GraphConf}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{IntegerType, LongType, StringType}
import org.apache.spark.sql.util.QueryExecutionListener
import org.apache.spark.storage.StorageLevel
import org.apache.spark.unsafe.types.UTF8String

class MaximalIndependentSetSuite
    extends QueryTest
    with GraphFrameTestBase
    with AdaptiveSparkPlanHelper
    with TimeLimits {

  import testImplicits._

  // Interrupts a run that does not end, so that a regression fails instead of hanging.
  implicit val defaultSignaler: Signaler = ThreadSignaler

  private def chain(n: Long): GraphFrame = GraphFrame(
    spark.range(n).toDF(ID),
    spark.range(n - 1L).select(col("id").as(SRC), (col("id") + 1L).as(DST)))

  private def complete(n: Long): GraphFrame = GraphFrame(
    spark.range(n).toDF(ID),
    (for (i <- 0L until n; j <- i + 1L until n) yield (i, j)).toDF(SRC, DST))

  private def randomGraph(numVertices: Int, numEdges: Int, seed: Long): GraphFrame = {
    val random = new Random(seed)
    GraphFrame(
      (0L until numVertices.toLong).toDF(ID),
      Seq
        .fill(numEdges)((random.nextInt(numVertices).toLong, random.nextInt(numVertices).toLong))
        .toDF(SRC, DST))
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

  /**
   * Runs the algorithm with fixed shuffle partitions and AQE, checks that the result is
   * checkpointed, and releases it after `check`.
   */
  private def withMis(
      mis: => MaximalIndependentSet,
      numPartitions: Int = 4,
      adaptive: Boolean = true)(check: DataFrame => Unit): Unit = {
    withSQLConf(
      SQLConf.SHUFFLE_PARTITIONS.key -> numPartitions.toString,
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString) {
      assertNoPersistedDataLeak {
        val result = mis.run()
        try {
          assert(
            result.queryExecution.analyzed.isInstanceOf[LogicalRDD],
            s"The result is not checkpointed:\n${result.queryExecution.analyzed}")
          check(result)
        } finally {
          GraphCheckpointer.releaseResult(result)
        }
      }
    }
  }

  /** The IDs of the set. */
  private def members(
      mis: => MaximalIndependentSet,
      numPartitions: Int = 4,
      adaptive: Boolean = true): Set[Any] = {
    var ids = Set.empty[Any]
    withMis(mis, numPartitions, adaptive)(result => ids = result.collect().map(_.get(0)).toSet)
    ids
  }

  // The edges without self-loops, in both directions.
  private def links(graph: GraphFrame): DataFrame = {
    val edges = graph.edges.select(col(SRC), col(DST)).filter(col(SRC) =!= col(DST))
    edges.union(edges.select(col(DST), col(SRC)))
  }

  /** No edge links two vertices of `mis`. Self-loops are ignored. */
  private def isIndependent(graph: GraphFrame, mis: DataFrame): Boolean = {
    links(graph)
      .join(mis.select(col(ID).as("_src")), col(SRC) === col("_src"))
      .join(mis.select(col(ID).as("_dst")), col(DST) === col("_dst"))
      .isEmpty
  }

  /** Every vertex is in `mis` or linked to a vertex of `mis`. */
  private def isMaximal(graph: GraphFrame, mis: DataFrame): Boolean = {
    val dominated = links(graph)
      .join(mis, col(SRC) === col(ID))
      .select(col(DST).as(ID))
    graph.vertices
      .select(col(ID))
      .join(mis, Seq(ID), "left_anti")
      .join(dominated, Seq(ID), "left_anti")
      .isEmpty
  }

  private def assertMis(graph: GraphFrame, mis: DataFrame): Unit = {
    assert(mis.columns.toSeq === Seq(ID))
    checkColumnType(mis.schema, ID, graph.vertices.schema(ID).dataType)
    val ids = mis.collect().map(_.get(0))
    assert(ids.distinct.length === ids.length, "A vertex is in the set several times.")
    assert(mis.join(graph.vertices, Seq(ID), "left_anti").isEmpty, "A member is not a vertex.")
    assert(isIndependent(graph, mis), s"Not independent: ${ids.mkString(", ")}")
    assert(isMaximal(graph, mis), s"Not maximal: ${ids.mkString(", ")}")
  }

  // Ported from GraphFrames.

  test("isolated vertices are in the set") {
    val vertices = Seq((0L, "a"), (1L, "b"), (2L, "c"), (3L, "d")).toDF(ID, "name")
    val edges = Seq((0L, 1L, "edge1")).toDF(SRC, DST, "name")
    val graph = GraphFrame(vertices, edges)
    withMis(graph.maximalIndependentSet.setSeed(12345L)) { mis =>
      assertMis(graph, mis)
      val ids = mis.as[Long].collect().toSet
      assert(ids.size === 3, "One of the linked vertices and both isolated ones.")
      assert(ids.contains(2L) && ids.contains(3L))
    }
  }

  Seq(12345L, 23456L).foreach { seed =>
    test(s"correct set on the friends graph, seed $seed") {
      withMis(friends.maximalIndependentSet.setSeed(seed))(assertMis(friends, _))
    }
  }

  test("empty graph") {
    Seq(LongType, IntegerType, StringType).foreach { idType =>
      val empty = GraphFrame(
        spark.emptyDataFrame.select(lit(null).cast(idType).as(ID)).limit(0),
        spark.emptyDataFrame
          .select(lit(null).cast(idType).as(SRC), lit(null).cast(idType).as(DST))
          .limit(0))
      withMis(empty.maximalIndependentSet) { mis =>
        assert(mis.isEmpty)
        checkColumnType(mis.schema, ID, idType)
      }
    }
  }

  test("single vertex") {
    val graph = GraphFrame(
      Seq((0L, "vertex")).toDF(ID, "name"),
      Seq
        .empty[(Long, Long)]
        .toDF(SRC, DST))
    withMis(graph.maximalIndependentSet)(checkAnswer(_, Row(0L)))
  }

  test("vertices without edges") {
    val graph = GraphFrame(spark.range(5L).toDF(ID), Seq.empty[(Long, Long)].toDF(SRC, DST))
    withMis(graph.maximalIndependentSet)(checkAnswer(_, (0L until 5L).map(Row(_))))
  }

  test("complete graph") {
    val graph = complete(5L)
    withMis(graph.maximalIndependentSet.setSeed(12345L)) { mis =>
      assert(mis.count() === 1L)
      assertMis(graph, mis)
    }
  }

  // New tests.

  test("star: the center alone or all the leaves") {
    val graph = starGraph(10)
    Seq(1L, 2L, 3L, 4L, 5L).foreach { seed =>
      val ids = members(graph.maximalIndependentSet.setSeed(seed))
      assert(ids === Set(0L) || ids === (1L to 10L).toSet[Any], ids)
    }
  }

  test("parallel edges, self-loops and edges in both directions") {
    // 2 has only a self-loop, so it is a member like the isolated 3.
    val graph = GraphFrame(
      spark.range(4L).toDF(ID),
      Seq((0L, 1L), (0L, 1L), (1L, 0L), (1L, 1L), (2L, 2L)).toDF(SRC, DST))
    withMis(graph.maximalIndependentSet) { mis =>
      assertMis(graph, mis)
      val ids = mis.as[Long].collect().toSet
      assert(ids === Set(0L, 2L, 3L) || ids === Set(1L, 2L, 3L), ids)
    }
  }

  test("edges to missing vertices are ignored") {
    // An invalid graph: 9 is not a vertex. The behavior is documented, not a contract.
    val graph = GraphFrame(Seq(1L, 2L, 3L).toDF(ID), Seq((1L, 9L), (9L, 2L)).toDF(SRC, DST))
    withMis(graph.maximalIndependentSet)(checkAnswer(_, Seq(Row(1L), Row(2L), Row(3L))))
  }

  test("long chain") {
    val graph = chain(200L)
    withMis(graph.maximalIndependentSet)(assertMis(graph, _))
  }

  test("random graphs with long and string IDs") {
    Seq((300, 300, 1L), (300, 1500, 2L), (1000, 5000, 3L)).foreach {
      case (numVertices, numEdges, seed) =>
        val longIds = randomGraph(numVertices, numEdges, seed)
        withMis(longIds.maximalIndependentSet.setSeed(seed))(assertMis(longIds, _))
        val stringIds = GraphFrame(
          longIds.vertices.select(col(ID).cast(StringType).as(ID)),
          longIds.edges.select(
            col(SRC).cast(StringType).as(SRC),
            col(DST)
              .cast(StringType)
              .as(DST)))
        withMis(stringIds.maximalIndependentSet.setSeed(seed))(assertMis(stringIds, _))
    }
  }

  test("the same seed gives the same set, whatever the partitions and AQE are") {
    val graph = randomGraph(500, 2000, 7L)
    val expected = members(graph.maximalIndependentSet.setSeed(7L))
    for (numPartitions <- Seq(1, 3, 8); adaptive <- Seq(true, false)) {
      assert(
        members(graph.maximalIndependentSet.setSeed(7L), numPartitions, adaptive) === expected,
        s"numPartitions = $numPartitions, adaptive = $adaptive")
    }
    // The input partitioning does not matter either.
    val shuffled = GraphFrame(graph.vertices.repartition(7), graph.edges.repartition(5))
    assert(members(shuffled.maximalIndependentSet.setSeed(7L)) === expected)
  }

  test("the edge directions and duplicates do not change the set") {
    val graph = randomGraph(500, 2000, 11L)
    val expected = members(graph.maximalIndependentSet.setSeed(11L))
    val reversed = graph.edges.select(col(DST).as(SRC), col(SRC).as(DST))
    val noisy = GraphFrame(graph.vertices, graph.edges.union(reversed).union(reversed))
    assert(members(noisy.maximalIndependentSet.setSeed(11L)) === expected)
  }

  test("another seed gives another set") {
    val graph = randomGraph(500, 2000, 7L)
    val sets = Seq(1L, 2L, 3L).map(seed => members(graph.maximalIndependentSet.setSeed(seed)))
    assert(sets.distinct.length > 1)
  }

  // The hash of a STRING ID under the seed of xxhash64: equal hashes give equal priorities.
  private def stringHash(id: String, seed: Long): Long = {
    val bytes = UTF8String.fromString(id)
    XXH64.hashUnsafeBytes(bytes.getBaseObject, bytes.getBaseOffset, bytes.numBytes, seed)
  }

  // Two linked vertices with equal priorities in every round never left the set before the IDs
  // ordered equal hashes: neither had the lower priority, so the rounds did not end.
  private def assertOneOfTwo(a: String, b: String): Unit = {
    val graph = GraphFrame(Seq(a, b).toDF(ID), Seq((a, b)).toDF(SRC, DST))
    Seq(42L, 1L, 7L).foreach { seed =>
      failAfter(2.minutes) {
        withMis(graph.maximalIndependentSet.setSeed(seed)) { mis =>
          val ids = mis.as[String].collect().toSet
          assert(ids === Set(a) || ids === Set(b), s"seed $seed: $ids")
        }
      }
    }
  }

  test("STRING IDs whose hashes are equal for the seed of xxhash64") {
    // Spark hashes the ID under the fixed seed 42 before the round seed, so these IDs have equal
    // priorities in every round, whatever the seed of the algorithm is.
    val (a, b) = ("vertex-a00000001", "v0000372oK4V;O]J")
    assert(stringHash(a, 42L) === stringHash(b, 42L))
    assertOneOfTwo(a, b)
  }

  test("STRING IDs whose hashes are equal for every seed") {
    // Non-ASCII IDs of 16 UTF-8 bytes each, built so that the differences of their hashes cancel
    // whatever the seed is. Written as character codes: the sources are ASCII only.
    def chars(codes: Int*): String = codes.map(_.toChar).mkString
    val a = chars('K', 0x418, 0x4e28, 0x443, 0x121, 0x117, 0x411, 0x3c8)
    val b = chars('k', 0xd7, 'L', ']', '\\', '?', 'w', 0x121, 0x117, '!', 'F', 'B', 'r')
    Seq(42L, 0L, 1L, 7L, -5L, Long.MaxValue).foreach { seed =>
      assert(stringHash(a, seed) === stringHash(b, seed), s"seed $seed")
    }
    assertOneOfTwo(a, b)
  }

  test("the vertex and edge columns are not in the result") {
    withMis(friends.maximalIndependentSet)(mis => assert(mis.columns.toSeq === Seq(ID)))
  }

  // API.

  test("the defaults of the settings come from the configurations") {
    withSQLConf(
      GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.RELIABLE.toString,
      GraphConf.STORAGE_LEVEL.key -> "MEMORY_ONLY") {
      val mis = friends.maximalIndependentSet
      assert(mis.getSeed === 42L)
      assert(!mis.getUseLocalCheckpoints)
      assert(mis.getIntermediateStorageLevel === StorageLevel.MEMORY_ONLY)
      assert(mis.getJobDescriptionPrefix === "MaximalIndependentSet")
      mis
        .setSeed(7L)
        .setUseLocalCheckpoints(true)
        .setIntermediateStorageLevel(StorageLevel.DISK_ONLY)
        .setJobDescriptionPrefix("my run")
      assert(mis.getSeed === 7L)
      assert(mis.getUseLocalCheckpoints)
      assert(mis.getIntermediateStorageLevel === StorageLevel.DISK_ONLY)
      assert(mis.getJobDescriptionPrefix === "my run")
    }
    withSQLConf(GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.LOCAL.toString) {
      assert(friends.maximalIndependentSet.getUseLocalCheckpoints)
    }
  }

  test("the checkpoint type and the storage level of the setters are used for the result") {
    val checkpointDir = new File(new Path(spark.sparkContext.getCheckpointDir.get).toUri)
    def numFiles: Int = Option(checkpointDir.list()).map(_.length).getOrElse(0)

    // The number of new persisted RDDs and of new checkpoint files that the result keeps.
    def resultStorage(mis: MaximalIndependentSet): (Int, Int) = assertNoPersistedDataLeak {
      val rddsBefore = spark.sparkContext.getPersistentRDDs.keySet.toSet
      val filesBefore = numFiles
      val result = mis.run()
      try {
        assert(!result.isEmpty)
        (
          spark.sparkContext.getPersistentRDDs.keySet.count(!rddsBefore.contains(_)),
          numFiles - filesBefore)
      } finally {
        GraphCheckpointer.releaseResult(result)
      }
    }

    withSQLConf(GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.RELIABLE.toString) {
      assert(
        resultStorage(friends.maximalIndependentSet.setUseLocalCheckpoints(true)) === ((1, 0)))
    }
    withSQLConf(GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.LOCAL.toString) {
      assert(
        resultStorage(friends.maximalIndependentSet.setUseLocalCheckpoints(false)) === ((0, 1)))
      withMis(friends.maximalIndependentSet.setIntermediateStorageLevel(StorageLevel.DISK_ONLY)) {
        mis =>
          val rdd = mis.queryExecution.analyzed.asInstanceOf[LogicalRDD].rdd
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
      withMis(chain(50L).maximalIndependentSet)(_ => ())
    }
    val phases = descriptions.toSet
    assert(phases.contains("MaximalIndependentSet: preparing graph"))
    assert(phases.contains("MaximalIndependentSet: round 1"))
    assert(phases.contains("MaximalIndependentSet: round 2"))
    assert(phases.contains("MaximalIndependentSet: materializing final result"))
    assert(phases.forall(_.startsWith("MaximalIndependentSet: ")), phases)

    val custom = jobDescriptions {
      withMis(chain(5L).maximalIndependentSet.setJobDescriptionPrefix("my run"))(_ => ())
    }
    assert(custom.forall(_.startsWith("my run: ")), custom)
  }

  test("the job description of the caller is restored") {
    val sc = spark.sparkContext
    sc.setJobDescription("caller")
    try {
      withMis(friends.maximalIndependentSet)(_ => ())
      assert(sc.getLocalProperty(SparkContext.SPARK_JOB_DESCRIPTION) === "caller")
      assertNoPersistedDataLeak {
        intercept[Exception] {
          friends.maximalIndependentSet.setWorkDir("/dev/null/not-a-dir").run()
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
      def workDirs: Set[String] = entries.filter(_.startsWith("maximal-independent-set-"))
      val entriesBefore = entries
      withSQLConf(GraphConf.CHECKPOINT_MODE.key -> checkpointMode.toString) {
        // Reads the result after all the intermediate data is released.
        val graph = chain(20L)
        withMis(graph.maximalIndependentSet) { mis =>
          assert(workDirs.isEmpty)
          assertMis(graph, mis)
        }
        // Fails when the edges are stored.
        val failing = GraphFrame(
          friends.vertices,
          friends.edges.select(
            col(SRC),
            when(col(DST).isNotNull, raise_error(lit("boom"))).otherwise(col(DST)).as(DST)))
        assertNoPersistedDataLeak {
          val e = intercept[Exception](failing.maximalIndependentSet.run())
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

  // The physical plans of the Parquet writes that `body` runs, by the name of the checkpoint.
  private def writes(body: => Unit): Map[String, SparkPlan] = {
    val plans = mutable.Map.empty[String, SparkPlan]
    // The checkpoint directories are "<number>-<name>".
    val checkpoint = "\\d+-(.+)".r
    val listener = new QueryExecutionListener {
      override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit =
        // The write is under an AdaptiveSparkPlanExec, which the AQE-aware `collect` enters.
        collect(qe.executedPlan) {
          case DataWritingCommandExec(c: InsertIntoHadoopFsRelationCommand, child) =>
            (c.outputPath.getName, child)
        }.foreach {
          case (checkpoint(name), child) => plans.synchronized(plans(name) = child)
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
    plans.synchronized(plans.toMap)
  }

  test("a round shuffles only the messages and the neighbors of the new members") {
    Seq(true, false).foreach { adaptive =>
      // A broadcast would hide the shuffles of the joins.
      withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
        val plans =
          writes(withMis(chain(50L).maximalIndependentSet, adaptive = adaptive)(_ => ()))
        assert(plans.keySet.contains("edges") && plans.keySet.contains("round-2"), plans.keySet)
        // The edges and the remaining vertices are shuffled once when they are stored. A round
        // shuffles the messages to aggregate them, and the remaining vertices after it shuffle
        // the neighbors of the new members: the stored data is never shuffled again.
        plans.foreach { case (name, plan) =>
          val numExchanges = collect(plan) { case e: ShuffleExchangeExec => e }.length
          assert(numExchanges === 1, s"$name, adaptive = $adaptive:\n$plan")
        }
      }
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
    def failsWithoutCheckpointDir(mis: => MaximalIndependentSet): Unit =
      assertNoPersistedDataLeak {
        checkError(
          exception = intercept[SparkException](mis.run()),
          condition = "CHECKPOINT_DIRECTORY_NOT_SET",
          parameters = Map.empty)
      }

    withTempDir { workDir =>
      val path = workDir.getCanonicalPath
      withoutCheckpointDir {
        withSQLConf(GraphConf.CHECKPOINT_MODE.key -> GraphConf.CheckpointMode.LOCAL.toString) {
          // Every run needs a working directory, also without edges.
          failsWithoutCheckpointDir(friends.maximalIndependentSet)
          failsWithoutCheckpointDir(
            GraphFrame(friends.vertices, friends.edges.limit(0)).maximalIndependentSet)
          withMis(friends.maximalIndependentSet.setWorkDir(path))(assertMis(friends, _))
          // A reliable result needs the checkpoint directory.
          failsWithoutCheckpointDir(
            friends.maximalIndependentSet.setWorkDir(path).setUseLocalCheckpoints(false))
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
        withMis(friends.maximalIndependentSet.setWorkDir(valid))(assertMis(friends, _))
        assert(dir.list().toSeq === Seq("file"))
      }
      withSQLConf(GraphConf.WORK_DIR.key -> valid) {
        assertNoPersistedDataLeak {
          intercept[Exception](friends.maximalIndependentSet.setWorkDir(invalid).run())
        }
      }
    }
    intercept[IllegalArgumentException](friends.maximalIndependentSet.setWorkDir(""))
  }

  test("getWorkDir falls back to spark.graph.workDir and the checkpoint directory") {
    assert(friends.maximalIndependentSet.getWorkDir === spark.sparkContext.getCheckpointDir)
    withSQLConf(GraphConf.WORK_DIR.key -> "/conf") {
      assert(friends.maximalIndependentSet.getWorkDir === Some("/conf"))
      assert(friends.maximalIndependentSet.setWorkDir("/given").getWorkDir === Some("/given"))
    }
  }

  test("staticDataMode does not matter") {
    GraphConf.StaticDataMode.values.foreach { mode =>
      withSQLConf(GraphConf.STATIC_DATA_MODE.key -> mode.toString) {
        withMis(friends.maximalIndependentSet)(assertMis(friends, _))
      }
    }
  }
}
