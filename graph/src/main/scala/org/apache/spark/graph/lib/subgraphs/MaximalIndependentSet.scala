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

import scala.collection.mutable
import scala.util.Random

import org.apache.spark.SparkException
import org.apache.spark.annotation.Experimental
import org.apache.spark.graph.{GraphFrame, GraphUtils}
import org.apache.spark.graph.GraphFrame.{DST, ID, SRC}
import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions.{array, col, inline, lit, min, struct, xxhash64}
import org.apache.spark.sql.graph.{GraphCheckpointer, GraphConf, ParquetCheckpointer}
import org.apache.spark.storage.StorageLevel

/**
 * :: Experimental :: A maximal independent set (MIS) of the graph, ignoring the edge directions:
 * a set of vertices where no two vertices are linked by an edge, and every other vertex is linked
 * to a vertex of the set. The set is maximal, not maximum: no vertex can be added to it, but
 * another independent set can be larger.
 *
 * The result has one column only, "id", one row per vertex of the set. To get the vertex columns
 * of the members, join the result with the vertices, for example
 * `graph.vertices.join(result, "id")`. To mark the members in the graph, add a flag column to the
 * result, such as `lit(true)` under a name that the vertices do not have, before
 * `GraphFrame.joinVertices`. Self-loops, parallel edges and the edge directions do not change the
 * result. A vertex without edges is always in the set.
 *
 * The algorithm is the random-priority variant of Luby, "A simple parallel algorithm for the
 * maximal independent set problem", SIAM Journal on Computing, 1986. In every round, every
 * remaining vertex gets a new pseudo-random priority, and joins the set if its priority is lower
 * than the priorities of all its remaining neighbors, or if it has no remaining neighbor. Then
 * the new members and their neighbors are removed. The rounds run until no vertex is left. The
 * remaining vertex with the lowest priority joins the set in every round, so there are at most as
 * many rounds as vertices; the expected number of rounds grows logarithmically with the number of
 * vertices, and is usually a few rounds only.
 *
 * The priorities are not drawn with `rand`: they are a 64-bit hash of the vertex ID and of a
 * value derived from the seed (see `setSeed`), and equal hashes are ordered by the vertex ID. So
 * the same graph with the same seed gives the same set in every run, whatever the partitioning of
 * the data, the number of shuffle partitions and adaptive query execution are.
 *
 * Edges whose "src" or "dst" is not in the vertices make the graph invalid, which is not checked
 * (see `GraphFrame`). Such edges are ignored.
 *
 * Storage: the edges, in both directions and without duplicates and self-loops, the state of the
 * vertices of every round and the remaining vertices of the current round are Parquet files in
 * the working directory, whatever "spark.graph.staticDataMode" is: every round reads the edges
 * and the remaining vertices, and the result reads the state of all the rounds. So a run needs a
 * working directory: see `setWorkDir`. The rounds do not use "spark.graph.checkpointMode" and
 * "spark.graph.checkpointInterval": the Parquet files cut the lineage in every round. Each round
 * runs a few Spark jobs: it writes its state and the remaining vertices, and checks whether any
 * vertex remains. The files of the states take the space of the remaining vertices of every
 * round, with an ID and a flag each.
 *
 * The result is a checkpoint that the caller owns, as set with `setUseLocalCheckpoints` and
 * `setIntermediateStorageLevel`. There is no method to release it explicitly: drop the references
 * to the result instead. A local checkpoint is freed when the result is garbage-collected, and it
 * is lost together with the executors that store it. The files of a reliable checkpoint stay in
 * the checkpoint directory of the `SparkContext` unless
 * "spark.cleaner.referenceTracking.cleanCheckpoints" is true.
 *
 * @since 4.5.0
 */
@Experimental
class MaximalIndependentSet private[graph] (private val graph: GraphFrame) {

  import MaximalIndependentSet._

  private var seed: Long = DEFAULT_SEED

  private var workDir: Option[String] = None

  private var useLocalCheckpoints: Option[Boolean] = None

  private var intermediateStorageLevel: Option[StorageLevel] = None

  private var jobDescriptionPrefix: Option[String] = None

  /**
   * Sets the seed of the pseudo-random priorities (default: 42). Another seed usually gives
   * another set.
   *
   * @param value
   *   the seed
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setSeed(value: Long): this.type = {
    seed = value
    this
  }

  /**
   * Gets the seed of the pseudo-random priorities.
   *
   * @return
   *   the seed set with `setSeed`, or 42 if it is not set
   *
   * @since 4.5.0
   */
  def getSeed: Long = seed

  /**
   * Sets the working directory for the Parquet files of the algorithm. When it is not set,
   * "spark.graph.workDir" is used and, if that is not set either, the checkpoint directory of the
   * `SparkContext`. Each run uses its own subdirectories and deletes them before it returns.
   * Reliable checkpoints are not affected: they always use the checkpoint directory of the
   * `SparkContext`.
   *
   * @param value
   *   a directory path, for example on a distributed file system, not empty
   * @return
   *   this instance, for chaining
   * @throws java.lang.IllegalArgumentException
   *   if `value` is null or empty
   *
   * @since 4.5.0
   */
  def setWorkDir(value: String): this.type = {
    require(value != null && value.nonEmpty, "workDir must not be null or empty.")
    workDir = Some(value)
    this
  }

  /**
   * Gets the working directory for the Parquet files of the algorithm.
   *
   * @return
   *   the first that is set of: the directory set with `setWorkDir`, "spark.graph.workDir" and
   *   the checkpoint directory of the `SparkContext`; `None` if none of them is set
   *
   * @since 4.5.0
   */
  def getWorkDir: Option[String] =
    ParquetCheckpointer.workDir(graph.vertices.sparkSession, workDir)

  /**
   * Sets whether the result is a local checkpoint instead of a reliable checkpoint (default: true
   * if the "spark.graph.checkpointMode" configuration is LOCAL). It applies only to the result. A
   * local checkpoint is faster and does not need the checkpoint directory of the `SparkContext`,
   * but it is less reliable: the result is lost together with the executors that store it, for
   * example on executor failure or preemption, and reading it fails after that.
   *
   * @param value
   *   true for a local checkpoint, false for a reliable checkpoint
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setUseLocalCheckpoints(value: Boolean): this.type = {
    useLocalCheckpoints = Some(value)
    this
  }

  /**
   * Gets whether the result is a local checkpoint instead of a reliable checkpoint.
   *
   * @return
   *   the value set with `setUseLocalCheckpoints`, or the default from the configuration if it is
   *   not set
   *
   * @since 4.5.0
   */
  def getUseLocalCheckpoints: Boolean = useLocalCheckpoints.getOrElse(
    GraphConf.checkpointMode(graph.vertices.sparkSession) == GraphConf.CheckpointMode.LOCAL)

  /**
   * Sets the storage level of the result when it is a local checkpoint (default: the
   * "spark.graph.storageLevel" configuration or, if it is not set, the
   * "spark.sql.defaultCacheStorageLevel" configuration). It applies only to the result.
   *
   * @param value
   *   the storage level
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setIntermediateStorageLevel(value: StorageLevel): this.type = {
    intermediateStorageLevel = Some(value)
    this
  }

  /**
   * Gets the storage level of the result when it is a local checkpoint.
   *
   * @return
   *   the storage level set with `setIntermediateStorageLevel`, or the default from the
   *   configuration if it is not set
   *
   * @since 4.5.0
   */
  def getIntermediateStorageLevel: StorageLevel =
    intermediateStorageLevel.getOrElse(GraphConf.storageLevel(graph.vertices.sparkSession))

  /**
   * Sets the prefix of the Spark job descriptions of this algorithm (default:
   * "MaximalIndependentSet"). The descriptions are shown in the Jobs and Stages pages of the
   * Spark UI, so the progress of a long run is visible without reading the driver logs. Distinct
   * prefixes tell apart concurrent runs in the same Spark application.
   *
   * @param value
   *   the prefix
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setJobDescriptionPrefix(value: String): this.type = {
    jobDescriptionPrefix = Some(value)
    this
  }

  /**
   * Gets the prefix of the Spark job descriptions of this algorithm.
   *
   * @return
   *   the prefix set with `setJobDescriptionPrefix`, or "MaximalIndependentSet" if it is not set
   *
   * @since 4.5.0
   */
  def getJobDescriptionPrefix: String =
    jobDescriptionPrefix.getOrElse(DEFAULT_JOB_DESCRIPTION_PREFIX)

  /**
   * Runs the algorithm. See the class documentation for the result and the costs. The Spark jobs
   * have descriptions such as "MaximalIndependentSet: round 2" in the Spark UI, with the prefix
   * from `getJobDescriptionPrefix`. The job description of the caller is restored when the method
   * returns or throws.
   *
   * @return
   *   the checkpointed "id" column, one row per vertex of the set
   * @throws org.apache.spark.SparkException
   *   `CHECKPOINT_DIRECTORY_NOT_SET` if no working directory is set, or if
   *   `getUseLocalCheckpoints` is false and the checkpoint directory of the `SparkContext` is not
   *   set
   *
   * @since 4.5.0
   */
  @throws[SparkException]
  def run(): DataFrame = {
    val spark = graph.vertices.sparkSession
    GraphUtils.withRestoredJobDescription(spark) {
      val prefix = getJobDescriptionPrefix
      val useLocal = getUseLocalCheckpoints
      val storageLevel = getIntermediateStorageLevel
      // The edges and the state of every round, kept until the result is materialized.
      val storage = ParquetCheckpointer(spark, ALGORITHM, workDir)
      // The remaining vertices of the current round only.
      var remainingStorage: Option[GraphCheckpointer] = None
      var result: Option[DataFrame] = None
      try {
        remainingStorage = Some(ParquetCheckpointer(spark, ALGORITHM, workDir))
        val members = electMembers(storage, remainingStorage.get, prefix)
        GraphUtils.setJobDescription(spark, prefix, "materializing final result")
        result = Some(GraphCheckpointer.checkpointResult(members, useLocal, storageLevel))
        result.get
      } finally {
        try {
          try {
            remainingStorage.foreach(_.close())
          } finally {
            storage.close()
          }
        } catch {
          // The caller cannot release a result that is not returned.
          case e: Throwable =>
            result.foreach(GraphCheckpointer.releaseResult)
            throw e
        }
      }
    }
  }

  /**
   * Runs the rounds. Stores the edges and the state of every round in `storage`, and the
   * remaining vertices of the current round in `remainingStorage`.
   *
   * @return
   *   the lazy `ID` column of the members of the set; it reads `storage`
   */
  private def electMembers(
      storage: GraphCheckpointer,
      remainingStorage: GraphCheckpointer,
      prefix: String): DataFrame = {
    val spark = graph.vertices.sparkSession
    val random = new Random(seed)
    // The edges, the states and the remaining vertices are partitioned alike, so their joins do
    // not shuffle them.
    val numPartitions = spark.sessionState.conf.numShufflePartitions

    GraphUtils.setJobDescription(spark, prefix, "preparing graph")
    // Both directions from one read of the edges, without duplicates, which every round would
    // read again. The repartition by SRC also clusters the rows for the distinct, so the edges are
    // shuffled once.
    val symmetric = graph.edges
      .select(
        inline(
          array(
            struct(col(SRC).as(SRC), col(DST).as(DST)),
            struct(col(DST).as(SRC), col(SRC).as(DST)))))
      .filter(col(SRC) =!= col(DST))
      .repartition(numPartitions, col(SRC))
      .distinct()
    val edges = storage.pushPartitioned(symmetric, "edges", SRC, numPartitions)

    // Every round reads the remaining vertices twice, as senders and as receivers. They are
    // stored, so that they are computed once: Spark does not reuse a shuffle over the reads of
    // stored partitioned data.
    var remaining = remainingStorage.pushPartitioned(
      graph.vertices.select(col(ID)),
      "remaining-0",
      ID,
      numPartitions)
    val rounds = mutable.ArrayBuffer.empty[DataFrame]
    while (!remaining.isEmpty) {
      val round = rounds.length + 1
      GraphUtils.setJobDescription(spark, prefix, s"round $round")
      val state = storage.pushPartitioned(
        nextRound(edges, remaining, random.nextLong()),
        s"round-$round",
        ID,
        numPartitions)
      rounds += state
      remaining = remainingStorage.pushPartitioned(
        remainingAfter(edges, state),
        s"remaining-$round",
        ID,
        numPartitions)
      remainingStorage.evictAllButLastN(1)
    }
    rounds
      .map(_.filter(col(MEMBER)).select(col(ID)))
      .reduceOption(_.union(_))
      .getOrElse(graph.vertices.select(col(ID)).limit(0))
  }

  /**
   * One round over the remaining vertices.
   *
   * @param edges
   *   the stored edges in both directions, partitioned by `SRC`
   * @param remaining
   *   the `ID` column of the remaining vertices, partitioned by `ID`
   * @param roundSeed
   *   the seed of the priorities of this round
   * @return
   *   the `ID` and `MEMBER` columns: whether the vertex joins the set
   */
  private def nextRound(edges: DataFrame, remaining: DataFrame, roundSeed: Long): DataFrame = {
    // `remaining` is read twice, and the key is a function of the ID: both reads see the same
    // keys.
    val keyed = remaining.select(col(ID), key(col(ID), roundSeed).as(KEY))
    // The lowest key of the remaining neighbors. A removed vertex is not in `remaining`, so it
    // sends nothing.
    val received = edges
      .join(keyed, col(SRC) === col(ID))
      .groupBy(col(DST))
      .agg(min(col(KEY)).as(NEIGHBOR_KEY))
    // A vertex that receives nothing has no remaining neighbor and joins the set. The keys are
    // distinct, so of two neighbors at most one has the lower key.
    keyed
      .join(received, col(ID) === col(DST), "left_outer")
      .select(col(ID), (col(NEIGHBOR_KEY).isNull || col(KEY) < col(NEIGHBOR_KEY)).as(MEMBER))
  }

  /**
   * The vertices that remain after a round: neither members of the set nor their neighbors.
   *
   * @param edges
   *   the stored edges in both directions, partitioned by `SRC`
   * @param state
   *   the stored state of the round, partitioned by `ID`
   * @return
   *   the lazy `ID` column, partitioned by `ID`
   */
  private def remainingAfter(edges: DataFrame, state: DataFrame): DataFrame = {
    // Not deduplicated: the anti join ignores duplicates on its right side.
    val neighbors = edges
      .join(state.filter(col(MEMBER)), col(SRC) === col(ID))
      .select(col(DST).as(NEIGHBOR))
    state
      .filter(!col(MEMBER))
      .join(neighbors, col(ID) === col(NEIGHBOR), "left_anti")
      .select(col(ID))
  }

  /**
   * The priority of every vertex in a round, lower first: a struct of a 64-bit hash of the ID and
   * the seed, and of the ID itself, compared field by field. Distinct vertices have distinct
   * keys, also when their hashes are equal.
   *
   * Why a hash and not `rand`: the value of `rand(seed)` depends on the partition and on the
   * position of the row in it. After a shuffle, a recomputation (a retried task, an evicted
   * block, a plan that reads the same data twice, AQE) can give a vertex another priority within
   * the same round, which breaks the algorithm, not only its statistics. A hash of the ID is the
   * same wherever and however often it is computed.
   *
   * Why the hash is not worse than `rand` for this algorithm:
   *   - For a long ID, Spark computes `XXH64.hashLong(roundSeed, XXH64.hashLong(id, 42))`. Every
   *     step of `hashLong` is invertible modulo 2^64 (multiplication by odd constants, additions,
   *     rotations, xor-shifts), both in the input and in the seed, so for a fixed round seed the
   *     map from the ID to the hash is a permutation of the 64-bit values: two vertices never get
   *     the same hash in a round, and over all the 64-bit values the hash is exactly uniform.
   *   - The analysis of the algorithm assumes independent priorities across vertices and rounds.
   *     No deterministic generator gives this, `rand` included: it is a linear xorshift generator
   *     seeded per partition. For both, this is an empirical property. Checked for the hash on
   *     2^24 sequential, negative, high-bits-only and string IDs (uniformity, correlations of
   *     neighboring IDs and of the same ID in two rounds) against the generator of `rand` and
   *     `java.util.SplittableRandom`: no test told them apart. Simulations of this algorithm on
   *     chains, grids, random, power-law, complete and star graphs, 300 seeds each, gave the same
   *     distributions of the number of rounds and of the set size with the hash as with
   *     independent priorities.
   *   - The hash is not cryptographic: STRING IDs can be chosen whose hashes are equal, for one
   *     seed or even for every seed. The ID in the key orders such vertices, so they can only
   *     slow the algorithm down: the remaining vertex with the lowest key still joins the set in
   *     every round. The result stays a maximal independent set: the correctness does not depend
   *     on the priorities, only the number of rounds does.
   */
  private def key(id: Column, roundSeed: Long): Column =
    struct(xxhash64(id, lit(roundSeed)).as(PRIORITY), id.as(ID))
}

private object MaximalIndependentSet {

  private val ALGORITHM: String = "maximal-independent-set"

  private val DEFAULT_SEED: Long = 42L

  private val DEFAULT_JOB_DESCRIPTION_PREFIX: String = "MaximalIndependentSet"

  private val PRIORITY: String = "_priority"

  private val KEY: String = "_key"

  private val NEIGHBOR_KEY: String = "_neighbor_key"

  private val MEMBER: String = "_member"

  private val NEIGHBOR: String = "_neighbor"
}
