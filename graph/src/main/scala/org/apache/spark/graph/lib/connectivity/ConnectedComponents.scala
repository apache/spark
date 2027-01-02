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

import java.util.Locale

import org.apache.spark.SparkException
import org.apache.spark.annotation.{DeveloperApi, Experimental}
import org.apache.spark.graph.{GraphFrame, GraphUtils}
import org.apache.spark.sql.{AnalysisException, DataFrame}
import org.apache.spark.sql.graph.{GraphConf, ParquetCheckpointer}
import org.apache.spark.storage.StorageLevel

/**
 * :: Experimental :: Connected components: the component of every vertex, ignoring the edge
 * directions, i.e. the weakly connected components.
 *
 * The result has two columns only, "id" and "component", one row per vertex. Join the vertex
 * columns with `GraphFrame.joinVertices` when needed.
 *
 * By default, "component" is a `LongType` component ID that is the same for all the vertices of a
 * component and distinct between components. Its values depend on the algorithm, see below. The
 * same graph gives the same component IDs in every run. With non-integral vertex IDs, they also
 * depend on "spark.sql.shuffle.partitions", which sets the long IDs of the vertices.
 *
 * With `setUseLabelsAsComponents(true)`, the vertex IDs are the labels of the components:
 * "component" is the minimal vertex ID of the component, with the type of the vertex IDs. For
 * "randomized_contraction", and for "two_phase" with non-integral vertex IDs, it costs one more
 * aggregation and join.
 *
 * Edges whose "src" or "dst" is not in the vertices make the graph invalid, which is not checked
 * (see `GraphFrame`). With integral vertex IDs, such an edge still links its existing vertices
 * through the missing one; with other ID types, it is dropped.
 *
 * Algorithms (`setAlgorithm`):
 *   - "randomized_contraction", the default: the randomized contraction from Boegeholz, Brand and
 *     Todor, "In-database connected component analysis", ICDE 2020. Every iteration renumbers the
 *     vertices in a random order and merges every vertex with its neighbor of the minimal new
 *     number, until no edge is left. The component IDs are pseudo-random and say nothing about
 *     the vertices, except for a graph without edges, where every vertex is its own component and
 *     its component ID is its long ID: the vertex ID itself for integral vertex IDs. It needs a
 *     working directory: see `setWorkDir`. The representatives of every iteration, the edges of
 *     the current iteration and, for non-integral vertex IDs, the long IDs of the vertices are
 *     always Parquet files there, whatever "spark.graph.staticDataMode" is. The Parquet files cut
 *     the lineage in every iteration, so the checkpoint interval is not used. Each iteration runs
 *     a few Spark jobs, and the expected number of iterations grows logarithmically with the
 *     number of vertices.
 *   - "two_phase": alternating large-star and small-star steps, from Kiveris, Lattanzi, Mirrokni,
 *     Rastogi and Vassilvitskii, "Connected Components in MapReduce and Beyond", SoCC 2014. Every
 *     iteration links the vertices to the minimal vertices of their neighborhoods, until every
 *     component is a star around its minimal vertex. The component ID is the minimal long ID of
 *     the component: the minimal vertex ID for integral vertex IDs. When more than half of the
 *     vertices that have edges are leaves, linked to a smaller vertex only, they are removed once
 *     and get the component of their neighbor at the end. Each iteration runs three Spark actions
 *     and shuffles the edges up to four times; skewed joins rely on adaptive query execution
 *     ("spark.sql.adaptive.skewJoin.enabled"). The large star's deduplication and the small
 *     star's window, though, process all the large-star rows of a vertex, one per smaller
 *     neighbor in the first iteration, in one task, which adaptive query execution does not
 *     split. In practice, the number of iterations grows logarithmically with the number of
 *     vertices. The intermediate data is stored as "spark.graph.staticDataMode" says. In the DISK
 *     mode, the default, it is Parquet files in the working directory (see `setWorkDir`), and
 *     every iteration cuts the lineage. In the MEMORY mode it is persisted with
 *     `getIntermediateStorageLevel`, and the lineage is cut every `getCheckpointInterval`
 *     iterations, with local or reliable checkpoints as `getUseLocalCheckpoints` says: with local
 *     checkpoints, the run needs no directory at all. The intermediate data is released before
 *     `run()` returns.
 *
 * Choosing an algorithm: "randomized_contraction" is a good default. Every iteration removes the
 * merged vertices and the edges between them, so the iterations get cheaper as the run goes on.
 * "two_phase" keeps every vertex that has edges until the end, except the leaves that it removes
 * once when they are more than half of those vertices, so on sparse graphs every iteration before
 * that processes about as many edges as the input. Consider "two_phase":
 *   - when no directory is available: in the MEMORY mode of "spark.graph.staticDataMode" with
 *     local checkpoints, it needs neither a working directory nor the checkpoint directory of the
 *     `SparkContext`, while "randomized_contraction" always needs a working directory;
 *   - for dense graphs, with many more edges than vertices: its first iterations remove the
 *     duplicated links and leave about one edge per vertex, so the difference is smaller;
 *   - with `setUseLabelsAsComponents(true)` and integral vertex IDs: its component ID already is
 *     the minimal vertex ID, so it saves the aggregation and join of "randomized_contraction".
 *
 * The result is a checkpoint that the caller owns, as set with `setUseLocalCheckpoints` and
 * `setIntermediateStorageLevel`. A local checkpoint keeps its blocks on the executors until the
 * result is garbage collected; it is lost together with the executors that store it, and reading
 * the result fails after that. A reliable checkpoint keeps its files in the checkpoint directory
 * of the `SparkContext`, after the result is garbage collected as well, unless
 * "spark.cleaner.referenceTracking.cleanCheckpoints" is true.
 *
 * @since 4.5.0
 */
@Experimental
class ConnectedComponents private[graph] (private val graph: GraphFrame) {

  import ConnectedComponents._

  private var algorithm: String = ALGO_RANDOMIZED_CONTRACTION

  private var useLabelsAsComponents: Boolean = false

  private var isGraphPrepared: Boolean = false

  private var workDir: Option[String] = None

  private var useLocalCheckpoints: Option[Boolean] = None

  private var checkpointInterval: Option[Int] = None

  private var intermediateStorageLevel: Option[StorageLevel] = None

  private var jobDescriptionPrefix: Option[String] = None

  /**
   * Sets the algorithm. See the class documentation for the algorithms and their costs.
   *
   * Supported values, case insensitive: "randomized_contraction" (the default) and "two_phase".
   *
   * @param value
   *   the name of the algorithm
   * @return
   *   this instance, for chaining
   * @throws java.lang.IllegalArgumentException
   *   if the algorithm is not supported
   *
   * @since 4.5.0
   */
  def setAlgorithm(value: String): this.type = {
    val normalized = Option(value).map(_.toLowerCase(Locale.ROOT)).orNull
    require(
      SUPPORTED_ALGORITHMS.contains(normalized),
      s"Unsupported algorithm: '$value'. Supported values: " +
        s"${SUPPORTED_ALGORITHMS.mkString(", ")}.")
    algorithm = normalized
    this
  }

  /**
   * Gets the algorithm.
   *
   * @return
   *   the algorithm set with `setAlgorithm`, in lower case, or "randomized_contraction" if it is
   *   not set
   *
   * @since 4.5.0
   */
  def getAlgorithm: String = algorithm

  /**
   * Sets whether the vertex IDs are the labels of the components (default: false). With true,
   * "component" is the minimal vertex ID of the component, with the type of the vertex IDs,
   * instead of the `LongType` component ID of the algorithm. For "randomized_contraction", and
   * for "two_phase" with non-integral vertex IDs, it costs one more aggregation and join; for
   * "two_phase" with integral vertex IDs, whose component ID already is the minimal vertex ID, it
   * costs only a cast. See the class documentation for the component IDs of each algorithm.
   *
   * @param value
   *   true for the minimal vertex ID
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setUseLabelsAsComponents(value: Boolean): this.type = {
    useLabelsAsComponents = value
    this
  }

  /**
   * Gets whether the component is the minimal vertex ID of the component.
   *
   * @return
   *   the value set with `setUseLabelsAsComponents`, or false if it is not set
   *
   * @since 4.5.0
   */
  def getUseLabelsAsComponents: Boolean = useLabelsAsComponents

  /**
   * :: DeveloperApi :: Sets whether the graph is already prepared for the algorithm (default:
   * false).
   *
   * Advanced API for the JVM only. A prepared graph skips the preparation steps of the algorithm,
   * which differ between the algorithms and are not checked: a graph that is not prepared exactly
   * as the algorithm expects gives silently wrong results. "randomized_contraction" ignores it.
   *
   * For "two_phase", a prepared graph has integral vertex IDs, and every edge has "src" less than
   * "dst", so it has no self-loops. Duplicated edges are allowed but slow the first iteration
   * down. It saves the shuffle that removes the self-loops and the duplicates and orders the
   * endpoints. A prepared graph with other vertex ID types fails the run.
   *
   * @param value
   *   true if the graph is already prepared
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  @DeveloperApi
  def setIsGraphPrepared(value: Boolean): this.type = {
    isGraphPrepared = value
    this
  }

  /**
   * Sets the working directory for the Parquet files of the algorithm: always for
   * "randomized_contraction", and in the DISK mode of "spark.graph.staticDataMode" for
   * "two_phase". When it is not set, "spark.graph.workDir" is used and, if that is not set
   * either, the checkpoint directory of the `SparkContext`. Each run uses its own subdirectories
   * and deletes them before it returns. Reliable checkpoints are not affected: they always use
   * the checkpoint directory of the `SparkContext`.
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
   * Sets whether to use local checkpoints instead of reliable checkpoints, for the result and,
   * for "two_phase" in the MEMORY mode of "spark.graph.staticDataMode", for the lineage cuts
   * (default: true if the "spark.graph.checkpointMode" configuration is LOCAL). A local
   * checkpoint is faster and does not need the checkpoint directory of the `SparkContext`, but it
   * is less reliable: the data is lost together with the executors that store it, for example on
   * executor failure or preemption, and reading it fails after that.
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
   * Gets whether to use local checkpoints instead of reliable checkpoints.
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
   * Sets the storage level of the local checkpoints, including the result when it is a local
   * checkpoint, and of the intermediate data of "two_phase" in the MEMORY mode of
   * "spark.graph.staticDataMode" (default: the "spark.graph.storageLevel" configuration or, if it
   * is not set, the "spark.sql.defaultCacheStorageLevel" configuration).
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
   * Gets the storage level of the local checkpoints and of the intermediate data.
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
   * Sets the checkpoint interval in iterations (default: the "spark.graph.checkpointInterval"
   * configuration). It applies only to "two_phase" in the MEMORY mode of
   * "spark.graph.staticDataMode": in the DISK mode every iteration stores its data into files,
   * which cuts the lineage anyway. A non-positive value disables checkpoints.
   *
   * Checkpoints cut the lineage of the edges, and they are not free. But between two checkpoints
   * the query plan grows exponentially, not linearly: every iteration reads the edges of the
   * previous one twice, directly and through their minimal neighbors, and persisted data keeps
   * its whole plan. So the plan of an iteration contains the plan of the edges after the last
   * checkpoint up to 2^k times, k iterations later. The planning of such plans runs on the
   * driver, and its cost does not depend on the data size: with Spark's own query engine, the
   * driver can run out of memory after about 7 iterations without a checkpoint. A small interval,
   * such as the default of 2, is recommended. A checkpoint stores the edges of its iteration
   * instead of a persist, so it computes them only once. A run logs a warning if more than 4
   * iterations can follow each other without a checkpoint.
   *
   * @param value
   *   the number of iterations between checkpoints
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setCheckpointInterval(value: Int): this.type = {
    checkpointInterval = Some(value)
    this
  }

  /**
   * Gets the checkpoint interval in iterations.
   *
   * @return
   *   the interval set with `setCheckpointInterval`, or the default from the configuration if it
   *   is not set
   *
   * @since 4.5.0
   */
  def getCheckpointInterval: Int =
    checkpointInterval.getOrElse(GraphConf.checkpointInterval(graph.vertices.sparkSession))

  /**
   * Sets the prefix of the Spark job descriptions of this algorithm (default:
   * "ConnectedComponents"). The descriptions are shown in the Jobs and Stages pages of the Spark
   * UI, so the progress of a long run is visible without reading the driver logs. Distinct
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
   *   the prefix set with `setJobDescriptionPrefix`, or "ConnectedComponents" if it is not set
   *
   * @since 4.5.0
   */
  def getJobDescriptionPrefix: String =
    jobDescriptionPrefix.getOrElse(DEFAULT_JOB_DESCRIPTION_PREFIX)

  /**
   * Runs the algorithm. See the class documentation for the result and the costs. The Spark jobs
   * have descriptions such as "ConnectedComponents: contraction 2" in the Spark UI, with the
   * prefix from `getJobDescriptionPrefix`. The job description of the caller is restored when the
   * method returns or throws.
   *
   * @return
   *   the checkpointed "id" and "component" columns, one row per vertex
   * @throws org.apache.spark.sql.AnalysisException
   *   `GRAPH_UNSUPPORTED_ID_TYPE` if the graph is prepared for "two_phase" (see
   *   `setIsGraphPrepared`) and the vertex IDs are not integral
   * @throws org.apache.spark.SparkException
   *   `CHECKPOINT_DIRECTORY_NOT_SET` if a working directory is needed and none is set, or if a
   *   reliable checkpoint is needed and the checkpoint directory of the `SparkContext` is not set
   *
   * @since 4.5.0
   */
  @throws[AnalysisException]
  @throws[SparkException]
  def run(): DataFrame = {
    val spark = graph.vertices.sparkSession
    GraphUtils.withRestoredJobDescription(spark) {
      algorithm match {
        case ALGO_RANDOMIZED_CONTRACTION =>
          RandomizedContraction.run(
            graph,
            useLabelsAsComponents = useLabelsAsComponents,
            workDir = workDir,
            useLocalCheckpoints = getUseLocalCheckpoints,
            storageLevel = getIntermediateStorageLevel,
            jobDescriptionPrefix = getJobDescriptionPrefix)
        case ALGO_TWO_PHASE =>
          TwoPhase.run(
            graph,
            useLabelsAsComponents = useLabelsAsComponents,
            isGraphPrepared = isGraphPrepared,
            workDir = workDir,
            staticDataMode = GraphConf.staticDataMode(spark),
            checkpointInterval = getCheckpointInterval,
            useLocalCheckpoints = getUseLocalCheckpoints,
            storageLevel = getIntermediateStorageLevel,
            jobDescriptionPrefix = getJobDescriptionPrefix)
      }
    }
  }
}

/**
 * :: Experimental :: The names of the connected components algorithms.
 *
 * @since 4.5.0
 */
@Experimental
object ConnectedComponents {

  /**
   * The randomized contraction algorithm: "randomized_contraction". See `ConnectedComponents`.
   *
   * @since 4.5.0
   */
  val ALGO_RANDOMIZED_CONTRACTION: String = "randomized_contraction"

  /**
   * The large-star and small-star algorithm: "two_phase". See `ConnectedComponents`.
   *
   * @since 4.5.0
   */
  val ALGO_TWO_PHASE: String = "two_phase"

  private[connectivity] val COMPONENT: String = "component"

  private val DEFAULT_JOB_DESCRIPTION_PREFIX: String = "ConnectedComponents"

  private val SUPPORTED_ALGORITHMS: Seq[String] = Seq(ALGO_RANDOMIZED_CONTRACTION, ALGO_TWO_PHASE)
}
