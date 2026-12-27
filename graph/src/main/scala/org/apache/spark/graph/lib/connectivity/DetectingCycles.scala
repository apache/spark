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

import org.apache.spark.SparkException
import org.apache.spark.annotation.Experimental
import org.apache.spark.errors.SparkCoreErrors
import org.apache.spark.graph.{GraphFrame, GraphUtils}
import org.apache.spark.graph.GraphFrame.{DST, ID, SRC}
import org.apache.spark.graph.lib.Pregel
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.functions.{array, array_contains, coalesce, col, collect_list, concat, element_at, explode, filter, flatten, lit, size, transform, when}
import org.apache.spark.sql.graph.{GraphCheckpointer, GraphConf, ParquetCheckpointer}
import org.apache.spark.sql.types.{ArrayType, DataType}
import org.apache.spark.storage.StorageLevel

/**
 * :: Experimental :: All the directed simple cycles of the graph, with the Rocha-Thatte
 * algorithm: Rocha, Rodrigo Caetano, and Bhalchandra D. Thatte, "Distributed cycle detection in
 * large-scale sparse graphs", Proceedings of Simposio Brasileiro de Pesquisa Operacional
 * (SBPO'15), 2015.
 *
 * Every vertex starts a path from itself, and in every iteration every path is extended by one
 * edge, along the edge directions. A path that reaches its first vertex again is a cycle, and a
 * path that reaches one of its other vertices is dropped. A path is extended only to vertices
 * greater than its first vertex, so every cycle is found once, from its smallest vertex, and not
 * once per vertex. The run stops when no path is left, or after `setMaxCycleLength` iterations.
 *
 * The result has one column, "cycle": an array of vertex IDs, from the smallest vertex of the
 * cycle along the edges back to it, so the first vertex is repeated at the end. One row per
 * cycle. For example, the edges 1-2, 2-3, 3-1, 2-1 and 4-4 give the cycles [1, 2, 3, 1], [1, 2,
 * 1] and [4, 4]:
 * {{{
 *   g.detectingCycles.setMaxCycleLength(5).run()
 * }}}
 *
 * Important facts about the result:
 *   - The cycles are directed: in an undirected graph stored with both directions of every edge,
 *     every edge is a cycle of length 2, and every other cycle is found in both directions.
 *   - A self-loop is a cycle of length 1, such as [4, 4].
 *   - A cycle is a sequence of vertices: parallel edges do not duplicate the cycles.
 *   - The cycles longer than `getMaxCycleLength` edges are not found, and nothing tells whether
 *     they exist.
 *   - The edges whose "src" or "dst" is not in the vertices make the graph invalid, which is not
 *     checked (see `GraphFrame`): the cycles through the missing vertices are not found.
 *
 * Costs: the number of paths, and so of cycles, can grow exponentially with the length, and every
 * iteration shuffles all the paths of the previous one. Keep `setMaxCycleLength` small on dense
 * graphs. The algorithm runs `Pregel`, with messages to the destination vertices only, so an
 * iteration joins the paths with the edges without shuffling the edges, and shuffles the extended
 * paths for the aggregation by the receiving vertex. Only the vertices that hold paths send them.
 * The edges, the paths and the found cycles are stored as configured by
 * "spark.graph.staticDataMode", as in `Pregel`: see `setWorkDir` for the DISK mode, the default,
 * and `setCheckpointInterval` for the MEMORY mode. Every iteration stores the found cycles again,
 * with the paths. An iteration runs the Spark jobs that store them, one job that checks whether a
 * path is left and, in the MEMORY mode, a lineage cut every `getCheckpointInterval` iterations
 * when it is positive. `Pregel` checkpoints its result, and then the cycles are checkpointed
 * again as one row each, following `setUseLocalCheckpoints` and `setIntermediateStorageLevel`,
 * and the first checkpoint is released. During this last step, the found cycles are stored twice.
 *
 * The result is a checkpoint that the caller owns. There is no method to release it explicitly:
 * drop the references to the result instead. A local checkpoint is freed when the result is
 * garbage-collected, and it is lost together with the executors that store it. The files of a
 * reliable checkpoint stay in the checkpoint directory of the `SparkContext` unless
 * "spark.cleaner.referenceTracking.cleanCheckpoints" is true.
 *
 * @since 4.5.0
 */
@Experimental
class DetectingCycles private[graph] (private val graph: GraphFrame) {

  import DetectingCycles._

  private var maxCycleLength: Int = DEFAULT_MAX_CYCLE_LENGTH

  private var checkpointInterval: Option[Int] = None

  private var workDir: Option[String] = None

  private var useLocalCheckpoints: Option[Boolean] = None

  private var intermediateStorageLevel: Option[StorageLevel] = None

  private var jobDescriptionPrefix: Option[String] = None

  private def sparkSession: SparkSession = graph.vertices.sparkSession

  /**
   * Sets the maximum length of the cycles, in edges (default: 10). A cycle of length k is found
   * in iteration k, so this is also the maximum number of iterations. The run stops earlier when
   * no path is left.
   *
   * @param value
   *   the maximum length of the cycles, positive
   * @return
   *   this instance, for chaining
   * @throws java.lang.IllegalArgumentException
   *   if `value` is not positive
   *
   * @since 4.5.0
   */
  def setMaxCycleLength(value: Int): this.type = {
    require(value > 0, s"maxCycleLength must be positive, but got $value.")
    maxCycleLength = value
    this
  }

  /**
   * Gets the maximum length of the cycles, in edges.
   *
   * @return
   *   the value set with `setMaxCycleLength`, or 10 if it is not set
   *
   * @since 4.5.0
   */
  def getMaxCycleLength: Int = maxCycleLength

  /**
   * Sets the checkpoint interval in iterations in the MEMORY mode of "spark.graph.staticDataMode"
   * (default: the "spark.graph.checkpointInterval" configuration). A non-positive value disables
   * checkpoints. Between two checkpoints, the query plans grow exponentially with the iterations,
   * so keep it small: see `Pregel.setCheckpointInterval`. It does nothing in the DISK mode.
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
    checkpointInterval.getOrElse(GraphConf.checkpointInterval(sparkSession))

  /**
   * Sets the working directory for the files of the DISK mode of "spark.graph.staticDataMode".
   * When it is not set, "spark.graph.workDir" is used and, if that is not set either, the
   * checkpoint directory of the `SparkContext`. Each run uses its own subdirectories and deletes
   * them before it returns. Reliable checkpoints are not affected: they always use the checkpoint
   * directory of the `SparkContext`.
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
   * Gets the working directory for the files of the DISK mode of "spark.graph.staticDataMode".
   *
   * @return
   *   the first that is set of: the directory set with `setWorkDir`, "spark.graph.workDir" and
   *   the checkpoint directory of the `SparkContext`; `None` if none of them is set
   *
   * @since 4.5.0
   */
  def getWorkDir: Option[String] = ParquetCheckpointer.workDir(sparkSession, workDir)

  /**
   * Sets whether to use local checkpoints instead of reliable checkpoints, for the result and, in
   * the MEMORY mode of "spark.graph.staticDataMode", for the paths (default: true if the
   * "spark.graph.checkpointMode" configuration is LOCAL). Local checkpoints are faster and do not
   * need the checkpoint directory of the `SparkContext`, but they are less reliable: the
   * checkpointed data is lost together with the executors that store it, for example on executor
   * failure or preemption, and reading it fails after that.
   *
   * @param value
   *   true for local checkpoints, false for reliable checkpoints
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
   * Gets whether local checkpoints are used instead of reliable checkpoints.
   *
   * @return
   *   the value set with `setUseLocalCheckpoints`, or the default from the configuration if it is
   *   not set
   *
   * @since 4.5.0
   */
  def getUseLocalCheckpoints: Boolean = useLocalCheckpoints.getOrElse(
    GraphConf.checkpointMode(sparkSession) == GraphConf.CheckpointMode.LOCAL)

  /**
   * Sets the storage level of the local checkpoints and, in the MEMORY mode of
   * "spark.graph.staticDataMode", of the intermediate data (default: the
   * "spark.graph.storageLevel" configuration or, if it is not set, the
   * "spark.sql.defaultCacheStorageLevel" configuration).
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
    intermediateStorageLevel.getOrElse(GraphConf.storageLevel(sparkSession))

  /**
   * Sets the prefix of the Spark job descriptions of this algorithm (default: "DetectingCycles").
   * The descriptions are shown in the Jobs and Stages pages of the Spark UI, so the progress of a
   * long run is visible without reading the driver logs. Distinct prefixes tell apart concurrent
   * runs in the same Spark application.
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
   *   the prefix set with `setJobDescriptionPrefix`, or "DetectingCycles" if it is not set
   *
   * @since 4.5.0
   */
  def getJobDescriptionPrefix: String =
    jobDescriptionPrefix.getOrElse(DEFAULT_JOB_DESCRIPTION_PREFIX)

  /**
   * Runs the algorithm. See the class documentation for the result and the costs. The Spark jobs
   * have descriptions such as "DetectingCycles: iteration 2 / 10" in the Spark UI, with the
   * prefix from `getJobDescriptionPrefix`. The job description of the caller is restored when the
   * method returns or throws.
   *
   * @return
   *   the checkpointed "cycle" column, one row per cycle
   * @throws org.apache.spark.SparkException
   *   `CHECKPOINT_DIRECTORY_NOT_SET` if no working directory is set in the DISK mode (see
   *   `setWorkDir`), or if `getUseLocalCheckpoints` is false and the checkpoint directory of the
   *   `SparkContext` is not set
   *
   * @since 4.5.0
   */
  @throws[SparkException]
  def run(): DataFrame = {
    // Reliable checkpoints would fail only after the work of the run.
    if (!getUseLocalCheckpoints && sparkSession.sparkContext.getCheckpointDir.isEmpty) {
      throw SparkCoreErrors.checkpointDirectoryHasNotBeenSetInSparkContextError()
    }
    GraphUtils.withRestoredJobDescription(sparkSession) {
      val state = runPregel()
      // `releaseResult` cannot free a checkpoint under a projection, so the cycles are
      // checkpointed on their own and the checkpoint of Pregel is released.
      var result: Option[DataFrame] = None
      try {
        GraphUtils.setJobDescription(sparkSession, getJobDescriptionPrefix, "projecting result")
        result = Some(
          GraphCheckpointer.checkpointResult(
            state.select(explode(col(CYCLES)).as(CYCLE)),
            getUseLocalCheckpoints,
            getIntermediateStorageLevel))
        result.get
      } finally {
        try {
          GraphCheckpointer.releaseResult(state)
        } catch {
          // The caller cannot release a result that is not returned.
          case e: Throwable =>
            result.foreach(GraphCheckpointer.releaseResult)
            throw e
        }
      }
    }
  }

  /** The Pregel state after the last iteration: "id", `PATHS` and `CYCLES`, checkpointed. */
  private def runPregel(): DataFrame = {
    val idType = graph.vertices.schema(ID).dataType
    val pathsType: DataType = ArrayType(ArrayType(idType))
    val noPaths = array().cast(pathsType)
    def start(path: Column): Column = element_at(path, 1)

    // A path goes on only to vertices greater than its start, so that it starts at the smallest
    // vertex of its cycle, and it reaches its start again only as a cycle. The sender drops the
    // other paths through the receiver, so that they are not shuffled. An empty array is NULL, so
    // that it is not sent.
    val receiver = Pregel.dst(ID)
    val sent = filter(
      Pregel.src(PATHS),
      path =>
        start(path) === receiver ||
          (start(path) < receiver && !array_contains(path, receiver)))
    val message = when(size(sent) > 0, sent)

    // The received paths that start at the vertex are its cycles; the others go on. Both get the
    // vertex as their last element.
    val received = coalesce(Pregel.msg, noPaths)
    def extended(isCycle: Boolean): Column = transform(
      filter(received, path => if (isCycle) start(path) === col(ID) else start(path) =!= col(ID)),
      path => concat(path, array(col(ID))))
    val newPaths = extended(isCycle = false).cast(pathsType)
    val newCycles = extended(isCycle = true)

    // Distinct edges make the paths, and so the cycles, distinct.
    val edges = graph.edges.select(col(SRC), col(DST)).distinct()
    val pregel = GraphFrame(graph.vertices.select(col(ID)), edges).pregel
      .withVertexColumn(PATHS, array(array(col(ID))).cast(pathsType), newPaths)
      .withVertexColumn(
        CYCLES,
        noPaths,
        when(size(newCycles) > 0, concat(col(CYCLES), newCycles))
          .otherwise(col(CYCLES))
          .cast(pathsType))
      .sendMsgToDst(message)
      .aggMsgs(flatten(collect_list(Pregel.msg)))
      // Only the vertices with paths send them, and the run stops when no path is left.
      .setSkipMessagesFromNonActiveVertices(true)
      .setStopIfAllNonActiveVertices(true)
      .setInitialActiveVertexExpression(lit(true))
      .setUpdateActiveVertexExpression(size(newPaths) > 0)
      .setMaxIter(maxCycleLength)
      .setCheckpointInterval(getCheckpointInterval)
      .setUseLocalCheckpoints(getUseLocalCheckpoints)
      .setIntermediateStorageLevel(getIntermediateStorageLevel)
      .setJobDescriptionPrefix(getJobDescriptionPrefix)
    workDir.foreach(pregel.setWorkDir)
    pregel.run()
  }
}

private object DetectingCycles {

  private val DEFAULT_JOB_DESCRIPTION_PREFIX: String = "DetectingCycles"

  private val DEFAULT_MAX_CYCLE_LENGTH: Int = 10

  private val CYCLE: String = "cycle"

  private val PATHS: String = "paths"

  private val CYCLES: String = "cycles"
}
