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
import org.apache.spark.graph.{GraphErrors, GraphFrame, GraphUtils}
import org.apache.spark.graph.GraphFrame.{DST, ID, SRC}
import org.apache.spark.graph.lib.AggregateNeighbors.{dstAttr, edgeAttr}
import org.apache.spark.sql.{AnalysisException, Column, DataFrame, SparkSession}
import org.apache.spark.sql.functions.{array, array_append, array_contains, coalesce, col, expr, lit}
import org.apache.spark.sql.graph.{GraphCheckpointer, GraphConf, ParquetCheckpointer}
import org.apache.spark.storage.StorageLevel

/**
 * :: Experimental :: All simple paths between the selected vertices.
 *
 * This algorithm enumerates the paths of at most `maxPathLength` edges from the vertices matching
 * `setFromExpr` to the vertices matching `setToExpr`. A path is simple: it does not visit a
 * vertex more than once. For example, with the edges A-B, B-C, A-D, D-C and B-A, the paths from
 * "A" to "C" are A-B-C and A-D-C, but not A-B-A-D-C. The graph can be traversed as directed or
 * undirected.
 *
 * The result has the columns:
 *   - `path`: the array of vertex IDs in traversal order, from the start to the target
 *   - `len`: the number of edges in the path, an integer
 *
 * For example:
 * {{{
 *   g.allPaths
 *     .setFromExpr(col("id") === "A")
 *     .setToExpr(col("id") === "C")
 *     .setMaxPathLength(4)
 *     .run()
 * }}}
 *
 * Important facts about the result:
 *   - There is one row for each path, that is, for each sequence of vertices. Parallel edges, and
 *     the edges that exist in both directions of an undirected traversal, do not duplicate the
 *     paths.
 *   - A path ends at the first target: it does not continue through a target to other targets.
 *     For example, with the edges A-B and B-C and the targets B and C, the only path from A is
 *     A-B.
 *   - A vertex that matches both the start and the target conditions gives no path from itself to
 *     itself, but it is still a target of the paths from the other start vertices.
 *   - Self-loops are ignored, and a path never goes through a vertex that is not in
 *     `GraphFrame.vertices`, even if the edges reference it.
 *   - The start and the target conditions and the edge filter are evaluated more than once, so
 *     they must be deterministic: with `rand()`, for example, the result is undefined.
 *
 * The number of paths can grow exponentially with `setMaxPathLength`, and a high value can
 * enumerate almost all the simple paths between the selected vertices. Restrict the paths with
 * the conditions and the edge filter, and keep the maximum length small.
 *
 * Costs: the algorithm runs `AggregateNeighbors`, with at least one join and a few Spark jobs for
 * every hop. The walks of every hop follow the "spark.graph.staticDataMode",
 * "spark.graph.checkpointMode" and "spark.graph.checkpointInterval" configurations.
 * `AggregateNeighbors` checkpoints the found paths, and then AllPaths checkpoints them again with
 * only the result columns, following `setUseLocalCheckpoints` and `setIntermediateStorageLevel`,
 * and releases the first checkpoint. During this last step, all the found paths are stored twice.
 * All the jobs have the prefix from `getJobDescriptionPrefix`. The result does not depend on the
 * released data: see `run` for how to release it.
 *
 * @since 4.5.0
 */
@Experimental
class AllPaths private[graph] (private val graph: GraphFrame) {

  import AllPaths._

  private var fromCondition: Option[Column] = None

  private var toCondition: Option[Column] = None

  private var maxLength: Int = 5

  private var edgeCondition: Option[Column] = None

  private var isDirected: Boolean = true

  private var workDir: Option[String] = None

  private var useLocalCheckpoints: Option[Boolean] = None

  private var intermediateStorageLevel: Option[StorageLevel] = None

  private var jobDescriptionPrefix: Option[String] = None

  private def sparkSession: SparkSession = graph.vertices.sparkSession

  /**
   * Sets the boolean column that selects the starting vertices. NULL is the same as false.
   *
   * @param value
   *   a boolean expression over the vertex columns that selects the start vertices
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setFromExpr(value: Column): this.type = {
    fromCondition = Some(value)
    this
  }

  /**
   * Sets the SQL expression (a string) that selects the starting vertices. NULL is the same as
   * false.
   *
   * @param value
   *   a SQL expression over the vertex columns that selects the start vertices
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setFromExpr(value: String): this.type = setFromExpr(expr(value))

  /**
   * Sets the boolean column that selects the destination vertices. NULL is the same as false.
   *
   * @param value
   *   a boolean expression over the vertex columns that selects the target vertices
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setToExpr(value: Column): this.type = {
    toCondition = Some(value)
    this
  }

  /**
   * Sets the SQL expression (a string) that selects the destination vertices. NULL is the same as
   * false.
   *
   * @param value
   *   a SQL expression over the vertex columns that selects the target vertices
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setToExpr(value: String): this.type = setToExpr(expr(value))

  /**
   * Sets the maximum number of hops. The number of paths can grow exponentially with
   * `maxPathLength`, and a high value can enumerate almost all the simple paths between the
   * selected vertices. Use with caution.
   *
   * @param value
   *   the maximum number of edges in a path, greater than 0. The default is 5
   * @return
   *   this instance, for chaining
   * @throws java.lang.IllegalArgumentException
   *   if `value` is not positive
   *
   * @since 4.5.0
   */
  def setMaxPathLength(value: Int): this.type = {
    require(value > 0, s"maxPathLength must be greater than 0, but got $value.")
    maxLength = value
    this
  }

  /**
   * Sets the edge filter that excludes edges from the paths. It can reference only the edge
   * columns, and an edge where it is NULL is excluded.
   *
   * @param value
   *   a boolean expression over the edge columns that selects the edges the paths may use
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setEdgeFilter(value: Column): this.type = {
    edgeCondition = Some(value)
    this
  }

  /**
   * Sets the edge filter that excludes edges from the paths. It can reference only the edge
   * columns, and an edge where it is NULL is excluded.
   *
   * @param value
   *   a SQL expression over the edge columns that selects the edges the paths may use
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setEdgeFilter(value: String): this.type = setEdgeFilter(expr(value))

  /**
   * Sets whether the graph is directed or undirected. Keep in mind that an undirected traversal
   * duplicates all the edges: the edge filter is applied first, and then a reversed copy of every
   * remaining edge is added. Parallel edges and edges that already exist in both directions do
   * not duplicate the paths.
   *
   * The paths are the same as with `g.asUndirected()` when the edge filter does not depend on the
   * direction of the edge. A filter on "src" or "dst" can give other paths: with the edge X to B
   * and the filter "src != 'X'", this method excludes the edge in both directions, while
   * `g.asUndirected()` keeps its reversed copy from B to X, where "src" is B.
   *
   * @param value
   *   true to follow the edges only from "src" to "dst", false to follow them in both directions.
   *   The default is true
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setIsDirected(value: Boolean): this.type = {
    isDirected = value
    this
  }

  /**
   * Sets the working directory for the files of the DISK mode of "spark.graph.staticDataMode".
   * When it is not set, "spark.graph.workDir" is used and, if that is not set either, the
   * checkpoint directory of the `SparkContext`. Each run uses its own subdirectory and deletes it
   * before it returns. Reliable checkpoints of "spark.graph.checkpointMode" are not affected:
   * they always use the checkpoint directory of the `SparkContext`.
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
   * Sets whether the result is a local checkpoint instead of a reliable checkpoint (default: true
   * if the "spark.graph.checkpointMode" configuration is LOCAL). It applies only to the result:
   * the walks of every hop follow the configuration. A local checkpoint is faster and does not
   * need the checkpoint directory of the `SparkContext`, but it is less reliable: the result is
   * lost together with the executors that store it, for example on executor failure or
   * preemption, and reading it fails after that.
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
    GraphConf.checkpointMode(sparkSession) == GraphConf.CheckpointMode.LOCAL)

  /**
   * Sets the storage level of the result when it is a local checkpoint (default: the
   * "spark.graph.storageLevel" configuration or, if it is not set, the
   * "spark.sql.defaultCacheStorageLevel" configuration). It applies only to the result: the walks
   * of every hop follow the configuration.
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
    intermediateStorageLevel.getOrElse(GraphConf.storageLevel(sparkSession))

  /**
   * Sets the prefix of the Spark job descriptions of this algorithm (default: "AllPaths"). The
   * descriptions are shown in the Jobs and Stages pages of the Spark UI, so the progress of a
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
   *   the prefix set with `setJobDescriptionPrefix`, or "AllPaths" if it is not set
   *
   * @since 4.5.0
   */
  def getJobDescriptionPrefix: String =
    jobDescriptionPrefix.getOrElse(DEFAULT_JOB_DESCRIPTION_PREFIX)

  /**
   * Runs the algorithm. The Spark jobs have descriptions such as "AllPaths: iteration 2 / 5" in
   * the Spark UI, with the prefix from `getJobDescriptionPrefix`. The job description of the
   * caller is restored when the method returns or throws.
   *
   * Directories: a reliable checkpoint needs the checkpoint directory of the `SparkContext`.
   * Every run needs it if `getUseLocalCheckpoints` is false, and also in the RELIABLE mode of
   * "spark.graph.checkpointMode", which the walks of every hop follow. In the DISK mode of
   * "spark.graph.staticDataMode", the default, a run also needs a working directory: see
   * `setWorkDir`.
   *
   * Be aware that the result of this algorithm is materialized and checkpointed, as a local or a
   * reliable checkpoint: see `setUseLocalCheckpoints`. There is no method to release it
   * explicitly: drop the references to the result instead. A local checkpoint is freed when the
   * result is garbage-collected, and it is lost together with the executors that store it. The
   * files of a reliable checkpoint stay in the checkpoint directory of the `SparkContext` unless
   * "spark.cleaner.referenceTracking.cleanCheckpoints" is true.
   *
   * @return
   *   the checkpointed paths, with the columns "path" and "len"
   * @throws org.apache.spark.SparkIllegalArgumentException
   *   if `setFromExpr` or `setToExpr` is not set
   * @throws org.apache.spark.sql.AnalysisException
   *   if the start or the target condition cannot be resolved against the vertex columns, or the
   *   edge filter against the edge columns
   * @throws org.apache.spark.SparkException
   *   `CHECKPOINT_DIRECTORY_NOT_SET` if a reliable checkpoint is needed and the checkpoint
   *   directory of the `SparkContext` is not set, or no working directory is set when the DISK
   *   mode stores the edges
   *
   * @since 4.5.0
   */
  @throws[AnalysisException]
  @throws[SparkException]
  def run(): DataFrame = {
    val from = fromCondition.getOrElse(
      throw GraphErrors.missingParameterError(OPERATION, "a start condition", Seq("setFromExpr")))
    val to = toCondition.getOrElse(
      throw GraphErrors.missingParameterError(OPERATION, "a target condition", Seq("setToExpr")))
    GraphUtils.withRestoredJobDescription(sparkSession)(search(from, to))
  }

  /** The paths, checkpointed. */
  private def search(from: Column, to: Column): DataFrame = {
    // Only the IDs and the evaluated conditions go to the walks, so the vertex and edge columns
    // cannot conflict with the accumulator, and every hop joins the smallest rows. The target flag
    // is never NULL for a vertex, so a NULL flag after the hop means that the vertex is missing.
    val vertices =
      graph.vertices.select(col(ID), from.as(IS_START), coalesce(to, lit(false)).as(IS_TARGET))
    val edges = edgeCondition.fold(graph.edges)(graph.edges.filter).select(col(SRC), col(DST))
    val links = if (isDirected) {
      edges
    } else {
      edges.union(edges.select(col(DST).as(SRC), col(SRC).as(DST)))
    }
    // Distinct links make the walks, and so the paths, distinct.
    val next = edgeAttr(DST)
    val visited = array_contains(col(PATH), next)
    val walks = GraphFrame(vertices, links.distinct()).aggregateNeighbors
      .setStartingVertices(col(IS_START))
      // The walks store only what the expressions below read: the ID of the next vertex from the
      // edge, and the target flag from the vertex.
      .setRequiredEdgeAttributes(Seq(DST))
      .setRequiredVertexAttributes(Seq(IS_TARGET))
      .addAccumulator(PATH, array(col(ID)), array_append(col(PATH), next))
      // A walk through a missing vertex stops: an invalid graph must not grow the walks until
      // `maxPathLength`.
      .setStoppingCondition(visited || dstAttr(IS_TARGET).isNull)
      // A start that is also a target must not end its own walk as a cycle.
      .setTargetCondition(dstAttr(IS_TARGET) && !visited)
      .setMaxHops(maxLength)
      .setRemoveLoops(true)
      .setJobDescriptionPrefix(getJobDescriptionPrefix)
    workDir.foreach(walks.setWorkDir)
    val checkpointedWalks = walks.run()

    // `releaseResult` cannot free a checkpoint under a projection, so the projection is
    // checkpointed on its own and the checkpoint of the walks is released.
    var result: Option[DataFrame] = None
    try {
      GraphUtils.setJobDescription(sparkSession, getJobDescriptionPrefix, "projecting result")
      result = Some(
        GraphCheckpointer.checkpointResult(
          checkpointedWalks.select(col(PATH), col(HOP).as(LEN)),
          getUseLocalCheckpoints,
          getIntermediateStorageLevel))
      result.get
    } finally {
      try {
        GraphCheckpointer.releaseResult(checkpointedWalks)
      } catch {
        // The caller cannot release a result that is not returned.
        case e: Throwable =>
          result.foreach(GraphCheckpointer.releaseResult)
          throw e
      }
    }
  }
}

private object AllPaths {

  private val OPERATION: String = "allPaths"

  private val DEFAULT_JOB_DESCRIPTION_PREFIX: String = "AllPaths"

  private val PATH: String = "path"

  private val LEN: String = "len"

  private val HOP: String = "hop"

  private val IS_START: String = "is_start"

  private val IS_TARGET: String = "is_target"
}
