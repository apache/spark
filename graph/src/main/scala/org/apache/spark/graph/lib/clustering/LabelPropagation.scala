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

package org.apache.spark.graph.lib.clustering

import java.util.Locale

import org.apache.spark.SparkException
import org.apache.spark.annotation.Experimental
import org.apache.spark.errors.SparkCoreErrors
import org.apache.spark.graph.{GraphErrors, GraphFrame, GraphUtils, GraphXAdapter, IndexedGraph}
import org.apache.spark.graph.GraphFrame.{DST, ID, SRC}
import org.apache.spark.graph.GraphXAdapter.Attr
import org.apache.spark.graph.lib.Pregel
import org.apache.spark.graphx.{lib => graphxlib}
import org.apache.spark.sql.{AnalysisException, Column, DataFrame, Encoders, SparkSession}
import org.apache.spark.sql.functions.{coalesce, col, expr, mode}
import org.apache.spark.sql.graph.{GraphCheckpointer, GraphConf, ParquetCheckpointer}
import org.apache.spark.storage.StorageLevel

/**
 * :: Experimental :: Label propagation (LPA): communities of the vertices, ignoring the edge
 * directions, from Raghavan, Albert and Kumara, "Near linear time algorithm to detect community
 * structures in large-scale networks", Physical Review E 76, 2007.
 *
 * Every vertex starts with a label: its own ID, or its initial label (see `setInitialLabels`). In
 * every iteration, every vertex takes the most frequent label among its neighbors, the smallest
 * one if several labels are the most frequent. A vertex without neighbors keeps its label. All
 * the vertices are updated together from the labels of the previous iteration (synchronous label
 * propagation), which is the community detection (CDLP) of the LDBC Graphalytics benchmark.
 *
 * Neighbors: every edge counts for both of its vertices, so a vertex counts the labels of its
 * in-neighbors and of its out-neighbors. A neighbor counts once per edge: a neighbor linked by
 * edges in both directions, or by parallel edges, counts several times, and a self-loop counts
 * the vertex's own label twice. Deduplicate the edges first if that matters.
 *
 * The result has two columns only, "id" and "label", one row per vertex, and "label" has the type
 * of the vertex IDs. The vertices with the same label form a community. Join the vertex columns
 * with `GraphFrame.joinVertices` when needed.
 *
 * Convergence: the run stops after `setMaxIter` iterations. Synchronous label propagation does
 * not always converge: the labels can oscillate forever, for example between the two sides of a
 * bipartite graph, and they often keep changing at the borders of the communities. So the
 * convergence is not checked by default; `setCheckConvergence(true)` stops the run earlier when
 * no label changes, at the cost of the Spark jobs that check the labels in every iteration. The
 * algorithm can also end with trivial communities, such as one community for a whole connected
 * component.
 *
 * Incremental runs: `setInitialLabels` starts from given labels, for example the result of a
 * previous run joined to the vertices of a changed graph, instead of the vertex IDs. The vertices
 * without an initial label start with their own ID.
 *
 * Edges whose "src" or "dst" is not in the vertices make the graph invalid, which is not checked
 * (see `GraphFrame`). With "graphframes", their labels are not sent to the missing vertices,
 * which are not in the result. With "graphx", the result is undefined for them.
 *
 * Algorithms (`setAlgorithm`):
 *   - "graphframes", the default: DataFrame operations, with `Pregel`. The labels are sent in
 *     both directions from the source of every edge of `GraphFrame.asUndirected()`, so an
 *     iteration joins the labels with the edges, without shuffling them, and shuffles the labels
 *     for the aggregation by the receiving vertex. The edges and the labels are stored as
 *     configured by "spark.graph.staticDataMode", as in `Pregel`: see `setWorkDir` for the DISK
 *     mode, the default, and `setCheckpointInterval` for the MEMORY mode. An iteration runs the
 *     Spark jobs that store the labels and, in the MEMORY mode, a lineage cut every
 *     `getCheckpointInterval` iterations when it is positive. With `setCheckConvergence(true)`,
 *     every iteration before the last one that `setMaxIter` allows also runs the Spark jobs that
 *     check whether a label changed.
 *   - "graphx": GraphX, which is usually faster on small graphs. It does not support
 *     `setInitialLabels` and `setCheckConvergence(true)`, and it fails if
 *     "spark.graphx.pregel.checkpointInterval" is set to a value other than -1, because GraphX
 *     checkpoints would leave cached RDDs behind. Non-integral vertex IDs are mapped to long IDs
 *     first, and the labels are the original IDs again in the result, but the ties are broken by
 *     the smallest long ID then, not by the smallest original ID, so the labels also depend on
 *     "spark.sql.shuffle.partitions", which sets the long IDs. The long IDs, for non-integral
 *     vertex IDs, and the result of GraphX are Parquet files in the working directory (see
 *     `setWorkDir`), whatever "spark.graph.staticDataMode" is. The cached RDDs of GraphX are
 *     released when the run returns.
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
class LabelPropagation private[graph] (private val graph: GraphFrame) {

  import LabelPropagation._

  private var algorithm: String = ALGO_GRAPHFRAMES

  private var maxIter: Int = DEFAULT_MAX_ITER

  private var initialLabels: Option[Column] = None

  private var checkConvergence: Boolean = false

  private var checkpointInterval: Option[Int] = None

  private var workDir: Option[String] = None

  private var useLocalCheckpoints: Option[Boolean] = None

  private var intermediateStorageLevel: Option[StorageLevel] = None

  private var jobDescriptionPrefix: Option[String] = None

  private def sparkSession: SparkSession = graph.vertices.sparkSession

  /**
   * Sets the algorithm. See the class documentation for the algorithms and their costs.
   *
   * Supported values, case insensitive: "graphframes" (the default) and "graphx".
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
   *   the algorithm set with `setAlgorithm`, in lower case, or "graphframes" if it is not set
   *
   * @since 4.5.0
   */
  def getAlgorithm: String = algorithm

  /**
   * Sets the number of iterations (default: 10). Without `setCheckConvergence(true)`, the run
   * always runs this number of iterations.
   *
   * @param value
   *   the number of iterations, positive
   * @return
   *   this instance, for chaining
   * @throws java.lang.IllegalArgumentException
   *   if `value` is not positive
   *
   * @since 4.5.0
   */
  def setMaxIter(value: Int): this.type = {
    require(value > 0, s"maxIter must be positive, but got $value.")
    maxIter = value
    this
  }

  /**
   * Gets the number of iterations.
   *
   * @return
   *   the value set with `setMaxIter`, or 10 if it is not set
   *
   * @since 4.5.0
   */
  def getMaxIter: Int = maxIter

  /**
   * Sets the initial labels (default: none, every vertex starts with its own ID). A vertex whose
   * initial label is NULL starts with its own ID. For example, to continue from the result
   * `previous` of an earlier run after the graph changed:
   * {{{
   *   g.joinVertices(previous.withColumnRenamed("label", "previous"))
   *     .labelPropagation
   *     .setInitialLabels(col("previous"))
   *     .run()
   * }}}
   *
   * Only "graphframes" supports it: `run()` fails with "graphx".
   *
   * @param value
   *   an expression over the vertex columns, of the type of the vertex IDs
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setInitialLabels(value: Column): this.type = {
    initialLabels = Some(value)
    this
  }

  /**
   * Sets the initial labels, as a SQL expression, for example "previous". See the overloaded
   * method documentation for more details.
   *
   * @param value
   *   a SQL expression over the vertex columns, of the type of the vertex IDs
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setInitialLabels(value: String): this.type = setInitialLabels(expr(value))

  /**
   * Sets whether the run stops when an iteration changes no label (default: false). Synchronous
   * label propagation does not always converge, so with true, the run still stops after
   * `getMaxIter` iterations. Checking the labels runs Spark jobs in every iteration before the
   * last one, which read the stored labels.
   *
   * Only "graphframes" supports true: `run()` fails with "graphx".
   *
   * @param value
   *   whether to stop when no label changes
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setCheckConvergence(value: Boolean): this.type = {
    checkConvergence = value
    this
  }

  /**
   * Gets whether the run stops when an iteration changes no label.
   *
   * @return
   *   the value set with `setCheckConvergence`, or false if it is not set
   *
   * @since 4.5.0
   */
  def getCheckConvergence: Boolean = checkConvergence

  /**
   * Sets the checkpoint interval in iterations of "graphframes" in the MEMORY mode of
   * "spark.graph.staticDataMode" (default: the "spark.graph.checkpointInterval" configuration). A
   * non-positive value disables checkpoints. Between two checkpoints, the query plans grow
   * exponentially with the iterations, so keep it small: see `Pregel.setCheckpointInterval`. It
   * does nothing in the DISK mode and with "graphx".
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
   * Sets the working directory for the Parquet files of the algorithm: those of "graphx", and
   * those of "graphframes" in the DISK mode of "spark.graph.staticDataMode". When it is not set,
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
  def getWorkDir: Option[String] = ParquetCheckpointer.workDir(sparkSession, workDir)

  /**
   * Sets whether to use local checkpoints instead of reliable checkpoints, for the result and,
   * with "graphframes" in the MEMORY mode of "spark.graph.staticDataMode", for the labels
   * (default: true if the "spark.graph.checkpointMode" configuration is LOCAL). Local checkpoints
   * are faster and do not need the checkpoint directory of the `SparkContext`, but they are less
   * reliable: the checkpointed data is lost together with the executors that store it, for
   * example on executor failure or preemption, and reading it fails after that.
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
   * Sets the storage level of the local checkpoints and, with "graphframes" in the MEMORY mode of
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
   * Sets the prefix of the Spark job descriptions of this algorithm (default:
   * "LabelPropagation"). The descriptions are shown in the Jobs and Stages pages of the Spark UI,
   * so the progress of a long run is visible without reading the driver logs. Distinct prefixes
   * tell apart concurrent runs in the same Spark application.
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
   *   the prefix set with `setJobDescriptionPrefix`, or "LabelPropagation" if it is not set
   *
   * @since 4.5.0
   */
  def getJobDescriptionPrefix: String =
    jobDescriptionPrefix.getOrElse(DEFAULT_JOB_DESCRIPTION_PREFIX)

  /**
   * Runs the algorithm. See the class documentation for the result and the costs. The Spark jobs
   * have descriptions such as "LabelPropagation: iteration 2 / 10" or "LabelPropagation: graphx"
   * in the Spark UI, with the prefix from `getJobDescriptionPrefix`. The job description of the
   * caller is restored when the method returns or throws.
   *
   * The parameters are checked before any Spark job runs.
   *
   * @return
   *   the checkpointed "id" and "label" columns, one row per vertex
   * @throws java.lang.IllegalArgumentException
   *   if the algorithm is "graphx" and initial labels are set, `getCheckConvergence` is true or
   *   "spark.graphx.pregel.checkpointInterval" is set to a value other than -1
   * @throws org.apache.spark.sql.AnalysisException
   *   if the initial labels cannot be resolved; `GRAPH_PARAMETER_TYPE_MISMATCH` if they do not
   *   have the type of the vertex IDs
   * @throws org.apache.spark.SparkException
   *   `CHECKPOINT_DIRECTORY_NOT_SET` if no working directory is set when files are needed (see
   *   `setWorkDir`), or if `getUseLocalCheckpoints` is false and the checkpoint directory of the
   *   `SparkContext` is not set
   *
   * @since 4.5.0
   */
  @throws[AnalysisException]
  @throws[SparkException]
  def run(): DataFrame = {
    if (algorithm == ALGO_GRAPHX) {
      require(
        initialLabels.isEmpty,
        s"The algorithm '$ALGO_GRAPHX' does not support initial labels. " +
          s"Use the algorithm '$ALGO_GRAPHFRAMES'.")
      require(
        !checkConvergence,
        s"The algorithm '$ALGO_GRAPHX' does not support the convergence check. " +
          s"Use the algorithm '$ALGO_GRAPHFRAMES'.")
      val pregelInterval = sparkSession.sparkContext.getReadOnlyConf
        .getInt(GraphXAdapter.PREGEL_CHECKPOINT_INTERVAL, -1)
      require(
        pregelInterval == -1,
        s"The algorithm '$ALGO_GRAPHX' does not support " +
          s"${GraphXAdapter.PREGEL_CHECKPOINT_INTERVAL} = $pregelInterval: GraphX checkpoints " +
          "would leave cached RDDs behind. Remove the setting or set it to -1, or use the " +
          s"algorithm '$ALGO_GRAPHFRAMES'.")
    }
    // Reliable checkpoints would fail only after the work of the run.
    if (!getUseLocalCheckpoints && sparkSession.sparkContext.getCheckpointDir.isEmpty) {
      throw SparkCoreErrors.checkpointDirectoryHasNotBeenSetInSparkContextError()
    }
    algorithm match {
      case ALGO_GRAPHFRAMES =>
        val vertices = initialVertices()
        GraphUtils.withRestoredJobDescription(sparkSession)(runGraphFrames(vertices))
      case ALGO_GRAPHX =>
        GraphUtils.withRestoredJobDescription(sparkSession)(runGraphX())
    }
  }

  /**
   * The vertex IDs and, with initial labels, the initial labels as `INITIAL_LABEL`. Analyzes the
   * initial labels without running a Spark job, so wrong expressions fail first.
   */
  private def initialVertices(): DataFrame = initialLabels match {
    case None => graph.vertices.select(col(ID))
    case Some(labels) =>
      val vertices = graph.vertices.select(col(ID), labels.as(INITIAL_LABEL))
      val idType = vertices.schema(ID).dataType
      val labelType = vertices.schema(INITIAL_LABEL).dataType
      if (labelType != idType) {
        throw GraphErrors.parameterTypeMismatchError(
          "initial label expression",
          OPERATION,
          labelType,
          idType)
      }
      vertices
  }

  private def runGraphFrames(vertices: DataFrame): DataFrame = {
    val label = col(LABEL)
    val initial = if (initialLabels.isEmpty) col(ID) else coalesce(col(INITIAL_LABEL), col(ID))
    // The vertices without messages have no neighbors and keep their labels.
    val updated = coalesce(Pregel.msg, label)
    // Only the source vertex state is joined: see the performance notes of Pregel.
    val edges = graph.edges.select(col(SRC), col(DST))
    val pregel = GraphFrame(vertices, edges)
      .asUndirected()
      .pregel
      .withVertexColumn(LABEL, initial, updated)
      .sendMsgToDst(Pregel.src(LABEL))
      // The most frequent label, the smallest one among the ties.
      .aggMsgs(mode(Pregel.msg, deterministic = true))
      .setMaxIter(maxIter)
      .setStopIfAllNonActiveVertices(checkConvergence)
      .setUpdateActiveVertexExpression(updated =!= label)
      .setCheckpointInterval(getCheckpointInterval)
      .setUseLocalCheckpoints(getUseLocalCheckpoints)
      .setIntermediateStorageLevel(getIntermediateStorageLevel)
      .setJobDescriptionPrefix(getJobDescriptionPrefix)
    workDir.foreach(pregel.setWorkDir)
    pregel.run()
  }

  private def runGraphX(): DataFrame = {
    val spark = sparkSession
    val prefix = getJobDescriptionPrefix
    val steps = maxIter
    val idType = graph.vertices.schema(ID).dataType
    val checkpointer = ParquetCheckpointer(spark, ALGORITHM, workDir)
    var result: Option[DataFrame] = None
    try {
      GraphUtils.setJobDescription(spark, prefix, ALGO_GRAPHX)
      val labels = if (IndexedGraph.INTEGRAL_ID_TYPES.contains(idType)) {
        // The long IDs are the vertex IDs.
        GraphXAdapter
          .run(graph, checkpointer, Attr.unit, Attr.unit, LABEL, Encoders.scalaLong) { gx =>
            graphxlib.LabelPropagation.run(gx, steps).vertices
          }
          .select(col(ID), col(LABEL).cast(idType).as(LABEL))
      } else {
        // The labels are long IDs of vertices: map them back to the IDs of these vertices.
        val stored = GraphXAdapter.run(
          graph,
          checkpointer,
          Attr.unit,
          Attr.unit,
          LONG_LABEL,
          Encoders.tuple(Encoders.scalaLong, Encoders.scalaLong)) { gx =>
          graphxlib.LabelPropagation
            .run(gx, steps)
            .vertices
            .map { case (vertex, label) => (vertex, (vertex, label)) }
        }
        val longIds =
          stored.select(col(ID).as(LABEL), col(LONG_LABEL).getField("_1").as(LONG_ID))
        stored
          .select(col(ID), col(LONG_LABEL).getField("_2").as(LONG_ID))
          .join(longIds, LONG_ID)
          .select(col(ID), col(LABEL))
      }
      GraphUtils.setJobDescription(spark, prefix, "materializing final result")
      result = Some(
        GraphCheckpointer
          .checkpointResult(labels, getUseLocalCheckpoints, getIntermediateStorageLevel))
      result.get
    } finally {
      try {
        checkpointer.close()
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
 * :: Experimental :: The names of the label propagation algorithms.
 *
 * @since 4.5.0
 */
@Experimental
object LabelPropagation {

  /**
   * The algorithm on DataFrame operations: "graphframes". See `LabelPropagation`.
   *
   * @since 4.5.0
   */
  val ALGO_GRAPHFRAMES: String = "graphframes"

  /**
   * The algorithm on GraphX: "graphx". See `LabelPropagation`.
   *
   * @since 4.5.0
   */
  val ALGO_GRAPHX: String = "graphx"

  private val SUPPORTED_ALGORITHMS: Seq[String] = Seq(ALGO_GRAPHFRAMES, ALGO_GRAPHX)

  private val OPERATION: String = "labelPropagation"

  private val ALGORITHM: String = "label-propagation"

  private val DEFAULT_JOB_DESCRIPTION_PREFIX: String = "LabelPropagation"

  private val DEFAULT_MAX_ITER: Int = 10

  private val LABEL: String = "label"

  private val INITIAL_LABEL: String = "_initial_label"

  private val LONG_LABEL: String = "_long_label"

  private val LONG_ID: String = "_long_id"
}
