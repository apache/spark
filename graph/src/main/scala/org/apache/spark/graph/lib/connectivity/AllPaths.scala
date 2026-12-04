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
import org.apache.spark.graph.lib.AggregateNeighbors.dstAttr
import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions.{array, array_append, array_contains, col, expr}
import org.apache.spark.sql.graph.GraphCheckpointer

/**
 * :: Experimental :: All simple paths between the selected vertices.
 *
 * This algorithm enumerates the paths of at most `maxPathLength` edges from the vertices matching
 * `fromExpr` to the vertices matching `toExpr`. A path is simple: it does not visit a vertex more
 * than once. For example, with the edges A-B, B-C, A-D, D-C and B-A, the paths from "A" to "C"
 * are A-B-C and A-D-C, but not A-B-A-D-C. The graph can be traversed as directed or undirected.
 *
 * The result has the columns:
 *   - `path`: the array of vertex IDs in traversal order, from the start to the target
 *   - `len`: the number of edges in the path, an integer
 *
 * For example:
 * {{{
 *   g.allPaths.fromExpr(col("id") === "A").toExpr(col("id") === "C").maxPathLength(4).run()
 * }}}
 *
 * TODO(docs): document the facts below.
 *   - The number of simple paths can grow exponentially with `maxPathLength`: a value of the
 *     scale of the graph diameter can enumerate almost all the simple paths of the graph.
 *   - One row per vertex sequence: parallel edges, and edges in both directions of an undirected
 *     traversal, do not duplicate the paths.
 *   - A path ends at the first target: it does not continue through a target to other targets.
 *   - A vertex that matches both `fromExpr` and `toExpr` gives no path from itself to itself.
 *   - Self-loops and edges to vertices that are not in `GraphFrame.vertices` are ignored.
 *   - Runs `AggregateNeighbors`: same costs, configurations ("spark.graph.staticDataMode",
 *     "spark.graph.checkpointMode", "spark.graph.checkpointInterval") and job descriptions, with
 *     the prefix "AllPaths". The result is checkpointed: see `run` for how it is released.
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
  def fromExpr(value: Column): this.type = {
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
  def fromExpr(value: String): this.type = fromExpr(expr(value))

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
  def toExpr(value: Column): this.type = {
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
  def toExpr(value: String): this.type = toExpr(expr(value))

  /**
   * Sets the maximum number of hops. The number of paths can grow exponentially with
   * `maxPathLength`, and a high value can enumerate almost all the simple paths between the
   * selected vertices. Use with caution.
   *
   * @param value
   *   the maximum number of edges in a path, greater than 0. The default is 5
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def maxPathLength(value: Int): this.type = {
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
  def edgeFilter(value: Column): this.type = {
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
  def edgeFilter(value: String): this.type = edgeFilter(expr(value))

  /**
   * Sets whether the graph is directed or undirected. Keep in mind that this duplicates all the
   * edges and gives the same paths as calling `g.asUndirected()`. The edge filter is applied
   * before the reversal, and parallel edges and edges that already exist in both directions do
   * not duplicate the paths.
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
   * Runs the algorithm. Be aware that the result of this algorithm is materialized and
   * checkpointed, following "spark.graph.checkpointMode". There is no method to release it
   * explicitly: drop the references to the result instead. A local checkpoint is freed when the
   * result is garbage-collected, and it is lost together with the executors that store it. The
   * files of a reliable checkpoint stay in the checkpoint directory of the `SparkContext` unless
   * "spark.cleaner.referenceTracking.cleanCheckpoints" is true.
   *
   * @return
   *   the checkpointed paths, with the columns "path" and "len"
   * @throws org.apache.spark.SparkIllegalArgumentException
   *   if `fromExpr` or `toExpr` is not set
   * @throws org.apache.spark.SparkException
   *   if a checkpoint is needed and neither "spark.graph.workDir" nor the checkpoint directory of
   *   the `SparkContext` is set
   *
   * @since 4.5.0
   */
  @throws[SparkException]
  def run(): DataFrame = {
    val from = fromCondition.getOrElse(
      throw GraphErrors.missingParameterError(OPERATION, "a start condition", Seq("fromExpr")))
    val to = toCondition.getOrElse(
      throw GraphErrors.missingParameterError(OPERATION, "a target condition", Seq("toExpr")))

    // Only the IDs and the evaluated conditions go to the walks, so the vertex and edge columns
    // cannot conflict with the accumulator, and every hop joins the smallest rows.
    val vertices = graph.vertices.select(col(ID), from.as(IS_START), to.as(IS_TARGET))
    val edges = edgeCondition.fold(graph.edges)(graph.edges.filter).select(col(SRC), col(DST))
    val links = if (isDirected) {
      edges
    } else {
      edges.union(edges.select(col(DST).as(SRC), col(SRC).as(DST)))
    }
    // Distinct links make the walks, and so the paths, distinct.
    val visited = array_contains(col(PATH), dstAttr(ID))
    val walks = GraphFrame(vertices, links.distinct()).aggregateNeighbors
      .setStartingVertices(col(IS_START))
      .addAccumulator(PATH, array(col(ID)), array_append(col(PATH), dstAttr(ID)))
      .setStoppingCondition(visited)
      // A start that is also a target must not end its own walk as a cycle.
      .setTargetCondition(dstAttr(IS_TARGET) && !visited)
      .setMaxHops(maxLength)
      .setRemoveLoops(true)
      .setJobDescriptionPrefix(JOB_DESCRIPTION_PREFIX)
      .run()
    // `releaseResult` cannot free a checkpoint under a projection, so the projection is
    // checkpointed on its own and the checkpoint of the walks is released.
    try {
      GraphUtils.withRestoredJobDescription(walks.sparkSession) {
        GraphUtils.setJobDescription(walks.sparkSession, JOB_DESCRIPTION_PREFIX, "final result")
        GraphCheckpointer.checkpointResult(walks.select(col(PATH), col(HOP).as(LEN)))
      }
    } finally {
      GraphCheckpointer.releaseResult(walks)
    }
  }
}

private object AllPaths {

  private val OPERATION: String = "allPaths"

  private val JOB_DESCRIPTION_PREFIX: String = "AllPaths"

  private val PATH: String = "path"

  private val LEN: String = "len"

  private val HOP: String = "hop"

  private val IS_START: String = "is_start"

  private val IS_TARGET: String = "is_target"
}
