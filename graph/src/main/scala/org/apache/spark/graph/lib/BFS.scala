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

import scala.collection.mutable

import org.apache.spark.SparkException
import org.apache.spark.annotation.Experimental
import org.apache.spark.graph.{GraphErrors, GraphFrame}
import org.apache.spark.graph.GraphFrame.{DST, ID, SRC}
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.util.QuotingUtils.quoteIdentifier
import org.apache.spark.sql.functions.{coalesce, col, expr, lit, max, struct}
import org.apache.spark.sql.graph.{GraphCheckpointer, GraphConf, ParquetCheckpointer, PersistCheckpointer}

/**
 * :: Experimental :: Breadth-first search (BFS).
 *
 * This method returns a DataFrame of valid shortest paths from vertices matching `fromExpr` to
 * vertices matching `toExpr`. If multiple paths are valid and have the same length, the DataFrame
 * will return one Row for each path. If no paths are valid, the DataFrame will be empty. Note:
 * "Shortest" means globally shortest path. I.e., if the shortest path between two vertices
 * matching `fromExpr` and `toExpr` is length 5 (edges) but no path is shorter than 5, then all
 * paths returned by BFS will have length 5.
 *
 * The returned DataFrame will have the following columns:
 *   - `from` start vertex of path
 *   - `e[i]` edge i in the path, indexed from 0
 *   - `v[i]` intermediate vertex i in the path, indexed from 1
 *   - `to` end vertex of path
 * Each of these columns is a StructType whose fields are the same as the columns of
 * `GraphFrame.vertices` or `GraphFrame.edges`.
 *
 * For example, suppose we have a graph g. Say the vertices DataFrame of g has columns "id" and
 * "job", and the edges DataFrame of g has columns "src", "dst", and "relation".
 * {{{
 *   // Search from vertex "Joe" to find the closet vertices with attribute job = CEO.
 *   g.bfs.fromExpr(col("id") === "Joe").toExpr(col("job") === "CEO").run()
 * }}}
 * If we found a path of 3 edges, each row would have columns:
 * {{{from | e0 | v1 | e1 | v2 | e2 | to}}} In the above row, each vertex column (from, v1, v2,
 * to) would have fields "id" and "job" (just like g.vertices). Each edge column (e0, e1, e2)
 * would have fields "src", "dst", and "relation".
 *
 * If there are ties, then each of the equal paths will be returned as a separate Row.
 *
 * If one or more vertices match both the from and to conditions, then there is a 0-hop path. The
 * returned DataFrame will have the "from" and "to" columns (as above); however, the "from" and
 * "to" columns will be exactly the same. There will be one row for each vertex in
 * `GraphFrame.vertices` matching both `fromExpr` and `toExpr`.
 *
 * TODO(docs): document the facts below.
 *   - If no path is found, the result is empty and has only the "from" and "to" columns.
 *   - The search keeps only vertex IDs between the hops, and a vertex reached at a hop is not
 *     extended at a later hop: no shortest path is lost. The vertex and edge columns are joined
 *     once, at the end, to the found paths.
 *   - Parallel edges give one path for each edge.
 *   - Self-loops and edges to vertices that are not in `GraphFrame.vertices` are ignored.
 *   - The number of shortest paths can grow exponentially with their length, e.g. on grids.
 *   - Costs: two Spark jobs before the search, at least one join and two jobs per hop.
 *   - "spark.graph.staticDataMode" for the edges and the intermediate paths, and
 *     "spark.graph.checkpointMode" for the paths of every hop and the result: the result is
 *     checkpointed, it does not depend on the released intermediate data and the caller releases
 *     nothing. A local checkpoint is lost together with the executors that store it.
 *     "spark.graph.checkpointInterval" does not apply: the paths are checkpointed every hop.
 *   - The conditions and the edge filter are evaluated more than once: use deterministic
 *     expressions.
 *
 * @since 4.5.0
 */
@Experimental
class BFS private[graph] (private val graph: GraphFrame) {

  import BFS._

  private var fromCondition: Option[Column] = None

  private var toCondition: Option[Column] = None

  private var maxLength: Int = 10

  private var edgeCondition: Option[Column] = None

  /**
   * TODO(docs)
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
   * TODO(docs)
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
   * TODO(docs)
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
   * TODO(docs)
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
   * TODO(docs)
   *
   * @param value
   *   the maximum number of edges in a path, not negative. The default is 10
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def maxPathLength(value: Int): this.type = {
    require(value >= 0, s"maxPathLength must not be negative, but got $value.")
    maxLength = value
    this
  }

  /**
   * TODO(docs)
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
   * TODO(docs)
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
   * TODO(docs)
   *
   * @return
   *   the checkpointed shortest paths, in the form "| from | e0 | v1 | ... | to |"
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
    search(graph.vertices.sparkSession, from, to)
  }

  /** The shortest paths, checkpointed. */
  private def search(spark: SparkSession, from: Column, to: Column): DataFrame = {
    val vertices = graph.vertices
    val starts = vertices.filter(from)
    val sameVertex = starts.filter(to)
    // Two cheap jobs that can save the whole search.
    if (starts.isEmpty || vertices.filter(to).isEmpty) {
      GraphCheckpointer.checkpointResult(zeroLengthPaths(vertices.where(lit(false))))
    } else if (!sameVertex.isEmpty) {
      GraphCheckpointer.checkpointResult(zeroLengthPaths(sameVertex))
    } else if (maxLength == 0) {
      GraphCheckpointer.checkpointResult(zeroLengthPaths(vertices.where(lit(false))))
    } else {
      val edges = edgeCondition.fold(graph.edges)(graph.edges.filter)
      val storage = newCheckpointer(spark, GraphConf.staticDataMode(spark))
      // The paths and the visited vertices of the current hop, checkpointed.
      val state = mutable.Set.empty[DataFrame]
      try {
        searchPaths(storage, state, starts, edges, to)
      } finally {
        state.foreach(GraphCheckpointer.releaseResult)
        storage.close()
      }
    }
  }

  /**
   * The hops of the search. The result is checkpointed before `storage` and `state` are released,
   * so it does not read their data.
   *
   * Every hop reads both the paths and the visited vertices of the previous hop, so their plans
   * would grow exponentially with the number of hops. They are checkpointed in every hop, and
   * released once the next hop is checkpointed: the checkpoints do not read them.
   */
  private def searchPaths(
      storage: GraphCheckpointer,
      state: mutable.Set[DataFrame],
      starts: DataFrame,
      edges: DataFrame,
      to: Column): DataFrame = {
    val vertices = graph.vertices
    // The links between distinct vertices: parallel edges give the same vertex sequence, and the
    // edges are joined back to the found paths at the end. A self-loop never leads to a vertex
    // that is not visited yet. The inner join drops the edges to vertices that do not exist.
    val links = edges
      .select(col(SRC), col(DST))
      .filter(col(SRC) =!= col(DST))
      .distinct()
      .join(
        vertices.select(col(ID).as(TARGET_ID), coalesce(to, lit(false)).as(IS_TARGET)),
        col(DST) === col(TARGET_ID))
      .select(col(SRC), col(DST), col(IS_TARGET))
    // Partitioned by "src", so that the join of every hop does not shuffle the links.
    val storedLinks = storage.pushPartitioned(links, "links", SRC)

    def checkpoint(df: DataFrame): DataFrame = {
      val checkpointed = GraphCheckpointer.checkpointResult(df)
      state += checkpointed
      checkpointed
    }

    def release(df: DataFrame): Unit = {
      state -= df
      GraphCheckpointer.releaseResult(df)
    }

    var paths = checkpoint(starts.select(col(ID).as(vertexId(0))))
    var visited = checkpoint(paths.select(col(vertexId(0)).as(VISITED_ID)))
    var length = 0
    var found: Option[DataFrame] = None
    var exhausted = false
    while (found.isEmpty && !exhausted && length < maxLength) {
      length += 1
      val next = checkpoint(nextHop(paths, storedLinks, visited, length))
      // NULL if there is no path left, true if a path reached a target.
      val reachedTarget = next.agg(max(col(IS_TARGET))).head()
      if (reachedTarget.isNullAt(0)) {
        exhausted = true
      } else if (reachedTarget.getBoolean(0)) {
        found = Some(next.filter(col(IS_TARGET)))
      } else {
        // The new vertices are not visited yet, but several paths can reach the same one.
        val reached = next.select(col(vertexId(length)).as(VISITED_ID)).distinct()
        val nextVisited = checkpoint(visited.union(reached))
        release(paths)
        release(visited)
        paths = next
        visited = nextVisited
      }
    }

    val result = found match {
      case Some(targetPaths) => withAttributes(storage, targetPaths, length, edges)
      case None => zeroLengthPaths(vertices.where(lit(false)))
    }
    GraphCheckpointer.checkpointResult(result)
  }

  /**
   * The paths one hop longer than `paths`, to the vertices that are not visited yet, with the
   * `IS_TARGET` flag of their last vertex.
   */
  private def nextHop(
      paths: DataFrame,
      links: DataFrame,
      visited: DataFrame,
      length: Int): DataFrame = {
    val pathColumns = (0 until length).map(i => col(vertexId(i)))
    // Not a left anti join: the optimizer pushes it below the inner join, to the links, and then
    // every hop shuffles all the links.
    paths
      .select(pathColumns: _*)
      .join(links, col(vertexId(length - 1)) === col(SRC))
      .join(visited, col(DST) === col(VISITED_ID), "left_outer")
      .filter(col(VISITED_ID).isNull)
      .select(pathColumns ++ Seq(col(DST).as(vertexId(length)), col(IS_TARGET)): _*)
  }

  /**
   * Replaces the vertex IDs of the paths with the vertex structs, and adds the edge structs. Only
   * the vertices and edges of the paths are joined, so the joins are cheap when the result is
   * small.
   */
  private def withAttributes(
      storage: GraphCheckpointer,
      paths: DataFrame,
      length: Int,
      edges: DataFrame): DataFrame = {
    val vertices = graph.vertices
    val vertexIds = (0 to length)
      .map(i => paths.select(col(vertexId(i)).as(KEY_ID)))
      .reduce(_.union(_))
      .distinct()
    val neededVertexIds = storage.push(vertexIds, "path-vertex-ids")
    val vertexStructs = storage.push(
      vertices
        .join(neededVertexIds, col(ID) === col(KEY_ID), "left_semi")
        .select(col(ID).as(KEY_ID), nest(vertices).as(ATTRIBUTES)),
      "path-vertices")

    val links = (0 until length)
      .map(i => paths.select(col(vertexId(i)).as(KEY_SRC), col(vertexId(i + 1)).as(KEY_DST)))
      .reduce(_.union(_))
      .distinct()
    val neededLinks = storage.push(links, "path-links")
    val edgeStructs = storage.push(
      edges
        .join(neededLinks, col(SRC) === col(KEY_SRC) && col(DST) === col(KEY_DST), "left_semi")
        .select(col(SRC).as(KEY_SRC), col(DST).as(KEY_DST), nest(edges).as(ATTRIBUTES)),
      "path-edges")

    val withVertices = (0 to length).foldLeft(paths) { (df, i) =>
      val key = s"${KEY_ID}_$i"
      df.join(
        vertexStructs.select(col(KEY_ID).as(key), col(ATTRIBUTES).as(vertexStruct(i))),
        col(vertexId(i)) === col(key))
    }
    // Every edge between two consecutive vertices of a path gives a path.
    val withEdges = (0 until length).foldLeft(withVertices) { (df, i) =>
      val (srcKey, dstKey) = (s"${KEY_SRC}_$i", s"${KEY_DST}_$i")
      df.join(
        edgeStructs.select(
          col(KEY_SRC).as(srcKey),
          col(KEY_DST).as(dstKey),
          col(ATTRIBUTES).as(edgeStruct(i))),
        col(vertexId(i)) === col(srcKey) && col(vertexId(i + 1)) === col(dstKey))
    }

    val inner = (1 until length).flatMap { i =>
      Seq(col(edgeStruct(i - 1)).as(s"e${i - 1}"), col(vertexStruct(i)).as(s"v$i"))
    }
    withEdges.select(
      Seq(col(vertexStruct(0)).as(FROM)) ++ inner ++ Seq(
        col(edgeStruct(length - 1)).as(s"e${length - 1}"),
        col(vertexStruct(length)).as(TO)): _*)
  }

  /** The paths of length 0 that start and end at the vertices of `df`. */
  private def zeroLengthPaths(df: DataFrame): DataFrame =
    df.select(nest(df).as(FROM), nest(df).as(TO))

  private def nest(df: DataFrame): Column =
    struct(df.columns.map(c => col(quoteIdentifier(c))).toSeq: _*)

  private def newCheckpointer(
      spark: SparkSession,
      mode: GraphConf.StaticDataMode.Value): GraphCheckpointer = mode match {
    case GraphConf.StaticDataMode.DISK => ParquetCheckpointer(spark, "bfs")
    case GraphConf.StaticDataMode.MEMORY => PersistCheckpointer(spark)
  }
}

private object BFS {

  private val OPERATION: String = "bfs"

  private val FROM: String = "from"

  private val TO: String = "to"

  private val IS_TARGET: String = "_is_target"

  private val TARGET_ID: String = "_target_id"

  private val VISITED_ID: String = "_visited_id"

  private val KEY_ID: String = "_key_id"

  private val KEY_SRC: String = "_key_src"

  private val KEY_DST: String = "_key_dst"

  private val ATTRIBUTES: String = "_attributes"

  private def vertexId(i: Int): String = s"_v$i"

  private def vertexStruct(i: Int): String = s"_vertex$i"

  private def edgeStruct(i: Int): String = s"_edge$i"
}
