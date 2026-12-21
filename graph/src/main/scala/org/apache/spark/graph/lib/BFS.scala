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
import org.apache.spark.graph.{GraphErrors, GraphFrame, GraphUtils}
import org.apache.spark.graph.GraphFrame.{DST, ID, SRC}
import org.apache.spark.sql.{AnalysisException, Column, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.util.QuotingUtils.quoteIdentifier
import org.apache.spark.sql.functions.{array, coalesce, col, explode, expr, inline, lit, max, struct}
import org.apache.spark.sql.graph.{GraphCheckpointer, GraphConf, ParquetCheckpointer, PersistCheckpointer}
import org.apache.spark.storage.StorageLevel

/**
 * :: Experimental :: Breadth-first search (BFS).
 *
 * This method returns a DataFrame of valid shortest paths from vertices matching the start
 * condition (`setFromExpr`) to vertices matching the target condition (`setToExpr`). If multiple
 * paths are valid and have the same length, the DataFrame will return one Row for each path. If
 * no paths are valid, the DataFrame will be empty. Note: "Shortest" means globally shortest path,
 * over all the pairs of matching vertices. I.e., if the shortest of these paths has 5 edges, then
 * all paths returned by BFS will have 5 edges, and the pairs that are connected only by longer
 * paths are not in the result.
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
 *   // Search from vertex "Joe" to find the closest vertices with attribute job = CEO.
 *   g.bfs.setFromExpr(col("id") === "Joe").setToExpr(col("job") === "CEO").run()
 * }}}
 * If we found a path of 3 edges, each row would have columns:
 * {{{from | e0 | v1 | e1 | v2 | e2 | to}}} In the above row, each vertex column (from, v1, v2,
 * to) would have fields "id" and "job" (just like g.vertices). Each edge column (e0, e1, e2)
 * would have fields "src", "dst", and "relation".
 *
 * If there are ties, then each of the equal paths will be returned as a separate Row. Parallel
 * edges, i.e. several edges with the same "src" and "dst", give one Row for each edge.
 *
 * If one or more vertices match both the from and to conditions, then there is a 0-hop path. The
 * returned DataFrame will have the "from" and "to" columns (as above); however, the "from" and
 * "to" columns will be exactly the same. There will be one row for each vertex in
 * `GraphFrame.vertices` matching both the start and the target conditions. If no path is found,
 * the returned DataFrame is empty and has only the "from" and "to" columns as well.
 *
 * Paths follow the direction of the edges, from "src" to "dst". To search in both directions, use
 * `GraphFrame.asUndirected()` first. A path visits every vertex at most once, and only its last
 * vertex matches the target condition. Self-loops are never part of a path, and edges whose "src"
 * or "dst" is not in `GraphFrame.vertices` are ignored.
 *
 * Reserved names: the search fails before it runs any Spark job if a vertex column is named
 * "_key_id", or an edge column "_key_src" or "_key_dst", compared according to
 * "spark.sql.caseSensitive". The search uses these names for internal columns.
 *
 * NULL values: a vertex for which the start or the target condition evaluates to NULL is neither
 * a start nor a target vertex, and an edge for which the edge filter (`setEdgeFilter`) evaluates
 * to NULL is not used, exactly as for false. NULL IDs make the graph invalid, which is not
 * checked (see `GraphFrame`): vertices and edges with NULL IDs are never part of a path of one or
 * more edges.
 *
 * The search runs one hop per iteration and keeps only the vertex IDs of the paths between the
 * hops. A vertex that a previous hop has already reached is not reached again: such a path cannot
 * be the shortest, so no shortest path is lost. The vertex and edge columns are joined to the
 * found paths only at the end. Before the search, a few Spark jobs check which vertices match the
 * conditions; then each hop runs a join and a few Spark jobs. The number of shortest paths can
 * grow exponentially with their length, for example on grid-like graphs, and each of them is a
 * Row of the result.
 *
 * The links between vertices that every hop reads are stored once, as configured by
 * "spark.graph.staticDataMode", and so are, for a search that finds paths of one or more edges,
 * the found paths with all the vertex and edge columns of their vertices and edges. In the DISK
 * mode, the default, they are Parquet files in the working directory (see `setWorkDir`), so a
 * vertex or edge column of a type that Parquet cannot store, such as `CalendarIntervalType`
 * returned by `make_interval`, fails such a search after its last hop. In the MEMORY mode they
 * are persisted instead, which works for `CalendarIntervalType` columns. The paths of every hop
 * are checkpointed as configured by "spark.graph.checkpointMode" and "spark.graph.storageLevel".
 * "spark.graph.checkpointInterval" does not apply: every hop reads both the paths and the visited
 * vertices of the previous hop, so every hop is checkpointed. The intermediate data is released
 * before `run()` returns, and the result does not depend on it. The result is checkpointed as set
 * with `setUseLocalCheckpoints` and `setIntermediateStorageLevel`, which apply only to the
 * result.
 *
 * The result is a checkpoint that the caller owns. A local checkpoint keeps its blocks on the
 * executors until the result is garbage collected; it is lost together with the executors that
 * store it, and reading the result fails after that. A reliable checkpoint keeps its files in the
 * checkpoint directory of the `SparkContext`, after the result is garbage collected as well,
 * unless "spark.cleaner.referenceTracking.cleanCheckpoints" is true.
 *
 * The start and the target conditions and the edge filter are evaluated more than once, so they
 * must be deterministic: with `rand()`, for example, the result is undefined.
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

  private var workDir: Option[String] = None

  private var useLocalCheckpoints: Option[Boolean] = None

  private var intermediateStorageLevel: Option[StorageLevel] = None

  private var jobDescriptionPrefix: Option[String] = None

  /**
   * Sets the condition that selects the start vertices of the paths. It is required. The
   * condition is matched against each vertex's ID and attributes: to start from a specific
   * vertex, it could be `col("id") === 1`; to start from multiple vertices, it can operate on
   * vertex attributes. A vertex for which it evaluates to NULL is not a start vertex.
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
   * Sets the condition that selects the start vertices of the paths, as a SQL expression, for
   * example "id = 1". See the overloaded method documentation for more details.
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
   * Sets the condition that selects the target vertices of the paths. It is required. The
   * condition is matched against each vertex's ID and attributes, like `setFromExpr`. A vertex
   * for which it evaluates to NULL is not a target vertex.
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
   * Sets the condition that selects the target vertices of the paths, as a SQL expression, for
   * example "job = 'CEO'". See the overloaded method documentation for more details.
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
   * Sets the limit on the length of the paths, in edges. The default is 10. If no valid path of
   * at most this length is found, then the search is terminated and the result is empty. With 0,
   * only the vertices that match both the start and the target conditions are returned. Each hop
   * runs at least one join and a few Spark jobs.
   *
   * @param value
   *   the maximum number of edges in a path, not negative
   * @return
   *   this instance, for chaining
   * @throws java.lang.IllegalArgumentException
   *   if `value` is negative
   *
   * @since 4.5.0
   */
  def setMaxPathLength(value: Int): this.type = {
    require(value >= 0, s"maxPathLength must not be negative, but got $value.")
    maxLength = value
    this
  }

  /**
   * Sets the condition that selects the edges which may be used in the search. This allows the
   * user to disallow crossing certain edges. By default all the edges are used. An edge for which
   * the condition evaluates to NULL is not used.
   *
   * Filtering the result after the search is not the same: it removes the shortest paths that use
   * a disallowed edge, but it does not find the longer paths that use only allowed edges.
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
   * Sets the condition that selects the edges which may be used in the search, as a SQL
   * expression, for example "relation != 'follows'". See the overloaded method documentation for
   * more details.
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
  def getWorkDir: Option[String] =
    ParquetCheckpointer.workDir(graph.vertices.sparkSession, workDir)

  /**
   * Sets whether the result is a local checkpoint instead of a reliable checkpoint (default: true
   * if the "spark.graph.checkpointMode" configuration is LOCAL). It applies only to the result:
   * the paths of every hop follow the configuration. A local checkpoint is faster and does not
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
    GraphConf.checkpointMode(graph.vertices.sparkSession) == GraphConf.CheckpointMode.LOCAL)

  /**
   * Sets the storage level of the result when it is a local checkpoint (default: the
   * "spark.graph.storageLevel" configuration or, if it is not set, the
   * "spark.sql.defaultCacheStorageLevel" configuration). It applies only to the result: the paths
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
    intermediateStorageLevel.getOrElse(GraphConf.storageLevel(graph.vertices.sparkSession))

  /**
   * Sets the prefix of the Spark job descriptions of this algorithm (default: "BFS"). The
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
   *   the prefix set with `setJobDescriptionPrefix`, or "BFS" if it is not set
   *
   * @since 4.5.0
   */
  def getJobDescriptionPrefix: String =
    jobDescriptionPrefix.getOrElse(DEFAULT_JOB_DESCRIPTION_PREFIX)

  /**
   * Runs the search. See the class documentation for the result and the costs. The Spark jobs
   * have descriptions such as "BFS: iteration 2 / 10" in the Spark UI, with the prefix from
   * `getJobDescriptionPrefix`. The job description of the caller is restored when the method
   * returns or throws.
   *
   * Directories: a reliable checkpoint needs the checkpoint directory of the `SparkContext`.
   * Every run needs it if `getUseLocalCheckpoints` is false, because the result is always
   * checkpointed, and a run that searches for paths of one or more edges needs it in the RELIABLE
   * mode of "spark.graph.checkpointMode". In the DISK mode of "spark.graph.staticDataMode", the
   * default, a run that searches for paths of one or more edges also needs a working directory:
   * see `setWorkDir`.
   *
   * Be aware that result is checkpointed DataFrame!
   *
   * @return
   *   the checkpointed shortest paths, in the form "| from | e0 | v1 | ... | to |", or "| from |
   *   to |" for 0-hop paths and for an empty result
   * @throws org.apache.spark.SparkIllegalArgumentException
   *   if the start or the target condition is not set
   * @throws org.apache.spark.sql.AnalysisException
   *   if the start or the target condition cannot be resolved against the vertex columns, or the
   *   edge filter against the edge columns; `GRAPH_RESERVED_COLUMN_NAME` if a vertex column is
   *   named "_key_id", or an edge column "_key_src" or "_key_dst"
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
    checkReservedNames(graph.vertices, GraphErrors.VERTICES, RESERVED_VERTEX_COLUMNS)
    checkReservedNames(graph.edges, GraphErrors.EDGES, RESERVED_EDGE_COLUMNS)
    val spark = graph.vertices.sparkSession
    GraphUtils.withRestoredJobDescription(spark)(search(spark, from, to))
  }

  /** The shortest paths, checkpointed. */
  private def search(spark: SparkSession, from: Column, to: Column): DataFrame = {
    GraphUtils.setJobDescription(spark, getJobDescriptionPrefix, "initialization")
    val vertices = graph.vertices
    val starts = vertices.filter(from)
    val sameVertex = starts.filter(to)
    // Resolved here, so that an invalid edge filter fails also when there is nothing to search.
    val edges = edgeCondition.fold(graph.edges)(graph.edges.filter)
    // Two cheap jobs that can save the whole search.
    if (starts.isEmpty || vertices.filter(to).isEmpty) {
      checkpointResult(zeroLengthPaths(vertices.where(lit(false))))
    } else if (!sameVertex.isEmpty) {
      checkpointResult(zeroLengthPaths(sameVertex))
    } else if (maxLength == 0) {
      checkpointResult(zeroLengthPaths(vertices.where(lit(false))))
    } else {
      val storage = newCheckpointer(spark, GraphConf.staticDataMode(spark))
      // The paths and the visited vertices of the current hop, checkpointed.
      val state = mutable.Set.empty[DataFrame]
      var result: Option[DataFrame] = None
      try {
        result = Some(searchPaths(storage, state, starts, edges, to))
        result.get
      } finally {
        try {
          try {
            releaseAll(state.toList)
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
   * Releases the checkpoints, each in its own `finally`: `releaseResult` logs only non-fatal
   * errors, and an interrupt, for example when a streaming query stops, must not skip the others.
   */
  private def releaseAll(checkpoints: List[DataFrame]): Unit = checkpoints match {
    case head :: tail =>
      try {
        GraphCheckpointer.releaseResult(head)
      } finally {
        releaseAll(tail)
      }
    case Nil =>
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
    val spark = vertices.sparkSession
    val prefix = getJobDescriptionPrefix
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

    // Removed from `state` only once it is released: if the release throws, for example on an
    // interrupt, the cleanup of `search` releases it.
    def release(df: DataFrame): Unit = {
      GraphCheckpointer.releaseResult(df)
      state -= df
    }

    var paths = checkpoint(starts.select(col(ID).as(vertexId(0))))
    // A projection of the checkpoint `paths` has a short lineage already, so it is not
    // checkpointed. Its release is a no-op: `releaseResult` frees only checkpoints.
    var visited = paths.select(col(vertexId(0)).as(VISITED_ID))
    var length = 0
    var found: Option[DataFrame] = None
    var exhausted = false
    while (found.isEmpty && !exhausted && length < maxLength) {
      length += 1
      GraphUtils.setJobDescription(spark, prefix, s"iteration $length / $maxLength")
      val next = checkpoint(nextHop(paths, storedLinks, visited, length))
      // NULL if there is no path left, true if a path reached a target.
      val reachedTarget = next.agg(max(col(IS_TARGET))).head()
      if (reachedTarget.isNullAt(0)) {
        exhausted = true
      } else if (reachedTarget.getBoolean(0)) {
        found = Some(next.filter(col(IS_TARGET)))
      } else if (length < maxLength) {
        // The new vertices are not visited yet, but several paths can reach the same one.
        val reached = next.select(col(vertexId(length)).as(VISITED_ID)).distinct()
        val nextVisited = checkpoint(visited.union(reached))
        release(paths)
        release(visited)
        paths = next
        visited = nextVisited
      }
    }

    // The joins of the attributes run before the checkpoint of the result.
    GraphUtils.setJobDescription(spark, prefix, "materializing final result")
    val result = found match {
      case Some(targetPaths) => withAttributes(storage, targetPaths, length, edges)
      case None => zeroLengthPaths(vertices.where(lit(false)))
    }
    checkpointResult(result)
  }

  /** Checkpoints the result as set with `setUseLocalCheckpoints` and the storage level setter. */
  private def checkpointResult(result: DataFrame): DataFrame = {
    val spark = graph.vertices.sparkSession
    GraphUtils.setJobDescription(spark, getJobDescriptionPrefix, "materializing final result")
    GraphCheckpointer.checkpointResult(
      result,
      getUseLocalCheckpoints,
      getIntermediateStorageLevel)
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
   * small. `paths` is filtered from all the paths of the last hop, so it is stored once and read
   * from the storage after that.
   */
  private def withAttributes(
      storage: GraphCheckpointer,
      paths: DataFrame,
      length: Int,
      edges: DataFrame): DataFrame = {
    val vertices = graph.vertices
    val pathColumns = (0 to length).map(i => col(vertexId(i)))
    val found = storage.push(paths.select(pathColumns: _*), "found-paths")
    val vertexIds = found.select(explode(array(pathColumns: _*)).as(KEY_ID)).distinct()
    val neededVertexIds = storage.push(vertexIds, "path-vertex-ids")
    val vertexStructs = storage.push(
      vertices
        .join(neededVertexIds, col(ID) === col(KEY_ID), "left_semi")
        .select(col(ID).as(KEY_ID), nest(vertices).as(ATTRIBUTES)),
      "path-vertices")

    val pathLinks = (0 until length).map { i =>
      struct(col(vertexId(i)).as(KEY_SRC), col(vertexId(i + 1)).as(KEY_DST))
    }
    val links = found.select(inline(array(pathLinks: _*))).distinct()
    val neededLinks = storage.push(links, "path-links")
    val edgeStructs = storage.push(
      edges
        .join(neededLinks, col(SRC) === col(KEY_SRC) && col(DST) === col(KEY_DST), "left_semi")
        .select(col(SRC).as(KEY_SRC), col(DST).as(KEY_DST), nest(edges).as(ATTRIBUTES)),
      "path-edges")

    val withVertices = (0 to length).foldLeft(found) { (df, i) =>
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

  /**
   * Fails if `df` has a column with one of the internal names that are joined with its columns.
   * The names are compared as the joins resolve them, according to `spark.sql.caseSensitive`.
   */
  private def checkReservedNames(
      df: DataFrame,
      dataFrameKind: String,
      reservedNames: Seq[String]): Unit = {
    val resolver = GraphFrame.columnResolver(df)
    df.columns.find(c => reservedNames.exists(resolver(_, c))).foreach { c =>
      throw GraphErrors.reservedColumnNameError(dataFrameKind, c, OPERATION, reservedNames)
    }
  }

  /** The paths of length 0 that start and end at the vertices of `df`. */
  private def zeroLengthPaths(df: DataFrame): DataFrame =
    df.select(nest(df).as(FROM), nest(df).as(TO))

  private def nest(df: DataFrame): Column =
    struct(df.columns.map(c => col(quoteIdentifier(c))).toSeq: _*)

  private def newCheckpointer(
      spark: SparkSession,
      mode: GraphConf.StaticDataMode.Value): GraphCheckpointer = mode match {
    case GraphConf.StaticDataMode.DISK => ParquetCheckpointer(spark, "bfs", workDir)
    case GraphConf.StaticDataMode.MEMORY => PersistCheckpointer(spark)
  }
}

private object BFS {

  private val OPERATION: String = "bfs"

  private val DEFAULT_JOB_DESCRIPTION_PREFIX: String = "BFS"

  private val FROM: String = "from"

  private val TO: String = "to"

  private val IS_TARGET: String = "_is_target"

  private val TARGET_ID: String = "_target_id"

  private val VISITED_ID: String = "_visited_id"

  private val KEY_ID: String = "_key_id"

  private val KEY_SRC: String = "_key_src"

  private val KEY_DST: String = "_key_dst"

  // The internal names that are joined with the vertex and the edge columns.
  private val RESERVED_VERTEX_COLUMNS: Seq[String] = Seq(KEY_ID)

  private val RESERVED_EDGE_COLUMNS: Seq[String] = Seq(KEY_SRC, KEY_DST)

  private val ATTRIBUTES: String = "_attributes"

  private def vertexId(i: Int): String = s"_v$i"

  private def vertexStruct(i: Int): String = s"_vertex$i"

  private def edgeStruct(i: Int): String = s"_edge$i"
}
