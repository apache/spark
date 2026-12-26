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

import scala.collection.mutable

import org.apache.spark.graph.{GraphErrors, GraphFrame, GraphUtils, IndexedGraph}
import org.apache.spark.graph.GraphFrame.{DST, ID, SRC}
import org.apache.spark.graph.IndexedGraph.{LONG_DST, LONG_ID, LONG_SRC}
import org.apache.spark.internal.{Logging, LogKeys}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.{array, coalesce, col, count, count_if, greatest, inline, least, lit, min, struct, when}
import org.apache.spark.sql.graph.{GraphCheckpointer, GraphConf, ParquetCheckpointer, PersistCheckpointer}
import org.apache.spark.storage.StorageLevel

/**
 * Connected components by alternating large-star and small-star steps, from Kiveris, Lattanzi,
 * Mirrokni, Rastogi and Vassilvitskii, "Connected Components in MapReduce and Beyond", SoCC 2014.
 *
 * The edges are kept with `SRC` < `DST`. Every iteration runs a large-star step, which links
 * every vertex to the minimal vertex of the neighborhood of each of its smaller neighbors, and a
 * small-star step, which links every vertex and its smaller neighbors to the minimal of them.
 * Both keep the components and the minimal vertex of every component, and the edges become a star
 * forest: every component is a star whose center is its minimal vertex. The label of a vertex is
 * the minimal long ID of its component.
 *
 * Convergence: the edges are a star forest exactly when no vertex has a smaller neighbor and more
 * than one neighbor (then every edge links a center with a vertex of degree one). It is checked
 * on the minimal neighbors of every vertex, which the next large-star step needs anyway, so the
 * loop stops without an extra iteration that changes nothing.
 *
 * Leaves: a vertex whose only neighbor is smaller is in the component of that neighbor. When more
 * than half of the vertices are such leaves, they are removed once, and they get the label of
 * their neighbor at the end. The pruned graph has the same minimal vertex in every component.
 *
 * Differences from GraphFrames:
 *   - No broadcast of the hubs: AQE splits skewed join partitions, but the large star's
 *     `distinct` and the small star's window still process each vertex's rows in one task. The
 *     edges are not stored partitioned by vertex, because the stars put all the edges of a
 *     component into one partition.
 *   - The exact convergence check above instead of comparing the sum of the minimal neighbors
 *     between iterations, which costs one more iteration and can stop too early after the leaves
 *     are removed with negative vertex IDs.
 *   - The leaves are checked for in every iteration, against the vertices that have edges, for
 *     free: GraphFrames checked them once, against all vertices, with an extra Spark job.
 *   - Only the edges to the leaves are joined back, without a `distinct` of all the edges.
 *   - The small star is a window over the large star instead of an aggregation joined back, so
 *     the large star is neither stored nor recomputed. The star steps shuffle the large star
 *     once, the result once for its `distinct` and, unless the join broadcasts one side, the
 *     edges and their minimal neighbors for the join.
 *
 * Storage, by "spark.graph.staticDataMode": in the DISK mode, the edges, the minimal neighbors,
 * the leaves and, for non-integral vertex IDs, the long IDs are Parquet files in the working
 * directory, and every iteration cuts the lineage. In the MEMORY mode they are persisted, and the
 * lineage of the edges is cut with a checkpoint every `checkpointInterval` iterations; the leaves
 * are a checkpoint, so that they do not read a released lineage cut.
 */
private[connectivity] object TwoPhase extends Logging {

  private val ALGORITHM: String = "connected-components"

  private[connectivity] val MIN_NBR: String = "_min_nbr"

  private[connectivity] val CNT: String = "_cnt"

  private[connectivity] val VERTEX: String = "_vertex"

  private[connectivity] val PARENT: String = "_parent"

  private val NBR: String = "_nbr"

  private val LABEL: String = "_label"

  // A larger number of iterations without a lineage cut logs a warning in the MEMORY mode.
  private val MAX_ITERATIONS_WITHOUT_CHECKPOINT: Int = 4

  /**
   * Runs the algorithm. Materializes the result and releases everything else before returning,
   * also when it fails.
   *
   * @param graph
   *   the graph
   * @param useLabelsAsComponents
   *   whether the component is the minimal vertex ID of the component
   * @param isGraphPrepared
   *   whether the vertex IDs are integral and every edge has `SRC` < `DST`
   * @param workDir
   *   the working directory set for this run, if any
   * @param staticDataMode
   *   where the intermediate data is stored
   * @param checkpointInterval
   *   the number of iterations between lineage cuts in the MEMORY mode; non-positive for none
   * @param useLocalCheckpoints
   *   whether the lineage cuts and the result are local checkpoints
   * @param storageLevel
   *   the storage level of the persisted data and of the local checkpoints
   * @param jobDescriptionPrefix
   *   the prefix of the Spark job descriptions
   * @return
   *   the checkpointed `ID` and `COMPONENT` columns
   */
  def run(
      graph: GraphFrame,
      useLabelsAsComponents: Boolean,
      isGraphPrepared: Boolean,
      workDir: Option[String],
      staticDataMode: GraphConf.StaticDataMode.Value,
      checkpointInterval: Int,
      useLocalCheckpoints: Boolean,
      storageLevel: StorageLevel,
      jobDescriptionPrefix: String): DataFrame = {
    val idType = graph.vertices.schema(ID).dataType
    if (isGraphPrepared && !IndexedGraph.INTEGRAL_ID_TYPES.contains(idType)) {
      throw GraphErrors.unsupportedIdTypeError(
        GraphErrors.VERTICES,
        ID,
        idType,
        IndexedGraph.INTEGRAL_ID_TYPES)
    }
    val memory = staticDataMode == GraphConf.StaticDataMode.MEMORY
    if (memory) {
      warnIfLongLineage(checkpointInterval)
    }
    val spark = graph.vertices.sparkSession
    var run: Option[Run] = None
    var result: Option[DataFrame] = None
    try {
      run = Some(
        new Run(
          spark,
          graph,
          jobDescriptionPrefix,
          memory,
          workDir,
          checkpointInterval,
          useLocalCheckpoints,
          storageLevel))
      val components = run.get.components(useLabelsAsComponents, isGraphPrepared)
      GraphUtils.setJobDescription(spark, jobDescriptionPrefix, "materializing final result")
      result = Some(
        GraphCheckpointer.checkpointResult(components, useLocalCheckpoints, storageLevel))
      result.get
    } finally {
      try {
        run.foreach(_.close())
      } catch {
        // The caller cannot release a result that is not returned.
        case e: Throwable =>
          result.foreach(GraphCheckpointer.releaseResult)
          throw e
      }
    }
  }

  /**
   * The minimal vertex among every vertex and its neighbors, and the number of its edges, which
   * is its number of neighbors when the edges have no duplicates.
   *
   * @param edges
   *   the `SRC` and `DST` columns, without self-loops; only the edges of a prepared graph can
   *   have duplicates, until the first star step removes them
   * @return
   *   the `SRC`, `MIN_NBR` and `CNT` columns, one row per vertex of `edges`
   */
  private[connectivity] def minNeighbors(edges: DataFrame): DataFrame = {
    edges
      .select(inline(
        array(struct(col(SRC), col(DST).as(NBR)), struct(col(DST).as(SRC), col(SRC).as(NBR)))))
      .groupBy(col(SRC))
      .agg(min(col(NBR)).as(MIN_NBR), count(lit(1)).as(CNT))
      .select(col(SRC), least(col(SRC), col(MIN_NBR)).as(MIN_NBR), col(CNT))
  }

  /**
   * One large-star and one small-star step.
   *
   * @param edges
   *   the `SRC` and `DST` columns, with `SRC` < `DST`
   * @param minNbrs
   *   the minimal neighbors of `edges`, see `minNeighbors`
   * @return
   *   the `SRC` and `DST` columns, with `SRC` < `DST`, without duplicates
   */
  private[connectivity] def starSteps(edges: DataFrame, minNbrs: DataFrame): DataFrame = {
    // Large star: every vertex to the minimal vertex of the neighborhood of each smaller
    // neighbor. SRC > DST. The repartition lets the distinct and the window below share one
    // shuffle: the duplicates come from different smaller neighbors, so a partial distinct
    // before a shuffle would hardly remove any.
    val large = edges
      .join(minNbrs.select(col(SRC), col(MIN_NBR)), SRC)
      .select(col(DST).as(SRC), col(MIN_NBR).as(DST))
      .repartition(col(SRC))
      .distinct()
    // Small star: every vertex and its smaller neighbors to the minimal of them. SRC < DST. A
    // window reads the large star once: with an aggregation joined back, the optimizer rewrites
    // the three reads differently, and each one recomputes the large star. Each large-star row
    // becomes one edge: the large star has no duplicates, so exactly one row of a vertex links
    // it to the minimum, and that row gives the edge from the minimum to the vertex itself.
    large
      .withColumn(MIN_NBR, min(col(DST)).over(Window.partitionBy(col(SRC))))
      .select(
        col(MIN_NBR).as(SRC),
        when(col(DST) === col(MIN_NBR), col(SRC)).otherwise(col(DST)).as(DST))
      .distinct()
  }

  /**
   * The counts that decide the next step, from one Spark action over the minimal neighbors.
   *
   * @param numVertices
   *   the number of vertices that have edges
   * @param numLeaves
   *   the number of vertices with one edge, to a smaller vertex
   * @param numUnfinished
   *   the number of vertices with a smaller neighbor and more than one edge; 0 exactly when the
   *   edges are a star forest without duplicates
   */
  private case class Counts(numVertices: Long, numLeaves: Long, numUnfinished: Long)

  /**
   * One run: what it stores and how. Owns the checkpointers and the lineage cuts until `close()`.
   */
  private class Run(
      spark: SparkSession,
      graph: GraphFrame,
      prefix: String,
      memory: Boolean,
      workDir: Option[String],
      checkpointInterval: Int,
      useLocalCheckpoints: Boolean,
      storageLevel: StorageLevel)
      extends AutoCloseable {

    // Tracked from their creation, so that a failure does not leave anything behind. The
    // checkpointers are created on first use, so that the constructor cannot fail.
    private val checkpointers = mutable.ArrayBuffer.empty[GraphCheckpointer]

    private val lineageCuts = mutable.ArrayBuffer.empty[DataFrame]

    // The long IDs; the leaves in the DISK mode. Both are read by the final join.
    private lazy val kept = newCheckpointer()

    // The edges and the minimal neighbors of the current iteration, the last one on top.
    private lazy val edgeStorage = newCheckpointer()

    private lazy val minStorage = newCheckpointer()

    // The last lineage cut of the edges in the MEMORY mode: the stored data reads it.
    private var edgeCut: Option[DataFrame] = None

    /**
     * The lazy `ID` and `COMPONENT` columns. They read the stored data, so they must be
     * materialized before `close()`.
     */
    def components(useLabelsAsComponents: Boolean, isGraphPrepared: Boolean): DataFrame = {
      GraphUtils.setJobDescription(spark, prefix, "preparing graph")
      val indexed = IndexedGraph(graph, kept)
      val longEdges = indexed.edges.select(col(LONG_SRC).as(SRC), col(LONG_DST).as(DST))
      val prepared = if (isGraphPrepared) {
        longEdges
      } else {
        longEdges
          .filter(col(SRC) =!= col(DST))
          .select(least(col(SRC), col(DST)).as(SRC), greatest(col(SRC), col(DST)).as(DST))
          .distinct()
      }
      var edges = storeEdges(prepared, "edges-0", cutNow = false)
      var minNbrs = minStorage.push(minNeighbors(edges), "min-neighbors-0")
      var counts = countsOf(minNbrs)
      var leaves: Option[DataFrame] = None
      var iteration = 0
      while (counts.numUnfinished > 0) {
        if (leaves.isEmpty && 2 * counts.numLeaves > counts.numVertices) {
          GraphUtils.setJobDescription(
            spark,
            prefix,
            s"pruning leaves after iteration $iteration")
          leaves = Some(storeLeaves(minNbrs))
          edges = storeEdges(
            edges.join(leaves.get, col(DST) === col(VERTEX), "left_anti"),
            s"edges-$iteration-pruned",
            cutNow = false)
        } else {
          iteration += 1
          GraphUtils.setJobDescription(spark, prefix, s"iteration $iteration")
          edges = storeEdges(
            starSteps(edges, minNbrs),
            s"edges-$iteration",
            cutNow = checkpointInterval > 0 && iteration % checkpointInterval == 0)
        }
        minNbrs = minStorage.push(minNeighbors(edges), s"min-neighbors-$iteration")
        minStorage.evictAllButLastN(1)
        counts = countsOf(minNbrs)
      }
      logInfo(
        log"Connected components (two_phase) converged after " +
          log"${MDC(LogKeys.NUM_ITERATIONS, iteration)} iterations.")

      // A star forest: the label of a vertex with a smaller neighbor is that neighbor, and the
      // label of a leaf is the label of its neighbor.
      val starLabels = edges.select(col(DST).as(VERTEX), col(SRC).as(LABEL))
      val labels = leaves.fold(starLabels) { stored =>
        val parentLabels = starLabels.select(col(VERTEX).as(PARENT), col(LABEL))
        val leafLabels = stored
          .join(parentLabels, Seq(PARENT), "left_outer")
          .select(col(VERTEX), coalesce(col(LABEL), col(PARENT)).as(LABEL))
        starLabels.union(leafLabels)
      }
      // The vertices without edges are their own components.
      val withLabels = indexed.vertices
        .join(labels, col(LONG_ID) === col(VERTEX), "left_outer")
        .select(col(ID), coalesce(col(LABEL), col(LONG_ID)).as(ConnectedComponents.COMPONENT))
      if (!useLabelsAsComponents) {
        withLabels
      } else if (indexed.isIntegral) {
        // The label is the minimal long ID, the minimal vertex ID cast to LONG.
        val idType = graph.vertices.schema(ID).dataType
        withLabels.select(
          col(ID),
          col(ConnectedComponents.COMPONENT).cast(idType).as(ConnectedComponents.COMPONENT))
      } else {
        val minIds = withLabels
          .groupBy(col(ConnectedComponents.COMPONENT))
          .agg(min(col(ID)).as(LABEL))
        withLabels
          .join(minIds, ConnectedComponents.COMPONENT)
          .select(col(ID), col(LABEL).as(ConnectedComponents.COMPONENT))
      }
    }

    /** Releases everything that the run stored. Safe to call more than once. */
    override def close(): Unit = {
      val cuts = lineageCuts.toList
      lineageCuts.clear()
      edgeCut = None
      val stored = checkpointers.reverse.toList
      checkpointers.clear()
      releaseAll(
        cuts.map(c => () => GraphCheckpointer.releaseResult(c)) ++
          stored.map(checkpointer => () => checkpointer.close()))
    }

    private def newCheckpointer(): GraphCheckpointer = {
      val checkpointer =
        if (memory) new PersistCheckpointer(spark, storageLevel)
        else ParquetCheckpointer(spark, ALGORITHM, workDir)
      checkpointers += checkpointer
      checkpointer
    }

    private def cut(df: DataFrame): DataFrame = {
      lineageCuts += GraphCheckpointer.checkpointResult(df, useLocalCheckpoints, storageLevel)
      lineageCuts.last
    }

    /**
     * Stores the edges of the next iteration and releases the previous ones. In the MEMORY mode
     * with `cutNow`, a checkpoint stores them instead of a persist, so that their lineage is cut,
     * and the previous cut is released: the minimal neighbors are recomputed from the returned
     * data, so nothing reads the previous cut anymore.
     */
    private def storeEdges(df: DataFrame, name: String, cutNow: Boolean): DataFrame = {
      if (memory && cutNow) {
        // A checkpoint computes the data once, as a persist does.
        val newCut = cut(df)
        edgeStorage.purge()
        edgeCut.foreach { previous =>
          lineageCuts -= previous
          GraphCheckpointer.releaseResult(previous)
        }
        edgeCut = Some(newCut)
        newCut
      } else {
        val stored = edgeStorage.push(df, name)
        edgeStorage.evictAllButLastN(1)
        stored
      }
    }

    /**
     * The `VERTEX` and `PARENT` columns of the vertices whose only neighbor, `PARENT`, is
     * smaller. They live until the end: in the MEMORY mode as a checkpoint, so that they do not
     * read a lineage cut of the edges that is released before.
     */
    private def storeLeaves(minNbrs: DataFrame): DataFrame = {
      val leaves = minNbrs
        .filter(col(CNT) === 1L && col(MIN_NBR) < col(SRC))
        .select(col(SRC).as(VERTEX), col(MIN_NBR).as(PARENT))
      if (memory) cut(leaves) else kept.push(leaves, "leaves")
    }

    private def countsOf(minNbrs: DataFrame): Counts = {
      val isSmaller = col(MIN_NBR) < col(SRC)
      val row = minNbrs
        .agg(
          count(lit(1)),
          count_if(isSmaller && col(CNT) === 1L),
          count_if(isSmaller && col(CNT) > 1L))
        .head()
      Counts(row.getLong(0), row.getLong(1), row.getLong(2))
    }
  }

  /**
   * Runs the releases, each in its own `finally`: `releaseResult` and `close()` log only
   * non-fatal errors, and an interrupt must not skip the others.
   */
  private def releaseAll(releases: List[() => Unit]): Unit = releases match {
    case head :: tail =>
      try {
        head()
      } finally {
        releaseAll(tail)
      }
    case Nil =>
  }

  /** Warns if the lineage can grow for more than `MAX_ITERATIONS_WITHOUT_CHECKPOINT`. */
  private def warnIfLongLineage(interval: Int): Unit = {
    if (interval <= 0 || interval > MAX_ITERATIONS_WITHOUT_CHECKPOINT) {
      logWarning(
        log"Connected components (two_phase) run with the checkpoint interval " +
          log"${MDC(LogKeys.CHECKPOINT_INTERVAL, interval)} in the MEMORY mode: more than " +
          log"${MDC(LogKeys.NUM_ITERATIONS, MAX_ITERATIONS_WITHOUT_CHECKPOINT)} iterations " +
          log"can run without a lineage cut. Every iteration reads the edges of the previous " +
          log"one twice, so the query plans grow exponentially between the cuts, which can " +
          log"exhaust the driver. Set a positive interval of at most that number with " +
          log"setCheckpointInterval or spark.graph.checkpointInterval.")
    }
  }
}
