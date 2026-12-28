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
import scala.util.Random

import org.apache.spark.graph.{GraphFrame, GraphUtils, IndexedGraph}
import org.apache.spark.graph.GraphFrame.{DST, ID, SRC}
import org.apache.spark.graph.IndexedGraph.{LONG_DST, LONG_ID, LONG_SRC}
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.graph.PermuteLong
import org.apache.spark.sql.classic.ExpressionUtils.{column, expression}
import org.apache.spark.sql.functions.{array, coalesce, col, greatest, inline, least, min, struct}
import org.apache.spark.sql.graph.{GraphCheckpointer, ParquetCheckpointer}
import org.apache.spark.storage.StorageLevel

/**
 * Connected components by randomized contraction, from Boegeholz, Brand and Todor, "In-database
 * connected component analysis", ICDE 2020.
 *
 * Every iteration relabels the vertices with a random permutation (`PermuteLong`), replaces every
 * vertex by the minimal label among itself and its neighbors, its representative, and rewrites
 * the edges between the representatives, without self-loops and duplicates. Every iteration
 * shrinks the graph by a constant factor on average, so the edges are gone after a logarithmic
 * number of iterations. Then a reverse pass gives every vertex the label of the representative of
 * its component in the last iteration where it existed, mapped to the labels of the last
 * iteration by the composition of the following permutations. Isolated vertices get their ID
 * mapped by the composition of all the permutations, so all the labels are distinct values of one
 * bijection.
 *
 * Differences from the paper:
 *   - The edges are not symmetrized: every edge sends the representative candidate to both of its
 *     vertices.
 *   - No `distinct` of the input edges: the first iteration removes duplicates.
 *   - The contracted edges are stored once per unordered pair of representatives, as (smaller,
 *     greater): the representatives do not depend on the direction of an edge, so an edge in both
 *     directions only doubles the work of the following iterations.
 *
 * Storage: the representatives of every iteration and the edges of the current iteration are
 * Parquet files in the working directory, whatever "spark.graph.staticDataMode" is, because every
 * iteration reads them and the reverse pass reads the representatives of all iterations. For
 * non-integral IDs, the long IDs are Parquet files there too, because `IndexedGraph` expects a
 * Parquet checkpointer; they are read only by the first push of the edges and by the final join
 * with the vertices. The representatives and the labels of the reverse pass are stored
 * partitioned by vertex, so the joins on the vertex do not shuffle them: the two joins of every
 * contraction, and the join of every reverse step and the final join on the side of the labels.
 * The join of every reverse step on the representative shuffles and sorts the representatives of
 * that iteration, and the labels are shuffled again by vertex when they are stored.
 */
private[connectivity] object RandomizedContraction {

  private val ALGORITHM: String = "connected-components"

  // A fixed seed: the same graph gives the same labels in every run, as long as the long IDs
  // are the same (they depend on spark.sql.shuffle.partitions for non-integral IDs).
  private val SEED: Long = 42L

  private[connectivity] val VERTEX: String = "_vertex"

  private[connectivity] val REPRESENTATIVE: String = "_representative"

  private val CANDIDATE: String = "_candidate"

  private val LABEL: String = "_label"

  private val NEXT_VERTEX: String = "_next_vertex"

  private val NEXT_REPRESENTATIVE: String = "_next_representative"

  /**
   * Runs the algorithm. Materializes the result and releases everything else before returning,
   * also when it fails.
   *
   * @param graph
   *   the graph
   * @param useLabelsAsComponents
   *   whether the component is the minimal vertex ID of the component
   * @param workDir
   *   the working directory set for this run, if any
   * @param useLocalCheckpoints
   *   whether the result is a local checkpoint
   * @param storageLevel
   *   the storage level of the result if it is a local checkpoint
   * @param jobDescriptionPrefix
   *   the prefix of the Spark job descriptions
   * @return
   *   the checkpointed `ID` and `COMPONENT` columns
   */
  def run(
      graph: GraphFrame,
      useLabelsAsComponents: Boolean,
      workDir: Option[String],
      useLocalCheckpoints: Boolean,
      storageLevel: StorageLevel,
      jobDescriptionPrefix: String): DataFrame = {
    val spark = graph.vertices.sparkSession
    // The long IDs and the representatives, released from the top by the reverse pass.
    val representatives = ParquetCheckpointer(spark, ALGORITHM, workDir)
    var edgeStorage: Option[GraphCheckpointer] = None
    var labelStorage: Option[GraphCheckpointer] = None
    var result: Option[DataFrame] = None
    try {
      edgeStorage = Some(ParquetCheckpointer(spark, ALGORITHM, workDir))
      labelStorage = Some(ParquetCheckpointer(spark, ALGORITHM, workDir))
      val components = new Run(spark, graph, jobDescriptionPrefix)
        .components(representatives, edgeStorage.get, labelStorage.get, useLabelsAsComponents)
      GraphUtils.setJobDescription(spark, jobDescriptionPrefix, "materializing final result")
      result = Some(
        GraphCheckpointer.checkpointResult(components, useLocalCheckpoints, storageLevel))
      result.get
    } finally {
      try {
        try {
          try {
            labelStorage.foreach(_.close())
          } finally {
            edgeStorage.foreach(_.close())
          }
        } finally {
          representatives.close()
        }
      } catch {
        // The caller cannot release a result that is not returned.
        case e: Throwable =>
          result.foreach(GraphCheckpointer.releaseResult)
          throw e
      }
    }
  }

  /**
   * The edges between the representatives of the vertices of `edges`, without self-loops, once
   * per unordered pair: `SRC` is the smaller representative and `DST` the greater one.
   *
   * @param edges
   *   the `SRC` and `DST` columns
   * @param representatives
   *   the `VERTEX` and `REPRESENTATIVE` columns, one row per vertex of `edges`
   * @return
   *   the `SRC` and `DST` columns
   */
  private[connectivity] def contractedEdges(
      edges: DataFrame,
      representatives: DataFrame): DataFrame = {
    edges
      .join(representatives, col(SRC) === col(VERTEX))
      .select(col(REPRESENTATIVE).as(SRC), col(DST))
      .join(representatives, col(DST) === col(VERTEX))
      .filter(col(SRC) =!= col(REPRESENTATIVE))
      .select(
        least(col(SRC), col(REPRESENTATIVE)).as(SRC),
        greatest(col(SRC), col(REPRESENTATIVE)).as(DST))
      .distinct()
  }

  /** One run: the random keys and the stored data of every iteration. */
  private class Run(spark: SparkSession, graph: GraphFrame, prefix: String) {

    private val random = new Random(SEED)

    // The key and the representatives of every iteration, the first one at index 0.
    private val keys = mutable.ArrayBuffer.empty[PermuteLong.Key]

    private val levels = mutable.ArrayBuffer.empty[DataFrame]

    /**
     * The lazy `ID` and `COMPONENT` columns. They read the checkpointers, so they must be
     * materialized before the checkpointers are closed.
     */
    def components(
        representatives: GraphCheckpointer,
        edgeStorage: GraphCheckpointer,
        labelStorage: GraphCheckpointer,
        useLabelsAsComponents: Boolean): DataFrame = {
      GraphUtils.setJobDescription(spark, prefix, "preparing graph")
      val indexed = IndexedGraph(graph, representatives)
      contract(indexed, representatives, edgeStorage)
      // Nothing reads the edges of the last iteration: there are none.
      edgeStorage.purge()
      val (labels, composed) = reverse(representatives, labelStorage)
      val vertexIds = indexed.vertices
      val withLabels = labels match {
        case Some(stored) =>
          vertexIds
            .join(stored, col(LONG_ID) === col(VERTEX), "left_outer")
            .select(
              col(ID),
              coalesce(col(REPRESENTATIVE), permute(col(LONG_ID), composed))
                .as(ConnectedComponents.COMPONENT))
        // No edges, no permutations: the long IDs are the labels.
        case None =>
          vertexIds.select(col(ID), col(LONG_ID).as(ConnectedComponents.COMPONENT))
      }
      if (useLabelsAsComponents) {
        val minIds = withLabels
          .groupBy(col(ConnectedComponents.COMPONENT))
          .agg(min(col(ID)).as(LABEL))
        withLabels
          .join(minIds, ConnectedComponents.COMPONENT)
          .select(col(ID), col(LABEL).as(ConnectedComponents.COMPONENT))
      } else {
        withLabels
      }
    }

    /**
     * Contracts the graph until no edge is left. Stores the representatives of every iteration in
     * `representatives`, partitioned by `VERTEX`, and keeps their keys.
     */
    private def contract(
        indexed: IndexedGraph,
        representatives: GraphCheckpointer,
        edgeStorage: GraphCheckpointer): Unit = {
      // Stored, so that the input and the long IDs are read once and not by every iteration.
      var edges = edgeStorage.push(
        indexed.edges.select(col(LONG_SRC).as(SRC), col(LONG_DST).as(DST)),
        "edges")

      // The main loop is starting there:
      // while "we have edges":
      //    permute IDs
      //    compute new representatives
      //    go to graph of edges between representatives
      //    deduplicate edges
      while (!edges.isEmpty) {
        val level = levels.length + 1
        GraphUtils.setJobDescription(spark, prefix, s"contraction $level")
        val key = PermuteLong.randomKey(random)
        val stored = representatives.pushPartitioned(
          representativesOf(edges, key),
          s"representatives-$level",
          VERTEX)
        keys += key
        levels += stored
        edges = edgeStorage.replaceLast(1, contractedEdges(edges, stored), "edges")
      }
    }

    /**
     * The `VERTEX` and `REPRESENTATIVE` columns: for every vertex of `edges`, the minimal
     * permuted ID among itself and its neighbors.
     */
    private def representativesOf(edges: DataFrame, key: PermuteLong.Key): DataFrame = {
      // Both vertices of an edge get the same candidate, so the edges are not symmetrized. The
      // candidate is projected once, so the permutation runs twice per edge.
      edges
        .select(
          col(SRC),
          col(DST),
          least(permute(col(SRC), key), permute(col(DST), key)).as(CANDIDATE))
        .select(
          inline(
            array(
              struct(col(SRC).as(VERTEX), col(CANDIDATE)),
              struct(col(DST).as(VERTEX), col(CANDIDATE)))))
        .groupBy(col(VERTEX))
        .agg(min(col(CANDIDATE)).as(REPRESENTATIVE))
    }

    /**
     * The reverse pass. Rewrites the representatives of every iteration, from the last to the
     * first, into the labels of the last iteration, and releases the rewritten ones.
     *
     * @return
     *   the labels of the vertices of the first iteration, partitioned by `VERTEX`, and the key
     *   of the composition of all permutations; `None` and the identity if there were no edges
     */
    private def reverse(
        representatives: GraphCheckpointer,
        labelStorage: GraphCheckpointer): (Option[DataFrame], PermuteLong.Key) = {
      // The labels of the vertices of the current iteration, and the key from the labels of the
      // representatives of this iteration to the labels of the last iteration.
      var labels = levels.lastOption
      var composed = PermuteLong.IDENTITY
      for (level <- levels.length - 1 to 1 by -1) {
        GraphUtils.setJobDescription(spark, prefix, s"reverse step $level")
        composed = PermuteLong.andThen(keys(level), composed)
        // A representative that is not a vertex of the next iteration has no edges left: its
        // component is complete.
        val next = labels.get
          .select(col(VERTEX).as(NEXT_VERTEX), col(REPRESENTATIVE).as(NEXT_REPRESENTATIVE))
        val rewritten = levels(level - 1)
          .join(next, col(REPRESENTATIVE) === col(NEXT_VERTEX), "left_outer")
          .select(
            col(VERTEX),
            coalesce(col(NEXT_REPRESENTATIVE), permute(col(REPRESENTATIVE), composed))
              .as(REPRESENTATIVE))
        labels = Some(labelStorage.pushPartitioned(rewritten, s"labels-$level", VERTEX))
        // The representatives of the next iteration, already rewritten.
        representatives.removeLast(1)
        labelStorage.evictAllButLastN(1)
      }
      keys.headOption.foreach { first =>
        composed = PermuteLong.andThen(first, composed)
      }
      (labels, composed)
    }

    private def permute(x: Column, key: PermuteLong.Key): Column =
      column(PermuteLong(expression(x), key))
  }
}
