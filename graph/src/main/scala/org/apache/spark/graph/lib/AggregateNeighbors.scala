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
import org.apache.spark.sql.functions.{coalesce, col, lit, struct}
import org.apache.spark.sql.graph.{GraphCheckpointer, GraphConf, ParquetCheckpointer, PersistCheckpointer}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.storage.StorageLevel

/**
 * :: Experimental :: Multi-hop aggregation over the walks that start from the selected vertices.
 *
 * The algorithm explores the graph breadth-first, one hop per iteration, and follows the edges
 * from "src" to "dst". Each walk carries its own values, the accumulators. An accumulator has a
 * name, an initial value computed on the starting vertex, and an update expression evaluated on
 * every traversed edge. A stopping condition ends a walk, and a target condition ends a walk and
 * marks its accumulators for the result. At least one of the two conditions must be set. If only
 * the stopping condition is set, every stopped walk goes to the result. If both are set, only the
 * walks that reach a target go to the result.
 *
 * The update expressions, the conditions and the edge filter can reference:
 *   - the accumulators, by name with `col("name")`
 *   - the vertex where the hop starts, with `AggregateNeighbors.srcAttr("name")`
 *   - the vertex where the hop ends, with `AggregateNeighbors.dstAttr("name")`
 *   - the traversed edge, with `AggregateNeighbors.edgeAttr("name")`
 *
 * Important facts about the semantics:
 *   - The conditions see the accumulators as they were before the hop, not the updated values.
 *     All the update expressions and the conditions of a hop are evaluated together. To check the
 *     updated value, repeat the update in the condition: with the update
 *     `col("time") + edgeAttr("time")`, the target condition "reachable in 25 minutes" is
 *     `(col("time") + edgeAttr("time")).leq(25)`, not `col("time").leq(25)`.
 *   - A NULL condition is false: a walk continues if both conditions are NULL or false.
 *   - A target ends the walk: the walk does not continue through a target to other targets.
 *   - The starting vertices themselves are never in the result, even if they satisfy a condition:
 *     the conditions are evaluated only for the vertices reached by a hop.
 *   - The walks may visit a vertex more than once. Use the stopping condition to avoid cycles,
 *     for example with an accumulator that collects the visited vertices.
 *   - A walk that neither stops nor reaches a target in `maxHops` hops is dropped.
 *
 * The number of walks can grow exponentially with the number of hops, especially on graphs with
 * edges in both directions or with cycles. Restrict the walks with the starting vertices, the
 * edge filter and the conditions, and keep `maxHops` small.
 *
 * For example, the average walking time from the bus stops to every cafe reachable from them
 * within 25 minutes (assuming each edge contain a walking time as an attribute):
 * {{{
 *   import org.apache.spark.graph.lib.AggregateNeighbors.{dstAttr, edgeAttr}
 *
 *   val g: GraphFrame = ... // vertices: id, kind; edges: src, dst, minutes
 *   val walks = g.aggregateNeighbors
 *     .setStartingVertices(col("kind") === "bus_stop")
 *     .addAccumulator("stop", col("id"), col("stop"))
 *     .addAccumulator("minutes", lit(0), col("minutes") + edgeAttr("minutes"))
 *     .setStoppingCondition(col("minutes") + edgeAttr("minutes") > 25)
 *     .setTargetCondition(
 *       dstAttr("kind") === "cafe" && col("minutes") + edgeAttr("minutes") <= 25)
 *     .setMaxHops(10)
 *     .run()
 *   walks
 *     .groupBy("stop", "id").agg(min("minutes").as("minutes"))
 *     .groupBy("id").agg(avg("minutes"))
 * }}}
 *
 * @since 4.5.0
 */
@Experimental
class AggregateNeighbors private[graph] (private val graph: GraphFrame) {

  import AggregateNeighbors._

  private var startingVertices: Column = lit(true)

  private var maxHops: Int = 3

  private var stoppingCondition: Option[Column] = None

  private var targetCondition: Option[Column] = None

  private var accumulatorNames: Seq[String] = Nil

  private var accumulatorInits: Seq[Column] = Nil

  private var accumulatorUpdates: Seq[Column] = Nil

  private var requiredVertexAttributes: Seq[String] = Nil

  private var requiredEdgeAttributes: Seq[String] = Nil

  private var edgeFilter: Column = lit(true)

  private var removeLoops: Boolean = false

  private var intermediateStorageLevel: Option[StorageLevel] = None

  private var checkpointInterval: Option[Int] = None

  private var useLocalCheckpoints: Option[Boolean] = None

  private var jobDescriptionPrefix: Option[String] = None

  private var workDir: Option[String] = None

  private def sparkSession: SparkSession = graph.vertices.sparkSession

  /**
   * Selects the vertices where the walks start. The default is `lit(true)`: all vertices.
   *
   * @param value
   *   a boolean expression over the vertex columns
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setStartingVertices(value: Column): this.type = {
    startingVertices = value
    this
  }

  /**
   * Sets the maximum number of hops. The default is 3. Each hop is at least one Spark job with a
   * join, and a high value on a dense graph can produce a huge number of walks.
   *
   * @param value
   *   the maximum number of hops, greater than 0
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setMaxHops(value: Int): this.type = {
    require(value > 0, s"maxHops must be greater than 0, but got $value.")
    maxHops = value
    this
  }

  /**
   * Sets the condition that ends a walk. See the class documentation for what it can reference,
   * and note that it sees the accumulators as they were before the hop.
   *
   * At least one of the stopping and the target conditions must be set. If both are set, only the
   * walks that reach a target go to the result.
   *
   * @param value
   *   a boolean expression; NULL is the same as false
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setStoppingCondition(value: Column): this.type = {
    stoppingCondition = Some(value)
    this
  }

  /**
   * Sets the condition that marks the end vertex of a hop as a target. A walk that reaches a
   * target ends, and its accumulators go to the result. See the class documentation for what it
   * can reference, and note that it sees the accumulators as they were before the hop.
   *
   * At least one of the stopping and the target conditions must be set.
   *
   * @param value
   *   a boolean expression; NULL is the same as false
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setTargetCondition(value: Column): this.type = {
    targetCondition = Some(value)
    this
  }

  /**
   * Replaces all the accumulators. See `addAccumulator`.
   *
   * @param names
   *   the names of the accumulators
   * @param inits
   *   the initial values, one for each name
   * @param updates
   *   the update expressions, one for each name
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setAccumulators(names: Seq[String], inits: Seq[Column], updates: Seq[Column]): this.type = {
    require(
      names.size == inits.size && names.size == updates.size,
      "The names, inits and updates of the accumulators must have the same size, but got " +
        s"${names.size}, ${inits.size} and ${updates.size}.")
    accumulatorNames = names
    accumulatorInits = inits
    accumulatorUpdates = updates
    this
  }

  /**
   * Adds an accumulator. The accumulator is a column of the result with the given name.
   *
   * @param name
   *   the name of the accumulator. It must not be a name of a vertex column or of another
   *   accumulator, and it must not be one of the internal names: "id", "hop", "src", "dst",
   *   "src_id", "src_attributes", "dst_attributes", "edge_attributes", "_stopped" and
   *   "_is_target"
   * @param init
   *   the initial value, an expression over the columns of the starting vertex
   * @param update
   *   the new value after a hop. See the class documentation for what it can reference
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def addAccumulator(name: String, init: Column, update: Column): this.type = {
    accumulatorNames :+= name
    accumulatorInits :+= init
    accumulatorUpdates :+= update
    this
  }

  /**
   * Selects the vertex columns available with `srcAttr` and `dstAttr`. By default all vertex
   * columns are available. Every hop stores and joins these columns, so selecting only the needed
   * ones makes the algorithm faster.
   *
   * @param values
   *   the vertex column names
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setRequiredVertexAttributes(values: Seq[String]): this.type = {
    requiredVertexAttributes = values
    this
  }

  /**
   * Selects the edge columns available with `edgeAttr`. By default all edge columns are
   * available. Every hop stores and joins these columns, so selecting only the needed ones makes
   * the algorithm faster.
   *
   * @param values
   *   the edge column names
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setRequiredEdgeAttributes(values: Seq[String]): this.type = {
    requiredEdgeAttributes = values
    this
  }

  /**
   * Selects the edges that the walks can traverse. The default is `lit(true)`: all edges. The
   * filter is evaluated in every hop and can reference the same columns as the update
   * expressions, including the accumulators. A NULL result is the same as false.
   *
   * @param value
   *   a boolean expression
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setEdgeFilter(value: Column): this.type = {
    edgeFilter = value
    this
  }

  /**
   * Sets whether to skip the self-loops, the edges with the same "src" and "dst". The default is
   * false.
   *
   * @param value
   *   true to skip the self-loops
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setRemoveLoops(value: Boolean): this.type = {
    removeLoops = value
    this
  }

  /**
   * Sets the storage level for intermediate datasets that require multiple passes (default: the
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
   * Gets the storage level for intermediate datasets that require multiple passes.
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
   * Sets the checkpoint interval in hops (default: the "spark.graph.checkpointInterval"
   * configuration). Checkpoints cut the lineage of the iterative state: they are not free, but a
   * growing lineage makes every hop slower. A non-positive value disables checkpoints.
   *
   * @param value
   *   the number of hops between checkpoints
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
   * Gets the checkpoint interval in hops.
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
   * Sets whether to use local checkpoints instead of reliable checkpoints (default: true if the
   * "spark.graph.checkpointMode" configuration is LOCAL). Local checkpoints are faster and do not
   * need the checkpoint directory of the `SparkContext`, but they are less reliable: the
   * checkpointed data is lost together with the executors that store it, for example on executor
   * failure or preemption, and the job fails.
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
   * Sets the prefix of the Spark job descriptions of this algorithm (default:
   * "AggregateNeighbors"). The descriptions are shown in the Jobs and Stages pages of the Spark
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
   *   the prefix set with `setJobDescriptionPrefix`, or "AggregateNeighbors" if it is not set
   *
   * @since 4.5.0
   */
  def getJobDescriptionPrefix: String =
    jobDescriptionPrefix.getOrElse(DEFAULT_JOB_DESCRIPTION_PREFIX)

  /**
   * Sets the working directory for the files of the DISK mode of "spark.graph.staticDataMode".
   * When it is not set, "spark.graph.workDir" is used and, if that is not set either, the
   * checkpoint directory of the `SparkContext`. Each run uses its own subdirectories and deletes
   * them before it returns. Reliable checkpoints (see `setUseLocalCheckpoints`) are not affected:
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
   * Runs the aggregation. This is an eager operation that runs several Spark jobs for every hop.
   * The jobs have descriptions such as "AggregateNeighbors: iteration 2 / 5" in the Spark UI,
   * with the prefix from `getJobDescriptionPrefix`. The job description of the caller is restored
   * when the method returns or throws.
   *
   * The result has one row for every walk that went to the result, so a pair of a starting vertex
   * and an end vertex can have several rows. The columns are:
   *   - the accumulators, with their final values
   *   - "id": the vertex where the walk ended
   *   - "hop": the number of hops of the walk
   *
   * The result does not contain the starting vertex: add an accumulator for it if needed, for
   * example `addAccumulator("start", col("id"), col("start"))`.
   *
   * The intermediate data is kept as configured by "spark.graph.staticDataMode". In the MEMORY
   * mode, it is persisted with `getIntermediateStorageLevel`, and its lineage is cut every
   * `getCheckpointInterval` hops. The result is checkpointed (a local checkpoint if
   * `getUseLocalCheckpoints` is true) before it is returned, so it does not depend on the
   * intermediate data.
   *
   * The result is a checkpoint that the caller owns. A local checkpoint keeps its blocks on the
   * executors until the result is garbage collected; it is lost together with the executors that
   * store it, and reading the result fails after that. A reliable checkpoint keeps its files in
   * the checkpoint directory of the `SparkContext`, after the result is garbage collected as
   * well, unless "spark.cleaner.referenceTracking.cleanCheckpoints" is true.
   *
   * @return
   *   the checkpointed result
   * @throws org.apache.spark.SparkIllegalArgumentException
   *   if no accumulator is set, or neither the stopping nor the target condition is set
   * @throws org.apache.spark.sql.AnalysisException
   *   if an accumulator name is a vertex column name, an internal name, or the name of another
   *   accumulator
   * @throws org.apache.spark.SparkException
   *   `CHECKPOINT_DIRECTORY_NOT_SET` if no working directory is set in the DISK mode (see
   *   `setWorkDir`), or the checkpoint directory of the `SparkContext` is not set for reliable
   *   checkpoints
   *
   * @since 4.5.0
   */
  @throws[AnalysisException]
  @throws[SparkException]
  def run(): DataFrame = {
    validateParameters()
    GraphUtils.withRestoredJobDescription(sparkSession)(runHops())
  }

  private def runHops(): DataFrame = {
    val vertices = graph.vertices
    val spark = vertices.sparkSession
    val vertexAttributes = struct(attributes(vertices, requiredVertexAttributes): _*)
    val edgeAttributes = struct(attributes(graph.edges, requiredEdgeAttributes): _*)

    val edges = if (removeLoops) graph.edges.filter(col(SRC) =!= col(DST)) else graph.edges
    // The right side of the join in every hop: the edges with their attributes and the
    // attributes of their "dst" vertices.
    val semiTriplets = edges
      .select(col(SRC), col(DST), edgeAttributes.as(EDGE_ATTRIBUTES))
      .join(
        vertices.select(col(ID).as(DST_ID), vertexAttributes.as(DST_ATTRIBUTES)),
        col(DST_ID) === col(DST),
        "left")
      .drop(DST_ID)

    // The walks before the first hop. The vertex columns are not ambiguous with the accumulators
    // here, because the accumulator names are checked against the vertex columns.
    val initialWalks = vertices
      .filter(startingVertices)
      .select(
        accumulatorInits.zip(accumulatorNames).map { case (init, name) => init.as(name) } ++
          Seq(
            vertexAttributes.as(SRC_ATTRIBUTES),
            col(ID).as(SRC_ID),
            lit(0).as(HOP),
            lit(false).as(STOPPED),
            lit(false).as(IS_TARGET)): _*)

    val isTarget = coalesce(targetCondition.getOrElse(lit(false)), lit(false))
    val isStopped = coalesce(stoppingCondition.getOrElse(lit(false)), lit(false)) || isTarget
    val isCollected = if (targetCondition.isDefined) col(IS_TARGET) else col(STOPPED)
    val accumulators = accumulatorNames.map(c => col(quoteIdentifier(c)))
    val walkColumns = accumulators ++ Seq(col(SRC_ATTRIBUTES), col(SRC_ID))
    val resultColumns = accumulators ++ Seq(col(SRC_ID).as(ID), col(HOP))

    // All the walks after the hop number `hop`, the stopped ones included. `walks` must not have
    // stopped walks.
    def nextHop(walks: DataFrame, triplets: DataFrame, hop: Int): DataFrame = {
      walks
        .select(walkColumns: _*)
        .join(triplets, col(SRC_ID) === col(SRC))
        .filter(edgeFilter)
        .select(
          accumulatorUpdates.zip(accumulatorNames).map { case (update, name) =>
            update.as(name)
          } ++ Seq(
            col(DST_ATTRIBUTES).as(SRC_ATTRIBUTES),
            col(DST).as(SRC_ID),
            lit(hop).as(HOP),
            isStopped.as(STOPPED),
            isTarget.as(IS_TARGET)): _*)
    }

    val staticDataMode = GraphConf.staticDataMode(spark)
    val interval = getCheckpointInterval
    val useLocal = getUseLocalCheckpoints
    val prefix = getJobDescriptionPrefix
    val numPartitions = spark.conf.get(SQLConf.SHUFFLE_PARTITIONS.key).toInt

    // The stack of `state` is the triplets and the walks of the current hop. The stack of
    // `results` is the walks that go to the result, one checkpoint for each hop.
    val state = newCheckpointer(spark, staticDataMode)
    try {
      val results = newCheckpointer(spark, staticDataMode)
      try {
        GraphUtils.setJobDescription(spark, prefix, "initialization")
        val triplets = state.pushPartitioned(semiTriplets, "triplets", SRC)
        var walks = state.push(initialWalks, "hop-0")
        val collected = mutable.ArrayBuffer.empty[DataFrame]
        var hops = 0
        var active = walks.filter(!col(STOPPED))
        var hasActive = !active.isEmpty
        while (hops < maxHops && hasActive) {
          hops += 1
          GraphUtils.setJobDescription(spark, prefix, s"iteration $hops / $maxHops")
          if (interval > 0 && hops % interval == 0) {
            // The cuts live until `state` is closed: the persisted results read them again if
            // their blocks are lost.
            active = state.cutLineage(active, useLocal)
          }
          walks = state.replaceLast(1, nextHop(active, triplets, hops), s"hop-$hops")
          collected += results.push(
            walks.filter(isCollected).select(resultColumns: _*),
            s"result-$hops")
          active = walks.filter(!col(STOPPED))
          // No job after the last hop.
          hasActive = hops < maxHops && !active.isEmpty
        }

        GraphUtils.setJobDescription(spark, prefix, "materializing final result")
        val result = collected
          .reduceOption(_.unionByName(_))
          .getOrElse(nextHop(active, triplets, 1).select(resultColumns: _*).where(lit(false)))
        GraphCheckpointer.checkpointResult(result.coalesce(numPartitions), useLocal)
      } finally {
        results.close()
      }
    } finally {
      state.close()
    }
  }

  private def validateParameters(): Unit = {
    if (accumulatorNames.isEmpty) {
      throw GraphErrors.missingParameterError(
        OPERATION,
        "at least one accumulator",
        Seq("addAccumulator", "setAccumulators"))
    }
    if (stoppingCondition.isEmpty && targetCondition.isEmpty) {
      throw GraphErrors.missingParameterError(
        OPERATION,
        "a stopping or a target condition",
        Seq("setStoppingCondition", "setTargetCondition"))
    }

    val resolver = GraphFrame.columnResolver(graph.vertices)
    accumulatorNames.zipWithIndex.foreach { case (name, i) =>
      if (RESERVED_NAMES.exists(resolver(_, name))) {
        throw GraphErrors.reservedAccumulatorNameError(name, OPERATION, RESERVED_NAMES)
      }
      if (accumulatorNames.take(i).exists(resolver(_, name))) {
        throw GraphErrors.duplicateAccumulatorNameError(name)
      }
      if (graph.vertices.columns.exists(resolver(_, name))) {
        throw GraphErrors.accumulatorIsVertexColumnError(name)
      }
    }
  }

  private def attributes(df: DataFrame, required: Seq[String]): Seq[Column] =
    (if (required.isEmpty) df.columns.toSeq else required).map(c => col(quoteIdentifier(c)))

  private def newCheckpointer(
      spark: SparkSession,
      mode: GraphConf.StaticDataMode.Value): GraphCheckpointer = mode match {
    case GraphConf.StaticDataMode.DISK =>
      ParquetCheckpointer(spark, "aggregate-neighbors", workDir)
    case GraphConf.StaticDataMode.MEMORY =>
      new PersistCheckpointer(spark, getIntermediateStorageLevel)
  }
}

/**
 * :: Experimental :: Companion object with the columns to reference in the expressions of
 * `AggregateNeighbors`.
 *
 * @since 4.5.0
 */
@Experimental
object AggregateNeighbors {

  private val OPERATION: String = "aggregateNeighbors"

  private val DEFAULT_JOB_DESCRIPTION_PREFIX: String = "AggregateNeighbors"

  private val HOP: String = "hop"

  private val STOPPED: String = "_stopped"

  private val IS_TARGET: String = "_is_target"

  private val SRC_ID: String = "src_id"

  private val DST_ID: String = "dst_id"

  private val SRC_ATTRIBUTES: String = "src_attributes"

  private val DST_ATTRIBUTES: String = "dst_attributes"

  private val EDGE_ATTRIBUTES: String = "edge_attributes"

  /** The names that conflict with the internal columns or with the result columns. */
  private val RESERVED_NAMES: Seq[String] = Seq(
    ID,
    HOP,
    SRC,
    DST,
    SRC_ID,
    SRC_ATTRIBUTES,
    DST_ATTRIBUTES,
    EDGE_ATTRIBUTES,
    STOPPED,
    IS_TARGET)

  /**
   * A column of the vertex where the hop starts.
   *
   * @param name
   *   the vertex column name
   * @return
   *   the column, for the update expressions, the conditions and the edge filter
   *
   * @since 4.5.0
   */
  def srcAttr(name: String): Column = col(SRC_ATTRIBUTES).getField(name)

  /**
   * A column of the vertex where the hop ends.
   *
   * @param name
   *   the vertex column name
   * @return
   *   the column, for the update expressions, the conditions and the edge filter
   *
   * @since 4.5.0
   */
  def dstAttr(name: String): Column = col(DST_ATTRIBUTES).getField(name)

  /**
   * A column of the traversed edge.
   *
   * @param name
   *   the edge column name
   * @return
   *   the column, for the update expressions, the conditions and the edge filter
   *
   * @since 4.5.0
   */
  def edgeAttr(name: String): Column = col(EDGE_ATTRIBUTES).getField(name)
}
