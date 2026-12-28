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
import org.apache.spark.graph.GraphFrame.{DST, EDGE, ID, SRC}
import org.apache.spark.internal.{Logging, LogKeys}
import org.apache.spark.sql.{AnalysisException, Column, DataFrame, Row, SparkSession}
import org.apache.spark.sql.catalyst.util.QuotingUtils.quoteIdentifier
import org.apache.spark.sql.functions.{array, coalesce, col, explode, expr, lit, max, struct, when}
import org.apache.spark.sql.graph.{GraphCheckpointer, GraphConf, ParquetCheckpointer, PersistCheckpointer}
import org.apache.spark.sql.types.{StructField, StructType}
import org.apache.spark.storage.StorageLevel

/**
 * :: Experimental :: A Pregel-like bulk-synchronous message-passing API based on DataFrame
 * operations.
 *
 * See <a href="https://doi.org/10.1145/1807167.1807184">Malewicz et al., Pregel: a system for
 * large-scale graph processing</a> for a detailed description of the Pregel model.
 *
 * Get an instance with `GraphFrame.pregel`, describe the computation with the setters, and call
 * `run()`. A run starts by computing the vertex state: the new vertex columns defined with
 * `withVertexColumn`, from their initial expressions. Then each iteration (superstep) has three
 * phases:
 *   - every edge triplet (source vertex, edge, destination vertex) sends messages to its source
 *     and destination vertices, defined with `sendMsgToSrc` and `sendMsgToDst`
 *   - the messages are aggregated for each receiving vertex, defined with `aggMsgs`
 *   - the new vertex columns are updated from their previous values and the aggregated message,
 *     with the update expressions of `withVertexColumn`
 *
 * The expressions can reference:
 *   - in the initial expressions of `withVertexColumn` and `setInitialActiveVertexExpression`:
 *     the vertex columns, with `col("name")`
 *   - in the messages: the source vertex, the edge and the destination vertex, with
 *     `Pregel.src("name")`, `Pregel.edge("name")` and `Pregel.dst("name")`. The vertex columns
 *     there are the vertex columns of the graph and the new vertex columns, with the values of
 *     the previous iteration
 *   - in the aggregation: the messages, with `Pregel.msg`, and the receiving vertex ID, with
 *     `col("id")`
 *   - in the update expressions of `withVertexColumn` and `setUpdateActiveVertexExpression`: the
 *     vertex columns and the new vertex columns with the values of the previous iteration, with
 *     `col("name")`, and the aggregated message, with `Pregel.msg`
 *
 * Important facts about the semantics:
 *   - NULL messages are not sent. The aggregated message is NULL for a vertex that receives no
 *     message, and the update expressions are evaluated for it anyway.
 *   - All the update expressions of an iteration are evaluated together: they see the values of
 *     the previous iteration, not the updated values of each other.
 *   - Edges whose "src" or "dst" is not in `GraphFrame.vertices` make the graph invalid, which is
 *     out of contract (see `GraphFrame.validate()`): messages to such a vertex are dropped, and
 *     whether such an edge sends its other messages depends on the vertex columns that the
 *     messages reference and on `setSkipMessagesFromNonActiveVertices`.
 *   - Spark may evaluate any of the expressions again on the same input, for example when it
 *     recomputes lost data, so all of them must be deterministic: with `rand()`, for example, the
 *     result is undefined.
 *
 * The run ends after `setMaxIter` iterations, or earlier:
 *   - with `setEarlyStopping`, when an iteration sends no message. That iteration does not update
 *     the vertices
 *   - with `setStopIfAllNonActiveVertices`, when no vertex is active after an iteration. The
 *     active flag of each vertex is computed with `setInitialActiveVertexExpression` and
 *     `setUpdateActiveVertexExpression`, which are evaluated only if this option or
 *     `setSkipMessagesFromNonActiveVertices` is set
 *
 * Example code for PageRank (without the handling of the vertices with no outgoing edges):
 * {{{
 *   val g: GraphFrame = ...
 *   val numVertices = g.vertices.count()
 *   val alpha = 0.15
 *   val ranks = g.joinVertices(g.outDegrees).pregel
 *     .withVertexColumn(
 *       "rank",
 *       lit(1.0 / numVertices),
 *       coalesce(Pregel.msg, lit(0.0)) * (1.0 - alpha) + alpha / numVertices)
 *     .sendMsgToDst(Pregel.src("rank") / Pregel.src("outDegree"))
 *     .aggMsgs(sum(Pregel.msg))
 *     .run()
 * }}}
 *
 * Performance: the edges are stored once for the run, with only their columns that the messages
 * reference and hash-partitioned by "src", and so is the vertex state of every iteration, with
 * only "id", the new vertex columns and the vertex columns that the expressions reference,
 * hash-partitioned by "id". So joining the source vertices with the edges shuffles neither side,
 * and an iteration shuffles only the messages for the aggregation. The destination vertices are
 * joined only if the messages reference their columns other than "id", or if
 * `setSkipMessagesFromNonActiveVertices` is set and some message goes to the source vertices,
 * because that needs the active flags of the destination vertices: that join shuffles all the
 * edges in every iteration, so avoid referencing `Pregel.dst` columns if possible. For example,
 * to send messages in both directions from the source vertex state only, transform the graph with
 * `GraphFrame.asUndirected()` and use `sendMsgToDst` only. An iteration runs the Spark jobs that
 * store the state, one more job that checks the stopping conditions if `setEarlyStopping` or
 * `setStopIfAllNonActiveVertices` is set, and in the MEMORY mode a lineage cut every
 * `getCheckpointInterval` iterations.
 *
 * The edges and the vertex states are stored as configured by "spark.graph.staticDataMode". In
 * the DISK mode, the default, they are Parquet files in the working directory (see `setWorkDir`),
 * so a referenced column of a type that Parquet cannot store, such as `CalendarIntervalType`
 * returned by `make_interval`, fails the run. In the MEMORY mode they are persisted with
 * `getIntermediateStorageLevel`, and the lineage of the vertex state is cut every
 * `getCheckpointInterval` iterations: see `setCheckpointInterval` for how to choose it. The
 * intermediate data is released before `run()` returns, and the result does not depend on it.
 *
 * @since 4.5.0
 */
@Experimental
class Pregel private[graph] (private val graph: GraphFrame) {

  import Pregel._

  private var maxIter: Int = 10

  private var newColumnNames: Seq[String] = Nil

  private var newColumnInits: Seq[Column] = Nil

  private var newColumnUpdates: Seq[Column] = Nil

  // The side of the triplet that receives each message, SRC or DST, and the message.
  private var messages: Seq[(String, Column)] = Nil

  private var aggregation: Option[Column] = None

  private var earlyStopping: Boolean = false

  private var stopIfAllNonActiveVertices: Boolean = false

  private var skipMessagesFromNonActiveVertices: Boolean = false

  private var initialActiveVertexExpression: Column = lit(true)

  private var updateActiveVertexExpression: Column = lit(true)

  private var intermediateStorageLevel: Option[StorageLevel] = None

  private var checkpointInterval: Option[Int] = None

  private var useLocalCheckpoints: Option[Boolean] = None

  private var jobDescriptionPrefix: Option[String] = None

  private var workDir: Option[String] = None

  private def sparkSession: SparkSession = graph.vertices.sparkSession

  /**
   * Sets the maximum number of iterations (default: 10). Each iteration runs at least one join
   * and one Spark job.
   *
   * @param value
   *   the maximum number of iterations, positive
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
   * Adds a vertex column that is initialized at the start of the run and updated in every
   * iteration. Call it once for each column; at least one is required. The result has these
   * columns, in the order in which they were added.
   *
   * @param colName
   *   the name of the new column. It cannot be the name of a vertex column, of another new
   *   column, or an internal name: see `run()`
   * @param initialExpr
   *   the initial value, an expression over the vertex columns
   * @param updateAfterAggMsgsExpr
   *   the value after an iteration, an expression over the vertex columns, the new vertex columns
   *   with their values from the previous iteration, and the aggregated message `Pregel.msg`,
   *   which is NULL if the vertex received no message
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def withVertexColumn(
      colName: String,
      initialExpr: Column,
      updateAfterAggMsgsExpr: Column): this.type = {
    newColumnNames :+= colName
    newColumnInits :+= initialExpr
    newColumnUpdates :+= updateAfterAggMsgsExpr
    this
  }

  /**
   * Adds a vertex column, specifying the expressions in SQL, for example
   * `withVertexColumn("value", "0", "coalesce(_pregel_msg_, value)")`. See the overloaded method
   * documentation for more details.
   *
   * @param colName
   *   the name of the new column
   * @param initialExpr
   *   the initial value, as a SQL expression
   * @param updateAfterAggMsgsExpr
   *   the value after an iteration, as a SQL expression
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def withVertexColumn(
      colName: String,
      initialExpr: String,
      updateAfterAggMsgsExpr: String): this.type =
    withVertexColumn(colName, expr(initialExpr), expr(updateAfterAggMsgsExpr))

  /**
   * Adds a message that every edge triplet sends to its source vertex. Call it several times to
   * send several messages; all of them must have the same type, and they are aggregated together
   * with the messages sent with `sendMsgToDst`. A NULL message is not sent.
   *
   * @param msgExpr
   *   the message, an expression over `Pregel.src`, `Pregel.edge` and `Pregel.dst`
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def sendMsgToSrc(msgExpr: Column): this.type = {
    messages :+= SRC -> msgExpr
    this
  }

  /**
   * Adds a message that every edge triplet sends to its source vertex, as a SQL expression, for
   * example "dst.value". See the overloaded method documentation for more details.
   *
   * @param msgExpr
   *   the message, as a SQL expression
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def sendMsgToSrc(msgExpr: String): this.type = sendMsgToSrc(expr(msgExpr))

  /**
   * Adds a message that every edge triplet sends to its destination vertex. Call it several times
   * to send several messages; all of them must have the same type, and they are aggregated
   * together with the messages sent with `sendMsgToSrc`. A NULL message is not sent.
   *
   * @param msgExpr
   *   the message, an expression over `Pregel.src`, `Pregel.edge` and `Pregel.dst`
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def sendMsgToDst(msgExpr: Column): this.type = {
    messages :+= DST -> msgExpr
    this
  }

  /**
   * Adds a message that every edge triplet sends to its destination vertex, as a SQL expression,
   * for example "src.value". See the overloaded method documentation for more details.
   *
   * @param msgExpr
   *   the message, as a SQL expression
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def sendMsgToDst(msgExpr: String): this.type = sendMsgToDst(expr(msgExpr))

  /**
   * Sets how the messages to a vertex are aggregated. It is required.
   *
   * @param aggExpr
   *   an aggregate expression over `Pregel.msg`, for example `sum(Pregel.msg)`; it can reference
   *   the receiving vertex ID too, with `col("id")`
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def aggMsgs(aggExpr: Column): this.type = {
    aggregation = Some(aggExpr)
    this
  }

  /**
   * Sets how the messages to a vertex are aggregated, as a SQL expression, for example
   * "sum(_pregel_msg_)". See the overloaded method documentation for more details.
   *
   * @param aggExpr
   *   the aggregation, as a SQL expression
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def aggMsgs(aggExpr: String): this.type = aggMsgs(expr(aggExpr))

  /**
   * Sets whether the run stops when an iteration sends no message (default: false). The vertices
   * are not updated by that iteration. Use it when the number of iterations needed is hard to
   * guess, and set a large `setMaxIter`. Checking for messages costs one Spark job per iteration,
   * which reads the stored vertex state.
   *
   * @param value
   *   whether to stop when no message is sent
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setEarlyStopping(value: Boolean): this.type = {
    earlyStopping = value
    this
  }

  /**
   * Sets whether the run stops when no vertex is active after an iteration (default: false), like
   * the vertices voting to halt in the Pregel paper. Checking the vertices costs one Spark job
   * per iteration, which reads the stored vertex state. See `setInitialActiveVertexExpression`
   * and `setUpdateActiveVertexExpression`.
   *
   * @param value
   *   whether to stop when no vertex is active
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setStopIfAllNonActiveVertices(value: Boolean): this.type = {
    stopIfAllNonActiveVertices = value
    this
  }

  /**
   * Sets whether the messages of the non-active vertices are not sent (default: false): the
   * messages to the destination vertices are sent only by active source vertices, and the
   * messages to the source vertices only by active destination vertices. For example, a shortest
   * paths algorithm needs to send the distances only from the vertices whose distances changed in
   * the previous iteration. Do not set it for algorithms that need the messages of all the
   * vertices in every iteration, such as PageRank or label propagation.
   *
   * The non-active vertices are filtered out before the messages are computed. With messages to
   * the source vertices, the active flags of the destination vertices are needed, which joins the
   * destination vertices: see the performance notes of the class.
   *
   * @param value
   *   whether to skip the messages of the non-active vertices
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setSkipMessagesFromNonActiveVertices(value: Boolean): this.type = {
    skipMessagesFromNonActiveVertices = value
    this
  }

  /**
   * Sets the initial active flag of each vertex (default: `lit(true)`, all the vertices are
   * active). For example, a shortest paths algorithm from a few landmarks can start with only the
   * landmarks active. A NULL flag is false. The flag is used only if
   * `setStopIfAllNonActiveVertices` or `setSkipMessagesFromNonActiveVertices` is set.
   *
   * @param expression
   *   a boolean expression over the vertex columns
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setInitialActiveVertexExpression(expression: Column): this.type = {
    initialActiveVertexExpression = expression
    this
  }

  /**
   * Sets the initial active flag of each vertex, as a SQL expression. See the overloaded method
   * documentation for more details.
   *
   * @param expression
   *   a boolean SQL expression over the vertex columns
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setInitialActiveVertexExpression(expression: String): this.type =
    setInitialActiveVertexExpression(expr(expression))

  /**
   * Sets the active flag of each vertex after an iteration (default: `lit(true)`). It is
   * evaluated together with the update expressions of `withVertexColumn` and sees the same
   * values: the values of the previous iteration and `Pregel.msg`. To compare with the updated
   * value of a new column, repeat its update expression: for PageRank with a tolerance,
   * `abs(newRank - col("rank")) >= tolerance`, where `newRank` is the update expression of
   * "rank". A NULL flag is false. The flag is used only if `setStopIfAllNonActiveVertices` or
   * `setSkipMessagesFromNonActiveVertices` is set.
   *
   * @param expression
   *   a boolean expression over the vertex columns, the new vertex columns and `Pregel.msg`
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setUpdateActiveVertexExpression(expression: Column): this.type = {
    updateActiveVertexExpression = expression
    this
  }

  /**
   * Sets the active flag of each vertex after an iteration, as a SQL expression, for example
   * "_pregel_msg_ IS NOT NULL". See the overloaded method documentation for more details.
   *
   * @param expression
   *   a boolean SQL expression over the vertex columns, the new vertex columns and the message
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setUpdateActiveVertexExpression(expression: String): this.type =
    setUpdateActiveVertexExpression(expr(expression))

  /**
   * Sets the storage level of the intermediate data in the MEMORY mode of
   * "spark.graph.staticDataMode", of local checkpoints, and of the result when it is a local
   * checkpoint (default: the "spark.graph.storageLevel" configuration or, if it is not set, the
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
   * Gets the storage level of the intermediate data and of the local checkpoints.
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
   * Sets the checkpoint interval in iterations (default: the "spark.graph.checkpointInterval"
   * configuration). It applies only to the MEMORY mode of "spark.graph.staticDataMode": in the
   * DISK mode every iteration stores the vertex state into files, which cuts the lineage anyway,
   * so the interval does nothing there. A non-positive value disables checkpoints.
   *
   * Checkpoints cut the lineage of the vertex state, and they are not free. But between two
   * checkpoints the query plan grows exponentially, not linearly: every iteration reads the state
   * of the previous one two or three times (for the source vertices, for the messages and, if the
   * messages reference them, for the destination vertices), and a persisted state keeps its whole
   * plan. So the plan of an iteration contains the plan of the state after the last checkpoint up
   * to 2^k or 3^k times, k iterations later. The planning of such plans runs on the driver, and
   * its cost does not depend on the data size: with Spark's own query engine, the driver can run
   * out of memory after about 10 iterations without a checkpoint. A small interval, such as the
   * default of 2, is recommended. A run logs a warning if more than 4 iterations can follow each
   * other without a checkpoint.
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
   * Sets whether to use local checkpoints instead of reliable checkpoints, for the vertex state
   * in the MEMORY mode of "spark.graph.staticDataMode" and for the result (default: true if the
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
   * Sets the prefix of the Spark job descriptions of this algorithm (default: "Pregel"). The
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
   *   the prefix set with `setJobDescriptionPrefix`, or "Pregel" if it is not set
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
   * Runs the computation. This is an eager operation that runs Spark jobs in every iteration. The
   * jobs have descriptions such as "Pregel: iteration 2 / 10" in the Spark UI, with the prefix
   * from `getJobDescriptionPrefix`. The job description of the caller is restored when the method
   * returns or throws.
   *
   * The result has one row for each vertex, with the columns "id" and the new vertex columns of
   * `withVertexColumn`, with their values after the last iteration. The other vertex columns are
   * not in the result: join them with `GraphFrame.joinVertices` or with `GraphFrame.vertices` if
   * needed.
   *
   * Reserved names: the run fails before it runs any Spark job if a vertex column or a new vertex
   * column is named "_pregel_msg_", "_pregel_is_active" or "_pregel_received", compared according
   * to "spark.sql.caseSensitive". The run uses these names for internal columns.
   *
   * The result is a checkpoint that the caller owns (a local checkpoint if
   * `getUseLocalCheckpoints` is true). A local checkpoint keeps its blocks on the executors until
   * the result is garbage collected; it is lost together with the executors that store it, and
   * reading the result fails after that. A reliable checkpoint keeps its files in the checkpoint
   * directory of the `SparkContext`, after the result is garbage collected as well, unless
   * "spark.cleaner.referenceTracking.cleanCheckpoints" is true.
   *
   * @return
   *   the checkpointed vertex state, in the form "| id | col1 | col2 | ... |"
   * @throws org.apache.spark.SparkIllegalArgumentException
   *   if no new vertex column is added, or the aggregation is not set
   * @throws org.apache.spark.SparkRuntimeException
   *   if no message is set
   * @throws org.apache.spark.sql.AnalysisException
   *   if an expression cannot be resolved; `COLUMN_ALREADY_EXISTS` if a new vertex column has the
   *   name of a vertex column or of another new vertex column; `GRAPH_RESERVED_COLUMN_NAME` or
   *   `GRAPH_RESERVED_NEW_COLUMN_NAME` if a vertex column or a new vertex column has a reserved
   *   name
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
    val aggExpr = validateParameters()
    val plan = planIterations(aggExpr)
    GraphUtils.withRestoredJobDescription(sparkSession)(runIterations(plan))
  }

  /**
   * What an iteration needs, found by analyzing the expressions against the schemas only, so that
   * wrong expressions fail before any Spark job.
   *
   * @param stateColumns
   *   the columns of the stored vertex state: "id", the referenced vertex columns, the new vertex
   *   columns and the internal flags
   * @param edgeFields
   *   the edge columns that the messages reference
   * @param srcFields
   *   the state columns of the "src" struct; `None` if the source vertices are not joined
   * @param dstFields
   *   the state columns of the "dst" struct; `None` if the destination vertices are not joined
   * @param sentMessages
   *   the receiving side and the message, with the active checks added
   */
  private case class IterationPlan(
      aggExpr: Column,
      stateColumns: Seq[String],
      edgeFields: Seq[String],
      srcFields: Option[Seq[String]],
      dstFields: Option[Seq[String]],
      filterActiveSrc: Boolean,
      filterActiveDst: Boolean,
      sentMessages: Seq[(String, Column)],
      initialState: DataFrame)

  private def useActiveFlag: Boolean =
    skipMessagesFromNonActiveVertices || stopIfAllNonActiveVertices

  private def planIterations(aggExpr: Column): IterationPlan = {
    val spark = sparkSession
    val vertices = graph.vertices
    val edges = graph.edges
    val vertexColumns = vertices.columns.toSeq
    val newColumns = newColumnInits.zip(newColumnNames).map { case (init, name) => init.as(name) }
    val activeColumn =
      if (useActiveFlag) Seq(coalesce(initialActiveVertexExpression, lit(false)).as(ACTIVE))
      else Nil
    // The state with all the vertex columns, for the analysis only.
    val fullState = vertices.select(vertexColumns.map(quoted) ++ newColumns ++ activeColumn: _*)

    // With messages in one direction only, the non-active senders are filtered out before the
    // join; with both, each message checks its own sender.
    val receivers = messages.map(_._1).toSet
    val filterActiveSrc = skipMessagesFromNonActiveVertices && receivers == Set(DST)
    val filterActiveDst = skipMessagesFromNonActiveVertices && receivers == Set(SRC)
    val sentMessages = messages.map { case (receiver, message) =>
      if (skipMessagesFromNonActiveVertices && receivers.size > 1) {
        val sender = if (receiver == DST) SRC else DST
        receiver -> when(col(sender).getField(ACTIVE), message)
      } else {
        receiver -> message
      }
    }

    val tripletSchema = StructType(
      Seq(
        StructField(SRC, fullState.schema),
        StructField(EDGE, edges.schema),
        StructField(DST, fullState.schema)))
    val messageRefs =
      GraphUtils.referencedFields(spark, tripletSchema, sentMessages.map(_._2))
    // The message type, to analyze the update expressions.
    val emptyTriplets = spark.createDataFrame(java.util.List.of[Row](), tripletSchema)
    val messageField = aggregate(emptyTriplets, sentMessages, aggExpr).schema(MSG_COL_NAME)
    val updates =
      newColumnUpdates ++ (if (useActiveFlag) Seq(updateActiveVertexExpression) else Nil)
    val updateRefs =
      GraphUtils.referencedFields(spark, fullState.schema.add(messageField), updates).keySet

    def sideFields(side: String, filterActive: Boolean): Option[Set[String]] = {
      val fields = messageRefs.getOrElse(side, Set.empty)
      if (filterActive || !fields.subsetOf(Set(ID))) Some(fields + ID) else None
    }
    val srcFields = sideFields(SRC, filterActiveSrc)
    val dstFields = sideFields(DST, filterActiveDst)
    val referenced =
      updateRefs ++ srcFields.getOrElse(Set.empty) ++ dstFields.getOrElse(Set.empty)
    val carried = vertexColumns.filter(c => c != ID && referenced.contains(c))
    val stateColumns = (ID +: carried) ++ newColumnNames ++
      (if (useActiveFlag) Seq(ACTIVE) else Nil)
    def ordered(fields: Set[String]): Seq[String] = stateColumns.filter(fields.contains)

    IterationPlan(
      aggExpr = aggExpr,
      stateColumns = stateColumns,
      edgeFields = edges.columns.toSeq.filter(messageRefs.getOrElse(EDGE, Set.empty).contains),
      srcFields = srcFields.map(ordered),
      dstFields = dstFields.map(ordered),
      filterActiveSrc = filterActiveSrc,
      filterActiveDst = filterActiveDst,
      sentMessages = sentMessages,
      initialState = fullState.select(stateColumns.map(quoted): _*))
  }

  private def runIterations(plan: IterationPlan): DataFrame = {
    val spark = sparkSession
    val staticDataMode = GraphConf.staticDataMode(spark)
    val interval = getCheckpointInterval
    if (staticDataMode == GraphConf.StaticDataMode.MEMORY) {
      warnIfLongLineage(interval)
    }
    val useLocal = getUseLocalCheckpoints
    val storageLevel = getIntermediateStorageLevel
    val prefix = getJobDescriptionPrefix
    // The edges and the states are partitioned alike, so their joins do not shuffle them.
    val numPartitions = spark.sessionState.conf.numShufflePartitions
    val edgeColumns = Seq(col(SRC).as(EDGE_SRC), col(DST).as(EDGE_DST)) ++
      (if (plan.edgeFields.isEmpty) Nil
       else Seq(struct(plan.edgeFields.map(quoted): _*).as(EDGE)))

    // What the run stores, released before it returns. A lineage cut and a checkpointer are
    // tracked from their creation until their release returns, so that an interrupted release
    // does not leave anything behind.
    val checkpointers = mutable.ArrayBuffer.empty[GraphCheckpointer]
    // The lineage cuts of the MEMORY mode: the last one, and an older one while it is released.
    val lineageCuts = mutable.ArrayBuffer.empty[DataFrame]
    var result: Option[DataFrame] = None
    try {
      // The edges are the only data of `edges`, and the stack of `states` is the vertex state of
      // the last one or two iterations.
      val edges = newCheckpointer(spark, staticDataMode)
      checkpointers += edges
      val states = newCheckpointer(spark, staticDataMode)
      checkpointers += states

      GraphUtils.setJobDescription(spark, prefix, "initialization")
      val storedEdges = edges.pushPartitioned(
        graph.edges.select(edgeColumns: _*),
        "edges",
        EDGE_SRC,
        numPartitions)
      var state = states.pushPartitioned(plan.initialState, "state-0", ID, numPartitions)
      var iteration = 0
      var stopped = false
      while (!stopped && iteration < maxIter) {
        iteration += 1
        GraphUtils.setJobDescription(spark, prefix, s"iteration $iteration / $maxIter")
        if (staticDataMode == GraphConf.StaticDataMode.MEMORY &&
          interval > 0 && iteration % interval == 0) {
          lineageCuts += GraphCheckpointer.checkpointResult(state, useLocal, storageLevel)
          state = lineageCuts.last
          // No stored state reads the older cuts anymore.
          while (lineageCuts.length > 1) {
            GraphCheckpointer.releaseResult(lineageCuts.head)
            lineageCuts.remove(0)
          }
        }
        val next = states.pushPartitioned(
          nextState(plan, state, storedEdges),
          s"state-$iteration",
          ID,
          numPartitions)
        // After the last iteration, the active flags cannot change the result.
        val (received, active) = checkStop(next, checkActive = iteration < maxIter)
        if (!received) {
          // The iteration that sends no message does not update the vertices.
          states.removeLast(1)
          stopped = true
        } else {
          states.evictAllButLastN(1)
          state = next
          stopped = !active
        }
      }

      GraphUtils.setJobDescription(spark, prefix, "materializing final result")
      result = Some(
        GraphCheckpointer.checkpointResult(
          state.select((ID +: newColumnNames).map(quoted): _*),
          useLocal,
          storageLevel))
      result.get
    } finally {
      try {
        releaseAll(
          lineageCuts.toList.map(cut => () => GraphCheckpointer.releaseResult(cut)) ++
            checkpointers.reverse.toList.map(checkpointer => () => checkpointer.close()))
      } catch {
        // The caller cannot release a result that is not returned.
        case e: Throwable =>
          result.foreach(GraphCheckpointer.releaseResult)
          throw e
      }
    }
  }

  /**
   * Runs the releases, each in its own `finally`: `releaseResult` and `close()` log only
   * non-fatal errors, and an interrupt, for example when a streaming query stops, must not skip
   * the others.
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

  /**
   * Warns if more than `MAX_ITERATIONS_WITHOUT_CHECKPOINT` iterations can run without a lineage
   * cut: the plans grow exponentially between the cuts, see `setCheckpointInterval`.
   */
  private def warnIfLongLineage(interval: Int): Unit = {
    val longest = if (interval > 0) interval.min(maxIter) else maxIter
    if (longest > MAX_ITERATIONS_WITHOUT_CHECKPOINT) {
      PregelLogging.warnLongLineage(longest, interval)
    }
  }

  /**
   * Whether the stored state `next` received any message and has any active vertex. Runs a Spark
   * job only if one of them is checked. The active flags are checked only if `checkActive`.
   */
  private def checkStop(next: DataFrame, checkActive: Boolean): (Boolean, Boolean) = {
    val checks = (if (earlyStopping) Seq(RECEIVED) else Nil) ++
      (if (stopIfAllNonActiveVertices && checkActive) Seq(ACTIVE) else Nil)
    if (checks.isEmpty) {
      (true, true)
    } else {
      // NULL if there are no vertices: nothing to continue with.
      val row = next.agg(max(col(checks.head)), checks.tail.map(c => max(col(c))): _*).head()
      val values = checks.indices.map(i => !row.isNullAt(i) && row.getBoolean(i))
      val byName = checks.zip(values).toMap
      (byName.getOrElse(RECEIVED, true), byName.getOrElse(ACTIVE, true))
    }
  }

  /** The vertex state after one iteration from `state`, not stored. */
  private def nextState(plan: IterationPlan, state: DataFrame, edges: DataFrame): DataFrame = {
    val current = state.select(plan.stateColumns.map(quoted): _*)
    val messages = aggregate(triplets(plan, current, edges), plan.sentMessages, plan.aggExpr)
    val (withMessages, receivedColumn) = if (earlyStopping) {
      (
        current.join(messages.withColumn(RECEIVED, lit(true)), Seq(ID), "left_outer"),
        Seq(coalesce(col(RECEIVED), lit(false)).as(RECEIVED)))
    } else {
      (current.join(messages, Seq(ID), "left_outer"), Nil)
    }
    val carried = plan.stateColumns.filter(c => c != ID && !isNewOrInternal(c)).map(quoted)
    val updated = newColumnUpdates.zip(newColumnNames).map { case (update, name) =>
      update.as(name)
    }
    val activeColumn =
      if (useActiveFlag) Seq(coalesce(updateActiveVertexExpression, lit(false)).as(ACTIVE))
      else Nil
    withMessages.select((col(ID) +: carried) ++ updated ++ activeColumn ++ receivedColumn: _*)
  }

  private def isNewOrInternal(column: String): Boolean =
    newColumnNames.contains(column) || column == ACTIVE

  /**
   * The edges as the "src", "edge" and "dst" struct columns, and no other columns, so that a star
   * in a message expands to these three only. A vertex struct has only "id" from the edge if its
   * side is not joined. The "edge" column is present only if the messages reference it.
   */
  private def triplets(plan: IterationPlan, state: DataFrame, edges: DataFrame): DataFrame = {
    def join(
        df: DataFrame,
        side: String,
        edgeKey: String,
        fields: Option[Seq[String]],
        filterActive: Boolean): DataFrame = fields match {
      case Some(names) =>
        val vertices = if (filterActive) state.filter(col(ACTIVE)) else state
        val key = s"_${side}_key"
        df.join(
          vertices.select(col(ID).as(key), struct(names.map(quoted): _*).as(side)),
          col(edgeKey) === col(key))
      case None =>
        df.withColumn(side, struct(col(edgeKey).as(ID)))
    }

    val withSrc = join(edges, SRC, EDGE_SRC, plan.srcFields, plan.filterActiveSrc)
    val withDst = join(withSrc, DST, EDGE_DST, plan.dstFields, plan.filterActiveDst)
    withDst.select(
      (Seq(SRC) ++ (if (plan.edgeFields.isEmpty) Nil else Seq(EDGE)) :+ DST).map(col): _*)
  }

  /** The non-NULL messages aggregated by the receiving vertex, as "id" and `MSG_COL_NAME`. */
  private def aggregate(
      triplets: DataFrame,
      sentMessages: Seq[(String, Column)],
      aggExpr: Column): DataFrame = {
    val sent = sentMessages match {
      case Seq((receiver, message)) =>
        triplets.select(col(receiver).getField(ID).as(ID), message.as(MSG_COL_NAME))
      case _ =>
        val structs = sentMessages.map { case (receiver, message) =>
          struct(col(receiver).getField(ID).as(ID), message.as(MSG_COL_NAME))
        }
        triplets
          .select(explode(array(structs: _*)).as(SENT))
          .select(
            col(SENT).getField(ID).as(ID),
            col(SENT).getField(MSG_COL_NAME).as(MSG_COL_NAME))
    }
    sent.filter(col(MSG_COL_NAME).isNotNull).groupBy(ID).agg(aggExpr.as(MSG_COL_NAME))
  }

  private def validateParameters(): Column = {
    if (newColumnNames.isEmpty) {
      throw GraphErrors.missingParameterError(
        OPERATION,
        "at least one new vertex column",
        Seq("withVertexColumn"))
    }
    if (messages.isEmpty) {
      throw GraphErrors.noMessagesError(OPERATION, Seq("sendMsgToSrc", "sendMsgToDst"))
    }
    val aggExpr = aggregation.getOrElse(
      throw GraphErrors.missingParameterError(OPERATION, "a message aggregation", Seq("aggMsgs")))

    val vertices = graph.vertices
    val resolver = GraphFrame.columnResolver(vertices)
    vertices.columns.find(c => RESERVED_NAMES.exists(resolver(_, c))).foreach { c =>
      throw GraphErrors.reservedColumnNameError(
        GraphErrors.VERTICES,
        c,
        OPERATION,
        RESERVED_NAMES)
    }
    newColumnNames.zipWithIndex.foreach { case (name, i) =>
      if (RESERVED_NAMES.exists(resolver(_, name))) {
        throw GraphErrors.reservedNewColumnNameError(name, OPERATION, RESERVED_NAMES)
      }
      if (vertices.columns.exists(resolver(_, name)) ||
        newColumnNames.take(i).exists(resolver(_, name))) {
        throw GraphErrors.columnAlreadyExistsError(name)
      }
    }
    aggExpr
  }

  private def newCheckpointer(
      spark: SparkSession,
      mode: GraphConf.StaticDataMode.Value): GraphCheckpointer = mode match {
    case GraphConf.StaticDataMode.DISK => ParquetCheckpointer(spark, "pregel", workDir)
    case GraphConf.StaticDataMode.MEMORY =>
      new PersistCheckpointer(spark, getIntermediateStorageLevel)
  }
}

/**
 * :: Experimental :: Companion object with the columns to reference in the expressions of
 * `Pregel`.
 *
 * @since 4.5.0
 */
@Experimental
object Pregel {

  /**
   * The column name of the messages, used in `Pregel.msg`. Vertex columns cannot have this name.
   *
   * @since 4.5.0
   */
  val MSG_COL_NAME: String = "_pregel_msg_"

  private val OPERATION: String = "pregel"

  private val DEFAULT_JOB_DESCRIPTION_PREFIX: String = "Pregel"

  private val ACTIVE: String = "_pregel_is_active"

  private val RECEIVED: String = "_pregel_received"

  private val EDGE_SRC: String = "_pregel_src"

  private val EDGE_DST: String = "_pregel_dst"

  private val SENT: String = "_pregel_sent"

  // A larger number of iterations without a lineage cut logs a warning in the MEMORY mode.
  private val MAX_ITERATIONS_WITHOUT_CHECKPOINT: Int = 4

  /** The names of the internal columns of the vertex state. */
  private val RESERVED_NAMES: Seq[String] = Seq(MSG_COL_NAME, ACTIVE, RECEIVED)

  private def quoted(name: String): Column = col(quoteIdentifier(name))

  /**
   * The message: the aggregated message in the update expressions, or a single message in the
   * aggregation.
   *
   * @return
   *   the message column
   *
   * @since 4.5.0
   */
  def msg: Column = col(MSG_COL_NAME)

  /**
   * A column of the source vertex of the edge triplet, for the messages.
   *
   * @param colName
   *   the name of a vertex column or of a new vertex column
   * @return
   *   the column, with the value of the previous iteration
   *
   * @since 4.5.0
   */
  def src(colName: String): Column = col(SRC).getField(colName)

  /**
   * A column of the destination vertex of the edge triplet, for the messages. Referencing a
   * column other than "id" joins the destination vertices in every iteration: see the performance
   * notes of `Pregel`.
   *
   * @param colName
   *   the name of a vertex column or of a new vertex column
   * @return
   *   the column, with the value of the previous iteration
   *
   * @since 4.5.0
   */
  def dst(colName: String): Column = col(DST).getField(colName)

  /**
   * A column of the edge of the edge triplet, for the messages.
   *
   * @param colName
   *   the edge column name
   * @return
   *   the column
   *
   * @since 4.5.0
   */
  def edge(colName: String): Column = col(EDGE).getField(colName)
}

/** The logger of `Pregel`, so that the public class does not expose the `Logging` methods. */
private object PregelLogging extends Logging {

  def warnLongLineage(iterations: Int, interval: Int): Unit = {
    logWarning(
      log"Pregel runs up to ${MDC(LogKeys.NUM_ITERATIONS, iterations)} iterations without a " +
        log"lineage cut (checkpoint interval ${MDC(LogKeys.CHECKPOINT_INTERVAL, interval)}). " +
        log"Every iteration reads the state of the previous one more than once, so the query " +
        log"plans grow exponentially between the cuts, which can exhaust the driver. Set a " +
        log"smaller interval with setCheckpointInterval or spark.graph.checkpointInterval.")
  }
}
