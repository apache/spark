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

import scala.annotation.varargs

import org.apache.spark.annotation.Experimental
import org.apache.spark.graph.{GraphErrors, GraphFrame, GraphUtils}
import org.apache.spark.graph.GraphFrame.{DST, EDGE, ID, SRC}
import org.apache.spark.sql.{AnalysisException, Column, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.util.QuotingUtils.quoteIdentifier
import org.apache.spark.sql.functions.{col, expr, struct}
import org.apache.spark.sql.types.{StructField, StructType}

/**
 * :: Experimental :: This is a primitive for implementing graph algorithms. This method
 * aggregates messages from the neighboring edges and vertices of each vertex.
 *
 * For each triplet (source vertex, edge, destination vertex), this can send a message to the
 * source and/or destination vertices.
 *   - `AggregateMessages.sendToSrc()` sends a message to the source vertex of each triplet
 *   - `AggregateMessages.sendToDst()` sends a message to the destination vertex of each triplet
 *   - `AggregateMessages.agg` specifies the aggregation functions for the messages sent to each
 *     vertex. It also runs the aggregation, computing a DataFrame with one row for each vertex
 *     that receives at least one message. The DataFrame has the columns:
 *     - the vertex ID (named `GraphFrame.ID`)
 *     - one aggregate of the messages sent to the vertex for each aggregation function, with the
 *       name given to the `Column` specified in `AggregateMessages.agg()`
 *
 * When specifying the messages and aggregation function, the user may reference columns using:
 *   - `AggregateMessages.src`: column for source vertex of edge
 *   - `AggregateMessages.edge`: column for edge
 *   - `AggregateMessages.dst`: column for destination vertex of edge
 *   - `AggregateMessages.msg`: message sent to vertex (for aggregation function)
 *
 * Internally, this API builds triplets for each direction that has messages: it joins the
 * vertices to the edges up to twice to get the vertex state on both ends of each edge. An
 * important internal optimization detects which vertex columns the messages of each direction
 * reference, and skips the join for an end of the edge whose state is not referenced. The vertex
 * ID alone does not need a join, because it is taken from the edge. Without these joins this API
 * is much faster, so avoid referencing vertex state that the messages do not need. For example,
 * `AggregateMessages.dst(GraphFrame.ID)` and `AggregateMessages.edge(GraphFrame.DST)` are equally
 * cheap, but `AggregateMessages.dst("age")` needs a join. If you need bidirectional messages, you
 * may consider first transforming the graph to undirected (`GraphFrame.asUndirected`) and then
 * sending messages in one direction only, with `sendToDst()` and `AggregateMessages.src`, instead
 * of sending messages in both directions.
 *
 * The result is lazy, so persist it if you reuse it. If you use this operation to write an
 * iterative algorithm, also checkpoint the results (`checkpoint()` or `localCheckpoint()`) to cut
 * their growing lineage.
 *
 * We can use this function to compute the in-degree of each vertex:
 * {{{
 *   val g: GraphFrame = ...
 *   val inDeg: DataFrame =
 *     g.aggregateMessages.sendToDst(lit(1)).agg(sum(AggregateMessages.msg))
 * }}}
 *
 * @since 4.5.0
 */
@Experimental
class AggregateMessages private[graph] (private val graph: GraphFrame) {

  import AggregateMessages.{DST_ID, MSG_COL_NAME, SRC_ID}

  private var msgToSrc: Seq[Column] = Nil

  private var msgToDst: Seq[Column] = Nil

  private def sparkSession: SparkSession = graph.vertices.sparkSession

  /**
   * Sends messages to the source vertex of each edge. Calling it again replaces the messages that
   * were set before.
   *
   * @param value
   *   the message column
   * @param values
   *   more message columns. If any are given, the message is a struct of all the columns; select
   *   its fields with `AggregateMessages.msg("name")`
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  @varargs
  def sendToSrc(value: Column, values: Column*): this.type = {
    msgToSrc = value +: values
    this
  }

  /**
   * Sends messages to the source vertex of each edge, specifying the messages as SQL expressions.
   * Calling it again replaces the messages that were set before.
   *
   * @param value
   *   the message, as a SQL expression
   * @param values
   *   more messages, as SQL expressions. If any are given, the message is a struct of all of
   *   them; select its fields with `AggregateMessages.msg("name")`
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  @varargs
  def sendToSrc(value: String, values: String*): this.type =
    sendToSrc(expr(value), values.map(expr): _*)

  /**
   * Sends messages to the destination vertex of each edge. Calling it again replaces the messages
   * that were set before.
   *
   * @param value
   *   the message column
   * @param values
   *   more message columns. If any are given, the message is a struct of all the columns; select
   *   its fields with `AggregateMessages.msg("name")`
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  @varargs
  def sendToDst(value: Column, values: Column*): this.type = {
    msgToDst = value +: values
    this
  }

  /**
   * Sends messages to the destination vertex of each edge, specifying the messages as SQL
   * expressions. Calling it again replaces the messages that were set before.
   *
   * @param value
   *   the message, as a SQL expression
   * @param values
   *   more messages, as SQL expressions. If any are given, the message is a struct of all of
   *   them; select its fields with `AggregateMessages.msg("name")`
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  @varargs
  def sendToDst(value: String, values: String*): this.type =
    sendToDst(expr(value), values.map(expr): _*)

  /**
   * Runs the aggregation, returning the resulting DataFrame of aggregated messages. This is a lazy
   * operation: it runs no Spark job and persists nothing, so persist the result if you reuse it.
   *
   * When messages are sent in both directions, they must have the same structure: messages with
   * several columns are matched by field name, not by position, so the fields may come in a
   * different order but must have the same names.
   *
   * This returns a DataFrame with schema:
   *   - column "id": vertex ID
   *   - aggCol: aggregate result
   *   - aggCols: one column with the result of each additional defined aggregation
   *
   * To join this with the original `GraphFrame.vertices`, you can run an inner join of the form:
   * {{{
   *   val g: GraphFrame = ...
   *   val aggResult = g.aggregateMessages
   *     .sendToSrc(AggregateMessages.dst("age"))
   *     .agg(sum(AggregateMessages.msg).as("neighborAges"))
   *   aggResult.join(g.vertices, GraphFrame.ID)
   * }}}
   *
   * @param aggCol
   *   the aggregation of the messages, for example `sum(AggregateMessages.msg)`
   * @param aggCols
   *   more aggregations of the messages
   * @return
   *   a lazy `DataFrame` in the form "| id | agg1 | agg2 | ... |", with one column for each
   *   aggregation
   * @throws org.apache.spark.SparkRuntimeException
   *   if messages are sent neither to src nor to dst; set them with `sendToSrc()` or
   *   `sendToDst()`
   * @throws org.apache.spark.sql.AnalysisException
   *   if the messages cannot be resolved, or the messages to src and to dst do not have the same
   *   field names
   *
   * @since 4.5.0
   */
  @varargs
  @throws[AnalysisException]
  def agg(aggCol: Column, aggCols: Column*): DataFrame = {
    if (msgToSrc.isEmpty && msgToDst.isEmpty) {
      throw GraphErrors.noMessagesError("aggregateMessages", Seq("sendToSrc", "sendToDst"))
    }

    def message(columns: Seq[Column]): Column = columns match {
      case Seq(c) => c
      case _ => struct(columns: _*)
    }

    // The triplets are built for each direction, so that each one joins only the vertices that
    // its own messages need. The directions are unioned by name, so that the fields of struct
    // messages are matched by name and not by position.
    val messages = Seq(SRC -> msgToSrc, DST -> msgToDst)
      .collect {
        case (side, columns) if columns.nonEmpty =>
          buildTriplets(columns).select(col(side)(ID).as(ID), message(columns).as(MSG_COL_NAME))
      }
      .reduce(_.unionByName(_))

    messages.groupBy(ID).agg(aggCol, aggCols: _*)
  }

  /**
   * Runs the aggregation, specifying the aggregations as SQL expressions.
   *
   * See the overloaded method documentation for more details.
   *
   * @param aggCol
   *   the aggregation of the messages, as a SQL expression, for example "sum(MSG)"
   * @param aggCols
   *   more aggregations of the messages, as SQL expressions
   * @return
   *   a lazy `DataFrame` in the form "| id | agg1 | agg2 | ... |", with one column for each
   *   aggregation
   * @throws org.apache.spark.SparkRuntimeException
   *   if messages are sent neither to src nor to dst; set them with `sendToSrc()` or
   *   `sendToDst()`
   * @throws org.apache.spark.sql.AnalysisException
   *   if the messages cannot be resolved, or the messages to src and to dst do not have the same
   *   field names
   *
   * @since 4.5.0
   */
  @varargs
  @throws[AnalysisException]
  def agg(aggCol: String, aggCols: String*): DataFrame =
    agg(expr(aggCol), aggCols.map(expr): _*)

  /**
   * The edges as the "src", "edge" and "dst" struct columns, and no other columns, so that a star
   * in a message expands to these three only. The structs have only the fields that `messages`
   * reference, and the vertex structs always have the "id". The vertices are joined only to the
   * endpoints whose fields other than "id" are referenced; the other endpoints get a struct with
   * the "id" from the edge. The "edge" column is present only if `messages` reference it.
   */
  private def buildTriplets(messages: Seq[Column]): DataFrame = {
    val vertices = graph.vertices
    val edges = graph.edges
    val schema = StructType(
      Seq(
        StructField(SRC, vertices.schema),
        StructField(EDGE, edges.schema),
        StructField(DST, vertices.schema)))
    val refs = GraphUtils.referencedFields(sparkSession, schema, messages)

    def nest(df: DataFrame, fields: Set[String]): Column =
      struct(df.columns.filter(fields.contains).map(c => col(quoteIdentifier(c))).toSeq: _*)

    val edgeFields = refs.getOrElse(EDGE, Set.empty)
    val edgeColumns = Seq(col(SRC).as(SRC_ID), col(DST).as(DST_ID)) ++
      (if (edgeFields.isEmpty) Nil else Seq(nest(edges, edgeFields).as(EDGE)))

    Seq(SRC -> SRC_ID, DST -> DST_ID).foldLeft(edges.select(edgeColumns: _*)) {
      case (df, (side, idColumn)) =>
        val fields = refs.getOrElse(side, Set.empty)
        if (fields.subsetOf(Set(ID))) {
          df.withColumn(side, struct(col(idColumn).as(ID)))
        } else {
          df.join(
            vertices.select(col(ID).as(idColumn), nest(vertices, fields + ID).as(side)),
            idColumn)
        }
    }.select((Seq(SRC) ++ (if (edgeFields.isEmpty) Nil else Seq(EDGE)) :+ DST).map(col): _*)
  }
}

/**
 * :: Experimental :: Companion object with the message column name and the columns to reference
 * in messages and aggregations.
 *
 * @since 4.5.0
 */
@Experimental
object AggregateMessages {

  /**
   * The column name of the messages in the aggregation, used in `AggregateMessages.msg`.
   *
   * @since 4.5.0
   */
  val MSG_COL_NAME: String = "MSG"

  private val SRC_ID: String = "src_id"

  private val DST_ID: String = "dst_id"

  /**
   * The source vertex of the edge, for specifying messages.
   *
   * @return
   *   the "src" struct column, with the vertex columns as fields
   *
   * @since 4.5.0
   */
  def src: Column = col(SRC)

  /**
   * The destination vertex of the edge, for specifying messages.
   *
   * @return
   *   the "dst" struct column, with the vertex columns as fields
   *
   * @since 4.5.0
   */
  def dst: Column = col(DST)

  /**
   * The edge, for specifying messages.
   *
   * @return
   *   the "edge" struct column, with the edge columns as fields
   *
   * @since 4.5.0
   */
  def edge: Column = col(EDGE)

  /**
   * The message sent to the vertex, for specifying the aggregation functions.
   *
   * @return
   *   the "MSG" column: the message, or a struct of the messages if several are sent
   *
   * @since 4.5.0
   */
  def msg: Column = col(MSG_COL_NAME)
}
