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

package org.apache.spark.examples.graph

import java.nio.file.Files

import org.apache.spark.graph.GraphFrame
import org.apache.spark.graph.lib.Pregel
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{abs, coalesce, col, lit, round, sum}

/**
 * An example of the Pregel API (`GraphFrame.pregel`): a naive PageRank of a small web of pages
 * that stops early once the ranks converge.
 *
 * The vertices are pages and the edges are links. In every iteration each page sends its rank,
 * divided by its number of outgoing links, to the pages it links to, and every page sums the
 * ranks it receives. A page stays active while its rank still changes by at least the tolerance,
 * and the run stops when no page is active. The example is naive: it assumes that every page has
 * at least one outgoing link, because the rank of a page without links would be lost.
 *
 * Run with
 * {{{
 * bin/run-example graph.PregelExample
 * }}}
 */
object PregelExample {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession
      .builder()
      .appName(s"${this.getClass.getSimpleName}")
      .getOrCreate()
    import spark.implicits._

    // Pregel stores the edges and the vertex state of every iteration in Parquet files in this
    // directory, as configured by spark.graph.staticDataMode (DISK by default). When it is not
    // set, the checkpoint directory of the SparkContext is used.
    spark.conf.set("spark.graph.workDir", Files.createTempDirectory("graph-work").toString)

    val links = Seq(
      ("home", "docs"),
      ("home", "blog"),
      ("home", "download"),
      ("docs", "home"),
      ("docs", "api"),
      ("api", "docs"),
      ("blog", "home"),
      ("blog", "docs"),
      ("download", "home"),
      ("faq", "docs"),
      ("faq", "home")).toDF("src", "dst")
    // The messages divide the rank by the number of outgoing links, so it is a vertex column.
    val pages = GraphFrame(links.select(col("src").as("id")).distinct(), links).outDegrees
    val web = GraphFrame(pages, links)

    val numPages = pages.count()
    val alpha = 0.15
    val tolerance = 1e-4
    val newRank = coalesce(Pregel.msg, lit(0.0)) * (1.0 - alpha) + alpha / numPages

    val ranks = web.pregel
      .withVertexColumn("rank", lit(1.0 / numPages), newRank)
      // Counts the iterations, to show where the run stopped.
      .withVertexColumn("iterations", lit(0), col("iterations") + 1)
      .sendMsgToDst(Pregel.src("rank") / Pregel.src("outDegree"))
      .aggMsgs(sum(Pregel.msg))
      // The active flag sees the rank of the previous iteration, so the update is repeated.
      .setUpdateActiveVertexExpression(abs(newRank - col("rank")) >= tolerance)
      .setStopIfAllNonActiveVertices(true)
      .setMaxIter(100)
      .run()

    ranks
      .select(col("id"), round(col("rank"), 4).as("rank"), col("iterations"))
      .orderBy(col("rank").desc, col("id"))
      .show()
    // The ranks converged after 23 of at most 100 iterations.
    // +--------+------+----------+
    // |      id|  rank|iterations|
    // +--------+------+----------+
    // |    home|0.3037|        23|
    // |    docs|0.2977|        23|
    // |     api|0.1515|        23|
    // |    blog|0.1111|        23|
    // |download|0.1111|        23|
    // |     faq| 0.025|        23|
    // +--------+------+----------+

    spark.stop()
  }
}
