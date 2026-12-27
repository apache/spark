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
import org.apache.spark.graph.lib.AggregateNeighbors.{dstAttr, edgeAttr}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.{array, array_append, array_contains, avg, col, count, lit, min, row_number}

/**
 * An example of `AggregateNeighbors` on a small walking map of a town: which cafes can be reached
 * on foot in 25 minutes from a bus stop?
 *
 * The vertices are bus stops, street crossings and cafes. The edges are street segments with the
 * walking time in minutes. The walks start at the bus stops and sum up the walking time. A walk
 * ends when it reaches a cafe (the target), or when the next segment would take it over 25
 * minutes.
 *
 * Run with
 * {{{
 * bin/run-example graph.AggregateNeighborsExample
 * }}}
 */
object AggregateNeighborsExample {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession
      .builder()
      .appName(s"${this.getClass.getSimpleName}")
      .getOrCreate()
    import spark.implicits._

    // The algorithm keeps its intermediate data in Parquet files in this directory. When it is not
    // set, the checkpoint directory of the SparkContext is used.
    spark.conf.set("spark.graph.workDir", Files.createTempDirectory("graph-work").toString)

    val vertices = Seq(
      (1L, "bus_stop", "Central Station"),
      (2L, "bus_stop", "Market Square"),
      (3L, "bus_stop", "University"),
      (10L, "crossing", "Main St / 1st Ave"),
      (11L, "crossing", "Main St / 2nd Ave"),
      (12L, "crossing", "Park Rd / 1st Ave"),
      (13L, "crossing", "Park Rd / 2nd Ave"),
      (14L, "crossing", "River Rd"),
      (20L, "cafe", "Bean There"),
      (21L, "cafe", "Daily Grind"),
      (22L, "cafe", "Brew Lab")).toDF("id", "kind", "name")

    // Street segments with the walking time in minutes. A street can be walked both ways, so the
    // graph is made undirected.
    val streets = Seq(
      (1L, 10L, 3),
      (10L, 11L, 6),
      (10L, 12L, 5),
      (11L, 13L, 5),
      (12L, 13L, 6),
      (11L, 20L, 2),
      (2L, 11L, 4),
      (2L, 13L, 7),
      (13L, 21L, 4),
      (12L, 14L, 9),
      (14L, 22L, 6),
      (3L, 14L, 5),
      (3L, 22L, 12)).toDF("src", "dst", "minutes")

    val town = GraphFrame(vertices, streets).asUndirected()

    // The conditions see the accumulators as they were before the hop, so they add the time of
    // the current segment themselves.
    val minutesAfterHop = col("minutes") + edgeAttr("minutes")
    // The walks may go back and forth on the same streets. Remembering the visited vertices keeps
    // them simple, and keeps their number small.
    val isRevisit = array_contains(col("visited"), dstAttr("id"))

    val walks = town.aggregateNeighbors
      .setStartingVertices(col("kind") === "bus_stop")
      .addAccumulator("stop", col("name"), col("stop"))
      .addAccumulator("minutes", lit(0), minutesAfterHop)
      .addAccumulator("visited", array(col("id")), array_append(col("visited"), dstAttr("id")))
      .setStoppingCondition(minutesAfterHop > 25 || isRevisit)
      .setTargetCondition(dstAttr("kind") === "cafe" && minutesAfterHop <= 25 && !isRevisit)
      .setRequiredVertexAttributes(Seq("id", "kind"))
      .setMaxHops(10)
      .run()

    // There can be several walks from a bus stop to a cafe: keep the shortest one.
    val reachable = walks
      .join(vertices.select(col("id"), col("name").as("cafe")), "id")
      .groupBy("stop", "cafe")
      .agg(min("minutes").as("minutes"))
    reachable.orderBy("stop", "minutes").show()
    // +---------------+-----------+-------+
    // |           stop|       cafe|minutes|
    // +---------------+-----------+-------+
    // |Central Station| Bean There|     11|
    // |Central Station|Daily Grind|     18|
    // |Central Station|   Brew Lab|     23|
    // |  Market Square| Bean There|      6|
    // |  Market Square|Daily Grind|     11|
    // |     University|   Brew Lab|     11|
    // |     University|Daily Grind|     24|
    // +---------------+-----------+-------+

    // The closest cafe of every bus stop, and the average walk to each of these cafes.
    val closest = reachable
      .withColumn(
        "rank",
        row_number().over(Window.partitionBy("stop").orderBy(col("minutes"), col("cafe"))))
      .filter(col("rank") === 1)
    closest
      .groupBy("cafe")
      .agg(count("stop").as("stops"), avg("minutes").as("avg_minutes"))
      .orderBy("cafe")
      .show()
    // +----------+-----+-----------+
    // |      cafe|stops|avg_minutes|
    // +----------+-----+-----------+
    // |Bean There|    2|        8.5|
    // |  Brew Lab|    1|       11.0|
    // +----------+-----+-----------+

    spark.stop()
  }
}
