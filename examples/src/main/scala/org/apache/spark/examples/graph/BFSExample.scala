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
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, concat_ws}

/**
 * An example of breadth-first search (`GraphFrame.bfs`) on a small flight network: what are the
 * connections with the fewest flights from Lisbon to Japan?
 *
 * The vertices are airports and the edges are direct flights with their airline. BFS returns all
 * the shortest paths from the airports that match the start condition to the airports that match
 * the target condition, here every connection with the smallest number of flights.
 *
 * Run with
 * {{{
 * bin/run-example graph.BFSExample
 * }}}
 */
object BFSExample {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession
      .builder()
      .appName(s"${this.getClass.getSimpleName}")
      .getOrCreate()
    import spark.implicits._

    // The search stores the links between vertices, and the vertex and edge columns of the paths it
    // finds, in Parquet files in this directory, as configured by spark.graph.staticDataMode (DISK
    // by default). When it is not set, the checkpoint directory of the SparkContext is used.
    spark.conf.set("spark.graph.workDir", Files.createTempDirectory("graph-work").toString)

    val airports = Seq(
      ("LIS", "Lisbon", "Portugal"),
      ("MAD", "Madrid", "Spain"),
      ("CDG", "Paris", "France"),
      ("FRA", "Frankfurt", "Germany"),
      ("HEL", "Helsinki", "Finland"),
      ("IST", "Istanbul", "Turkey"),
      ("DOH", "Doha", "Qatar"),
      ("DXB", "Dubai", "UAE"),
      ("HND", "Tokyo", "Japan"),
      ("NRT", "Tokyo", "Japan"),
      ("KIX", "Osaka", "Japan")).toDF("id", "city", "country")

    // Direct flights, one edge per airline and direction.
    val flights = Seq(
      ("LIS", "MAD", "Iberia"),
      ("LIS", "CDG", "Air France"),
      ("LIS", "FRA", "Lufthansa"),
      ("LIS", "IST", "Turkish Airlines"),
      ("LIS", "DXB", "Emirates"),
      ("MAD", "DOH", "Qatar Airways"),
      ("CDG", "HND", "Air France"),
      ("CDG", "NRT", "Japan Airlines"),
      ("FRA", "HND", "Lufthansa"),
      ("FRA", "HEL", "Finnair"),
      ("HEL", "NRT", "Finnair"),
      ("IST", "NRT", "Turkish Airlines"),
      ("DXB", "KIX", "Emirates"),
      ("DOH", "HND", "Qatar Airways")).toDF("src", "dst", "airline")

    val network = GraphFrame(airports, flights)

    // All the connections with the fewest flights. They have the same number of flights.
    val fewestFlights = network.bfs
      .setFromExpr(col("id") === "LIS")
      .setToExpr(col("country") === "Japan")
      .run()
    routes(fewestFlights).show(truncate = false)
    // +-----------------+----------------------------------+
    // |route            |airlines                          |
    // +-----------------+----------------------------------+
    // |LIS -> CDG -> HND|Air France, Air France            |
    // |LIS -> CDG -> NRT|Air France, Japan Airlines        |
    // |LIS -> DXB -> KIX|Emirates, Emirates                |
    // |LIS -> FRA -> HND|Lufthansa, Lufthansa              |
    // |LIS -> IST -> NRT|Turkish Airlines, Turkish Airlines|
    // +-----------------+----------------------------------+

    // The same search with the flights of the oneworld alliance only. The shortest connection is
    // longer now.
    val oneworld = Seq("Iberia", "Finnair", "Japan Airlines", "Qatar Airways")
    val oneworldOnly = network.bfs
      .setFromExpr(col("id") === "LIS")
      .setToExpr(col("country") === "Japan")
      .setEdgeFilter(col("airline").isin(oneworld: _*))
      .run()
    routes(oneworldOnly).show(truncate = false)
    // +------------------------+------------------------------------+
    // |route                   |airlines                            |
    // +------------------------+------------------------------------+
    // |LIS -> MAD -> DOH -> HND|Iberia, Qatar Airways, Qatar Airways|
    // +------------------------+------------------------------------+

    spark.stop()
  }

  /** The airports and the airlines of each path, in the order of the flights. */
  private def routes(paths: DataFrame): DataFrame = {
    val numFlights = paths.columns.count(_.matches("e[0-9]+"))
    val stops = Seq(col("from.id")) ++ (1 until numFlights).map(i => col(s"v$i.id")) :+
      col("to.id")
    val airlines = (0 until numFlights).map(i => col(s"e$i.airline"))
    paths
      .select(
        concat_ws(" -> ", stops: _*).as("route"),
        concat_ws(", ", airlines: _*).as("airlines"))
      .orderBy("route")
  }
}
