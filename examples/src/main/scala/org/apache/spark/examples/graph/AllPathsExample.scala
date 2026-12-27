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
 * An example of all simple paths (`GraphFrame.allPaths`) on a small street map: which routes lead
 * from the homes in the Old Town to a bike shop that is open on Sunday, and which of them can be
 * ridden on bike lanes only?
 *
 * The vertices are places (homes, squares, shops) with their properties, and the edges are street
 * segments. The streets are two-way, so the graph is undirected. AllPaths returns every path
 * without repeated places, up to a maximum number of street segments, from the places that match
 * the start condition to the places that match the target condition.
 *
 * Run with
 * {{{
 * bin/run-example graph.AllPathsExample
 * }}}
 */
object AllPathsExample {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession
      .builder()
      .appName(s"${this.getClass.getSimpleName}")
      .getOrCreate()
    import spark.implicits._

    // The walks of every hop are stored in Parquet files in this directory, as configured by
    // spark.graph.staticDataMode (DISK by default). When it is not set, the checkpoint directory of
    // the SparkContext is used.
    spark.conf.set("spark.graph.workDir", Files.createTempDirectory("graph-work").toString)

    val places = Seq(
      ("Maple Apartments", "home", "Old Town", false),
      ("Linden Court", "home", "Old Town", false),
      ("Oak House", "home", "Riverside", false),
      ("Market Square", "square", "Old Town", false),
      ("Station Square", "square", "Center", false),
      ("Old Bridge", "bridge", "Riverside", false),
      ("Park Gate", "square", "Center", false),
      ("Corner Bikes", "bike_shop", "Center", true),
      ("Wheel Works", "bike_shop", "Riverside", false))
      .toDF("id", "kind", "district", "open_sunday")

    // Street segments between two places, with whether the segment has a bike lane.
    val streets = Seq(
      ("Maple Apartments", "Market Square", "Maple Street", true),
      ("Linden Court", "Station Square", "Linden Street", false),
      ("Linden Court", "Park Gate", "Garden Path", true),
      ("Market Square", "Station Square", "High Street", false),
      ("Market Square", "Old Bridge", "River Road", true),
      ("Old Bridge", "Park Gate", "Embankment", true),
      ("Station Square", "Corner Bikes", "Station Road", true),
      ("Park Gate", "Corner Bikes", "Park Lane", true),
      ("Old Bridge", "Wheel Works", "Mill Street", true),
      ("Oak House", "Old Bridge", "Oak Street", true)).toDF("src", "dst", "street", "bike_lane")

    val city = GraphFrame(places, streets)

    // All the routes of at most 4 street segments. The start and the target conditions can use
    // any vertex column, as a Column or as a SQL expression.
    val allRoutes = city.allPaths
      .setFromExpr(col("kind") === "home" && col("district") === "Old Town")
      .setToExpr("kind = 'bike_shop' AND open_sunday")
      .setIsDirected(false)
      .setMaxPathLength(4)
      .run()
    routes(allRoutes).show(truncate = false)
    // +----------------------------------------------------------------------------+---+
    // |route                                                                       |len|
    // +----------------------------------------------------------------------------+---+
    // |Linden Court -> Park Gate -> Corner Bikes                                   |2  |
    // |Linden Court -> Station Square -> Corner Bikes                              |2  |
    // |Maple Apartments -> Market Square -> Old Bridge -> Park Gate -> Corner Bikes|4  |
    // |Maple Apartments -> Market Square -> Station Square -> Corner Bikes         |3  |
    // +----------------------------------------------------------------------------+---+

    // The same search on the streets with a bike lane only. The edge filter can use any edge
    // column. Filtering the result instead would need the streets of every path.
    val bikeRoutes = city.allPaths
      .setFromExpr(col("kind") === "home" && col("district") === "Old Town")
      .setToExpr("kind = 'bike_shop' AND open_sunday")
      .setEdgeFilter(col("bike_lane"))
      .setIsDirected(false)
      .setMaxPathLength(4)
      .run()
    routes(bikeRoutes).show(truncate = false)
    // +----------------------------------------------------------------------------+---+
    // |route                                                                       |len|
    // +----------------------------------------------------------------------------+---+
    // |Linden Court -> Park Gate -> Corner Bikes                                   |2  |
    // |Maple Apartments -> Market Square -> Old Bridge -> Park Gate -> Corner Bikes|4  |
    // +----------------------------------------------------------------------------+---+

    spark.stop()
  }

  /** The places of each path, in the order of the route, and the number of street segments. */
  private def routes(paths: DataFrame): DataFrame =
    paths
      .select(concat_ws(" -> ", col("path")).as("route"), col("len"))
      .orderBy("route")
}
