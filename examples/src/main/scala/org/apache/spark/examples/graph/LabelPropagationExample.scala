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

// scalastyle:off println
package org.apache.spark.examples.graph

import java.nio.file.Files

import org.apache.spark.graph.GraphFrame
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, collect_list, sort_array}

/**
 * An example of label propagation (`GraphFrame.labelPropagation`) for the communities of a social
 * network that grows: friend groups are detected once, and kept up to date with incremental runs
 * when new users join.
 *
 * Every user starts with a label, and in every iteration takes the most frequent label among
 * their friends, the smallest one among the ties. The users with the same label form a community,
 * and the label is a user ID, so it also names the community.
 *
 * Synchronous label propagation does not always converge: the labels can oscillate forever. The
 * convergence check (`setCheckConvergence`) stops the run when no label changes, and the run stops
 * after `setMaxIter` iterations anyway. A fresh run after the network changed can also rename the
 * communities, which breaks everything that refers to them by their label. An incremental run
 * starts from the labels of the previous run (`setInitialLabels`) instead: the new users start with
 * their own IDs, and a few iterations are usually enough to give them the label of their
 * community, without renaming it.
 *
 * Run with
 * {{{
 * bin/run-example graph.LabelPropagationExample
 * }}}
 */
object LabelPropagationExample {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession
      .builder()
      .appName(s"${this.getClass.getSimpleName}")
      .getOrCreate()
    import spark.implicits._

    // The algorithm stores intermediate data in Parquet files in this directory. When it is not
    // set, the checkpoint directory of the SparkContext is used.
    spark.conf.set("spark.graph.workDir", Files.createTempDirectory("graph-work").toString)

    // Two friend groups: everyone knows everyone in a group, and Erin is friends with Frank.
    val climbers = Seq("alice", "bob", "carol", "dan", "erin")
    val chessPlayers = Seq("frank", "grace", "heidi", "ivan", "judy")
    // Friendships, stored once in one direction: the algorithm ignores the edge directions.
    val friendships = (allPairs(climbers) ++ allPairs(chessPlayers) :+ (("erin", "frank")))
      .toDF("src", "dst")
    val network = GraphFrame((climbers ++ chessPlayers).toDF("id"), friendships)

    // The labels converge after 3 iterations: the third one changes nothing.
    val labels = network.labelPropagation.setMaxIter(20).setCheckConvergence(true).run()
    println("Communities:")
    communities(labels).show(truncate = false)
    // Communities:
    // +-----+---------------------------------+
    // |label|members                          |
    // +-----+---------------------------------+
    // |alice|[alice, bob, carol, dan, erin]   |
    // |frank|[frank, grace, heidi, ivan, judy]|
    // +-----+---------------------------------+

    // Aaron joins the chess players and Zoe the climbers.
    val newFriendships = Seq(
      ("aaron", "frank"), ("aaron", "grace"), ("aaron", "heidi"),
      ("zoe", "bob"), ("zoe", "carol")).toDF("src", "dst")
    val grown = GraphFrame(
      network.vertices.union(Seq("aaron", "zoe").toDF("id")),
      network.edges.union(newFriendships))

    // A fresh run does not converge: in the first iteration, the chess players split into two
    // halves, which then swap "frank" and "aaron" in every iteration until the limit of 20.
    val fresh = grown.labelPropagation.setMaxIter(20).setCheckConvergence(true).run()
    println("Fresh run:")
    communities(fresh).show(truncate = false)
    // Fresh run:
    // +-----+-----------------------------------+
    // |label|members                            |
    // +-----+-----------------------------------+
    // |aaron|[aaron, ivan, judy]                |
    // |alice|[alice, bob, carol, dan, erin, zoe]|
    // |frank|[frank, grace, heidi]              |
    // +-----+-----------------------------------+

    // An incremental run starts from the previous labels; Aaron and Zoe have none, so they start
    // with their own IDs. It converges after 2 iterations, and the communities keep their names.
    val incremental = grown
      .joinVertices(labels.withColumnRenamed("label", "previous"))
      .labelPropagation
      .setInitialLabels(col("previous"))
      .setMaxIter(20)
      .setCheckConvergence(true)
      .run()
    println("Incremental run:")
    communities(incremental).show(truncate = false)
    // Incremental run:
    // +-----+----------------------------------------+
    // |label|members                                 |
    // +-----+----------------------------------------+
    // |alice|[alice, bob, carol, dan, erin, zoe]     |
    // |frank|[aaron, frank, grace, heidi, ivan, judy]|
    // +-----+----------------------------------------+

    spark.stop()
  }

  /** A friendship between every two users of `group`. */
  private def allPairs(group: Seq[String]): Seq[(String, String)] =
    group.combinations(2).map { case Seq(a, b) => (a, b) }.toSeq

  /** The members of every community, by label. */
  private def communities(labels: DataFrame): DataFrame =
    labels
      .groupBy(col("label"))
      .agg(sort_array(collect_list(col("id"))).as("members"))
      .orderBy(col("label"))
}
// scalastyle:on println
