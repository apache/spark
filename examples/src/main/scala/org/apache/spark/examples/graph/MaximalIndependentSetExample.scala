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
import org.apache.spark.sql.functions.{col, collect_list, count, sort_array}

/**
 * An example of a maximal independent set (`GraphFrame.maximalIndependentSet`) for an ad
 * campaign in a social network: which users should get the campaign first, so that it spreads to
 * as many users as possible without two of these users competing for the same audience?
 *
 * Every chosen user, a target, shows the ad to their ego-network: themselves and their friends.
 * The ego-networks of two targets must not overlap, so no user gets the ad from two targets. Two
 * ego-networks overlap exactly when the targets are friends or have a common friend. So the
 * targets must be an independent set of the "two-hop" graph, which links every user to their
 * friends and to the friends of their friends. A maximal independent set of the two-hop graph is
 * a campaign that cannot take one more target, so every user is at most two hops from a target.
 *
 * The set is maximal, not maximum: no target can be added, but another campaign may have more
 * targets or reach more users. Finding the maximum independent set is NP-hard, so no known
 * algorithm solves it in polynomial time, and it is hard even to approximate. An exact search
 * is feasible for this toy network only, and it is done here on the driver for comparison; it is
 * not feasible on graphs with millions of users. The maximal independent set is found in a few
 * Spark jobs per round, and the number of rounds grows about logarithmically with the size of the
 * graph. Different seeds give different campaigns, and their reach differs: running a few seeds
 * and keeping the best campaign is a cheap way to get closer to the maximum.
 *
 * Run with
 * {{{
 * bin/run-example graph.MaximalIndependentSetExample
 * }}}
 */
object MaximalIndependentSetExample {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession
      .builder()
      .appName(s"${this.getClass.getSimpleName}")
      .getOrCreate()
    import spark.implicits._

    // The algorithm stores intermediate data in Parquet files in this directory. When it is not
    // set, the checkpoint directory of the SparkContext is used.
    spark.conf.set("spark.graph.workDir", Files.createTempDirectory("graph-work").toString)

    val users = Seq(
      "maya", "alice", "bob", "carol", "dan", "erin", "liam", "frank", "grace", "heidi", "ivan",
      "judy", "kate", "leo", "mia", "nina", "oscar").toDF("id")

    // Friendships, stored once in one direction: the algorithm ignores the edge directions.
    val friendships = Seq(
      // Maya is an influencer with five friends.
      ("maya", "alice"), ("maya", "bob"), ("maya", "carol"), ("maya", "dan"), ("maya", "erin"),
      ("alice", "bob"),
      // Liam has a smaller circle.
      ("liam", "frank"), ("liam", "grace"), ("liam", "heidi"),
      ("erin", "frank"),
      // A ring of five friends.
      ("ivan", "judy"), ("judy", "kate"), ("kate", "leo"), ("leo", "mia"), ("mia", "ivan"),
      ("heidi", "ivan"),
      // A pair at the edge of the network.
      ("oscar", "nina"), ("oscar", "alice")).toDF("src", "dst")

    val network = GraphFrame(users, friendships)
    val twoHops = twoHopGraph(network)

    // Two campaigns with different seeds. Both are valid: no two targets share an ego-network,
    // no target can be added, and every user is at most two hops from a target. But they reach
    // different numbers of users, with different numbers of targets. Over the seeds 1 to 20, the
    // reach is between 9 and 15.
    Seq(3L, 4L).foreach { seed =>
      val targets = twoHops.maximalIndependentSet.setSeed(seed).run()
      println(s"Seed $seed:")
      reach(network, targets).show(truncate = false)
    }
    // Seed 3:
    // +------------------------+-------+
    // |targets                 |reached|
    // +------------------------+-------+
    // |[judy, liam, maya, nina]|15     |
    // +------------------------+-------+
    // Seed 4:
    // +-------------------+-------+
    // |targets            |reached|
    // +-------------------+-------+
    // |[alice, grace, leo]|9      |
    // +-------------------+-------+

    // The campaign that reaches the most users, by an exhaustive search on the driver. Seed 3
    // reaches as many users with other targets: the maximum is not unique.
    val (bestTargets, bestReach) = maximumReach(network, twoHops)
    println(s"Maximum: targets ${bestTargets.sorted.mkString("[", ", ", "]")}, reached $bestReach")
    // Maximum: targets [liam, maya, mia, nina], reached 15

    spark.stop()
  }

  /**
   * The graph that links every user to their friends and to the friends of their friends, in
   * both directions. Two users are linked in it exactly when their ego-networks overlap.
   */
  private def twoHopGraph(network: GraphFrame): GraphFrame = {
    val friends = network.asUndirected().edges.select(col("src"), col("dst"))
    val friendsOfFriends = friends
      .as("a")
      .join(friends.as("b"), col("a.dst") === col("b.src"))
      .select(col("a.src").as("src"), col("b.dst").as("dst"))
      .filter(col("src") =!= col("dst"))
    // Duplicates are fine: the algorithm ignores parallel edges.
    GraphFrame(network.vertices, friends.union(friendsOfFriends))
  }

  /** The targets and the number of users who see the ad: the targets and their friends. */
  private def reach(network: GraphFrame, targets: DataFrame): DataFrame = {
    val friends = network.asUndirected().edges
    val reached = targets
      .select(col("id"))
      .union(targets.join(friends, col("id") === col("src")).select(col("dst")))
      .distinct()
    targets
      .agg(sort_array(collect_list(col("id"))).as("targets"))
      .crossJoin(reached.agg(count("*").as("reached")))
  }

  /**
   * The campaign that reaches the most users, by an exhaustive search on the driver. It tries the
   * independent sets of the two-hop graph one by one, so its cost grows exponentially with the
   * number of users: this is for a toy network only.
   */
  private def maximumReach(network: GraphFrame, twoHops: GraphFrame): (Seq[String], Int) = {
    val users = network.vertices.collect().map(_.getString(0)).toSeq
    def neighbors(g: GraphFrame): Map[String, Set[String]] = g.edges
      .collect()
      .map(r => (r.getString(0), r.getString(1)))
      .groupBy(_._1)
      .map { case (u, pairs) => u -> pairs.map(_._2).toSet }
      .withDefaultValue(Set.empty)
    val friends = neighbors(network.asUndirected())
    val conflicts = neighbors(twoHops)
    // The ego-networks of the targets are disjoint, so the reach is the sum of their sizes.
    def search(rest: Seq[String], chosen: List[String], blocked: Set[String]): (List[String], Int) =
      rest match {
        case Seq() => (chosen, chosen.map(u => friends(u).size + 1).sum)
        case u +: tail =>
          val skip = search(tail, chosen, blocked)
          if (blocked.contains(u)) {
            skip
          } else {
            val take = search(tail, u :: chosen, blocked ++ conflicts(u))
            if (take._2 > skip._2) take else skip
          }
      }
    search(users, Nil, Set.empty)
  }
}
// scalastyle:on println
