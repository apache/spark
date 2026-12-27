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
import org.apache.spark.sql.functions.{col, concat_ws, count, explode, lit, max, min, size, slice, struct, zip_with}

/**
 * An example of cycle detection (`GraphFrame.detectingCycles`) for transaction rings in a payment
 * network: money that leaves an account and comes back to it through other accounts.
 *
 * The vertices are bank accounts and the edges are transfers. A transaction ring is a cycle of
 * transfers, often of amounts just under a reporting threshold, that makes money look like the
 * revenue of several businesses. Cycles alone are not suspicious: ordinary payments also go round,
 * for example from an employer to an employee, a shop and its supplier, and back to the employer.
 * So the example first finds the cycles of all the transfers, and then only the cycles of the
 * transfers just under the threshold.
 *
 * Every cycle is found once, from its smallest account ID, and the first account is repeated at
 * the end. The number of cycles can grow exponentially with their length, so the length is
 * bounded with `setMaxCycleLength`.
 *
 * Run with
 * {{{
 * bin/run-example graph.DetectingCyclesExample
 * }}}
 */
object DetectingCyclesExample {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession
      .builder()
      .appName(s"${this.getClass.getSimpleName}")
      .getOrCreate()
    import spark.implicits._

    // The paths of every iteration are stored in Parquet files in this directory, as configured by
    // spark.graph.staticDataMode (DISK by default). When it is not set, the checkpoint directory of
    // the SparkContext is used.
    spark.conf.set("spark.graph.workDir", Files.createTempDirectory("graph-work").toString)

    val accounts = Seq(
      ("acme", "company"),
      ("alice", "person"),
      ("bob", "person"),
      ("grocery", "company"),
      ("supplier", "company"),
      ("harbor", "company"),
      ("northstar", "company"),
      ("silveroak", "company"),
      ("delta", "company"),
      ("eagle", "company"),
      ("falcon", "company"),
      ("gamma", "company"),
      ("kappa", "company"),
      ("lambda", "company"),
      ("mu", "company")).toDF("id", "kind")

    val transfers = Seq(
      // Ordinary payments: a salary, groceries, a shared rent, a supplier and its invoice.
      ("acme", "alice", 3200.0),
      ("alice", "grocery", 85.5),
      ("alice", "bob", 450.0),
      ("bob", "alice", 450.0),
      ("grocery", "supplier", 4100.0),
      ("supplier", "acme", 7800.0),
      // A ring of three shell companies, each transfer just under 10,000.
      ("harbor", "northstar", 9500.0),
      ("northstar", "silveroak", 9450.0),
      ("silveroak", "harbor", 9400.0),
      // A ring of four companies, with a second transfer on one leg.
      ("delta", "eagle", 9900.0),
      ("eagle", "falcon", 9850.0),
      ("falcon", "gamma", 9800.0),
      ("falcon", "gamma", 9700.0),
      ("gamma", "delta", 9750.0),
      // Structured transfers that do not come back: a chain, not a ring.
      ("kappa", "lambda", 9950.0),
      ("lambda", "mu", 9900.0)).toDF("src", "dst", "amount")

    val payments = GraphFrame(accounts, transfers)

    // All the cycles of at most 6 transfers: the rings, and the ordinary payments that go round.
    val allCycles = payments.detectingCycles.setMaxCycleLength(6).run()
    println("All cycles:")
    describe(allCycles, transfers).show(truncate = false)
    // All cycles:
    // +--------------------------------------------+--------+-----------------+
    // |route                                       |accounts|round_trip_amount|
    // +--------------------------------------------+--------+-----------------+
    // |acme -> alice -> grocery -> supplier -> acme|4       |85.5             |
    // |delta -> eagle -> falcon -> gamma -> delta  |4       |9750.0           |
    // |harbor -> northstar -> silveroak -> harbor  |3       |9400.0           |
    // |alice -> bob -> alice                       |2       |450.0            |
    // +--------------------------------------------+--------+-----------------+

    // Only the transfers just under the reporting threshold. Parallel transfers between the same
    // accounts give one cycle, not one per transfer.
    val structured = transfers.filter(col("amount").between(9000.0, 9999.99))
    val rings = GraphFrame(accounts, structured).detectingCycles.setMaxCycleLength(6).run()
    println("Rings of transfers just under 10,000:")
    describe(rings, structured).show(truncate = false)
    // Rings of transfers just under 10,000:
    // +------------------------------------------+--------+-----------------+
    // |route                                     |accounts|round_trip_amount|
    // +------------------------------------------+--------+-----------------+
    // |delta -> eagle -> falcon -> gamma -> delta|4       |9750.0           |
    // |harbor -> northstar -> silveroak -> harbor|3       |9400.0           |
    // +------------------------------------------+--------+-----------------+

    spark.stop()
  }

  /**
   * Every cycle as a readable route, with its number of accounts and the largest amount that went
   * all the way round it: the smallest of the largest transfers of its legs.
   */
  private def describe(cycles: DataFrame, transfers: DataFrame): DataFrame = {
    val cycle = col("cycle")
    // The legs of a cycle: every account and the next one.
    val legs = zip_with(
      slice(cycle, lit(1), size(cycle) - 1),
      slice(cycle, lit(2), size(cycle) - 1),
      (from, to) => struct(from.as("src"), to.as("dst")))
    val largestPerLeg = transfers.groupBy("src", "dst").agg(max("amount").as("amount"))
    cycles
      .select(cycle, explode(legs).as("leg"))
      .select(cycle, col("leg.src").as("src"), col("leg.dst").as("dst"))
      .join(largestPerLeg, Seq("src", "dst"))
      .groupBy(cycle)
      .agg(count(lit(1)).as("accounts"), min("amount").as("round_trip_amount"))
      .select(concat_ws(" -> ", cycle).as("route"), col("accounts"), col("round_trip_amount"))
      .orderBy(col("accounts").desc, col("route"))
  }
}
// scalastyle:on println
