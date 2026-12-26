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

import scala.util.Try

import sbt._
import sbt.Keys.{definedTests, streams, testOptions}

/**
 * Deterministic SBT test sharding via `-Dtest.shard=i/n` (1-indexed).
 *
 * Discovered test classes are grouped by package, sorted by class name within each package, and
 * distributed round-robin starting from a hash-derived package offset. This spreads adjacent
 * sibling suites evenly across shards, balances small packages across shards without maintaining
 * manual suite weights, and keeps suite additions or removals localized to their own package.
 */
object TestShard {

  private val MaxShardCount = 100
  private val ShardPattern = """^([1-9][0-9]*)/([1-9][0-9]*)$""".r

  def parseShardSpec(spec: String): (Int, Int) = {
    spec.trim match {
      case ShardPattern(indexStr, totalStr) =>
        val parsed = for {
          index <- Try(indexStr.toInt)
          total <- Try(totalStr.toInt)
          if index >= 1 && index <= total && total <= MaxShardCount
        } yield (index, total)
        parsed.getOrElse {
          throw new IllegalArgumentException(
            s"Invalid test.shard '$spec': expected 'i/n' with 1 <= i <= n <= $MaxShardCount"
          )
        }
      case _ =>
        throw new IllegalArgumentException(
          s"Invalid test.shard '$spec': expected 'i/n' with 1 <= i <= n <= $MaxShardCount"
        )
    }
  }

  def assignShards(testNames: Seq[String], numShards: Int): Map[String, Int] = {
    require(
      numShards >= 1 && numShards <= MaxShardCount,
      s"Invalid shard count $numShards: expected 1 <= n <= $MaxShardCount"
    )
    val byPackage = testNames.distinct.groupBy { name =>
      val dot = name.lastIndexOf('.')
      if (dot >= 0) name.substring(0, dot) else ""
    }
    val assigned = Map.newBuilder[String, Int]
    byPackage.foreach { case (pkg, names) =>
      val offset = Math.floorMod(pkg.hashCode, numShards)
      names.sorted.zipWithIndex.foreach { case (name, idx) =>
        assigned += name -> (((offset.toLong + idx) % numShards).toInt + 1)
      }
    }
    assigned.result()
  }

  private def verifyPartition(
      testNames: Seq[String],
      numShards: Int,
      assigned: Map[String, Int],
      spec: String): Unit = {
    val expected = testNames.toSet
    val missing = expected -- assigned.keySet
    if (missing.nonEmpty) {
      val sample = missing.toSeq.sorted.take(5).mkString(", ")
      throw new IllegalStateException(
        s"Test shard $spec partition check failed: ${missing.size} suite(s) not assigned " +
          s"to any shard (e.g. $sample)"
      )
    }
    val extra = assigned.keySet -- expected
    if (extra.nonEmpty) {
      val sample = extra.toSeq.sorted.take(5).mkString(", ")
      throw new IllegalStateException(
        s"Test shard $spec partition check failed: ${extra.size} unexpected suite(s) " +
          s"assigned (e.g. $sample)"
      )
    }
    val invalid = assigned.collect {
      case (name, shard) if shard < 1 || shard > numShards => s"$name->$shard"
    }
    if (invalid.nonEmpty) {
      val sample = invalid.toSeq.sorted.take(5).mkString(", ")
      throw new IllegalStateException(
        s"Test shard $spec partition check failed: ${invalid.size} suite(s) assigned " +
          s"out-of-range shard (e.g. $sample)"
      )
    }
    val reversed = assignShards(testNames.reverse, numShards)
    if (reversed != assigned) {
      val sample = expected
        .filter(name => assigned.get(name) != reversed.get(name))
        .toSeq
        .sorted
        .take(5)
        .mkString(", ")
      throw new IllegalStateException(
        s"Test shard $spec partition check failed: assignment depends on suite discovery " +
          s"order (e.g. $sample)"
      )
    }
  }

  def selectTests(testNames: Seq[String], shardIndex: Int, numShards: Int): Set[String] = {
    require(
      shardIndex >= 1 && shardIndex <= numShards && numShards <= MaxShardCount,
      s"Invalid shard $shardIndex/$numShards: expected 1 <= i <= n <= $MaxShardCount"
    )
    val uniqueTests = testNames.distinct
    val assigned = assignShards(uniqueTests, numShards)
    verifyPartition(uniqueTests, numShards, assigned, s"$shardIndex/$numShards")
    assigned.collect { case (name, shard) if shard == shardIndex => name }.toSet
  }

  // Gate at SBT load time so `(Test / definedTests)` is never added as a task dependency
  // when `-Dtest.shard` is unset (e.g., during precompile or normal unsharded runs).
  def settings: Seq[Setting[_]] = {
    sys.props.get("test.shard") match {
      case None => Seq.empty
      case Some(spec) =>
        val (shardIndex, numShards) = parseShardSpec(spec)
        Seq(
          (Test / testOptions) += {
            val allTests = (Test / definedTests).value.map(_.name).distinct
            val selected = selectTests(allTests, shardIndex, numShards)
            (Test / streams).value.log.info(
              s"Test shard $shardIndex/$numShards: selected ${selected.size} of " +
                s"${allTests.size} test suites"
            )
            Tests.Filter(selected.contains)
          }
        )
    }
  }
}
