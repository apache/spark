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

  private val ShardPattern = """^([1-9][0-9]*)/([1-9][0-9]*)$""".r

  def parseShardSpec(spec: String): (Int, Int) = {
    spec.trim match {
      case ShardPattern(indexStr, totalStr) =>
        val parsed = for {
          index <- Try(indexStr.toInt)
          total <- Try(totalStr.toInt)
          if index >= 1 && index <= total
        } yield (index, total)
        parsed.getOrElse {
          throw new IllegalArgumentException(
            s"Invalid test.shard '$spec': expected 'i/n' with 1 <= i <= n"
          )
        }
      case _ =>
        throw new IllegalArgumentException(
          s"Invalid test.shard '$spec': expected 'i/n' with 1 <= i <= n"
        )
    }
  }

  def selectTests(testNames: Seq[String], shardIndex: Int, numShards: Int): Set[String] = {
    require(
      shardIndex >= 1 && shardIndex <= numShards,
      s"Invalid shard $shardIndex/$numShards: expected 1 <= i <= n"
    )
    val targetBin = shardIndex - 1
    val byPackage = testNames.distinct.groupBy { name =>
      val dot = name.lastIndexOf('.')
      if (dot >= 0) name.substring(0, dot) else ""
    }
    val selected = Set.newBuilder[String]
    byPackage.foreach { case (pkg, names) =>
      val offset = Math.floorMod(pkg.hashCode, numShards)
      names.sorted.zipWithIndex.foreach { case (name, idx) =>
        if ((offset.toLong + idx) % numShards == targetBin) {
          selected += name
        }
      }
    }
    selected.result()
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
