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

package org.apache.spark.sql

import org.apache.spark.sql.catalyst.plans.logical.{Offset, Project}
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.tags.ExtendedSQLTest

/**
 * An OFFSET of rows that are sorted across partitions reports their ordering, so a redundant sort
 * above it is removed and the OFFSET stays the root of the query. There it reads the partitions
 * in order and returns the rows in the sorted order. Below a sort, an OFFSET would read them
 * through a single-partition shuffle, whose reader fetches the blocks in random order. Each test
 * checks the rows first and then that the OFFSET is the root of the optimized plan.
 */
abstract class OffsetOfSortedInputSuiteBase extends QueryTest {
  import testImplicits._

  private val numRows = 40L

  // The keys `a` are a permutation of 0 until 40, as 7 and 40 are coprime.
  private def input: DataFrame =
    spark.range(0, numRows, 1, 4).select(($"id" * 7 % numRows).as("a"), $"id".as("b"))

  private def expectedRows(offset: Int): Seq[Row] =
    (0L until numRows).map(id => (id * 7 % numRows, id)).sortBy(_._1).drop(offset)
      .map { case (a, b) => Row(a, b) }

  // A global sort of 40 rows into 8 range partitions holds about 5 rows in each partition, so the
  // offsets below skip the rows of more than one partition.
  private def withRangePartitions[T](f: => T): T = withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "8")(f)

  // The rows are checked first: in local mode the shuffle reader fetches the blocks in partition
  // order, so an OFFSET below the sort returns them too.
  private def checkOffsetAtRoot(df: DataFrame, expected: Seq[Row]): Unit = {
    assert(df.collect().toSeq === expected)
    val plan = df.queryExecution.optimizedPlan
    assert(plan match {
      case _: Offset => true
      case _ => false
    }, s"The sort above the offset should be removed:\n$plan")
  }

  test("an offset of a cached sorted Dataset keeps the sort order") {
    val sorted = withRangePartitions {
      val ds = input.orderBy($"a").cache()
      ds.count()
      ds
    }
    try {
      Seq(true, false).foreach { aqe =>
        withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
          checkOffsetAtRoot(sorted.offset(7).sortWithinPartitions($"a"), expectedRows(7))
        }
      }
    } finally {
      sorted.unpersist(blocking = true)
    }
  }

  test("an offset of a cached range sorted locally by id and p keeps the sort order") {
    // The range slices hold consecutive ids, so sorting each of them by `id` and then `p` sorts
    // all the rows. The Project also outputs `id` under the alias `x`.
    val sorted = spark.range(0, numRows, 1, 4)
      .select($"id", $"id".as("x"), ($"id" % 3).as("p"))
      .sortWithinPartitions($"id", $"p").cache()
    try {
      sorted.count()
      val expected = (5L until numRows).map(id => Row(id, id, id % 3))
      Seq(true, false).foreach { aqe =>
        withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
          checkOffsetAtRoot(sorted.offset(5).sortWithinPartitions($"id", $"p"), expected)
        }
      }
    } finally {
      sorted.unpersist(blocking = true)
    }
  }

  Seq(true, false).foreach { reliable =>
    test(s"an offset of a checkpointed sorted Dataset keeps the sort order, reliable=$reliable") {
      withTempDir { dir =>
        val originalCheckpointDir = spark.sparkContext.checkpointDir
        try {
          spark.sparkContext.setCheckpointDir(dir.getCanonicalPath)
          // Without AQE, the checkpoint keeps the range partitioning and the ordering of the sort.
          val checkpointed = withRangePartitions {
            val ds = input.orderBy($"a")
            if (reliable) ds.checkpoint() else ds.localCheckpoint()
          }
          Seq(true, false).foreach { aqe =>
            withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
              checkOffsetAtRoot(checkpointed.offset(7).sortWithinPartitions($"a"), expectedRows(7))
            }
          }
        } finally {
          // The original checkpoint directory can be None, so set the variable directly.
          spark.sparkContext.checkpointDir = originalCheckpointDir
        }
      }
    }
  }

  test("an offset of a local sort that extends a global sort keeps the sort order") {
    // The keys `a` have ties, which the local sort orders by `b`.
    val tied = spark.range(0, numRows, 1, 4)
      .select(($"id" % 10).as("a"), ($"id" * 7 % numRows).as("b"))
    val expected = (0L until numRows).map(id => (id % 10, id * 7 % numRows)).sorted.drop(3)
      .map { case (a, b) => Row(a, b) }
    withRangePartitions {
      checkOffsetAtRoot(
        tied.orderBy($"a").sortWithinPartitions($"a", $"b").offset(3)
          .sortWithinPartitions($"a", $"b"),
        expected)
    }
  }

  test("an offset of a local sort over a range repartition behind a Project keeps the order") {
    Seq(true, false).foreach { aqe =>
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
        val df = input.repartitionByRange(8, $"a").select($"a".as("x"), $"b")
          .sortWithinPartitions($"x").offset(5).sortWithinPartitions($"x")
        checkOffsetAtRoot(df, expectedRows(5))
        val plan = df.queryExecution.optimizedPlan
        assert(plan.exists {
          case Project(_, child) => child.nodeName == "RepartitionByExpression"
          case _ => false
        }, s"The local sort should read the range repartition through a Project:\n$plan")
      }
    }
  }
}

class OffsetOfSortedInputSuite extends OffsetOfSortedInputSuiteBase with SharedSparkSession

/**
 * The same tests with two executors. The shuffle reader of an OFFSET below a sort fetches the
 * blocks of the other executor after its own, not in partition order.
 */
@ExtendedSQLTest
class OffsetOfSortedInputLocalClusterSuite extends OffsetOfSortedInputSuiteBase {
  protected var spark: SparkSession = null

  // Create a new [[SparkSession]] running in local-cluster mode.
  override def beforeAll(): Unit = {
    super.beforeAll()
    spark = SparkSession.builder()
      .master("local-cluster[2,1,1024]")
      .appName("testing")
      .getOrCreate()
  }

  override def afterAll(): Unit = {
    try {
      spark.stop()
      spark = null
    } finally {
      super.afterAll()
    }
  }
}
