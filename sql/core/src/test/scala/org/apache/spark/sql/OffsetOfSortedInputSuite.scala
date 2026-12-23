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

import org.apache.spark.SparkConf
import org.apache.spark.internal.config.SHUFFLE_MANAGER
import org.apache.spark.sql.catalyst.expressions.IntegerLiteral
import org.apache.spark.sql.catalyst.optimizer.{EliminateOffsets, RemoveRedundantSorts}
import org.apache.spark.sql.catalyst.plans.logical.{Offset, Project, Sort}
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.execution.ReverseMapOrderShuffleManager
import org.apache.spark.sql.functions.{array, count, explode, lit}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.tags.ExtendedSQLTest

/**
 * An OFFSET of rows that are sorted across partitions reports their ordering, so a redundant sort
 * above it is removed and the OFFSET stays the root of the query. There it reads the partitions
 * in order and returns the rows in the sorted order. Below a sort, an OFFSET would read them
 * through a single-partition shuffle, whose reader fetches the blocks in random order. Each test
 * of such an input checks the rows first and then that the OFFSET is the root of the optimized
 * plan. An OFFSET of rows whose ordering holds only within each partition does not report it, so
 * the sort above it stays and sorts the rows. An OFFSET that is not the root of the query reads its
 * input through the single-partition shuffle, and when InsertSortForLimitAndOffset recognizes the
 * input as sorted across partitions, as a range or a cached global sort, it sorts the rows again
 * by their position before the OFFSET skips any of them.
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

  private def withCheckpointDir(f: => Unit): Unit = withTempDir { dir =>
    val originalCheckpointDir = spark.sparkContext.checkpointDir
    try {
      spark.sparkContext.setCheckpointDir(dir.getCanonicalPath)
      f
    } finally {
      // The original checkpoint directory can be None, so set the variable directly.
      spark.sparkContext.checkpointDir = originalCheckpointDir
    }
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
      withCheckpointDir {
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

  test("an offset of a local sort over one partition keeps the sort order") {
    // A local sort of the only partition sorts all the rows.
    Seq(
      input.coalesce(1),
      input.repartition(1),
      input.repartition(1, $"b"),
      input.repartitionByRange(1, $"b")
    ).foreach { onePartition =>
      checkOffsetAtRoot(
        onePartition.sortWithinPartitions($"a").offset(5).sortWithinPartitions($"a"),
        expectedRows(5))
    }
  }

  test("a sort above an offset of a local sort over a limit stays, as AQE can remove the limit") {
    // A limit returns one partition, but AQE removes it once a query stage below it holds no more
    // rows than it keeps, and the local sort then sorts each partition of that stage only. The
    // generator hides the number of rows from the optimizer, and `repartition` adds the stage.
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      val df = input.select(explode(array($"a")).as("a"), $"b").repartition(4).limit(100)
        .sortWithinPartitions($"a").offset(5).sortWithinPartitions($"a")
      val keys = df.collect().toSeq.map(_.getAs[Long]("a"))
      assert(keys.length == numRows - 5 && keys.distinct.length == keys.length,
        s"Expected 35 distinct rows of the input: $keys")
      assert(keys == keys.sorted, s"Expected the rows sorted by a: $keys")
      val plan = df.queryExecution.optimizedPlan
      assert(plan match {
        case Sort(_, false, _: Offset, _) => true
        case _ => false
      }, s"The sort above the offset must stay:\n$plan")
    }
  }

  test("an offset of a local sort over a cached range repartition keeps the sort order") {
    // The cache records no ordering, but its rows are range partitioned by `a`.
    Seq(true, false).foreach { aqe =>
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
        val cached = input.repartitionByRange(8, $"a").cache()
        try {
          cached.count()
          checkOffsetAtRoot(
            cached.sortWithinPartitions($"a").offset(3).sortWithinPartitions($"a"),
            expectedRows(3))
        } finally {
          cached.unpersist(blocking = true)
        }
      }
    }
  }

  Seq(true, false).foreach { reliable =>
    test("an offset of a local sort over a checkpointed range repartition keeps the sort order, " +
        s"reliable=$reliable") {
      withCheckpointDir {
        // Without AQE, the checkpoint records the range partitioning by `a`, and no ordering.
        val checkpointed = withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
          val ds = input.repartitionByRange(8, $"a")
          if (reliable) ds.checkpoint() else ds.localCheckpoint()
        }
        Seq(true, false).foreach { aqe =>
          withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
            checkOffsetAtRoot(
              checkpointed.sortWithinPartitions($"a").offset(3).sortWithinPartitions($"a"),
              expectedRows(3))
          }
        }
      }
    }
  }

  test("an offset of a local sort over a generator over a global sort keeps the sort order") {
    // The generator keeps the rows in their partitions and in their order, and outputs `a`. Each
    // input row gives two rows, which the local sort by `a` can order either way.
    val expected = (0L until numRows).map(id => (id * 7 % numRows, id)).sortBy(_._1)
      .flatMap(row => Seq(row, row)).drop(3)
    withRangePartitions {
      val df = input.orderBy($"a").select($"a", $"b", explode(array(lit(1), lit(2))).as("e"))
        .sortWithinPartitions($"a").offset(3).sortWithinPartitions($"a")
      assert(df.collect().toSeq.map(r => (r.getAs[Long]("a"), r.getAs[Long]("b"))) == expected)
      val plan = df.queryExecution.optimizedPlan
      assert(plan match {
        case _: Offset => true
        case _ => false
      }, s"The sort above the offset should be removed:\n$plan")
    }
  }

  // Two keys `a` of 20 rows each, range partitioned below by `a` and `b` into four partitions, so
  // the rows of one `a` are in two partitions. Sorted by `a` and then `c`, which orders the rows
  // of one `a` against `b`, each partition is sorted, but the rows are not across partitions.
  private def twoKeys: DataFrame =
    spark.range(0, numRows, 1, 4).select(($"id" % 2).as("a"), $"id".as("b"), (-$"id").as("c"))

  // Checks that `df`, an OFFSET of 1 over rows of `twoKeys` with a sort by `a` and `c` above it,
  // returns the other rows sorted by `a` and `c`, and that the sort above the OFFSET stays.
  private def checkSortKeptAboveOffset(df: DataFrame): Unit = {
    val rows = df.collect().toSeq.map(r => (r.getAs[Long]("a"), r.getAs[Long]("c")))
    assert(rows.length == numRows - 1 && rows.distinct.length == rows.length &&
      rows.forall { case (a, c) => a == -c % 2 }, s"Expected 39 distinct rows of the input: $rows")
    assert(rows == rows.sorted, s"Expected the rows sorted by a and then c: $rows")
    val plan = df.queryExecution.optimizedPlan
    assert(plan match {
      case Sort(_, false, _: Offset, _) => true
      case _ => false
    }, s"The sort above the offset must stay:\n$plan")
  }

  test("a sort above an offset of a cache that keeps a prefix of its range keys stays") {
    // The cached rows are range partitioned by `a` and `b`, and the Project keeps only the
    // ordering by `a`, so a local sort by `a` and `c` over the cache sorts each partition only.
    Seq(true, false).foreach { aqe =>
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
        val cached = twoKeys.repartitionByRange(4, $"a", $"b").sortWithinPartitions($"a", $"b")
          .select($"a", $"c").cache()
        try {
          cached.count()
          checkSortKeptAboveOffset(
            cached.sortWithinPartitions($"a", $"c").offset(1).sortWithinPartitions($"a", $"c"))
        } finally {
          cached.unpersist(blocking = true)
        }
      }
    }
  }

  test("a sort above an offset of a checkpoint whose ordering is a prefix of its range keys " +
      "stays") {
    // Without AQE, the checkpoint records the range partitioning by `a` and `b` and the ordering
    // by `a`, so a local sort by `a` and `c` over the checkpoint sorts each partition only.
    val checkpointed = withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      twoKeys.repartitionByRange(4, $"a", $"b").sortWithinPartitions($"a").localCheckpoint()
    }
    checkSortKeptAboveOffset(
      checkpointed.sortWithinPartitions($"a", $"c").offset(1).sortWithinPartitions($"a", $"c"))
  }

  test("a sort above an offset of a local sort that extends a global sort through a metric " +
      "collection stays") {
    // The global sort by `a` keeps the range partitioning by `a` and `b`, which satisfies it, so
    // a local sort by `a` and `c` above the metric collection sorts each partition only.
    checkSortKeptAboveOffset(twoKeys.repartitionByRange(4, $"a", $"b").orderBy($"a")
      .observe("m", count(lit(1))).sortWithinPartitions($"a", $"c").offset(1)
      .sortWithinPartitions($"a", $"c"))
  }

  test("a sort by the first key above an offset of a local sort that holds across partitions " +
      "only by that key stays") {
    // The rows are range partitioned by `a` and `b`, so the local sort by `a` and `c` holds across
    // the partitions only by `a`. The OFFSET reports no ordering rather than that leading part,
    // so the sort by `a` above it stays and sorts the rows.
    Seq(true, false).foreach { aqe =>
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
        val df = twoKeys.repartitionByRange(4, $"a", $"b").sortWithinPartitions($"a", $"c")
          .offset(1).sortWithinPartitions($"a")
        val rows = df.collect().toSeq.map(r => (r.getAs[Long]("a"), r.getAs[Long]("c")))
        assert(rows.length == numRows - 1 && rows.distinct.length == rows.length &&
          rows.forall { case (a, c) => a == -c % 2 },
          s"Expected 39 distinct rows of the input: $rows")
        val keys = rows.map(_._1)
        assert(keys == keys.sorted, s"Expected the rows sorted by a: $keys")
        val plan = df.queryExecution.optimizedPlan
        assert(plan match {
          case Sort(_, false, _: Offset, _) => true
          case _ => false
        }, s"The sort above the offset must stay:\n$plan")
      }
    }
  }

  test("a sort above an offset of a local sort over an offset of 0 rows stays") {
    // Without EliminateOffsets, the offset of 0 rows stays in the plan. It is planned as its
    // child, which keeps the four partitions of the repartition, so the local sort below the
    // upper OFFSET sorts each partition only.
    withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> EliminateOffsets.ruleName) {
      Seq(true, false).foreach { aqe =>
        withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
          val df = input.repartition(4).offset(0).sortWithinPartitions($"a").offset(1)
            .sortWithinPartitions($"a")
          val keys = df.collect().toSeq.map(_.getAs[Long]("a"))
          assert(keys.length == numRows - 1 && keys.distinct.length == keys.length &&
            keys.forall(a => a >= 0 && a < numRows),
            s"Expected 39 distinct rows of the input: $keys")
          assert(keys == keys.sorted, s"Expected the rows sorted by a: $keys")
          val plan = df.queryExecution.optimizedPlan
          assert(plan match {
            case Sort(_, false, Offset(_, Sort(_, false, Offset(IntegerLiteral(0), _), _)), _) =>
              true
            case _ => false
          }, s"The sort above the offset and the offset of 0 rows must stay:\n$plan")
        }
      }
    }
  }

  test("a partitioned insert of an offset of a local sort that extends a global sort writes " +
      "every row with and without RemoveRedundantSorts") {
    // With one writer that opens a file per value of `p`, a second run of rows of a value would
    // collide with its first file, so the rows must reach the writer sorted by `p`.
    // Without the rule, the global sort by `p` keeps the range partitioning by `p` and `q` of its
    // child, so the rows of one `p` are in several partitions, and the local sort by `p` and `c`
    // sorts each partition only. The OFFSET reports no ordering, and the planned write sorts the
    // rows by `p` above it.
    // With the rule, which turns the global sort into a range repartition by `p`, the OFFSET
    // reports the ordering by `p` and `c`, and the planned write does not sort the rows. The
    // OFFSET reads them through a single-partition shuffle. InsertSortForLimitAndOffset, which
    // runs before the physical RemoveRedundantSorts could remove the local sort below that
    // shuffle, adds the position of each row there and sorts the rows by it after the shuffle.
    val keyed = spark.range(0, numRows, 1, 4)
      .select(($"id" % 3).as("q"), $"id".as("c"), ($"id" % 5).as("p"))
    for (excluded <- Seq(true, false); aqe <- Seq(true, false)) {
      withClue(s"RemoveRedundantSorts excluded $excluded, AQE $aqe: ") {
        withSQLConf(
            SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
              (if (excluded) RemoveRedundantSorts.ruleName else ""),
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
            SQLConf.SHUFFLE_PARTITIONS.key -> "4",
            SQLConf.PLANNED_WRITE_ENABLED.key -> "true",
            SQLConf.MAX_CONCURRENT_OUTPUT_FILE_WRITERS.key -> "0") {
          withTempView("v") {
            keyed.repartitionByRange(4, $"p", $"q").orderBy($"p").sortWithinPartitions($"p", $"c")
              .offset(1).createOrReplaceTempView("v")
            withTempDir { dir =>
              sql("CREATE TABLE offset_of_extended_sort(q BIGINT, c BIGINT, p BIGINT) " +
                s"USING PARQUET PARTITIONED BY (p) LOCATION '${dir.toURI}'")
              try {
                sql("INSERT INTO offset_of_extended_sort SELECT q, c, p FROM v")
                checkAnswer(
                  sql("SELECT count(*), count(DISTINCT c) FROM offset_of_extended_sort"),
                  Row(numRows - 1, numRows - 1))
              } finally {
                sql("DROP TABLE IF EXISTS offset_of_extended_sort")
              }
            }
          }
        }
      }
    }
  }

  test("a filter over a sort above an offset of a range returns the rows in order") {
    // The filter keeps the OFFSET from being the root, so the OFFSET reads the range through a
    // single-partition shuffle, and the rows are sorted again by their position in the range.
    val df = spark.range(0, 4000, 1, 8).toDF().offset(1).sortWithinPartitions($"id")
      .where($"id" % 2 === 0)
    assert(df.collect().toSeq.map(_.getLong(0)) == (2L until 4000L by 2))
  }

  test("a partitioned insert of an offset of a cached global sort writes every row") {
    // The cache reports its ordering by `p` and `v`, so the planned write does not sort the rows
    // again. The OFFSET reads them through a single-partition shuffle, and they reach the writer
    // in their sorted order only because they are sorted again by their position in the cache.
    // Otherwise, with one writer that opens a file per value of `p`, the second run of rows of a
    // value would collide with its first file.
    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.PLANNED_WRITE_ENABLED.key -> "true",
        SQLConf.MAX_CONCURRENT_OUTPUT_FILE_WRITERS.key -> "0") {
      withTempView("c") {
        sql("CACHE TABLE c AS SELECT id AS v, CAST(id % 3 AS INT) AS p " +
          "FROM range(0, 30, 1, 3) ORDER BY p, v")
        try {
          withTempDir { dir =>
            sql("CREATE TABLE offset_of_cached_sort(v BIGINT, p INT) USING PARQUET " +
              s"PARTITIONED BY (p) LOCATION '${dir.toURI}'")
            try {
              sql("INSERT INTO offset_of_cached_sort SELECT v, p FROM c OFFSET 1")
              checkAnswer(spark.table("offset_of_cached_sort"),
                (1L until 30L).map(v => Row(v, (v % 3).toInt)))
            } finally {
              sql("DROP TABLE IF EXISTS offset_of_cached_sort")
            }
          }
        } finally {
          sql("UNCACHE TABLE IF EXISTS c")
        }
      }
    }
  }
}

class OffsetOfSortedInputSuite extends OffsetOfSortedInputSuiteBase with SharedSparkSession

/**
 * The same tests with the shuffle reader fetching the map outputs of each reduce partition in
 * reverse map order. An OFFSET below a sort that relies on the order in which the blocks arrive
 * then returns the wrong rows deterministically.
 */
class OffsetOfSortedInputReversedShuffleReadSuite
  extends OffsetOfSortedInputSuiteBase with SharedSparkSession {
  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SHUFFLE_MANAGER.key, classOf[ReverseMapOrderShuffleManager].getName)
}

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
