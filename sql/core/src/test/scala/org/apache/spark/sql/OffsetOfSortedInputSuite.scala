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
import org.apache.spark.sql.catalyst.expressions.{Ascending, AttributeReference, IntegerLiteral, SortOrder}
import org.apache.spark.sql.catalyst.optimizer.{EliminateOffsets, RemoveRedundantSorts}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Offset, Project, RepartitionByExpression, Sort}
import org.apache.spark.sql.catalyst.plans.physical.UnknownPartitioning
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.execution.{LogicalRDD, QueryExecution, ReverseMapOrderShuffleManager, SortExec}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.execution.datasources.{V1WriteCommand, WriteFiles}
import org.apache.spark.sql.execution.joins.BroadcastHashJoinExec
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.functions.{array, count, explode, lit, when}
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
abstract class OffsetOfSortedInputSuiteBase extends QueryTest with AdaptiveSparkPlanHelper {
  import testImplicits._

  private val numRows = 40L

  // The keys `a` are a permutation of 0 until 40, as 7 and 40 are coprime.
  private def input: DataFrame =
    spark.range(0, numRows, 1, 4).select(($"id" * 7 % numRows).as("a"), $"id".as("b"))

  private def expectedRows(offset: Int): Seq[Row] =
    (0L until numRows).map(id => (id * 7 % numRows, id)).sortBy(_._1).drop(offset)
      .map { case (a, b) => Row(a, b) }

  // The keys `a` have ties, four rows each, and the keys `b` are a permutation of 0 until 40.
  private def tied: DataFrame =
    spark.range(0, numRows, 1, 4).select(($"id" % 10).as("a"), ($"id" * 7 % numRows).as("b"))

  // The rows of `tied` sorted by `a` and then `b`, after the first `offset` of them.
  private def tiedRows(offset: Int): Seq[Row] =
    (0L until numRows).map(id => (id % 10, id * 7 % numRows)).sorted.drop(offset)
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

  // A global sort by `a` and `b` behind a Project that does not output `b`. The Project reports no
  // partitioning, as it does not output every key of the range partitioning of the sort, but it
  // keeps the ordering by `a`, which holds across the partitions.
  private def sortedThenProjected(df: DataFrame): DataFrame = df.orderBy($"a", $"b").select($"a")

  // The keys `a` of `input` in their sorted order after the first `offset` of them, which are the
  // rows of `sortedThenProjected(input)` that an OFFSET by `offset` keeps.
  private def expectedKeys(offset: Int): Seq[Row] = (offset.toLong until numRows).map(Row(_))

  // The LogicalRDD that a checkpoint or the DataFrame that foreachBatch passes reads.
  private def logicalRDD(df: DataFrame): LogicalRDD =
    df.queryExecution.analyzed.collectFirst { case r: LogicalRDD => r }.get

  // Whether `ordering` sorts by the column `a` in ascending order, and by nothing else.
  private def isAscendingByA(ordering: Seq[SortOrder]): Boolean = ordering match {
    case Seq(SortOrder(a: AttributeReference, Ascending, _, _)) => a.name == "a"
    case _ => false
  }

  // Whether `layout` is range keys by `a` that are exact if and only if `exact` is true. Those that
  // `Offset.layout` gives for the plan of `sortedThenProjected` are not exact.
  private def isRangeKeysByA(
      layout: Option[Offset.PartitionLayout],
      exact: Boolean = false): Boolean = layout match {
    case Some(Offset.RangeKeys(keys, isExact)) if isExact == exact => isAscendingByA(keys)
    case _ => false
  }

  // Runs `insert`, an INSERT of a V1 table, and returns the query execution of its write.
  private def captureWrite(insert: => Unit): QueryExecution = {
    val writes = QueryTest.withQueryExecutionsCaptured(spark)(insert)
      .filter(_.optimizedPlan.isInstanceOf[V1WriteCommand])
    assert(writes.length == 1, s"Expected one write: $writes")
    writes.head
  }

  // The query of a planned write, with the sort that the write adds above it, if any.
  private def plannedWriteQuery(write: QueryExecution): LogicalPlan =
    write.optimizedPlan.asInstanceOf[V1WriteCommand].query match {
      case files: WriteFiles => files.child
      case other => fail(s"Expected a planned write:\n$other")
    }

  // Whether the query of a planned write sorts the rows by `p` above an OFFSET.
  private def sortsByPAboveOffset(query: LogicalPlan): Boolean = query match {
    case Sort(Seq(SortOrder(p: AttributeReference, Ascending, _, _)), false, child, _) =>
      p.name == "p" && child.exists(_.isInstanceOf[Offset])
    case _ => false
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

  Seq(true, false).foreach { reliable =>
    test("an offset of a checkpoint of a global sort behind a Project that drops a later sort " +
        s"key keeps the sort order, reliable=$reliable") {
      // Without AQE, the checkpoint records the ordering by `a` and no partitioning, as the Project
      // does not output `b`. It takes the layout of its rows from the plan that produced them:
      // range keys by `a` that are not exact, under which the ordering holds across the partitions.
      // With the legacy flag, it records no layout, and the OFFSET reports the ordering anyway.
      Seq(false, true).foreach { legacy =>
        withClue(s"legacy=$legacy: ") {
          withSQLConf(SQLConf.LEGACY_OFFSET_INHERITS_LOCAL_ORDERING.key -> legacy.toString) {
            withCheckpointDir {
              val checkpointed = withRangePartitions {
                val ds = sortedThenProjected(input)
                if (reliable) ds.checkpoint() else ds.localCheckpoint()
              }
              Seq(true, false).foreach { aqe =>
                withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
                  checkOffsetAtRoot(
                    checkpointed.offset(7).sortWithinPartitions($"a"), expectedKeys(7))
                }
              }
              val scan = logicalRDD(checkpointed)
              assert(scan.outputPartitioning == UnknownPartitioning(8) &&
                isAscendingByA(scan.outputOrdering),
                "Expected the ordering by a and no partitioning: " +
                  s"${scan.outputPartitioning}, ${scan.outputOrdering}")
              val layout = scan.partitionLayout
              assert(if (legacy) layout.isEmpty else isRangeKeysByA(layout),
                s"Unexpected layout: $layout")
            }
          }
        }
      }
    }
  }

  test("an offset of a cache of a checkpoint of a global sort behind a Project that drops a " +
      "later sort key keeps the sort order") {
    // The cache takes the layout of the checkpoint, which takes it from the plan that produced the
    // rows of the checkpoint.
    val checkpointed = withRangePartitions {
      sortedThenProjected(input).localCheckpoint()
    }
    val cached = checkpointed.cache()
    try {
      cached.count()
      Seq(true, false).foreach { aqe =>
        withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
          checkOffsetAtRoot(cached.offset(7).sortWithinPartitions($"a"), expectedKeys(7))
        }
      }
    } finally {
      cached.unpersist(blocking = true)
    }
  }

  test("an offset of the DataFrame that foreachBatch passes for a global sort behind a Project " +
      "that drops a later sort key keeps the sort order") {
    // A stateful query runs its micro-batches with AQE off, so the DataFrame that foreachBatch
    // passes for this aggregate in complete mode records the ordering by `a` and no partitioning,
    // like the checkpoint above, and it takes the layout of its rows from the plan that produced
    // them. The batch is read with AQE off, as the query runs it, and on. With the legacy flag, it
    // records no layout, and the OFFSET reports the ordering anyway.
    Seq(false, true).foreach { legacy =>
      withClue(s"legacy=$legacy: ") {
        withSQLConf(
            SQLConf.LEGACY_OFFSET_INHERITS_LOCAL_ORDERING.key -> legacy.toString,
            SQLConf.SHUFFLE_PARTITIONS.key -> "8") {
          withTempDir { dir =>
            val source = MemoryStream[Long](spark, 4)
            source.addData(0L until numRows)
            val aggregated = source.toDF()
              .select(($"value" * 7 % numRows).as("a"), $"value".as("b"))
              .groupBy($"a", $"b").count()
            // The layout of each batch, and the AQE setting, the rows and the optimized plan of
            // each read of it.
            @volatile var layouts = Seq.empty[Option[Offset.PartitionLayout]]
            @volatile var reads = Seq.empty[(Boolean, Seq[Row], LogicalPlan)]
            val readBatch: (DataFrame, Long) => Unit = { (batch, _) =>
              layouts :+= logicalRDD(batch).partitionLayout
              val conf = batch.sparkSession.conf
              val batchAqe = conf.get(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key)
              try {
                Seq(true, false).foreach { aqe =>
                  conf.set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, aqe.toString)
                  val df = batch.offset(7).sortWithinPartitions($"a")
                  reads :+= ((aqe, df.collect().toSeq, df.queryExecution.optimizedPlan))
                }
              } finally {
                conf.set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, batchAqe)
              }
            }
            val query = sortedThenProjected(aggregated).writeStream.outputMode("complete")
              .option("checkpointLocation", dir.getCanonicalPath)
              .foreachBatch(readBatch)
              .start()
            try {
              query.processAllAvailable()
            } finally {
              query.stop()
            }
            assert(reads.map(_._1).toSet == Set(true, false),
              s"Expected reads with and without AQE: $reads")
            // The rows are checked first, as in `checkOffsetAtRoot`.
            reads.foreach { case (aqe, rows, plan) =>
              withClue(s"AQE $aqe: ") {
                assert(rows === expectedKeys(7))
                assert(plan.isInstanceOf[Offset],
                  s"The sort above the offset should be removed:\n$plan")
              }
            }
            assert(layouts.nonEmpty &&
              layouts.forall(layout => if (legacy) layout.isEmpty else isRangeKeysByA(layout)),
              s"Unexpected layouts: $layouts")
          }
        }
      }
    }
  }

  test("an offset of a local sort that extends the sort key over a checkpoint of a global sort " +
      "taken with AQE keeps the sort order") {
    // With AQE, the root of the executed plan reports neither the range partitioning nor the
    // ordering of the sort, so the checkpoint records neither. It takes the layout of its rows from
    // the final plan of the adaptive execution that produced them. Without coalescing, the rows
    // stay in the 8 range partitions of the sort, so the rows of one `a` share a partition, and the
    // ordering by `a` and `b` of the local sort over the checkpoint holds across the partitions.
    // With the legacy flag, the checkpoint records no layout, and the OFFSET reports the ordering
    // of the local sort anyway.
    for (legacy <- Seq(false, true); reliable <- Seq(true, false)) {
      withClue(s"legacy=$legacy, reliable=$reliable: ") {
        withSQLConf(SQLConf.LEGACY_OFFSET_INHERITS_LOCAL_ORDERING.key -> legacy.toString) {
          withCheckpointDir {
            val checkpointed = withSQLConf(
                SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
                SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
                SQLConf.SHUFFLE_PARTITIONS.key -> "8") {
              val ds = tied.orderBy($"a")
              if (reliable) ds.checkpoint() else ds.localCheckpoint()
            }
            Seq(true, false).foreach { aqe =>
              withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
                checkOffsetAtRoot(checkpointed.sortWithinPartitions($"a", $"b").offset(3)
                  .sortWithinPartitions($"a", $"b"), tiedRows(3))
              }
            }
            val scan = logicalRDD(checkpointed)
            assert(scan.outputPartitioning == UnknownPartitioning(0) &&
              scan.outputOrdering.isEmpty && scan.rdd.getNumPartitions == 8,
              s"Expected 8 partitions, and no partitioning or ordering: " +
                s"${scan.rdd.getNumPartitions}, ${scan.outputPartitioning}, ${scan.outputOrdering}")
            val layout = scan.partitionLayout
            assert(if (legacy) layout.isEmpty else isRangeKeysByA(layout, exact = true),
              s"Unexpected layout: $layout")
          }
        }
      }
    }
  }

  test("an offset of a local sort that extends a global sort keeps the sort order") {
    // The keys `a` have ties, which the local sort orders by `b`. RemoveRedundantSorts turns the
    // global sort by `a` into a range repartition by `a`, so that the rows of one `a` share a
    // partition, and the OFFSET reports the ordering by `a` and `b`. The rule does so before it
    // removes the sorts that it finds redundant, so it removes the sort above the OFFSET in the
    // same run.
    val expected = tiedRows(3)
    def query: DataFrame = tied.orderBy($"a").sortWithinPartitions($"a", $"b").offset(3)
      .sortWithinPartitions($"a", $"b")
    withRangePartitions {
      val df = query
      checkOffsetAtRoot(df, expected)
      val plan = df.queryExecution.optimizedPlan
      assert(plan match {
        case Offset(_, Sort(_, false, _: RepartitionByExpression, _)) => true
        case _ => false
      }, s"The global sort below the local sort should be a range repartition:\n$plan")
    }
    // Without the rule, the global sort can keep the partitions of its child, so the OFFSET
    // reports no ordering, and the sort above it stays and sorts the rows.
    withRangePartitions {
      withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> RemoveRedundantSorts.ruleName) {
        val df = query
        val rows = df.collect().toSeq
        assert(rows.length == expected.length && rows.distinct.length == rows.length,
          s"Expected ${expected.length} distinct rows: $rows")
        val keys = rows.map(r => (r.getAs[Long]("a"), r.getAs[Long]("b")))
        assert(keys == keys.sorted, s"Expected the rows sorted by a and then b: $keys")
        val plan = df.queryExecution.optimizedPlan
        assert(plan match {
          case Sort(_, false, _: Offset, _) => true
          case _ => false
        }, s"The sort above the offset must stay:\n$plan")
      }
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

  test("a sort above an offset of a cache whose plan keeps a local sort that extends a global " +
      "sort directly over it stays") {
    // The Projects between the local sort by `a` and `c` and the global sort by `a` go away only
    // after RemoveRedundantSorts ran, so the cached plan keeps the global sort. It keeps the range
    // partitioning by `a` and `b` of its child, which satisfies it, so the rows of one `a` are in
    // two partitions, and the local sort by `a` and `c` sorts each partition only. The cache
    // records range keys by `a` that are not exact, and an OFFSET of it reports no ordering.
    def query: DataFrame = twoKeys.repartitionByRange(4, $"a", $"b").orderBy($"a")
      .withColumn("d", $"c" * 2).sortWithinPartitions($"d").drop("d")
      .sortWithinPartitions($"a", $"c")
    Seq(true, false).foreach { aqe =>
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
        val plan = query.queryExecution.optimizedPlan
        assert(plan match {
          case Sort(_, false, Sort(_, true, _, _), _) => true
          case _ => false
        }, s"The plan should keep the local sort directly over the global sort:\n$plan")
        val cached = query.cache()
        try {
          cached.count()
          val layout = cached.queryExecution.withCachedData.collectFirst {
            case r: InMemoryRelation => r.partitionLayout
          }.flatten
          assert(layout match {
            case Some(Offset.RangeKeys(Seq(SortOrder(a: AttributeReference, _, _, _)), false)) =>
              a.name == "a"
            case _ => false
          }, s"Expected range keys by a that are not exact: $layout")
          checkSortKeptAboveOffset(cached.offset(1).sortWithinPartitions($"a", $"c"))
        } finally {
          cached.unpersist(blocking = true)
        }
      }
    }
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

  test("a sort with nulls last above an offset of rows range partitioned with nulls first stays") {
    // The range partitioning by `a` puts the nulls first, in the first partitions, so a local sort
    // by `a` with nulls last sorts each partition only, and the rows are not sorted with nulls
    // last across the partitions. The OFFSET reports no ordering, so the sort above it stays.
    val withNulls = spark.range(0, numRows, 1, 4)
      .select(when($"id" % 5 === 0, lit(null)).otherwise($"id").as("a"))
    Seq(true, false).foreach { aqe =>
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
        val df = withNulls.repartitionByRange(4, $"a").sortWithinPartitions($"a".asc_nulls_last)
          .offset(1).sortWithinPartitions($"a".asc_nulls_last)
        val values = df.collect().toSeq.map(r => if (r.isNullAt(0)) None else Some(r.getLong(0)))
        val nonNull = values.flatten
        assert(values.length == numRows - 1 && nonNull.distinct.length == nonNull.length &&
          nonNull.forall(a => a % 5 != 0 && a > 0 && a < numRows),
          s"Expected 39 rows of the input: $values")
        assert(values == nonNull.sorted.map(Some(_)) ++ values.filter(_.isEmpty),
          s"Expected the rows sorted by a with nulls last: $values")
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
    // reports the ordering by `p` and `c`. The planned write reads the ordering of the OFFSET
    // before the rule runs, so it sorts the rows by `p` above the OFFSET, and the rule removes that
    // sort again in the same run. The OFFSET reads the rows through a single-partition shuffle.
    // InsertSortForLimitAndOffset, which runs before the physical RemoveRedundantSorts could
    // remove the local sort below that shuffle, adds the position of each row there and sorts the
    // rows by it after the shuffle.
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
                val write = captureWrite {
                  sql("INSERT INTO offset_of_extended_sort SELECT q, c, p FROM v")
                }
                val query = plannedWriteQuery(write)
                if (excluded) {
                  assert(sortsByPAboveOffset(query),
                    s"The planned write must sort by p above the OFFSET:\n$query")
                } else {
                  assert(!query.exists {
                    case s: Sort => s.child.exists(_.isInstanceOf[Offset])
                    case _ => false
                  }, s"Expected no sort above the OFFSET:\n$query")
                  val rowPositionSorts = collect(write.executedPlan) {
                    case s: SortExec if s.sortOrder.exists(_.references.exists(
                      _.name == "row_position")) => s
                  }
                  assert(rowPositionSorts.nonEmpty,
                    s"Expected a sort by row position:\n${write.executedPlan}")
                }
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

  test("a partitioned insert of an offset of a local sort over a global sort that " +
      "RemoveRedundantSorts keeps sorts the rows and writes every row") {
    // EliminateSorts removes the local sort by `z` directly over the global sort by `p`, as the
    // local sort by `p` and `c` above it sorts the rows again. The Project between the global sort
    // and that local sort then keeps RemoveRedundantSorts from turning the global sort into a range
    // repartition by `p`. So the global sort keeps the range partitioning by `p` and `q` of its
    // child, the rows of one `p` are in several partitions, and the local sort by `p` and `c` sorts
    // each partition only. The OFFSET reports no ordering, and the planned write sorts the rows by
    // `p` above it. With one writer that opens a file per value of `p`, a second run of rows of a
    // value would collide with its first file.
    val keyed = spark.range(0, numRows, 1, 4)
      .select(($"id" % 3).as("q"), $"id".as("c"), ($"id" % 5).as("p"), (-$"id").as("z"))
    Seq(true, false).foreach { aqe =>
      withClue(s"AQE $aqe: ") {
        withSQLConf(
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
            SQLConf.SHUFFLE_PARTITIONS.key -> "4",
            SQLConf.PLANNED_WRITE_ENABLED.key -> "true",
            SQLConf.MAX_CONCURRENT_OUTPUT_FILE_WRITERS.key -> "0") {
          withTempView("v") {
            keyed.repartitionByRange(4, $"p", $"q").orderBy($"p").sortWithinPartitions($"z")
              .select($"q", $"c", $"p").sortWithinPartitions($"p", $"c").offset(1)
              .createOrReplaceTempView("v")
            withTempDir { dir =>
              sql("CREATE TABLE offset_of_unpaired_sort(q BIGINT, c BIGINT, p BIGINT) " +
                s"USING PARQUET PARTITIONED BY (p) LOCATION '${dir.toURI}'")
              try {
                val query = plannedWriteQuery(captureWrite {
                  sql("INSERT INTO offset_of_unpaired_sort SELECT q, c, p FROM v")
                })
                assert(sortsByPAboveOffset(query),
                  s"The planned write must sort by p above the OFFSET:\n$query")
                checkAnswer(
                  sql("SELECT count(*), count(DISTINCT c) FROM offset_of_unpaired_sort"),
                  Row(numRows - 1, numRows - 1))
              } finally {
                sql("DROP TABLE IF EXISTS offset_of_unpaired_sort")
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

  // RewritePredicateSubquery turns an IN or a correlated EXISTS subquery into a join only after
  // the planned write and RemoveRedundantSorts read the ordering of an OFFSET above it. Without a
  // broadcast, the join is a sort-merge join, which hash partitions its input again, so the rows
  // of a range below it are no longer sorted across the partitions. The OFFSET reports no ordering
  // of such an input, so a sort above it stays and sorts the rows. With `broadcast`, the planner
  // broadcasts the subquery side under the default threshold, and the OFFSET reports no ordering
  // either.
  private def withSubqueryJoins[T](aqe: Boolean, broadcast: Boolean = false)(f: => T): T =
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
      // AQE would otherwise coalesce the partitions of the join into one.
      SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> (if (broadcast) "10MB" else "-1"))(f)

  test("a sort above an offset of a range or a checkpoint filtered by an IN or correlated EXISTS " +
      "subquery stays") {
    // Of the 50 even ids of the range, the OFFSET skips one, and of the 20 even keys of the
    // checkpoint, three. Below the sort, the OFFSET reads the rows of the join through a
    // single-partition shuffle. With a shuffled join, which rows it skips depends on the order in
    // which the blocks arrive. A broadcast join keeps the rows in their partitions. Over a range,
    // InsertSortForLimitAndOffset sorts the single-partition read again by row position, so the
    // OFFSET skips the first even id. Over the checkpoint, whose scan reports no range
    // partitioning, nothing sorts that read again, so the OFFSET can skip other keys than the
    // first ones, a limitation that is deferred. The sort above it still returns the keys in order.
    val checkpointed = withRangePartitions(sortedThenProjected(input).localCheckpoint())
    val queries: Seq[(String, () => DataFrame)] = Seq(
      "IN" -> (() => sql("SELECT id FROM (SELECT id FROM range(0, 100, 1, 4) " +
        "WHERE id IN (SELECT id FROM range(0, 100, 2)) OFFSET 1) SORT BY id")),
      "EXISTS" -> (() => sql("SELECT id FROM (SELECT id FROM range(0, 100, 1, 4) AS r " +
        "WHERE EXISTS (SELECT 1 FROM range(0, 100, 2) AS s WHERE s.id = r.id) OFFSET 1) " +
        "SORT BY id")),
      "isin" -> (() => spark.range(0, 100, 1, 4).toDF()
        .where($"id".isin(spark.range(0, 100, 2).toDF())).offset(1).sortWithinPartitions($"id")),
      "checkpoint" -> (() => checkpointed.where($"a".isin(spark.range(0, numRows, 2).toDF()))
        .offset(3).sortWithinPartitions($"a")))
    for ((name, query) <- queries; aqe <- Seq(true, false); broadcast <- Seq(false, true)) {
      withClue(s"$name, AQE $aqe, broadcast $broadcast: ") {
        withSubqueryJoins(aqe, broadcast) {
          val df = query()
          val ids = df.collect().toSeq.map(_.getLong(0))
          val (numIds, end) = if (name == "checkpoint") (17, numRows) else (49, 100L)
          assert(ids.length == numIds && ids.distinct.length == ids.length &&
            ids.forall(id => id % 2 == 0 && id >= 0 && id < end),
            s"Expected $numIds distinct even ids below $end: $ids")
          assert(ids == ids.sorted, s"Expected the ids sorted: $ids")
          if (broadcast && name != "checkpoint") {
            assert(ids == (2L until 100L by 2), s"Expected the even ids but 0: $ids")
          }
          val plan = df.queryExecution.optimizedPlan
          assert(plan match {
            case Sort(_, false, _: Offset, _) => true
            case _ => false
          }, s"The sort above the offset must stay:\n$plan")
          val executed = df.queryExecution.executedPlan
          assert(collect(executed) { case j: BroadcastHashJoinExec => j }.nonEmpty == broadcast,
            s"Expected a broadcast join only with broadcast:\n$executed")
        }
      }
    }
  }

  test("a partitioned insert of an offset of a cached range repartition sorted by p and filtered " +
      "by an IN subquery sorts the rows and writes every row") {
    // The cache reports the ordering by `p`, and its rows are range partitioned by `p`, so before
    // the IN subquery becomes a join they are sorted by `p` across the partitions. The sort-merge
    // join hash partitions them again by `c`, so the OFFSET reports no ordering, and the planned
    // write sorts the rows by `p` above it. With one writer that opens a file per value of `p`, a
    // second run of rows of a value would collide with its first file.
    val keyed = spark.range(0, numRows, 1, 4).select($"id".as("c"), ($"id" % 5).as("p"))
    withSubqueryJoins(aqe = false) {
      withSQLConf(
          SQLConf.PLANNED_WRITE_ENABLED.key -> "true",
          SQLConf.MAX_CONCURRENT_OUTPUT_FILE_WRITERS.key -> "0") {
        val cached = keyed.repartitionByRange(4, $"p").sortWithinPartitions($"p").cache()
        try {
          cached.count()
          withTempView("v") {
            cached.where($"c".isin(spark.range(0, numRows, 2).toDF())).offset(1)
              .createOrReplaceTempView("v")
            withTempDir { dir =>
              sql("CREATE TABLE offset_of_subquery_filter(c BIGINT, p BIGINT) USING PARQUET " +
                s"PARTITIONED BY (p) LOCATION '${dir.toURI}'")
              try {
                val query = plannedWriteQuery(captureWrite {
                  sql("INSERT INTO offset_of_subquery_filter SELECT c, p FROM v")
                })
                assert(sortsByPAboveOffset(query),
                  s"The planned write must sort by p above the OFFSET:\n$query")
                // The OFFSET skips one of the 20 rows with an even `c`.
                checkAnswer(
                  sql("SELECT count(*), count(DISTINCT c), max(c % 2), count_if(p != c % 5) " +
                    "FROM offset_of_subquery_filter"),
                  Row(numRows / 2 - 1, numRows / 2 - 1, 0L, 0L))
              } finally {
                sql("DROP TABLE IF EXISTS offset_of_subquery_filter")
              }
            }
          }
        } finally {
          cached.unpersist(blocking = true)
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
