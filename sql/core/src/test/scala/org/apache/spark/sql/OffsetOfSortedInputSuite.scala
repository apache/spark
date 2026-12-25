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

import java.util.concurrent.{CompletableFuture, CountDownLatch, TimeUnit}

import scala.PartialFunction.cond
import scala.util.Try

import org.scalactic.source.Position
import org.scalatest.Tag

import org.apache.spark.{SparkConf, TaskContext}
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
import org.apache.spark.sql.functions.{array, count, explode, lit, udf, when}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.tags.ExtendedSQLTest

/**
 * An OFFSET reports an ordering only when it holds across partitions, so that the sort above it can
 * go; below a sort, the OFFSET reads a single-partition shuffle that fetches blocks in any order.
 */
abstract class OffsetOfSortedInputSuiteBase extends QueryTest with AdaptiveSparkPlanHelper {
  import testImplicits._

  // Several checks rely on InsertSortForLimitAndOffset sorting the single-partition read of a
  // non-root OFFSET again by row position, which these two confs can turn off.
  override protected def test(testName: String, testTags: Tag*)(testFun: => Any)
      (implicit pos: Position): Unit = super.test(testName, testTags: _*) {
    withSQLConf(SQLConf.ORDERING_AWARE_LIMIT_OFFSET.key -> "true",
      SQLConf.LEGACY_ORDERING_AWARE_LIMIT_OFFSET_IGNORE_SORTED_INPUT.key -> "false")(testFun)
  }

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
  // A global sort by `a` and `b` behind a Project without `b`: no partitioning, but the ordering
  // by `a` holds across the partitions. `expectedKeys` are its rows after an OFFSET.
  private def sortedThenProjected(df: DataFrame): DataFrame = df.orderBy($"a", $"b").select($"a")
  private def expectedKeys(offset: Int): Seq[Row] = (offset.toLong until numRows).map(Row(_))
  // 8 range partitions of about 5 rows each, so that the offsets skip more than one partition.
  private val rangePartitions =
    Seq(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false", SQLConf.SHUFFLE_PARTITIONS.key -> "8")
  private def withRangePartitions[T](f: => T): T = withSQLConf(rangePartitions: _*)(f)
  private def withoutAqe[T](f: => T): T =
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false")(f)
  private def withAqe(f: => Unit): Unit = Seq(true, false).foreach { aqe =>
    withClue(s"AQE $aqe: ")(withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString)(f))
  }
  private def withLegacy(f: Boolean => Unit): Unit = Seq(false, true).foreach { legacy =>
    withClue(s"legacy=$legacy: ") {
      withSQLConf(SQLConf.LEGACY_OFFSET_INHERITS_LOCAL_ORDERING.key -> legacy.toString)(f(legacy))
    }
  }
  private def withCheckpointDir(f: => Unit): Unit = withTempDir { dir =>
    val original = spark.sparkContext.checkpointDir // It can be None: set the variable after.
    spark.sparkContext.setCheckpointDir(dir.getCanonicalPath)
    try f finally spark.sparkContext.checkpointDir = original
  }
  private def checkpoint(df: DataFrame, reliable: Boolean): DataFrame =
    if (reliable) df.checkpoint() else df.localCheckpoint()
  // Runs `f` with `df` cached and materialized under `confs`, and uncaches it after.
  private def withCached(df: => DataFrame, confs: (String, String)*)(f: DataFrame => Unit): Unit = {
    val cached = withSQLConf(confs: _*) {
      val ds = df.cache()
      ds.count()
      ds
    }
    try f(cached) finally cached.unpersist(blocking = true)
  }
  private def offsetBetweenSorts(df: DataFrame, offset: Int, cols: Column*): DataFrame =
    df.sortWithinPartitions(cols: _*).offset(offset).sortWithinPartitions(cols: _*)
  private def assertPlan(df: DataFrame, what: String)(pf: PartialFunction[LogicalPlan, Boolean]) = {
    val plan = df.queryExecution.optimizedPlan
    assert(cond(plan)(pf), s"$what:\n$plan")
  }
  // The rows first: in local mode the default shuffle reader fetches the blocks in map order, so
  // an OFFSET below the sort can return the expected rows too, and only the plan check fails. When
  // InsertSortForLimitAndOffset does not sort the read of a local sort again, the physical
  // RemoveRedundantSorts drops that sort under the shuffle, and the OFFSET can skip other rows.
  private def checkOffsetAtRoot(df: DataFrame, expected: Seq[Row]): Unit = {
    assert(df.collect().toSeq === expected)
    assertPlan(df, "The sort above the offset should be removed") { case _: Offset => true }
  }
  private def assertSortStays(df: DataFrame): Unit =
    assertPlan(df, "The sort above must stay") { case Sort(_, false, _: Offset, _) => true }
  // `df` returns `n` distinct values `of` its rows, all `valid` and sorted, and its sort stays.
  private def checkSortStays[T](df: DataFrame, n: Long)(of: Row => T)(valid: T => Boolean)(
      implicit ord: Ordering[T]): Seq[T] = {
    val values = df.collect().toSeq.map(of)
    assert(values.length == n && values.distinct.length == n && values.forall(valid),
      s"Expected $n distinct rows of the input: $values")
    assert(values == values.sorted, s"Expected the rows sorted: $values")
    assertSortStays(df)
    values
  }
  // The LogicalRDD that a checkpoint or the DataFrame that foreachBatch passes reads.
  private def logicalRDD(df: DataFrame): LogicalRDD =
    df.queryExecution.analyzed.collectFirst { case r: LogicalRDD => r }.get
  private def isAscendingByA(ordering: Seq[SortOrder]): Boolean =
    cond(ordering) { case Seq(SortOrder(a: AttributeReference, Ascending, _, _)) => a.name == "a" }
  // Whether `layout` is range keys by `a` that are exact if and only if `exact` is true.
  private def isRangeKeysByA(layout: Option[Offset.PartitionLayout], exact: Boolean = false) =
    cond(layout) { case Some(Offset.RangeKeys(keys, `exact`)) => isAscendingByA(keys) }
  // Inserts into a table partitioned by `p` whose one writer opens a file per `p`, with which a
  // second run of rows of one `p` would collide, and checks the write.
  private def checkInsertByP(schema: String, select: String)(check: QueryExecution => Unit): Unit =
    withSQLConf(SQLConf.PLANNED_WRITE_ENABLED.key -> "true",
        SQLConf.MAX_CONCURRENT_OUTPUT_FILE_WRITERS.key -> "0") {
      withTempDir { dir =>
        sql(s"CREATE TABLE offset_insert($schema) USING PARQUET PARTITIONED BY (p) " +
          s"LOCATION '${dir.toURI}'")
        try {
          val writes = QueryTest.withQueryExecutionsCaptured(spark)(
            sql(s"INSERT INTO offset_insert $select"))
            .filter(_.optimizedPlan.isInstanceOf[V1WriteCommand])
          assert(writes.length == 1, s"Expected one write: $writes")
          check(writes.head)
        } finally sql("DROP TABLE IF EXISTS offset_insert")
      }
    }
  // `checkInsertByP` of the BIGINT columns of `df` through the view `v`.
  private def checkInsertOfView(df: DataFrame)(check: QueryExecution => Unit): Unit =
    withTempView("v") {
      df.createOrReplaceTempView("v")
      checkInsertByP(df.columns.map(_ + " BIGINT").mkString(", "),
        s"SELECT ${df.columns.mkString(", ")} FROM v")(check)
    }
  // The query of a planned write, with the sort that the write adds above it, if any.
  private def plannedWriteQuery(write: QueryExecution): LogicalPlan =
    write.optimizedPlan.asInstanceOf[V1WriteCommand].query match {
      case w: WriteFiles => w.child
      case other => fail(s"Expected a planned write:\n$other")
    }
  private def assertSortsByPAboveOffset(write: QueryExecution): Unit = {
    val query = plannedWriteQuery(write)
    assert(cond(query) {
      case Sort(Seq(SortOrder(p: AttributeReference, Ascending, _, _)), false, child, _) =>
        p.name == "p" && child.exists(_.isInstanceOf[Offset])
    }, s"The planned write must sort by p above the OFFSET:\n$query")
  }
  private def checkEveryRowWritten(): Unit = checkAnswer(
    sql("SELECT count(*), count(DISTINCT c) FROM offset_insert"), Row(numRows - 1, numRows - 1))

  test("an offset of a cache of rows sorted across partitions keeps the sort order") {
    // A global sort.
    withCached(input.orderBy($"a"), rangePartitions: _*) { sorted =>
      withAqe(checkOffsetAtRoot(sorted.offset(7).sortWithinPartitions($"a"), expectedRows(7)))
    }
    // A local sort by `id` and `p` of a range, whose slices hold consecutive ids; also `id` as `x`.
    withCached(spark.range(0, numRows, 1, 4).select($"id", $"id".as("x"), ($"id" % 3).as("p"))
        .sortWithinPartitions($"id", $"p")) { sorted =>
      withAqe(checkOffsetAtRoot(sorted.offset(5).sortWithinPartitions($"id", $"p"),
        (5L until numRows).map(id => Row(id, id, id % 3))))
    }
    // A checkpoint of `sortedThenProjected`, whose layout the cache takes.
    withCached(withRangePartitions(sortedThenProjected(input).localCheckpoint())) { cached =>
      withAqe(checkOffsetAtRoot(cached.offset(7).sortWithinPartitions($"a"), expectedKeys(7)))
    }
    // A range repartition, which the cache records no ordering of, sorted locally.
    withAqe(withCached(input.repartitionByRange(8, $"a")) { cached =>
      checkOffsetAtRoot(offsetBetweenSorts(cached, 3, $"a"), expectedRows(3))
    })
  }

  Seq(true, false).foreach { reliable =>
    test(s"an offset of a checkpoint of sorted rows keeps the sort order, reliable=$reliable") {
      // Without AQE, the checkpoint keeps the range partitioning, and the ordering of a sort.
      withCheckpointDir {
        val sorted = withRangePartitions(checkpoint(input.orderBy($"a"), reliable))
        val ranged = withoutAqe(checkpoint(input.repartitionByRange(8, $"a"), reliable))
        withAqe {
          checkOffsetAtRoot(sorted.offset(7).sortWithinPartitions($"a"), expectedRows(7))
          checkOffsetAtRoot(offsetBetweenSorts(ranged, 3, $"a"), expectedRows(3))
        }
      }
      // Of `sortedThenProjected`: ordering by `a`, inexact range keys by `a`; legacy: no layout.
      withLegacy { legacy =>
        withCheckpointDir {
          val checkpointed = withRangePartitions(checkpoint(sortedThenProjected(input), reliable))
          withAqe(checkOffsetAtRoot(
            checkpointed.offset(7).sortWithinPartitions($"a"), expectedKeys(7)))
          val scan = logicalRDD(checkpointed)
          assert(scan.outputPartitioning == UnknownPartitioning(8) &&
            isAscendingByA(scan.outputOrdering), s"${scan.outputPartitioning}, $scan")
          val layout = scan.partitionLayout
          assert(if (legacy) layout.isEmpty else isRangeKeysByA(layout), layout)
        }
      }
    }
  }

  test("an offset of the DataFrame that foreachBatch passes for a global sort behind a Project " +
      "that drops a later sort key keeps the sort order") {
    // A stateful query runs its batches with AQE off, so a batch is like the checkpoint above.
    withLegacy { legacy =>
      withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "8") {
        withTempDir { dir =>
          val source = MemoryStream[Long](spark, 4)
          source.addData(0L until numRows)
          val aggregated = source.toDF()
            .select(($"value" * 7 % numRows).as("a"), $"value".as("b")).groupBy($"a", $"b").count()
          @volatile var layouts = Seq.empty[Option[Offset.PartitionLayout]]
          val readBatch: (DataFrame, Long) => Unit = { (batch, _) =>
            layouts :+= logicalRDD(batch).partitionLayout
            val conf = batch.sparkSession.conf
            val batchAqe = conf.get(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key)
            try {
              Seq(true, false).foreach { aqe =>
                conf.set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, aqe.toString)
                withClue(s"AQE $aqe: ") {
                  checkOffsetAtRoot(batch.offset(7).sortWithinPartitions($"a"), expectedKeys(7))
                }
              }
            } finally conf.set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, batchAqe)
          }
          val query = sortedThenProjected(aggregated).writeStream.outputMode("complete")
            .option("checkpointLocation", dir.getCanonicalPath).foreachBatch(readBatch).start()
          try query.processAllAvailable() finally query.stop()
          assert(layouts.nonEmpty &&
            layouts.forall(layout => if (legacy) layout.isEmpty else isRangeKeysByA(layout)),
            s"Unexpected layouts: $layouts")
        }
      }
    }
  }

  // The eager checkpoint of `ds` filtered by `hold` while a collect of it runs the same adaptive
  // plan. Step 0 is the checkpoint job, step 1 the collect job, step 2 the checkpoint's return.
  private def checkpointWhileCollecting(ds: DataFrame, reliable: Boolean): DataFrame = {
    import OffsetOfSortedInputSuiteBase._
    // Keep the shuffle of the sort, which the collect reads after the checkpoint has ended.
    withSQLConf(SQLConf.CLASSIC_SHUFFLE_DEPENDENCY_FILE_CLEANUP_ENABLED.key -> "false") {
      val held = ds.where(hold())
      latches = Seq.fill(3)(new CountDownLatch(1))
      val sc = spark.sparkContext
      sc.setLocalProperty(holdKey, "0")
      // On a new thread, which starts with the local properties of this one.
      val collected = CompletableFuture.supplyAsync[Seq[Row]](() => {
        assert(latches(0).await(60, TimeUnit.SECONDS), "The checkpoint job did not run")
        sc.setLocalProperty(holdKey, "1")
        held.collect().toSeq
      }, (r: Runnable) => new Thread(r).start())
      val checkpointed = try checkpoint(held, reliable) catch {
        case e: Throwable =>
          // Free the collect wherever it waits, and wait for it, before rethrowing.
          latches.foreach(_.countDown())
          Try(collected.get(60, TimeUnit.SECONDS))
          throw e
      } finally {
        sc.setLocalProperty(holdKey, null)
        latches(2).countDown()
      }
      QueryTest.sameRows(tiedRows(0), collected.get(60, TimeUnit.SECONDS)).foreach(fail(_))
      checkpointed
    }
  }

  test("an offset of a local sort that extends the sort key over a checkpoint of a global sort " +
      "taken with AQE keeps the sort order") {
    // No partitioning or ordering, but from the final plan, without coalescing, 8 range partitions
    // by `a`, across which the local sort by `a` and `b` holds, also while a collect of the Dataset
    // runs the same adaptive plan (`concurrent`); with the legacy flag, no layout. The latches of
    // `hold` work only when the tasks run in the test JVM.
    for (legacy <- Seq(false, true); reliable <- Seq(true, false); concurrent <- Seq(false, true)
        if !concurrent || !legacy && spark.sparkContext.isLocal) {
      withClue(s"legacy=$legacy, reliable=$reliable, concurrent=$concurrent: ") {
        withSQLConf(SQLConf.LEGACY_OFFSET_INHERITS_LOCAL_ORDERING.key -> legacy.toString) {
          withCheckpointDir {
            val checkpointed = withSQLConf(
                SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
                SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
                SQLConf.SHUFFLE_PARTITIONS.key -> "8") {
              val ds = tied.orderBy($"a")
              if (concurrent) checkpointWhileCollecting(ds, reliable) else checkpoint(ds, reliable)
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

  test("an offset of a local sort over rows that it sorts across partitions keeps the order") {
    // A local sort that extends a global sort, which RemoveRedundantSorts turns into a range
    // repartition; without the rule, the global sort can keep the partitions of its child.
    withRangePartitions {
      val df = offsetBetweenSorts(tied.orderBy($"a"), 3, $"a", $"b")
      checkOffsetAtRoot(df, tiedRows(3))
      assertPlan(df, "The global sort below the local sort should be a range repartition") {
        case Offset(_, Sort(_, false, _: RepartitionByExpression, _)) => true
      }
      withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> RemoveRedundantSorts.ruleName) {
        checkSortStays(offsetBetweenSorts(tied.orderBy($"a"), 3, $"a", $"b"), numRows - 3)(
          r => (r.getAs[Long]("a"), r.getAs[Long]("b")))(_ => true)
      }
    }
    // A range repartition behind a Project.
    withAqe {
      val df = offsetBetweenSorts(input.repartitionByRange(8, $"a").select($"a".as("x"), $"b"),
        5, $"x")
      checkOffsetAtRoot(df, expectedRows(5))
      assertPlan(df, "The local sort should read the range repartition through a Project") {
        case plan => plan.exists(p => cond(p) {
          case Project(_, child) => child.nodeName == "RepartitionByExpression"
        })
      }
    }
    // One partition.
    Seq(input.coalesce(1), input.repartition(1), input.repartition(1, $"b"),
        input.repartitionByRange(1, $"b")).foreach { onePartition =>
      checkOffsetAtRoot(offsetBetweenSorts(onePartition, 5, $"a"), expectedRows(5))
    }
    // A generator over a global sort: each row gives two, which the sort by `a` orders either way.
    withRangePartitions {
      val df = offsetBetweenSorts(
        input.orderBy($"a").select($"a", $"b", explode(array(lit(1), lit(2))).as("e")), 3, $"a")
      assert(df.collect().toSeq.map(r => (r.getAs[Long]("a"), r.getAs[Long]("b"))) ==
        expectedRows(0).flatMap(r => Seq.fill(2)((r.getLong(0), r.getLong(1)))).drop(3))
      assertPlan(df, "The sort above the offset should be removed") { case _: Offset => true }
    }
  }

  // Two keys `a` of 20 rows each in four range partitions by `a` and `b`, so the rows of one `a`
  // are in two partitions, and a local sort by `a` and `c` holds only within each.
  private def rangeByAB: DataFrame = spark.range(0, numRows, 1, 4)
    .select(($"id" % 2).as("a"), $"id".as("b"), (-$"id").as("c")).repartitionByRange(4, $"a", $"b")
  // `checkSortStays` of a sort by `ord` above an OFFSET of 1 of `rangeByAB`.
  private def checkSortOfRangeByABStays(
      df: DataFrame,
      ord: Ordering[(Long, Long)] = Ordering[(Long, Long)]): Unit =
    checkSortStays(df, numRows - 1)(r => (r.getAs[Long]("a"), r.getAs[Long]("c"))) {
      case (a, c) => a == -c % 2
    }(ord)

  test("a sort above an offset of rows sorted only within each partition stays") {
    // `rangeByAB` sorted by `a` and `c` over a cache of a Project that keeps only the ordering by
    // `a`, a checkpoint without AQE, and a metric collection of a global sort by `a`.
    withAqe(withCached(rangeByAB.sortWithinPartitions($"a", $"b").select($"a", $"c")) { cached =>
      checkSortOfRangeByABStays(offsetBetweenSorts(cached, 1, $"a", $"c"))
    })
    val checkpointed = withoutAqe(rangeByAB.sortWithinPartitions($"a").localCheckpoint())
    checkSortOfRangeByABStays(offsetBetweenSorts(checkpointed, 1, $"a", $"c"))
    checkSortOfRangeByABStays(
      offsetBetweenSorts(rangeByAB.orderBy($"a").observe("m", count(lit(1))), 1, $"a", $"c"))
    // A sort by `a` only: the OFFSET reports no ordering rather than that leading part.
    withAqe(checkSortOfRangeByABStays(rangeByAB.sortWithinPartitions($"a", $"c").offset(1)
      .sortWithinPartitions($"a"), Ordering.by[(Long, Long), Long](_._1)))
    // A cache whose plan keeps the global sort under the local sort: the Projects between them go
    // only after RemoveRedundantSorts ran. It records inexact range keys by `a`.
    def keptGlobalSort: DataFrame = rangeByAB.orderBy($"a").withColumn("d", $"c" * 2)
      .sortWithinPartitions($"d").drop("d").sortWithinPartitions($"a", $"c")
    withAqe {
      assertPlan(keptGlobalSort, "The plan should keep the local sort over the global sort") {
        case Sort(_, false, Sort(_, true, _, _), _) => true
      }
      withCached(keptGlobalSort) { cached =>
        val layout = cached.queryExecution.withCachedData.collectFirst {
          case r: InMemoryRelation => r.partitionLayout
        }.flatten
        assert(isRangeKeysByA(layout), s"Expected range keys by a that are not exact: $layout")
        checkSortOfRangeByABStays(cached.offset(1).sortWithinPartitions($"a", $"c"))
      }
    }
    // A limit, which AQE removes once a stage below it (`repartition`) holds no more rows than it
    // keeps; the generator hides the number of rows from the optimizer.
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      checkSortStays(offsetBetweenSorts(input.select(explode(array($"a")).as("a"), $"b")
        .repartition(4).limit(100), 5, $"a"), numRows - 5)(_.getAs[Long]("a"))(_ => true)
    }
    // An offset of 0 rows, which stays without EliminateOffsets, planned as its child.
    withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> EliminateOffsets.ruleName) {
      withAqe {
        val df = offsetBetweenSorts(input.repartition(4).offset(0), 1, $"a")
        checkSortStays(df, numRows - 1)(_.getAs[Long]("a"))(a => a >= 0 && a < numRows)
        assertPlan(df, "The sort above the offset and the offset of 0 rows must stay") {
          case Sort(_, false, Offset(_, Sort(_, false, Offset(IntegerLiteral(0), _), _)), _) => true
        }
      }
    }
    // A sort with nulls last over rows range partitioned with nulls first.
    val withNulls = spark.range(0, numRows, 1, 4)
      .select(when($"id" % 5 === 0, lit(null)).otherwise($"id").as("a"))
    withAqe {
      val df = offsetBetweenSorts(withNulls.repartitionByRange(4, $"a"), 1, $"a".asc_nulls_last)
      val values = df.collect().toSeq.map(r => if (r.isNullAt(0)) None else Some(r.getLong(0)))
      val nonNull = values.flatten
      assert(values.length == numRows - 1 && nonNull.distinct.length == nonNull.length &&
        nonNull.forall(a => a % 5 != 0 && a > 0 && a < numRows), s"Expected 39 rows: $values")
      assert(values == nonNull.sorted.map(Some(_)) ++ values.filter(_.isEmpty),
        s"Expected the rows sorted by a with nulls last: $values")
      assertSortStays(df)
    }
  }

  test("a partitioned insert of an offset of a local sort that extends a global sort writes " +
      "every row with and without RemoveRedundantSorts") {
    // Without the rule, the global sort by `p` keeps the range partitioning by `p` and `q`, so the
    // write sorts by `p` above the OFFSET; with it, the OFFSET reads its input by row position.
    val keyed = spark.range(0, numRows, 1, 4)
      .select(($"id" % 3).as("q"), $"id".as("c"), ($"id" % 5).as("p"))
    for (excluded <- Seq(true, false)) {
      withClue(s"RemoveRedundantSorts excluded $excluded: ") {
        withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "4", SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
            (if (excluded) RemoveRedundantSorts.ruleName else "")) {
          withAqe(checkInsertOfView(keyed.repartitionByRange(4, $"p", $"q").orderBy($"p")
              .sortWithinPartitions($"p", $"c").offset(1)) { write =>
            if (excluded) {
              assertSortsByPAboveOffset(write)
            } else {
              val query = plannedWriteQuery(write)
              assert(!query.exists(p => cond(p) {
                case s: Sort => s.child.exists(_.isInstanceOf[Offset])
              }), s"Expected no sort above the OFFSET:\n$query")
              assert(collect(write.executedPlan) {
                case s: SortExec
                  if s.sortOrder.exists(_.references.exists(_.name == "row_position")) => s
              }.nonEmpty, s"Expected a sort by row position:\n${write.executedPlan}")
            }
            checkEveryRowWritten()
          })
        }
      }
    }
    // EliminateSorts removes a local sort by `z` between the sorts; the Project it leaves there
    // keeps RemoveRedundantSorts from turning the global sort into a range repartition.
    val keyedWithZ = spark.range(0, numRows, 1, 4)
      .select(($"id" % 3).as("q"), $"id".as("c"), ($"id" % 5).as("p"), (-$"id").as("z"))
    withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "4") {
      withAqe(checkInsertOfView(keyedWithZ.repartitionByRange(4, $"p", $"q").orderBy($"p")
          .sortWithinPartitions($"z").select($"q", $"c", $"p").sortWithinPartitions($"p", $"c")
          .offset(1)) { write =>
        assertSortsByPAboveOffset(write)
        checkEveryRowWritten()
      })
    }
  }

  test("a non-root offset of a range or a cached global sort returns the rows in order") {
    // The single-partition read of the OFFSET is sorted again by row position, below a filter and
    // in an insert, which does not sort the rows again as the cache reports its ordering.
    val df = spark.range(0, 4000, 1, 8).toDF().offset(1).sortWithinPartitions($"id")
      .where($"id" % 2 === 0)
    assert(df.collect().toSeq.map(_.getLong(0)) == (2L until 4000L by 2))
    withoutAqe {
      withTempView("c") {
        withCache("c") {
          sql("CACHE TABLE c AS SELECT id AS v, CAST(id % 3 AS INT) AS p " +
            "FROM range(0, 30, 1, 3) ORDER BY p, v")
          checkInsertByP("v BIGINT, p INT", "SELECT v, p FROM c OFFSET 1") { _ =>
            checkAnswer(spark.table("offset_insert"),
              (1L until 30L).map(v => Row(v, (v % 3).toInt)))
          }
        }
      }
    }
  }

  // An IN or correlated EXISTS subquery becomes a join only after the ordering of an OFFSET above
  // it was read; without a broadcast, a sort-merge join, which hash partitions its input again.
  private def withSubqueryJoins[T](aqe: Boolean, broadcast: Boolean = false)(f: => T): T =
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
      // AQE would otherwise coalesce the partitions of the join into one.
      SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> (if (broadcast) "10MB" else "-1"))(f)

  test("a sort above an offset of rows filtered by an IN or correlated EXISTS subquery stays") {
    // Over a range, the OFFSET reads the rows by row position, so with a broadcast join, which
    // keeps the partitions, it skips the first even id. Over the checkpoint, whose scan reports no
    // range partitioning, InsertSortForLimitAndOffset does not sort that read again, so which even
    // ids the OFFSET skips is not pinned.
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
          val (numIds, end) = if (name == "checkpoint") (17, numRows) else (49, 100L)
          val ids =
            checkSortStays(df, numIds)(_.getLong(0))(id => id % 2 == 0 && id >= 0 && id < end)
          if (broadcast && name != "checkpoint") {
            assert(ids == (2L until 100L by 2), s"Expected the even ids but 0: $ids")
          }
          val executed = df.queryExecution.executedPlan
          assert(collect(executed) { case j: BroadcastHashJoinExec => j }.nonEmpty == broadcast,
            s"Expected a broadcast join only with broadcast:\n$executed")
        }
      }
    }
    // An insert of a cached range repartition by `p` sorted by `p`: the write sorts by `p` again.
    withSubqueryJoins(aqe = false) {
      withCached(spark.range(0, numRows, 1, 4).select($"id".as("c"), ($"id" % 5).as("p"))
          .repartitionByRange(4, $"p").sortWithinPartitions($"p")) { cached =>
        val filtered = cached.where($"c".isin(spark.range(0, numRows, 2).toDF())).offset(1)
        checkInsertOfView(filtered) { write =>
          assertSortsByPAboveOffset(write)
          // The OFFSET skips one of the 20 rows with an even `c`.
          checkAnswer(sql("SELECT count(*), count(DISTINCT c), max(c % 2), " +
            "count_if(p != c % 5) FROM offset_insert"),
            Row(numRows / 2 - 1, numRows / 2 - 1, 0L, 0L))
        }
      }
    }
  }
}

private object OffsetOfSortedInputSuiteBase {
  val holdKey = "OffsetOfSortedInputSuiteBase.hold"
  @volatile var latches = Seq.empty[CountDownLatch]
  // True for every row. The tasks of the job whose `holdKey` is step 1, and the task of partition 0
  // of the job with step 0, open the latch of their step and wait for that of the next one.
  val hold = udf { () =>
    val task = TaskContext.get()
    Option(task.getLocalProperty(holdKey)).map(_.toInt).filter(_ > 0 || task.partitionId() == 0)
      .foreach { step =>
        latches(step).countDown()
        assert(latches(step + 1).await(60, TimeUnit.SECONDS), s"Step ${step + 1} did not come")
      }
    true
  }.asNondeterministic()
}

class OffsetOfSortedInputSuite extends OffsetOfSortedInputSuiteBase with SharedSparkSession

/** The same tests with a shuffle reader that fetches the map outputs in reverse map order. */
class OffsetOfSortedInputReversedShuffleReadSuite
  extends OffsetOfSortedInputSuiteBase with SharedSparkSession {
  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SHUFFLE_MANAGER.key, classOf[ReverseMapOrderShuffleManager].getName)
}

/** The same tests with two executors, whose blocks the shuffle reader fetches out of order. */
@ExtendedSQLTest
class OffsetOfSortedInputLocalClusterSuite extends OffsetOfSortedInputSuiteBase {
  protected var spark: SparkSession = null

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark = SparkSession.builder().master("local-cluster[2,1,1024]").appName("testing")
      .getOrCreate()
  }

  override def afterAll(): Unit = {
    try {
      spark.stop()
      spark = null
    } finally super.afterAll()
  }
}
