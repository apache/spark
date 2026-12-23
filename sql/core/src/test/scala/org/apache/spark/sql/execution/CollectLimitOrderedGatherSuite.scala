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

package org.apache.spark.sql.execution

import java.util.Collections
import java.util.concurrent.atomic.AtomicLong

import scala.collection.mutable
import scala.jdk.CollectionConverters._

import org.scalatest.Assertions

import org.apache.spark.{ShuffleDependency, SparkException, TaskContext}
import org.apache.spark.internal.config
import org.apache.spark.rdd.RDD
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.shuffle.sort.{BypassMergeSortShuffleHandle, SerializedShuffleHandle}
import org.apache.spark.sql.{Dataset, QueryTest}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, UnsafeProjection}
import org.apache.spark.sql.catalyst.plans.physical.{Partitioning, RoundRobinPartitioning,
  SinglePartition}
import org.apache.spark.sql.classic.DataFrame
import org.apache.spark.sql.connector.catalog.{Column, Identifier, InMemoryTableCatalog}
import org.apache.spark.sql.connector.distributions.Distributions
import org.apache.spark.sql.connector.expressions.{Expressions, SortDirection, SortOrder,
  Transform}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, QueryStageExec}
import org.apache.spark.sql.execution.arrow.ArrowConverters
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.execution.metric.{SQLMetrics, SQLShuffleReadMetricsReporter,
  SQLShuffleWriteMetricsReporter}
import org.apache.spark.sql.functions.{array, broadcast, col, count, explode, lit, rand}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{DataType, LongType}

/**
 * Tests the ordered executor-side gather of `CollectLimitExec.doExecute`, which returns the child
 * partitions in partition index order, as `executeCollect` does.
 *
 * In local mode all map outputs are local and arrive in map index order, so reading them in order
 * is covered by `CollectLimitOrderedGatherReversedReadSuite`, whose map outputs arrive in reverse,
 * and by `CollectLimitOrderedGatherClusterSuite`, which reads map outputs from several executors.
 */
class CollectLimitOrderedGatherSuite extends QueryTest with SharedSparkSession {
  import CollectLimitOrderedGatherSuite._

  /** Runs `f` with the ordered gather enabled, and with `confs`. */
  private def withOrderedGather(confs: (String, String)*)(f: => Unit): Unit = {
    val orderedGatherConf = SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> "true"
    withSQLConf(orderedGatherConf +: confs: _*)(f)
  }

  /**
   * Checks that `CollectLimitExec` reads `child`, the plan of `query`, with the ordered gather and
   * returns the ids of `expected` that `limit` and `offset` select. Returns the gather.
   */
  private def checkOrderedGather(
      query: String,
      child: SparkPlan,
      limit: Int,
      offset: Int,
      expected: Seq[Long]): ShuffledRowRDD = {
    val rdd = CollectLimitExec(limit, physicalPlan(child), offset).execute()
    val gather = gatherRDD(rdd)
    assert(isOrderedGather(gather))
    val expectedIds = if (limit < 0) expected.drop(offset) else expected.slice(offset, limit)
    assert(rdd.map(_.getLong(0)).collect().toSeq === expectedIds,
      s"query: $query, limit: $limit, offset: $offset")
    gather
  }

  /** Returns the result of `f` and the bytes that the tasks it runs spill to disk. */
  private def withDiskBytesSpilled[T](f: => T): (T, Long) = {
    val sc = spark.sparkContext
    val spilled = new AtomicLong
    val listener = new SparkListener {
      override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = {
        Option(taskEnd.taskMetrics).foreach(metrics => spilled.addAndGet(metrics.diskBytesSpilled))
      }
    }
    sc.listenerBus.waitUntilEmpty()
    sc.addSparkListener(listener)
    try {
      val result = f
      sc.listenerBus.waitUntilEmpty()
      (result, spilled.get)
    } finally {
      sc.removeSparkListener(listener)
    }
  }

  for (aqe <- Seq(false, true); bypassMergeThreshold <- Seq(0, 200)) {
    test("SPARK-61296: ordered gather returns the child partitions in partition order " +
      s"(AQE = $aqe, bypassMergeThreshold = $bypassMergeThreshold)") {
      val ids = (0L until 80L).filter(_ % 7 != 0)
      val unsortedQuery = "SELECT id FROM range(0, 80, 1, 8) WHERE id % 7 != 0"
      val queries = Seq(
        s"$unsortedQuery ORDER BY id DESC" -> ids.reverse,
        // Without ORDER BY, the partition order is the order of `range`.
        unsortedQuery -> ids)
      val limitsAndOffsets = Seq((11, 0), (31, 19), (100, 60), (-1, 19), (-1, 100))
      // With a bypassMergeThreshold of 0, the serialized shuffle writer (UnsafeShuffleWriter)
      // writes the map outputs and spills every 7 rows, to check that it keeps the order within
      // map outputs. With 200, the bypass writer, which never spills, writes them instead.
      // `SortShuffleManager.registerShuffle` picks the writer, and the writer reads the spill
      // threshold, from the conf of the `SparkEnv`.
      withSparkEnvConfs(
        config.SHUFFLE_SORT_BYPASS_MERGE_THRESHOLD.key -> bypassMergeThreshold.toString,
        config.SHUFFLE_SPILL_NUM_ELEMENTS_FORCE_SPILL_THRESHOLD.key -> "7") {
        withOrderedGather(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
          SQLConf.SHUFFLE_PARTITIONS.key -> "8",
          SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false") {
          for {
            (query, expected) <- queries
            child = spark.sql(query).queryExecution.executedPlan
            (limit, offset) <- limitsAndOffsets
          } {
            val handle = checkOrderedGather(query, child, limit, offset, expected)
              .dependency.shuffleHandle
            if (bypassMergeThreshold == 0) {
              assert(handle.isInstanceOf[SerializedShuffleHandle[_, _]], handle)
            } else {
              assert(handle.isInstanceOf[BypassMergeSortShuffleHandle[_, _]], handle)
            }
          }
          if (bypassMergeThreshold == 0) {
            // The gather is the only shuffle of the unsorted query, so its writer spilled.
            val child = spark.sql(unsortedQuery).queryExecution.executedPlan
            val (_, spilled) = withDiskBytesSpilled {
              checkOrderedGather(unsortedQuery, child, -1, 19, ids)
            }
            assert(spilled > 0)
          }
        }
      }
    }
  }

  test("SPARK-61296: ordered gather requires an enabled flag and sorted input") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "8") {
      val sorted = physicalPlan(
        spark.range(0, 80, 1, 8).orderBy(col("id").desc).queryExecution.executedPlan)
      val unordered = physicalPlan(
        spark.range(0, 80, 1, 8).repartition(8).queryExecution.executedPlan)
      for (enabled <- Seq(true, false); (child, sortedInput) <- Seq(sorted -> true,
          unordered -> false)) {
        withSQLConf(SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> enabled.toString) {
          val collectLimit = CollectLimitExec(20, child, offset = 10)
          val ordered = enabled && sortedInput
          val clue = s"enabled: $enabled, sorted input: $sortedInput"
          assert(isOrderedGather(gatherRDD(collectLimit.execute())) === ordered, clue)
          assert(collectLimit.metrics.contains("numMapOutputsFetchedInOrder") === ordered, clue)
        }
      }
    }
  }

  for (aqe <- Seq(false, true)) {
    test("SPARK-61296: CollectLimitExec knows when the rows of its child come in no particular " +
      s"order (AQE = $aqe)") {
      withOrderedGather(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "8") {
        withTempPath { path =>
          import testImplicits._
          spark.range(0, 80, 1, 8).write.parquet(path.getCanonicalPath)
          val table = spark.read.parquet(path.getCanonicalPath)
          val sorted = table.orderBy(col("id").desc)
          val cachedTable = table.select((col("id") * 2).as("id")).cache()
          try {
            for ((name, df, ordered) <- Seq(
                ("filtered table", table.filter(col("id") % 7 =!= 0).offset(5), false),
                // Each of the LIMIT and OFFSET combinations that `SpecialLimits` plans.
                ("table with a limit", table.limit(20), false),
                ("table with an offset and a limit", table.offset(5).limit(20), false),
                ("table with a limit and an offset", table.limit(20).offset(5), false),
                ("aggregated table", table.groupBy((col("id") % 3).as("k")).count().offset(1),
                  false),
                ("table with explode", table.select(explode(array(col("id"), col("id")))).offset(5),
                  false),
                ("union of tables", table.union(table).offset(5), false),
                ("join of tables", table.join(table.select(col("id")), "id").offset(5), false),
                // Nodes that work within each partition.
                ("table sorted within partitions", table.sortWithinPartitions("id").offset(5),
                  false),
                ("typed map over a table", table.as[Long].map(_ + 1).toDF().offset(5), false),
                ("typed map over a sort", sorted.as[Long].map(_ + 1).toDF().offset(5), false),
                ("mapPartitions over a sort",
                  sorted.as[Long].mapPartitions(it => it).toDF().offset(5), false),
                ("sample over a sort", sorted.sample(false, 0.8, 42L).offset(5), false),
                // CollectMetricsExec reports its child's range partitioning and ordering.
                ("observe over a sort", sorted.observe("rows", count(lit(1))).offset(5), true),
                ("range grouped by hash",
                  spark.range(0, 80, 1, 8).groupBy((col("id") % 3).as("k")).count().offset(1),
                  false),
                ("range repartitioned by hash",
                  spark.range(0, 80, 1, 8).repartition(8, col("id")).offset(5), false),
                ("cached table", cachedTable.offset(5), false),
                // A union or join does not preserve an input's global order.
                ("union with a sorted table", table.union(sorted).offset(5), false),
                ("join with a range partitioned table",
                  table.repartitionByRange(8, col("id")).join(broadcast(table), "id").offset(5),
                  false),
                ("range partitioned table", table.repartitionByRange(8, col("id")).offset(5),
                  false))) {
              // With AQE, the final plan is planned again with the completed query stages.
              df.collect()
              assert(isOrderedGather(gatherRDD(executedCollectLimit(df).execute())) === ordered,
                name)
            }
          } finally {
            cachedTable.unpersist()
          }
        }
      }
    }
  }

  test("SPARK-61296: unordered scans use the arrival-order gather with either flag value") {
    withTempPath { path =>
      spark.range(0, 80, 1, 8).write.parquet(path.getCanonicalPath)
      for (enabled <- Seq(true, false)) {
        withSQLConf(SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> enabled.toString) {
          val df = spark.read.parquet(path.getCanonicalPath).limit(20)
          val rdd = df.queryExecution.executedPlan.execute()
          assert(!isOrderedGather(gatherRDD(rdd)), s"enabled: $enabled")
        }
      }
    }
  }

  for (aqe <- Seq(false, true)) {
    test(s"SPARK-61296: a DSv2 scan's reported ordering does not imply a global order " +
      s"(AQE = $aqe)") {
      withOrderedGather(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
        "spark.sql.catalog.testcat" -> classOf[InMemoryTableCatalog].getName) {
        val catalog = spark.sessionState.catalogManager.catalog("testcat")
          .asInstanceOf[InMemoryTableCatalog]
        try {
          val byId = Expressions.sort(Expressions.column("id"), SortDirection.ASCENDING)
          for ((name, ordering, ordered) <- Seq(
              ("ordered", Array(byId), false),
              ("unordered", Array.empty[SortOrder], false))) {
            catalog.createTable(Identifier.of(Array("ns"), name),
              Array(Column.create("id", LongType)), Array.empty[Transform],
              Collections.emptyMap[String, String](), Distributions.unspecified(), ordering,
              None, None, numRowsPerSplit = 10)
            spark.range(0, 80, 1, 8).writeTo(s"testcat.ns.$name").append()
            val df = spark.table(s"testcat.ns.$name").offset(5)
            // With AQE, the final plan is planned again with the completed query stages.
            df.collect()
            assert(isOrderedGather(gatherRDD(executedCollectLimit(df).execute())) === ordered, name)
          }
        } finally {
          spark.sessionState.catalogManager.reset()
        }
      }
    }
  }

  test("SPARK-61296: ordered gather keeps the order of a sorted child that is not planned " +
    "as a top-K sort") {
    withOrderedGather(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "8") {
      // Only a LIMIT, or a LIMIT with an OFFSET, over a sort or a projection of a sort is
      // planned as a top-K sort. An OFFSET without a LIMIT never is. A deterministic filter would
      // be pushed below the sort, so this one is not, and keeps every row without `OptimizeRand`
      // removing it.
      val sorted = spark.range(0, 80, 1, 8).orderBy(col("id").desc)
      val ids = (0L until 80L).reverse
      for ((df, expected) <- Seq(
          sorted.select(explode(array(col("id"), col("id")))).offset(5).limit(10) ->
            ids.flatMap(id => Seq(id, id)).slice(5, 15),
          sorted.filter(rand() * col("id") >= 0).offset(5).limit(10) -> ids.slice(5, 15),
          sorted.offset(70) -> ids.drop(70))) {
        val collectLimit = executedCollectLimit(df)
        val rdd = collectLimit.execute()
        assert(isOrderedGather(gatherRDD(rdd)))
        assert(rdd.map(_.getLong(0)).collect().toSeq === expected)
      }
    }
  }

  for (aqe <- Seq(false, true)) {
    test(s"SPARK-61296: ordered gather reads supported sorted inputs (AQE = $aqe)") {
      withOrderedGather(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "8") {
        val sorted = spark.range(0, 80, 1, 8).toDF().orderBy(col("id").desc)
        val filteredProjected = sorted.filter(rand(0L) * col("id") >= 0)
          .select((col("id") + 1).as("id"))
        val rangeSorted = spark.range(0, 80, 1, 8).toDF()
          .repartitionByRange(8, col("id")).sortWithinPartitions("id")
        def check(df: DataFrame, expected: Seq[Long]): Unit = {
          val rdd = df.queryExecution.executedPlan.execute()
          assert(rdd.map(_.getLong(0)).collect().toSeq === expected)
          assert(isOrderedGather(gatherRDD(rdd)))
        }
        check(sorted.offset(19), (0L until 80L).reverse.drop(19))
        check(filteredProjected.offset(19), (1L to 80L).reverse.drop(19))
        check(rangeSorted.offset(19), (0L until 80L).drop(19))
        val cached = sorted.cache()
        try {
          cached.count()
          check(cached.offset(19), (0L until 80L).reverse.drop(19))
        } finally {
          cached.unpersist()
        }
      }
    }
  }

  for (aqe <- Seq(false, true)) {
    test(s"SPARK-61296: root ordered gather uses its own configuration (AQE = $aqe)") {
      withOrderedGather(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "8",
        SQLConf.ORDERING_AWARE_LIMIT_OFFSET.key -> "false",
        SQLConf.LEGACY_ORDERING_AWARE_LIMIT_OFFSET_IGNORE_SORTED_INPUT.key -> "true") {
        val df = spark.range(0, 80, 1, 8).toDF()
          .repartitionByRange(8, col("id")).sortWithinPartitions("id").offset(19)
        val rdd = df.queryExecution.executedPlan.execute()
        assert(rdd.map(_.getLong(0)).collect().toSeq === (19L until 80L))
        assert(isOrderedGather(gatherRDD(rdd)))
      }
    }
  }

  for (aqe <- Seq(false, true); ignoreGenerate <- Seq(false, true)) {
    test(s"SPARK-61296: root ordered gather ignores the generator legacy flag " +
      s"(AQE = $aqe, ignore = $ignoreGenerate)") {
      withOrderedGather(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "8",
        SQLConf.LEGACY_ORDERING_AWARE_LIMIT_OFFSET_IGNORE_GENERATE.key ->
          ignoreGenerate.toString) {
        val df = spark.range(0, 80, 1, 8).toDF().orderBy(col("id").desc)
          .select(explode(array(col("id"), col("id")))).offset(5)
        val rdd = df.queryExecution.executedPlan.execute()
        assert(isOrderedGather(gatherRDD(rdd)))
        val expected = (0L until 80L).reverse.flatMap(id => Seq(id, id)).drop(5)
        assert(rdd.map(_.getLong(0)).collect().toSeq === expected)
        assert(df.collect().map(_.getLong(0)).toSeq === expected)
      }
    }
  }

  for (aqe <- Seq(false, true)) {
    test(s"SPARK-61296: ordered gather skips empty map outputs (AQE = $aqe)") {
      withOrderedGather(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "8") {
        // The filter empties the first 4 of the 8 map outputs.
        val df = spark.range(0, 80, 1, 8).toDF().filter(col("id") >= 40).offset(5)
        val rdd = df.queryExecution.executedPlan.execute()
        assert(isOrderedGather(gatherRDD(rdd)))
        assert(rdd.map(_.getLong(0)).collect().toSeq === (45L until 80L))
        val metric = executedCollectLimit(df).metrics("numMapOutputsFetchedInOrder")
        assert(metric.value === 4L)
      }
    }
  }

  /** Returns a shuffle dependency of 4 empty partitions of a single column. */
  private def shuffleDependency(partitioning: Partitioning) = {
    val sc = spark.sparkContext
    ShuffleExchangeExec.prepareShuffleDependency(
      sc.parallelize(Seq.empty[InternalRow], 4),
      Seq(AttributeReference("id", LongType)()),
      partitioning,
      new UnsafeRowSerializer(1),
      SQLShuffleWriteMetricsReporter.createShuffleWriteMetrics(sc))
  }

  /** Returns a new ordered gather of `dependency`. */
  private def newOrderedGatherRDD(dependency: ShuffleDependency[Int, InternalRow, InternalRow]) = {
    val sc = spark.sparkContext
    ShuffledRowRDD.orderedGather(dependency,
      SQLShuffleReadMetricsReporter.createShuffleReadMetrics(sc) +
        (ShuffledRowRDD.NUM_MAP_OUTPUTS_FETCHED_IN_ORDER ->
          SQLMetrics.createMetric(sc, "number of map outputs fetched in order")), 100)
  }

  test("SPARK-61296: ordered gather keeps single-reducer metadata without an order metric") {
    val sc = spark.sparkContext
    val child = spark.range(0, 8, 1, 4).queryExecution.executedPlan
    val dependency = ShuffleExchangeExec.prepareShuffleDependency(
      child.execute(),
      child.output,
      SinglePartition,
      new UnsafeRowSerializer(1),
      SQLShuffleWriteMetricsReporter.createShuffleWriteMetrics(sc))
    val readMetrics = SQLShuffleReadMetricsReporter.createShuffleReadMetrics(sc)
    val ordered = ShuffledRowRDD.orderedGather(dependency, readMetrics, 100)
    val coalesced = new ShuffledRowRDD(dependency, readMetrics, Array(CoalescedPartitionSpec(0, 1)))
    assert(ordered.partitioner === coalesced.partitioner)
    assert(ordered.reducePartitionIndex(0) === coalesced.reducePartitionIndex(0))
    assert(ordered.reducePartitionIndex(-1).isEmpty)
    assert(ordered.reducePartitionIndex(1).isEmpty)
    assert(ordered.map(_.getLong(0)).collect().toSeq === (0L until 8L))
    assert(ordered.preferredLocations(ordered.partitions.head) ===
      coalesced.preferredLocations(coalesced.partitions.head))
  }

  test("SPARK-61296: ordered gather disallows shuffle merging") {
    val dependency = shuffleDependency(SinglePartition)
    // Local mode never allows push-based shuffle merging, so allow it to check that the ordered
    // gather disallows it. The ordered gather never reads merged map outputs.
    dependency.setShuffleMergeAllowed(true)
    newOrderedGatherRDD(dependency)
    assert(!dependency.shuffleMergeAllowed)
  }

  test("SPARK-61296: ordered gather requires a single-partition shuffle") {
    val e = intercept[IllegalArgumentException] {
      newOrderedGatherRDD(shuffleDependency(RoundRobinPartitioning(2)))
    }
    assert(e.getMessage.contains("The ordered gather requires a single-partition shuffle"))
  }

  /** Collects the long values of `df` through the Arrow batches of `toArrowBatchRdd`. */
  private def arrowCollect(df: DataFrame): Seq[Long] = {
    val batches = df.toArrowBatchRdd.collect()
    ArrowConverters.fromBatchIterator(
      batches.iterator,
      df.schema,
      spark.sessionState.conf.sessionLocalTimeZone,
      errorOnDuplicatedFieldNames = true,
      largeVarTypes = false,
      TaskContext.empty()).map(_.getLong(0)).toList
  }

  // Runs both the ordered and the unordered gather. In local mode, the unordered gather returns the
  // map outputs in order too.
  for (enabled <- Seq(true, false)) {
    test("SPARK-61296: ordered gather on the toLocalIterator and Arrow collect paths " +
      s"(enabled = $enabled)") {
      withSQLConf(
        SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> enabled.toString,
        SQLConf.SHUFFLE_PARTITIONS.key -> "8",
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false") {
        val query = "SELECT id FROM range(0, 80, 1, 8) ORDER BY id DESC OFFSET 19"
        val expected = (0L until 80L).reverse.drop(19)
        assert(localIteratorCollect(spark.sql(query)) === expected)
        val df = spark.sql(query)
        assert(arrowCollect(df) === expected)
        assert(executedCollectLimit(df).metrics.contains("numMapOutputsFetchedInOrder") === enabled)
      }
    }
  }

  for (enabled <- Seq(true, false)) {
    test(s"SPARK-61296: gather reports SQL shuffle read metrics (ordered = $enabled)") {
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "8",
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
        SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> enabled.toString,
        SQLConf.COLLECT_LIMIT_ORDERED_GATHER_MAX_MAP_OUTPUTS_IN_FLIGHT.key -> "100") {
        val df = spark.sql("SELECT id FROM range(0, 80, 1, 8) ORDER BY id OFFSET 19")
        val collectLimit = executedCollectLimit(df)
        assert(isOrderedGather(gatherRDD(collectLimit.execute())) === enabled)
        assert(localIteratorCollect(df) === (19L until 80L))
        spark.sparkContext.listenerBus.waitUntilEmpty()
        assert(collectLimit.metrics(SQLShuffleReadMetricsReporter.RECORDS_READ).value === 80L)
        val localBlocksFetched =
          collectLimit.metrics(SQLShuffleReadMetricsReporter.LOCAL_BLOCKS_FETCHED)
        assert(localBlocksFetched.value === 8L)
      }
    }
  }

  /**
   * Runs an [[OrderedGatherIterator]] over map outputs where map output `m` has `numRows(m)` rows
   * and `mapSizes(m)` bytes, and returns at most `take` of its rows.
   *
   * @return the values of the rows returned, and the map indexes of the readers opened, each with
   *         the number of rows returned before it was opened.
   */
  private def orderedGather(
      numRows: Seq[Int],
      mapSizes: Seq[Long],
      maxBytesInFlight: Long,
      maxMapOutputsInFlight: Int,
      take: Int = Int.MaxValue): (Seq[Long], Seq[(Int, Int)]) = {
    val opened = mutable.ArrayBuffer.empty[(Int, Int)]
    var numReturned = 0
    val gathered = new OrderedGatherIterator(mapSizes.toArray, maxBytesInFlight,
      maxMapOutputsInFlight, mapIndex => {
        opened += ((mapIndex, numReturned))
        longRows((0 until numRows(mapIndex)).iterator.map(mapOutputValue(mapIndex, _)))
      })
    val values = gathered.take(take).map { row =>
      numReturned += 1
      row.getLong(0)
    }.toList
    (values, opened.toList)
  }

  /** Returns the values of map outputs with `numRows` rows, in map index order. */
  private def mapOutputValues(numRows: Seq[Int]): Seq[Long] = {
    numRows.zipWithIndex.flatMap { case (n, mapIndex) =>
      (0 until n).map(mapOutputValue(mapIndex, _))
    }
  }

  test("SPARK-61296: OrderedGatherIterator returns the map outputs in map index order, " +
    "without reading the empty ones") {
    val numRows = Seq(3, 0, 2, 1, 0)
    // All map outputs fit in flight, so their readers are all opened before the first row.
    val (values, opened) = orderedGather(numRows, Seq(30L, 0L, 20L, 10L, 0L),
      maxBytesInFlight = 1000, maxMapOutputsInFlight = 100)
    assert(values === mapOutputValues(numRows))
    assert(opened === Seq((0, 0), (2, 0), (3, 0)))
    assert(orderedGather(Nil, Nil, maxBytesInFlight = 1000, maxMapOutputsInFlight = 100) ===
      ((Nil, Nil)))
    assert(orderedGather(Seq(0, 0), Seq(0L, 0L), maxBytesInFlight = 1000,
      maxMapOutputsInFlight = 100) === ((Nil, Nil)))
  }

  test("SPARK-61296: OrderedGatherIterator opens at most maxMapOutputsInFlight readers at a " +
    "time") {
    val numRows = Seq.fill(5)(2)
    val (values, opened) = orderedGather(numRows, Seq.fill(5)(1L),
      maxBytesInFlight = 1000, maxMapOutputsInFlight = 2)
    assert(values === mapOutputValues(numRows))
    // A reader is opened each time the map output being returned has been read to the end.
    assert(opened === Seq((0, 0), (1, 0), (2, 2), (3, 4), (4, 6)))
  }

  test("SPARK-61296: OrderedGatherIterator opens readers up to maxBytesInFlight ahead of the " +
    "map output being returned") {
    val numRows = Seq.fill(5)(1)
    val (values, opened) = orderedGather(numRows, Seq(30L, 30L, 10L, 10L, 30L),
      maxBytesInFlight = 48, maxMapOutputsInFlight = 100)
    assert(values === mapOutputValues(numRows))
    // Map output 0 is being returned, so only maps 1 and 2 count: 40 bytes. Each time a map output
    // has been returned, the next one no longer counts, which makes room for one more.
    assert(opened === Seq((0, 0), (1, 0), (2, 0), (3, 1), (4, 2)))
  }

  test("SPARK-61296: OrderedGatherIterator opens one reader ahead even if it alone is larger " +
    "than maxBytesInFlight") {
    val numRows = Seq.fill(3)(1)
    val (values, opened) = orderedGather(numRows, Seq(100L, 100L, 100L),
      maxBytesInFlight = 48, maxMapOutputsInFlight = 100)
    assert(values === mapOutputValues(numRows))
    // Each map output is fetched while the one before it is returned.
    assert(opened === Seq((0, 0), (1, 0), (2, 1)))
  }

  /** Returns an iterator over `n` rows, and the counter of its `hasNext` calls. */
  private def countingReader(mapIndex: Int, n: Int): (Iterator[InternalRow], AtomicLong) = {
    val calls = new AtomicLong
    val rows = longRows((0 until n).iterator.map(mapOutputValue(mapIndex, _)))
    val reader = new Iterator[InternalRow] {
      override def hasNext: Boolean = {
        calls.incrementAndGet()
        rows.hasNext
      }
      override def next(): InternalRow = rows.next()
    }
    (reader, calls)
  }

  test("SPARK-61296: OrderedGatherIterator asks each reader hasNext once per row") {
    val numRows = Seq(3, 2, 4)
    val readers = numRows.zipWithIndex.map { case (n, m) => countingReader(m, n) }
    val gathered = new OrderedGatherIterator(Array.fill(3)(10L), 1000L, 100,
      mapIndex => readers(mapIndex)._1)
    val values = mutable.ArrayBuffer.empty[Long]
    while (gathered.hasNext) {
      // A repeated hasNext does not ask the reader again.
      assert(gathered.hasNext)
      values += gathered.next().getLong(0)
    }
    assert(values.toSeq === mapOutputValues(numRows))
    // One call per row, and one when the reader is exhausted.
    assert(readers.map(_._2.get) === numRows.map(_ + 1L))
  }

  test("SPARK-61296: OrderedGatherIterator returns the rows when only next is called") {
    val numRows = Seq(3, 2, 4)
    val gathered = new OrderedGatherIterator(Array.fill(3)(10L), 1000L, 100,
      mapIndex => longRows((0 until numRows(mapIndex)).iterator.map(mapOutputValue(mapIndex, _))))
    val values = Seq.fill(numRows.sum)(gathered.next().getLong(0))
    assert(values === mapOutputValues(numRows))
    val e = intercept[SparkException](gathered.next())
    assert(e.getCondition === "_LEGACY_ERROR_TEMP_2059")
  }

  test("SPARK-61296: OrderedGatherIterator opens no readers once its rows are no longer asked " +
    "for") {
    val numRows = Seq.fill(10)(5)
    val (values, opened) = orderedGather(numRows, Seq.fill(10)(1L),
      maxBytesInFlight = 1000, maxMapOutputsInFlight = 3, take = 7)
    assert(values === mapOutputValues(numRows).take(7))
    // As with a LIMIT, the map outputs after those in flight are never read.
    assert(opened === Seq((0, 0), (1, 0), (2, 0), (3, 5)))
  }
}

private[execution] object CollectLimitOrderedGatherSuite {

  /** Returns the current physical plan inside an adaptive wrapper, if any. */
  def physicalPlan(plan: SparkPlan): SparkPlan = plan match {
    case adaptive: AdaptiveSparkPlanExec => adaptive.executedPlan
    case other => other
  }

  /**
   * Returns the `CollectLimitExec` that `df` was executed with, or is planned with if it has not
   * run yet. With AQE, this is the one of the final plan, which is planned again with the
   * completed query stages.
   */
  def executedCollectLimit(df: Dataset[_]): CollectLimitExec = {
    val executedPlan = physicalPlan(df.queryExecution.executedPlan) match {
      // With AQE, the final plan runs as a result query stage.
      case stage: QueryStageExec => stage.plan
      case plan => plan
    }
    executedPlan match {
      case collectLimit: CollectLimitExec => collectLimit
      case other => Assertions.fail(s"Expected a CollectLimitExec, found:\n$other")
    }
  }

  /** Returns the `ShuffledRowRDD` that `rdd`, the RDD of a `CollectLimitExec`, gathers with. */
  def gatherRDD(rdd: RDD[_]): ShuffledRowRDD = {
    def find(rdd: RDD[_]): Option[ShuffledRowRDD] = rdd match {
      case shuffled: ShuffledRowRDD => Some(shuffled)
      case _ => rdd.dependencies.iterator.flatMap(dependency => find(dependency.rdd)).nextOption()
    }
    find(rdd).getOrElse(Assertions.fail(s"No gather in:\n${rdd.toDebugString}"))
  }

  /** Whether `gather` returns the map outputs in map index order. */
  def isOrderedGather(gather: ShuffledRowRDD): Boolean =
    gather.partitions.head.asInstanceOf[ShuffledRowRDDPartition].spec
      .isInstanceOf[OrderedMapOutputsPartitionSpec]

  /** Collects the long values of `df` through `CollectLimitExec.doExecute`. */
  def collectViaExecute(df: DataFrame): Seq[Long] =
    df.queryExecution.executedPlan.execute().map(_.getLong(0)).collect().toSeq

  /** Collects the long values of `df` through `toLocalIterator`. */
  def localIteratorCollect(df: DataFrame): Seq[Long] =
    df.toLocalIterator().asScala.map(_.getLong(0)).toList

  /** The value of row `i` of a synthetic map output. */
  def mapOutputValue(mapIndex: Int, i: Int): Long = mapIndex * 100L + i

  /** Returns rows that each hold one of `values`. */
  def longRows(values: Iterator[Long]): Iterator[InternalRow] = {
    val toUnsafe = UnsafeProjection.create(Array[DataType](LongType))
    values.map(value => toUnsafe(InternalRow(value)): InternalRow)
  }
}
