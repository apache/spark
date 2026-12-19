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

import scala.collection.mutable
import scala.jdk.CollectionConverters._

import org.scalatest.Assertions

import org.apache.spark.{ShuffleDependency, SparkEnv, TaskContext}
import org.apache.spark.rdd.RDD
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
import org.apache.spark.sql.execution.metric.{SQLShuffleReadMetricsReporter,
  SQLShuffleWriteMetricsReporter}
import org.apache.spark.sql.functions.{array, broadcast, col, explode, rand}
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

  /** Returns the `ShuffledRowRDD` that gathers the child partitions for `CollectLimitExec`. */
  private def gatherRDD(collectLimitRDD: RDD[InternalRow]): ShuffledRowRDD = {
    collectLimitRDD.dependencies.map(_.rdd) match {
      case Seq(shuffled: ShuffledRowRDD) => shuffled
      case other => fail(s"Expected a ShuffledRowRDD, found: $other")
    }
  }

  /** Runs `f` with the ordered gather enabled, and with `confs`. */
  private def withOrderedGather(confs: (String, String)*)(f: => Unit): Unit = {
    val orderedGatherConf = SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> "true"
    withSQLConf(orderedGatherConf +: confs: _*)(f)
  }

  /**
   * Runs `f` with `confs` set in the conf of the `SparkEnv`, which the shuffle writers read when
   * they are created.
   */
  private def withSparkEnvConf(confs: (String, String)*)(f: => Unit): Unit = {
    val conf = SparkEnv.get.conf
    val originals = confs.map { case (key, _) => key -> conf.getOption(key) }
    confs.foreach { case (key, value) => conf.set(key, value) }
    try f finally {
      originals.foreach {
        case (key, Some(value)) => conf.set(key, value)
        case (key, None) => conf.remove(key)
      }
    }
  }

  /** Returns the `CollectLimitExec` that `df` is planned with. Requires AQE to be disabled. */
  private def plannedCollectLimit(df: Dataset[_]): CollectLimitExec = {
    df.queryExecution.executedPlan match {
      case collectLimit: CollectLimitExec => collectLimit
      case other => fail(s"Expected a CollectLimitExec, found:\n$other")
    }
  }

  /**
   * Checks that `CollectLimitExec` reads `child`, the plan of `query`, with the ordered gather and
   * returns the ids of `expected` that `limit` and `offset` select.
   */
  private def checkOrderedGather(
      query: String, child: SparkPlan, limit: Int, offset: Int, expected: Seq[Long]): Unit = {
    val rdd = CollectLimitExec(limit, child, offset).execute()
    assert(gatherRDD(rdd).isOrderedGather)
    val expectedIds = if (limit < 0) expected.drop(offset) else expected.slice(offset, limit)
    assert(rdd.map(_.getLong(0)).collect().toSeq === expectedIds,
      s"query: $query, limit: $limit, offset: $offset")
  }

  for (aqe <- Seq(false, true); bypassMergeThreshold <- Seq(0, 200)) {
    test("SPARK-61296: ordered gather returns the child partitions in partition order " +
      s"(AQE = $aqe, bypassMergeThreshold = $bypassMergeThreshold)") {
      val ids = (0L until 80L).filter(_ % 7 != 0)
      val queries = Seq(
        "SELECT id FROM range(0, 80, 1, 8) WHERE id % 7 != 0 ORDER BY id DESC" -> ids.reverse,
        // Without ORDER BY, the partition order is the order of `range`.
        "SELECT id FROM range(0, 80, 1, 8) WHERE id % 7 != 0" -> ids)
      val limitsAndOffsets = Seq((11, 0), (31, 19), (100, 60), (-1, 19), (-1, 100))
      // With a bypassMergeThreshold of 0, the serialized shuffle writer (UnsafeShuffleWriter)
      // writes the map outputs and spills every 7 rows, to check that it keeps the order within
      // map outputs. With 200, the bypass writer, which never spills, writes them instead.
      withSparkEnvConf(
        "spark.shuffle.sort.bypassMergeThreshold" -> bypassMergeThreshold.toString,
        "spark.shuffle.spill.numElementsForceSpillThreshold" -> "7") {
        withOrderedGather(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
          SQLConf.SHUFFLE_PARTITIONS.key -> "8",
          SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false") {
          for {
            (query, expected) <- queries
            child = spark.sql(query).queryExecution.executedPlan
            (limit, offset) <- limitsAndOffsets
          } checkOrderedGather(query, child, limit, offset, expected)
        }
      }
    }
  }

  test("ordered gather applies at any LIMIT when the child may be ordered") {
    val child = spark.range(0, 80, 1, 8).queryExecution.executedPlan
    // (enabled, childMayBeOrdered, limit). The top-K threshold does not matter.
    for {
      enabled <- Seq(true, false)
      childMayBeOrdered <- Seq(true, false)
      limit <- Seq(20, 60, -1)
    } {
      withSQLConf(
        SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> enabled.toString,
        SQLConf.TOP_K_SORT_FALLBACK_THRESHOLD.key -> "50") {
        val collectLimit = CollectLimitExec(limit, child, offset = 10, childMayBeOrdered)
        val gather = gatherRDD(collectLimit.execute())
        val ordered = enabled && childMayBeOrdered
        val clue = s"enabled: $enabled, childMayBeOrdered: $childMayBeOrdered, limit: $limit"
        assert(gather.isOrderedGather === ordered, clue)
      }
    }
  }

  test("childMayBeOrdered is not shown in the explain output") {
    val child = spark.range(0, 80, 1, 8).queryExecution.executedPlan
    assert(CollectLimitExec(20, child, 5, childMayBeOrdered = false).simpleString(100) ===
      CollectLimitExec(20, child, 5, childMayBeOrdered = true).simpleString(100))
  }

  for (aqe <- Seq(false, true)) {
    test("CollectLimitExec knows when the rows of its child come in no particular order " +
      s"(AQE = $aqe)") {
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
        withTempPath { path =>
          spark.range(0, 80, 1, 8).write.parquet(path.getCanonicalPath)
          val table = spark.read.parquet(path.getCanonicalPath)
          val sorted = table.orderBy(col("id").desc)
          val cached = sorted.select((col("id") + 1).as("id")).cache()
          try {
            for ((name, df, mayBeOrdered) <- Seq(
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
                ("sorted table", sorted.offset(5), true),
                ("sorted table with explode",
                  sorted.select(explode(array(col("id"), col("id")))).limit(20), true),
                ("sorted table with a non-deterministic filter",
                  sorted.filter(rand() * col("id") >= 0).limit(20), true),
                // Any child of a union or a join can order the rows. A sort below a join is
                // removed by `EliminateSorts`, but range partitioning is kept.
                ("union with a sorted table", table.union(sorted).offset(5), true),
                ("join with a range partitioned table",
                  table.repartitionByRange(8, col("id")).join(broadcast(table), "id").offset(5),
                  true),
                ("range partitioned table", table.repartitionByRange(8, col("id")).offset(5),
                  true),
                ("cached sorted table", cached.offset(5), true),
                ("range", spark.range(0, 80, 1, 8).offset(5), true))) {
              // With AQE, the final plan is planned again with the completed query stages.
              df.collect()
              assert(executedCollectLimit(df).childMayBeOrdered === mayBeOrdered, name)
            }
          } finally {
            cached.unpersist()
          }
        }
      }
    }
  }

  test("CollectLimitExec assumes an ordered child when the ordered gather is disabled") {
    withTempPath { path =>
      spark.range(0, 80, 1, 8).write.parquet(path.getCanonicalPath)
      for (enabled <- Seq(true, false)) {
        withSQLConf(SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> enabled.toString) {
          // A new DataFrame per setting, since the plan is built once per DataFrame.
          val df = spark.read.parquet(path.getCanonicalPath).limit(20)
          df.collect()
          // The planner walks the unordered scan only with the gather enabled.
          assert(executedCollectLimit(df).childMayBeOrdered === !enabled, s"enabled: $enabled")
        }
      }
    }
  }

  for (aqe <- Seq(false, true)) {
    test(s"CollectLimitExec keeps the order that a DSv2 scan reports (AQE = $aqe)") {
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
        "spark.sql.catalog.testcat" -> classOf[InMemoryTableCatalog].getName) {
        val catalog = spark.sessionState.catalogManager.catalog("testcat")
          .asInstanceOf[InMemoryTableCatalog]
        try {
          val byId = Expressions.sort(Expressions.column("id"), SortDirection.ASCENDING)
          for ((name, ordering, mayBeOrdered) <- Seq(
              ("ordered", Array(byId), true),
              ("unordered", Array.empty[SortOrder], false))) {
            catalog.createTable(Identifier.of(Array("ns"), name),
              Array(Column.create("id", LongType)), Array.empty[Transform],
              Collections.emptyMap[String, String](), Distributions.unspecified(), ordering,
              None, None, numRowsPerSplit = 10)
            spark.range(0, 80, 1, 8).writeTo(s"testcat.ns.$name").append()
            val df = spark.table(s"testcat.ns.$name").offset(5)
            // With AQE, the final plan is planned again with the completed query stages.
            df.collect()
            assert(executedCollectLimit(df).childMayBeOrdered === mayBeOrdered, name)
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
        val collectLimit = plannedCollectLimit(df)
        assert(collectLimit.childMayBeOrdered)
        val rdd = collectLimit.execute()
        assert(gatherRDD(rdd).isOrderedGather)
        assert(rdd.map(_.getLong(0)).collect().toSeq === expected)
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

  /** Returns an ordered gather of `dependency`. */
  private def orderedGatherRDD(dependency: ShuffleDependency[Int, InternalRow, InternalRow]) = {
    val sc = spark.sparkContext
    new ShuffledRowRDD(dependency, SQLShuffleReadMetricsReporter.createShuffleReadMetrics(sc),
      Array(CoalescedPartitionSpec(0, 1)), Some(OrderedGatherOptions(spark.sessionState.conf, 4)))
  }

  test("ordered gather disallows shuffle merging") {
    val dependency = shuffleDependency(SinglePartition)
    // Local mode never allows push-based shuffle merging, so allow it to check that the ordered
    // gather disallows it. The ordered gather never reads merged map outputs.
    dependency.setShuffleMergeAllowed(true)
    assert(orderedGatherRDD(dependency).isOrderedGather)
    assert(!dependency.shuffleMergeAllowed)
  }

  test("ordered gather requires a single-partition shuffle") {
    val e = intercept[IllegalArgumentException] {
      orderedGatherRDD(shuffleDependency(RoundRobinPartitioning(2)))
    }
    assert(e.getMessage.contains("The ordered gather requires a single-partition shuffle"))
  }

  /** Collects the long values of `df` through `toLocalIterator`. */
  private def localIteratorCollect(df: DataFrame): Seq[Long] =
    df.toLocalIterator().asScala.map(_.getLong(0)).toList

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
        assert(arrowCollect(spark.sql(query)) === expected)
      }
    }
  }

  /** Returns the result of `f` and the number of shuffle block fetchers it creates. */
  private def countShuffleBlockFetchers[T](f: => T): (T, Int) = {
    val appender = new LogAppender("shuffle block fetchers")
    val fetcherLogger = "org.apache.spark.storage.ShuffleBlockFetcherIterator"
    var result: Option[T] = None
    withLogAppender(appender, loggerNames = Seq(fetcherLogger)) {
      result = Some(f)
    }
    // Every fetcher logs once which blocks it gets.
    val numFetchers = appender.loggingEvents.count(
      _.getMessage.getFormattedMessage.contains("blocks including"))
    assert(numFetchers > 0, s"No fetcher logs from $fetcherLogger. Was the class renamed or moved?")
    (result.get, numFetchers)
  }

  test("ordered gather reads each map output with its own shuffle reader") {
    // Without a shuffle below the OFFSET, the gather is the only shuffle read. The ordered gather
    // reads each of the 8 map outputs with its own fetcher, and the unordered gather reads them
    // all with one.
    for ((enabled, expectedFetchers) <- Seq((true, 8), (false, 1))) {
      withSQLConf(SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> enabled.toString) {
        val df = spark.sql("SELECT id FROM range(0, 80, 1, 8) OFFSET 19")
        val (values, fetchers) = countShuffleBlockFetchers(localIteratorCollect(df))
        assert(values === (0L until 80L).drop(19))
        assert(fetchers === expectedFetchers, s"ordered gather enabled: $enabled")
      }
    }
  }

  test("OrderedGatherOptions takes the map outputs in flight from the session conf") {
    withSQLConf(SQLConf.COLLECT_LIMIT_ORDERED_GATHER_MAX_MAP_OUTPUTS_IN_FLIGHT.key -> "7") {
      assert(OrderedGatherOptions(spark.sessionState.conf, numMaps = 20) ===
        OrderedGatherOptions(numMaps = 20, maxMapOutputsInFlight = 7))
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

  test("OrderedGatherIterator returns the map outputs in map index order") {
    val numRows = Seq(3, 0, 2, 1)
    // All map outputs fit in flight, so their readers are all opened before the first row.
    val (values, opened) = orderedGather(numRows, Seq(30L, 0L, 20L, 10L),
      maxBytesInFlight = 1000, maxMapOutputsInFlight = 100)
    assert(values === mapOutputValues(numRows))
    assert(opened === Seq((0, 0), (1, 0), (2, 0), (3, 0)))
    assert(orderedGather(Nil, Nil, maxBytesInFlight = 1000, maxMapOutputsInFlight = 100) ===
      ((Nil, Nil)))
  }

  test("OrderedGatherIterator opens at most maxMapOutputsInFlight readers at a time") {
    val numRows = Seq.fill(5)(2)
    val (values, opened) = orderedGather(numRows, Seq.fill(5)(1L),
      maxBytesInFlight = 1000, maxMapOutputsInFlight = 2)
    assert(values === mapOutputValues(numRows))
    // A reader is opened each time the map output being returned has been read to the end.
    assert(opened === Seq((0, 0), (1, 0), (2, 2), (3, 4), (4, 6)))
  }

  test("OrderedGatherIterator opens readers up to maxBytesInFlight, counting the map output " +
    "being returned") {
    val numRows = Seq.fill(4)(1)
    val (values, opened) = orderedGather(numRows, Seq(10L, 10L, 10L, 30L),
      maxBytesInFlight = 25, maxMapOutputsInFlight = 100)
    assert(values === mapOutputValues(numRows))
    // Map output 3 is larger than maxBytesInFlight, so it is read on its own, once the others have
    // been returned.
    assert(opened === Seq((0, 0), (1, 0), (2, 1), (3, 3)))
  }

  test("OrderedGatherIterator opens no readers once its rows are no longer asked for") {
    val numRows = Seq.fill(10)(5)
    val (values, opened) = orderedGather(numRows, Seq.fill(10)(1L),
      maxBytesInFlight = 1000, maxMapOutputsInFlight = 3, take = 7)
    assert(values === mapOutputValues(numRows).take(7))
    // As with a LIMIT, the map outputs after those in flight are never read.
    assert(opened === Seq((0, 0), (1, 0), (2, 0), (3, 5)))
  }
}

private object CollectLimitOrderedGatherSuite {

  /**
   * Returns the `CollectLimitExec` that `df` was executed with. With AQE, this is the one of the
   * final plan, which is planned again with the completed query stages.
   */
  def executedCollectLimit(df: Dataset[_]): CollectLimitExec = {
    val executedPlan = df.queryExecution.executedPlan match {
      // With AQE, the final plan runs as a result query stage.
      case adaptive: AdaptiveSparkPlanExec => adaptive.executedPlan match {
        case stage: QueryStageExec => stage.plan
        case plan => plan
      }
      case plan => plan
    }
    executedPlan match {
      case collectLimit: CollectLimitExec => collectLimit
      case other => Assertions.fail(s"Expected a CollectLimitExec, found:\n$other")
    }
  }

  /** The value of row `i` of a synthetic map output. */
  def mapOutputValue(mapIndex: Int, i: Int): Long = mapIndex * 100L + i

  /** Returns rows that each hold one of `values`. */
  def longRows(values: Iterator[Long]): Iterator[InternalRow] = {
    val toUnsafe = UnsafeProjection.create(Array[DataType](LongType))
    values.map(value => toUnsafe(InternalRow(value)): InternalRow)
  }
}
