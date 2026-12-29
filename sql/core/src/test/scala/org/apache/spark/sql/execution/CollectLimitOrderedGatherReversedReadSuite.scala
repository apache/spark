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

import java.util.concurrent.atomic.AtomicInteger

import org.apache.spark.{SparkConf, SparkEnv, SparkException, TaskContext}
import org.apache.spark.api.python.PythonEvalType
import org.apache.spark.internal.config.{REDUCER_MAX_REQS_IN_FLIGHT, REDUCER_MAX_SIZE_IN_FLIGHT,
  SHUFFLE_MANAGER}
import org.apache.spark.shuffle.{BaseShuffleHandle, BlockStoreShuffleReader, ShuffleHandle,
  ShuffleReader, ShuffleReadMetricsReporter}
import org.apache.spark.shuffle.sort.SortShuffleManager
import org.apache.spark.sql.IntegratedUDFTestUtils._
import org.apache.spark.sql.QueryTest
import org.apache.spark.sql.catalyst.expressions.{Descending, SortOrder}
import org.apache.spark.sql.catalyst.plans.physical.{RoundRobinPartitioning, SinglePartition}
import org.apache.spark.sql.classic.DataFrame
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanHelper,
  CoalesceShufflePartitions, OptimizeShuffleWithLocalRead, OptimizeSkewInRebalancePartitions}
import org.apache.spark.sql.execution.exchange.{ORDERED_LIMIT, ShuffleExchangeExec}
import org.apache.spark.sql.execution.python.EvalPythonUDTFExec
import org.apache.spark.sql.functions.{array, col, explode}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.StructType

/**
 * Runs the `CollectLimitExec` gather with a shuffle reader that returns the map outputs in reverse
 * map index order. In local mode, the map outputs otherwise arrive in map index order, so the
 * unordered gather would return the same rows as the ordered one.
 */
class CollectLimitOrderedGatherReversedReadSuite extends QueryTest with SharedSparkSession
    with AdaptiveSparkPlanHelper {
  import CollectLimitOrderedGatherSuite.{collectViaExecute, executedCollectLimit, gatherRDD,
    isOrderedGather, localIteratorCollect, physicalPlan}

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SHUFFLE_MANAGER.key, classOf[ReversedBlockOrderShuffleManager].getName)

  // The ordered gather opens the readers of up to maxMapOutputsInFlight map outputs at a time, and
  // up to spark.reducer.maxSizeInFlight bytes ahead of the one being returned. The map outputs
  // here are small, so 0 MiB opens one map output ahead at a time, and 1 and 3 map outputs in
  // flight make the gather open more readers as it returns the map outputs.
  for (aqe <- Seq(false, true);
       (maxMapOutputsInFlight, maxSizeInFlight) <- Seq((100, "48m"), (1, "48m"), (3, "48m"),
         (100, "0m"))) {
    test("SPARK-61296: ordered gather returns the sorted rows when map outputs arrive in " +
      s"reverse (AQE = $aqe, maxMapOutputsInFlight = $maxMapOutputsInFlight, " +
      s"maxSizeInFlight = $maxSizeInFlight)") {
      // The gather reads spark.reducer.maxSizeInFlight from the conf of the `SparkEnv`.
      withSparkEnvConfs(REDUCER_MAX_SIZE_IN_FLIGHT.key -> maxSizeInFlight) {
        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
          SQLConf.SHUFFLE_PARTITIONS.key -> "8",
          SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
          SQLConf.COLLECT_LIMIT_ORDERED_GATHER_MAX_MAP_OUTPUTS_IN_FLIGHT.key ->
            maxMapOutputsInFlight.toString,
          // So that a LIMIT of a sort is not planned as a top-K sort.
          SQLConf.TOP_K_SORT_FALLBACK_THRESHOLD.key -> "1") {
          val ids = (0L until 80L).reverse
          for ((name, query, expected) <- Seq[(String, DataFrame => DataFrame, Seq[Long])](
              ("OFFSET", _.offset(19), ids.drop(19)),
              ("OFFSET + LIMIT", _.offset(10).limit(30), ids.slice(10, 40)),
              ("LIMIT", _.limit(30), ids.take(30)))) {
            // Plans the query again for each conf, as a plan keeps some of the conf it ran with.
            def sorted: DataFrame = spark.range(0, 80, 1, 8).toDF().orderBy(col("id").desc)
            withSQLConf(SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> "true") {
              assert(collectViaExecute(query(sorted)) === expected, name)
              assert(localIteratorCollect(query(sorted)) === expected, name)
            }
            // The unordered gather returns the map outputs in the order they arrive, here in
            // reverse, so it returns other rows.
            withSQLConf(SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> "false") {
              assert(collectViaExecute(query(sorted)) !== expected, name)
            }
          }
        }
      }
    }
  }

  for (aqe <- Seq(false, true)) {
    test(s"SPARK-63432: tail gather preserves sorted rows with reversed reads (AQE = $aqe)") {
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
        SQLConf.SHUFFLE_PARTITIONS.key -> "8",
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
        SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> "false",
        SQLConf.COLLECT_LIMIT_ORDERED_GATHER_MAX_MAP_OUTPUTS_IN_FLIGHT.key -> "100") {
        val expected = (0L until 80L).reverse.takeRight(15)
        for (enabled <- Seq(true, false)) {
          withSQLConf(SQLConf.COLLECT_TAIL_ORDERED_GATHER_ENABLED.key -> enabled.toString) {
            val sorted = spark.range(0, 80, 1, 8).toDF().orderBy(col("id").desc)
            val tail = CollectTailExec(15, physicalPlan(sorted.queryExecution.executedPlan))
            val rdd = tail.execute()
            val rows = rdd.map(_.getLong(0)).collect().toSeq
            if (enabled) {
              assert(rows === expected)
            } else {
              assert(rows !== expected)
            }
            assert(isOrderedGather(gatherRDD(rdd)) === enabled)
            assert(tail.metrics.contains(ShuffledRowRDD.NUM_MAP_OUTPUTS_FETCHED_IN_ORDER) ===
              enabled)
          }
        }
      }
    }
  }

  test("SPARK-61296: AQE ordered gather preserves a cached global sort with reversed reads") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.SHUFFLE_PARTITIONS.key -> "8",
      SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
      SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> "true",
      SQLConf.COLLECT_LIMIT_ORDERED_GATHER_MAX_MAP_OUTPUTS_IN_FLIGHT.key -> "100") {
      val cached = spark.range(0, 80, 1, 8).toDF().orderBy(col("id").desc).cache()
      try {
        cached.count()
        val expected = (0L until 80L).reverse.drop(19)
        val ordered = cached.offset(19)
        assert(collectViaExecute(ordered) === expected)
        assert(isOrderedGather(gatherRDD(executedCollectLimit(ordered).execute())))
        withSQLConf(SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> "false") {
          assert(collectViaExecute(cached.offset(19)) !== expected)
        }
      } finally {
        cached.unpersist()
      }
    }
  }

  for (maxReqsInFlight <- Seq(0, -1)) {
    test("SPARK-61296: ordered gather accepts nonpositive maxReqsInFlight " +
      s"($maxReqsInFlight)") {
      withSparkEnvConfs(
        REDUCER_MAX_REQS_IN_FLIGHT.key -> maxReqsInFlight.toString,
        REDUCER_MAX_SIZE_IN_FLIGHT.key -> "48m") {
        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.SHUFFLE_PARTITIONS.key -> "8",
          SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
          SQLConf.TOP_K_SORT_FALLBACK_THRESHOLD.key -> "1",
          SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> "true",
          SQLConf.COLLECT_LIMIT_ORDERED_GATHER_MAX_MAP_OUTPUTS_IN_FLIGHT.key -> "3") {
          val df = spark.range(0, 80, 1, 8).toDF().orderBy(col("id").desc).offset(10).limit(30)
          assert(isOrderedGather(gatherRDD(executedCollectLimit(df).execute())))
          assert(collectViaExecute(df) === (0L until 80L).reverse.slice(10, 40))
        }
      }
    }
  }

  for ((name, maxMapOutputs, maxBytes, maxReqs, expectedPeak) <- Seq(
      ("defaults", 100, "48m", Int.MaxValue, 8),
      ("three map outputs", 3, "48m", Int.MaxValue, 3),
      ("one map output", 1, "48m", Int.MaxValue, 1),
      ("zero bytes", 100, "0m", Int.MaxValue, 2),
      ("two requests", 100, "48m", 2, 2),
      ("zero requests", 100, "48m", 0, 1))) {
    test(s"SPARK-61296: ordered gather read-ahead window ($name)") {
      withSparkEnvConfs(
        REDUCER_MAX_REQS_IN_FLIGHT.key -> maxReqs.toString,
        REDUCER_MAX_SIZE_IN_FLIGHT.key -> maxBytes) {
        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.SHUFFLE_PARTITIONS.key -> "8",
          SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
          SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> "true",
          SQLConf.COLLECT_LIMIT_ORDERED_GATHER_MAX_MAP_OUTPUTS_IN_FLIGHT.key ->
            maxMapOutputs.toString) {
          val df = spark.range(0, 80, 1, 8).toDF().orderBy(col("id")).offset(19)
          assert(isOrderedGather(gatherRDD(executedCollectLimit(df).execute())))
          ReversedBlockOrderShuffleManager.resetOpenReaders()
          assert(localIteratorCollect(df) === (19L until 80L))
          assert(ReversedBlockOrderShuffleManager.peakOpenReaders.get === expectedPeak)
        }
      }
    }
  }

  test("SPARK-61296: ordered limit exchange reads map outputs in order") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "8",
      SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> "true") {
      val child = spark.range(0, 80, 1, 8).toDF().orderBy(col("id").desc)
        .queryExecution.executedPlan
      val exchange = ShuffleExchangeExec(SinglePartition, child, ORDERED_LIMIT)
      // The dependency is checked before any map stage or read RDD is submitted.
      assert(!exchange.shuffleDependency.shuffleMergeAllowed)
      val rdd = exchange.execute()
      assert(rdd.map(_.getLong(0)).collect().toSeq === (0L until 80L).reverse)
      assert(isOrderedGather(rdd.asInstanceOf[ShuffledRowRDD]))

      val adaptiveRead = exchange.getShuffleRDD(Array(CoalescedPartitionSpec(0, 1)))
      assert(isOrderedGather(adaptiveRead.asInstanceOf[ShuffledRowRDD]))
      assert(adaptiveRead.map(_.getLong(0)).collect().toSeq === (0L until 80L).reverse)
      intercept[IllegalArgumentException] {
        exchange.getShuffleRDD(Array(PartialMapperPartitionSpec(0, 0, 1)))
      }
      intercept[IllegalArgumentException] {
        ShuffleExchangeExec(RoundRobinPartitioning(2), child, ORDERED_LIMIT)
      }
      intercept[SparkException] {
        ShuffleExchangeExec(SinglePartition, child, ORDERED_LIMIT, pipelined = true)
      }
    }
  }

  test("SPARK-61296: an ordered limit exchange uses the ordinary read when disabled") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "8",
      SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> "false") {
      val child = spark.range(0, 80, 1, 8).toDF().orderBy(col("id").desc)
        .queryExecution.executedPlan
      val exchange = ShuffleExchangeExec(SinglePartition, child, ORDERED_LIMIT)
      val rdd = exchange.execute()
      assert(!isOrderedGather(rdd.asInstanceOf[ShuffledRowRDD]))
      assert(!exchange.shuffleDependency.shuffleMergeAllowed)
      assert(rdd.map(_.getLong(0)).collect().toSeq !== (0L until 80L).reverse)
    }
  }

  test("SPARK-61296: AQE read rules exclude ordered limit shuffles") {
    assert(!CoalesceShufflePartitions(spark).supportedShuffleOrigins.contains(ORDERED_LIMIT))
    assert(!OptimizeShuffleWithLocalRead.supportedShuffleOrigins.contains(ORDERED_LIMIT))
    assert(!OptimizeSkewInRebalancePartitions.supportedShuffleOrigins.contains(ORDERED_LIMIT))
  }

  test("SPARK-61296: ordered limit shuffles retain a local input sort") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.REMOVE_REDUNDANT_SORTS_ENABLED.key -> "true") {
      val child = spark.range(0, 80, 1, 8).toDF().queryExecution.executedPlan
      val sort = SortExec(Seq(SortOrder(child.output.head, Descending)),
        global = false, child = child)
      val ordered = ShuffleExchangeExec(SinglePartition, sort, ORDERED_LIMIT)
      assert(RemoveRedundantSorts(ordered).children.head.isInstanceOf[SortExec])
      val ordinary = ShuffleExchangeExec(SinglePartition, sort)
      assert(!RemoveRedundantSorts(ordinary).children.head.isInstanceOf[SortExec])
    }
  }

  for (aqe <- Seq(false, true)) {
    test(s"SPARK-61296: ordered gather skips empty map outputs with reversed reads (AQE = $aqe)") {
      withSQLConf(
        SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "8") {
        // The filter empties the first 4 of the 8 map outputs, which get no reader.
        val df = spark.range(0, 80, 1, 8).toDF().filter(col("id") >= 40).offset(5)
        ReversedBlockOrderShuffleManager.numReaders.set(0)
        assert(collectViaExecute(df) === (45L until 80L))
        assert(ReversedBlockOrderShuffleManager.numReaders.get === 4)
      }
    }
  }

  for (aqe <- Seq(false, true)) {
    test("SPARK-61296: root ordered gather over a generator ignores the legacy generator flag " +
      s"(AQE = $aqe)") {
      withSQLConf(
        SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> "true",
        SQLConf.LEGACY_ORDERING_AWARE_LIMIT_OFFSET_IGNORE_GENERATE.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "8") {
        val df = spark.range(0, 80, 1, 8).toDF().orderBy(col("id").desc)
          .select(explode(array(col("id"), col("id")))).offset(5)
        val expected = (0L until 80L).reverse.flatMap(id => Seq(id, id)).drop(5)
        assert(collectViaExecute(df) === expected)
        assert(isOrderedGather(gatherRDD(df.queryExecution.executedPlan.execute())))
      }
    }
  }

  for (aqe <- Seq(false, true)) {
    test("SPARK-61296: root ordered gather over a LATERAL Python UDTF ignores the legacy " +
      s"generator flag (AQE = $aqe)") {
      assume(shouldTestPythonUDFs)
      val udtfScript =
        """
          |class PlusMinusUDTF:
          |    def eval(self, v: int):
          |        yield v,
          |        yield -v,
          |""".stripMargin
      val evalTypes = Seq(PythonEvalType.SQL_TABLE_UDF) ++
        (if (shouldTestPandasUDFs) Seq(PythonEvalType.SQL_ARROW_TABLE_UDF) else Nil)
      withSQLConf(
        SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> "true",
        SQLConf.LEGACY_ORDERING_AWARE_LIMIT_OFFSET_IGNORE_GENERATE.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "8") {
        for (evalType <- evalTypes) {
          val name = s"rootPlusMinusUDTF$evalType"
          spark.udtf.registerPython(name, createUserDefinedPythonTableFunction(
            "PlusMinusUDTF", udtfScript, Some(StructType.fromDDL("e bigint")),
            evalType = evalType))
          // Replan for each flag value, as a plan keeps some of the conf it ran with.
          def query: DataFrame = sql(
            s"SELECT u.e FROM (SELECT id FROM range(0, 80, 1, 8) ORDER BY id DESC) s, " +
              s"LATERAL $name(s.id) u OFFSET 19")
          val df = query
          val expected = (0L until 80L).reverse.flatMap(id => Seq(id, -id)).drop(19)
          assert(df.collect().toSeq.map(_.getLong(0)) === expected)
          val plan = executedCollectLimit(df)
          val udtfs = collect(plan.child) { case u: EvalPythonUDTFExec => u }
          assert(udtfs.nonEmpty)
          assert(udtfs.exists(u => collect(u.child) {
            case s: SortExec if s.global => s
          }.nonEmpty))
          assert(isOrderedGather(gatherRDD(df.queryExecution.executedPlan.execute())))
          assert(collectViaExecute(df) === expected)
          withSQLConf(SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> "false") {
            assert(collectViaExecute(query) !== expected)
          }
        }
      }
    }
  }

  test("SPARK-61296: ordered gather reads each map output with its own shuffle reader") {
    // Without a shuffle below the OFFSET, the gather is the only shuffle read. The ordered gather
    // reads each of the 8 map outputs with its own reader, and the unordered gather reads them
    // all with one.
    for ((enabled, expectedReaders) <- Seq((true, 8), (false, 1))) {
      withSQLConf(SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> enabled.toString) {
        val df = spark.sql("SELECT id FROM range(0, 80, 1, 8) OFFSET 19")
        ReversedBlockOrderShuffleManager.numReaders.set(0)
        val values = localIteratorCollect(df)
        assert(ReversedBlockOrderShuffleManager.numReaders.get === expectedReaders,
          s"ordered gather enabled: $enabled")
        if (enabled) {
          assert(values === (0L until 80L).drop(19))
          val metric = executedCollectLimit(df).metrics("numMapOutputsFetchedInOrder")
          assert(metric.value === expectedReaders)
        }
      }
    }
  }
}

/**
 * A sort-based shuffle manager whose readers list the blocks of each address in reverse map index
 * order. In local mode, all blocks are local and are read in the order they are listed, so the map
 * outputs arrive in reverse map index order. It also counts the readers it creates.
 */
private[spark] class ReversedBlockOrderShuffleManager(conf: SparkConf)
    extends SortShuffleManager(conf) {

  override def getReader[K, C](
      handle: ShuffleHandle,
      startMapIndex: Int,
      endMapIndex: Int,
      startPartition: Int,
      endPartition: Int,
      context: TaskContext,
      metrics: ShuffleReadMetricsReporter): ShuffleReader[K, C] = {
    ReversedBlockOrderShuffleManager.numReaders.incrementAndGet()
    val blocksByAddress = SparkEnv.get.mapOutputTracker
      .getMapSizesByExecutorId(
        handle.shuffleId, startMapIndex, endMapIndex, startPartition, endPartition)
      .map { case (address, blocks) => (address, blocks.reverse) }
    val baseHandle = handle.asInstanceOf[BaseShuffleHandle[K, _, C]]
    val reader = new BlockStoreShuffleReader(baseHandle, blocksByAddress, context, metrics)
    if (baseHandle.dependency.partitioner.numPartitions != 1) {
      reader
    } else {
      // Wrap the real reader to count open gather readers without changing their data or order.
      new ShuffleReader[K, C] {
        override def read(): Iterator[Product2[K, C]] = {
          val rows = reader.read()
          val open = ReversedBlockOrderShuffleManager.openReaders.incrementAndGet()
          ReversedBlockOrderShuffleManager.peakOpenReaders.updateAndGet(n => math.max(n, open))
          new Iterator[Product2[K, C]] {
            private var finished = false

            override def hasNext: Boolean = {
              val result = rows.hasNext
              if (!result && !finished) {
                finished = true
                ReversedBlockOrderShuffleManager.openReaders.decrementAndGet()
              }
              result
            }

            override def next(): Product2[K, C] = rows.next()
          }
        }
      }
    }
  }
}

private[spark] object ReversedBlockOrderShuffleManager {
  /** The number of readers created. Local mode runs all tasks in this JVM. */
  val numReaders = new AtomicInteger(0)
  val openReaders = new AtomicInteger(0)
  val peakOpenReaders = new AtomicInteger(0)

  def resetOpenReaders(): Unit = {
    openReaders.set(0)
    peakOpenReaders.set(0)
  }
}
