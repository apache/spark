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

package org.apache.spark.sql.execution.exchange

import java.nio.file.{Files, Path}
import java.util.concurrent.{Callable, CopyOnWriteArrayList, CountDownLatch, Executors, TimeUnit}

import scala.concurrent.duration._

import org.apache.logging.log4j.Level
import org.mockito.Mockito.{never, spy, verify}
import org.scalatest.concurrent.Eventually

import org.apache.spark.{
  MapOutputTrackerMaster,
  PipelinedShuffleDependency,
  ShuffleDependency,
  SparkConf,
  SparkEnv,
  SparkException,
  SparkFunSuite,
  SparkNumberFormatException,
  StreamingShuffleOutputTrackerMaster,
  TaskContext}
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.internal.config
import org.apache.spark.rdd.RDD
import org.apache.spark.shuffle.{
  FetchFailedException,
  PipelinedShuffleManager,
  ShuffleHandle,
  ShuffleReader,
  ShuffleReadMetricsReporter,
  ShuffleWriteMetricsReporter,
  ShuffleWriter}
import org.apache.spark.shuffle.local.pipelined.ChannelShuffleRendezvous
import org.apache.spark.sql.{Column, DataFrame, Dataset, Row, SparkSession}
import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.catalyst.plans.physical.{HashPartitioning, SinglePartition}
import org.apache.spark.sql.classic.{SparkSession => ClassicSparkSession}
import org.apache.spark.sql.connector.catalog.CatalogPlugin
import org.apache.spark.sql.connector.catalog.transactions.Transaction
import org.apache.spark.sql.connector.read.Scan
import org.apache.spark.sql.execution.{
  FileSourceScanExec,
  QueryExecution,
  RangeExec,
  SortExec,
  SparkPlan,
  SQLExecution,
  TakeOrderedAndProjectExec}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.datasources.CatalogFileIndex
import org.apache.spark.sql.execution.joins.{BroadcastHashJoinExec, HashedRelation, ShuffledJoin}
import org.apache.spark.sql.execution.metric.SQLLastAttemptMetrics
import org.apache.spark.sql.execution.python.AttachDistributedSequenceExec
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.{col, count, lit, max, sum, udf}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.util.QueryExecutionListener
import org.apache.spark.storage.{RDDBlockId, StorageLevel}
import org.apache.spark.tags.ExtendedSQLTest
import org.apache.spark.util.Utils

/**
 * End-to-end SQL coverage of the pipelined channel path: a batch query whose hash
 * exchange is rewritten to a pipelined shuffle (EnablePipelinedShuffle) and served by the
 * in-process channel manager (PipelinedChannelShuffleManager), run through the
 * concurrent-stage scheduler on a single executor. Self-manages its SparkSession because the
 * shuffle manager and AQE-off gate are start-up configs.
 */
class PipelinedShuffleSqlSuite extends SparkFunSuite
  with AdaptiveSparkPlanHelper with PipelinedShuffleTestSession {

  private def withPipelinedSession(body: SparkSession => Unit): Unit =
    withPipelinedSession("pipelined-shuffle-sql", aqe = false)(body)

  test("untagged interpreted inner join does not read the broadcast value on the driver") {
    withPipelinedSession { spark =>
      spark.conf.set(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key, false)
      val plan = spark.sql(
        """SELECT /*+ BROADCAST(b) */ a.id FROM range(4) a JOIN range(2) b
          |ON a.id = b.id""".stripMargin).queryExecution.executedPlan
      val join = plan.collectFirst { case j: BroadcastHashJoinExec => j }.get
      val build = join.right.asInstanceOf[BroadcastExchangeExec]
      // Spy only on the broadcast handle: constructing the RDD must not deserialize its value.
      val handle = spy(build.executeBroadcast[HashedRelation]())
      val counted = new BroadcastExchangeExec(build.mode, build.child) {
        override protected def doPrepare(): Unit = ()
        override protected[sql] def doExecuteBroadcast[T](): Broadcast[T] =
          handle.asInstanceOf[Broadcast[T]]
      }
      val untagged = join.copy(right = counted)
      untagged.execute()
      verify(handle, never()).value
      val tagged = join.copy(right = counted)
      tagged.setTagValue(DistributedPipelinedShuffle.pipelinedProbe, ())
      tagged.execute()
      verify(handle).value
    }
  }

  test("batch repartition($k) runs end-to-end through the pipelined channel shuffle") {
    withPipelinedSession { spark =>
      import spark.implicits._
      // With both flags set the single-executor session must still use the laptop channel.
      spark.conf.set(SQLConf.DISTRIBUTED_PIPELINED_SHUFFLE_ENABLED.key, true)
      val df = spark.range(0, 1000, 1, 2).withColumn("k", ($"id" % 10)).repartition($"k")
      assert(!df.queryExecution.executedPlan.isInstanceOf[PipelinedShuffleResultExec])

      // Single action only: a pipelined shuffle is single-shot, so collect exactly once and
      // derive everything from that one result.
      val rows = df.select($"id").as[Long].collect()
      val ids = rows.toSet

      // The rule fired and the exchange is pipelined.
      val pipelinedExchanges = collect(df.queryExecution.executedPlan) {
        case s: ShuffleExchangeExec if s.pipelined => s
      }
      assert(pipelinedExchanges.nonEmpty,
        s"expected a pipelined ShuffleExchangeExec; plan was:\n${df.queryExecution.executedPlan}")

      // Correctness: the same 1000 ids, repartitioned, all present exactly once.
      assert(rows.length === 1000, s"expected 1000 rows, got ${rows.length}")
      assert(ids === (0L until 1000L).toSet)
    }
  }

  test("a single keyed groupBy runs end-to-end through the pipelined channel shuffle") {
    withPipelinedSession { spark =>
      import spark.implicits._
      val df = spark.range(0, 1000, 1, 2).withColumn("k", ($"id" % 7))
        .groupBy($"k").count()

      // Single action only (pipelined shuffle is single-shot).
      val counts = df.as[(Long, Long)].collect().toMap
      val pipelined = collect(df.queryExecution.executedPlan) {
        case s: ShuffleExchangeExec if s.pipelined => s
      }
      assert(pipelined.nonEmpty,
        s"expected pipelined exchange; plan:\n${df.queryExecution.executedPlan}")
      // Each residue class 0..6 of 0..999.
      val expected = (0L until 1000L).groupBy(_ % 7).map { case (k, vs) => (k, vs.size.toLong) }
      assert(counts === expected)
    }
  }

  test("groupBy with ORDER BY (hash + range exchanges) is all-pipelined") {
    // A trailing ORDER BY adds a RANGE exchange (global sort with 4 shuffle partitions ->
    // RangePartitioning) on top of the groupBy's hash exchange. The relaxed rule pipelines
    // BOTH (a mixed pipelined/regular job would be rejected). Range is the interesting case:
    // RangePartitioner construction runs a SAMPLE job over the exchange's child -- which here
    // reads the pipelined hash shuffle -- before the main job runs, so this also exercises
    // two successive jobs over the same single-shot pipelined producer.
    withPipelinedSession { spark =>
      import spark.implicits._
      val df = spark.range(0, 1000, 1, 2).withColumn("k", ($"id" % 7))
        .groupBy($"k").count().orderBy($"k")

      val rows = df.as[(Long, Long)].collect()
      val exchanges = collect(df.queryExecution.executedPlan) {
        case s: ShuffleExchangeExec => s
      }
      assert(exchanges.nonEmpty && exchanges.forall(_.pipelined),
        s"every exchange should be pipelined; plan:\n${df.queryExecution.executedPlan}")
      // Pin the partitioning shapes so this test can't silently stop covering range.
      val partitionings = exchanges.map(_.outputPartitioning.getClass.getSimpleName).sorted
      assert(exchanges.exists(_.outputPartitioning.isInstanceOf[
          org.apache.spark.sql.catalyst.plans.physical.RangePartitioning]),
        s"expected a RangePartitioning exchange, got: $partitionings; " +
          s"plan:\n${df.queryExecution.executedPlan}")
      // Result is correct AND globally ordered by k.
      val expected = (0L until 1000L).groupBy(_ % 7).map { case (k, vs) => (k, vs.size.toLong) }
        .toSeq.sortBy(_._1)
      assert(rows.toSeq === expected)
    }
  }

  test("repartitionByRange (pure range exchange) runs through the pipelined channel shuffle") {
    // A range exchange directly over the scan: RangePartitioner samples the scan (a job with
    // no shuffle at all), then the main job runs the pipelined range shuffle. Verifies the
    // channel transport is agnostic to the partitioner kind, and rows land range-partitioned.
    withPipelinedSession { spark =>
      import spark.implicits._
      val df = spark.range(0, 1000, 1, 2).withColumn("k", ($"id" % 100))
        .repartitionByRange($"k")
        // spark_partition_id() records which output partition each row landed in without
        // leaving the DataFrame API (Dataset.rdd would execute a separate QueryExecution).
        .select($"k", org.apache.spark.sql.functions.spark_partition_id().as("p"))

      val partitioned = df.as[(Long, Int)].collect().map { case (k, p) => (p, k) }
      val exchanges = collect(df.queryExecution.executedPlan) {
        case s: ShuffleExchangeExec => s
      }
      assert(exchanges.nonEmpty && exchanges.forall(_.pipelined),
        s"expected a pipelined exchange; plan:\n${df.queryExecution.executedPlan}")
      assert(exchanges.exists(_.outputPartitioning.isInstanceOf[
          org.apache.spark.sql.catalyst.plans.physical.RangePartitioning]),
        s"expected RangePartitioning; plan:\n${df.queryExecution.executedPlan}")

      // No rows lost, and the partitioning is a genuine range split: key ranges of distinct
      // partitions must not overlap.
      assert(partitioned.length === 1000)
      val ranges = partitioned.groupBy(_._1).map { case (p, rows) =>
        (p, rows.map(_._2).min, rows.map(_._2).max)
      }.toSeq.sortBy(_._2)
      ranges.sliding(2).foreach {
        case Seq((p1, _, max1), (p2, min2, _)) =>
          assert(max1 <= min2, s"partitions $p1 and $p2 overlap: max($p1)=$max1 > min($p2)=$min2")
        case _ =>
      }
    }
  }

  test("sort-merge join (both sides hash-exchanged) is all-pipelined and correct") {
    // A shuffled join is the last TPC-DS transport shape not yet covered: both join inputs
    // get a hash ShuffleExchangeExec. Disable broadcast so the join is a SortMergeJoin with
    // two real shuffles; the relaxed rule pipelines both, and the concurrent-stage group
    // (two producers + the join stage) runs together.
    withPipelinedSession { spark =>
      import spark.implicits._
      spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
      // Two structurally DIFFERENT inputs so exchange reuse does not collapse them into one
      // ReusedExchange (which the rule would skip). Different ranges + key expressions.
      val left = spark.range(0, 200, 1, 2).withColumn("k", ($"id" % 10))
        .select($"k", $"id".as("lv"))
      val right = spark.range(0, 120, 1, 2).withColumn("k", ($"id" % 6))
        .select($"k", $"id".as("rv"))
      val joined = left.join(right, "k")

      val rows = joined.select($"k", $"lv", $"rv").as[(Long, Long, Long)].collect()
      val exchanges = collect(joined.queryExecution.executedPlan) {
        case s: ShuffleExchangeExec => s
      }
      assert(exchanges.length >= 2 && exchanges.forall(_.pipelined),
        s"both join inputs should be pipelined; plan:\n${joined.queryExecution.executedPlan}")

      // Ground truth: an equi-join on k over the two relations.
      val l = (0L until 200L).map(i => (i % 10, i))
      val r = (0L until 120L).map(i => (i % 6, i))
      val expected = (for ((lk, lv) <- l; (rk, rv) <- r if lk == rk) yield (lk, lv, rv)).toSet
      assert(rows.toSet === expected)
    }
  }

  test("global aggregate (single-partition exchange) runs through the pipelined channel") {
    // An ungrouped aggregate requires AllTuples, planned as a SinglePartition exchange: the
    // channel's numPartitions == 1 degenerate case (everything routes to queue 0).
    withPipelinedSession { spark =>
      import spark.implicits._
      val df = spark.range(0, 1000, 1, 2).agg(org.apache.spark.sql.functions.sum($"id"))

      val result = df.as[Long].collect()
      val exchanges = collect(df.queryExecution.executedPlan) {
        case s: ShuffleExchangeExec => s
      }
      assert(exchanges.nonEmpty && exchanges.forall(_.pipelined),
        s"expected a pipelined exchange; plan:\n${df.queryExecution.executedPlan}")
      assert(exchanges.exists(_.outputPartitioning ==
          org.apache.spark.sql.catalyst.plans.physical.SinglePartition),
        s"expected a SinglePartition exchange; plan:\n${df.queryExecution.executedPlan}")
      assert(result.toSeq === Seq((0L until 1000L).sum))
    }
  }

  private def assertRegularRDD(root: RDD[_]): Unit = {
    val visited = scala.collection.mutable.Set.empty[Int]
    val pending = scala.collection.mutable.Stack[RDD[_]](root)
    while (pending.nonEmpty) {
      val rdd = pending.pop()
      if (visited.add(rdd.id)) {
        rdd.dependencies.foreach { dep =>
          assert(!dep.isInstanceOf[PipelinedShuffleDependency[_, _, _]])
          pending.push(dep.rdd)
        }
      }
    }
  }

  private def assertPipelinedPlan(df: Dataset[_]): Unit = {
    val plan = df.queryExecution.executedPlan
    val exchanges = collect(plan) { case s: ShuffleExchangeExec => s }
    assert(exchanges.nonEmpty && exchanges.forall(_.pipelined), s"plan:\n$plan")
  }

  private def distributedSequence(input: DataFrame, cache: Boolean): DataFrame =
    input.select(Column.internalFn("distributed_sequence_id", lit(cache)).as("index"), col("*"))

  private def assertDistributedSequenceResult(df: DataFrame): Unit = {
    val rows = df.collect()
    assert(rows.map(_.getLong(0)).sorted === (0L until 4000L).toArray)
    assert(rows.map(_.getLong(1)).sorted === (0L until 4000L).toArray)
  }

  for (aqe <- Seq(false, true)) {
    test(s"distributed sequence cache construction retains regular shuffles with AQE=$aqe") {
      withPipelinedSession("pipelined-distributed-sequence-cache", aqe,
          channelBatchSize = 8, channelQueueCapacity = 1) { spark =>
        val cacheKey = "pandas_on_Spark.compute.default_index_cache"
        for {
          storage <- Seq(None, Some("MEMORY_ONLY"), Some("LOCAL_CHECKPOINT"), Some("NONE"))
          upperShuffle <- Seq(false, true)
        } {
          // An absent setting exercises pandas-on-Spark's default MEMORY_AND_DISK_SER.
          storage match {
            case Some(level) => spark.conf.set(cacheKey, "\"" + level + "\"")
            case None => spark.conf.unset(cacheKey)
          }
          val indexed = distributedSequence(
            spark.range(0, 4000, 1, 2).repartition(4).toDF(), cache = true)
          // SinglePartition lets AQE inspect the cached operator below the upper exchange.
          val df = if (upperShuffle) indexed.repartition(1) else indexed
          val plan = df.queryExecution.executedPlan
          val attach = collect(plan) { case a: AttachDistributedSequenceExec => a }
          assert(attach.size === 1)
          assert(attach.head.cache)
          assert(attach.head.child.outputPartitioning.numPartitions === 4)
          val exchanges = collect(plan) { case s: ShuffleExchangeExec => s }
          assert(exchanges.size === (if (upperShuffle) 2 else 1))
          if (upperShuffle) {
            assert(exchanges.exists(_.outputPartitioning == SinglePartition))
          }
          // Check before execute() constructs the persisted RDD and zipWithIndex counting job.
          assert(exchanges.forall(!_.pipelined), s"cache=$storage; plan:\n$plan")
          // Retain local checkpointing's distinct lifecycle once per AQE mode.
          if (storage.isEmpty || (storage.contains("LOCAL_CHECKPOINT") && !upperShuffle)) {
            assertDistributedSequenceResult(df)
            assertNotPipelined(df, s"cache=$storage, upperShuffle=$upperShuffle")
          }
        }
      }
    }

    test(s"distributed sequence cache keeps shuffled joins regular with AQE=$aqe") {
      withPipelinedSession("pipelined-distributed-sequence-join", aqe) { spark =>
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
        spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
        val indexed = distributedSequence(
          spark.range(0, 4000, 1, 2).repartition(4, col("id")).toDF(), cache = true)
        val df = indexed.join(spark.range(0, 2000, 1, 2).toDF(), "id")
        val plan = df.queryExecution.executedPlan
        withClue(s"initial plan:\n$plan\n") {
          val joins = collect(plan) { case j: ShuffledJoin => j }
          assert(joins.size === 1)
          val attach = collect(joins.head.left) { case a: AttachDistributedSequenceExec => a }
          assert(attach.size === 1)
          assert(attach.head.cache)
          val leftExchanges = collect(joins.head.left) { case s: ShuffleExchangeExec => s }
          assert(leftExchanges.size === 1)
          // An exchange above Attach would hide it from the join-input eligibility check.
          assert(attach.head.child eq leftExchanges.head)
          assert(leftExchanges.head.outputPartitioning.numPartitions === 4)
          val exchanges = collect(plan) { case s: ShuffleExchangeExec => s }
          assert(exchanges.size === 2)
          assertNotPipelined(df, "cached indexing below a shuffled join before collection")
        }

        val rows = df.collect()
        assert(rows.map(_.getAs[Long]("id")).sorted === (0L until 2000L).toArray)
        val indices = rows.map(_.getAs[Long]("index"))
        assert(indices.distinct.length === 2000)
        assert(indices.forall(i => i >= 0L && i < 4000L))
        val finalPlan = df.queryExecution.executedPlan
        val finalExchanges = collect(finalPlan) { case s: ShuffleExchangeExec => s }
        assert(finalExchanges.size === 2, s"final plan:\n$finalPlan")
        assertNotPipelined(df, "cached indexing below a shuffled join after collection")
      }
    }

    test(s"distributed sequence without caching retains pipelined shuffles with AQE=$aqe") {
      withPipelinedSession("pipelined-distributed-sequence-uncached", aqe,
          channelBatchSize = 8, channelQueueCapacity = 1) { spark =>
        val df = distributedSequence(
          spark.range(0, 4000, 1, 2).repartition(4).toDF(), cache = false)
        val plan = df.queryExecution.executedPlan
        val attach = collect(plan) { case a: AttachDistributedSequenceExec => a }
        assert(attach.size === 1)
        assert(!attach.head.cache)
        val exchanges = collect(plan) { case s: ShuffleExchangeExec => s }
        assert(exchanges.nonEmpty && exchanges.forall(_.pipelined), s"plan:\n$plan")
        // zipWithIndex counts a prefix of partitions before the final action reads them again.
        assertDistributedSequenceResult(df)
      }
    }

    test(s"distributed sequence caches shuffle-free producers with AQE=$aqe") {
      withPipelinedSession("pipelined-distributed-sequence-producer", aqe,
          channelBatchSize = 8, channelQueueCapacity = 1) { spark =>
        val df = distributedSequence(
          spark.range(0, 4000, 1, 2).toDF(), cache = true).repartition(4)
        val plan = df.queryExecution.executedPlan
        val attach = collect(plan) { case a: AttachDistributedSequenceExec => a }
        assert(attach.size === 1)
        assert(attach.head.cache)
        assert(collect(attach.head.child) { case s: ShuffleExchangeExec => s }.isEmpty)
        val exchanges = collect(plan) { case s: ShuffleExchangeExec => s }
        assert(exchanges.size === 1)
        assert(exchanges.head.pipelined, s"plan:\n$plan")
        assertDistributedSequenceResult(df)
      }
    }

    test(s"regular fallback is reused and avoids cloning shuffle-free plans with AQE=$aqe") {
      withPipelinedSession("pipelined-fallback-reuse", aqe) { spark =>
        val plain = spark.range(10).queryExecution
        assert(plain.withRegularShuffle eq plain)
        val qe = spark.range(0, 100, 1, 2).repartition(4).queryExecution
        val regular = qe.withRegularShuffle
        assert(regular ne qe)
        assert(regular.sparkSession ne qe.sparkSession)
        assert(qe.withRegularShuffle eq regular)

        val capacityFallback = spark.range(0, 100, 1, 2).repartition(200).queryExecution
        val exchanges = collect(capacityFallback.executedPlan) { case s: ShuffleExchangeExec => s }
        assert(exchanges.nonEmpty && exchanges.forall(!_.pipelined))
        assert(capacityFallback.withRegularShuffle ne capacityFallback)

        spark.conf.set(SQLConf.LOCAL_PIPELINED_SHUFFLE_ENABLED.key, "false")
        val preparedDisabled = spark.range(0, 100, 1, 2).repartition(4).queryExecution
        assert(collect(preparedDisabled.executedPlan) {
          case s: ShuffleExchangeExec => s
        }.forall(!_.pipelined))
        assert(preparedDisabled.withRegularShuffle eq preparedDisabled)

        val initiallyDisabled = spark.range(0, 100, 1, 2).repartition(4)
        val disabled = initiallyDisabled.queryExecution
        assert(disabled.withRegularShuffle eq disabled)
        spark.conf.set(SQLConf.LOCAL_PIPELINED_SHUFFLE_ENABLED.key, "true")
        val enabledFallback = disabled.withRegularShuffle
        assert(enabledFallback ne disabled)
        assert(!enabledFallback.sparkSession.sessionState.conf.localPipelinedShuffleEnabled)
        assert(disabled.withRegularShuffle eq enabledFallback)
        assertRegularRDD(enabledFallback.toRdd)
        assertPipelinedPlan(initiallyDisabled)
      }
    }

    test(s"disabled pipelining preserves iterator planning-failure callbacks with AQE=$aqe") {
      withPipelinedSession("pipelined-disabled-planning-callback", aqe) { spark =>
        spark.conf.set(SQLConf.LOCAL_PIPELINED_SHUFFLE_ENABLED.key, "false")
        spark.conf.set(SQLConf.ANSI_ENABLED.key, "true")
        val df = spark.range(1).selectExpr("cast('invalid' as int)")
        val qe = df.queryExecution
        val failures = new CopyOnWriteArrayList[(String, QueryExecution, Exception)]
        val successes = new CopyOnWriteArrayList[String]
        val listener = new QueryExecutionListener {
          override def onSuccess(name: String, query: QueryExecution, duration: Long): Unit = {
            successes.add(name)
          }

          override def onFailure(name: String, query: QueryExecution, error: Exception): Unit = {
            failures.add((name, query, error))
          }
        }
        spark.sparkContext.listenerBus.waitUntilEmpty()
        spark.listenerManager.register(listener)
        try {
          val error = intercept[SparkNumberFormatException](df.toLocalIterator())
          spark.sparkContext.listenerBus.waitUntilEmpty()
          assert(successes.isEmpty)
          assert(failures.size() === 1)
          val (name, failedQuery, failure) = failures.get(0)
          assert(name === "toLocalIterator")
          assert(failedQuery eq qe)
          assert(failure eq error)
        } finally {
          spark.listenerManager.unregister(listener)
        }
      }
    }

    test(s"local checkpoints stay regular after disabling pipelining with AQE=$aqe") {
      withPipelinedSession("pipelined-checkpoint-config-change", aqe) { spark =>
        val expected = (0L until 4000L).toArray
        for (eager <- Seq(false, true)) {
          spark.conf.set(SQLConf.LOCAL_PIPELINED_SHUFFLE_ENABLED.key, "true")
          val df = spark.range(0, 4000, 1, 2).repartition(4)
          assert(df.collect().sorted === expected)
          assertPipelinedPlan(df)
          spark.conf.set(SQLConf.LOCAL_PIPELINED_SHUFFLE_ENABLED.key, "false")

          val checkpointed = df.localCheckpoint(eager)
          assertRegularRDD(checkpointed.rdd)
          assert(checkpointed.collect().sorted === expected)
          assertPipelinedPlan(df)
        }
      }
    }

    test(s"Python RDD exports stay regular after disabling pipelining with AQE=$aqe") {
      withPipelinedSession("pipelined-python-export-config-change", aqe) { spark =>
        val df = spark.range(0, 4000, 1, 2).repartition(4)
        assert(df.collect().sorted === (0L until 4000L).toArray)
        assertPipelinedPlan(df)
        spark.conf.set(SQLConf.LOCAL_PIPELINED_SHUFFLE_ENABLED.key, "false")

        val pythonRDD = df.asInstanceOf[org.apache.spark.sql.classic.Dataset[Long]]
          .javaToPython.rdd
        assertRegularRDD(pythonRDD)
        pythonRDD.cache()
        try {
          assert(pythonRDD.count() > 0)
        } finally {
          pythonRDD.unpersist(blocking = true)
        }
      }
    }

    test(s"regular fallback retains its disabled session after parent changes with AQE=$aqe") {
      withPipelinedSession("pipelined-fallback-session-lifetime", aqe) { spark =>
        val expected = (0L until 4000L).toArray
        val df = spark.range(0, 4000, 1, 2).repartition(4)
        assert(df.collect().sorted === expected)
        assertPipelinedPlan(df)
        spark.conf.set(SQLConf.LOCAL_PIPELINED_SHUFFLE_ENABLED.key, "false")

        val qe = df.queryExecution
        val regular = qe.withRegularShuffle
        assert(regular ne qe)
        assert(regular.sparkSession ne qe.sparkSession)
        spark.conf.set(SQLConf.LOCAL_PIPELINED_SHUFFLE_ENABLED.key, "true")
        assert(!regular.sparkSession.sessionState.conf.localPipelinedShuffleEnabled)
        assert(qe.withRegularShuffle eq regular)
        val rdd = regular.toRdd
        assertRegularRDD(rdd)
        assert(rdd.map(_.getLong(0)).collect().sorted === expected)
        assert(spark.conf.get(SQLConf.LOCAL_PIPELINED_SHUFFLE_ENABLED.key) === "true")
        assertPipelinedPlan(df)
      }
    }

    test(s"RDD-backed SQL actions remain regular with AQE=$aqe") {
      withPipelinedSession("pipelined-rdd-input", aqe) { spark =>
        val input = spark.sparkContext.parallelize(0 until 1000, 2)
          .map(i => (i % 4, 1L)).reduceByKey(_ + _)
        val df = spark.createDataFrame(input).toDF("k", "v").groupBy("k").sum("v")
        assert(df.collect().map(_.getLong(1)).sum === 1000L)
        assert(collect(df.queryExecution.executedPlan) {
          case s: ShuffleExchangeExec if s.pipelined => s
        }.isEmpty)
      }
    }

    test(s"recursive CTE retains regular iteration shuffles with AQE=$aqe") {
      withPipelinedSession("pipelined-recursive-cte", aqe,
          channelBatchSize = 8, channelQueueCapacity = 1) { spark =>
        spark.conf.set("spark.sql.cteRecursionAnchorRowsLimitToConvertToLocalRelation", "0")
        val df = spark.sql(
          """WITH RECURSIVE t(n) AS (
            |  SELECT /*+ REPARTITION(4) */ id FROM range(100)
            |  UNION ALL
            |  SELECT /*+ REPARTITION(4) */ n + 100 FROM t WHERE n < 200
            |) SELECT n FROM t""".stripMargin)
        assertRegularRDD(df.queryExecution.toRdd)
        assert(df.collect().map(_.getLong(0)).sorted === (0L until 300L).toArray)
      }
    }

    test(s"ordinary file scans retain regular shuffles with AQE=$aqe") {
      withPipelinedSession("pipelined-file-scan", aqe) { spark =>
        withTempDir { dir =>
          val path = new java.io.File(dir, "data")
          spark.range(100).write.parquet(path.getCanonicalPath)
          val df = spark.read.parquet(path.getCanonicalPath).repartition(4)
          assert(df.collect().map(_.getLong(0)).sorted === (0L until 100L).toArray)
          assert(collect(df.queryExecution.executedPlan) {
            case s: ShuffleExchangeExec if s.pipelined => s
          }.isEmpty)
        }
      }
    }

    test(s"typed and Python RDD exports retain regular shuffle lineage with AQE=$aqe") {
      withPipelinedSession("pipelined-rdd-exports", aqe) { spark =>
        import spark.implicits._
        val df = spark.range(0, 4000, 1, 2).repartition(4)
        assert(df.collect().length === 4000)
        val typed = df.groupByKey(_ % 4).mapGroups { (key, rows) =>
          (key, rows.size.toLong)
        }
        val rdd = typed.rdd
        assertRegularRDD(rdd)
        assert(rdd.coalesce(1).collect().map(_._2).sum === 4000L)
        val pythonRDD = df.asInstanceOf[org.apache.spark.sql.classic.Dataset[Long]]
          .javaToPython.rdd
        assertRegularRDD(pythonRDD)
        assert(pythonRDD.coalesce(1).count() > 0)
        val fromRDD = spark.createDataFrame(rdd).repartition(4).rdd
        assertRegularRDD(fromRDD)
        assert(fromRDD.coalesce(1).count() === 4L)
      }
    }

    test(s"lazy checkpoints retain regular shuffle lineage with AQE=$aqe") {
      withPipelinedSession("pipelined-checkpoint", aqe) { spark =>
        withTempDir { dir =>
          spark.sparkContext.setCheckpointDir(dir.getCanonicalPath)
          for (reliable <- Seq(false, true)) {
            val df = spark.range(0, 4000, 1, 2).repartition(4)
            assert(df.collect().length === 4000)
            val checkpointed = if (reliable) {
              df.checkpoint(eager = false)
            } else {
              df.localCheckpoint(eager = false)
            }
            val rdd = checkpointed.rdd
            assertRegularRDD(rdd)
            assert(rdd.coalesce(1).count() === 4000L)
            assert(checkpointed.collect().sorted === (0L until 4000L).toArray)
          }
        }
      }
    }

    test(s"SQL cursor computes its producer once with AQE=$aqe") {
      withPipelinedSession("pipelined-cursor", aqe) { spark =>
        spark.conf.set("spark.sql.scripting.enabled", "true")
        spark.conf.set("spark.sql.scripting.cursorEnabled", "true")
        spark.conf.set("spark.sql.classic.shuffleDependency.fileCleanup.enabled", "false")
        val evaluated = spark.sparkContext.longAccumulator("cursor producer rows")
        spark.udf.register("record_cursor_row", (id: Long) => {
          evaluated.add(1)
          id
        })
        val result = spark.sql(
          """BEGIN
            |  DECLARE v BIGINT;
            |  DECLARE total BIGINT DEFAULT 0;
            |  DECLARE i INT DEFAULT 0;
            |  DECLARE c CURSOR FOR
            |    SELECT /*+ REPARTITION(4) */ record_cursor_row(id) FROM range(100);
            |  OPEN c;
            |  WHILE i < 100 DO
            |    FETCH c INTO v;
            |    SET total = total + v;
            |    SET i = i + 1;
            |  END WHILE;
            |  CLOSE c;
            |  VALUES (total);
            |END""".stripMargin)
        assert(result.collect().head.getLong(0) === (0L until 100L).sum)
        assert(evaluated.value === 100L)
      }
    }

    test(s"Dataset.rdd supports narrow and shuffle consumers with AQE=$aqe") {
      withPipelinedSession("pipelined-rdd-boundary", aqe) { spark =>
        val rdd = spark.range(0, 4000, 1, 2).repartition(4).toDF().rdd
        // Assert eligibility before executing a shape that would hang with the channel.
        assertRegularRDD(rdd)
        assert(rdd.coalesce(2).count() === 4000L)
        assert(rdd.union(rdd).count() === 8000L)
        assert(rdd.zip(rdd).count() === 4000L)
        val grouped = rdd.map(r => (r.getLong(0) % 2, 1L)).reduceByKey(_ + _)
        assert(grouped.collect().toMap === Map(0L -> 2000L, 1L -> 2000L))
        assert(rdd.repartition(2).count() === 4000L)
      }
    }

    test(s"cache construction and partial eviction use regular shuffles with AQE=$aqe") {
      withPipelinedSession("pipelined-cache", aqe,
          channelBatchSize = 8, channelQueueCapacity = 1) { spark =>
        import spark.implicits._
        val evaluated = spark.sparkContext.longAccumulator("cached rows evaluated")
        val record = org.apache.spark.sql.functions.udf { id: Long =>
          evaluated.add(1)
          id
        }
        val df = spark.range(0, 4000, 1, 2).repartition(4)
          .select(record($"id").as("id")).as[Long].persist(StorageLevel.MEMORY_ONLY)
        try {
          val classicDf = df.asInstanceOf[org.apache.spark.sql.classic.Dataset[_]]
          val cached = spark.sharedState.cacheManager.lookupCachedData(classicDf).get
            .cachedRepresentation.cacheBuilder
          assert(collect(cached.cachedPlan) {
            case s: ShuffleExchangeExec if s.pipelined => s
          }.isEmpty)
          val expected = (0L until 4000L).toArray
          assert(df.collect().sorted === expected)
          assert(evaluated.value === 4000L)
          val buffers = cached.cachedColumnBuffers
          assert(buffers.getNumPartitions === 4)
          SparkEnv.get.blockManager.removeBlock(RDDBlockId(buffers.id, 0))
          assert(df.collect().sorted === expected)
          assert(evaluated.value === 5000L, "only the evicted partition must be recomputed")
          assert(df.collect().sorted === expected)
          assert(evaluated.value === 5000L)
          val consumer = df.repartition(2)
          assert(consumer.collect().sorted === expected)
          assert(collect(consumer.queryExecution.executedPlan) {
            case s: ShuffleExchangeExec if s.pipelined => s
          }.isEmpty)
        } finally {
          df.unpersist(blocking = true)
        }
      }
    }

    test(s"toLocalIterator uses regular output across jobs with AQE=$aqe") {
      withPipelinedSession("pipelined-local-iterator", aqe) { spark =>
        import scala.jdk.CollectionConverters._
        import spark.implicits._
        spark.conf.set("spark.sql.classic.shuffleDependency.fileCleanup.enabled", "false")
        val expected = (0L until 1000L).toArray
        for (collectFirst <- Seq(false, true)) {
          val evaluated = spark.sparkContext.longAccumulator("producer rows")
          val recordEvaluation = org.apache.spark.sql.functions.udf { id: Long =>
            evaluated.add(1)
            id
          }
          val df = spark.range(0, 1000, 1, 2).select(recordEvaluation($"id").as("id"))
            .repartition(4).as[Long]
          val initialRuns = if (collectFirst) {
            assert(df.collect().sorted === expected)
            1
          } else {
            0
          }
          for (run <- 1 to 3) {
            val iterator = df.toLocalIterator()
            assert(spark.conf.get("spark.sql.shuffle.localPipelined.enabled") === "true")
            assert(iterator.asScala.toArray.sorted === expected)
            // Four output-partition jobs reuse regular shuffle output: the producer runs once.
            assert(evaluated.value === (initialRuns + 1) * 1000L)
          }
          assert(df.collect().sorted === expected)
          assert(evaluated.value === (initialRuns + 2) * 1000L)
          val exchanges = collect(df.queryExecution.executedPlan) {
            case s: ShuffleExchangeExec if s.pipelined => s
          }
          assert(exchanges.nonEmpty, "collect must still use the original pipelined plan")
          exchanges.foreach { s =>
            assert(!ChannelShuffleRendezvous.holdsShuffle(s.shuffleDependency.shuffleId))
          }
        }
      }
    }

    test(s"capacity fallback preserves explicit repartition width with AQE=$aqe") {
      withPipelinedSession("pipelined-explicit-width", aqe, cores = 8) { spark =>
        val df = spark.range(0, 1000, 1, 2).repartition(200)
        assert(df.collect().sorted === (0L until 1000L).toArray)
        val exchanges = collect(df.queryExecution.executedPlan) { case s: ShuffleExchangeExec => s }
        assert(exchanges.nonEmpty)
        assert(exchanges.forall(!_.pipelined))
        assert(exchanges.exists(_.outputPartitioning.numPartitions == 200))
      }
    }

    test(s"capacity accounts for all stages of the group with AQE=$aqe") {
      withPipelinedSession("pipelined-group-width", aqe, cores = 8) { spark =>
        import spark.implicits._
        spark.conf.set("spark.sql.shuffle.partitions", "6")
        val grouped = spark.range(0, 1000, 1, 2).groupBy(($"id" % 7).as("k")).count()
        assert(grouped.collect().map(_.getLong(1)).sum === 1000L)
        assert(collect(grouped.queryExecution.executedPlan) {
          case s: ShuffleExchangeExec if s.pipelined => s
        }.nonEmpty, "two producer tasks plus six consumer tasks fit exactly")

        val total = grouped.agg(org.apache.spark.sql.functions.max("count"))
        assert(total.collect().head.getLong(0) === 143L)
        val exchanges = collect(total.queryExecution.executedPlan) {
          case s: ShuffleExchangeExec => s
        }
        assert(exchanges.size >= 2)
        assert(exchanges.forall(!_.pipelined), "the full group needs 2 + 6 + 1 slots")
      }
    }
  }

  test("concurrent non-AQE actions on one pipelined Dataset fail without affecting its owner") {
    withPipelinedSession { spark =>
      import spark.implicits._
      spark.conf.set("spark.sql.classic.shuffleDependency.fileCleanup.enabled", "true")
      PipelinedShuffleSqlSuite.started = new CountDownLatch(1)
      PipelinedShuffleSqlSuite.release = new CountDownLatch(1)
      val waitForRelease = org.apache.spark.sql.functions.udf(
        PipelinedShuffleSqlSuite.waitForRelease _)
      val df = spark.range(0, 1000, 1, 2).select(waitForRelease($"id").as("id"))
        .repartition(4).as[Long]
      val pool = Executors.newSingleThreadExecutor()
      val first = pool.submit(new Callable[Array[Long]] {
        override def call(): Array[Long] = df.collect()
      })
      try {
        assert(PipelinedShuffleSqlSuite.started.await(30, TimeUnit.SECONDS))
        val error = intercept[Exception] { df.collect() }
        val messages = Iterator.iterate(error: Throwable)(_.getCause).takeWhile(_ != null)
          .map(_.getMessage).mkString(" ")
        assert(messages.contains("PIPELINED_SHUFFLE_CROSS_JOB_REUSE"))
        PipelinedShuffleSqlSuite.release.countDown()
        assert(first.get(30, TimeUnit.SECONDS).sorted === (0L until 1000L).toArray)
        assert(df.collect().sorted === (0L until 1000L).toArray)
      } finally {
        PipelinedShuffleSqlSuite.release.countDown()
        spark.sparkContext.cancelAllJobs()
        pool.shutdownNow()
      }
    }
  }

  test("default shuffle width falls back to regular execution in local mode") {
    withPipelinedSession("pipelined-default-width", aqe = false, cores = 8) { spark =>
      import spark.implicits._
      spark.conf.unset("spark.sql.shuffle.partitions")
      assert(spark.conf.get("spark.sql.shuffle.partitions") === "200")
      val df = spark.range(0, 1000, 1, 2).groupBy(($"id" % 7).as("k")).count()
      assert(df.collect().map(_.getLong(1)).sum === 1000L)
      assert(collect(df.queryExecution.executedPlan) {
        case s: ShuffleExchangeExec if s.pipelined => s
      }.isEmpty)
    }
  }

  test("cross-subquery exchange reuse cannot create a shared pipelined exchange") {
    // The no-reuse gate checks subquery plans too (collectWithSubqueries). Probing every
    // SQL route to a reused PIPELINED exchange showed each is closed by a different layer,
    // and this test pins the observed facts so a change in any layer surfaces here:
    //   1. Same-tree reuse: the gate skips the plan (also covered by the join/q68 shapes).
    //   2. Main-vs-subquery reuse: never fires -- each subquery runs its own preparation
    //      pass (PlanSubqueries -> prepareExecutedPlan, which includes
    //      EnablePipelinedShuffle), so its exchanges are already pipelined=true when the
    //      outer ReuseExchangeAndSubquery compares canonical forms against the outer
    //      not-yet-pipelined exchange: no match.
    //   3. Subquery-vs-subquery duplication: collapsed into ONE subquery by
    //      MergeScalarSubqueries / subquery reuse before exchange reuse is considered.
    withPipelinedSession { spark =>
      import spark.implicits._
      spark.range(0, 1000, 1, 2).withColumn("k", ($"id" % 7)).createOrReplaceTempView("t")

      // Main plan and subquery share an identical inner groupBy (route 2).
      val df = spark.sql("""
        SELECT k, COUNT(*) AS c FROM t GROUP BY k
        HAVING COUNT(*) > (SELECT AVG(c2) FROM (SELECT COUNT(*) AS c2 FROM t GROUP BY k) s)
      """)
      // Two DIFFERENT subqueries share an identical inner groupBy (routes 2 + 3).
      val df2 = spark.sql("""
        SELECT k, COUNT(*) AS c FROM t GROUP BY k
        HAVING COUNT(*) > (SELECT AVG(c2) FROM (SELECT COUNT(*) AS c2 FROM t GROUP BY k) a)
           AND COUNT(*) <= (SELECT MAX(c3) FROM (SELECT COUNT(*) AS c3 FROM t GROUP BY k) b)
      """)

      Seq(df, df2).foreach { d =>
        val plan = d.queryExecution.executedPlan
        // No reused exchange materializes anywhere (main tree or subqueries)...
        assert(plan.collectWithSubqueries { case r: ReusedExchangeExec => r }.isEmpty,
          s"unexpected reused exchange; plan:\n$plan")
        // ... so the gate does not fire and the plan (and its independently-prepared
        // subqueries) pipeline.
        assert(collect(plan) { case s: ShuffleExchangeExec if s.pipelined => s }.nonEmpty,
          s"main plan should be pipelined; plan:\n$plan")
        assert(plan.collectWithSubqueries {
            case s: ShuffleExchangeExec if s.pipelined => s
          }.size > collect(plan) { case s: ShuffleExchangeExec => s }.size,
          s"subquery exchanges should be pipelined by their own preparation; plan:\n$plan")
      }

      // Both execute correctly: 1000 = 7*142 + 6, so keys 0..5 have 143 rows (> avg
      // 142.86) and key 6 has 142.
      assert(df.collect().length === 6)
      assert(df2.collect().length === 6)
    }
  }

  test("a reader RDD reports the reduce partition its index reads, not the index itself") {
    // The scheduler derives a pipelined producer's live reduce-partition set from the result
    // partitions a partial read runs, so it must know how a reader partition index maps to a REDUCE
    // index. Equal partition counts do not imply identity (a skew-split plus a coalesce has the
    // same
    // count and a different mapping), and a wrong answer here is not a hang but SILENTLY dropped
    // records. So the mapping is asked of the reader RDD. This pins the three spec shapes.
    withPipelinedSession { spark =>
      import org.apache.spark.sql.execution.{CoalescedPartitionSpec, PartialReducerPartitionSpec,
        ShuffledRowRDD}
      import spark.implicits._
      val df = spark.range(0, 1000, 1, 2).withColumn("k", ($"id" % 4)).repartition($"k")
      val exchange = collect(df.queryExecution.executedPlan) {
        case s: ShuffleExchangeExec => s
      }.head
      val dep = exchange.shuffleDependency

      // width-1 coalesced spec: names exactly one reducer, in spec order (NOT the partition index).
      val widthOne = new ShuffledRowRDD(dep, exchange.metrics,
        Array(CoalescedPartitionSpec(3, 4), CoalescedPartitionSpec(1, 2)))
      assert(widthOne.reducePartitionIndex(0) === Some(3),
        "partition 0 reads reducer 3 here, so the mapping must not return the index")
      assert(widthOne.reducePartitionIndex(1) === Some(1))

      // a coalesced RANGE covers several reducers: no single reduce id -> uncomputable.
      val ranged = new ShuffledRowRDD(dep, exchange.metrics,
        Array(CoalescedPartitionSpec(0, 2), CoalescedPartitionSpec(2, 4)))
      assert(ranged.reducePartitionIndex(0).isEmpty,
        "a multi-reducer range has no single reduce partition")

      // a skew-split spec names its reducer explicitly.
      val split = new ShuffledRowRDD(dep, exchange.metrics,
        Array(PartialReducerPartitionSpec(2, 0, 1, 0L)))
      assert(split.reducePartitionIndex(0) === Some(2))

      // out-of-range index is uncomputable rather than an exception.
      assert(widthOne.reducePartitionIndex(99).isEmpty)
    }
  }

  test("a streaming query is left untouched in a feature-on session") {
    // IncrementalExecution.preparations inherits QueryExecution's list, so this batch-only rule
    // would otherwise run on streaming plans and flip every micro-batch exchange (state-store
    // shuffles, the static side of a stream-static join) to pipelined -- before
    // MarkPipelinedShuffleForRealTimeMode gets to make that decision, and against what it
    // deliberately does for the static side (leaving it regular so the gang does not demand slots
    // for stages that must finish first). The streaming engine owns that marking.
    withPipelinedSession { spark =>
      import spark.implicits._
      import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
      implicit val ctx = spark.sqlContext
      val input = MemoryStream[Int]
      val agg = input.toDF().selectExpr("value % 10 AS k").groupBy($"k").count()
      val q = agg.writeStream.format("memory").queryName("pipelined_stream_probe")
        .outputMode("complete").start()
      try {
        input.addData(1 to 200: _*)
        q.processAllAvailable()
        val plan = q.asInstanceOf[
            org.apache.spark.sql.execution.streaming.runtime.StreamingQueryWrapper]
          .streamingQuery.lastExecution.executedPlan
        val flipped = collect(plan) { case s: ShuffleExchangeExec if s.pipelined => s }
        val all = collect(plan) { case s: ShuffleExchangeExec => s }
        assert(all.nonEmpty,
          s"precondition: the streaming plan should contain a state-store shuffle; plan:\n$plan")
        assert(flipped.isEmpty,
          s"a streaming plan must not be rewritten by the batch rule; plan:\n$plan")
      } finally {
        q.stop()
        spark.sql("DROP VIEW IF EXISTS pipelined_stream_probe")
      }
    }
  }

  test("coalesce over a shuffle falls back to a regular (non-pipelined) shuffle") {
    // A CoalesceExec (user .coalesce(n), a narrow no-shuffle partition reduction) reading from a
    // shuffle makes ONE reduce task drain SEVERAL reduce partitions sequentially -- a core
    // CoalescedRDD over the ShuffledRowRDD. The channel transport cannot serve that: the map-side
    // writer interleaves all partitions on one thread and parks on a full bounded queue, so a
    // reader draining partition `start` to completion before touching `start + 1` deadlocks the
    // parked writer, with no timeout escape. `coalesce`'s API contract is a narrow dependency that
    // merges adjacent partitions, which we cannot honor by re-hashing to `n` partitions either. So
    // EnablePipelinedShuffle leaves the WHOLE plan regular when any shuffle is read by a coalesce
    // (leaving only that exchange regular would put a pipelined exchange below a regular boundary,
    // which the scheduler rejects). The query still runs correctly, just not pipelined. Guard with
    // a deadline so a regression (a coalesce that DID go pipelined and hung) surfaces as a failure,
    // not a hung suite.
    val pool = Executors.newSingleThreadExecutor()
    val fut = pool.submit(new Runnable {
      override def run(): Unit = withPipelinedSession { spark =>
        import spark.implicits._
        // Enough rows that, had this gone pipelined, the writer would fill a bounded queue and
        // park -- so a regression is a real deadlock, not a too-small case that happens to fit.
        val df = spark.range(0, 2000000L, 1, 4).withColumn("k", ($"id" % 10))
          .groupBy($"k").count().coalesce(2)
        val n = df.collect().length
        require(n == 10, s"expected 10 groups, got $n")

        // The fallback fired: NO exchange in the plan is pipelined.
        val pipelined = collect(df.queryExecution.executedPlan) {
          case s: ShuffleExchangeExec if s.pipelined => s
        }
        require(pipelined.isEmpty,
          s"coalesce over a shuffle must leave the plan regular; found a pipelined exchange in:" +
            s"\n${df.queryExecution.executedPlan}")
      }
    })
    try {
      fut.get(90, TimeUnit.SECONDS)
    } catch {
      case _: java.util.concurrent.TimeoutException =>
        fut.cancel(true)
        fail("coalesce over a pipelined shuffle hung: the shuffle was pipelined despite a " +
          "coalesce reading it, and the coalesced multi-partition read deadlocked the writer")
    } finally {
      pool.shutdownNow()
    }
  }

  /**
   * Run `body` on a fresh pipelined session under a deadline, failing (not hanging the suite) on
   * timeout. Used by the unsupported-consumer fallback tests, where a regression is a deadlock or
   * a hard-fail rather than a wrong answer.
   */
  private def withDeadline(seconds: Int, onTimeout: String)(
      body: SparkSession => Unit): Unit = {
    val pool = Executors.newSingleThreadExecutor()
    val fut = pool.submit(new Runnable {
      override def run(): Unit = withPipelinedSession(body)
    })
    try {
      fut.get(seconds.toLong, TimeUnit.SECONDS)
    } catch {
      case _: java.util.concurrent.TimeoutException =>
        fut.cancel(true)
        fail(onTimeout)
    } finally {
      pool.shutdownNow()
    }
  }

  private def assertNotPipelined(df: org.apache.spark.sql.DataFrame, why: String): Unit = {
    val pipelined = collect(df.queryExecution.executedPlan) {
      case s: ShuffleExchangeExec if s.pipelined => s
    }
    require(pipelined.isEmpty, s"$why; found a pipelined exchange in:" +
      s"\n${df.queryExecution.executedPlan}")
  }

  test("coalesce over a union of shuffles falls back to regular (binary-child guard)") {
    // A CoalesceExec above a UnionExec (a BinaryExecNode) whose branches contain shuffles: the
    // guard walk must descend through the union's children, not only unary ones. With the old
    // unary-only walk both branch exchanges flip, and CoalescedRDD's task then drains SEVERAL
    // reduce partitions of the SAME pipelined shuffle in order while the single-threaded writer
    // parks on a later partition's full queue -- a hang with no timeout escape.
    //
    // Two details are load-bearing for this to reproduce the hazard at all (an earlier version of
    // this test had neither and passed even with the buggy guard):
    //   - the branches must be STRUCTURALLY DIFFERENT shuffles (groupBy vs repartition). Two
    //     identical branches canonicalize alike, exchange reuse collapses them, and the rule's
    //     reuse gate then bails out first -- leaving the plan regular for the wrong reason.
    //   - each reduce partition needs more rows than a queue holds (queueCapacity 64 batches x
    //     batchSize 1024 ~= 65K rows), or the writer never parks and nothing deadlocks.
    withDeadline(90,
      "coalesce over a union of pipelined shuffles hung: the guard missed the union's shuffle " +
        "children and the coalesced read deadlocked the writer") { spark =>
      import spark.implicits._
      val a = spark.range(0, 2000000L, 1, 4).withColumn("k", ($"id" % 1000))
        .groupBy($"k").count().select($"k")
      val b = spark.range(0, 2000000L, 1, 4).withColumn("k2", ($"id" % 1000))
        .repartition($"k2").select($"k2".as("k"))
      val df = a.union(b).coalesce(2)
      val n = df.count()
      require(n == 1000L + 2000000L, s"expected ${1000L + 2000000L} rows, got $n")
      assertNotPipelined(df, "coalesce over a union must leave the plan regular")
    }
  }

  test("crossJoin over a shuffle falls back to regular (N-to-1 cartesian read)") {
    // A CartesianProductExec reads its child once PER right partition, so N reduce tasks would mint
    // N readers on one rendezvous queue -- rows/markers split and the writer is abandoned mid-run.
    // The guard must leave a shuffle read by a cartesian product regular.
    withDeadline(90,
      "crossJoin over a pipelined shuffle hung or corrupted: the shuffle was pipelined and the " +
        "N-to-1 cartesian read split it across concurrent readers") { spark =>
      import spark.implicits._
      spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
      val left = spark.range(0, 100000L, 1, 4).withColumn("k", ($"id" % 10)).repartition($"k")
      val right = spark.range(0, 20L, 1, 2)
      val df = left.crossJoin(right)
      val n = df.count()
      require(n == 100000L * 20L, s"expected ${100000L * 20L} rows, got $n")
      assertNotPipelined(df, "a shuffle read by a cartesian product must stay regular")
    }
  }

  test("a limit operator that builds a hidden shuffle in doExecute stays regular") {
    // CollectLimitExec/CollectTailExec/TakeOrderedAndProjectExec build a regular (pipelined=false)
    // shuffle inside doExecute, invisible to the plan walk. A flipped exchange below one of them
    // would sit under an unmaterialized regular boundary and the job would hard-fail at submission.
    // .collect() on a limit takes executeTake and dodges doExecute; a non-root position (feeding a
    // write) forces doExecute. Marking these operators blocking keeps the exchange below regular.
    withDeadline(90,
      "a limit operator's hidden shuffle made the job hard-fail: the exchange below it was " +
        "pipelined and landed under an unmaterialized regular boundary") { spark =>
      import spark.implicits._
      withTempDir { dir =>
        val out = new java.io.File(dir, "limit-out").getAbsolutePath
        val df = spark.range(0, 1000000L, 1, 4).withColumn("k", ($"id" % 100))
          .groupBy($"k").count().orderBy($"count").limit(5)
        // .write forces TakeOrderedAndProjectExec.doExecute (its hidden SinglePartition shuffle),
        // rather than the executeTake path .collect() would take.
        df.write.parquet(out)
        val readBack = spark.read.parquet(out).count()
        require(readBack == 5L, s"expected 5 rows written, got $readBack")
        assertNotPipelined(df, "an exchange below a hidden-shuffle limit op must stay regular")
      }
    }
  }
}

private object PipelinedShuffleSqlSuite {
  @volatile var started = new CountDownLatch(1)
  @volatile var release = new CountDownLatch(1)

  def waitForRelease(id: Long): Long = {
    started.countDown()
    require(release.await(30, TimeUnit.SECONDS), "Timed out waiting for concurrent action")
    id
  }
}

@ExtendedSQLTest
class DistributedPipelinedShuffleSuite extends SparkFunSuite
  with AdaptiveSparkPlanHelper with Eventually with SQLConfHelper {
  private def singleSource(
      partitions: Int,
      exchanges: Int,
      innerHint: String = "REPARTITION"): String = {
    val source = s"SELECT id, producer(id) AS writer FROM range(0, 20000, 1, $partitions)"
    val prefix = (1 until exchanges).foldLeft(source) { (input, salt) =>
      s"""SELECT id, producer(observe(writer, id, false)) AS writer FROM (
         |  SELECT /*+ $innerHint(2, bucket) */ id, writer, hash(writer, id, $salt) AS bucket
         |  FROM ($input))""".stripMargin
    }
    s"SELECT observe(writer, id, true) AS id FROM " +
      s"(SELECT /*+ REPARTITION(2, id) */ * FROM ($prefix))"
  }

  for (count <- Seq(2, 4)) {
    test(s"$count pipelined shuffles drain a remote row before the source finishes") {
      checkFullInput(singleSource(2, count), pipelinedExchanges = count)
    }
  }

  private val joinInputs = Seq(
    "right build" ->
      """SELECT /*+ SHUFFLE_HASH(b) */ observe(p.writer, p.id, true) AS id, b.id AS matched
        |FROM (SELECT id, producer(id) AS writer FROM range(0, 20000, 1, 2)) p
        |LEFT JOIN range(0, 100, 1, 2) b ON p.id % 101 = b.id""",
    "left build" ->
      """SELECT /*+ SHUFFLE_HASH(b) */ observe(p.writer, p.id, true) AS id, b.id AS matched
        |FROM range(0, 100, 1, 2) b RIGHT JOIN
        |  (SELECT id, producer(id) AS writer FROM range(0, 20000, 1, 2)) p
        |ON p.id % 101 = b.id""")

  joinInputs.foreach { case (name, sqlText) =>
    test(s"$name drains a remote row before the last producer finishes") {
      checkFullInput(sqlText.stripMargin, pipelinedExchanges = 1,
        rightBuild = name == "right build")
    }
  }

  private def withCluster(
      cores: Int,
      extraConf: Map[String, String] = Map.empty)(body: ClassicSparkSession => Unit): Unit = {
    val builder = ClassicSparkSession.builder().master(s"local-cluster[2,$cores,1536]")
      .appName(getClass.getSimpleName)
      .config("spark.executor.cores", cores.toString)
      .config("spark.executor.memory", "1g")
      .config("spark.scheduler.pipelinedGroup.slotCheck.enabled", "true")
      .config(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, "false")
      .config(SQLConf.SHUFFLE_PARTITIONS.key, "2")
      .config(SQLConf.DISTRIBUTED_PIPELINED_SHUFFLE_ENABLED.key, "true")
    extraConf.foreach { case (k, v) => builder.config(k, v) }
    val spark = builder.getOrCreate()
    try {
      val sc = spark.sparkContext
      eventually(timeout(60.seconds)) {
        val profile = sc.resourceProfileManager.defaultResourceProfile
        assert(sc.maxNumConcurrentTasks(profile) == 2 * cores)
      }
      body(spark)
    } finally {
      spark.stop()
    }
  }

  test("cluster batch and laptop flags together use the distributed transport for a file scan") {
    withCluster(2) { spark =>
      withTempDir { dir =>
        spark.conf.set(SQLConf.LOCAL_PIPELINED_SHUFFLE_ENABLED.key, true)
        val path = dir.toPath.resolve("input").toString
        val source = spark.range(0, 12, 1, 2)
        val writes = org.apache.spark.sql.QueryTest.withQueryExecutionsCaptured(spark) {
          source.repartition(2, source("id")).write.parquet(path)
        }
        val written = writes.flatMap(_.executedPlan.collect { case s: ShuffleExchangeExec => s })
        assert(written.nonEmpty && written.forall(!_.pipelined))
        val data = spark.read.parquet(path)
        val metric = SQLLastAttemptMetrics.createMetric(spark.sparkContext, "last row count")
        val counted = udf { id: Long =>
          metric.add(1)
          id
        }.asNondeterministic()
        val query = data.repartition(2, data("id")).select(counted(data("id")))
        val qe = query.queryExecution
        assert(qe.executedPlan.isInstanceOf[PipelinedShuffleResultExec])

        // Planning must not materialize FileSourceScanExec.inputRDD on regularPlan, so RDD /
        // partial-read consumers still publish scan driver metrics to the SQL UI store and run
        // with ordinary shuffle (the same boundary Spark Connect collectArrow and PySpark Arrow
        // collection take through executedPlan.execute()).
        var rddExecutionId = -1L
        val rddRows = SQLExecution.withNewExecutionId(qe, Some("rdd execute")) {
          rddExecutionId = spark.sparkContext.getLocalProperty(SQLExecution.EXECUTION_ID_KEY).toLong
          qe.executedPlan.execute().map(_.getLong(0)).collect().sorted
        }
        assert(rddRows.sameElements(0L until 12L))
        spark.sparkContext.listenerBus.waitUntilEmpty(30000)
        val Seq(regularExchange) = collect(qe.executedPlan) { case s: ShuffleExchangeExec => s }
        assert(!regularExchange.pipelined)
        assert(!regularExchange.shuffleDependency.isInstanceOf[PipelinedShuffleDependency[_, _, _]])
        val Seq(regularScan) = collect(qe.executedPlan) { case f: FileSourceScanExec => f }
        val uiMetrics = spark.sharedState.statusStore.executionMetrics(rddExecutionId)
        assert(uiMetrics.get(regularScan.metrics("numFiles").id).exists(_ != "0"))
        assert(uiMetrics.get(regularScan.metrics("filesSize").id).exists(_ != "0.0 B"))

        val iterDf = data.repartition(2, data("id"))
        val iterQe = iterDf.queryExecution
        assert(iterQe.executedPlan.isInstanceOf[PipelinedShuffleResultExec])
        var iterExecutionId = -1L
        val iterRows = SQLExecution.withNewExecutionId(iterQe, Some("executeToIterator")) {
          iterExecutionId =
            spark.sparkContext.getLocalProperty(SQLExecution.EXECUTION_ID_KEY).toLong
          iterQe.executedPlan.executeToIterator().map(_.getLong(0)).toList.sorted
        }
        assert(iterRows == (0L until 12L).toList)
        spark.sparkContext.listenerBus.waitUntilEmpty(30000)
        val Seq(iterScan) = collect(iterQe.executedPlan) { case f: FileSourceScanExec => f }
        val iterUiMetrics = spark.sharedState.statusStore.executionMetrics(iterExecutionId)
        assert(iterUiMetrics.get(iterScan.metrics("numFiles").id).exists(_ != "0"))
        assert(iterUiMetrics.get(iterScan.metrics("filesSize").id).exists(_ != "0.0 B"))

        spark.conf.set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, true)
        SQLExecution.withNewExecutionId(qe, Some("collect iterator")) {
          val (count, rows) = qe.executedPlan.executeCollectIterator()
          assert(count == 12 && rows.map(_.getLong(0)).toList.sorted == (0L until 12L))
          val id = spark.sparkContext.getLocalProperty(SQLExecution.EXECUTION_ID_KEY).toLong
          val executed = SQLExecution.getQueryExecution(id)
          assert(executed eq qe)
          assert(metric.lastAttemptValueForQueryExecution(executed).contains(12L))
          val Seq(exchange) = collect(executed.executedPlan) { case s: ShuffleExchangeExec => s }
          assert(exchange.shuffleDependency.isInstanceOf[PipelinedShuffleDependency[_, _, _]])
        }
        assert(metric.lastAttemptValueForDataset(query).contains(12L))
        assert(data.repartition(2, data("id")).queryExecution.executedPlan.nodeName ==
          "AdaptiveSparkPlan")
      }
    }
  }

  test("SPARK-63032: tail and take retain last-attempt metrics above the exchange") {
    withCluster(2) { spark =>
      for (tail <- Seq(true, false); enabled <- Seq(false, true)) {
        withSQLConf(SQLConf.DISTRIBUTED_PIPELINED_SHUFFLE_ENABLED.key -> enabled.toString) {
          val metric = SQLLastAttemptMetrics.createMetric(spark.sparkContext, "result rows")
          val counted = udf { id: Long =>
            metric.add(1)
            id
          }.asNondeterministic()
          val source = spark.range(0, 24, 1, 2)
          val df = source.repartition(2, source("id")).select(counted(source("id")))
          val qe = df.queryExecution
          val plan = qe.executedPlan
          assert(plan.isInstanceOf[PipelinedShuffleResultExec] == enabled)
          // Like tailToPython, submit the partial action on the original QueryExecution.
          val rows = SQLExecution.withNewExecutionId(qe) {
            if (tail) plan.executeTail(100) else plan.executeTake(100)
          }
          assert(rows.map(_.getLong(0)).sorted.sameElements(0L until 24L))
          assert(metric.lastAttemptValueForDataset(df) == Some(24L))
        }
      }
    }
  }

  test("concurrent collects preserve query identity and fall back when admission rejects") {
    withCluster(2) { spark =>
      withTempDir { dir =>
        val waiting = dir.toPath.resolve("waiting").toString
        val release = dir.toPath.resolve("release").toString
        val hold = udf { id: Long =>
          if (id == 0 && org.apache.spark.TaskContext.get().getLocalProperty("hold") == "true") {
            Files.createFile(Path.of(waiting))
            val deadline = 60.seconds.fromNow
            while (!Files.exists(Path.of(release)) && deadline.hasTimeLeft()) Thread.sleep(20)
            require(Files.exists(Path.of(release)))
          }
          id
        }.asNondeterministic()
        val source = spark.range(0, 1000, 1, 2)
        val df = source.repartition(2, source("id")).select(hold(source("id")))
        val owner = df.queryExecution
        assert(owner.executedPlan.isInstanceOf[PipelinedShuffleResultExec])
        // Delay the callbacks until both actions complete to exercise their plan snapshots.
        val allowCallbacks = new CountDownLatch(1)
        val observations = new java.util.concurrent.ConcurrentLinkedQueue[
          (QueryExecution, Boolean, Long)]()
        spark.listenerManager.register(new QueryExecutionListener {
          override def onFailure(name: String, qe: QueryExecution, e: Exception): Unit = ()
          override def onSuccess(name: String, qe: QueryExecution, nanos: Long): Unit = {
            require(allowCallbacks.await(60, TimeUnit.SECONDS))
            val plan = qe.executedPlan
            observations.add((qe, exists(plan) {
              case s: ShuffleExchangeExec => s.pipelined
              case _ => false
            }, collectFirst(plan) { case r: RangeExec => r.longMetric("numOutputRows").value }.get))
          }
        })
        val pool = Executors.newSingleThreadExecutor()
        try {
          val first = pool.submit(new Callable[Array[Long]] {
            override def call(): Array[Long] = {
              spark.sparkContext.setLocalProperty("hold", "true")
              df.collect().map(_.getLong(0)).sorted
            }
          })
          eventually(timeout(60.seconds)) { assert(Files.exists(Path.of(waiting))) }
          assert(df.collect().map(_.getLong(0)).sorted.sameElements(0L until 1000L))
          // Also exercise fallback after a join's regular build prefix has already materialized.
          val buildMetric = SQLLastAttemptMetrics.createMetric(spark.sparkContext, "build rows")
          val probeMetric = SQLLastAttemptMetrics.createMetric(spark.sparkContext, "probe rows")
          spark.udf.register("count_build", udf { id: Long => buildMetric.add(1); id }
            .asNondeterministic())
          spark.udf.register("count_probe", udf { id: Long => probeMetric.add(1); id }
            .asNondeterministic())
          val joinFallback = spark.sql(
            """SELECT /*+ SHUFFLE_HASH(b) */ p.id, b.id AS matched
              |FROM (SELECT count_probe(id) AS id FROM range(0, 8, 1, 2)) p
              |LEFT JOIN (SELECT count_build(id) AS id FROM range(0, 4, 1, 2)) b
              |ON p.id = b.id""".stripMargin)
          val joinOwner = joinFallback.queryExecution
          assert(joinOwner.executedPlan.isInstanceOf[PipelinedShuffleResultExec])
          val joinRows = joinFallback.collect().sortBy(_.getLong(0))
          assert(joinRows.map(_.getLong(0)).sameElements(0L until 8L))
          assert(joinRows.take(4).forall(r => r.getLong(0) == r.getLong(1)))
          assert(joinRows.drop(4).forall(_.isNullAt(1)))
          // The build prefix ran once before suffix rejection and was reused by regular fallback.
          assert(buildMetric.value == 4L)
          assert(buildMetric.lastAttemptValueForDataset(joinFallback).contains(4L))
          assert(probeMetric.lastAttemptValueForDataset(joinFallback).contains(8L))

          Files.createFile(Path.of(release))
          assert(first.get(60, TimeUnit.SECONDS).sameElements(0L until 1000L))
          allowCallbacks.countDown()
          spark.sparkContext.listenerBus.waitUntilEmpty(30000)
          assert(observations.size() == 3)
          assert(observations.remove() == ((owner, false, 1000L)))
          assert(observations.remove() == ((joinOwner, false, 8L)))
          assert(observations.remove() == ((owner, true, 1000L)))
          assert(collectFirst(owner.executedPlan) {
            case r: RangeExec => r.longMetric("numOutputRows").value
          }.contains(1000L))
          assert(collect(joinOwner.executedPlan) {
            case r: RangeExec => r.longMetric("numOutputRows").value
          } == Seq(8L, 4L))
        } finally {
          allowCallbacks.countDown()
          Files.writeString(Path.of(release), "")
          pool.shutdownNow()
        }
      }
    }
  }

  test("broadcast hash joins read a pipelined probe with empty and nonempty builds") {
    withCluster(2) { spark =>
      @volatile var executed = Seq.empty[ShuffleExchangeExec]
      spark.listenerManager.register(new QueryExecutionListener {
        override def onSuccess(name: String, qe: QueryExecution, nanos: Long): Unit =
          executed = collect(qe.executedPlan) { case s: ShuffleExchangeExec => s }
        override def onFailure(name: String, qe: QueryExecution, error: Exception): Unit = ()
      })
      for {
        codegen <- Seq(false, true)
        predicate <- Seq("true", "spark_partition_id() < 0")
        buildOnLeft <- Seq(false, true)
        join <- Seq("INNER", if (buildOnLeft) "RIGHT OUTER" else "LEFT OUTER")
      } {
        spark.conf.set(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key, codegen)
        val probe = "(SELECT id % 7 k, count(*) n FROM range(0, 2000, 1, 2) GROUP BY id % 7) a"
        val build = s"(SELECT id FROM range(0, 3, 1, 2) WHERE $predicate) b"
        val inputs = if (buildOnLeft) s"$build $join JOIN $probe" else s"$probe $join JOIN $build"
        val sql = s"SELECT /*+ BROADCAST(b) */ a.k, a.n, b.id FROM $inputs ON a.k = b.id"
        spark.conf.set(SQLConf.DISTRIBUTED_PIPELINED_SHUFFLE_ENABLED.key, false)
        val expected = spark.sql(sql).collect().map(_.toString).sorted.toSeq
        spark.conf.set(SQLConf.DISTRIBUTED_PIPELINED_SHUFFLE_ENABLED.key, true)
        val df = spark.sql(sql)
        val root = df.queryExecution.executedPlan.asInstanceOf[PipelinedShuffleResultExec]
        assert(root.exchangeIds.size == 1)
        assert(df.collect().map(_.toString).sorted.toSeq == expected)
        spark.sparkContext.listenerBus.waitUntilEmpty(30000)
        assert(executed.size == 1 && executed.head.pipelined)
        if (codegen || expected.nonEmpty) {
          assert(executed.head.initializedShuffleId.isDefined)
        } else {
          assert(executed.head.initializedShuffleId.isEmpty)
        }
        assert(df.take(1).length == expected.take(1).length)
      }
    }
  }

  test("an empty interpreted broadcast hash join skips expressions on its pipelined probe") {
    withCluster(2) { spark =>
      spark.conf.set(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key, false)
      val sql =
        """SELECT /*+ BROADCAST(b) */ a.k, a.n FROM (
          | SELECT id % 7 k, count(*) n FROM range(0, 2000, 1, 2) GROUP BY id % 7
          | HAVING IF(spark_partition_id() >= 0, cast(raise_error('probe read') as boolean), true)
          |) a JOIN (SELECT id FROM range(0, 3, 1, 2) WHERE spark_partition_id() < 0) b
          | ON a.k = b.id""".stripMargin
      for (enabled <- Seq(false, true)) {
        spark.conf.set(SQLConf.DISTRIBUTED_PIPELINED_SHUFFLE_ENABLED.key, enabled)
        val df = spark.sql(sql)
        if (enabled) {
          assert(df.queryExecution.executedPlan.asInstanceOf[PipelinedShuffleResultExec]
            .exchangeIds.size == 1)
        }
        assert(df.collect().isEmpty)
      }
    }
  }

  test("FILE sort keys keep a two-partition Top-N join regular") {
    withTempDir { dir =>
      (0 until 8).foreach(i => Files.writeString(dir.toPath.resolve(s"$i.txt"), s"$i"))
      withCluster(2, Map(SQLConf.FILE_TYPE_ENABLED.key -> "true")) { spark =>
        val sqlText =
          s"""SELECT /*+ SHUFFLE_HASH(b) */ a.id, b.id AS matched
             |FROM range(0,8,1,2) a LEFT JOIN range(0,4,1,2) b ON a.id % 5 = b.id
             |ORDER BY CAST(CAST(named_struct('uri', concat('${dir.toURI}', a.id, '.txt'),
             |  'offset', CAST(NULL AS BIGINT), 'size', CAST(NULL AS BIGINT),
             |  'content_type', CAST(NULL AS STRING), 'checksum', CAST(NULL AS STRING))
             |  AS FILE) AS STRING), a.id LIMIT 3""".stripMargin
        for (enabled <- Seq(false, true)) {
          withSQLConf(SQLConf.DISTRIBUTED_PIPELINED_SHUFFLE_ENABLED.key -> enabled.toString) {
            val df = spark.sql(sqlText)
            assert(df.collect().toSeq == Seq(Row(0L, 0L), Row(1L, 1L), Row(2L, 2L)))
            val top = df.queryExecution.executedPlan.asInstanceOf[TakeOrderedAndProjectExec]
            assert(top.sortOrderReadsFile && top.child.outputPartitioning.numPartitions == 2)
          }
        }
      }
    }
  }

  test("loss of a verified prefix before admission retries once with fresh regular exchanges") {
    withCluster(2) { spark =>
      val tracker = spark.sparkContext.env.mapOutputTracker.asInstanceOf[MapOutputTrackerMaster]
      val qe = spark.sql(
        """SELECT /*+ SHUFFLE_HASH(b) */ a.id, b.id AS matched
          |FROM range(0,8,1,2) a LEFT JOIN range(0,4,1,2) b ON a.id % 5 = b.id""".stripMargin)
        .queryExecution
      val root = qe.executedPlan.asInstanceOf[PipelinedShuffleResultExec]
      var attempts = 0
      var lostId = -1
      var rejection: SparkException = null
      val rows = SQLExecution.withNewExecutionId(qe) {
        root.collectWithPlan { plan =>
          attempts += 1
          val exchanges = plan.collect { case s: ShuffleExchangeExec => s }
          assert(exchanges.size == 2)
          if (attempts == 1) {
            assert(exchanges.count(_.pipelined) == 1)
            lostId = exchanges.find(!_.pipelined).get.shuffleId
            assert(tracker.getNumAvailableOutputs(lostId) == 2)
            tracker.unregisterAllMapAndMergeOutput(lostId)
            assert(tracker.getNumAvailableOutputs(lostId) == 0)
            rejection = intercept[SparkException](plan.executeCollectPublic())
            throw rejection
          } else {
            assert(exchanges.forall(s => !s.pipelined && s.shuffleId != lostId))
          }
          plan.executeCollectPublic()
        }
      }
      assert(attempts == 2)
      assert(rows.sortBy(_.getLong(0)).toSeq == (0L until 8L).map { i =>
        Row(i, if (i % 5 == 4) null else i % 5)
      })

      // Neither the same rejection with intact outputs nor an unrelated failure coinciding
      // with output loss is retryable.
      for (error <- Seq(rejection, new SparkException("unrelated failure"))) {
        val thrown = intercept[SparkException] {
          SQLExecution.withNewExecutionId(qe) {
            root.collectWithPlan { plan =>
              attempts += 1
              val prefix = plan.collectFirst { case s: ShuffleExchangeExec if !s.pipelined => s }
              if (error ne rejection) tracker.unregisterAllMapAndMergeOutput(prefix.get.shuffleId)
              throw error
            }
          }
        }
        assert(thrown eq error)
      }
      assert(attempts == 4)
    }
  }

  test("chained joins materialize regular prefixes before admitting one pipelined probe") {
    withCluster(2) { spark =>
      val sc = spark.sparkContext
      val df = withSQLConf(SQLConf.LEAF_NODE_DEFAULT_PARALLELISM.key -> "2") {
        val query = spark.sql(
          """SELECT /*+ SHUFFLE_HASH(c) */ p.id, p.matched, c.k
            |FROM (SELECT /*+ SHUFFLE_HASH(b) */ a.id, b.id AS matched
            |      FROM range(8) a LEFT JOIN range(4) b ON a.id % 5 = b.id) p
            |LEFT JOIN (SELECT id % 3 AS k, count(*) AS n FROM range(7)
            |           GROUP BY id % 3) c ON p.id = c.n""".stripMargin)
        assert(query.queryExecution.executedPlan.isInstanceOf[PipelinedShuffleResultExec])
        query
      }
      sc.setJobGroup("chained", "materialize regular prefixes and collect")
      val rows = try {
        withSQLConf(SQLConf.LEAF_NODE_DEFAULT_PARALLELISM.key -> "3") {
          df.collect().sortBy(r => (r.getLong(0), r.getAs[Long](2)))
        }
      } finally {
        sc.clearJobGroup()
      }
      assert(rows.toSeq == Seq(
        Row(0L, 0L, null), Row(1L, 1L, null), Row(2L, 2L, 1L), Row(2L, 2L, 2L),
        Row(3L, 3L, 0L), Row(4L, null, null), Row(5L, 0L, null), Row(6L, 1L, null),
        Row(7L, 2L, null)))
      sc.listenerBus.waitUntilEmpty(30000)
      val plan = df.queryExecution.executedPlan
      val exchanges = collect(plan) { case s: ShuffleExchangeExec => s }
      assert(exchanges.count(_.pipelined) == 1)
      assert(exchanges.count(!_.pipelined) == 4)
      assert(collect(plan) { case r: RangeExec => r.numSlices } == Seq(2, 2, 2))
      // Four separate map-stage jobs, including the aggregate below c's build shuffle,
      // followed by one job for the pipelined producer and result stage together.
      assert(sc.statusTracker.getJobIdsForGroup("chained").length == 5)
    }
  }

  test("cancelJobGroup during prefix materialization never submits the pipelined suffix") {
    withCluster(2) { spark =>
      withTempDir { dir =>
        val sc = spark.sparkContext
        val marker = dir.toPath.resolve("build-started").toString
        spark.udf.register("hold_build", udf { id: Long =>
          if (id == 0L) {
            Files.createFile(Path.of(marker))
            val deadline = 60.seconds.fromNow
            while (!TaskContext.get().isInterrupted() && deadline.hasTimeLeft()) {
              Thread.sleep(20)
            }
          }
          id
        }.asNondeterministic())
        val df = spark.sql(
          """SELECT /*+ SHUFFLE_HASH(b) */ a.id, b.id
            |FROM range(0, 8, 1, 2) a LEFT JOIN
            |  (SELECT hold_build(id) AS id FROM range(0, 4, 1, 2)) b ON a.id = b.id""".stripMargin)
        val plan = df.queryExecution.executedPlan
        assert(plan.isInstanceOf[PipelinedShuffleResultExec])
        val pool = Executors.newSingleThreadExecutor()
        try {
          val result = pool.submit(new Callable[SparkException] {
            override def call(): SparkException = {
              sc.setJobGroup("prefix", "cancel a shuffle map stage")
              try intercept[SparkException](df.collect()) finally sc.clearJobGroup()
            }
          })
          eventually(timeout(60.seconds)) { assert(Files.exists(Path.of(marker))) }
          sc.cancelJobGroup("prefix")
          assert(result.get(15, TimeUnit.SECONDS).getCondition == "SPARK_JOB_CANCELLED")
          sc.listenerBus.waitUntilEmpty(30000)
          assert(sc.statusTracker.getJobIdsForGroup("prefix").length == 1)
          val exchanges = collect(plan) { case s: ShuffleExchangeExec => s }
          val tracker = sc.env.mapOutputTracker.asInstanceOf[MapOutputTrackerMaster]
          val streaming = sc.env.streamingShuffleOutputTracker.get
            .asInstanceOf[StreamingShuffleOutputTrackerMaster]
          assert(exchanges.size == 2 && exchanges.count(_.pipelined) == 1)
          assert(exchanges.forall(_.initializedShuffleId.isDefined))
          assert(!exchanges.exists(s => tracker.containsShuffle(s.shuffleId) ||
            streaming.containsShuffle(s.shuffleId)))
        } finally {
          pool.shutdownNow()
        }
      }
    }
  }

  private def checkFullInput(
      sqlText: String,
      pipelinedExchanges: Int,
      rightBuild: Boolean = false): Unit = {
    withTempDir { dir =>
      val marker = dir.toPath.resolve("remote-reader").toString
      withCluster(pipelinedExchanges + 1) { spark =>
        val sc = spark.sparkContext
        // The writer cannot finish until a different executor decodes a row.
        val writer = udf { (id: Long) =>
          if (id == 19999) {
            val deadline = 60.seconds.fromNow
            while (!Files.exists(Path.of(marker)) && deadline.hasTimeLeft()) Thread.sleep(20)
            require(Files.exists(Path.of(marker)), "remote reader did not consume an early row")
          }
          SparkEnv.get.executorId
        }.asNondeterministic()
        val reader = udf { (producer: String, id: Long, isFinal: Boolean) =>
          if (isFinal && id == 0 && Files.deleteIfExists(Path.of(marker + ".fail"))) {
            throw new IllegalStateException("injected reader failure")
          }
          val executor = SparkEnv.get.executorId
          if (producer != executor && !Files.exists(Path.of(marker))) {
            Files.writeString(Path.of(marker), s"$producer -> $executor, row $id")
          }
          id
        }.asNondeterministic()
        spark.udf.register("producer", writer)
        spark.udf.register("observe", reader)
        @volatile var observed: Seq[ShuffleExchangeExec] = Nil
        spark.listenerManager.register(new QueryExecutionListener {
          override def onSuccess(name: String, qe: QueryExecution, nanos: Long): Unit =
            observed = collect(qe.executedPlan) { case s: ShuffleExchangeExec => s }
          override def onFailure(name: String, qe: QueryExecution, error: Exception): Unit =
            observed = collect(qe.executedPlan) { case s: ShuffleExchangeExec => s }
        })
        val query = spark.sql(sqlText)
        sc.setJobGroup("full-input", "materialize prefixes and run the pipelined group")
        val actual = query.collect().sortBy(_.getLong(0))
        sc.clearJobGroup()
        sc.listenerBus.waitUntilEmpty(30000)
        // A join submits its regular build separately, never as part of the pipelined group.
        val expectedJobs = if (pipelinedExchanges == 1) 2 else 1
        assert(sc.statusTracker.getJobIdsForGroup("full-input").length == expectedJobs)
        assert(actual.iterator.map(_.getLong(0)).sameElements(0L until 20000L))
        if (pipelinedExchanges == 1) {
          assert(observed.size == 2)
          actual.zipWithIndex.foreach { case (row, id) =>
            if (id % 101 == 100) assert(row.isNullAt(1)) else assert(row.getLong(1) == id % 101)
          }
        } else {
          assert(observed.size == pipelinedExchanges)
        }
        val active = observed.filter(_.pipelined)
        assert(active.size == pipelinedExchanges)
        val tracker = SparkEnv.get.streamingShuffleOutputTracker.get
          .asInstanceOf[StreamingShuffleOutputTrackerMaster]
        active.foreach { exchange =>
          assert(exchange.shuffleDependency.isInstanceOf[PipelinedShuffleDependency[_, _, _]])
          assert(!tracker.containsShuffle(exchange.shuffleId))
        }
        info(s"Shuffles ${active.map(_.shuffleId)}: ${Files.readString(Path.of(marker))}")
        if (pipelinedExchanges == 2 || rightBuild) {
          val fail = Files.createFile(Path.of(marker + ".fail"))
          val error = intercept[SparkException](query.collect())
          checkError(
            exception = error,
            condition = "FAILED_EXECUTE_UDF",
            parameters = Map(
              "functionName" -> "`observe.*",
              "signature" -> "string, bigint, boolean",
              "result" -> "bigint",
              "reason" -> "java.lang.IllegalStateException: injected reader failure"),
            matchPVals = true)
          assert(!Files.exists(fail))
          sc.listenerBus.waitUntilEmpty(30000)
          val failed = observed.filter(_.pipelined).map(_.shuffleId)
          assert(failed.size == pipelinedExchanges && !failed.exists(tracker.containsShuffle))
          assert(query.collect().sortBy(_.getLong(0)).sameElements(actual))
          sc.listenerBus.waitUntilEmpty(30000)
          val retried = observed.filter(_.pipelined).map(_.shuffleId)
          assert(retried.size == pipelinedExchanges && retried.intersect(failed).isEmpty)
          assert(!retried.exists(tracker.containsShuffle))
        }
        if (pipelinedExchanges == 2) {
          for ((sql, expectedReason) <- Seq(
              (singleSource(3, 2),
                "estimated stage widths [3, 2, 2] (7 tasks) exceed 6 task slots"),
              (singleSource(2, 2, "REPARTITION_BY_RANGE"),
                "unsupported shuffle partitioning RangePartitioning"))) {
            val skipLogs = new LogAppender(expectedReason)
            skipLogs.setThreshold(Level.DEBUG)
            var fallback: org.apache.spark.sql.DataFrame = null
            withLogAppender(
              skipLogs,
              loggerNames = Seq(classOf[DistributedPipelinedShuffle].getName),
              level = Some(Level.DEBUG)) {
              fallback = spark.sql(sql)
              fallback.queryExecution.executedPlan
            }
            assert(!skipLogs.loggingEvents.exists(_.getLevel.isMoreSpecificThan(Level.INFO)))
            assert(skipLogs.loggingEvents.exists { e =>
              e.getLevel == Level.DEBUG &&
                e.getMessage.getFormattedMessage.contains(
                  s"Skipping distributed pipelined shuffle: $expectedReason.")
            })
            assert(!fallback.queryExecution.executedPlan.treeString.contains(
              "batchPipelinedCandidate=true"))
            assert(fallback.collect().sortBy(_.getLong(0)).sameElements(actual))
            sc.listenerBus.waitUntilEmpty(30000)
            assert(observed.size == 2 && !observed.exists(_.pipelined))
          }
        }

        val top = query.orderBy("id").limit(3)
        val qe = top.queryExecution
        assert(qe.withRegularShuffle eq qe)
        assert(top.toLocalIterator().next().getLong(0) == 0L)
        sc.listenerBus.waitUntilEmpty(30000)
        assert(observed.nonEmpty && !observed.exists(_.pipelined))
        assert(top.take(1).head.getLong(0) == 0L)
        assert(top.collect().map(_.getLong(0)).toSeq == Seq(0L, 1L, 2L))
        sc.listenerBus.waitUntilEmpty(30000)
        assert(observed.count(_.pipelined) == pipelinedExchanges)

        if (rightBuild) {
          val broadcast = spark.sql(
            """SELECT /*+ REPARTITION(2, id) */ id, matched FROM (
              |  SELECT /*+ BROADCAST(b) */ a.id, b.id AS matched FROM range(0, 8, 1, 2) a
              |  LEFT JOIN range(0, 4, 1, 2) b ON a.id = b.id)""".stripMargin)
          val broadcastPlan = broadcast.queryExecution.executedPlan
          assert(exists(broadcastPlan)(_.isInstanceOf[BroadcastHashJoinExec]))
          val rows = broadcast.collect().sortBy(_.getLong(0))
          assert(rows.map(_.getLong(0)).toSeq == (0L until 8L))
          assert(rows.take(4).forall(r => r.getLong(0) == r.getLong(1)))
          assert(rows.drop(4).forall(_.isNullAt(1)))
          sc.listenerBus.waitUntilEmpty(30000)
          assert(observed.size == 1 && observed.head.pipelined)

          val reused = spark.sql("SELECT /*+ MERGE(a, b) */ a.id FROM range(0, 8, 1, 2) a " +
            "JOIN range(0, 8, 1, 2) b ON a.id % 17 = b.id % 17")
          assert(exists(reused.queryExecution.executedPlan)(_.isInstanceOf[ReusedExchangeExec]))
          assert(!reused.queryExecution.executedPlan.treeString.contains(
            "batchPipelinedCandidate=true"))
          assert(reused.collect().map(_.getLong(0)).sorted.toSeq == (0L until 8L))
          sc.listenerBus.waitUntilEmpty(30000)
          assert(observed.nonEmpty && !observed.exists(_.pipelined))

          val inner = spark.sql("SELECT /*+ SHUFFLE_HASH(b) */ a.id FROM range(0, 8, 1, 2) a " +
            "JOIN range(0, 4, 1, 2) b ON a.id % 5 = b.id")
          val innerPlan = inner.queryExecution.executedPlan
          assert(collect(innerPlan) { case s: ShuffleExchangeExec => s }.size == 2)
          assert(!innerPlan.isInstanceOf[PipelinedShuffleResultExec])
          assert(!innerPlan.treeString.contains("batchPipelinedCandidate=true"))

          // The merge join has an empty buffered partition. Its streamed sort must still drain
          // every row. The aggregate's input shuffle and the join sibling are ordinary prefixes.
          for (codegen <- Seq(true, false)) {
            spark.conf.set(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key, codegen)
            val nested = spark.sql(
              """SELECT /*+ MERGE(p, b) */ p.k
                |FROM (SELECT id % 7 AS k, COUNT(*) AS n FROM range(0, 20, 1, 2)
                |      GROUP BY id % 7) p
                |JOIN range(3, 4, 1, 2) b ON p.n = b.id
                |ORDER BY p.k DESC LIMIT 3""".stripMargin)
            assert(nested.collect().map(_.getLong(0)).toSeq == Seq(5L, 4L, 3L))
            sc.listenerBus.waitUntilEmpty(30000)
            assert(observed.size >= 3)
            assert(observed.count(_.pipelined) == 1)
          }
          spark.conf.unset(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key)
        }
        spark.conf.set(SQLConf.DISTRIBUTED_PIPELINED_SHUFFLE_ENABLED.key, false)
        assert(query.collect().sortBy(_.getLong(0)).sameElements(actual))
        sc.listenerBus.waitUntilEmpty(30000)
        assert(observed.count(_.pipelined) == pipelinedExchanges)
        assert(spark.sql(sqlText).collect().sortBy(_.getLong(0)).sameElements(actual))
        sc.listenerBus.waitUntilEmpty(30000)
        assert(observed.nonEmpty && !observed.exists(_.pipelined))
      }
    }
  }

  test("allowed unary boundary operators match ordinary shuffle results") {
    withCluster(2) { spark =>
      import spark.implicits._
      @volatile var observed: Seq[ShuffleExchangeExec] = Nil
      spark.listenerManager.register(new QueryExecutionListener {
        override def onSuccess(name: String, qe: QueryExecution, nanos: Long): Unit =
          observed = collect(qe.executedPlan) { case s: ShuffleExchangeExec => s }
        override def onFailure(name: String, qe: QueryExecution, e: Exception): Unit = ()
      })

      def verifyMatchesOrdinaryShuffle(
          buildDf: () => org.apache.spark.sql.DataFrame,
          sortKey: Row => Seq[Any]): Unit = {
        spark.conf.set(SQLConf.DISTRIBUTED_PIPELINED_SHUFFLE_ENABLED.key, true)
        val pipelinedDf = buildDf()
        assert(pipelinedDf.queryExecution.executedPlan.isInstanceOf[PipelinedShuffleResultExec])
        val pipelinedRows = pipelinedDf.collect()
        spark.sparkContext.listenerBus.waitUntilEmpty(30000)
        assert(observed.nonEmpty && observed.forall(_.pipelined))

        spark.conf.set(SQLConf.DISTRIBUTED_PIPELINED_SHUFFLE_ENABLED.key, false)
        val regularDf = buildDf()
        assert(!regularDf.queryExecution.executedPlan.isInstanceOf[PipelinedShuffleResultExec])
        val regularRows = regularDf.collect()
        assert(pipelinedRows.sortBy(row => sortKey(row).toString).toSeq ===
          regularRows.sortBy(row => sortKey(row).toString).toSeq)
      }

      // 1. HashAggregateExec (partial aggregate -> hash exchange -> final aggregate).
      verifyMatchesOrdinaryShuffle(
        () => spark.range(0, 500, 1, 2)
          .select(($"id" % 11).as("k"), ($"id" * 3).as("v"))
          .groupBy("k")
          .agg(count("*").as("cnt"), sum("v").as("total"), max("v").as("mx")),
        r => Seq(r.getLong(0)))

      // 2. WindowExec + SortExec over a hash exchange.
      val winSpec = Window.partitionBy($"k").orderBy($"id")
      verifyMatchesOrdinaryShuffle(
        () => spark.range(0, 200, 1, 2)
          .select($"id", ($"id" % 7).as("k"), ($"id" + 5).as("v"))
          .withColumn("running_sum", sum($"v").over(winSpec)),
        r => Seq(r.getLong(0)))

      // 3. ExpandExec via ROLLUP (Expand -> partial aggregate -> hash exchange -> final aggregate).
      verifyMatchesOrdinaryShuffle(
        () => spark.range(0, 300, 1, 2)
          .select(($"id" % 5).as("k1"), ($"id" % 3).as("k2"), $"id".as("v"))
          .rollup("k1", "k2")
          .agg(count("*").as("cnt"), sum("v").as("total")),
        r => Seq(Option(r.get(0)), Option(r.get(1))))

      // 4. Non-codegen ProjectExec reuses a single UnsafeRow buffer across rows; verify
      // StreamingShuffleWriter serializes each row before advancing the iterator.
      spark.conf.set(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key, false)
      try {
        verifyMatchesOrdinaryShuffle(
          () => spark.range(0, 400, 1, 2)
            .select(($"id" % 9).as("k"), org.apache.spark.sql.functions.concat(
              org.apache.spark.sql.functions.lit("row-"), $"id".cast("string")).as("payload"))
            .repartition(2, $"k"),
          r => Seq(r.getString(1)))
      } finally {
        spark.conf.set(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key, true)
      }
    }
  }

  test("cancelJobGroup cleans up pipelined shuffles and stops blocked writer tasks") {
    val backpressureConf = Map(
      config.STREAMING_SHUFFLE_READER_MAX_MEMORY.key -> "65536",
      config.STREAMING_SHUFFLE_WRITER_MAX_MEMORY.key -> "262144")
    withCluster(2, backpressureConf) { spark =>
      withTempDir { dir =>
        import spark.implicits._
        val sc = spark.sparkContext
        val tracker = SparkEnv.get.streamingShuffleOutputTracker.get
          .asInstanceOf[StreamingShuffleOutputTrackerMaster]
        val readerEntered = dir.toPath.resolve("reader-entered").toString
        val releaseReader = dir.toPath.resolve("release-reader").toString
        val payload = "x" * 4096
        // Ignore task interruption until `releaseReader` exists so blocked producers must exit
        // StreamingShuffleWriter.newBuffer on their own when cancelJobGroup runs.
        val holdReader = udf { (id: Long, s: String) =>
          val tc = TaskContext.get()
          if (tc.partitionId() == 0 && !Files.exists(Path.of(readerEntered))) {
            Files.createFile(Path.of(readerEntered))
            val deadline = 60.seconds.fromNow
            while (!Files.exists(Path.of(releaseReader)) && deadline.hasTimeLeft()) {
              Thread.sleep(20)
            }
          }
          id + s.length
        }.asNondeterministic()

        @volatile var failedExchanges: Seq[ShuffleExchangeExec] = Nil
        @volatile var succeededExchanges: Seq[ShuffleExchangeExec] = Nil
        spark.listenerManager.register(new QueryExecutionListener {
          override def onSuccess(name: String, qe: QueryExecution, nanos: Long): Unit =
            succeededExchanges = collect(qe.executedPlan) { case s: ShuffleExchangeExec => s }
          override def onFailure(name: String, qe: QueryExecution, e: Exception): Unit =
            failedExchanges = collect(qe.executedPlan) { case s: ShuffleExchangeExec => s }
        })

        // Enough 4 KiB rows under the 64 KiB / 256 KiB streaming memory caps that both producers
        // exhaust network buffer permits and park in StreamingShuffleWriter.newBuffer.
        val df = spark.range(0, 20000, 1, 2)
          .select($"id", org.apache.spark.sql.functions.lit(payload).as("p"))
          .repartition(2, $"id")
          .select(holdReader($"id", $"p"))

        val pool = Executors.newSingleThreadExecutor()
        try {
          val cancelledFuture = pool.submit(new Callable[SparkException] {
            override def call(): SparkException = {
              sc.setJobGroup("cancel-pipelined", "cancel blocked pipelined collect")
              try {
                intercept[SparkException](df.collect())
              } finally {
                sc.clearJobGroup()
              }
            }
          })
          eventually(timeout(60.seconds)) {
            assert(Files.exists(Path.of(readerEntered)))
            assert(sc.statusTracker.getExecutorInfos.map(_.numRunningTasks()).sum >= 3)
          }
          Thread.sleep(250)
          assert(sc.statusTracker.getExecutorInfos.map(_.numRunningTasks()).sum >= 3)
          sc.cancelJobGroup("cancel-pipelined")

          val cancelErr = cancelledFuture.get(15, TimeUnit.SECONDS)
          assert(cancelErr.getCondition == "SPARK_JOB_CANCELLED")
          sc.listenerBus.waitUntilEmpty(30000)

          val cancelledIds = failedExchanges.filter(_.pipelined).map(_.shuffleId)
          assert(cancelledIds.nonEmpty && !cancelledIds.exists(tracker.containsShuffle))
          // Both blocked producers must exit StreamingShuffleWriter.newBuffer even while the held
          // reader UDF has not been released yet.
          eventually(timeout(10.seconds)) {
            assert(sc.statusTracker.getExecutorInfos.map(_.numRunningTasks()).sum <= 1)
          }

          // While the cancelled UDF still holds 1 of the 4 slots, a new 4-slot collect in another
          // job group must not be admitted onto 3 cores and stall; it falls back to ordinary
          // shuffle on the 3 free cores and finishes promptly.
          val whileHeld = spark.range(0, 500, 1, 2).repartition(2, $"id")
          val whileHeldFuture = pool.submit(new Callable[Array[Long]] {
            override def call(): Array[Long] = whileHeld.collect().map(_.longValue()).sorted
          })
          assert(whileHeldFuture.get(15, TimeUnit.SECONDS).sameElements(0L until 500L))
          sc.listenerBus.waitUntilEmpty(30000)
          assert(succeededExchanges.nonEmpty && !succeededExchanges.exists(_.pipelined))

          Files.createFile(Path.of(releaseReader))
          eventually(timeout(10.seconds)) {
            assert(sc.statusTracker.getExecutorInfos.map(_.numRunningTasks()).sum == 0)
          }

          val followUp = spark.range(0, 500, 1, 2).repartition(2, $"id")
          val followUpFuture = pool.submit(new Callable[Array[Long]] {
            override def call(): Array[Long] = followUp.collect().map(_.longValue()).sorted
          })
          assert(followUpFuture.get(15, TimeUnit.SECONDS).sameElements(0L until 500L))
          sc.listenerBus.waitUntilEmpty(30000)
          assert(succeededExchanges.nonEmpty && succeededExchanges.forall(_.pipelined))
        } finally {
          Files.writeString(Path.of(releaseReader), "")
          pool.shutdownNow()
        }
      }
    }
  }

  test("executor loss and shuffle fetch failure fall back to ordinary shuffle") {
    val backpressureConf = Map(
      config.STREAMING_SHUFFLE_READER_MAX_MEMORY.key -> "65536",
      config.STREAMING_SHUFFLE_WRITER_MAX_MEMORY.key -> "262144")
    withCluster(2, backpressureConf) { spark =>
      withTempDir { dir =>
        import spark.implicits._
        val sc = spark.sparkContext
        val tracker = SparkEnv.get.streamingShuffleOutputTracker.get
          .asInstanceOf[StreamingShuffleOutputTrackerMaster]
        @volatile var lastExchanges: Seq[ShuffleExchangeExec] = Nil
        spark.listenerManager.register(new QueryExecutionListener {
          override def onSuccess(name: String, qe: QueryExecution, nanos: Long): Unit =
            lastExchanges = collect(qe.executedPlan) { case s: ShuffleExchangeExec => s }
          override def onFailure(name: String, qe: QueryExecution, e: Exception): Unit = ()
        })

        // 1. Fetch failure on a pipelined group member falls back to ordinary shuffle.
        val injectFetchFailure = dir.toPath.resolve("inject-fetch-failure").toString
        Files.createFile(Path.of(injectFetchFailure))
        val failFetchOnce = udf { id: Long =>
          if (id == 0 && Files.deleteIfExists(Path.of(injectFetchFailure))) {
            throw new FetchFailedException(
              SparkEnv.get.blockManager.blockManagerId, 0, 0L, 0, 0, "simulated fetch failure")
          }
          id
        }.asNondeterministic()

        val fetchDf = spark.range(0, 400, 1, 2)
          .repartition(2, $"id")
          .select(failFetchOnce($"id"))
        val fetchLogs = new LogAppender("fetch failure fallback")
        var fetchRows = Array.empty[Long]
        withLogAppender(
          fetchLogs,
          loggerNames = Seq(classOf[PipelinedShuffleResultExec].getName),
          level = Some(Level.INFO)) {
          fetchRows = fetchDf.collect().map(_.getLong(0)).sorted
        }
        assert(fetchRows.sameElements(0L until 400L))
        sc.listenerBus.waitUntilEmpty(30000)
        assert(lastExchanges.nonEmpty && !lastExchanges.exists(_.pipelined))
        assert(fetchLogs.loggingEvents.exists { e =>
          e.getLevel == Level.INFO &&
            e.getMessage.getFormattedMessage.contains(
              "Falling back to ordinary shuffle for SQL execution") &&
            e.getMessage.getFormattedMessage.contains("executor loss or shuffle fetch failure")
        })

        // 2. Losing an executor while producers are actively blocked on backpressure (so surviving
        // peers observe broken streaming connections before ExecutorLostFailure arrives) still
        // falls back to ordinary shuffle and finishes on the surviving executor.
        val execMarker = dir.toPath.resolve("running-executor").toString
        val payload = "y" * 4096
        val holdForKill = udf { (id: Long, s: String) =>
          val tc = TaskContext.get()
          val execId = SparkEnv.get.executorId
          if (tc.partitionId() == 0 && !Files.exists(Path.of(execMarker))) {
            Files.writeString(Path.of(execMarker), execId)
            val deadline = 60.seconds.fromNow
            while (deadline.hasTimeLeft()) {
              Thread.sleep(50)
            }
          }
          id + (s.length - 4096)
        }.asNondeterministic()

        val lossDf = spark.range(0, 20000, 1, 2)
          .select($"id", org.apache.spark.sql.functions.lit(payload).as("p"))
          .repartition(2, $"id")
          .select(holdForKill($"id", $"p"))
        val pool = Executors.newSingleThreadExecutor()
        try {
          val killer = pool.submit(new Runnable {
            override def run(): Unit = {
              eventually(timeout(60.seconds)) {
                assert(Files.exists(Path.of(execMarker)))
                assert(sc.statusTracker.getExecutorInfos.map(_.numRunningTasks()).sum >= 3)
              }
              Thread.sleep(250)
              val victim = Files.readString(Path.of(execMarker)).trim
              assert(sc.killExecutor(victim))
            }
          })
          val lossLogs = new LogAppender("executor loss fallback")
          var lossRows = Array.empty[Long]
          withLogAppender(
            lossLogs,
            loggerNames = Seq(classOf[PipelinedShuffleResultExec].getName),
            level = Some(Level.INFO)) {
            lossRows = lossDf.collect().map(_.getLong(0)).sorted
          }
          killer.get(60, TimeUnit.SECONDS)
          assert(lossRows.sameElements(0L until 20000L))
          sc.listenerBus.waitUntilEmpty(30000)
          assert(lastExchanges.nonEmpty && !lastExchanges.exists(_.pipelined))
          assert(!lastExchanges.map(_.shuffleId).exists(tracker.containsShuffle))
          assert(lossLogs.loggingEvents.exists { e =>
            e.getLevel == Level.INFO &&
              e.getMessage.getFormattedMessage.contains("executor loss or shuffle fetch failure")
          })
        } finally {
          pool.shutdownNow()
        }
      }
    }
  }

  test("SPARK-63032: sizing a rejected scan leaves catalog partition listing lazy") {
    withCluster(2) { spark =>
      withSQLConf(
          SQLConf.USE_V1_SOURCE_LIST.key -> "parquet",
          SQLConf.HIVE_MANAGE_FILESOURCE_PARTITIONS.key -> "true",
          SQLConf.SINGLE_TASK_EXECUTION_ENABLED.key -> "false") {
        withTempDir { dir =>
          spark.sql(s"""CREATE TABLE parts (id BIGINT, p INT) USING parquet
                       |PARTITIONED BY (p) LOCATION '${dir.toURI}'""".stripMargin)
          spark.sql("INSERT INTO parts PARTITION (p=1) SELECT 10L")
          val extra = dir.toPath.resolve("extra")
          spark.range(20, 21, 1, 1).write.parquet(extra.toString)

          // Five readers alone exceed the four slots. The width estimate must not freeze
          // the executing scan's listing before the first collect.
          val queries = Seq(false, true).map { enabled =>
            withSQLConf(SQLConf.DISTRIBUTED_PIPELINED_SHUFFLE_ENABLED.key -> enabled.toString) {
              val df = spark.sql("SELECT /*+ REPARTITION(5, id) */ * FROM parts")
              df.explain()
              val plan = df.queryExecution.executedPlan
              assert(!plan.isInstanceOf[PipelinedShuffleResultExec])
              val Seq(scan) = plan.collect { case f: FileSourceScanExec => f }
              assert(scan.relation.location.isInstanceOf[CatalogFileIndex])
              df
            }
          }
          spark.sql(s"ALTER TABLE parts ADD PARTITION (p=2) LOCATION '${extra.toUri}'")
          queries.foreach { df =>
            assert(df.collect().sortBy(_.getInt(1)).toSeq == Seq(Row(10L, 1), Row(20L, 2)))
          }
        }
      }
    }
  }

  test("SPARK-63032: first collect reports file count and bytes after capacity rejection") {
    withCluster(2) { spark =>
      withSQLConf(
          SQLConf.USE_V1_SOURCE_LIST.key -> "parquet",
          SQLConf.SINGLE_TASK_EXECUTION_ENABLED.key -> "false") {
        withTempDir { dir =>
          val path = dir.toPath.resolve("input").toString
          spark.range(0, 12, 1, 1).write.parquet(path)
          val data = spark.read.parquet(path)
          val df = data.repartition(5, data("id"))
          val plan = df.queryExecution.executedPlan
          assert(!plan.isInstanceOf[PipelinedShuffleResultExec])
          val Seq(scan) = plan.collect { case f: FileSourceScanExec => f }
          // Dataset.collect resets metrics before execution, unlike a direct executeCollect.
          assert(df.collect().map(_.getLong(0)).sorted.sameElements(0L until 12L))
          spark.sparkContext.listenerBus.waitUntilEmpty(30000)
          val store = spark.sharedState.statusStore
          val Seq(execution) = store.executionsList().filter(_.queryId == df.queryExecution.queryId)
          val metrics = store.executionMetrics(execution.executionId)
          assert(metrics(scan.metrics("numFiles").id) == "1")
          val size = Files.size(Path.of(new java.net.URI(data.inputFiles.head)))
          assert(metrics(scan.metrics("filesSize").id) == Utils.bytesToString(size))
        }
      }
    }
  }

  test("file splits are computed at execution time when parallelism increases after planning") {
    withCluster(2) { spark =>
      withTempDir { dir =>
        import spark.implicits._
        val sc = spark.sparkContext
        val inputDir = dir.toPath.resolve("splittable")
        Files.createDirectories(inputDir)
        val lines = (0 until 400).map(i => f"record-$i%05d")
        Files.writeString(inputDir.resolve("part-00000.txt"), lines.mkString("\n") + "\n")

        spark.conf.set(SQLConf.USE_V1_SOURCE_LIST.key, "text")
        spark.conf.set(SQLConf.FILES_OPEN_COST_IN_BYTES.key, "0")
        spark.conf.set(SQLConf.SINGLE_TASK_EXECUTION_ENABLED.key, "false")

        // Plan both the pipelined-eligible query and the flag-off baseline while defaultParallelism
        // is 2 (simulating planning before all executors have registered).
        sc.conf.set(config.DEFAULT_PARALLELISM.key, "2")
        val (pipelinedDf, flagOffDf) = try {
          spark.conf.set(SQLConf.DISTRIBUTED_PIPELINED_SHUFFLE_ENABLED.key, true)
          val pDf = spark.read.text(inputDir.toString).repartition(2, $"value")
          assert(pDf.queryExecution.executedPlan.isInstanceOf[PipelinedShuffleResultExec])

          spark.conf.set(SQLConf.DISTRIBUTED_PIPELINED_SHUFFLE_ENABLED.key, false)
          val fDf = spark.read.text(inputDir.toString).repartition(2, $"value")
          assert(!fDf.queryExecution.executedPlan.isInstanceOf[PipelinedShuffleResultExec])
          spark.conf.set(SQLConf.DISTRIBUTED_PIPELINED_SHUFFLE_ENABLED.key, true)
          (pDf, fDf)
        } finally {
          sc.conf.remove(config.DEFAULT_PARALLELISM.key)
        }
        assert(sc.defaultParallelism == 4)

        // Ordinary execution on regularPlan must compute fresh splits at execution time (4 splits
        // across 4 cluster cores), matching the flag-off plan rather than keeping 2 planning-time
        // splits.
        val flagOffRows = SQLExecution.withNewExecutionId(flagOffDf.queryExecution) {
          flagOffDf.queryExecution.executedPlan.execute().map(_.getString(0)).collect().sorted
        }
        val pipelinedRddRows = SQLExecution.withNewExecutionId(pipelinedDf.queryExecution) {
          pipelinedDf.queryExecution.executedPlan.execute().map(_.getString(0)).collect().sorted
        }
        assert(flagOffRows.toSeq == lines)
        assert(pipelinedRddRows.toSeq == lines)

        val Seq(flagOffScan) = collect(flagOffDf.queryExecution.executedPlan) {
          case f: FileSourceScanExec => f
        }
        val Seq(pipelinedRegularScan) = collect(pipelinedDf.queryExecution.executedPlan) {
          case f: FileSourceScanExec => f
        }
        assert(flagOffScan.inputRDD.getNumPartitions == 4)
        assert(pipelinedRegularScan.inputRDD.getNumPartitions ==
          flagOffScan.inputRDD.getNumPartitions)

        // Full collection also computes 4 execution-time scan splits; 4 + 2 = 6 tasks exceed the
        // 4 cluster slots at submission, so DAGScheduler rejects admission and fallback runs with
        // 4 scan partitions.
        assert(pipelinedDf.collect().map(_.getString(0)).sorted.toSeq == lines)
        val Seq(completedScan) = collect(pipelinedDf.queryExecution.executedPlan) {
          case f: FileSourceScanExec => f
        }
        assert(completedScan.inputRDD.getNumPartitions == 4)
      }
    }
  }

  test("SPARK-61296: an ordered limit exchange leaves the plan regular") {
    val ruleLogger = Seq(classOf[DistributedPipelinedShuffle].getName)
    withCluster(2) { spark =>
      def assertOrderedLimitSkipped(plan: SparkPlan): Unit = {
        val logs = new LogAppender("ordered limit skip")
        logs.setThreshold(Level.DEBUG)
        var result: SparkPlan = null
        withLogAppender(logs, loggerNames = ruleLogger, level = Some(Level.DEBUG)) {
          result = DistributedPipelinedShuffle().apply(plan)
        }
        assert(result eq plan)
        assert(!result.isInstanceOf[PipelinedShuffleResultExec])
        val exchanges = collect(result) { case s: ShuffleExchangeExec => s }
        assert(exchanges.nonEmpty && exchanges.forall(!_.pipelined))
        assert(logs.loggingEvents.exists { e =>
          e.getLevel == Level.DEBUG &&
            e.getMessage.getFormattedMessage.contains(
              "Skipping distributed pipelined shuffle: plan contains an ordered-limit shuffle.")
        })
      }

      val source = spark.range(0, 20, 1, 2).queryExecution.sparkPlan
      val hashShuffle = ShuffleExchangeExec(HashPartitioning(source.output, 2), source)
      assertOrderedLimitSkipped(ShuffleExchangeExec(SinglePartition, hashShuffle, ORDERED_LIMIT))

      def eligibleJoin(): SparkPlan = {
        withSQLConf(SQLConf.DISTRIBUTED_PIPELINED_SHUFFLE_ENABLED.key -> "false") {
          spark.sql(
            """SELECT /*+ BROADCAST(b) */ a.id
              |FROM (SELECT /*+ REPARTITION(2, id) */ id FROM range(0, 20, 1, 2)) a
              |JOIN range(0, 4, 1, 2) b ON a.id = b.id""".stripMargin
          ).queryExecution.executedPlan
        }
      }
      assert(DistributedPipelinedShuffle().apply(eligibleJoin())
        .isInstanceOf[PipelinedShuffleResultExec])

      assertOrderedLimitSkipped(
        ShuffleExchangeExec(SinglePartition, eligibleJoin(), ORDERED_LIMIT))
      val joinWithOrderedBuild = eligibleJoin().transformDown {
        case b: BroadcastExchangeExec =>
          b.withNewChildren(Seq(ShuffleExchangeExec(SinglePartition, b.child, ORDERED_LIMIT)))
      }
      assertOrderedLimitSkipped(joinWithOrderedBuild)
    }
  }

  private def withOneSlotOccupied(spark: ClassicSparkSession)(body: => Unit): Unit = {
    withTempDir { dir =>
      val started = dir.toPath.resolve("started")
      val release = dir.toPath.resolve("release")
      val pool = Executors.newSingleThreadExecutor()
      try {
        val blocker = pool.submit(new Callable[Unit] {
          override def call(): Unit =
            SlotBlocker.occupyOneSlot(spark.sparkContext, started.toString, release.toString)
        })
        try {
          eventually(timeout(30.seconds)) { assert(Files.exists(started)) }
          body
        } finally {
          Files.writeString(release, "go")
          blocker.get(30, TimeUnit.SECONDS)
        }
      } finally {
        pool.shutdownNow()
      }
    }
  }

  test("SPARK-63032: a sort-free window retains its prepared buckets on both action paths") {
    checkBucketedWindow(orderedScan = true)
  }

  test("SPARK-63032: a window with a sort reads newly added bucket files on both action paths") {
    checkBucketedWindow(orderedScan = false)
  }

  private def checkBucketedWindow(orderedScan: Boolean): Unit = {
    withCluster(2) { spark =>
      withSQLConf(
          SQLConf.USE_V1_SOURCE_LIST.key -> "parquet",
          SQLConf.BUCKETING_ENABLED.key -> "true",
          SQLConf.LEGACY_BUCKETED_TABLE_SCAN_OUTPUT_ORDERING.key -> orderedScan.toString) {
        withTempDir { dir =>
          spark.sql(s"""CREATE TABLE buckets (k BIGINT, v BIGINT) USING parquet
                       |CLUSTERED BY (k) SORTED BY (k, v) INTO 2 BUCKETS
                       |LOCATION '${dir.toURI}'""".stripMargin)
          spark.sql("""INSERT INTO buckets
                      |SELECT /*+ COALESCE(1) */ 0L, v FROM VALUES (0L), (2L) AS data(v)
                      |""".stripMargin)
          val query =
            """SELECT /*+ REPARTITION(2, v) */ k, v,
              |  row_number() OVER (PARTITION BY k ORDER BY v) AS rn FROM buckets""".stripMargin
          val joinQuery =
            """SELECT /*+ SHUFFLE_HASH(b) */ p.id, b.rn
              |FROM range(0, 4, 1, 2) p
              |LEFT JOIN (
              |  SELECT k, v, row_number() OVER (PARTITION BY k ORDER BY v) AS rn FROM buckets
              |) b ON p.id = b.v""".stripMargin
          val control = withSQLConf(SQLConf.DISTRIBUTED_PIPELINED_SHUFFLE_ENABLED.key -> "false") {
            val df = spark.sql(query)
            assert(!df.queryExecution.executedPlan.isInstanceOf[PipelinedShuffleResultExec])
            df
          }
          val df = spark.sql(query)
          val joinDf = spark.sql(joinQuery)
          val root = df.queryExecution.executedPlan.asInstanceOf[PipelinedShuffleResultExec]
          val joinRoot = joinDf.queryExecution.executedPlan.asInstanceOf[PipelinedShuffleResultExec]
          assert(root.regularPlan.exists(_.isInstanceOf[SortExec]) == !orderedScan)
          assert(joinRoot.regularPlan.exists(_.isInstanceOf[SortExec]) == !orderedScan)
          val Seq(scan) = root.regularPlan.collect { case f: FileSourceScanExec => f }
          assert(scan.bucketedScan)
          assert(scan.outputOrdering.nonEmpty == orderedScan)
          val initialFiles = scan.relation.location.listFiles(Nil, Nil).flatMap(_.files)
          assert(initialFiles.size == 1)
          spark.sql("""INSERT INTO buckets
                      |SELECT /*+ COALESCE(1) */ 0L, v FROM VALUES (1L), (3L) AS data(v)
                      |""".stripMargin)
          val currentFiles = scan.relation.location.listFiles(Nil, Nil).flatMap(_.files)
          assert(currentFiles.size == 2)
          val expectedFiles = if (orderedScan) initialFiles else currentFiles
          val expected = control.collect().sortBy(_.getLong(1)).toSeq
          val expectedJoin = if (orderedScan) {
            Seq(Row(0L, 1), Row(1L, null), Row(2L, 2), Row(3L, null))
          } else {
            Seq(Row(0L, 1), Row(1L, 2), Row(2L, 3), Row(3L, 4))
          }
          if (orderedScan) {
            assert(expected == Seq(Row(0L, 0L, 1), Row(0L, 2L, 2)))
          } else {
            assert(expected == Seq(Row(0L, 0L, 1), Row(0L, 1L, 2), Row(0L, 2L, 3), Row(0L, 3L, 4)))
          }

          def checkRanks(pipelined: Boolean): Unit = {
            assert(df.collect().sortBy(_.getLong(1)).toSeq == expected)
            assert(root.executedPlan ne root.regularPlan)
            val Seq(exchange) = root.executedPlan.collect { case s: ShuffleExchangeExec => s }
            assert(exchange.pipelined == pipelined)
            assert(joinDf.collect().sortBy(_.getLong(0)).toSeq == expectedJoin)
            val joinExchanges = joinRoot.executedPlan.collect { case s: ShuffleExchangeExec => s }
            assert(joinExchanges.count(_.pipelined) == (if (pipelined) 1 else 0))

            // Only the first collect uses the original query ID. Identify each execution by
            // its scan clone's accumulator, which must not be shared across actions.
            val Seq(executedScan) = root.executedPlan.collect { case f: FileSourceScanExec => f }
            val numFilesId = executedScan.metrics("numFiles").id
            spark.sparkContext.listenerBus.waitUntilEmpty(30000)
            val store = spark.sharedState.statusStore
            val Seq(execution) = store.executionsList().filter { execution =>
              execution.metrics.exists(_.accumulatorId == numFilesId)
            }
            val metrics = store.executionMetrics(execution.executionId)
            assert(metrics(numFilesId) == expectedFiles.size.toString)
            assert(metrics(executedScan.metrics("filesSize").id) ==
              Utils.bytesToString(expectedFiles.map(_.getLen).sum))
          }
          checkRanks(pipelined = true)
          withOneSlotOccupied(spark) { checkRanks(pipelined = false) }
        }
      }
    }
  }

  test("prepared implicit-width range retains width across pipelined and fallback clones") {
    withCluster(2) { spark =>
      def prepare(readers: Int): DataFrame = {
        withSQLConf(SQLConf.LEAF_NODE_DEFAULT_PARALLELISM.key -> "1") {
          val df = spark.sql(
            s"""SELECT /*+ REPARTITION($readers, id) */ id, row_number() OVER (ORDER BY id) AS rn
               |FROM range(8)""".stripMargin)
          assert(df.queryExecution.executedPlan.isInstanceOf[PipelinedShuffleResultExec])
          df
        }
      }

      val pipelinedDf = prepare(2)
      val fallbackDf = prepare(3)
      withSQLConf(SQLConf.LEAF_NODE_DEFAULT_PARALLELISM.key -> "2") {
        val pipelinedRanks = pipelinedDf.collect().sortBy(_.getLong(0)).map(_.getInt(1))
        assert(pipelinedRanks.sameElements(1 to 8))
        val pipelinedExchanges = collect(pipelinedDf.queryExecution.executedPlan) {
          case s: ShuffleExchangeExec => s
        }
        assert(pipelinedExchanges.nonEmpty && pipelinedExchanges.forall(_.pipelined))

        // One prepared slice plus three readers no longer fit with a slot occupied.
        withOneSlotOccupied(spark) {
          val fallbackRanks = fallbackDf.collect().sortBy(_.getLong(0)).map(_.getInt(1))
          assert(fallbackRanks.sameElements(1 to 8))
          val fallbackExchanges = collect(fallbackDf.queryExecution.executedPlan) {
            case s: ShuffleExchangeExec => s
          }
          assert(fallbackExchanges.nonEmpty && !fallbackExchanges.exists(_.pipelined))
        }
      }
    }
  }

  test("planning skip reasons, AQE warning ordering, reuse, subqueries, and transactions") {
    val ruleLogger = Seq(classOf[DistributedPipelinedShuffle].getName)
    val resultLogger = Seq(classOf[PipelinedShuffleResultExec].getName)
    def debugAppender(name: String): LogAppender = {
      val appender = new LogAppender(name)
      appender.setThreshold(Level.DEBUG)
      appender
    }
    withCluster(2) { spark =>
      import spark.implicits._
      val sc = spark.sparkContext

      def assertPlansOrdinaryWithDebugReason(
          expected: String)(planFn: => SparkPlan): SparkPlan = {
        val logs = debugAppender(expected)
        var planned: SparkPlan = null
        withLogAppender(logs, loggerNames = ruleLogger, level = Some(Level.DEBUG)) {
          planned = planFn
        }
        assert(!planned.isInstanceOf[PipelinedShuffleResultExec])
        assert(!logs.loggingEvents.exists(_.getLevel.isMoreSpecificThan(Level.INFO)))
        assert(logs.loggingEvents.exists { e =>
          e.getLevel == Level.DEBUG &&
            e.getMessage.getFormattedMessage.contains(
              s"Skipping distributed pipelined shuffle: $expected.")
        })
        planned
      }

      // 1. Shuffle-free plans log nothing; AQE warning does not fire on ineligible shapes (such
      // as joins, which log their shape rejection at DEBUG instead), and fires once across multiple
      // eligible queries while subsequent eligible queries log at DEBUG.
      DistributedPipelinedShuffle.resetAqeWarningForTests()
      spark.conf.set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, true)
      val scanOnlyLogs = debugAppender("scan-only AQE plan")
      withLogAppender(scanOnlyLogs, loggerNames = ruleLogger, level = Some(Level.DEBUG)) {
        spark.range(1).queryExecution.executedPlan
      }
      assert(!scanOnlyLogs.loggingEvents.exists(_.getMessage.getFormattedMessage.contains(
        "Skipping distributed pipelined shuffle")))

      val joinAqeLogs = debugAppender("join AQE plan")
      withLogAppender(joinAqeLogs, loggerNames = ruleLogger, level = Some(Level.DEBUG)) {
        spark.sql("SELECT /*+ SHUFFLE_HASH(b) */ a.id FROM range(4) a " +
          "JOIN range(4) b ON a.id = b.id").queryExecution.executedPlan
      }
      assert(!joinAqeLogs.loggingEvents.exists(_.getLevel.isMoreSpecificThan(Level.INFO)))
      assert(joinAqeLogs.loggingEvents.exists { e =>
        e.getLevel == Level.DEBUG &&
          e.getMessage.getFormattedMessage.contains(
            "Skipping distributed pipelined shuffle: no eligible pipelined join probe found.")
      })

      val eligibleAqeLogs = debugAppender("eligible AQE plans")
      withLogAppender(eligibleAqeLogs, loggerNames = ruleLogger, level = Some(Level.DEBUG)) {
        spark.range(0, 10, 1, 2).repartition(2, $"id").queryExecution.executedPlan
        spark.range(0, 20, 1, 2).repartition(2, $"id").queryExecution.executedPlan
      }
      val aqeWarnings = eligibleAqeLogs.loggingEvents.filter(e =>
        e.getLevel == Level.WARN &&
          e.getMessage.getFormattedMessage.contains("Skipping distributed pipelined shuffle"))
      assert(aqeWarnings.size == 1)
      assert(!eligibleAqeLogs.loggingEvents.exists(_.getLevel == Level.INFO))
      assert(eligibleAqeLogs.loggingEvents.exists { e =>
        e.getLevel == Level.DEBUG &&
          e.getMessage.getFormattedMessage.contains(
            s"Skipping distributed pipelined shuffle: ${SQLConf.ADAPTIVE_EXECUTION_ENABLED.key} " +
              "is enabled.")
      })
      spark.conf.set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, false)

      // 2. ReusedExchangeExec, subqueries, writes, and unsupported shapes log DEBUG skip reasons
      // and stay on ordinary shuffle.
      val branch = spark.range(0, 20, 1, 2).repartition(2, $"id")
      val reusedPlan = assertPlansOrdinaryWithDebugReason("plan contains a reused exchange") {
        branch.union(branch).queryExecution.executedPlan
      }
      assert(reusedPlan.collect { case r: ReusedExchangeExec => r }.nonEmpty)

      assertPlansOrdinaryWithDebugReason("plan contains subqueries") {
        spark.sql(
          "SELECT /*+ REPARTITION(2, id) */ id FROM range(0, 20, 1, 2) " +
            "WHERE id >= (SELECT min(id) FROM range(0, 5, 1, 1))").queryExecution.executedPlan
      }

      withTempDir { dir =>
        val out = dir.toPath.resolve("write-skip").toString
        val writeLogs = debugAppender("write skip")
        withLogAppender(writeLogs, loggerNames = ruleLogger, level = Some(Level.DEBUG)) {
          spark.range(0, 10, 1, 2).repartition(2, $"id").write.parquet(out)
        }
        assert(!writeLogs.loggingEvents.exists(_.getLevel.isMoreSpecificThan(Level.INFO)))
        assert(writeLogs.loggingEvents.exists { e =>
          e.getLevel == Level.DEBUG &&
            e.getMessage.getFormattedMessage.contains(
              "Skipping distributed pipelined shuffle: data writing commands are not supported.")
        })
      }

      assertPlansOrdinaryWithDebugReason("unsupported operator Coalesce") {
        spark.range(0, 20, 1, 2).repartition(2, $"id").coalesce(1).queryExecution.executedPlan
      }

      assertPlansOrdinaryWithDebugReason("unsupported source operator LocalTableScan") {
        Seq(1L, 2L, 3L).toDF("id").repartition(2, $"id").queryExecution.executedPlan
      }

      // 3. QueryExecution.preparations constructs DistributedPipelinedShuffle(inTransaction) and
      // logs a DEBUG skip reason inside a transaction.
      assert(QueryExecution.preparations(spark, subquery = false)
        .contains(DistributedPipelinedShuffle(inTransaction = false)))
      assert(QueryExecution.preparations(spark, subquery = false, inTransaction = true)
        .contains(DistributedPipelinedShuffle(inTransaction = true)))
      val dummyTxn = new Transaction {
        override def catalog(): CatalogPlugin = spark.sessionState.catalogManager.currentCatalog
        override def commit(): Unit = ()
        override def abort(): Unit = ()
        override def registerScans(scans: Array[Scan]): Boolean = true
        override def close(): Unit = ()
      }
      val txnAnalyzer = spark.sessionState.analyzer.withCatalogManager(
        spark.sessionState.catalogManager.withTransaction(dummyTxn))
      val candidateDf = spark.range(0, 20, 1, 2).repartition(2, $"id")
      assert(candidateDf.queryExecution.executedPlan.isInstanceOf[PipelinedShuffleResultExec])
      assertPlansOrdinaryWithDebugReason("query is inside a transaction") {
        new QueryExecution(
          spark, candidateDf.queryExecution.logical, analyzerOpt = Some(txnAnalyzer)).executedPlan
      }

      assertPlansOrdinaryWithDebugReason("unsupported operator DeserializeToObject") {
        val dsRdd = spark.range(0, 10, 1, 2).repartition(2, $"id")
        dsRdd.rdd
        // Dataset.rdd plans a separate DeserializeToObject QueryExecution; check a direct
        // DeserializeToObject plan to inspect its executedPlan directly.
        spark.range(0, 10, 1, 2).repartition(2, $"id")
          .mapPartitions(identity).queryExecution.executedPlan
      }

      // 4. Partial-read and internal RDD consumers (take, queryExecution.toRdd, toLocalIterator)
      // on PipelinedShuffleResultExec log DEBUG ordinary-shuffle reasons without INFO noise.
      val consumerLogs = debugAppender("ordinary consumer")
      withLogAppender(consumerLogs, loggerNames = resultLogger, level = Some(Level.DEBUG)) {
        val takeActionDf = spark.range(0, 10, 1, 2).repartition(2, $"id")
        assert(takeActionDf.take(1).length == 1)
        val rddActionDf = spark.range(0, 10, 1, 2).repartition(2, $"id")
        assert(rddActionDf.queryExecution.toRdd.count() == 10L)
        val iterActionDf = spark.range(0, 10, 1, 2).repartition(2, $"id")
        val it = iterActionDf.toLocalIterator()
        var iterCount = 0
        while (it.hasNext) {
          it.next()
          iterCount += 1
        }
        assert(iterCount == 10)
      }
      assert(!consumerLogs.loggingEvents.exists(_.getLevel.isMoreSpecificThan(Level.INFO)))
      assert(consumerLogs.loggingEvents.exists { e =>
        e.getLevel == Level.DEBUG &&
          e.getMessage.getFormattedMessage.contains("RDD consumer.")
      })
      assert(consumerLogs.loggingEvents.exists { e =>
        e.getLevel == Level.DEBUG &&
          e.getMessage.getFormattedMessage.contains("partition-at-a-time iterator consumer.")
      })

      // 5. SparkConf environment gates log DEBUG skip reasons and keep ordinary shuffle.
      def assertSkipsWithReason(mutate: () => Unit, restore: () => Unit, expected: String): Unit = {
        mutate()
        try {
          assertPlansOrdinaryWithDebugReason(expected) {
            spark.range(0, 20, 1, 2).repartition(2, $"id").queryExecution.executedPlan
          }
        } finally {
          restore()
        }
      }

      assertSkipsWithReason(
        () => sc.conf.set(config.SPECULATION_ENABLED.key, "true"),
        () => sc.conf.set(config.SPECULATION_ENABLED.key, "false"),
        "speculation enabled")
      assertSkipsWithReason(
        () => sc.conf.set(config.DYN_ALLOCATION_ENABLED.key, "true"),
        () => sc.conf.set(config.DYN_ALLOCATION_ENABLED.key, "false"),
        "dynamic allocation enabled")
      assertSkipsWithReason(
        () => sc.conf.set(config.PIPELINED_GROUP_SLOT_CHECK_ENABLED.key, "false"),
        () => sc.conf.set(config.PIPELINED_GROUP_SLOT_CHECK_ENABLED.key, "true"),
        "pipelined group slot check disabled")
    }

    // 6. Local SparkContext, disabled context cleaner, and incompatible incremental shuffle
    // manager each log their DEBUG skip reason and keep ordinary shuffle.
    def checkStartupGate(master: String, extra: Map[String, String], expected: String): Unit = {
      val conf = new SparkConf()
        .setMaster(master)
        .setAppName(s"gate-$expected")
        .set("spark.executor.cores", "2")
        .set("spark.executor.memory", "512m")
        .set(config.PIPELINED_GROUP_SLOT_CHECK_ENABLED.key, "true")
        .set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, "false")
        .set(SQLConf.SHUFFLE_PARTITIONS.key, "2")
        .set(SQLConf.DISTRIBUTED_PIPELINED_SHUFFLE_ENABLED.key, "true")
      extra.foreach { case (k, v) => conf.set(k, v) }
      val spark = ClassicSparkSession.builder().config(conf).getOrCreate()
      try {
        import spark.implicits._
        val logs = debugAppender(expected)
        var planned: SparkPlan = null
        withLogAppender(logs, loggerNames = ruleLogger, level = Some(Level.DEBUG)) {
          planned = spark.range(0, 20, 1, 2).repartition(2, $"id").queryExecution.executedPlan
        }
        assert(!planned.isInstanceOf[PipelinedShuffleResultExec])
        assert(!logs.loggingEvents.exists(_.getLevel.isMoreSpecificThan(Level.INFO)))
        assert(logs.loggingEvents.exists { e =>
          e.getLevel == Level.DEBUG &&
            e.getMessage.getFormattedMessage.contains(
              s"Skipping distributed pipelined shuffle: $expected.")
        })
      } finally {
        spark.stop()
      }
    }

    checkStartupGate("local[2]", Map.empty, "local SparkContext")
    checkStartupGate(
      "local-cluster[1,2,1536]",
      Map("spark.cleaner.referenceTracking" -> "false"),
      "context cleaner disabled")
    checkStartupGate(
      "local-cluster[1,2,1536]",
      Map(config.SHUFFLE_MANAGER_INCREMENTAL.key ->
        classOf[NonStreamingPipelinedShuffleManager].getName),
      "incremental shuffle manager does not support distributed pipelining")
  }
}

private[exchange] class NonStreamingPipelinedShuffleManager extends PipelinedShuffleManager {
  override def usesStreamingShuffleOutputTracker: Boolean = false
  override def registerShuffle[K, V, C](
      shuffleId: Int,
      dependency: ShuffleDependency[K, V, C]): ShuffleHandle =
    throw new UnsupportedOperationException
  override def getWriter[K, V](
      handle: ShuffleHandle,
      mapId: Long,
      context: TaskContext,
      metrics: ShuffleWriteMetricsReporter): ShuffleWriter[K, V] =
    throw new UnsupportedOperationException
  override def getReader[K, C](
      handle: ShuffleHandle,
      startMapIndex: Int,
      endMapIndex: Int,
      startPartition: Int,
      endPartition: Int,
      context: TaskContext,
      metrics: ShuffleReadMetricsReporter): ShuffleReader[K, C] =
    throw new UnsupportedOperationException
  override def unregisterShuffle(shuffleId: Int): Boolean = false
  override def stop(): Unit = ()
}


private object SlotBlocker {
  def occupyOneSlot(
      sc: org.apache.spark.SparkContext,
      startedPath: String,
      releasePath: String): Unit = {
    sc.parallelize(Seq(1), 1).foreach { _ =>
      Files.writeString(Path.of(startedPath), "ready")
      val release = Path.of(releasePath)
      val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60)
      while (!Files.exists(release) && System.nanoTime() < deadline) {
        Thread.sleep(25)
      }
    }
  }
}
