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

import java.time.LocalTime

import org.scalatest.concurrent.TimeLimits
import org.scalatest.time.SpanSugar._

import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.plans.physical.ClusteredDistribution
import org.apache.spark.sql.execution.ColumnarToRowExec
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.columnar.{InMemoryRelation, InMemoryTableScanExec}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.Metadata
import org.apache.spark.storage.StorageLevel
import org.apache.spark.tags.SlowSQLTest

@SlowSQLTest
class DatasetCacheSuite extends SharedSparkSession
  with TimeLimits
  with AdaptiveSparkPlanHelper {
  import testImplicits._

  /**
   * Asserts that a cached [[Dataset]] will be built using the given number of other cached results.
   */
  private def assertCacheDependency(df: DataFrame, numOfCachesDependedUpon: Int = 1): Unit = {
    val plan = df.queryExecution.withCachedData
    assert(plan.isInstanceOf[InMemoryRelation])
    val internalPlan = plan.asInstanceOf[InMemoryRelation].cacheBuilder.cachedPlan
    assert(find(internalPlan)(_.isInstanceOf[InMemoryTableScanExec]).size
      == numOfCachesDependedUpon)
  }

  test("get storage level") {
    val ds1 = Seq("1", "2").toDS().as("a")
    val ds2 = Seq(2, 3).toDS().as("b")

    // default storage level
    ds1.persist()
    ds2.cache()
    assert(ds1.storageLevel == StorageLevel.MEMORY_AND_DISK)
    assert(ds2.storageLevel == StorageLevel.MEMORY_AND_DISK)
    // unpersist
    ds1.unpersist(blocking = true)
    assert(ds1.storageLevel == StorageLevel.NONE)
    // non-default storage level
    ds1.persist(StorageLevel.MEMORY_ONLY_2)
    assert(ds1.storageLevel == StorageLevel.MEMORY_ONLY_2)
    // joined Dataset should not be persisted
    val joined = ds1.joinWith(ds2, $"a.value" === $"b.value")
    assert(joined.storageLevel == StorageLevel.NONE)
  }

  test("persist and unpersist") {
    val ds = Seq(("a", 1), ("b", 2), ("c", 3)).toDS().select(expr("_2 + 1").as[Int])
    val cached = ds.cache()
    // count triggers the caching action. It should not throw.
    cached.count()
    // Make sure, the Dataset is indeed cached.
    assertCached(cached)
    // Check result.
    checkDataset(
      cached,
      2, 3, 4)
    // Drop the cache.
    cached.unpersist(blocking = true)
    assert(cached.storageLevel == StorageLevel.NONE, "The Dataset should not be cached.")
  }

  test("uncaching an unrelated Dataset does not wait for an in-progress cache materialization") {
    import java.util.concurrent.TimeUnit

    import scala.concurrent.{ExecutionContext, Future}
    import scala.concurrent.duration.Duration

    import org.apache.spark.util.ThreadUtils

    // A shuffle-backed cache materialization under AQE holds the CachedRDDBuilder monitor while
    // its map stage runs; a non-cascade uncache must not take that monitor for cache entries it
    // does not affect.
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      val unrelated = spark.range(10).toDF("u").cache()
      unrelated.count()
      DatasetCacheSuite.resetFillLatches()
      val blockFill = udf { (x: Long) => DatasetCacheSuite.blockFill(); x }
      val slow = spark.range(0, 1, 1, 1).select(blockFill($"id").as("v")).repartition(2).cache()
      val fill = Future { slow.count() }(ExecutionContext.global)
      try {
        assert(DatasetCacheSuite.fillStarted.await(60, TimeUnit.SECONDS),
          "cache materialization did not start")
        val uncache = Future { unrelated.unpersist() }(ExecutionContext.global)
        ThreadUtils.awaitResult(uncache, Duration(10, TimeUnit.SECONDS))
      } finally {
        DatasetCacheSuite.releaseFill.countDown()
        ThreadUtils.awaitResult(fill, Duration(60, TimeUnit.SECONDS))
        slow.unpersist()
      }
    }
  }

  test("persist and then rebind right encoder when join 2 datasets") {
    val ds1 = Seq("1", "2").toDS().as("a")
    val ds2 = Seq(2, 3).toDS().as("b")

    ds1.persist()
    assertCached(ds1)
    ds2.persist()
    assertCached(ds2)

    val joined = ds1.joinWith(ds2, $"a.value" === $"b.value")
    checkDataset(joined, ("2", 2))
    assertCached(joined, 2)

    ds1.unpersist(blocking = true)
    assert(ds1.storageLevel == StorageLevel.NONE, "The Dataset ds1 should not be cached.")
    ds2.unpersist(blocking = true)
    assert(ds2.storageLevel == StorageLevel.NONE, "The Dataset ds2 should not be cached.")
  }

  test("persist and then groupBy columns asKey, map") {
    val ds = Seq(("a", 10), ("a", 20), ("b", 1), ("b", 2), ("c", 1)).toDS()
    val grouped = ds.groupByKey(_._1)
    val aggregated = grouped.mapGroups { (g, iter) => (g, iter.map(_._2).sum) }
    aggregated.persist()

    checkDataset(
      aggregated.filter(_._1 == "b"),
      ("b", 3))
    assertCached(aggregated.filter(_._1 == "b"))

    ds.unpersist(blocking = true)
    assert(ds.storageLevel == StorageLevel.NONE, "The Dataset ds should not be cached.")
    aggregated.unpersist(blocking = true)
    assert(aggregated.storageLevel == StorageLevel.NONE,
           "The Dataset aggregated should not be cached.")
  }

  test("persist and then withColumn") {
    val df = Seq(("test", 1)).toDF("s", "i")
    val df2 = df.withColumn("newColumn", lit(1))

    df.cache()
    assertCached(df)
    assertCached(df2)

    df.count()
    assertCached(df2)

    df.unpersist(blocking = true)
    assert(df.storageLevel == StorageLevel.NONE)
  }

  test("cache UDF result correctly") {
    val expensiveUDF = udf({x: Int => Thread.sleep(2000); x})
    val df = spark.range(0, 2).toDF("a").repartition(1).withColumn("b", expensiveUDF($"a"))
    val df2 = df.agg(sum(df("b")))

    df.cache()
    df.count()
    assertCached(df2)

    // udf has been evaluated during caching, and thus should not be re-evaluated here
    failAfter(2.seconds) {
      df2.collect()
    }

    df.unpersist(blocking = true)
    assert(df.storageLevel == StorageLevel.NONE)
  }

  test("SPARK-24613 Cache with UDF could not be matched with subsequent dependent caches") {
    val udf1 = udf({x: Int => x + 1})
    val df = spark.range(0, 10).toDF("a").withColumn("b", udf1($"a"))
    val df2 = df.agg(sum(df("b")))

    df.cache()
    df.count()
    df2.cache()

    assertCacheDependency(df2)
  }

  test("SPARK-24596 Non-cascading Cache Invalidation") {
    val df = Seq(("a", 1), ("b", 2)).toDF("s", "i")
    val df2 = df.filter($"i" > 1)
    val df3 = df.filter($"i" < 2)

    df2.cache()
    df.cache()
    df.count()
    df3.cache()

    df.unpersist(blocking = true)

    // df un-cached; df2 and df3's cache plan re-compiled
    assert(df.storageLevel == StorageLevel.NONE)
    assertCacheDependency(df2, 0)
    assertCacheDependency(df3, 0)
  }

  test("SPARK-24596 Non-cascading Cache Invalidation - verify cached data reuse") {
    val expensiveUDF = udf({ x: Int => Thread.sleep(5000); x })
    val df = spark.range(0, 5).toDF("a")
    val df1 = df.withColumn("b", expensiveUDF($"a"))
    val df2 = df1.groupBy($"a").agg(sum($"b"))
    val df3 = df.agg(sum($"a"))

    df1.cache()
    df2.cache()
    df2.collect()
    df3.cache()

    assertCacheDependency(df2)

    df1.unpersist(blocking = true)

    // df1 un-cached; df2's cache plan stays the same
    assert(df1.storageLevel == StorageLevel.NONE)
    assertCacheDependency(df1.groupBy($"a").agg(sum($"b")))

    val df4 = df1.groupBy($"a").agg(sum($"b")).agg(sum("sum(b)"))
    assertCached(df4)
    // reuse loaded cache
    failAfter(3.seconds) {
      checkDataset(df4, Row(10))
    }

    val df5 = df.agg(sum($"a")).filter($"sum(a)" > 1)
    assertCached(df5)
    // first time use, load cache
    checkDataset(df5, Row(10))
  }

  test("SPARK-26708 Cache data and cached plan should stay consistent") {
    val df = spark.range(0, 5).toDF("a")
    val df1 = df.withColumn("b", $"a" + 1)
    val df2 = df.filter($"a" > 1)

    df.cache()
    // Add df1 to the CacheManager; the buffer is currently empty.
    df1.cache()
    // After calling collect(), df1's buffer has been loaded.
    df1.collect()
    // Add df2 to the CacheManager; the buffer is currently empty.
    df2.cache()

    // Verify that df1 is a InMemoryRelation plan with dependency on another cached plan.
    assertCacheDependency(df1)
    val df1InnerPlan = df1.queryExecution.withCachedData
      .asInstanceOf[InMemoryRelation].cacheBuilder.cachedPlan
    // Verify that df2 is a InMemoryRelation plan with dependency on another cached plan.
    assertCacheDependency(df2)

    df.unpersist(blocking = true)

    // Verify that df1's cache has stayed the same, since df1's cache already has data
    // before df.unpersist().
    val df1Limit = df1.limit(2)
    val df1LimitInnerPlan = df1Limit.queryExecution.withCachedData.collectFirst {
      case i: InMemoryRelation => i.cacheBuilder.cachedPlan
    }
    assert(df1LimitInnerPlan.isDefined && df1LimitInnerPlan.get == df1InnerPlan)

    // Verify that df2's cache has been re-cached, with a new physical plan rid of dependency
    // on df, since df2's cache had not been loaded before df.unpersist().
    val df2Limit = df2.limit(2)
    val df2LimitInnerPlan = df2Limit.queryExecution.withCachedData.collectFirst {
      case i: InMemoryRelation => i.cacheBuilder.cachedPlan
    }
    assert(df2LimitInnerPlan.isDefined &&
      !df2LimitInnerPlan.get.exists(_.isInstanceOf[InMemoryTableScanExec]))
  }

  test("SPARK-27739 Save stats from optimized plan") {
    withTable("a") {
      spark.range(4)
        .selectExpr("id", "id % 2 AS p")
        .write
        .partitionBy("p")
        .saveAsTable("a")

      val df = sql("SELECT * FROM a WHERE p = 0")
      df.cache()
      df.count()
      df.queryExecution.withCachedData match {
        case i: InMemoryRelation =>
          // Optimized plan has non-default size in bytes
          assert(i.statsOfPlanToCache.sizeInBytes !==
            df.sparkSession.sessionState.conf.defaultSizeInBytes)
      }
    }
  }

  test("SPARK-44653: non-trivial DataFrame unions should not break caching") {
    val df1 = Seq(1 -> 1).toDF("i", "j")
    val df2 = Seq(2 -> 2).toDF("i", "j")
    val df3 = Seq(3 -> 3).toDF("i", "j")

    withSQLConf(SQLConf.CAN_CHANGE_CACHED_PLAN_OUTPUT_PARTITIONING.key -> "false") {
      withClue("positive: union by position") {
        val unionDf = df1.union(df2).select($"i")
        unionDf.cache()
        val finalDf = unionDf.union(df3.select($"i"))
        assert(finalDf.queryExecution.executedPlan.exists(_.isInstanceOf[InMemoryTableScanExec]))
      }

      withClue("positive: union by name") {
        val unionDf = df1.unionByName(df2).select($"i")
        unionDf.cache()
        val finalDf = unionDf.unionByName(df3.select($"i"))
        assert(finalDf.queryExecution.executedPlan.exists(_.isInstanceOf[InMemoryTableScanExec]))
      }

      withClue("negative: union by position") {
        val unionDf = df1.union(df2)
        unionDf.cache()
        val finalDf = unionDf.union(df3)
        // It's by design to break caching here.
        assert(!finalDf.queryExecution.executedPlan.exists(_.isInstanceOf[InMemoryTableScanExec]))
      }

      withClue("negative: union by name") {
        val unionDf = df1.unionByName(df2)
        unionDf.cache()
        val finalDf = unionDf.unionByName(df3)
        // It's by design to break caching here.
        assert(!finalDf.queryExecution.executedPlan.exists(_.isInstanceOf[InMemoryTableScanExec]))
      }
    }
  }

  test("SPARK-50682: inner Alias should be canonicalized") {
    // Put a metadata in the Alias so that it won't be removed by the analyzer.
    val metadata = Metadata.fromJson("""{"k": "v"}""")
    val df1 = spark.range(5).select(struct($"id".as("name", metadata)))
    df1.cache()
    // This is exactly the same as df1.
    val df2 = spark.range(5).select(struct($"id".as("name", metadata)))
    assert(df2.queryExecution.executedPlan.exists(_.isInstanceOf[InMemoryTableScanExec]))

    val metadata2 = Metadata.fromJson("""{"k2": "v2"}""")
    // Same with df1 except for the Alias metadata
    val df3 = spark.range(5).select(struct($"id".as("name", metadata2)))
    assert(!df3.queryExecution.executedPlan.exists(_.isInstanceOf[InMemoryTableScanExec]))
  }

  test("SPARK-53418: Handle TimeType in ColumnAccessor") {
    val plan = spark.sql("SELECT TIME '13:33:33'").cache().queryExecution.sparkPlan
    val value = ColumnarToRowExec(plan).executeCollectPublic().head.get(0)
    assert(value == LocalTime.of(13, 33, 33))
  }

  test("SPARK-54812: SHOW TABLES should be a no-op.") {
    val t1 = "show_tables_test_t1"
    val t2 = "show_tables_test_t2"
    withTable(t1, t2) {
      // Create initial table
      sql(s"CREATE TABLE $t1 (c1 int) USING parquet")

      // Run SHOW TABLES and save to a DataFrame
      val showTablesDf = sql("SHOW TABLES")

      // Add another table after creating the DataFrame
      sql(s"CREATE TABLE $t2 (c1 int) USING parquet")

      // Cache the DataFrame - this should reflect the latest state
      showTablesDf.cache()

      // Verify cached result reflects the latest state (includes t2)
      val cachedTables = showTablesDf.select("tableName").collect().map(_.getString(0)).toSet
      assert(cachedTables.contains(t1))
      assert(!cachedTables.contains(t2))

      // A fresh SHOW TABLES call should also show both tables
      val freshShowTablesDf = sql("SHOW TABLES")
      val freshTables = freshShowTablesDf.select("tableName").collect().map(_.getString(0)).toSet
      assert(freshTables.contains(t1))
      assert(freshTables.contains(t2))
    }
  }

  test("SPARK-61326: cache should not report the partitioning and the ordering over the columns " +
      "it does not output") {
    val src = spark.range(0, 16, 1, 4)
    // A typed `map` reports the partitioning of its input, which is not in its output.
    val c1 = src.as[Long].map(x => x).toDF().cache()
    val agg = broadcast(src).join(c1, src("id") % 2 === c1("value") % 2)
      .groupBy(src("id")).count()
    checkAnswer(agg, (0L until 16L).map(Row(_, 8L)))

    withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      // A scan of a cached join pruned to `b` reports the partitioning and the ordering over `a`
      // as well, so the cache of that scan does.
      val a = src.select($"id".as("a"))
      val b = src.select($"id".as("b"))
      val c2 = a.join(b, $"a" === $"b").cache().select($"b").cache()
      c2.collect()
      val scan = collectFirst(c2.queryExecution.executedPlan) {
        case s: InMemoryTableScanExec => s
      }.get
      assert(scan.outputPartitioning.satisfies(ClusteredDistribution(scan.output)))
      assert(scan.outputPartitioning.asInstanceOf[Expression].references === scan.outputSet)
      assert(scan.outputOrdering.map(_.references) === Seq(scan.outputSet))
    }

    // A scan of a cache sorted by `a` and `b` pruned to `b` reports the ordering by `a` and `b`,
    // which the cache of that scan cannot report even partially.
    val c3 = src.select($"id".as("a"), ($"id" % 2).as("b"))
      .sortWithinPartitions("a", "b").cache().select($"b").cache()
    c3.collect()
    val ordering = collectFirst(c3.queryExecution.executedPlan) {
      case s: InMemoryTableScanExec => s.outputOrdering
    }.get
    assert(ordering.isEmpty)
  }
}

object DatasetCacheSuite {
  import java.util.concurrent.{CountDownLatch, TimeUnit}

  @volatile var fillStarted: CountDownLatch = new CountDownLatch(1)
  @volatile var releaseFill: CountDownLatch = new CountDownLatch(1)

  def resetFillLatches(): Unit = {
    fillStarted = new CountDownLatch(1)
    releaseFill = new CountDownLatch(1)
  }

  def blockFill(): Unit = {
    fillStarted.countDown()
    releaseFill.await(60, TimeUnit.SECONDS)
  }
}
