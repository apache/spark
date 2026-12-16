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

import java.io.{File, FilenameFilter}
import java.lang.management.ManagementFactory
import java.nio.file.{Files, Paths}
import java.time.{Duration, LocalDateTime, LocalTime, Period}
import java.util
import java.util.concurrent.{CountDownLatch, TimeoutException, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}

import scala.collection.mutable.HashSet
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration._

import org.apache.spark.{CleanerListener, SparkRuntimeException}
import org.apache.spark.SparkConf
import org.apache.spark.executor.DataReadMethod._
import org.apache.spark.executor.DataReadMethod.DataReadMethod
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent, SparkListenerJobStart}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.AsOfVersion
import org.apache.spark.sql.catalyst.analysis.TempTableAlreadyExistsException
import org.apache.spark.sql.catalyst.expressions.{Attribute, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical.{BROADCAST, Join, JoinStrategyHint, LogicalPlan, SHUFFLE_HASH, SubqueryAlias, UnaryNode}
import org.apache.spark.sql.catalyst.util.{CharVarcharReadMode, CharVarcharReadPolicy, DateTimeConstants}
import org.apache.spark.sql.connector.catalog.{Column => V2Column}
import org.apache.spark.sql.connector.catalog.BasicInMemoryTableCatalog
import org.apache.spark.sql.connector.catalog.CatalogPlugin
import org.apache.spark.sql.connector.catalog.CatalogV2Implicits.CatalogHelper
import org.apache.spark.sql.connector.catalog.Identifier
import org.apache.spark.sql.connector.catalog.InMemoryCatalog
import org.apache.spark.sql.connector.catalog.InMemoryTable
import org.apache.spark.sql.connector.catalog.TableWritePrivilege
import org.apache.spark.sql.connector.catalog.TruncatableTable
import org.apache.spark.sql.connector.catalog.constraints.Constraint
import org.apache.spark.sql.connector.distributions.Distribution
import org.apache.spark.sql.connector.expressions.{SortOrder, Transform}
import org.apache.spark.sql.execution.{ColumnarToRowExec, ExecSubqueryExpression, ExtendedMode, FormattedMode, RDDScanExec, SparkPlan, SparkPlanInfo, SparkStrategy}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, AdaptiveSparkPlanHelper, AQEPropagateEmptyRelation}
import org.apache.spark.sql.execution.columnar._
import org.apache.spark.sql.execution.command.CommandUtils
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Relation, V2TableRefreshUtil}
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.execution.ui.SparkListenerSQLAdaptiveExecutionUpdate
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.connector.SchemaAlignmentConfig
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{CharType, StringType, StructField, StructType, VarcharType}
import org.apache.spark.sql.util.{CaseInsensitiveStringMap, PartitionKeyedAccumulator}
import org.apache.spark.storage.{RDDBlockId, StorageLevel}
import org.apache.spark.storage.StorageLevel.{MEMORY_AND_DISK, MEMORY_AND_DISK_2, MEMORY_ONLY}
import org.apache.spark.tags.SlowSQLTest
import org.apache.spark.unsafe.types.CalendarInterval
import org.apache.spark.util.{AccumulatorContext, ThreadUtils, Utils}

private case class BigData(s: String)

/**
 * Lets a test hold a cache build inside its job until the test releases it. Tasks run in the
 * driver JVM in these tests, so a UDF reaches this object without serializing the latches.
 */
private object BlockingCacheBuild {
  @volatile var fail = false
  @volatile var started = new CountDownLatch(1)
  @volatile var release = new CountDownLatch(1)

  def reset(): Unit = {
    fail = true
    started = new CountDownLatch(1)
    release = new CountDownLatch(1)
  }

  /** While `fail` is set, waits for the release and then fails the task. */
  def check(): Unit = if (fail) {
    started.countDown()
    release.await(2, TimeUnit.MINUTES)
    throw new Exception("blocked cache build failed")
  }
}

class UnversionedCacheTableCatalog extends InMemoryCatalog {
  // Both CREATE and ALTER must produce unversioned tables.
  // scalastyle:off argcount
  override protected def newInMemoryTable(
      name: String,
      columns: Array[V2Column],
      partitioning: Array[Transform],
      properties: util.Map[String, String],
      constraints: Array[Constraint],
      distribution: Distribution,
      ordering: Array[SortOrder],
      requiredNumPartitions: Option[Int],
      advisoryPartitionSize: Option[Long],
      distributionStrictlyRequired: Boolean,
      numRowsPerSplit: Int,
      id: String,
      schemaAlignmentConfig: SchemaAlignmentConfig): InMemoryTable = {
    // scalastyle:on argcount
    new InMemoryTable(name, columns, partitioning, properties, constraints, distribution,
      ordering, requiredNumPartitions, advisoryPartitionSize, distributionStrictlyRequired,
      numRowsPerSplit, id, schemaAlignmentConfig) {
      override def version(): String = null
      override def setVersion(version: String): Unit = ()
    }
  }
}

/**
 * A pass-through node that counts how many times it is copied with a new child, i.e. how many
 * times a plan containing it is rewritten.
 */
private case class CopyCountingNode(child: LogicalPlan) extends UnaryNode {
  override def output: Seq[Attribute] = child.output

  override protected def withNewChildInternal(newChild: LogicalPlan): CopyCountingNode = {
    CopyCountingNode.numCopies.incrementAndGet()
    copy(child = newChild)
  }
}

private object CopyCountingNode {
  val numCopies = new AtomicInteger(0)
}

private object CopyCountingNodeStrategy extends SparkStrategy {
  override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case CopyCountingNode(child) => planLater(child) :: Nil
    case _ => Nil
  }
}

@SlowSQLTest
class CachedTableSuite extends SharedSparkSession
  with AdaptiveSparkPlanHelper {
  import testImplicits._

  override def sparkConf: SparkConf = super.sparkConf
    .set("spark.sql.catalog.testcat", classOf[InMemoryCatalog].getName)
    .set("spark.sql.catalog.testcat.copyOnLoad", "true")

  setupTestData()

  override def afterEach(): Unit = {
    try {
      spark.catalog.clearCache()
    } finally {
      super.afterEach()
    }
  }

  def rddIdOf(tableName: String): Int = {
    val plan = spark.table(tableName).queryExecution.sparkPlan
    plan.collect {
      case InMemoryTableScanExec(_, _, relation) =>
        relation.cacheBuilder.cachedColumnBuffers.id
      case _ =>
        fail(s"Table $tableName is not cached\n" + plan)
    }.head
  }

  def isMaterialized(rddId: Int): Boolean = {
    val maybeBlock = sparkContext.env.blockManager.get(RDDBlockId(rddId, 0))
    maybeBlock.foreach(_ => sparkContext.env.blockManager.releaseLock(RDDBlockId(rddId, 0)))
    maybeBlock.nonEmpty
  }

  def isExpectStorageLevel(rddId: Int, level: DataReadMethod): Boolean = {
    val maybeBlock = sparkContext.env.blockManager.get(RDDBlockId(rddId, 0))
    val isExpectLevel = maybeBlock.forall(_.readMethod === level)
    maybeBlock.foreach(_ => sparkContext.env.blockManager.releaseLock(RDDBlockId(rddId, 0)))
    maybeBlock.nonEmpty && isExpectLevel
  }

  private def getNumInMemoryRelations(ds: Dataset[_]): Int = {
    val plan = ds.queryExecution.withCachedData
    var sum = plan.collect { case _: InMemoryRelation => 1 }.sum
    plan.transformAllExpressions {
      case e: SubqueryExpression =>
        sum += getNumInMemoryRelations(e.plan)
        e
    }
    sum
  }

  private def getNumInMemoryTablesInSubquery(plan: SparkPlan): Int = {
    plan.expressions.flatMap(_.collect {
      case sub: ExecSubqueryExpression => getNumInMemoryTablesRecursively(sub.plan)
    }).sum
  }

  private def getNumInMemoryTablesRecursively(plan: SparkPlan): Int = {
    collect(plan) {
      case inMemoryTable @ InMemoryTableScanExec(_, _, relation) =>
        getNumInMemoryTablesRecursively(relation.cachedPlan) +
          getNumInMemoryTablesInSubquery(inMemoryTable) + 1
      case p =>
        getNumInMemoryTablesInSubquery(p)
    }.sum
  }

  test("cache temp table") {
    withTempView("tempTable") {
      testData.select("key").createOrReplaceTempView("tempTable")
      assertCached(sql("SELECT COUNT(*) FROM tempTable"), 0)
      spark.catalog.cacheTable("tempTable")
      assertCached(sql("SELECT COUNT(*) FROM tempTable"))
      uncacheTable("tempTable")
    }
  }

  test("unpersist an uncached table will not raise exception") {
    assert(None == spark.sharedState.cacheManager.lookupCachedData(testData))
    testData.unpersist(blocking = true)
    assert(None == spark.sharedState.cacheManager.lookupCachedData(testData))
    testData.unpersist(blocking = false)
    assert(None == spark.sharedState.cacheManager.lookupCachedData(testData))
    testData.persist()
    assert(None != spark.sharedState.cacheManager.lookupCachedData(testData))
    testData.unpersist(blocking = true)
    assert(None == spark.sharedState.cacheManager.lookupCachedData(testData))
    testData.unpersist(blocking = false)
    assert(None == spark.sharedState.cacheManager.lookupCachedData(testData))
  }

  test("cache table as select") {
    withTempView("tempTable") {
      sql("CACHE TABLE tempTable AS SELECT key FROM testData")
      assertCached(sql("SELECT COUNT(*) FROM tempTable"))
      uncacheTable("tempTable")
    }
  }

  test("cache table as select - existing temp view") {
    withTempView("tempView") {
      sql("CREATE TEMPORARY VIEW tempView as SELECT 1")
      val e = intercept[TempTableAlreadyExistsException] {
        sql("CACHE TABLE tempView AS SELECT 1")
      }
      checkError(e,
        condition = "TEMP_TABLE_OR_VIEW_ALREADY_EXISTS",
        parameters = Map("relationName" -> "`tempView`"))
    }
  }

  test("uncaching temp table") {
    withTempView("tempTable1", "tempTable2") {
      testData.select("key").createOrReplaceTempView("tempTable1")
      testData.select("key").createOrReplaceTempView("tempTable2")
      spark.catalog.cacheTable("tempTable1")

      assertCached(sql("SELECT COUNT(*) FROM tempTable1"))
      assertCached(sql("SELECT COUNT(*) FROM tempTable2"))

      // Is this valid?
      uncacheTable("tempTable2")

      // Should this be cached?
      assertCached(sql("SELECT COUNT(*) FROM tempTable1"), 0)
    }
  }

  test("too big for memory") {
    withTempView("bigData") {
      val data = "*".repeat(1000)
      sparkContext.parallelize(1 to 200000, 1).map(_ => BigData(data)).toDF()
        .createOrReplaceTempView("bigData")
      spark.table("bigData").persist(StorageLevel.MEMORY_AND_DISK)
      assert(spark.table("bigData").count() === 200000L)
      spark.table("bigData").unpersist(blocking = true)
    }
  }

  test("calling .cache() should use in-memory columnar caching") {
    spark.table("testData").cache()
    assertCached(spark.table("testData"))
    spark.table("testData").unpersist(blocking = true)
  }

  test("calling .unpersist() should drop in-memory columnar cache") {
    spark.table("testData").cache()
    spark.table("testData").count()
    spark.table("testData").unpersist(blocking = true)
    assertCached(spark.table("testData"), 0)
  }

  test("isCached") {
    spark.catalog.cacheTable("testData")

    assertCached(spark.table("testData"))
    assert(spark.table("testData").queryExecution.withCachedData match {
      case _: InMemoryRelation => true
      case _ => false
    })

    uncacheTable("testData")
    assert(!spark.catalog.isCached("testData"))
    assert(spark.table("testData").queryExecution.withCachedData match {
      case _: InMemoryRelation => false
      case _ => true
    })
  }

  test("SPARK-1669: cacheTable should be idempotent") {
    assert(!spark.table("testData").logicalPlan.isInstanceOf[InMemoryRelation])

    spark.catalog.cacheTable("testData")
    assertCached(spark.table("testData"))

    assertResult(1, "InMemoryRelation not found, testData should have been cached") {
      getNumInMemoryRelations(spark.table("testData"))
    }

    spark.catalog.cacheTable("testData")
    assertResult(0, "Double InMemoryRelations found, cacheTable() is not idempotent") {
      spark.table("testData").queryExecution.withCachedData.collect {
        case r: InMemoryRelation if r.cachedPlan.isInstanceOf[InMemoryTableScanExec] => r
      }.size
    }

    uncacheTable("testData")
  }

  test("read from cached table and uncache") {
    spark.catalog.cacheTable("testData")
    checkAnswer(spark.table("testData"), testData.collect().toSeq)
    assertCached(spark.table("testData"))

    uncacheTable("testData")
    checkAnswer(spark.table("testData"), testData.collect().toSeq)
    assertCached(spark.table("testData"), 0)
  }

  test("SELECT star from cached table") {
    withTempView("selectStar") {
      sql("SELECT * FROM testData").createOrReplaceTempView("selectStar")
      spark.catalog.cacheTable("selectStar")
      checkAnswer(
        sql("SELECT * FROM selectStar WHERE key = 1"),
        Seq(Row(1, "1")))
      uncacheTable("selectStar")
    }
  }

  test("Self-join cached") {
    val unCachedAnswer =
      sql("SELECT * FROM testData a JOIN testData b ON a.key = b.key").collect()
    spark.catalog.cacheTable("testData")
    checkAnswer(
      sql("SELECT * FROM testData a JOIN testData b ON a.key = b.key"),
      unCachedAnswer.toSeq)
    uncacheTable("testData")
  }

  test("'CACHE TABLE' and 'UNCACHE TABLE' SQL statement") {
    sql("CACHE TABLE testData")
    assertCached(spark.table("testData"))

    val rddId = rddIdOf("testData")
    assert(
      isMaterialized(rddId),
      "Eagerly cached in-memory table should have already been materialized")

    sql("UNCACHE TABLE testData")
    assert(!spark.catalog.isCached("testData"), "Table 'testData' should not be cached")

    eventually(timeout(10.seconds)) {
      assert(!isMaterialized(rddId), "Uncached in-memory table should have been unpersisted")
    }
  }

  test("CACHE TABLE tableName AS SELECT * FROM anotherTable") {
    withTempView("testCacheTable") {
      sql("CACHE TABLE testCacheTable AS SELECT * FROM testData")
      assertCached(spark.table("testCacheTable"))

      val rddId = rddIdOf("testCacheTable")
      assert(
        isMaterialized(rddId),
        "Eagerly cached in-memory table should have already been materialized")

      uncacheTable("testCacheTable")
      eventually(timeout(10.seconds)) {
        assert(!isMaterialized(rddId), "Uncached in-memory table should have been unpersisted")
      }
    }
  }

  test("CACHE TABLE tableName AS SELECT ...") {
    withTempView("testCacheTable") {
      sql("CACHE TABLE testCacheTable AS SELECT key FROM testData LIMIT 10")
      assertCached(spark.table("testCacheTable"))

      val rddId = rddIdOf("testCacheTable")
      assert(
        isMaterialized(rddId),
        "Eagerly cached in-memory table should have already been materialized")

      uncacheTable("testCacheTable")
      eventually(timeout(10.seconds)) {
        assert(!isMaterialized(rddId), "Uncached in-memory table should have been unpersisted")
      }
    }
  }

  test("CACHE LAZY TABLE tableName") {
    sql("CACHE LAZY TABLE testData")
    assertCached(spark.table("testData"))

    val rddId = rddIdOf("testData")
    assert(
      !isMaterialized(rddId),
      "Lazily cached in-memory table shouldn't be materialized eagerly")

    sql("SELECT COUNT(*) FROM testData").collect()
    assert(
      isMaterialized(rddId),
      "Lazily cached in-memory table should have been materialized")

    uncacheTable("testData")
    eventually(timeout(10.seconds)) {
      assert(!isMaterialized(rddId), "Uncached in-memory table should have been unpersisted")
    }
  }

  private def assertStorageLevel(cacheOptions: String, level: DataReadMethod): Unit = {
    sql(s"CACHE TABLE testData OPTIONS$cacheOptions")
    assertCached(spark.table("testData"))
    val rddId = rddIdOf("testData")
    assert(isExpectStorageLevel(rddId, level))
  }

  test("SQL interface support storageLevel(DISK_ONLY)") {
    assertStorageLevel("('storageLevel' 'DISK_ONLY')", Disk)
  }

  test("SQL interface support storageLevel(DISK_ONLY) with invalid options") {
    assertStorageLevel("('storageLevel' 'DISK_ONLY', 'a' '1', 'b' '2')", Disk)
  }

  test("SQL interface support storageLevel(MEMORY_ONLY)") {
    assertStorageLevel("('storageLevel' 'MEMORY_ONLY')", Memory)
  }

  test("SQL interface cache SELECT ... support storageLevel(DISK_ONLY)") {
    withTempView("testCacheSelect") {
      sql("CACHE TABLE testCacheSelect OPTIONS('storageLevel' 'DISK_ONLY') SELECT * FROM testData")
      assertCached(spark.table("testCacheSelect"))
      val rddId = rddIdOf("testCacheSelect")
      assert(isExpectStorageLevel(rddId, Disk))
    }
  }

  test("SQL interface support storageLevel(Invalid StorageLevel)") {
    val message = intercept[IllegalArgumentException] {
      sql("CACHE TABLE testData OPTIONS('storageLevel' 'invalid_storage_level')")
    }.getMessage
    assert(message.contains("Invalid StorageLevel: INVALID_STORAGE_LEVEL"))
  }

  test("SQL interface support storageLevel(with LAZY)") {
    sql("CACHE LAZY TABLE testData OPTIONS('storageLevel' 'disk_only')")
    assertCached(spark.table("testData"))

    val rddId = rddIdOf("testData")
    assert(
      !isMaterialized(rddId),
      "Lazily cached in-memory table shouldn't be materialized eagerly")

    sql("SELECT COUNT(*) FROM testData").collect()
    assert(
      isMaterialized(rddId),
      "Lazily cached in-memory table should have been materialized")
    assert(isExpectStorageLevel(rddId, Disk))
  }

  test("InMemoryRelation statistics") {
    sql("CACHE TABLE testData")
    spark.table("testData").queryExecution.withCachedData.collect {
      case cached: InMemoryRelation =>
        val actualSizeInBytes = (1 to 100).map(i => 4 + i.toString.length + 4).sum
        assert(cached.stats.sizeInBytes === actualSizeInBytes)
    }
  }

  test("Drops temporary table") {
    withTempView("t1") {
      testData.select("key").createOrReplaceTempView("t1")
      spark.table("t1")
      spark.catalog.dropTempView("t1")
      intercept[AnalysisException](spark.table("t1"))
    }
  }

  test("Drops cached temporary table") {
    withTempView("t1", "t2") {
      testData.select("key").createOrReplaceTempView("t1")
      testData.select("key").createOrReplaceTempView("t2")
      spark.catalog.cacheTable("t1")

      assert(spark.catalog.isCached("t1"))
      assert(spark.catalog.isCached("t2"))

      spark.catalog.dropTempView("t1")
      intercept[AnalysisException](spark.table("t1"))
      assert(!spark.catalog.isCached("t2"))
    }
  }

  test("Clear all cache") {
    withTempView("t1", "t2") {
      sql("SELECT key FROM testData LIMIT 10").createOrReplaceTempView("t1")
      sql("SELECT key FROM testData LIMIT 5").createOrReplaceTempView("t2")
      spark.catalog.cacheTable("t1")
      spark.catalog.cacheTable("t2")
      spark.catalog.clearCache()
      assert(spark.sharedState.cacheManager.isEmpty)

      sql("SELECT key FROM testData LIMIT 10").createOrReplaceTempView("t1")
      sql("SELECT key FROM testData LIMIT 5").createOrReplaceTempView("t2")
      spark.catalog.cacheTable("t1")
      spark.catalog.cacheTable("t2")
      sql("Clear CACHE")
      assert(spark.sharedState.cacheManager.isEmpty)
    }
  }

  test("Ensure accumulators to be cleared after GC when uncacheTable") {
    withTempView("t1", "t2") {
      sql("SELECT key FROM testData LIMIT 10").createOrReplaceTempView("t1")
      sql("SELECT key FROM testData LIMIT 5").createOrReplaceTempView("t2")

      spark.catalog.cacheTable("t1")
      spark.catalog.cacheTable("t2")

      sql("SELECT * FROM t1").count()
      sql("SELECT * FROM t2").count()
      sql("SELECT * FROM t1").count()
      sql("SELECT * FROM t2").count()

      val toBeCleanedAccIds = new HashSet[Long]

      val accId1 = spark.table("t1").queryExecution.withCachedData.collect {
        case i: InMemoryRelation => i.cacheBuilder.materializationAccumulatorId
      }.head
      toBeCleanedAccIds += accId1

      val accId2 = spark.table("t1").queryExecution.withCachedData.collect {
        case i: InMemoryRelation => i.cacheBuilder.materializationAccumulatorId
      }.head
      toBeCleanedAccIds += accId2

      val cleanerListener = new CleanerListener {
        def rddCleaned(rddId: Int): Unit = {}
        def shuffleCleaned(shuffleId: Int): Unit = {}
        def broadcastCleaned(broadcastId: Long): Unit = {}
        def accumCleaned(accId: Long): Unit = {
          toBeCleanedAccIds.synchronized { toBeCleanedAccIds -= accId }
        }
        def checkpointCleaned(rddId: Long): Unit = {}
      }
      spark.sparkContext.cleaner.get.attachListener(cleanerListener)

      uncacheTable("t1")
      uncacheTable("t2")

      System.gc()

      eventually(timeout(10.seconds)) {
        assert(toBeCleanedAccIds.synchronized { toBeCleanedAccIds.isEmpty },
          "batchStats accumulators should be cleared after GC when uncacheTable")
      }

      assert(AccumulatorContext.get(accId1).isEmpty)
      assert(AccumulatorContext.get(accId2).isEmpty)
    }
  }

  test("SPARK-57547: clearCache isolates materialization bookkeeping by cache generation") {
    val df = spark.range(0, 100, 1, numPartitions = 4).filter($"id" >= 0)
    df.cache()
    try {
      val cacheRelations = df.queryExecution.withCachedData.collect {
        case i: InMemoryRelation => i
      }
      assert(cacheRelations.length == 1)
      val builder = cacheRelations.head.cacheBuilder
      // Force the cache build directly (a plain df action can be served from the query-result
      // cache and skip the rebuild after clearCache).
      builder.cachedColumnBuffers.count()
      assert(builder.isCachedColumnBuffersLoaded)
      assert(builder.materializedRowCount == 100L)
      val oldAccumulatorId = builder.materializationAccumulatorId
      val oldAccumulator = AccumulatorContext.get(oldAccumulatorId).get
        .asInstanceOf[PartitionKeyedAccumulator[(Long, Long)]]

      builder.clearCache()
      assert(builder.materializationAccumulatorId != oldAccumulatorId)
      assert(!builder.isCachedColumnBuffersLoaded)
      assert(builder.materializedRowCount == 0L)
      assert(builder.materializedSizeInBytes == 0L)

      // Simulate tasks from the previous cache generation completing after clearCache. Their
      // updates must remain isolated from the new generation.
      (0 until 4).foreach(partitionId => oldAccumulator.add((partitionId, (1L, 1L))))
      assert(builder.materializedRowCount == 0L)
      assert(builder.materializedSizeInBytes == 0L)
      val rebuiltBuffers = builder.cachedColumnBuffers
      assert(!builder.isCachedColumnBuffersLoaded)

      rebuiltBuffers.count()
      assert(builder.isCachedColumnBuffersLoaded)
      assert(builder.materializedRowCount == 100L)
      val rebuiltSizeInBytes = builder.materializedSizeInBytes
      assert(rebuiltSizeInBytes > 0L)

      oldAccumulator.add((0, (999L, 999L)))
      assert(builder.materializedRowCount == 100L)
      assert(builder.materializedSizeInBytes == rebuiltSizeInBytes)
    } finally {
      df.unpersist(blocking = true)
    }
  }

  test("SPARK-10327 Cache Table is not working while subquery has alias in its project list") {
    withTempView("abc") {
      sparkContext.parallelize((1, 1) :: (2, 2) :: Nil)
        .toDF("key", "value").selectExpr("key", "value", "key+1").createOrReplaceTempView("abc")
      spark.catalog.cacheTable("abc")

      val sparkPlan = sql(
        """select a.key, b.key, c.key from
          |abc a join abc b on a.key=b.key
          |join abc c on a.key=c.key""".stripMargin).queryExecution.sparkPlan

      assert(sparkPlan.collect { case e: InMemoryTableScanExec => e }.size === 3)
      assert(sparkPlan.collectFirst { case e: RDDScanExec => e }.isEmpty)
    }
  }

  /**
   * Verifies that the plan for `df` contains `expected` number of Exchange operators.
   */
  private def verifyNumExchanges(df: classic.DataFrame, expected: Int): Unit = {
    withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      df.collect()
    }
    assert(
      collect(df.queryExecution.executedPlan) { case e: ShuffleExchangeExec => e }.size == expected)
  }

  test("A cached table preserves the partitioning and ordering of its cached SparkPlan") {
    // Set MAX_SINGLE_PARTITION_BYTES to Long.MaxValue to avoid inserting Exchange node
    withSQLConf(SQLConf.MAX_SINGLE_PARTITION_BYTES.key -> Long.MaxValue.toString) {
      val table3x = testData.union(testData).union(testData)
      table3x.createOrReplaceTempView("testData3x")

      sql("SELECT key, value FROM testData3x ORDER BY key").createOrReplaceTempView("orderedTable")
      spark.catalog.cacheTable("orderedTable")
      assertCached(spark.table("orderedTable"))
      // Should not have an exchange as the query is already sorted on the group by key.
      verifyNumExchanges(sql("SELECT key, count(*) FROM orderedTable GROUP BY key"), 0)
      checkAnswer(
        sql("SELECT key, count(*) FROM orderedTable GROUP BY key ORDER BY key"),
        sql("SELECT key, count(*) FROM testData3x GROUP BY key ORDER BY key").collect())
      uncacheTable("orderedTable")
      spark.catalog.dropTempView("orderedTable")

      // Set up two tables distributed in the same way. Try this with the data distributed into
      // different number of partitions.
      for (numPartitions <- 1 until 10 by 4) {
        withTempView("t1", "t2") {
          testData.repartition(numPartitions, $"key").createOrReplaceTempView("t1")
          testData2.repartition(numPartitions, $"a").createOrReplaceTempView("t2")
          spark.catalog.cacheTable("t1")
          spark.catalog.cacheTable("t2")

          // Joining them should result in no exchanges.
          verifyNumExchanges(sql("SELECT * FROM t1 t1 JOIN t2 t2 ON t1.key = t2.a"), 0)
          checkAnswer(sql("SELECT * FROM t1 t1 JOIN t2 t2 ON t1.key = t2.a"),
            sql("SELECT * FROM testData t1 JOIN testData2 t2 ON t1.key = t2.a"))

          // Grouping on the partition key should result in no exchanges
          verifyNumExchanges(sql("SELECT count(*) FROM t1 GROUP BY key"), 0)
          checkAnswer(sql("SELECT count(*) FROM t1 GROUP BY key"),
            sql("SELECT count(*) FROM testData GROUP BY key"))

          uncacheTable("t1")
          uncacheTable("t2")
        }
      }

      // Distribute the tables into non-matching number of partitions. Need to shuffle one side.
      withTempView("t1", "t2") {
        testData.repartition(6, $"key").createOrReplaceTempView("t1")
        testData2.repartition(3, $"a").createOrReplaceTempView("t2")
        spark.catalog.cacheTable("t1")
        spark.catalog.cacheTable("t2")

        val query = sql("SELECT key, value, a, b FROM t1 t1 JOIN t2 t2 ON t1.key = t2.a")
        verifyNumExchanges(query, 1)
        assert(
          stripAQEPlan(query.queryExecution.executedPlan).outputPartitioning.numPartitions === 6)
        checkAnswer(
          query,
          testData.join(testData2, $"key" === $"a").select($"key", $"value", $"a", $"b"))
        uncacheTable("t1")
        uncacheTable("t2")
      }

      // One side of join is not partitioned in the desired way. Need to shuffle one side.
      withTempView("t1", "t2") {
        testData.repartition(6, $"value").createOrReplaceTempView("t1")
        testData2.repartition(6, $"a").createOrReplaceTempView("t2")
        spark.catalog.cacheTable("t1")
        spark.catalog.cacheTable("t2")

        val query = sql("SELECT key, value, a, b FROM t1 t1 JOIN t2 t2 ON t1.key = t2.a")
        verifyNumExchanges(query, 1)
        assert(
          stripAQEPlan(query.queryExecution.executedPlan).outputPartitioning.numPartitions === 6)
        checkAnswer(
          query,
          testData.join(testData2, $"key" === $"a").select($"key", $"value", $"a", $"b"))
        uncacheTable("t1")
        uncacheTable("t2")
      }

      withTempView("t1", "t2") {
        testData.repartition(6, $"value").createOrReplaceTempView("t1")
        testData2.repartition(12, $"a").createOrReplaceTempView("t2")
        spark.catalog.cacheTable("t1")
        spark.catalog.cacheTable("t2")

        val query = sql("SELECT key, value, a, b FROM t1 t1 JOIN t2 t2 ON t1.key = t2.a")
        verifyNumExchanges(query, 1)
        assert(
          stripAQEPlan(query.queryExecution.executedPlan).outputPartitioning.numPartitions === 12)
        checkAnswer(
          query,
          testData.join(testData2, $"key" === $"a").select($"key", $"value", $"a", $"b"))
        uncacheTable("t1")
        uncacheTable("t2")
      }

      // One side of join is not partitioned in the desired way. We'll only shuffle this side.
      withTempView("t1", "t2") {
        testData.repartition(6, $"value").createOrReplaceTempView("t1")
        testData2.repartition(3, $"a").createOrReplaceTempView("t2")
        spark.catalog.cacheTable("t1")
        spark.catalog.cacheTable("t2")

        val query = sql("SELECT key, value, a, b FROM t1 t1 JOIN t2 t2 ON t1.key = t2.a")
        verifyNumExchanges(query, 1)
        checkAnswer(
          query,
          testData.join(testData2, $"key" === $"a").select($"key", $"value", $"a", $"b"))
        uncacheTable("t1")
        uncacheTable("t2")
      }

      // repartition's column ordering is different from group by column ordering.
      // But they use the same set of columns.
      withTempView("t1") {
        testData.repartition(6, $"value", $"key").createOrReplaceTempView("t1")
        spark.catalog.cacheTable("t1")

        val query = sql("SELECT value, key from t1 group by key, value")
        verifyNumExchanges(query, 0)
        checkAnswer(
          query,
          testData.distinct().select($"value", $"key"))
        uncacheTable("t1")
      }

      // repartition's column ordering is different from join condition's column ordering.
      // We will still shuffle because hashcodes of a row depend on the column ordering.
      // If we do not shuffle, we may actually partition two tables in totally two different way.
      // See PartitioningSuite for more details.
      withTempView("t1", "t2") {
        val df1 = testData
        df1.repartition(6, $"value", $"key").createOrReplaceTempView("t1")
        val df2 = testData2.select($"a", $"b".cast("string"))
        df2.repartition(6, $"a", $"b").createOrReplaceTempView("t2")
        spark.catalog.cacheTable("t1")
        spark.catalog.cacheTable("t2")

        val query =
          sql("SELECT key, value, a, b FROM t1 t1 JOIN t2 t2 ON t1.key = t2.a and t1.value = t2.b")
        verifyNumExchanges(query, 1)
        assert(
          stripAQEPlan(query.queryExecution.executedPlan).outputPartitioning.numPartitions === 6)
        checkAnswer(
          query,
          df1.join(df2, $"key" === $"a" && $"value" === $"b").select($"key", $"value", $"a", $"b"))
        uncacheTable("t1")
        uncacheTable("t2")
      }
    }
  }

  test("SPARK-15870 DataFrame can't execute after uncacheTable") {
    withTempView("selectStar") {
      val selectStar = sql("SELECT * FROM testData WHERE key = 1")
      selectStar.createOrReplaceTempView("selectStar")

      spark.catalog.cacheTable("selectStar")
      checkAnswer(
        selectStar,
        Seq(Row(1, "1")))

      uncacheTable("selectStar")
      checkAnswer(
        selectStar,
        Seq(Row(1, "1")))
    }
  }

  test("SPARK-15915 Logical plans should use canonicalized plan when override sameResult") {
    withTempView("localRelation") {
      val localRelation = Seq(1, 2, 3).toDF()
      localRelation.createOrReplaceTempView("localRelation")

      spark.catalog.cacheTable("localRelation")
      assert(getNumInMemoryRelations(localRelation) == 1)
    }
  }

  test("SPARK-19093 Caching in side subquery") {
    withTempView("t1") {
      Seq(1).toDF("c1").createOrReplaceTempView("t1")
      spark.catalog.cacheTable("t1")
      val ds =
        sql(
          """
            |SELECT * FROM t1
            |WHERE
            |NOT EXISTS (SELECT * FROM t1)
          """.stripMargin)
      assert(getNumInMemoryRelations(ds) == 2)
    }
  }

  test("SPARK-19093 scalar and nested predicate query") {
    withTempView("t1", "t2", "t3", "t4") {
      Seq(1).toDF("c1").createOrReplaceTempView("t1")
      Seq(2).toDF("c1").createOrReplaceTempView("t2")
      Seq(1).toDF("c1").createOrReplaceTempView("t3")
      Seq(1).toDF("c1").createOrReplaceTempView("t4")
      spark.catalog.cacheTable("t1")
      spark.catalog.cacheTable("t2")
      spark.catalog.cacheTable("t3")
      spark.catalog.cacheTable("t4")

      // Nested predicate subquery
      val ds =
        sql(
        """
          |SELECT * FROM t1
          |WHERE
          |c1 IN (SELECT c1 FROM t2 WHERE c1 IN (SELECT c1 FROM t3 WHERE c1 = 1))
        """.stripMargin)
      assert(getNumInMemoryRelations(ds) == 3)

      // Scalar subquery and predicate subquery
      val ds2 =
        sql(
          """
            |SELECT * FROM (SELECT c1, max(c1) FROM t1 GROUP BY c1)
            |WHERE
            |c1 = (SELECT max(c1) FROM t2 GROUP BY c1)
            |OR
            |EXISTS (SELECT c1 FROM t3)
            |OR
            |c1 IN (SELECT c1 FROM t4)
          """.stripMargin)
      assert(getNumInMemoryRelations(ds2) == 4)
    }
  }

  test("SPARK-19765: UNCACHE TABLE should un-cache all cached plans that refer to this table") {
    withTable("t") {
      withTempPath { path =>
        Seq(1 -> "a").toDF("i", "j").write.parquet(path.getCanonicalPath)
        sql(s"CREATE TABLE t USING parquet LOCATION '${path.toURI}'")
        spark.catalog.cacheTable("t")
        spark.table("t").select($"i").cache()
        checkAnswer(spark.table("t").select($"i"), Row(1))
        assertCached(spark.table("t").select($"i"))

        Utils.deleteRecursively(path)
        spark.sessionState.catalog.refreshTable(TableIdentifier("t"))
        uncacheTable("t")
        assert(spark.table("t").select($"i").count() == 0)
        assert(getNumInMemoryRelations(spark.table("t").select($"i")) == 0)
      }
    }
  }

  test("refreshByPath should refresh all cached plans with the specified path") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath()

      spark.range(10).write.mode("overwrite").parquet(path)
      spark.read.parquet(path).cache()
      spark.read.parquet(path).filter($"id" > 4).cache()
      assert(spark.read.parquet(path).filter($"id" > 4).count() == 5)

      spark.range(20).write.mode("overwrite").parquet(path)
      spark.catalog.refreshByPath(path)
      assert(spark.read.parquet(path).count() == 20)
      assert(spark.read.parquet(path).filter($"id" > 4).count() == 15)
    }
  }

  test("SPARK-19993 simple subquery caching") {
    withTempView("t1", "t2") {
      Seq(1).toDF("c1").createOrReplaceTempView("t1")
      Seq(2).toDF("c1").createOrReplaceTempView("t2")

      val sql1 =
        """
          |SELECT * FROM t1
          |WHERE
          |NOT EXISTS (SELECT * FROM t2)
        """.stripMargin
      sql(sql1).cache()

      val cachedDs = sql(sql1)
      assert(getNumInMemoryRelations(cachedDs) == 1)

      // Additional predicate in the subquery plan should cause a cache miss
      val cachedMissDs =
      sql(
        """
          |SELECT * FROM t1
          |WHERE
          |NOT EXISTS (SELECT * FROM t2 where c1 = 0)
        """.stripMargin)
      assert(getNumInMemoryRelations(cachedMissDs) == 0)
    }
  }

  test("SPARK-19993 subquery caching with correlated predicates") {
    withTempView("t1", "t2") {
      Seq(1).toDF("c1").createOrReplaceTempView("t1")
      Seq(1).toDF("c1").createOrReplaceTempView("t2")

      // Simple correlated predicate in subquery
      val sqlText =
        """
          |SELECT * FROM t1
          |WHERE
          |t1.c1 in (SELECT t2.c1 FROM t2 where t1.c1 = t2.c1)
        """.stripMargin
      sql(sqlText).cache()

      val cachedDs = sql(sqlText)
      assert(getNumInMemoryRelations(cachedDs) == 1)
    }
  }

  test("SPARK-19993 subquery with cached underlying relation") {
    withTempView("t1") {
      Seq(false, true).foreach { enabled =>
        withSQLConf(
          SQLConf.CAN_CHANGE_CACHED_PLAN_OUTPUT_PARTITIONING.key -> enabled.toString,
          SQLConf.ADAPTIVE_OPTIMIZER_EXCLUDED_RULES.key ->
            AQEPropagateEmptyRelation.ruleName) {

          Seq(1).toDF("c1").createOrReplaceTempView("t1")
          spark.catalog.cacheTable("t1")

          // underlying table t1 is cached as well as the query that refers to it.
          val sqlText =
            """
              |SELECT * FROM t1
              |WHERE
              |NOT EXISTS (SELECT * FROM t1)
            """.stripMargin
          val ds = sql(sqlText)
          assert(getNumInMemoryRelations(ds) == 2)

          val cachedDs = sql(sqlText).cache()
          cachedDs.collect()
          assert(getNumInMemoryTablesRecursively(cachedDs.queryExecution.executedPlan) == 3)

          cachedDs.unpersist()
          spark.catalog.uncacheTable("t1")
        }
      }
    }
  }

  test("SPARK-19993 nested subquery caching and scalar + predicate subqueries") {
    withTempView("t1", "t2", "t3", "t4") {
      Seq(1).toDF("c1").createOrReplaceTempView("t1")
      Seq(2).toDF("c1").createOrReplaceTempView("t2")
      Seq(1).toDF("c1").createOrReplaceTempView("t3")
      Seq(1).toDF("c1").createOrReplaceTempView("t4")

      // Nested predicate subquery
      val sql1 =
        """
          |SELECT * FROM t1
          |WHERE
          |c1 IN (SELECT c1 FROM t2 WHERE c1 IN (SELECT c1 FROM t3 WHERE c1 = 1))
        """.stripMargin
      sql(sql1).cache()

      val cachedDs = sql(sql1)
      assert(getNumInMemoryRelations(cachedDs) == 1)

      // Scalar subquery and predicate subquery
      val sql2 =
        """
          |SELECT * FROM (SELECT c1, max(c1) FROM t1 GROUP BY c1)
          |WHERE
          |c1 = (SELECT max(c1) FROM t2 GROUP BY c1)
          |OR
          |EXISTS (SELECT c1 FROM t3)
          |OR
          |c1 IN (SELECT c1 FROM t4)
        """.stripMargin
      sql(sql2).cache()

      val cachedDs2 = sql(sql2)
      assert(getNumInMemoryRelations(cachedDs2) == 1)
    }
  }

  test("SPARK-23312: vectorized cache reader can be disabled") {
    Seq(true, false).foreach { vectorized =>
      withSQLConf(SQLConf.CACHE_VECTORIZED_READER_ENABLED.key -> vectorized.toString) {
        val df1 = spark.range(10).cache()
        val df2 = spark.range(10).cache()
        val union = df1.union(df2)
        union.queryExecution.executedPlan.foreach {
          case i: InMemoryTableScanExec =>
            assert(i.supportsColumnar == vectorized)
          case _ =>
        }
      }
    }
  }

  test("SPARK-37369: Avoid redundant ColumnarToRow transition on InMemoryTableScan") {
    Seq(true, false).foreach { vectorized =>
      withSQLConf(SQLConf.CACHE_VECTORIZED_READER_ENABLED.key -> vectorized.toString) {
        val cache = spark.range(10).cache()
        val df = cache.filter($"id" > 0)
        val columnarToRow = df.queryExecution.executedPlan.collectFirst {
          case c: ColumnarToRowExec => c
        }
        assert(columnarToRow.isEmpty)
      }
    }
  }

  private def checkIfNoJobTriggered[T](f: => T): T = {
    var numJobTriggered = 0
    val jobListener = new SparkListener {
      override def onJobStart(jobStart: SparkListenerJobStart): Unit = {
        numJobTriggered += 1
      }
    }
    sparkContext.addSparkListener(jobListener)
    try {
      val result = f
      sparkContext.listenerBus.waitUntilEmpty()
      assert(numJobTriggered === 0)
      result
    } finally {
      sparkContext.removeSparkListener(jobListener)
    }
  }

  test("SPARK-23880 table cache should be lazy and don't trigger any jobs") {
    val cachedData = checkIfNoJobTriggered {
      spark.range(1002).filter($"id" > 1000).orderBy($"id".desc).cache()
    }
    assert(cachedData.collect() === Seq(1001))
  }

  test("SPARK-24596 Non-cascading Cache Invalidation - uncache temporary view") {
    withTempView("t1", "t2") {
      sql("CACHE TABLE t1 AS SELECT * FROM testData WHERE key > 1")
      sql("CACHE TABLE t2 as SELECT * FROM t1 WHERE value > 1")

      assert(spark.catalog.isCached("t1"))
      assert(spark.catalog.isCached("t2"))
      sql("UNCACHE TABLE t1")
      assert(!spark.catalog.isCached("t1"))
      assert(spark.catalog.isCached("t2"))
    }
  }

  test("SPARK-24596, SPARK-34052: cascading cache invalidation - drop temporary view") {
    Seq(true, false).foreach { storeAnalyzed =>
      withSQLConf(SQLConf.STORE_ANALYZED_PLAN_FOR_VIEW.key -> storeAnalyzed.toString) {
        withTempView("t1", "t2") {
          sql("CACHE TABLE t1 AS SELECT * FROM testData WHERE key > 1")
          sql("CACHE TABLE t2 as SELECT * FROM t1 WHERE value > 1")

          assert(spark.catalog.isCached("t1"))
          assert(spark.catalog.isCached("t2"))

          val oldView = spark.table("t2")
          sql("DROP VIEW t1")

          // dropping a temp view trigger cache invalidation on dependents iff the config is
          // turned off
          assert(storeAnalyzed ==
            spark.sharedState.cacheManager.lookupCachedData(oldView).isDefined)
          if (!storeAnalyzed) {
            // t2 should become invalid after t1 is dropped
            val e = intercept[AnalysisException](spark.catalog.isCached("t2"))
            checkErrorTableNotFound(e, "`t1`",
              ExpectedContext("VIEW", "t2", 14, 15, "t1"))
          }
        }
      }
    }
  }

  test("SPARK-24596, SPARK-34052: cascading cache invalidation - drop persistent view") {
    Seq(true, false).foreach { storeAnalyzed =>
      withSQLConf(SQLConf.STORE_ANALYZED_PLAN_FOR_VIEW.key -> storeAnalyzed.toString) {
        withTable("t") {
          spark.range(1, 10).toDF("key").withColumn("value", $"key" * 2)
            .write.format("json").saveAsTable("t")
          withView("t1") {
            withTempView("t2") {
              sql("CREATE VIEW t1 AS SELECT * FROM t WHERE key > 1")

              sql("CACHE TABLE t1")
              sql("CACHE TABLE t2 AS SELECT * FROM t1 WHERE value > 1")

              assert(spark.catalog.isCached("t1"))
              assert(spark.catalog.isCached("t2"))

              val oldView = spark.table("t2")
              sql("DROP VIEW t1")

              // dropping a permanent view always trigger cache invalidation on dependents
              assert(spark.sharedState.cacheManager.lookupCachedData(oldView).isEmpty)
              if (!storeAnalyzed) {
                // t2 should become invalid after t1 is dropped
                val e = intercept[AnalysisException](spark.catalog.isCached("t2"))
                checkErrorTableNotFound(e, "`t1`",
                  ExpectedContext("VIEW", "t2", 14, 15, "t1"))
              }
            }
          }
        }
      }
    }
  }

  test("SPARK-24596 Non-cascading Cache Invalidation - uncache table") {
    withTable("t") {
      spark.range(1, 10).toDF("key").withColumn("value", $"key" * 2)
        .write.format("json").saveAsTable("t")
      withTempView("t1", "t2") {
        sql("CACHE TABLE t")
        sql("CACHE TABLE t1 AS SELECT * FROM t WHERE key > 1")
        sql("CACHE TABLE t2 AS SELECT * FROM t1 WHERE value > 1")

        assert(spark.catalog.isCached("t"))
        assert(spark.catalog.isCached("t1"))
        assert(spark.catalog.isCached("t2"))
        sql("UNCACHE TABLE t")
        assert(!spark.catalog.isCached("t"))
        assert(!spark.catalog.isCached("t1"))
        assert(!spark.catalog.isCached("t2"))
      }
    }
  }

  test("Cache should respect the hint") {
    def testHint(df: classic.Dataset[_], expectedHint: JoinStrategyHint): Unit = {
      val df2 = spark.range(2000).cache()
      df2.count()

      def checkHintExists(): Unit = {
        // Test the broadcast hint.
        val joinPlan = df.join(df2, "id").queryExecution.optimizedPlan
        val joinHints = joinPlan.collect {
          case Join(_, _, _, _, hint) => hint
        }
        assert(joinHints.size == 1)
        assert(joinHints(0).leftHint.get.strategy.contains(expectedHint))
        assert(joinHints(0).rightHint.isEmpty)
      }

      // Make sure the hint does exist when `df` is not cached.
      checkHintExists()

      df.cache()
      try {
        df.count()
        // Make sure the hint still exists when `df` is cached.
        checkHintExists()
      } finally {
        // Clean-up
        df.unpersist()
      }
    }

    // The hint is the root node
    testHint(broadcast(spark.range(1000)), BROADCAST)
    // The hint is under subquery alias
    testHint(broadcast(spark.range(1000)).as("df"), BROADCAST)
    // The hint is under filter
    testHint(broadcast(spark.range(1000)).filter($"id" > 100), BROADCAST)
    // If there are 2 adjacent hints, the top one takes effect.
    testHint(
      spark.range(1000)
        .hint("SHUFFLE_MERGE")
        .hint("SHUFFLE_HASH")
        .as("df"),
      SHUFFLE_HASH)
  }

  test("analyzes column statistics in cached query") {
    def query(): classic.DataFrame = {
      spark.range(100)
        .selectExpr("id % 3 AS c0", "id % 5 AS c1", "2 AS c2")
        .groupBy("c0")
        .agg(avg("c1").as("v1"), sum("c2").as("v2"))
    }
    // First, checks if there is no column statistic in cached query
    val queryStats1 = query().cache().queryExecution.optimizedPlan.stats.attributeStats
    assert(queryStats1.map(_._1.name).isEmpty)

    val cacheManager = spark.sharedState.cacheManager
    val cachedData = cacheManager.lookupCachedData(query())
    assert(cachedData.isDefined)
    val queryAttrs = cachedData.get.plan.output
    assert(queryAttrs.size === 3)
    val (c0, v1, v2) = (queryAttrs(0), queryAttrs(1), queryAttrs(2))

    // Analyzes one column in the query output
    cacheManager.analyzeColumnCacheQuery(spark, cachedData.get, v1 :: Nil)
    val queryStats2 = query().queryExecution.optimizedPlan.stats.attributeStats
    assert(queryStats2.map(_._1.name).toSet === Set("v1"))

    // Analyzes two more columns
    cacheManager.analyzeColumnCacheQuery(spark, cachedData.get, c0 :: v2 :: Nil)
    val queryStats3 = query().queryExecution.optimizedPlan.stats.attributeStats
    assert(queryStats3.map(_._1.name).toSet === Set("c0", "v1", "v2"))
  }

  test("SPARK-27248 refreshTable should recreate cache with same cache name and storage level") {
    // This section tests when a table is cached with its qualified name but it is refreshed with
    // its unqualified name.
    withTempDatabase { db =>
      withTempPath { path =>
        withTable(s"$db.cachedTable") {
          // Create table 'cachedTable' in temp db for testing purpose.
          spark.catalog.createTable(
            s"$db.cachedTable",
            "PARQUET",
            StructType(Array(StructField("key", StringType))),
            Map("LOCATION" -> path.toURI.toString))

          withCache(s"$db.cachedTable") {
            // Cache the table 'cachedTable' in temp db with qualified table name with storage level
            // MEMORY_ONLY, and then check whether the table is cached with expected name and
            // storage level.
            spark.catalog.cacheTable(s"$db.cachedTable", MEMORY_ONLY)
            assertCached(spark.table(s"$db.cachedTable"), s"$db.cachedTable", MEMORY_ONLY)
            assert(spark.catalog.isCached(s"$db.cachedTable"),
              s"Table '$db.cachedTable' should be cached.")

            // Refresh the table 'cachedTable' in temp db with qualified table name, and then check
            // whether the table is still cached with the same name and storage level.
            // Without bug fix 'SPARK-27248', the recreated cache storage level will be default
            // storage level 'MEMORY_AND_DISK', instead of 'MEMORY_ONLY'.
            spark.catalog.refreshTable(s"$db.cachedTable")
            assertCached(spark.table(s"$db.cachedTable"), s"$db.cachedTable", MEMORY_ONLY)
            assert(spark.catalog.isCached(s"$db.cachedTable"),
              s"Table '$db.cachedTable' should be cached after refreshing with its qualified name.")

            // Change the active database to the temp db and refresh the table with unqualified
            // table name, and then check whether the table is still cached with the same name and
            // storage level.
            // Without bug fix 'SPARK-27248', the recreated cache name will be changed to
            // 'cachedTable', instead of '$db.cachedTable'
            activateDatabase(db) {
              spark.catalog.refreshTable("cachedTable")
              assertCached(spark.table("cachedTable"), s"$db.cachedTable", MEMORY_ONLY)
              assert(spark.catalog.isCached("cachedTable"),
                s"Table '$db.cachedTable' should be cached after refreshing with its " +
                  "unqualified name.")
            }
          }
        }
      }

      // This section tests when a table is cached with its unqualified name but it is refreshed
      // with its qualified name.
      withTempPath { path =>
        withTable("cachedTable") {
          // Create table 'cachedTable' in default db for testing purpose.
          spark.catalog.createTable(
            "cachedTable",
            "PARQUET",
            StructType(Array(StructField("key", StringType))),
            Map("LOCATION" -> path.toURI.toString))
          withCache("cachedTable") {
            // Cache the table 'cachedTable' in default db without qualified table name with storage
            // level 'MEMORY_AND_DISK2', and then check whether the table is cached with expected
            // name and storage level.
            spark.catalog.cacheTable("cachedTable", MEMORY_AND_DISK_2)
            assertCached(spark.table("cachedTable"), "cachedTable", MEMORY_AND_DISK_2)
            assert(spark.catalog.isCached("cachedTable"),
              "Table 'cachedTable' should be cached.")

            // Refresh the table 'cachedTable' in default db with unqualified table name, and then
            // check whether the table is still cached with the same name and storage level.
            // Without bug fix 'SPARK-27248', the recreated cache storage level will be default
            // storage level 'MEMORY_AND_DISK', instead of 'MEMORY_AND_DISK2'.
            spark.catalog.refreshTable("cachedTable")
            assertCached(spark.table("cachedTable"), "cachedTable", MEMORY_AND_DISK_2)
            assert(spark.catalog.isCached("cachedTable"),
              "Table 'cachedTable' should be cached after refreshing with its unqualified name.")

            // Change the active database to the temp db and refresh the table with qualified
            // table name, and then check whether the table is still cached with the same name and
            // storage level.
            // Without bug fix 'SPARK-27248', the recreated cache name will be changed to
            // 'default.cachedTable', instead of 'cachedTable'
            activateDatabase(db) {
              spark.catalog.refreshTable("default.cachedTable")
              assertCached(spark.table("default.cachedTable"), "cachedTable", MEMORY_AND_DISK_2)
              assert(spark.catalog.isCached("default.cachedTable"),
                "Table 'cachedTable' should be cached after refreshing with its qualified name.")
            }
          }
        }
      }
    }
  }

  test("cache supports for intervals") {
    withTable("interval_cache", "t1") {
      Seq((1, "1 second"), (2, "2 seconds"), (2, null))
        .toDF("k", "v").write.saveAsTable("interval_cache")
      sql("CACHE TABLE t1 AS SELECT k, cast(v as interval) FROM interval_cache")
      assert(spark.catalog.isCached("t1"))
      checkAnswer(sql("SELECT * FROM t1 WHERE k = 1"),
        Row(1, new CalendarInterval(0, 0, DateTimeConstants.MICROS_PER_SECOND)))
      sql("UNCACHE TABLE t1")
      assert(!spark.catalog.isCached("t1"))
    }
  }

  test("SPARK-35243: cache supports for YearMonthIntervalType and DayTimeIntervalType") {
    withTempView("ymi_dti_interval_cache") {
      Seq((1, Period.ofYears(1), Duration.ofDays(1)),
        (2, Period.ofYears(2), Duration.ofDays(2)))
        .toDF("k", "v1", "v2").createTempView("ymi_dti_interval_cache")
      sql("CACHE TABLE tmp AS SELECT k, v1, v2 FROM ymi_dti_interval_cache")
      assert(spark.catalog.isCached("tmp"))
      checkAnswer(sql("SELECT * FROM tmp WHERE k = 1"),
        Row(1, Period.ofYears(1), Duration.ofDays(1)))
      sql("UNCACHE TABLE tmp")
      assert(!spark.catalog.isCached("tmp"))
    }
  }

  test("SPARK-30494 Fix the leak of cached data when replace an existing view") {
    withTempView("tempView") {
      spark.catalog.clearCache()
      sql("create or replace temporary view tempView as select 1")
      sql("cache table tempView")
      assert(spark.sharedState.cacheManager.lookupCachedData(sql("select 1")).isDefined)
      sql("create or replace temporary view tempView as select 1, 2")
      assert(spark.sharedState.cacheManager.lookupCachedData(sql("select 1")).isEmpty)
      sql("cache table tempView")
      assert(spark.sharedState.cacheManager.lookupCachedData(sql("select 1, 2")).isDefined)
    }

    withGlobalTempView("tempGlobalTempView") {
      spark.catalog.clearCache()
      sql("create or replace global temporary view tempGlobalTempView as select 1")
      sql("cache table global_temp.tempGlobalTempView")
      assert(spark.sharedState.cacheManager.lookupCachedData(sql("select 1")).isDefined)
      sql("create or replace global temporary view tempGlobalTempView as select 1, 2")
      assert(spark.sharedState.cacheManager.lookupCachedData(sql("select 1")).isEmpty)
      sql("cache table global_temp.tempGlobalTempView")
      assert(spark.sharedState.cacheManager.lookupCachedData(sql("select 1, 2")).isDefined)
    }

    withView("view1") {
      spark.catalog.clearCache()
      sql("create or replace view view1 as select 1")
      sql("cache table view1")
      sql("create or replace view view1 as select 1, 2")
      sql("cache table view1")
      // the cached plan of persisted view likes below,
      // we cannot use the same assertion of temp view.
      // SubqueryAlias
      //    |
      //    + View
      //        |
      //        + Project[1 AS 1]
      spark.sharedState.cacheManager.uncacheQuery(spark.table("view1"), cascade = false)
      // make sure there is no cached data leak
      assert(spark.sharedState.cacheManager.isEmpty)
    }
  }

  test("SPARK-33228: Don't uncache data when replacing an existing view having the same plan") {
    withTempView("tempView") {
      spark.catalog.clearCache()
      val df = spark.range(1).selectExpr("id a", "id b")
      df.cache()
      assert(spark.sharedState.cacheManager.lookupCachedData(df).isDefined)
      df.createOrReplaceTempView("tempView")
      assert(spark.sharedState.cacheManager.lookupCachedData(df).isDefined)
      df.createOrReplaceTempView("tempView")
      assert(spark.sharedState.cacheManager.lookupCachedData(df).isDefined)
    }

    withTempView("tempGlobalTempView") {
      spark.catalog.clearCache()
      val df = spark.range(1).selectExpr("id a", "id b")
      df.cache()
      assert(spark.sharedState.cacheManager.lookupCachedData(df).isDefined)
      df.createOrReplaceGlobalTempView("tempGlobalTempView")
      assert(spark.sharedState.cacheManager.lookupCachedData(df).isDefined)
      df.createOrReplaceGlobalTempView("tempGlobalTempView")
      assert(spark.sharedState.cacheManager.lookupCachedData(df).isDefined)
    }
  }

  test("SPARK-33290: REFRESH TABLE should invalidate all caches referencing the table") {
    withTable("t") {
      withTempPath { path =>
        withTempView("tempView1", "tempView2") {
          Seq((1 -> "a")).toDF("i", "j").write.parquet(path.getCanonicalPath)
          sql(s"CREATE TABLE t USING parquet LOCATION '${path.toURI}'")
          sql("CREATE TEMPORARY VIEW tempView1 AS SELECT * FROM t")
          sql("CACHE TABLE tempView2 AS SELECT i FROM tempView1")
          checkAnswer(sql("SELECT * FROM tempView1"), Seq(Row(1, "a")))
          checkAnswer(sql("SELECT * FROM tempView2"), Seq(Row(1)))

          Utils.deleteRecursively(path)
          sql("REFRESH TABLE tempView1")
          checkAnswer(sql("SELECT * FROM tempView1"), Seq.empty)
          checkAnswer(sql("SELECT * FROM tempView2"), Seq.empty)
        }
      }
    }
  }

  test("SPARK-33729: REFRESH TABLE should not use cached/stale plan") {
    def moveParquetFiles(src: File, dst: File): Unit = {
      src.listFiles(new FilenameFilter {
        override def accept(dir: File, name: String): Boolean = name.endsWith("parquet")
      }).foreach { f =>
        Files.move(f.toPath, Paths.get(dst.getAbsolutePath, f.getName))
      }
      // cleanup the rest of the files
      src.listFiles().foreach(_.delete())
      src.delete()
    }

    withTable("t") {
      withTempDir { dir =>
        val path1 = new File(dir, "path1")
        Seq((1 -> "a")).toDF("i", "j").write.parquet(path1.getCanonicalPath)
        moveParquetFiles(path1, dir)
        sql(s"CREATE TABLE t (i INT, j STRING) USING parquet LOCATION '${dir.toURI}'")
        sql("CACHE TABLE t")
        checkAnswer(sql("SELECT * FROM t"), Row(1, "a") :: Nil)

        val path2 = new File(dir, "path2")
        Seq(2 -> "b").toDF("i", "j").write.parquet(path2.getCanonicalPath)
        moveParquetFiles(path2, dir)
        sql("REFRESH TABLE t")
        checkAnswer(sql("SELECT * FROM t"), Row(1, "a") :: Row(2, "b") :: Nil)
      }
    }
  }

  test("REFRESH TABLE rebuilds a cached query that reads a V1 table only in a subquery") {
    withTable("t") {
      withTempDir { dir =>
        sql(s"CREATE TABLE t (id BIGINT) USING parquet LOCATION '${dir.toURI}'")
        sql("INSERT INTO t VALUES (1)")
        val queries = Seq(
          "SELECT id FROM range(5) WHERE id IN (SELECT id FROM t)",
          // The table is read in a subquery of a subquery.
          "SELECT id FROM range(5) WHERE id IN " +
            "(SELECT id FROM range(4) WHERE id IN (SELECT id FROM t))")
        queries.foreach(sql(_).cache())
        queries.foreach(query => checkAnswer(sql(query), Row(1L)))

        // Add a data file outside Spark, so that only REFRESH TABLE can pick it up.
        withTempPath { newData =>
          Seq(3L).toDF("id").write.parquet(newData.getCanonicalPath)
          newData.listFiles().filter(_.getName.endsWith(".parquet")).foreach { f =>
            Files.move(f.toPath, Paths.get(dir.getAbsolutePath, f.getName))
          }
        }
        sql("REFRESH TABLE t")

        queries.foreach { query =>
          val cachedData = cacheManager.lookupCachedData(sql(query))
          assert(cachedData.isDefined)
          assert(!cachedData.get.cachedRepresentation.cacheBuilder.isCachedColumnBuffersLoaded)
          checkAnswer(sql(query), Seq(Row(1L), Row(3L)))
        }
      }
    }
  }

  test("REFRESH TABLE keeps a cached query whose subquery reads only another table") {
    withTable("t", "other") {
      sql("CREATE TABLE t (id BIGINT) USING parquet")
      sql("INSERT INTO t VALUES (1)")
      sql("CREATE TABLE other (id BIGINT) USING parquet")
      sql("INSERT INTO other VALUES (2)")
      val query = "SELECT id FROM range(5) WHERE id IN (SELECT id FROM other)"
      sql(query).cache()
      checkAnswer(sql(query), Row(2L))

      sql("REFRESH TABLE t")

      val cachedData = cacheManager.lookupCachedData(sql(query))
      assert(cachedData.isDefined)
      assert(cachedData.get.cachedRepresentation.cacheBuilder.isCachedColumnBuffersLoaded)
    }
  }

  test("SPARK-33647: cache table support for permanent view") {
    withView("v1") {
      spark.catalog.clearCache()
      sql("create or replace view v1 as select 1")
      sql("cache table v1")
      assert(spark.sharedState.cacheManager.lookupCachedData(sql("select 1")).isDefined)
      sql("create or replace view v1 as select 1, 2")
      assert(spark.sharedState.cacheManager.lookupCachedData(sql("select 1")).isEmpty)
      sql("cache table v1")
      assert(spark.sharedState.cacheManager.lookupCachedData(sql("select 1, 2")).isDefined)
    }
  }

  test("SPARK-34269: cache lookup with ORDER BY / LIMIT clause") {
    Seq("ORDER BY key", "LIMIT 10").foreach { clause =>
      withTable("t") {
        withTempView("v1") {
          sql("CREATE TABLE t (key bigint, value string) USING parquet")
          sql(s"CACHE TABLE v1 AS SELECT * FROM t $clause")

          val query = sql(s"SELECT * FROM t $clause")
          assert(spark.sharedState.cacheManager.lookupCachedData(query).isDefined)
        }
      }
    }
  }

  test("SPARK-34027: refresh cache in partitions recovering") {
    withTable("t") {
      sql("CREATE TABLE t (id int, part int) USING parquet PARTITIONED BY (part)")
      sql("INSERT INTO t PARTITION (part=0) SELECT 0")
      assert(!spark.catalog.isCached("t"))
      sql("CACHE TABLE t")
      assert(spark.catalog.isCached("t"))
      checkAnswer(sql("SELECT * FROM t"), Seq(Row(0, 0)))

      // Create new partition (part = 1) in the filesystem
      val information = sql("SHOW TABLE EXTENDED LIKE 't' PARTITION (part = 0)")
        .select("information")
        .first().getString(0)
      val part0Loc = information
        .split("\\r?\\n")
        .filter(_.startsWith("Location:"))
        .head
        .replace("Location: file:", "")
      Utils.copyDirectory(
        new File(part0Loc),
        new File(part0Loc.replace("part=0", "part=1")))

      sql("ALTER TABLE t RECOVER PARTITIONS")
      assert(spark.catalog.isCached("t"))
      checkAnswer(sql("SELECT * FROM t"), Seq(Row(0, 0), Row(0, 1)))
    }
  }

  test("SPARK-34052: cascading cache invalidation - CatalogImpl.dropTempView") {
    Seq(true, false).foreach { storeAnalyzed =>
      withSQLConf(SQLConf.STORE_ANALYZED_PLAN_FOR_VIEW.key -> storeAnalyzed.toString) {
        withTempView("view1", "view2") {
          sql("CREATE TEMPORARY VIEW view1 AS SELECT * FROM testData WHERE key > 1")
          sql("CACHE TABLE view2 AS SELECT * FROM view1 WHERE value > 1")
          assert(spark.catalog.isCached("view2"))

          val oldView = spark.table("view2")
          spark.catalog.dropTempView("view1")
          assert(storeAnalyzed ==
            spark.sharedState.cacheManager.lookupCachedData(oldView).isDefined)
        }
      }
    }
  }

  test("SPARK-34052: cascading cache invalidation - CatalogImpl.dropGlobalTempView") {
    Seq(true, false).foreach { storeAnalyzed =>
      withSQLConf(SQLConf.STORE_ANALYZED_PLAN_FOR_VIEW.key -> storeAnalyzed.toString) {
        withGlobalTempView("view1") {
          withTempView("view2") {
            val db = spark.sharedState.globalTempDB
            sql("CREATE GLOBAL TEMPORARY VIEW view1 AS SELECT * FROM testData WHERE key > 1")
            sql(s"CACHE TABLE view2 AS SELECT * FROM ${db}.view1 WHERE value > 1")
            assert(spark.catalog.isCached("view2"))

            val oldView = spark.table("view2")
            spark.catalog.dropGlobalTempView("view1")
            assert(storeAnalyzed ==
              spark.sharedState.cacheManager.lookupCachedData(oldView).isDefined)
          }
        }
      }
    }
  }

  test("SPARK-34052: cached temp view should become invalid after the source table is dropped") {
    val t = "t"
    withTable(t) {
      sql(s"CREATE TABLE $t USING parquet AS SELECT * FROM VALUES(1, 'a') AS $t(a, b)")
      sql(s"CACHE TABLE v AS SELECT a FROM $t")
      checkAnswer(sql("SELECT * FROM v"), Row(1) :: Nil)
      sql(s"DROP TABLE $t")
      val e = intercept[AnalysisException](sql("SELECT * FROM v"))
      checkErrorTableNotFound(e, s"`$t`",
        ExpectedContext("VIEW", "v", 14, 13 + t.length, t))
    }
  }

  test("SPARK-34347: cascading cache invalidation - SQLContext.uncacheTable") {
    Seq(true, false).foreach { storeAnalyzed =>
      withSQLConf(SQLConf.STORE_ANALYZED_PLAN_FOR_VIEW.key -> storeAnalyzed.toString) {
        withTempView("view1", "view2") {
          sql("CREATE TEMPORARY VIEW view1 AS SELECT * FROM testData WHERE key > 1")
          sql("CACHE TABLE view2 AS SELECT * FROM view1 WHERE value > 1")
          assert(spark.catalog.isCached("view2"))

          val oldView = spark.table("view2")
          spark.catalog.uncacheTable("view1")
          assert(storeAnalyzed ==
            spark.sharedState.cacheManager.lookupCachedData(oldView).isDefined,
            s"when storeAnalyzed = $storeAnalyzed")
        }
      }
    }
  }

  test("SPARK-34347: cascading cache invalidation - SQLContext.uncacheTable (global temp view)") {
    Seq(true, false).foreach { storeAnalyzed =>
      withSQLConf(SQLConf.STORE_ANALYZED_PLAN_FOR_VIEW.key -> storeAnalyzed.toString) {
        withGlobalTempView("view1") {
          withTempView("view2") {
            val db = spark.sharedState.globalTempDB
            sql("CREATE GLOBAL TEMPORARY VIEW view1 AS SELECT * FROM testData WHERE key > 1")
            sql(s"CACHE TABLE view2 AS SELECT * FROM $db.view1 WHERE value > 1")
            assert(spark.catalog.isCached("view2"))

            val oldView = spark.table("view2")
            spark.catalog.uncacheTable(s"$db.view1")
            assert(storeAnalyzed ==
              spark.sharedState.cacheManager.lookupCachedData(oldView).isDefined,
              s"when storeAnalyzed = $storeAnalyzed")
          }
        }
      }
    }
  }

  test("SPARK-34546: ALTER VIEW AS should uncache if a temp view is cached") {
    Seq(true, false).foreach { storeAnalyzed =>
      withSQLConf(SQLConf.STORE_ANALYZED_PLAN_FOR_VIEW.key -> storeAnalyzed.toString) {
        withTempView("tv") {
          testAlterTemporaryViewAsWithCache(TableIdentifier("tv"), storeAnalyzed)
        }
      }
    }
  }

  test("SPARK-34546: ALTER VIEW AS should uncache if a global temp view is cached") {
    Seq(true, false).foreach { storeAnalyzed =>
      withSQLConf(SQLConf.STORE_ANALYZED_PLAN_FOR_VIEW.key -> storeAnalyzed.toString) {
        withGlobalTempView("global_tv") {
          val db = spark.sharedState.globalTempDB
          testAlterTemporaryViewAsWithCache(TableIdentifier("global_tv", Some(db)), storeAnalyzed)
        }
      }
    }
  }

  private def testAlterTemporaryViewAsWithCache(
      ident: TableIdentifier,
      storeAnalyzed: Boolean): Unit = {
    val (tempViewStr, viewName) = if (ident.database.nonEmpty) {
      ("GLOBAL TEMPORARY", s"${ident.database.get}.${ident.table}")
    } else {
      ("TEMPORARY", ident.table)
    }

    sql(s"CREATE $tempViewStr VIEW ${ident.table} AS SELECT 1")

    sql(s"CACHE TABLE $viewName")
    assert(spark.catalog.isCached(viewName))
    assert(spark.sharedState.cacheManager.lookupCachedData(sql("SELECT 1")).nonEmpty)

    if (storeAnalyzed) {
      // Altered temporary view will have the same plan, thus it will not be uncached.
      // Note that this check is done only if a temporary view stores an analyzed view.
      sql(s"ALTER VIEW $viewName as SELECT 1")
      assert(spark.catalog.isCached(viewName))
      assert(spark.sharedState.cacheManager.lookupCachedData(sql("SELECT 1")).nonEmpty)
    }

    sql(s"ALTER VIEW $viewName as SELECT 2")
    assert(!spark.catalog.isCached(viewName))
    assert(spark.sharedState.cacheManager.lookupCachedData(sql("SELECT 1")).isEmpty)
  }

  test("SPARK-34546: ALTER VIEW AS should uncache if a permanent view is cached") {
    withView("view") {
      sql("CREATE VIEW view AS SELECT 1")
      sql("CACHE TABLE view")
      assert(spark.catalog.isCached("view"))
      assert(spark.sharedState.cacheManager.lookupCachedData(sql("SELECT 1")).nonEmpty)

      // ALTER VIEW AS on a permanent view should uncache even if the replacing view produces
      // the same result.
      sql("ALTER VIEW view as SELECT 1")
      assert(!spark.catalog.isCached("view"))
      assert(spark.sharedState.cacheManager.lookupCachedData(sql("SELECT 1")).isEmpty)
    }
  }

  test("SPARK-34699: CREATE TEMP VIEW USING should uncache correctly") {
    withTempView("tv") {
      testCreateTemporaryViewUsingWithCache(TableIdentifier("tv"))
    }
  }

  test("SPARK-34699: CREATE GLOBAL TEMP VIEW USING should uncache correctly") {
    withGlobalTempView("global_tv") {
      val db = spark.sharedState.globalTempDB
      testCreateTemporaryViewUsingWithCache(TableIdentifier("global_tv", Some(db)))
    }
  }

  test("SPARK-36120: Support cache/uncache table with TimestampNTZ type") {
    val tableName = "ntzCache"
    withTable(tableName) {
      sql(s"CACHE TABLE $tableName AS SELECT TIMESTAMP_NTZ'2021-01-01 00:00:00'")
      checkAnswer(spark.table(tableName), Row(LocalDateTime.parse("2021-01-01T00:00:00")))
      spark.table(tableName).queryExecution.withCachedData.collect {
        case cached: InMemoryRelation =>
          assert(cached.stats.sizeInBytes === 8)
      }
      sql(s"UNCACHE TABLE $tableName")
    }
  }

  private def testCreateTemporaryViewUsingWithCache(ident: TableIdentifier): Unit = {
    withTempDir { dir =>
      val path1 = new File(dir, "t1").getCanonicalPath
      val path2 = new File(dir, "t2").getCanonicalPath
      Seq(1).toDF().write.parquet(path1)
      Seq(1).toDF().write.parquet(path2)

      val (tempViewStr, viewName) = if (ident.database.nonEmpty) {
        ("GLOBAL TEMPORARY VIEW", s"${ident.database.get}.${ident.table}")
      } else {
        ("TEMPORARY VIEW", ident.table)
      }

      sql(s"CREATE $tempViewStr ${ident.table} USING parquet OPTIONS (path '$path1')")

      sql(s"CACHE TABLE $viewName")
      assert(spark.catalog.isCached(viewName))

      // Replacing with the same relation. The cache shouldn't be uncached.
      sql(s"CREATE OR REPLACE $tempViewStr ${ident.table} USING parquet OPTIONS (path '$path1')")
      assert(spark.catalog.isCached(viewName))

      // Replacing with a different relation. The cache should be cleared.
      sql(s"CREATE OR REPLACE $tempViewStr ${ident.table} USING parquet OPTIONS (path '$path2')")
      assert(!spark.catalog.isCached(viewName))

      // Validate that the cache is cleared by creating a temp view with the same relation.
      sql(s"CREATE OR REPLACE $tempViewStr ${ident.table} USING parquet OPTIONS (path '$path1')")
      assert(!spark.catalog.isCached(viewName))
    }
  }

  test("SPARK-35332: Make cache plan disable configs configurable - check AQE") {
    withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "2",
      SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_NUM.key -> "1",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {

      var finalPlan: SparkPlanInfo = null
      val listener = new SparkListener {
        override def onOtherEvent(event: SparkListenerEvent): Unit = {
          event match {
            case SparkListenerSQLAdaptiveExecutionUpdate(_, _, sparkPlanInfo) =>
              if (sparkPlanInfo.simpleString.startsWith(
                  "AdaptiveSparkPlan isFinalPlan=true")) {
                finalPlan = sparkPlanInfo
              }
            case _ => // ignore other events
          }
        }
      }

      def findNodeInSparkPlanInfo(root: SparkPlanInfo, cond: SparkPlanInfo => Boolean):
      Option[SparkPlanInfo] = {
        if (cond(root)) {
          Some(root)
        } else {
          root.children.flatMap(findNodeInSparkPlanInfo(_, cond)).headOption
        }
      }

      def cachedFinalStageCoalesced(sparkPlanInfo: SparkPlanInfo): Boolean = {
        val inMemoryScanNode = findNodeInSparkPlanInfo(sparkPlanInfo,
          _.nodeName.contains("TableCacheQueryStage"))
        val aqeNode = findNodeInSparkPlanInfo(inMemoryScanNode.get,
          _.nodeName.contains("AdaptiveSparkPlan"))
        val aqePlanRoot = findNodeInSparkPlanInfo(inMemoryScanNode.get,
          _.nodeName.contains("ResultQueryStage"))
        aqePlanRoot.get.children.head.nodeName == "AQEShuffleRead"
      }

      withTempView("t0", "t1", "t2") {
        try {
          spark.range(10).write.saveAsTable("t0")
          spark.sparkContext.listenerBus.waitUntilEmpty()
          spark.sparkContext.addSparkListener(listener)

          withSQLConf(SQLConf.CAN_CHANGE_CACHED_PLAN_OUTPUT_PARTITIONING.key -> "false") {
            sql("CACHE TABLE t1 as SELECT /*+ REPARTITION */ * FROM (" +
              "SELECT distinct (id+1) FROM t0)")
            assert(spark.table("t1").rdd.partitions.length == 2)
            spark.sparkContext.listenerBus.waitUntilEmpty()
            assert(finalPlan != null && !cachedFinalStageCoalesced(finalPlan))
          }

          finalPlan = null // reset finalPlan
          withSQLConf(SQLConf.CAN_CHANGE_CACHED_PLAN_OUTPUT_PARTITIONING.key -> "true") {
            sql("CACHE TABLE t2 as SELECT /*+ REPARTITION */ * FROM (" +
              "SELECT distinct (id-1) FROM t0)")
            assert(spark.table("t2").rdd.partitions.length == 1)
            spark.sparkContext.listenerBus.waitUntilEmpty()
            assert(finalPlan != null && cachedFinalStageCoalesced(finalPlan))
          }
        } finally {
          spark.sparkContext.removeSparkListener(listener)
        }
      }
    }
  }

  test("SPARK-35332: Make cache plan disable configs configurable - check bucket scan") {
    withTable("t1", "t2", "t3") {
      Seq(1, 2, 3).foreach { i =>
        spark.range(1, 2)
          .write
          .format("parquet")
          .bucketBy(2, "id")
          .saveAsTable(s"t$i")
      }

      withCache("t1", "t2", "t3") {
        withSQLConf(SQLConf.BUCKETING_ENABLED.key -> "true",
          SQLConf.FILES_MIN_PARTITION_NUM.key -> "1",
          SQLConf.CAN_CHANGE_CACHED_PLAN_OUTPUT_PARTITIONING.key -> "false") {
          sql("CACHE TABLE t1")
          assert(spark.table("t1").rdd.partitions.length == 2)

          withSQLConf(SQLConf.CAN_CHANGE_CACHED_PLAN_OUTPUT_PARTITIONING.key -> "true") {
            assert(spark.table("t1").rdd.partitions.length == 2)
            sql("CACHE TABLE t2")
            assert(spark.table("t2").rdd.partitions.length == 2)
          }

          withSQLConf(SQLConf.CAN_CHANGE_CACHED_PLAN_OUTPUT_PARTITIONING.key -> "false") {
            assert(spark.table("t1").rdd.partitions.length == 2)
            assert(spark.table("t2").rdd.partitions.length == 2)
            sql("CACHE TABLE t3")
            assert(spark.table("t3").rdd.partitions.length == 2)
          }
        }
      }
    }
  }

  test("SPARK-59204: plan strings show a cached plan read more than once in full once") {
    // Each cache reads the previous one twice, so without sharing the cached plans the plan
    // string of the last one would repeat the first cached plan exponentially often. The
    // repartition makes every cached plan adaptive, so that each one prints both its final and
    // its initial plan, which both read the previous cache.
    withSQLConf(
        SQLConf.DATAFRAME_CACHE_SHOW_PLAN_ONCE_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.CAN_CHANGE_CACHED_PLAN_OUTPUT_PARTITIONING.key -> "true") {
      val numCaches = 5
      var df = spark.range(10).toDF("id").repartition(2).cache()
      df.count()
      (2 to numCaches).foreach { _ =>
        df = df.union(df.select($"id" + 1)).repartition(2).cache()
        df.count()
      }

      // Returns each line repeating a cached plan, with the line it repeats and the index of
      // the line where that cached plan is shown in full, after checking that it is one.
      val repeatedLine = """.*?[+:]- (.*) \(already shown (\d+) lines? above\)""".r
      def checkRepeatedReads(lines: Seq[String]): Seq[(Int, String, Int)] = {
        val repeatedReads = lines.zipWithIndex.collect {
          case (repeatedLine(firstLine, linesAbove), i) => (i, firstLine, i - linesAbove.toInt)
        }
        repeatedReads.foreach { case (i, firstLine, shownAt) =>
          // A cached plan that is not shown in full is replaced by one line under its relation.
          assert(lines(i - 1).contains("InMemoryRelation"), lines(i))
          assert(shownAt > 0 && lines(shownAt).endsWith(s"- $firstLine"), lines(i))
          assert(lines(shownAt - 1).contains("InMemoryRelation"), lines(i))
        }
        repeatedReads
      }

      val lines = df.queryExecution.executedPlan.treeString.split("\n").toSeq
      assert(lines.exists(_.contains("== Initial Plan ==")))
      val repeatedReads = checkRepeatedReads(lines)
      assert(repeatedReads.nonEmpty)
      assert(lines.count(_.contains("InMemoryRelation")) - repeatedReads.size === numCaches)
      // Every adaptive cached plan starts with the same line, which the count tells apart.
      val adaptiveReads = repeatedReads.filter(_._2.startsWith("AdaptiveSparkPlan"))
      assert(adaptiveReads.map(_._3).distinct.size === numCaches - 1)

      // The count stays correct after the headers and the other plans of an explain.
      val extended = df.queryExecution.explainString(ExtendedMode).split("\n").toSeq
      assert(checkRepeatedReads(extended).size >= repeatedReads.size)

      val formatted = df.queryExecution.explainString(FormattedMode).split("\n").toSeq
      val formattedRepeatedLine = """.* \((\d+)\) \(already shown above\)""".r
      val formattedRepeatedReads = formatted.collect {
        case formattedRepeatedLine(operatorId) => operatorId
      }
      assert(formattedRepeatedReads.size === repeatedReads.size)
      // The operator id in that line refers to an operator in the details section.
      formattedRepeatedReads.foreach { operatorId =>
        assert(formatted.exists(_.startsWith(s"($operatorId) ")), operatorId)
      }
    }
  }

  test("SPARK-59204: plan strings show a cached plan at every read unless enabled") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      // A union of a cached DataFrame with itself reads the same cached plan twice.
      val cached = spark.range(10).toDF("id").cache()
      cached.count()
      val plan = cached.union(cached).queryExecution.executedPlan
      val relations = plan.collect { case InMemoryTableScanExec(_, _, relation) => relation }
      assert(relations.size === 2)
      assert(relations.head.cachedPlan eq relations.last.cachedPlan)
      val cachedPlanLine = relations.head.cachedPlan.treeString.split("\n").head

      Seq(true, false).foreach { enabled =>
        withSQLConf(SQLConf.DATAFRAME_CACHE_SHOW_PLAN_ONCE_ENABLED.key -> enabled.toString) {
          val lines = plan.treeString.split("\n").toSeq
          val formatted = cached.union(cached).queryExecution.explainString(FormattedMode)
          if (enabled) {
            assert(lines.count(_.endsWith(s"- $cachedPlanLine")) === 1)
            assert(lines.count(_.contains("(already shown")) === 1)
            assert(formatted.contains("(already shown above)"))
          } else {
            // Without the config, plan strings are unchanged: the cached plan is shown in full
            // under every relation reading it, and no read refers back to another.
            assert(lines.count(_.endsWith(s"- $cachedPlanLine")) === 2)
            assert(!lines.exists(_.contains("(already shown")))
            assert(!formatted.contains("(already shown"))
          }
        }
      }
    }
  }

  test("SPARK-37702: cache table with temporary function ") {
    withUserDefinedFunction("udf" -> true) {
      spark.udf.register("udf", (id: Int) => id + 1)
      withTempView("cached_t") {
        sql("CACHE TABLE cached_t as SELECT udf(id) FROM VALUES (1), (2) t(id)")
        checkAnswer(sql("SELECT * FROM cached_t"), Row(2) :: Row(3) :: Nil)
      }
    }
  }

  test("SPARK-45451: Make the default storage level of dataset cache configurable") {
    def validateStorageLevel(expected: StorageLevel): Unit = {
      withTempView("t") {
        spark.range(10).createOrReplaceTempView("t")

        Seq(() => spark.table("t").cache(),
          () => spark.catalog.cacheTable("t"),
          () => spark.sql("CACHE TABLE t")).foreach { f =>
          withCache("t") {
            f()
            val cached = spark.table("t")
            val tableCache = collect(cached.queryExecution.executedPlan) {
              case i: InMemoryTableScanExec => i
            }
            if (expected == StorageLevel.NONE) {
              assert(tableCache.isEmpty)
            } else {
              assert(tableCache.size == 1)
              assert(tableCache.head.relation.cacheBuilder.storageLevel == expected)
            }
          }
        }
      }
    }

    validateStorageLevel(StorageLevel.MEMORY_AND_DISK)
    withSQLConf(SQLConf.DEFAULT_CACHE_STORAGE_LEVEL.key -> "NONE") {
      validateStorageLevel(StorageLevel.NONE)
    }
    withSQLConf(SQLConf.DEFAULT_CACHE_STORAGE_LEVEL.key -> "MEMORY_AND_DISK_2") {
      validateStorageLevel(StorageLevel.MEMORY_AND_DISK_2)
    }
    intercept[IllegalArgumentException] {
      withSQLConf(SQLConf.DEFAULT_CACHE_STORAGE_LEVEL.key -> "DISK") {}
    }
  }

  test("SPARK-47633: Cache hit for lateral join with join condition") {
    withTempView("t", "q1") {
      sql("create or replace temp view t(c1, c2) as values (0, 1), (1, 2)")
      val query = """select *
                    |from t
                    |join lateral (
                    |  select c1 as a, c2 as b
                    |  from t)
                    |on c1 = a;
                    |""".stripMargin
      sql(s"cache table q1 as $query")
      val df = sql(query)
      checkAnswer(df,
        Row(0, 1, 0, 1) :: Row(1, 2, 1, 2) :: Nil)
      assert(getNumInMemoryRelations(df) == 1)
    }
  }

  test("SPARK-52692: Support cache/uncache table with Time type") {
    val tableName = "timeCache"
    withTable(tableName) {
      sql(s"CACHE TABLE $tableName AS SELECT TIME'22:00:00'")
      checkAnswer(spark.table(tableName), Row(LocalTime.parse("22:00:00")))
      spark.table(tableName).queryExecution.withCachedData.collect {
        case cached: InMemoryRelation =>
          assert(cached.stats.sizeInBytes === 8)
      }
      sql(s"UNCACHE TABLE $tableName")
    }
  }

  Seq(true, false).foreach { callerEnableAQE =>
    test(s"SPARK-49982: AQE negative caching with in memory table cache - callerEnableAQE=" +
      callerEnableAQE) {
      val triggered = new AtomicBoolean(false)
      val func: Long => Boolean = (i: Long) => {
        if (!triggered.get()) {
          throw new Exception("SPARK-49982")
        }
        i % 2 == 0
      }
      withUserDefinedFunction("func" -> true) {
        spark.udf.register("func", func)
        // make sure the cached plan is AQE plan
        withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
          val df1 = spark.range(1024).select($"id".as("key1"))
          val df2 = spark.range(2048).select($"id".as("key2"))
            .withColumn("group_key", $"key2" % 1024)
          val df = df1.filter(expr("func(key1)")).hint("MERGE").join(df2, $"key1" === $"key2")
          df.cache()
          try {
            withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> callerEnableAQE.toString) {
              val finalDf1 = df.groupBy($"group_key").agg("key1" -> "count")
              val finalDf2 = df.groupBy($"group_key").agg("key1" -> "avg")
              intercept[Throwable] {
                finalDf1.collect()
              }
              triggered.set(true)
              // Collect again on the same df will trigger AQE negative caching
              intercept[Throwable] {
                finalDf1.collect()
              }
              // Collect on a different df will use the refreshed InMemoryRelation
              finalDf2.collect()
            }
          } finally {
            df.unpersist(blocking = true)
          }
        }
      }
    }
  }

  test("SPARK-49982: AQE negative caching with a cache read only inside a scalar subquery") {
    val triggered = new AtomicBoolean(false)
    val func: Long => Boolean = (i: Long) => {
      if (!triggered.get()) {
        throw new Exception("SPARK-49982")
      }
      i % 2 == 0
    }
    withUserDefinedFunction("func" -> true) {
      spark.udf.register("func", func)
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
        withTempView("failing") {
          val df1 = spark.range(1024).select($"id".as("key1"))
          val df2 = spark.range(2048).select($"id".as("key2"))
          val failing = df1.filter(expr("func(key1)")).hint("MERGE").join(df2, $"key1" === $"key2")
          failing.cache()
          failing.createOrReplaceTempView("failing")
          val query = "SELECT id FROM range(10) WHERE id < (SELECT count(*) FROM failing)"
          sql(query).cache()
          try {
            // The failed build of `failing` runs on the subquery's thread while the dependent's
            // build waits for that subquery, so a hang here shows up as a timeout.
            val firstRun = Future(sql(query).collect())(ExecutionContext.global)
            val error = intercept[Throwable](ThreadUtils.awaitResult(firstRun, 2.minutes))
            assert(!error.isInstanceOf[TimeoutException], "materializing the cache hung")
            triggered.set(true)
            checkAnswer(sql(query), (0L until 10L).map(Row(_)))
          } finally {
            failing.unpersist(blocking = true)
          }
        }
      }
    }
  }

  /** Waits until some thread is blocked on entering the monitor of `lock`. */
  private def waitUntilBlockedOn(lock: AnyRef): Unit = {
    val lockId = System.identityHashCode(lock)
    eventually(timeout(1.minute), interval(10.milliseconds)) {
      val threads = ManagementFactory.getThreadMXBean.dumpAllThreads(false, false)
      assert(threads.exists { t =>
        t.getThreadState == Thread.State.BLOCKED &&
          Option(t.getLockInfo).exists(_.getIdentityHashCode == lockId)
      })
    }
  }

  /**
   * Caches an adaptive plan whose build blocks in its job until the test releases it and then
   * fails, and runs `f` with the plan and its cache builder.
   */
  private def withBlockingAdaptiveCache(f: (DataFrame, CachedRDDBuilder) => Unit): Unit = {
    val func: Long => Boolean = (i: Long) => {
      BlockingCacheBuild.check()
      i % 2 == 0
    }
    withUserDefinedFunction("blocking_func" -> true) {
      spark.udf.register("blocking_func", func)
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
        val df1 = spark.range(1024).select($"id".as("key1"))
        val df2 = spark.range(2048).select($"id".as("key2"))
        val failing =
          df1.filter(expr("blocking_func(key1)")).hint("MERGE").join(df2, $"key1" === $"key2")
        failing.cache()
        BlockingCacheBuild.reset()
        try {
          val builder = spark.sharedState.cacheManager.lookupCachedData(failing).get
            .cachedRepresentation.cacheBuilder
          assert(builder.cachedPlan.isInstanceOf[AdaptiveSparkPlanExec])
          f(failing, builder)
        } finally {
          BlockingCacheBuild.fail = false
          BlockingCacheBuild.release.countDown()
          spark.catalog.clearCache()
        }
      }
    }
  }

  test("SPARK-63023: clearCache does not deadlock with a failing adaptive cache build") {
    withBlockingAdaptiveCache { (failing, builder) =>
      val build = Future(failing.collect())(ExecutionContext.global)
      assert(BlockingCacheBuild.started.await(1, TimeUnit.MINUTES))
      // The build holds the builder's lock while its job runs, so clearing the cache waits for
      // that lock.
      val clear = Future(spark.catalog.clearCache())(ExecutionContext.global)
      waitUntilBlockedOn(builder)
      // The failed build re-caches the plan, which needs the cache manager's lock.
      BlockingCacheBuild.release.countDown()
      val error = intercept[Throwable](ThreadUtils.awaitResult(build, 2.minutes))
      assert(!error.isInstanceOf[TimeoutException], "the failed cache build hung")
      ThreadUtils.awaitResult(clear, 2.minutes)
    }
  }

  test("SPARK-63023: a failing adaptive cache build does not deadlock with a dependent's build") {
    withBlockingAdaptiveCache { (failing, builder) =>
      val dependent = failing.groupBy($"key1").count()
      dependent.cache()
      val build = Future(failing.collect())(ExecutionContext.global)
      assert(BlockingCacheBuild.started.await(1, TimeUnit.MINUTES))
      // The dependent's build holds the dependent's lock and waits for the lock of the cache it
      // reads.
      val dependentBuild = Future(dependent.collect())(ExecutionContext.global)
      waitUntilBlockedOn(builder)
      // The failed build re-caches the dependent, which needs the dependent's lock.
      BlockingCacheBuild.release.countDown()
      Seq(build, dependentBuild).foreach { f =>
        val error = intercept[Throwable](ThreadUtils.awaitResult(f, 2.minutes))
        assert(!error.isInstanceOf[TimeoutException], "a cache build hung")
      }
      BlockingCacheBuild.fail = false
      assert(dependent.count() === 512)
    }
  }

  test("SPARK-63477: a failing nested adaptive cache build does not deadlock with the build " +
    "of a dependent's dependent") {
    withBlockingAdaptiveCache { (failing, _) =>
      val dependent = failing.groupBy($"key1").count()
      dependent.cache()
      val secondDependent = dependent.groupBy($"count").count()
      secondDependent.cache()
      val dependentBuilder = spark.sharedState.cacheManager.lookupCachedData(dependent).get
        .cachedRepresentation.cacheBuilder
      // The dependent's build runs the build of `failing` on the same thread, so the thread holds
      // the dependent's lock while the build of `failing` runs.
      val build = Future(dependent.collect())(ExecutionContext.global)
      assert(BlockingCacheBuild.started.await(1, TimeUnit.MINUTES))
      // The second dependent's build holds its own lock and waits for the dependent's lock.
      val secondBuild = Future(secondDependent.collect())(ExecutionContext.global)
      waitUntilBlockedOn(dependentBuilder)
      // The failed build of `failing` re-caches the second dependent, which needs the second
      // dependent's lock.
      BlockingCacheBuild.release.countDown()
      Seq(build, secondBuild).foreach { f =>
        val error = intercept[Throwable](ThreadUtils.awaitResult(f, 2.minutes))
        assert(!error.isInstanceOf[TimeoutException], "a cache build hung")
      }
      BlockingCacheBuild.fail = false
      // A new query, since `secondDependent` keeps the plan it ran with.
      checkAnswer(dependent.groupBy($"count").count(), Row(1L, 512L))
    }
  }

  test("SPARK-52684: Atomicity of cache table on error") {
    withTempView("SPARK_52684") {
      intercept[SparkRuntimeException] {
        spark.sql("CACHE TABLE SPARK_52684 AS SELECT raise_error('SPARK-52684') AS c1")
      }
      assert(!spark.catalog.tableExists("SPARK_52684"))
    }
  }

  private def withCharVarcharCacheTable(f: String => Unit): Unit =
    withCharVarcharCacheTable("testcat")(f)

  private def withCharVarcharCacheTable(catalogName: String)(f: String => Unit): Unit = {
    val t = s"$catalogName.tbl"
    withSQLConf(
        SQLConf.CHAR_AS_VARCHAR.key -> "false",
        SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
        SQLConf.READ_SIDE_CHAR_PADDING.key -> "true",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
      withTable(t) {
        withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
          sql(s"CREATE TABLE $t (c CHAR(3) COMMENT 'code', v VARCHAR(2)) USING foo")
          // Store the raw strings so padding and standard length checks give different results.
          sql(s"INSERT INTO $t VALUES ('a', 'ab  ')")
        }
        f(t)
      }
    }
  }

  test("SPARK-62530: fresh reads of a cached V2 table resolve CHAR/VARCHAR types and mode") {
    Seq(false, true).foreach { cacheStandard =>
      withCharVarcharCacheTable { t =>
        withSQLConf(SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "true",
            SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> cacheStandard.toString) {
          sql(s"CACHE TABLE $t")
          Seq(cacheStandard, !cacheStandard, cacheStandard).foreach { standard =>
            withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> standard.toString) {
              val df = spark.table(t)
              val r = df.queryExecution.analyzed.collectFirst {
                case r: DataSourceV2Relation => r
              }.get
              assert(r.isVersioned)
              assert(r.charVarcharReadMode.contains(
                if (standard) CharVarcharReadMode.Check else CharVarcharReadMode.Padding))
              assert(df.schema("c").dataType == (if (standard) CharType(3) else StringType))
              assert(df.schema("v").dataType == (if (standard) VarcharType(2) else StringType))
              assert(df.schema("c").getComment().contains("code"))
              if (standard == cacheStandard) assertCached(df) else assertNotCached(df)
              checkAnswer(df, Row("a  ", if (standard) "ab" else "ab  "))
            }
          }
        }
      }
    }
  }

  test("SPARK-62530: a V2 cache hit under other CHAR/VARCHAR typing gets fresh IDs and the " +
    "current types") {
    withCharVarcharCacheTable { t =>
      val flag = SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key
      withSQLConf(flag -> "false", SQLConf.READ_SIDE_CHAR_PADDING.key -> "false") {
        def relation(df: DataFrame): DataSourceV2Relation =
          df.queryExecution.analyzed.collectFirst { case r: DataSourceV2Relation => r }.get
        val cached = spark.table(t).cache()
        val original = relation(cached)
        val cachedTypes = original.output.map(_.dataType)
        assert(cachedTypes == Seq(StringType, StringType))
        for (inScan <- Seq(false, true)) {
          withSQLConf(flag -> inScan.toString,
              SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true",
              SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
            val fresh = spark.table(t)
            val r = relation(fresh)
            assert(r.outputSet.intersect(original.outputSet).isEmpty)
            // With or without scan reads, the hit is built again with the current types.
            assert(r.output.map(_.dataType) == Seq(CharType(3), VarcharType(2)))
            assert(r.charVarcharReadMode == Option.when(inScan)(CharVarcharReadMode.Padding))
            // Both paths must apply the fresh read's padding to the raw cached table.
            checkAnswer(fresh.selectExpr("octet_length(c)"), Row(3))
          }
        }
      }
    }
  }

  test("SPARK-62940: a V2 cache hit under another read-side padding setting keeps the cached " +
    "output with fresh IDs and the current read policy") {
    withCharVarcharCacheTable { t =>
      val padding = SQLConf.READ_SIDE_CHAR_PADDING.key
      withSQLConf(SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "false") {
        def relation(df: DataFrame): DataSourceV2Relation =
          df.queryExecution.analyzed.collectFirst { case r: DataSourceV2Relation => r }.get
        val (cached, original) = withSQLConf(padding -> "false") {
          val df = spark.table(t).cache()
          (df, relation(df))
        }
        try {
          assert(original.output.map(_.dataType) == Seq(StringType, StringType))
          withSQLConf(padding -> "true") {
            val policy = CharVarcharReadPolicy.fromConf(spark.sessionState.conf)
            // Only the read mode differs, so the hit keeps the cached output.
            assert(policy != original.readPolicy)
            assert(policy.firstClassTypes == original.readPolicy.firstClassTypes)
            val kept = DataSourceV2Relation.newInstanceForRead(original)
            assert(kept.output.map(a => (a.name, a.dataType, a.metadata)) ==
              original.output.map(a => (a.name, a.dataType, a.metadata)))
            // In the analyzed read, read-side padding removes the CHAR/VARCHAR metadata from the
            // relation's output and pads in a projection above it.
            val fresh = spark.table(t)
            for (r <- Seq(kept, relation(fresh))) {
              assert(r.table eq original.table)
              assert(r.output.map(_.dataType) == Seq(StringType, StringType))
              assert(r.outputSet.intersect(original.outputSet).isEmpty)
              // The read projection above the relation takes its read mode from this policy.
              assert(r.readPolicy == policy)
              assert(r.charVarcharReadMode.isEmpty)
            }
            assertCached(fresh)
            // The read pads the raw cached CHAR value.
            checkAnswer(fresh.selectExpr("octet_length(c)"), Row(3))
          }
        } finally {
          cached.unpersist()
        }
      }
    }
  }

  test("SPARK-62530: refresh marks a rebound V2 read analyzed only for a scan-owned policy") {
    val flag = SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key
    for (inScan <- Seq(false, true)) {
      withCharVarcharCacheTable { t =>
        val captured = withSQLConf(flag -> inScan.toString) {
          spark.table(t).queryExecution.analyzed.collectFirst {
            case r: DataSourceV2Relation => r
          }.get
        }
        withSQLConf(flag -> (!inScan).toString) {
          sql(s"ALTER TABLE $t ADD COLUMN i INT")
          val rebound = V2TableRefreshUtil.refresh(spark, captured)
          assert(rebound.output.map(_.exprId) == captured.output.map(_.exprId))
          assert(rebound.analyzed == inScan)
        }
      }
    }
  }

  for (versioned <- Seq(true, false); checked <- Seq(true, false)) {
    test(s"SPARK-62530: delayed cache registration, versioned=$versioned, checked=$checked") {
      val standard = SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key
      val padding = SQLConf.READ_SIDE_CHAR_PADDING.key
      withSQLConf("spark.sql.catalog.unversioned" -> classOf[UnversionedCacheTableCatalog].getName,
          SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "true") {
        withCharVarcharCacheTable(if (versioned) "testcat" else "unversioned") { t =>
          withSQLConf(standard -> checked.toString, padding -> checked.toString) {
            val df = spark.table(t)
            val r = df.queryExecution.analyzed.collectFirst {
              case r: DataSourceV2Relation => r
            }.get
            assert(r.isVersioned == versioned)
            assert(r.charVarcharReadMode == Option.when(checked)(CharVarcharReadMode.Check))
            val originalRow = if (checked) Row("a  ", "ab") else Row("a", "ab  ")

            withSQLConf(standard -> "false", padding -> "true") {
              df.cache()
            }
            assertCached(spark.table(t))
            checkAnswer(spark.table(t), originalRow)
            if (checked) {
              withSQLConf(standard -> "false") {
                sql(s"INSERT INTO $t VALUES ('b', 'xy')")
              }
            } else {
              sql(s"REFRESH TABLE $t")
            }
            val rebuilt = spark.table(t)
            assertCached(rebuilt)
            assert(rebuilt.schema("c").dataType == (if (checked) CharType(3) else StringType))
            val expected = if (checked) Seq(originalRow, Row("b  ", "xy")) else Seq(originalRow)
            checkAnswer(rebuilt, expected)
            if (!checked) {
              df.unpersist(blocking = true)
              assertNotCached(spark.table(t))
              assert(cacheManager.isEmpty)
            }
          }
        }
      }
    }
  }

  test("SPARK-62530: a cached query keeps each V2 read's representation and mode") {
    withCharVarcharCacheTable { t =>
      val standard = SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key
      withSQLConf(standard -> "true",
          SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "true") {
        def mixed(): DataFrame = {
          val checked = spark.table(t).selectExpr("v AS checked")
          val raw = withSQLConf(standard -> "false",
              SQLConf.READ_SIDE_CHAR_PADDING.key -> "false") {
            spark.table(t).selectExpr("v AS raw")
          }
          checked.crossJoin(raw)
        }
        val original = mixed().cache()
        checkAnswer(original, Row("ab", "ab  "))
        withSQLConf(standard -> "false") {
          sql(s"REFRESH TABLE $t")
        }
        val rebuilt = mixed()
        assertCached(rebuilt)
        assert(rebuilt.schema("checked").dataType == VarcharType(2))
        assert(rebuilt.schema("raw").dataType == StringType)
        checkAnswer(rebuilt, Row("ab", "ab  "))
      }
    }
  }

  test("SPARK-62530: rebuilding a cached V2 table keeps its CHAR/VARCHAR read mode") {
    Seq(false, true).foreach { cacheInScan =>
      withCharVarcharCacheTable { t =>
        val flag = SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key
        withSQLConf(flag -> cacheInScan.toString) {
          sql(s"CACHE TABLE $t")
          assertCached(spark.table(t))
          withSQLConf(flag -> (!cacheInScan).toString) {
            sql(s"INSERT INTO $t VALUES ('b', 'xy')")
            assertNotCached(spark.table(t))
          }
          val df = spark.table(t)
          assertCached(df)
          checkAnswer(df, Seq(Row("a  ", "ab  "), Row("b  ", "xy")))
        }
      }
    }
  }

  test("SPARK-62530: rebuilding a V2 cache keeps the original CHAR/VARCHAR representation") {
    for (standard <- Seq(true, false); wholeTable <- Seq(true, false)) {
      withCharVarcharCacheTable { t =>
        val standardKey = SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key
        withSQLConf(standardKey -> standard.toString,
            SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "true") {
          // A whole-table entry adopts the current table schema. A query entry goes through
          // V2TableRefreshUtil to rebind the table to the attributes the query was analyzed with.
          def read(): DataFrame =
            if (wholeTable) spark.table(t) else sql(s"SELECT c, v FROM $t WHERE c IS NOT NULL")

          val originalRow = Row("a  ", if (standard) "ab" else "ab  ")
          checkAnswer(read().cache(), originalRow)
          assertCached(read())
          withSQLConf(standardKey -> (!standard).toString) {
            sql(s"INSERT INTO $t VALUES ('b', 'xy')")
            assertNotCached(read())
          }
          val result = read()
          assertCached(result)
          assert(result.schema("c").dataType == (if (standard) CharType(3) else StringType))
          assert(result.schema("v").dataType == (if (standard) VarcharType(2) else StringType))
          checkAnswer(result, Seq(originalRow, Row("b  ", "xy")))
        }
      }
    }
  }

  test("SPARK-62530: an unversioned V2 cache distinguishes captured CHAR declarations") {
    val t = "unversioned.tbl"
    withSQLConf("spark.sql.catalog.unversioned" -> classOf[UnversionedCacheTableCatalog].getName,
        SQLConf.CHAR_AS_VARCHAR.key -> "false",
        SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
        SQLConf.READ_SIDE_CHAR_PADDING.key -> "true",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
        SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "true") {
      withTable(t) {
        sql(s"CREATE TABLE $t (a CHAR(2), b CHAR(4)) USING foo")
        withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
          sql(s"INSERT INTO $t VALUES ('A', 'B')")
        }
        val captured = spark.table(t)
        captured.queryExecution.assertAnalyzed()

        // Both reads pad b, but only the captured read must also pad a.
        sql(s"ALTER TABLE $t ALTER COLUMN a TYPE VARCHAR(2)")
        checkAnswer(spark.table(t).cache(), Row("A", "B   "))
        checkAnswer(captured, Row("A ", "B   "))
        assertNotCached(captured)
        assertCached(spark.table(t))
      }
    }
  }

  test("SPARK-62530: flag-off whole-table cache refresh uses the current CHAR settings") {
    val t = "testcat.tbl"
    withSQLConf(SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "false",
        SQLConf.CHAR_AS_VARCHAR.key -> "false",
        SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
        SQLConf.READ_SIDE_CHAR_PADDING.key -> "true",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false") {
      withTable(t) {
        sql(s"CREATE TABLE $t (i INT) USING foo")
        sql(s"INSERT INTO $t VALUES (1)")
        sql(s"CACHE TABLE $t")
        withSQLConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
          sql(s"ALTER TABLE $t ADD COLUMN c CHAR(3)")
          val refreshed = spark.table(t)
          assert(refreshed.schema("c").dataType == CharType(3))
          assertCached(refreshed)
          checkAnswer(refreshed, Row(1, null))
        }
      }
    }
  }

  test("SPARK-62530: a rebuilt V2 table cache reflects changes to CHAR/VARCHAR columns") {
    withCharVarcharCacheTable { t =>
      val standardKey = SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key
      withSQLConf(standardKey -> "true",
          SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "true") {
        sql(s"CACHE TABLE $t")
        withSQLConf(standardKey -> "false") {
          sql(s"ALTER TABLE $t ADD COLUMN extra CHAR(4)")
          sql(s"ALTER TABLE $t ALTER COLUMN v TYPE VARCHAR(3)")
        }
        val extended = spark.table(t)
        assertCached(extended)
        assert(extended.schema("extra").dataType == CharType(4))
        assert(extended.schema("v").dataType == VarcharType(3))
        checkAnswer(extended, Row("a  ", "ab ", null))

        withSQLConf(standardKey -> "false") {
          sql(s"ALTER TABLE $t ADD COLUMN id INT")
          sql(s"ALTER TABLE $t DROP COLUMNS (c, v, extra)")
        }
        val remaining = spark.table(t)
        assertCached(remaining)
        assert(remaining.columns.toSeq == Seq("id"))
        checkAnswer(remaining, Row(null))
      }
    }
  }

  for {
    versioned <- Seq(true, false)
    (initialType, inScan, padding, firstClass) <- Seq(
      ("VARCHAR(2)", true, true, false),
      ("INT", true, true, true),
      ("INT", true, false, false),
      ("INT", false, true, false))
  } {
    test(s"SPARK-62530: first CHAR added to $initialType cache, versioned=$versioned, " +
        s"inScan=$inScan, padding=$padding, firstClass=$firstClass") {
      val catalogName = if (versioned) "testcat" else "unversioned"
      val t = s"$catalogName.tbl"
      val scanKey = SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key
      val padKey = SQLConf.READ_SIDE_CHAR_PADDING.key
      val typeKey = SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key
      withSQLConf("spark.sql.catalog.unversioned" -> classOf[UnversionedCacheTableCatalog].getName,
          SQLConf.CHAR_AS_VARCHAR.key -> "false",
          SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
          SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
          scanKey -> inScan.toString, padKey -> padding.toString, typeKey -> firstClass.toString) {
        withTable(t) {
          sql(s"CREATE TABLE $t (i $initialType) USING foo")
          val original = spark.table(t)
          val relation = original.queryExecution.analyzed.collectFirst {
            case r: DataSourceV2Relation => r
          }.get
          assert(relation.charVarcharReadMode.isEmpty)
          assert(relation.isVersioned == versioned)

          def opposite[A](body: => A): A = withSQLConf(scanKey -> (!inScan).toString,
              padKey -> (!padding).toString, typeKey -> (!firstClass).toString)(body)
          opposite {
            original.cache()
            // A dormant policy does not split cache keys for identical INT reads.
            if (initialType == "INT") assertCached(spark.table(t))
            sql(s"ALTER TABLE $t ADD COLUMN c CHAR(3)")
            withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true",
                typeKey -> "false") {
              sql(s"INSERT INTO $t VALUES (NULL, 'a')")
            }
          }
          val added = spark.table(t)
          assertCached(added)
          val addedRelation = added.queryExecution.analyzed.collectFirst {
            case r: DataSourceV2Relation => r
          }.get
          assert(addedRelation.isVersioned == versioned)
          assert(addedRelation.charVarcharReadMode ==
            Option.when(inScan && padding)(CharVarcharReadMode.Padding))
          assert(added.schema("c").dataType == (if (firstClass) CharType(3) else StringType))
          checkAnswer(added, Row(null, if (padding) "a  " else "a"))

          opposite { sql(s"ALTER TABLE $t DROP COLUMN c") }
          val dropped = spark.table(t)
          assertCached(dropped)
          assert(dropped.columns.toSeq == Seq("i"))
          checkAnswer(dropped, Row(null))

          opposite { sql(s"ALTER TABLE $t ADD COLUMN c CHAR(4)") }
          val readded = spark.table(t)
          assertCached(readded)
          assert(readded.schema("c").dataType == (if (firstClass) CharType(4) else StringType))
          checkAnswer(readded, Row(null, null))
        }
      }
    }
  }

  test("uncache DSv2 table via cache manager correctly uncaches views with logical plans") {
    val t = "testcat.tbl"
    withTable(t, "v") {
      sql(s"CREATE TABLE $t (id int, data string) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 'a'), (2, 'b')")

      // cache table
      sql(s"CACHE TABLE $t")
      assertCached(sql(s"SELECT * FROM $t"))
      checkAnswer(sql(s"SELECT * FROM $t"), Seq(Row(1, "a"), Row(2, "b")))

      // create and cache view
      spark.table(t).select("id").createOrReplaceTempView("v")
      sql("SELECT * FROM v").cache()
      assertCached(sql("SELECT * FROM v"))
      checkAnswer(sql("SELECT * FROM v"), Seq(Row(1), Row(2)))

      // must invalidate only table, view must remain cached (cascade = false)
      spark.sharedState.cacheManager.uncacheTableOrView(
        spark,
        Seq("testcat", "tbl"),
        cascade = false)
      assertNotCached(sql(s"SELECT * FROM $t"))
      assertCached(sql("SELECT * FROM v"))

      // must invalidate view (cascade = true)
      spark.sharedState.cacheManager.uncacheTableOrView(
        spark,
        Seq("testcat", "tbl"),
        cascade = true)

      // verify view is not cached anymore
      assertNotCached(sql("SELECT * FROM v"))
    }
  }

  test("cascading uncacheTableOrView removes a cached query reading the table in a subquery") {
    val t = "testcat.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint, data string) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 'a'), (2, 'b')")
      val queries = Seq(
        s"SELECT id FROM range(5) WHERE id IN (SELECT id FROM $t)",
        // The table is read in a subquery of a subquery.
        s"SELECT id FROM range(5) WHERE id IN (SELECT id FROM range(4) WHERE id IN " +
          s"(SELECT id FROM $t))")
      queries.foreach { query =>
        sql(query).cache()
        assertCached(sql(query))
        checkAnswer(sql(query), Seq(Row(1L), Row(2L)))
      }

      cacheManager.uncacheTableOrView(spark, Seq("testcat", "tbl"), cascade = true)

      queries.foreach(query => assertNotCached(sql(query)))
    }
  }

  test("cascading uncacheTableOrView keeps a cached query whose subquery reads another table") {
    val t = "testcat.tbl"
    val other = "testcat.other"
    withTable(t, other) {
      sql(s"CREATE TABLE $t (id bigint, data string) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 'a')")
      sql(s"CREATE TABLE $other (id bigint, data string) USING foo")
      sql(s"INSERT INTO $other VALUES (2, 'b')")
      val query = s"SELECT id FROM range(5) WHERE id IN (SELECT id FROM $other)"
      sql(query).cache()
      checkAnswer(sql(query), Row(2L))

      cacheManager.uncacheTableOrView(spark, Seq("testcat", "tbl"), cascade = true)

      assertCached(sql(query))
    }
  }

  test("cache lookups by table name do not rewrite cached plans") {
    val t = "testcat.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id int, data string) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 'a'), (2, 'b')")

      val originalStrategies = spark.experimental.extraStrategies
      try {
        // Set the strategy before caching, since caching plans the query in a cloned session.
        spark.experimental.extraStrategies = CopyCountingNodeStrategy +: originalStrategies

        // Stack several nodes above the aliased table relation. Rewriting the subtree under every
        // node that the by-name checks visit would copy each of these nodes once for itself and
        // once for every node above it, which is quadratic in the plan size.
        val numNodes = 10
        val plan = (1 to numNodes).foldLeft(spark.table(t).queryExecution.analyzed) {
          (child, _) => CopyCountingNode(child)
        }
        cacheManager.cacheQuery(spark, plan, tableName = None, MEMORY_AND_DISK)
        assert(cacheManager.numCachedEntries == 1)
        // Without an alias in the cache key, the old full-tree rewrite would not copy anything
        // either, and the assertions below would pass vacuously.
        val cacheKey = cacheManager.lookupCachedData(spark, plan).get.plan
        assert(cacheKey.exists(_.isInstanceOf[SubqueryAlias]))
        CopyCountingNode.numCopies.set(0)

        // Scanning the cache for a table that is not referenced must leave the entry alone.
        val otherName = Seq("testcat", "other")
        cacheManager.uncacheTableOrView(spark, otherName, cascade = true)
        cacheManager.uncacheTableOrView(spark, otherName, cascade = false)
        cacheManager.recacheTableOrView(spark, otherName)
        // The cached plan is not rooted at the relation, so this finds nothing; it is called to
        // check that it does not rewrite the plan either.
        assert(cacheManager.lookupCachedTable(
          catalog("testcat"),
          Identifier.of(Array(), "tbl"),
          tableId = None,
          CaseInsensitiveStringMap.empty()).isEmpty)
        assert(cacheManager.numCachedEntries == 1)
        assert(CopyCountingNode.numCopies.get() == 0)

        // The entry still refers to the table, so uncaching it with cascade must remove it.
        cacheManager.uncacheTableOrView(spark, Seq("testcat", "tbl"), cascade = true)
        assert(cacheManager.numCachedEntries == 0)
      } finally {
        spark.experimental.extraStrategies = originalStrategies
      }
    }
  }

  test("cache lookups by table name see through a chain of root aliases") {
    val t = "testcat.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id int, data string) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 'a'), (2, 'b')")

      // The cache key is rooted at SubqueryAlias(x, SubqueryAlias(testcat.tbl, relation)).
      val df = spark.table(t).as("x")
      df.cache()
      assert(df.queryExecution.analyzed.asInstanceOf[SubqueryAlias].child
        .isInstanceOf[SubqueryAlias])

      assert(cacheManager.lookupCachedTable(
        catalog("testcat"),
        Identifier.of(Array(), "tbl"),
        tableId = None,
        CaseInsensitiveStringMap.empty()).isDefined)

      cacheManager.uncacheTableOrView(spark, Seq("testcat", "tbl"), cascade = false)
      assert(cacheManager.lookupCachedData(df).isEmpty)
    }
  }

  test("cache DSv2 table with time travel") {
    val t = "testcat.tbl"
    val version = "v1"
    withTable(t, "cached_tt") {
      sql(s"CREATE TABLE $t (id int, data string) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 'a'), (2, 'b')")

      // pin current version
      pinTable("testcat", Identifier.of(Array(), "tbl"), version)

      // cache pinned version
      sql(s"CACHE TABLE cached_tt AS SELECT * FROM $t VERSION AS OF '$version'")
      assertCached(sql("SELECT * FROM cached_tt"))
      assertCached(sql(s"SELECT * FROM $t VERSION AS OF '$version'"))
      checkAnswer(sql("SELECT * FROM cached_tt"), Seq(Row(1, "a"), Row(2, "b")))

      // add more data to base table
      sql(s"INSERT INTO $t VALUES (3, 'c'), (4, 'd')")

      // verify lookupCachedData finds time travel cache
      val timeTravelDF = sql(s"SELECT * FROM $t VERSION AS OF '$version'")
      assert(cacheManager.lookupCachedData(timeTravelDF).isDefined)

      // verify base table is not cached
      assertNotCached(sql(s"SELECT * FROM $t"))
      assert(!spark.catalog.isCached(t))

      // verify lookupCachedData does NOT match base table with time travel cache
      val baseDF = sql(s"SELECT * FROM $t")
      assert(cacheManager.lookupCachedData(baseDF).isEmpty)
    }
  }

  test("uncache DSv2 table by name to invalidate base and time travel plans") {
    val t = "testcat.tbl"
    val version = "v1"
    withTable(t, "cached_tt") {
      sql(s"CREATE TABLE $t (id int, data string) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 'a'), (2, 'b')")

      // pin current version
      pinTable("testcat", Identifier.of(Array(), "tbl"), version)

      // insert more data to base table
      sql(s"INSERT INTO $t VALUES (3, 'c'), (2, 'b')")

      // cache base table
      sql(s"CACHE TABLE $t")
      assertCached(sql(s"SELECT * FROM $t"))
      assert(spark.catalog.isCached(t))

      // cache pinned version
      sql(s"CACHE TABLE cached_tt AS SELECT * FROM $t VERSION AS OF '$version'")
      assertCached(sql("SELECT * FROM cached_tt"))
      assertCached(sql(s"SELECT * FROM $t VERSION AS OF '$version'"))

      // verify lookupCachedData finds separate entries for base and time travel plans
      val baseDF = sql(s"SELECT * FROM $t")
      val timeTravelDF = sql(s"SELECT * FROM $t VERSION AS OF '$version'")
      assert(cacheManager.lookupCachedData(baseDF).isDefined)
      assert(cacheManager.lookupCachedData(timeTravelDF).isDefined)
      assert(cacheManager.lookupCachedData(baseDF) != cacheManager.lookupCachedData(timeTravelDF))

      // uncaching base table by name should affect ALL time-traveled cache entries
      spark.catalog.uncacheTable(t)
      assertNotCached(sql(s"SELECT * FROM $t"))
      assertNotCached(sql("SELECT * FROM cached_tt"))

      // verify lookupCachedData returns None after uncaching
      assert(cacheManager.lookupCachedData(baseDF).isEmpty)
      assert(cacheManager.lookupCachedData(timeTravelDF).isEmpty)
    }
  }

  test("uncache DSv2 table with time travel by plan") {
    val t = "testcat.tbl"
    val version = "v1"
    withTable(t) {
      sql(s"CREATE TABLE $t (id int, data string) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 'a'), (2, 'b')")

      // pin current version
      pinTable("testcat", Identifier.of(Array(), "tbl"), version)

      // insert more data to base table
      sql(s"INSERT INTO $t VALUES (3, 'c'), (2, 'b')")

      // cache pinned version
      val timeTravelDF = sql(s"SELECT * FROM $t VERSION AS OF '$version'")
      timeTravelDF.cache()
      assertCached(sql(s"SELECT * FROM $t VERSION AS OF '$version'"))

      // verify base table is not affected
      assertNotCached(sql(s"SELECT * FROM $t"))

      // verify lookupCachedData finds the cache before uncaching
      assert(cacheManager.lookupCachedData(timeTravelDF).isDefined)

      // uncache pinned version by plan
      cacheManager.uncacheQuery(timeTravelDF, cascade = false)
      assertNotCached(sql(s"SELECT * FROM $t VERSION AS OF '$version'"))

      // verify lookupCachedData returns None after uncaching
      assert(cacheManager.lookupCachedData(timeTravelDF).isEmpty)
    }
  }

  test("uncache DSv2 table by plan should not affect time travel") {
    val t = "testcat.tbl"
    val version = "v1"
    withTable(t) {
      sql(s"CREATE TABLE $t (id int, data string) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 'a'), (2, 'b')")

      // pin current version
      pinTable("testcat", Identifier.of(Array(), "tbl"), version)

      // insert more data to base table
      sql(s"INSERT INTO $t VALUES (3, 'c'), (2, 'b')")

      // cache base table
      val baseDF = sql(s"SELECT * FROM $t")
      baseDF.cache()
      assertCached(sql(s"SELECT * FROM $t"))

      // cache pinned version
      val timeTravelDF = sql(s"SELECT * FROM $t VERSION AS OF '$version'")
      timeTravelDF.cache()
      assertCached(sql(s"SELECT * FROM $t VERSION AS OF '$version'"))

      // uncache base table by plan
      baseDF.unpersist(blocking = true)

      // verify only base table plan is affected
      assertNotCached(baseDF)
      assertNotCached(sql(s"SELECT * FROM $t"))
      assertCached(timeTravelDF)
      assertCached(sql(s"SELECT * FROM $t VERSION AS OF '$version'"))
    }
  }

  test("look up DSv2 table by relation with multiple time travel versions") {
    val t = "testcat.tbl"
    val ident = Identifier.of(Array(), "tbl")
    val version1 = "v1"
    val version2 = "v2"
    withTable(t, "cached_tt1", "cached_tt2") {
      sql(s"CREATE TABLE $t (id int, data string) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 'a'), (2, 'b')")

      // pin v1
      pinTable("testcat", ident, version1)

      sql(s"INSERT INTO $t VALUES (3, 'c'), (4, 'd')")

      // pin v2
      pinTable("testcat", ident, version2)

      sql(s"INSERT INTO $t VALUES (5, 'e'), (6, 'f')")

      // cache base
      sql(s"CACHE TABLE $t")
      assertCached(sql(s"SELECT * FROM $t"))
      checkAnswer(
        sql(s"SELECT * FROM $t"),
        Seq(Row(1, "a"), Row(2, "b"), Row(3, "c"), Row(4, "d"), Row(5, "e"), Row(6, "f")))

      // cache v1
      sql(s"CACHE TABLE cached_tt1 AS SELECT * FROM $t VERSION AS OF '$version1'")
      assertCached(sql(s"SELECT * FROM $t VERSION AS OF '$version1'"))
      checkAnswer(
        sql(s"SELECT * FROM $t VERSION AS OF '$version1'"),
        Seq(Row(1, "a"), Row(2, "b")))

      // cache v2
      sql(s"CACHE TABLE cached_tt2 AS SELECT * FROM $t VERSION AS OF '$version2'")
      assertCached(sql(s"SELECT * FROM $t VERSION AS OF '$version2'"))
      checkAnswer(
        sql(s"SELECT * FROM $t VERSION AS OF '$version2'"),
        Seq(Row(1, "a"), Row(2, "b"), Row(3, "c"), Row(4, "d")))

      // verify lookupCachedData finds distinct entries for each version
      val baseDF = sql(s"SELECT * FROM $t")
      assert(cacheManager.lookupCachedData(baseDF).isDefined)
      val v1DF = sql(s"SELECT * FROM $t VERSION AS OF '$version1'")
      assert(cacheManager.lookupCachedData(v1DF).isDefined)
      val v2DF = sql(s"SELECT * FROM $t VERSION AS OF '$version2'")
      assert(cacheManager.lookupCachedData(v2DF).isDefined)

      // look up cache using DataSourceV2Relation directly
      val cat = catalog("testcat").asTableCatalog
      val baseTable = cat.loadTable(ident)
      val baseRelation = DataSourceV2Relation.create(baseTable, Some(cat), Some(ident))
      assert(cacheManager.lookupCachedData(spark, baseRelation).isDefined)
      val v1Table = cat.loadTable(ident, version1)
      val v1Relation = baseRelation.copy(
        table = v1Table,
        timeTravelSpec = Some(AsOfVersion(version1)))
      assert(cacheManager.lookupCachedData(spark, v1Relation).isDefined)
      val v2Table = cat.loadTable(ident, version2)
      val v2Relation = baseRelation.copy(
        table = v2Table,
        timeTravelSpec = Some(AsOfVersion(version2)))
      assert(cacheManager.lookupCachedData(spark, v2Relation).isDefined)

      // uncache using DataSourceV2Relation directly
      CommandUtils.uncacheTableOrView(spark, baseRelation, cascade = true)
      assert(cacheManager.lookupCachedData(spark, baseRelation).isEmpty)
      assert(cacheManager.lookupCachedData(spark, v1Relation).isEmpty)
      assert(cacheManager.lookupCachedData(spark, v2Relation).isEmpty)

      // verify queries don't use cache
      assertNotCached(sql(s"SELECT * FROM $t"))
      assertNotCached(sql(s"SELECT * FROM $t VERSION AS OF '$version1'"))
      assertNotCached(sql(s"SELECT * FROM $t VERSION AS OF '$version2'"))
    }
  }

  test("uncache DSv2 table using SQL") {
    val t = "testcat.tbl"
    val ident = Identifier.of(Array(), "tbl")
    val version1 = "v1"
    val version2 = "v2"
    withTable(t, "cached_tt1", "cached_tt2") {
      sql(s"CREATE TABLE $t (id int, data string) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 'a'), (2, 'b')")

      // pin v1
      pinTable("testcat", ident, version1)

      sql(s"INSERT INTO $t VALUES (3, 'c'), (4, 'd')")

      // pin v2
      pinTable("testcat", ident, version2)

      sql(s"INSERT INTO $t VALUES (5, 'e'), (6, 'f')")

      // cache base and both pinned versions
      sql(s"CACHE TABLE $t")
      assertCached(sql(s"SELECT * FROM $t"))
      sql(s"CACHE TABLE cached_tt1 AS SELECT * FROM $t VERSION AS OF '$version1'")
      assertCached(sql(s"SELECT * FROM $t VERSION AS OF '$version1'"))
      sql(s"CACHE TABLE cached_tt2 AS SELECT * FROM $t VERSION AS OF '$version2'")
      assertCached(sql(s"SELECT * FROM $t VERSION AS OF '$version2'"))

      // uncache all plans using SQL
      sql(s"UNCACHE TABLE $t")

      // verify queries don't use cache
      assertNotCached(sql(s"SELECT * FROM $t"))
      assertNotCached(sql(s"SELECT * FROM $t VERSION AS OF '$version1'"))
      assertNotCached(sql(s"SELECT * FROM $t VERSION AS OF '$version2'"))
    }
  }

  test("uncache DSv2 table using uncacheTableOrView") {
    val t = "testcat.tbl"
    val ident = Identifier.of(Array(), "tbl")
    val version1 = "v1"
    val version2 = "v2"
    withTable(t, "cached_tt1", "cached_tt2") {
      sql(s"CREATE TABLE $t (id int, data string) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 'a'), (2, 'b')")

      // pin v1
      pinTable("testcat", ident, version1)

      sql(s"INSERT INTO $t VALUES (3, 'c'), (4, 'd')")

      // pin v2
      pinTable("testcat", ident, version2)

      sql(s"INSERT INTO $t VALUES (5, 'e'), (6, 'f')")

      // cache base and both pinned versions
      sql(s"CACHE TABLE $t")
      assertCached(sql(s"SELECT * FROM $t"))
      sql(s"CACHE TABLE cached_tt1 AS SELECT * FROM $t VERSION AS OF '$version1'")
      assertCached(sql(s"SELECT * FROM $t VERSION AS OF '$version1'"))
      sql(s"CACHE TABLE cached_tt2 AS SELECT * FROM $t VERSION AS OF '$version2'")
      assertCached(sql(s"SELECT * FROM $t VERSION AS OF '$version2'"))

      // uncache all plans using uncacheTableOrView
      cacheManager.uncacheTableOrView(spark, Seq("testcat", "tbl"), cascade = true)

      // verify queries don't use cache
      assertNotCached(sql(s"SELECT * FROM $t"))
      assertNotCached(sql(s"SELECT * FROM $t VERSION AS OF '$version1'"))
      assertNotCached(sql(s"SELECT * FROM $t VERSION AS OF '$version2'"))
    }
  }

  test("REFRESH TABLE refreshes time travel plans correctly") {
    val t = "testcat.tbl"
    val ident = Identifier.of(Array(), "tbl")
    val version1 = "v1"
    val version2 = "v2"
    withTable(t, "cached_tt1", "cached_tt2") {
      sql(s"CREATE TABLE $t (id int, data string) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 'a'), (2, 'b')")

      // pin v1
      pinTable("testcat", ident, version1)

      sql(s"INSERT INTO $t VALUES (3, 'c'), (4, 'd')")

      // pin v2
      pinTable("testcat", ident, version2)

      sql(s"INSERT INTO $t VALUES (5, 'e'), (6, 'f')")

      // cache base and both versions
      sql(s"CACHE TABLE $t")
      assertCached(sql(s"SELECT * FROM $t"))
      sql(s"CACHE TABLE cached_tt1 AS SELECT * FROM $t VERSION AS OF '$version1'")
      assertCached(sql(s"SELECT * FROM $t VERSION AS OF '$version1'"))
      sql(s"CACHE TABLE cached_tt2 AS SELECT * FROM $t VERSION AS OF '$version2'")
      assertCached(sql(s"SELECT * FROM $t VERSION AS OF '$version2'"))

      // must have 3 cache entries
      assert(cacheManager.numCachedEntries == 3)
      checkCacheLoading(sql(s"SELECT * FROM $t"), isLoaded = true)
      checkCacheLoading(sql(s"SELECT * FROM cached_tt1"), isLoaded = true)
      checkCacheLoading(sql(s"SELECT * FROM cached_tt2"), isLoaded = true)

      // refresh table by name to invalidate all plans
      sql(s"REFRESH TABLE $t")

      // all entries must be refreshed
      checkCacheLoading(sql(s"SELECT * FROM $t"), isLoaded = false)
      checkCacheLoading(sql(s"SELECT * FROM cached_tt1"), isLoaded = false)
      checkCacheLoading(sql(s"SELECT * FROM cached_tt2"), isLoaded = false)
    }
  }

  test("recacheByTableName with time travel plans") {
    val t = "testcat.tbl"
    val ident = Identifier.of(Array(), "tbl")
    val version1 = "v1"
    val version2 = "v2"
    withTable(t, "cached_tt1", "cached_tt2") {
      sql(s"CREATE TABLE $t (id int, data string) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 'a'), (2, 'b')")

      // pin v1
      pinTable("testcat", ident, version1)

      sql(s"INSERT INTO $t VALUES (5, 'e'), (6, 'f')")

      // pin v2
      pinTable("testcat", ident, version2)

      sql(s"INSERT INTO $t VALUES (3, 'c'), (4, 'd')")

      // cache base and both versions
      sql(s"CACHE TABLE $t")
      assertCached(sql(s"SELECT * FROM $t"))
      sql(s"CACHE TABLE cached_tt1 AS SELECT * FROM $t VERSION AS OF '$version1'")
      assertCached(sql(s"SELECT * FROM $t VERSION AS OF '$version1'"))
      sql(s"CACHE TABLE cached_tt2 AS SELECT * FROM $t VERSION AS OF '$version2'")
      assertCached(sql(s"SELECT * FROM $t VERSION AS OF '$version2'"))

      // must have 3 cache entries
      assert(cacheManager.numCachedEntries == 3)
      checkCacheLoading(sql(s"SELECT * FROM $t"), isLoaded = true)
      checkCacheLoading(sql(s"SELECT * FROM cached_tt1"), isLoaded = true)
      checkCacheLoading(sql(s"SELECT * FROM cached_tt2"), isLoaded = true)

      // refresh base, keep pinned versions cached
      cacheManager.recacheTableOrView(spark, Seq("testcat", "tbl"), includeTimeTravel = false)

      // time travel entries must NOT be refreshed
      checkCacheLoading(sql(s"SELECT * FROM $t"), isLoaded = false)
      checkCacheLoading(sql(s"SELECT * FROM cached_tt1"), isLoaded = true)
      checkCacheLoading(sql(s"SELECT * FROM cached_tt2"), isLoaded = true)

      // refresh all
      cacheManager.recacheTableOrView(spark, Seq("testcat", "tbl"))

      // all plans must be refreshed
      checkCacheLoading(sql(s"SELECT * FROM $t"), isLoaded = false)
      checkCacheLoading(sql(s"SELECT * FROM cached_tt1"), isLoaded = false)
      checkCacheLoading(sql(s"SELECT * FROM cached_tt2"), isLoaded = false)
    }
  }

  private def checkCacheLoading(ds: Dataset[_], isLoaded: Boolean): Unit = {
    cacheManager.lookupCachedData(ds) match {
      case Some(entry) =>
        assert(entry.cachedRepresentation.cacheBuilder.isCachedColumnBuffersLoaded == isLoaded)
      case _ =>
        fail("dataset is not cached")
    }
  }

  test("RENAME TABLE manages cache with time travel plans correctly") {
    val t = "testcat.tbl"
    val tRenamed = "testcat.tbl_renamed"
    val ident = Identifier.of(Array(), "tbl")
    val version1 = "v1"
    val version2 = "v2"
    withTable(t, tRenamed, "cached_tt1", "cached_tt2") {
      sql(s"CREATE TABLE $t (id int, data string) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 'a'), (2, 'b')")

      // pin v1
      pinTable("testcat", ident, version1)

      sql(s"INSERT INTO $t VALUES (3, 'c'), (4, 'd')")

      // pin v2
      pinTable("testcat", ident, version2)

      sql(s"INSERT INTO $t VALUES (4, 'e'), (5, 'f')")

      // cache base and both versions
      sql(s"CACHE TABLE $t")
      assertCached(sql(s"SELECT * FROM $t"))
      sql(s"CACHE TABLE cached_tt1 AS SELECT * FROM $t VERSION AS OF '$version1'")
      assertCached(sql(s"SELECT * FROM $t VERSION AS OF '$version1'"))
      sql(s"CACHE TABLE cached_tt2 AS SELECT * FROM $t VERSION AS OF '$version2'")
      assertCached(sql(s"SELECT * FROM $t VERSION AS OF '$version2'"))

      // must have 3 cache entries
      assert(cacheManager.numCachedEntries == 3)

      // rename base table
      sql(s"ALTER TABLE $t RENAME TO tbl_renamed")

      // assert cache was cleared and renamed table (current version) was cached again
      assert(cacheManager.numCachedEntries == 1)
      assertCached(sql(s"SELECT * FROM $tRenamed"))
    }
  }

  test("DROP TABLE invalidates time travel cache entries") {
    checkTimeTravelPlanInvalidation { t =>
      sql(s"DROP TABLE $t")
    }
  }

  test("REPLACE TABLE invalidates time travel cache entries") {
    checkTimeTravelPlanInvalidation { t =>
      sql(s"REPLACE TABLE $t (a INT COMMENT 'test', b STRING NOT NULL)")
    }
  }

  private def checkTimeTravelPlanInvalidation(action: String => Unit): Unit = {
    val t = "testcat.tbl"
    val ident = Identifier.of(Array(), "tbl")
    val version1 = "v1"
    val version2 = "v2"
    withTable(t, "cached_tt1", "cached_tt2") {
      sql(s"CREATE TABLE $t (id int, data string) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 'a'), (2, 'b')")

      // pin v1
      pinTable("testcat", ident, version1)

      sql(s"INSERT INTO $t VALUES (3, 'c'), (4, 'd')")

      // pin v2
      pinTable("testcat", ident, version2)

      sql(s"INSERT INTO $t VALUES (5, 'e'), (6, 'f')")

      sql(s"CACHE TABLE $t")
      assertCached(sql(s"SELECT * FROM $t"))
      sql(s"CACHE TABLE cached_tt1 AS SELECT * FROM $t VERSION AS OF '$version1'")
      assertCached(sql(s"SELECT * FROM $t VERSION AS OF '$version1'"))
      sql(s"CACHE TABLE cached_tt2 AS SELECT * FROM $t VERSION AS OF '$version2'")
      assertCached(sql(s"SELECT * FROM $t VERSION AS OF '$version2'"))

      assert(cacheManager.numCachedEntries == 3)

      action(t)

      assert(cacheManager.isEmpty)
    }
  }

  test("recache views with logical plans on top of DSv2 tables on changes to table") {
    val t = "testcat.tbl"
    withTable(t, "v") {
      sql(s"CREATE TABLE $t (id int, data string) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 'a'), (2, 'b')")

      // create and cache view
      spark.table(t).select("id").createOrReplaceTempView("v")
      sql("SELECT * FROM v").cache()

      // verify view is cached
      assertCached(sql("SELECT * FROM v"))
      checkAnswer(sql("SELECT * FROM v"), Seq(Row(1), Row(2)))

      // insert data into base table
      sql(s"INSERT INTO $t VALUES (3, 'c'), (4, 'd')")

      // verify cache was refreshed and will pick up new data
      checkCacheLoading(sql(s"SELECT * FROM v"), isLoaded = false)

      // verify view is recached correctly
      assertCached(sql("SELECT * FROM v"))
      checkAnswer(
        sql("SELECT * FROM v"),
        Seq(Row(1), Row(2), Row(3), Row(4)))
    }
  }

  test("uncache DSv2 table using SQL triggers uncaching of views with logical plans") {
    val t = "testcat.tbl"
    withTable(t, "v") {
      sql(s"CREATE TABLE $t (id int, data string) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 'a'), (2, 'b')")

      // cache table
      sql(s"CACHE TABLE $t")
      assertCached(sql(s"SELECT * FROM $t"))
      checkAnswer(sql(s"SELECT * FROM $t"), Seq(Row(1, "a"), Row(2, "b")))

      // create and cache view
      spark.table(t).select("id").createOrReplaceTempView("v")
      sql("SELECT * FROM v").cache()
      assertCached(sql("SELECT * FROM v"))
      checkAnswer(sql("SELECT * FROM v"), Seq(Row(1), Row(2)))

      // uncache table must invalidate view cache (cascading)
      sql(s"UNCACHE TABLE $t")

      // verify view is not cached anymore
      assertNotCached(sql("SELECT * FROM v"))
    }
  }

  test("uncache DSv2 table must qualify table names") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id int, data string) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 'a'), (2, 'b')")

      sql(s"CACHE TABLE $t")
      assertCached(sql(s"SELECT * FROM $t"))
      sql("USE testcat")
      sql("USE NAMESPACE ns1.ns2")
      sql("UNCACHE TABLE tbl")
      assertNotCached(sql(s"SELECT * FROM $t"))

      sql(s"CACHE TABLE $t")
      assertCached(sql(s"SELECT * FROM $t"))
      sql("USE testcat.ns1.ns2")
      spark.catalog.uncacheTable("tbl")
      assertNotCached(sql(s"SELECT * FROM $t"))
    }
  }

  test("SPARK-53924: insert into DSv2 table invalidates cache of SQL temp view (plan)") {
    checkInsertInvalidatesCacheOfSQLTempView(storePlan = true)
  }

  test("SPARK-53924: insert into DSv2 table invalidates cache of SQL temp view (text)") {
    checkInsertInvalidatesCacheOfSQLTempView(storePlan = false)
  }

  private def checkInsertInvalidatesCacheOfSQLTempView(storePlan: Boolean): Unit = {
    val t = "testcat.tbl"
    withTable(t, "v") {
      withSQLConf(SQLConf.STORE_ANALYZED_PLAN_FOR_VIEW.key -> storePlan.toString) {
        sql(s"CREATE TABLE $t (id int, data string) USING foo")
        sql(s"INSERT INTO $t VALUES (1, 'a'), (2, 'b')")

        // create and cache SQL temp view
        sql(s"CREATE TEMPORARY VIEW v AS SELECT id FROM $t")
        sql("SELECT * FROM v").cache()

        // verify view is cached
        assertCached(sql("SELECT * FROM v"))
        checkAnswer(sql("SELECT * FROM v"), Seq(Row(1), Row(2)))

        // insert data into base table
        sql(s"INSERT INTO $t VALUES (3, 'c'), (4, 'd')")

        // verify cache was refreshed and will pick up new data
        checkCacheLoading(sql(s"SELECT * FROM v"), isLoaded = false)

        // verify view is recached correctly
        assertCached(sql("SELECT * FROM v"))
        checkAnswer(
          sql("SELECT * FROM v"),
          Seq(Row(1), Row(2), Row(3), Row(4)))
      }
    }
  }

  test("SPARK-53924: uncache DSv2 table uncaches SQL temp views (plan)") {
    checkUncacheTableUncachesSQLTempView(storePlan = true)
  }

  test("SPARK-53924: uncache DSv2 table uncaches SQL temp views (text)") {
    checkUncacheTableUncachesSQLTempView(storePlan = false)
  }

  private def checkUncacheTableUncachesSQLTempView(storePlan: Boolean): Unit = {
    val t = "testcat.tbl"
    withTable(t, "v") {
      withSQLConf(SQLConf.STORE_ANALYZED_PLAN_FOR_VIEW.key -> storePlan.toString) {
        sql(s"CREATE TABLE $t (id int, data string) USING foo")
        sql(s"INSERT INTO $t VALUES (1, 'a'), (2, 'b')")

        // cache table
        sql(s"CACHE TABLE $t")
        assertCached(sql(s"SELECT * FROM $t"))
        checkAnswer(sql(s"SELECT * FROM $t"), Seq(Row(1, "a"), Row(2, "b")))

        // create and cache SQL temp view
        sql(s"CREATE TEMPORARY VIEW v AS SELECT id FROM $t")
        sql("SELECT * FROM v").cache()
        assertCached(sql("SELECT * FROM v"))
        checkAnswer(sql("SELECT * FROM v"), Seq(Row(1), Row(2)))

        // uncache table must invalidate view cache (cascading)
        sql(s"UNCACHE TABLE $t")

        // verify view is not cached anymore
        assertNotCached(sql("SELECT * FROM v"))
      }
    }
  }

  test("uncache persistent table via catalog API") {
    withTable("tbl1") {
      sql("CREATE TABLE tbl1 (name STRING, age INT) USING parquet")
      sql("INSERT INTO tbl1 VALUES ('Alice', 30), ('Bob', 25)")

      // cache the table
      spark.catalog.cacheTable("tbl1")
      assert(spark.catalog.isCached("tbl1"))
      assertCached(spark.table("tbl1"))

      // uncache the table using catalog API
      spark.catalog.uncacheTable("tbl1")

      // verify it's actually uncached
      assert(!spark.catalog.isCached("tbl1"))
      assertNotCached(spark.table("tbl1"))
    }
  }

  test("uncache non-existent table") {
    checkError(
      exception = intercept[AnalysisException] { spark.catalog.uncacheTable("non_existent") },
      condition = "TABLE_OR_VIEW_NOT_FOUND",
      parameters = Map("relationName" -> "`non_existent`"))

    checkError(
      exception = intercept[AnalysisException] { sql("UNCACHE TABLE non_existent") },
      condition = "TABLE_OR_VIEW_NOT_FOUND",
      parameters = Map("relationName" -> "`non_existent`"),
      context = ExpectedContext("non_existent", 14, 25))
  }

  test("SPARK-54022: caching table via CACHE TABLE should pin table state") {
    val t = "testcat.ns1.ns2.tbl"
    val ident = Identifier.of(Array("ns1", "ns2"), "tbl")
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, value INT, category STRING) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 10, 'A'), (2, 20, 'B'), (3, 30, 'A')")

      // cache table
      sql(s"CACHE TABLE $t")

      // verify caching works as expected
      assertCached(spark.table(t))
      checkAnswer(spark.table(t), Seq(Row(1, 10, "A"), Row(2, 20, "B"), Row(3, 30, "A")))

      // modify table directly to mimic external changes
      val tableCatalog = catalog("testcat").asTableCatalog
      val table = tableCatalog.loadTable(ident, util.Set.of(TableWritePrivilege.DELETE))
      table.asInstanceOf[TruncatableTable].truncateTable()

      // verify this has no impact on cached state
      assertCached(spark.table(t))
      checkAnswer(spark.table(t), Seq(Row(1, 10, "A"), Row(2, 20, "B"), Row(3, 30, "A")))

      // add more data within session that should invalidate cache
      sql(s"INSERT INTO $t VALUES (10, 100, 'x')")

      // table should be re-cached correctly
      assertCached(spark.table(t))
      checkAnswer(spark.table(t), Seq(Row(10, 100, "x")))
    }
  }

  test("SPARK-46741: Cache Table with CTE should work") {
    withTempView("t1", "t2") {
      sql(
        """
          |CREATE TEMPORARY VIEW t1
          |AS
          |SELECT * FROM VALUES (0, 0), (1, 1), (2, 2) AS t(c1, c2)
          |""".stripMargin)
      sql(
        """
          |CREATE TEMPORARY VIEW t2 AS
          |WITH v as (
          |  SELECT c1 + c1 c3 FROM t1
          |)
          |SELECT SUM(c3) s FROM v
          |""".stripMargin)
      sql(
        """
          |CACHE TABLE cache_nested_cte_table
          |WITH
          |v AS (
          |  SELECT c1 * c2 c3 from t1
          |)
          |SELECT SUM(c3) FROM v
          |EXCEPT
          |SELECT s FROM t2
          |""".stripMargin)

      val df = sql("SELECT * FROM cache_nested_cte_table")

      val inMemoryTableScan = collect(df.queryExecution.executedPlan) {
        case i: InMemoryTableScanExec => i
      }
      assert(inMemoryTableScan.size == 1)
      checkAnswer(df, Row(5) :: Nil)

      sql(
        """
          |CACHE TABLE cache_subquery_cte_table
          |WITH v AS (
          |  SELECT c1 * c2 c3 from t1
          |)
          |SELECT *
          |FROM v
          |WHERE EXISTS (
          |  WITH cte AS (SELECT 1 AS id)
          |  SELECT 1
          |  FROM cte
          |  WHERE cte.id = v.c3
          |)
          |""".stripMargin)

      val cteInSubquery = sql(
        """
          |SELECT * FROM cache_subquery_cte_table
          |""".stripMargin)

      val subqueryInMemoryTableScan = collect(cteInSubquery.queryExecution.executedPlan) {
        case i: InMemoryTableScanExec => i
      }
      assert(subqueryInMemoryTableScan.size == 1)
      checkAnswer(cteInSubquery, Row(1) :: Nil)
    }
  }

  test("ALTER TABLE invalidates cached table") {
    val t = "testcat.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id int, data string) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 'a'), (2, 'b')")

      sql(s"CACHE TABLE $t")
      assertCached(sql(s"SELECT * FROM $t"))
      checkAnswer(sql(s"SELECT * FROM $t"), Seq(Row(1, "a"), Row(2, "b")))

      sql(s"ALTER TABLE $t ADD COLUMN new_col int")

      val result = sql(s"SELECT * FROM $t ORDER BY id")
      assertCached(result)
      checkAnswer(result, Seq(Row(1, "a", null), Row(2, "b", null)))
    }
  }

  test("SPARK-59009: cached relation with outputOrdering can be referenced more than once") {
    withTempView("t", "ordered_t") {
      spark.range(0, 20).selectExpr("id", "id % 3 AS k").createOrReplaceTempView("t")
      val ordered = sql("SELECT id, k FROM t ORDER BY k, id")
      ordered.persist()
      try {
        ordered.createOrReplaceTempView("ordered_t")
        // The CTE below is referenced twice, so InlineCTE deduplicates the second copy and calls
        // newInstance() on the cached relation. The join then canonicalizes it, which used to
        // throw because newInstance() left `outputOrdering` on the old attributes.
        checkAnswer(
          sql(
            """
              |WITH r AS (
              |  SELECT *, row_number() OVER (PARTITION BY k ORDER BY id DESC) AS rn
              |  FROM ordered_t
              |)
              |SELECT x.id AS x_id, y.id AS y_id
              |FROM r x JOIN r y ON x.k = y.k AND x.rn = 1 AND y.rn = 2
            """.stripMargin),
          Row(18L, 15L) :: Row(19L, 16L) :: Row(17L, 14L) :: Nil)
      } finally {
        ordered.unpersist()
      }
    }
  }

  test("SPARK-60179: cached plan is not reused across session time zones for a " +
    "complex-to-string cast") {
    withTempView("t") {
      sql("""SELECT array(timestamp_micros(0)) AS ats,
            |       array(array(timestamp_micros(0))) AS aats,
            |       array(CAST(timestamp_micros(0) AS VARIANT)) AS avs,
            |       timestamp_micros(0) AS ts""".stripMargin)
        .createOrReplaceTempView("t")
      // All columns hold the same instant, and rendering one as a string localizes it. The
      // scalar column is the control: it was already classified as zone-dependent.
      Seq(
        ("ats", "[1970-01-01 00:00:00]", "[1969-12-31 16:00:00]"),
        ("aats", "[[1970-01-01 00:00:00]]", "[[1969-12-31 16:00:00]]"),
        ("avs", "[\"1970-01-01 00:00:00+00:00\"]", "[\"1969-12-31 16:00:00-08:00\"]"),
        ("ts", "1970-01-01 00:00:00", "1969-12-31 16:00:00")).foreach {
        case (column, inUTC, inLA) =>
          val query = s"SELECT CAST($column AS STRING) AS v FROM t"
          withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
            val cached = sql(query)
            cached.persist()
            try {
              checkAnswer(cached, Row(inUTC))
              withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
                checkAnswer(sql(query), Row(inLA))
              }
            } finally {
              cached.unpersist()
            }
          }
      }
    }
  }

  test("SPARK-62964: cached VALUES with -0.0 is not reused for VALUES with 0.0") {
    Seq("FLOAT", "DOUBLE").foreach { dataType =>
      def query(zero: String): String =
        s"SELECT CAST(f AS STRING) AS s FROM VALUES (CAST('$zero' AS $dataType)) AS t(f)"
      val cached = sql(query("-0.0"))
      cached.persist()
      try {
        checkAnswer(cached, Row("-0.0"))
        checkAnswer(sql(query("0.0")), Row("0.0"))
      } finally {
        cached.unpersist()
      }
    }
  }

  test("SPARK-62168: a cached cast to a type that another session disables does not fail there") {
    val time = "CAST(CAST(id AS STRING) || ':00:00' AS TIME)"
    val notNull = s"coalesce($time, TIME'00:00:00')"
    Seq(
      s"SELECT $time AS t FROM range(1)",
      s"SELECT CAST(named_struct('a', $notNull) AS STRUCT<a: TIME NOT NULL>) AS t FROM range(1)",
      s"SELECT CAST(array($time) AS ARRAY<TIME>) AS t FROM range(1)"
    ).foreach { query =>
      withClue(s"$query: ") {
        val enabled = spark.newSession()
        enabled.conf.set(SQLConf.TIME_TYPE_ENABLED.key, "true")
        val disabled = spark.newSession()
        disabled.conf.set(SQLConf.TIME_TYPE_ENABLED.key, "false")
        // No query may run in between: the first lookup canonicalizes the cached plan.
        val cached = enabled.sql(query).cache()
        try {
          assert(disabled.sql("SELECT id + 1 FROM range(1)").collect() === Array(Row(1)))
        } finally {
          cached.unpersist(blocking = true)
        }
      }
    }
  }

  private def cacheManager = spark.sharedState.cacheManager

  private def pinTable(
      catalogName: String,
      ident: Identifier,
      version: String): Unit = {
    catalog(catalogName) match {
      case inMemory: BasicInMemoryTableCatalog => inMemory.pinTable(ident, version)
      case _ => fail(s"can't pin $ident in $catalogName")
    }
  }

  private def catalog(name: String): CatalogPlugin = {
    spark.sessionState.catalogManager.catalog(name)
  }
}
