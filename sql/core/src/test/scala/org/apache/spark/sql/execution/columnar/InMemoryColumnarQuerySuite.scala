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

package org.apache.spark.sql.execution.columnar

import java.nio.charset.StandardCharsets
import java.sql.{Date, Timestamp}
import java.util.concurrent.atomic.AtomicInteger

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, AttributeSet, In, UnsafeProjection}
import org.apache.spark.sql.catalyst.plans.physical.HashPartitioning
import org.apache.spark.sql.classic.DataFrame
import org.apache.spark.sql.columnar.CachedBatch
import org.apache.spark.sql.execution.{FileSourceScanExec, FilterExec, InputAdapter, WholeStageCodegenExec}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.test.SQLTestData._
import org.apache.spark.sql.types._
import org.apache.spark.storage.{RDDBlockId, StorageLevel}
import org.apache.spark.storage.StorageLevel._

class TestCachedBatchSerializer(
    useCompression: Boolean,
    batchSize: Int) extends DefaultCachedBatchSerializer {

  override def convertInternalRowToCachedBatch(input: RDD[InternalRow],
      schema: Seq[Attribute],
      storageLevel: StorageLevel,
      conf: SQLConf): RDD[CachedBatch] = {
    convertForCacheInternal(input, schema, batchSize, useCompression)
  }
}

class InMemoryColumnarQuerySuite extends SharedSparkSession with AdaptiveSparkPlanHelper {
  import testImplicits._

  test("OBJECT nested nullable values in the default cache") {
    val inner = SqlObjectType(Array(StructField("value", IntegerType)))
    val outer = SqlObjectType(Array(StructField("nested", inner)))
    val schema = StructType(Seq(StructField("object", outer)))
    val attributes = Seq(AttributeReference("object", outer)())
    val input = spark.sparkContext.parallelize(Seq(
      InternalRow(InternalRow(InternalRow(42))),
      InternalRow(InternalRow(InternalRow(null))), InternalRow(null)), 1).mapPartitions { rows =>
      val projection = UnsafeProjection.create(schema)
      rows.map[InternalRow](row => projection(row).copy())
    }
    val serializer = new DefaultCachedBatchSerializer
    val conf = spark.sessionState.conf
    val cached = serializer.convertInternalRowToCachedBatch(input, attributes, MEMORY_ONLY, conf)
    val result = serializer.convertCachedBatchToInternalRow(cached, attributes, attributes, conf)
      .map { row =>
        if (row.isNullAt(0)) -1
        else {
          val nested = row.getStruct(0, 1).getStruct(0, 1)
          if (nested.isNullAt(0)) -2 else nested.getInt(0)
        }
      }.collect()
    assert(result.toSeq == Seq(42, -2, -1))
  }

  setupTestData()

  private def cachePrimitiveTest(data: DataFrame, dataType: String): Unit = {
    data.createOrReplaceTempView(s"testData$dataType")
    val storageLevel = MEMORY_ONLY
    val plan = spark.sessionState.executePlan(data.logicalPlan).sparkPlan
    val inMemoryRelation = InMemoryRelation(new TestCachedBatchSerializer(useCompression = true, 5),
      storageLevel, plan, None, data.logicalPlan)

    assert(inMemoryRelation.cacheBuilder.cachedColumnBuffers.getStorageLevel == storageLevel)
    inMemoryRelation.cacheBuilder.cachedColumnBuffers.collect().head match {
      case _: DefaultCachedBatch =>
      case other => fail(s"Unexpected cached batch type: ${other.getClass.getName}")
    }
    checkAnswer(inMemoryRelation, data.collect().toSeq)
  }

  private def testPrimitiveType(nullability: Boolean): Unit = {
    val dataTypes = Seq(BooleanType, ByteType, ShortType, IntegerType, LongType,
      FloatType, DoubleType, DateType, TimestampType, DecimalType(25, 5), DecimalType(6, 5))
    val schema = StructType(dataTypes.zipWithIndex.map { case (dataType, index) =>
      StructField(s"col$index", dataType, nullability)
    })
    val rdd = spark.sparkContext.parallelize((1 to 10).map(i => Row(
      if (nullability && i % 3 == 0) null else if (i % 2 == 0) true else false,
      if (nullability && i % 3 == 0) null else i.toByte,
      if (nullability && i % 3 == 0) null else i.toShort,
      if (nullability && i % 3 == 0) null else i.toInt,
      if (nullability && i % 3 == 0) null else i.toLong,
      if (nullability && i % 3 == 0) null else (i + 0.25).toFloat,
      if (nullability && i % 3 == 0) null else (i + 0.75).toDouble,
      if (nullability && i % 3 == 0) null else new Date(i),
      if (nullability && i % 3 == 0) null else new Timestamp(i * 1000000L),
      if (nullability && i % 3 == 0) null else BigDecimal(Long.MaxValue.toString + ".12345"),
      if (nullability && i % 3 == 0) null
      else new java.math.BigDecimal(s"${i % 9 + 1}" + ".23456")
    )))
    cachePrimitiveTest(spark.createDataFrame(rdd, schema), "primitivesDateTimeStamp")
  }

  private def tesNonPrimitiveType(nullability: Boolean): Unit = {
    val struct = StructType(StructField("f1", FloatType, false) ::
      StructField("f2", ArrayType(BooleanType), true) :: Nil)
    val schema = StructType(Seq(
      StructField("col0", StringType, nullability),
      StructField("col1", ArrayType(IntegerType), nullability),
      StructField("col2", ArrayType(ArrayType(IntegerType)), nullability),
      StructField("col3", MapType(StringType, IntegerType), nullability),
      StructField("col4", struct, nullability)
    ))
    val rdd = spark.sparkContext.parallelize((1 to 10).map(i => Row(
      if (nullability && i % 3 == 0) null else s"str${i}: test cache.",
      if (nullability && i % 3 == 0) null else (i * 100 to i * 100 + i).toArray,
      if (nullability && i % 3 == 0) null
      else Array(Array(i, i + 1), Array(i * 100 + 1, i * 100, i * 100 + 2)),
      if (nullability && i % 3 == 0) null else (i to i + i).map(j => s"key$j" -> j).toMap,
      if (nullability && i % 3 == 0) null else Row((i + 0.25).toFloat, Seq(true, false, null))
    )))
    cachePrimitiveTest(spark.createDataFrame(rdd, schema), "StringArrayMapStruct")
  }

  test("primitive type with nullability:true") {
    testPrimitiveType(true)
  }

  test("primitive type with nullability:false") {
    testPrimitiveType(false)
  }

  test("non-primitive type with nullability:true") {
    val schemaNull = StructType(Seq(StructField("col", NullType, true)))
    val rddNull = spark.sparkContext.parallelize((1 to 10).map(i => Row(null)))
    cachePrimitiveTest(spark.createDataFrame(rddNull, schemaNull), "Null")

    tesNonPrimitiveType(true)
  }

  test("non-primitive type with nullability:false") {
      tesNonPrimitiveType(false)
  }

  test("simple columnar query") {
    val plan = spark.sessionState.executePlan(testData.logicalPlan).sparkPlan
    val scan = InMemoryRelation(new TestCachedBatchSerializer(useCompression = true, 5),
      MEMORY_ONLY, plan, None, testData.logicalPlan)

    checkAnswer(scan, testData.collect().toSeq)
  }

  test("default size avoids broadcast") {
    withTempView("sizeTst") {
      // TODO: Improve this test when we have better statistics
      sparkContext.parallelize(1 to 10).map(i => TestData(i, i.toString))
        .toDF().createOrReplaceTempView("sizeTst")
      spark.catalog.cacheTable("sizeTst")
      assert(
        spark.table("sizeTst").queryExecution.analyzed.stats.sizeInBytes >
          sqlConf.getConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD))
    }
  }

  test("projection") {
    val logicalPlan = testData.select($"value", $"key").logicalPlan
    val plan = spark.sessionState.executePlan(logicalPlan).sparkPlan
    val scan = InMemoryRelation(new TestCachedBatchSerializer(useCompression = true, 5),
      MEMORY_ONLY, plan, None, logicalPlan)

    checkAnswer(scan, testData.collect().map {
      case Row(key: Int, value: String) => value -> key
    }.map(Row.fromTuple))
  }

  test("access only some column of the all of columns") {
    val df = spark.range(1, 100).map(i => (i, (i + 1).toFloat)).toDF("i", "f")
    df.cache()
    df.count()  // forced to build cache
    assert(df.filter("f <= 10.0").count() == 9)
  }

  test("SPARK-58482: cached table pruning should retain NaN values") {
    val doubleDf = Seq((1, 1.5d), (2, Double.NaN), (3, 0.0d)).toDF("id", "v").cache()
    try {
      doubleDf.count()
      checkAnswer(doubleDf.filter($"v" === Double.NaN).select("id"), Row(2))
    } finally {
      doubleDf.unpersist(blocking = true)
    }

    val floatDf = Seq((1, 1.5f), (2, Float.NaN), (3, 0.0f)).toDF("id", "v").cache()
    try {
      floatDf.count()
      checkAnswer(floatDf.filter($"v" === Float.NaN).select("id"), Row(2))
    } finally {
      floatDf.unpersist(blocking = true)
    }
  }

  test("SPARK-1436 regression: in-memory columns must be able to be accessed multiple times") {
    val plan = spark.sessionState.executePlan(testData.logicalPlan).sparkPlan
    val scan = InMemoryRelation(new TestCachedBatchSerializer(useCompression = true, 5),
      MEMORY_ONLY, plan, None, testData.logicalPlan)

    checkAnswer(scan, testData.collect().toSeq)
    checkAnswer(scan, testData.collect().toSeq)
  }

  test("SPARK-1678 regression: compression must not lose repeated values") {
    checkAnswer(
      sql("SELECT * FROM repeatedData"),
      repeatedData.collect().toSeq)

    spark.catalog.cacheTable("repeatedData")

    checkAnswer(
      sql("SELECT * FROM repeatedData"),
      repeatedData.collect().toSeq)
  }

  test("with null values") {
    checkAnswer(
      sql("SELECT * FROM nullableRepeatedData"),
      nullableRepeatedData.collect().toSeq)

    spark.catalog.cacheTable("nullableRepeatedData")

    checkAnswer(
      sql("SELECT * FROM nullableRepeatedData"),
      nullableRepeatedData.collect().toSeq)
  }

  test("SPARK-2729 regression: timestamp data type") {
    withTempView("timestamps") {
      val timestamps = (0 to 3).map(i => Tuple1(new Timestamp(i))).toDF("time")
      timestamps.createOrReplaceTempView("timestamps")

      checkAnswer(
        sql("SELECT time FROM timestamps"),
        timestamps.collect().toSeq)

      spark.catalog.cacheTable("timestamps")

      checkAnswer(
        sql("SELECT time FROM timestamps"),
        timestamps.collect().toSeq)
    }
  }

  test("cache nanosecond-precision timestamp types") {
    // Nanosecond timestamps are non-primitive for the default cache (DefaultCachedBatchSerializer
    // .supportsColumnarOutput is true only for primitive types), so they always read back through
    // the row path -- the vectorized reader is not exercised, the same as for CalendarInterval,
    // Variant, and Decimal.
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      Seq("TIMESTAMP_NTZ(9)", "TIMESTAMP_LTZ(9)").foreach { typeName =>
        withTempView("nanos") {
          // Include sub-microsecond precision and a null to exercise the full payload and null
          // handling through the cache.
          val df = sql(
            s"""SELECT * FROM VALUES
               |  (cast('2020-01-01 00:00:00.123456789' as $typeName)),
               |  (cast('1999-12-31 23:59:59.987654321' as $typeName)),
               |  (cast(null as $typeName))
               |  as t(ts)""".stripMargin)
          df.createOrReplaceTempView("nanos")
          val expected = sql("SELECT ts FROM nanos").collect().toSeq

          spark.catalog.cacheTable("nanos")
          try {
            checkAnswer(sql("SELECT ts FROM nanos"), expected)
          } finally {
            spark.catalog.uncacheTable("nanos")
          }
        }
      }
    }
  }

  test("SPARK-3320 regression: batched column buffer building should work with empty partitions") {
    checkAnswer(
      sql("SELECT * FROM withEmptyParts"),
      withEmptyParts.collect().toSeq)

    spark.catalog.cacheTable("withEmptyParts")

    checkAnswer(
      sql("SELECT * FROM withEmptyParts"),
      withEmptyParts.collect().toSeq)
  }

  test("SPARK-4182 Caching complex types") {
    complexData.cache().count()
    // Shouldn't throw
    complexData.count()
    complexData.unpersist()
  }

  test("decimal type") {
    // Casting is required here because ScalaReflection can't capture decimal precision information.
    val df = (1 to 10)
      .map(i => Tuple1(Decimal(i, 15, 10).toJavaBigDecimal))
      .toDF("dec")
      .select($"dec" cast DecimalType(15, 10))

    assert(df.schema.head.dataType === DecimalType(15, 10))

    withTempView("test_fixed_decimal") {
      df.cache().createOrReplaceTempView("test_fixed_decimal")
      checkAnswer(
        sql("SELECT * FROM test_fixed_decimal"),
        (1 to 10).map(i => Row(Decimal(i, 15, 10).toJavaBigDecimal)))
    }
  }

  test("test different data types") {
    // Create the schema.
    val struct =
      StructType(
        StructField("f1", FloatType, true) ::
        StructField("f2", ArrayType(BooleanType), true) :: Nil)
    val dataTypes =
      Seq(StringType, BinaryType, NullType, BooleanType,
        ByteType, ShortType, IntegerType, LongType,
        FloatType, DoubleType, DecimalType(25, 5), DecimalType(6, 5),
        DateType, TimestampType, ArrayType(IntegerType), struct)
    val fields = dataTypes.zipWithIndex.map { case (dataType, index) =>
      StructField(s"col$index", dataType, true)
    }
    val allColumns = fields.map(_.name).mkString(",")
    val schema = StructType(fields)

    // Create an RDD for the schema
    val rdd =
      sparkContext.parallelize(1 to 10000, 10).map { i =>
        Row(
          s"str$i: test cache.",
          s"binary$i: test cache.".getBytes(StandardCharsets.UTF_8),
          null,
          i % 2 == 0,
          i.toByte,
          i.toShort,
          i,
          Long.MaxValue - i.toLong,
          (i + 0.25).toFloat,
          i + 0.75,
          BigDecimal(Long.MaxValue.toString + ".12345"),
          new java.math.BigDecimal(s"${i % 9 + 1}" + ".23456"),
          new Date(i),
          new Timestamp(i * 1000000L),
          i to i + 10,
          Row((i - 0.25).toFloat, Seq(true, false, null)))
      }
    spark.createDataFrame(rdd, schema).createOrReplaceTempView("InMemoryCache_different_data_types")
    // Cache the table.
    sql("cache table InMemoryCache_different_data_types")
    // Make sure the table is indeed cached.
    spark.table("InMemoryCache_different_data_types").queryExecution.executedPlan
    assert(
      spark.catalog.isCached("InMemoryCache_different_data_types"),
      "InMemoryCache_different_data_types should be cached.")
    // Issue a query and check the results.
    checkAnswer(
      sql(s"SELECT DISTINCT ${allColumns} FROM InMemoryCache_different_data_types"),
      spark.table("InMemoryCache_different_data_types").collect())
    spark.catalog.dropTempView("InMemoryCache_different_data_types")
  }

  test("SPARK-10422: String column in InMemoryColumnarCache needs to override clone method") {
    val df = spark.range(1, 100).selectExpr("id % 10 as id")
      .rdd.map(id => Tuple1(s"str_$id")).toDF("i")
    val cached = df.cache()
    // count triggers the caching action. It should not throw.
    cached.count()

    // Make sure, the DataFrame is indeed cached.
    assert(spark.sharedState.cacheManager.lookupCachedData(cached).nonEmpty)

    // Check result.
    checkAnswer(
      cached,
      spark.range(1, 100).selectExpr("id % 10 as id")
        .rdd.map(id => Tuple1(s"str_$id")).toDF("i")
    )

    // Drop the cache.
    cached.unpersist()
  }

  test("SPARK-10859: Predicates pushed to InMemoryColumnarTableScan are not evaluated correctly") {
    val data = spark.range(10).selectExpr("id", "cast(id as string) as s")
    data.cache()
    assert(data.count() === 10)
    assert(data.filter($"s" === "3").count() === 1)
  }

  test("SPARK-14138: Generated SpecificColumnarIterator can exceed JVM size limit for cached DF") {
    val length1 = 3999
    val columnTypes1 = List.fill(length1)(IntegerType)
    val columnarIterator1 = GenerateColumnAccessor.generate(columnTypes1)

    // SPARK-16664: the limit of janino is 8117
    val length2 = 8117
    val columnTypes2 = List.fill(length2)(IntegerType)
    val columnarIterator2 = GenerateColumnAccessor.generate(columnTypes2)
  }

  test("SPARK-17549: cached table size should be correctly calculated") {
    val data = spark.sparkContext.parallelize(1 to 10, 5).toDF()
    val plan = spark.sessionState.executePlan(data.logicalPlan).sparkPlan
    val cached = InMemoryRelation(new TestCachedBatchSerializer(true, 5),
      MEMORY_ONLY, plan, None, data.logicalPlan)

    // Materialize the data.
    val expectedAnswer = data.collect()
    checkAnswer(cached, expectedAnswer)

    // Check that the right size was calculated.
    assert(cached.cacheBuilder.materializedSizeInBytes === expectedAnswer.length * INT.defaultSize)
  }

   test("cached row count should be calculated") {
    val data = spark.range(6).toDF()
    val plan = spark.sessionState.executePlan(data.logicalPlan).sparkPlan
    val cached = InMemoryRelation(new TestCachedBatchSerializer(true, 5),
      MEMORY_ONLY, plan, None, data.logicalPlan)

    // Materialize the data.
    val expectedAnswer = data.collect()
    checkAnswer(cached, expectedAnswer)

    // Check that the right row count was calculated.
    assert(cached.cacheBuilder.materializedRowCount === 6)
  }

  test("access primitive-type columns in CachedBatch without whole stage codegen") {
    // whole stage codegen is not applied to a row with more than WHOLESTAGE_MAX_NUM_FIELDS fields
    withSQLConf(SQLConf.WHOLESTAGE_MAX_NUM_FIELDS.key -> "2") {
      val data = Seq(null, true, 1.toByte, 3.toShort, 7, 15.toLong,
        31.25.toFloat, 63.75, new Date(127), new Timestamp(255000000L), null)
      val dataTypes = Seq(NullType, BooleanType, ByteType, ShortType, IntegerType, LongType,
        FloatType, DoubleType, DateType, TimestampType, IntegerType)
      val schemas = dataTypes.zipWithIndex.map { case (dataType, index) =>
        StructField(s"col$index", dataType, true)
      }
      val rdd = sparkContext.makeRDD(Seq(Row.fromSeq(data)))
      val df = spark.createDataFrame(rdd, StructType(schemas))
      val row = df.persist().take(1).apply(0)
      checkAnswer(df, row)
    }
  }

  test("access decimal/string-type columns in CachedBatch without whole stage codegen") {
    withSQLConf(SQLConf.WHOLESTAGE_MAX_NUM_FIELDS.key -> "2") {
      val data = Seq(BigDecimal(Long.MaxValue.toString + ".12345"),
        new java.math.BigDecimal("1234567890.12345"),
        new java.math.BigDecimal("1.23456"),
        "test123"
      )
      val schemas = Seq(
        StructField("col0", DecimalType(25, 5), true),
        StructField("col1", DecimalType(15, 5), true),
        StructField("col2", DecimalType(6, 5), true),
        StructField("col3", StringType, true)
      )
      val rdd = sparkContext.makeRDD(Seq(Row.fromSeq(data)))
      val df = spark.createDataFrame(rdd, StructType(schemas))
      val row = df.persist().take(1).apply(0)
      checkAnswer(df, row)
    }
  }

  test("access non-primitive-type columns in CachedBatch without whole stage codegen") {
    withSQLConf(SQLConf.WHOLESTAGE_MAX_NUM_FIELDS.key -> "2") {
      val data = Seq((1 to 10).toArray,
        Array(Array(10, 11), Array(100, 111, 123)),
        Map("key1" -> 111, "key2" -> 222),
        Row(1.25.toFloat, Seq(true, false, null))
      )
      val struct = StructType(StructField("f1", FloatType, false) ::
        StructField("f2", ArrayType(BooleanType), true) :: Nil)
      val schemas = Seq(
        StructField("col0", ArrayType(IntegerType), true),
        StructField("col1", ArrayType(ArrayType(IntegerType)), true),
        StructField("col2", MapType(StringType, IntegerType), true),
        StructField("col3", struct, true)
      )
      val rdd = sparkContext.makeRDD(Seq(Row.fromSeq(data)))
      val df = spark.createDataFrame(rdd, StructType(schemas))
      val row = df.persist().take(1).apply(0)
      checkAnswer(df, row)
    }
  }

  test("InMemoryTableScanExec should return correct output ordering and partitioning") {
    val df1 = Seq((0, 0), (1, 1)).toDF()
      .repartition(col("_1")).sortWithinPartitions(col("_1")).persist()
    val df2 = Seq((0, 0), (1, 1)).toDF()
      .repartition(col("_1")).sortWithinPartitions(col("_1")).persist()

    // Because two cached dataframes have the same logical plan, this is a self-join actually.
    // So we force one of in-memory relation to alias its output. Then we can test if original and
    // aliased in-memory relations have correct ordering and partitioning.
    val joined = df1.joinWith(df2, df1("_1") === df2("_1"))

    val inMemoryScans = joined.queryExecution.executedPlan.collect {
      case m: InMemoryTableScanExec => m
    }
    inMemoryScans.foreach { inMemoryScan =>
      val sortedAttrs = AttributeSet(inMemoryScan.outputOrdering.flatMap(_.references))
      assert(sortedAttrs.subsetOf(inMemoryScan.outputSet))

      val partitionedAttrs =
        inMemoryScan.outputPartitioning.asInstanceOf[HashPartitioning].references
      assert(partitionedAttrs.subsetOf(inMemoryScan.outputSet))
    }
  }

  test("SPARK-20356: pruned InMemoryTableScanExec should have correct ordering and partitioning") {
    withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "200") {
      val df1 = Seq(("a", 1), ("b", 1), ("c", 2)).toDF("item", "group")
      val df2 = Seq(("a", 1), ("b", 2), ("c", 3)).toDF("item", "id")
      val df3 = df1.join(df2, Seq("item")).select($"id", $"group".as("item")).distinct()

      df3.unpersist(blocking = true)
      val agg_without_cache = df3.groupBy($"item").count()

      df3.cache()
      val agg_with_cache = df3.groupBy($"item").count()
      checkAnswer(agg_without_cache, agg_with_cache)
    }
  }

  test("SPARK-22249: IN should work also with cached DataFrame") {
    val df = spark.range(10).cache()
    // with an empty list
    assert(df.filter($"id".isin()).count() == 0)
    // with a non-empty list
    assert(df.filter($"id".isin(2)).count() == 1)
    assert(df.filter($"id".isin(2, 3)).count() == 2)
    df.unpersist(blocking = true)
    val dfNulls = spark.range(10).selectExpr("null as id").cache()
    // with null as value for the attribute
    assert(dfNulls.filter($"id".isin()).count() == 0)
    assert(dfNulls.filter($"id".isin(2, 3)).count() == 0)
    dfNulls.unpersist()
  }

  test("SPARK-22249: buildFilter should not throw exception when In contains an empty list") {
    val attribute = AttributeReference("a", IntegerType)()
    val testSerializer = new TestCachedBatchSerializer(false, 1)
    testSerializer.buildFilter(Seq(In(attribute, Nil)), Seq(attribute))
  }

  testWithWholeStageCodegenOnAndOff("SPARK-22348: table cache " +
    "should do partition batch pruning") { codegenEnabled =>
    val df1 = Seq((1, 1), (1, 1), (2, 2)).toDF("x", "y")
    df1.unpersist(blocking = true)
    df1.cache()

    // Push predicate to the cached table.
    val df2 = df1.where("y = 3")

    val planBeforeFilter = collect(df2.queryExecution.executedPlan) {
      case f: FilterExec => f.child
      case WholeStageCodegenExec(FilterExec(_, i: InputAdapter)) => i.child
    }
    assert(planBeforeFilter.head.isInstanceOf[InMemoryTableScanExec])

    val execPlan = planBeforeFilter.head
    assert(execPlan.executeCollectPublic().length == 0)
  }

  test("SPARK-25727 - otherCopyArgs in InMemoryRelation does not include outputOrdering") {
    val data = Seq(100).toDF("count").cache()
    val json = data.queryExecution.optimizedPlan.toJSON
    assert(json.contains("outputOrdering"))
  }

  test("SPARK-22673: InMemoryRelation should utilize existing stats of the plan to be cached") {
    Seq("orc", "").foreach { useV1SourceReaderList =>
      // This test case depends on the size of ORC in statistics.
      withSQLConf(
        SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.DEFAULT_DATA_SOURCE_NAME.key -> "orc",
        SQLConf.USE_V1_SOURCE_LIST.key -> useV1SourceReaderList) {
        withTempPath { workDir =>
          withTable("table1") {
            val workDirPath = workDir.getAbsolutePath
            val data = Seq(100, 200, 300, 400).toDF("count")
            data.write.orc(workDirPath)
            val dfFromFile = spark.read.orc(workDirPath).cache()
            val inMemoryRelation = dfFromFile.queryExecution.optimizedPlan.collect {
              case plan: InMemoryRelation => plan
            }.head
            // InMemoryRelation's stats is file size before the underlying RDD is materialized
            assert(inMemoryRelation.computeStats().sizeInBytes === getLocalDirSize(workDir))

            // InMemoryRelation's stats is updated after materializing RDD
            dfFromFile.collect()
            assert(inMemoryRelation.computeStats().sizeInBytes === 16)

            // test of catalog table
            val dfFromTable = spark.catalog.createTable("table1", workDirPath).cache()
            val inMemoryRelation2 = dfFromTable.queryExecution.optimizedPlan.
              collect { case plan: InMemoryRelation => plan }.head

            // Even CBO enabled, InMemoryRelation's stats keeps as the file size before table's
            // stats is calculated
            assert(inMemoryRelation2.computeStats().sizeInBytes === getLocalDirSize(workDir))

            // InMemoryRelation's stats should be updated after calculating stats of the table
            // clear cache to simulate a fresh environment
            dfFromTable.unpersist(blocking = true)
            spark.sql("ANALYZE TABLE table1 COMPUTE STATISTICS")
            val inMemoryRelation3 = spark.read.table("table1").cache().queryExecution.optimizedPlan.
              collect { case plan: InMemoryRelation => plan }.head
            assert(inMemoryRelation3.computeStats().sizeInBytes === 48)
          }
        }
      }
    }
  }

  test("SPARK-39104: InMemoryRelation#isCachedColumnBuffersLoaded should be thread-safe") {
    val qe = spark.range(1).queryExecution
    val plan = qe.executedPlan
    val serializer = new TestCachedBatchSerializer(true, 1)
    val cachedRDDBuilder = CachedRDDBuilder(serializer, MEMORY_ONLY, plan, None, qe.logical)

    @volatile var isCachedColumnBuffersLoaded = false
    @volatile var stopped = false

    val th1 = new Thread {
      override def run(): Unit = {
        while (!isCachedColumnBuffersLoaded && !stopped) {
          cachedRDDBuilder.cachedColumnBuffers
          cachedRDDBuilder.clearCache()
        }
      }
    }

    val th2 = new Thread {
      override def run(): Unit = {
        while (!isCachedColumnBuffersLoaded && !stopped) {
          isCachedColumnBuffersLoaded = cachedRDDBuilder.isCachedColumnBuffersLoaded
        }
      }
    }

    val th3 = new Thread {
      override def run(): Unit = {
        Thread.sleep(3000L)
        stopped = true
      }
    }

    val exceptionCnt = new AtomicInteger
    val exceptionHandler: Thread.UncaughtExceptionHandler = (_: Thread, cause: Throwable) => {
        exceptionCnt.incrementAndGet
        fail(cause)
      }

    th1.setUncaughtExceptionHandler(exceptionHandler)
    th2.setUncaughtExceptionHandler(exceptionHandler)
    th1.start()
    th2.start()
    th3.start()
    th1.join()
    th2.join()
    th3.join()

    cachedRDDBuilder.clearCache()

    assert(exceptionCnt.get == 0)
  }

  test("SPARK-58272: only fully materialized repeatable disk-backed caches publish exact stats") {
    def checkCache(level: StorageLevel, expected: Boolean): Unit = {
      val cached = spark.range(0, 20, 1, numPartitions = 2)
        .filter($"id" < 10)
        .persist(level)
      try {
        val relation = cached.queryExecution.withCachedData.collectFirst {
          case plan: InMemoryRelation => plan
        }.get

        assert(relation.hasSelectivePredicate)
        assert(!relation.mayHaveUsableMaterializedStats)
        assert(relation.materializedMetadata.isEmpty)
        assert(!relation.isOutputRepeatable)
        assert(!relation.statsAvailable)
        relation.cacheBuilder.cachedColumnBuffers.count()

        val metadata = relation.materializedMetadata.get
        assert(metadata.rowCount == 10L)
        assert(metadata.sizeInBytes == relation.computeStats().sizeInBytes)
        assert(metadata.isOutputRepeatable)
        assert(metadata.isDurable == expected)
        assert(metadata.statsAvailable == expected)
        assert(relation.mayHaveUsableMaterializedStats == expected)
        assert(relation.isOutputRepeatable)
        assert(relation.statsAvailable == expected)
        assert(relation.computeStats().rowCount.contains(10L))
      } finally {
        cached.unpersist(blocking = true)
      }
    }

    checkCache(MEMORY_AND_DISK, expected = true)
    checkCache(MEMORY_ONLY, expected = false)
  }

  test("SPARK-58272: materialized cache stats follow partition recomputation") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val property = "spark.sql.test.cache.recomputedPartitionHasRows"
      System.clearProperty(property)
      val liveGate = udf(() => java.lang.Boolean.getBoolean(property)).asNondeterministic()
      val cached = spark.range(0, 8, 1, numPartitions = 1)
        .filter(liveGate())
        .persist(MEMORY_ONLY)

      try {
        assert(cached.count() == 0)
        val relation = cached.queryExecution.withCachedData.collectFirst {
          case plan: InMemoryRelation => plan
        }.get
        val builder = relation.cacheBuilder
        val blockId = RDDBlockId(builder.cachedColumnBuffers.id, 0)
        val blockManager = spark.sparkContext.env.blockManager

        assert(blockManager.getStatus(blockId).nonEmpty)
        assert(builder.loadedMaterializedStats.exists(_._1 == 0L))
        assert(relation.materializedMetadata.exists(_.rowCount == 0L))

        System.setProperty(property, "true")
        blockManager.removeBlock(blockId)
        assert(blockManager.getStatus(blockId).isEmpty)
        assert(cached.count() == 8)
        assert(blockManager.getStatus(blockId).nonEmpty)
        assert(builder.materializedRowCount == 8L)
        assert(builder.loadedMaterializedStats.exists(_._1 == 8L))
        assert(relation.materializedMetadata.exists(_.rowCount == 8L))

        withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
          checkAnswer(cached.groupBy("id").count(), (0L until 8L).map(id => Row(id, 1L)))
        }
      } finally {
        cached.unpersist(blocking = true)
        System.clearProperty(property)
      }
    }
  }

  test("SPARK-58272: materialized caches require trusted strict file reads") {
    withTempPath { path =>
      spark.range(10).write.parquet(path.getCanonicalPath)

      def checkCache(data: DataFrame, expected: Boolean): Unit = {
        val cached = data.filter($"id" < 5).persist(MEMORY_AND_DISK)
        try {
          val relation = cached.queryExecution.withCachedData.collectFirst {
            case plan: InMemoryRelation => plan
          }.get
          relation.cacheBuilder.cachedColumnBuffers.count()
          assert(relation.isOutputRepeatable == expected)
          assert(relation.statsAvailable == expected)
          assert(relation.hasSelectivePredicate)
        } finally {
          cached.unpersist(blocking = true)
        }
      }

      withSQLConf(
          SQLConf.USE_V1_SOURCE_LIST.key -> "parquet",
          SQLConf.IGNORE_MISSING_FILES.key -> "false",
          SQLConf.IGNORE_CORRUPT_FILES.key -> "false") {
        checkCache(spark.read.parquet(path.getCanonicalPath), expected = true)

        val preinitialized = spark.read.parquet(path.getCanonicalPath)
          .filter($"id" < 5)
          .persist(MEMORY_AND_DISK)
        try {
          val relation = preinitialized.queryExecution.withCachedData.collectFirst {
            case plan: InMemoryRelation => plan
          }.get
          val fileScan = relation.cacheBuilder.cachedPlan.collectFirst {
            case scan: FileSourceScanExec => scan
          }.get
          withSQLConf(SQLConf.IGNORE_MISSING_FILES.key -> "true") {
            fileScan.inputRDD
          }

          relation.cacheBuilder.cachedColumnBuffers.count()
          assert(!relation.isOutputRepeatable)
          assert(!relation.statsAvailable)
        } finally {
          preinitialized.unpersist(blocking = true)
        }

        val rebuildable = spark.read.parquet(path.getCanonicalPath)
          .filter($"id" < 5)
          .persist(MEMORY_AND_DISK)
        try {
          val relation = rebuildable.queryExecution.withCachedData.collectFirst {
            case plan: InMemoryRelation => plan
          }.get
          val builder = relation.cacheBuilder
          val fileScan = builder.cachedPlan.collectFirst {
            case scan: FileSourceScanExec => scan
          }.get

          // Keep the physical file reader strict while making only this cache generation observe
          // best-effort session settings.
          fileScan.inputRDD
          withSQLConf(SQLConf.IGNORE_MISSING_FILES.key -> "true") {
            builder.cachedColumnBuffers.count()
          }
          assert(!relation.materializedMetadata.get.isOutputRepeatable)
          assert(!relation.mayHaveUsableMaterializedStats)
          assert(!relation.isOutputRepeatable)
          assert(!relation.statsAvailable)

          builder.clearCache(blocking = true)
          assert(relation.materializedMetadata.isEmpty)
          builder.cachedColumnBuffers.count()
          assert(relation.materializedMetadata.get.statsAvailable)
          assert(relation.mayHaveUsableMaterializedStats)
          assert(relation.isOutputRepeatable)
          assert(relation.statsAvailable)
        } finally {
          rebuildable.unpersist(blocking = true)
        }

        checkCache(
          spark.read.option("ignoreMissingFiles", "true").parquet(path.getCanonicalPath),
          expected = false)
        checkCache(
          spark.read.option("ignoreCorruptFiles", "true").parquet(path.getCanonicalPath),
          expected = false)
      }

      withSQLConf(
          SQLConf.USE_V1_SOURCE_LIST.key -> "parquet",
          SQLConf.IGNORE_MISSING_FILES.key -> "true",
          SQLConf.IGNORE_CORRUPT_FILES.key -> "false") {
        checkCache(spark.read.parquet(path.getCanonicalPath), expected = false)
      }
    }
  }

  test("SPARK-58272: unsafe cached lineages cannot supply runtime-filter statistics") {
    val nondeterministic = spark.range(10).filter(rand() > 0.5).persist(MEMORY_AND_DISK)
    val isSmall = udf((value: Long) => value < 5)
    val userDefined = spark.range(10)
      .filter(isSmall($"id"))
      .persist(MEMORY_AND_DISK)
    val randomizedEncryption = spark.range(10)
      .selectExpr(
        "id",
        "aes_encrypt(CAST(id AS STRING), '0000111122223333') AS encrypted")
      .filter($"id" < 5)
      .persist(MEMORY_AND_DISK)
    val currentTime = spark.range(10)
      .selectExpr("id", "current_timestamp() AS observed_at")
      .filter($"id" < 5)
      .persist(MEMORY_AND_DISK)

    Seq(nondeterministic, userDefined, randomizedEncryption, currentTime).foreach { cached =>
      try {
        val relation = cached.queryExecution.withCachedData.collectFirst {
          case plan: InMemoryRelation => plan
        }.get
        relation.cacheBuilder.cachedColumnBuffers.count()
        assert(!relation.isOutputRepeatable)
        assert(!relation.statsAvailable)
      } finally {
        cached.unpersist(blocking = true)
      }
    }
  }

}
