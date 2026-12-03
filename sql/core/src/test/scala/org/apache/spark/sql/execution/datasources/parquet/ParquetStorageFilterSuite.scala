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

package org.apache.spark.sql.execution.datasources.parquet

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, File, IOException, RandomAccessFile}
import java.net.URI
import java.time.LocalTime
import java.util.{Locale, Properties}
import java.util.concurrent.atomic.AtomicLong

import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileStatus, FSDataInputStream, FSInputStream, Path, RawLocalFileSystem}
import org.apache.hadoop.mapred.FileSplit
import org.apache.hadoop.mapreduce.{Job, TaskAttemptID}
import org.apache.hadoop.mapreduce.task.TaskAttemptContextImpl
import org.apache.parquet.column.{ColumnDescriptor, Encoding, ParquetProperties}
import org.apache.parquet.column.impl.ColumnWriteStoreV1
import org.apache.parquet.column.page.{DataPageV1, PageReadStore}
import org.apache.parquet.column.page.mem.MemPageStore
import org.apache.parquet.filter2.columnindex.RowRanges
import org.apache.parquet.format.Util
import org.apache.parquet.format.converter.ParquetMetadataConverter
import org.apache.parquet.hadoop.{ParquetFileReader, ParquetFileWriter, ParquetInputFormat, ParquetOutputFormat, ParquetWriter}
import org.apache.parquet.hadoop.metadata.{ColumnChunkMetaData, CompressionCodecName, ParquetMetadata}
import org.apache.parquet.hadoop.util.{HadoopInputFile, HadoopOutputFile}
import org.apache.parquet.schema.{MessageType, MessageTypeParser}
import org.mockito.ArgumentMatchers.{any, anyInt}
import org.mockito.Mockito.{doAnswer, doThrow, spy}
import org.mockito.invocation.InvocationOnMock

import org.apache.spark.{SparkEnv, SparkException, TaskContext, TaskContextImpl, TaskKilledException}
import org.apache.spark.internal.config.KILL_ON_FATAL_ERROR_DEPTH
import org.apache.spark.memory.{MemoryConsumer, MemoryManager, MemoryMode, TaskMemoryManager, TestMemoryConsumer, TestMemoryManager}
import org.apache.spark.paths.SparkPath
import org.apache.spark.sql.{classic, sources, DataFrame, QueryTest, Row, SparkSession}
import org.apache.spark.sql.catalyst.{CatalystTypeConverters, InternalRow}
import org.apache.spark.sql.catalyst.expressions.{Add, And, Attribute, AttributeReference, BloomFilterMightContain, BoundReference, Cast, Coalesce, CodegenObjectFactoryMode, EqualTo, Expression, GetStructField, GreaterThan, GreaterThanOrEqual, If, In, IsNotNull, IsNull, LessThan, LessThanOrEqual, Literal, Not, Or, Predicate, PredicateHelper, Rand, Remainder, ScalarSubquery, SecondsToTimestamp, Substring, UnaryExpression, XxHash64}
import org.apache.spark.sql.catalyst.expressions.aggregate.BloomFilterAggregate
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.catalyst.expressions.objects.AssertNotNull
import org.apache.spark.sql.catalyst.plans.logical.{Filter => LogicalFilter, LogicalPlan}
import org.apache.spark.sql.execution.{CollapseCodegenStages, ColumnarToRowExec, ExecSubqueryExpression, FileSourceScanExec, FilterExec, LocalLimitExec, SparkPlan, WholeStageCodegenExec}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.datasources.{DataSourceUtils, FileFormat, FileSourceStrategy, OutputWriterFactory, PartitionedFile}
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.execution.vectorized.{OffHeapColumnVector, OnHeapColumnVector, WritableColumnVector}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.connector.StorageFilterErrors
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.sql.vectorized.{ColumnarBatch, ColumnVector}
import org.apache.spark.util.Utils
import org.apache.spark.util.sketch.BloomFilter

/**
 * Tests [[LateMaterializationParquetRecordReader]] driven by a [[ParquetStorageFilter]]. Writes
 * small multi-row-group parquet files, wires a hand-built filter into the reader, and asserts
 * correctness and the storage-filter metrics.
 */
class ParquetStorageFilterSuite extends QueryTest with SharedSparkSession
  with AdaptiveSparkPlanHelper with PredicateHelper {
  import testImplicits._

  // Writes `df` as one parquet file under a fresh directory and returns its path. Every write
  // helper in this suite goes through here.
  private def writeSingleParquetFile(
      dir: File,
      df: DataFrame,
      rowGroupSize: Long,
      pageSize: Option[Long] = None,
      dictionary: Boolean = false,
      options: Map[String, String] = Map.empty): String = {
    val outDir = new File(dir, s"test-${System.nanoTime()}").getAbsolutePath
    val writer = df
      .repartition(1)
      .write
      .option(ParquetOutputFormat.BLOCK_SIZE, rowGroupSize)
      // Dictionary encoding off keeps row-group sizing predictable. The column index is still
      // written either way.
      .option(ParquetOutputFormat.ENABLE_DICTIONARY, dictionary.toString)
    // A small page size gives each row group several pages per column, which is what lets
    // column-index filtering produce a row range narrower than the whole row group.
    pageSize.foreach(size => writer.option(ParquetOutputFormat.PAGE_SIZE, size))
    // Last, so a caller's options override the ones above.
    writer.options(options).parquet(outDir)
    val files = new File(outDir).listFiles((_, name) => name.endsWith(".parquet"))
    assert(files != null && files.length == 1, s"expected exactly one parquet file under $outDir")
    files(0).getAbsolutePath
  }

  // Writes a parquet file with the given rows and row-group size; returns the path.
  private def writeParquetFile(
      dir: File,
      rows: Seq[(Long, String)],
      rowGroupSize: Long = 1024L,
      pageSize: Option[Long] = None): String =
    writeSingleParquetFile(dir, rows.toDF("k", "v"), rowGroupSize, pageSize)

  // 400 rows whose values sort with their keys, the fixture of the page-level tests.
  private val rows400 = (1L to 400L).map(i => (i, f"v_$i%04d"))

  // `rows400` in one row group of 100-row pages.
  private def writePagedFile(dir: File): String =
    writeParquetFile(dir, rows400, rowGroupSize = 64 * 1024L, pageSize = Some(512L))

  // The scan node of a plan, which every test that inspects or rewrites `storageFilters` needs.
  private def scanOf(plan: SparkPlan): FileSourceScanExec =
    plan.collect { case s: FileSourceScanExec => s }.headOption
      .getOrElse(fail(s"No FileSourceScanExec found in plan: $plan"))

  // A hadoop conf whose reads go through `CountingLocalFileSystem`, so a test can measure them.
  private def countingHadoopConf(): Configuration = {
    val hadoopConf = spark.sessionState.newHadoopConf()
    hadoopConf.set(s"fs.${CountingLocalFileSystem.scheme}.impl",
      classOf[CountingLocalFileSystem].getName)
    hadoopConf.setBoolean(s"fs.${CountingLocalFileSystem.scheme}.impl.disable.cache", true)
    hadoopConf
  }

  // Reads `path` whole through `readerFn`, and returns the rows it emitted with the bytes the read
  // transferred. The reader must have been built with `countingHadoopConf`.
  private def readCounting(
      path: String, readerFn: PartitionedFile => Iterator[_]): (Int, Long) = {
    val file = PartitionedFile(
      InternalRow.empty,
      SparkPath.fromUrlString(s"${CountingLocalFileSystem.scheme}://$path"),
      0,
      new File(path).length())
    CountingLocalFileSystem.reset()
    val emitted = drain(readerFn(file)) { it =>
      it.map {
        case batch: ColumnarBatch => batch.numRows()
        case _ => 1
      }.sum
    }
    (emitted, CountingLocalFileSystem.bytesRead())
  }

  // Consumes what a reader builder returned for one file through `consume`, and closes the reader
  // behind it whatever happens. Exhausting the iterator closes it too, but a failure part way
  // through, which is what these tests look for, would otherwise leave it and its stream open.
  private def drain[T](iter: Iterator[_])(consume: Iterator[Object] => T): T = {
    try {
      consume(iter.asInstanceOf[Iterator[Object]])
    } finally {
      iter match {
        case closeable: java.io.Closeable => closeable.close()
        case _ =>
      }
    }
  }

  // A batch reader for a file of `schema`, built through `ParquetFileFormat` the way a scan with
  // storage filters builds one.
  private def formatReader(
      schema: StructType,
      pushed: Seq[sources.Filter],
      storageFilters: Seq[Expression],
      hadoopConf: Configuration = spark.sessionState.newHadoopConf(),
      metrics: Map[String, SQLMetric] = metricMap()): PartitionedFile => Iterator[InternalRow] =
    new ParquetFileFormat().buildReaderWithStorageFilters(
      spark, schema, new StructType(), schema, pushed, storageFilters,
      Map(FileFormat.OPTION_RETURNING_BATCH -> "true"), hadoopConf, metrics)
      .getOrElse(fail("ParquetFileFormat must answer with a reader"))

  // Asserts that a row group costs exactly `charge`: a cap of it keeps splicing, which reads the
  // key column once, and a cap one byte under it gives splicing up, which reads it again. `read`
  // reads the file under a cap and returns the rows it emitted with the bytes it transferred.
  private def assertSpliceCharge(charge: Long, rows: Int)(read: String => (Int, Long)): Unit = {
    val (uncappedRows, uncapped) = read("64MB")
    val (atChargeRows, atCharge) = read(s"${charge}b")
    val (underChargeRows, underCharge) = read(s"${charge - 1}b")
    assert(Seq(uncappedRows, atChargeRows, underChargeRows) == Seq(rows, rows, rows),
      s"every cap must keep the same $rows rows; got $uncappedRows, $atChargeRows and " +
        underChargeRows)
    assert(atCharge == uncapped,
      s"a cap of exactly the charge, $charge, must keep splicing; got $atCharge against $uncapped")
    assert(underCharge > uncapped,
      s"a cap one byte under it must give splicing up; got $underCharge against $uncapped")
  }

  // Reads `path` whole through the format under a splice cap and a batch size, as a task of
  // `context` if one is given, and returns the rows it emitted with the bytes it transferred.
  private def readUnderCap(
      path: String,
      schema: StructType,
      storageFilters: Seq[Expression],
      maxSplicedBytes: String,
      batchSize: Int,
      metrics: Map[String, SQLMetric] = metricMap(),
      context: Option[TaskContext] = None): (Int, Long) = withSQLConf(
      SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_MAX_SPLICED_ROW_GROUP_BYTES.key -> maxSplicedBytes,
      SQLConf.PARQUET_VECTORIZED_READER_BATCH_SIZE.key -> batchSize.toString) {
    def read(): (Int, Long) = readCounting(
      path, formatReader(schema, Nil, storageFilters, countingHadoopConf(), metrics))
    context.fold(read())(asTask(_)(read()))
  }

  // Reads `path` whole through `readerFn`, and returns the long column at `ordinal` of every row.
  private def readLongs(
      readerFn: PartitionedFile => Iterator[InternalRow], path: String, ordinal: Int): Seq[Long] = {
    val file = PartitionedFile(
      InternalRow.empty, SparkPath.fromPathString(path), 0, new File(path).length())
    drain(readerFn(file)) { it =>
      it.flatMap {
        case batch: ColumnarBatch => (0 until batch.numRows()).map(batch.column(ordinal).getLong)
        case row: InternalRow => Seq(row.getLong(ordinal))
      }.toSeq
    }
  }

  // Runs `body` as a task under `context`. The block manager has to know the task for a format
  // reader to read its broadcast hadoop conf there.
  private def asTask[T](context: TaskContext)(body: => T): T = {
    val blockManager = SparkEnv.get.blockManager
    blockManager.registerTask(context.taskAttemptId())
    try {
      TaskContext.withTaskContext(context)(body)
    } finally {
      blockManager.releaseAllLocksForTask(context.taskAttemptId())
    }
  }

  // Runs `body`, and returns its result with how many log lines containing `text` it logged.
  private def withLogged[T](text: String)(body: => T): (T, Int) = {
    val logAppender = new LogAppender(text)
    var result: Option[T] = None
    withLogAppender(logAppender) {
      result = Some(body)
    }
    val logged = logAppender.loggingEvents.map(_.getMessage.getFormattedMessage)
      .count(_.contains(text))
    (result.get, logged)
  }

  // What the reader logs when it reads a row group without page-level storage filtering.
  private val partialReadWarning = "without page-level storage filtering"

  // What the reader logs when filling the survivor buffer fails and it gives splicing up.
  private val splicingGivenUpOnError = "buffering a surviving key value raised an error"

  // What the reader logs when the survivor buffer's budget gives splicing or the filter up.
  private val splicingGivenUpOnCap = "because the buffer would pass"
  private val splicingGivenUpOnMemory = "denied the memory to buffer them"
  private val filterGivenUpOnCap = "its surviving row ranges alone would pass"
  private val filterGivenUpOnMemory = "denied the memory to hold its surviving row ranges"

  // What the reader logs when applying the filter to a row, or decoding the key pages, raises an
  // error and it gives the filter up for that row group.
  private val evaluationGivenUp = "applying it to a row raised an error"
  private val decodingGivenUp = "decoding its key columns raised an error"

  // The native address of an off-heap vector's values, 0 once it is freed. Only for a fixed-width
  // vector. A string or binary one keeps its bytes in a child and reports 0 even while live.
  private def address(vector: Any): Long =
    vector.asInstanceOf[OffHeapColumnVector].valuesNativeAddress()

  // The metric map a scan hands the format, for a test that builds a reader by hand.
  private def metricMap(): Map[String, SQLMetric] =
    new ParquetFileFormat().storageFilterMetrics(spark.sparkContext)

  // Every metric the reader updates, created the way the production path creates them. A test that
  // asserts one holds the whole set and reads the counter off it.
  private def allMetrics(): StorageFilterMetrics =
    StorageFilterMetrics.fromMap(metricMap())

  // The row groups the survivor budget limited, as counted in `metrics`: splicing given up by the
  // cap and by the memory manager, then the filter given up by each.
  private def budgetGiveUps(metrics: Map[String, SQLMetric]): Seq[Long] = Seq(
    StorageFilterMetrics.ROW_GROUPS_SPLICING_GIVEN_UP_BY_CAP,
    StorageFilterMetrics.ROW_GROUPS_SPLICING_GIVEN_UP_BY_MEMORY,
    StorageFilterMetrics.ROW_GROUPS_FILTER_GIVEN_UP_BY_CAP,
    StorageFilterMetrics.ROW_GROUPS_FILTER_GIVEN_UP_BY_MEMORY).map(metrics(_).value)

  // `ParquetStorageFilter.create` takes what the production path always supplies; most tests care
  // about neither the metrics nor the cap.
  private def createFilter(
      boundExpressions: Seq[Expression],
      requestedSchema: StructType,
      metrics: StorageFilterMetrics = allMetrics(),
      maxSplicedRowGroupBytes: Long = Long.MaxValue): ParquetStorageFilter =
    ParquetStorageFilter.create(
      boundExpressions, requestedSchema, metrics, maxSplicedRowGroupBytes)

  // The `(k, v)` schema most fixtures read. `create` reads only the types and names, and the reader
  // takes each column's repetition from the file, so `nullable` matters only to a format read.
  private def kvSchema(
      keyType: DataType = LongType,
      valueType: DataType = StringType,
      nullable: Boolean = true): StructType =
    StructType(Seq(StructField("k", keyType, nullable), StructField("v", valueType, nullable)))

  // Collects all `(k, v)` rows from a reader initialized with the given storage filter.
  private def readAll(
      filePath: String,
      storageFilter: ParquetStorageFilter,
      capacity: Int = 4096,
      useOffHeap: Boolean = false,
      onKeyReader: KeyReaderHook.OnKeyReader = null)
      : (Seq[(Long, String)], VectorizedParquetRecordReader) =
    readAllWith(filePath, Seq("k", "v"), storageFilter,
      (batch, i) => (batch.column(0).getLong(i), batch.column(1).getUTF8String(i).toString),
      capacity, useOffHeap, onKeyReader = onKeyReader)

  // `k >= threshold` bound to position 0, over a long key.
  private def keyAtLeast(threshold: Long): Expression =
    GreaterThanOrEqual(BoundReference(0, LongType, nullable = true), Literal(threshold))

  // Builds a `k >= threshold` storage filter bound to position 0, over a long key.
  private def keyAtLeastFilter(
      threshold: Long,
      metrics: StorageFilterMetrics = allMetrics()): ParquetStorageFilter = {
    val expr = keyAtLeast(threshold)
    val requested = kvSchema()
    createFilter(Seq(expr), requested, metrics)
  }

  // A key column of the caller's type plus one non-key column, written via Spark's `Encoder`. Every
  // key-type fixture carries that second column, because a projection of key columns alone is one
  // the reader declines. It would read what a plain scan reads, so there is nothing for phase 2 to
  // prune.
  private def writeKeyParquetFile[T : org.apache.spark.sql.Encoder](
      dir: File,
      keys: Seq[T],
      rowGroupSize: Long = 1024L): String =
    writeSingleParquetFile(
      dir,
      spark.createDataset(keys).toDF("k").selectExpr("k", "CAST(k AS STRING) AS v"),
      rowGroupSize)

  test("rejects entire row group: no data-column IO, row-group-skipped metric incremented") {
    withTempDir { dir =>
      // 40 rows come out as one row group. Parquet's first row-group size check is at record 100,
      // so `rowGroupSize` cannot split a file this small. The one row group is the one rejected.
      val rows = (1L to 40L).map(i => (i, s"v_$i"))
      val path = writeParquetFile(dir, rows, rowGroupSize = 256L)

      val m = allMetrics()
      val filter = keyAtLeastFilter(1000L, m)
      val (result, reader) = readAll(path, filter)
      try {
        assert(result.isEmpty, "filter rejects all rows; no rows should be emitted")
        assert(m.rowGroupsSkipped.value == 1,
          s"expected the one row group skipped; got ${m.rowGroupsSkipped.value}")
        assert(m.rowsExcludedByRowGroup.value == 40,
          s"expected its 40 rows excluded; got ${m.rowsExcludedByRowGroup.value}")
        assert(m.rowsExcludedWithinRowGroup.value == 0,
          s"no partial-row-group filtering expected; got ${m.rowsExcludedWithinRowGroup.value}")
        // Schema is (k: Long, v: String). Skipping the row group avoids exactly the v chunk a
        // plain read of this projection reads, and phase 1 still pays for k.
        val vChunkBytes = footerOf(path).getBlocks.get(0).getColumns.get(1).getTotalSize
        assert(m.bytesAvoidedByRowGroup.value == vChunkBytes,
          s"expected the v chunk's $vChunkBytes bytes avoided; got " +
            s"${m.bytesAvoidedByRowGroup.value}")
        assert(m.bytesAvoidedByPageFiltering.value == 0,
          s"no page-filtering bytes expected when all groups skipped; got " +
            s"${m.bytesAvoidedByPageFiltering.value}")
      } finally {
        reader.close()
      }
    }
  }

  test("all rows survive: no skipping and no filtering") {
    withTempDir { dir =>
      val rows = (1L to 40L).map(i => (i, s"v_$i"))
      val path = writeParquetFile(dir, rows, rowGroupSize = 256L)

      val m = allMetrics()
      val filter = keyAtLeastFilter(0L, m)
      val (result, reader) = readAll(path, filter)
      try {
        assert(result == rows, s"all rows should round-trip; got ${result.size} rows")
        assert(m.rowGroupsSkipped.value == 0,
          s"nothing should be skipped; got ${m.rowGroupsSkipped.value}")
        assert(m.rowsExcludedWithinRowGroup.value == 0,
          s"nothing should be filtered; got ${m.rowsExcludedWithinRowGroup.value}")
      } finally {
        reader.close()
      }
    }
  }

  Seq(false, true).foreach { useOffHeap =>
    val mode = if (useOffHeap) "off-heap" else "on-heap"
    test(s"mixed, $mode vectors: some row groups skipped, others partially kept") {
      withTempDir { dir =>
        // Many rows + small row groups => guaranteed multiple row groups.
        val rows = (1L to 200L).map(i => (i, s"v_$i"))
        val path = writeParquetFile(dir, rows, rowGroupSize = 256L)

        val m = allMetrics()
        // k >= 195 keeps only the last 6 rows; earlier row groups should be skipped.
        val filter = keyAtLeastFilter(195L, m)
        val (result, reader) = readAll(path, filter, useOffHeap = useOffHeap)
        try {
          // Output is exact. Phase 2's column readers are handed `finalRanges` and skip the rows
          // outside them within a partly kept page, so emitted rows == survivors.
          val expected = rows.filter(_._1 >= 195L)
          assert(result == expected,
            s"expected exact filtering; got ${result.map(_._1)}, expected ${expected.map(_._1)}")
          assert(m.rowGroupsSkipped.value >= 1,
            s"expected row groups skipped; got ${m.rowGroupsSkipped.value}")
          // "Partially kept" is the `rowsExcludedWithinRowGroup` half of the accounting, and only
          // this identity establishes it. A row group that was neither skipped whole nor emitted
          // has to have its rows counted there.
          val excludedRg = m.rowsExcludedByRowGroup.value
          val excludedPf = m.rowsExcludedWithinRowGroup.value
          assert(excludedPf > 0, s"expected rows excluded inside a kept row group; got $excludedPf")
          assert(result.size + excludedRg + excludedPf == rows.size,
            s"${result.size} emitted plus $excludedRg plus $excludedPf should account for all " +
              s"${rows.size} rows")
          // A mixed projection has non-key bytes to avoid, in both the skipped row groups and
          // the partially kept one. Asserting they are non-negative would prove nothing, since
          // `SQLMetric.add` drops a negative and the value cannot go below zero.
          assert(m.bytesAvoidedByRowGroup.value + m.bytesAvoidedByPageFiltering.value > 0,
            "a mixed projection with skipped row groups should avoid some non-key bytes")
        } finally {
          reader.close()
        }
      }
    }
  }

  test("an all-keys projection: the reader declines the filter and reads plainly") {
    // A scan whose projected columns are all key columns of the filter reads exactly what a plain
    // scan reads, because phase 1 has to read a key column to evaluate the filter on it, and
    // phase 2 is then left with nothing to prune. All the filter can add there is cost, so the
    // reader declines it rather than carrying a second emit path. The planner declines that shape
    // too, which is why this is asserted here, against the reader driven directly.
    withTempDir { dir =>
      val keys = (1L to 200L)
      val path = writeKeyParquetFile(dir, keys, rowGroupSize = 256L)
      val requested = StructType(Seq(StructField("k", LongType, nullable = false)))
      val expr = keyAtLeast(195L)
      val metrics = allMetrics()
      val filter = createFilter(Seq(expr), requested, metrics)
      val (result, reader) = readAllWith(
        path, Seq("k"), filter, (batch, i) => batch.column(0).getLong(i))
      try {
        assert(result == keys.toSeq,
          s"every row of the file must come back unfiltered; got ${result.size} of ${keys.size}")
        val reported = Seq(metrics.rowGroupsSkipped, metrics.rowsExcludedByRowGroup,
          metrics.rowsExcludedWithinRowGroup, metrics.bytesAvoidedByRowGroup,
          metrics.bytesAvoidedByPageFiltering).map(_.value)
        assert(reported.forall(_ == 0L), s"and the filter must report nothing: $reported")
      } finally {
        reader.close()
      }
    }
  }

  test("Hadoop's 2-arg initialize initializes the reader once") {
    // That overload delegates to the 5-arg one, which runs `initializeInternal`, and it used to run
    // it a second time on top.
    withTempDir { dir =>
      val path = writeKeyParquetFile(dir, 1L to 20L)
      val requested = kvSchema()
      // What `ParquetFileFormat` sets up for the read, down to what the schema converter needs.
      val conf = spark.sessionState.newHadoopConf()
      conf.set(ParquetInputFormat.READ_SUPPORT_CLASS, classOf[ParquetReadSupport].getName)
      conf.set(ParquetReadSupport.SPARK_ROW_REQUESTED_SCHEMA, requested.json)
      Seq(SQLConf.CASE_SENSITIVE, SQLConf.PARQUET_BINARY_AS_STRING,
          SQLConf.PARQUET_INT96_AS_TIMESTAMP, SQLConf.PARQUET_INFER_TIMESTAMP_NTZ_ENABLED,
          SQLConf.LEGACY_PARQUET_NANOS_AS_LONG).foreach { entry =>
        conf.set(entry.key, spark.sessionState.conf.getConfString(entry.key))
      }
      val split = new FileSplit(new Path(path), 0, new File(path).length(), Array.empty[String])
      val context = new TaskAttemptContextImpl(conf, new TaskAttemptID())
      var initializations = 0
      val reader = new VectorizedParquetRecordReader(false, 4096) {
        override protected def initializeInternal(): Unit = {
          initializations += 1
          super.initializeInternal()
        }
      }
      Utils.tryWithResource(reader) { reader =>
        reader.initialize(split, context)
        assert(initializations == 1, s"initialized $initializations times")
      }
    }
  }

  test("ParquetStorageFilter.create rejects a filter that violates a planner precondition") {
    // These are all planner bugs by construction, because storageFiltersFor pre-checks each one.
    // The rows are safe either way, since the conjunct stays in the post-scan Filter, but a soft
    // rejection would hide the bug behind a silently slower read. create fails instead.
    val requested = kvSchema()

    // Nothing to push. The caller is supposed to check this before calling.
    val empty = intercept[IllegalArgumentException] {
      createFilter(Seq.empty, requested)
    }
    assert(empty.getMessage.contains("must be non-empty"), empty.getMessage)

    // Ordinal 5 is out of range for a two-field requested schema.
    val outOfRange = intercept[IllegalArgumentException] {
      createFilter(
        Seq(GreaterThanOrEqual(BoundReference(5, LongType, nullable = false), Literal(0L))),
        requested)
    }
    assert(outOfRange.getMessage.contains("outside the 2 fields"), outOfRange.getMessage)

    // No bound reference at all, so there is no key column to read in phase 1.
    val noRefs = intercept[IllegalArgumentException] {
      createFilter(Seq(GreaterThanOrEqual(Literal(1L), Literal(0L))), requested)
    }
    assert(noRefs.getMessage.contains("no bound reference"), noRefs.getMessage)

    // A key type the reader has no value copier for.
    val variantSchema = StructType(Seq(StructField("k", VariantType, nullable = true)))
    val badType = intercept[IllegalArgumentException] {
      createFilter(
        Seq(IsNull(BoundReference(0, VariantType, nullable = true))), variantSchema)
    }
    assert(badType.getMessage.contains("isSupportedKeyType"), badType.getMessage)

    // A key column named like the synthetic row-index metadata column. This reader finds that
    // column by name and writes row indexes over whatever the file holds, so what a key column of
    // that name reads back would depend on how its row group was read. Both gates reject it. The
    // planner's means the filter is never offered, and this one means a caller past the planner
    // fails rather than reading a key the reader itself overwrote.
    val rowIndexName = ParquetFileFormat.ROW_INDEX_TEMPORARY_COLUMN_NAME
    val rowIndexSchema = StructType(Seq(
      StructField(rowIndexName, LongType, nullable = false),
      StructField("v", StringType, nullable = false)))
    val rowIndexKey = intercept[IllegalArgumentException] {
      createFilter(
        Seq(keyAtLeast(0L)),
        rowIndexSchema)
    }
    assert(rowIndexKey.getMessage.contains(rowIndexName), rowIndexKey.getMessage)
    val rowIndexAttr = AttributeReference(rowIndexName, LongType, nullable = false)()
    assert(!ParquetStorageFilter.isSupportedStorageFilter(
      BloomFilterMightContain(
        bloomLiteralOf(42L),
        new XxHash64(Seq(rowIndexAttr)))),
      "a bloom over a column named like the row-index column must not be offered")

    // The column the reader marks the rows it checked in, which the planner adds as a boolean. The
    // reader looks it up by name and writes booleans into it, so another type fails.
    val checkedName = FileFormat.STORAGE_FILTER_CHECKED_COLUMN_NAME
    assert(ParquetStorageFilter.checkedColumnIndex(requested.add(checkedName, BooleanType)) == 2)
    assert(ParquetStorageFilter.checkedColumnIndex(requested) == -1)
    val notBoolean = intercept[SparkException] {
      ParquetStorageFilter.checkedColumnIndex(requested.add(checkedName, LongType))
    }
    assert(notBoolean.getMessage.contains("must be a boolean column"), notBoolean.getMessage)
    // Nor can a key column have its name, since the reader writes its marks into that slot.
    val checkedKey = intercept[IllegalArgumentException] {
      createFilter(Seq(keyAtLeast(0L)), StructType(Seq(
        StructField(checkedName, LongType, nullable = false),
        StructField("v", StringType, nullable = false))))
    }
    assert(checkedKey.getMessage.contains(checkedName), checkedKey.getMessage)
  }

  // A runtime bloom's `Literal` holding the given long keys, built the way the planner builds one.
  // Serialized as `BloomFilterAggregate` serializes it, and each key is hashed with the same seed.
  private def bloomLiteralOf(keys: Long*): Literal = bloomLiteralOfNullable(keys.map(Some(_)): _*)

  // The same, where `None` is a null key. `XxHash64` of a null is its seed rather than null, so a
  // build side with a null key puts that seed into the bloom.
  private def bloomLiteralOfNullable(keys: Option[Long]*): Literal = {
    val bf = BloomFilter.create(10, 128)
    keys.foreach { key =>
      val hash = new XxHash64(Seq(Literal.create(key.orNull, LongType))).eval(InternalRow.empty)
      bf.putLong(hash.asInstanceOf[Long])
    }
    Literal(BloomFilterAggregate.serialize(bf), BinaryType)
  }

  test("a plain JDK exception from the key expression gives the row group up") {
    // The reader's fail-open is not narrowed to Spark's own errors, and this is why. A built-in
    // expression that `InjectRuntimeFilter` is happy to build a bloom over can raise a plain JDK
    // one. Rethrowing it would fail a query a plain read answers, and under `ignoreCorruptFiles`
    // an exception from a reader is read as a corrupt file, which drops the rest of it silently.
    //
    // The filter is selective, so returning every row is what proves the give-up. A filter that
    // ran to the end would have dropped the rows below 10 seconds.
    withTempDir { dir =>
      val df = spark.range(0, 20).selectExpr(
        "CAST(CASE WHEN id = 7 THEN 1.0000001 ELSE id END AS DECIMAL(20,7)) AS k",
        "CAST(id AS STRING) AS v")
      val path = writeSingleParquetFile(dir, df, rowGroupSize = 64 * 1024L)
      val decimalType = DecimalType(20, 7)
      val requested = kvSchema(decimalType)
      // Row 7 throws, since 1.0000001 seconds is not a whole number of microseconds.
      val secondsKey = GreaterThanOrEqual(
        SecondsToTimestamp(BoundReference(0, decimalType, nullable = true)),
        Literal.create(10L * 1000000L, TimestampType))
      val filter = createFilter(Seq(secondsKey), requested)
      val (result, reader) = readAllWith(
        path, Seq("k", "v"), filter, (b, i) => b.column(1).getUTF8String(i).toString)
      try {
        assert(result == (0 until 20).map(_.toString),
          s"the row group must come back whole; got ${result.size} rows: $result")
      } finally {
        reader.close()
      }
    }
  }

  test("a checked exception from the key expression gives the row group up") {
    // Nor is the fail-open narrowed to unchecked exceptions. A Hive UDF in the key wraps what it
    // throws in a checked SparkException (FAILED_EXECUTE_UDF), which no signature declares, so a
    // catch of RuntimeException alone would fail a query a plain read answers. The filter is
    // selective, so returning every row is what proves the give-up.
    withTempDir { dir =>
      val rows = (0L until 20L).map(i => (i, i.toString))
      val path = writeParquetFile(dir, rows, rowGroupSize = 64 * 1024L)
      val requested = kvSchema()
      val key = OnKey(BoundReference(0, LongType, nullable = false), at = 7L,
        error = new SparkException(_))
      val filter = createFilter(Seq(GreaterThanOrEqual(key, Literal(10L))), requested)
      val (result, reader) = readAll(path, filter)
      try {
        assert(result == rows, s"the row group must come back whole; got ${result.size} rows")
      } finally {
        reader.close()
      }
    }
  }

  test("a task kill or a fatal error behind the key expression's error is not absorbed") {
    // The fail-open must not swallow what the executor has to see. A kill interrupts the task's
    // thread, and a UDF that wraps the interrupt raises its own error, so the kill is read off the
    // task context rather than off the error. It goes out wrapped in a checked exception, since
    // `FileScanRDD` reads a RuntimeException from a reader as a corrupt file under
    // `ignoreCorruptFiles` and would skip the rest of it. A fatal error an expression wrapped is
    // found in the cause chain, which is where the executor looks for one, and goes out as itself.
    withTempDir { dir =>
      val rows = (0L until 20L).map(i => (i, i.toString))
      val path = writeParquetFile(dir, rows, rowGroupSize = 64 * 1024L)
      val requested = kvSchema()
      val bound = BoundReference(0, LongType, nullable = false)
      def filterOn(key: Expression): ParquetStorageFilter =
        createFilter(Seq(GreaterThanOrEqual(key, Literal(10L))), requested)
      def read(key: Expression): Unit = readAll(path, filterOn(key))._2.close()
      def assertPropagates(thrown: SparkException, original: Class[_]): Unit = {
        assert(!DataSourceUtils.shouldIgnoreCorruptFileException(thrown, skipUpgradeErrors = false),
          s"ignoreCorruptFiles must not be able to read this as a corrupt file; got $thrown")
        assert(original.isInstance(thrown.getCause) &&
          thrown.getCause.getMessage.contains("refuses 7"),
          s"the key expression's own error must reach the task behind it; got ${thrown.getCause}")
      }

      def killedWhile(key: Expression): SparkException =
        TaskContext.withTaskContext(TaskContext.empty())(intercept[SparkException](read(key)))
      // The reader does not give the filter up on a kill, so it does not report doing so.
      val (killed, warnings) = withLogged(evaluationGivenUp) {
        killedWhile(OnKey(bound, at = 7L, killsTask = true, error = new SparkException(_)))
      }
      assertPropagates(killed, classOf[SparkException])
      assert(warnings == 0, s"a kill must not be reported as the filter given up; got $warnings")
      assertPropagates(
        killedWhile(OnKey(bound, at = 7L, killsTask = true, error = new IllegalStateException(_))),
        classOf[IllegalStateException])

      // An unchecked error around an OutOfMemoryError, the way a UDF's catch-all wraps one.
      val fatal = intercept[OutOfMemoryError] {
        read(OnKey(bound, at = 7L,
          error = new IllegalStateException(_, new OutOfMemoryError("wrapped"))))
      }
      assert(fatal.getMessage == "wrapped", s"the wrapped error itself must go out; got $fatal")

      // An `InternalError` goes out in an `UnknownError`, since `ignoreCorruptFiles` would take
      // the bare one for a corrupt file, where a plain plan raises it from the post-scan Filter.
      val internal = intercept[UnknownError] {
        read(OnKey(bound, at = 7L, error = new InternalError(_)))
      }
      assert(!DataSourceUtils.shouldIgnoreCorruptFileException(internal,
          skipUpgradeErrors = false) &&
        internal.getCause.isInstanceOf[InternalError], s"got $internal")

      // An AssertionError is not fatal, so the reader falls back on it as on any other error.
      val (result, reader) =
        readAll(path, filterOn(OnKey(bound, at = 7L, error = new AssertionError(_))))
      try {
        assert(result == rows, s"the row group must come back whole; got ${result.size} rows")
      } finally {
        reader.close()
      }
    }
  }

  test("a fatal error goes out as itself, found as deep as the executor would find it") {
    // A plain plan raises a filter's error from the post-scan Filter as it is, and a decoding error
    // from the reader, which `FileScanRDD` wraps in FAILED_READ_FILE. The executor looks
    // `spark.executor.killOnFatalError.depth` levels down from what reaches it, so the fatal cause
    // of a `NonFatal` decoding error counts down to one level less. An `InternalError` from
    // decoding is corrupt data, which the plain read meets again.
    val depth = SparkEnv.get.conf.get(KILL_ON_FATAL_ERROR_DEPTH)
    def under(levels: Int, fatal: Throwable): Throwable =
      (0 until levels).foldLeft(fatal)((cause, _) => new IllegalStateException("wraps", cause))
    def rethrow(e: Throwable, fromRead: Boolean): Unit =
      StorageFilterErrors.rethrowIfMustPropagate(e, fromRead)
    def fallsBack(e: Throwable, fromRead: Boolean): Unit =
      try rethrow(e, fromRead) catch {
        // ScalaTest would abort the whole suite on these rather than fail this test.
        case t @ (_: VirtualMachineError | _: LinkageError) =>
          fail(s"the reader must fall back on $e; got $t", t)
      }
    val oom = new OutOfMemoryError("fatal")

    assert(intercept[OutOfMemoryError](rethrow(under(depth - 1, oom), fromRead = false)) eq oom,
      "the deepest level the executor sees counts")
    fallsBack(under(depth, oom), fromRead = false)

    assert(intercept[OutOfMemoryError](rethrow(under(depth - 2, oom), fromRead = true)) eq oom,
      "a decoding error's chain counts one level less deep")
    fallsBack(under(depth - 1, oom), fromRead = true)

    // The depth is the executor's conf, not its default.
    withSparkEnvConfs(KILL_ON_FATAL_ERROR_DEPTH.key -> "2") {
      intercept[OutOfMemoryError](rethrow(under(1, oom), fromRead = false))
      fallsBack(under(2, oom), fromRead = false)
    }
    // `FileScanRDD` wraps only a `NonFatal` error, so a decoding `LinkageError` is searched as
    // deep as the executor searches it. The OOM sits three levels down here.
    withSparkEnvConfs(KILL_ON_FATAL_ERROR_DEPTH.key -> "3") {
      val linkage = new ExceptionInInitializerError(new RuntimeException("static init", oom))
      assert(intercept[OutOfMemoryError](rethrow(linkage, fromRead = true)) eq oom,
        "a decoding error that is not NonFatal reaches the executor unwrapped")
      // One level further down is past what the executor looks at.
      fallsBack(new ExceptionInInitializerError(
        new RuntimeException("static init", new RuntimeException("wraps", oom))), fromRead = true)
    }

    // A codec's `InternalError` while decoding is corrupt data, at the top or in the chain.
    fallsBack(new InternalError("codec"), fromRead = true)
    fallsBack(under(1, new InternalError("codec")), fromRead = true)
    // One from an expression goes out in an `UnknownError`, raw or wrapped. `ignoreCorruptFiles`
    // would take the bare `InternalError` for a corrupt file.
    Seq(new InternalError("expression"), under(1, new InternalError("expression"))).foreach { e =>
      val thrown = intercept[UnknownError](rethrow(e, fromRead = false))
      assert(thrown.getCause.isInstanceOf[InternalError], s"got $thrown")
      assert(!DataSourceUtils.shouldIgnoreCorruptFileException(thrown,
          skipUpgradeErrors = false), s"got $thrown")
    }
    fallsBack(new AssertionError("not fatal"), fromRead = false)

    // A vector only the reader allocates that cannot grow, the way `reserve` reports it, is the
    // reader's own extra work while decoding. Raised from an expression it is a wrapped OOM. The
    // reader matches the exact class `reserve` throws, which a real one pins.
    val vector = new OnHeapColumnVector(1, LongType)
    val reserved = try intercept[RuntimeException](vector.reserve(-1)) finally vector.close()
    assert(reserved.getClass == classOf[RuntimeException],
      s"`reserve` must still throw the class the reader matches; got ${reserved.getClass}")
    val growth = new RuntimeException("Cannot reserve", new OutOfMemoryError("reserve"))
    fallsBack(growth, fromRead = true)
    assert(intercept[OutOfMemoryError](rethrow(growth, fromRead = false)).getMessage == "reserve")
    // Only that exact shape. A plain exception with a fatal error deeper down is not one, and
    // neither is a subclass with an OutOfMemoryError cause.
    assert(intercept[OutOfMemoryError] {
      rethrow(new RuntimeException("wraps", under(1, oom)), fromRead = true)
    } eq oom)
    assert(intercept[OutOfMemoryError] {
      rethrow(new IllegalStateException("wraps", oom), fromRead = true)
    } eq oom)

    // A fatal error at the top goes out as it is even with a kill pending, as the executor checks
    // it first. One deeper in the chain goes out as the kill, which the executor reports. So does a
    // vector that cannot grow. An error the executor's kill case does not take goes out as it is.
    val context = TaskContext.empty()
    context.markInterrupted("killed by the test")
    TaskContext.withTaskContext(context) {
      assert(intercept[OutOfMemoryError](rethrow(oom, fromRead = false)) eq oom)
      // A `NonFatal` wrapper would be reported as killed, and the executor would run on.
      assert(intercept[UnknownError] {
        rethrow(new InternalError("expression"), fromRead = false)
      }.getCause.isInstanceOf[InternalError])
      val killed = intercept[SparkException](rethrow(under(1, oom), fromRead = false))
      assert(killed.getCause.isInstanceOf[IllegalStateException], s"got $killed")
      assert(intercept[SparkException](rethrow(growth, fromRead = true)).getCause eq growth)
      val codec = new InternalError("codec")
      assert(intercept[InternalError](rethrow(codec, fromRead = true)) eq codec,
        "a plain read raises the codec's error as it is, which the executor does not report as " +
          "killed unless ignoreCorruptFiles skips it")
      val initError = new ExceptionInInitializerError(new IllegalStateException("static init"))
      assert(intercept[ExceptionInInitializerError](rethrow(initError, fromRead = false)) eq
        initError, "a LinkageError is neither NonFatal nor fatal, and goes out as it is")
    }
  }

  test("all keys missing: a kill or a fatal error on the constant is not absorbed") {
    // A file with none of the key columns evaluates the filter once, on the value the scan returns
    // for them. That catch gives the filter up on the filter's own errors like the per-row one,
    // and has to let a kill and a fatal error out like it too.
    withSQLConf(SQLConf.ENABLE_DEFAULT_COLUMNS.key -> "true") {
      withTempDir { dir =>
        val path =
          writeSingleParquetFile(dir, spark.range(0, 10).selectExpr("id AS v"), 1024L)
        val schema = StructType(Seq(
          StructField("k", LongType).withExistenceDefaultValue("7").withCurrentDefaultValue("7"),
          StructField("v", LongType)))
        val bound = BoundReference(0, LongType, nullable = true)
        def read(key: Expression): Seq[Long] = readLongs(
          formatReader(schema, Nil, Seq(GreaterThanOrEqual(key, Literal(0L)))), path, ordinal = 1)

        assert(read(bound) == (0L until 10L), "the default passes the filter, so the file is read")
        val fatal = intercept[OutOfMemoryError] {
          read(OnKey(bound, at = 7L,
            error = new IllegalStateException(_, new OutOfMemoryError("w"))))
        }
        assert(fatal.getMessage == "w", s"the wrapped error itself must go out; got $fatal")
        // As for a row, an `InternalError` here is the filter's own, not corrupt data.
        val internal = intercept[UnknownError] {
          read(OnKey(bound, at = 7L, error = new InternalError(_)))
        }
        assert(internal.getCause.isInstanceOf[InternalError], s"got $internal")
        val killed = asTask(TaskContext.empty()) {
          intercept[SparkException] {
            read(OnKey(bound, at = 7L, killsTask = true, error = new SparkException(_)))
          }
        }
        assert(killed.getMessage.contains("task kill") &&
          !DataSourceUtils.shouldIgnoreCorruptFileException(killed,
              skipUpgradeErrors = false), s"got $killed")
      }
    }
  }

  test("a give-up WARN is reported once per split, and a give-up stays in its row group") {
    // The first and the last of three row groups give the filter up on an evaluation error, and the
    // reader reports that once. The middle one raises nothing, so the filter must still drop its
    // keys 151 to 200, which a reader that gave the filter up for the rest of the split would not.
    withTempDir { dir =>
      val rows = (1L to 300L).map(i => (i, s"v_$i"))
      val path = writeSingleParquetFile(dir, rows.toDF("k", "v"),
        rowGroupSize = ParquetWriter.DEFAULT_BLOCK_SIZE,
        options = Map(ParquetOutputFormat.BLOCK_ROW_COUNT_LIMIT -> "100"))
      assert(footerOf(path).getBlocks.asScala.map(_.getRowCount) == Seq(100L, 100L, 100L),
        "the fixture must be three row groups of 100 rows")
      val bound = BoundReference(0, LongType, nullable = true)
      def failingAt(key: Long): Expression = GreaterThanOrEqual(
        OnKey(bound, at = key, error = new IllegalStateException(_)), Literal(0L))
      val dropsMiddle = Or(LessThanOrEqual(bound, Literal(150L)), LessThan(Literal(200L), bound))
      val filter = createFilter(Seq(And(And(failingAt(5L), failingAt(250L)), dropsMiddle)),
        kvSchema())
      val ((result, reader), warnings) = withLogged(evaluationGivenUp)(readAll(path, filter))
      try {
        assert(result == rows.filter { case (k, _) => k <= 150L || k > 200L },
          s"the middle row group must be filtered and the other two come back whole; got " +
            s"${result.size} rows")
        assert(warnings == 1, s"the evaluation WARN must be reported once; got $warnings")
      } finally {
        reader.close()
      }
    }
  }

  test("a task kill is seen while the reader works through a row group") {
    // A plain read meets a kill in `FileScanRDD` after every batch. This reader decodes and
    // evaluates a whole row group before its first batch, and can pass row groups the filter
    // empties without emitting one, so it checks for a kill itself, per chunk and per row group.
    withTempDir { dir =>
      val rows = (0L until 100L).map(i => (i, i.toString))
      val path = writeParquetFile(dir, rows, rowGroupSize = 64 * 1024L)
      assert(footerOf(path).getBlocks.size == 1, "the fixture must be one row group")
      val bound = BoundReference(0, LongType, nullable = false)
      // Marks the task killed at row 5, inside phase 1's first chunk of 16 rows. With one row
      // group, only the check at the next chunk can see it before the read ends.
      val filter = createFilter(
        Seq(GreaterThanOrEqual(OnKey(bound, at = 5L, killsTask = true), Literal(50L))), kvSchema())
      val thrown = TaskContext.withTaskContext(TaskContext.empty()) {
        intercept[SparkException] {
          readAllWith(path, Seq("k", "v"), filter, (b, i) => b.column(0).getLong(i),
            capacity = 16)._2.close()
        }
      }
      assert(thrown.getCause.isInstanceOf[TaskKilledException],
        s"the kill must reach the task; got $thrown")
      assert(!DataSourceUtils.shouldIgnoreCorruptFileException(thrown, skipUpgradeErrors = false),
        s"and ignoreCorruptFiles must not be able to swallow it; got $thrown")
    }
  }

  // Returns the FileSourceScanExec `df` plans to, with the storage filters `build` makes attached.
  // `build` resolves a column by name against the scan's own output. Goes through Spark's normal
  // planning/execution machinery (not the test-only reader init), so it exercises
  // preparedStorageFilters' subquery materialization + bind,
  // ParquetFileFormat.buildReaderWithStorageFilters, and metric propagation.
  private def withStorageFilters(df: DataFrame)(
      build: (String => Attribute) => Seq[Expression]): FileSourceScanExec = {
    val scan = scanOf(df.queryExecution.executedPlan)
    def attr(name: String): Attribute =
      scan.output.find(_.name == name).getOrElse(fail(s"No $name in scan output"))
    scan.copy(storageFilters = build(attr))
  }

  // The scan of `df` with a `k >= threshold` storage filter attached.
  private def scanWithStorageFilter(df: DataFrame, threshold: Long): FileSourceScanExec =
    withStorageFilters(df)(attr => Seq(GreaterThanOrEqual(attr("k"), Literal(threshold))))

  // The same over `SELECT k, v` of the file at `path`.
  private def scanWithStorageFilter(path: String, threshold: Long): FileSourceScanExec =
    scanWithStorageFilter(spark.read.parquet(path).select("k", "v"), threshold)

  // Executes a SparkPlan that may produce columnar batches. When the plan supports columnar output
  // (typical for parquet scans with WSCG enabled), Spark's planner normally inserts a
  // ColumnarToRowExec; since these tests bypass the planner, we wrap manually.
  private def collectRows(plan: SparkPlan): Array[InternalRow] = {
    val rowPlan = if (plan.supportsColumnar) ColumnarToRowExec(plan) else plan
    rowPlan.executeCollect()
  }

  // `collectRows` over a `(k, v)` output.
  private def executePlanCollect(plan: SparkPlan): Array[(Long, String)] =
    collectRows(plan).map(r => (r.getLong(0), r.getString(1)))

  test("end-to-end via FileSourceScanExec: the filter is applied and the metrics populated") {
    withTempDir { dir =>
      val rows = (1L to 200L).map(i => (i, s"v_$i"))
      val path = writeParquetFile(dir, rows, rowGroupSize = 256L)

      withSQLConf(SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true") {
        val scan = scanWithStorageFilter(path, threshold = 195L)
        val collected = executePlanCollect(scan).toSeq.sorted
        val expected = rows.filter(_._1 >= 195L)
        assert(collected == expected, s"got $collected; expected $expected")

        val rgSkipped = scan.metrics(StorageFilterMetrics.ROW_GROUPS_SKIPPED)
        assert(rgSkipped.value >= 1,
          s"expected at least one row group skipped via storage filter; got ${rgSkipped.value}")
      }
    }
  }

  test("pushed data filter on a non-key column + storage filter on key: cross-propagation works") {
    // A pushed data filter on a non-key column and a storage filter on the key column have to
    // compose. The pushed filter drops pages, phase 1 reads the key over the pages it kept and
    // narrows them with the storage filter, and phase 2 reads the non-key column under the
    // intersection. Each filter alone keeps rows the other drops, so the scan returns exactly the
    // rows both keep.
    withTempDir { dir =>
      val rows = rows400
      val path = writePagedFile(dir)
      assert(footerOf(path).getBlocks.size == 1, "the fixture must be one row group")

      withSQLConf(SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true") {
        // Pages hold 100 rows, so this drops the first page and keeps the other three.
        val df = spark.read.parquet(path).select("k", "v").filter("v > 'v_0100'")
        // Keeps the first page, which the pushed filter drops, and drops the last 150 rows.
        val withSF =
          withStorageFilters(df)(attr => Seq(LessThanOrEqual(attr("k"), Literal(250L))))
        val pushedOnly = executePlanCollect(withSF.copy(storageFilters = Nil)).toSeq.sorted
        assert(pushedOnly == rows.drop(100),
          s"the pushed filter must drop the first page; got ${pushedOnly.size} rows")

        val collected = executePlanCollect(withSF).toSeq.sorted
        assert(collected == rows.slice(100, 250),
          s"expected keys 101..250, the rows both filters keep; got ${collected.size} rows")
        val excludedWithin =
          withSF.metrics(StorageFilterMetrics.ROWS_EXCLUDED_WITHIN_ROW_GROUP).value
        assert(excludedWithin == 150,
          s"the storage filter excludes 150 of the 300 rows the pushed filter kept; got " +
            excludedWithin)
      }
    }
  }

  // ----- FileSourceStrategy bloom-filter extraction -----

  // Counts BloomFilterMightContain expressions inside FilterExec nodes of a physical plan.
  // `collect` from AdaptiveSparkPlanHelper rather than SparkPlan's, which stops at an
  // `AdaptiveSparkPlanExec` and would report zero for every plan AQE wrapped.
  private def countBloomFiltersInPostScanFilters(plan: SparkPlan): Int = {
    collect(plan) {
      case f: FilterExec =>
        f.condition.collect { case _: BloomFilterMightContain => 1 }.sum
    }.sum
  }

  // The rows the scans with storage filters excluded, by both row metrics unless `metrics` names
  // others. Through `collect(plan)`,
  // which finds those scans in a plan AQE wrapped too.
  private def rowsExcludedByStorageFilters(
      plan: SparkPlan,
      metrics: Seq[String] = Seq(StorageFilterMetrics.ROWS_EXCLUDED_BY_ROW_GROUP,
        StorageFilterMetrics.ROWS_EXCLUDED_WITHIN_ROW_GROUP)): Long =
    collect(plan) {
      case s: FileSourceScanExec if s.storageFilters.nonEmpty => metrics.map(s.metrics(_).value).sum
    }.sum

  // Counts BloomFilterMightContain expressions inside FileSourceScanExec.storageFilters.
  private def countBloomFiltersInStorageFilters(plan: SparkPlan): Int = {
    collect(plan) {
      case s: FileSourceScanExec =>
        s.storageFilters.map(_.collect { case _: BloomFilterMightContain => 1 }.sum).sum
    }.sum
  }

  // Sets up two parquet tables and runs a join that triggers `InjectRuntimeFilter` for the
  // application-side scan. Returns the executed plan and the query result for inspection. Tables
  // are cleaned up automatically by the calling test (table names are passed through).
  private def runBloomFilterJoin(): (SparkPlan, Array[Row]) = {
    val query =
      """SELECT bf1.k, bf1.v
        |FROM bf1 JOIN bf2 ON bf1.k = bf2.k
        |WHERE bf2.v = 5
        |""".stripMargin
    val df = spark.sql(query)
    (df.queryExecution.executedPlan, df.collect())
  }

  // Creates two parquet tables for join tests, a large `bf1` and a small `bf2` with a selective
  // filter, and sets what it takes for the optimizer to build a bloom over them at all. The
  // application side must look big enough to be worth one, and the join must not become a
  // broadcast. Every test below needs both, so they are here rather than in each, and a test states
  // only what it varies.
  private def withBloomFilterTables(body: => Unit): Unit = {
    withTable("bf1", "bf2") {
      // bf1 is the large application side, 600 rows.
      spark.range(600).selectExpr("id AS k", "id AS v").write.format("parquet").saveAsTable("bf1")
      // bf2 is the small creation side, 30 rows, with a selective filter (v = 5 keeps 1 row).
      spark.range(30).selectExpr("id AS k", "id AS v").write.format("parquet").saveAsTable("bf2")
      withSQLConf(
          SQLConf.RUNTIME_BLOOM_FILTER_APPLICATION_SIDE_SCAN_SIZE_THRESHOLD.key -> "1000",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "200") {
        body
      }
    }
  }

  Seq(false, true).foreach { ignoreCorruptFiles =>
    test("FileSourceStrategy offers the bloom to the scan and keeps it post-scan too " +
        s"(ignoreCorruptFiles = $ignoreCorruptFiles)") {
      // The scan gets the conjunct to prune with, and the post-scan Filter keeps it, so the answer
      // never depends on what the reader managed to do with it. ignoreCorruptFiles does not turn
      // the feature off.
      withBloomFilterTables {
        withSQLConf(
            SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true",
            SQLConf.IGNORE_CORRUPT_FILES.key -> ignoreCorruptFiles.toString,
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
          val (plan, rows) = runBloomFilterJoin()
          val storageBlooms = countBloomFiltersInStorageFilters(plan)
          assert(storageBlooms == 1,
            s"expected the bloom on scan.storageFilters; got $storageBlooms.\nPlan:\n$plan")
          assert(countBloomFiltersInPostScanFilters(plan) >= 1,
            s"and the post-scan Filter keeps it.\nPlan:\n$plan")
          assert(rows.map(r => (r.getLong(0), r.getLong(1))).toSeq == Seq((5L, 5L)),
            s"and the query must still return the joined row; got ${rows.mkString(", ")}")
          // The three assertions above hold whether or not the reader honored the filter, since
          // the post-scan Filter answers the query either way. The metrics are what say it did.
          val excluded = rowsExcludedByStorageFilters(plan)
          assert(excluded > 0, s"the reader must have excluded rows; the metrics say $excluded")
        }
      }
    }
  }

  Seq(false, true).foreach { aqe =>
    test(s"a two-key join ships each bloom to the reader once (AQE $aqe)") {
      // `MergeSubplans` merges the two blooms' aggregates into one subquery returning both blooms.
      withTable("bf3", "bf4") {
        spark.range(600).selectExpr("id AS k", "id * 10 AS v", "id * 100 AS w")
          .write.format("parquet").saveAsTable("bf3")
        spark.range(30).selectExpr("id AS k", "id * 10 AS v", "id AS flag")
          .write.format("parquet").saveAsTable("bf4")
        withSQLConf(
            SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true",
            SQLConf.RUNTIME_BLOOM_FILTER_APPLICATION_SIDE_SCAN_SIZE_THRESHOLD.key -> "1000",
            SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
          val df = spark.sql(
            "SELECT bf3.k, bf3.v, bf3.w FROM bf3 JOIN bf4 ON bf3.k = bf4.k AND bf3.v = bf4.v " +
              "WHERE bf4.flag = 5")
          val rows = df.collect().map(r => (r.getLong(0), r.getLong(1), r.getLong(2))).toSeq
          assert(rows == Seq((5L, 50L, 500L)), s"got $rows")
          val plan = df.queryExecution.executedPlan
          val scan = collectFirst(plan) {
            case s: FileSourceScanExec if s.storageFilters.nonEmpty => s
          }.getOrElse(fail(s"no scan with storage filters:\n$plan"))
          assert(scan.storageFilters.size == 2 && scan.storageFilters.forall(_.exists {
            case GetStructField(_: ExecSubqueryExpression, _, _) => true
            case _ => false
          }), s"test setup: both blooms must come from one merged subquery:\n$plan")
          val bloomBytes = scan.storageFilters.map(_.collectFirst {
            case m: BloomFilterMightContain =>
              m.bloomFilterExpression.eval().asInstanceOf[Array[Byte]].length
          }.get).sum
          // The reader's function ships with the scan's RDD, and the blooms with it.
          val shipped = Utils.serialize(scan.inputRDD).length
          assert(shipped < bloomBytes * 3 / 2,
            s"each bloom must ship once; the RDD takes $shipped bytes for $bloomBytes bytes of " +
              "blooms")
          // The bound above holds without any bloom too. The metrics say the reader used them.
          val excluded = rowsExcludedByStorageFilters(plan)
          assert(excluded > 0, s"the reader must have excluded rows; the metrics say $excluded")
        }
      }
    }
  }

  test("FileSourceStrategy leaves the bloom behind when every projected column is a key column") {
    // Nothing is left for phase 2 to prune. The reader would read the same column for the same rows
    // as a plain scan, since it has to read a key column to evaluate the filter on it, and would
    // add only the cost of evaluating the predicate outside the generated code.
    withBloomFilterTables {
      withSQLConf(
          SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val df = spark.sql("SELECT bf1.k FROM bf1 JOIN bf2 ON bf1.k = bf2.k WHERE bf2.v = 5")
        val plan = df.queryExecution.executedPlan
        val storageBlooms = countBloomFiltersInStorageFilters(plan)
        val postScanBlooms = countBloomFiltersInPostScanFilters(plan)
        assert(storageBlooms == 0,
          s"expected no bloom on scan.storageFilters for an all-keys projection; got " +
            s"$storageBlooms.\nPlan:\n$plan")
        assert(postScanBlooms >= 1,
          s"expected the bloom to stay in a post-scan FilterExec; got $postScanBlooms.\n" +
            s"Plan:\n$plan")
        assert(df.collect().map(_.getLong(0)).toSeq == Seq(5L),
          "and the query must still return the joined key")
      }
    }
  }

  test("a LEFT OUTER JOIN applies a condition on the fact side's join key with its runtime bloom") {
    // The fact side of a LEFT OUTER JOIN filters on its join key in a derived table. The
    // optimizer does not infer that condition onto the side the bloom is built from, so the bloom
    // keeps keys 0 until 20 while the condition keeps only every fourth of them. With both in the
    // reader, it excludes more rows than the bloom alone can.
    withBloomFilterTables {
      val query =
        """SELECT bf2.k, f.v
          |FROM bf2 LEFT JOIN (SELECT * FROM bf1 WHERE k % 4 = 0) f ON f.k = bf2.k
          |WHERE bf2.v < 20
          |""".stripMargin
      def run(pushdown: Boolean): (SparkPlan, Seq[Row]) = withSQLConf(
          SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> pushdown.toString,
          SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_KEY_CONDITIONS_ENABLED.key -> pushdown.toString,
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val df = spark.sql(query)
        (df.queryExecution.executedPlan, df.collect().toSeq.sortBy(_.getLong(0)))
      }
      val (_, plain) = run(pushdown = false)
      val (plan, rows) = run(pushdown = true)
      assert(rows == plain && rows.size == 20, s"got $rows, a plain read got $plain")
      val offered = collect(plan) { case s: FileSourceScanExec => s.storageFilters }.flatten
      assert(offered.exists(_.isInstanceOf[BloomFilterMightContain]) &&
        offered.exists(_.exists(_.isInstanceOf[Remainder])) &&
        offered.exists(_.isInstanceOf[IsNotNull]),
        s"expected the bloom, k % 4 = 0 and isnotnull(k); got $offered.\nPlan:\n$plan")
      // Only the fact side's Filter reads the checked column. bf2's own Filter holds a bare
      // `isnotnull(v)`, which would satisfy this on its own.
      val bareNotNull = collect(plan) {
        case f: FilterExec
            if f.references.exists(_.name == FileFormat.STORAGE_FILTER_CHECKED_COLUMN_NAME) =>
          f.condition
      }.flatMap(splitConjunctivePredicates).exists(_.isInstanceOf[IsNotNull])
      assert(bareNotNull, s"the Filter must keep isnotnull(k) bare.\nPlan:\n$plan")
      val excluded = rowsExcludedByStorageFilters(plan)
      assert(excluded > 600 - 20,
        s"the bloom alone keeps at least keys 0 until 20 of 600; the reader excluded $excluded")
    }
  }

  test("a row group over the splice cap reads its key columns again: same rows, more bytes, " +
    "less avoided") {
    // Past the cap a row group gives splicing up. Phase 2 takes every projected column, key
    // columns included, so nothing is buffered. Three things have to hold. The rows must not
    // change, since a fallback that quietly dropped the predicate would return extra rows. The
    // fallback must actually have happened, which the second read of the key column shows as
    // strictly more bytes transferred. And that second read is a cost against the saving, so the
    // byte metric must report less avoided than while splicing.
    //
    // The batch size is not what makes the cap reachable, since the count is examined after
    // every surviving row. It is here because a row group that gave splicing up still has to emit
    // in batches, and 51 survivors over a capacity of 16 span several of them.
    withTempDir { dir =>
      val path = writePagedFile(dir)

      // Also returns the row groups the budget limited, see `budgetGiveUps`.
      def run(maxSplicedBytes: String, threshold: Long): (Int, Long, Long, Seq[Long]) = {
        val metrics = metricMap()
        val (rows, bytes) = readUnderCap(path, kvSchema(), Seq(keyAtLeast(threshold)),
          maxSplicedBytes, batchSize = 16, metrics)
        (rows, bytes, metrics(StorageFilterMetrics.BYTES_AVOIDED_BY_PAGE_FILTERING).value,
          budgetGiveUps(metrics))
      }

      val (splicedRows, splicedBytes, splicedAvoided, splicedGiveUps) = run("64MB", 350L)
      // `k >= 350` keeps one contiguous range of 40 bytes, and a long key buffers 9 bytes per
      // survivor, so a 100-byte cap is passed at the seventh.
      val ((plainRows, plainBytes, plainAvoided, plainGiveUps), logged) =
        withLogged(splicingGivenUpOnCap)(run("100b", 350L))
      assert(splicedGiveUps == Seq(0L, 0L, 0L, 0L), s"got $splicedGiveUps")
      assert(plainGiveUps == Seq(1L, 0L, 0L, 0L),
        s"the row group must count as giving splicing up on the cap; got $plainGiveUps")
      assert(logged == 1, s"and log it; got $logged")
      assert(splicedRows == 51, s"the filter keeps keys 350..400; got $splicedRows")
      assert(plainRows == splicedRows,
        s"rows differ past the cap: plain=$plainRows spliced=$splicedRows")
      assert(plainBytes > splicedBytes,
        s"past the cap the key column is read twice, so the read must be larger; " +
          s"plain=$plainBytes spliced=$splicedBytes")
      assert(splicedAvoided > 0, s"page filtering has to avoid something here; got $splicedAvoided")
      assert(plainAvoided < splicedAvoided,
        s"the second key read must count against the saving; plain=$plainAvoided " +
          s"spliced=$splicedAvoided")

      // The two halves of the budget are weighed together, and this is the case that says so.
      // Eight survivors buffer 72 bytes and fall in one range of 40, so neither half reaches the
      // 100-byte cap on its own while the sum passes it at the seventh. Weighing them separately
      // would keep splicing here, and report the larger saving for it.
      val (_, _, eightSpliced, _) = run("64MB", 393L)
      val (_, _, eightPlain, _) = run("100b", 393L)
      assert(eightSpliced > 0, s"and avoid something with eight survivors; got $eightSpliced")
      assert(eightPlain < eightSpliced,
        s"the sum of the two halves must cross the cap; plain=$eightPlain spliced=$eightSpliced")

      // The exact charge. Seven survivors in one range cost 7 * 9 + 40 = 103 bytes, which a cap of
      // 103 holds and one of 102 does not. A charge one byte off either way flips one of the two.
      assertSpliceCharge(103L, rows = 7) { cap =>
        val (rows, bytes, _, _) = run(cap, 394L)
        (rows, bytes)
      }
    }
  }

  test("row groups that splice and row groups over the cap, in both orders") {
    // The emitted batch is one object for the whole read, so its key slots have to follow the path
    // each row group took. This file makes all four cases occur in order, at 100 rows per row group
    // and a batch capacity of 16:
    //  - rows 1-100: 8 survivors, which buffer 72 bytes and fall in one range of 40, inside the
    //    150-byte cap, so the row group splices;
    //  - rows 101-200: 51 survivors, so the buffer passes the cap and phase 2 reads every projected
    //    column. The key slots must go back to the persistent vectors here, or the batch reads keys
    //    out of a vector the previous row group's last batch already released;
    //  - rows 201-300: 6 survivors, splicing again, which needs the accumulators that giving
    //    splicing up released to be allocated afresh;
    //  - rows 301-400: no survivor at all, so the row group is skipped whole.
    //
    // Hence the assertion on the values rather than on the row count alone, and the skipped row
    // group metric, which pins that the file really did split into several row groups. Each row
    // group's path is asserted too, as whether its batches hold the persistent key vector, which
    // also pins the charge: at twice the long key's 9 bytes the first row group would pass the cap.
    withTempDir { dir =>
      val rows = rows400
      val path = writeParquetFile(dir, rows, rowGroupSize = 256L)
      assert(footerOf(path).getBlocks.size == 4, "the fixture must be four row groups")
      val metrics = metricMap()
      val m = StorageFilterMetrics.fromMap(metrics)
      val k = BoundReference(0, LongType, nullable = true)
      def between(lo: Long, hi: Long): Expression =
        And(GreaterThanOrEqual(k, Literal(lo)), LessThanOrEqual(k, Literal(hi)))
      val filter = createFilter(
        Seq(Or(Or(LessThanOrEqual(k, Literal(8L)), between(150L, 200L)), between(250L, 255L))),
        kvSchema(),
        m,
        maxSplicedRowGroupBytes = 150L)
      val reader = new LateMaterializationParquetRecordReader(false, 16, filter)
      try {
        reader.initialize(path, Seq("k", "v").asJava)
        reader.initBatch(new StructType(), null)
        // The batch holds the persistent vectors until the first batch splices.
        val persistentKeys = reader.resultBatch().column(0)
        val result = mutable.ArrayBuffer[(Long, String)]()
        val splicedByRowGroup = mutable.LinkedHashMap[Long, Set[Boolean]]()
        while (reader.nextBatch()) {
          val batch = reader.resultBatch()
          val spliced = batch.column(0) ne persistentKeys
          (0 until batch.numRows()).foreach { i =>
            val key = batch.column(0).getLong(i)
            result += ((key, batch.column(1).getUTF8String(i).toString))
            val rowGroup = (key - 1) / 100
            splicedByRowGroup(rowGroup) = splicedByRowGroup.getOrElse(rowGroup, Set()) + spliced
          }
        }
        val expected = rows.filter { case (key, _) =>
          key <= 8L || (key >= 150L && key <= 200L) || (key >= 250L && key <= 255L)
        }
        assert(result == expected,
          s"expected each surviving key with its own value; got ${result.take(20)}")
        assert(splicedByRowGroup == Map(0L -> Set(true), 1L -> Set(false), 2L -> Set(true)),
          s"rows 1-100 and 201-300 must splice and rows 101-200 must not; got $splicedByRowGroup")
        assert(m.rowGroupsSkipped.value == 1,
          s"expected the row group with no survivor skipped; got ${m.rowGroupsSkipped.value}")
        assert(budgetGiveUps(metrics) == Seq(1L, 0L, 0L, 0L),
          s"and the one over the cap counted once; got ${budgetGiveUps(metrics)}")
      } finally {
        reader.close()
      }
    }
  }

  // The later-set tests' file: twenty string keys, `0001` to `0020` padded with `x` to 1000 bytes,
  // the last two to `lastTwoBytes`, in one row group, dictionary-encoded if `dictionary`. The
  // writer drops a dictionary whose values are all distinct, so that arm writes each key the
  // filter rejects three times. Returns the file with the rows `k >= "0015"` keeps.
  private def writeLaterSetFile(
      dir: File,
      lastTwoBytes: Int,
      dictionary: Boolean = false): (String, Seq[(String, String)]) = {
    val copies = if (dictionary) "IF(id < 15, 3, 1)" else "1"
    val df = spark.range(1, 21)
      .selectExpr("id", s"EXPLODE(SEQUENCE(1, $copies))")
      .selectExpr(
        "CONCAT(LPAD(CAST(id AS STRING), 4, '0'), " +
          s"REPEAT('x', IF(id >= 19, ${lastTwoBytes - 4}, 996))) AS k",
        "CAST(id AS STRING) AS v")
    val path = writeSingleParquetFile(dir, df, rowGroupSize = 64 * 1024L, dictionary = dictionary)
    assert(footerOf(path).getBlocks.size == 1, "the fixture must be one row group")
    assert(encodingsOf(path).exists(_.usesDictionary) == dictionary,
      s"the fixture's keys must be dictionary-encoded only if asked; got ${encodingsOf(path)}")
    val kept = (15 to 20).map { id =>
      (f"$id%04d" + "x" * ((if (id >= 19) lastTwoBytes else 1000) - 4), id.toString)
    }
    (path, kept)
  }

  private val laterSetSchema: StructType = kvSchema(keyType = StringType)

  test("a later accumulator set of a variable-length key is charged per value") {
    // Six survivors over a capacity of 4 fill one set of four 1000-byte keys and a second of two
    // 2000-byte ones. Every set grows as its values arrive, the way the first one does. Each value
    // is charged four times its bytes plus its row's fixed part of 17, and the one range adds 40.
    // So the row group is charged 4 * (4000 + 17) + 2 * (8000 + 17) + 40 = 32142 bytes. A cap of
    // 32142 keeps splicing and one of 32141 gives it up, which a missing or a double charge would
    // each get wrong. And the keys must come back right whichever path the row group took.
    //
    // The same holds for dictionary-encoded keys. Phase 1 decodes those lazily and writes no
    // lengths of its own, so the charge has to be measured on the copy.
    // `k >= "0015"` keeps the last six keys. Over a capacity of 4 that is one set of four, then
    // two.
    val filter = Seq(GreaterThanOrEqual(
      BoundReference(0, StringType, nullable = true), Literal.create("0015", StringType)))
    Seq(false, true).foreach { dictionary =>
      withTempDir { dir =>
        val (path, expected) = writeLaterSetFile(dir, lastTwoBytes = 2000, dictionary)
        assertSpliceCharge(32142L, rows = 6) { cap =>
          readUnderCap(path, laterSetSchema, filter, cap, batchSize = 4)
        }
        Seq(Long.MaxValue, 32142L, 32141L).foreach { cap =>
          val (rows, reader) = readAllWith(
            path, Seq("k", "v"), createFilter(filter, laterSetSchema, allMetrics(), cap),
            (b, i) =>
              (b.column(0).getUTF8String(i).toString, b.column(1).getUTF8String(i).toString),
            capacity = 4)
          reader.close()
          assert(rows == expected, s"every survivor must come back with its own key under cap " +
            s"$cap (dictionary = $dictionary); got ${rows.map(_._2)}")
        }
      }
    }
  }

  test("what a row group of scattered survivors is charged does not depend on the cap") {
    // Keys 9 to 12 fill the first set over a capacity of 4, and keys 14 and 17 come scattered, each
    // in a range of its own. Every set grows as values arrive and is charged per value, so the row
    // group's charge is one number: the first set's 16068, three ranges of 40 and the second
    // set's 8034, 24222 in all. A cap of it splices and one byte under it gives splicing up.
    // Larger caps splice too, which a few of them check, among them 32216 to 32221. Those gave
    // splicing up when a later set was sized from the one before it with no room for its ranges.
    // The second set is not sized at all, so its byte child grows to 2000 bytes for its two
    // 1000-byte values, where sizing it from the first set would have reserved 8000.
    withTempDir { dir =>
      val (path, _) = writeLaterSetFile(dir, lastTwoBytes = 1000)
      val prefix = Substring(BoundReference(0, StringType, nullable = true), Literal(1), Literal(4))
      val keys = Seq("0009", "0010", "0011", "0012", "0014", "0017").map(Literal(_))
      def readUnder(cap: String): (Int, Long) =
        readUnderCap(path, laterSetSchema, Seq(In(prefix, keys)), cap, batchSize = 4)
      assertSpliceCharge(24222L, rows = 6)(readUnder)
      val (_, uncapped) = readUnder("64MB")
      Seq(32215L, 32216L, 32221L, 32222L).foreach { cap =>
        val (rows, bytes) = readUnder(s"${cap}b")
        assert(rows == 6 && bytes == uncapped,
          s"a cap of $cap must keep the six rows and splicing; got $rows rows")
      }
      val (children, reader) = readAllWith(path, Seq("k", "v"),
        createFilter(Seq(In(prefix, keys)), laterSetSchema),
        (b, _) => ParquetTestAccess.byteChildCapacity(
          b.column(0).asInstanceOf[WritableColumnVector]),
        capacity = 4)
      reader.close()
      assert(children.drop(4).distinct == Seq(2000),
        s"the second set's byte child must grow as values arrive; got $children")
    }
  }

  test("two key columns are both charged") {
    // Seven survivors in one range cost 7 * (9 + 9) + 40 = 166 bytes with two long keys. A cap of
    // 166 keeps splicing and one of 165 gives it up, so charging one key alone would show. Two
    // 4-byte string keys each cost their fixed part of 17 and four times their 4 bytes per row,
    // so 7 * (33 + 33) + 40 = 502. That also shows a value charge only one of them adds.
    Seq(
      ("id", LongType, Literal(394L), Literal(0L), 166L),
      ("LPAD(CAST(id AS STRING), 4, '0')", StringType, Literal("0394"), Literal(""), 502L)
    ).foreach { case (keyExpr, keyType, from, anything, charge) =>
      withTempDir { dir =>
        val df = spark.range(1, 401)
          .selectExpr(s"$keyExpr AS k", s"$keyExpr AS k2", "CAST(id AS STRING) AS v")
        val path =
          writeSingleParquetFile(dir, df, rowGroupSize = 64 * 1024L, pageSize = Some(512L))
        val schema = StructType(Seq(StructField("k", keyType), StructField("k2", keyType),
          StructField("v", StringType)))
        val storageFilters = Seq(And(
          GreaterThanOrEqual(BoundReference(0, keyType, nullable = true), from),
          GreaterThanOrEqual(BoundReference(1, keyType, nullable = true), anything)))
        assertSpliceCharge(charge, rows = 7) { cap =>
          readUnderCap(path, schema, storageFilters, cap, batchSize = 16)
        }
      }
    }
  }

  // Writes a parquet file the low-level way, with an offset index for the chunks `hasOffsetIndex`
  // names by block and column. The `ParquetFileWriter.writeDataPage` overloads that take no row
  // count use parquet's no-op offset index builder, which is how a writer other than parquet-mr's
  // own produces a chunk that cannot be read in part. Every column is a required int64, so one page
  // writer serves all.
  private def writeParquetFileByHand(
      dir: File,
      blocks: Seq[Seq[(Long, Long)]],
      hasOffsetIndex: (Int, Int) => Boolean): String = {
    val schema = MessageTypeParser.parseMessageType(
      "message spark_schema { required int64 k; required int64 v; }")
    val file = new File(dir, s"no-offset-index-${System.nanoTime()}.parquet")
    val hadoopPath = new Path(file.getAbsolutePath)
    val writer = new ParquetFileWriter(
      HadoopOutputFile.fromPath(hadoopPath, spark.sessionState.newHadoopConf()),
      schema, ParquetFileWriter.Mode.CREATE, 128L * 1024 * 1024, 8,
      ParquetProperties.DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH,
      ParquetProperties.DEFAULT_STATISTICS_TRUNCATE_LENGTH,
      ParquetProperties.DEFAULT_PAGE_WRITE_CHECKSUM_ENABLED)
    writer.start()
    blocks.zipWithIndex.foreach { case (block, blockIdx) =>
      writer.startBlock(block.size)
      schema.getColumns.asScala.zipWithIndex.foreach { case (cd, colIdx) =>
        val pageStore = new MemPageStore(block.size)
        // The store writes every column of its schema, so it gets this column alone. A nested
        // column would come out at the top level with a different path.
        assert(cd.getPath.length == 1, s"$cd is not a top-level column")
        val columnSchema = new MessageType(schema.getName, schema.getType(cd.getPath: _*))
        val writeStore = new ColumnWriteStoreV1(columnSchema, pageStore,
          // The row-count check is what decides when a page is flushed, so without lowering it a
          // block of a few hundred rows comes out as one page and no column index can narrow it.
          ParquetProperties.builder().withPageSize(256).withMinRowCountForPageSizeCheck(1)
            .withDictionaryEncoding(false).build())
        val columnWriter = writeStore.getColumnWriter(cd)
        block.foreach { row =>
          columnWriter.write(if (colIdx == 0) row._1 else row._2, 0, 0)
          writeStore.endRecord()
        }
        writeStore.flush()
        writer.startColumn(cd, block.size, CompressionCodecName.UNCOMPRESSED)
        val pageReader = pageStore.getPageReader(cd)
        var written = 0L
        while (written < block.size) {
          val page = pageReader.readPage().asInstanceOf[DataPageV1]
          if (hasOffsetIndex(blockIdx, colIdx)) {
            writer.writeDataPage(page.getValueCount, page.getUncompressedSize, page.getBytes,
              page.getStatistics, page.getValueCount.toLong, page.getRlEncoding,
              page.getDlEncoding, page.getValueEncoding)
          } else {
            writer.writeDataPage(page.getValueCount, page.getUncompressedSize, page.getBytes,
              page.getStatistics, page.getRlEncoding, page.getDlEncoding, page.getValueEncoding)
          }
          written += page.getValueCount
        }
        writer.endColumn()
      }
      writer.endBlock()
    }
    writer.end(new java.util.HashMap[String, String]())
    file.getAbsolutePath
  }

  test("a file written with no offset index is read with the filter given up") {
    // Reading part of a row group needs an offset index, so a file without one cannot be filtered
    // at page level. What it can still do is skip a row group the filter empties, which needs no
    // index at all, and that is the split this test pins. The footer check sees the missing index
    // for every row group before anything is read, so no read fails here. The middle row group is
    // emptied by the filter and skipped whole, and the other two keep rows and are read whole.
    // Spark's own writer always writes the page index, hence the hand-built file. The retry after a
    // failing read is covered by the test on a file whose index parquet cannot parse.
    withTempDir { dir =>
      val blocks = Seq(
        (1L to 100L).map(i => (i, i * 10)),
        (101L to 200L).map(i => (i, i * 10)),
        (201L to 300L).map(i => (i, i * 10)))
      val path = writeParquetFileByHand(dir, blocks, hasOffsetIndex = (_, _) => false)
      // The fixture's whole point, asserted rather than assumed.
      assert(footerChunks(path).forall(_.getOffsetIndexReference == null),
        "no chunk of the hand-built file may have an offset index")
      val m = allMetrics()
      val requested = kvSchema(valueType = LongType)
      // Keeps part of the first row group, none of the second, part of the third.
      val k = BoundReference(0, LongType, nullable = false)
      val filter = createFilter(
        Seq(Or(
          And(GreaterThanOrEqual(k, Literal(50L)), LessThanOrEqual(k, Literal(60L))),
          And(GreaterThanOrEqual(k, Literal(250L)), LessThanOrEqual(k, Literal(260L))))),
        requested,
        m)
      val ((result, reader), warnings) = withLogged(partialReadWarning) {
        readAllWith(path, Seq("k", "v"), filter,
          (b, i) => (b.column(0).getLong(i), b.column(1).getLong(i)))
      }
      try {
        assert(result == blocks(0) ++ blocks(2),
          s"the emptied row group is skipped and the other two read whole; got ${result.size} rows")
        // The footer says which columns have an offset index, so the reader knows before phase 1
        // buffers anything, and the phase-2 read never asks parquet for a narrowed one. Without
        // that, the first partially surviving row group copies its survivors and the exception path
        // throws them away, which is what this WARN reports.
        assert(warnings == 0,
          s"the footer check must get there before the exception path; got $warnings")
        assert(m.rowGroupsSkipped.value == 1 && m.rowsExcludedByRowGroup.value == 100,
          s"one row group skipped whole, with its rows counted; got " +
            s"${m.rowGroupsSkipped.value} and ${m.rowsExcludedByRowGroup.value}")
        assert(m.rowsExcludedWithinRowGroup.value == 0,
          s"and nothing excluded inside a row group, which needs the index; got " +
            s"${m.rowsExcludedWithinRowGroup.value}")
      } finally {
        reader.close()
      }
    }
  }

  test("a key column with no offset index is declined by the footer check, not by the read") {
    // Reading part of a row group goes through the block's column index store, and parquet builds
    // that store over every column of the requested schema, emptying it altogether if one of them
    // has no offset index. So a row group whose key column has none cannot be narrowed either, and
    // the footer check has to ask about the whole projection. Asking only about the columns phase 2
    // reads would let such a row group buffer its survivors and then have phase 2 throw, which
    // wastes the buffer and reads the row group again whole. The rows would not show that, since
    // the row group comes back whole either way. The WARN the exception path logs is what does.
    //
    // In the file, the first row group's key column has no offset index while its value column
    // does, and the other two have one for both. The pushed data filter matches one value per row
    // group, so parquet's statistics filter keeps all three while its column index narrows the two
    // it can to the page that value is in.
    withTempDir { dir =>
      val blocks = (0 until 3).map(b => ((b * 100 + 1L) to (b * 100 + 100L)).map(i => (i, i)))
      val path = writeParquetFileByHand(dir, blocks,
        (blockIdx, colIdx) => blockIdx > 0 || colIdx == 1)
      // The fixture's whole point, asserted rather than assumed.
      val indexed = footerChunks(path)
        .map(c => (c.getPath.toDotString, c.getOffsetIndexReference != null))
      assert(indexed == Seq(("k", false), ("v", true), ("k", true), ("v", true),
          ("k", true), ("v", true)),
        s"the first row group's key column must be the only chunk without one; got $indexed")
      val schema = kvSchema(valueType = LongType, nullable = false)
      val pushed = Seq(sources.In("v", Array[Any](1L, 101L, 201L)))
      // Keeps part of each row group, so a row group that can be narrowed is narrowed.
      val storageFilters = Seq(keyAtLeast(50L))
      val (values, warnings) = withLogged(partialReadWarning) {
        readLongs(formatReader(schema, pushed, storageFilters), path, ordinal = 1)
      }
      // The footer check gets there before the phase-2 read does, which is what keeps the rest of
      // the file's page filtering. This WARN is what the exception path would have reported.
      assert(warnings == 0, "the footer check must decline the row group rather than the read " +
        s"discovering it; got $warnings")
      // The row group that cannot be narrowed comes back whole, since its filter is given up and
      // the empty store widens its ranges to the block.
      assert((1L to 100L).forall(values.contains),
        s"the first row group must come back whole; got ${values.count(_ <= 100L)} of its rows")
      // The other two keep their page pruning. Read whole they would contribute 200 rows rather
      // than one page each.
      assert(values.size < 300,
        s"the row groups that can be narrowed must still be; got all ${values.size} rows")
      // And every row the pushed filter actually matches survives the narrowing.
      assert(Seq(1L, 101L, 201L).forall(values.contains),
        s"the matching rows must be in the output; got ${values.size} rows")
    }
  }

  // Overwrites the bytes of one chunk's offset index while leaving the footer's reference to it.
  // Parquet then reads the reference, fails to parse what it points at, and reports the whole block
  // as having no column index, which is the one file shape that reaches phase 2's retry.
  private def breakOffsetIndex(filePath: String, blockIdx: Int, columnIdx: Int): Unit = {
    val chunk = footerOf(filePath).getBlocks.get(blockIdx).getColumns.get(columnIdx)
    val ref = chunk.getOffsetIndexReference
    assert(ref != null, s"block $blockIdx column $columnIdx has no offset index to damage")
    overwriteBytes(filePath, ref.getOffset, ref.getLength)
  }

  // Overwrites the back half of one data page of `column` in the first row group, which leaves the
  // page header, and so everything parquet reads eagerly, intact and the page body undecodable.
  private def corruptDataPage(filePath: String, column: String, pageIdx: Int): Unit = {
    val (offset, size) = Utils.tryWithResource(ParquetFileReader.open(
        HadoopInputFile.fromPath(new Path(filePath), spark.sessionState.newHadoopConf()))) {
      reader =>
        val chunk = reader.getRowGroups.get(0).getColumns.asScala
          .find(_.getPath.toDotString == column).getOrElse(fail(s"no $column chunk"))
        val index = reader.readOffsetIndex(chunk)
        (index.getOffset(pageIdx), index.getCompressedPageSize(pageIdx))
    }
    overwriteBytes(filePath, offset + size / 2, size - size / 2)
  }

  // Rewrites the dictionary page header of `column` in the first row group to hold only `entries`
  // values, so the ids past them point at nothing. The page itself is untouched, and a column that
  // decodes lazily meets the damage only when one of those values is read.
  private def shrinkDictionary(filePath: String, column: String, entries: Int): Unit = {
    val chunk = footerOf(filePath).getBlocks.get(0).getColumns.asScala
      .find(_.getPath.toDotString == column).getOrElse(fail(s"no $column chunk"))
    assert(chunk.hasDictionaryPage, s"$column has no dictionary page to damage")
    val bytes = new Array[Byte](256)
    val raf = new RandomAccessFile(filePath, "r")
    try {
      raf.seek(chunk.getDictionaryPageOffset)
      raf.readFully(bytes)
    } finally {
      raf.close()
    }
    val in = new ByteArrayInputStream(bytes)
    val header = Util.readPageHeader(in)
    val headerLength = bytes.length - in.available()
    assert(header.getDictionary_page_header.getNum_values > entries,
      s"$column's dictionary must hold more than $entries values")
    header.getDictionary_page_header.setNum_values(entries)
    val rewritten = new ByteArrayOutputStream()
    Util.writePageHeader(header, rewritten)
    assert(rewritten.size() == headerLength, "the rewritten header must keep its length")
    writeBytes(filePath, chunk.getDictionaryPageOffset, rewritten.toByteArray)
  }

  // Overwrites `length` bytes at `offset` with 0xFF.
  private def overwriteBytes(filePath: String, offset: Long, length: Int): Unit =
    writeBytes(filePath, offset, Array.fill(length)(0xFF.toByte))

  // Writes `bytes` over the file at `offset`.
  private def writeBytes(filePath: String, offset: Long, bytes: Array[Byte]): Unit = {
    val file = new File(filePath)
    val raf = new RandomAccessFile(file, "rw")
    try {
      raf.seek(offset)
      raf.write(bytes)
    } finally {
      raf.close()
    }
    // Hadoop's local filesystem checks a side-car checksum that the write above invalidates, and a
    // mismatch there would fail the read for the wrong reason.
    val crc = new File(file.getParentFile, s".${file.getName}.crc")
    if (crc.exists()) assert(crc.delete(), s"could not remove $crc")
  }

  test("a corrupt key page gives the row group up and fails where a plain read fails") {
    // Parquet reads a chunk's bytes up front but decodes a page only when it is read, so a corrupt
    // key page shows in phase 1. When its decoding raises an exception, as it does here, giving the
    // row group up hands it to phase 2 whole, which reads the same pages in the same batches as a
    // plain read, so the page fails at the same batch, after the same rows. That is what makes
    // `ignoreCorruptFiles` keep exactly what it keeps of a plain read, and it is asserted here on
    // the readers themselves, as the rows each hands back before it throws. The filter is
    // selective, so a reader that kept applying it would return fewer. A codec that reports
    // corruption as an `InternalError`, as hadoop-lzo does, takes the same path.
    withTempDir { dir =>
      val rows = (0L until 1000L).map(i => (i, s"v_$i"))
      // One row group of 100-row pages, so the fifth key page covers rows 400 to 499.
      val path = writeSingleParquetFile(dir, rows.toDF("k", "v"), rowGroupSize = 64L * 1024 * 1024,
        options = Map(ParquetOutputFormat.PAGE_ROW_COUNT_LIMIT -> "100"))
      corruptDataPage(path, column = "k", pageIdx = 4)

      // The rows a reader hands back before it throws, what it throws, and, for the filtering
      // reader, whether its scratch vectors were replaced on the way and the old ones freed. Both
      // read off heap, where an old scratch vector left open would leak native memory.
      def readUntilFailure(storageFilter: ParquetStorageFilter): (Seq[Long], Throwable, Boolean) = {
        val reader = if (storageFilter == null) {
          new VectorizedParquetRecordReader(true, 16)
        } else {
          new LateMaterializationParquetRecordReader(true, 16, storageFilter)
        }
        def scratch: Seq[WritableColumnVector] = reader match {
          case filtering: LateMaterializationParquetRecordReader =>
            ParquetTestAccess.keyScratchVectors(filtering)
          case _ => Nil
        }
        val read = mutable.ArrayBuffer[Long]()
        try {
          reader.initialize(path, Seq("k", "v").asJava)
          reader.initBatch(new StructType(), null)
          val scratchBefore = scratch
          val error = try {
            while (reader.nextBatch()) {
              val batch = reader.resultBatch()
              (0 until batch.numRows()).foreach(i => read += batch.column(0).getLong(i))
            }
            null
          } catch {
            case NonFatal(e) => e
          }
          val replacedAndFreed = scratch.zip(scratchBefore).exists { case (now, before) =>
            (now ne before) && address(before) == 0
          }
          (read.toSeq, error, replacedAndFreed)
        } finally {
          reader.close()
        }
      }

      val (plainRows, plainError, _) = readUntilFailure(null)
      assert(plainError != null, "the damaged page must fail a plain read, or this proves nothing")
      assert(plainRows == (0L until 400L), s"a plain read returns the rows before that page's " +
        s"batch; got ${plainRows.size}")
      val (filteredRows, filteredError, scratchReplaced) =
        readUntilFailure(keyAtLeastFilter(500L))
      assert(filteredError != null && filteredError.getClass == plainError.getClass,
        s"the filtering read must fail the same way; got $filteredError, not $plainError")
      assert(filteredRows == plainRows,
        s"and after the same rows; got ${filteredRows.size}, not ${plainRows.size}")
      // A failed decode can leave the scratch vectors grown. Phase 2 reads the same pages into
      // vectors of its own, so the reader replaces them with capacity-sized ones rather than keep
      // the grown ones for the rest of the split.
      assert(scratchReplaced,
        "the decoding fallback must replace the scratch vectors and free the old ones")

      // A kill that shows only at the decoding catch, after the per-chunk check has passed, is
      // seen there. Without that catch's own check the row group would fall back and phase 2
      // would fail on the page instead.
      val killedAtTheCatch = spy(TaskContext.empty())
      doAnswer((_: InvocationOnMock) => Boolean.box(Thread.currentThread().getStackTrace
        .exists(_.getMethodName.startsWith("rethrowIfMustPropagate"))))
        .when(killedAtTheCatch).isInterrupted()
      val (_, killed, _) = TaskContext.withTaskContext(killedAtTheCatch) {
        readUntilFailure(keyAtLeastFilter(500L))
      }
      assert(killed.isInstanceOf[SparkException] && killed.getMessage.contains("task kill") &&
        killed.getCause != null && killed.getCause.getClass == plainError.getClass,
        s"the kill must go out from the decoding catch, around the decoding error; got $killed")
      assert(!DataSourceUtils.shouldIgnoreCorruptFileException(killed,
          skipUpgradeErrors = false), s"got $killed")
    }
  }

  test("a key vector that cannot grow, or a codec's InternalError, gives the row group up") {
    // Both are fatal-looking errors that decoding the key pages can raise, and the reader falls
    // back on both. A scratch vector that cannot grow is phase 1's own, and phase 2 then reads
    // what a plain read reads. An `InternalError` from decoding is how a codec like hadoop-lzo
    // reports a corrupt page, which the plain read of the same pages meets again. Raised from the
    // filter instead, the first goes out as its OutOfMemoryError and the second in an
    // `UnknownError`. Off heap, the scratch vectors the failed decode used must be freed, and the
    // second row group's phase 1 runs over the ones that replace them.
    withTempDir { dir =>
      val path = twoRowGroupsOf20(dir)
      val rows = (0L until 40L).map(i => (i, i.toString))
      Seq(
        new RuntimeException("Cannot reserve", new OutOfMemoryError("reserve")),
        new InternalError("codec")).foreach { error =>
        var failedScratch: Seq[WritableColumnVector] = Nil
        // Only the first row group's key reader fails.
        val failing: KeyReaderHook.OnKeyReader = (reader, keyReader) => {
          val scratch = ParquetTestAccess.keyScratchVectors(
            reader.asInstanceOf[LateMaterializationParquetRecordReader])
          if (failedScratch.nonEmpty) {
            // Checked before phase 1 writes into them, since a freed one would crash the JVM.
            assert(scratch.forall(v => !failedScratch.exists(_ eq v) && address(v) != 0),
              "the second row group must decode into new scratch vectors")
            keyReader
          } else {
            failedScratch = scratch
            val failingReader = spy(keyReader)
            doThrow(error).when(failingReader).readBatch(anyInt(), any(), any(), any())
            failingReader
          }
        }
        val ((result, reader), warnings) = try {
          withLogged(decodingGivenUp) {
            readAll(path, keyAtLeastFilter(30L), useOffHeap = true, onKeyReader = failing)
          }
        } catch {
          // ScalaTest would abort the whole suite on these rather than fail this test.
          case e: VirtualMachineError => fail(s"the reader must fall back on $error; got $e", e)
        }
        try {
          assert(result == rows.take(20) ++ rows.drop(30),
            s"the first row group must come back whole and the second filtered on $error; got " +
              s"${result.map(_._1)}")
          assert(warnings == 1, s"the decoding fallback must report $error; got $warnings")
          assert(failedScratch.forall(v => address(v) == 0),
            s"the scratch vectors of the failed decode must be freed on $error")
        } finally {
          reader.close()
        }
      }
    }
  }

  test("a key value the filter does not read and cannot be decoded gives splicing up") {
    // The filter need not read every key on every row, as `coalesce(a, b)` reads `b` only where
    // `a` is null. The copy into the survivor buffer reads every key, so it can meet a value no
    // plain read decodes. A dictionary-encoded column decodes a value only when it is read, so a
    // dictionary that holds fewer values than its ids point at is such a value. Copying it gives
    // splicing up for the row group, and phase 2 reads the key columns the way a plain read does.
    // So the read answers where a plain one does, and the filter still applies.
    withTempDir { dir =>
      // Two copies of each `b`, so parquet keeps its dictionary. Cut to 64 values, it leaves `b`
      // undecodable from row 128 on. `a` is null only before that, so the filter never reads a
      // damaged `b`.
      val rows = (0 until 200).map { i =>
        (if (i < 100 && i % 5 == 0) null else s"a_$i", s"b_${i / 2}", i)
      }
      val path = writeSingleParquetFile(dir, rows.toDF("a", "b", "v"),
        rowGroupSize = ParquetWriter.DEFAULT_BLOCK_SIZE, dictionary = true)
      assert(encodingsOf(path, "b").exists(_.usesDictionary),
        s"the fixture's whole point; got ${encodingsOf(path, "b")}")
      shrinkDictionary(path, column = "b", entries = 64)
      val columns = Seq("a", "b", "v")
      intercept[ArrayIndexOutOfBoundsException] {
        readAllWith(path, columns, null, (b, i) => b.column(1).getUTF8String(i).toString)._2
          .close()
      }

      val schema = StructType(Seq(
        StructField("a", StringType), StructField("b", StringType), StructField("v", IntegerType)))
      val coalesced = Coalesce(Seq(BoundReference(0, StringType, nullable = true),
        BoundReference(1, StringType, nullable = true)))
      val filter = createFilter(
        Seq(GreaterThanOrEqual(coalesced, Literal.create("a_15", StringType))), schema)
      val ((result, reader), givenUp) = withLogged(splicingGivenUpOnError) {
        readAllWith(path, columns, filter, (b, i) => b.column(2).getInt(i), capacity = 16)
      }
      try {
        // Keeps rows 150-199 among others, whose `b` is damaged.
        val expected = rows.filter { case (a, b, _) => Option(a).getOrElse(b) >= "a_15" }.map(_._3)
        assert(expected.contains(150), "the filter must keep a row whose `b` is damaged")
        assert(result == expected, s"got ${result.size} rows, expected ${expected.size}")
        assert(givenUp == 1,
          "the copy must have failed and given splicing up once, or this proves nothing; " +
            s"logged $givenUp")
      } finally {
        reader.close()
      }
    }
  }

  test("a row group whose offset index parquet cannot parse leaves the rest of the file its " +
    "page pruning") {
    // The retry reads the damaged row group whole over the pushed data filter's ranges, and only
    // that one, since parquet keeps a column index store per block. What it must not give up is
    // the pushed data filter's own page pruning, which a plain read of the same query keeps, nor
    // the other row groups' narrowing. Dropping either would read more than it needs to.
    //
    // One file shape reaches the retry, a footer that references an offset index parquet cannot
    // then parse, so the fixture is hand-built and then damaged.
    withTempDir { dir =>
      val blocks = (0 until 3).map(b => ((b * 100 + 1L) to (b * 100 + 100L)).map(i => (i, i)))
      val path = writeParquetFileByHand(dir, blocks, (_, _) => true)
      breakOffsetIndex(path, blockIdx = 1, columnIdx = 0)
      // The fixture's whole point. The footer still offers the index the read cannot use, which is
      // what gets past the footer check and into the retry.
      assert(footerOf(path).getBlocks.get(1).getColumns.get(0).getOffsetIndexReference != null,
        "the damaged index must still be referenced, or the footer check declines the row group")
      val schema = kvSchema(valueType = LongType, nullable = false)
      // One value per row group, so parquet's statistics keep every one of them and its column
      // index narrows each to the page holding that value. All three are even, so all three also
      // survive the storage filter below.
      val pushed = Seq(sources.In("v", Array[Any](2L, 102L, 202L)))
      val evenKeys = Seq(EqualTo(
        Remainder(BoundReference(0, LongType, nullable = false), Literal(2L)), Literal(0L)))
      def read(storageFilters: Seq[Expression]): Seq[Long] =
        readLongs(formatReader(schema, pushed, storageFilters), path, ordinal = 0)
      val (filtered, warnings) = withLogged(partialReadWarning)(read(evenKeys))
      assert(warnings == 1,
        "the read must have discovered the damaged index, or this test proves nothing; got " +
          warnings)
      // A plain read of the same query is the bar. The filtering one returns exactly its rows of
      // the damaged row group, which comes back whole, and its even ones of the other two, which
      // keep the storage filter's narrowing. Each once and in file order.
      val plain = read(Nil)
      assert(filtered == plain.filter(k => (k >= 101L && k <= 200L) || k % 2 == 0),
        s"the filtering read must return the plain read's rows, narrowed outside the damaged " +
          s"row group; got $filtered against $plain")
      // The last row group's index is intact, so its pages are still pruned after the retry.
      assert(filtered.count(_ > 200L) < 100,
        s"the last row group must keep its pruning; got ${filtered.count(_ > 200L)} of its 100")
      // The damaged row group comes back whole, which is the cost that is inherent to it.
      assert((101L to 200L).forall(filtered.contains),
        s"the damaged row group must come back whole; got " +
          s"${filtered.count(k => k > 100L && k <= 200L)} of its 100")

      // The WARN is reported once per split, however many row groups it costs.
      val twiceDamaged = writeParquetFileByHand(dir, blocks, (_, _) => true)
      breakOffsetIndex(twiceDamaged, blockIdx = 0, columnIdx = 0)
      breakOffsetIndex(twiceDamaged, blockIdx = 1, columnIdx = 0)
      val (_, twiceWarned) = withLogged(partialReadWarning) {
        readLongs(formatReader(schema, pushed, evenKeys), twiceDamaged, ordinal = 0)
      }
      assert(twiceWarned == 1, s"two damaged row groups must be reported once; got $twiceWarned")
    }
  }

  test("a kill that lands before an unreadable offset index is reported as a kill") {
    // Parquet turns any IOException reading an offset index into `MissingOffsetIndexException`,
    // a kill's interrupt included, so the catch asks for a kill before it takes a missing index.
    // Here the kill lands while the last row group's one chunk is evaluated, after the chunk's own
    // check, and with no row group after it. So only that catch can see it.
    withTempDir { dir =>
      val blocks = (0 until 3).map(b => ((b * 100 + 1L) to (b * 100 + 100L)).map(i => (i, i)))
      val path = writeParquetFileByHand(dir, blocks, (_, _) => true)
      breakOffsetIndex(path, blockIdx = 2, columnIdx = 0)
      val schema = kvSchema(valueType = LongType, nullable = false)
      val pushed = Seq(sources.In("v", Array[Any](2L, 102L, 202L)))
      val killsAt202 = EqualTo(Remainder(
        OnKey(BoundReference(0, LongType, nullable = false), at = 202L, killsTask = true),
        Literal(2L)), Literal(0L))
      val (thrown, warnings) = withLogged(partialReadWarning) {
        asTask(TaskContext.empty()) {
          intercept[SparkException] {
            readLongs(formatReader(schema, pushed, Seq(killsAt202)), path, ordinal = 0)
          }
        }
      }
      assert(thrown.getCause.isInstanceOf[TaskKilledException], s"got $thrown")
      assert(warnings == 0,
        s"the kill must not be logged as an unreadable offset index; got $warnings")
    }
  }

  test("a v2 file's DELTA_BYTE_ARRAY decimal column is read over scattered survivors") {
    // Phase 2 skips rows inside a page whenever survivors scatter, where a plain read skips only
    // when a pushed filter cuts a page. The parquet v2 writer stores a FIXED_LEN_BYTE_ARRAY
    // decimal without a dictionary as DELTA_BYTE_ARRAY, whose reader could not skip until
    // SPARK-59828, so this read failed where a plain read of the same file did not.
    withTempDir { dir =>
      val path = writeSingleParquetFile(dir,
        spark.range(0, 1000).selectExpr("id AS k", "CAST(id * 1.25 AS DECIMAL(30, 2)) AS d"),
        rowGroupSize = ParquetWriter.DEFAULT_BLOCK_SIZE,
        options = Map(ParquetOutputFormat.WRITER_VERSION -> "PARQUET_2_0"))
      assert(encodingsOf(path, "d").contains(Encoding.DELTA_BYTE_ARRAY),
        s"the fixture's whole point; got ${encodingsOf(path, "d")}")
      val everyThirdRow = EqualTo(
        Remainder(BoundReference(0, LongType, nullable = true), Literal(3L)), Literal(0L))
      val schema = kvSchema(valueType = DecimalType(30, 2))
      val (result, reader) = readAllWith(path, Seq("k", "d"),
        createFilter(Seq(everyThirdRow), schema),
        (b, i) => (b.column(0).getLong(i), b.column(1).getDecimal(i, 30, 2).toJavaBigDecimal))
      try {
        val expected = (0L until 1000L by 3L)
          .map(k => (k, new java.math.BigDecimal(k).multiply(new java.math.BigDecimal("1.25"))
            .setScale(2)))
        assert(result == expected, s"got ${result.take(5)} (${result.size} rows)")
      } finally {
        reader.close()
      }
    }
  }

  test("scattered survivors: phase 2 lines its values up with the spliced keys, or gives up") {
    // An alternating filter makes one range per surviving row, which is the shape that exercises
    // phase 2's range walk and the only one where a defect there is invisible from the row count.
    // The keys come from the survivor queue and would still be right while the values came from
    // other rows. So this asserts the pairs.
    //
    // Past the cap those ranges cost more than the budget allows, and the filter is given up for
    // that row group. Every one of its rows is emitted and the post-scan Filter narrows them.
    withTempDir { dir =>
      val rows = rows400
      val path = writePagedFile(dir)
      val fileSchema = kvSchema()
      val everyOtherRow = EqualTo(
        Remainder(BoundReference(0, LongType, nullable = true), Literal(2L)), Literal(0L))

      // Also returns the row groups the budget limited, see `budgetGiveUps`.
      def readWithCap(cap: Long, capacity: Int = 4096): (Seq[(Long, String)], Seq[Long]) = {
        val metrics = metricMap()
        val filter = createFilter(
          Seq(everyOtherRow), fileSchema, StorageFilterMetrics.fromMap(metrics), cap)
        val (emitted, reader) = readAll(path, filter, capacity)
        try {
          (emitted, budgetGiveUps(metrics))
        } finally {
          reader.close()
        }
      }

      assert(readWithCap(64L * 1024 * 1024) == (rows.filter(_._1 % 2 == 0), Seq(0L, 0L, 0L, 0L)),
        "with room for the ranges, every surviving row comes back with its own value")
      // Each survivor costs 9 bytes of long key and 40 of its own range. The sum passes the cap of
      // 1024 at survivor 21, which releases the buffer, and the ranges alone at survivor 26, which
      // gives the filter up. The capacity decides what the buffer holds when it is released. At
      // 4096 that is one partly filled set of accumulators, and at 16 a full set in the queue as
      // well. Both have to end with the queue empty and the filter given up. Keeping one without
      // the other would leave phase 2 reading non-key columns while emit spliced keys from a queue
      // holding only the first survivors.
      // The row group counts once, as giving the filter up, though it gave splicing up first.
      val (pastCap, logged) = withLogged(filterGivenUpOnCap)(readWithCap(1024L))
      assert(pastCap == (rows, Seq(0L, 0L, 1L, 0L)),
        "past the cap the filter is given up and the row group comes back whole")
      assert(logged == 1, s"and that is logged; got $logged")
      assert(readWithCap(1024L, capacity = 16) == (rows, Seq(0L, 0L, 1L, 0L)),
        "and the same when the buffer has been rolled over first")
    }
  }

  test("a row group that gives the filter up does not take the next one with it") {
    // `filterGivenUp` is per row group, reset at the top of each one, so a row group whose ranges
    // pass the budget must not disarm the filter for the rest of the file. The first row group here
    // scatters into 50 ranges and gives up, the last has its survivors in one run and keeps
    // filtering, and the two in between are emptied by the filter and skipped whole.
    withTempDir { dir =>
      val rows = rows400
      val path = writeParquetFile(dir, rows, rowGroupSize = 256L)
      val k = BoundReference(0, LongType, nullable = true)
      val scatteredInFirst = And(LessThanOrEqual(k, Literal(100L)),
        EqualTo(Remainder(k, Literal(2L)), Literal(0L)))
      val runInLast = And(GreaterThanOrEqual(k, Literal(301L)), LessThanOrEqual(k, Literal(320L)))
      val metrics = metricMap()
      val m = StorageFilterMetrics.fromMap(metrics)
      val filter = createFilter(
        Seq(Or(scatteredInFirst, runInLast)),
        kvSchema(),
        m,
        maxSplicedRowGroupBytes = 1024L)
      val (result, reader) = readAll(path, filter)
      try {
        // The first row group comes back whole, the last only its surviving run.
        val expected = rows.filter(_._1 <= 100L) ++ rows.filter(r => r._1 >= 301L && r._1 <= 320L)
        assert(result == expected,
          s"expected the given-up row group whole and the last filtered; got ${result.size} rows")
        assert(m.rowGroupsSkipped.value == 2,
          s"and the two emptied row groups skipped; got ${m.rowGroupsSkipped.value}")
        assert(budgetGiveUps(metrics) == Seq(0L, 0L, 1L, 0L),
          s"and the first counted once; got ${budgetGiveUps(metrics)}")
      } finally {
        reader.close()
      }
    }
  }

  test("ANSI mode: a cast join key is pushed, and an evaluation error gives the row group up") {
    // `InjectRuntimeFilter` hashes the join key, so a string-to-long join hands the bloom a
    // `CAST(s AS BIGINT)`, which throws in ANSI mode on a row whose string is not a number. In the
    // plan the bloom runs after the conjunct that excludes such rows, while the reader evaluates it
    // on every row of the ranges the pushed filter left, so it does meet that row.
    //
    // It is pushed all the same. When the evaluation throws, the reader gives the filter up for
    // that row group, and the post-scan Filter evaluates the conjuncts in their own order, where
    // `kind = 'num'` drops the row before the cast runs. So the query returns its rows instead of
    // failing, which is what it does with the feature off.
    withTable("ansi_app", "ansi_build") {
      // One file, one row group, with the non-numeric row inside it. A separate file would be
      // pruned whole by the pushed `kind = 'num'` filter and the reader would never see the row.
      spark.range(600)
        .selectExpr(
          "CASE WHEN id = 7 THEN 'not-a-number' ELSE CAST(id AS STRING) END AS k",
          "CASE WHEN id = 7 THEN 'text' ELSE 'num' END AS kind")
        .repartition(1).write.format("parquet").saveAsTable("ansi_app")
      spark.range(30).selectExpr("id AS k", "id AS v")
        .write.format("parquet").saveAsTable("ansi_build")
      withSQLConf(
          SQLConf.ANSI_ENABLED.key -> "true",
          SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true",
          SQLConf.RUNTIME_BLOOM_FILTER_APPLICATION_SIDE_SCAN_SIZE_THRESHOLD.key -> "1000",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "200",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val query = "SELECT a.k FROM ansi_app a JOIN ansi_build b ON CAST(a.k AS BIGINT) = b.k " +
          "WHERE b.v = 5 AND a.kind = 'num'"
        val df = spark.sql(query)
        val plan = df.queryExecution.executedPlan
        assert(countBloomFiltersInPostScanFilters(plan) >= 1,
          s"a bloom is expected above the scan, otherwise this proves nothing.\nPlan:\n$plan")
        assert(countBloomFiltersInStorageFilters(plan) == 1,
          s"the cast key is pushed.\nPlan:\n$plan")
        assert(df.collect().map(_.getString(0)).toSeq == Seq("5"),
          "and the query must run rather than fail on the non-numeric row")
      }
    }
  }

  // The `(k, v)` schema with the column the planner adds for the reader to mark the rows it checked
  // in. A reader built over it fills that column.
  private def checkedSchema(valueType: DataType = StringType): StructType =
    kvSchema(valueType = valueType).add(FileFormat.STORAGE_FILTER_CHECKED_COLUMN_NAME, BooleanType)

  // Reads `path` through the format, the way a scan with `storageFilters` over `schema` does, under
  // the SQL confs in `conf`, and as a task of `context` if one is given. The confs are set outside
  // the task, which sees a read-only one. Returns each row's key, as `keyOf` reads it, with what
  // the checked column says for the row.
  private def readChecked(
      path: String,
      schema: StructType,
      storageFilters: Seq[Expression],
      conf: Map[String, String] = Map.empty,
      keyOf: (ColumnarBatch, Int) => Long = (b, i) => b.column(0).getLong(i),
      context: Option[TaskContext] = None): Seq[(Long, Boolean)] = withSQLConf(conf.toSeq: _*) {
    val checked = schema.fieldIndex(FileFormat.STORAGE_FILTER_CHECKED_COLUMN_NAME)
    val file = PartitionedFile(
      InternalRow.empty, SparkPath.fromPathString(path), 0, new File(path).length())
    def read(): Seq[(Long, Boolean)] = drain(formatReader(schema, Nil, storageFilters)(file)) {
      it => it.flatMap { case batch: ColumnarBatch =>
        val marks = batch.column(checked)
        (0 until batch.numRows()).map { i =>
          assert(!marks.isNullAt(i), "the reader must mark every row")
          (keyOf(batch, i), marks.getBoolean(i))
        }
      }.toSeq
    }
    context.fold(read())(asTask(_)(read()))
  }

  // The keys in `keys`, each with the mark `checked`.
  private def marked(keys: Seq[Long], checked: Boolean): Seq[(Long, Boolean)] =
    keys.map(_ -> checked)

  // 40 rows of a long key and a string value in two row groups of 20. A filter of `k >= 10` keeps
  // one range of 10 rows in the first and all 20 rows of the second. A buffered long key costs 9
  // bytes and a range 40, so the first row group holds 130 bytes and the second 220.
  private def twoRowGroupsOf20(dir: File): String = {
    val path = writeSingleParquetFile(dir, (0L until 40L).map(i => (i, i.toString)).toDF("k", "v"),
      rowGroupSize = ParquetWriter.DEFAULT_BLOCK_SIZE,
      options = Map(ParquetOutputFormat.BLOCK_ROW_COUNT_LIMIT -> "20"))
    assert(footerOf(path).getBlocks.asScala.map(_.getRowCount) == Seq(20L, 20L),
      "the fixture must be two row groups of 20 rows")
    path
  }

  // Three row groups of 100 long keys and values, `(i, i)` for i from 1 to 300.
  private val threeRowGroupsOf100: Seq[Seq[(Long, Long)]] =
    (0 until 3).map(b => ((b * 100 + 1L) to (b * 100 + 100L)).map(i => (i, i)))

  // Keeps the rows whose key, at ordinal 0, is even.
  private val evenKey: Expression =
    EqualTo(Remainder(BoundReference(0, LongType, nullable = true), Literal(2L)), Literal(0L))

  // `threeRowGroupsOf100` with the middle row group's value offset index damaged. Phase 2 needs it
  // to read that column over the survivors, and the retry then reads the row group whole. Returns
  // the path, with the rows a read under `evenKey` returns.
  private def damagedMiddleRowGroup(dir: File): (String, Seq[(Long, Boolean)]) = {
    val path = writeParquetFileByHand(dir, threeRowGroupsOf100, (_, _) => true)
    breakOffsetIndex(path, blockIdx = 1, columnIdx = 1)
    val keys = (block: Int) => threeRowGroupsOf100(block).map(_._1)
    val even = (block: Int) => keys(block).filter(_ % 2 == 0)
    (path, marked(even(0), checked = true) ++ marked(keys(1), false) ++ marked(even(2), true))
  }

  test("the checked column is true exactly for the rows of a row group the filter was applied to") {
    // The post-scan Filter skips the storage filter on a row marked true, so true must mean the
    // filter kept that row. A row group the filter was given up on comes back whole and must be
    // marked false. The two row groups of the fixture show that the mark is per row group, so a
    // give-up in the first leaves the second its own. Batches of 4 rows split each row group, and
    // every batch of it must be marked alike.
    withTempDir { dir =>
      val path = twoRowGroupsOf20(dir)
      val schema = checkedSchema()
      val k = BoundReference(0, LongType, nullable = true)
      def filtersOn(key: Expression): Seq[Expression] = Seq(GreaterThanOrEqual(key, Literal(10L)))
      def read(key: Expression = k, cap: String = "64MB"): Seq[(Long, Boolean)] =
        readChecked(path, schema, filtersOn(key), conf = Map(
          SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_MAX_SPLICED_ROW_GROUP_BYTES.key -> cap,
          SQLConf.PARQUET_VECTORIZED_READER_BATCH_SIZE.key -> "4"))

      // Applied to both row groups, whose survivors are spliced.
      assert(read() == marked(10L until 40L, checked = true),
        "the survivors of a filtered row group must be marked true")
      // A cap of 100 bytes gives splicing up in both, since 9 bytes per buffered key and the 40 of
      // the one range pass it. It keeps the filter, since the range alone fits.
      assert(read(cap = "100b") == marked(10L until 40L, true),
        "a row group that gave only splicing up still returns exactly its survivors")
      // The bytes show it is that case, since giving splicing up reads the key column again.
      def bytesUnder(cap: String): Long = readUnderCap(path, schema, filtersOn(k), cap, 4)._2
      assert(bytesUnder("100b") > bytesUnder("64MB"),
        "a cap of 100 bytes must give splicing up, or the case above proves nothing")
      // A cap of 39 bytes does not fit the range either, which gives the filter up in both.
      assert(read(cap = "39b") == marked(0L until 40L, false),
        "a row group whose ranges pass the cap must be marked false")
      // An evaluation error on key 5 gives up the first row group alone.
      assert(read(key = OnKey(k, at = 5L, error = new SparkException(_))) ==
        marked(0L until 20L, checked = false) ++ marked(20L until 40L, true),
        "a row group given up on an evaluation error must be marked false, and only that one")
    }
  }

  test("the checked column is false for a row group read without its offset index") {
    // A row group the footer declines, with no offset index, and one whose offset index parquet
    // then fails to parse both come back whole, the latter through phase 2's retry.
    withTempDir { dir =>
      val schema = checkedSchema(valueType = LongType)
      val noIndex =
        writeParquetFileByHand(dir, threeRowGroupsOf100, hasOffsetIndex = (_, _) => false)
      assert(readChecked(noIndex, schema, Seq(evenKey)) ==
        marked(threeRowGroupsOf100.flatten.map(_._1), false),
        "every row group of a file with no offset index must come back whole and marked false")

      val (damaged, expected) = damagedMiddleRowGroup(dir)
      val (result, warnings) = withLogged(partialReadWarning) {
        readChecked(damaged, schema, Seq(evenKey))
      }
      assert(warnings == 1, s"the read must have gone through the retry; got $warnings")
      assert(result == expected,
        "the damaged row group must come back whole and marked false, and the others filtered")
    }
  }

  test("a row group whose filter phase 2 gives up does not count as giving splicing up") {
    // At a cap of 2,100 bytes, each row group's 50 scattered even keys pass it at the 43rd
    // survivor, at 43 x 49 = 2,107 bytes, while their 2,000 bytes of ranges fit. So each gives
    // splicing up and keeps the filter. The middle row group's damaged value index then has phase
    // 2 give the filter up as well, which the splicing give-up must not be counted for. That row
    // group then holds nothing while it is emitted.
    withTempDir { dir =>
      val (damaged, expected) = damagedMiddleRowGroup(dir)
      val schema = checkedSchema(valueType = LongType)
      val metrics = metricMap()
      readUnderCap(damaged, schema, Seq(evenKey), "2100b", batchSize = 4, metrics)
      assert(budgetGiveUps(metrics) == Seq(2L, 0L, 0L, 0L),
        s"only the two row groups that kept the filter count; got ${budgetGiveUps(metrics)}")
      val (rows, held) = readInTask(damaged, memoryTask(), cap = "2100b", filter = evenKey,
        schema = schema)
      assert(rows == expected, s"got $rows")
      assert(held == Seq.fill(13)(2000L) ++ Seq.fill(25)(0L) ++ Seq.fill(13)(2000L),
        s"each batch must hold its row group's ranges, and none for the one read whole; got $held")
    }
  }

  test("the checked column for a file the filter is not applied to row by row") {
    withTempDir { dir =>
      val schema = checkedSchema()
      val k = BoundReference(0, LongType, nullable = true)
      val atLeastTen = Seq(GreaterThanOrEqual(k, Literal(10L)))
      // A file with none of the projected non-key columns, which the reader declines.
      val keysOnly = writeSingleParquetFile(dir, spark.range(0, 20).toDF("k"),
        rowGroupSize = 64 * 1024L)
      assert(readChecked(keysOnly, schema, atLeastTen) == marked(0L until 20L, checked = false),
        "a file the reader declines must come back whole and marked false")

      // A file with none of the key columns, whose constant predicate is decided once. Its keys
      // are null, so it is read through the value column.
      val valuesOnly = writeSingleParquetFile(dir,
        spark.range(0, 20).selectExpr("CAST(id AS STRING) AS v"), rowGroupSize = 64 * 1024L)
      val valueOf: (ColumnarBatch, Int) => Long =
        (b, i) => b.column(1).getUTF8String(i).toString.toLong
      assert(readChecked(valuesOnly, schema, Seq(IsNull(k)), keyOf = valueOf) ==
        marked(0L until 20L, true),
        "a file whose constant the predicate keeps must be marked true")
      val throwsOnNull = Seq(GreaterThanOrEqual(AssertNotNull(k), Literal(0L)))
      assert(readChecked(valuesOnly, schema, throwsOnNull, keyOf = valueOf) ==
        marked(0L until 20L, false),
        "a file whose constant the predicate throws on must be marked false")
    }
  }

  test("a primitive file column named like the checked column is never decoded") {
    // A user-given schema, or a case-insensitive match, can pair the checked column with a column
    // a file holds. The reader marks the rows itself and never decodes that column, here a long
    // one that a boolean vector could not take. Nor does the column count as a non-key column, so
    // a file with no other one is still declined.
    withTempDir { dir =>
      val schema = checkedSchema()
      val atLeastTen = Seq(GreaterThanOrEqual(BoundReference(0, LongType, nullable = true),
        Literal(10L)))
      val name = FileFormat.STORAGE_FILTER_CHECKED_COLUMN_NAME.toUpperCase(Locale.ROOT)
      val withColumn = writeSingleParquetFile(dir,
        spark.range(0, 20).selectExpr("id AS k", "CAST(id AS STRING) AS v", s"id AS $name"),
        rowGroupSize = 64 * 1024L)
      assert(readChecked(withColumn, schema, atLeastTen) == marked(10L until 20L, checked = true),
        "the file's column must not be read, and the reader must mark the survivors itself")
      val keysAndColumn = writeSingleParquetFile(dir,
        spark.range(0, 20).selectExpr("id AS k", s"true AS $name"), rowGroupSize = 64 * 1024L)
      assert(readChecked(keysAndColumn, schema, atLeastTen) == marked(0L until 20L, false),
        "a file whose only other column is named like the checked one must still be declined")
    }
  }

  test("off heap: the checked column's vector is off heap and is freed with the reader") {
    // The reader puts a vector of its own in the slot, in its memory mode, like the rest of the
    // batch. The batch is emitted over that vector, so the reader frees it. That the slot holds
    // the reader's vector rather than the one built for the missing column, which reads null, is
    // what `readChecked`'s null check shows.
    withTempDir { dir =>
      val path = writeKeyParquetFile(dir, 1L to 20L)
      var marks: ColumnVector = null
      // The conf is set outside the task, since a task sees a read-only one.
      val rows = withSQLConf(SQLConf.COLUMN_VECTOR_OFFHEAP_ENABLED.key -> "true") {
        asTask(TaskContext.empty()) {
          readChecked(path, checkedSchema(), Seq(keyAtLeast(10L)),
            keyOf = (b, i) => { marks = b.column(2); b.column(0).getLong(i) })
        }
      }
      assert(rows == marked(10L to 20L, checked = true), s"got $rows")
      assert(marks.isInstanceOf[OffHeapColumnVector],
        s"the checked column must be off heap; got ${marks.getClass}")
      assert(address(marks) == 0, "the checked column's vector must be freed by close")
    }
  }

  // A task memory manager that calls `onAcquire` before each acquisition but a test consumer's,
  // with what is asked for, what the task holds then, and the consumer's memory mode.
  private class ObservedTaskMemoryManager(
      memoryManager: MemoryManager,
      onAcquire: (Long, Long, MemoryMode) => Unit) extends TaskMemoryManager(memoryManager, 0) {
    override def acquireExecutionMemory(required: Long, consumer: MemoryConsumer): Long = {
      if (!consumer.isInstanceOf[TestMemoryConsumer]) {
        onAcquire(required, getMemoryConsumptionForThisTask, consumer.getMode)
      }
      super.acquireExecutionMemory(required, consumer)
    }
  }

  // A task whose memory manager grants at most `limit` bytes, and calls `onAcquire` as
  // `ObservedTaskMemoryManager` does.
  private def memoryTask(
      limit: Long = Long.MaxValue,
      onAcquire: (Long, Long, MemoryMode) => Unit = (_, _, _) => ()): TaskContextImpl = {
    val memoryManager = new TestMemoryManager(spark.sparkContext.conf)
    memoryManager.limit(limit)
    new TaskContextImpl(stageId = 0, stageAttemptNumber = 0, partitionId = 0, taskAttemptId = 0,
      attemptNumber = 0, numPartitions = 1,
      taskMemoryManager = new ObservedTaskMemoryManager(memoryManager, onAcquire),
      localProperties = new Properties, metricsSystem = null)
  }

  // Reads `path` under `filter` in batches of `batchSize` and a cap of `cap`, as a task of
  // `context`. Returns the rows, and what the task holds as each batch is read.
  private def readInTask(
      path: String,
      context: TaskContext,
      offHeap: Boolean = false,
      batchSize: Int = 4,
      cap: String = "64MB",
      filter: Expression = keyAtLeast(10L),
      schema: StructType = checkedSchema()): (Seq[(Long, Boolean)], Seq[Long]) = {
    var held = Seq.empty[Long]
    val rows = readChecked(path, schema, Seq(filter), conf = Map(
        SQLConf.PARQUET_VECTORIZED_READER_BATCH_SIZE.key -> batchSize.toString,
        SQLConf.COLUMN_VECTOR_OFFHEAP_ENABLED.key -> offHeap.toString,
        SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_MAX_SPLICED_ROW_GROUP_BYTES.key -> cap),
      keyOf = (b, i) => {
        if (i == 0) held :+= context.taskMemoryManager().getMemoryConsumptionForThisTask
        b.column(0).getLong(i)
      },
      context = Some(context))
    (rows, held)
  }

  // Reads `path` under `k >= 10` while another consumer holds all of the task's memory but
  // `margin`, and checks that the read neither drops rows nor spills that consumer.
  private def readBesideOther(
      path: String,
      rows: Long,
      margin: Long,
      cap: String = "64MB"): Unit = {
    val held = 1000000L
    val context = memoryTask(held + margin)
    val other = new TestMemoryConsumer(context.taskMemoryManager)
    other.use(held)
    val (read, _) = readInTask(path, context, batchSize = 4096, cap = cap)
    val name = s"$rows rows with a margin of $margin under a cap of $cap"
    assert(read == marked(10L until rows, checked = true), s"$name: got ${read.size} rows")
    assert(other.getUsed == held, s"$name: the read must not spill another consumer")
  }

  // One row group of 400,000 rows of a long key and a string value. Under `k >= 10` its 399,990
  // survivors fall in one range and buffer 3,599,950 bytes, several steps of the reservation.
  private def oneRowGroupOf400000(dir: File): String = {
    val path = writeSingleParquetFile(dir,
      spark.range(400000L).selectExpr("id AS k", "CAST(id AS STRING) AS v"),
      rowGroupSize = ParquetWriter.DEFAULT_BLOCK_SIZE)
    assert(footerOf(path).getBlocks.size == 1, "the fixture must be one row group")
    path
  }

  test("the survivor buffer is accounted to the task's execution memory") {
    // What a row group buffers is held while it is emitted, and released when the next one loads.
    // Phase 1 reserves a little ahead of what it buffers, and gives that back before phase 2. Off
    // heap, only the ranges are accounted, since the vectors' native memory is not the memory
    // manager's.
    withTempDir { dir =>
      val path = twoRowGroupsOf20(dir)
      // Past a cap of 100 bytes, at the seventh survivor of each row group, the keys go, a full
      // batch of them already queued, and only the range is held.
      Seq((false, "64MB", Seq(130L, 130L, 130L, 220L, 220L, 220L, 220L, 220L)),
          (true, "64MB", Seq.fill(8)(40L)),
          (false, "100b", Seq.fill(8)(40L))).foreach { case (offHeap, cap, expected) =>
        var modes = Set.empty[MemoryMode]
        val context = memoryTask(onAcquire = (_, _, mode) => modes += mode)
        val (rows, held) = readInTask(path, context, offHeap, cap = cap)
        val name = s"off heap $offHeap under a cap of $cap"
        assert(rows == marked(10L until 40L, checked = true), s"$name: got $rows")
        // The off-heap pool does not hold the vectors' native memory, nor the ranges.
        assert(modes == Set(MemoryMode.ON_HEAP), s"$name: every ask must be on heap; got $modes")
        assert(held == expected,
          s"$name: each batch must hold its row group's reservation until the next row group " +
            s"loads; got $held")
        assert(context.taskMemoryManager.getMemoryConsumptionForThisTask == 0,
          s"$name: not released")
      }
      // On heap, each row group asks first for its first survivor's 49 bytes, with nothing held
      // since the previous one's release, and then for as much again as it holds, three and four
      // times for the 130 and 220 bytes it reaches.
      var asked = Seq.empty[(Long, Long)]
      readInTask(path, memoryTask(onAcquire = (size, held, _) => asked :+= ((size, held))))
      assert(asked == Seq((49L, 0L), (49L, 49L), (98L, 98L), (49L, 0L), (49L, 49L), (98L, 98L),
        (196L, 196L)), s"got $asked")
      // A reader closed after its first batch, as under a limit, releases what it still holds.
      val context = memoryTask()
      val file = PartitionedFile(
        InternalRow.empty, SparkPath.fromPathString(path), 0, new File(path).length())
      val heldAtFirst = withSQLConf(SQLConf.PARQUET_VECTORIZED_READER_BATCH_SIZE.key -> "4") {
        asTask(context) {
          drain(formatReader(checkedSchema(), Nil, Seq(keyAtLeast(10L)))(file)) { it =>
            it.next()
            context.taskMemoryManager.getMemoryConsumptionForThisTask
          }
        }
      }
      assert(heldAtFirst == 130L,
        s"the first batch must hold the first row group; got $heldAtFirst")
      assert(context.taskMemoryManager.getMemoryConsumptionForThisTask == 0,
        "a reader closed early must release what it holds")
    }
  }

  test("emitting a row group releases its memory in steps") {
    // Each batch emitted frees its survivors, but the reservation is cut only once it is a step
    // past what is still buffered, so a large row group gives its memory back a few times rather
    // than per batch.
    withTempDir { dir =>
      val path = oneRowGroupOf400000(dir)
      var asked = Seq.empty[Long]
      val context = memoryTask(onAcquire = (size, _, _) => asked :+= size)
      val (rows, reserved) = readInTask(path, context, batchSize = 4096)
      assert(rows.size == 399990, s"got ${rows.size} rows")
      // What batch `b` still holds, its own survivors and those after it at 9 bytes each, and the
      // range. A batch frees 36,864 bytes, so the reservation steps down every 29 batches.
      def held(b: Int): Long = 40L + 9L * (399990L - 4096L * b)
      val expected = (0 until 98).map(b => held(b - b % 29))
      assert(reserved == expected, s"expected the reservation to step down at batches 29, 58 " +
        s"and 87; got ${reserved.distinct}")
      assert(context.taskMemoryManager.getMemoryConsumptionForThisTask == 0, "not released")
      // A growing buffer asks a few times. First for the first survivor, then for as much again as
      // it holds up to 802,816 bytes, and then 1 MiB at a time.
      assert(asked == Seq(49L) ++ (0 to 14).map(49L << _) ++ Seq.fill(2)(1L << 20),
        s"got ${asked.size} asks: ${asked.take(20)}")
      // The 3,599,950 bytes it ends up buffering are not asked for twice over. Asking for as much
      // again as it holds would spill the other consumer.
      readBesideOther(path, rows = 400000L, margin = 3599950L + (1L << 20))
    }
  }

  test("memory the task's memory manager denies gives splicing up, and then the filter") {
    withTempDir { dir =>
      val path = twoRowGroupsOf20(dir)
      // Each read must leave the task holding nothing.
      def released(context: TaskContext, available: Long): Unit =
        assert(context.taskMemoryManager().getMemoryConsumptionForThisTask == 0,
          s"a read with $available bytes free must release what it reserved")
      def rows(available: Long, offHeap: Boolean = false): Seq[(Long, Boolean)] = {
        val context = memoryTask(available)
        val (read, _) = readInTask(path, context, offHeap)
        released(context, available)
        read
      }
      // The bytes a read transfers, with the row groups the budget limited, see `budgetGiveUps`.
      def bytes(
          available: Long,
          cap: String = "64MB",
          filter: Expression = keyAtLeast(10L)): (Long, Seq[Long]) = {
        val metrics = metricMap()
        val context = memoryTask(available)
        val (_, read) = readUnderCap(path, checkedSchema(), Seq(filter), cap,
          batchSize = 4, metrics, Some(context))
        released(context, available)
        (read, budgetGiveUps(metrics))
      }
      val plain = rows(Long.MaxValue)
      assert(plain == marked(10L until 40L, checked = true), s"got $plain")
      // 105 bytes hold the 40 of the first row group's range and 7 of its keys, but not the 8th.
      // So splicing is given up there, and in the second row group, as a cap of 105 bytes gives
      // it up. The read must cost exactly what the cap does, the key column read again, while the
      // filter stays. The metrics tell the two causes apart.
      val keysDenied = rows(105L)
      assert(keysDenied == plain, s"denied keys must keep the filter; got $keysDenied")
      // 50 bytes take the first survivor's 49, and then grant 1 of the 9 the second one misses,
      // which goes back.
      assert(rows(50L) == plain, "a partly granted reservation must keep the filter")
      // 130 bytes grant the seventh survivor 32 of the 98 it asks for, which covers the 5 it
      // misses, so the first row group keeps splicing. The second is denied at its eleventh.
      val (_, partlyGranted) = bytes(130L)
      assert(partlyGranted == Seq(0L, 1L, 0L, 0L),
        s"only the second row group must be denied; got $partlyGranted")
      val (uncappedBytes, uncapped) = bytes(Long.MaxValue)
      assert(uncapped == Seq(0L, 0L, 0L, 0L), s"got $uncapped")
      val (cappedBytes, capped) = bytes(Long.MaxValue, cap = "105b")
      assert(cappedBytes > uncappedBytes, "a cap of 105 bytes must give splicing up")
      assert(capped == Seq(2L, 0L, 0L, 0L), s"both row groups pass the cap; got $capped")
      val ((keysDeniedBytes, denied), keysLogged) =
        withLogged(splicingGivenUpOnMemory)(bytes(105L))
      assert(keysDeniedBytes == cappedBytes,
        s"denied keys must read what the cap reads; got $keysDeniedBytes against $cappedBytes")
      assert(denied == Seq(0L, 2L, 0L, 0L), s"both row groups are denied; got $denied")
      assert(keysLogged == 1, s"which is logged once per split; got $keysLogged")
      // Nothing at all does not hold the ranges either, so the filter is given up. Off heap only
      // the ranges are asked for, so 40 bytes keep the filter and nothing gives it up.
      assert(rows(0L) == marked(0L until 40L, checked = false),
        "denied ranges must give the filter up")
      val ((_, rangesDenied), rangesLogged) = withLogged(filterGivenUpOnMemory)(bytes(0L))
      assert(rangesDenied == Seq(0L, 0L, 0L, 2L),
        s"both row groups count as giving the filter up, not splicing; got $rangesDenied")
      assert(rangesLogged == 1, s"which is logged once per split; got $rangesLogged")
      assert(rows(40L, offHeap = true) == plain, "off heap, ranges that fit must keep the filter")
      assert(rows(0L, offHeap = true) == marked(0L until 40L, checked = false),
        "off heap, denied ranges must give the filter up")
      // Since off heap a denied request holds no key values, each row group asks only once.
      var offHeapAsks = Seq.empty[Long]
      readInTask(path, memoryTask(0L, (size, _, _) => offHeapAsks :+= size), offHeap = true)
      assert(offHeapAsks == Seq(40L, 40L), s"got $offHeapAsks")
      // Under `k >= 19` the first row group's one survivor is its last. Denied with its key and
      // again without it, it must give the filter up.
      val (_, lastDenied) = bytes(0L, filter = keyAtLeast(19L))
      assert(lastDenied == Seq(0L, 0L, 0L, 2L), s"got $lastDenied")
    }
  }

  test("a row group whose filter phase 1 gives up holds no memory while it is read whole") {
    // Under `evenKey` each survivor of `twoRowGroupsOf20` is a range of its own and 9 bytes of
    // key. At a cap of 300 bytes the seventh gives splicing up and the eighth the filter, with 280
    // bytes of ranges reserved. With 100 bytes free the third is denied with its key and then
    // without it, with 98 bytes reserved. Either way the row group is then read whole.
    withTempDir { dir =>
      val path = twoRowGroupsOf20(dir)
      Seq(("300b", Long.MaxValue, Seq(0L, 0L, 2L, 0L)), ("64MB", 100L, Seq(0L, 0L, 0L, 2L)))
        .foreach { case (cap, available, expected) =>
          val name = s"under a cap of $cap with $available bytes free"
          val metrics = metricMap()
          readUnderCap(path, checkedSchema(), Seq(evenKey), cap, batchSize = 4, metrics,
            Some(memoryTask(available)))
          assert(budgetGiveUps(metrics) == expected, s"$name: got ${budgetGiveUps(metrics)}")
          val (rows, held) = readInTask(path, memoryTask(available), cap = cap, filter = evenKey)
          assert(rows == marked(0L until 40L, checked = false), s"$name: got $rows")
          assert(held == Seq.fill(10)(0L), s"$name: nothing may stay reserved; got $held")
        }
    }
  }

  test("an error raised while reserving fails the read in a form ignoreCorruptFiles keeps") {
    // Reserving the buffer can have the task's memory manager spill another consumer, which can
    // raise anything. A `RuntimeException`, which a kill's interrupt during a spill also becomes,
    // goes out checked, and an `InternalError` in a fatal `UnknownError`. Under
    // `ignoreCorruptFiles` either would otherwise be taken for a corrupt file, and the rest of the
    // file dropped. A fatal error in the cause chain goes out as itself.
    withTempDir { dir =>
      val path = twoRowGroupsOf20(dir)
      // Reads beside another consumer whose spill throws `error`, and returns what the read throws.
      def readBesideFailing(error: Throwable): Throwable = {
        val context = memoryTask(1000L)
        val failing = new TestMemoryConsumer(context.taskMemoryManager) {
          override def spill(size: Long, trigger: MemoryConsumer): Long = throw error
        }
        failing.use(1000L)
        intercept[Throwable](readInTask(path, context))
      }
      Seq(new RuntimeException("spill"), new InternalError("spill")).foreach { error =>
        val thrown = readBesideFailing(error)
        val expected = if (error.isInstanceOf[InternalError]) {
          classOf[UnknownError]
        } else {
          classOf[SparkException]
        }
        assert(thrown.getClass == expected && (thrown.getCause eq error),
          s"expected $error inside ${expected.getSimpleName}; got $thrown")
        assert(!DataSourceUtils.shouldIgnoreCorruptFileException(thrown,
            skipUpgradeErrors = false), s"got $thrown")
      }
      val deep = new OutOfMemoryError("deep")
      val thrownDeep = readBesideFailing(new RuntimeException("spill", deep))
      assert(thrownDeep eq deep, s"expected $deep itself; got $thrownDeep")
      // Evicting a cached block to disk can raise an `IOException` there too, which the task's
      // memory manager passes on as it is.
      val full = new IOException("No space left on device")
      val evicting = memoryTask(onAcquire = (_, _, _) => throw full)
      val thrown = intercept[Throwable](readInTask(path, evicting))
      assert(thrown.getClass == classOf[SparkException] && (thrown.getCause eq full),
        s"expected $full inside a SparkException; got $thrown")
      assert(!DataSourceUtils.shouldIgnoreCorruptFileException(thrown,
          skipUpgradeErrors = false), s"got $thrown")
    }
  }

  test("the survivor buffer asks for little more memory than it holds") {
    // Another consumer holds all but what the buffer needs plus a margin. The task's memory manager
    // spills that consumer to grant a reservation past what is free, so the buffer must not ask
    // for more than its margin: less than as much again as it holds while small, less than 1 MiB
    // more once it is past that, see "emitting a row group releases its memory in steps", and
    // never past the cap.
    withTempDir { dir =>
      // The buffer never holds more than 220 bytes, so it asks for less than 440.
      val path = twoRowGroupsOf20(dir)
      readBesideOther(path, rows = 40L, margin = 440L)
      // Doubling from 196 would reserve 392, which a cap of 300 bytes stops at 300.
      readBesideOther(path, rows = 40L, margin = 300L, cap = "300b")
    }
  }

  test("FileSourceStrategy leaves a non-deterministic bloom in the post-scan Filter") {
    // The reader drops the rows a storage filter rejects and the post-scan Filter takes its word on
    // the rows it checked, so the reader's evaluation has to be the one the Filter would make. A
    // non-deterministic conjunct has to stay behind. No producer builds one today, hence the
    // hand-built plan. `InjectRuntimeFilter`'s blooms hash join keys, which are deterministic.
    withTempDir { dir =>
      val rows = (1L to 50L).map(i => (i, s"v_$i"))
      val path = writeParquetFile(dir, rows)
      withSQLConf(SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true") {
        val bloomLit = bloomLiteralOf(42L)
        val relation = spark.read.parquet(path).select("k", "v").queryExecution.optimizedPlan
        val k = relation.output.find(_.name == "k").getOrElse(fail("no k in the relation output"))

        def extractedBlooms(valueExpr: Expression): (Int, Int) = {
          val logical = LogicalFilter(BloomFilterMightContain(bloomLit, valueExpr), relation)
          val physical = FileSourceStrategy(logical).headOption
            .getOrElse(fail(s"FileSourceStrategy did not plan $logical"))
          (countBloomFiltersInStorageFilters(physical),
            countBloomFiltersInPostScanFilters(physical))
        }

        // As a control, the same bloom over the key alone is offered to the scan, so the arms
        // differ in exactly one thing. It stays in the post-scan Filter either way.
        val (deterministicInScan, deterministicPostScan) =
          extractedBlooms(new XxHash64(Seq(k)))
        assert(deterministicInScan == 1 && deterministicPostScan == 1,
          s"a deterministic bloom must reach the scan; got scan=$deterministicInScan " +
            s"postScan=$deterministicPostScan")

        // `Rand` contributes no reference, so `k` is still the only key column. The planner's
        // `deterministic` test on the conjunct is the gate that rejects this one, and the only one
        // that does, since the format's hook answers about shapes and types alone.
        val nonDeterministic = new XxHash64(Seq(k, Rand(Literal(1L))))
        assert(!nonDeterministic.deterministic, "the value expression must be non-deterministic")
        val (inScan, postScan) = extractedBlooms(nonDeterministic)
        assert(inScan == 0, s"a non-deterministic bloom must not be extracted; got $inScan")
        assert(postScan == 1, s"it must stay in the post-scan Filter; got $postScan")
      }
    }
  }

  test("FileSourceStrategy offers conjuncts under the relation's own column names") {
    // The analyzer spells a reference the way the query did, so under case-insensitive resolution
    // a bloom can name `_TMP_METADATA_ROW_INDEX` while the relation, and the schema the reader
    // requests, call the column `_tmp_metadata_row_index`. The planner normalizes what it offers to
    // the relation's names, so the format's gate sees the name the reader will see and declines.
    // Without that the gate passed it, `ParquetStorageFilter.create` rejected it on the driver, and
    // a query that runs with the conf off failed with it on.
    withTempDir { dir =>
      val rowIndexName = ParquetFileFormat.ROW_INDEX_TEMPORARY_COLUMN_NAME
      val path = writeSingleParquetFile(dir,
        spark.range(0, 50).selectExpr("id AS k", s"id AS $rowIndexName", "CAST(id AS STRING) AS v"),
        rowGroupSize = 64 * 1024L)
      withSQLConf(SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true") {
        val bloomLit = bloomLiteralOf(42L)
        val relation = spark.read.parquet(path).select("k", rowIndexName, "v")
          .queryExecution.optimizedPlan
        def column(name: String): Attribute =
          relation.output.find(_.name == name).getOrElse(fail(s"no $name in the relation output"))

        def offered(keys: Attribute*): Seq[Expression] = {
          val logical = LogicalFilter(keys
            .map(key => BloomFilterMightContain(bloomLit, new XxHash64(Seq(key))))
            .reduce[Expression](And), relation)
          val physical = FileSourceStrategy(logical).headOption
            .getOrElse(fail(s"FileSourceStrategy did not plan $logical"))
          scanOf(physical).storageFilters
        }

        // As a control, an ordinary key spelled in another case is offered, under its own name.
        val upperK = offered(column("k").withName("K"))
        assert(upperK.size == 1, s"a bloom over `K` must reach the scan; got $upperK")
        assert(upperK.head.references.map(_.name).toSet == Set("k"),
          s"and it must carry the relation's name for the column; got ${upperK.head}")
        // A conjunct spelled twice is offered once, as `afterScanFilters` takes it once.
        val twice = offered(column("k"), column("k"))
        assert(twice.size == 1, s"the repeated conjunct must be offered once; got $twice")

        val upperRowIndex =
          offered(column(rowIndexName).withName(rowIndexName.toUpperCase(Locale.ROOT)))
        assert(upperRowIndex.isEmpty,
          s"a bloom over the row-index column must not be offered in any case; got $upperRowIndex")
      }
    }
  }

  // An attribute of `plan`'s output, by name.
  private def columnOf(plan: LogicalPlan, name: String): Attribute =
    plan.output.find(_.name == name).getOrElse(fail(s"no $name in the output of $plan"))

  // A runtime bloom holding the key 42, over `key`, as the planner builds one.
  private def bloomOn(key: Expression): Expression =
    BloomFilterMightContain(bloomLiteralOf(42L), new XxHash64(Seq(key)))

  // What `FileSourceStrategy` plans for `logical`.
  private def planned(logical: LogicalPlan): SparkPlan =
    FileSourceStrategy(logical).headOption
      .getOrElse(fail(s"FileSourceStrategy did not plan $logical"))

  test("FileSourceStrategy skips an offered conjunct on the rows the reader marks as checked") {
    // The scan gets a column for the reader to mark the rows it checked in, and the post-scan
    // Filter evaluates the offered conjunct as `IF(checked, true, conjunct)`. A conjunct that is
    // not offered stays as it is, and the column goes no further than the Filter. The bloom names
    // `K` where the relation says `k`, as the query can spell it, so the Filter's conjunct and the
    // one offered to the scan differ in name.
    withTempDir { dir =>
      val path = writeKeyParquetFile(dir, 0L until 50L, rowGroupSize = 64 * 1024L)
      withSQLConf(SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true") {
        val relation = spark.read.parquet(path).queryExecution.optimizedPlan
        val bloom = bloomOn(columnOf(relation, "k").withName("K"))
        val notOffered = EqualTo(columnOf(relation, "v"), Literal("42"))
        val physical = planned(LogicalFilter(And(bloom, notOffered), relation))
        val scan = scanOf(physical)
        val checkedName = FileFormat.STORAGE_FILTER_CHECKED_COLUMN_NAME
        val checked = scan.output.find(_.name == checkedName)
          .getOrElse(fail(s"the scan must output the checked column; got ${scan.output}"))
        assert(scan.requiredSchema.fieldNames.toSeq == Seq("k", "v", checkedName),
          s"the reader must be asked for the column too; got ${scan.requiredSchema}")
        val conjuncts =
          physical.collect { case f: FilterExec => splitConjunctivePredicates(f.condition) }.flatten
        assert(conjuncts.exists(_.semanticEquals(If(checked, Literal.TrueLiteral, bloom))),
          s"the offered conjunct must be skipped on checked rows; got $conjuncts")
        assert(conjuncts.exists(_.semanticEquals(notOffered)),
          s"a conjunct not offered must stay as it is; got $conjuncts")
        assert(!physical.output.exists(_.name == checkedName),
          s"the column must not leave the scan's Filter; got ${physical.output}")
      }
    }
  }

  test("FileSourceStrategy offers a conjunct over the bloom's key columns along with the bloom") {
    // It adds no column to the read, so it goes to the reader after the bloom, an `IsNotNull`
    // included, which the Filter keeps bare. A conjunct that also references another column does
    // not, nor one over the key with no bloom to go with. Nor any of them with its own conf off, or
    // where the scan cannot mark the rows the reader checked.
    withTempDir { dir =>
      val path = writeKeyParquetFile(dir, 0L until 50L, rowGroupSize = 64 * 1024L)
      withSQLConf(
          SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true",
          SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_KEY_CONDITIONS_ENABLED.key -> "true") {
        val relation = spark.read.parquet(path).queryExecution.optimizedPlan
        val k = columnOf(relation, "k")
        val v = columnOf(relation, "v")
        val bloom = bloomOn(k)
        val notNull = IsNotNull(k)
        val onKey = EqualTo(Remainder(k, Literal(4L)), Literal(0L))
        val onValue = EqualTo(v, Literal("42"))
        val onBoth = GreaterThan(Add(k, Cast(v, LongType)), Literal(0L))
        val condition = And(And(And(And(notNull, onKey), bloom), onValue), onBoth)
        def offered(condition: Expression): Seq[Expression] =
          scanOf(planned(LogicalFilter(condition, relation))).storageFilters
        val withBloom = offered(condition)
        assert(withBloom.length == 3 && withBloom.head.semanticEquals(bloom) &&
          withBloom.tail.exists(_.semanticEquals(notNull)) &&
          withBloom.tail.exists(_.semanticEquals(onKey)),
          s"expected the bloom, then $notNull and $onKey; got $withBloom")
        val filter = planned(LogicalFilter(condition, relation)).collectFirst {
          case f: FilterExec => f
        }.get
        assert(splitConjunctivePredicates(filter.condition).exists(_.semanticEquals(notNull)),
          s"the Filter must keep $notNull bare; got ${filter.condition}")
        assert(offered(And(onKey, onValue)).isEmpty, "nothing is offered without a bloom")
        withSQLConf(SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_KEY_CONDITIONS_ENABLED.key -> "false") {
          assert(offered(condition) == Seq(bloom), "only the bloom with the conf off")
        }
        withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false") {
          assert(offered(condition) == Seq(bloom), "only the bloom without the checked column")
        }
        assert(!ParquetStorageFilter.isSupportedFilterOnKeys(
          EqualTo(k, ScalarSubquery(spark.range(1).queryExecution.analyzed))),
          "a conjunct holding a subquery is not offered")
      }
    }
  }

  // Reads keys 0 until 1000 under `condition` with the feature off and on, and hands `check` the
  // rows of each and the rows the reader excluded. `condition` takes the key and value columns.
  // With `oddKeysNull`, every odd key is null.
  private def readKeysUnder(
      condition: (Attribute, Attribute) => Expression, oddKeysNull: Boolean = false)(
      check: (Seq[Long], Seq[Long], Long) => Unit): Unit = withTempDir { dir =>
    val keys = (0L until 1000L).map(k => Option.when(!oddKeysNull || k % 2 == 0)(k))
    val path = writeKeyParquetFile(dir, keys, rowGroupSize = 1024L)
    val relation = spark.read.parquet(path).queryExecution.analyzed
    val filtered =
      LogicalFilter(condition(columnOf(relation, "k"), columnOf(relation, "v")), relation)
    def run(pushdown: Boolean): (SparkPlan, Seq[Long]) = withSQLConf(
        SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> pushdown.toString,
        SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_KEY_CONDITIONS_ENABLED.key -> pushdown.toString) {
      val df = classic.Dataset.ofRows(spark, filtered)
      (df.queryExecution.executedPlan, df.collect().toSeq.map(_.getLong(0)).sorted)
    }
    val (_, plain) = run(pushdown = false)
    val (plan, rows) = run(pushdown = true)
    assert(scanOf(plan).storageFilters.length > 1,
      s"the key conjuncts must be offered with the bloom.\nPlan:\n$plan")
    check(plain, rows, rowsExcludedByStorageFilters(plan))
  }

  test("a conjunct over the key columns narrows the rows the reader keeps") {
    // The reader keeps exactly the rows the query returns, where the bloom alone would also keep
    // the even keys. The small bloom has false positives too, which the conjunct keeps if odd.
    readKeysUnder { (k, _) =>
      And(BloomFilterMightContain(bloomLiteralOf(41L, 42L, 43L, 501L), new XxHash64(Seq(k))),
        EqualTo(Remainder(k, Literal(2L)), Literal(1L)))
    } { (plain, rows, excluded) =>
      assert(rows == plain, s"got $rows, a plain read got $plain")
      assert(Seq(41L, 43L, 501L).forall(rows.contains) && rows.forall(_ % 2 == 1),
        s"expected the odd keys the bloom holds; got $rows")
      assert(excluded == 1000L - rows.size, "the reader must keep exactly the rows it returns")
    }
  }

  test("a conjunct over the key columns is evaluated only on the rows the bloom keeps") {
    // The two conjuncts share `100 % k`, which throws on k = 0 under ANSI. In one `And` with the
    // bloom it would be computed on every row, k = 0 included, and the reader would give up that
    // row group. Under an `If` on the bloom it is computed only on the rows the bloom keeps.
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      readKeysUnder { (k, _) =>
        val mod = Remainder(Literal(100L), k)
        And(And(bloomOn(k), GreaterThanOrEqual(mod, Literal(0L))),
          LessThanOrEqual(mod, Literal(99L)))
      } { (plain, rows, excluded) =>
        assert(rows == Seq(42L) && rows == plain, s"got $rows, a plain read got $plain")
        assert(excluded == 999L, s"the reader must not give a row group up; it excluded $excluded")
      }
    }
  }

  test("every conjunct over the key columns is enforced, not only the first") {
    // Each conjunct rejects a key the bloom keeps that the other keeps: 3 fails `k % 3 <> 0` and 5
    // fails `k % 5 <> 0`. The Filter skips both on the rows the reader marks, so the reader has to
    // apply them together. Neither is pushed to Parquet, so no statistic drops those rows first.
    readKeysUnder { (k, _) =>
      And(And(BloomFilterMightContain(bloomLiteralOf(3L, 5L, 7L), new XxHash64(Seq(k))),
        Not(EqualTo(Remainder(k, Literal(3L)), Literal(0L)))),
        Not(EqualTo(Remainder(k, Literal(5L)), Literal(0L))))
    } { (plain, rows, excluded) =>
      assert(rows == plain, s"got $rows, a plain read got $plain")
      assert(rows.contains(7L) && !rows.contains(3L) && !rows.contains(5L),
        s"expected 7 and neither 3 nor 5; got $rows")
      assert(excluded == 1000L - rows.size, "the reader must keep exactly the rows it returns")
    }
  }

  test("a conjunct over the key columns that throws on a row the bloom keeps gives the row " +
    "group up") {
    // Under ANSI, `100 % k` throws on k = 0, which the bloom keeps, while `v <> '0'` drops it
    // first in the Filter. The reader evaluates the key conjunct first, so it gives that row group
    // up, and the Filter then decides in plan order, with the same rows as a plain read.
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val (_, givenUp) = withLogged(evaluationGivenUp) {
        readKeysUnder { (k, v) =>
          And(And(BloomFilterMightContain(bloomLiteralOf(0L, 42L), new XxHash64(Seq(k))),
            Not(EqualTo(v, Literal("0")))), GreaterThanOrEqual(Remainder(Literal(100L), k),
            Literal(0L)))
        } { (plain, rows, excluded) =>
          assert(rows == plain, s"got $rows, a plain read got $plain")
          assert(rows.contains(42L) && !rows.contains(0L), s"expected 42 and not 0; got $rows")
          assert(excluded < 1000L - rows.size,
            s"the row group holding k = 0 must be read with no filter; the reader excluded " +
              excluded)
        }
      }
      assert(givenUp > 0, "the reader must give up the row group holding k = 0")
    }
  }

  test("an IsNotNull over the key columns drops null keys that pass the bloom in the reader") {
    // A null key hashes to the seed, which a bloom built over a null key holds, so the bloom alone
    // keeps every null key. Every odd key is null, so no page is all nulls for a statistic to skip.
    readKeysUnder((k, _) => And(BloomFilterMightContain(
        bloomLiteralOfNullable(Some(42L), None), new XxHash64(Seq(k))), IsNotNull(k)),
      oddKeysNull = true) { (plain, rows, excluded) =>
      assert(rows == Seq(42L) && rows == plain, s"got $rows, a plain read got $plain")
      assert(excluded == 999L, s"the reader must drop the null keys too; it excluded $excluded")
    }
  }

  test("an IsNotNull over the key columns is evaluated before the other conjuncts over them") {
    // `FilterExec` checks `isnotnull(k)` before a conjunct over `k`, so in a plain read
    // `assert_not_null(k) > 0` never sees a null key. The bloom keeps the null keys, so the reader
    // has to check `isnotnull(k)` first too, or it would give every row group up.
    val (_, givenUp) = withLogged(evaluationGivenUp) {
      readKeysUnder((k, _) => And(And(BloomFilterMightContain(
          bloomLiteralOfNullable(Some(42L), None), new XxHash64(Seq(k))),
          GreaterThan(AssertNotNull(k), Literal(0L))), IsNotNull(k)),
        oddKeysNull = true) { (plain, rows, excluded) =>
        assert(rows == Seq(42L) && rows == plain, s"got $rows, a plain read got $plain")
        assert(excluded == 999L, s"the reader must not give a row group up; it excluded $excluded")
      }
    }
    assert(givenUp == 0, s"the reader gave $givenUp row groups up")
  }

  test("a null mark leaves the offered conjunct as it was, an And around it included") {
    // A reader that does not know the checked column reads it as null. The conjunct after the
    // bloom must then run only where it ran before, so not on a row the bloom rejects. An `Or`
    // would not do, since `NULL OR false` is null, and an `And` goes on past a null.
    val checked = AttributeReference(FileFormat.STORAGE_FILTER_CHECKED_COLUMN_NAME, BooleanType)()
    val k = AttributeReference("k", LongType)()
    val input = Seq(checked, k)
    val row = InternalRow(null, 7L)
    val bloom = bloomOn(k)
    assert(!Predicate.create(bloom, input).eval(row),
      "the bloom must reject 7, or this proves nothing")
    val after = IsNotNull(OnKey(k, at = 7L, error = new SparkException(_)))
    val modes = Seq(CodegenObjectFactoryMode.CODEGEN_ONLY, CodegenObjectFactoryMode.NO_CODEGEN)
    modes.foreach { mode =>
      withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> mode.toString) {
        val skipped = And(If(checked, Literal.TrueLiteral, bloom), after)
        assert(!Predicate.create(skipped, input).eval(row),
          s"a null mark must reject the row the bloom rejects, without the conjunct after ($mode)")
        intercept[SparkException] {
          Predicate.create(And(Or(checked, bloom), after), input).eval(row)
        }
      }
    }
  }

  test("FileSourceStrategy offers nothing to a relation with a column named like the checked one") {
    // The scan adds a column of that name for the reader to fill, so a column of the relation's own
    // must not be taken for it, in any case. With nothing offered, the scan gets no such column.
    withTempDir { dir =>
      val name = FileFormat.STORAGE_FILTER_CHECKED_COLUMN_NAME.toUpperCase(Locale.ROOT)
      val path = writeSingleParquetFile(dir,
        spark.range(0, 50).selectExpr("id AS k", "CAST(id AS STRING) AS v", s"true AS $name"),
        rowGroupSize = 64 * 1024L)
      withSQLConf(SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true") {
        val relation = spark.read.parquet(path).queryExecution.optimizedPlan
        val scan = scanOf(planned(LogicalFilter(bloomOn(columnOf(relation, "k")), relation)))
        assert(scan.storageFilters.isEmpty, s"nothing must be offered; got ${scan.storageFilters}")
        assert(!scan.requiredSchema.fieldNames.contains(
            FileFormat.STORAGE_FILTER_CHECKED_COLUMN_NAME),
          s"nor a checked column added; got ${scan.requiredSchema}")
      }
    }
  }

  test("FileSourceStrategy adds the checked column only to a scan that stays columnar with it") {
    // The Filter and the Project that drops the column are fused into whole-stage codegen only
    // above a columnar scan. Above any other, that Project would copy every surviving row, so the
    // scan gets the filter but no column, and the Filter evaluates the bloom on every row. The
    // field limit counts the whole output, so a partition column counts too.
    withTempDir { dir =>
      val path = new File(dir, "parted").getAbsolutePath
      spark.range(0, 50).selectExpr("id AS k", "CAST(id AS STRING) AS v", "id % 3 AS p")
        .repartition(1).write.partitionBy("p").parquet(path)
      withSQLConf(SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true") {
        val relation = spark.read.parquet(path).queryExecution.optimizedPlan
        val logical = LogicalFilter(bloomOn(columnOf(relation, "k")), relation)
        // `k`, `v` and the partition column `p` are 3 fields, and 4 with the checked column.
        Seq(
          ("4", "true", true, true),
          ("3", "true", false, true),
          ("2", "true", false, false),
          ("100", "false", false, false)
        ).foreach { case (maxFields, wholeStage, withColumn, columnar) =>
          withSQLConf(
              SQLConf.WHOLESTAGE_MAX_NUM_FIELDS.key -> maxFields,
              SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage) {
            val scan = scanOf(planned(logical))
            val setting = s"a field limit of $maxFields and whole-stage codegen $wholeStage"
            assert(scan.storageFilters.size == 1,
              s"$setting must still offer the bloom; got ${scan.storageFilters}")
            assert(scan.requiredSchema.fieldNames.contains(
                FileFormat.STORAGE_FILTER_CHECKED_COLUMN_NAME) == withColumn,
              s"$setting must ${if (withColumn) "add" else "leave out"} the checked column; got " +
                scan.requiredSchema)
            assert(scan.supportsColumnar == columnar,
              s"the checked column must not change whether $setting reads columnar batches")
          }
        }
      }
    }
  }

  Seq(false, true).foreach { withMetadata =>
    test("the post-scan Filter still filters the rows the reader gave up on " +
        s"(_metadata selected = $withMetadata)") {
      // A runtime bloom is redundant with its join, which would drop such rows anyway, so this
      // filters on a bloom alone, against a plain read. The scan's metrics show whether the filter
      // was applied. A cap of 39 bytes gives the filter up in every row group with a survivor, and
      // the post-scan Filter must then filter those rows itself. A partition column puts the
      // checked column between columns of the scan's output, and with `_metadata` selected, the
      // Project that builds it sits below the Filter and must keep the checked column.
      withTempDir { dir =>
        val path = new File(dir, "parted").getAbsolutePath
        rows400.toDF("k", "v").withColumn("p", col("k") % 3)
          .repartition(1).write.partitionBy("p")
          .option(ParquetOutputFormat.BLOCK_SIZE, 256L).parquet(path)
        val columns = Seq(col("k"), col("v"), col("p")) ++ (if (withMetadata) {
          Seq(col("_metadata.row_index").as("ri"), col("_metadata.file_name").as("file"))
        } else {
          Nil
        })
        val relation = spark.read.parquet(path).select(columns: _*).queryExecution.analyzed
        val filtered = LogicalFilter(bloomOn(columnOf(relation, "k")), relation)
        // Plans and reads under `confs`, and returns the plan with its rows.
        def run(confs: (String, String)*): (SparkPlan, Seq[Row]) = withSQLConf(confs: _*) {
          val df = classic.Dataset.ofRows(spark, filtered)
          (df.queryExecution.executedPlan, df.collect().toSeq.sortBy(_.getLong(0)))
        }
        val pushdown = SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key
        def excludedWithinRowGroups(plan: SparkPlan): Long =
          rowsExcludedByStorageFilters(
            plan, Seq(StorageFilterMetrics.ROWS_EXCLUDED_WITHIN_ROW_GROUP))

        val (_, plain) = run(pushdown -> "false")
        assert(plain.exists(_.getLong(0) == 42L) && plain.size < rows400.size,
          s"the bloom must keep 42 and drop most rows, or this proves nothing; got $plain")

        val (appliedPlan, applied) = run(pushdown -> "true")
        assert(countBloomFiltersInStorageFilters(appliedPlan) == 1,
          s"the bloom must be offered to the scan.\nPlan:\n$appliedPlan")
        assert(applied == plain, "the filter applied must return what a plain read returns")
        assert(excludedWithinRowGroups(appliedPlan) > 0,
          "the filter must have dropped rows inside a row group, or this proves nothing")
        // The marks the read path wrote, read off the scan below the Filter. A reader that was not
        // handed the column reads it as null, and every check above would still pass.
        assert(checkedMarks(scanOf(appliedPlan)).forall(_.contains(true)),
          "the rows of a row group the filter was applied to must be marked true")

        val (givenUpPlan, givenUp) = run(pushdown -> "true",
          SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_MAX_SPLICED_ROW_GROUP_BYTES.key -> "39b")
        assert(givenUp == plain, "the filter given up must return what a plain read returns")
        assert(excludedWithinRowGroups(givenUpPlan) == 0,
          "a cap of 39 bytes must give the filter up in every row group with a survivor")
      }
    }
  }

  // The marks a scan's read path writes in the checked column, read off the scan itself, one per
  // row, None for a null. Fails when the scan wrote none.
  private def checkedMarks(scan: FileSourceScanExec): Seq[Option[Boolean]] = {
    val ordinal = scan.output.indexWhere(_.name == FileFormat.STORAGE_FILTER_CHECKED_COLUMN_NAME)
    assert(ordinal >= 0, s"the scan must have the checked column; got ${scan.output}")
    val marks = scan.executeColumnar().flatMap { batch =>
      val column = batch.column(ordinal)
      (0 until batch.numRows()).map(i => Option.when(!column.isNullAt(i))(column.getBoolean(i)))
    }.collect().toSeq
    assert(marks.nonEmpty, "the scan must have returned rows, or this proves nothing")
    marks
  }

  test("a runtime bloom from a join is skipped on the rows the reader marks as checked") {
    // `InjectRuntimeFilter`'s bloom holds a scalar subquery rather than a literal. The post-scan
    // Filter's conjunct has to match the one offered to the scan for the skip to happen at all.
    withBloomFilterTables {
      withSQLConf(
          SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val (plan, rows) = runBloomFilterJoin()
        assert(rows.map(r => (r.getLong(0), r.getLong(1))).toSeq == Seq((5L, 5L)),
          s"the query must return the joined row; got ${rows.mkString(", ")}")
        val scan = collect(plan) { case s: FileSourceScanExec if s.storageFilters.nonEmpty => s }
          .headOption.getOrElse(fail(s"no scan was offered the bloom.\nPlan:\n$plan"))
        val checked = scan.output.find(_.name == FileFormat.STORAGE_FILTER_CHECKED_COLUMN_NAME)
          .getOrElse(fail(s"the scan must output the checked column; got ${scan.output}"))
        val conjuncts =
          collect(plan) { case f: FilterExec => splitConjunctivePredicates(f.condition) }.flatten
        val skipped = conjuncts.collect {
          case If(mark, Literal.TrueLiteral, bloom: BloomFilterMightContain)
              if mark.semanticEquals(checked) => bloom
        }
        assert(skipped.size == 1 && skipped.head.exists(_.isInstanceOf[ExecSubqueryExpression]),
          s"the runtime bloom must be skipped on checked rows.\nPlan:\n$plan")
        assert(checkedMarks(scan).forall(_.contains(true)),
          "the rows of a row group the filter was applied to must be marked true")
      }
    }
  }

  // ----- Generic reader plumbing for the coverage tests below -----

  // Writes a single-column (`k`) parquet file from a SQL expression over `id`, avoiding the need
  // for an Encoder per key type. `keyExpr` is evaluated over `spark.range(1, n + 1)`.
  private def writeKeyParquetFileFromSql(
      dir: File,
      keyExpr: String,
      n: Long = 100L,
      rowGroupSize: Long = 256L,
      dictionary: Boolean = false,
      valueCopies: Int = 1): String = {
    // Each of the `n` ids is written `valueCopies` times in a row, which is what makes parquet
    // actually pick dictionary encoding when it is asked for. A dictionary writer falls back to
    // PLAIN as soon as the dictionary plus the encoded ids is no smaller than the raw values, and
    // all-distinct keys guarantee exactly that. The copies have to be consecutive, since the
    // decision is per column chunk, and a row group holding one copy of each value is no better
    // off than a row group of distinct ones.
    // `div`, not `/`, since `/` is floating-point division in Spark SQL, which would hand every
    // key expression a double and quietly change the written type.
    val ids = spark.range(0, n * valueCopies).selectExpr(s"(id div $valueCopies) + 1 AS id")
    writeSingleParquetFile(dir, ids.selectExpr(s"$keyExpr AS k", "CAST(id AS STRING) AS v"),
      rowGroupSize, dictionary = dictionary)
  }

  // Every column chunk of the file, from its footer. The facts the tests below assert about a
  // fixture are read off these rather than assumed from the write options.
  private def footerChunks(filePath: String): Seq[ColumnChunkMetaData] =
    footerOf(filePath).getBlocks.asScala.flatMap(_.getColumns.asScala).toSeq

  private def footerOf(filePath: String): ParquetMetadata = {
    val conf = spark.sessionState.newHadoopConf()
    ParquetFooterReader.readFooter(
      HadoopInputFile.fromPath(new Path(filePath), conf), ParquetMetadataConverter.NO_FILTER)
  }

  // Asserted rather than assumed, because asking for dictionary encoding does not mean getting it.
  private def encodingsOf(filePath: String, column: String = "k"): Set[Encoding] =
    footerChunks(filePath).filter(_.getPath.toDotString == column)
      .flatMap(_.getEncodings.asScala).toSet

  // Reads every batch, projecting each row through `extract`. `storageFilter` may be null, which
  // builds the plain vectorized reader rather than the late-materialization one. Every helper that
  // builds a reader by hand goes through here, except `readChecked`. That one needs the Hadoop
  // initialize, to project a column the file does not have.
  //
  // `tryInitializeResource` closes the reader if anything inside throws and leaves it open
  // otherwise, which is the contract these helpers need. The caller closes it once its assertions
  // pass. Without it a failure in the read loop, which is what these tests are looking for, leaks
  // the reader, its input stream and its off-heap vectors for the rest of the JVM, and can cascade
  // into unrelated failures in the same suite. `initialize` throws too, so the wrap starts at
  // construction. `onKeyReader`, if given, sees every key column reader phase 1 opens, see
  // `KeyReaderHook`.
  private def readAllWith[T](
      filePath: String,
      columns: Seq[String],
      storageFilter: ParquetStorageFilter,
      extract: (ColumnarBatch, Int) => T,
      capacity: Int = 4096,
      useOffHeap: Boolean = false,
      partitionColumns: StructType = new StructType(),
      partitionValues: InternalRow = null,
      onKeyReader: KeyReaderHook.OnKeyReader = null)
      : (Seq[T], VectorizedParquetRecordReader) = {
    Utils.tryInitializeResource {
      if (storageFilter == null) {
        new VectorizedParquetRecordReader(useOffHeap, capacity)
      } else if (onKeyReader != null) {
        new KeyReaderHook(useOffHeap, capacity, storageFilter, onKeyReader)
      } else {
        new LateMaterializationParquetRecordReader(useOffHeap, capacity, storageFilter)
      }
    } { reader =>
      reader.initialize(filePath, columns.asJava)
      reader.initBatch(partitionColumns, partitionValues)
      val collected = mutable.ArrayBuffer[T]()
      while (reader.nextBatch()) {
        val batch = reader.resultBatch()
        var i = 0
        val n = batch.numRows()
        while (i < n) {
          collected += extract(batch, i)
          i += 1
        }
      }
      (collected.toSeq, reader)
    }
  }

  // A key value as a string in its *internal* representation, so the splicing path and the plain
  // path can be compared without knowing the type and without external type conversion.
  // `InternalRow.getAccessor` does the per-type read, which is why this takes the batch's row
  // rather than the column vector.
  private def renderValue(row: InternalRow, ordinal: Int, dt: DataType): String =
    InternalRow.getAccessor(dt)(row, ordinal) match {
      case null => "null"
      // Two equal arrays are two objects, so the default toString would compare identities.
      case bytes: Array[Byte] => bytes.mkString(",")
      case value => value.toString
    }

  // Reads a key-only file through the plain (no storage filter) path and keeps the rows the given
  // bound predicate accepts. This is the oracle for the splicing path. Whatever the plain reader
  // returns, filtered in Scala, is exactly what splicing must produce.
  private def survivorsViaPlainPath(
      filePath: String,
      dt: DataType,
      boundPredicate: org.apache.spark.sql.catalyst.expressions.Expression): Seq[String] = {
    val predicate = Predicate.create(boundPredicate)
    val (rows, reader) = readAllWith(
      filePath, Seq("k"), null,
      (b, i) => (renderValue(b.getRow(i), 0, dt), b.getRow(i).copy()))
    try {
      rows.collect { case (rendered, row) if predicate.eval(row) => rendered }
    } finally {
      reader.close()
    }
  }

  // ----- Key-type coverage, one case per ValueCopier branch -----

  // (case name, SQL expression producing `k`, Spark type, threshold as an external value)
  private val keyTypeCases: Seq[(String, String, DataType, Any)] = Seq(
    ("boolean", "id % 2 = 0", BooleanType, true),
    ("byte", "CAST(id AS BYTE)", ByteType, 90.toByte),
    ("short", "CAST(id AS SHORT)", ShortType, 90.toShort),
    ("int", "CAST(id AS INT)", IntegerType, 90),
    ("long", "id", LongType, 90L),
    ("float", "CAST(id AS FLOAT)", FloatType, 90.0f),
    ("double", "CAST(id AS DOUBLE)", DoubleType, 90.0d),
    ("string", "LPAD(CAST(id AS STRING), 5, '0')", StringType, "00090"),
    ("date", "DATE '2020-01-01' + CAST(id AS INT)", DateType, java.time.LocalDate.of(2020, 4, 1)),
    ("timestamp",
      "TIMESTAMPADD(SECOND, id, TIMESTAMP '2020-01-01 00:00:00')",
      TimestampType,
      java.time.LocalDateTime.of(2020, 1, 1, 0, 1, 30)
        .atZone(java.time.ZoneId.systemDefault()).toInstant),
    ("timestamp_ntz",
      "TIMESTAMPADD(SECOND, id, TIMESTAMP_NTZ '2020-01-01 00:00:00')",
      TimestampNTZType,
      java.time.LocalDateTime.of(2020, 1, 1, 0, 1, 30)),
    ("year_month_interval", "MAKE_YM_INTERVAL(0, CAST(id AS INT))",
      YearMonthIntervalType(), java.time.Period.ofMonths(90)),
    ("day_time_interval", "MAKE_DT_INTERVAL(0, 0, 0, CAST(id AS DOUBLE))",
      DayTimeIntervalType(), java.time.Duration.ofSeconds(90)),
    ("decimal_int", "CAST(id AS DECIMAL(9,2))", DecimalType(9, 2), BigDecimal("90.00")),
    ("decimal_long", "CAST(id AS DECIMAL(18,2))", DecimalType(18, 2), BigDecimal("90.00")),
    ("decimal_binary", "CAST(id AS DECIMAL(30,2))", DecimalType(30, 2), BigDecimal("90.00")),
    ("binary", "CAST(LPAD(CAST(id AS STRING), 5, '0') AS BINARY)", BinaryType,
      "00090".getBytes("UTF-8")))

  // Run every key type both without and WITH dictionary encoding. Dictionary encoding is
  // parquet's production default, and it is the case where the phase 1 scratch vectors carry a
  // Dictionary plus dictionaryIds, so each ValueCopier reads through WritableColumnVector's
  // decode branch rather than straight out of the value array.
  for {
    (name, keyExpr, dt, threshold) <- keyTypeCases
    // Two types have no dictionary arm to take, and parquet's own writer factory says why. There is
    // "no dictionary encoding for boolean", and for FIXED_LEN_BYTE_ARRAY, which is what a
    // byte-array DECIMAL maps to, "dictionary encoding was not enabled in PARQUET 1.0", which is
    // the writer version Spark writes by default. Asking for it yields PLAIN, so that arm would
    // be the plain one over again.
    dictionary <-
      if (dt == BooleanType || DecimalType.isByteArrayDecimalType(dt)) Seq(false)
      else Seq(false, true)
    // The byte-array copy and a set's growth go through `putByteArray`, `getBinary` and
    // `reserve`, which off-heap vectors implement apart. So the variable-length types, strings,
    // binaries and byte-array decimals, run off heap too, over a capacity of 4, so a full set's
    // byte child has to grow.
    offHeap <- if (ValueCopier.isVariableLength(dt)) Seq(false, true) else Seq(false)
  } {
    val encoding = (if (dictionary) "dictionary-encoded" else "plain-encoded") +
      (if (offHeap) ", off-heap" else "")
    test(s"key type $name ($encoding): survivors round-trip through the phase 1 accumulators") {
      // TIMESTAMP_MICROS rather than Spark's default INT96, which the reader only accepts with
      // int96AsTimestamp and which is not the INT64 copier branch we want to cover here.
      withSQLConf(SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "TIMESTAMP_MICROS") {
        withTempDir { dir =>
          // Three copies of every value on the dictionary arm, so the writer keeps the dictionary
          // instead of falling back to PLAIN.
          val path = writeKeyParquetFileFromSql(
            dir, keyExpr, dictionary = dictionary, valueCopies = if (dictionary) 3 else 1)
          assert(encodingsOf(path).exists(_.usesDictionary) == dictionary,
            s"$name should be $encoding but parquet used ${encodingsOf(path).mkString(", ")}")
          val bound = GreaterThanOrEqual(
            BoundReference(0, dt, nullable = true), Literal.create(threshold, dt))
          val expected = survivorsViaPlainPath(path, dt, bound)
          assert(expected.nonEmpty && expected.size < 100 * (if (dictionary) 3 else 1),
            s"the $name case should keep some but not all rows; kept ${expected.size}")

          val requested = kvSchema(dt)
          val filter = createFilter(Seq(bound), requested)
          // A copier that fails gives splicing up, and phase 2 then reads the keys plainly, so the
          // rows alone would not show it.
          val ((result, reader), splicingGivenUp) = withLogged(splicingGivenUpOnError) {
            readAllWith(path, Seq("k", "v"), filter, (b, i) => renderValue(b.getRow(i), 0, dt),
              capacity = if (offHeap) 4 else 4096, useOffHeap = offHeap)
          }
          try {
            assert(result == expected,
              s"splicing path disagrees with the plain path for $name ($encoding):\n" +
                s"  splicing: $result\n  plain:    $expected")
            assert(splicingGivenUp == 0, s"every $name survivor must be copied into the buffer")
          } finally {
            reader.close()
          }
        }
      }
    }
  }

  test("TIME key column is supported: isSupportedKeyType admits it and the copier handles it") {
    // This is a regression test. TimeType is an AtomicType that passes every planning-time gate
    // (it is batch-readable and XxHash64 hashes it, so InjectRuntimeFilter will build a bloom on a
    // TIME join key), so a key-type whitelist that omitted it would fail the task at reader init.
    assert(ParquetStorageFilter.isSupportedKeyType(TimeType(6)),
      "TIME must be an eligible storage-filter key type")
    withTempDir { dir =>
      val times = (1 to 100).map(i => LocalTime.ofSecondOfDay(i.toLong))
      val path = writeKeyParquetFile(dir, times, rowGroupSize = 256L)
      val dt = TimeType(6)
      val bound = GreaterThanOrEqual(
        BoundReference(0, dt, nullable = true),
        Literal.create(LocalTime.ofSecondOfDay(90L), dt))
      val expected = survivorsViaPlainPath(path, dt, bound)
      assert(expected.size == 11, s"expected the last 11 of 100 TIME keys; got ${expected.size}")

      val requested = kvSchema(dt)
      val filter = createFilter(Seq(bound), requested)
      val (result, reader) =
        readAllWith(path, Seq("k", "v"), filter, (b, i) => renderValue(b.getRow(i), 0, dt))
      try {
        assert(result == expected, s"got $result; expected $expected")
      } finally {
        reader.close()
      }
    }
  }

  test("isSupportedKeyType covers exactly the types the reader can copy") {
    // What FileSourceStrategy offers, what ParquetStorageFilter.create admits and what the reader
    // can copy are one list, because isSupportedKeyType answers from ValueCopier. Both are asserted
    // here. A type the copier has no case for would be a task failure rather than a planning-time
    // rejection, and the delegation is what rules that out.
    val supported: Seq[DataType] = Seq(
      BooleanType, ByteType, ShortType, IntegerType, LongType, FloatType, DoubleType,
      DecimalType(9, 2), DecimalType(18, 2), DecimalType(30, 2), DateType, TimestampType,
      TimestampNTZType, TimeType(6), YearMonthIntervalType(), DayTimeIntervalType(),
      StringType, VarcharType(10), CharType(10), BinaryType)
    supported.foreach { dt =>
      assert(ParquetStorageFilter.isSupportedKeyType(dt), s"$dt should be a supported key type")
      // Throws for a type it has no copier for.
      ValueCopier.forType(dt)
    }
    // Atomic but with no primitive Parquet leaf to accumulate into, plus the non-atomic types.
    val unsupported: Seq[DataType] = Seq(
      VariantType, NullType, ArrayType(IntegerType), MapType(IntegerType, IntegerType),
      new StructType().add("a", IntegerType))
    unsupported.foreach { dt =>
      assert(!ParquetStorageFilter.isSupportedKeyType(dt),
        s"$dt should NOT be a supported key type")
      val e = intercept[SparkException](ValueCopier.forType(dt))
      assert(e.isInternalError && !DataSourceUtils.shouldIgnoreCorruptFileException(e,
          skipUpgradeErrors = false),
        s"an unsupported key type is the reader's bug, which must fail loudly; got $e")
    }
  }

  // ----- Null keys, multiple keys, partition columns, off-heap, row-at-a-time -----

  test("nullable key column: surviving null keys are copied through as nulls") {
    // The predicate deliberately accepts nulls, so appendSurvivorRowToAccumulators must take its
    // dst.putNull branch. Every other test uses a non-nullable key, leaving that branch dead.
    withTempDir { dir =>
      val path = writeKeyParquetFileFromSql(
        dir, "CASE WHEN id % 10 = 0 THEN NULL ELSE id END")
      val ref = BoundReference(0, LongType, nullable = true)
      val bound = Or(IsNull(ref), GreaterThanOrEqual(ref, Literal(90L)))
      val expected = survivorsViaPlainPath(path, LongType, bound)
      assert(expected.count(_ == "null") == 10, s"expected 10 null keys; got $expected")

      val requested = kvSchema()
      val filter = createFilter(Seq(bound), requested)
      val (result, reader) =
        readAllWith(path, Seq("k", "v"), filter, (b, i) => renderValue(b.getRow(i), 0, LongType))
      try {
        assert(result == expected, s"got $result; expected $expected")
      } finally {
        reader.close()
      }
    }
  }

  test("two storage filters on two key columns are both applied") {
    // The filters are ANDed into one predicate over the key columns of both.
    withTempDir { dir =>
      val df = spark.range(0, 400).selectExpr(
        "id AS k", "(id * 7) % 400 AS k2", "CAST(id AS STRING) AS v")
      val path = writeSingleParquetFile(dir, df, rowGroupSize = 64 * 1024L, pageSize = Some(512L))
      val schema = StructType(Seq(StructField("k", LongType), StructField("k2", LongType),
        StructField("v", StringType)))
      val storageFilters = Seq(
        GreaterThanOrEqual(BoundReference(0, LongType, nullable = true), Literal(100L)),
        LessThan(BoundReference(1, LongType, nullable = true), Literal(200L)))
      val (result, reader) = readAllWith(path, Seq("k", "k2", "v"),
        createFilter(storageFilters, schema),
        (b, i) => (b.column(0).getLong(i), b.column(1).getLong(i), b.column(2).getUTF8String(i)
          .toString), capacity = 16)
      try {
        val expected = (0L until 400L).map(i => (i, (i * 7) % 400, i.toString))
          .filter { case (k, k2, _) => k >= 100L && k2 < 200L }
        assert(result == expected, s"got ${result.size} rows, expected ${expected.size}")
      } finally {
        reader.close()
      }
    }
  }

  test("key ordinals collected out of order still pair with the right batch slots") {
    // `ParquetStorageFilter.create` sorts the ordinals it collects, which fixes the key row's
    // layout. The reader pairs each key column's batch slot with its key-row position, so nothing
    // depends on that order. Every other fixture mentions its keys in column order, and production
    // does not promise that, since the conjuncts arrive in `afterScanFilters` order, which follows
    // the join. So this has two key columns mentioned the other way round, and asserts both the
    // sorted layout and that every key still comes back with its own row.
    withTempDir { dir =>
      val path = writeSingleParquetFile(dir,
        spark.range(1, 201).selectExpr("id AS a", "id * 2 AS b", "CONCAT('v_', id) AS c"), 256L)

      // a >= 100 AND b <= 300, written so that `b` (ordinal 1) is collected first.
      val bound = And(
        LessThanOrEqual(BoundReference(1, LongType, nullable = true), Literal(300L)),
        keyAtLeast(100L))
      val requested = StructType(Seq(
        StructField("a", LongType, nullable = true),
        StructField("b", LongType, nullable = true),
        StructField("c", StringType, nullable = true)))
      val filter = createFilter(Seq(bound), requested)
      assert(filter.keyColumnIndices.toSeq == Seq(0, 1),
        s"key ordinals must come out ascending; got ${filter.keyColumnIndices.toSeq}")

      val (result, reader) = readAllWith(path, Seq("a", "b", "c"), filter,
        (b, i) => (b.column(0).getLong(i), b.column(1).getLong(i),
          b.column(2).getUTF8String(i).toString))
      try {
        val expected = (100L to 150L).map(i => (i, i * 2, s"v_$i"))
        assert(result == expected,
          s"expected a in [100,150] with b and c aligned; got ${result.take(5)} (${result.size})")
      } finally {
        reader.close()
      }
    }
  }

  test("partition columns are preserved alongside spliced key columns") {
    // The emit path rewrites the key slots alone, and a partition slot is not one of them. It sits
    // past the data columns and must keep the constant vector `initBatch` populated for it.
    withTempDir { dir =>
      val rows = (1L to 200L).map(i => (i, s"v_$i"))
      val path = writeParquetFile(dir, rows, rowGroupSize = 256L)
      val filter = keyAtLeastFilter(195L)
      val partitionColumns = new StructType().add("p", IntegerType)
      val (result, reader) = readAllWith(
        path, Seq("k", "v"), filter,
        (b, i) => (b.column(0).getLong(i), b.column(2).getInt(i)),
        partitionColumns = partitionColumns,
        partitionValues = InternalRow(7))
      try {
        assert(result.map(_._1) == (195L to 200L),
          s"expected keys 195..200; got ${result.map(_._1)}")
        assert(result.forall(_._2 == 7),
          s"every row should carry partition value 7; got ${result.map(_._2).distinct}")
      } finally {
        reader.close()
      }
    }
  }

  Seq(false, true).foreach { useOffHeap =>
    val mode = if (useOffHeap) "off-heap" else "on-heap"
    test(s"$mode vectors: multi-batch emit closes and reallocates survivor vectors correctly") {
      // Off-heap is where the close/free hazards actually bite. OffHeapColumnVector.close() frees
      // the native buffer, so a read after close is a crash rather than stale data. A second close
      // is harmless, since close() zeroes the addresses it freed. capacity = 16 over 71 survivors
      // forces 5 emits, each closing the previous emit's dequeued key vectors. The other 29 rows
      // are what makes a declining reader fail this.
      withTempDir { dir =>
        val path = writeKeyParquetFileFromSql(dir, "id", n = 100L, rowGroupSize = 64 * 1024L)
        val bound = keyAtLeast(30L)
        val requested = kvSchema()
        val filter = createFilter(Seq(bound), requested)
        val (result, reader) = readAllWith(
          path, Seq("k", "v"), filter, (b, i) => b.column(0).getLong(i),
          capacity = 16, useOffHeap = useOffHeap)
        try {
          assert(result == (30L to 100L),
            s"expected the 71 surviving keys in order; got ${result.size} rows")
        } finally {
          reader.close()
        }
      }
    }
  }

  test("row-at-a-time path: nextKeyValue re-fetches the spliced batch per row") {
    // One ColumnarBatch is handed out for the whole read and its key slots are rewritten per
    // batch, so a consumer holding on to an earlier getCurrentValue() would read the wrong
    // vectors. Drives the non-columnar contract with
    // a capacity small enough to span several batches.
    withTempDir { dir =>
      val rows = (1L to 200L).map(i => (i, s"v_$i"))
      val path = writeParquetFile(dir, rows, rowGroupSize = 256L)
      val filter = keyAtLeastFilter(100L)
      val reader = new LateMaterializationParquetRecordReader(false, 8, filter)
      try {
        reader.initialize(path, Seq("k", "v").asJava)
        reader.initBatch(new StructType(), null)
        val collected = mutable.ArrayBuffer[(Long, String)]()
        while (reader.nextKeyValue()) {
          val row = reader.getCurrentValue().asInstanceOf[InternalRow]
          collected += ((row.getLong(0), row.getString(1)))
        }
        assert(collected.toSeq == rows.filter(_._1 >= 100L),
          s"expected keys 100..200 row by row; got ${collected.size} rows")
      } finally {
        reader.close()
      }
    }
  }

  // ----- Schema evolution, a column missing from the physical file -----

  test("non-key column missing from a file: the evolved table reads and credits avoided bytes") {
    // Schema evolution end to end, with the non-key column rather than the key missing from the
    // older file. The clipped requested schema keeps the missing column, which the byte walks skip
    // by themselves, since they go over the block's chunks and the older file has no chunk for it.
    // What this pins is that such a read returns the right rows and still credits a saving.
    withTempDir { dir =>
      val base = new File(dir, "merged").getAbsolutePath
      // The older file has (k, v), the newer one (k, v, w).
      (1L to 200L).map(i => (i, s"v_$i")).toDF("k", "v")
        .repartition(1)
        .write
        .option(ParquetOutputFormat.BLOCK_SIZE, 256L)
        .option(ParquetOutputFormat.ENABLE_DICTIONARY, "false")
        .mode("append")
        .parquet(base)
      (201L to 400L).map(i => (i, s"v_$i", i * 2)).toDF("k", "v", "w")
        .repartition(1)
        .write
        .option(ParquetOutputFormat.BLOCK_SIZE, 256L)
        .option(ParquetOutputFormat.ENABLE_DICTIONARY, "false")
        .mode("append")
        .parquet(base)

      withSQLConf(SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true") {
        val df = spark.read.option("mergeSchema", "true").parquet(base).select("k", "v", "w")
        // Keeps rows from BOTH files, so the older one (where `w` is missing) is really read, and
        // drops the leading row groups of the older file so the skip path is exercised there too.
        val withSF = scanWithStorageFilter(df, threshold = 150L)

        val collected = collectRows(withSF)
          .map(r => (r.getLong(0), r.getString(1), if (r.isNullAt(2)) None else Some(r.getLong(2))))
          .toSeq.sorted
        val expected = (150L to 200L).map(i => (i, s"v_$i", None)) ++
          (201L to 400L).map(i => (i, s"v_$i", Some(i * 2)))
        assert(collected == expected,
          s"expected ${expected.size} rows across both schemas; got ${collected.size}")

        // A positive total says the byte walks ran over the older file's row groups as well.
        // Asserting non-negativity would prove nothing. `SQLMetric.add` drops a negative and the
        // value cannot go below zero.
        val bytesRg = withSF.metrics(StorageFilterMetrics.BYTES_AVOIDED_BY_ROW_GROUP)
        val bytesPf =
          withSF.metrics(StorageFilterMetrics.BYTES_AVOIDED_BY_PAGE_FILTERING)
        assert(bytesRg.value + bytesPf.value > 0,
          s"the walk must credit some avoided bytes; got rg=${bytesRg.value} pf=${bytesPf.value}")
      }
    }
  }

  // ----- Explain output -----

  test("StorageFilters shows up in the scan description only when the scan has storage filters") {
    // `simpleString` renders every metadata entry verbatim, so an unconditional entry would append
    // `StorageFilters: []` to every file-scan explain line and churn the explain golden files.
    withTempDir { dir =>
      val rows = (1L to 20L).map(i => (i, s"v_$i"))
      val path = writeParquetFile(dir, rows)
      val scan = scanOf(spark.read.parquet(path).select("k", "v").queryExecution.executedPlan)
      assert(!scan.simpleString(100).contains("StorageFilters"),
        s"a scan with no storage filters must not mention them: ${scan.simpleString(100)}")

      val keyAttr = scan.output.find(_.name == "k").get
      val withSF = scan.copy(storageFilters = Seq(GreaterThanOrEqual(keyAttr, Literal(5L))))
      assert(withSF.simpleString(100).contains("StorageFilters"),
        s"a scan with storage filters must mention them: ${withSF.simpleString(100)}")
    }
  }

  // ----- Missing KEY column end to end (schema evolution) -----

  // Builds a parquet table whose older file predates a later ADD COLUMN, so that column is missing
  // from that file. `addColumnClause` is spliced into the ALTER, e.g. "k BIGINT DEFAULT 7".
  private def withEvolvedKeyTable(addColumnClause: String)(body: String => Unit): Unit = {
    withTable("evolved") {
      spark.sql("CREATE TABLE evolved (id BIGINT) USING parquet")
      spark.sql("INSERT INTO evolved VALUES (1), (2), (3)")
      spark.sql(s"ALTER TABLE evolved ADD COLUMN $addColumnClause")
      spark.sql("INSERT INTO evolved VALUES (4, 40), (5, 50)")
      body("evolved")
    }
  }

  // Attaches `storageFilters` to the scan of `SELECT id, k FROM <table>` and collects the result.
  private def collectWithStorageFilterOnKey(
      table: String,
      buildFilter: Attribute => Expression): Seq[(Long, Option[Long])] =
    scanWithStorageFilterOnKey(table, buildFilter)._2

  // As above, and also returns the scan, whose metrics the caller can then read. The rows come
  // back sorted, so a row returned twice shows.
  private def scanWithStorageFilterOnKey(
      table: String,
      buildFilter: Attribute => Expression): (FileSourceScanExec, Seq[(Long, Option[Long])]) = {
    val withSF = withStorageFilters(spark.sql(s"SELECT id, k FROM $table")) { attr =>
      Seq(buildFilter(attr("k")))
    }
    // Executing the scan directly bypasses the Project that would reorder to the SELECT order, so
    // rows arrive in the scan's own order, the relation's dataSchema order and not the SELECT's.
    // Resolve positions by name rather than assuming they line up.
    val idPos = withSF.output.indexWhere(_.name == "id")
    val kPos = withSF.output.indexWhere(_.name == "k")
    val collected = collectRows(withSF)
      .map(r => (r.getLong(idPos), if (r.isNullAt(kPos)) None else Some(r.getLong(kPos))))
      .toSeq.sorted
    (withSF, collected)
  }

  test("all keys missing: an error on the constant reads the file rather than skipping it") {
    // A file with none of the filter's key columns makes the predicate constant over it, so the
    // reader decides once, from the values `initBatch` materialized for those columns. That
    // evaluation can throw exactly as a row's value can. Here the older file's `k` reads as its
    // DEFAULT, which is not a number, and the cast fails under ANSI. Failing open reads the file
    // the way a plain scan would, so its rows survive. Skipping it would lose them, and rethrowing
    // would fail a query a plain read answers.
    withSQLConf(
        SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true",
        SQLConf.ENABLE_DEFAULT_COLUMNS.key -> "true",
        SQLConf.ANSI_ENABLED.key -> "true") {
      withTable("evolved") {
        spark.sql("CREATE TABLE evolved (id BIGINT) USING parquet")
        spark.sql("INSERT INTO evolved VALUES (1), (2), (3)")
        spark.sql("ALTER TABLE evolved ADD COLUMN k STRING DEFAULT 'not-a-number'")
        spark.sql("INSERT INTO evolved VALUES (4, '40'), (5, '50')")
        val withSF = withStorageFilters(spark.sql("SELECT id, k FROM evolved")) { attr =>
          Seq(GreaterThanOrEqual(Cast(attr("k"), LongType), Literal(1L)))
        }
        val idPos = withSF.output.indexWhere(_.name == "id")
        val ids = collectRows(withSF).map(_.getLong(idPos)).toSeq.sorted
        assert(ids == Seq(1L, 2L, 3L, 4L, 5L),
          s"the older file must fail open and the newer one pass the cast; got $ids")
      }
    }
  }

  test("all keys missing: a checked exception on the constant reads the file") {
    // The constant evaluation fails open under the same rule as a row's, a checked exception
    // included. The older file's `k` reads as its DEFAULT 7, which the key expression throws on,
    // so that file must be read the way a plain scan would. The newer file's keys evaluate
    // normally and are rejected, since no Filter runs above this scan.
    withSQLConf(
        SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true",
        SQLConf.ENABLE_DEFAULT_COLUMNS.key -> "true") {
      withEvolvedKeyTable("k BIGINT DEFAULT 7") { table =>
        val collected = collectWithStorageFilterOnKey(
          table, k => GreaterThanOrEqual(OnKey(k, at = 7L, error = new SparkException(_)),
            Literal(100L)))
        assert(collected == Seq((1L, Some(7L)), (2L, Some(7L)), (3L, Some(7L))),
          s"the older file must fail open and the newer one be filtered; got $collected")
      }
    }
  }

  test("a file with none of the projected non-key columns is read plainly") {
    // The clipped requested schema keeps a column the file does not have, so a projected non-key
    // column added after the older file was written still looks like something for phase 2 to
    // read. Phase 2 reads nothing for it, so for that file the filter could only add cost, and the
    // reader declines it there. With no Filter above this scan, the older file's rows come back
    // unfiltered while the newer file's are still filtered.
    withSQLConf(SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true") {
      withTable("evolved_value") {
        spark.sql("CREATE TABLE evolved_value (k BIGINT, v STRING) USING parquet")
        spark.sql("INSERT INTO evolved_value VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        spark.sql("ALTER TABLE evolved_value ADD COLUMN w STRING")
        spark.sql("INSERT INTO evolved_value VALUES (4, 'd', 'x'), (5, 'e', 'y')")
        val withSF =
          scanWithStorageFilter(spark.sql("SELECT k, w FROM evolved_value"), threshold = 5L)
        val kPos = withSF.output.indexWhere(_.name == "k")
        val keys = collectRows(withSF).map(_.getLong(kPos)).toSeq.sorted
        assert(keys == Seq(1L, 2L, 3L, 5L),
          s"the older file must be read unfiltered and the newer one filtered; got $keys")
      }
    }
  }

  test("a file with none of a projected struct's requested fields is read plainly") {
    // Under the legacy returnNullStructIfAllFieldsMissing, the clipped schema keeps a struct none
    // of whose requested fields the file has, and adds no field it has, so phase 2 would read
    // nothing for it. Only the struct's leaves are missing columns, not the struct, so the reader
    // asks the file schema about every non-key leaf. The filter rejects every row, so a declined
    // file comes back whole and one that is not comes back empty.
    withTempDir { dir =>
      val path = writeSingleParquetFile(dir,
        spark.range(0, 20).selectExpr("id AS k", "named_struct('a', CAST(id AS INT)) AS s"),
        rowGroupSize = 64 * 1024L)
      val schema =
        new StructType().add("k", LongType).add("s", new StructType().add("b", IntegerType))
      val storageFilters = Seq(keyAtLeast(1000L))
      withSQLConf(SQLConf.LEGACY_PARQUET_RETURN_NULL_STRUCT_IF_ALL_FIELDS_MISSING.key -> "true") {
        val keys = readLongs(formatReader(schema, Nil, storageFilters), path, ordinal = 0)
        assert(keys == (0L until 20L), s"the file must be read plainly; got ${keys.size} rows")
      }
    }
  }

  test("missing key column with an existence DEFAULT is filtered on the default, not on null") {
    // The older file has no `k`, so the reader materializes k = 7 for its rows. The predicate must
    // be evaluated against 7, which keeps the file. Evaluating it against null yields null, which
    // is not true, so the whole older file would be skipped and its rows lost.
    withSQLConf(
        SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true",
        SQLConf.ENABLE_DEFAULT_COLUMNS.key -> "true") {
      withEvolvedKeyTable("k BIGINT DEFAULT 7") { table =>
        val collected = collectWithStorageFilterOnKey(
          table, k => GreaterThanOrEqual(k, Literal(5L)))
        // k reads as 7 for the old rows (7 >= 5, kept) and as 40/50 for the new ones.
        val expected: Seq[(Long, Option[Long])] =
          Seq((1L, Some(7L)), (2L, Some(7L)), (3L, Some(7L)), (4L, Some(40L)), (5L, Some(50L)))
        assert(collected == expected, s"got $collected; expected $expected")
      }
    }
  }

  test("missing key column with an existence DEFAULT that fails the filter skips the older file") {
    // Mirror image of the previous test. The default does NOT satisfy the predicate, so the older
    // file must be skipped in full while the newer file is still filtered normally.
    withSQLConf(
        SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true",
        SQLConf.ENABLE_DEFAULT_COLUMNS.key -> "true") {
      withEvolvedKeyTable("k BIGINT DEFAULT 7") { table =>
        val (scan, collected) = scanWithStorageFilterOnKey(
          table, k => GreaterThanOrEqual(k, Literal(30L)))
        val expected: Seq[(Long, Option[Long])] = Seq((4L, Some(40L)), (5L, Some(50L)))
        assert(collected == expected, s"got $collected; expected $expected")
        // Rejecting a file whole is its own metric path, which walks every one of its row groups
        // rather than going through the per-row-group loop. Nothing else asserts that walk, so it
        // could report zero and only the rows above would notice.
        def metric(name: String): Long = scan.metrics(name).value
        assert(metric(StorageFilterMetrics.ROW_GROUPS_SKIPPED) >= 1,
          "the older file's row groups count as skipped")
        assert(metric(StorageFilterMetrics.ROWS_EXCLUDED_BY_ROW_GROUP) == 3,
          "and all three of its rows as excluded by a row group, got " +
            metric(StorageFilterMetrics.ROWS_EXCLUDED_BY_ROW_GROUP))
        assert(metric(StorageFilterMetrics.BYTES_AVOIDED_BY_ROW_GROUP) > 0,
          "and its projected bytes as avoided")
      }
    }
  }

  test("missing key column with no DEFAULT reads as null and the predicate decides on null") {
    // Without a DEFAULT the column really does read as null, so a null-rejecting predicate skips
    // the older file and a null-accepting one keeps it. Both directions are checked so the test
    // pins the semantics rather than just one outcome.
    withSQLConf(SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true") {
      withEvolvedKeyTable("k BIGINT") { table =>
        val rejectsNull = collectWithStorageFilterOnKey(
          table, k => GreaterThanOrEqual(k, Literal(5L)))
        assert(rejectsNull == Seq((4L, Some(40L)), (5L, Some(50L))),
          s"a null-rejecting predicate should drop the older file; got $rejectsNull")

        val acceptsNull = collectWithStorageFilterOnKey(
          table, k => Or(IsNull(k), GreaterThanOrEqual(k, Literal(45L))))
        val expected: Seq[(Long, Option[Long])] =
          Seq((1L, None), (2L, None), (3L, None), (5L, Some(50L)))
        assert(acceptsNull == expected,
          s"a null-accepting predicate should keep the older file; got $acceptsNull")
      }
    }
  }

  // ----- Metadata columns and complex non-key columns -----

  test("_metadata.row_index is correct alongside a spliced key column") {
    // The row-index slot is a synthetic non-key slot fed by ParquetRowIndexUtil from the phase-2
    // PageReadStore. It must report absolute row indexes within the file, not positions within the
    // filtered batch.
    withTempDir { dir =>
      val rows = (1L to 200L).map(i => (i, s"v_$i"))
      val path = writeParquetFile(dir, rows, rowGroupSize = 256L)
      withSQLConf(SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true") {
        val df = spark.read.parquet(path).select(
          col("k"), col("v"), col("_metadata.row_index").as("ri"))
        val withSF = scanWithStorageFilter(df, threshold = 150L)
        val collected = collectRows(withSF).map(r => (r.getLong(0), r.getLong(2))).toSeq.sorted
        // Rows were written in ascending k order in a single file, so row_index == k - 1.
        val expected = (150L to 200L).map(k => (k, k - 1))
        assert(collected == expected,
          s"row_index must be the absolute index in the file; got ${collected.take(5)}")
      }
    }
  }

  test("repeated non-key columns line up with scattered survivors") {
    // Phase 2 hands every leaf its ranges, so an array, a map and an array of structs are read
    // with rows skipped inside their pages. A wrong skip would pair a key with another row's
    // values, which the post-scan Filter cannot catch.
    withTempDir { dir =>
      val df = spark.range(0, 600).selectExpr("id AS k",
        "sequence(0, CAST(id % 4 AS INT)) AS arr",
        "map(CAST(id AS STRING), CAST(id AS INT)) AS m",
        "array(named_struct('a', CAST(id AS INT)), named_struct('a', CAST(-id AS INT))) AS arrs")
      val path = writeSingleParquetFile(dir, df, rowGroupSize = 64 * 1024L, pageSize = Some(256L))
      val toScala = CatalystTypeConverters.createToScalaConverter(df.schema)
      def extract(b: ColumnarBatch, i: Int): Any = toScala(b.getRow(i))
      val columns = df.schema.fieldNames.toSeq
      val (all, plainReader) = readAllWith(path, columns, null, extract, capacity = 16)
      plainReader.close()
      val everyThirdRow = EqualTo(
        Remainder(BoundReference(0, LongType, nullable = true), Literal(3L)), Literal(0L))
      val (result, reader) = readAllWith(path, columns,
        createFilter(Seq(everyThirdRow), df.schema), extract, capacity = 16)
      try {
        val expected = all.filter(_.asInstanceOf[Row].getLong(0) % 3 == 0)
        assert(expected.size == 200, s"the plain read must see every row; got ${all.size}")
        assert(result == expected, s"got ${result.take(3)}")
      } finally {
        reader.close()
      }
    }
  }

  test("complex non-key column is assembled correctly under splicing") {
    // Phase 2 reads non-key columns through initColumnReader's recursion and cv.assemble(); a
    // struct column exercises both, which a flat projection never does.
    withTempDir { dir =>
      val outDir = new File(dir, "structs").getAbsolutePath
      spark.range(1, 201)
        .selectExpr("id AS k", "named_struct('a', CAST(id AS INT), 'b', CONCAT('s_', id)) AS s")
        .repartition(1)
        .write
        .option(ParquetOutputFormat.BLOCK_SIZE, 256L)
        .parquet(outDir)
      withSQLConf(SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true") {
        val withSF =
          scanWithStorageFilter(spark.read.parquet(outDir).select("k", "s"), threshold = 195L)
        val collected = collectRows(withSF)
          .map { r =>
            val s = r.getStruct(1, 2)
            (r.getLong(0), s.getInt(0), s.getString(1))
          }.toSeq.sorted
        val expected = (195L to 200L).map(k => (k, k.toInt, s"s_$k"))
        assert(collected == expected, s"got $collected; expected $expected")
      }
    }
  }

  test("a storage filter binds to the right column with partition and metadata columns in output") {
    // `preparedStorageFilters` binds the filter's references against `output.take(requiredSchema
    // .length)`, and `output` is the data columns, then the generated metadata columns, then the
    // partition columns, then the constant metadata ones. A projection carrying all four is where a
    // wrong prefix would bind the predicate to another column and drop rows the filter keeps, which
    // the post-scan Filter cannot put back. The file's first column `a` is not projected, so the
    // key sits at a different position in the relation's data schema than in the scan's.
    withTempDir { dir =>
      val outDir = new File(dir, "parted").getAbsolutePath
      spark.range(1, 201)
        .selectExpr("id * 7 AS a", "id AS k", "CONCAT('v_', id) AS v", "CAST(id % 3 AS INT) AS p")
        .repartition(1)
        .write
        .partitionBy("p")
        .option(ParquetOutputFormat.BLOCK_SIZE, 256L)
        .parquet(outDir)
      withSQLConf(SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true") {
        val df = spark.read.parquet(outDir).select(
          col("k"), col("v"), col("p"),
          col("_metadata.row_index").as("ri"), col("_metadata.file_size").as("fs"))
        val withSF = scanWithStorageFilter(df, threshold = 150L)
        // The assumption the binding rests on, stated where a change to `output` would break it.
        assert(withSF.output.take(withSF.requiredSchema.length).map(_.name) ==
          withSF.requiredSchema.fieldNames.toSeq,
          s"the scan's leading attributes must be its data columns; got " +
            s"${withSF.output.map(_.name)}")
        val kPos = withSF.output.indexWhere(_.name == "k")
        val pPos = withSF.output.indexWhere(_.name == "p")
        def collectAll(plan: SparkPlan): Seq[Seq[Any]] =
          collectRows(plan).map(_.toSeq(plan.output.map(_.dataType))).toSeq
            .sortBy(_(kPos).asInstanceOf[Long])
        val filtered = collectAll(withSF)
        // The same scan without the filter is the oracle, so the row indexes and file sizes come
        // from the read rather than from arithmetic over how the partitions were written.
        val expected = collectAll(withSF.copy(storageFilters = Nil))
          .filter(_(kPos).asInstanceOf[Long] >= 150L)
        assert(filtered == expected,
          s"expected ${expected.size} rows with their own partition and metadata values; " +
            s"got ${filtered.size}")
        assert(filtered.map(_(pPos)).distinct.size == 3,
          s"every partition value must still be represented; got ${filtered.map(_(pPos)).distinct}")
      }
    }
  }

  // ----- Planner gates -----

  test("supportsStorageFilter is what decides, and a subclass answers false") {
    // The planner asks the format rather than testing its class, so the expression shapes and the
    // column types a reader can evaluate stay in its own package. A ParquetFileFormat subclass
    // still answers false. It may customize reading by overriding buildReaderWithPartitionValues,
    // and a scan with storage filters routes through buildReaderWithStorageFilters instead, which
    // would bypass whatever the subclass does.
    //
    // This hook answers about shapes and types alone. Whether the conjunct is deterministic and
    // whether its references are projected columns of this scan are plan-visible, so they stay with
    // the planner; `FileSourceStrategy leaves a non-deterministic bloom in the post-scan Filter`
    // covers that half.
    val format = new ParquetFileFormat()
    val subclass = new ParquetFileFormat() {}
    val bloom = BloomFilterMightContain(
      Literal.create(null, BinaryType),
      XxHash64(Seq(AttributeReference("k", LongType)()), 42L))
    val onVariant = BloomFilterMightContain(
      Literal.create(null, BinaryType),
      XxHash64(Seq(AttributeReference("v", VariantType)()), 42L))
    // A cast key is supported. In ANSI mode it can throw on a row an earlier conjunct would have
    // dropped, and the reader handles that where it arises, by giving the filter up for the row
    // group. Declining here instead would also decline every widening cast, which is what type
    // coercion inserts for a join between an int and a bigint column.
    val onCast = BloomFilterMightContain(
      Literal.create(null, BinaryType),
      XxHash64(Seq(Cast(AttributeReference("s", StringType)(), LongType)), 42L))

    // The conf is read in the format rather than in the planner, and it is the per-scan question
    // that carries it, asked once before anything per conjunct.
    assert(!format.supportsStorageFilterPushdown(spark), "the feature is off with the conf off")
    withSQLConf(SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true") {
      assert(format.supportsStorageFilterPushdown(spark), "and on with it on")
      assert(!subclass.supportsStorageFilterPushdown(spark), "a subclass must not claim support")
      assert(format.supportsStorageFilter(bloom), "a plain bloom on a long key is supported")
      // Not a bloom at all, and a bloom on a type the value copier has no branch for.
      assert(!format.supportsStorageFilter(Literal.TrueLiteral))
      assert(!format.supportsStorageFilter(onVariant), "VariantType has no primitive Parquet leaf")
      assert(format.supportsStorageFilter(onCast),
        "a cast key is pushed, and an evaluation error gives the row group up")
      // And the default is no support at all.
      assert(!new NoStorageFilterFileFormat().supportsStorageFilter(bloom))
    }
  }


  test("bloom stays in the post-scan Filter when the vectorized reader is unavailable") {
    // The rows are right either way, since the bloom stays in the post-scan Filter. What this gate
    // saves is offering the scan a filter its reader cannot apply.
    withBloomFilterTables {
      withSQLConf(
          SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true",
          SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val (plan, _) = runBloomFilterJoin()
        assert(countBloomFiltersInStorageFilters(plan) == 0,
          s"no bloom should be extracted when the vectorized reader is off.\nPlan:\n$plan")
        assert(countBloomFiltersInPostScanFilters(plan) >= 1,
          s"the bloom must remain as a post-scan FilterExec.\nPlan:\n$plan")
      }
    }
  }

  test("a scan reads plainly when the vectorized reader is disabled after planning") {
    // preparedStorageFilters deliberately does not re-check the conf. The reader then cannot honor
    // the filter, and since the post-scan Filter keeps it, not honoring it is a slower read rather
    // than a wrong one. Every row of the file comes back from the scan.
    withTempDir { dir =>
      val rows = (1L to 50L).map(i => (i, s"v_$i"))
      val path = writeParquetFile(dir, rows)
      val withSF = withSQLConf(SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true") {
        scanWithStorageFilter(path, threshold = 25L)
      }
      withSQLConf(SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false") {
        val keys = executePlanCollect(withSF).map(_._1).toSeq.sorted
        assert(keys == (1L to 50L),
          s"the filter is a hint, so an unfiltered read is expected; got ${keys.size} rows")
      }
    }
  }

  test("a file format without storage-filter support declines rather than delegating") {
    // The default `FileFormat.buildReaderWithStorageFilters` answers None, and the caller falls
    // back to the ordinary builder. That is what keeps the two builders from being able to call
    // each other, and declining is safe because the post-scan Filter still holds the conjunct.
    val storageFilters = Seq(keyAtLeast(1L))
    val declined = new NoStorageFilterFileFormat().buildReaderWithStorageFilters(
      spark, new StructType(), new StructType(), new StructType(), Nil, storageFilters,
      Map.empty, new Configuration(), Map.empty)
    assert(declined.isEmpty, "the default must not build a reader of its own")
    assert(!new NoStorageFilterFileFormat().supportsStorageFilterPushdown(spark),
      "and it must not claim support either")
  }

  test("a scan whose format declines falls back to the ordinary reader and returns every row") {
    // The check above is that the default answers None. This is the other half, that `inputRDD`
    // then builds the ordinary reader and the scan still produces its rows. A `ParquetFileFormat`
    // subclass is the shape that reaches it, since it inherits the override and declines by class,
    // and its ordinary builder is the one an extension would have customized.
    withTempDir { dir =>
      val rows = (1L to 200L).map(i => (i, s"v_$i"))
      val path = writeParquetFile(dir, rows, rowGroupSize = 256L)
      withSQLConf(SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true") {
        val withSF = scanWithStorageFilter(path, threshold = 195L)
        val declining = withSF.copy(
          relation = withSF.relation.copy(fileFormat = new ParquetFileFormat() {})(spark))
        val collected = executePlanCollect(declining).toSeq.sorted
        assert(collected == rows,
          s"a declining format reads the file plainly; got ${collected.size} of ${rows.size} rows")
      }
    }
  }

  Seq(false, true).foreach { aqe =>
    test(s"FileSourceStrategy extraction preserves query results (AQE = $aqe)") {
      // AQE is on by default in production, and it is where the bloom subquery is planned by
      // PlanAdaptiveSubqueries rather than PlanSubqueries, which is the path
      // preparedStorageFilters' ScalarSubquery materialization depends on.
      withBloomFilterTables {
        val baseConf = Map(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString)
        def run(pushdown: Boolean): (Int, Seq[(Long, Long)], Long) = withSQLConf(
            (baseConf +
              (SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> pushdown.toString)).toSeq: _*
          ) {
          val (plan, rows) = runBloomFilterJoin()
          val excluded = rowsExcludedByStorageFilters(plan)
          (countBloomFiltersInStorageFilters(plan),
            rows.map(r => (r.getLong(0), r.getLong(1))).toSeq.sorted, excluded)
        }
        val (offFilters, off, _) = run(false)
        val (onFilters, on, excluded) = run(true)
        assert(on == off, s"results differ between conf-on and conf-off: on=$on off=$off")
        assert(on.nonEmpty, "the join should return rows, otherwise this proves nothing")
        // Equal results are guaranteed by the post-scan Filter whether or not the scan applied the
        // filter, so they alone would not notice AQE dropping it on the way to the final plan.
        assert(offFilters == 0 && onFilters == 1,
          s"the scan must carry the filter with the conf on and not with it off; " +
            s"got on=$onFilters off=$offFilters")
        // Nor would the filter count notice the reader declining it, which the metrics do.
        assert(excluded > 0, s"the reader must have excluded rows; the metrics say $excluded")
      }
    }
  }

  test("canonicalization keeps a storage-filter scan distinct from a plain one") {
    // storageFilters is in doCanonicalize and in the case class equality, which is what stops
    // exchange and subquery reuse from serving one scan's result to the other. Reuse compares
    // canonicalized plans, so a scan that filters must not match a plain scan of the same file, and
    // two scans carrying the same filter must still match.
    withTempDir { dir =>
      val rows = (1L to 50L).map(i => (i, s"v_$i"))
      val path = writeParquetFile(dir, rows)
      withSQLConf(SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true") {
        val withSF = scanWithStorageFilter(path, threshold = 25L)
        val plain = withSF.copy(storageFilters = Nil)
        assert(withSF != plain, "case class equality must take storageFilters into account")
        assert(!withSF.sameResult(plain),
          s"a filtering scan must not be reusable as a plain one:\n${withSF.canonicalized}\n" +
            s"${plain.canonicalized}")
        // A second, independently planned scan of the same file with the same filter still
        // matches, so reuse is not disabled wholesale. Its key attribute carries a different
        // exprId, which is what canonicalization normalizes away.
        val sameSF = scanWithStorageFilter(path, threshold = 25L)
        assert(withSF.sameResult(sameSF),
          s"two scans with the same storage filter must stay reusable:\n" +
            s"${withSF.canonicalized}\n${sameSF.canonicalized}")
        val otherSF = scanWithStorageFilter(path, threshold = 30L)
        assert(!withSF.sameResult(otherSF), "a different threshold is a different result")
      }
    }
  }

  test("whole-stage codegen off: the row-at-a-time path still applies the extracted bloom") {
    // The planner's extraction gate is `fileFormat.supportBatch`, which does not look at
    // whole-stage codegen, while `FileSourceScanExec.supportsColumnar` does. So with codegen off
    // the bloom is still extracted, `returningBatch` is false, and the reader serves the spliced
    // batch one row at a time. That is the only combination where the planner's gate is weaker
    // than the runtime's.
    withBloomFilterTables {
      val baseConf = Map(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false")
      def run(pushdown: Boolean): (Seq[(Long, Long)], Int, Boolean, Long) = withSQLConf(
          (baseConf +
            (SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> pushdown.toString)).toSeq: _*
        ) {
        val (plan, result) = runBloomFilterJoin()
        val scans = collect(plan) { case s: FileSourceScanExec => s }
        (result.map(r => (r.getLong(0), r.getLong(1))).toSeq.sorted,
          countBloomFiltersInStorageFilters(plan),
          scans.nonEmpty && scans.forall(!_.supportsColumnar),
          rowsExcludedByStorageFilters(plan))
      }
      val (off, _, _, _) = run(false)
      val (on, storageBlooms, noColumnarScan, excluded) = run(true)
      assert(storageBlooms >= 1, s"the bloom must still be extracted with codegen off; " +
        s"got $storageBlooms")
      assert(noColumnarScan, "with codegen off no scan should output columnar batches")
      assert(on == off, s"results differ between conf-on and conf-off: on=$on off=$off")
      assert(on.nonEmpty, "the join should return rows, otherwise this proves nothing")
      // The assertions above hold whether or not the row path honored the filter, since the
      // post-scan Filter answers the query either way. The metrics are what say it did.
      assert(excluded > 0, s"the row path must have excluded rows; the metrics say $excluded")
    }
  }

  test("off-heap: survivor, scratch and persistent vectors are freed") {
    // A spliced batch's key vectors are freed at the next `nextBatch()`, and the reader's own
    // vectors at `close()`. Freed off-heap memory shows as a zero address.
    withTempDir { dir =>
      val path = writeParquetFile(dir, (1L to 200L).map(i => (i, s"v_$i")), rowGroupSize = 256L)
      val reader = new LateMaterializationParquetRecordReader(true, 16, keyAtLeastFilter(1L))
      try {
        reader.initialize(path, Seq("k", "v").asJava)
        reader.initBatch(new StructType(), null)
        val persistentKeys = reader.resultBatch().column(0)
        val scratch = ParquetTestAccess.keyScratchVectors(reader)
        assert(reader.nextBatch())
        val firstKeys = reader.resultBatch().column(0)
        assert((firstKeys ne persistentKeys) && address(firstKeys) != 0,
          "the first batch must be spliced, or this proves nothing")
        assert(reader.nextBatch())
        assert(address(firstKeys) == 0, "a spliced batch's keys must be freed by the next batch")
        // Closed mid-read, with one set published and more queued, which `close()` frees too.
        val publishedKeys = reader.resultBatch().column(0)
        val queued = ParquetTestAccess.queuedSurvivorSets(reader)
        assert(queued.nonEmpty, "sets must still be queued at close, or this proves nothing")
        reader.close()
        assert(address(publishedKeys) == 0 && queued.flatten.forall(v => address(v) == 0),
          "the published and the queued survivor sets must be freed at close")
        assert(address(persistentKeys) == 0, "the persistent key vector must be freed at close")
        assert(scratch.forall(v => address(v) == 0), "and so must the scratch vectors")
      } finally {
        reader.close()
      }
    }
  }

  test("a row group's column readers are released by the time the read moves past it") {
    // They hold the row ranges their row group was read over, which the next row group's phase 1
    // does not need and the budget no longer counts. So does the row-index generator. Both are
    // checked where phase 1 opens the next row group's key reader. A last row group with no
    // survivor is loaded and skipped, which leaves the release visible at the end of the read too.
    withTempDir { dir =>
      val rowIndexName = ParquetFileFormat.ROW_INDEX_TEMPORARY_COLUMN_NAME
      // The reader writes row indexes over the file's values of that column.
      val df = spark.range(1, 201)
        .selectExpr("id AS k", s"-id AS $rowIndexName", "CAST(id AS STRING) AS v")
      val path = writeSingleParquetFile(dir, df, rowGroupSize = ParquetWriter.DEFAULT_BLOCK_SIZE,
        options = Map(ParquetOutputFormat.BLOCK_ROW_COUNT_LIMIT -> "100"))
      assert(footerOf(path).getBlocks.asScala.map(_.getRowCount) == Seq(100L, 100L),
        "the fixture must be two row groups of 100 rows")
      val requested = StructType(Seq(
        StructField("k", LongType), StructField(rowIndexName, LongType),
        StructField("v", StringType)))
      val filter = createFilter(
        Seq(LessThanOrEqual(BoundReference(0, LongType, nullable = true), Literal(50L))),
        requested)
      val heldAtPhase1 = mutable.ArrayBuffer[(Int, Boolean)]()
      val recording: KeyReaderHook.OnKeyReader = (reader, keyReader) => {
        heldAtPhase1 += ((ParquetTestAccess.columnReadersHeld(reader),
          ParquetTestAccess.rowIndexesHeld(reader)))
        keyReader
      }
      val (result, reader) = readAllWith(path, requested.fieldNames.toSeq, filter,
        (batch, i) => (batch.column(0).getLong(i), batch.column(1).getLong(i)),
        onKeyReader = recording)
      try {
        assert(result == (1L to 50L).map(k => (k, k - 1)), s"got $result")
        assert(heldAtPhase1 == Seq((0, false), (0, false)),
          "the first row group's column readers and row indexes must be gone by the second's " +
            s"phase 1; got $heldAtPhase1")
        assert(ParquetTestAccess.columnReadersHeld(reader) == 0 &&
          !ParquetTestAccess.rowIndexesHeld(reader),
          "the first row group's column readers and row indexes must be gone once the second is " +
            "loaded")
      } finally {
        reader.close()
      }
    }
  }

  test("off-heap column vectors through the planner: spliced values survive the free") {
    // Off-heap is where the vector lifecycle actually bites. The previous batch's key vectors are
    // freed at the next nextBatch(), so a stale reference reads released native memory rather than
    // old bytes. This drives it through the planner, where the batch also crosses
    // ColumnarToRowExec.
    withTempDir { dir =>
      val rows = (1L to 200L).map(i => (i, s"v_$i"))
      val path = writeParquetFile(dir, rows, rowGroupSize = 256L)
      withSQLConf(
          SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true",
          SQLConf.COLUMN_VECTOR_OFFHEAP_ENABLED.key -> "true") {
        val scan = scanWithStorageFilter(path, threshold = 150L)
        val collected = executePlanCollect(scan).toSeq.sorted
        val expected = rows.filter(_._1 >= 150L)
        assert(collected == expected,
          s"got ${collected.size} rows; expected ${expected.size}. first few: ${collected.take(3)}")
      }
    }
  }

  // ----- Page-level pushedFilterRanges (a strict subset of the row group) -----

  // Two row groups of 100 rows with `v = k * 10`, and a pushed `v IN (x, 1500)`, where `x` falls
  // between the first two pages of the first row group. Its statistics keep that row group, while
  // its column index keeps no page of it.
  private def writeColumnIndexEmptiedFile(dir: File): (String, Seq[sources.Filter]) = {
    val blocks =
      (0 until 2).map(b => ((b * 100 + 1L) to (b * 100 + 100L)).map(i => (i, i * 10)))
    val path = writeParquetFileByHand(dir, blocks, (_, _) => true)
    (path, Seq(sources.In("v", Array[Any](valueBetweenFirstTwoPages(path), 1500L))))
  }

  // A value of the long column `v` that falls between the first two pages of the first row group.
  private def valueBetweenFirstTwoPages(filePath: String): Long =
    Utils.tryWithResource(ParquetFileReader.open(
        HadoopInputFile.fromPath(new Path(filePath), spark.sessionState.newHadoopConf()))) {
      reader =>
        val index = reader.readColumnIndex(reader.getRowGroups.get(0).getColumns.get(1))
        def asLong(bytes: java.nio.ByteBuffer): Long =
          bytes.duplicate().order(java.nio.ByteOrder.LITTLE_ENDIAN).getLong(0)
        val firstMax = asLong(index.getMaxValues.get(0))
        val secondMin = asLong(index.getMinValues.get(1))
        assert(secondMin - firstMax > 1,
          s"no gap between the first two pages: $firstMax, $secondMin")
        firstMax + 1
    }

  test("a row group the pushed filter narrowed and the storage filter emptied: rows and bytes " +
    "add up") {
    // The counters measure against the same read without the storage filter. With a pushed data
    // filter, a row group the storage filter empties counts the rows and the non-key bytes of the
    // pages that filter kept, not of the whole row group. Both are checked exactly here. The rows
    // add up to what the pushed filter alone returns. The bytes add up to what the plain read
    // transfers over a filesystem that counts them, which holds while every kept row group
    // splices. Dictionary pages are on, which the byte walk adds to every partial read.
    withTempDir { dir =>
      // Three copies of each value, so parquet keeps the dictionary.
      val rows = (1L to 400L).map(i => (i, f"v_${(i + 2) / 3}%04d"))
      // Parquet checks the page row limit only as often as the minimum row count says.
      val path = writeSingleParquetFile(dir, rows.toDF("k", "v"),
        rowGroupSize = ParquetWriter.DEFAULT_BLOCK_SIZE, dictionary = true, options = Map(
          ParquetOutputFormat.BLOCK_ROW_COUNT_LIMIT -> "100",
          ParquetOutputFormat.PAGE_ROW_COUNT_LIMIT -> "25",
          ParquetOutputFormat.MIN_ROW_COUNT_FOR_PAGE_SIZE_CHECK -> "25"))
      assert(footerOf(path).getBlocks.asScala.map(_.getRowCount) == Seq(100L, 100L, 100L, 100L),
        "the fixture must be four row groups of 100 rows")
      Utils.tryWithResource(ParquetFileReader.open(
          HadoopInputFile.fromPath(new Path(path), spark.sessionState.newHadoopConf()))) { reader =>
        val index = reader.readOffsetIndex(reader.getRowGroups.get(1).getColumns.get(1))
        assert((0 until index.getPageCount).map(index.getFirstRowIndex) == Seq(0L, 25L, 50L, 75L),
          "the fixture must have pages of 25 rows")
      }
      assert(footerOf(path).getBlocks.asScala.forall(_.getColumns.get(1).hasDictionaryPage),
        s"the fixture must have dictionary pages; got ${encodingsOf(path, "v")}")
      val schema = kvSchema()
      // Drops rows 1-125, the first row group by its statistics and the first page of the second
      // by its column index. Row 125 is the last with v_0042 or less.
      val pushed = Seq(sources.GreaterThan("v", "v_0042"))
      // Empties the second and third row groups and keeps 11 rows of the fourth.
      val storageFilters = Seq(keyAtLeast(390L))
      val metrics = metricMap()
      def metric(name: String): Long = metrics(name).value

      val (pushedOnly, bytesPlain) = readCounting(path,
        new ParquetFileFormat().buildReaderWithPartitionValues(spark, schema, new StructType(),
          schema, pushed, Map(FileFormat.OPTION_RETURNING_BATCH -> "true"), countingHadoopConf()))
      val (emitted, bytesFiltered) =
        readCounting(path, formatReader(schema, pushed, storageFilters, countingHadoopConf(),
          metrics))
      assert(pushedOnly == 275, s"the pushed filter must keep rows 126-400; got $pushedOnly")
      assert(emitted == 11, s"the storage filter keeps keys 390-400; got $emitted")
      assert(metric(StorageFilterMetrics.ROW_GROUPS_SKIPPED) == 2,
        s"got ${metric(StorageFilterMetrics.ROW_GROUPS_SKIPPED)}")
      val byRowGroup = metric(StorageFilterMetrics.ROWS_EXCLUDED_BY_ROW_GROUP)
      assert(byRowGroup == 175,
        s"75 rows of the narrowed row group and 100 of the next; got $byRowGroup")
      val within = metric(StorageFilterMetrics.ROWS_EXCLUDED_WITHIN_ROW_GROUP)
      assert(emitted + byRowGroup + within == pushedOnly,
        s"$emitted emitted plus $byRowGroup plus $within must be the $pushedOnly rows the pushed " +
          "filter kept")
      val bytesRg = metric(StorageFilterMetrics.BYTES_AVOIDED_BY_ROW_GROUP)
      val bytesPf = metric(StorageFilterMetrics.BYTES_AVOIDED_BY_PAGE_FILTERING)
      // The second row group's v chunk without its first page, which the pushed filter dropped,
      // and the third's whole. Both keep their dictionary page.
      val narrowedV = footerOf(path).getBlocks.get(1).getColumns.get(1)
      val emptiedV = footerOf(path).getBlocks.get(2).getColumns.get(1)
      val firstPage = Utils.tryWithResource(ParquetFileReader.open(
          HadoopInputFile.fromPath(new Path(path), spark.sessionState.newHadoopConf()))) {
        _.readOffsetIndex(narrowedV).getCompressedPageSize(0)
      }
      assert(bytesRg == narrowedV.getTotalSize - firstPage + emptiedV.getTotalSize,
        s"got $bytesRg")
      assert(bytesRg > 0 && bytesPf > 0, s"both byte counters must count; got $bytesRg, $bytesPf")
      assert(bytesPlain - bytesFiltered == bytesRg + bytesPf,
        s"the plain read transferred ${bytesPlain - bytesFiltered} bytes more, the counters " +
          s"say ${bytesRg + bytesPf}")
    }
  }

  test("page-subset ranges still credit the avoided bytes") {
    // A pushed data filter that drops some of a row group's pages narrows `pushedFilterRanges`
    // below the block. That is where phase 1's alignment stops holding trivially, that the r-th row
    // readBatch delivers pairs with rowIndexIter.nextLong(), so the exact rows below check it. The
    // walk over what the pushed filter kept takes the offset-index branch here too.
    withTempDir { dir =>
      val rows = rows400
      val path = writePagedFile(dir)
      assert(footerOf(path).getBlocks.size == 1, "the fixture must be one row group")

      withSQLConf(SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true") {
        // Pages hold 100 rows, so this drops the first page and keeps the other three.
        val df = spark.read.parquet(path).select("k", "v").filter("v > 'v_0100'")
        val withSF = scanWithStorageFilter(df, threshold = 390L)
        // The fixture's whole point, asserted rather than assumed. The scan alone with no storage
        // filter returns the rows the pushed filter kept, fewer than the file only if it narrowed.
        val pushedOnly = executePlanCollect(withSF.copy(storageFilters = Nil)).length
        assert(pushedOnly < rows.size,
          s"the pushed filter must narrow the row group; it kept $pushedOnly of ${rows.size} rows")
        val collected = executePlanCollect(withSF).toSeq.sorted
        assert(collected == rows.filter(_._1 >= 390L), s"got ${collected.size} rows")

        // One row group that is kept, so every avoided byte is page filtering's. Non-negativity is
        // not assertable, since `SQLMetric.add` drops a negative, so the value cannot go below zero
        // however wrong the arithmetic is. A positive one can fail.
        val bytesPf = withSF.metrics(StorageFilterMetrics.BYTES_AVOIDED_BY_PAGE_FILTERING).value
        assert(bytesPf > 0, s"page-subset ranges must still credit avoided bytes; got $bytesPf")
      }
    }
  }

  test("column-index filtering off: a pushed data filter's page index is not used either") {
    // Parquet's `getRowRanges` narrows by the column index whatever the conf says, so the reader
    // asks the conf itself before phase 0 takes its ranges. With the conf off, a row group with a
    // survivor comes back whole, as a plain read of it does.
    withTempDir { dir =>
      val path = writePagedFile(dir)
      withSQLConf(ParquetInputFormat.COLUMN_INDEX_FILTERING_ENABLED -> "false") {
        val pushed = Seq(sources.GreaterThan("v", "v_0100"))
        val plain = readLongs(formatReader(kvSchema(), pushed, Nil), path, ordinal = 0)
        val filtered =
          readLongs(formatReader(kvSchema(), pushed, Seq(keyAtLeast(350L))), path, ordinal = 0)
        assert(plain == (1L to 400L), s"a plain read must ignore the page index; got ${plain.size}")
        assert(filtered == plain, s"so must this reader; got ${filtered.size} rows")
      }
    }
  }

  test("a row group the pushed filter's column index empties is passed over") {
    // Its statistics keep it, and its column index keeps no page, so phase 0 hands it no rows. It
    // is not the storage filter's skip, so no metric counts it.
    withTempDir { dir =>
      val (path, pushed) = writeColumnIndexEmptiedFile(dir)
      val schema = kvSchema(valueType = LongType, nullable = false)
      val metrics = metricMap()
      val plain = readLongs(formatReader(schema, pushed, Nil), path, ordinal = 0)
      val filtered = readLongs(
        formatReader(schema, pushed, Seq(keyAtLeast(0L)), metrics = metrics), path, ordinal = 0)
      assert(plain.nonEmpty && plain.forall(_ > 100L),
        s"only the second row group's matching page may be read; got $plain")
      assert(filtered == plain, s"got $filtered, a plain read gives $plain")
      Seq(StorageFilterMetrics.ROW_GROUPS_SKIPPED, StorageFilterMetrics.ROWS_EXCLUDED_BY_ROW_GROUP)
        .foreach(name => assert(metrics(name).value == 0, s"$name must count nothing"))
    }
  }

  test("all keys missing: a skipped file counts only the row groups the pushed filter kept") {
    // A file with none of the key columns, where the predicate is false on the null they read as,
    // is skipped whole. Its first row group is kept by its statistics and emptied by its column
    // index, so it has no row to count.
    withTempDir { dir =>
      val (path, pushed) = writeColumnIndexEmptiedFile(dir)
      val schema = StructType(Seq(StructField("kk", LongType), StructField("v", LongType)))
      val metrics = metricMap()
      val plain = readLongs(formatReader(schema, pushed, Nil), path, ordinal = 1)
      val filtered = readLongs(
        formatReader(schema, pushed, Seq(keyAtLeast(100L)), metrics = metrics), path, ordinal = 1)
      assert(plain.nonEmpty, "the pushed filter must keep a page of the second row group")
      assert(filtered.isEmpty, s"the file must be skipped; got ${filtered.size} rows")
      val skipped = metrics(StorageFilterMetrics.ROW_GROUPS_SKIPPED).value
      assert(skipped == 1,
        s"only the row group the pushed filter left rows in counts; got $skipped")
      val excluded = metrics(StorageFilterMetrics.ROWS_EXCLUDED_BY_ROW_GROUP).value
      assert(excluded == plain.size, s"with the rows it left; got $excluded")
    }
  }

  test("column-index filtering off: the filter keeps only the row groups it empties") {
    // `parquet.filter.columnindex.enabled=false` is the escape hatch for a file whose page index is
    // wrong, and it has to cover phase 2 as well as phase 0. Phase 2 reads part of a row group
    // through the offset index, which parquet consults whatever that conf says. So a wrong index
    // there would pair a row's key with another row's values, or return rows the filter rejects
    // once splicing is given up. The post-scan Filter catches neither, since it takes the reader's
    // mark on those rows.
    //
    // What the filter keeps in that case is the row groups it empties, which needs no index at all.
    // So the two arms differ in granularity, not in correctness. With the conf on the scan returns
    // exactly the surviving rows, with it off the row groups that hold one come back whole. This
    // test executes the scan alone, so nothing re-applies the conjunct above it, and no data filter
    // is pushed, so statistics-level row-group pruning stays out of it.
    withTempDir { dir =>
      val rows = rows400
      val path = writeParquetFile(dir, rows, rowGroupSize = 1024L, pageSize = Some(512L))

      def run(columnIndex: Boolean): (Seq[(Long, String)], Long, Long) = withSQLConf(
          SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true",
          ParquetInputFormat.COLUMN_INDEX_FILTERING_ENABLED -> columnIndex.toString) {
        val withSF = scanWithStorageFilter(path, threshold = 350L)
        val collected = executePlanCollect(withSF).toSeq.sorted
        (collected,
          withSF.metrics(StorageFilterMetrics.ROW_GROUPS_SKIPPED).value,
          withSF.metrics(StorageFilterMetrics.ROWS_EXCLUDED_WITHIN_ROW_GROUP).value)
      }

      val expected = rows.filter(_._1 >= 350L)
      val (rowsOff, skippedOff, withinOff) = run(columnIndex = false)
      val (rowsOn, skippedOn, withinOn) = run(columnIndex = true)
      assert(rowsOn == expected,
        s"with the column index on, got ${rowsOn.size} rows; expected ${expected.size}")
      assert(withinOn > 0 && skippedOn > 0,
        s"the on arm must both skip row groups and filter inside one, or this test proves " +
          s"nothing; skipped=$skippedOn within=$withinOn")
      assert(rowsOff.distinct == rowsOff && expected.forall(rowsOff.contains) &&
          rowsOff.size > expected.size,
        s"with the column index off the surviving rows' row groups come back whole; got " +
          s"${rowsOff.size} rows for ${expected.size} survivors")
      assert(rowsOff.size < rows.size && skippedOff > 0,
        s"and the row groups the filter empties are still skipped; got ${rowsOff.size} rows of " +
          s"${rows.size}, skipped=$skippedOff")
      assert(withinOff == 0,
        s"nothing can be excluded inside a row group without the page index; got $withinOff")
    }
  }

  Seq(true, false).foreach { pushDataFilter =>
    test("the byte walks cost no IO of their own " +
      s"(pushed data filter narrowing the row group = $pushDataFilter)") {
      // The byte walks report IO that did not happen, so they must not cause any IO themselves,
      // which would make the counters change what they measure. A storage filter that keeps every
      // row reads exactly the pages a plain read of the same projection reads. Phase 1 reads the
      // key pages and phase 2 the rest. So the two arms must transfer the same bytes over a
      // filesystem that counts them, and a walk that read an offset index of its own would show up
      // as a difference.
      //
      // Both range shapes are covered, because the walk answers them from different places. With a
      // pushed data filter the column index narrows `pushedFilterRanges` to a page subset and the
      // walk reads the offset index, which is free only because column-index filtering built and
      // memoized the store first. Without one the range is the whole block and the answer comes
      // from the footer's `getTotalSize()`, which is the case where nothing else has built that
      // store.
      withTempDir { dir =>
        val rows = rows400
        val path = writePagedFile(dir)
        val schema = kvSchema()
        // Keeps every row, so the filter changes which pages are read in neither arm.
        val storageFilters = Seq(keyAtLeast(0L))
        val pushedFilters =
          if (pushDataFilter) Seq(sources.GreaterThan("v", "v_0100")) else Nil
        val metrics = metricMap()

        def run(withStorageFilter: Boolean): (Int, Long) = {
          val hadoopConf = countingHadoopConf()
          val readerFn = if (withStorageFilter) {
            formatReader(schema, pushedFilters, storageFilters, hadoopConf, metrics)
          } else {
            new ParquetFileFormat().buildReaderWithPartitionValues(spark, schema, new StructType(),
              schema, pushedFilters, Map(FileFormat.OPTION_RETURNING_BATCH -> "true"), hadoopConf)
          }
          readCounting(path, readerFn)
        }

        val (emittedPlain, bytesPlain) = run(withStorageFilter = false)
        val (emittedFiltered, bytesFiltered) = run(withStorageFilter = true)

        assert(emittedFiltered == emittedPlain,
          s"a filter that keeps every row must not change the rows; got " +
            s"filtered=$emittedFiltered plain=$emittedPlain")
        assert(bytesPlain > 0, "the counting filesystem must have seen the read at all")
        assert(bytesFiltered == bytesPlain,
          s"applying the filter must read the same bytes as a plain read of the same projection; " +
            s"filtered $bytesFiltered, plain $bytesPlain")

        // The walks really ran, and on the shape each arm is meant to exercise.
        val excludedWithin =
          metrics(StorageFilterMetrics.ROWS_EXCLUDED_WITHIN_ROW_GROUP).value
        assert(excludedWithin == 0,
          s"the filter keeps every row, so nothing is excluded; got $excludedWithin")
        if (pushDataFilter) {
          assert(emittedFiltered < rows.size,
            s"the pushed filter must narrow the ranges below the block, so the offset-index " +
              s"branch is the one measured; emitted $emittedFiltered of ${rows.size}")
        } else {
          assert(emittedFiltered == rows.size,
            s"with no pushed filter every row reaches phase 1, so the footer branch is the one " +
              s"measured; emitted $emittedFiltered of ${rows.size}")
        }
      }
    }
  }

  // ----- Projection order and batch boundaries -----

  test("non-key column before the key column: each key's survivors go to its batch slot") {
    // Each key column's survivors go back to that column's batch slot. Every other test puts the
    // keys in the leading slots, where an off-by-one in that pairing is invisible.
    withTempDir { dir =>
      val path = writeSingleParquetFile(
        dir,
        spark.range(1, 201).selectExpr("CONCAT('v_', id) AS v", "id AS k", "id * 10 AS w"),
        rowGroupSize = 256L)

      // Key is `k`, at slot 1 of the (v, k, w) projection.
      val bound = GreaterThanOrEqual(BoundReference(1, LongType, nullable = true), Literal(195L))
      val requested = StructType(Seq(
        StructField("v", StringType, nullable = true),
        StructField("k", LongType, nullable = true),
        StructField("w", LongType, nullable = true)))
      val filter = createFilter(Seq(bound), requested)
      assert(filter.keyColumnIndices.toSeq == Seq(1), "the key must be recognized at slot 1")

      val (result, reader) = readAllWith(path, Seq("v", "k", "w"), filter,
        (b, i) => (b.column(0).getUTF8String(i).toString, b.column(1).getLong(i),
          b.column(2).getLong(i)))
      try {
        val expected = (195L to 200L).map(k => (s"v_$k", k, k * 10))
        assert(result == expected, s"got $result; expected $expected")
      } finally {
        reader.close()
      }
    }
  }

  test("survivor count is an exact multiple of capacity: no partial trailing accumulator") {
    // Phase 1's end-of-row-group push has nothing to do only when the last accumulator came out
    // exactly full. 64 survivors at capacity 16 does that; the multi-batch tests use 71, which does
    // not. The
    // 64 are the tail of a 100-row row group, so a reader that declined the filter would return the
    // other 36 as well rather than passing.
    withTempDir { dir =>
      val path = writeKeyParquetFileFromSql(dir, "id", n = 100L, rowGroupSize = 64 * 1024L)
      val bound = keyAtLeast(37L)
      val requested = kvSchema()
      val filter = createFilter(Seq(bound), requested)
      val (result, reader) = readAllWith(
        path, Seq("k", "v"), filter, (b, i) => b.column(0).getLong(i), capacity = 16)
      try {
        assert(result == (37L to 100L), s"expected the 64 surviving keys; got ${result.size}")
      } finally {
        reader.close()
      }
    }
  }

  test("early termination: the reader stops without draining the file") {
    // executeTake on a bare ColumnarToRowExec goes through ColumnarToRowEvaluatorFactory, not
    // through the generated code, so nothing closes the batch from outside here. What this covers
    // is abandoning the reader mid-file. The survivor queue still holds vectors, and
    // RecordReaderIterator closes the reader on task completion. The external close is the test
    // below.
    withTempDir { dir =>
      val rows = (1L to 200L).map(i => (i, s"v_$i"))
      val path = writeParquetFile(dir, rows, rowGroupSize = 256L)
      withSQLConf(SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true") {
        val scan = scanWithStorageFilter(path, threshold = 50L)
        val limited = ColumnarToRowExec(scan).executeTake(5)
        assert(limited.length == 5, s"expected 5 rows from the limit; got ${limited.length}")
        assert(limited.forall(_.getLong(0) >= 50L),
          s"every row must satisfy the storage filter; got ${limited.map(_.getLong(0)).toSeq}")
      }
    }
  }

  test("a limit under whole-stage codegen closes the spliced batch from outside") {
    // `batch.close()` is emitted by ColumnarToRowExec.doProduce alone, so it only runs under
    // WholeStageCodegenExec, and only when the row loop exits with a batch still in hand. That exit
    // is the limit check, which needs a limit inside the same codegen stage, so the plan is built
    // with LocalLimitExec and handed to CollapseCodegenStages. The generated source is asserted to
    // hold that close, which says no more than that `ColumnarToRowExec` is in the stage, since it
    // emits that line unconditionally. What exercises the close is the collect below, where the
    // limit makes the row loop exit with a batch still in hand.
    //
    // What it exercises is that the spliced batch's columns are closed from outside while the
    // reader is still open, and the reader's own close() then runs over the same vectors.
    withTempDir { dir =>
      val rows = (1L to 200L).map(i => (i, s"v_$i"))
      val path = writeParquetFile(dir, rows, rowGroupSize = 256L)
      withSQLConf(
          SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true") {
        val scan = scanWithStorageFilter(path, threshold = 50L)
        val planned =
          CollapseCodegenStages().apply(LocalLimitExec(5, ColumnarToRowExec(scan)))
        val stage = planned match {
          case w: WholeStageCodegenExec => w
          case other => fail(s"expected a whole-stage codegen plan, got $other")
        }
        val source = stage.doCodeGen()._2.body
        assert(source.contains(".close();"),
          s"the generated code must close the batch, which is this plan's whole point; " +
            s"source:\n$source")

        val limited = stage.executeCollect()
        assert(limited.length == 5, s"expected 5 rows from the limit; got ${limited.length}")
        assert(limited.forall(_.getLong(0) >= 50L),
          s"every row must satisfy the storage filter; got ${limited.map(_.getLong(0)).toSeq}")
      }
    }
  }

  // ----- Partially-missing key columns, end to end through the reader -----

  test("one of two key columns missing from a file: splicing runs on the values the scan returns") {
    // This is the most intricate branch of initializeLateMaterialization, where splicing engages
    // with one key column read by phase 1 and the other missing from the file. The missing key's
    // slot in the row the predicate evaluates points at the constant vector `initBatch` built for
    // it, its field lands among the non-key columns, and its output slot is filled by
    // ParquetColumnVector.
    //
    // The SELECT order (a, b, c) also differs from the table's (a, c, b), so this covers a
    // projection whose order does not match the relation's dataSchema.
    withSQLConf(
        SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true",
        SQLConf.ENABLE_DEFAULT_COLUMNS.key -> "true") {
      withTable("partial") {
        spark.sql("CREATE TABLE partial (a BIGINT, c STRING) USING parquet")
        spark.sql("INSERT INTO partial VALUES (1, 'x'), (2, 'y'), (3, 'z')")
        spark.sql("ALTER TABLE partial ADD COLUMN b BIGINT DEFAULT 7")
        spark.sql("INSERT INTO partial VALUES (4, 'p', 40), (5, 'q', 50)")

        val df = spark.sql("SELECT a, b, c FROM partial")
        // Two key columns. In the older file `b` is missing and reads as its default 7, so the
        // predicate must see 7 for it, and `a >= 2` still filters.
        val withSF = withStorageFilters(df) { attr =>
          Seq(GreaterThanOrEqual(attr("a"), Literal(2L)),
            GreaterThanOrEqual(attr("b"), Literal(5L)))
        }

        // The scan emits its own order (a, c, b here), not the SELECT's (a, b, c), because
        // executing it directly skips the reordering Project. Resolve positions by name.
        val aPos = withSF.output.indexWhere(_.name == "a")
        val bPos = withSF.output.indexWhere(_.name == "b")
        val cPos = withSF.output.indexWhere(_.name == "c")
        val collected = collectRows(withSF)
          .map(r => (r.getLong(aPos), r.getString(cPos), r.getLong(bPos))).toSeq.sorted
        // In the older file a in {2,3} pass a>=2, and b=7 passes b>=5. In the newer file 40 and 50
        // both pass.
        val expected = Seq((2L, "y", 7L), (3L, "z", 7L), (4L, "p", 40L), (5L, "q", 50L))
        // Compare against the plain read too, so a failure here is unambiguously the storage-filter
        // path rather than a wrong expectation. df.collect() goes through the Project, so it is in
        // the SELECT order (a, b, c).
        val baseline =
          df.collect().map(r => (r.getLong(0), r.getString(2), r.getLong(1))).toSeq.sorted
        assert(baseline == ((1L, "x", 7L) +: expected),
          s"the plain read is already wrong, so the expectation is: $baseline")
        assert(collected == expected, s"got $collected; expected $expected")
      }
    }
  }
}

/**
 * The identity on a key, except at `at`, where it can mark the running task killed, the way a kill
 * arrives in the middle of a read, and then throw what `error` makes of a message. A checked
 * [[SparkException]] there is how a Hive UDF key fails, through `FAILED_EXECUTE_UDF`, which Scala
 * throws without declaring it.
 */
private case class OnKey(
    child: Expression,
    at: Long,
    killsTask: Boolean = false,
    error: String => Throwable = null)
  extends UnaryExpression with CodegenFallback {
  override def dataType: DataType = child.dataType

  override protected def nullSafeEval(input: Any): Any = {
    if (input == at) {
      if (killsTask) TaskContext.get().markInterrupted("killed by the test")
      if (error != null) throw error(s"the key expression refuses $at")
    }
    input
  }

  override protected def withNewChildInternal(newChild: Expression): OnKey =
    copy(child = newChild)
}

/**
 * A [[LateMaterializationParquetRecordReader]] that hands every key column reader phase 1 opens to
 * `onKeyReader`, along with itself, and decodes with the reader that comes back. Phase 1 opens them
 * after the previous row group is released, so a test can also see there what the reader holds.
 */
private class KeyReaderHook(
    useOffHeap: Boolean,
    capacity: Int,
    storageFilter: ParquetStorageFilter,
    onKeyReader: KeyReaderHook.OnKeyReader)
  extends LateMaterializationParquetRecordReader(useOffHeap, capacity, storageFilter) {
  override protected def newColumnReader(
      descriptor: ColumnDescriptor,
      isRequired: Boolean,
      pages: PageReadStore,
      rowRanges: RowRanges): VectorizedColumnReader = {
    val reader = super.newColumnReader(descriptor, isRequired, pages, rowRanges)
    // The base opens phase 2's readers through here too.
    val inPhase1 = Thread.currentThread().getStackTrace
      .exists(_.getMethodName == "evaluateStorageFilter")
    if (inPhase1) onKeyReader(this, reader) else reader
  }
}

private object KeyReaderHook {
  type OnKeyReader =
    (VectorizedParquetRecordReader, VectorizedColumnReader) => VectorizedColumnReader
}

/**
 * A [[FileFormat]] that does not override `buildReaderWithStorageFilters`, so it exercises the
 * default body, which answers `None`.
 */
private class NoStorageFilterFileFormat extends FileFormat {
  override def inferSchema(
      sparkSession: SparkSession,
      options: Map[String, String],
      files: Seq[FileStatus]): Option[StructType] = None

  override def prepareWrite(
      sparkSession: SparkSession,
      job: Job,
      options: Map[String, String],
      dataSchema: StructType): OutputWriterFactory =
    throw new UnsupportedOperationException("write is not supported by this test format")
}

/**
 * A local filesystem under its own scheme that counts the bytes every read hands back, so a test
 * can compare the IO of two runs. The wrapper does not implement `ByteBufferReadable`, so reads go
 * through the byte-array path, which is fine as long as both runs use this same filesystem.
 */
class CountingLocalFileSystem extends RawLocalFileSystem {
  override def getUri: URI = URI.create(s"${CountingLocalFileSystem.scheme}:///")

  override def open(f: Path, bufferSize: Int): FSDataInputStream =
    new FSDataInputStream(new CountingLocalFileSystem.CountingStream(super.open(f, bufferSize)))
}

object CountingLocalFileSystem {
  val scheme = "countingfile"

  private val counter = new AtomicLong(0L)

  def reset(): Unit = counter.set(0L)

  def bytesRead(): Long = counter.get()

  private class CountingStream(in: FSDataInputStream) extends FSInputStream {
    override def seek(pos: Long): Unit = in.seek(pos)

    override def getPos: Long = in.getPos

    override def seekToNewSource(targetPos: Long): Boolean = in.seekToNewSource(targetPos)

    override def read(): Int = {
      val b = in.read()
      if (b >= 0) counter.incrementAndGet()
      b
    }

    override def read(buf: Array[Byte], off: Int, len: Int): Int = {
      val n = in.read(buf, off, len)
      if (n > 0) counter.addAndGet(n)
      n
    }

    override def close(): Unit = in.close()
  }
}
