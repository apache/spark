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

package org.apache.spark.sql.execution.datasources

import java.io._
import java.util.concurrent.{Executors, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger
import java.util.zip.GZIPOutputStream

import scala.collection.mutable.ArrayBuffer

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{BlockLocation, FileStatus, Path, RawLocalFileSystem}
import org.apache.hadoop.mapreduce.Job

import org.apache.spark.SparkException
import org.apache.spark.deploy.SparkHadoopUtilSuite
import org.apache.spark.internal.config
import org.apache.spark.paths.SparkPath.{fromUrlString => sp}
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.{execution, DataFrame, Row, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.catalog.BucketSpec
import org.apache.spark.sql.catalyst.expressions.{Expression, ExpressionSet, StringRegexExpression}
import org.apache.spark.sql.catalyst.util
import org.apache.spark.sql.classic.Dataset
import org.apache.spark.sql.execution.{DataSourceScanExec, FileSourceScanExec, SparkPlan}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2ScanRelation
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.sources._
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{IntegerType, LongType, StructField, StructType}
import org.apache.spark.util.{ThreadUtils, Utils}

class FileSourceStrategySuite extends SharedSparkSession {
  import testImplicits._

  protected override def sparkConf = super.sparkConf.set(config.DEFAULT_PARALLELISM.key, "1")

  test("unpartitioned table, single partition") {
    val table =
      createTable(
        files = Seq(
          "file1" -> 1,
          "file2" -> 1,
          "file3" -> 1,
          "file4" -> 1,
          "file5" -> 1,
          "file6" -> 1,
          "file7" -> 1,
          "file8" -> 1,
          "file9" -> 1,
          "file10" -> 1))

    checkScan(table.select($"c1")) { partitions =>
      // 10 one byte files should fit in a single partition with 10 files.
      assert(partitions.size == 1, "when checking partitions")
      assert(partitions.head.files.length == 10, "when checking partition 1")
      // 1 byte files are too small to split so we should read the whole thing.
      assert(partitions.head.files.head.start == 0)
      assert(partitions.head.files.head.length == 1)
    }

    checkPartitionSchema(StructType(Nil))
    checkDataSchema(StructType(Nil).add("c1", IntegerType))
  }

  test("unpartitioned table, multiple partitions") {
    val table =
      createTable(
        files = Seq(
          "file1" -> 5,
          "file2" -> 5,
          "file3" -> 5))

    withSQLConf(SQLConf.FILES_MAX_PARTITION_BYTES.key -> "11",
      SQLConf.FILES_OPEN_COST_IN_BYTES.key -> "1") {
      checkScan(table.select($"c1")) { partitions =>
        // 5 byte files should be laid out [(5, 5), (5)]
        assert(partitions.size == 2, "when checking partitions")
        assert(partitions(0).files.length == 2, "when checking partition 1")
        assert(partitions(1).files.length == 1, "when checking partition 2")

        // 5 byte files are too small to split so we should read the whole thing.
        assert(partitions.head.files.head.start == 0)
        assert(partitions.head.files.head.length == 5)
      }

      checkPartitionSchema(StructType(Nil))
      checkDataSchema(StructType(Nil).add("c1", IntegerType))
    }
  }

  test("Unpartitioned table, large file that gets split") {
    val table =
      createTable(
        files = Seq(
          "file1" -> 15,
          "file2" -> 3))

    withSQLConf(SQLConf.FILES_MAX_PARTITION_BYTES.key -> "10",
      SQLConf.FILES_OPEN_COST_IN_BYTES.key -> "1") {
      checkScan(table.select($"c1")) { partitions =>
        // Files should be laid out [(0-10), (10-15, 4)]
        assert(partitions.size == 2, "when checking partitions")
        assert(partitions(0).files.length == 1, "when checking partition 1")
        assert(partitions(1).files.length == 2, "when checking partition 2")

        // Start by reading 10 bytes of the first file
        assert(partitions.head.files.head.start == 0)
        assert(partitions.head.files.head.length == 10)

        // Second partition reads the remaining 5
        assert(partitions(1).files.head.start == 10)
        assert(partitions(1).files.head.length == 5)
      }

      checkPartitionSchema(StructType(Nil))
      checkDataSchema(StructType(Nil).add("c1", IntegerType))
    }
  }

  test("Unpartitioned table, many files that get split") {
    val table =
      createTable(
        files = Seq(
          "file1" -> 2,
          "file2" -> 2,
          "file3" -> 1,
          "file4" -> 1,
          "file5" -> 1,
          "file6" -> 1))

    withSQLConf(SQLConf.FILES_MAX_PARTITION_BYTES.key -> "4",
        SQLConf.FILES_OPEN_COST_IN_BYTES.key -> "1") {
      checkScan(table.select($"c1")) { partitions =>
        // Files should be laid out [(file1), (file2, file3), (file4, file5), (file6)]
        assert(partitions.size == 4, "when checking partitions")
        assert(partitions(0).files.length == 1, "when checking partition 1")
        assert(partitions(1).files.length == 2, "when checking partition 2")
        assert(partitions(2).files.length == 2, "when checking partition 3")
        assert(partitions(3).files.length == 1, "when checking partition 4")

        // First partition reads (file1)
        assert(partitions(0).files(0).start == 0)
        assert(partitions(0).files(0).length == 2)

        // Second partition reads (file2, file3)
        assert(partitions(1).files(0).start == 0)
        assert(partitions(1).files(0).length == 2)
        assert(partitions(1).files(1).start == 0)
        assert(partitions(1).files(1).length == 1)

        // Third partition reads (file4, file5)
        assert(partitions(2).files(0).start == 0)
        assert(partitions(2).files(0).length == 1)
        assert(partitions(2).files(1).start == 0)
        assert(partitions(2).files(1).length == 1)

        // Final partition reads (file6)
        assert(partitions(3).files(0).start == 0)
        assert(partitions(3).files(0).length == 1)
      }

      checkPartitionSchema(StructType(Nil))
      checkDataSchema(StructType(Nil).add("c1", IntegerType))
    }
  }

  test("partitioned table") {
    val table =
      createTable(
        files = Seq(
          "p1=1/file1" -> 10,
          "p1=2/file2" -> 10))

    // Only one file should be read.
    checkScan(table.where("p1 = 1")) { partitions =>
      assert(partitions.size == 1, "when checking partitions")
      assert(partitions.head.files.length == 1, "when files in partition 1")
    }
    // We don't need to reevaluate filters that are only on partitions.
    checkDataFilters(Set.empty)

    // Only one file should be read.
    checkScan(table.where("p1 = 1 AND c1 = 1 AND (p1 + c1) = 2")) { partitions =>
      assert(partitions.size == 1, "when checking partitions")
      assert(partitions.head.files.length == 1, "when checking files in partition 1")
      assert(partitions.head.files.head.partitionValues.getInt(0) == 1,
        "when checking partition values")
    }
    // Only the filters that do not contain the partition column should be pushed down
    checkDataFilters(Set(IsNotNull("c1"), EqualTo("c1", 1)))
  }

  test("partitioned table - case insensitive") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      val table =
        createTable(
          files = Seq(
            "p1=1/file1" -> 10,
            "p1=2/file2" -> 10))

      // Only one file should be read.
      checkScan(table.where("P1 = 1")) { partitions =>
        assert(partitions.size == 1, "when checking partitions")
        assert(partitions.head.files.length == 1, "when files in partition 1")
      }
      // We don't need to reevaluate filters that are only on partitions.
      checkDataFilters(Set.empty)

      // Only one file should be read.
      checkScan(table.where("P1 = 1 AND C1 = 1 AND (P1 + C1) = 2")) { partitions =>
        assert(partitions.size == 1, "when checking partitions")
        assert(partitions.head.files.length == 1, "when checking files in partition 1")
        assert(partitions.head.files.head.partitionValues.getInt(0) == 1,
          "when checking partition values")
      }
      // Only the filters that do not contain the partition column should be pushed down
      checkDataFilters(Set(IsNotNull("c1"), EqualTo("c1", 1)))
    }
  }

  test("partitioned table - after scan filters") {
    val table =
      createTable(
        files = Seq(
          "p1=1/file1" -> 10,
          "p1=2/file2" -> 10))

    val df1 = table.where("p1 = 1 AND (p1 + c1) = 2 AND c1 = 1")
    // Filter on data only are advisory so we have to reevaluate.
    assert(getPhysicalFilters(df1) contains resolve(df1, "c1 = 1"))
    // Don't reevaluate partition only filters.
    assert(!(getPhysicalFilters(df1) contains resolve(df1, "p1 = 1")))

    val df2 = table.where("(p1 + c2) = 2 AND c1 = 1")
    // Filter on data only are advisory so we have to reevaluate.
    assert(getPhysicalFilters(df2) contains resolve(df2, "c1 = 1"))
    // Need to evaluate filters that are not pushed down.
    assert(getPhysicalFilters(df2) contains resolve(df2, "(p1 + c2) = 2"))
  }

  test("bucketed table") {
    val table =
      createTable(
        files = Seq(
          "p1=1/file1_0000" -> 1,
          "p1=1/file2_0000" -> 1,
          "p1=1/file3_0002" -> 1,
          "p1=2/file4_0002" -> 1,
          "p1=2/file5_0000" -> 1,
          "p1=2/file6_0000" -> 1,
          "p1=2/file7_0000" -> 1),
        buckets = 3)

    withSQLConf(SQLConf.AUTO_BUCKETED_SCAN_ENABLED.key -> "false") {
      // No partition pruning
      checkScan(table) { partitions =>
        assert(partitions.size == 3)
        assert(partitions(0).files.length == 5)
        assert(partitions(1).files.length == 0)
        assert(partitions(2).files.length == 2)
      }

      // With partition pruning
      checkScan(table.where("p1=2")) { partitions =>
        assert(partitions.size == 3)
        assert(partitions(0).files.length == 3)
        assert(partitions(1).files.length == 0)
        assert(partitions(2).files.length == 1)
      }
    }
  }

  test("Locality support for FileScanRDD") {
    val partition = FilePartition(0, Array(
      PartitionedFile(InternalRow.empty, sp("fakePath0"), 0, 10, Array("host0", "host1")),
      PartitionedFile(InternalRow.empty, sp("fakePath0"), 10, 20, Array("host1", "host2")),
      PartitionedFile(InternalRow.empty, sp("fakePath1"), 0, 5, Array("host3")),
      PartitionedFile(InternalRow.empty, sp("fakePath2"), 0, 5, Array("host4"))
    ))

    val fakeRDD = new FileScanRDD(
      spark,
      (file: PartitionedFile) => Iterator.empty,
      Seq(partition),
      StructType(Seq.empty)
    )

    assertResult(Set("host0", "host1", "host2")) {
      fakeRDD.preferredLocations(partition).toSet
    }
  }

  test("FileScanRDD input metrics capture FileSystem registered after first periodic sample") {
    def runAndCaptureBytesRead(job: => Unit): Long = {
      val taskBytes = new ArrayBuffer[Long]()
      spark.sparkContext.listenerBus.waitUntilEmpty()
      val listener = new SparkListener {
        override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = {
          taskBytes += taskEnd.taskMetrics.inputMetrics.bytesRead
        }
      }
      spark.sparkContext.addSparkListener(listener)
      try {
        job
        spark.sparkContext.listenerBus.waitUntilEmpty()
      } finally {
        spark.sparkContext.removeSparkListener(listener)
      }
      taskBytes.sum
    }

    val partition = FilePartition(0, Array(
      PartitionedFile(InternalRow.empty, sp("fakePath0"), 0, 10)))
    val expectedBytes = 512L
    val rdd = new FileScanRDD(
      spark,
      (_: PartitionedFile) => new Iterator[InternalRow] {
        private var idx = 0
        override def hasNext: Boolean = idx < 5
        override def next(): InternalRow = {
          // Record 0 triggers the first periodic update (0 % 1000 == 0);
          // record 1 registers a fresh FileSystem after that first sample.
          if (idx == 1) {
            SparkHadoopUtilSuite.registerFreshFileSystemStatistics("filescanlate")
              .incrementBytesRead(expectedBytes)
          }
          idx += 1
          InternalRow.empty
        }
      },
      Seq(partition),
      StructType(Seq.empty))

    assert(runAndCaptureBytesRead(rdd.count()) === expectedBytes)
    assert(runAndCaptureBytesRead(rdd.map(_ => 1).take(2)) === expectedBytes)

    // Coalesced 2-partition scan where the task thread reads partition 0 (512L) and a helper
    // thread lazily opens partition 1 (0L) via hasNext. Closing partition 1 on the task thread
    // has no task-thread baseline, so partition 0's LIFO close() must still restore 512L.
    val p0 = FilePartition(0, Array(PartitionedFile(InternalRow.empty, sp("fakePath0"), 0, 10)))
    val p1 = FilePartition(1, Array(PartitionedFile(InternalRow.empty, sp("fakePath1"), 0, 10)))
    val coalescedRdd = new FileScanRDD(
      spark,
      (file: PartitionedFile) => new Iterator[InternalRow] {
        private var emitted = false
        override def hasNext: Boolean = !emitted
        override def next(): InternalRow = {
          emitted = true
          if (file.urlEncodedPath.contains("fakePath0")) {
            SparkHadoopUtilSuite.registerFreshFileSystemStatistics("filescancoalesce")
              .incrementBytesRead(expectedBytes)
          }
          InternalRow.empty
        }
      },
      Seq(p0, p1),
      StructType(Seq.empty))

    val coalescedBytes = runAndCaptureBytesRead {
      coalescedRdd.coalesce(1).mapPartitions { iter =>
        val buf = new ArrayBuffer[Int]()
        // Consume partition 0's row on the task thread, then let a helper call hasNext to
        // lazily open and drain partition 1.
        assert(iter.hasNext)
        iter.next()
        buf.append(1)
        ThreadUtils.runInNewThread("fileScanCoalesceHelper", false) {
          iter.foreach(_ => buf.append(1))
        }
        buf.iterator
      }.count()
    }
    assert(coalescedBytes === expectedBytes)

    // Reused pooled helper thread primed with prior Hadoop bytes draining an empty FileScanRDD
    // iterator must not charge the empty task for the helper's prior reads.
    val emptyRdd = new FileScanRDD(
      spark,
      (_: PartitionedFile) => Iterator.empty,
      Seq(partition),
      StructType(Seq.empty))
    val emptyBytes = runAndCaptureBytesRead {
      emptyRdd.mapPartitions { iter =>
        val pool = Executors.newSingleThreadExecutor()
        try {
          pool.submit(new Runnable {
            override def run(): Unit = {
              SparkHadoopUtilSuite.registerFreshFileSystemStatistics("filescanpooled")
                .incrementBytesRead(expectedBytes)
            }
          }).get(10, TimeUnit.SECONDS)

          pool.submit(new Runnable {
            override def run(): Unit = {
              while (iter.hasNext) {
                iter.next()
              }
            }
          }).get(10, TimeUnit.SECONDS)
        } finally {
          pool.shutdownNow()
        }
        Iterator.empty
      }.count()
    }
    assert(emptyBytes === 0L)
  }

  test("Locality support for FileScanRDD - one file per partition") {
    withSQLConf(
        SQLConf.FILES_MAX_PARTITION_BYTES.key -> "10",
        SQLConf.IGNORE_DATA_LOCALITY.key -> "false",
        "fs.file.impl" -> classOf[LocalityTestFileSystem].getName,
        "fs.file.impl.disable.cache" -> "true") {
      val table =
        createTable(files = Seq(
          "file1" -> 10,
          "file2" -> 10
        ))

      checkScan(table) { partitions =>
        val Seq(p1, p2) = partitions
        assert(p1.files.length == 1)
        assert(p1.files.flatMap(_.locations).length == 1)
        assert(p2.files.length == 1)
        assert(p2.files.flatMap(_.locations).length == 1)

        val fileScanRDD = getFileScanRDD(table)
        assert(partitions.flatMap(fileScanRDD.preferredLocations).length == 2)
      }
    }
  }

  test("Locality support for FileScanRDD - large file") {
    withSQLConf(
        SQLConf.FILES_MAX_PARTITION_BYTES.key -> "10",
        SQLConf.FILES_OPEN_COST_IN_BYTES.key -> "0",
        SQLConf.IGNORE_DATA_LOCALITY.key -> "false",
        "fs.file.impl" -> classOf[LocalityTestFileSystem].getName,
        "fs.file.impl.disable.cache" -> "true") {
      val table =
        createTable(files = Seq(
          "file1" -> 15,
          "file2" -> 5
        ))

      checkScan(table) { partitions =>
        val Seq(p1, p2) = partitions
        assert(p1.files.length == 1)
        assert(p1.files.flatMap(_.locations).length == 1)
        assert(p2.files.length == 2)
        assert(p2.files.flatMap(_.locations).length == 2)

        val fileScanRDD = getFileScanRDD(table)
        assert(partitions.flatMap(fileScanRDD.preferredLocations).length == 3)
      }
    }
  }

  test("SPARK-15654 do not split non-splittable files") {
    // Check if a non-splittable file is not assigned into partitions
    Seq("gz", "snappy", "lz4").foreach { suffix =>
       val table = createTable(
        files = Seq(s"file1.${suffix}" -> 3, s"file2.${suffix}" -> 1, s"file3.${suffix}" -> 1)
      )
      withSQLConf(
        SQLConf.FILES_MAX_PARTITION_BYTES.key -> "2",
        SQLConf.FILES_OPEN_COST_IN_BYTES.key -> "0") {
        checkScan(table.select($"c1")) { partitions =>
          assert(partitions.size == 2)
          assert(partitions(0).files.length == 1)
          assert(partitions(1).files.length == 2)
        }
      }
    }

    // Check if a splittable compressed file is assigned into multiple partitions
    Seq("bz2").foreach { suffix =>
       val table = createTable(
         files = Seq(s"file1.${suffix}" -> 3, s"file2.${suffix}" -> 1, s"file3.${suffix}" -> 1)
      )
      withSQLConf(
        SQLConf.FILES_MAX_PARTITION_BYTES.key -> "2",
        SQLConf.FILES_OPEN_COST_IN_BYTES.key -> "0") {
        checkScan(table.select($"c1")) { partitions =>
          assert(partitions.size == 3)
          assert(partitions(0).files.length == 1)
          assert(partitions(1).files.length == 2)
          assert(partitions(2).files.length == 1)
        }
      }
    }
  }

  test("SPARK-14959: Do not call getFileBlockLocations on directories") {
    // Setting PARALLEL_PARTITION_DISCOVERY_THRESHOLD to 2. So we will first
    // list file statues at driver side and then for the level of p2, we will list
    // file statues in parallel.
    withSQLConf(
      "fs.file.impl" -> classOf[MockDistributedFileSystem].getName,
      SQLConf.PARALLEL_PARTITION_DISCOVERY_THRESHOLD.key -> "2") {
      withTempPath { path =>
        val tempDir = path.getCanonicalPath

        Seq("p1=1/p2=2/p3=3/file1", "p1=1/p2=3/p3=3/file1").foreach { fileName =>
          val file = new File(tempDir, fileName)
          assert(file.getParentFile.exists() || Utils.createDirectory(file.getParentFile))
          util.stringToFile(file, fileName)
        }

        val fileCatalog = new InMemoryFileIndex(
          sparkSession = spark,
          rootPathsSpecified = Seq(new Path(tempDir)),
          parameters = Map.empty[String, String],
          userSpecifiedSchema = None)
        // This should not fail.
        fileCatalog.listLeafFiles(Seq(new Path(tempDir)))

        // Also have an integration test.
        checkAnswer(
          spark.read.text(tempDir).select("p1", "p2", "p3", "value"),
          Row(1, 2, 3, "p1=1/p2=2/p3=3/file1") :: Row(1, 3, 3, "p1=1/p2=3/p3=3/file1") :: Nil)
      }
    }
  }

  test("[SPARK-16818] partition pruned file scans implement sameResult correctly") {
    Seq("orc", "").foreach { useV1ReaderList =>
      withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> useV1ReaderList) {
        withTempPath { path =>
          val tempDir = path.getCanonicalPath
          spark.range(100)
            .selectExpr("id", "id as b")
            .write
            .partitionBy("id")
            .orc(tempDir)
          val df = spark.read.orc(tempDir)

          def getPlan(df: DataFrame): SparkPlan = {
            df.queryExecution.executedPlan
          }

          assert(getPlan(df.where("id = 2")).sameResult(getPlan(df.where("id = 2"))))
          assert(!getPlan(df.where("id = 2")).sameResult(getPlan(df.where("id = 3"))))
        }
      }
    }
  }

  test("[SPARK-16818] exchange reuse respects differences in partition pruning") {
    spark.conf.set(SQLConf.EXCHANGE_REUSE_ENABLED.key, true)
    withTempPath { path =>
      val tempDir = path.getCanonicalPath
      spark.range(10)
        .selectExpr("id % 2 as a", "id % 3 as b", "id as c")
        .write
        .partitionBy("a")
        .parquet(tempDir)
      val df = spark.read.parquet(tempDir)
      val df1 = df.where("a = 0").groupBy("b").agg("c" -> "sum")
      val df2 = df.where("a = 1").groupBy("b").agg("c" -> "sum")
      checkAnswer(df1.join(df2, "b"), Row(0, 6, 12) :: Row(1, 4, 8) :: Row(2, 10, 5) :: Nil)
    }
  }

  test("spark.files.ignoreCorruptFiles should work in SQL") {
    val inputFile = File.createTempFile("input-", ".gz")
    try {
      // Create a corrupt gzip file
      val byteOutput = new ByteArrayOutputStream()
      val gzip = new GZIPOutputStream(byteOutput)
      try {
        gzip.write(Array[Byte](1, 2, 3, 4))
      } finally {
        gzip.close()
      }
      val bytes = byteOutput.toByteArray
      val o = new FileOutputStream(inputFile)
      try {
        // It's corrupt since we only write half of bytes into the file.
        o.write(bytes.take(bytes.length / 2))
      } finally {
        o.close()
      }
      withSQLConf(SQLConf.IGNORE_CORRUPT_FILES.key -> "false") {
        val e = intercept[SparkException] {
          spark.read.text(inputFile.toURI.toString).collect()
        }
        assert(e.getCause.isInstanceOf[EOFException])
        assert(e.getCause.getMessage === "Unexpected end of input stream")
      }
      withSQLConf(SQLConf.IGNORE_CORRUPT_FILES.key -> "true") {
        assert(spark.read.text(inputFile.toURI.toString).collect().isEmpty)
      }
    } finally {
      inputFile.delete()
    }
  }

  test("[SPARK-18753] keep pushed-down null literal as a filter in Spark-side post-filter") {
    val ds = Seq(Tuple1(Some(true)), Tuple1(None), Tuple1(Some(false))).toDS()
    withTempPath { p =>
      val path = p.getAbsolutePath
      ds.write.parquet(path)
      val readBack = spark.read.parquet(path).filter($"_1" === "true")
      val filtered = ds.filter($"_1" === "true").toDF()
      checkAnswer(readBack, filtered)
    }
  }

  test("SPARK-29768: Column pruning through non-deterministic expressions") {
    withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "parquet") {
      withTempPath { path =>
        spark.range(10)
          .selectExpr("id as key", "id * 3 as s1", "id * 5 as s2")
          .write.format("parquet").save(path.getAbsolutePath)
        val df1 = spark.read.parquet(path.getAbsolutePath)
        val df2 = df1.selectExpr("key", "rand()").where("key > 5")
        val plan = df2.queryExecution.sparkPlan
        val scan = plan.collect { case scan: FileSourceScanExec => scan }
        assert(scan.size === 1)
        assert(scan.head.requiredSchema == StructType(StructField("key", LongType) :: Nil))
      }
    }

    withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "") {
      withTempPath { path =>
        spark.range(10)
          .selectExpr("id as key", "id * 3 as s1", "id * 5 as s2")
          .write.format("parquet").save(path.getAbsolutePath)
        val df1 = spark.read.parquet(path.getAbsolutePath)
        val df2 = df1.selectExpr("key", "rand()").where("key > 5")
        val plan = df2.queryExecution.optimizedPlan
        val scan = plan.collect { case r: DataSourceV2ScanRelation => r }
        assert(scan.size === 1)
        assert(scan.head.scan.readSchema() == StructType(StructField("key", LongType) :: Nil))
      }
    }
  }

  test("SPARK-32019: Add spark.sql.files.minPartitionNum config") {
    withSQLConf(SQLConf.FILES_MIN_PARTITION_NUM.key -> "1") {
      val table =
        createTable(files = Seq(
          "file1" -> 1,
          "file2" -> 1,
          "file3" -> 1
        ))
      assert(table.rdd.partitions.length == 1)
    }

    withSQLConf(SQLConf.FILES_MIN_PARTITION_NUM.key -> "10") {
      val table =
        createTable(files = Seq(
          "file1" -> 1,
          "file2" -> 1,
          "file3" -> 1
        ))
      assert(table.rdd.partitions.length == 3)
    }

    withSQLConf(
      SQLConf.FILES_MAX_PARTITION_BYTES.key -> "2MB",
      SQLConf.FILES_OPEN_COST_IN_BYTES.key -> String.valueOf(4 * 1024 * 1024)) {

      withSQLConf(SQLConf.FILES_MIN_PARTITION_NUM.key -> "8") {
        val partitions = (1 to 12).map(i => s"file$i" -> 2 * 1024 * 1024)
        val table = createTable(files = partitions)
        // partition is limited by filesMaxPartitionBytes(2MB)
        assert(table.rdd.partitions.length == 12)
      }

      withSQLConf(SQLConf.FILES_MIN_PARTITION_NUM.key -> "16") {
        val partitions = (1 to 12).map(i => s"file$i" -> 4 * 1024 * 1024)
        val table = createTable(files = partitions)
        assert(table.rdd.partitions.length == 24)
      }
    }
  }

  test("SPARK-32352: Partially push down support data filter if it mixed in partition filters") {
    val table =
      createTable(
        files = Seq(
          "p1=1/file1" -> 10,
          "p1=2/file2" -> 10,
          "p1=3/file3" -> 10,
          "p1=4/file4" -> 10))

    checkScan(table.where("(c1 = 1) OR (c1 = 2)")) { partitions =>
      assert(partitions.size == 1, "when checking partitions")
    }
    checkDataFilters(Set(IsNotNull("c1"), Or(EqualTo("c1", 1), EqualTo("c1", 2))))

    checkScan(table.where("(p1 = 1 AND c1 = 1) OR (p1 = 2 and c1 = 2)")) { partitions =>
      assert(partitions.size == 1, "when checking partitions")
    }
    checkDataFilters(Set(IsNotNull("c1"), Or(EqualTo("c1", 1), EqualTo("c1", 2))))

    checkScan(table.where("(p1 = '1' AND c1 = 2) OR (c1 = 1 OR p1 = '2')")) { partitions =>
      assert(partitions.size == 1, "when checking partitions")
    }
    checkDataFilters(Set.empty)

    checkScan(table.where("p1 = '1' OR (p1 = '2' AND c1 = 1)")) { partitions =>
      assert(partitions.size == 1, "when checking partitions")
    }
    checkDataFilters(Set.empty)
  }

  test("SPARK-60632: Filters on an aliased LIKE/RLIKE column are pushed into the file scan") {
    withTempPath { path =>
      spark.range(20)
        .selectExpr("CAST(id AS STRING) AS name", "CONCAT('v', id % 4) AS part")
        .write.partitionBy("part").parquet(path.getCanonicalPath)
      val table = spark.read.parquet(path.getCanonicalPath)

      def scanOf(df: DataFrame): FileSourceScanExec =
        df.queryExecution.sparkPlan.collectFirst { case s: FileSourceScanExec => s }.get
      def hasRegex(filters: Seq[Expression]): Boolean =
        filters.exists(_.exists(_.isInstanceOf[StringRegexExpression]))

      Seq(
        "part RLIKE '^v1'" -> 1,
        "part RLIKE 'v[12].*'" -> 2,
        "part LIKE '_1' OR part = 'v2'" -> 2).foreach { case (pred, numPartitions) =>
        withClue(pred) {
          val df = table.selectExpr("name", s"$pred AS p").where("p")
          val scan = scanOf(df)
          assert(hasRegex(scan.partitionFilters))
          assert(scan.selectedPartitions.partitionCount == numPartitions)
          checkAnswer(df, table.where(pred).selectExpr("name", "true AS p"))
        }
      }

      val df = table.selectExpr("part", "name RLIKE '^1' AS p").where("p")
      assert(hasRegex(scanOf(df).dataFilters))
      checkAnswer(df, table.where("name RLIKE '^1'").selectExpr("part", "true AS p"))
    }
  }

  test(s"SPARK-44021: Test ${SQLConf.FILES_MAX_PARTITION_NUM.key} works as expected") {
    withSQLConf(SQLConf.FILES_MAX_PARTITION_BYTES.key -> "128MB") {
      val files =
        Range(0, 300000).map(p => PartitionedFile(InternalRow.empty, sp(s"$p"), 0, 50000000))
      val maxPartitionBytes = conf.filesMaxPartitionBytes
      val defaultPartitions = FilePartition.getFilePartitions(spark, files, maxPartitionBytes)
      assert(defaultPartitions.size === 150000)

      withSQLConf(SQLConf.FILES_MAX_PARTITION_NUM.key -> "20000") {
        val partitions = FilePartition.getFilePartitions(spark, files, maxPartitionBytes)
        assert(partitions.size === 20000)
      }

      withSQLConf(SQLConf.FILES_MAX_PARTITION_NUM.key -> "50000") {
        val partitions = FilePartition.getFilePartitions(spark, files, maxPartitionBytes)
        assert(partitions.size === 50000)
      }

      withSQLConf(SQLConf.FILES_MAX_PARTITION_NUM.key -> "200000") {
        val partitions = FilePartition.getFilePartitions(spark, files, maxPartitionBytes)
        assert(partitions.size === defaultPartitions.size)
      }
    }
  }

  // Helpers for checking the arguments passed to the FileFormat.

  protected val checkPartitionSchema =
    checkArgument("partition schema", _.partitionSchema, _: StructType)
  protected val checkDataSchema =
    checkArgument("data schema", _.dataSchema, _: StructType)
  protected val checkDataFilters =
    checkArgument("data filters", _.filters.toSet, _: Set[Filter])

  /** Helper for building checks on the arguments passed to the reader. */
  protected def checkArgument[T](name: String, arg: LastArguments.type => T, expected: T): Unit = {
    if (arg(LastArguments) != expected) {
      fail(
        s"""
           |Wrong $name
           |expected: $expected
           |actual: ${arg(LastArguments)}
         """.stripMargin)
    }
  }

  /** Returns a resolved expression for `str` in the context of `df`. */
  def resolve(df: DataFrame, str: String): Expression = {
    df.select(expr(str)).queryExecution.analyzed.expressions.head.children.head
  }

  /** Returns a set with all the filters present in the physical plan. */
  def getPhysicalFilters(df: DataFrame): ExpressionSet = {
    ExpressionSet(
      df.queryExecution.executedPlan.collect {
        case execution.FilterExec(f, _) => splitConjunctivePredicates(f)
      }.flatten)
  }

  /** Plans the query and calls the provided validation function with the planned partitioning. */
  def checkScan(df: DataFrame)(func: Seq[FilePartition] => Unit): Unit = {
    func(getFileScanRDD(df).filePartitions)
  }

  /**
   * Constructs a new table given a list of file names and sizes expressed in bytes. The table
   * is written out in a temporary directory and any nested directories in the files names
   * are automatically created.
   *
   * When `buckets` is > 0 the returned [[DataFrame]] will have metadata specifying that number of
   * buckets.  However, it is the responsibility of the caller to assign files to each bucket
   * by appending the bucket id to the file names.
   */
  def createTable(
      files: Seq[(String, Int)],
      buckets: Int = 0): DataFrame = {
    val tempDir = Utils.createTempDir()
    files.foreach {
      case (name, size) =>
        val file = new File(tempDir, name)
        assert(file.getParentFile.exists() || Utils.createDirectory(file.getParentFile))
        util.stringToFile(file, "*".repeat(size))
    }

    val df = spark.read
      .format(classOf[TestFileFormat].getName)
      .load(tempDir.getCanonicalPath)

    if (buckets > 0) {
      val bucketed = df.queryExecution.analyzed transform {
        case l @ LogicalRelationWithTable(r: HadoopFsRelation, _) =>
          l.copy(relation =
            r.copy(bucketSpec =
              Some(BucketSpec(numBuckets = buckets, "c1" :: Nil, Nil)))(r.sparkSession))
      }
      Dataset.ofRows(spark, bucketed)
    } else {
      df
    }
  }

  def getFileScanRDD(df: DataFrame): FileScanRDD = {
    df.queryExecution.executedPlan.collect {
      case scan: DataSourceScanExec if scan.inputRDDs().head.isInstanceOf[FileScanRDD] =>
        scan.inputRDDs().head.asInstanceOf[FileScanRDD]
    }.headOption.getOrElse {
      fail(s"No FileScan in query\n${df.queryExecution}")
    }
  }
}

/** Holds the last arguments passed to [[TestFileFormat]]. */
object LastArguments {
  var partitionSchema: StructType = _
  var dataSchema: StructType = _
  var filters: Seq[Filter] = _
  var options: Map[String, String] = _
}

/** A test [[FileFormat]] that records the arguments passed to buildReader, and returns nothing. */
case class TestFileFormat() extends TextBasedFileFormat {

  override def toString: String = "TestFileFormat"

  /**
   * When possible, this method should return the schema of the given `files`.  When the format
   * does not support inference, or no valid files are given should return None.  In these cases
   * Spark will require that user specify the schema manually.
   */
  override def inferSchema(
      sparkSession: SparkSession,
      options: Map[String, String],
      files: Seq[FileStatus]): Option[StructType] =
    Some(
      StructType(Nil)
          .add("c1", IntegerType)
          .add("c2", IntegerType))

  /**
   * Prepares a write job and returns an [[OutputWriterFactory]].  Client side job preparation can
   * be put here.  For example, user defined output committer can be configured here
   * by setting the output committer class in the conf of spark.sql.sources.outputCommitterClass.
   */
  override def prepareWrite(
      sparkSession: SparkSession,
      job: Job,
      options: Map[String, String],
      dataSchema: StructType): OutputWriterFactory = {
    throw new UnsupportedOperationException("JUST FOR TESTING")
  }

  override def buildReader(
      sparkSession: SparkSession,
      dataSchema: StructType,
      partitionSchema: StructType,
      requiredSchema: StructType,
      filters: Seq[Filter],
      options: Map[String, String],
      hadoopConf: Configuration): PartitionedFile => Iterator[InternalRow] = {

    // Record the arguments so they can be checked in the test case.
    LastArguments.partitionSchema = partitionSchema
    LastArguments.dataSchema = requiredSchema
    LastArguments.filters = filters
    LastArguments.options = options

    (file: PartitionedFile) => { Iterator.empty }
  }
}


class LocalityTestFileSystem extends RawLocalFileSystem {
  private val invocations = new AtomicInteger(0)

  override def getFileBlockLocations(
      file: FileStatus, start: Long, len: Long): Array[BlockLocation] = {
    require(!file.isDirectory, "The file path can not be a directory.")
    val count = invocations.getAndAdd(1)
    Array(new BlockLocation(Array(s"host$count:50010"), Array(s"host$count"), 0, len))
  }
}

// This file system is for SPARK-14959 (DistributedFileSystem will throw an exception
// if we call getFileBlockLocations on a dir).
class MockDistributedFileSystem extends RawLocalFileSystem {

  override def getFileBlockLocations(
      file: FileStatus, start: Long, len: Long): Array[BlockLocation] = {
    require(!file.isDirectory, "The file path can not be a directory.")
    super.getFileBlockLocations(file, start, len)
  }
}
