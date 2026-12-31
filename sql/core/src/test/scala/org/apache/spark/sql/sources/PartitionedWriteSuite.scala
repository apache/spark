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

package org.apache.spark.sql.sources

import java.io.{File, IOException}
import java.sql.Timestamp

import org.apache.hadoop.fs.Path
import org.apache.hadoop.mapreduce.{JobContext, TaskAttemptContext}
import org.apache.hadoop.mapreduce.lib.output.{PathOutputCommitter, PathOutputCommitterFactory}

import org.apache.spark.TestUtils
import org.apache.spark.internal.Logging
import org.apache.spark.internal.io.FileNameSpec
import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.catalog.ExternalCatalogUtils
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.execution.datasources.SQLHadoopMapReduceCommitProtocol
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.sql.types.DayTimeIntervalType.{DAY, MINUTE, SECOND}
import org.apache.spark.sql.types.YearMonthIntervalType.{MONTH, YEAR}
import org.apache.spark.util.Utils

private class OnlyDetectCustomPathFileCommitProtocol(jobId: String, path: String)
  extends SQLHadoopMapReduceCommitProtocol(jobId, path)
    with Serializable with Logging {

  override def newTaskTempFileAbsPath(
      taskContext: TaskAttemptContext, absoluteDir: String, spec: FileNameSpec): String = {
    throw new Exception("there should be no custom partition path")
  }
}

class PartitionedWriteSuite extends SharedSparkSession {
  import testImplicits._

  test("SPARK-63249: TIMESTAMP partitions in the hour repeated by a DST change") {
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/New_York") {
      withTable("t") {
        // Both instants are 01:00 local time in New York.
        val earlier = "TIMESTAMP'2024-11-03 05:00:00Z'"
        val later = "TIMESTAMP'2024-11-03 06:00:00Z'"
        val query = "SELECT id, unix_seconds(ts) FROM t"

        sql("CREATE TABLE t (id INT, ts TIMESTAMP) USING parquet PARTITIONED BY (ts)")
        sql(s"INSERT INTO t VALUES (1, $earlier), (2, $later)")
        checkAnswer(sql(query), Seq(Row(1, 1730610000L), Row(2, 1730613600L)))
        checkAnswer(sql(s"SELECT id FROM t WHERE ts = $later"), Row(2))
        assert(sql("SHOW PARTITIONS t").count() == 2)

        withSQLConf(SQLConf.PARTITION_OVERWRITE_MODE.key -> "dynamic") {
          sql(s"INSERT OVERWRITE t SELECT 3, $earlier")
        }
        checkAnswer(sql(query), Seq(Row(3, 1730610000L), Row(2, 1730613600L)))

        // Partition type inference must still see a timestamp.
        val inferred = spark.read.parquet(
          spark.sessionState.catalog.getTableMetadata(
            spark.sessionState.sqlParser.parseTableIdentifier("t")).location.toString)
        assert(inferred.schema("ts").dataType == TimestampType)

        sql("ALTER TABLE t DROP PARTITION (ts = '2024-11-03 06:00:00Z')")
        checkAnswer(sql(query), Row(3, 1730610000L))

        // A typed literal must pick the same partition as the quoted string.
        sql(s"INSERT INTO t VALUES (4, $later)")
        sql(s"ALTER TABLE t DROP PARTITION (ts = $later)")
        checkAnswer(sql(query), Row(3, 1730610000L))

        sql(s"INSERT OVERWRITE t PARTITION (ts = $later) SELECT 5")
        checkAnswer(sql(query), Seq(Row(3, 1730610000L), Row(5, 1730613600L)))
      }
    }
  }

  test("SPARK-63249: infer a TIMESTAMP with an offset in a zone without that repeated hour") {
    withTempPath { path =>
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/New_York") {
        sql("SELECT 1 AS id, TIMESTAMP'2024-11-03 06:00:00Z' AS ts")
          .write.partitionBy("ts").parquet(path.getCanonicalPath)
      }
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
        val inferred = spark.read.parquet(path.getCanonicalPath)
        assert(inferred.schema("ts").dataType == TimestampType)
        checkAnswer(inferred.selectExpr("id", "unix_seconds(ts)"), Row(1, 1730613600L))
      }
    }
  }

  test("write many partitions") {
    val path = Utils.createTempDir()
    path.delete()

    val df = spark.range(100).select($"id", lit(1).as("data"))
    df.write.partitionBy("id").save(path.getCanonicalPath)

    checkAnswer(
      spark.read.load(path.getCanonicalPath),
      (0 to 99).map(Row(1, _)).toSeq)

    Utils.deleteRecursively(path)
  }

  test("write many partitions with repeats") {
    val path = Utils.createTempDir()
    path.delete()

    val base = spark.range(100)
    val df = base.union(base).select($"id", lit(1).as("data"))
    df.write.partitionBy("id").save(path.getCanonicalPath)

    checkAnswer(
      spark.read.load(path.getCanonicalPath),
      (0 to 99).map(Row(1, _)).toSeq ++ (0 to 99).map(Row(1, _)).toSeq)

    Utils.deleteRecursively(path)
  }

  test("partitioned columns should appear at the end of schema") {
    withTempPath { f =>
      val path = f.getAbsolutePath
      Seq(1 -> "a").toDF("i", "j").write.partitionBy("i").parquet(path)
      assert(spark.read.parquet(path).schema.map(_.name) == Seq("j", "i"))
    }
  }

  test("maxRecordsPerFile setting in non-partitioned write path") {
    withTempDir { f =>
      spark.range(start = 0, end = 4, step = 1, numPartitions = 1)
        .write.option("maxRecordsPerFile", 1).mode("overwrite").parquet(f.getAbsolutePath)
      assert(TestUtils.recursiveList(f).count(_.getAbsolutePath.endsWith("parquet")) == 4)

      spark.range(start = 0, end = 4, step = 1, numPartitions = 1)
        .write.option("maxRecordsPerFile", 2).mode("overwrite").parquet(f.getAbsolutePath)
      assert(TestUtils.recursiveList(f).count(_.getAbsolutePath.endsWith("parquet")) == 2)

      spark.range(start = 0, end = 4, step = 1, numPartitions = 1)
        .write.option("maxRecordsPerFile", -1).mode("overwrite").parquet(f.getAbsolutePath)
      assert(TestUtils.recursiveList(f).count(_.getAbsolutePath.endsWith("parquet")) == 1)
    }
  }

  test("maxRecordsPerFile setting in dynamic partition writes") {
    withTempDir { f =>
      spark.range(start = 0, end = 4, step = 1, numPartitions = 1).selectExpr("id", "id id1")
        .write
        .partitionBy("id")
        .option("maxRecordsPerFile", 1)
        .mode("overwrite")
        .parquet(f.getAbsolutePath)
      assert(TestUtils.recursiveList(f).count(_.getAbsolutePath.endsWith("parquet")) == 4)
    }
  }

  test("append data to an existing partitioned table without custom partition path") {
    withTable("t") {
      withSQLConf(SQLConf.FILE_COMMIT_PROTOCOL_CLASS.key ->
        classOf[OnlyDetectCustomPathFileCommitProtocol].getName) {
        Seq((1, 2)).toDF("a", "b").write.partitionBy("b").saveAsTable("t")
        // if custom partition path is detected by the task, it will throw an Exception
        // from OnlyDetectCustomPathFileCommitProtocol above.
        Seq((3, 2)).toDF("a", "b").write.mode("append").partitionBy("b").saveAsTable("t")
      }
    }
  }

  private def checkPartitionValues(file: File, expected: String): Unit = {
    val dir = file.getParentFile()
    val value = ExternalCatalogUtils.unescapePathName(
      dir.getName.substring(dir.getName.indexOf("=") + 1))
    assert(value == expected)
  }

  test("timeZone setting in dynamic partition writes") {
    val ts = Timestamp.valueOf("2016-12-01 00:00:00")
    val df = Seq((1, ts)).toDF("i", "ts")
    withTempPath { f =>
      df.write.partitionBy("ts").parquet(f.getAbsolutePath)
      val files = TestUtils.recursiveList(f).filter(_.getAbsolutePath.endsWith("parquet"))
      assert(files.length == 1)
      checkPartitionValues(files.head, "2016-12-01 00:00:00")
    }
    withTempPath { f =>
      df.write.option(DateTimeUtils.TIMEZONE_OPTION, "UTC")
        .partitionBy("ts").parquet(f.getAbsolutePath)
      val files = TestUtils.recursiveList(f).filter(_.getAbsolutePath.endsWith("parquet"))
      assert(files.length == 1)
      // use timeZone option utcTz.getId to format partition value.
      checkPartitionValues(files.head, "2016-12-01 08:00:00")
    }
    withTempPath { f =>
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
        df.write.partitionBy("ts").parquet(f.getAbsolutePath)
        val files = TestUtils.recursiveList(f).filter(_.getAbsolutePath.endsWith("parquet"))
        assert(files.length == 1)
        // if there isn't timeZone option, then use session local timezone.
        checkPartitionValues(files.head, "2016-12-01 08:00:00")
      }
    }
  }

  test("SPARK-31968: duplicate partition columns check") {
    withTempPath { f =>
      checkError(
        exception = intercept[AnalysisException] {
          Seq((3, 2)).toDF("a", "b").write.partitionBy("b", "b").csv(f.getAbsolutePath)
        },
        condition = "COLUMN_ALREADY_EXISTS",
        parameters = Map("columnName" -> "`b`"))
    }
  }

  test("SPARK-27194 SPARK-29302: Fix commit collision in dynamic partition overwrite mode") {
    withSQLConf(SQLConf.PARTITION_OVERWRITE_MODE.key ->
      SQLConf.PartitionOverwriteMode.DYNAMIC.toString,
      SQLConf.FILE_COMMIT_PROTOCOL_CLASS.key ->
        classOf[PartitionFileExistCommitProtocol].getName) {
      withTempDir { d =>
        withTable("t") {
          sql(
            s"""
               | create table t(c1 int, p1 int) using parquet partitioned by (p1)
               | location '${d.getAbsolutePath}'
            """.stripMargin)

          val df = Seq((1, 2)).toDF("c1", "p1")
          df.write
            .partitionBy("p1")
            .mode("overwrite")
            .saveAsTable("t")
          checkAnswer(sql("select * from t"), df)
        }
      }
    }
  }

  test("SPARK-60366: Dynamic partition overwrite with a committer that is not " +
      "a FileOutputCommitter") {
    // Hadoop 3.3.5+ binds `abfs` and `gs` to the manifest committer, which is not a
    // FileOutputCommitter. Bind it to the local file system to test the same code path.
    withSQLConf(SQLConf.PARTITION_OVERWRITE_MODE.key ->
      SQLConf.PartitionOverwriteMode.DYNAMIC.toString,
      "mapreduce.outputcommitter.factory.scheme.file" ->
        "org.apache.hadoop.mapreduce.lib.output.committer.manifest.ManifestCommitterFactory") {
      Seq("json", "orc").foreach { format =>
        withTempDir { d =>
          withTable("t") {
            sql(s"CREATE TABLE t(c1 INT, p1 INT) USING $format PARTITIONED BY (p1) " +
              s"LOCATION '${d.getAbsolutePath}'")
            sql("INSERT INTO t VALUES (1, 1), (2, 2)")
            // Unlike FileOutputCommitter, the manifest committer writes a JSON summary.
            assert(new File(d, "_SUCCESS").length() > 0)

            sql("INSERT OVERWRITE TABLE t PARTITION(p1) SELECT 3, 1")
            checkAnswer(spark.table("t"), Seq(Row(3, 1), Row(2, 2)))
          }
        }
      }
    }
  }

  test("SPARK-60366: Dynamic partition overwrite keeps the existing partitions if the " +
      "committer deletes the staged files") {
    withSQLConf(SQLConf.PARTITION_OVERWRITE_MODE.key ->
      SQLConf.PartitionOverwriteMode.DYNAMIC.toString) {
      withTempDir { d =>
        withTable("t") {
          sql(s"CREATE TABLE t(c1 INT, p1 INT) USING json PARTITIONED BY (p1) " +
            s"LOCATION '${d.getAbsolutePath}'")
          sql("INSERT INTO t VALUES (1, 1), (2, 2)")

          withSQLConf("mapreduce.outputcommitter.factory.scheme.file" ->
              classOf[OutputDeletingCommitterFactory].getName) {
            val e = intercept[IOException] {
              sql("INSERT OVERWRITE TABLE t PARTITION(p1) SELECT 3, 1")
            }
            assert(e.getMessage.contains("No destination partition was changed"))
          }
          checkAnswer(spark.table("t"), Seq(Row(1, 1), Row(2, 2)))
        }
      }
    }
  }

  test("SPARK-37231, SPARK-37240: Dynamic writes/reads of ANSI interval partitions") {
    Seq("parquet", "json").foreach { format =>
      Seq(
        "INTERVAL '100' YEAR" -> YearMonthIntervalType(YEAR),
        "INTERVAL '-1-1' YEAR TO MONTH" -> YearMonthIntervalType(YEAR, MONTH),
        "INTERVAL '1000 02:03:04.123' DAY TO SECOND" -> DayTimeIntervalType(DAY, SECOND),
        "INTERVAL '-10' MINUTE" -> DayTimeIntervalType(MINUTE)
      ).foreach { case (intervalStr, intervalType) =>
        withTempPath { f =>
          val df = sql(s"select 0 AS id, $intervalStr AS diff")
          assert(df.schema("diff").dataType === intervalType)
          df.write
            .partitionBy("diff")
            .format(format)
            .save(f.getAbsolutePath)
          val files = TestUtils.recursiveList(f).filter(_.getAbsolutePath.endsWith(format))
          assert(files.length == 1)
          checkPartitionValues(files.head, intervalStr)
          val schema = new StructType()
            .add("id", IntegerType)
            .add("diff", intervalType)
          checkAnswer(spark.read.schema(schema).format(format).load(f.getAbsolutePath), df)
        }
      }
    }
  }

  test("Dynamic writes/reads of TIME partitions") {
    Seq(
      "00:00:00" -> TimeType(0),
      "00:00:00.00109" -> TimeType(5),
      "00:01:02.999999" -> TimeType(6),
      "12:00:00" -> TimeType(1),
      "23:59:59.000001" -> TimeType(),
      "23:59:59.999999" -> TimeType(6),
      "00:00:00.0000019" -> TimeType(7),
      "12:34:56.12345678" -> TimeType(8),
      "23:59:59.999999999" -> TimeType(9)
    ).foreach { case (timeStr, timeType) =>
      withTempPath { f =>
        val df = sql(s"select 0 AS id, cast('$timeStr' as ${timeType.sql}) AS tt")
        assert(df.schema("tt").dataType === timeType)
        df.write
          .partitionBy("tt")
          .format("parquet")
          .save(f.getAbsolutePath)
        val files = TestUtils.recursiveList(f).filter(_.getAbsolutePath.endsWith("parquet"))
        assert(files.length == 1)
        checkPartitionValues(files.head, timeStr)
        val schema = new StructType()
          .add("id", IntegerType)
          .add("tt", timeType)
        checkAnswer(spark.read.schema(schema).format("parquet").load(f.getAbsolutePath), df)
      }
    }
  }

  test("SPARK-57813: Dynamic writes/reads of nanosecond TIMESTAMP_NTZ partitions") {
    Seq(
      "2019-01-01 12:00:00.0000019" -> TimestampNTZNanosType(7),
      "2019-01-01 12:34:56.12345678" -> TimestampNTZNanosType(8),
      "2019-01-01 23:59:59.999999999" -> TimestampNTZNanosType(9)
    ).foreach { case (tsStr, tsType) =>
      withTempPath { f =>
        val df = sql(s"select 0 AS id, cast('$tsStr' as ${tsType.sql}) AS tt")
        assert(df.schema("tt").dataType === tsType)
        df.write
          .partitionBy("tt")
          .format("parquet")
          .save(f.getAbsolutePath)
        val files = TestUtils.recursiveList(f).filter(_.getAbsolutePath.endsWith("parquet"))
        assert(files.length == 1)
        checkPartitionValues(files.head, tsStr)
        val schema = new StructType()
          .add("id", IntegerType)
          .add("tt", tsType)
        val read = spark.read.schema(schema).format("parquet").load(f.getAbsolutePath)
        checkAnswer(read, df)
        // pruning on the nanos partition value: the matching predicate keeps the row
        checkAnswer(read.where(s"tt = cast('$tsStr' as ${tsType.sql})"), df)
        // and a deliberately non-matching predicate excludes the partition entirely
        checkAnswer(
          read.where(s"tt = cast('2020-02-02 02:02:02' as ${tsType.sql})"), Seq.empty[Row])
      }
    }
  }

  test("SPARK-57813: Dynamic writes/reads of nanosecond TIMESTAMP_LTZ partitions") {
    // The LTZ write directory string depends on the session zone, so pin it for determinism.
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      Seq(
        "2019-01-01 12:00:00.0000019" -> TimestampLTZNanosType(7),
        "2019-01-01 12:34:56.12345678" -> TimestampLTZNanosType(8),
        "2019-01-01 23:59:59.999999999" -> TimestampLTZNanosType(9)
      ).foreach { case (tsStr, tsType) =>
        withTempPath { f =>
          val df = sql(s"select 0 AS id, cast('$tsStr' as ${tsType.sql}) AS tt")
          assert(df.schema("tt").dataType === tsType)
          df.write
            .partitionBy("tt")
            .format("parquet")
            .save(f.getAbsolutePath)
          val files = TestUtils.recursiveList(f).filter(_.getAbsolutePath.endsWith("parquet"))
          assert(files.length == 1)
          checkPartitionValues(files.head, tsStr)
          val schema = new StructType()
            .add("id", IntegerType)
            .add("tt", tsType)
          val read = spark.read.schema(schema).format("parquet").load(f.getAbsolutePath)
          checkAnswer(read, df)
          // pruning on the nanos partition value: the matching predicate keeps the row
          checkAnswer(read.where(s"tt = cast('$tsStr' as ${tsType.sql})"), df)
          // and a deliberately non-matching predicate excludes the partition entirely
          checkAnswer(
            read.where(s"tt = cast('2020-02-02 02:02:02' as ${tsType.sql})"), Seq.empty[Row])
        }
      }
    }
  }
}

/**
 * A file commit protocol with pre-created partition file. when try to overwrite partition dir
 * in dynamic partition mode, FileAlreadyExist exception would raise without SPARK-27194
 */
private class PartitionFileExistCommitProtocol(
    jobId: String,
    path: String,
    dynamicPartitionOverwrite: Boolean)
  extends SQLHadoopMapReduceCommitProtocol(jobId, path, dynamicPartitionOverwrite) {
  override def setupJob(jobContext: JobContext): Unit = {
    super.setupJob(jobContext)
    val stagingDir = new File(new Path(path).toUri.getPath, s".spark-staging-$jobId")
    Utils.createDirectory(stagingDir)
    val stagingPartDir = new File(stagingDir, "p1=2")
    Utils.createDirectory(stagingPartDir)
    val conflictTaskFile = new File(stagingPartDir, s"part-00000-$jobId.c000.snappy.parquet")
    conflictTaskFile.createNewFile()
  }
}

/**
 * Creates committers that delete their output directory on job commit, like the S3A directory
 * staging committer in the `replace` conflict mode.
 */
private class OutputDeletingCommitterFactory extends PathOutputCommitterFactory {
  override def createOutputCommitter(
      outputPath: Path,
      context: TaskAttemptContext): PathOutputCommitter = {
    new PathOutputCommitter(outputPath, context) {
      override def getOutputPath: Path = outputPath
      override def getWorkPath: Path = outputPath
      override def setupJob(jobContext: JobContext): Unit = {}
      override def setupTask(taskContext: TaskAttemptContext): Unit = {}
      override def needsTaskCommit(taskContext: TaskAttemptContext): Boolean = false
      override def commitTask(taskContext: TaskAttemptContext): Unit = {}
      override def abortTask(taskContext: TaskAttemptContext): Unit = {}
      override def commitJob(jobContext: JobContext): Unit = {
        outputPath.getFileSystem(jobContext.getConfiguration).delete(outputPath, true)
      }
    }
  }
}
