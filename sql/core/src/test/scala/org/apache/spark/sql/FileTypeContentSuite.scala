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

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.Files

import scala.jdk.CollectionConverters._

import org.apache.spark.{SparkException, SparkRuntimeException, SparkThrowable}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.{CodegenObjectFactoryMode, Literal}
import org.apache.spark.sql.catalyst.expressions.fileref.LoadFileContent
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Join, LocalRelation, LogicalPlan}
import org.apache.spark.sql.catalyst.plans.physical.HashPartitioning
import org.apache.spark.sql.catalyst.util.AUTO_GENERATED_ALIAS
import org.apache.spark.sql.execution.{ExtendedMode, FileSourceScanExec, FilterExec, SparkPlan, TakeOrderedAndProjectExec}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.execution.datasources.v2.FileScan
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.functions.{call_function, col, lit}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.{StreamTest, Trigger}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.SerializableConfiguration

/**
 * Tests for the cast of a FILE to BINARY and STRING, which reads the bytes of the file: through
 * the analyzers, the Parquet data source, the code generation modes and streaming.
 */
class FileTypeContentSuite extends StreamTest with AdaptiveSparkPlanHelper {
  import testImplicits._

  private def readsFile(plan: SparkPlan): Boolean =
    plan.expressions.exists(_.exists(_.isInstanceOf[LoadFileContent]))

  private val schema = new StructType().add("id", IntegerType).add("f", FileType.external)

  private val digits = "0123456789".getBytes(StandardCharsets.UTF_8)

  private def utf8(s: String): Array[Byte] = s.getBytes(StandardCharsets.UTF_8)

  private def filesDf(refs: (Int, FileRef)*): DataFrame =
    spark.createDataFrame(refs.map { case (id, f) => Row(id, f) }.asJava, schema)

  private def writeFile(dir: File, name: String, content: Array[Byte]): String = {
    val file = new File(dir, name)
    Files.write(file.toPath, content)
    file.toURI.toString
  }

  /**
   * Registers the view `files` over a Parquet table of the references, so that the files are read
   * by tasks, as they are from a table.
   */
  private def withFilesView(refs: (Int, FileRef)*)(body: => Unit): Unit = {
    withTempPath { dir =>
      filesDf(refs: _*).write.parquet(dir.getCanonicalPath)
      withTempView("files") {
        spark.read.parquet(dir.getCanonicalPath).createOrReplaceTempView("files")
        body
      }
    }
  }

  /**
   * Registers the view `files` over FILE literals, which the single-pass analyzer supports, unlike
   * a view over a file source. Each row is (id, uri, offset, size).
   */
  private def withLiteralFilesView(rows: (Int, String, Option[Long], Option[Long])*)(
      body: => Unit): Unit = {
    val selects = rows.map { case (id, uri, offset, size) =>
      s"SELECT $id AS id, CAST(named_struct('uri', '$uri', " +
        s"'offset', CAST(${offset.map(_.toString).getOrElse("NULL")} AS BIGINT), " +
        s"'size', CAST(${size.map(_.toString).getOrElse("NULL")} AS BIGINT), " +
        "'content_type', CAST(NULL AS STRING), 'checksum', CAST(NULL AS STRING)) AS FILE) AS f"
    }
    withTempView("files") {
      sql(s"CREATE TEMPORARY VIEW files AS ${selects.mkString(" UNION ALL ")}")
      body
    }
  }

  private def ref(uri: String, offset: java.lang.Long = null, size: java.lang.Long = null)
    : FileRef = new FileRef(uri, offset, size, null, null)

  // The error of a read reaches the driver wrapped in the exception of the failed job.
  private def loadError(body: => Any): SparkThrowable = {
    val e = intercept[Throwable](body)
    Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).collectFirst {
      case t: SparkThrowable if Option(t.getCondition).exists(_.startsWith("LOAD_FILE_ERROR")) => t
    }.getOrElse(fail(s"No LOAD_FILE_ERROR in the chain of $e", e))
  }

  private def checkLoadError(condition: String, parameters: Map[String, String])(
      body: => Any): Unit = {
    checkError(
      exception = loadError(body),
      condition = condition,
      sqlState = Some("22KD1"),
      parameters = parameters)
  }

  test("CAST to BINARY and STRING reads the bytes of a file") {
    withTempDir { dir =>
      val uri = writeFile(dir, "a.txt", digits)
      withFilesView((1, ref(uri))) {
        checkAnswer(
          sql("SELECT CAST(f AS BINARY), CAST(f AS STRING), TRY_CAST(f AS BINARY), " +
            "TRY_CAST(f AS STRING) FROM files"),
          Row(digits, "0123456789", digits, "0123456789"))
        // The Column API and the Dataset API build the same cast.
        checkAnswer(
          spark.table("files").select(col("f").cast("binary"), col("f").cast(StringType)),
          Row(digits, "0123456789"))
      }
    }
  }

  test("a range of a file, from the start or at an offset") {
    withTempDir { dir =>
      val uri = writeFile(dir, "a.txt", digits)
      withFilesView(
        (1, ref(uri, size = 4L)),
        (2, ref(uri, 0L, 4L)),
        (3, ref(uri, 3L, 4L)),
        (4, ref(uri, 10L, 0L)),
        (5, ref(uri, 3L, 0L))) {
        checkAnswer(
          sql("SELECT id, CAST(f AS STRING) FROM files"),
          Seq(Row(1, "0123"), Row(2, "0123"), Row(3, "3456"), Row(4, ""), Row(5, "")))
      }
    }
  }

  test("an empty file and a NULL FILE") {
    withTempDir { dir =>
      val uri = writeFile(dir, "empty.bin", Array.empty[Byte])
      withFilesView((1, ref(uri)), (2, null)) {
        checkAnswer(
          sql("SELECT id, CAST(f AS BINARY), CAST(f AS STRING), TRY_CAST(f AS STRING) FROM files"),
          Seq(Row(1, Array.empty[Byte], "", ""), Row(2, null, null, null)))
      }
    }
  }

  test("bytes that are not UTF-8 are kept by the cast to STRING") {
    withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "true") {
      val bytes = Array[Byte](0x41, 0xff.toByte, 0xfe.toByte, 0x42)
      withTempDir { dir =>
        withFilesView((1, ref(writeFile(dir, "bin", bytes)))) {
          checkAnswer(sql("SELECT CAST(f AS BINARY) FROM files"), Row(bytes))
          checkAnswer(sql("SELECT binary(f), CAST(string(f) AS BINARY) FROM files"),
            Row(bytes, bytes))
          // The cast to STRING does not validate or change the bytes, as the cast of a BINARY does
          // not.
          checkAnswer(
            sql("SELECT CAST(CAST(f AS STRING) AS BINARY), " +
              "is_valid_utf8(CAST(f AS BINARY)), is_valid_utf8(CAST(f AS STRING)) FROM files"),
            Row(bytes, false, false))
          checkAnswer(
            sql("SELECT CAST(f AS STRING) = CAST(CAST(f AS BINARY) AS STRING) FROM files"),
            Row(true))
        }
      }
    }
  }

  test("the target STRING may have a collation") {
    withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "true") {
      withTempDir { dir =>
        withFilesView((1, ref(writeFile(dir, "a.txt", utf8("Hello"))))) {
          val df = sql("SELECT CAST(f AS STRING COLLATE UTF8_LCASE) AS s FROM files")
          assert(df.schema("s").dataType === StringType("UTF8_LCASE"))
          checkAnswer(df.filter("s = 'hello'"), Row("Hello"))
          val function = sql("SELECT string(f) COLLATE UTF8_LCASE AS s FROM files")
          assert(function.schema("s").dataType === StringType("UTF8_LCASE"))
          checkAnswer(function.filter("s = 'hello'"), Row("Hello"))
        }
      }
    }
  }

  test("the inline bytes are returned without reading the uri") {
    val inline = FileRefInternals.create(
      "file:///does/not/exist.bin", 3L, 4L, null, null, Array[Byte](1, 2, 3))
    val empty = FileRefInternals.create("file:///does/not/exist.bin", null, null, null, null,
      Array.empty[Byte])
    val inlineOnly = FileRefInternals.create(null, null, null, null, null, Array[Byte](7))
    withFilesView((1, inline), (2, empty), (3, inlineOnly)) {
      checkAnswer(
        sql("SELECT id, CAST(f AS BINARY), TRY_CAST(f AS BINARY) FROM files"),
        Seq(
          Row(1, Array[Byte](1, 2, 3), Array[Byte](1, 2, 3)),
          Row(2, Array.empty[Byte], Array.empty[Byte]),
          Row(3, Array[Byte](7), Array[Byte](7))))
      // The inline bytes are not bounded by the maximum size of a file.
      withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "true", SQLConf.ANSI_ENABLED.key -> "true",
          SQLConf.FILE_TYPE_MAX_BYTES_TO_READ.key -> "1") {
        checkAnswer(sql("SELECT CAST(f AS BINARY) FROM files WHERE id = 1"),
          Row(Array[Byte](1, 2, 3)))
        checkAnswer(sql("SELECT CAST(array(f) AS ARRAY<BINARY>), " +
          "TRY_CAST(named_struct('x', f) AS STRUCT<x: BINARY>) FROM files WHERE id = 1"),
          Row(Seq(Array[Byte](1, 2, 3)), Row(Array[Byte](1, 2, 3))))
      }
    }
  }

  test("a failed read throws for CAST, whatever the ANSI mode is, and gives NULL for TRY_CAST") {
    withTempDir { dir =>
      val existing = writeFile(dir, "a.txt", digits)
      val missing = new File(dir, "missing.txt").toURI.toString
      withFilesView(
        (1, ref(missing)),
        (2, ref(existing, offset = 3L)),
        (3, ref(existing, 8L, 4L)),
        (4, ref(existing, 0L, 20L)),
        (5, ref("")),
        (6, ref(null))) {
        val expected = Seq(
          1 -> ("LOAD_FILE_ERROR.FILE_NOT_EXISTS", Map("path" -> missing)),
          2 -> ("LOAD_FILE_ERROR.OFFSET_WITHOUT_SIZE", Map("offset" -> "3")),
          3 -> ("LOAD_FILE_ERROR.INVALID_BYTE_RANGE",
            Map("path" -> existing, "offset" -> "8", "length" -> "4", "fileLength" -> "10")),
          4 -> ("LOAD_FILE_ERROR.SHORT_READ",
            Map("path" -> existing, "offset" -> "0", "expectedBytes" -> "20",
              "actualBytes" -> "10")),
          5 -> ("LOAD_FILE_ERROR.INVALID_FILE_REFERENCE", Map.empty[String, String]),
          6 -> ("LOAD_FILE_ERROR.INVALID_FILE_REFERENCE", Map.empty[String, String]))
        Seq("true", "false").foreach { ansi =>
          withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
            expected.foreach { case (id, (condition, parameters)) =>
              Seq("BINARY", "STRING").foreach { to =>
                withClue(s"ansi=$ansi, id=$id, $to: ") {
                  checkLoadError(condition, parameters) {
                    sql(s"SELECT CAST(f AS $to) FROM files WHERE id = $id").collect()
                  }
                  checkAnswer(sql(s"SELECT TRY_CAST(f AS $to) FROM files WHERE id = $id"),
                    Row(null))
                }
              }
            }
          }
        }
      }
    }
  }

  test("a file that is larger than the maximum, and a size that is forged") {
    withTempDir { dir =>
      val uri = writeFile(dir, "a.txt", digits)
      val maxBound = Int.MaxValue - 15
      withFilesView((1, ref(uri)), (2, ref(uri, 0L, 4L)), (3, ref(uri, 0L, maxBound.toLong)),
        (4, ref(uri, 2L, maxBound.toLong)), (5, ref(uri, 0L, maxBound.toLong + 1))) {
        withSQLConf(SQLConf.FILE_TYPE_MAX_BYTES_TO_READ.key -> "9") {
          checkLoadError("LOAD_FILE_ERROR.CONTENT_TOO_LARGE",
            Map("path" -> uri, "size" -> "10", "maxBytes" -> "9")) {
            sql("SELECT CAST(f AS BINARY) FROM files WHERE id = 1").collect()
          }
          checkAnswer(sql("SELECT TRY_CAST(f AS BINARY) FROM files WHERE id = 1"), Row(null))
          checkAnswer(sql("SELECT CAST(f AS STRING) FROM files WHERE id = 2"), Row("0123"))
        }
        // A size that the file does not have fails when the stream ends or the range is checked,
        // and never allocates the size.
        checkLoadError("LOAD_FILE_ERROR.SHORT_READ",
          Map("path" -> uri, "offset" -> "0", "expectedBytes" -> maxBound.toString,
            "actualBytes" -> "10")) {
          sql("SELECT CAST(f AS BINARY) FROM files WHERE id = 3").collect()
        }
        checkLoadError("LOAD_FILE_ERROR.INVALID_BYTE_RANGE",
          Map("path" -> uri, "offset" -> "2", "length" -> maxBound.toString,
            "fileLength" -> "10")) {
          sql("SELECT CAST(f AS BINARY) FROM files WHERE id = 4").collect()
        }
        // The largest byte array is the upper limit of the configuration.
        checkLoadError("LOAD_FILE_ERROR.CONTENT_TOO_LARGE",
          Map("path" -> uri, "size" -> (maxBound.toLong + 1).toString,
            "maxBytes" -> maxBound.toString)) {
          sql("SELECT CAST(f AS BINARY) FROM files WHERE id = 5").collect()
        }
      }
    }
  }

  test("the maximum size accepts any value: a larger one is capped, 0 reads only an empty " +
      "file or range, and a negative one fails every read") {
    withTempDir { dir =>
      val uri = writeFile(dir, "a.txt", digits)
      val empty = writeFile(dir, "empty.txt", Array.empty[Byte])
      val maxBound = Int.MaxValue - 15L
      withFilesView((1, ref(uri)), (2, ref(empty)), (3, ref(uri, 0L, maxBound + 1)),
          (4, ref(uri, 0L, 0L)), (5, ref(uri, 2L, 3L))) {
        def tooLarge(id: Int, path: String, size: Long, maxBytes: Long): Unit = {
          checkLoadError("LOAD_FILE_ERROR.CONTENT_TOO_LARGE",
            Map("path" -> path, "size" -> size.toString, "maxBytes" -> maxBytes.toString)) {
            sql(s"SELECT CAST(f AS BINARY) FROM files WHERE id = $id").collect()
          }
          checkAnswer(sql(s"SELECT TRY_CAST(f AS BINARY) FROM files WHERE id = $id"), Row(null))
        }
        // A value above the largest byte array is kept, and the read caps it to that array.
        withSQLConf(SQLConf.FILE_TYPE_MAX_BYTES_TO_READ.key -> (maxBound + 1).toString) {
          assert(spark.conf.get(SQLConf.FILE_TYPE_MAX_BYTES_TO_READ) === maxBound + 1)
          checkAnswer(sql("SELECT CAST(f AS BINARY) FROM files WHERE id = 1"), Row(digits))
          tooLarge(3, uri, maxBound + 1, maxBound)
        }
        // With 0 only an empty file or range is read.
        withSQLConf(SQLConf.FILE_TYPE_MAX_BYTES_TO_READ.key -> "0") {
          assert(spark.conf.get(SQLConf.FILE_TYPE_MAX_BYTES_TO_READ) === 0L)
          tooLarge(1, uri, 10L, 0L)
          checkAnswer(sql("SELECT CAST(f AS BINARY) FROM files WHERE id = 2"),
            Row(Array.empty[Byte]))
          checkAnswer(sql("SELECT CAST(f AS BINARY) FROM files WHERE id = 4"),
            Row(Array.empty[Byte]))
          checkAnswer(sql("SELECT TRY_CAST(f AS BINARY) FROM files WHERE id = 4"),
            Row(Array.empty[Byte]))
          tooLarge(5, uri, 3L, 0L)
        }
        // A negative value fails every read of a file, also of an empty one.
        withSQLConf(SQLConf.FILE_TYPE_MAX_BYTES_TO_READ.key -> "-1") {
          assert(spark.conf.get(SQLConf.FILE_TYPE_MAX_BYTES_TO_READ) === -1L)
          tooLarge(1, uri, 10L, -1L)
          tooLarge(2, empty, 0L, -1L)
          tooLarge(4, uri, 0L, -1L)
          tooLarge(5, uri, 3L, -1L)
        }
      }
    }
  }

  test("only the rows that are selected are read") {
    withTempDir { dir =>
      val uri = writeFile(dir, "a.txt", digits)
      val missing = new File(dir, "missing.txt").toURI.toString
      withFilesView((1, ref(uri)), (2, ref(missing)), (3, ref(uri, 0L, 2L))) {
        checkAnswer(
          sql("SELECT id, CAST(f AS STRING) FROM files WHERE id != 2"),
          Seq(Row(1, "0123456789"), Row(3, "01")))
        checkAnswer(sql("SELECT id FROM files"), Seq(Row(1), Row(2), Row(3)))
        // A column that is not used does not read.
        checkAnswer(sql("SELECT id FROM (SELECT id, CAST(f AS STRING) AS s FROM files)"),
          Seq(Row(1), Row(2), Row(3)))
      }
    }
  }

  test("code generation, whole-stage code generation, adaptive execution and shuffles") {
    withTempDir { dir =>
      val uri = writeFile(dir, "a.txt", digits)
      val missing = new File(dir, "missing.txt").toURI.toString
      withFilesView((1, ref(uri)), (2, ref(uri, 2L, 3L)), (3, ref(missing)), (4, null)) {
        val query = "SELECT id, CAST(f AS STRING) AS s, TRY_CAST(f AS BINARY) AS b FROM files"
        val expected = Seq(
          Row(1, "0123456789", digits),
          Row(2, "234", utf8("234")),
          Row(3, null, null),
          Row(4, null, null))
        for (factory <- CodegenObjectFactoryMode.values.toSeq;
             wholeStage <- Seq("true", "false");
             aqe <- Seq("true", "false")) {
          withSQLConf(
            SQLConf.CODEGEN_FACTORY_MODE.key -> factory.toString,
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage,
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
            withClue(s"$factory, whole-stage $wholeStage, aqe $aqe: ") {
              // The cast to STRING of the missing file fails, so TRY_CAST selects the NULLs.
              val tryQuery = query.replace("CAST(f AS STRING)", "TRY_CAST(f AS STRING)")
              checkAnswer(sql(tryQuery), expected)
              // The files are read before the shuffle of a repartition ...
              checkAnswer(sql(tryQuery).repartition(3, $"id").orderBy("id"), expected)
              // ... and after the one of DISTRIBUTE BY: the read is in the stage after the
              // exchange, which the ORDER BY then follows with another one.
              val afterShuffle = sql("SELECT id, TRY_CAST(f AS STRING) AS s, " +
                "TRY_CAST(f AS BINARY) AS b FROM (SELECT * FROM files DISTRIBUTE BY id) " +
                "ORDER BY id")
              checkAnswer(afterShuffle, expected)
              val plan = afterShuffle.queryExecution.executedPlan
              val exchange = find(plan) {
                case e: ShuffleExchangeExec => e.outputPartitioning.isInstanceOf[HashPartitioning]
                case _ => false
              }
              assert(exchange.isDefined, plan)
              // The read is not below the exchange, but above it.
              assert(find(exchange.get)(readsFile).isEmpty, plan)
              assert(find(plan)(readsFile).isDefined, plan)
            }
          }
        }
      }
    }
  }

  test("the read shows in the plan, and a cast is named like a cast of another type") {
    withTempDir { dir =>
      withFilesView((1, ref(writeFile(dir, "a.txt", digits)))) {
        val df = sql("SELECT CAST(f AS STRING), CAST(f AS BINARY), TRY_CAST(f AS STRING) " +
          "FROM files")
        assert(df.columns.toSeq === Seq("f", "f", "f"))
        assert(df.schema.forall(f => !f.metadata.contains(AUTO_GENERATED_ALIAS)))
        assert(df.queryExecution.explainString(ExtendedMode)
          .contains("cast(loadfilecontent(f#"))
        assert(df.queryExecution.analyzed.expressions
          .exists(_.exists(_.isInstanceOf[LoadFileContent])))
        val c = spark.table("files").select(col("f").cast("string"))
        assert(c.columns.toSeq === Seq("f"))
        // A later reference to the name resolves to the cast.
        checkAnswer(c.select(col("f")), Row("0123456789"))
        // A cast in a larger expression is named as written.
        val upper = sql("SELECT upper(CAST(f AS STRING)), length(TRY_CAST(f AS BINARY)) FROM files")
        assert(upper.columns.toSeq ===
          Seq("upper(CAST(f AS STRING))", "length(TRY_CAST(f AS BINARY))"))
        // The name is stored by CREATE TABLE AS SELECT, and a view needs no alias.
        withTable("t_cast") {
          sql("CREATE TABLE t_cast USING parquet AS SELECT CAST(f AS STRING) FROM files")
          assert(spark.table("t_cast").columns.toSeq === Seq("f"))
          checkAnswer(spark.table("t_cast"), Row("0123456789"))
        }
      }
      // A permanent view cannot refer to the temporary view `files`, so it reads the Parquet files.
      withTempPath { path =>
        filesDf((1, ref(writeFile(dir, "b.txt", digits)))).write.parquet(path.getCanonicalPath)
        withView("v_cast") {
          sql(s"CREATE VIEW v_cast AS SELECT CAST(f AS STRING) " +
            s"FROM parquet.`${path.getCanonicalPath}`")
          assert(spark.table("v_cast").columns.toSeq === Seq("f"))
          checkAnswer(spark.table("v_cast"), Row("0123456789"))
        }
      }
    }
  }

  test("a FILE in a local relation is not read while the query is planned") {
    val missing = new File("/no/such/dir/missing.txt").toURI.toString
    val df = filesDf((1, ref(missing)), (2, null))
    Seq("CAST", "TRY_CAST").foreach { cast =>
      val query = df.selectExpr(s"id", s"$cast(f AS BINARY) AS b")
      // Optimizing and explaining do not read the file.
      val optimized = query.queryExecution.optimizedPlan
      assert(optimized.exists(_.isInstanceOf[LocalRelation]))
      assert(optimized.expressions.exists(_.exists(_.isInstanceOf[LoadFileContent])))
      assert(query.queryExecution.explainString(ExtendedMode).contains("loadfilecontent"))
      query.explain(true)
      val filtered = query.filter($"b".isNotNull)
      assert(filtered.queryExecution.optimizedPlan
        .exists(_.expressions.exists(_.exists(_.isInstanceOf[LoadFileContent]))))
    }
    checkLoadError("LOAD_FILE_ERROR.FILE_NOT_EXISTS", Map("path" -> missing)) {
      df.selectExpr("id", "CAST(f AS BINARY) AS b").collect()
    }
    checkAnswer(df.selectExpr("id", "TRY_CAST(f AS BINARY) AS b"),
      Seq(Row(1, null), Row(2, null)))
  }

  // A FILE of unknown mode that refers to the whole file at `uri`, which is a SQL expression.
  private def fileLiteral(uri: String): String =
    s"CAST(named_struct('uri', $uri, 'offset', CAST(NULL AS BIGINT), " +
      "'size', CAST(NULL AS BIGINT), 'content_type', CAST(NULL AS STRING), " +
      "'checksum', CAST(NULL AS STRING)) AS FILE)"

  // The driver never looks up or opens a file in the file system that records, see
  // FileTypeDriverAccessFileSystem.
  private def assertNoDriverAccess(): Unit = {
    assert(FileTypeDriverAccessFileSystem.driverAccesses.isEmpty,
      FileTypeDriverAccessFileSystem.driverAccesses.mkString(", "))
  }

  // Runs `body` with the file system that records the accesses of the driver, from a clean state.
  private def withDriverAccessFs(body: => Unit): Unit = {
    withSQLConf(FileTypeDriverAccessFileSystem.conf) {
      FileTypeDriverAccessFileSystem.clear()
      try body finally FileTypeDriverAccessFileSystem.clear()
    }
  }

  // Optimizing, planning and explaining a query do not read the file, only running it does, and
  // the driver does not look up or open the file in the file system that records, also not while
  // the query runs: a read that fails there could be swallowed or moved into the tasks' listing.
  private def checkNotReadWhilePlanned(query: String, missing: String): Unit =
    checkNotReadWhilePlanned(sql(query), missing)

  private def checkNotReadWhilePlanned(df: => DataFrame, missing: String): Unit = {
    val query = df
    val qe = query.queryExecution
    qe.analyzed
    qe.optimizedPlan
    qe.sparkPlan
    qe.executedPlan
    assert(qe.explainString(ExtendedMode).contains("loadfilecontent"))
    assert(qe.optimizedPlan.exists(_.expressions.exists(_.exists(_.isInstanceOf[LoadFileContent]))))
    assertNoDriverAccess()
    checkLoadError("LOAD_FILE_ERROR.FILE_NOT_EXISTS", Map("path" -> missing)) {
      query.collect()
    }
    assertNoDriverAccess()
  }

  // The scans of the executed plan of `df`, which has run, hold no read in their partition
  // filters, and a filter above them holds it.
  private def checkReadStaysAboveScan(df: DataFrame): Unit = {
    val plan = df.queryExecution.executedPlan
    val scanFilters = collect(plan) {
      case scan: FileSourceScanExec => Some(scan.partitionFilters)
      case b: BatchScanExec => b.scan match {
        case scan: FileScan => Some(scan.partitionFilters)
        case _ => None
      }
    }.flatten
    assert(scanFilters.nonEmpty, plan.toString)
    assert(scanFilters.flatten.forall(!LoadFileContent.readsFile(_)), plan.toString)
    assert(collect(plan) { case f: FilterExec => f.condition }.exists(LoadFileContent.readsFile),
      plan.toString)
  }

  test("a partition filter that reads a file does not read it while the query is planned") {
    withTempDir { dir =>
      val xFile = new File(dir, "x.txt")
      Files.write(xFile.toPath, utf8("x"))
      val x = FileTypeDriverAccessFileSystem.uriOf(xFile)
      val missing = FileTypeDriverAccessFileSystem.uriOf(new File(dir, "missing.txt"))
      withTable("pt") {
        sql("CREATE TABLE pt (id INT, p STRING) USING parquet PARTITIONED BY (p)")
        sql("INSERT INTO pt VALUES (1, 'x'), (2, 'y'), (3, 'x')")
        val filter = (uri: String) => s"p = CAST(${fileLiteral(s"'$uri'")} AS STRING)"
        withDriverAccessFs {
          Seq("parquet", "").foreach { v1List =>
            withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> v1List) {
              withClue(s"v1 sources '$v1List': ") {
                checkNotReadWhilePlanned(s"SELECT id FROM pt WHERE ${filter(missing)}", missing)
                // The filter is evaluated by the tasks, so the answer is the same as it was.
                val kept = sql(s"SELECT id FROM pt WHERE ${filter(x)}")
                checkAnswer(kept, Seq(Row(1), Row(3)))
                checkReadStaysAboveScan(kept)
                checkAnswer(
                  sql(s"SELECT id FROM pt WHERE ${filter(x)} AND id > 1"), Seq(Row(3)))
                // A filter that reads no file still prunes.
                val pruned = sql("SELECT id FROM pt WHERE p = 'x'").queryExecution.executedPlan
                assert(pruned.toString.contains("PartitionFilters: [isnotnull(p"), pruned)
                assertNoDriverAccess()
              }
            }
          }
          // A table that normalizes its CHAR partition column in the scan keeps the filter out
          // of the partition filters, as the filters of the other columns are rewritten there.
          withSQLConf(
              SQLConf.FILE_TYPE_ENABLED.key -> "true",
              SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
              SQLConf.CHAR_AS_VARCHAR.key -> "false",
              SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
              SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
            withTable("pv") {
              sql("CREATE TABLE pv (id INT, p CHAR(5)) USING parquet PARTITIONED BY (p)")
              sql("INSERT INTO pv VALUES (1, 'x'), (2, 'y'), (3, 'x')")
              val paddedFile = new File(dir, "padded.txt")
              Files.write(paddedFile.toPath, utf8("x    "))
              val padded = FileTypeDriverAccessFileSystem.uriOf(paddedFile)
              Seq("true", "false").foreach { inScan =>
                withSQLConf(
                    SQLConf.USE_V1_SOURCE_LIST.key -> "parquet",
                    SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> inScan) {
                  withClue(s"read side in scan $inScan: ") {
                    checkNotReadWhilePlanned(
                      s"SELECT id FROM pv WHERE ${filter(missing)}", missing)
                    val kept = sql(s"SELECT id FROM pv WHERE ${filter(padded)}")
                    if (inScan == "true") {
                      val relations = kept.queryExecution.optimizedPlan.collect {
                        case r: LogicalRelation => r
                      }
                      assert(relations.exists(_.charVarcharReadMode.isDefined), relations)
                      val scans = collect(kept.queryExecution.executedPlan) {
                        case scan: FileSourceScanExec => scan
                      }
                      assert(scans.exists(_.normalization.exists(_.columns.nonEmpty)), scans)
                    }
                    checkAnswer(kept, Seq(Row(1), Row(3)))
                    checkReadStaysAboveScan(kept)
                    assertNoDriverAccess()
                  }
                }
              }
            }
          }
          // The files of a table that is read by its path are listed by the file index.
          withTempPath { path =>
            sql("SELECT id, p FROM pt").write.partitionBy("p").parquet(path.getCanonicalPath)
            val query = s"SELECT id FROM parquet.`${path.getCanonicalPath}`"
            checkNotReadWhilePlanned(s"$query WHERE ${filter(missing)}", missing)
            checkAnswer(sql(s"$query WHERE ${filter(x)}"), Seq(Row(1), Row(3)))
            assertNoDriverAccess()
            // A V2 file scan, which a read through the DataFrameReader gets when parquet is not
            // a V1 source, pushes its partition filters in FileScanBuilder.
            withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "") {
              def v2(uri: String): DataFrame =
                spark.read.parquet(path.getCanonicalPath).where(filter(uri)).select("id")
              assert(collect(v2(x).queryExecution.executedPlan) {
                case b: BatchScanExec => b
              }.nonEmpty)
              checkNotReadWhilePlanned(v2(missing), missing)
              val kept = v2(x)
              checkAnswer(kept, Seq(Row(1), Row(3)))
              checkReadStaysAboveScan(kept)
              assertNoDriverAccess()
            }
            // An aggregate over a partition column is not answered from the metadata when its
            // filter reads a file.
            withSQLConf(SQLConf.OPTIMIZER_METADATA_ONLY.key -> "true") {
              checkNotReadWhilePlanned(
                s"SELECT max(p) FROM parquet.`${path.getCanonicalPath}` WHERE ${filter(missing)}",
                missing)
              checkAnswer(
                sql(s"SELECT max(p) FROM parquet.`${path.getCanonicalPath}` " +
                  s"WHERE ${filter(x)}"),
                Row("x"))
              assertNoDriverAccess()
            }
          }
        }
      }
    }
  }

  test("dynamic pruning keeps a partition filter whose subquery reads a file") {
    withTempDir { dir =>
      val keep = new File(dir, "keep.txt")
      val drop = new File(dir, "drop.txt")
      Files.write(keep.toPath, utf8("keep"))
      Files.write(drop.toPath, utf8("drop"))
      withSQLConf(
          SQLConf.FILE_TYPE_ENABLED.key -> "true",
          SQLConf.USE_V1_SOURCE_LIST.key -> "parquet",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true",
          SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
          SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY.key -> "true") {
        withTable("fact") {
          sql("CREATE TABLE fact (id INT, p INT) USING parquet PARTITIONED BY (p)")
          sql("INSERT INTO fact VALUES (10, 1), (20, 2), (30, 3)")
          withDriverAccessFs {
            withFilesView(
                (1, ref(FileTypeDriverAccessFileSystem.uriOf(keep))),
                (2, ref(FileTypeDriverAccessFileSystem.uriOf(drop)))) {
              val df = sql("SELECT /*+ BROADCAST(d) */ fact.id FROM fact JOIN files d " +
                "ON fact.p = d.id WHERE CAST(d.f AS STRING) LIKE '%keep%'")
              val plan = df.queryExecution.executedPlan
              val scans = collect(plan) {
                case s: FileSourceScanExec if s.tableIdentifier.exists(_.table == "fact") => s
              }
              assert(scans.size === 1, plan.toString)
              val scan = scans.head
              assert(scan.partitionFilters.exists(_.toString.contains("dynamicpruning")),
                plan.toString)
              assertNoDriverAccess()
              checkAnswer(df, Row(10))
              assert(scan.metrics("numPartitions").value === 1L, plan.toString)
              assertNoDriverAccess()
            }
          }
        }
      }
    }
  }

  test("a filter or a join on a projected read does not read the file again") {
    withTempDir { dir =>
      val a = new File(dir, "a.txt")
      val b = new File(dir, "b.txt")
      Files.write(a.toPath, utf8("xa"))
      Files.write(b.toPath, utf8("xb"))
      withDriverAccessFs {
        withFilesView(
          (1, ref(FileTypeDriverAccessFileSystem.uriOf(a))),
          (2, ref(FileTypeDriverAccessFileSystem.uriOf(b)))) {
          withTempView("t") {
            Seq("xa", "yy").toDF("s").createOrReplaceTempView("t")
            val projected = "SELECT id, TRY_CAST(f AS STRING) AS s FROM files"
            Seq(
              (s"SELECT id, s FROM ($projected) WHERE s = 'xa'", Seq(Row(1, "xa"))),
              (s"SELECT * FROM ($projected) d JOIN t ON d.s = t.s", Seq(Row(1, "xa", "xa"))),
              (s"SELECT * FROM ($projected) d WHERE s IS NOT NULL AND s <> 'xb'",
                Seq(Row(1, "xa")))).foreach { case (query, expected) =>
              withClue(s"$query: ") {
                val df = sql(query)
                // The read is in the projection only, where the filter reads its result.
                assert(loadsIn(df.queryExecution.optimizedPlan).size === 1,
                  df.queryExecution.optimizedPlan.toString)
                FileTypeDriverAccessFileSystem.clear()
                assert(df.collect().toSeq === expected)
                // Each file is opened once by the one run of the query, also when the planner
                // pushes a filter through the projection above the scan.
                assert(FileTypeDriverAccessFileSystem.opensOf(a) === 1,
                  df.queryExecution.executedPlan.toString)
                assert(FileTypeDriverAccessFileSystem.opensOf(b) === 1)
                assertNoDriverAccess()
              }
            }
          }
        }
      }
    }
  }

  test("an outer join below a filter that reads a file is eliminated without the driver " +
      "reading the file") {
    withTempDir { dir =>
      val ref = new File(dir, "ref.bin")
      Files.write(ref.toPath, utf8("a"))
      withDriverAccessFs {
        withTempView("l", "r") {
          Seq(1, 2).toDF("id").createOrReplaceTempView("l")
          Seq((1, "a"), (3, "c")).toDF("id", "s").createOrReplaceTempView("r")
          val read = s"CAST(${fileLiteral(s"'${FileTypeDriverAccessFileSystem.uriOf(ref)}'")} " +
            "AS STRING)"
          val df = sql(s"SELECT * FROM l LEFT JOIN r ON l.id = r.id WHERE $read = r.s")
          val qe = df.queryExecution
          qe.optimizedPlan
          qe.explainString(ExtendedMode)
          qe.executedPlan
          assertNoDriverAccess()
          // The IS NOT NULL constraint inferred for r.s still eliminates the outer join.
          assert(qe.optimizedPlan.collect { case j: Join => j.joinType } === Seq(Inner))
          checkAnswer(df, Row(1, 1, "a"))
          assertNoDriverAccess()
        }
      }
    }
  }

  test("a collected top-N whose sort order reads a file compares its rows in tasks") {
    withTempDir { dir =>
      val files = Seq(1 -> "b", 2 -> "a", 3 -> "zzzzzzzzzz", 4 -> "c").map { case (id, s) =>
        val file = new File(dir, s"$id.txt")
        Files.write(file.toPath, utf8(s))
        id -> file
      }
      // With AQE the collect runs the top-N of the final plan, as without it.
      Seq("false", "true").foreach { aqe =>
        withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
          withDriverAccessFs {
            withFilesView(files.map { case (id, f) =>
                id -> ref(FileTypeDriverAccessFileSystem.uriOf(f)) }: _*) {
              // Two non-empty partitions, so that the partitions' top rows are merged.
              val input = "(SELECT /*+ REPARTITION(2) */ * FROM files)"
              def topN(cast: String): DataFrame =
                sql(s"SELECT id FROM $input ORDER BY $cast(f AS STRING), id LIMIT 3")
              val df = topN("CAST")
              assert(df.collect().toSeq === Seq(Row(2), Row(1), Row(4)), s"AQE $aqe")
              val plan = df.queryExecution.executedPlan
              assert(collect(plan) { case t: TakeOrderedAndProjectExec => t }.nonEmpty,
                s"AQE $aqe: $plan")
              assertNoDriverAccess()
              // The comparisons read with the session's maximum size: the file above it is
              // NULL under TRY_CAST, which sorts first.
              withSQLConf(SQLConf.FILE_TYPE_MAX_BYTES_TO_READ.key -> "5") {
                assert(topN("TRY_CAST").collect().toSeq === Seq(Row(3), Row(2), Row(1)),
                  s"AQE $aqe")
              }
              assertNoDriverAccess()
            }
          }
        }
      }
    }
  }

  test("crosstab over a FILE column reads the files") {
    withTempDir { dir =>
      val x = writeFile(dir, "x.txt", utf8("x"))
      val y = writeFile(dir, "y.txt", utf8("y"))
      withFilesView(1 -> ref(x), 2 -> ref(y), 3 -> ref(x), 4 -> null) {
        val df = spark.table("files").withColumn("label", lit("a"))
        // crosstab casts its columns to STRING as `Column.cast` does, so a FILE column is counted
        // by the content of its files, whichever of the two columns it is.
        checkAnswer(df.stat.crosstab("f", "label"),
          Seq(Row("x", 2L), Row("y", 1L), Row("null", 1L)))
        checkAnswer(df.stat.crosstab("label", "f"), Row("a", 1L, 2L, 1L))
        // The other columns of a DataFrame that holds a FILE column are counted as before.
        checkAnswer(df.stat.crosstab("id", "label"),
          Seq(Row("1", 1L), Row("2", 1L), Row("3", 1L), Row("4", 1L)))
      }
    }
  }

  test("crosstab reads each FILE pivot value at most once per job") {
    withTempDir { dir =>
      val a = new File(dir, "a.txt")
      val b = new File(dir, "b.txt")
      Files.write(a.toPath, utf8("same prefix a"))
      Files.write(b.toPath, utf8("same prefix b"))
      withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "true") {
        withDriverAccessFs {
          withFilesView(
            1 -> ref(FileTypeDriverAccessFileSystem.uriOf(a)),
            2 -> ref(FileTypeDriverAccessFileSystem.uriOf(b))) {
            val df = spark.table("files").withColumn("label", lit("a"))
            val ct = df.stat.crosstab("label", "f")
            assert(ct.columns.toSeq === Seq("label_f", "same prefix a", "same prefix b"))
            assert(ct.collect().toSeq === Seq(Row("a", 1L, 1L)))
            Seq(a, b).foreach { f =>
              val opens = FileTypeDriverAccessFileSystem.opensOf(f)
              assert(opens > 0 && opens <= 2, s"$f: $opens opens")
            }
            assertNoDriverAccess()
          }
        }
      }
    }
  }

  test("crosstab over a FILE column fails on a file that it cannot read, whatever ANSI is") {
    withTempDir { dir =>
      val missing = new File(dir, "missing.txt").toURI.toString
      withFilesView(1 -> ref(missing), 2 -> null) {
        val df = spark.table("files").withColumn("label", lit("a"))
        // The cast of crosstab fails on the read as CAST does, so the missing file is not counted
        // under "null" with the NULL FILE, nor under a second "null" column.
        Seq("true", "false").foreach { ansi =>
          withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
            Seq(("f", "label"), ("label", "f")).foreach { case (c1, c2) =>
              withClue(s"ansi=$ansi, $c1, $c2: ") {
                checkLoadError("LOAD_FILE_ERROR.FILE_NOT_EXISTS", Map("path" -> missing)) {
                  df.stat.crosstab(c1, c2).collect()
                }
              }
            }
          }
        }
        // Without the missing file, the NULL FILE is counted under "null".
        val nulls = df.where("id = 2")
        checkAnswer(nulls.stat.crosstab("f", "label"), Row("null", 1L))
        val byLabel = nulls.stat.crosstab("label", "f")
        assert(byLabel.columns.toSeq === Seq("label_f", "null"))
        checkAnswer(byLabel, Row("a", 1L))
      }
    }
  }

  test("a VALUES cell that reads a file is evaluated by the tasks") {
    withTempDir { dir =>
      val x = writeFile(dir, "x.txt", utf8("x"))
      val missing = new File(dir, "missing.txt").toURI.toString
      // The date makes the cell one that the analysis could evaluate.
      val cell = (uri: String) => "CAST(" +
        fileLiteral(s"CASE WHEN current_date() IS NOT NULL THEN '$uri' END") + " AS STRING)"
      checkNotReadWhilePlanned(s"SELECT * FROM VALUES (${cell(missing)}) AS v(s)", missing)
      checkAnswer(sql(s"SELECT * FROM VALUES (${cell(x)}), ('y') AS v(s)"),
        Seq(Row("x"), Row("y")))
      checkAnswer(sql(s"SELECT s FROM VALUES (1, ${cell(x)}) AS v(i, s)"), Row("x"))
      // Without the evaluation of such cells by the tasks, the cell cannot be evaluated.
      withSQLConf(SQLConf.INLINE_TABLE_NON_FOLDABLE_EXPRESSIONS_ENABLED.key -> "false") {
        val e = intercept[AnalysisException](sql(s"SELECT * FROM VALUES (${cell(x)}) AS v(s)"))
        assert(e.getCondition ===
          "INVALID_INLINE_TABLE.CANNOT_EVALUATE_EXPRESSION_IN_INLINE_TABLE")
      }
      // Cells that read no file are evaluated as before.
      withSQLConf(SQLConf.INLINE_TABLE_NON_FOLDABLE_EXPRESSIONS_ENABLED.key -> "false") {
        assert(sql("SELECT * FROM VALUES (current_date()), (DATE'2000-01-01') AS v(d)")
          .queryExecution.optimizedPlan.exists(_.isInstanceOf[LocalRelation]))
      }
    }
  }

  test("an option of a table that reads a file is not constant") {
    withTempDir { dir =>
      val x = writeFile(dir, "x.txt", utf8("x"))
      withTable("opts") {
        val e = intercept[AnalysisException] {
          sql(s"CREATE TABLE opts (i INT) USING parquet " +
            s"OPTIONS (k = CAST(${fileLiteral(s"'$x'")} AS STRING))")
        }
        assert(e.getCondition === "INVALID_SQL_SYNTAX.OPTION_IS_INVALID")
        assert(e.getMessageParameters.get("key") === "k")
        // An option that is a constant is stored as before.
        sql("CREATE TABLE opts (i INT) USING parquet OPTIONS (k = CAST('v' AS STRING))")
        assert(spark.sessionState.catalog.getTableMetadata(TableIdentifier("opts"))
          .storage.properties.get("k") === Some("v"))
      }
    }
  }

  test("TRY_CAST fails the task when the reader cannot be set up, and gives NULL when a read " +
      "fails") {
    withTempDir { dir =>
      val uri = writeFile(dir, "a.txt", digits)
      // The Hadoop configuration of the expression is in a broadcast that was destroyed.
      // scalastyle:off hadoopconfiguration
      val bound = spark.sparkContext.broadcast(
        new SerializableConfiguration(spark.sparkContext.hadoopConfiguration))
      // scalastyle:on hadoopconfiguration
      bound.destroy()
      val row = InternalRow(UTF8String.fromString(uri), null, null, null, null, null)
      Seq(true, false).foreach { failOnError =>
        val load = LoadFileContent(Literal.create(row, FileType()), failOnError, Some(bound))
        intercept[SparkException](load.eval(InternalRow.empty))
      }
      // A failed read is still NULL under TRY_CAST and still an error under CAST.
      val missing = new File(dir, "missing.txt").toURI.toString
      val failed = InternalRow(UTF8String.fromString(missing), null, null, null, null, null)
      val live = spark.sparkContext.broadcast(
        // scalastyle:off hadoopconfiguration
        new SerializableConfiguration(spark.sparkContext.hadoopConfiguration))
        // scalastyle:on hadoopconfiguration
      try {
        assert(LoadFileContent(Literal.create(failed, FileType()), false, Some(live))
          .eval(InternalRow.empty) === null)
        intercept[SparkRuntimeException](
          LoadFileContent(Literal.create(failed, FileType()), true, Some(live))
            .eval(InternalRow.empty))
      } finally {
        live.destroy()
      }
    }
  }

  private def loadsIn(plan: LogicalPlan): Seq[LoadFileContent] = {
    plan.flatMap { p =>
      // The inner children are the subqueries, and the query of a command.
      p.expressions.flatMap(_.collect { case l: LoadFileContent => l }) ++
        p.innerChildren.flatMap {
        case q: LogicalPlan => loadsIn(q)
        case _ => Nil
      }
    }
  }

  private def assertBound(df: DataFrame, expected: Int): Unit = {
    val loads = loadsIn(df.queryExecution.analyzed)
    assert(loads.size === expected)
    assert(loads.forall(_.hadoopConf.isDefined), loads)
  }

  test("the Hadoop configuration of the session is bound, also in subqueries") {
    withTempDir { dir =>
      withFilesView((1, ref(writeFile(dir, "a.txt", digits)))) {
        val df = sql("SELECT CAST(f AS STRING), CAST(f AS BINARY), " +
          "(SELECT max(CAST(f AS STRING)) FROM files) FROM files")
        assertBound(df, 3)
        val outer = df.queryExecution.analyzed.expressions.flatMap(_.collect {
          case l: LoadFileContent => l
        })
        // One broadcast serves the plan of the analysis. A subquery is analyzed on its own.
        assert(outer.size === 2)
        assert(outer.map(_.hadoopConf.get.id).distinct.size === 1)
        // Plans that differ in the broadcast only are the same plan.
        assert(outer.head.canonicalized === outer.head.copy(hadoopConf = None).canonicalized)
        df.collect()
      }
    }
  }

  test("the Hadoop configuration is bound in the query of a command") {
    withTempDir { dir =>
      val uri = writeFile(dir, "a.txt", digits)
      withLiteralFilesView((1, uri, None, None), (2, uri, Some(2L), Some(3L))) {
        withTable("ctas", "ins") {
          assertBound(
            sql("CREATE TABLE ctas USING parquet AS SELECT id, CAST(f AS STRING) AS s FROM files"),
            1)
          checkAnswer(sql("SELECT * FROM ctas"), Seq(Row(1, "0123456789"), Row(2, "234")))

          sql("CREATE TABLE ins (id INT, b BINARY) USING parquet")
          assertBound(sql("INSERT INTO ins SELECT id, CAST(f AS BINARY) FROM files"), 1)
          assertBound(sql("INSERT OVERWRITE ins SELECT id, TRY_CAST(f AS BINARY) FROM files"), 1)
          checkAnswer(sql("SELECT * FROM ins"), Seq(Row(1, digits), Row(2, utf8("234"))))

          withTempPath { out =>
            assertBound(
              sql(s"INSERT OVERWRITE DIRECTORY '${out.getCanonicalPath}' USING parquet " +
                "SELECT id, CAST(f AS STRING) AS s FROM files"),
              1)
            checkAnswer(spark.read.parquet(out.getCanonicalPath),
              Seq(Row(1, "0123456789"), Row(2, "234")))
          }
        }
      }
    }
  }

  test("a cast that the analyzer inserts does not read the file") {
    withTempDir { dir =>
      val uri = writeFile(dir, "a.txt", digits)
      withLiteralFilesView((1, uri, None, None)) {
        withTable("strings") {
          sql("CREATE TABLE strings (s STRING) USING parquet")
          val file = "\"FILE\""
          val fragments = Map(
            "SELECT f FROM files UNION ALL SELECT 'x'" ->
              "SELECT f FROM files UNION ALL SELECT 'x'",
            "SELECT concat(f, 'x') FROM files" ->
              "concat(f, 'x')",
            "SELECT f = 'x' FROM files" ->
              "f = 'x'",
            "SELECT f IN ('a', 'b') FROM files" ->
              "IN ('a', 'b')",
            "SELECT coalesce(f, 'x') FROM files" ->
              "coalesce(f, 'x')",
            "SELECT CASE WHEN id = 1 THEN f ELSE 'x' END FROM files" ->
              "CASE WHEN id = 1 THEN f ELSE 'x' END",
            "SELECT upper(f) FROM files" ->
              "upper(f)")
          val queries = Seq(
            ("SELECT concat(f, 'x') FROM files", "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
              Map("inputSql" -> "\"f\"", "inputType" -> file, "paramIndex" -> "first",
                "requiredType" -> "(\"STRING\" or \"BINARY\" or \"ARRAY\")",
                "sqlExpr" -> "\"concat(f, x)\"")),
            ("SELECT f = 'x' FROM files", "DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES",
              Map("left" -> file, "right" -> "\"STRING\"", "sqlExpr" -> "\"(f = x)\"")),
            ("SELECT f IN ('a', 'b') FROM files", "DATATYPE_MISMATCH.DATA_DIFF_TYPES",
              Map("dataType" -> "[\"FILE\", \"STRING\", \"STRING\"]",
                "functionName" -> "`in`", "sqlExpr" -> "\"(f IN (a, b))\"")),
            ("SELECT coalesce(f, 'x') FROM files", "DATATYPE_MISMATCH.DATA_DIFF_TYPES",
              Map("dataType" -> "(\"FILE\" or \"STRING\")", "functionName" -> "`coalesce`",
                "sqlExpr" -> "\"coalesce(f, x)\"")),
            ("SELECT CASE WHEN id = 1 THEN f ELSE 'x' END FROM files",
              "DATATYPE_MISMATCH.DATA_DIFF_TYPES",
              Map("dataType" -> "[\"FILE\", \"STRING\"]", "functionName" -> "`casewhen`",
                "sqlExpr" -> "\"CASE WHEN (id = 1) THEN f ELSE x END\"")),
            ("SELECT f FROM files UNION ALL SELECT 'x'", "INCOMPATIBLE_COLUMN_TYPE",
              Map("tableOrdinalNumber" -> "second", "columnOrdinalNumber" -> "first",
                "dataType1" -> "\"STRING\"", "dataType2" -> file, "operator" -> "UNION",
                "hint" -> "")),
            ("SELECT upper(f) FROM files", "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
              Map("inputSql" -> "\"f\"", "inputType" -> file, "paramIndex" -> "first",
                "requiredType" -> "\"STRING\"", "sqlExpr" -> "\"upper(f)\"")),
            ("INSERT INTO strings SELECT f FROM files",
              "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST",
              Map("tableName" -> "`spark_catalog`.`default`.`strings`", "colName" -> "`s`",
                "srcType" -> file, "targetType" -> "\"STRING\"")))
          Seq("false", "true").foreach { singlePass =>
            withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass) {
              // The single-pass analyzer does not support INSERT yet.
              val supported = queries.filter { case (q, _, _) =>
                singlePass == "false" || !q.startsWith("INSERT")
              }
              supported.foreach { case (query, condition, parameters) =>
                withClue(s"single-pass $singlePass: $query: ") {
                  val e = intercept[AnalysisException](sql(query))
                  // The fragment of the query that the error points at.
                  val context = fragments.get(query).map { fragment =>
                    val start = query.indexOf(fragment)
                    ExpectedContext(fragment, start, start + fragment.length - 1)
                  }.toArray
                  checkError(e, condition, parameters = parameters, queryContext = context)
                }
              }
            }
          }
          assert(sql("SELECT * FROM strings").isEmpty)
        }
      }
    }
  }

  test("implicit FILE casts fail in both ANSI modes") {
    withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "true") {
      withTempDir { dir =>
        val uri = writeFile(dir, "a.txt", digits)
        withLiteralFilesView((1, uri, None, None)) {
          withTable("strings") {
            sql("CREATE TABLE strings (s STRING) USING parquet")
            Seq("false", "true").foreach { ansi =>
              Seq("false", "true").foreach { singlePass =>
                withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi,
                    SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass,
                    SQLConf.STORE_ASSIGNMENT_POLICY.key -> "ANSI") {
                  val queries = Seq("SELECT concat(f, 'x') FROM files",
                    "SELECT f = 'x' FROM files", "SELECT coalesce(f, 'x') FROM files")
                  queries.foreach { query =>
                    withClue(s"ansi=$ansi, single-pass=$singlePass, $query: ") {
                      intercept[AnalysisException](sql(query))
                    }
                  }
                  if (singlePass == "false") {
                    intercept[AnalysisException](sql("INSERT INTO strings SELECT f FROM files"))
                  }
                }
              }
            }
          }
        }
      }
    }
  }

  test("type-name functions read a FILE like CAST") {
    withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "true") {
      withTempDir { dir =>
        val uri = writeFile(dir, "a.txt", digits)
        val missing = new File(dir, "missing.txt").toURI.toString
        withLiteralFilesView((1, uri, None, None), (2, missing, None, None)) {
          Seq("false", "true").foreach { ansi =>
            Seq("false", "true").foreach { singlePass =>
              withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi,
                  SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass) {
                withClue(s"ansi=$ansi, single-pass=$singlePass: ") {
                  val df = sql("SELECT string(f), binary(f), CAST(f AS STRING), " +
                    "CAST(f AS BINARY), f::string FROM files WHERE id = 1")
                  assert(df.columns.toSeq === Seq("f", "f", "f", "f", "f"))
                  assert(df.collect().toSeq === Seq(Row("0123456789", digits,
                    "0123456789", digits, "0123456789")))
                  val fromDataset = spark.table("files").where("id = 1")
                  val expressions = fromDataset.selectExpr("string(f)", "binary(f)")
                  assert(expressions.columns.toSeq === Seq("f", "f"))
                  assert(expressions.collect().toSeq === Seq(Row("0123456789", digits)))
                  val functions = fromDataset.select(
                    call_function("string", col("f")), call_function("binary", col("f")))
                  assert(functions.columns.toSeq === Seq("f", "f"))
                  assert(functions.collect().toSeq === Seq(Row("0123456789", digits)))
                  Seq("string", "binary").foreach { name =>
                    checkLoadError("LOAD_FILE_ERROR.FILE_NOT_EXISTS", Map("path" -> missing)) {
                      sql(s"SELECT $name(f) FROM files WHERE id = 2").collect()
                    }
                  }
                  Seq("boolean", "int", "date").foreach { name =>
                    val e = intercept[AnalysisException](sql(s"SELECT $name(f) FROM files"))
                    assert(e.getCondition.startsWith("DATATYPE_MISMATCH"))
                  }
                }
              }
            }
          }
          withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
            val other = sql("SELECT string(id), binary(id), string('a'), binary('a'), int('7') " +
              "FROM files WHERE id = 1")
            assert(other.columns.take(4).toSeq === Seq("id", "id", "a", "a"))
            checkAnswer(other, Row("1", Array[Byte](0, 0, 0, 1), "a", utf8("a"), 7))
          }
          withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
            intercept[AnalysisException](sql("SELECT binary(id) FROM files"))
          }
        }
      }
    }
  }

  test("type-name functions of other types keep their default collation") {
    withView("function_cast_collation") {
      sql("CREATE VIEW function_cast_collation DEFAULT COLLATION UTF8_LCASE AS " +
        "SELECT string(i) AS s, CAST(i AS STRING) AS c FROM VALUES (1) AS t(i)")
      val df = spark.table("function_cast_collation")
      assert(df.schema("s").dataType === StringType)
      assert(df.schema("c").dataType === StringType("UTF8_LCASE"))
      checkAnswer(df, Row("1", "1"))
    }
  }

  test("field extraction from a cast struct reads only the selected FILE") {
    def checkRows(df: DataFrame, expected: Seq[Row]): Unit = {
      val actual = df.collect().toSeq
      RowComparisonUtils.sameRows(expected, actual).foreach(fail(_))
    }
    withTempDir { dir =>
      val selected = new File(dir, "selected.txt")
      val ignored = new File(dir, "ignored.txt")
      Files.write(selected.toPath, utf8("ab"))
      val structType = new StructType()
        .add("f", FileType.external)
        .add("g", FileType.external)
        .add("i", IntegerType)
      val schema = new StructType().add("s", structType)
      withDriverAccessFs {
        withTempView("nested_files") {
          val rows = Seq(
            Row(Row(
              ref(FileTypeDriverAccessFileSystem.uriOf(selected)),
              ref(FileTypeDriverAccessFileSystem.uriOf(ignored)),
              7)),
            Row(null))
          spark.createDataFrame(rows.asJava, schema).createOrReplaceTempView("nested_files")
          Seq("false", "true").foreach { singlePass =>
            Seq("false", "true").foreach { codegen =>
              withSQLConf(
                  SQLConf.FILE_TYPE_ENABLED.key -> "true",
                  SQLConf.ANSI_ENABLED.key -> "true",
                  SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass,
                  SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
                  SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen,
                  SQLConf.CODEGEN_FACTORY_MODE.key ->
                    (if (codegen == "true") "CODEGEN_ONLY" else "NO_CODEGEN")) {
                withClue(s"single-pass=$singlePass, codegen=$codegen: ") {
                  val intField = sql("SELECT CAST(s AS STRUCT<f: BINARY, g: BINARY, i: INT>).i " +
                    "FROM nested_files")
                  assert(loadsIn(intField.queryExecution.optimizedPlan).isEmpty,
                    intField.queryExecution.optimizedPlan.toString)
                  FileTypeDriverAccessFileSystem.clear()
                  checkRows(intField, Seq(Row(7), Row(null)))
                  assert(FileTypeDriverAccessFileSystem.opensOf(selected) === 0)
                  assert(FileTypeDriverAccessFileSystem.opensOf(ignored) === 0)

                  val fileField = sql("SELECT CAST(s AS STRUCT<f: BINARY, g: BINARY, i: INT>).f " +
                    "FROM nested_files")
                  assert(loadsIn(fileField.queryExecution.optimizedPlan).size === 1,
                    fileField.queryExecution.optimizedPlan.toString)
                  FileTypeDriverAccessFileSystem.clear()
                  checkRows(fileField, Seq(Row(utf8("ab")), Row(null)))
                  assert(FileTypeDriverAccessFileSystem.opensOf(selected) === 1,
                    fileField.queryExecution.executedPlan.toString)
                  assert(FileTypeDriverAccessFileSystem.opensOf(ignored) === 0)
                }
              }
            }
          }
        }
      }
    }
  }

  test("casts of nested FILE values read each file") {
    def checkRows(df: DataFrame, expected: Row): Unit = {
      // checkAnswer creates a Dataset operator unsupported by the single-pass analyzer.
      val actual = df.collect().toSeq
      RowComparisonUtils.sameRows(Seq(expected), actual).foreach(fail(_))
    }
    withTempDir { dir =>
      val uri = writeFile(dir, "a.txt", utf8("ab"))
      val missing = new File(dir, "missing.txt").toURI.toString
      val oversized = writeFile(dir, "large.txt", utf8("abc"))
      def fileLiteral(path: String): String = s"CAST(named_struct('uri', '$path', " +
        "'offset', CAST(NULL AS BIGINT), 'size', CAST(NULL AS BIGINT), " +
        "'content_type', CAST(NULL AS STRING), 'checksum', CAST(NULL AS STRING)) AS FILE)"
      val absent = fileLiteral(missing)
      val tooLarge = fileLiteral(oversized)
      withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "true") {
        withLiteralFilesView((1, uri, None, None)) {
          Seq("false", "true").foreach { ansi =>
            Seq("false", "true").foreach { singlePass =>
              Seq("false", "true").foreach { codegen =>
                withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi,
                    SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass,
                    SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
                    SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen,
                    SQLConf.CODEGEN_FACTORY_MODE.key ->
                      (if (codegen == "true") "CODEGEN_ONLY" else "NO_CODEGEN"),
                    SQLConf.LEGACY_COMPLEX_TYPES_TO_STRING.key -> "false",
                    SQLConf.STABLE_DERIVED_COLUMN_ALIAS_ENABLED.key -> "false",
                    SQLConf.FILE_TYPE_MAX_BYTES_TO_READ.key -> "2") {
                  withClue(s"ansi=$ansi, single-pass=$singlePass, codegen=$codegen: ") {
                    Seq("CAST", "TRY_CAST").foreach { cast =>
                      val df = sql(s"SELECT $cast(array(f, f) AS ARRAY<STRING>), " +
                        s"$cast(array(f) AS ARRAY<BINARY>), " +
                        s"$cast(map('k', f) AS MAP<STRING, BINARY>), " +
                        s"$cast(named_struct('f', f, 'i', 5) AS " +
                        "STRUCT<f: STRING, i: INT>), " +
                        s"$cast(array(f, f) AS STRING), $cast(map('k', f) AS STRING), " +
                        s"$cast(named_struct('f', f, 'i', 5) AS STRING) FROM files")
                      checkRows(df, Row(Seq("ab", "ab"), Seq(utf8("ab")),
                        Map("k" -> utf8("ab")), Row("ab", 5), "[ab, ab]", "{k -> ab}",
                        "{ab, 5}"))
                    }
                    val query = s"SELECT TRY_CAST(array(f, $absent, CAST(NULL AS FILE)) AS " +
                      "ARRAY<STRING>), TRY_CAST(map('a', f, 'b', " + absent + ") AS " +
                      "MAP<STRING, STRING>), TRY_CAST(named_struct('a', f, 'b', " + absent +
                      ") AS STRUCT<a: STRING, b: BINARY>) FROM files"
                    checkRows(sql(query), Row(Seq("ab", null, null),
                      Map("a" -> "ab", "b" -> null), Row("ab", null)))
                    checkRows(sql(s"SELECT TRY_CAST(array(f, $tooLarge) AS " +
                      "ARRAY<STRING>) FROM files"), Row(Seq("ab", null)))
                    assert(loadError {
                      sql(s"SELECT CAST(array(f, $tooLarge) AS ARRAY<STRING>) FROM files")
                        .collect()
                    }.getCondition === "LOAD_FILE_ERROR.CONTENT_TOO_LARGE")
                    checkRows(sql("SELECT CAST(array(named_struct('f', array(f))) AS " +
                      "ARRAY<STRUCT<f: ARRAY<STRING>>>), " +
                      "CAST(map('k', named_struct('f', f)) AS " +
                      "MAP<STRING, STRUCT<f: STRING>>) FROM files"),
                      Row(Seq(Row(Seq("ab"))), Map("k" -> Row("ab"))))
                    val nullableMap = "map('a', named_struct('f', f), 'b', " +
                      "CAST(NULL AS STRUCT<f: FILE>))"
                    Seq("CAST", "TRY_CAST").foreach { cast =>
                      checkRows(sql(s"SELECT $cast($nullableMap AS " +
                        "MAP<STRING, STRUCT<f: STRING>>) FROM files"),
                        Row(Map("a" -> Row("ab"), "b" -> null)))
                    }
                    val fromDataset = spark.table("files").selectExpr("array(f) AS a")
                    checkRows(fromDataset.select(col("a").cast("array<string>")),
                      Row(Seq("ab")))
                    val planned = sql(s"SELECT CAST(array($absent) AS ARRAY<STRING>)")
                    val loads = planned.queryExecution.analyzed.expressions.flatMap(
                      _.collect { case l: LoadFileContent => l })
                    assert(loads.nonEmpty && loads.forall(_.hadoopConf.isDefined))
                    assert(planned.queryExecution.optimizedPlan.expressions.exists(
                      _.exists(_.isInstanceOf[LoadFileContent])))
                    checkLoadError("LOAD_FILE_ERROR.FILE_NOT_EXISTS", Map("path" -> missing)) {
                      sql(s"SELECT CAST(array(f, $absent) AS ARRAY<STRING>) FROM files").collect()
                    }
                    checkRows(sql("SELECT CAST(CAST(NULL AS ARRAY<FILE>) AS ARRAY<STRING>), " +
                      "CAST(CAST(NULL AS STRUCT<f: FILE>) AS STRUCT<f: STRING>), " +
                      "CAST(CAST(NULL AS MAP<STRING, FILE>) AS MAP<STRING, BINARY>)"),
                      Row(null, null, null))
                    val named = sql("SELECT CAST(a AS ARRAY<STRING>), " +
                      "upper(CAST(a AS STRING)) FROM (SELECT array(f) AS a FROM files)")
                    assert(named.columns.toSeq === Seq("a", "upper(CAST(a AS STRING))"))
                    checkRows(named, Row(Seq("ab"), "[AB]"))
                    val expressionName = sql("SELECT CAST(array(f) AS ARRAY<STRING>) FROM files")
                    assert(expressionName.columns.toSeq === Seq("array(f)"))
                    checkRows(expressionName, Row(Seq("ab")))
                    checkRows(sql("SELECT string(array(f)) FROM files"), Row("[ab]"))
                    intercept[AnalysisException] {
                      sql("SELECT CAST(array(f) AS ARRAY<INT>) FROM files")
                    }
                  }
                }
              }
            }
          }
        }
      }
    }
  }

  test("nested FILE casts are named and type checked like the same casts of a BINARY") {
    def checkRows(df: DataFrame, expected: Row): Unit = {
      // checkAnswer creates a Dataset operator unsupported by the single-pass analyzer.
      RowComparisonUtils.sameRows(Seq(expected), df.collect().toSeq).foreach(fail(_))
    }
    withTempDir { dir =>
      val uri = writeFile(dir, "a.txt", utf8("ab"))
      withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "true") {
        withLiteralFilesView((1, uri, None, None)) {
          withTempView("binaries") {
            // The same column name, holding the bytes of the file as a BINARY.
            sql("CREATE TEMPORARY VIEW binaries AS SELECT 1 AS id, CAST('ab' AS BINARY) AS f")
            Seq("false", "true").foreach { singlePass =>
              withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass,
                  SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
                  SQLConf.ANSI_ENABLED.key -> "true",
                  SQLConf.STABLE_DERIVED_COLUMN_ALIAS_ENABLED.key -> "false") {
                withClue(s"single-pass=$singlePass: ") {
                  def columns(select: String, view: String): Seq[String] =
                    sql(s"SELECT $select FROM $view").columns.toSeq
                  Seq(
                    "CAST(array(f) AS ARRAY<STRING>)" -> "array(f)",
                    "TRY_CAST(map('k', f) AS MAP<STRING, STRING>)" -> "map(k, f)",
                    "CAST(named_struct('x', f) AS STRUCT<x: BINARY>)" -> "named_struct(x, f)",
                    "TRY_CAST(named_struct('x', f) AS STRUCT<x: STRING>)" -> "named_struct(x, f)",
                    "CAST(array(f) AS STRING)" -> "CAST(array(f) AS STRING)",
                    "upper(string(f))" -> "upper(f)",
                    "string(array(f))" -> "array(f)",
                    "concat(string(f), 'x' COLLATE UTF8_LCASE)" -> null,
                    "concat(string(array(f)), 'x' COLLATE UTF8_LCASE)" -> null,
                    "array_contains(CAST(array(f) AS ARRAY<STRING>), 'ab' COLLATE UTF8_LCASE)" ->
                      null
                  ).foreach { case (select, expected) =>
                    val name = columns(select, "files")
                    assert(name === columns(select, "binaries"), select)
                    if (expected != null) assert(name === Seq(expected), select)
                    assert(!name.head.contains("lambdafunction"), select)
                  }
                  assert(columns("concat(string(f), 'x' COLLATE UTF8_LCASE)", "files") ===
                    Seq("concat(f, collate(x, UTF8_LCASE))"))

                  // A hidden aggregate of HAVING and ORDER BY is named after the cast as written.
                  Seq(
                    "SELECT count(*) FROM files GROUP BY id HAVING max(CAST(f AS STRING)) > ''",
                    "SELECT id FROM files GROUP BY id ORDER BY max(CAST(array(f) AS STRING))"
                  ).foreach { query =>
                    val names = sql(query).queryExecution.analyzed.collect {
                      case a: Aggregate => a.aggregateExpressions.map(_.name)
                    }.flatten
                    assert(names.exists(_.startsWith("max(CAST(")), s"$query: $names")
                    assert(!names.exists(_.contains("tempresolvedcolumn")), s"$query: $names")
                  }
                  val error = intercept[AnalysisException] {
                    sql("SELECT count(*) FROM files GROUP BY id " +
                      "HAVING max(CAST(f AS STRING)) > map(1, 2)").collect()
                  }
                  val errorExpr = error.getMessageParameters.get("sqlExpr")
                  assert(errorExpr.contains("max(CAST(f AS STRING))"), error.getMessage)
                  assert(!errorExpr.contains("tempresolvedcolumn"), error.getMessage)

                  // A cast that keeps a NOT NULL field or a non-null element passes analysis.
                  checkRows(sql("SELECT CAST(IF(id = 1, named_struct('content', f, 'n', 1), " +
                    "NULL) AS STRUCT<content: STRING, n: INT NOT NULL>), " +
                    "CAST(named_struct('a', named_struct('b', f)) AS " +
                    "STRUCT<a: STRUCT<b: STRING> NOT NULL>) FROM files"),
                    Row(Row("ab", 1), Row(Row("ab"))))
                  val nonNullElements = ArrayType(new StructType().add("f", StringType),
                    containsNull = false)
                  checkRows(spark.table("files").select(
                    functions.array(functions.struct(col("f"))).cast(nonNullElements)),
                    Row(Seq(Row("ab"))))

                  // A cast that stays invalid after the reads reports the value as written. The
                  // FILE values of the view cannot be NULL.
                  Seq(
                    "named_struct('a', f, 'b', f)" ->
                      ("named_struct(a, f, b, f)", "STRUCT<a: FILE NOT NULL, b: FILE NOT NULL>",
                        "STRUCT<a: STRING, b: INT>"),
                    "array(named_struct('a', f, 'b', f))" ->
                      ("array(named_struct(a, f, b, f))",
                        "ARRAY<STRUCT<a: FILE NOT NULL, b: FILE NOT NULL>>",
                        "ARRAY<STRUCT<a: STRING, b: INT>>"),
                    "map('k', named_struct('a', f, 'b', f))" ->
                      ("map(k, named_struct(a, f, b, f))",
                        "MAP<STRING, STRUCT<a: FILE NOT NULL, b: FILE NOT NULL>>",
                        "MAP<STRING, STRUCT<a: STRING, b: INT>>")
                  ).foreach { case (value, (valueSql, srcType, targetType)) =>
                    val e = intercept[AnalysisException] {
                      sql(s"SELECT CAST($value AS $targetType) FROM files").collect()
                    }
                    assert(e.getCondition === "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION")
                    def quoted(s: String): String = "\"" + s + "\""
                    assert(e.getMessageParameters.asScala === Map(
                      "sqlExpr" -> quoted(valueSql),
                      "srcType" -> quoted(srcType),
                      "targetType" -> quoted(targetType)), value)
                  }
                }
              }
            }
          }
        }
      }
    }
  }

  test("the cast gives the same plan and answer in the fixed-point and single-pass analyzers") {
    withTempDir { dir =>
      val uri = writeFile(dir, "a.txt", digits)
      withLiteralFilesView((1, uri, None, None), (2, uri, Some(2L), Some(3L))) {
        val query = "SELECT CAST(f AS STRING) AS s, TRY_CAST(f AS BINARY) AS b, " +
          "CAST(f AS BINARY) AS cb FROM files ORDER BY id"
        val configs = Seq(
          Seq(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
            SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false"),
          Seq(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "true"),
          Seq(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
            SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "true"))
        configs.foreach { confs =>
          withSQLConf(confs: _*) {
            withClue(s"$confs: ") {
              Seq("true", "false").foreach { ansi =>
                withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
                  val df = sql(query)
                  assert(df.columns.toSeq ===
                    Seq("s", "b", "cb"))
                  // checkAnswer needs operators that the single-pass analyzer does not support yet.
                  val rows = df.collect()
                  assert(rows.length === 2)
                  assert(rows(0).getString(0) === "0123456789")
                  assert(rows(0).getAs[Array[Byte]](1) === digits)
                  assert(rows(0).getAs[Array[Byte]](2) === digits)
                  assert(rows(1).getString(0) === "234")
                  assert(rows(1).getAs[Array[Byte]](1) === utf8("234"))
                  assert(rows(1).getAs[Array[Byte]](2) === utf8("234"))
                  val named = sql("SELECT CAST(f AS STRING), CAST(f AS BINARY) FROM files")
                  assert(named.columns.toSeq === Seq("f", "f"))
                }
              }
            }
          }
        }
      }
    }
  }

  test("a FILE column that holds the value of a view or of a subquery") {
    withTempDir { dir =>
      val uri = writeFile(dir, "a.txt", digits)
      withFilesView((1, ref(uri, 1L, 3L))) {
        withTempView("v") {
          sql("CREATE TEMPORARY VIEW v AS SELECT id, CAST(f AS STRING) AS s FROM files")
          checkAnswer(sql("SELECT s FROM v"), Row("123"))
          checkAnswer(sql("SELECT (SELECT CAST(f AS STRING) FROM files WHERE id = 1)"),
            Row("123"))
          checkAnswer(
            sql("SELECT id FROM files WHERE CAST(f AS STRING) = '123'"), Row(1))
        }
        // A persistent view is analyzed again each time it is read.
        withView("pv") {
          withTempPath { path =>
            filesDf((1, ref(uri, 0L, 2L))).write.parquet(path.getCanonicalPath)
            sql(s"CREATE VIEW pv AS SELECT CAST(f AS STRING) AS s " +
              s"FROM parquet.`${path.getCanonicalPath}`")
            checkAnswer(sql("SELECT s FROM pv"), Row("01"))
            checkAnswer(sql("SELECT s FROM pv"), Row("01"))
          }
        }
      }
    }
  }

  test("a DataFrame of references and a Dataset of FileRef") {
    withTempDir { dir =>
      val uri = writeFile(dir, "a.txt", digits)
      val local = filesDf((1, ref(uri)), (2, ref(uri, 5L, 2L)), (3, null))
      // The tasks of the projection over a local relation read the files, with the configuration
      // that was bound at analysis.
      checkAnswer(local.select($"id", $"f".cast("string")),
        Seq(Row(1, "0123456789"), Row(2, "56"), Row(3, null)))
      checkAnswer(local.repartition(2).select($"id", $"f".cast("binary")),
        Seq(Row(1, digits), Row(2, utf8("56")), Row(3, null)))
      val ds = Seq(ref(uri), ref(uri, 1L, 1L)).toDS()
      checkAnswer(ds.select($"value".cast("string")), Seq(Row("0123456789"), Row("1")))
      checkAnswer(ds.select($"value".try_cast("string")), Seq(Row("0123456789"), Row("1")))
    }
  }

  test("a FILE of any mode casts") {
    withTempDir { dir =>
      val uri = writeFile(dir, "a.txt", digits)
      withTempView("v") {
        sql(s"CREATE TEMPORARY VIEW v AS SELECT CAST(named_struct('uri', '$uri', " +
          "'offset', CAST(NULL AS BIGINT), 'size', 4L, 'content_type', CAST(NULL AS STRING), " +
          "'checksum', CAST(NULL AS STRING)) AS FILE) AS f")
        // The literal is a FILE of unknown mode and the cast of a literal is not folded away.
        checkAnswer(sql("SELECT CAST(f AS STRING) FROM v"), Row("0123"))
        checkAnswer(sql("SELECT CAST(f AS BINARY) FROM v"), Row(utf8("0123")))
        assert(sql("SELECT CAST(f AS BINARY) FROM v").queryExecution.optimizedPlan
          .expressions.exists(_.exists(_.isInstanceOf[LoadFileContent])))
        withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
          "org.apache.spark.sql.catalyst.optimizer.ConstantFolding") {
          checkAnswer(sql("SELECT CAST(f AS STRING) FROM v"), Row("0123"))
        }
      }
    }
  }

  test("the FILE type disabled") {
    withTempDir { dir =>
      val uri = writeFile(dir, "a.txt", digits)
      val df = filesDf((1, ref(uri)))
      withFilesView((1, ref(uri))) {
        withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "false") {
          // A FILE column of a table cannot be created without the type, and the cast of a column
          // that exists is not a cast of bytes: the rule does nothing.
          checkError(
            exception = intercept[AnalysisException](sql("SELECT CAST(f AS STRING) FROM files")),
            condition = "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION",
            parameters = Map(
              "sqlExpr" -> "\"CAST(f AS STRING)\"",
              "srcType" -> "\"FILE EXTERNAL\"",
              "targetType" -> "\"STRING\""),
            queryContext = Array(ExpectedContext("CAST(f AS STRING)", 7, 23)))
          val literal = "SELECT CAST(CAST(named_struct('uri', 'x', " +
            "'offset', CAST(NULL AS BIGINT), 'size', CAST(NULL AS BIGINT), " +
            "'content_type', CAST(NULL AS STRING), 'checksum', CAST(NULL AS STRING)) " +
            "AS FILE) AS STRING)"
          val fileStart = literal.indexOf("FILE")
          checkError(
            exception = intercept[AnalysisException](sql(literal)),
            condition = "UNSUPPORTED_DATATYPE",
            sqlState = Some("0A000"),
            parameters = Map("typeName" -> "\"FILE\""),
            queryContext = Array(ExpectedContext("FILE", fileStart, fileStart + 3)))
        }
        // With the type enabled again, the same query reads the file.
        checkAnswer(sql("SELECT CAST(f AS STRING) FROM files"), Row("0123456789"))
        checkAnswer(df.select($"f".cast("string")), Row("0123456789"))
      }
    }
  }

  test("streaming: a micro-batch query that casts a FILE") {
    withTempDir { dir =>
      val uri = writeFile(dir, "a.txt", digits)
      val missing = new File(dir, "missing.txt").toURI.toString
      val inputData = MemoryStream[FileRef]
      val result = inputData.toDF().select(
        $"value".cast("string").as("s"))
      testStream(result)(
        AddData(inputData, ref(uri), ref(uri, 2L, 3L)),
        CheckAnswer("0123456789", "234"),
        AddData(inputData, null),
        CheckAnswer("0123456789", "234", null),
        // The next batch fails, as the file does not exist.
        AddData(inputData, ref(missing)),
        ExpectFailure[SparkRuntimeException] { e =>
          assert(e.asInstanceOf[SparkRuntimeException].getCondition ===
            "LOAD_FILE_ERROR.FILE_NOT_EXISTS")
        })
    }
  }

  test("streaming: TRY_CAST, and the maximum size that changes between batches") {
    withTempDir { dir =>
      val uri = writeFile(dir, "a.txt", digits)
      val missing = new File(dir, "missing.txt").toURI.toString
      val key = SQLConf.FILE_TYPE_MAX_BYTES_TO_READ.key
      val inputData = MemoryStream[FileRef]
      val result = inputData.toDF().select($"value".try_cast("binary").as("b"))
      // Each run processes the rows that were added before it started and ends, so that no
      // assertion depends on when the stream thread first looks for data.
      testStream(result)(
        AddData(inputData, ref(uri), ref(missing)),
        StartStream(Trigger.AvailableNow()),
        awaitTermination(),
        CheckAnswer(digits, null),
        // A restart reads the new configuration, which fails the read.
        AddData(inputData, ref(uri)),
        StartStream(Trigger.AvailableNow(), additionalConfs = Map(key -> "5")),
        awaitTermination(),
        CheckNewAnswer(null: Array[Byte]),
        // The limit is not set in the next restart, and does not stay in the shared session.
        Execute("unset the limit") { _ => spark.conf.unset(key) },
        AddData(inputData, ref(uri)),
        StartStream(Trigger.AvailableNow()),
        awaitTermination(),
        CheckNewAnswer(digits))
      // The limit of the restart is not left in the session that the next test uses.
      assert(spark.conf.get(SQLConf.FILE_TYPE_MAX_BYTES_TO_READ) ===
        SQLConf.FILE_TYPE_MAX_BYTES_TO_READ.defaultValue.get)
    }
  }

  private def awaitTermination(): AssertOnQuery = Execute("AwaitTermination") { q =>
    q.awaitTermination()
  }
}
