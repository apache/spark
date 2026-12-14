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

import java.io.File
import java.net.URI
import java.nio.charset.StandardCharsets
import java.nio.file.Files

import org.apache.hadoop.fs.{FSDataInputStream, Path, RawLocalFileSystem}
import org.apache.hadoop.security.AccessControlException

import org.apache.spark.SparkException
import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{StringType, StructType}

/**
 * Binds [[ArchiveReadSuiteBase]]'s file-format hooks to CSV. The header-mode-specific tests live in
 * the [[CSVHeaderArchiveReadBase]] and [[CSVHeaderlessArchiveReadBase]] sub-traits, so the shared
 * archive tests from [[ArchiveReadSuiteBase]] run for both modes.
 */
trait CSVArchiveReadBase extends ArchiveReadSuiteBase {

  /** Whether the archived CSV files are written and read with a header row. */
  protected def header: Boolean

  override protected def format: String = "csv"

  override protected def fileExtension: String = "csv"

  override protected def readOptions: Map[String, String] = Map("header" -> header.toString)

  override protected def readSchema: String = "id INT, name STRING"

  override protected def supportsDecompressionCodec: Boolean = true
  override protected def multiLineInferenceOptions: Option[Map[String, String]] =
    Some(Map("multiLine" -> "true"))

  // CSV infers its schema from row content (supportsSchemaInference defaults true); inference is
  // triggered by the `inferSchema` option. CSV is positional/header-keyed and cannot represent
  // nested types, so it opts out of the schema-merge and complex-type tests.
  override protected def inferenceOptions: Map[String, String] = Map("inferSchema" -> "true")

  override protected def supportsComplexTypes: Boolean = false

  override protected def supportsSchemaMerge: Boolean = false

  /** Raw CSV bytes, for tests that need precise control over the row layout. */
  protected def csvBytes(s: String): Array[Byte] = s.getBytes(StandardCharsets.UTF_8)

  /** CSV bytes for `rows`, prefixed with a `cols` header line when [[header]] is set. */
  private def csvEntry(cols: String, rows: String*): Array[Byte] =
    csvBytes((if (header) cols +: rows else rows).mkString("", "\n", "\n"))

  test("CSV: a column empty in the archive but typed in a loose file is not collapsed to string") {
    // One inference pass over all inputs keeps the empty column NullType until the end, so it
    // widens with the loose file's Int. Merging two already-finished schemas would have collapsed
    // the archive side to String first and yielded String here.
    withTempDir { dir =>
      writeArchive(new File(dir, s"data.${archiveExtensions.head}"),
        Seq(entryName(0) -> csvEntry("a,b", "1,", "2,")))
      Files.write(new File(dir, s"loose.$fileExtension").toPath, csvEntry("a,b", "3,4"))
      val schema = spark.read.options(readOptions).option("inferSchema", "true")
        .format(format).load(dir.getCanonicalPath).schema
      assert(schema.length == 2 && schema(1).dataType != StringType,
        s"empty-in-archive column should widen with the loose Int, not collapse to String: $schema")
    }
  }

  test("CSV: archive inference fixes the column count from the first entry's header") {
    // The first entry has two columns, the second three; one inference pass keys on the first
    // header, so the extra column in the later entry is dropped -- the same first-header-width
    // model a single-pass directory read uses.
    withArchiveFile() { archive =>
      writeArchive(archive, Seq(
        entryName(0) -> csvEntry("a,b", "1,2"),
        entryName(1) -> csvEntry("a,b,c", "3,4,5")))
      val schema = spark.read.options(readOptions).option("inferSchema", "true")
        .format(format).load(archive.getCanonicalPath).schema
      assert(schema.length == 2 && schema.forall(_.dataType != StringType),
        s"expected 2 typed columns fixed by the first entry's header, got $schema")
    }
  }

  test("CSV: inference uses the same record model as the scan (quoted embedded newline)") {
    // In default (non-multiLine) mode the scan reads line by line, so a quoted field containing a
    // newline is split across rows; inference must tokenize the archived entry the same way, so it
    // infers the same schema as that entry read as a loose file (rather than parsing the entry as
    // one continuous stream and disagreeing with the read).
    val entry = csvEntry("a,b", "\"x\ny\",2")
    withArchiveFile() { archive =>
      writeArchive(archive, Seq(entryName(0) -> entry))
      val archiveSchema = spark.read.options(readOptions).option("inferSchema", "true")
        .format(format).load(archive.getCanonicalPath).schema
      withTempDir { dir =>
        Files.write(new File(dir, entryName(0)).toPath, entry)
        val dirSchema = spark.read.options(readOptions).option("inferSchema", "true")
          .format(format).load(dir.getCanonicalPath).schema
        assert(archiveSchema == dirSchema,
          s"archive inference diverged from the line-based read; " +
            s"archive=$archiveSchema dir=$dirSchema")
      }
    }
  }

  test("CSV: archive inference under multiLine matches the scan (quoted embedded newline)") {
    // Under multiLine the scan reads each entry as one stream, so a quoted embedded newline is one
    // record; inference dispatches to the same stream model and agrees with that entry read as a
    // loose multiLine file. Pins the multiLine branch of the per-mode tokenization dispatch.
    val entry = csvEntry("a,b", "\"x\ny\",2")
    withArchiveFile() { archive =>
      writeArchive(archive, Seq(entryName(0) -> entry))
      val archiveSchema = spark.read.options(readOptions).option("inferSchema", "true")
        .option("multiLine", "true").format(format).load(archive.getCanonicalPath).schema
      withTempDir { dir =>
        Files.write(new File(dir, entryName(0)).toPath, entry)
        val dirSchema = spark.read.options(readOptions).option("inferSchema", "true")
          .option("multiLine", "true").format(format).load(dir.getCanonicalPath).schema
        assert(archiveSchema == dirSchema,
          s"multiLine archive inference diverged from the multiLine read; " +
            s"archive=$archiveSchema dir=$dirSchema")
      }
    }
  }

  test("CSV: the DSv2 path refuses to infer a schema for an archive (UNABLE_TO_INFER_SCHEMA)") {
    // Forcing csv off the V1 source list routes the archive read through the DSv2 CSVTable, which
    // cannot read archives and must fail with UNABLE_TO_INFER_SCHEMA, not parse raw bytes.
    withArchiveFile() { archive =>
      writeArchive(archive, Seq(entryName(0) -> encodeFile(sampleDf((1, "Alice"), (2, "Bob")))))
      withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "") {
        val e = intercept[AnalysisException] {
          spark.read.options(readOptions).option("inferSchema", "true")
            .format(format).load(archive.getCanonicalPath)
        }
        assert(e.getCondition == "UNABLE_TO_INFER_SCHEMA",
          s"expected UNABLE_TO_INFER_SCHEMA on the DSv2 path, " +
            s"got ${e.getCondition}: ${e.getMessage}")
      }
    }
  }
}

/**
 * [[CSVArchiveReadBase]] reading CSV files that carry a header row, plus header-specific archive
 * tests (mismatched headers, and delimiter/multiline cases whose first row is a header).
 */
trait CSVHeaderArchiveReadBase extends CSVArchiveReadBase {

  import testImplicits._

  override protected def header: Boolean = true

  test("CSV: entries with mismatched headers behave like standalone files") {
    assertArchiveMatchesDir(
      Seq(
        entryName(0) -> encodeFile(sampleDf((1, "Alice"), (2, "Bob"))),
        // A different second-column header: the schema's "name" column is absent from this entry.
        entryName(1) -> encodeFile(Seq((3, "Carol")).toDF("id", "nickname"))))
  }

  test("CSV: custom delimiter matches a directory read") {
    assertArchiveMatchesDir(
      Seq("a.csv" -> csvBytes("id;name\n1;Alice\n2;Bob\n")),
      extraOptions = Map("delimiter" -> ";"))
  }

  test("CSV: multiline quoted fields with embedded newlines match a directory read") {
    assertArchiveMatchesDir(
      Seq(
        "a.csv" -> csvBytes("id,note\n1,\"line1\nline2\"\n2,\"plain\"\n"),
        "b.csv" -> csvBytes("id,note\n3,\"a\nb\nc\"\n")),
      extraOptions = Map("multiLine" -> "true"),
      schema = "id INT, note STRING")
  }
}

/**
 * [[CSVArchiveReadBase]] reading headerless CSV files (columns are positional), plus headerless
 * delimiter/multiline archive tests. The shared archive tests from [[ArchiveReadSuiteBase]] cover
 * the common headerless read paths.
 */
trait CSVHeaderlessArchiveReadBase extends CSVArchiveReadBase {

  override protected def header: Boolean = false

  test("CSV: headerless custom delimiter matches a directory read") {
    assertArchiveMatchesDir(
      Seq("a.csv" -> csvBytes("1;Alice\n2;Bob\n"), "b.csv" -> csvBytes("3;Carol\n")),
      extraOptions = Map("delimiter" -> ";"))
  }

  test("CSV: headerless multiline quoted fields with embedded newlines match a directory read") {
    assertArchiveMatchesDir(
      Seq(
        "a.csv" -> csvBytes("1,\"line1\nline2\"\n2,\"plain\"\n"),
        "b.csv" -> csvBytes("3,\"a\nb\nc\"\n")),
      extraOptions = Map("multiLine" -> "true"),
      schema = "id INT, note STRING")
  }
}

class CSVHeaderTarArchiveReadSuite
  extends ArchiveReadSuiteBase
  with CSVHeaderArchiveReadBase
  with TarArchiveReadBase {

  Seq(true, false).foreach { ignoreCorrupt =>
    test(s"SPARK-62734: archive inference honors ignoreCorruptFiles=$ignoreCorrupt when " +
        "advancing to a later entry fails") {
      withArchiveFile() { archive =>
        val entry = csvBytes("id,name\n1,Alice\n")
        writeArchive(archive, Seq(entryName(0) -> entry))
        // Keep the first entry and append a full 512-byte header block of garbage, so advancing
        // past the entry fails; a cut header would read as a clean EOF instead.
        val firstEntryLength = 512 + (entry.length + 511) / 512 * 512
        Files.write(archive.toPath, Files.readAllBytes(archive.toPath).take(firstEntryLength) ++
          Array.fill(512)('x'.toByte))
        withSQLConf(SQLConf.IGNORE_CORRUPT_FILES.key -> ignoreCorrupt.toString) {
          if (ignoreCorrupt) {
            // Inference keeps the rows read before the failure, like the scan.
            val df = spark.read.options(readOptions ++ inferenceOptions)
              .format(format).load(archive.getCanonicalPath)
            assert(df.schema == StructType.fromDDL(readSchema))
            checkAnswer(df, Row(1, "Alice"))
          } else {
            val e = intercept[SparkException](inferredSchema(Seq(archive.getCanonicalPath)))
            checkErrorMatchPVals(
              exception = e,
              condition = "FAILED_READ_FILE.NO_HINT",
              parameters = Map("path" -> s".*${archive.getName}"))
          }
        }
      }
    }
  }

  test("SPARK-62734: multiLine archive inference honors ignoreCorruptFiles when reading the " +
      "next record ahead fails") {
    withArchiveFile() { archive =>
      val entry = csvBytes(("id,name" +: (1 to 100).map(i => s"$i,n$i")).mkString("\n"))
      writeArchive(archive, Seq(entryName(0) -> entry))
      // Cut the entry's body in half. With a small input buffer, the multiLine tokenizer hits the
      // cut while reading the next record ahead in `next`, after the entry has been opened.
      Files.write(archive.toPath, Files.readAllBytes(archive.toPath).take(512 + entry.length / 2))
      withSQLConf(SQLConf.IGNORE_CORRUPT_FILES.key -> "true") {
        val schema = inferredSchema(
          Seq(archive.getCanonicalPath), Map("multiLine" -> "true", "inputBufferSize" -> "64"))
        assert(schema == StructType.fromDDL(readSchema))
      }
    }
  }

  test("SPARK-62734: archive inference raises an access error even with ignoreCorruptFiles") {
    withArchiveFile() { archive =>
      writeArchive(archive, Seq(entryName(0) -> csvBytes("id,name\n1,Alice\n")))
      val scheme = AccessDeniedLocalFileSystem.scheme
      withSQLConf(
          SQLConf.IGNORE_CORRUPT_FILES.key -> "true",
          s"fs.$scheme.impl" -> classOf[AccessDeniedLocalFileSystem].getName,
          s"fs.$scheme.impl.disable.cache" -> "true") {
        val e = intercept[SparkException](
          inferredSchema(Seq(s"$scheme://${archive.getCanonicalPath}")))
        checkErrorMatchPVals(
          exception = e,
          condition = "FAILED_READ_FILE.NO_HINT",
          parameters = Map("path" -> s".*${archive.getName}"))
        assert(e.getCause.isInstanceOf[AccessControlException])
      }
    }
  }
}

class CSVHeaderZipArchiveReadSuite
  extends ArchiveReadSuiteBase
  with CSVHeaderArchiveReadBase
  with ZipArchiveReadBase

class CSVHeaderSevenZArchiveReadSuite
  extends ArchiveReadSuiteBase
  with CSVHeaderArchiveReadBase
  with SevenZArchiveReadBase

class CSVHeaderlessTarArchiveReadSuite
  extends ArchiveReadSuiteBase
  with CSVHeaderlessArchiveReadBase
  with TarArchiveReadBase

class CSVHeaderlessZipArchiveReadSuite
  extends ArchiveReadSuiteBase
  with CSVHeaderlessArchiveReadBase
  with ZipArchiveReadBase

class CSVHeaderlessSevenZArchiveReadSuite
  extends ArchiveReadSuiteBase
  with CSVHeaderlessArchiveReadBase
  with SevenZArchiveReadBase

/** A local file system whose reads fail with an access error, like an HDFS path without access. */
class AccessDeniedLocalFileSystem extends RawLocalFileSystem {
  override def getScheme: String = AccessDeniedLocalFileSystem.scheme
  override def getUri: URI = URI.create(s"${AccessDeniedLocalFileSystem.scheme}:///")
  override def open(f: Path, bufferSize: Int): FSDataInputStream =
    throw new AccessControlException(s"Permission denied: $f")
}

object AccessDeniedLocalFileSystem {
  val scheme = "accessdenied"
}
