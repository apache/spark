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
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.util.regex.Pattern

import org.apache.hadoop.fs.Path

import org.apache.spark.{SparkConf, SparkException, SparkRuntimeException, SparkThrowable, SparkUnsupportedOperationException}
import org.apache.spark.sql.{DataFrame, DataFrameReader, QueryTest, Row}
import org.apache.spark.sql.functions.{col, input_file_name, struct}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{DataType, StringType, StructType}
import org.apache.spark.util.Utils

/**
 * Format- and archive-agnostic end-to-end tests for reading archives of data files through
 * [[SupportsArchiveFormat]]. The central contract verified throughout is parity with reading the
 * same files from a directory.
 *
 * A concrete suite binds the abstract hooks below by mixing in a file-format trait (e.g.
 * [[org.apache.spark.sql.execution.datasources.CSVArchiveReadBase]]) and an archive-format trait
 * (e.g. [[TarArchiveReadBase]]), so the same tests run for every (file format, archive format)
 * pair we support. New formats are added by writing the per-format trait once, not by duplicating
 * these tests:
 * {{{
 *   class CSVHeaderTarArchiveReadSuite
 *     extends ArchiveReadSuiteBase with CSVHeaderArchiveReadBase with TarArchiveReadBase
 * }}}
 */
trait ArchiveReadSuiteBase extends QueryTest with SharedSparkSession {

  override def sparkConf: SparkConf =
    super.sparkConf.set(SQLConf.ARCHIVE_FORMAT_READER_ENABLED.key, "true")

  import testImplicits._

  // ----- file-format hooks (bound by e.g. CSVArchiveReadBase) ----------------

  /** The `DataFrameReader`/`DataFrameWriter` format name, e.g. "csv". */
  protected def format: String

  /** Extension of a single data file of [[format]] inside an archive, e.g. "csv". */
  protected def fileExtension: String

  /** Read options applied to every read (e.g. CSV `header`). */
  protected def readOptions: Map[String, String]

  /** Schema used to read the sample data produced by [[sampleDf]]. */
  protected def readSchema: String

  /**
   * Encodes `df` as the bytes of a single data file of [[format]], honoring `writeOptions` (plus
   * [[readOptions]], so e.g. CSV writes with the same `header` mode it reads). Coalesces to one
   * partition and returns that single part file's bytes.
   */
  protected def encodeFile(df: DataFrame, writeOptions: Map[String, String]): Array[Byte] = {
    val dir = Utils.createTempDir(namePrefix = "archive-test-encode")
    try {
      df.coalesce(1).write.format(format)
        .options(readOptions ++ writeOptions)
        .mode("overwrite").save(dir.getCanonicalPath)
      val parts = dir.listFiles().filter { f =>
        f.isFile && !f.getName.startsWith("_") && !f.getName.startsWith(".") &&
          !f.getName.endsWith(".crc")
      }
      assert(parts.length == 1,
        s"expected exactly one data file, got: ${parts.map(_.getName).toList}")
      Files.readAllBytes(parts.head.toPath)
    } finally Utils.deleteRecursively(dir)
  }

  /** Encodes `df` as a single data file with no extra write options. */
  protected final def encodeFile(df: DataFrame): Array[Byte] = encodeFile(df, Map.empty)

  // ----- archive-format hooks (bound by e.g. TarArchiveReadBase) -------------

  /** Archive extensions to exercise, e.g. Seq("tar", "tar.gz", "tgz"). The head is the default. */
  protected def archiveExtensions: Seq[String]

  /** Writes `entries` (name -> bytes) into the archive at `dest`; compression follows the ext. */
  protected def writeArchive(dest: File, entries: Seq[(String, Array[Byte])]): Unit

  /** Writes bytes that are not a readable archive at `dest` (of [[corruptArchiveExtension]]). */
  protected def writeCorruptArchive(dest: File): Unit

  /** Bytes that are not a valid data file of [[format]], used to plant a corrupt archive entry. */
  protected def corruptEntryBytes: Array[Byte] =
    s"This is not a valid $format file".getBytes("UTF-8")

  /**
   * Whether [[writeArchiveFailingAfterFirstEntry]] is supported, gating the mid-advance
   * corrupt-skip regression tests of the JSON and XML bases. From the container trait.
   */
  protected def supportsMidAdvanceFailure: Boolean

  /**
   * Writes an archive at `dest` whose first entry (`firstEntry`) reads cleanly but which then fails
   * while advancing to a later entry. From the container trait.
   */
  protected def writeArchiveFailingAfterFirstEntry(
      dest: File, firstEntry: (String, Array[Byte])): Unit

  /** An archive extension whose reader fails on corrupt bytes (used by the corrupt-file tests). */
  protected def corruptArchiveExtension: String

  // ----- helpers -------------------------------------------------------------

  /** Sample two-column data; the column names line up with [[readSchema]]. */
  protected def sampleDf(rows: (Int, String)*): DataFrame = rows.toDF("id", "name")

  /** Entry file name for the i-th data file in an archive. */
  protected def entryName(i: Int): String = s"part-$i.$fileExtension"

  /** Provides an archive-extensioned path inside a fresh temp dir to `f` and returns its result. */
  protected def withArchiveFile[T](
      extension: String = archiveExtensions.head)(f: File => T): T = {
    val dir = Utils.createTempDir(namePrefix = "archive-test")
    try f(new File(dir, s"archive.$extension")) finally Utils.deleteRecursively(dir)
  }

  /** Reads `path` with the format, [[readOptions]] (plus `extraOptions`), and `schema`. */
  protected def read(
      path: String,
      extraOptions: Map[String, String] = Map.empty,
      schema: String = readSchema): DataFrame =
    spark.read.format(format).options(readOptions ++ extraOptions).schema(schema).load(path)

  /**
   * Whether this format can infer a read schema from the files (content or an embedded header).
   * Gates the shared schema-inference tests; a format that cannot infer sets it false. A format
   * that infers but does not widen types across entries excludes that one test via [[excluded]]
   * (see Avro). CSV-style inference triggers also override [[inferenceOptions]].
   */
  protected def supportsSchemaInference: Boolean = true

  /** Extra options that trigger/control inference for [[supportsSchemaInference]] formats. */
  protected def inferenceOptions: Map[String, String] = Map.empty

  /**
   * Whether this format can represent nested/complex types (struct/array/map). Gates the shared
   * complex-type round-trip test; only CSV overrides it to false.
   */
  protected def supportsComplexTypes: Boolean = true

  /**
   * Whether inputs with different field sets are unioned by field name -- the self-describing,
   * field-name-keyed model of JSON and XML, as opposed to CSV's positional, first-header-keyed
   * model. Gates the shared differing-field read/inference tests; CSV, Avro, Parquet and ORC
   * override it to false.
   */
  protected def supportsSchemaMerge: Boolean = true

  /**
   * Whether this format accepts the `decompression` read option. It does not mean archives
   * support the option: a format that accepts it must reject it for archive inputs, failing with
   * `UNSUPPORTED_FEATURE.DECOMPRESSION_CODEC_FOR_ARCHIVE`, since an archive is always decoded based
   * on its file name extension. Gates the shared tests that assert that rejection. CSV, JSON and
   * XML set it true; formats that ignore the option (e.g. Parquet, ORC, Avro) keep the default,
   * because their archive reads succeed with it set. Text has its own archive base,
   * [[TextArchiveReadBase]], with the same test.
   */
  protected def supportsDecompressionCodec: Boolean = false

  /**
   * Read options that switch [[format]] from its default schema inference mode to the other one,
   * e.g. `multiLine` to infer each file as one whole document instead of record by record. `None`
   * when the format has no other mode, or when its default already infers whole documents (XML,
   * whose `multiLine` defaults to true). The shared `decompression` inference test runs once more
   * with them so both modes are covered. Whether the two modes take different code paths depends
   * on the format: they do for JSON, while CSV checks archives in the same place for both.
   */
  protected def multiLineInferenceOptions: Option[Map[String, String]] = None

  /**
   * Whether default (non-merge) inference samples a single file rather than scanning every input.
   * Parquet samples one part-file (SPARK-11500), so a corrupt/missing first-sampled archive fails
   * to infer instead of falling through to a readable one; ORC takes the schema of the first
   * readable file. The streaming formats scan all inputs, except Avro, which stops at the first
   * writer schema it reads and excludes the widening test via [[excluded]].
   */
  protected def inferenceSamplesOneFile: Boolean = false

  /**
   * Whether this format unpacks each archive entry to a local temp file before reading it (Parquet
   * and ORC need random access), as opposed to streaming entries. Gates the shared localize-path
   * tests, such as per-entry corrupt handling during inference and read.
   */
  protected def localizesEntries: Boolean = false

  /**
   * Prefix of the temp dir a [[localizesEntries]] format unpacks an archive's entries into (e.g.
   * `parquet-archive`); its inference variant is `<prefix>-infer`. The shared temp-dir cleanup
   * tests look for dirs with this prefix.
   */
  protected def archiveTempDirPrefix: String = ""

  /**
   * The config key toggling this format's vectorized/columnar reader, if it has one. When set, the
   * shared localize-path read test runs with the reader both on and off.
   */
  protected def vectorizedReaderConfKey: Option[String] = None

  /**
   * Whether [[format]] also has a DSv2 file source. No DSv2 file scan can read archives, so the
   * shared DSv2 test asserts that a read forced onto it fails. XML has none.
   */
  protected def hasDataSourceV2: Boolean = true

  /** Sample data with a nested struct column, used by the complex-type test. */
  protected def complexSampleDf: DataFrame =
    Seq((1, "NYC", "10001"), (2, "SF", "94105")).toDF("id", "city", "zip")
      .select(col("id"), struct(col("city"), col("zip")).as("addr"))

  /** Read schema matching [[complexSampleDf]]. */
  protected def complexReadSchema: String = "id INT, addr STRUCT<city: STRING, zip: STRING>"

  /**
   * Schema [[format]] infers from `paths` under [[readOptions]] ++ [[inferenceOptions]] (plus
   * `extraOptions`). Loading several paths reads them as one fileset, exactly as a directory
   * read does.
   */
  protected def inferredSchema(
      paths: Seq[String],
      extraOptions: Map[String, String] = Map.empty): StructType =
    spark.read.options(readOptions ++ inferenceOptions ++ extraOptions)
      .format(format).load(paths: _*).schema

  /** Bytes of an archive (of `extension`) containing `entries`, produced via [[writeArchive]]. */
  protected def archiveBytes(
      entries: Seq[(String, Array[Byte])],
      extension: String = archiveExtensions.head): Array[Byte] =
    withArchiveFile(extension) { inner =>
      writeArchive(inner, entries)
      Files.readAllBytes(inner.toPath)
    }

  /** Bytes of a corrupt archive of [[corruptArchiveExtension]], via [[writeCorruptArchive]]. */
  protected def corruptArchiveBytes(): Array[Byte] =
    withArchiveFile(corruptArchiveExtension) { inner =>
      writeCorruptArchive(inner)
      Files.readAllBytes(inner.toPath)
    }

  /**
   * Writes an outer archive at `dest` whose single entry (`nested.<ext>`) is itself an archive of
   * `entries`, so a correct read must recurse into it. Nesting uses the same container as the outer
   * archive (this base mixes in one container); cross-container nesting is covered by the
   * unit-level [[SupportsArchiveFormatSuite]].
   */
  protected def writeNestedArchive(dest: File, entries: Seq[(String, Array[Byte])]): Unit = {
    val ext = archiveExtensions.head
    writeArchive(dest, Seq(s"nested.$ext" -> archiveBytes(entries, ext)))
  }

  /** Names of the nested zip/7z spill directories now under Spark's local directory. */
  private def nestedSpillDirs(): Set[String] = {
    val localDir = new File(Utils.getLocalDir(spark.sparkContext.getConf))
    Option(localDir.listFiles()).getOrElse(Array.empty)
      .filter(_.getName.startsWith("nested-archive")).map(_.getName).toSet
  }

  /** Runs `body` and returns the depth limit error it must fail with, thrown or as a cause. */
  private def interceptDepthLimit(body: => Any): SparkRuntimeException = {
    val e = intercept[Exception](body)
    Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null)
      .collectFirst {
        case t: SparkRuntimeException if t.getCondition == "MAX_ARCHIVE_DEPTH_EXCEEDED" => t
      }
      .getOrElse(fail(s"expected the depth limit error, got $e"))
  }

  /**
   * Writes `entries` both into an archive and as loose files in a directory, then asserts the
   * archive read produces exactly the same rows as the directory read.
   */
  protected def assertArchiveMatchesDir(
      entries: Seq[(String, Array[Byte])],
      extraOptions: Map[String, String] = Map.empty,
      schema: String = readSchema): Unit = {
    withArchiveFile() { archive =>
      writeArchive(archive, entries)
      val fromArchive = read(archive.getCanonicalPath, extraOptions, schema)
      withTempDir { dir =>
        entries.foreach { case (name, b) => Files.write(new File(dir, name).toPath, b) }
        checkAnswer(fromArchive, read(dir.getCanonicalPath, extraOptions, schema).collect().toSeq)
      }
    }
  }

  /**
   * Asserts that `reader` fails to read `path`, which is or holds `archive`, once the V1 source
   * list is cleared so that the read goes through the DSv2 file source of [[format]].
   */
  protected def checkArchiveRejectedByDataSourceV2(
      reader: DataFrameReader, path: File, archive: File): Unit = {
    withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "") {
      checkError(
        exception = intercept[SparkUnsupportedOperationException] {
          reader.format(format).load(path.getCanonicalPath).collect()
        },
        condition = "UNSUPPORTED_FEATURE.ARCHIVE_WITH_DATA_SOURCE_V2",
        sqlState = Some("0A000"),
        parameters = Map(
          "path" -> s".*${Pattern.quote(archive.getName)}",
          "format" -> format,
          "config" -> "\"spark.sql.sources.useV1SourceList\""),
        matchPVals = true)
    }
  }

  // ----- tests ---------------------------------------------------------------

  test("read an archive of multiple entries matches the union of the inputs") {
    archiveExtensions.foreach { ext =>
      withArchiveFile(ext) { archive =>
        val parts = Seq(
          sampleDf((1, "Alice"), (2, "Bob")),
          sampleDf((3, "Carol")),
          sampleDf((4, "Dan"), (5, "Eve")))
        writeArchive(
          archive, parts.zipWithIndex.map { case (p, i) => entryName(i) -> encodeFile(p) })
        checkAnswer(read(archive.getCanonicalPath), parts.reduce(_ union _))
      }
    }
  }

  test("archive entries parse like a directory of the same files") {
    val parts = Seq(sampleDf((1, "Alice"), (2, "Bob")), sampleDf((3, "Carol")))
    assertArchiveMatchesDir(parts.zipWithIndex.map { case (p, i) => entryName(i) -> encodeFile(p) })
  }

  test("column pruning selects a subset of columns") {
    withArchiveFile() { archive =>
      val data = sampleDf((1, "Alice"), (2, "Bob"))
      writeArchive(archive, Seq(entryName(0) -> encodeFile(data)))
      checkAnswer(read(archive.getCanonicalPath).select("name"), Seq(Row("Alice"), Row("Bob")))
    }
  }

  test("input_file_name and _metadata.file_path report the archive path, not a per-entry path") {
    withArchiveFile() { archive =>
      val parts = Seq(sampleDf((1, "Alice"), (2, "Bob")), sampleDf((3, "Carol")))
      writeArchive(archive, parts.zipWithIndex.map { case (p, i) => entryName(i) -> encodeFile(p) })
      val df = read(archive.getCanonicalPath)
      Seq(input_file_name(), col("_metadata.file_path")).foreach { pathCol =>
        val paths = df.select(pathCol).distinct().collect().map(_.getString(0))
        assert(paths.length == 1, s"expected one archive path, got: ${paths.toList}")
        assert(new Path(paths.head) == new Path(archive.toURI),
          s"expected the archive path ${archive.toURI}, got: ${paths.head}")
      }
    }
  }

  test("multiple entries and multiple loose files under a partitioned dir, plus an empty archive") {
    withTempDir { rootDir =>
      val partitionDir = new File(rootDir, "dt=2024-01-01")
      assert(partitionDir.mkdirs())

      val inArchive = Seq(sampleDf((1, "in-archive-a")), sampleDf((2, "in-archive-b")))
      val loose = Seq(sampleDf((3, "loose-a")), sampleDf((4, "loose-b")))
      val ext = archiveExtensions.head

      writeArchive(
        new File(partitionDir, s"data.$ext"),
        inArchive.zipWithIndex.map { case (p, i) => entryName(i) -> encodeFile(p) })
      // An empty archive in the same directory must contribute no rows.
      writeArchive(new File(partitionDir, s"empty.$ext"), Seq.empty)
      loose.zipWithIndex.foreach { case (p, i) =>
        Files.write(new File(partitionDir, s"loose-$i.$fileExtension").toPath, encodeFile(p))
      }

      val expected = (inArchive ++ loose).reduce(_ union _)
      checkAnswer(read(rootDir.getCanonicalPath).select("id", "name"), expected)
    }
  }

  test("a directory of only empty archives yields no rows") {
    withTempDir { dir =>
      archiveExtensions.foreach { ext =>
        writeArchive(new File(dir, s"empty-${ext.replace('.', '_')}.$ext"), Seq.empty)
      }
      checkAnswer(read(dir.getCanonicalPath), Seq.empty[Row])
    }
  }

  test("an empty archive yields no rows") {
    withArchiveFile() { archive =>
      writeArchive(archive, Seq.empty)
      checkAnswer(read(archive.getCanonicalPath), Seq.empty[Row])
    }
  }

  test("an archive always yields a single partition regardless of size") {
    withArchiveFile() { archive =>
      val big = sampleDf((1 to 1000).map(i => (i, s"value-$i")): _*)
      writeArchive(archive, (0 until 4).map(i => entryName(i) -> encodeFile(big)))
      withSQLConf(SQLConf.FILES_MAX_PARTITION_BYTES.key -> "1024") {
        val readDf = read(archive.getCanonicalPath)
        assert(readDf.rdd.getNumPartitions == 1,
          s"archive should be a single partition; got ${readDf.rdd.getNumPartitions}")
        assert(readDf.count() == 4L * big.count())
      }
    }
  }

  Seq(true, false).foreach { ignoreCorrupt =>
    test(s"ignoreCorruptFiles=$ignoreCorrupt controls whether a corrupt archive is skipped") {
      withArchiveFile(corruptArchiveExtension) { archive =>
        writeCorruptArchive(archive)
        withSQLConf(SQLConf.IGNORE_CORRUPT_FILES.key -> ignoreCorrupt.toString) {
          if (ignoreCorrupt) {
            checkAnswer(read(archive.getCanonicalPath), Seq.empty[Row])
          } else {
            intercept[SparkException](read(archive.getCanonicalPath).collect())
          }
        }
      }
    }
  }

  test("a corrupt archive among good ones is skipped whole, not per entry (ignoreCorruptFiles)") {
    withTempDir { dir =>
      val good = sampleDf((1, "Alice"), (2, "Bob"))
      writeArchive(new File(dir, s"good.${archiveExtensions.head}"),
        Seq(entryName(0) -> encodeFile(good)))
      writeCorruptArchive(new File(dir, s"bad.$corruptArchiveExtension"))
      withSQLConf(SQLConf.IGNORE_CORRUPT_FILES.key -> "true") {
        checkAnswer(read(dir.getCanonicalPath), good)
      }
    }
  }

  // ----- shared archivePathFilter tests --------------------------------------

  test("archivePathFilter selects inner entries by full path") {
    withArchiveFile() { archive =>
      writeArchive(archive, Seq(
        s"top.$fileExtension" -> encodeFile(sampleDf((1, "top"))),
        s"sub/keep.$fileExtension" -> encodeFile(sampleDf((2, "keep"))),
        s"other/skip.$fileExtension" -> encodeFile(sampleDf((3, "skip")))))
      checkAnswer(
        read(archive.getCanonicalPath, Map("archivePathFilter" -> "sub/*")).select("id", "name"),
        Seq(Row(2, "keep")))
    }
  }

  test("archivePathFilter with an extension glob selects across subdirectories") {
    withArchiveFile() { archive =>
      writeArchive(archive, Seq(
        s"top.$fileExtension" -> encodeFile(sampleDf((1, "top"))),
        s"sub/nested.$fileExtension" -> encodeFile(sampleDf((2, "nested"))),
        "sub/skip.other" -> encodeFile(sampleDf((3, "skip")))))
      // `*` crosses `/`, so the glob matches at any depth.
      checkAnswer(
        read(archive.getCanonicalPath, Map("archivePathFilter" -> s"*.$fileExtension"))
          .select("id", "name"),
        Seq(Row(1, "top"), Row(2, "nested")))
    }
  }

  test("archivePathFilter matching no entry yields no rows") {
    withArchiveFile() { archive =>
      writeArchive(archive, Seq(s"data.$fileExtension" -> encodeFile(sampleDf((1, "Alice")))))
      checkAnswer(
        read(archive.getCanonicalPath, Map("archivePathFilter" -> "nomatch/*")), Seq.empty[Row])
    }
  }

  test("archivePathFilter applies in addition to ignoredPathSegmentRegex") {
    withArchiveFile() { archive =>
      writeArchive(archive, Seq(
        s"keep/data.$fileExtension" -> encodeFile(sampleDf((1, "keep"))),
        // Matches the glob, but the hidden-file filter still drops the `_`-prefixed entry.
        s"keep/_hidden.$fileExtension" -> encodeFile(sampleDf((2, "hidden")))))
      checkAnswer(
        read(archive.getCanonicalPath, Map("archivePathFilter" -> "keep/*")).select("id", "name"),
        Seq(Row(1, "keep")))
    }
  }

  // ----- nested-archive tests ------------------------------------------------

  test("a nested archive is recursed into and reads like a directory of its entries") {
    val parts = Seq(sampleDf((1, "Alice"), (2, "Bob")), sampleDf((3, "Carol")))
    val entries = parts.zipWithIndex.map { case (p, i) => entryName(i) -> encodeFile(p) }
    withArchiveFile() { archive =>
      writeNestedArchive(archive, entries)
      checkAnswer(read(archive.getCanonicalPath), parts.reduce(_ union _))
    }
  }

  test("a nested archive alongside plain entries contributes both") {
    val nested = sampleDf((1, "Alice"), (2, "Bob"))
    val plain = sampleDf((3, "Carol"))
    val ext = archiveExtensions.head
    withArchiveFile() { archive =>
      writeArchive(archive, Seq(
        entryName(0) -> encodeFile(plain),
        s"nested.$ext" -> archiveBytes(Seq(entryName(1) -> encodeFile(nested)), ext)))
      checkAnswer(read(archive.getCanonicalPath), plain.union(nested))
    }
  }

  test("three levels of nested archives are recursed into") {
    val data = sampleDf((1, "Alice"), (2, "Bob"))
    val ext = archiveExtensions.head
    // archive -> level2.<ext> -> level3.<ext> -> the data file.
    val level3 = archiveBytes(Seq(entryName(0) -> encodeFile(data)), ext)
    val level2 = archiveBytes(Seq(s"level3.$ext" -> level3), ext)
    withArchiveFile() { archive =>
      writeArchive(archive, Seq(s"level2.$ext" -> level2))
      checkAnswer(read(archive.getCanonicalPath), data)
    }
  }

  test("an empty nested archive contributes no rows") {
    withArchiveFile() { archive =>
      writeNestedArchive(archive, Seq.empty)
      checkAnswer(read(archive.getCanonicalPath), Seq.empty[Row])
    }
  }

  test("hidden entries inside a nested archive are skipped") {
    val kept = sampleDf((1, "Alice"), (2, "Bob"))
    val ext = archiveExtensions.head
    val innerBytes = archiveBytes(
      Seq("_SUCCESS" -> "marker".getBytes, entryName(0) -> encodeFile(kept)), ext)
    withArchiveFile() { archive =>
      writeArchive(archive, Seq(s"nested.$ext" -> innerBytes))
      checkAnswer(read(archive.getCanonicalPath), kept)
    }
  }

  test("archivePathFilter matches an entry of a nested archive by its full path") {
    val ext = archiveExtensions.head
    val innerBytes = archiveBytes(Seq(
      s"keep.$fileExtension" -> encodeFile(sampleDf((2, "keep"))),
      s"skip/other.$fileExtension" -> encodeFile(sampleDf((3, "skip")))), ext)
    withArchiveFile() { archive =>
      writeArchive(archive, Seq(
        s"top.$fileExtension" -> encodeFile(sampleDf((1, "top"))),
        s"nested.$ext" -> innerBytes))
      // The nested archive is opened because the glob can match a path inside it, and the glob
      // then selects among its entries.
      checkAnswer(
        read(archive.getCanonicalPath, Map("archivePathFilter" -> s"nested.$ext!/keep.*"))
          .select("id", "name"),
        Seq(Row(2, "keep")))
    }
  }

  Seq(true, false).foreach { ignoreCorrupt =>
    test("archivePathFilter skips a nested archive the glob cannot match beneath " +
        s"(ignoreCorruptFiles=$ignoreCorrupt)") {
      // Opening backups/old, which is not a readable archive, would fail the read or, with
      // ignoreCorruptFiles, skip the rest of the top archive along with data/b.
      withArchiveFile() { archive =>
        writeArchive(archive, Seq(
          s"data/a.$fileExtension" -> encodeFile(sampleDf((1, "a"))),
          s"backups/old.$corruptArchiveExtension" -> corruptArchiveBytes(),
          s"data/b.$fileExtension" -> encodeFile(sampleDf((2, "b")))))
        withSQLConf(SQLConf.IGNORE_CORRUPT_FILES.key -> ignoreCorrupt.toString) {
          checkAnswer(
            read(archive.getCanonicalPath, Map("archivePathFilter" -> s"data/*.$fileExtension"))
              .select("id", "name"),
            Seq(Row(1, "a"), Row(2, "b")))
        }
      }
    }
  }

  Seq(true, false).foreach { ignoreCorrupt =>
    test("archivePathFilter skips a nested archive under another key=value directory " +
        s"(ignoreCorruptFiles=$ignoreCorrupt)") {
      // `=` matches only itself in a glob, so the glob's literal prefix runs to the first `*` and
      // rules out date=2024-01-02/. Opening old, which is not a readable archive, would fail the
      // read or, with ignoreCorruptFiles, skip the rest of the top archive along with a.
      withArchiveFile() { archive =>
        writeArchive(archive, Seq(
          s"date=2024-01-02/old.$corruptArchiveExtension" -> corruptArchiveBytes(),
          s"date=2024-01-01/a.$fileExtension" -> encodeFile(sampleDf((1, "a")))))
        withSQLConf(SQLConf.IGNORE_CORRUPT_FILES.key -> ignoreCorrupt.toString) {
          checkAnswer(
            read(archive.getCanonicalPath,
              Map("archivePathFilter" -> s"date=2024-01-01/*.$fileExtension"))
              .select("id", "name"),
            Seq(Row(1, "a")))
        }
      }
    }
  }

  test("archivePathFilter skips a too deeply nested archive the glob cannot match beneath") {
    val ext = archiveExtensions.head
    withArchiveFile() { archive =>
      writeArchive(archive, Seq(
        s"data/a.$fileExtension" -> encodeFile(sampleDf((1, "a"))),
        s"backups/old.$ext" ->
          archiveBytes(Seq(entryName(0) -> encodeFile(sampleDf((2, "b")))), ext)))
      withSQLConf(SQLConf.ARCHIVE_READER_MAX_NESTING_DEPTH.key -> "1") {
        checkAnswer(
          read(archive.getCanonicalPath, Map("archivePathFilter" -> s"data/*.$fileExtension"))
            .select("id", "name"),
          Seq(Row(1, "a")))
      }
    }
  }

  test("the depth limit bounds how deeply nested archives are read") {
    val data = sampleDf((1, "Alice"), (2, "Bob"))
    val ext = archiveExtensions.head
    // Three archive levels: the top archive plus two nested ones.
    val level3 = archiveBytes(Seq(entryName(0) -> encodeFile(data)), ext)
    val level2 = archiveBytes(Seq(s"level3.$ext" -> level3), ext)
    withArchiveFile() { archive =>
      writeArchive(archive, Seq(s"level2.$ext" -> level2))
      val path = new Path(archive.toURI).toString

      def readAtMaxDepth(maxDepth: Int): Unit =
        withSQLConf(SQLConf.ARCHIVE_READER_MAX_NESTING_DEPTH.key -> maxDepth.toString) {
          read(archive.getCanonicalPath).collect()
        }

      // 3 admits exactly these three levels.
      withSQLConf(SQLConf.ARCHIVE_READER_MAX_NESTING_DEPTH.key -> "3") {
        checkAnswer(read(archive.getCanonicalPath), data)
      }
      // 2 stops before the innermost archive is opened.
      checkError(
        exception = interceptDepthLimit(readAtMaxDepth(2)),
        condition = "MAX_ARCHIVE_DEPTH_EXCEEDED",
        parameters = Map(
          "entry" -> s"level2.$ext!/level3.$ext", "path" -> path, "maxDepth" -> "2",
          "config" -> s"\"${SQLConf.ARCHIVE_READER_MAX_NESTING_DEPTH.key}\""))
      // 1 admits only the top archive, so even the first nested archive is too deep.
      checkError(
        exception = interceptDepthLimit(readAtMaxDepth(1)),
        condition = "MAX_ARCHIVE_DEPTH_EXCEEDED",
        parameters = Map(
          "entry" -> s"level2.$ext", "path" -> path, "maxDepth" -> "1",
          "config" -> s"\"${SQLConf.ARCHIVE_READER_MAX_NESTING_DEPTH.key}\""))
    }
  }

  test("closing a partially-read nested archive releases its spilled temp dir") {
    // A nested zip or 7z spills to a temp dir owned by the nested iterator, so closing the outer
    // iterator early has to close that one too. A driver-side reader (Avro header inference) takes
    // one entry and closes, with no task completion to fall back on.
    val ext = archiveExtensions.head
    withArchiveFile() { archive =>
      writeNestedArchive(archive, Seq(
        entryName(0) -> encodeFile(sampleDf((1, "Alice"))),
        entryName(1) -> encodeFile(sampleDf((2, "Bob")))))
      val before = nestedSpillDirs()
      val entries = SupportsArchiveFormat.readArchiveEntries(
        new Path(archive.toURI), spark.sessionState.newHadoopConf(),
        archivePathFilter = None) { (entry, _) =>
        Iterator.single(entry.getName)
      }
      assert(entries.hasNext)
      entries.next()
      entries.asInstanceOf[java.io.Closeable].close()
      assert((nestedSpillDirs() -- before).isEmpty,
        s"closing early leaked the nested archive's spill dir (ext=$ext)")
    }
  }

  test("the depth limit still fails the read under ignoreCorruptFiles") {
    // The depth limit is a resource-safety bound, not a corrupt file, so ignoreCorruptFiles must
    // not turn it into a skip that returns partial data.
    val ext = archiveExtensions.head
    val level3 = archiveBytes(Seq(entryName(0) -> encodeFile(sampleDf((1, "Alice")))), ext)
    val level2 = archiveBytes(Seq(s"level3.$ext" -> level3), ext)
    withArchiveFile() { archive =>
      writeArchive(archive, Seq(s"level2.$ext" -> level2))
      withSQLConf(
          SQLConf.IGNORE_CORRUPT_FILES.key -> "true",
          SQLConf.ARCHIVE_READER_MAX_NESTING_DEPTH.key -> "1") {
        checkError(
          exception = interceptDepthLimit(read(archive.getCanonicalPath).collect()),
          condition = "MAX_ARCHIVE_DEPTH_EXCEEDED",
          parameters = Map(
            "entry" -> s"level2.$ext",
            "path" -> new Path(archive.toURI).toString,
            "maxDepth" -> "1",
            "config" -> s"\"${SQLConf.ARCHIVE_READER_MAX_NESTING_DEPTH.key}\""))
      }
    }
  }

  if (supportsSchemaInference) {
    // Covers the format's default inference mode and, when `multiLineInferenceOptions` is set, the
    // other one, which reads archives through its own corrupt-file handling.
    val inferenceModes = Seq("" -> Map.empty[String, String]) ++
      multiLineInferenceOptions.map(opts => s" (${opts.mkString(", ")})" -> opts)
    inferenceModes.foreach { case (modeSuffix, modeOptions) =>
      test(s"the depth limit still fails schema inference under ignoreCorruptFiles$modeSuffix") {
        val ext = archiveExtensions.head
        val level2 = archiveBytes(Seq(entryName(0) -> encodeFile(sampleDf((1, "Alice")))), ext)
        withArchiveFile() { archive =>
          writeArchive(archive, Seq(s"level2.$ext" -> level2))
          withSQLConf(
              SQLConf.IGNORE_CORRUPT_FILES.key -> "true",
              SQLConf.ARCHIVE_READER_MAX_NESTING_DEPTH.key -> "1") {
            checkError(
              exception = interceptDepthLimit(
                inferredSchema(Seq(archive.getCanonicalPath), modeOptions)),
              condition = "MAX_ARCHIVE_DEPTH_EXCEEDED",
              parameters = Map(
                "entry" -> s"level2.$ext",
                "path" -> new Path(archive.toURI).toString,
                "maxDepth" -> "1",
                "config" -> s"\"${SQLConf.ARCHIVE_READER_MAX_NESTING_DEPTH.key}\""))
          }
        }
      }
    }
  }

  Seq(true, false).foreach { ignoreCorrupt =>
    test(s"ignoreCorruptFiles=$ignoreCorrupt controls skipping a corrupt nested archive") {
      // The nested entry is a corrupt archive of corruptArchiveExtension, so recursing into it
      // fails; the whole top archive is skipped or errors, matching the top-level contract.
      withArchiveFile() { archive =>
        writeArchive(archive, Seq(s"nested.$corruptArchiveExtension" -> corruptArchiveBytes()))
        val before = nestedSpillDirs()
        withSQLConf(SQLConf.IGNORE_CORRUPT_FILES.key -> ignoreCorrupt.toString) {
          if (ignoreCorrupt) {
            checkAnswer(read(archive.getCanonicalPath), Seq.empty[Row])
          } else {
            intercept[SparkException](read(archive.getCanonicalPath).collect())
          }
        }
        // A nested zip or 7z that fails to open must not leave its spilled copy behind.
        assert((nestedSpillDirs() -- before).isEmpty,
          "a corrupt nested archive left its spill dir behind")
      }
    }
  }

  Seq(true, false).foreach { ignoreCorrupt =>
    test(s"ignoreCorruptFiles=$ignoreCorrupt: a nested tar under one tar header is corrupt") {
      // Fewer than 512 bytes, such as an error body saved under a tar name, would otherwise read
      // as an empty nested tar and drop the entry without an error.
      val alive = sampleDf((1, "Alice"), (2, "Bob"))
      val beforeCorrupt = sampleDf((3, "Carol"))
      withTempDir { dir =>
        writeArchive(new File(dir, s"good.${archiveExtensions.head}"),
          Seq(entryName(0) -> encodeFile(alive)))
        writeArchive(new File(dir, s"bad.${archiveExtensions.head}"), Seq(
          entryName(0) -> encodeFile(beforeCorrupt),
          "status.tar" -> "{\"error\": \"not found\"}".getBytes(StandardCharsets.UTF_8),
          entryName(1) -> encodeFile(sampleDf((4, "Dan")))))
        withSQLConf(SQLConf.IGNORE_CORRUPT_FILES.key -> ignoreCorrupt.toString) {
          if (ignoreCorrupt) {
            checkAnswer(read(dir.getCanonicalPath), alive.union(beforeCorrupt))
          } else {
            // Schema inference or the scan fails, whichever reads the entry first.
            val e = intercept[Exception](read(dir.getCanonicalPath).collect())
            assert(Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).exists {
              case t: SparkThrowable => t.getCondition == "CANNOT_READ_NESTED_TAR_ARCHIVE"
              case _ => false
            }, s"got $e")
          }
        }
      }
    }
  }

  // ----- shared schema-inference tests (run when `supportsSchemaInference`) --

  if (supportsSchemaInference) {
    test("archivePathFilter applies to schema inference, not just the scan") {
      // The excluded entry carries a column the kept entry lacks. Inference must skip it, otherwise
      // the inferred schema is a superset of what the scan returns and `extra` reads back all-null.
      withArchiveFile() { archive =>
        writeArchive(archive, Seq(
          s"keep/data.$fileExtension" -> encodeFile(sampleDf((1, "keep"))),
          s"skip/data.$fileExtension" ->
            encodeFile(Seq((2, "skip", "x")).toDF("id", "name", "extra"))))
        val schema = inferredSchema(
          Seq(archive.getCanonicalPath), Map("archivePathFilter" -> "keep/*"))
        assert(!schema.fieldNames.contains("extra"),
          s"inference read a filtered-out entry; got $schema")
      }
    }

    test("archive infers the same schema as a directory of the same files") {
      val entries = Seq(sampleDf((1, "Alice"), (2, "Bob")), sampleDf((3, "Carol")))
        .zipWithIndex.map { case (p, i) => entryName(i) -> encodeFile(p) }
      withArchiveFile() { archive =>
        writeArchive(archive, entries)
        val archiveSchema = inferredSchema(Seq(archive.getCanonicalPath))
        withTempDir { dir =>
          entries.foreach { case (n, b) => Files.write(new File(dir, n).toPath, b) }
          assert(archiveSchema == inferredSchema(Seq(dir.getCanonicalPath)),
            s"inference parity broken; archive=$archiveSchema")
        }
      }
    }

    test("all archive formats infer the same schema") {
      val entries = Seq(sampleDf((1, "Alice"), (2, "Bob")), sampleDf((3, "Carol")))
        .zipWithIndex.map { case (p, i) => entryName(i) -> encodeFile(p) }
      val schemas = archiveExtensions.map { ext =>
        withArchiveFile(ext) { archive =>
          writeArchive(archive, entries)
          inferredSchema(Seq(archive.getCanonicalPath))
        }
      }
      assert(schemas.distinct.size == 1,
        s"archive formats inferred different schemas: ${archiveExtensions.zip(schemas)}")
    }

    test("inference skips a corrupt archive among good ones (ignoreCorruptFiles)") {
      // A format that samples one file (Parquet, ORC) scans every input only under mergeSchema.
      // Without it, Parquet skips the sampled corrupt archive and nothing survives (the same as a
      // corrupt loose file).
      val extra =
        if (inferenceSamplesOneFile) Map("mergeSchema" -> "true") else Map.empty[String, String]
      withTempDir { dir =>
        val good = sampleDf((1, "Alice"), (2, "Bob"))
        writeArchive(new File(dir, s"good.${archiveExtensions.head}"),
          Seq(entryName(0) -> encodeFile(good)))
        writeCorruptArchive(new File(dir, s"bad.$corruptArchiveExtension"))
        withSQLConf(SQLConf.IGNORE_CORRUPT_FILES.key -> "true") {
          val schema = inferredSchema(Seq(dir.getCanonicalPath), extra)
          withTempDir { onlyGood =>
            Files.write(new File(onlyGood, entryName(0)).toPath, encodeFile(good))
            assert(schema == inferredSchema(Seq(onlyGood.getCanonicalPath), extra),
              s"corrupt archive not skipped during inference; got $schema")
          }
        }
      }
    }

    test("inference merges archive entries with loose files in the same directory") {
      val inArchive = sampleDf((1, "Alice"), (2, "Bob"))
      val loose = sampleDf((3, "Carol"))
      withTempDir { dir =>
        writeArchive(new File(dir, s"data.${archiveExtensions.head}"),
          Seq(entryName(0) -> encodeFile(inArchive)))
        Files.write(new File(dir, s"loose.$fileExtension").toPath, encodeFile(loose))
        val schema = inferredSchema(Seq(dir.getCanonicalPath))
        withTempDir { looseDir =>
          Files.write(new File(looseDir, entryName(0)).toPath, encodeFile(inArchive))
          Files.write(new File(looseDir, s"loose.$fileExtension").toPath, encodeFile(loose))
          assert(schema == inferredSchema(Seq(looseDir.getCanonicalPath)),
            s"mixed archive+loose inference diverged from a directory read; got $schema")
        }
      }
    }

    // Excludes formats that sample one file (Parquet, ORC): they can't widen types across entries.
    if (!inferenceSamplesOneFile) {
      test("archive inference widens a column's type across entries like a directory") {
        withArchiveFile() { archive =>
          writeArchive(archive, Seq(
            entryName(0) -> encodeFile(Seq(1, 2).toDF("c")),
            entryName(1) -> encodeFile(Seq("x").toDF("c"))))
          val schema = inferredSchema(Seq(archive.getCanonicalPath))
          assert(schema.length == 1 && schema.head.dataType == StringType,
            s"expected the column widened to string across entries, got $schema")
        }
      }
    }
  }

  // ----- shared schema-merge tests (run when `supportsSchemaMerge`) ----------

  if (supportsSchemaMerge) {
    test("archive entries with differing fields read like a directory") {
      val withName = sampleDf((1, "Alice"), (2, "Bob"))
      val idOnly = Seq(3).toDF("id")
      assertArchiveMatchesDir(
        Seq(entryName(0) -> encodeFile(withName), entryName(1) -> encodeFile(idOnly)))
    }

    test("inference unions differing fields across archive entries and loose files") {
      val inArchive = sampleDf((1, "Alice"), (2, "Bob"))
      val loose = Seq((3, 30)).toDF("id", "extra")
      withTempDir { dir =>
        writeArchive(new File(dir, s"data.${archiveExtensions.head}"),
          Seq(entryName(0) -> encodeFile(inArchive)))
        Files.write(new File(dir, s"loose.$fileExtension").toPath, encodeFile(loose))
        val schema = inferredSchema(Seq(dir.getCanonicalPath))
        assert(schema.fieldNames.toSet == Set("id", "name", "extra"),
          s"expected the union of the entry and loose fields, got $schema")
        withTempDir { looseDir =>
          Files.write(new File(looseDir, entryName(0)).toPath, encodeFile(inArchive))
          Files.write(new File(looseDir, s"loose.$fileExtension").toPath, encodeFile(loose))
          assert(schema == inferredSchema(Seq(looseDir.getCanonicalPath)),
            s"differing-field inference diverged from a directory read; got $schema")
        }
      }
    }
  }

  // ----- shared localize-path tests (run when `localizesEntries`) ------------

  if (localizesEntries) {
    // With the default empty prefix the temp-dir tests below match the wrong directories.
    require(archiveTempDirPrefix.nonEmpty,
      "a suite that sets localizesEntries must also set archiveTempDirPrefix")

    // The merge-gated block above owns this test when a format unions by name; localize-path
    // formats (Parquet, ORC) set `supportsSchemaMerge` off, so provide it here instead.
    if (!supportsSchemaMerge) {
      test("archive entries with differing fields read like a directory") {
        val withName = sampleDf((1, "Alice"), (2, "Bob"))
        val idOnly = Seq(3).toDF("id")
        assertArchiveMatchesDir(
          Seq(entryName(0) -> encodeFile(withName), entryName(1) -> encodeFile(idOnly)))
      }
    }

    Seq(true, false).foreach { ignoreCorrupt =>
      test(s"ignoreCorruptFiles=$ignoreCorrupt: inference skips a corrupt entry's whole archive") {
        // A corrupt entry condemns its whole archive during inference (no partial ingestion), so
        // the `extra` column carried by the bad archive's valid sibling entry must not surface. A
        // good archive is unaffected. Formats sampling one file need mergeSchema to fold every
        // entry's footer.
        val extra =
          if (inferenceSamplesOneFile) Map("mergeSchema" -> "true") else Map.empty[String, String]
        val sibling = Seq((3, "Carol", "x")).toDF("id", "name", "extra")
        withTempDir { dir =>
          writeArchive(new File(dir, s"good.${archiveExtensions.head}"),
            Seq(entryName(0) -> encodeFile(sampleDf((1, "Alice"), (2, "Bob")))))
          writeArchive(new File(dir, s"bad.${archiveExtensions.head}"), Seq(
            entryName(0) -> encodeFile(sibling),
            entryName(1) -> corruptEntryBytes))
          withSQLConf(SQLConf.IGNORE_CORRUPT_FILES.key -> ignoreCorrupt.toString) {
            if (ignoreCorrupt) {
              assert(inferredSchema(Seq(dir.getCanonicalPath), extra).fieldNames.toSet ==
                Set("id", "name"),
                "the whole corrupt archive, including its valid sibling entry, should be skipped")
            } else {
              intercept[Exception](inferredSchema(Seq(dir.getCanonicalPath), extra))
            }
          }
        }
      }

      test(s"ignoreCorruptFiles=$ignoreCorrupt: read skips the rest of an archive at a bad entry") {
        // The read ingests entries before the corrupt one, then skips the rest of that archive (not
        // whole-archive atomic like inference). A separate good archive is read in full.
        val alive = sampleDf((1, "Alice"), (2, "Bob"))
        val beforeCorrupt = sampleDf((3, "Carol"))
        withTempDir { dir =>
          writeArchive(new File(dir, s"good.${archiveExtensions.head}"),
            Seq(entryName(0) -> encodeFile(alive)))
          writeArchive(new File(dir, s"bad.${archiveExtensions.head}"), Seq(
            entryName(0) -> encodeFile(beforeCorrupt),
            entryName(1) -> corruptEntryBytes))
          withSQLConf(SQLConf.IGNORE_CORRUPT_FILES.key -> ignoreCorrupt.toString) {
            if (ignoreCorrupt) {
              checkAnswer(read(dir.getCanonicalPath), alive.union(beforeCorrupt))
            } else {
              intercept[SparkException](read(dir.getCanonicalPath).collect())
            }
          }
        }
      }
    }

    // Temp dirs (of `prefix`) surviving under the executor-local dir; the read/inference variants
    // must be removed on task completion, so `after -- before` catches a leak.
    def archiveTempDirs(prefix: String): Set[String] = {
      val localDir = new File(Utils.getLocalDir(spark.sparkContext.getConf))
      Option(localDir.listFiles()).getOrElse(Array.empty)
        .filter(_.getName.startsWith(prefix)).map(_.getName).toSet
    }

    val vectorizedCases = vectorizedReaderConfKey.map(Seq(_)).getOrElse(Seq.empty)
      .flatMap(key => Seq(true, false).map(key -> _))
    (if (vectorizedCases.nonEmpty) vectorizedCases else Seq("" -> false)).foreach {
      case (confKey, vectorized) =>
        val label = if (confKey.isEmpty) "" else s" with vectorized reader = $vectorized"
        test(s"archive reads return the same rows$label") {
          val conf = if (confKey.isEmpty) Map.empty[String, String]
            else Map(confKey -> vectorized.toString)
          withSQLConf(conf.toSeq: _*) {
            assertArchiveMatchesDir(
              Seq(entryName(0) -> encodeFile(sampleDf((1, "Alice"), (2, "Bob")))))
          }
        }
    }

    test("an abandoned read (LIMIT) over an archive returns partial rows and cleans up") {
      withArchiveFile() { archive =>
        val parts = (0 until 4).map(i => entryName(i) -> encodeFile(sampleDf((i, s"v$i"))))
        writeArchive(archive, parts)
        val before = archiveTempDirs(archiveTempDirPrefix)
        assert(read(archive.getCanonicalPath).limit(2).collect().length == 2)
        assert((archiveTempDirs(archiveTempDirPrefix) -- before).isEmpty,
          "the read's temp dir was not cleaned up")
      }
    }

    test("extensionless entries are read and inferred like a directory of part-files") {
      val data = sampleDf((1, "Alice"), (2, "Bob"))
      withArchiveFile() { archive =>
        writeArchive(archive, Seq("part-00000" -> encodeFile(data)))
        checkAnswer(read(archive.getCanonicalPath), data)
        assert(inferredSchema(Seq(archive.getCanonicalPath)).fieldNames.toSet == Set("id", "name"),
          "an extensionless entry should be inferred like a directory of part-files")
      }
    }

    test("a corrupt archive cleans up its read temp dir rather than leaking it") {
      // A corrupt archive throws before the read returns an iterator, but must not leak its dir.
      withArchiveFile(corruptArchiveExtension) { archive =>
        writeCorruptArchive(archive)
        val before = archiveTempDirs(archiveTempDirPrefix)
        intercept[SparkException](read(archive.getCanonicalPath).collect())
        assert((archiveTempDirs(archiveTempDirPrefix) -- before).isEmpty,
          "a corrupt archive leaked its read temp dir")
      }
    }

    test("a corrupt archive cleans up its inference temp dir rather than leaking it") {
      // Inference localizes entries too, on a thread without a TaskContext; a corrupt archive
      // throws during that eager localize and must not leak the inference temp dir.
      withArchiveFile(corruptArchiveExtension) { archive =>
        writeCorruptArchive(archive)
        val before = archiveTempDirs(s"$archiveTempDirPrefix-infer")
        intercept[SparkException](inferredSchema(Seq(archive.getCanonicalPath)))
        assert((archiveTempDirs(s"$archiveTempDirPrefix-infer") -- before).isEmpty,
          "a corrupt archive leaked its inference temp dir")
      }
    }

    test("archive inference unions differing fields across entries with mergeSchema=true") {
      // Compare field name/type pairs as a set: field order follows the parallel merge order and is
      // not a guaranteed contract.
      val withName = sampleDf((1, "Alice"), (2, "Bob"))
      val idExtra = Seq((3, 30)).toDF("id", "extra")
      val entries = Seq(entryName(0) -> encodeFile(withName), entryName(1) -> encodeFile(idExtra))
      val merge = Map("mergeSchema" -> "true")
      def fieldTypes(s: StructType): Set[(String, DataType)] =
        s.fields.map(f => f.name -> f.dataType).toSet
      withArchiveFile() { archive =>
        writeArchive(archive, entries)
        val archiveSchema = inferredSchema(Seq(archive.getCanonicalPath), merge)
        withTempDir { dir =>
          entries.foreach { case (n, b) => Files.write(new File(dir, n).toPath, b) }
          assert(archiveSchema.fieldNames.toSet == Set("id", "name", "extra"),
            s"expected the union of entry fields, got $archiveSchema")
          assert(fieldTypes(archiveSchema) ==
            fieldTypes(inferredSchema(Seq(dir.getCanonicalPath), merge)),
            s"archive mergeSchema inference diverged from a directory read; got $archiveSchema")
        }
      }
    }
  }

  // ----- shared parent-archive _metadata test --------------------------------

  test("_metadata exposes the parent archive file's values, identical for every row") {
    archiveExtensions.foreach { ext =>
      withArchiveFile(ext) { archive =>
        val parts = Seq(sampleDf((1, "Alice"), (2, "Bob")), sampleDf((3, "Carol"), (4, "Dan")))
        writeArchive(
          archive, parts.zipWithIndex.map { case (p, i) => entryName(i) -> encodeFile(p) })

        val rows = read(archive.getCanonicalPath)
          .select("_metadata.file_path", "_metadata.file_name", "_metadata.file_size",
            "_metadata.file_block_start", "_metadata.file_block_length",
            "_metadata.file_modification_time")
          .collect()
        assert(rows.length == parts.map(_.count()).sum,
          s"expected one row per input record, got ${rows.length}")

        val fileSize = archive.length()
        rows.foreach { r =>
          assert(r.getString(0).endsWith(archive.getName) && !r.getString(0).contains(entryName(0)),
            s"file_path should be the archive file, got ${r.getString(0)}")
          assert(r.getString(1) == archive.getName, s"file_name mismatch: ${r.getString(1)}")
          assert(r.getLong(2) == fileSize, s"file_size mismatch: ${r.getLong(2)} != $fileSize")
          assert(r.getLong(3) == 0L, s"file_block_start should be 0, got ${r.getLong(3)}")
          assert(r.getLong(4) == fileSize,
            s"file_block_length should be the archive size, got ${r.getLong(4)}")
          assert(r.getAs[java.sql.Timestamp](5).getTime == archive.lastModified(),
            "file_modification_time should be the archive's mtime")
        }
        assert(rows.map(_.toSeq).distinct.length == 1,
          "every row must carry the same parent-archive metadata")
      }
    }
  }

  // ----- shared DSv2 test (run when `hasDataSourceV2`) -----------------------

  if (hasDataSourceV2) {
    test("SPARK-62907: the DSv2 file source rejects an archive whether the schema is " +
        "inferred or given") {
      // A given schema skips the inference, so the read must fail either way, or the DSv2 scan
      // reads the raw archive bytes as a data file.
      withTempDir { dir =>
        val archive = new File(dir, s"data.${archiveExtensions.head}")
        writeArchive(archive, Seq(entryName(0) -> encodeFile(sampleDf((1, "Alice"), (2, "Bob")))))
        Files.write(
          new File(dir, s"loose.$fileExtension").toPath, encodeFile(sampleDf((3, "Carol"))))
        // The archive alone, and among the loose files of a directory.
        Seq(archive, dir).foreach { path =>
          checkArchiveRejectedByDataSourceV2(
            spark.read.options(readOptions ++ inferenceOptions), path, archive)
          checkArchiveRejectedByDataSourceV2(
            spark.read.options(readOptions).schema(readSchema), path, archive)
        }
      }
    }

    test("SPARK-62907: the DSv2 file source ignores an archive in a pruned partition") {
      withTempDir { dir =>
        val looseDir = new File(dir, "p=1")
        looseDir.mkdir()
        Files.write(
          new File(looseDir, entryName(0)).toPath, encodeFile(sampleDf((1, "Alice"), (2, "Bob"))))
        val archive = new File(dir, s"p=2/data.${archiveExtensions.head}")
        archive.getParentFile.mkdir()
        writeArchive(archive, Seq(entryName(1) -> encodeFile(sampleDf((3, "Carol")))))
        withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "") {
          // A partition filter prunes `p=2` while planning, and a scalar subquery when it runs.
          Seq("p = 1", "p = (SELECT CAST(min(id) AS INT) FROM range(1, 3))").foreach { condition =>
            checkAnswer(
              read(dir.getCanonicalPath).where(condition),
              Seq(Row(1, "Alice", 1), Row(2, "Bob", 1)))
          }
        }
        checkArchiveRejectedByDataSourceV2(
          spark.read.options(readOptions).schema(readSchema), dir, archive)
      }
    }
  }

  // ----- shared complex-type test (run when `supportsComplexTypes`) ----------

  if (supportsComplexTypes) {
    test("archive round-trips nested struct types like a directory") {
      assertArchiveMatchesDir(
        Seq(entryName(0) -> encodeFile(complexSampleDf)),
        schema = complexReadSchema)
    }
  }

  // ----- shared `decompression` tests (run when `supportsDecompressionCodec`) -----

  if (supportsDecompressionCodec) {
    Seq(true, false).foreach { ignoreCorrupt =>
      test("decompression is rejected for an archive " +
          s"(ignoreCorruptFiles=$ignoreCorrupt)") {
        archiveExtensions.foreach { ext =>
          withArchiveFile(ext) { archive =>
            writeArchive(archive, Seq(entryName(0) -> encodeFile(sampleDf((1, "Alice")))))
            // Raised while planning the scan, so `ignoreCorruptFiles` cannot skip the archive.
            withSQLConf(SQLConf.IGNORE_CORRUPT_FILES.key -> ignoreCorrupt.toString) {
              checkError(
                exception = intercept[SparkUnsupportedOperationException] {
                  read(archive.getCanonicalPath, Map("decompression" -> "gzip")).collect()
                },
                condition = "UNSUPPORTED_FEATURE.DECOMPRESSION_CODEC_FOR_ARCHIVE",
                sqlState = Some("0A000"),
                parameters = Map(
                  "option" -> "\"decompression\"",
                  "path" -> s".*${Pattern.quote(archive.getName)}"),
                matchPVals = true)
            }
          }
        }
      }
    }

    test("decompression is rejected for an archive among loose files") {
      withTempDir { dir =>
        writeArchive(
          new File(dir, s"data.${archiveExtensions.head}"),
          Seq(entryName(0) -> encodeFile(sampleDf((1, "Alice")))))
        Files.write(new File(dir, entryName(1)).toPath, encodeFile(sampleDf((2, "Bob"))))
        checkError(
          exception = intercept[SparkUnsupportedOperationException] {
            read(dir.getCanonicalPath, Map("decompression" -> "none")).collect()
          },
          condition = "UNSUPPORTED_FEATURE.DECOMPRESSION_CODEC_FOR_ARCHIVE",
          sqlState = Some("0A000"),
          parameters = Map(
            "option" -> "\"decompression\"",
            "path" -> s".*${Pattern.quote(s"data.${archiveExtensions.head}")}"),
          matchPVals = true)
      }
    }

    if (supportsSchemaInference) {
      // Covers the format's default inference mode and, when `multiLineInferenceOptions` is set,
      // the other one. Each must reject the option on the driver.
      val inferenceModes = Seq("" -> Map.empty[String, String]) ++
        multiLineInferenceOptions.map(opts => s", ${opts.mkString(", ")}" -> opts)
      inferenceModes.foreach { case (modeSuffix, modeOptions) =>
        Seq(true, false).foreach { ignoreCorrupt =>
          test("decompression is rejected for an archive during schema inference " +
              s"(ignoreCorruptFiles=$ignoreCorrupt$modeSuffix)") {
            withArchiveFile() { archive =>
              writeArchive(archive, Seq(entryName(0) -> encodeFile(sampleDf((1, "Alice")))))
              // Raised on the driver before any inference task opens the archive, so it is neither
              // wrapped in a task failure nor skipped by `ignoreCorruptFiles`.
              withSQLConf(SQLConf.IGNORE_CORRUPT_FILES.key -> ignoreCorrupt.toString) {
                checkError(
                  exception = intercept[SparkUnsupportedOperationException] {
                    inferredSchema(
                      Seq(archive.getCanonicalPath), modeOptions + ("decompression" -> "gzip"))
                  },
                  condition = "UNSUPPORTED_FEATURE.DECOMPRESSION_CODEC_FOR_ARCHIVE",
                  sqlState = Some("0A000"),
                  parameters = Map(
                    "option" -> "\"decompression\"",
                    "path" -> s".*${Pattern.quote(archive.getName)}"),
                  matchPVals = true)
              }
            }
          }
        }
      }
    }
  }
}
