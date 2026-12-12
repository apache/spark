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

import org.apache.spark.SparkException
import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{NullType, StringType}

/**
 * Binds [[ArchiveReadSuiteBase]]'s file-format hooks to JSON. JSON opts into the shared
 * schema-inference and complex-type tests (see `supportsSchemaInference`/`supportsComplexTypes`),
 * and adds the JSON-specific tests with no format-agnostic analogue: NullType canonicalization,
 * field-union/null-in-loose merging, and multi-line documents. Reusable across archive formats: a
 * `JSON<Container>ArchiveReadSuite` mixes this in alongside the archive-format trait.
 */
trait JSONArchiveReadBase extends ArchiveReadSuiteBase {

  override protected def format: String = "json"

  override protected def fileExtension: String = "json"

  // JSON records are self-describing, so no per-file read options are required.
  override protected def readOptions: Map[String, String] = Map.empty

  override protected def readSchema: String = "id INT, name STRING"

  override protected def supportsDecompressionCodec: Boolean = true
  override protected def multiLineInferenceOptions: Option[Map[String, String]] =
    Some(Map("multiLine" -> "true"))

  /** Raw JSON bytes, for tests that need precise control over the record layout. */
  protected def jsonBytes(s: String): Array[Byte] = s.getBytes(StandardCharsets.UTF_8)

  test("JSON: a column null across all archive entries infers as string") {
    // Field `v` is null in every record across both entries, so each per-record type is NullType.
    // The single inference pass canonicalizes the surviving NullType to StringType at the end (a
    // valid schema, no NullType), matching a directory read of the same files.
    val entries = Seq(
      entryName(0) -> jsonBytes("{\"k\":1,\"v\":null}\n{\"k\":2,\"v\":null}\n"),
      entryName(1) -> jsonBytes("{\"k\":3,\"v\":null}\n"))
    withArchiveFile() { archive =>
      writeArchive(archive, entries)
      val archiveSchema = inferredSchema(Seq(archive.getCanonicalPath))
      assert(archiveSchema.forall(_.dataType != NullType),
        s"expected no NullType columns after canonicalization, got $archiveSchema")
      assert(archiveSchema.find(_.name == "v").exists(_.dataType == StringType),
        s"expected the all-null column to canonicalize to string, got $archiveSchema")
      withTempDir { dir =>
        entries.foreach { case (n, b) => Files.write(new File(dir, n).toPath, b) }
        val dirSchema = inferredSchema(Seq(dir.getCanonicalPath))
        assert(archiveSchema == dirSchema,
          s"all-null column inference diverged from a directory; " +
            s"archive=$archiveSchema dir=$dirSchema")
      }
    }
  }

  test("JSON: multiline inference merges archive entries with loose files") {
    // multiLine + mixed inputs: inference reads every archive entry and loose file as one whole
    // document and infers a single schema, matching a directory read of the same files.
    val opts = Map("multiLine" -> "true")
    withTempDir { dir =>
      writeArchive(new File(dir, s"data.${archiveExtensions.head}"),
        Seq(entryName(0) -> jsonBytes("{\n  \"id\": 1,\n  \"name\": \"Alice\"\n}")))
      Files.write(new File(dir, s"loose.$fileExtension").toPath,
        jsonBytes("{\n  \"id\": 2,\n  \"age\": 30\n}"))
      val schema = inferredSchema(Seq(dir.getCanonicalPath), opts)
      withTempDir { looseDir =>
        Files.write(new File(looseDir, entryName(0)).toPath,
          jsonBytes("{\n  \"id\": 1,\n  \"name\": \"Alice\"\n}"))
        Files.write(new File(looseDir, s"loose.$fileExtension").toPath,
          jsonBytes("{\n  \"id\": 2,\n  \"age\": 30\n}"))
        val dirSchema = inferredSchema(Seq(looseDir.getCanonicalPath), opts)
        assert(schema == dirSchema,
          s"multiline mixed inference diverged from a directory read; got $schema want $dirSchema")
      }
    }
  }

  test("JSON: a field typed in the archive but null in a loose file is not collapsed to string") {
    // One inference pass over all inputs keeps the loose file's null `v` as NullType until the end,
    // so it widens with the archive's int. Inferring the loose file alone and merging two finished
    // schemas would have canonicalized `v` to string first and yielded string here -- diverging
    // from a directory read of the same files.
    val archived = jsonBytes("{\"k\":1,\"v\":10}\n{\"k\":2,\"v\":20}\n")
    val loose = jsonBytes("{\"k\":3,\"v\":null}\n")
    withTempDir { dir =>
      writeArchive(new File(dir, s"data.${archiveExtensions.head}"), Seq(entryName(0) -> archived))
      Files.write(new File(dir, s"loose.$fileExtension").toPath, loose)
      val schema = inferredSchema(Seq(dir.getCanonicalPath))
      withTempDir { looseDir =>
        Files.write(new File(looseDir, entryName(0)).toPath, archived)
        Files.write(new File(looseDir, s"loose.$fileExtension").toPath, loose)
        assert(schema == inferredSchema(Seq(looseDir.getCanonicalPath)),
          s"null-in-loose field diverged from a directory read; got $schema")
      }
      assert(schema.find(_.name == "v").exists(_.dataType != StringType),
        s"field null in the loose file should widen with the archive int, not collapse: $schema")
    }
  }

  test("JSON: archive inference honors the encoding option like a directory") {
    // A non-UTF-8 (UTF-16) archive: inference must decode each entry with `encoding`, exactly as
    // the scan and a directory read do. Reading the bytes as UTF-8 would mis-parse them, diverging
    // from a directory read of the same files. multiLine makes the whole document one record, so
    // line-separator handling does not enter the test.
    val opts = Map("encoding" -> "UTF-16", "multiLine" -> "true")
    val bytes = "{\n  \"id\": 1,\n  \"name\": \"Alice\"\n}".getBytes(StandardCharsets.UTF_16)
    withTempDir { dir =>
      writeArchive(new File(dir, s"data.${archiveExtensions.head}"), Seq(entryName(0) -> bytes))
      val schema = inferredSchema(Seq(dir.getCanonicalPath), opts)
      withTempDir { looseDir =>
        Files.write(new File(looseDir, entryName(0)).toPath, bytes)
        val dirSchema = inferredSchema(Seq(looseDir.getCanonicalPath), opts)
        assert(schema == dirSchema,
          s"encoding inference diverged from a directory read; archive=$schema dir=$dirSchema")
      }
      assert(schema.fieldNames.toSet == Set("id", "name"),
        s"expected id/name decoded from UTF-16, got $schema")
    }
  }

  test("JSON: archive inference auto-detects a non-UTF-8 charset with no encoding option") {
    // With no `encoding` set, inference parses each record from its raw bytes, so Jackson
    // auto-detects the charset (here UTF-16, carrying a BOM) exactly as the scan and a directory
    // read do. Forcing the bytes through UTF-8 would mis-parse them into a corrupt-record-only
    // schema, diverging from a directory read of the same files.
    val opts = Map("multiLine" -> "true")
    val bytes = "{\n  \"id\": 1,\n  \"name\": \"Alice\"\n}".getBytes(StandardCharsets.UTF_16)
    withTempDir { dir =>
      writeArchive(new File(dir, s"data.${archiveExtensions.head}"), Seq(entryName(0) -> bytes))
      val schema = inferredSchema(Seq(dir.getCanonicalPath), opts)
      withTempDir { looseDir =>
        Files.write(new File(looseDir, entryName(0)).toPath, bytes)
        val dirSchema = inferredSchema(Seq(looseDir.getCanonicalPath), opts)
        assert(schema == dirSchema,
          s"auto-detected inference diverged from a directory read; archive=$schema dir=$dirSchema")
      }
      assert(schema.fieldNames.toSet == Set("id", "name"),
        s"expected id/name auto-detected from UTF-16, got $schema")
    }
  }

  // ----- JSON-specific read tests --------------------------------------------

  test("JSON: multi-line documents match a directory read") {
    assertArchiveMatchesDir(
      Seq(
        "a.json" -> jsonBytes("{\n  \"id\": 1,\n  \"name\": \"Alice\"\n}"),
        "b.json" -> jsonBytes("{\n  \"id\": 2,\n  \"name\": \"Bob\"\n}")),
      extraOptions = Map("multiLine" -> "true"))
  }

  test("JSON: streaming multi-line top-level arrays match a directory read") {
    withSQLConf(SQLConf.JSON_STREAM_MULTILINE_TOP_LEVEL_ARRAY.key -> "true") {
      assertArchiveMatchesDir(
        Seq(
          "a.json" -> jsonBytes("""[{"id":1,"name":"Alice"},{"id":2,"name":"Bob"}]"""),
          "b.json" -> jsonBytes("""[{"id":3,"name":"Carol"}]""")),
        extraOptions = Map("multiLine" -> "true"))
      // Jackson auto-detects UTF-16/32, so only a non-UTF charset shows `encoding` is applied.
      // scalastyle:off nonascii
      assertArchiveMatchesDir(
        Seq("a.json" -> "[{\"id\":1,\"name\":\"Jos\u00e9\"},{\"id\":2,\"name\":\"Bob\"}]"
          .getBytes(StandardCharsets.ISO_8859_1)),
        extraOptions = Map("multiLine" -> "true", "encoding" -> "ISO-8859-1"))
      // scalastyle:on nonascii
    }
  }

  gridTest("JSON: streaming archive arrays resume after a partial element")(
      Seq("PERMISSIVE", "DROPMALFORMED", "FAILFAST")) { mode =>
    withSQLConf(SQLConf.JSON_STREAM_MULTILINE_TOP_LEVEL_ARRAY.key -> "true") {
      val document = """[{"id":"bad","name":"Alice"},{"id":2,"name":"Bob"}]"""
      withArchiveFile() { archive =>
        writeArchive(archive, Seq(entryName(0) -> jsonBytes(document)))
        val df = read(
          archive.getCanonicalPath,
          Map("multiLine" -> "true", "mode" -> mode),
          s"$readSchema, _corrupt_record STRING")

        mode match {
          case "PERMISSIVE" =>
            checkAnswer(
              df, Seq(Row(null, "Alice", """{"id":"bad","name":"Alice"}"""), Row(2, "Bob", null)))
          case "DROPMALFORMED" =>
            checkAnswer(df, Row(2, "Bob", null))
          case "FAILFAST" =>
            val error = intercept[SparkException](df.collect())
            assert(error.getCause.asInstanceOf[SparkException].getCondition ===
              "MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION")
        }
      }
    }
  }

  gridTest("JSON: streaming archive arrays handle terminal malformed input")(
      Seq("PERMISSIVE", "DROPMALFORMED", "FAILFAST")) { mode =>
    withSQLConf(SQLConf.JSON_STREAM_MULTILINE_TOP_LEVEL_ARRAY.key -> "true") {
      val document = """[{"id":1,"name":"Alice"} {"id":2,"name":"Bob"}]"""
      withArchiveFile() { archive =>
        writeArchive(archive, Seq(entryName(0) -> jsonBytes(document)))
        val df = read(
          archive.getCanonicalPath,
          Map("multiLine" -> "true", "mode" -> mode),
          s"$readSchema, _corrupt_record STRING")

        mode match {
          case "PERMISSIVE" =>
            checkAnswer(df, Seq(Row(1, "Alice", null), Row(null, null, document)))
          case "DROPMALFORMED" =>
            checkAnswer(df, Row(1, "Alice", null))
          case "FAILFAST" =>
            val error = intercept[SparkException](df.collect())
            assert(error.getCause.asInstanceOf[SparkException].getCondition ===
              "MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION")
        }
      }
    }
  }

  test("JSON: a malformed record in an archive entry matches a directory read (both modes)") {
    // Permissive mode (the default): a malformed record parses to nulls with its raw text echoed
    // into `_corrupt_record`. The archive path wires its own FailureSafeParser in `readStream` --
    // and in multiLine it echoes the entry's pre-buffered bytes rather than re-reading the file --
    // so assert the corrupt-record column matches a directory read of the same files in both the
    // line-delimited and whole-document modes.
    val corruptSchema = s"$readSchema, _corrupt_record STRING"
    // Line-delimited: a good record, then a malformed one on the next line.
    assertArchiveMatchesDir(
      Seq("a.json" -> jsonBytes("{\"id\":1,\"name\":\"Alice\"}\n{ not valid json\n")),
      schema = corruptSchema)
    // multiLine: the whole entry is one malformed document.
    assertArchiveMatchesDir(
      Seq("a.json" -> jsonBytes("{ not valid json")),
      extraOptions = Map("multiLine" -> "true"),
      schema = corruptSchema)
  }

  if (supportsMidAdvanceFailure) {
    test("JSON: multiLine inference keeps entries read before a mid-advance failure " +
        "(ignoreCorruptFiles)") {
      // Entry 0 is read, then advancing to a later entry throws (not at open). A whole-archive drop
      // would lose entry 0's `extra`; aborting the traversal would lose the sibling file's `later`.
      val opts = Map("multiLine" -> "true")
      withArchiveFile() { archive =>
        writeArchiveFailingAfterFirstEntry(archive,
          entryName(0) -> jsonBytes("{\n  \"id\": 1,\n  \"name\": \"Alice\",\n  \"extra\": 9\n}"))
        Files.write(new File(archive.getParentFile, s"later.$fileExtension").toPath,
          jsonBytes("{\n  \"id\": 2,\n  \"name\": \"Bob\",\n  \"later\": 7\n}"))
        withSQLConf(SQLConf.IGNORE_CORRUPT_FILES.key -> "true") {
          val schema = inferredSchema(Seq(archive.getParentFile.getCanonicalPath), opts)
          assert(schema.fieldNames.toSet == Set("id", "name", "extra", "later"),
            "expected `extra` (pre-failure entry) and `later` (sibling file) in the inferred " +
              s"schema after the mid-advance skip, got $schema")
        }
      }
    }
  }

  test("JSON: the DSv2 path refuses to infer a schema for an archive (UNABLE_TO_INFER_SCHEMA)") {
    // Forcing json off the v1 source list routes the archive read through the DSv2 JsonTable, which
    // cannot read archives and must fail with UNABLE_TO_INFER_SCHEMA, not parse raw bytes.
    withArchiveFile() { archive =>
      writeArchive(archive, Seq(entryName(0) -> encodeFile(sampleDf((1, "Alice"), (2, "Bob")))))
      withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "") {
        val e = intercept[AnalysisException] {
          spark.read.options(readOptions).format(format).load(archive.getCanonicalPath)
        }
        assert(e.getCondition == "UNABLE_TO_INFER_SCHEMA",
          s"expected UNABLE_TO_INFER_SCHEMA on the DSv2 path, got " +
            s"${e.getCondition}: ${e.getMessage}")
      }
    }
  }
}

class JSONTarArchiveReadSuite
  extends ArchiveReadSuiteBase
  with JSONArchiveReadBase
  with TarArchiveReadBase

class JSONZipArchiveReadSuite
  extends ArchiveReadSuiteBase
  with JSONArchiveReadBase
  with ZipArchiveReadBase

class JSONSevenZArchiveReadSuite
  extends ArchiveReadSuiteBase
  with JSONArchiveReadBase
  with SevenZArchiveReadBase
