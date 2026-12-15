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
import java.nio.{ByteBuffer, ByteOrder}
import java.nio.charset.StandardCharsets
import java.nio.file.Files

import org.apache.commons.compress.archivers.tar.TarConstants

import org.apache.spark.{SparkConf, SparkException, SparkRuntimeException}
import org.apache.spark.sql.{DataFrame, QueryTest, Row}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

/**
 * Reads of binary files packed in archives via the [[SupportsArchiveFormat]] path. The `wholeFile`
 * option (default true) selects the behavior: true keeps today's whole-archive-as-one-record
 * contract; false emits one row per inner entry -- `content` is the entry's unpacked bytes, `path`
 * is `<archive>!/<entryName>`, and `length` is the entry's size (`modificationTime` stays the
 * parent archive's, since entry timestamps are optional).
 *
 * Unlike the CSV, JSON, XML, Avro, Parquet and ORC bases, this does not extend
 * [[ArchiveReadSuiteBase]]: binaryFile has a fixed four-column row shape
 * (path/modificationTime/length/content), so the structured, two-column tests there do not apply.
 */
trait BinaryFileArchiveReadBase extends QueryTest with SharedSparkSession {

  /** Archive extensions to exercise; the head is the default. Supplied by the container trait. */
  protected def archiveExtensions: Seq[String]

  /** Writes `entries` (name -> bytes) into the archive at `dest`. From the container trait. */
  protected def writeArchive(dest: File, entries: Seq[(String, Array[Byte])]): Unit

  /** Writes bytes that are not a readable archive at `dest`. From the container trait. */
  protected def writeCorruptArchive(dest: File): Unit

  /** Extension of the archive [[writeCorruptArchive]] produces (corruption is format-specific). */
  protected def corruptArchiveExtension: String

  override def sparkConf: SparkConf =
    super.sparkConf.set(SQLConf.ARCHIVE_FORMAT_READER_ENABLED.key, "true")

  private def bytes(s: String): Array[Byte] = s.getBytes(StandardCharsets.UTF_8)

  private def withArchiveFile(
      extension: String = archiveExtensions.head)(f: File => Unit): Unit =
    withTempDir(dir => f(new File(dir, s"archive.$extension")))

  private def read(path: String, options: Map[String, String]): DataFrame =
    spark.read.format("binaryFile").options(options).load(path)

  test("wholeFile=true (default) reads the whole archive as a single record") {
    archiveExtensions.foreach { ext =>
      withArchiveFile(ext) { archive =>
        writeArchive(archive, Seq("a.bin" -> bytes("aaa"), "b.bin" -> bytes("bb")))
        val df = read(archive.getCanonicalPath, Map.empty)
        assert(df.count() == 1L)
        val row = df.select("path", "length", "content").head()
        assert(row.getString(0) == archive.toPath.toUri.toString ||
          row.getString(0).endsWith(archive.getName))
        assert(row.getLong(1) == archive.length())
        // The single record is the raw archive bytes, not any one entry's bytes.
        assert(row.getAs[Array[Byte]](2).length == archive.length())
      }
    }
  }

  test("wholeFile=false emits one row per entry with the entry's unpacked content") {
    archiveExtensions.foreach { ext =>
      withArchiveFile(ext) { archive =>
        writeArchive(archive, Seq("a.bin" -> bytes("aaa"), "b.bin" -> bytes("bbbb")))
        checkAnswer(
          read(archive.getCanonicalPath, Map("wholeFile" -> "false")).select("content"),
          Seq(Row(bytes("aaa")), Row(bytes("bbbb"))))
      }
    }
  }

  test("wholeFile=false sources path and length from each entry, modtime from the parent") {
    withArchiveFile() { archive =>
      writeArchive(archive, Seq("a.bin" -> bytes("aaa"), "b.bin" -> bytes("bbbb")))
      val rows = read(archive.getCanonicalPath, Map("wholeFile" -> "false"))
        .select("path", "length", "modificationTime").collect()
      assert(rows.length == 2)
      // path is `<archive>!/<entryName>`, distinct per entry.
      val paths = rows.map(_.getString(0))
      assert(paths.forall(_.contains(s"${archive.getName}!/")))
      assert(paths.map(_.split("!/").last).sorted === Array("a.bin", "b.bin"))
      // length is the entry's own unpacked size (3 for "aaa", 4 for "bbbb"), not the archive's.
      val byEntry = rows.map(r => r.getString(0).split("!/").last -> r.getLong(1)).toMap
      assert(byEntry === Map("a.bin" -> 3L, "b.bin" -> 4L))
      // modificationTime stays the parent archive's, identical across entries.
      assert(rows.map(_.getTimestamp(2)).distinct.length == 1)
    }
  }

  test("wholeFile=false _metadata exposes the parent archive's values for every row") {
    archiveExtensions.foreach { ext =>
      withArchiveFile(ext) { archive =>
        writeArchive(archive, Seq("a.bin" -> bytes("aaa"), "b.bin" -> bytes("bbbb")))
        val rows = read(archive.getCanonicalPath, Map("wholeFile" -> "false"))
          .select("_metadata.file_path", "_metadata.file_name", "_metadata.file_size",
            "_metadata.file_block_start", "_metadata.file_block_length",
            "_metadata.file_modification_time")
          .collect()
        assert(rows.length == 2)

        val fileSize = archive.length()
        rows.foreach { r =>
          // The `path`/`length` data columns are per entry here, but _metadata stays parent-only:
          // it is derived from the single PartitionedFile.
          assert(r.getString(0).endsWith(archive.getName) && !r.getString(0).contains("!/"),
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

  test("wholeFile=false on an empty archive yields no rows") {
    withArchiveFile() { archive =>
      writeArchive(archive, Seq.empty)
      checkAnswer(read(archive.getCanonicalPath, Map("wholeFile" -> "false")), Seq.empty[Row])
    }
  }

  test("wholeFile=false skips hidden entries") {
    withArchiveFile() { archive =>
      writeArchive(archive, Seq(
        "a.bin" -> bytes("keep"),
        "_hidden.bin" -> bytes("drop"),
        ".dotfile.bin" -> bytes("drop")))
      checkAnswer(
        read(archive.getCanonicalPath, Map("wholeFile" -> "false")).select("content"),
        Seq(Row(bytes("keep"))))
    }
  }

  test("wholeFile=false honors archivePathFilter, applied on top of hidden-entry filtering") {
    withArchiveFile() { archive =>
      writeArchive(archive, Seq(
        "keep/a.bin" -> bytes("a"),
        "keep/_hidden.bin" -> bytes("drop"), // matches the glob but hidden
        "other/b.bin" -> bytes("drop")))
      checkAnswer(
        read(archive.getCanonicalPath, Map("wholeFile" -> "false", "archivePathFilter" -> "keep/*"))
          .select("content"),
        Seq(Row(bytes("a"))))
    }
  }

  test("wholeFile=false enforces SOURCES_BINARY_FILE_MAX_LENGTH per entry") {
    withArchiveFile() { archive =>
      writeArchive(archive, Seq("big.bin" -> bytes("0123456789")))
      withSQLConf(SQLConf.SOURCES_BINARY_FILE_MAX_LENGTH.key -> "4") {
        val e = intercept[SparkException] {
          read(archive.getCanonicalPath, Map("wholeFile" -> "false")).collect()
        }
        assert(e.getMessage.contains("exceeds") || e.getCause != null)
      }
    }
  }

  test("wholeFile=false honors length filter pushdown against each entry") {
    withArchiveFile() { archive =>
      writeArchive(archive, Seq("a.bin" -> bytes("aaa"), "b.bin" -> bytes("bbbb")))
      // Entry lengths are 3 and 4; the filter selects per entry, not against the archive size.
      val df = read(archive.getCanonicalPath, Map("wholeFile" -> "false"))
      checkAnswer(df.where("length = 3").select("content"), Seq(Row(bytes("aaa"))))
      checkAnswer(
        df.where("length <= 4").select("content"), Seq(Row(bytes("aaa")), Row(bytes("bbbb"))))
      checkAnswer(df.where("length > 4").select("content"), Seq.empty[Row])
    }
  }

  test("wholeFile=false reads both archive entries and loose files in the same input") {
    withTempDir { dir =>
      val ext = archiveExtensions.head
      writeArchive(
        new File(dir, s"data.$ext"),
        Seq("a.bin" -> bytes("in-archive-a"), "b.bin" -> bytes("in-archive-b")))
      java.nio.file.Files.write(new File(dir, "loose.bin").toPath, bytes("loose"))
      checkAnswer(
        read(dir.getCanonicalPath, Map("wholeFile" -> "false")).select("content"),
        Seq(Row(bytes("in-archive-a")), Row(bytes("in-archive-b")), Row(bytes("loose"))))
    }
  }

  test("wholeFile=false with count and no content column reads the right number of rows") {
    withArchiveFile() { archive =>
      writeArchive(archive, Seq(
        "a.bin" -> bytes("a"), "b.bin" -> bytes("bb"), "c.bin" -> bytes("ccc")))
      assert(read(archive.getCanonicalPath, Map("wholeFile" -> "false")).count() == 3L)
    }
  }

  test("an archive always yields a single partition regardless of size") {
    withArchiveFile() { archive =>
      val big = bytes("x" * 4096)
      writeArchive(archive, (0 until 4).map(i => s"part-$i.bin" -> big))
      withSQLConf(SQLConf.FILES_MAX_PARTITION_BYTES.key -> "1024") {
        val df = read(archive.getCanonicalPath, Map("wholeFile" -> "false"))
        assert(df.rdd.getNumPartitions == 1,
          s"archive should be a single partition; got ${df.rdd.getNumPartitions}")
        assert(df.count() == 4L)
      }
    }
  }

  test("wholeFile=false with keepNestedArchivesAsEntries reads a nested archive as one entry") {
    val ext = archiveExtensions.head
    withTempDir { dir =>
      val inner = new File(dir, s"inner.$ext")
      writeArchive(inner, Seq("a.bin" -> bytes("a")))
      val innerBytes = Files.readAllBytes(inner.toPath)
      val archive = new File(dir, s"archive.$ext")
      writeArchive(archive, Seq(s"inner.$ext" -> innerBytes, "old.zip" -> bytes("not a zip")))
      def readContent(options: Map[String, String]): Seq[(String, Seq[Byte])] =
        read(archive.getCanonicalPath, Map("wholeFile" -> "false") ++ options)
          .select("path", "content").collect().toSeq
          .map(r => r.getString(0).split("!/", 2).last -> r.getAs[Array[Byte]](1).toSeq)
          .sortBy(_._1)
      withSQLConf(
          SQLConf.LEGACY_ARCHIVE_READER_KEEP_NESTED_ARCHIVES_AS_ENTRIES.key -> "true") {
        // Each archive-named entry is one row of its own bytes, matched by the glob by its name.
        assert(readContent(Map.empty) ==
          Seq(s"inner.$ext" -> innerBytes.toSeq, "old.zip" -> bytes("not a zip").toSeq))
        assert(readContent(Map("archivePathFilter" -> "inner.*")) ==
          Seq(s"inner.$ext" -> innerBytes.toSeq))
        // No nested archive is opened, so the depth limit never applies.
        withSQLConf(SQLConf.ARCHIVE_READER_MAX_NESTING_DEPTH.key -> "1") {
          assert(readContent(Map.empty).map(_._1) == Seq(s"inner.$ext", "old.zip"))
        }
      }
      // By default the nested archive is opened, and the unreadable old.zip fails the read.
      intercept[SparkException](readContent(Map.empty))
      assert(readContent(Map("archivePathFilter" -> s"inner.$ext!/*")) ==
        Seq(s"inner.$ext!/a.bin" -> bytes("a").toSeq))
    }
  }

  Seq(true, false).foreach { ignoreCorrupt =>
    test(s"wholeFile=false ignoreCorruptFiles=$ignoreCorrupt controls skipping a corrupt archive") {
      withArchiveFile(corruptArchiveExtension) { archive =>
        writeCorruptArchive(archive)
        withSQLConf(SQLConf.IGNORE_CORRUPT_FILES.key -> ignoreCorrupt.toString) {
          val df = read(archive.getCanonicalPath, Map("wholeFile" -> "false"))
          if (ignoreCorrupt) {
            checkAnswer(df, Seq.empty[Row])
          } else {
            intercept[SparkException](df.collect())
          }
        }
      }
    }
  }
}

class BinaryFileTarArchiveReadSuite extends BinaryFileArchiveReadBase with TarArchiveTestUtils {

  override protected def corruptArchiveExtension: String = "tar.gz"

  /**
   * Writes a `.tar` whose only entry, `sparse.bin`, is an old GNU sparse file (type 'S'): a
   * 1020-byte hole followed by the 4 bytes `tail`, the only bytes stored in the archive. So the
   * header's size is 4 while the entry reads as 1024 bytes.
   */
  private def writeSparseTar(dest: File): Unit = {
    val tar = new Array[Byte](10240)
    def put(offset: Int, s: String): Unit =
      s.getBytes(StandardCharsets.US_ASCII).copyToArray(tar, offset)
    put(0, "sparse.bin")
    put(124, "%011o".format(4)) // size
    put(156, "S")
    put(257, "ustar  ") // old GNU magic
    put(386, "%011o".format(1020)) // offset of the stored block
    put(398, "%011o".format(4)) // length of the stored block
    put(483, "%011o".format(1024)) // real size
    put(148, " " * 8) // the checksum is computed with its own field as spaces
    put(148, "%06o".format(tar.take(512).map(_ & 0xff).sum))
    put(512, "tail")
    Files.write(dest.toPath, tar)
  }

  test("SPARK-62728: wholeFile=false uses a sparse tar entry's real size " +
    "for length and maxLength") {
    withTempDir { dir =>
      val archive = new File(dir, "archive.tar")
      writeSparseTar(archive)
      val df = spark.read.format("binaryFile").option("wholeFile", "false")
        .load(archive.getCanonicalPath)
      val content = new Array[Byte](1020) ++ "tail".getBytes(StandardCharsets.US_ASCII)
      checkAnswer(df.select("length", "content"), Row(1024L, content))
      withSQLConf(SQLConf.SOURCES_BINARY_FILE_MAX_LENGTH.key -> "512") {
        val e = intercept[SparkException](df.select("content").collect())
        checkErrorMatchPVals(
          exception = e.getCause.asInstanceOf[SparkException],
          condition = "_LEGACY_ERROR_TEMP_2076",
          parameters = Map(
            "path" -> ".*/archive\\.tar!/sparse\\.bin", "len" -> "1024", "maxLength" -> "512"))
      }
    }
  }

  test("wholeFile=false uses the real size of a sparse tar entry inside a nested tar") {
    withTempDir { dir =>
      val inner = new File(dir, "inner.tar")
      writeSparseTar(inner)
      val archive = new File(dir, "archive.tar")
      writeArchive(archive, Seq("inner.tar" -> Files.readAllBytes(inner.toPath)))
      assert(inner.delete())
      val df = spark.read.format("binaryFile").option("wholeFile", "false")
        .load(archive.getCanonicalPath)
      val content = new Array[Byte](1020) ++ "tail".getBytes(StandardCharsets.US_ASCII)
      checkAnswer(df.select("length", "content"), Row(1024L, content))
      assert(df.select("path").head().getString(0).endsWith("archive.tar!/inner.tar!/sparse.bin"))
    }
  }

  test("wholeFile=false reads a link entry named like an archive as an empty entry") {
    withTempDir { dir =>
      val archive = new File(dir, "archive.tar")
      writeTarWithLinks(archive,
        Seq("a.bin" -> "a".getBytes(StandardCharsets.UTF_8), "copy.zip" -> Array.emptyByteArray),
        links = Map("copy.zip" -> TarConstants.LF_LINK))
      val rows = spark.read.format("binaryFile").option("wholeFile", "false")
        .load(archive.getCanonicalPath).select("path", "content").collect()
        .map(r => r.getString(0).split("!/").last -> r.getAs[Array[Byte]](1).toSeq).toMap
      assert(rows == Map("a.bin" -> "a".getBytes(StandardCharsets.UTF_8).toSeq, "copy.zip" -> Nil))
    }
  }

  test("archivePathFilter matches a link entry named like an archive by its own name") {
    withTempDir { dir =>
      val archive = new File(dir, "archive.tar")
      writeTarWithLinks(archive,
        Seq("a.bin" -> "a".getBytes(StandardCharsets.UTF_8), "latest.zip" -> Array.emptyByteArray),
        links = Map("latest.zip" -> TarConstants.LF_SYMLINK))
      // `*.bin` can match beneath an archive, so only the link check keeps latest.zip unopened.
      val df = spark.read.format("binaryFile")
        .options(Map("wholeFile" -> "false", "archivePathFilter" -> "*.bin"))
        .load(archive.getCanonicalPath)
      assert(df.select("path").collect().map(_.getString(0).split("!/").last).toSeq == Seq("a.bin"))
    }
  }
}

class BinaryFileZipArchiveReadSuite extends BinaryFileArchiveReadBase with ZipArchiveTestUtils {

  override protected def corruptArchiveExtension: String = "zip"

  test("SPARK-62728: wholeFile=false fails a zip entry that inflates past its declared size") {
    withTempDir { dir =>
      val archive = new File(dir, "archive.zip")
      writeArchive(archive, Seq("big.bin" -> ("x" * 100).getBytes(StandardCharsets.UTF_8)))
      // Understate the entry's size in the central directory as 10: the end of central directory
      // record (the last 22 bytes) holds the central directory's offset at 16, and the entry's
      // header there (signature 0x02014b50) holds the uncompressed size at 24.
      val zip = ByteBuffer.wrap(Files.readAllBytes(archive.toPath)).order(ByteOrder.LITTLE_ENDIAN)
      val centralDirectory = zip.getInt(zip.limit() - 22 + 16)
      assert(zip.getInt(centralDirectory) == 0x02014b50)
      zip.putInt(centralDirectory + 24, 10)
      Files.write(archive.toPath, zip.array())

      val df = spark.read.format("binaryFile").option("wholeFile", "false")
        .load(archive.getCanonicalPath)
      checkAnswer(df.select("length"), Row(10L))
      val e = intercept[SparkException](df.select("content").collect())
      checkErrorMatchPVals(
        exception = e.getCause.asInstanceOf[SparkRuntimeException],
        condition = "ARCHIVE_ENTRY_SIZE_MISMATCH",
        parameters = Map("path" -> ".*/archive\\.zip!/big\\.bin", "size" -> "10"))
    }
  }
}

class BinaryFileSevenZArchiveReadSuite
  extends BinaryFileArchiveReadBase with SevenZArchiveTestUtils {

  override protected def corruptArchiveExtension: String = "7z"
}
