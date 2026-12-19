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

import java.io.{ByteArrayOutputStream, Closeable, File, FileOutputStream, InputStream, OutputStream}
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.util.Properties
import java.util.regex.Pattern
import java.util.zip.GZIPOutputStream

import scala.collection.mutable.ArrayBuffer
import scala.util.control.NonFatal

import org.apache.commons.compress.archivers.sevenz.{SevenZArchiveEntry, SevenZOutputFile}
import org.apache.commons.compress.archivers.tar.{TarArchiveEntry, TarArchiveOutputStream}
import org.apache.commons.compress.archivers.zip.{UnixStat, ZipArchiveEntry, ZipArchiveOutputStream}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.hadoop.io.compress.GzipCodec

import org.apache.spark.{SparkRuntimeException, SparkUnsupportedOperationException, TaskContext, TaskContextImpl}
import org.apache.spark.io.HadoopCodecStreams
import org.apache.spark.sql.QueryTest
import org.apache.spark.sql.catalyst.FileSourceOptions
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.util.{TaskCompletionListener, Utils}

/**
 * Unit tests for the streaming [[SupportsArchiveFormat]] engine: `isArchivePath` dispatch and
 * `readArchiveEntries` (entry ordering, gzip handling, dir/dotfile skipping, lazy advance, the
 * non-closing entry stream, and cleanup). Entries are read as streams, except a nested zip or 7z,
 * which needs random access and so is spilled to a temp file before it is opened.
 */
class SupportsArchiveFormatSuite extends QueryTest with SharedSparkSession {

  private case class Entry(name: String, data: Array[Byte], isDir: Boolean = false)

  private def writeTar(file: File, entries: Seq[Entry]): Unit =
    writeTarTo(new FileOutputStream(file), entries)

  /** Write a gzipped tar, used to verify the `.tar.gz` / `.tgz` archive paths. */
  private def writeTarGz(file: File, entries: Seq[Entry]): Unit =
    writeTarTo(new GZIPOutputStream(new FileOutputStream(file)), entries)

  private def writeTarTo(rawOut: OutputStream, entries: Seq[Entry]): Unit = {
    val out = new TarArchiveOutputStream(rawOut)
    try {
      entries.foreach { e =>
        // TarArchiveEntry treats a trailing slash in the name as a directory marker.
        val rawName = if (e.isDir && !e.name.endsWith("/")) e.name + "/" else e.name
        val tarEntry = new TarArchiveEntry(rawName)
        if (!e.isDir) tarEntry.setSize(e.data.length.toLong)
        out.putArchiveEntry(tarEntry)
        if (!e.isDir) out.write(e.data)
        out.closeArchiveEntry()
      }
      out.finish()
    } finally out.close()
  }

  /** Write a zip archive, used to verify the `.zip` archive path. */
  private def writeZip(file: File, entries: Seq[Entry]): Unit = {
    val out = new ZipArchiveOutputStream(new FileOutputStream(file))
    try {
      entries.foreach { e =>
        // A trailing slash marks a directory entry.
        val rawName = if (e.isDir && !e.name.endsWith("/")) e.name + "/" else e.name
        val zipEntry = new ZipArchiveEntry(rawName)
        if (!e.isDir) zipEntry.setSize(e.data.length.toLong)
        out.putArchiveEntry(zipEntry)
        if (!e.isDir) out.write(e.data)
        out.closeArchiveEntry()
      }
      out.finish()
    } finally out.close()
  }

  /** Appends `v` as an unsigned 2-byte little-endian integer -- one of ZIP's header fields. */
  private def u16(out: ByteArrayOutputStream, v: Int): Unit = {
    out.write(v & 0xFF); out.write((v >>> 8) & 0xFF)
  }

  /** Appends `v` as an unsigned 4-byte little-endian integer -- one of ZIP's header fields. */
  private def u32(out: ByteArrayOutputStream, v: Long): Unit = {
    out.write((v & 0xFF).toInt); out.write(((v >>> 8) & 0xFF).toInt)
    out.write(((v >>> 16) & 0xFF).toInt); out.write(((v >>> 24) & 0xFF).toInt)
  }

  /**
   * Writes a zip with one STORED (uncompressed) entry that uses a data descriptor: general-purpose
   * bit 3 is set and the local header's crc/size fields are zeroed, so the real values live in the
   * trailing data descriptor and in the central directory, where `ZipFile` reads them.
   */
  private def writeStoredEntryWithDataDescriptor(file: File, name: String, body: String): Unit = {
    val nameBytes = name.getBytes(StandardCharsets.UTF_8)
    val data = body.getBytes(StandardCharsets.UTF_8)
    val crc = { val c = new java.util.zip.CRC32(); c.update(data); c.getValue }
    val out = new ByteArrayOutputStream()
    def u16(v: Int): Unit = this.u16(out, v)
    def u32(v: Long): Unit = this.u32(out, v)
    // Local file header: GP bit 3 set (data descriptor), STORED method, sizes zeroed here.
    val localHeaderOffset = out.size()
    u32(0x04034b50L); u16(10); u16(0x0008); u16(0); u16(0); u16(0)
    u32(0); u32(0); u32(0)
    u16(nameBytes.length); u16(0)
    out.write(nameBytes); out.write(data)
    // Data descriptor (with optional signature): the real crc and sizes.
    u32(0x08074b50L); u32(crc); u32(data.length.toLong); u32(data.length.toLong)
    // Central directory.
    val cdOffset = out.size()
    u32(0x02014b50L); u16(20); u16(10); u16(0x0008); u16(0); u16(0); u16(0)
    u32(crc); u32(data.length.toLong); u32(data.length.toLong)
    u16(nameBytes.length); u16(0); u16(0); u16(0); u16(0); u32(0); u32(localHeaderOffset.toLong)
    out.write(nameBytes)
    val cdSize = out.size() - cdOffset
    // End of central directory.
    u32(0x06054b50L); u16(0); u16(0); u16(1); u16(1)
    u32(cdSize.toLong); u32(cdOffset.toLong); u16(0)
    val fos = new FileOutputStream(file)
    try {
      fos.write(out.toByteArray)
    } finally {
      fos.close()
    }
  }

  /**
   * Writes a zip whose single STORED entry sets the encryption flag (general-purpose bit 0), so
   * `ZipFile#canReadEntryData` returns false. Assembled by hand: no writer we depend on emits an
   * encryption-flagged entry (commons-compress's `ZipArchiveOutputStream` cannot). The bytes are
   * not actually encrypted -- only the flag is set, which alone drives the read path under test.
   * ZIP is a sequence of little-endian records, each led by a 4-byte signature.
   */
  private def writeEncryptedEntry(file: File, name: String, body: String): Unit = {
    val nameBytes = name.getBytes(StandardCharsets.UTF_8)
    val data = body.getBytes(StandardCharsets.UTF_8)
    val crc = { val c = new java.util.zip.CRC32(); c.update(data); c.getValue }
    val out = new ByteArrayOutputStream()
    def u16(v: Int): Unit = this.u16(out, v)
    def u32(v: Long): Unit = this.u32(out, v)
    val size = data.length.toLong
    // Local file header: GP flags = 0x0001 (bit 0 = encrypted), STORED method.
    val localHeaderOffset = out.size()
    u32(0x04034b50L); u16(10); u16(0x0001); u16(0); u16(0); u16(0)
    u32(crc); u32(size); u32(size)
    u16(nameBytes.length); u16(0)
    out.write(nameBytes); out.write(data)
    // Central directory, with the same encrypted flag.
    val cdOffset = out.size()
    u32(0x02014b50L); u16(20); u16(10); u16(0x0001); u16(0); u16(0); u16(0)
    u32(crc); u32(size); u32(size)
    u16(nameBytes.length); u16(0); u16(0); u16(0); u16(0); u32(0); u32(localHeaderOffset.toLong)
    out.write(nameBytes)
    val cdSize = out.size() - cdOffset
    // End of central directory.
    u32(0x06054b50L); u16(0); u16(0); u16(1); u16(1)
    u32(cdSize.toLong); u32(cdOffset.toLong); u16(0)
    val fos = new FileOutputStream(file)
    try {
      fos.write(out.toByteArray)
    } finally {
      fos.close()
    }
  }

  /** Write a 7z archive, used to verify the `.7z` archive path. */
  private def writeSevenZ(file: File, entries: Seq[Entry]): Unit = {
    val out = new SevenZOutputFile(file)
    try {
      entries.foreach { e =>
        // 7z records an explicit directory flag rather than inferring it from a trailing slash.
        val sevenZEntry = new SevenZArchiveEntry()
        sevenZEntry.setName(e.name)
        sevenZEntry.setDirectory(e.isDir)
        sevenZEntry.setHasStream(!e.isDir)
        out.putArchiveEntry(sevenZEntry)
        if (!e.isDir) out.write(e.data)
        out.closeArchiveEntry()
      }
      out.finish()
    } finally out.close()
  }

  private def textEntry(name: String, body: String): Entry =
    Entry(name, body.getBytes(StandardCharsets.UTF_8))

  /** Bytes of a `writer`-produced archive of `entries`, for embedding as a nested-archive entry. */
  private def archiveBytes(
      dir: File,
      name: String,
      writer: (File, Seq[Entry]) => Unit,
      entries: Seq[Entry]): Array[Byte] = {
    val f = new File(dir, name)
    writer(f, entries)
    Files.readAllBytes(f.toPath)
  }

  private def readAll(in: InputStream): Array[Byte] = {
    val out = new ByteArrayOutputStream()
    val buf = new Array[Byte](4096)
    var n = in.read(buf)
    while (n >= 0) {
      out.write(buf, 0, n)
      n = in.read(buf)
    }
    out.toByteArray
  }

  /** Drains every entry into `(name, decodedText)` pairs through `SupportsArchiveFormat`. */
  private def collect(
      file: File,
      conf: Configuration = new Configuration()): Seq[(String, String)] =
    SupportsArchiveFormat.readArchiveEntries(
        new Path(file.toURI), conf, archivePathFilter = None) {
      (entry, in) =>
        Iterator.single((entry.getName, new String(readAll(in), StandardCharsets.UTF_8)))
    }.toList

  /** Drains every entry through `SupportsArchiveFormat` under an `archivePathFilter` glob. */
  private def collectFiltered(file: File, glob: String): Seq[String] =
    SupportsArchiveFormat.readArchiveEntries(
        new Path(file.toURI), new Configuration(),
        archivePathFilter = Some(FileSourceOptions.compileArchivePathFilter(glob))) { (entry, _) =>
      Iterator.single(entry.getName)
    }.toList

  /**
   * A task context to run a read in, as an executor would.
   *
   * @param listeners collects the task-completion listeners added to the context
   */
  private def newTaskContext(
      listeners: ArrayBuffer[TaskCompletionListener] = ArrayBuffer.empty): TaskContextImpl =
    new TaskContextImpl(
        stageId = 0,
        stageAttemptNumber = 0,
        partitionId = 0,
        taskAttemptId = 1L,
        attemptNumber = 0,
        numPartitions = 0,
        taskMemoryManager = null,
        localProperties = new Properties,
        metricsSystem = null,
        cpuAmount = 1) {
      override def addTaskCompletionListener(listener: TaskCompletionListener): this.type = {
        listeners += listener
        super.addTaskCompletionListener(listener)
      }
    }

  /** Names of the nested zip/7z spill directories now under Spark's local directory. */
  private def nestedSpillDirs(): Set[String] = {
    val localDir = new File(Utils.getLocalDir(spark.sparkContext.getConf))
    Option(localDir.listFiles()).getOrElse(Array.empty)
      .filter(_.getName.startsWith("nested-archive")).map(_.getName).toSet
  }

  // ----- isArchivePath ------------------------------------------------------

  test("isArchivePath: positive cases") {
    Seq(
      "foo.tar", "FOO.TAR", "/a/b/c/x.tar", "weird.TaR",
      "foo.tar.gz", "FOO.TAR.GZ", "mixed.Tar.Gz", "/a/b/c/x.tar.gz",
      "foo.tgz", "FOO.TGZ", "/a/b/c/x.tgz",
      "data.zip", "FOO.ZIP", "weird.ZiP", "/a/b/c/x.zip"
    ).foreach { p =>
      assert(SupportsArchiveFormat.isArchivePath(new Path(p)), s"expected archive match for $p")
    }
  }

  test("isArchivePath: negative cases") {
    Seq("foo.csv", "foo.gz", "foo", "dir/", "foo.tarball",
        "foo.tar.bz2", "foo.targz", "foo.zipx", "foo.gzip").foreach { p =>
      assert(!SupportsArchiveFormat.isArchivePath(new Path(p)), s"expected non-match for $p")
    }
  }

  test("isArchiveFileName: matches names Path cannot parse") {
    // An entry name is an arbitrary string, so it may hold characters Path reads as URI syntax --
    // a colon most notably, which Path takes for a scheme.
    Seq("data:2026.tar", "dir/data:2026.zip", "a:b:c.7z", "100%.tgz", "a b.tar.gz").foreach { n =>
      assert(SupportsArchiveFormat.isArchiveFileName(n), s"expected archive match for $n")
    }
    Seq("data:2026.csv", "a:b.txt").foreach { n =>
      assert(!SupportsArchiveFormat.isArchiveFileName(n), s"expected non-match for $n")
    }
  }

  // ----- readArchiveEntries --------------------------------------------------------

  test("readArchiveEntries: empty tar yields empty iterator") {
    withTempDir { dir =>
      val tar = new File(dir, "empty.tar")
      writeTar(tar, Seq.empty)
      assert(collect(tar).isEmpty)
    }
  }

  test("readArchiveEntries: single entry exposes its name and bytes") {
    withTempDir { dir =>
      val tar = new File(dir, "single.tar")
      writeTar(tar, Seq(textEntry("only.csv", "hello\n")))
      assert(collect(tar) == Seq("only.csv" -> "hello\n"))
    }
  }

  test("readArchiveEntries: multiple entries chained in tar order") {
    withTempDir { dir =>
      val tar = new File(dir, "multi.tar")
      writeTar(tar, Seq(textEntry("a.csv", "a"), textEntry("b.csv", "b"), textEntry("c.csv", "c")))
      assert(collect(tar) == Seq("a.csv" -> "a", "b.csv" -> "b", "c.csv" -> "c"))
    }
  }

  test("readArchiveEntries: gzipped tar (.tar.gz) via Hadoop codec factory") {
    withTempDir { dir =>
      val tarGz = new File(dir, "data.tar.gz")
      writeTarGz(tarGz, Seq(textEntry("a.csv", "a"), textEntry("b.csv", "b")))
      assert(collect(tarGz) == Seq("a.csv" -> "a", "b.csv" -> "b"))
    }
  }

  test("readArchiveEntries: gzipped tar (.tgz) via explicit GZIPInputStream wrap") {
    withTempDir { dir =>
      val tgz = new File(dir, "data.tgz")
      writeTarGz(tgz, Seq(textEntry("a.csv", "a"), textEntry("b.csv", "b")))
      assert(collect(tgz) == Seq("a.csv" -> "a", "b.csv" -> "b"))
    }
  }

  test("readArchiveEntries: directory entries are skipped") {
    withTempDir { dir =>
      val tar = new File(dir, "dirs.tar")
      writeTar(tar, Seq(
        Entry("subdir", Array.emptyByteArray, isDir = true),
        textEntry("subdir/data.csv", "x")))
      assert(collect(tar) == Seq("subdir/data.csv" -> "x"))
    }
  }

  test("readArchiveEntries: dotfile, underscore-marker, and prefixed-dir entries are skipped") {
    withTempDir { dir =>
      val tar = new File(dir, "skipped.tar")
      writeTar(tar, Seq(
        textEntry("._real.csv", "junk"),           // macOS AppleDouble sidecar
        textEntry(".hidden", "ignored"),           // bare dotfile
        textEntry("_SUCCESS", "marker"),           // _-prefixed marker (InMemoryFileIndex skips it)
        textEntry("_temporary/part-0.csv", "tmp"), // entry under a _-prefixed dir (skipped whole)
        textEntry("real.csv", "kept"),
        textEntry("nested/._sidecar", "junk2")))   // dotfile in a subdir
      assert(collect(tar) == Seq("real.csv" -> "kept"))
    }
  }

  test("readArchiveEntries: a custom ignoredPathSegmentRegex pattern surfaces hidden entries") {
    withTempDir { dir =>
      val tar = new File(dir, "custom-filter.tar")
      writeTar(tar, Seq(textEntry("_SUCCESS", "marker"), textEntry("real.csv", "kept")))
      // "(?!)" matches nothing, so hidden-name filtering is disabled and only the carve-outs in
      // HadoopFSUtils.shouldFilterOutPathName still apply -- mirroring a loose-file listing with
      // the ignoredPathSegmentRegex option set to the same regex.
      val entries = SupportsArchiveFormat.readArchiveEntries(
        new Path(tar.toURI), new Configuration(), Pattern.compile("(?!)"),
        archivePathFilter = None) { (entry, in) =>
        Iterator.single((entry.getName, new String(readAll(in), StandardCharsets.UTF_8)))
      }.toList
      assert(entries == Seq("_SUCCESS" -> "marker", "real.csv" -> "kept"))
    }
  }

  test("readArchiveEntries: advances lazily, one entry at a time") {
    withTempDir { dir =>
      val tar = new File(dir, "lazy.tar")
      writeTar(tar, Seq(textEntry("a.csv", "a"), textEntry("b.csv", "b"), textEntry("c.csv", "c")))

      val opened = ArrayBuffer[String]()
      // parseEntry yields one element per entry, so `opened` shows when each entry is opened.
      val it = SupportsArchiveFormat.readArchiveEntries(
        new Path(tar.toURI), new Configuration(), archivePathFilter = None) {
        (entry, _) =>
          opened += entry.getName
          Iterator.single(entry.getName)
      }

      // Construction opens only the first entry; later entries open on demand.
      assert(opened.toList == List("a.csv"))
      assert(it.hasNext)
      assert(it.next() == "a.csv")
      // Entry 0 is still in flight until its element is consumed, so entry 1 stays unopened.
      assert(opened.toList == List("a.csv"))
      assert(it.next() == "b.csv")
      assert(opened.toList == List("a.csv", "b.csv"))
      assert(it.next() == "c.csv")
      assert(opened.toList == List("a.csv", "b.csv", "c.csv"))
      assert(!it.hasNext)
      assert(opened.size == 3)
    }
  }

  test("readArchiveEntries: a parseEntry that closes its stream still advances") {
    withTempDir { dir =>
      val tar = new File(dir, "close.tar")
      writeTar(tar, Seq(textEntry("a.csv", "a"), textEntry("b.csv", "b")))

      val seen = ArrayBuffer[String]()
      val it = SupportsArchiveFormat.readArchiveEntries(
        new Path(tar.toURI), new Configuration(), archivePathFilter = None) {
        (entry, in) =>
          val body = new String(readAll(in), StandardCharsets.UTF_8)
          in.close() // must NOT close the underlying archive
          seen += body
          Iterator.single(entry.getName)
      }
      assert(it.toList == List("a.csv", "b.csv"))
      assert(seen.toList == List("a", "b"))
    }
  }

  test("readArchiveEntries: close() is safe, idempotent, and stops iteration") {
    withTempDir { dir =>
      val tar = new File(dir, "closeable.tar")
      writeTar(tar, Seq(textEntry("a.csv", "a"), textEntry("b.csv", "b")))

      val it = SupportsArchiveFormat.readArchiveEntries(
        new Path(tar.toURI), new Configuration(), archivePathFilter = None) {
        (entry, _) => Iterator.single(entry.getName)
      }
      assert(it.hasNext)
      it.asInstanceOf[Closeable].close()
      it.asInstanceOf[Closeable].close() // idempotent
      assert(!it.hasNext)
    }
  }

  test("readArchiveEntries: TaskContext completion cleans up without error") {
    withTempDir { dir =>
      val tar = new File(dir, "ctx.tar")
      writeTar(tar, Seq(textEntry("a.csv", "a"), textEntry("b.csv", "b")))

      val ctx = newTaskContext()
      TaskContext.setTaskContext(ctx)
      try {
        val it = SupportsArchiveFormat.readArchiveEntries(
          new Path(tar.toURI), new Configuration(), archivePathFilter = None) {
          (entry, _) => Iterator.single(entry.getName)
        }
        assert(it.hasNext)
        it.next()
        // Simulate task completion without exhausting/closing the iterator.
        ctx.markTaskCompleted(None)
      } finally {
        TaskContext.unset()
      }
    }
  }

  // ----- zip ----------------------------------------------------------------

  test("readArchiveEntries: empty zip yields empty iterator") {
    withTempDir { dir =>
      val zip = new File(dir, "empty.zip")
      writeZip(zip, Seq.empty)
      assert(collect(zip).isEmpty)
    }
  }

  test("readArchiveEntries: zip single entry exposes its name and bytes") {
    withTempDir { dir =>
      val zip = new File(dir, "single.zip")
      writeZip(zip, Seq(textEntry("only.csv", "hello\n")))
      assert(collect(zip) == Seq("only.csv" -> "hello\n"))
    }
  }

  test("readArchiveEntries: zip multiple entries chained in archive order") {
    withTempDir { dir =>
      val zip = new File(dir, "multi.zip")
      writeZip(zip, Seq(textEntry("a.csv", "a"), textEntry("b.csv", "b"), textEntry("c.csv", "c")))
      assert(collect(zip) == Seq("a.csv" -> "a", "b.csv" -> "b", "c.csv" -> "c"))
    }
  }

  test("readArchiveEntries: zip directory entries are skipped") {
    withTempDir { dir =>
      val zip = new File(dir, "dirs.zip")
      writeZip(zip, Seq(
        Entry("subdir", Array.emptyByteArray, isDir = true),
        textEntry("subdir/data.csv", "x")))
      assert(collect(zip) == Seq("subdir/data.csv" -> "x"))
    }
  }

  test("readArchiveEntries: zip dotfile, underscore-marker, and prefixed-dir entries are skipped") {
    withTempDir { dir =>
      val zip = new File(dir, "skipped.zip")
      writeZip(zip, Seq(
        textEntry("._real.csv", "junk"),           // macOS AppleDouble sidecar
        textEntry(".hidden", "ignored"),           // bare dotfile
        textEntry("_SUCCESS", "marker"),           // _-prefixed marker (InMemoryFileIndex skips it)
        textEntry("_temporary/part-0.csv", "tmp"), // entry under a _-prefixed dir (skipped whole)
        textEntry("real.csv", "kept"),
        textEntry("nested/._sidecar", "junk2")))   // dotfile in a subdir
      assert(collect(zip) == Seq("real.csv" -> "kept"))
    }
  }

  test("readArchiveEntries: zip advances lazily, one entry at a time") {
    withTempDir { dir =>
      val zip = new File(dir, "lazy.zip")
      writeZip(zip, Seq(textEntry("a.csv", "a"), textEntry("b.csv", "b"), textEntry("c.csv", "c")))

      val opened = ArrayBuffer[String]()
      val it = SupportsArchiveFormat.readArchiveEntries(
        new Path(zip.toURI), new Configuration(), archivePathFilter = None) {
        (entry, _) =>
          opened += entry.getName
          Iterator.single(entry.getName)
      }
      // Construction opens only the first entry; advancing past each boundary opens the next.
      assert(opened.toList == List("a.csv"))
      assert(it.hasNext)
      assert(it.next() == "a.csv")
      assert(opened.toList == List("a.csv"))
      assert(it.next() == "b.csv")
      assert(opened.toList == List("a.csv", "b.csv"))
      assert(it.next() == "c.csv")
      assert(opened.toList == List("a.csv", "b.csv", "c.csv"))
      assert(!it.hasNext)
      assert(opened.size == 3)
    }
  }

  test("readArchiveEntries: a zip parseEntry that closes its stream still advances") {
    withTempDir { dir =>
      val zip = new File(dir, "close.zip")
      writeZip(zip, Seq(textEntry("a.csv", "a"), textEntry("b.csv", "b")))

      val seen = ArrayBuffer[String]()
      val it = SupportsArchiveFormat.readArchiveEntries(
        new Path(zip.toURI), new Configuration(), archivePathFilter = None) {
        (entry, in) =>
          val body = new String(readAll(in), StandardCharsets.UTF_8)
          in.close() // must NOT close the underlying archive
          seen += body
          Iterator.single(entry.getName)
      }
      assert(it.toList == List("a.csv", "b.csv"))
      assert(seen.toList == List("a", "b"))
    }
  }

  test("readArchiveEntries: a STORED zip entry sized only by a data descriptor reads correctly") {
    withTempDir { dir =>
      val zip = new File(dir, "stored-dd.zip")
      writeStoredEntryWithDataDescriptor(zip, "a.csv", "hello")
      assert(collect(zip) == Seq("a.csv" -> "hello"))
    }
  }

  test("readArchiveEntries: corrupt zip bytes fail loudly") {
    withTempDir { dir =>
      val zip = new File(dir, "corrupt.zip")
      Files.write(zip.toPath,
        "this is not a valid zip archive, just some random bytes"
          .getBytes(StandardCharsets.UTF_8))
      // Not a ZIP (no end-of-central-directory signature), so ZipFile construction fails fast
      // rather than reporting an empty archive. The ZipException surfaces wrapped in IOException.
      val ex = intercept[java.io.IOException](collect(zip))
      assert(ex.getCause.isInstanceOf[java.util.zip.ZipException])
      assert(ex.getCause.getMessage.contains("Archive is not a ZIP archive"))
    }
  }

  test("readArchiveEntries: zip with duplicate entry names yields both entries") {
    withTempDir { dir =>
      val zip = new File(dir, "dupes.zip")
      writeZip(zip, Seq(textEntry("a.csv", "first"), textEntry("a.csv", "second")))
      // ZipFile reads every central-directory record, so both duplicate-named entries surface.
      assert(collect(zip) == Seq("a.csv" -> "first", "a.csv" -> "second"))
    }
  }

  test("readArchiveEntries: encrypted zip entry fails with a clear unsupported error") {
    withTempDir { dir =>
      val zip = new File(dir, "encrypted.zip")
      writeEncryptedEntry(zip, "a.csv", "hello")
      val ex = intercept[SparkRuntimeException](collect(zip))
      checkError(
        exception = ex,
        condition = "CANNOT_READ_ZIP_ENTRY",
        parameters = Map("entry" -> "a.csv", "path" -> new Path(zip.toURI).toString))
    }
  }

  test("readArchiveEntries: an encrypted zip entry that is skipped does not throw") {
    withTempDir { dir =>
      val zip = new File(dir, "encrypted-dotfile.zip")
      // The dotfile name is filtered out, so the entry's readability must never be checked.
      writeEncryptedEntry(zip, "._skipped.csv", "secret")
      assert(collect(zip).isEmpty)
    }
  }

  // ----- 7z -----------------------------------------------------------------
  // 7z keeps its entry index at the end of the file, so the reader seeks, as it does for zip;
  // tar is read forward.

  test("readArchiveEntries: empty 7z yields empty iterator") {
    withTempDir { dir =>
      val sevenZ = new File(dir, "empty.7z")
      writeSevenZ(sevenZ, Seq.empty)
      assert(collect(sevenZ).isEmpty)
    }
  }

  test("readArchiveEntries: 7z single entry exposes its name and bytes") {
    withTempDir { dir =>
      val sevenZ = new File(dir, "single.7z")
      writeSevenZ(sevenZ, Seq(textEntry("only.csv", "hello\n")))
      assert(collect(sevenZ) == Seq("only.csv" -> "hello\n"))
    }
  }

  test("readArchiveEntries: 7z multiple entries chained in archive order") {
    withTempDir { dir =>
      val sevenZ = new File(dir, "multi.7z")
      writeSevenZ(sevenZ,
        Seq(textEntry("a.csv", "a"), textEntry("b.csv", "b"), textEntry("c.csv", "c")))
      assert(collect(sevenZ) == Seq("a.csv" -> "a", "b.csv" -> "b", "c.csv" -> "c"))
    }
  }

  test("readArchiveEntries: 7z directory entries are skipped") {
    withTempDir { dir =>
      val sevenZ = new File(dir, "dirs.7z")
      writeSevenZ(sevenZ, Seq(
        Entry("subdir", Array.emptyByteArray, isDir = true),
        textEntry("subdir/data.csv", "x")))
      assert(collect(sevenZ) == Seq("subdir/data.csv" -> "x"))
    }
  }

  test("readArchiveEntries: 7z dotfile, underscore-marker, and prefixed-dir entries are skipped") {
    withTempDir { dir =>
      val sevenZ = new File(dir, "skipped.7z")
      writeSevenZ(sevenZ, Seq(
        textEntry("._real.csv", "junk"),           // macOS AppleDouble sidecar
        textEntry(".hidden", "ignored"),           // bare dotfile
        textEntry("_SUCCESS", "marker"),           // _-prefixed marker (InMemoryFileIndex skips it)
        textEntry("_temporary/part-0.csv", "tmp"), // entry under a _-prefixed dir (skipped whole)
        textEntry("real.csv", "kept"),
        textEntry("nested/._sidecar", "junk2")))   // dotfile in a subdir
      assert(collect(sevenZ) == Seq("real.csv" -> "kept"))
    }
  }

  // ----- archivePathFilter ---------------------------------------------------

  test("readArchiveEntries: archivePathFilter keeps only entries matching the glob") {
    withTempDir { dir =>
      val tar = new File(dir, "filter.tar")
      writeTar(tar, Seq(
        textEntry("sub/a.csv", "a"),
        textEntry("sub/b.csv", "b"),
        textEntry("other/c.csv", "c")))
      assert(collectFiltered(tar, "sub/*") == Seq("sub/a.csv", "sub/b.csv"))
    }
  }

  test("readArchiveEntries: archivePathFilter with a `*` glob crosses directory boundaries") {
    withTempDir { dir =>
      val tar = new File(dir, "filter-ext.tar")
      writeTar(tar, Seq(
        textEntry("top.csv", "t"),
        textEntry("sub/nested.csv", "n"),
        textEntry("keep.json", "j")))
      assert(collectFiltered(tar, "*.csv") == Seq("top.csv", "sub/nested.csv"))
    }
  }

  test("readArchiveEntries: archivePathFilter matching nothing yields an empty iterator") {
    withTempDir { dir =>
      val tar = new File(dir, "filter-none.tar")
      writeTar(tar, Seq(textEntry("a.csv", "a"), textEntry("b.csv", "b")))
      assert(collectFiltered(tar, "nomatch/*").isEmpty)
    }
  }

  test("readArchiveEntries: archivePathFilter applies on top of hidden-entry filtering") {
    withTempDir { dir =>
      val tar = new File(dir, "filter-hidden.tar")
      writeTar(tar, Seq(
        textEntry("data/real.csv", "kept"),
        textEntry("data/_SUCCESS", "marker"))) // matches the glob but hidden by the default regex
      assert(collectFiltered(tar, "data/*") == Seq("data/real.csv"))
    }
  }

  test("archivePathFilter: an invalid glob is rejected with a clear error") {
    val ex = intercept[IllegalArgumentException](
      FileSourceOptions.compileArchivePathFilter("["))
    assert(ex.getMessage.contains("archivePathFilter"))
  }

  test("archivePathFilter: a glob may match under a prefix unless its literal part rules it out") {
    Seq(
      ("data/*.csv", "backups/old.zip!/", false),
      ("data/*.csv", "data/new.zip!/", true),
      ("top.csv", "inner.zip!/", false),
      ("inner.zip!/sub/*", "inner.zip!/", true),
      ("*.csv", "backups/old.zip!/", true),
      // Only the part before the first glob character counts: `{`, `?`, `[` and a backslash end
      // the literal prefix. The backslash escapes the dot here; an escaped letter is not literal.
      ("a{b,c}/*", "ad.zip!/", true),
      ("dat?/*.csv", "data/new.zip!/", true),
      ("[d]ata/*.csv", "data/new.zip!/", true),
      ("data/new\\.zip!/*.csv", "data/new.zip!/", true)
    ).foreach { case (glob, prefix, expected) =>
      assert(FileSourceOptions.compileArchivePathFilter(glob).mayMatchUnder(prefix) == expected,
        s"glob $glob under $prefix")
    }
  }

  test("archivePathFilter: an empty value disables the filter rather than matching nothing") {
    val options = new FileSourceOptions(
      Map(FileSourceOptions.ARCHIVE_PATH_FILTER -> ""))
    assert(options.archivePathFilter.isEmpty)
    assert(options.archivePathFilterPattern.isEmpty)
  }

  // ----- decompression -------------------------------------------------------

  test("readArchiveEntries: a forced decompression codec is rejected when the archive is opened") {
    // The driver-side checks normally reject the `decompression` option first; this backstop in
    // the archive reader covers any path that reaches it with the internal codec key still set,
    // both for a codec class and for `none` (encoded as an empty value).
    withTempDir { dir =>
      val entries = Seq(textEntry("a.csv", "1\n"))
      val archives = Seq(
        new File(dir, "data.tar") -> writeTar _,
        new File(dir, "data.tar.gz") -> writeTarGz _,
        new File(dir, "data.zip") -> writeZip _,
        new File(dir, "data.7z") -> writeSevenZ _)
      archives.foreach { case (file, write) => write(file, entries) }
      for ((file, _) <- archives; codec <- Seq(classOf[GzipCodec].getName, "")) {
        val conf = new Configuration()
        conf.set(HadoopCodecStreams.DECOMPRESSION_CODEC_CONF, codec)
        withClue(s"${file.getName} with codec '$codec': ") {
          checkError(
            exception = intercept[SparkUnsupportedOperationException] {
              SupportsArchiveFormat.readArchiveEntries(
                  new Path(file.toURI), conf, archivePathFilter = None) { (entry, _) =>
                Iterator.single(entry.getName)
              }.toList
            },
            condition = "UNSUPPORTED_FEATURE.DECOMPRESSION_CODEC_FOR_ARCHIVE",
            sqlState = Some("0A000"),
            parameters = Map(
              "option" -> "\"decompression\"",
              "path" -> s".*${Pattern.quote(file.getName)}"),
            matchPVals = true)
        }
      }
    }
  }

  // ----- nested archives ----------------------------------------------------
  // Per-container nested reads are covered by the ArchiveReadSuiteBase suites; these cases cover
  // what only the engine sees: mixing container types across levels, and the depth limit.

  test("readArchiveEntries: recursion nests tar, zip, and 7z inside each other") {
    withTempDir { dir =>
      val level4 = archiveBytes(dir, "l4.tgz", writeTarGz, Seq(textEntry("leaf.csv", "deep")))
      val level3 = archiveBytes(dir, "l3.7z", writeSevenZ, Seq(Entry("l4.tgz", level4)))
      val level2 = archiveBytes(dir, "l2.tar", writeTar, Seq(Entry("l3.7z", level3)))
      val outer = new File(dir, "outer.zip")
      writeZip(outer, Seq(textEntry("top.csv", "top"), Entry("l2.tar", level2)))
      assert(collect(outer) ==
        Seq("top.csv" -> "top", "l2.tar!/l3.7z!/l4.tgz!/leaf.csv" -> "deep"))
    }
  }

  test("readArchiveEntries: a nested archive whose name holds a colon is recursed into") {
    withTempDir { dir =>
      // A colon in the entry name would read as a URI scheme if the name were parsed as a Path.
      val inner = archiveBytes(dir, "inner.tar", writeTar, Seq(textEntry("a:1.csv", "a")))
      val outer = new File(dir, "outer.tar")
      writeTar(outer, Seq(Entry("data:2026.tar", inner)))
      assert(collect(outer) == Seq("data:2026.tar!/a:1.csv" -> "a"))
    }
  }

  test("readArchiveEntries: archivePathFilter matches a nested entry by its full path") {
    withTempDir { dir =>
      val inner = archiveBytes(dir, "inner.zip", writeZip,
        Seq(textEntry("a.csv", "a"), textEntry("sub/b.json", "b")))
      val outer = new File(dir, "outer.tar")
      writeTar(outer, Seq(textEntry("top.csv", "top"), Entry("inner.zip", inner)))
      // The nested archive is opened when the glob can match a path inside it, as *.csv and
      // inner.zip!/* can, and skipped when the glob's leading literal part rules that out, as
      // top.csv does; the glob selects among an opened archive's entries.
      assert(collectFiltered(outer, "*.csv") == Seq("top.csv", "inner.zip!/a.csv"))
      assert(collectFiltered(outer, "inner.zip!/*") ==
        Seq("inner.zip!/a.csv", "inner.zip!/sub/b.json"))
      assert(collectFiltered(outer, "top.csv") == Seq("top.csv"))
    }
  }

  test("readArchiveEntries: archivePathFilter selects an entry two nested archives down") {
    withTempDir { dir =>
      val level3 = archiveBytes(dir, "l3.tar", writeTar, Seq(textEntry("a.csv", "a")))
      val level2 = archiveBytes(dir, "l2.tar", writeTar,
        Seq(textEntry("b.csv", "b"), Entry("l3.tar", level3)))
      val outer = new File(dir, "outer.tar")
      writeTar(outer, Seq(Entry("l2.tar", level2)))
      // l3.tar is tested against the glob under its full name l2.tar!/l3.tar!/, not its own name.
      assert(collectFiltered(outer, "l2.tar!/l3.tar!/*.csv") == Seq("l2.tar!/l3.tar!/a.csv"))
    }
  }

  test("readArchiveEntries: a nested tar too short for a tar header fails the read") {
    withTempDir { dir =>
      // An error body saved under a tar name, and a gzip whose content is a short CSV: both hold
      // fewer than 512 bytes, which TarArchiveInputStream would read as an empty archive.
      val body = "{\"error\": \"not found\"}"
      val csv = "id,name\n1,a\n"
      val gzippedCsv = {
        val out = new ByteArrayOutputStream()
        val gz = new GZIPOutputStream(out)
        gz.write(csv.getBytes(StandardCharsets.UTF_8))
        gz.close()
        out.toByteArray
      }
      Seq(
        Entry("status.tar", body.getBytes(StandardCharsets.UTF_8)) -> body.length,
        Entry("short.tgz", gzippedCsv) -> csv.length
      ).foreach { case (bad, size) =>
        val outer = new File(dir, s"outer-${bad.name}.tar")
        writeTar(outer, Seq(textEntry("a.csv", "a"), bad, textEntry("b.csv", "b")))
        val entries = SupportsArchiveFormat.readArchiveEntries(
            new Path(outer.toURI), new Configuration(), archivePathFilter = None) {
          (entry, _) => Iterator.single(entry.getName)
        }
        // The read fails after its first entry and outside a task, so no task completion closes
        // the top-level archive.
        try {
          checkError(
            exception = intercept[SparkRuntimeException](entries.toList),
            condition = "CANNOT_READ_NESTED_TAR_ARCHIVE",
            sqlState = Some("KD003"),
            parameters = Map(
              "entry" -> bad.name, "path" -> new Path(outer.toURI).toString,
              "size" -> size.toString))
        } finally {
          entries match {
            case c: Closeable => c.close()
            case _ =>
          }
        }
      }
      // A zero-byte entry and a valid empty tar still read as empty nested archives.
      val emptyTar = archiveBytes(dir, "empty.tar", writeTar, Seq.empty)
      val outer = new File(dir, "outer-empty.tar")
      writeTar(outer, Seq(textEntry("a.csv", "a"), Entry("zero.tar", Array.emptyByteArray),
        Entry("empty.tar", emptyTar), textEntry("b.csv", "b")))
      assert(collect(outer) == Seq("a.csv" -> "a", "b.csv" -> "b"))
    }
  }

  test("readArchiveEntries: each nesting level asks the level below it once per hasNext") {
    withTempDir { dir =>
      // A top-level tar and four nested tars above the entry: five archive levels.
      var bytes = archiveBytes(dir, "l5.tar", writeTar, Seq(textEntry("leaf.csv", "x")))
      (4 to 2 by -1).foreach { level =>
        bytes = archiveBytes(dir, s"l$level.tar", writeTar, Seq(Entry(s"l${level + 1}.tar", bytes)))
      }
      val outer = new File(dir, "outer.tar")
      writeTar(outer, Seq(Entry("l2.tar", bytes)))
      val rows = 1000
      var hasNextCalls = 0
      val read = SupportsArchiveFormat.readArchiveEntries(
          new Path(outer.toURI), new Configuration(), archivePathFilter = None) { (_, _) =>
        new Iterator[Int] {
          private var i = 0
          override def hasNext: Boolean = { hasNextCalls += 1; i < rows }
          override def next(): Int = { i += 1; i }
        }
      }.size
      assert(read == rows)
      // Asking each child twice per hasNext doubles the calls per level: 94 per row at this depth.
      assert(hasNextCalls <= 10 * rows, s"$hasNextCalls hasNext calls for $rows rows")
    }
  }

  test("readArchiveEntries: recursion past the depth limit throws a clear error") {
    withTempDir { dir =>
      val level3 = archiveBytes(dir, "l3.tar", writeTar, Seq(textEntry("leaf.csv", "deep")))
      val level2 = archiveBytes(dir, "l2.tar", writeTar, Seq(Entry("l3.tar", level3)))
      val outer = new File(dir, "outer.tar")
      writeTar(outer, Seq(Entry("l2.tar", level2)))

      // The reader takes the limit from the Hadoop conf, where a session's SQL confs are copied.
      def collectWithMaxDepth(maxDepth: Int): Seq[(String, String)] = {
        val conf = new Configuration()
        conf.setInt(SQLConf.ARCHIVE_READER_MAX_NESTING_DEPTH.key, maxDepth)
        collect(outer, conf)
      }

      val path = new Path(outer.toURI).toString
      // Three levels are readable at the limit, and the innermost is refused one below it.
      assert(collectWithMaxDepth(3) == Seq("l2.tar!/l3.tar!/leaf.csv" -> "deep"))
      checkError(
        exception = intercept[SparkRuntimeException](collectWithMaxDepth(2)),
        condition = "MAX_ARCHIVE_DEPTH_EXCEEDED",
        parameters = Map(
          "entry" -> "l2.tar!/l3.tar", "path" -> path, "maxDepth" -> "2",
          "config" -> s"\"${SQLConf.ARCHIVE_READER_MAX_NESTING_DEPTH.key}\""))
      checkError(
        exception = intercept[SparkRuntimeException](collectWithMaxDepth(1)),
        condition = "MAX_ARCHIVE_DEPTH_EXCEEDED",
        parameters = Map(
          "entry" -> "l2.tar", "path" -> path, "maxDepth" -> "1",
          "config" -> s"\"${SQLConf.ARCHIVE_READER_MAX_NESTING_DEPTH.key}\""))
    }
  }

  test("readArchiveEntries: archivePathFilter skips a nested archive it cannot match beneath") {
    withTempDir { dir =>
      val tar = new File(dir, "outer.tar")
      // backups/old.zip is not a readable zip, so opening it would fail the read.
      writeTar(tar, Seq(
        textEntry("data/a.csv", "a"),
        textEntry("backups/old.zip", "not a zip"),
        textEntry("data/b.csv", "b")))
      assert(collectFiltered(tar, "data/*.csv") == Seq("data/a.csv", "data/b.csv"))
    }
  }

  test("readArchiveEntries: a zip symlink named like an archive is read as a plain entry") {
    withTempDir { dir =>
      val zip = new File(dir, "links.zip")
      val out = new ZipArchiveOutputStream(new FileOutputStream(zip))
      try {
        Seq("a.csv" -> "a", "latest.zip" -> "v2.zip", "b.csv" -> "b").foreach { case (name, body) =>
          val entry = new ZipArchiveEntry(name)
          // A zip symlink stores its target as its data.
          if (name == "latest.zip") {
            entry.setUnixMode(UnixStat.LINK_FLAG | UnixStat.DEFAULT_LINK_PERM)
          }
          out.putArchiveEntry(entry)
          out.write(body.getBytes(StandardCharsets.UTF_8))
          out.closeArchiveEntry()
        }
      } finally out.close()
      assert(collect(zip) == Seq("a.csv" -> "a", "latest.zip" -> "v2.zip", "b.csv" -> "b"))
    }
  }

  test("readArchiveEntries: a nested multi-member .tar.gz inside a zip or 7z reads in full") {
    withTempDir { dir =>
      val body = (0 until 20000).mkString(",")
      val tar = archiveBytes(dir, "inner.tar", writeTar,
        Seq(textEntry("a.csv", body), textEntry("b.csv", body.reverse)))
      // Several hundred gzip members, concatenated, as bgzip and appending writers produce. On JDKs
      // with the JDK-7036144 behavior, such as JDK 17.0.15 and JDK 21.0.7, GZIPInputStream stops
      // at a member's end inside a zip or 7z entry.
      val gzipped = new ByteArrayOutputStream()
      tar.grouped(512).foreach { chunk =>
        val member = new GZIPOutputStream(gzipped)
        member.write(chunk)
        member.finish()
      }
      Seq(new File(dir, "outer.zip") -> writeZip _, new File(dir, "outer.7z") -> writeSevenZ _)
        .foreach { case (outer, write) =>
          write(outer, Seq(Entry("inner.tar.gz", gzipped.toByteArray)))
          assert(collect(outer) ==
            Seq("inner.tar.gz!/a.csv" -> body, "inner.tar.gz!/b.csv" -> body.reverse),
            s"in ${outer.getName}")
        }
    }
  }

  test("readArchiveEntries: nested archives add no task-completion listeners") {
    withTempDir { dir =>
      val nested = archiveBytes(dir, "n.tar", writeTar, Seq(textEntry("a.csv", "a")))
      val outer = new File(dir, "outer.tar")
      writeTar(outer, (0 until 50).map(i => Entry(s"n$i.tar", nested)))
      val plain = new File(dir, "plain.tar")
      writeTar(plain, Seq(textEntry("a.csv", "a")))
      // Counts the listeners that reading `file` inside a task registers.
      def listenersFor(file: File): Int = {
        var listeners = 0
        val ctx = new TaskContextImpl(
            stageId = 0,
            stageAttemptNumber = 0,
            partitionId = 0,
            taskAttemptId = 1L,
            attemptNumber = 0,
            numPartitions = 0,
            taskMemoryManager = null,
            localProperties = new Properties,
            metricsSystem = null,
            cpuAmount = 1) {
          override def addTaskCompletionListener(listener: TaskCompletionListener): this.type = {
            listeners += 1
            super.addTaskCompletionListener(listener)
          }
        }
        TaskContext.setTaskContext(ctx)
        try {
          collect(file)
          ctx.markTaskCompleted(None)
        } finally {
          TaskContext.unset()
        }
        listeners
      }
      // The 50 nested archives register no more listeners than a read of a single plain entry.
      assert(listenersFor(outer) == listenersFor(plain))
    }
  }

  test("readArchiveEntries: task completion releases a partly read nested zip's spill dir") {
    withTempDir { dir =>
      val nested = archiveBytes(dir, "n.zip", writeZip,
        Seq(textEntry("a.csv", "a"), textEntry("b.csv", "b")))
      val outer = new File(dir, "outer.tar")
      writeTar(outer, Seq(Entry("n.zip", nested)))
      val before = nestedSpillDirs()
      val ctx = newTaskContext()
      TaskContext.setTaskContext(ctx)
      try {
        val it = SupportsArchiveFormat.readArchiveEntries(
          new Path(outer.toURI), new Configuration(), archivePathFilter = None) {
          (entry, _) => Iterator.single(entry.getName)
        }
        assert(it.next() == "n.zip!/a.csv")
        assert((nestedSpillDirs() -- before).nonEmpty)
        // The iterator is never closed, so only the task's completion releases the nested zip.
        ctx.markTaskCompleted(None)
        assert((nestedSpillDirs() -- before).isEmpty)
      } finally {
        TaskContext.unset()
      }
    }
  }

  test("readArchiveEntries: a read that starts after its task completed leaves no spill dir") {
    withTempDir { dir =>
      val nested = archiveBytes(dir, "n.zip", writeZip, Seq(textEntry("a.csv", "a")))
      // A zip, not a tar: the codec stream a tar is opened through closes itself on completion.
      val outer = new File(dir, "outer.zip")
      writeZip(outer, Seq(Entry("n.zip", nested)))
      val before = nestedSpillDirs()
      val ctx = newTaskContext()
      ctx.markTaskCompleted(None)
      TaskContext.setTaskContext(ctx)
      try {
        // A writer thread of SQL TRANSFORM can read after its task completed. The completion
        // listener then has already run, so the read may fail on a closed archive; the iterator
        // is abandoned without being closed either way.
        try {
          val it = SupportsArchiveFormat.readArchiveEntries(
            new Path(outer.toURI), new Configuration(), archivePathFilter = None) {
            (entry, _) => Iterator.single(entry.getName)
          }
          if (it.hasNext) it.next()
        } catch {
          case NonFatal(_) =>
        }
        assert((nestedSpillDirs() -- before).isEmpty)
      } finally {
        TaskContext.unset()
      }
    }
  }

  test("readArchiveEntries: a closed nested archive leaves the read's open levels") {
    withTempDir { dir =>
      val nested = archiveBytes(dir, "n.tar", writeTar, Seq(textEntry("a.csv", "a")))
      val outer = new File(dir, "outer.tar")
      writeTar(outer, (0 until 50).map(i => Entry(s"n$i.tar", nested)))
      val listeners = ArrayBuffer[TaskCompletionListener]()
      val ctx = newTaskContext(listeners)
      TaskContext.setTaskContext(ctx)
      try {
        assert(collect(outer).size == 50)
        // Closed levels that stayed in the registry would hold their containers until the task
        // ends.
        val levels = listeners.collect { case l: CloseArchiveLevelsListener => l.levels }
        assert(levels.size == 1)
        assert(levels.head.openLevelCount == 0)
        ctx.markTaskCompleted(None)
      } finally {
        TaskContext.unset()
      }
    }
  }
}
