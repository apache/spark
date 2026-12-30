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
package org.apache.spark.sql.catalyst.expressions.fileref

import java.io.{ByteArrayInputStream, EOFException, File, FileNotFoundException, InputStream, IOException, OutputStream}
import java.lang.management.ManagementFactory
import java.net.URI
import java.nio.charset.StandardCharsets
import java.nio.file.{AccessDeniedException, Files}
import java.util.concurrent.{CompletableFuture, ConcurrentLinkedQueue}
import java.util.concurrent.atomic.AtomicInteger

import scala.jdk.CollectionConverters._

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileStatus, FileSystem, FSDataInputStream, FSDataOutputStream, Path, PositionedReadable, Seekable}
import org.apache.hadoop.fs.Options.OpenFileOptions.{FS_OPTION_OPENFILE_SPLIT_END, FS_OPTION_OPENFILE_SPLIT_START}
import org.apache.hadoop.fs.impl.OpenFileParameters
import org.apache.hadoop.fs.permission.FsPermission
import org.apache.hadoop.util.Progressable

import org.apache.spark.{DebugFilesystem, SparkFunSuite, SparkRuntimeException}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.unsafe.array.ByteArrayMethods
import org.apache.spark.unsafe.types.UTF8String

/**
 * Tests for [[FileContentReader]] and the Hadoop [[FileStorageInterface]] under it.
 */
class FileContentReaderSuite extends SparkFunSuite {

  private val maxBound = ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH.toLong

  private def hadoopConf: Configuration = {
    val conf = new Configuration(false)
    // A file system that tracks the streams it opens, and a scheme for the failures that a local
    // file cannot show.
    conf.set("fs.file.impl", classOf[DebugFilesystem].getName)
    conf.setBoolean("fs.file.impl.disable.cache", true)
    conf.set("fs.fake.impl", classOf[FileContentReaderSuite.FakeFileSystem].getName)
    conf.set("fs.shrunk.impl", classOf[FileContentReaderSuite.ShrunkFileSystem].getName)
    conf.setBoolean("fs.shrunk.impl.disable.cache", true)
    conf
  }

  private def fileRow(
      uri: String,
      offset: java.lang.Long = null,
      size: java.lang.Long = null,
      inline: Array[Byte] = null): InternalRow = new GenericInternalRow(Array[Any](
    if (uri == null) null else UTF8String.fromString(uri), offset, size, null, null, inline))

  private def withFile(content: Array[Byte])(f: String => Unit): Unit = {
    withTempDir { dir =>
      val file = new File(dir, "data.bin")
      Files.write(file.toPath, content)
      f(file.toURI.toString)
    }
  }

  private def read(
      row: InternalRow,
      maxBytes: Long = maxBound,
      conf: Configuration = hadoopConf): Array[Byte] = {
    val storage = FileStorageInterface.get(SQLConf.get, conf)
    try FileContentReader.read(row, storage, maxBytes) finally storage.close()
  }

  private val digits = "0123456789".getBytes(StandardCharsets.UTF_8)

  private def text(bytes: Array[Byte]): String = new String(bytes, StandardCharsets.UTF_8)

  private def checkLoadError(
      condition: String,
      parameters: Map[String, String])(body: => Unit): Unit = {
    checkError(
      exception = intercept[SparkRuntimeException](body),
      condition = condition,
      sqlState = Some("22KD1"),
      parameters = parameters)
  }

  override def afterEach(): Unit = {
    try {
      DebugFilesystem.assertNoOpenStreams()
    } finally {
      DebugFilesystem.clearOpenStreams()
      super.afterEach()
    }
  }

  private def inlineBytes(row: InternalRow): Array[Byte] = FileContentReader.resolve(row) match {
    case FileContentSource.Inline(bytes) => bytes
    case other => fail(s"Expected inline bytes, got $other")
  }

  test("resolve: the inline bytes win over the uri") {
    val inline = Array[Byte](1, 2, 3)
    assert(inlineBytes(fileRow(null, inline = inline)) === inline)
    assert(inlineBytes(fileRow("/a/b", 1L, 2L, inline)) === inline)
    // An empty array is a value, not an absent field.
    assert(inlineBytes(fileRow("", inline = Array.empty[Byte])).isEmpty)
  }

  test("resolve: the uri with its range when there are no inline bytes") {
    assert(FileContentReader.resolve(fileRow("/a/b")) ===
      FileContentSource.Located("/a/b", FileByteRequest.WholeFile))
    assert(FileContentReader.resolve(fileRow("/a/b", 3L, 4L)) ===
      FileContentSource.Located("/a/b", FileByteRequest.ByteRange(3L, 4L)))
    // An absent offset is 0.
    assert(FileContentReader.resolve(fileRow("/a/b", size = 4L)) ===
      FileContentSource.Located("/a/b", FileByteRequest.ByteRange(0L, 4L)))
  }

  test("resolve: the rules for the offset and the size apply to the value, not to the file") {
    // A size is required whenever an offset is set, an offset of 0 included.
    Seq(0L, 3L).foreach { offset =>
      checkLoadError("LOAD_FILE_ERROR.OFFSET_WITHOUT_SIZE", Map("offset" -> offset.toString)) {
        FileContentReader.resolve(fileRow("/a/b", offset = offset))
      }
    }
    // A negative offset or size is rejected, an absent offset being 0.
    Seq[(java.lang.Long, java.lang.Long)](
      (-1L, 2L), (2L, -1L), (null, -3L), (0L, -1L)).foreach { case (offset, size) =>
      checkLoadError("LOAD_FILE_ERROR.NEGATIVE_BYTE_RANGE",
        Map("offset" -> (if (offset == null) "0" else offset.toString), "size" -> size.toString)) {
        FileContentReader.resolve(fileRow("/a/b", offset, size))
      }
    }
  }

  test("resolve: a value without inline bytes and without a uri references no data") {
    Seq(null, "").foreach { uri =>
      checkLoadError("LOAD_FILE_ERROR.INVALID_FILE_REFERENCE", Map.empty) {
        FileContentReader.resolve(fileRow(uri))
      }
    }
  }

  test("the inline bytes are returned without reading, and are not bounded") {
    val inline = Array.fill[Byte](16)(7)
    // The uri names a file that does not exist, and the bound is smaller than the bytes.
    assert(read(fileRow("file:///does/not/exist", 1L, 2L, inline), maxBytes = 4) === inline)
    assert(read(fileRow(null, inline = Array.empty[Byte])).isEmpty)
  }

  test("a whole file") {
    withFile(digits) { uri =>
      assert(text(read(fileRow(uri))) === "0123456789")
      assert(text(read(fileRow(uri, 0L, 10L))) === "0123456789")
    }
  }

  test("an empty file") {
    withFile(Array.empty[Byte]) { uri =>
      assert(read(fileRow(uri)).isEmpty)
      assert(read(fileRow(uri, 0L, 0L)).isEmpty)
    }
  }

  test("ranges") {
    withFile(digits) { uri =>
      // The size alone reads from the start, and may be shorter than the file.
      assert(text(read(fileRow(uri, size = 4L))) === "0123")
      assert(text(read(fileRow(uri, 0L, 4L))) === "0123")
      assert(text(read(fileRow(uri, 3L, 4L))) === "3456")
      assert(text(read(fileRow(uri, 6L, 4L))) === "6789")
      assert(read(fileRow(uri, 3L, 0L)).isEmpty)
      // A range may end at the end of the file, and an empty one may start there.
      assert(read(fileRow(uri, 10L, 0L)).isEmpty)
    }
  }

  test("a range outside the file") {
    withFile(digits) { uri =>
      checkLoadError("LOAD_FILE_ERROR.INVALID_BYTE_RANGE",
        Map("path" -> uri, "offset" -> "8", "length" -> "4", "fileLength" -> "10")) {
        read(fileRow(uri, 8L, 4L))
      }
      checkLoadError("LOAD_FILE_ERROR.INVALID_BYTE_RANGE",
        Map("path" -> uri, "offset" -> "11", "length" -> "0", "fileLength" -> "10")) {
        read(fileRow(uri, 11L, 0L))
      }
      checkLoadError("LOAD_FILE_ERROR.NEGATIVE_BYTE_RANGE",
        Map("offset" -> "-1", "size" -> "2")) {
        read(fileRow(uri, -1L, 2L))
      }
      checkLoadError("LOAD_FILE_ERROR.NEGATIVE_BYTE_RANGE",
        Map("offset" -> "0", "size" -> "-3")) {
        read(fileRow(uri, size = -3L))
      }
      // An offset and a size whose sum overflows are rejected as too large before any read.
      checkLoadError("LOAD_FILE_ERROR.CONTENT_TOO_LARGE",
        Map("path" -> uri, "size" -> Long.MaxValue.toString, "maxBytes" -> maxBound.toString)) {
        read(fileRow(uri, 5L, Long.MaxValue), maxBytes = Long.MaxValue)
      }
    }
  }

  test("a size beyond the end of the file, from the start, is a short read") {
    withFile(digits) { uri =>
      checkLoadError("LOAD_FILE_ERROR.SHORT_READ",
        Map("path" -> uri, "offset" -> "0", "expectedBytes" -> "20", "actualBytes" -> "10")) {
        read(fileRow(uri, 0L, 20L))
      }
    }
  }

  test("a size is required whenever an offset is set") {
    withFile(digits) { uri =>
      Seq(0L, 3L).foreach { offset =>
        checkLoadError("LOAD_FILE_ERROR.OFFSET_WITHOUT_SIZE", Map("offset" -> offset.toString)) {
          read(fileRow(uri, offset = offset))
        }
      }
    }
  }

  test("a negative range is rejected before the storage is called") {
    // The file does not exist, and the error is not FILE_NOT_EXISTS.
    val uri = "file:///does/not/exist"
    checkLoadError("LOAD_FILE_ERROR.NEGATIVE_BYTE_RANGE", Map("offset" -> "0", "size" -> "-1")) {
      read(fileRow(uri, size = -1L))
    }
    val failing = new FileStorageInterface {
      override def getFileContent(
          path: String, maxBytes: Long, request: FileByteRequest): Array[Byte] =
        fail("The storage must not be called.")
      override def openFileContent(path: String, request: FileByteRequest): InputStream =
        fail("The storage must not be called.")
      override def getFileMetadata(path: String): FileMetadata =
        fail("The storage must not be called.")
      override def writeFile(path: String, overwrite: Boolean)(
          write: OutputStream => Unit): FileMetadata =
        fail("The storage must not be called.")
    }
    checkLoadError("LOAD_FILE_ERROR.NEGATIVE_BYTE_RANGE", Map("offset" -> "-4", "size" -> "1")) {
      FileContentReader.read(fileRow(uri, -4L, 1L), failing, maxBound)
    }
    checkLoadError("LOAD_FILE_ERROR.OFFSET_WITHOUT_SIZE", Map("offset" -> "0")) {
      FileContentReader.read(fileRow(uri, offset = 0L), failing, maxBound)
    }
  }

  // The bytes that the current thread has allocated, or None if the JVM does not count them.
  private def allocatedBytes(): Option[Long] = {
    ManagementFactory.getThreadMXBean match {
      case bean: com.sun.management.ThreadMXBean if bean.isThreadAllocatedMemorySupported =>
        Some(bean.getThreadAllocatedBytes(Thread.currentThread().getId))
      case _ => None
    }
  }

  // The bytes that `body` allocates on the current thread.
  private def allocatedBy(body: => Unit): Long = {
    val before = allocatedBytes()
    assume(before.isDefined, "The JVM does not count the bytes allocated by a thread.")
    body
    allocatedBytes().get - before.get
  }

  test("a forged size does not allocate memory for it") {
    withFile(digits) { uri =>
      // Warm up with a small read that fails the same way, so that the initialization of the
      // classes the read needs, which depends on the tests that ran before, is not counted.
      intercept[SparkRuntimeException](read(fileRow(uri, 0L, 20L)))
      // A size at the bound, on a file of 10 bytes, fails when the stream ends, without a buffer
      // of 2GB. The array grows with the bytes that are read, so far less than 1MB is allocated.
      val allocated = allocatedBy {
        checkLoadError("LOAD_FILE_ERROR.SHORT_READ",
          Map("path" -> uri, "offset" -> "0", "expectedBytes" -> maxBound.toString,
            "actualBytes" -> "10")) {
          read(fileRow(uri, 0L, maxBound))
        }
      }
      assert(allocated < (1L << 20), s"The read allocated $allocated bytes.")
      // With an offset, the range check against the length of the file rejects the range before
      // the file is opened.
      checkLoadError("LOAD_FILE_ERROR.INVALID_BYTE_RANGE",
        Map("path" -> uri, "offset" -> "2", "length" -> maxBound.toString, "fileLength" -> "10")) {
        read(fileRow(uri, 2L, maxBound))
      }
    }
  }

  test("a range that has been checked against the file is buffered once") {
    val size = 8 << 20
    val content = new Array[Byte](size)
    scala.util.Random.nextBytes(content)
    withFile(content) { uri =>
      // Warm up, so that the classes that the read loads are not counted.
      read(fileRow(uri, 1L, 16L))
      Seq(fileRow(uri), fileRow(uri, 1L, size - 1L)).foreach { row =>
        var result: Array[Byte] = null
        val allocated = allocatedBy { result = read(row) }
        assert(result.length === (if (row.isNullAt(1)) size else size - 1))
        assert(java.util.Arrays.equals(result, 0, result.length, content,
          size - result.length, size))
        // The array of the result, and a little for the stream, not a second copy of the bytes.
        assert(allocated < size * 1.5, s"The read allocated $allocated bytes for $size bytes.")
      }
    }
  }

  test("the files are opened with the status that the read has fetched") {
    withFile(digits) { uri =>
      val conf = hadoopConf
      conf.set("fs.file.impl", classOf[FileContentReaderSuite.RecordingFileSystem].getName)
      def openedBy(row: InternalRow): Seq[String] = {
        FileContentReaderSuite.RecordingFileSystem.opened.clear()
        assert(text(read(row, conf = conf)).nonEmpty)
        FileContentReaderSuite.RecordingFileSystem.opened.asScala.toSeq
      }
      // The whole file and a range after the start are opened with the status that was fetched.
      // A range is declared as the split to read, as `HadoopLineRecordReader` declares its split;
      // a range from the start does not know the file, so it has no status.
      assert(openedBy(fileRow(uri)).head === "openFile with status")
      assert(openedBy(fileRow(uri, 3L, 4L)).head === "openFile with status, split 3-7")
      assert(openedBy(fileRow(uri, 0L, 4L)).head === "openFile, split 0-4")
      assert(text(read(fileRow(uri, 3L, 4L), conf = conf)) === "3456")
      assert(text(read(fileRow(uri, 0L, 4L), conf = conf)) === "0123")
      assert(text(read(fileRow(uri), conf = conf)) === "0123456789")
    }
  }

  test("a file larger than the maximum") {
    withFile(digits) { uri =>
      checkLoadError("LOAD_FILE_ERROR.CONTENT_TOO_LARGE",
        Map("path" -> uri, "size" -> "10", "maxBytes" -> "9")) {
        read(fileRow(uri), maxBytes = 9)
      }
      assert(text(read(fileRow(uri), maxBytes = 10)) === "0123456789")
      // The size of the range counts, not the size of the file.
      assert(text(read(fileRow(uri, 2L, 3L), maxBytes = 3)) === "234")
      checkLoadError("LOAD_FILE_ERROR.CONTENT_TOO_LARGE",
        Map("path" -> uri, "size" -> "4", "maxBytes" -> "3")) {
        read(fileRow(uri, 2L, 4L), maxBytes = 3)
      }
    }
  }

  test("the size is checked before the file is touched") {
    val uri = "file:///does/not/exist"
    checkLoadError("LOAD_FILE_ERROR.CONTENT_TOO_LARGE",
      Map("path" -> uri, "size" -> "100", "maxBytes" -> "99")) {
      read(fileRow(uri, 0L, 100L), maxBytes = 99)
    }
  }

  test("the maximum never exceeds the largest byte array") {
    val max = maxBound.toString
    // A file of 3GB that has no content, as the FileSystem only reports its length.
    checkLoadError("LOAD_FILE_ERROR.CONTENT_TOO_LARGE",
      Map("path" -> "fake:///big", "size" -> (3L << 30).toString, "maxBytes" -> max)) {
      read(fileRow("fake:///big"), maxBytes = Long.MaxValue)
    }
    checkLoadError("LOAD_FILE_ERROR.CONTENT_TOO_LARGE",
      Map("path" -> "fake:///big", "size" -> (maxBound + 1).toString, "maxBytes" -> max)) {
      read(fileRow("fake:///big", 0L, maxBound + 1), maxBytes = Long.MaxValue)
    }
  }

  test("a file that does not exist") {
    withTempDir { dir =>
      val uri = new File(dir, "missing").toURI.toString
      Seq(fileRow(uri), fileRow(uri, 0L, 4L), fileRow(uri, 2L, 4L)).foreach { row =>
        checkLoadError("LOAD_FILE_ERROR.FILE_NOT_EXISTS", Map("path" -> uri)) {
          read(row)
        }
      }
    }
  }

  test("a directory is not a file") {
    withTempDir { dir =>
      val uri = dir.toURI.toString
      Seq(fileRow(uri), fileRow(uri, 0L, 4L), fileRow(uri, 2L, 4L)).foreach { row =>
        val e = intercept[SparkRuntimeException](read(row))
        assert(e.getCondition === "LOAD_FILE_ERROR.FAILED_TO_READ_FILE", row)
        assert(e.getMessageParameters.get("path") === uri)
      }
    }
    // A file system that reports the length of a directory as 0, as HDFS and object stores do,
    // gives the same error, not a range that is outside an empty file.
    Seq(fileRow("fake:///dir"), fileRow("fake:///dir", 0L, 4L),
        fileRow("fake:///dir", 2L, 4L)).foreach { row =>
      val e = intercept[SparkRuntimeException](read(row))
      assert(e.getCondition === "LOAD_FILE_ERROR.FAILED_TO_READ_FILE", row)
      assert(e.getMessageParameters.get("path") === "fake:///dir")
    }
  }

  test("a file that shrank since its status was read is a short read, not wrong bytes") {
    // The status reports 1000 bytes, the stream holds 300, and its seek past the end fails
    // without moving, as the specification of a Hadoop stream allows.
    val uri = "shrunk:///data"
    val content = (0 until 300).map(_.toByte).toArray
    // Whole file: the stream ends before the length of the status.
    checkLoadError("LOAD_FILE_ERROR.SHORT_READ",
      Map("path" -> uri, "offset" -> "0", "expectedBytes" -> "1000", "actualBytes" -> "300")) {
      read(fileRow(uri))
    }
    // The seek fails, and the bytes at the start of the file are not the requested range.
    checkLoadError("LOAD_FILE_ERROR.SHORT_READ",
      Map("path" -> uri, "offset" -> "500", "expectedBytes" -> "100", "actualBytes" -> "0")) {
      read(fileRow(uri, 500L, 100L))
    }
    // A range that starts inside the remaining bytes and ends after them.
    checkLoadError("LOAD_FILE_ERROR.SHORT_READ",
      Map("path" -> uri, "offset" -> "250", "expectedBytes" -> "100", "actualBytes" -> "50")) {
      read(fileRow(uri, 250L, 100L))
    }
    // An empty range has nothing to read, wherever it is, and a range that is there still reads.
    assert(read(fileRow(uri, 500L, 0L)).isEmpty)
    assert(read(fileRow(uri, 100L, 50L)) === content.slice(100, 150))
  }

  test("a missing file is looked up once") {
    def statusLookups(row: InternalRow): Int = {
      FileContentReaderSuite.ShrunkFileSystem.statusLookups.set(0)
      checkLoadError("LOAD_FILE_ERROR.FILE_NOT_EXISTS", Map("path" -> "shrunk:///gone")) {
        read(row)
      }
      FileContentReaderSuite.ShrunkFileSystem.statusLookups.get()
    }
    // The whole file and a range after the start look up the status, which fails.
    assert(statusLookups(fileRow("shrunk:///gone")) === 1)
    assert(statusLookups(fileRow("shrunk:///gone", 2L, 4L)) === 1)
    // A range from the start fetches no status, so that a missing file is told from an existing
    // one by one lookup after the open fails.
    assert(statusLookups(fileRow("shrunk:///gone", 0L, 4L)) === 1)
  }

  test("an existing file that fails to open as not found is not reported as missing") {
    // As the local file system reports a file that the process may not read: the status lookup
    // finds a file, so the read fails, with the exception as its cause.
    Seq(fileRow("fake:///missing"), fileRow("fake:///missing", 2L, 4L),
        fileRow("fake:///missing", 0L, 4L)).foreach { row =>
      val e = intercept[SparkRuntimeException](read(row))
      assert(e.getCondition === "LOAD_FILE_ERROR.FAILED_TO_READ_FILE", row)
      assert(e.getMessageParameters.get("path") === "fake:///missing")
      assert(e.getCause.isInstanceOf[FileNotFoundException], row)
    }
  }

  test("a file that cannot be read by the user") {
    // As HDFS denies a file that the user may not read or a directory it may not traverse.
    checkLoadError("LOAD_FILE_ERROR.READ_UNAUTHORIZED", Map("path" -> "fake:///hdfsDenied")) {
      read(fileRow("fake:///hdfsDenied"))
    }
    checkLoadError("LOAD_FILE_ERROR.READ_UNAUTHORIZED", Map("path" -> "fake:///denied")) {
      read(fileRow("fake:///denied"))
    }
  }

  test("other failures of the file system, and a uri that is not a path") {
    checkError(
      exception = intercept[SparkRuntimeException](read(fileRow("fake:///broken"))),
      condition = "LOAD_FILE_ERROR.FAILED_TO_READ_FILE",
      sqlState = Some("22KD1"),
      parameters = Map("path" -> "fake:///broken", "cause" -> "the disk is gone"))
    val e = intercept[SparkRuntimeException](read(fileRow("fake:///broken")))
    assert(e.getCause.isInstanceOf[IOException])

    // The scheme of the uri has no file system.
    val unknown = intercept[SparkRuntimeException](read(fileRow("nosuchscheme:///a")))
    assert(unknown.getCondition === "LOAD_FILE_ERROR.FAILED_TO_READ_FILE")
    assert(unknown.getMessageParameters.get("path") === "nosuchscheme:///a")

    // A string that is not a path.
    val bad = intercept[SparkRuntimeException](read(fileRow("file:")))
    assert(bad.getCondition === "LOAD_FILE_ERROR.FAILED_TO_READ_FILE")
    assert(bad.getCause.isInstanceOf[IllegalArgumentException])
  }

  test("a uri without a scheme resolves against the default file system") {
    // The default file system is the fake one, which refuses `/denied`, and which the local file
    // system, the default of a configuration without `fs.defaultFS`, would not.
    val conf = hadoopConf
    conf.set("fs.defaultFS", "fake:///")
    checkLoadError("LOAD_FILE_ERROR.READ_UNAUTHORIZED", Map("path" -> "/denied")) {
      read(fileRow("/denied"), conf = conf)
    }
    // Without it, the path is a local one.
    withTempDir { dir =>
      Files.write(new File(dir, "rel.txt").toPath, digits)
      val relative = new Path(dir.getAbsolutePath, "rel.txt").toUri.getPath
      assert(text(read(fileRow(relative))) === "0123456789")
    }
  }

  test("streams are closed when the read succeeds and when it fails") {
    withFile(digits) { uri =>
      read(fileRow(uri))
      read(fileRow(uri, 3L, 4L))
      intercept[SparkRuntimeException](read(fileRow(uri, 0L, 20L)))
      intercept[SparkRuntimeException](read(fileRow(uri), maxBytes = 5))
      // The check happens after each test, too.
      DebugFilesystem.assertNoOpenStreams()
    }
  }
}

object FileContentReaderSuite {

  /**
   * A local file system that records how its files are opened: `open`, or `openFile` with
   * whether it got a status and the split that it was declared, as in `openFile with status,
   * split 3-7`.
   */
  class RecordingFileSystem extends DebugFilesystem {
    override def open(path: Path, bufferSize: Int): FSDataInputStream = {
      RecordingFileSystem.opened.add("open")
      super.open(path, bufferSize)
    }

    override protected def openFileWithOptions(
        path: Path,
        parameters: OpenFileParameters): CompletableFuture[FSDataInputStream] = {
      val withStatus = if (parameters.getStatus != null) " with status" else ""
      val options = parameters.getOptions
      val split = Option(options.get(FS_OPTION_OPENFILE_SPLIT_START)).map { start =>
        s", split $start-${options.get(FS_OPTION_OPENFILE_SPLIT_END)}"
      }.getOrElse("")
      RecordingFileSystem.opened.add(s"openFile$withStatus$split")
      super.openFileWithOptions(path, parameters)
    }
  }

  object RecordingFileSystem {
    val opened = new ConcurrentLinkedQueue[String]()
  }

  /**
   * A file system whose files hold 300 bytes, `0, 1, 2, ...`, while their status reports 1000, as
   * after a shrink of the file. Its stream fails a seek past its end with an EOFException without
   * moving, which the specification of a Hadoop stream allows. `/gone` does not exist. It counts
   * the status lookups.
   */
  class ShrunkFileSystem extends FakeFileSystem {
    private val shrunkUri = URI.create("shrunk:///")

    override def getUri: URI = shrunkUri

    override def getFileStatus(path: Path): FileStatus = {
      ShrunkFileSystem.statusLookups.incrementAndGet()
      if (path.getName == "gone") throw new FileNotFoundException(path.toString)
      new FileStatus(1000L, false, 1, 128L << 20, 0L, path)
    }

    override def open(path: Path, bufferSize: Int): FSDataInputStream = {
      if (path.getName == "gone") throw new FileNotFoundException(path.toString)
      new FSDataInputStream(new ShrunkFileSystem.Stream((0 until 300).map(_.toByte).toArray))
    }
  }

  object ShrunkFileSystem {
    val statusLookups = new AtomicInteger(0)

    class Stream(data: Array[Byte])
      extends ByteArrayInputStream(data) with Seekable with PositionedReadable {

      override def getPos: Long = pos.toLong

      override def seek(target: Long): Unit = {
        if (target > count) throw new EOFException(s"Cannot seek to $target")
        pos = target.toInt
      }

      override def seekToNewSource(target: Long): Boolean = false

      override def read(position: Long, buffer: Array[Byte], offset: Int, length: Int): Int =
        throw new UnsupportedOperationException

      override def readFully(position: Long, buffer: Array[Byte], offset: Int, length: Int): Unit =
        throw new UnsupportedOperationException

      override def readFully(position: Long, buffer: Array[Byte]): Unit =
        throw new UnsupportedOperationException
    }
  }

  /**
   * A file system with four files: `/big` reports a length of 3GB and has no content, `/denied`
   * refuses to be opened, `/missing` has the status of a ten-byte file and fails to open with a
   * FileNotFoundException, and `/broken` fails to open with an IOException. `/dir` is a directory
   * of length 0.
   */
  class FakeFileSystem extends FileSystem {
    private val fakeUri = URI.create("fake:///")

    override def getUri: URI = fakeUri

    override def getFileStatus(path: Path): FileStatus = path.getName match {
      case "big" => new FileStatus(3L << 30, false, 1, 128L << 20, 0L, path)
      case "dir" => new FileStatus(0L, true, 1, 128L << 20, 0L, path)
      case _ => new FileStatus(10L, false, 1, 128L << 20, 0L, path)
    }

    override def open(path: Path, bufferSize: Int): FSDataInputStream = path.getName match {
      case "denied" => throw new AccessDeniedException(path.toString)
      case "hdfsDenied" =>
        throw new org.apache.hadoop.security.AccessControlException(path.toString)
      case "missing" => throw new FileNotFoundException(path.toString)
      case _ => throw new IOException("the disk is gone")
    }

    override def create(
        f: Path,
        permission: FsPermission,
        overwrite: Boolean,
        bufferSize: Int,
        replication: Short,
        blockSize: Long,
        progress: Progressable): FSDataOutputStream = throw new UnsupportedOperationException

    override def append(
        f: Path,
        bufferSize: Int,
        progress: Progressable): FSDataOutputStream = throw new UnsupportedOperationException

    override def rename(src: Path, dst: Path): Boolean = throw new UnsupportedOperationException

    override def delete(f: Path, recursive: Boolean): Boolean =
      throw new UnsupportedOperationException

    override def listStatus(f: Path): Array[FileStatus] = throw new UnsupportedOperationException

    override def setWorkingDirectory(newDir: Path): Unit = {}

    override def getWorkingDirectory: Path = new Path("/")

    override def mkdirs(f: Path, permission: FsPermission): Boolean =
      throw new UnsupportedOperationException
  }
}
