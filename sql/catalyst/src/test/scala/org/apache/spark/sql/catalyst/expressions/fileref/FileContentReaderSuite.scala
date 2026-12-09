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

import java.io.{File, FileNotFoundException, IOException}
import java.net.URI
import java.nio.charset.StandardCharsets
import java.nio.file.{AccessDeniedException, Files}

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileStatus, FileSystem, FSDataInputStream, FSDataOutputStream, Path}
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
      FileContentSource.Located("/a/b", None, None))
    assert(FileContentReader.resolve(fileRow("/a/b", 3L, 4L)) ===
      FileContentSource.Located("/a/b", Some(3L), Some(4L)))
    assert(FileContentReader.resolve(fileRow("/a/b", offset = 0L)) ===
      FileContentSource.Located("/a/b", Some(0L), None))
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
      assert(text(read(fileRow(uri, offset = 0L))) === "0123456789")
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
      checkLoadError("LOAD_FILE_ERROR.INVALID_BYTE_RANGE",
        Map("path" -> uri, "offset" -> "-1", "length" -> "2", "fileLength" -> "10")) {
        read(fileRow(uri, -1L, 2L))
      }
      checkLoadError("LOAD_FILE_ERROR.INVALID_BYTE_RANGE",
        Map("path" -> uri, "offset" -> "0", "length" -> "-3", "fileLength" -> "10")) {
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
      checkLoadError("LOAD_FILE_ERROR.OFFSET_WITHOUT_SIZE", Map("offset" -> "3")) {
        read(fileRow(uri, offset = 3L))
      }
    }
  }

  test("a forged size does not allocate memory for it") {
    withFile(digits) { uri =>
      // A size at the bound, on a file of 10 bytes, fails when the stream ends, without a buffer
      // of 2GB, and in the same way if the offset is set.
      checkLoadError("LOAD_FILE_ERROR.SHORT_READ",
        Map("path" -> uri, "offset" -> "0", "expectedBytes" -> maxBound.toString,
          "actualBytes" -> "10")) {
        read(fileRow(uri, 0L, maxBound))
      }
      checkLoadError("LOAD_FILE_ERROR.INVALID_BYTE_RANGE",
        Map("path" -> uri, "offset" -> "2", "length" -> maxBound.toString, "fileLength" -> "10")) {
        read(fileRow(uri, 2L, maxBound))
      }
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
  }

  test("a file that cannot be read by the user") {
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
    withTempDir { dir =>
      Files.write(new File(dir, "rel.txt").toPath, digits)
      val conf = hadoopConf
      conf.set("fs.defaultFS", "file:///")
      val relative = new Path(dir.getAbsolutePath, "rel.txt").toUri.getPath
      assert(text(read(fileRow(relative), conf = conf)) === "0123456789")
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
   * A file system with three files: `/big` reports a length of 3GB and has no content, `/denied`
   * refuses to be opened, and `/broken` fails to open with an IOException.
   */
  class FakeFileSystem extends FileSystem {
    private val fakeUri = URI.create("fake:///")

    override def getUri: URI = fakeUri

    override def getFileStatus(path: Path): FileStatus = path.getName match {
      case "big" => new FileStatus(3L << 30, false, 1, 128L << 20, 0L, path)
      case _ => new FileStatus(10L, false, 1, 128L << 20, 0L, path)
    }

    override def open(path: Path, bufferSize: Int): FSDataInputStream = path.getName match {
      case "denied" => throw new AccessDeniedException(path.toString)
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
