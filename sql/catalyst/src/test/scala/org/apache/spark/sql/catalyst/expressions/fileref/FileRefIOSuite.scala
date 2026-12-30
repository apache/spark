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

import java.io.{File, IOException, UncheckedIOException}
import java.net.URLClassLoader
import java.nio.charset.StandardCharsets
import java.nio.file.{AccessDeniedException, Files}

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{EtagSource, FileStatus, Path, PathIsDirectoryException}
import org.apache.logging.log4j.Level

import org.apache.spark.{SparkFunSuite, SparkRuntimeException, SparkThrowable, TaskContext}
import org.apache.spark.sql.types.{FileRef, FileRefInternals}
import org.apache.spark.util.Utils

/**
 * Tests of the I/O methods of [[FileRef]] with the storage that Spark SQL registers, against
 * local files. No SparkContext runs, so the methods use the configuration they make from the
 * Spark and SQL settings, as on a driver without a session.
 */
class FileRefIOSuite extends SparkFunSuite {

  private val digits = "0123456789".getBytes(StandardCharsets.UTF_8)

  private def text(bytes: Array[Byte]): String = new String(bytes, StandardCharsets.UTF_8)

  private def ref(
      uri: String,
      offset: java.lang.Long = null,
      size: java.lang.Long = null,
      inline: Array[Byte] = null): FileRef =
    FileRefInternals.create(uri, offset, size, null, null, inline)

  private def readAll(file: FileRef): String =
    Utils.tryWithResource(file.open())(in => text(in.readAllBytes()))

  private def readLocal(file: FileRef): String = text(Files.readAllBytes(file.asLocalFile().toPath))

  private def withDigits(f: String => Unit): Unit = {
    withTempDir { dir =>
      val file = new File(dir, "digits.txt")
      Files.write(file.toPath, digits)
      f(file.toURI.toString)
    }
  }

  private def checkLoadError(condition: String, parameters: Map[String, String])(
      body: => Any): Unit = {
    checkError(
      exception = intercept[SparkRuntimeException](body),
      condition = condition,
      sqlState = Some("22KD1"),
      parameters = parameters)
  }

  private def checkWriteError(condition: String, parameters: Map[String, String])(
      body: => Any): SparkThrowable = {
    val e = intercept[SparkRuntimeException](body)
    checkError(
      exception = e,
      condition = condition,
      sqlState = Some("22KD1"),
      parameters = parameters)
    e
  }

  test("open and asLocalFile read the whole file, a range or the inline bytes") {
    withDigits { uri =>
      for (read <- Seq(readAll _, readLocal _)) {
        assert(read(ref(uri)) === "0123456789")
        assert(read(ref(uri, 2L, 3L)) === "234")
        // A size without an offset is the range at 0.
        assert(read(ref(uri, size = 4L)) === "0123")
        assert(read(ref(uri, 10L, 0L)) === "")
        // The inline bytes come first, also when the value has a uri and a range.
        assert(read(ref(null, inline = digits)) === "0123456789")
        assert(read(ref("file:///does/not/exist", 1L, 2L, digits)) === "0123456789")
        assert(read(ref(uri, inline = Array.emptyByteArray)) === "")
      }
    }
  }

  test("open streams the bytes, also with reads of single bytes and skips") {
    withDigits { uri =>
      Utils.tryWithResource(ref(uri, 1L, 5L).open()) { in =>
        assert(in.read() === '1')
        assert(in.skip(2) === 2)
        val rest = new Array[Byte](10)
        assert(in.read(rest, 0, 10) === 2)
        assert(text(rest.take(2)) === "45")
        assert(in.read() === -1)
        assert(in.read(rest, 0, 10) === -1)
      }
    }
  }

  test("an invalid value fails as a cast does, before storage is called") {
    for (method <- Seq[FileRef => Any](_.open(), _.asLocalFile())) {
      checkLoadError("LOAD_FILE_ERROR.INVALID_FILE_REFERENCE", Map.empty) {
        method(ref(null))
      }
      checkLoadError("LOAD_FILE_ERROR.INVALID_FILE_REFERENCE", Map.empty) {
        method(ref("", 0L, 1L))
      }
      checkLoadError("LOAD_FILE_ERROR.OFFSET_WITHOUT_SIZE", Map("offset" -> "3")) {
        method(ref("file:///does/not/exist", offset = 3L))
      }
      checkLoadError(
          "LOAD_FILE_ERROR.NEGATIVE_BYTE_RANGE", Map("offset" -> "-1", "size" -> "2")) {
        method(ref("file:///does/not/exist", -1L, 2L))
      }
    }
  }

  test("a missing file, a directory and a range outside the file fail") {
    withDigits { uri =>
      val missing = uri.replace("digits.txt", "missing.txt")
      val dir = uri.stripSuffix("digits.txt")
      for (method <- Seq[FileRef => Any](_.open(), _.asLocalFile())) {
        checkLoadError("LOAD_FILE_ERROR.FILE_NOT_EXISTS", Map("path" -> missing)) {
          method(ref(missing))
        }
        val e = intercept[SparkRuntimeException](method(ref(dir)))
        assert(e.getCondition === "LOAD_FILE_ERROR.FAILED_TO_READ_FILE")
        checkLoadError("LOAD_FILE_ERROR.INVALID_BYTE_RANGE", Map("path" -> uri,
            "offset" -> "8", "length" -> "3", "fileLength" -> "10")) {
          method(ref(uri, 8L, 3L))
        }
      }
    }
  }

  test("a range at the start that ends after the file fails when the stream ends") {
    withDigits { uri =>
      val parameters = Map(
        "path" -> uri, "offset" -> "0", "expectedBytes" -> "12", "actualBytes" -> "10")
      Utils.tryWithResource(ref(uri, size = 12L).open()) { in =>
        checkLoadError("LOAD_FILE_ERROR.SHORT_READ", parameters)(in.readAllBytes())
      }
      Utils.tryWithResource(ref(uri, size = 12L).open()) { in =>
        digits.foreach(byte => assert(in.read() === (byte & 0xff)))
        checkLoadError("LOAD_FILE_ERROR.SHORT_READ", parameters)(in.read())
      }
      checkLoadError("LOAD_FILE_ERROR.SHORT_READ", parameters)(ref(uri, size = 12L).asLocalFile())
    }
  }

  test("a whole-file stream is bounded to its length when opened") {
    withDigits { uri =>
      val file = new File(new java.net.URI(uri))
      val input = ref(uri).open()
      try {
        Files.write(file.toPath, digits.take(5))
        digits.take(5).foreach(byte => assert(input.read() === (byte & 0xff)))
        checkLoadError("LOAD_FILE_ERROR.SHORT_READ", Map(
          "path" -> uri, "offset" -> "0", "expectedBytes" -> "10", "actualBytes" -> "5")) {
          input.read()
        }
      } finally {
        input.close()
      }

      Files.write(file.toPath, digits)
      val growing = ref(uri).open()
      try {
        Files.write(file.toPath, "extra".getBytes(StandardCharsets.UTF_8),
          java.nio.file.StandardOpenOption.APPEND)
        assert(text(growing.readAllBytes()) === "0123456789")
      } finally {
        growing.close()
      }
    }
  }

  test("asLocalFile returns a new copy that keeps the extension") {
    withDigits { uri =>
      val first = ref(uri).asLocalFile()
      val second = ref(uri).asLocalFile()
      assert(first !== second)
      assert(first.getName.endsWith(".txt"))
      assert(new File(new java.net.URI(uri)) !== first)
      assert(!ref(null, inline = digits).asLocalFile().getName.contains("."))
    }
  }

  test("a failed asLocalFile removes its partial copy outside a task") {
    withDigits { uri =>
      val copyDir = ref(uri).asLocalFile().getParentFile
      val missing = uri.replace("digits.txt", "missing.txt")
      val dirUri = new File(new java.net.URI(uri)).getParentFile.toURI.toString
      val failures = Seq[() => Any](
        () => ref(missing).asLocalFile(),
        () => ref(dirUri).asLocalFile(),
        () => ref(uri, 8L, 3L).asLocalFile(),
        () => ref(uri, size = 12L).asLocalFile())
      failures.foreach { fail =>
        val before = copyDir.listFiles().map(_.getName).toSet
        intercept[SparkRuntimeException](fail())
        assert(copyDir.listFiles().map(_.getName).toSet === before)
      }
    }
  }

  test("asLocalFile copies a file longer than one chunk") {
    withTempDir { dir =>
      val bytes = Array.tabulate[Byte](20000)(i => (i % 251).toByte)
      val file = new File(dir, "large.bin")
      Files.write(file.toPath, bytes)
      val copy = ref(file.toURI.toString).asLocalFile()
      assert(Files.readAllBytes(copy.toPath).toSeq === bytes.toSeq)
    }
  }

  test("a local copy that cannot be created fails as an UncheckedIOException") {
    withDigits { uri =>
      // The local copies are made in one directory of this JVM. It is made read-only while the
      // copy fails, and restored after. The test is skipped where the process can write it anyway,
      // such as when it runs as root.
      val copyDir = HadoopFileRefStorageProvider.localDir
      copyDir.mkdirs()
      copyDir.setWritable(false)
      try {
        assume(!copyDir.canWrite(), "The process can write a read-only directory.")
        val failures = Seq[() => Any](
          () => ref(uri).asLocalFile(),
          () => ref(null, inline = digits).asLocalFile())
        failures.foreach { fail =>
          val e = intercept[UncheckedIOException](fail())
          assert(e.getCause.isInstanceOf[IOException])
        }
      } finally {
        copyDir.setWritable(true)
      }
    }
  }

  test("asLocalFile in a task deletes the file when the task completes") {
    withDigits { uri =>
      val context = TaskContext.empty()
      TaskContext.setTaskContext(context)
      try {
        val files = Seq(ref(null, inline = digits).asLocalFile(), ref(uri, 1L, 2L).asLocalFile())
        assert(files.map(f => text(Files.readAllBytes(f.toPath))) === Seq("0123456789", "12"))
        context.markTaskCompleted(None)
        assert(files.forall(!_.exists()))
      } finally {
        TaskContext.unset()
      }
    }
    // Outside a task the file stays until the JVM exits.
    assert(ref(null, inline = digits).asLocalFile().exists())
  }

  test("asLocalFile task cleanup tolerates a deleted file") {
    withDigits { uri =>
      val context = TaskContext.empty()
      val appender = new LogAppender("FileRef task completion")
      appender.setThreshold(Level.ERROR)
      TaskContext.setTaskContext(context)
      try {
        withLogAppender(appender, level = Some(Level.ERROR)) {
          val file = ref(uri).asLocalFile()
          Files.delete(file.toPath)
          context.markTaskCompleted(None)
        }
        assert(appender.loggingEvents.isEmpty)
      } finally {
        TaskContext.unset()
      }
    }
  }

  test("fromBytes and fromLocalFile write a new file and return a reference to it") {
    withTempDir { dir =>
      val written = FileRef.fromBytes(digits, s"${dir.toURI}a.txt")
      assert(written === new FileRef(s"${dir.toURI}a.txt", null, 10L, "text/plain", null))
      assert(Files.readAllBytes(new File(dir, "a.txt").toPath) === digits)
      assert(readAll(written) === "0123456789")

      val local = new File(dir, "local.bin")
      Files.write(local.toPath, "%PDF-1.7".getBytes(StandardCharsets.US_ASCII))
      // A path without a scheme is kept as it is given.
      val dest = new File(dir, "sub/b").getAbsolutePath
      val copied = FileRef.fromLocalFile(local, dest)
      assert(copied === new FileRef(dest, null, 8L, "application/pdf", null))
      assert(Files.readAllBytes(new File(dest).toPath) === Files.readAllBytes(local.toPath))

      // A given content type is used as it is.
      assert(FileRef.fromBytes(digits, s"${dir.toURI}c.png", "x/y").contentType === "x/y")
      assert(FileRef.fromLocalFile(local, s"${dir.toURI}d", "").contentType === "")
      // Bytes and a name that tell nothing leave the content type unset.
      assert(FileRef.fromBytes(Array[Byte](1, 2), s"${dir.toURI}e").contentType === null)
      assert(FileRef.fromBytes(Array.emptyByteArray, s"${dir.toURI}f").size === 0L)
    }
  }

  test("fromBytes and fromLocalFile never overwrite a file") {
    withTempDir { dir =>
      val path = s"${dir.toURI}a.txt"
      FileRef.fromBytes(digits, path)
      val local = new File(dir, "local.txt")
      Files.write(local.toPath, "other".getBytes(StandardCharsets.UTF_8))
      for (write <- Seq(() => FileRef.fromBytes(digits, path),
          () => FileRef.fromBytes(Array[Byte](1), path),
          () => FileRef.fromLocalFile(local, path, "text/plain"))) {
        checkWriteError("FILE_TYPE_WRITE_ERROR.DESTINATION_EXISTS", Map("path" -> path))(write())
        assert(Files.readAllBytes(new File(dir, "a.txt").toPath) === digits)
      }
      // A directory is not overwritten either.
      checkWriteError(
        "FILE_TYPE_WRITE_ERROR.DESTINATION_EXISTS", Map("path" -> dir.toURI.toString)) {
        FileRef.fromBytes(digits, dir.toURI.toString)
      }
    }
  }

  test("invalid destinations and local files fail") {
    withTempDir { dir =>
      for (path <- Seq("", null)) {
        checkWriteError("FILE_TYPE_WRITE_ERROR.INVALID_DESTINATION_PATH",
            Map("path" -> String.valueOf(path), "cause" -> "The path is empty")) {
          FileRef.fromBytes(digits, path)
        }
      }
      val path = s"${dir.toURI}a"
      for (local <- Seq(new File(dir, "missing"), dir)) {
        checkWriteError("FILE_TYPE_WRITE_ERROR.INVALID_LOCAL_FILE",
            Map("path" -> path, "localFile" -> local.getPath)) {
          FileRef.fromLocalFile(local, path)
        }
      }
      assert(!new File(dir, "a").exists())
      val e = intercept[SparkRuntimeException](FileRef.fromBytes(digits, "nosuchscheme:///a"))
      assert(e.getCondition === "FILE_TYPE_WRITE_ERROR.FAILED_TO_WRITE_FILE")
    }
  }

  test("an unreadable local file fails before creating the destination") {
    withTempDir { dir =>
      val path = new File(dir, "destination").getAbsolutePath
      // Simulate a regular file denied on open; tests may run as root and bypass permission bits.
      val unreadable = new File("unreadable") {
        override def isFile: Boolean = true
        override def toPath: java.nio.file.Path = throw new AccessDeniedException(getPath)
      }
      val e = intercept[SparkRuntimeException](FileRef.fromLocalFile(unreadable, path))
      checkError(
        exception = e,
        condition = "FILE_TYPE_WRITE_ERROR.INVALID_LOCAL_FILE",
        sqlState = Some("22KD1"),
        parameters = Map("path" -> path, "localFile" -> unreadable.getPath))
      assert(e.getCause.isInstanceOf[AccessDeniedException])
      assert(!new File(path).exists())
    }
  }

  test("a failed write leaves no file behind") {
    withTempDir { dir =>
      val storage = new HadoopFileStorage(new Configuration())
      val path = new File(dir, "a").getAbsolutePath
      val e = intercept[IOException] {
        storage.writeFile(path, overwrite = false) { out =>
          out.write(digits)
          throw new IOException("broken")
        }
      }
      assert(e.getMessage === "broken")
      assert(!new File(path).exists())
      assert(storage.writeFile(path, overwrite = false)(_.write(digits)) ===
        FileMetadata(10L, None))
      assert(storage.writeFile(path, overwrite = true)(_.write(digits.take(2))) ===
        FileMetadata(2L, None))
      assert(storage.getFileMetadata(path) === FileMetadata(2L, None))
      intercept[PathIsDirectoryException](storage.getFileMetadata(dir.getAbsolutePath))
    }
  }

  test("the checksum is the etag of the file, quoted") {
    class EtagStatus(etag: String) extends FileStatus(1L, false, 1, 1L, 0L, new Path("/a"))
      with EtagSource {
      override def getEtag: String = etag
    }
    assert(FileChecksums.fromStatus(new EtagStatus("abc")) === Some("ETAG:\"abc\""))
    assert(FileChecksums.fromStatus(new EtagStatus("\"abc\"")) === Some("ETAG:\"abc\""))
    assert(FileChecksums.fromStatus(new EtagStatus("W/\"abc\"")) === Some("ETAG:W/\"abc\""))
    assert(FileChecksums.fromStatus(new EtagStatus("\"")) === Some("ETAG:\"\"\""))
    assert(FileChecksums.fromStatus(new EtagStatus("")) === None)
    assert(FileChecksums.fromStatus(new EtagStatus(null)) === None)
    assert(FileChecksums.fromStatus(new FileStatus()) === None)
  }

  test("content types are inferred from the first bytes, then from the name") {
    def bytes(values: Int*): Array[Byte] = values.map(_.toByte).toArray
    val ascii = (s: String) => s.getBytes(StandardCharsets.US_ASCII)
    val headers = Seq(
      ascii("%PDF-1.4") -> "application/pdf",
      bytes(0x89, 'P', 'N', 'G', 0x0D, 0x0A, 0x1A, 0x0A, 0) -> "image/png",
      bytes(0xFF, 0xD8, 0xFF, 0xE0) -> "image/jpeg",
      ascii("GIF89a") -> "image/gif",
      ascii("RIFF\u0000\u0000\u0000\u0000WEBPVP8 ") -> "image/webp",
      bytes('P', 'K', 3, 4) -> "application/zip",
      bytes('P', 'K', 5, 6) -> "application/zip",
      bytes(0x1F, 0x8B, 8) -> "application/gzip",
      ascii("{\"a\": 1}") -> "application/json",
      ascii("plain") -> "text/plain",
      ascii("<?xml version=\"1.0\"?><a/>") -> "application/xml")
    for ((header, expected) <- headers) {
      // The bytes win over the name.
      assert(ContentTypes.infer(header, Some("a.json")) === Some(expected))
    }
    val names = Seq(
      "a.PDF" -> "application/pdf", "dir.d/a.jpeg" -> "image/jpeg", "a.webp" -> "image/webp",
      "a.json" -> "application/json", "s3://b/a.txt" -> "text/plain", "a.gz" -> "application/gzip",
      "a.html" -> "text/html")
    for ((name, expected) <- names) {
      assert(ContentTypes.infer(bytes(0x80), Some(name)) === Some(expected))
    }
    assert(ContentTypes.infer(bytes(0x80), Some("dir.json/a")) === None)
    assert(ContentTypes.infer(bytes(0x68, 0xc3), None) === Some("text/plain"))
    assert(ContentTypes.infer(Array.emptyByteArray, None) === None)
  }

  test("the storage is the Hadoop one, found by ServiceLoader") {
    val providers = java.util.ServiceLoader.load(
      classOf[org.apache.spark.sql.internal.FileRefStorageProvider]).iterator()
    assert(providers.next().isInstanceOf[HadoopFileRefStorageProvider])
    assert(!providers.hasNext)
    // Without a SparkContext the configuration is made from the settings.
    assert(TaskContext.get() === null)
    assert(FileRefStorageScope.hadoopConf() !== null)
  }

  test("the spark-catalyst classes alone register no storage") {
    // The Spark Connect shell keeps spark-catalyst on its class path without spark-sql, so the
    // registration of the storage must come from spark-sql. Only the class path of spark-catalyst
    // is searched here; the test resources of this module are not on it.
    val catalyst = classOf[HadoopFileRefStorageProvider].getProtectionDomain.getCodeSource
    val registration = "META-INF/services/org.apache.spark.sql.internal.FileRefStorageProvider"
    Utils.tryWithResource(new URLClassLoader(Array(catalyst.getLocation), null)) { loader =>
      assert(loader.getResource(registration) === null)
    }
  }
}
