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

import java.io.{ByteArrayOutputStream, File, FileNotFoundException, IOException}
import java.net.URI
import java.nio.charset.StandardCharsets
import java.nio.file.Files

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{Abortable, EtagSource, FileAlreadyExistsException, FileStatus, FileSystem, FSDataOutputStream, Path, PathIsDirectoryException, RawLocalFileSystem, StreamCapabilities}

import org.apache.spark.SparkFunSuite

/**
 * Tests the metadata and the write of [[HadoopFileStorage]] on the local file system, and the ETag
 * checksums of [[FileChecksums]].
 */
class HadoopFileStorageWriteSuite extends SparkFunSuite {
  import HadoopFileStorageWriteSuite._

  private def storage: HadoopFileStorage = new HadoopFileStorage(new Configuration())

  private def read(file: File): String =
    new String(Files.readAllBytes(file.toPath), StandardCharsets.UTF_8)

  private def write(
      storage: FileStorageInterface,
      path: String,
      overwrite: Boolean,
      text: String): FileMetadata =
    storage.writeFile(path, overwrite)(_.write(text.getBytes(StandardCharsets.UTF_8)))

  test("the metadata of a file is its length, without a checksum on the local file system") {
    withTempDir { dir =>
      val file = new File(dir, "a.txt")
      Files.write(file.toPath, "0123456789".getBytes(StandardCharsets.UTF_8))
      assert(storage.getFileMetadata(file.getAbsolutePath) === FileMetadata(10L, None))
    }
  }

  test("the metadata of a directory and of a missing file are the Hadoop exceptions") {
    withTempDir { dir =>
      intercept[PathIsDirectoryException] {
        storage.getFileMetadata(dir.getAbsolutePath)
      }
      intercept[FileNotFoundException] {
        storage.getFileMetadata(new File(dir, "missing").getAbsolutePath)
      }
    }
  }

  test("a write creates the file and returns its metadata") {
    withTempDir { dir =>
      val path = new File(dir, "a.txt").getAbsolutePath
      assert(write(storage, path, overwrite = false, "hello") === FileMetadata(5L, None))
      assert(read(new File(path)) === "hello")
    }
  }

  test("a put-if-absent write keeps an existing file and fails") {
    withTempDir { dir =>
      val path = new File(dir, "a.txt").getAbsolutePath
      write(storage, path, overwrite = false, "first")
      intercept[FileAlreadyExistsException] {
        write(storage, path, overwrite = false, "second")
      }
      assert(read(new File(path)) === "first")
    }
  }

  test("an overwriting write replaces an existing file") {
    withTempDir { dir =>
      val path = new File(dir, "a.txt").getAbsolutePath
      write(storage, path, overwrite = false, "first")
      assert(write(storage, path, overwrite = true, "second") === FileMetadata(6L, None))
      assert(read(new File(path)) === "second")
    }
  }

  test("a failed write leaves no file behind") {
    withTempDir { dir =>
      val path = new File(dir, "a.txt").getAbsolutePath
      val e = intercept[IllegalStateException] {
        storage.writeFile(path, overwrite = false) { out =>
          out.write(1)
          throw new IllegalStateException("the write failed")
        }
      }
      assert(e.getMessage === "the write failed")
      assert(!new File(path).exists())
    }
  }

  test("an eager put-if-absent failure is cleaned up on the hdfs scheme") {
    val conf = new Configuration()
    conf.setClass("fs.hdfs.impl", classOf[EagerFileSystem], classOf[RawLocalFileSystem])
    conf.setBoolean("fs.hdfs.impl.disable.cache", true)
    val storage = new HadoopFileStorage(conf)
    withTempDir { dir =>
      val file = new File(dir, "failed.txt")
      val path = s"hdfs://test${file.getAbsolutePath}"
      val e = intercept[IOException] {
        storage.writeFile(path, overwrite = false) { out =>
          out.write(1)
          throw new IOException("write failed")
        }
      }
      assert(e.getMessage === "write failed")
      assert(!file.exists())
    }
  }

  test("a failed abortable overwrite does not publish or delete the old file") {
    withTempDir { dir =>
      val file = new File(dir, "abortable.txt")
      Files.write(file.toPath, Array[Byte](1))
      val failure = intercept[IOException] {
        bufferedStorage.writeFile(storagePath(file), overwrite = true) { out =>
          out.write(2)
          throw new IOException("write failed")
        }
      }
      assert(failure.getMessage === "write failed")
      assert(Files.readAllBytes(file.toPath).toSeq === Seq[Byte](1))
    }
  }

  test("a failed close preserves the old file or leaves no new file") {
    withTempDir { dir =>
      val storage = bufferedStorage
      val existing = new File(dir, "existing.close-fails")
      Files.write(existing.toPath, Array[Byte](1))
      val fresh = new File(dir, "new.close-fails")
      Seq(existing, fresh).foreach { file =>
        val failure = intercept[IOException] {
          storage.writeFile(storagePath(file), overwrite = file == existing)(_.write(2))
        }
        assert(failure.getMessage === "close failed")
      }
      assert(Files.readAllBytes(existing.toPath).toSeq === Seq[Byte](1))
      assert(dir.list().toSeq === Seq(existing.getName))
    }
  }

  test("a failed metadata lookup after close removes an eager put-if-absent file") {
    val conf = new Configuration()
    conf.setClass("fs.hdfs.impl", classOf[EagerFileSystem], classOf[RawLocalFileSystem])
    conf.setBoolean("fs.hdfs.impl.disable.cache", true)
    val storage = new HadoopFileStorage(conf)
    withTempDir { dir =>
      val file = new File(dir, "failed.status-fails")
      val e = intercept[IOException] {
        storage.writeFile(s"hdfs://test${file.getAbsolutePath}", overwrite = false)(_.write(1))
      }
      assert(e.getMessage === "status failed")
      // The complete file is removed, so a retry does not fail with FILE_ALREADY_EXISTS.
      assert(!file.exists())
    }
  }

  test("a failed metadata lookup after close keeps the file on other file systems") {
    withTempDir { dir =>
      val file = new File(dir, "kept.status-fails")
      val e = intercept[IOException] {
        bufferedStorage.writeFile(storagePath(file), overwrite = false)(_.write(1))
      }
      assert(e.getMessage === "status failed")
      assert(Files.readAllBytes(file.toPath).toSeq === Seq[Byte](1))
    }
  }

  test("a failed metadata lookup after close keeps the old file on an eager overwrite") {
    val conf = new Configuration()
    conf.setClass("fs.hdfs.impl", classOf[EagerFileSystem], classOf[RawLocalFileSystem])
    conf.setBoolean("fs.hdfs.impl.disable.cache", true)
    val storage = new HadoopFileStorage(conf)
    withTempDir { dir =>
      val file = new File(dir, "overwrite.status-fails")
      Files.write(file.toPath, Array[Byte](1))
      val e = intercept[IOException] {
        storage.writeFile(s"hdfs://test${file.getAbsolutePath}", overwrite = true)(_.write(2))
      }
      assert(e.getMessage === "status failed")
      assert(Files.readAllBytes(file.toPath).toSeq === Seq[Byte](2))
    }
  }

  test("a non-abortable conditional create can find a collision on close") {
    withTempDir { dir =>
      val file = new File(dir, "existing.non-abortable")
      Files.write(file.toPath, Array[Byte](1))
      intercept[FileAlreadyExistsException] {
        bufferedStorage.writeFile(storagePath(file), overwrite = false)(_.write(2))
      }
      assert(Files.readAllBytes(file.toPath).toSeq === Seq[Byte](1))
    }
  }

  test("the checksum of a file is its ETag, quoted, unless it is quoted already") {
    def status(etag: String): FileStatus =
      new FileStatus(1L, false, 1, 1L, 0L, new Path("/a")) with EtagSource {
        override def getEtag: String = etag
      }
    assert(FileChecksums.fromStatus(status("abc")) === Some("ETAG:\"abc\""))
    assert(FileChecksums.fromStatus(status("\"abc\"")) === Some("ETAG:\"abc\""))
    assert(FileChecksums.fromStatus(status("W/\"abc\"")) === Some("ETAG:W/\"abc\""))
    assert(FileChecksums.fromStatus(status("")) === None)
    assert(FileChecksums.fromStatus(status(null)) === None)
    assert(FileChecksums.fromStatus(new FileStatus(1L, false, 1, 1L, 0L, new Path("/a"))) === None)
  }
}

object HadoopFileStorageWriteSuite {
  private val Scheme = "bufferedlocal"

  private def bufferedStorage: HadoopFileStorage = {
    val conf = new Configuration()
    conf.setClass(s"fs.$Scheme.impl", classOf[BufferedFileSystem], classOf[RawLocalFileSystem])
    conf.setBoolean(s"fs.$Scheme.impl.disable.cache", true)
    new HadoopFileStorage(conf)
  }

  private def storagePath(file: File): String = s"$Scheme:${file.getAbsolutePath}"

  // Exercises the HDFS cleanup decision with an eager local create, without starting a NameNode.
  // A destination whose name ends with `.status-fails` has a metadata lookup that fails after the
  // file is created, as a file system does when the file is not visible to a lookup.
  class EagerFileSystem extends RawLocalFileSystem {
    override def getUri: URI = URI.create("hdfs://test/")

    override def create(path: Path, overwrite: Boolean): FSDataOutputStream =
      FileSystem.getLocal(getConf).getRawFileSystem.create(new Path(path.toUri.getPath), overwrite)

    override def delete(path: Path, recursive: Boolean): Boolean =
      FileSystem.getLocal(getConf).getRawFileSystem.delete(new Path(path.toUri.getPath), recursive)

    override def getFileStatus(path: Path): FileStatus = {
      if (path.getName.endsWith(".status-fails")) throw new IOException("status failed")
      super.getFileStatus(path)
    }
  }

  // Models connectors that publish or check for a collision only on close, without requiring an
  // object store. The destination name selects an injected close failure, a non-abortable stream
  // or a failing metadata lookup, as in EagerFileSystem.
  class BufferedFileSystem extends RawLocalFileSystem {
    override def getUri: URI = URI.create(s"$Scheme:///")

    override def getFileStatus(path: Path): FileStatus = {
      if (path.getName.endsWith(".status-fails")) throw new IOException("status failed")
      super.getFileStatus(path)
    }

    override def create(path: Path, overwrite: Boolean): FSDataOutputStream = {
      val buffer = new ByteArrayOutputStream()
      val file = pathToFile(path).toPath
      new FSDataOutputStream(buffer, null) {
        override def hasCapability(capability: String): Boolean =
          capability == StreamCapabilities.ABORTABLE_STREAM &&
            !path.getName.endsWith(".non-abortable")

        override def abort(): Abortable.AbortableResult = {
          buffer.reset()
          new Abortable.AbortableResult {
            override def alreadyClosed(): Boolean = false
            override def anyCleanupException(): IOException = null
          }
        }

        override def close(): Unit = {
          if (path.getName.endsWith(".close-fails")) throw new IOException("close failed")
          if (!overwrite && Files.exists(file)) throw new FileAlreadyExistsException(path.toString)
          Files.write(file, buffer.toByteArray)
        }
      }
    }
  }
}
