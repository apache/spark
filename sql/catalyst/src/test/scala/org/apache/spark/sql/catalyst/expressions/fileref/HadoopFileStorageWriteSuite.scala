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

import java.io.{File, FileNotFoundException}
import java.nio.charset.StandardCharsets
import java.nio.file.Files

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{EtagSource, FileAlreadyExistsException, FileStatus, Path, PathIsDirectoryException}

import org.apache.spark.SparkFunSuite

/**
 * Tests the metadata and the write of [[HadoopFileStorage]] on the local file system, and the ETag
 * checksums of [[FileChecksums]].
 */
class HadoopFileStorageWriteSuite extends SparkFunSuite {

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
