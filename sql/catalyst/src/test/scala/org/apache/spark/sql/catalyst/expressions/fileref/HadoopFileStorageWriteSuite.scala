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

import java.io.{ByteArrayOutputStream, File, IOException}
import java.net.URI
import java.nio.file.Files

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{Abortable, FileAlreadyExistsException, FileStatus, FileSystem, FSDataOutputStream, Path, RawLocalFileSystem, StreamCapabilities}

import org.apache.spark.SparkFunSuite

/** Tests of what a failed [[HadoopFileStorage.writeFile]] leaves at its destination. */
class HadoopFileStorageWriteSuite extends SparkFunSuite {
  import HadoopFileStorageWriteSuite._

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
      // The complete file is removed, so a retry does not find DESTINATION_EXISTS.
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

  test("a failed metadata lookup after close does not delete the file of an eager overwrite") {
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
