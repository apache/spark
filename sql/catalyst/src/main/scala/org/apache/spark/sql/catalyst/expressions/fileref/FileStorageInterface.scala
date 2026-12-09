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

import java.io.{Closeable, EOFException, FileNotFoundException, IOException}
import java.nio.file.AccessDeniedException

import scala.util.control.NonFatal

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.hadoop.security.AccessControlException

import org.apache.spark.SparkRuntimeException
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.unsafe.array.ByteArrayMethods
import org.apache.spark.util.Utils

/**
 * The storage layer that reads the bytes a FILE value refers to. It sees paths, not FILE values:
 * [[FileContentReader]] decides which bytes a value stands for and asks this interface for the
 * ones that live in storage.
 *
 * An instance is not thread safe. The caller that creates it closes it, as
 * [[LoadFileContent]] does at the end of its task.
 */
trait FileStorageInterface extends Closeable {

  /**
   * Reads a byte range of the file at `path` into memory.
   *
   * `size` and `offset` select the range `[offset, offset + size)`. An absent `offset` is 0.
   * `size` is required whenever `offset` is greater than 0; an absent `size` reads the whole file.
   * The result never exceeds `min(maxBytes, ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH)` bytes,
   * the largest byte array the engine supports, otherwise the read fails before any byte is
   * read into memory.
   *
   * A range that starts at the beginning of the file and is longer than the file fails with
   * `SHORT_READ`, as the stream ends before it, without a look at the length of the file. A range
   * that starts after the beginning is checked against the length of the file first and fails
   * with `INVALID_BYTE_RANGE`.
   *
   * Fails with a `LOAD_FILE_ERROR` error condition.
   */
  def getFileContent(
      path: String,
      maxBytes: Long,
      size: Option[Long],
      offset: Option[Long]): Array[Byte]

  override def close(): Unit = {}
}

object FileStorageInterface {

  /**
   * Creates the storage that reads through the Hadoop FileSystem configured for the path, with
   * the given Hadoop configuration, as for any other read of Spark.
   */
  def get(conf: SQLConf, hadoopConf: Configuration): FileStorageInterface =
    new HadoopFileStorage(hadoopConf)
}

/**
 * Reads files through the Hadoop FileSystem API. The FileSystem is found by the scheme of the
 * path, `fs.<scheme>.impl` and the credentials come from the Hadoop configuration, and a path
 * without a scheme resolves against the default file system.
 */
class HadoopFileStorage(hadoopConf: Configuration) extends FileStorageInterface {

  override def getFileContent(
      path: String,
      maxBytes: Long,
      size: Option[Long],
      offset: Option[Long]): Array[Byte] = {
    val limit = math.min(maxBytes, ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH.toLong)
    try {
      val hadoopPath = new Path(path)
      val fs = hadoopPath.getFileSystem(hadoopConf)
      val start = offset.getOrElse(0L)
      size match {
        case None if start != 0L =>
          throw QueryExecutionErrors.loadFileContentOffsetWithoutSizeError(start)
        case None => readWholeFile(fs, hadoopPath, path, limit)
        case Some(length) => readRange(fs, hadoopPath, path, start, length, limit)
      }
    } catch {
      case e: SparkRuntimeException => throw e
      case e: FileNotFoundException =>
        // A local file system reports a directory that is opened as a file that is not found.
        if (isDirectory(path)) {
          throw QueryExecutionErrors.loadFileContentFailedToReadError(
            path, new IOException(s"$path is a directory"))
        }
        throw QueryExecutionErrors.loadFileContentNotExistsError(path, e)
      case e @ (_: AccessDeniedException | _: AccessControlException) =>
        throw QueryExecutionErrors.loadFileContentReadUnauthorizedError(path, e)
      case NonFatal(e) =>
        throw QueryExecutionErrors.loadFileContentFailedToReadError(path, e)
    }
  }

  private def isDirectory(path: String): Boolean = {
    try {
      val hadoopPath = new Path(path)
      hadoopPath.getFileSystem(hadoopConf).getFileStatus(hadoopPath).isDirectory
    } catch {
      case NonFatal(_) => false
    }
  }

  private def readWholeFile(fs: FileSystem, hadoopPath: Path, path: String, limit: Long) = {
    val status = fs.getFileStatus(hadoopPath)
    if (status.isDirectory) {
      throw new IOException(s"$path is a directory")
    }
    val fileLength = status.getLen
    if (fileLength > limit) {
      throw QueryExecutionErrors.loadFileContentTooLargeError(path, fileLength, limit)
    }
    readFrom(fs, hadoopPath, path, 0L, fileLength)
  }

  private def readRange(
      fs: FileSystem,
      hadoopPath: Path,
      path: String,
      start: Long,
      length: Long,
      limit: Long): Array[Byte] = {
    if (start < 0 || length < 0) {
      throw QueryExecutionErrors.loadFileContentInvalidByteRangeError(
        path, start, length, fs.getFileStatus(hadoopPath).getLen)
    }
    if (length > limit) {
      throw QueryExecutionErrors.loadFileContentTooLargeError(path, length, limit)
    }
    if (start > 0) {
      // The range must lie inside the file, so that a wrong `size` cannot make us allocate memory
      // for bytes the file does not have.
      val fileLength = fs.getFileStatus(hadoopPath).getLen
      if (start > fileLength || length > fileLength - start) {
        throw QueryExecutionErrors.loadFileContentInvalidByteRangeError(
          path, start, length, fileLength)
      }
    }
    readFrom(fs, hadoopPath, path, start, length)
  }

  // Reads up to `length` bytes at `start`, and fails if the file has fewer. `length` is at most
  // the limit, so it fits an Int. The array grows with the bytes that are actually read.
  private def readFrom(
      fs: FileSystem,
      hadoopPath: Path,
      path: String,
      start: Long,
      length: Long): Array[Byte] = {
    Utils.tryWithResource(fs.open(hadoopPath)) { in =>
      if (start > 0) {
        try in.seek(start) catch {
          case _: EOFException => // Seeking past the end reads nothing, reported below.
        }
      }
      val bytes = in.readNBytes(length.toInt)
      if (bytes.length < length) {
        throw QueryExecutionErrors.loadFileContentShortReadError(
          path, start, length, bytes.length.toLong)
      }
      bytes
    }
  }
}
