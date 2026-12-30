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

import java.io.{Closeable, EOFException, FileNotFoundException, InputStream, IOException, OutputStream}
import java.nio.file.AccessDeniedException

import scala.util.control.NonFatal

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{EtagSource, FileStatus, FileSystem, FSDataInputStream, LocalFileSystem, Path, PathIsDirectoryException, RawLocalFileSystem, StreamCapabilities}
import org.apache.hadoop.fs.Options.OpenFileOptions.{FS_OPTION_OPENFILE_SPLIT_END, FS_OPTION_OPENFILE_SPLIT_START}
import org.apache.hadoop.security.AccessControlException
import org.apache.hadoop.util.functional.FutureIO

import org.apache.spark.SparkRuntimeException
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.unsafe.array.ByteArrayMethods
import org.apache.spark.util.Utils

/**
 * The bytes of a file that a read asks for. [[FileContentReader]] builds it from the fields of a
 * FILE value and checks them, so that every storage gets a valid request.
 */
sealed trait FileByteRequest

object FileByteRequest {

  /** All the bytes of the file. */
  case object WholeFile extends FileByteRequest

  /** The bytes in `[offset, offset + length)`. Neither `offset` nor `length` is negative. */
  case class ByteRange(offset: Long, length: Long) extends FileByteRequest
}

/** What storage reports about a file: its length and, when it has one, an integrity token. */
case class FileMetadata(size: Long, checksum: Option[String])

/**
 * The storage layer that reads the bytes a FILE value refers to, looks up file metadata and
 * writes files. It sees paths, not FILE values: [[FileContentReader]] decides which bytes a value
 * stands for and asks this interface for the ones that live in storage.
 *
 * An instance is not thread safe. A [[FileStorageExpression]] closes an instance that it creates
 * in a task when the task completes, and never closes one that it creates outside a task, for an
 * expression that the driver evaluates while a query runs, so an implementation must not depend
 * on close() to release what it holds.
 */
trait FileStorageInterface extends Closeable {

  /**
   * Reads the bytes of the file at `path` that `request` asks for into memory.
   *
   * The result never exceeds `min(maxBytes, ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH)` bytes,
   * the largest byte array the engine supports, otherwise the read fails before any byte is
   * read into memory. The limit applies to the bytes the request asks for: the length of a range,
   * or the length of the file for the whole file.
   *
   * A range that starts at the beginning of the file and is longer than the file fails with
   * `SHORT_READ`, as the stream ends before it, without a look at the length of the file. A range
   * that starts after the beginning is checked against the length of the file first and fails
   * with `INVALID_BYTE_RANGE`. A file that ends before the range, because it changed since its
   * length was looked up, fails with `SHORT_READ` too, and never returns bytes from another
   * position.
   *
   * Fails with a `LOAD_FILE_ERROR` error condition.
   */
  def getFileContent(path: String, maxBytes: Long, request: FileByteRequest): Array[Byte]

  /**
   * Opens a stream of the bytes of the file at `path` that `request` asks for. Unlike
   * [[getFileContent]] it does not bound their number by a configured maximum; the stream is
   * bounded to the file length or range determined when it is opened. It checks what it can before
   * the stream is returned, as [[getFileContent]] does, and fails with `SHORT_READ` when the file
   * ends before that length. Fails with a `LOAD_FILE_ERROR` error condition, except for the I/O
   * failures of reading the stream, which it throws as they are.
   */
  def openFileContent(path: String, request: FileByteRequest): InputStream

  /**
   * The metadata of the file at `path`. Throws the Hadoop FileSystem exceptions unmapped:
   * FileNotFoundException for a missing file, AccessDeniedException / AccessControlException
   * for a refused lookup, and PathIsDirectoryException for a directory; a path that Hadoop cannot
   * parse, such as the empty string, throws InvalidFilePathException. Callers map them to their
   * own error conditions.
   */
  def getFileMetadata(path: String): FileMetadata

  /**
   * Writes a file at `path` with `write` and returns its metadata. With `overwrite` false the
   * write is put-if-absent where the file system checks for an existing file and creates the new
   * one in one atomic step, as the Hadoop FileSystem specification expects and HDFS does: an
   * existing file is kept and FileAlreadyExistsException is thrown. An object store that publishes
   * a file only when its stream is closed, such as S3A, can let two overlapping put-if-absent
   * writes of one path both succeed, the one closed later replacing the other's file, and whether
   * it detects an existing file depends on its connector and settings.
   *
   * On failure before the stream is closed, an abortable stream is aborted. With non-abortable
   * streams, failed put-if-absent writes are removed on HDFS and the built-in local file systems
   * on a best-effort basis. A failure of the metadata lookup after the stream is closed is handled
   * the same way, since the file is complete and can no longer be aborted; on other file systems
   * the file stays. Other writes may leave partial content, and writes may be visible before they
   * finish. Exceptions are thrown unmapped, as for getFileMetadata.
   */
  def writeFile(path: String, overwrite: Boolean)(write: OutputStream => Unit): FileMetadata

  override def close(): Unit = {}
}

object FileStorageInterface {

  /**
   * Creates the storage that reads and writes through the Hadoop FileSystem configured for the
   * path, with the given Hadoop configuration, as for any other read or write of Spark. `conf` is
   * the SQL configuration of the caller, for a storage that is chosen or configured by a SQL
   * setting; the Hadoop storage does not use it.
   */
  def get(conf: SQLConf, hadoopConf: Configuration): FileStorageInterface =
    new HadoopFileStorage(hadoopConf)
}

/** The checksums of files, in the `<algorithm>:<digest>` form of the `checksum` of a FILE. */
object FileChecksums {

  /**
   * The `ETAG` checksum of the file of `status`, when its file system reports an etag through
   * [[EtagSource]]; None otherwise. An etag that is already quoted (`"..."`) or weak (`W/"..."`)
   * is kept, and any other is put in double quotes, so that a store whose listings strip the
   * quotes gives the same checksum as its lookups.
   */
  def fromStatus(status: FileStatus): Option[String] = status match {
    case s: EtagSource =>
      Option(s.getEtag).filter(_.nonEmpty).map { etag =>
        if (isQuoted(etag) || (etag.startsWith("W/") && isQuoted(etag.substring(2)))) {
          "ETAG:" + etag
        } else {
          "ETAG:\"" + etag + "\""
        }
      }
    case _ => None
  }

  private def isQuoted(etag: String): Boolean =
    etag.length >= 2 && etag.head == '"' && etag.last == '"'
}

private[fileref] class FileIsDirectoryException(path: String)
  extends IOException(s"$path is a directory")

private[fileref] class InvalidFilePathException(cause: IllegalArgumentException)
  extends IllegalArgumentException(cause.getMessage, cause)

/**
 * Reads and writes files through the Hadoop FileSystem API. The FileSystem is found by the scheme
 * of the path, `fs.<scheme>.impl` and the credentials come from the Hadoop configuration, and a
 * path without a scheme resolves against the default file system.
 */
class HadoopFileStorage(hadoopConf: Configuration) extends FileStorageInterface {

  override def getFileContent(
      path: String,
      maxBytes: Long,
      request: FileByteRequest): Array[Byte] = {
    val limit = math.min(maxBytes, ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH.toLong)
    withReadErrors(path) {
      val (fs, hadoopPath) = resolve(path)
      request match {
        case FileByteRequest.WholeFile => readWholeFile(fs, hadoopPath, path, limit)
        case FileByteRequest.ByteRange(offset, length) =>
          readRange(fs, hadoopPath, path, offset, length, limit)
      }
    }
  }

  override def openFileContent(path: String, request: FileByteRequest): InputStream = {
    withReadErrors(path) {
      val (fs, hadoopPath) = resolve(path)
      request match {
        case FileByteRequest.WholeFile =>
          val status = getFileStatus(fs, hadoopPath, path)
          val length = status.getLen
          val in = openAt(fs, hadoopPath, path, 0L, length, Some(status), isRange = false)
          new RangeInputStream(in, path, 0L, length)
        case FileByteRequest.ByteRange(start, length) =>
          val status = if (start > 0) Some(checkedRangeStatus(fs, hadoopPath, path, start, length))
            else None
          val in = openAt(fs, hadoopPath, path, start, length, status, isRange = true)
          new RangeInputStream(in, path, start, length)
      }
    }
  }

  override def writeFile(path: String, overwrite: Boolean)(
      write: OutputStream => Unit): FileMetadata = {
    val hadoopPath = new Path(path)
    val fs = hadoopPath.getFileSystem(hadoopConf)
    // HDFS and the built-in local file systems check for a conflict at create time. Do not
    // delete on overwrite or elsewhere: the path might hold an old or competing upload.
    val createsEagerly = fs.getUri.getScheme == "hdfs" ||
      fs.getClass == classOf[LocalFileSystem] || fs.getClass == classOf[RawLocalFileSystem]
    val out = fs.create(hadoopPath, overwrite)
    var closing = false
    var closed = false
    try {
      write(out)
      closing = true
      out.close()
      closed = true
      getFileMetadata(path)
    } catch {
      case e: Throwable =>
        if (closed) {
          // The file is complete, so it cannot be aborted any more. Only a put-if-absent file
          // that the create checked for is removed; the others stay.
          if (!overwrite && createsEagerly) {
            try fs.delete(hadoopPath, false) catch { case NonFatal(_) => }
          }
        } else if (out.hasCapability(StreamCapabilities.ABORTABLE_STREAM)) {
          // Closing can publish an incomplete upload. Aborting discards it instead.
          try out.abort() catch { case NonFatal(_) => }
        } else {
          if (!closing) {
            try out.close() catch { case NonFatal(_) => }
          }
          if (!overwrite && createsEagerly) {
            try fs.delete(hadoopPath, false) catch { case NonFatal(_) => }
          }
        }
        throw e
    }
  }

  // TODO: whether the uri of a FILE value is an encoded URI or a Hadoop path string is left to
  // the FILE specification (SPARK-59132). Until then the uri is passed to `Path` as it is,
  // without decoding percent-escapes, so `file:/data/Q1%20report.pdf` names a file called
  // `Q1%20report.pdf`.
  private def resolve(path: String): (FileSystem, Path) = {
    val hadoopPath = try new Path(path) catch {
      case e: IllegalArgumentException =>
        throw QueryExecutionErrors.loadFileContentFailedToReadError(
          path, new InvalidFilePathException(e))
    }
    (hadoopPath.getFileSystem(hadoopConf), hadoopPath)
  }

  // Maps the failures of a read of `path` to `LOAD_FILE_ERROR` error conditions.
  private def withReadErrors[T](path: String)(read: => T): T = {
    try {
      read
    } catch {
      case e: SparkRuntimeException => throw e
      case e: FileNotFoundException =>
        // Any open or read can get here: the open of a range from the start, which looks up no
        // status, and also the open of a file that was deleted after its status was read, or of
        // one that a store opens lazily. A local file system reports a directory, or a file that
        // the process may not read, as not found. So the status decides: only a path that has
        // none does not exist.
        val status = try statusOf(path) catch {
          case denied @ (_: AccessDeniedException | _: AccessControlException) =>
            throw QueryExecutionErrors.loadFileContentReadUnauthorizedError(path, denied)
          case NonFatal(other) =>
            throw QueryExecutionErrors.loadFileContentFailedToReadError(path, other)
        }
        status match {
          case Some(s) if s.isDirectory =>
            throw QueryExecutionErrors.loadFileContentFailedToReadError(
              path, new FileIsDirectoryException(path))
          case Some(_) =>
            // An existing file's FileNotFoundException can mean permission denied, but a
            // connector may also use it for a temporary failure. Do not assume it is repeatable.
            throw QueryExecutionErrors.loadFileContentFailedToReadError(path, e)
          case None =>
            throw QueryExecutionErrors.loadFileContentNotExistsError(path, e)
        }
      case e @ (_: AccessDeniedException | _: AccessControlException) =>
        throw QueryExecutionErrors.loadFileContentReadUnauthorizedError(path, e)
      case NonFatal(e) =>
        throw QueryExecutionErrors.loadFileContentFailedToReadError(path, e)
    }
  }

  override def getFileMetadata(path: String): FileMetadata = {
    val hadoopPath = try new Path(path) catch {
      case e: IllegalArgumentException => throw new InvalidFilePathException(e)
    }
    val status = hadoopPath.getFileSystem(hadoopConf).getFileStatus(hadoopPath)
    if (status.isDirectory) {
      throw new PathIsDirectoryException(path)
    }
    FileMetadata(status.getLen, FileChecksums.fromStatus(status))
  }

  override def writeFile(path: String, overwrite: Boolean)(
      write: OutputStream => Unit): FileMetadata = {
    val hadoopPath = new Path(path)
    val fs = hadoopPath.getFileSystem(hadoopConf)
    // HDFS and the built-in local file systems check for a conflict at create time. Do not
    // delete on overwrite or elsewhere: the path might hold an old or competing upload.
    val createsEagerly = fs.getUri.getScheme == "hdfs" ||
      fs.getClass == classOf[LocalFileSystem] || fs.getClass == classOf[RawLocalFileSystem]
    val out = fs.create(hadoopPath, overwrite)
    var closing = false
    var closed = false
    try {
      write(out)
      closing = true
      out.close()
      closed = true
      getFileMetadata(path)
    } catch {
      case e: Throwable =>
        if (closed) {
          // The file is complete, so it cannot be aborted any more. Only a put-if-absent file
          // that the create checked for is removed; the others stay.
          if (!overwrite && createsEagerly) {
            try fs.delete(hadoopPath, false) catch { case NonFatal(_) => }
          }
        } else if (out.hasCapability(StreamCapabilities.ABORTABLE_STREAM)) {
          // Closing can publish an incomplete upload. Aborting discards it instead.
          try out.abort() catch { case NonFatal(_) => }
        } else {
          if (!closing) {
            try out.close() catch { case NonFatal(_) => }
          }
          if (!overwrite && createsEagerly) {
            try fs.delete(hadoopPath, false) catch { case NonFatal(_) => }
          }
        }
        throw e
    }
  }

  // The status of `path`, or None only when the lookup finds no file. Other failures must not
  // turn a transient status lookup into a missing file.
  private def statusOf(path: String): Option[FileStatus] = {
    try {
      val hadoopPath = new Path(path)
      Some(hadoopPath.getFileSystem(hadoopConf).getFileStatus(hadoopPath))
    } catch {
      case _: FileNotFoundException => None
    }
  }

  // The status of the file, which is not a directory. A missing file fails here with
  // `FILE_NOT_EXISTS`, without a second lookup to tell it from a directory.
  private def getFileStatus(fs: FileSystem, hadoopPath: Path, path: String): FileStatus = {
    val status = try fs.getFileStatus(hadoopPath) catch {
      case e: FileNotFoundException =>
        throw QueryExecutionErrors.loadFileContentNotExistsError(path, e)
    }
    if (status.isDirectory) {
      throw new FileIsDirectoryException(path)
    }
    status
  }

  private def readWholeFile(
      fs: FileSystem,
      hadoopPath: Path,
      path: String,
      limit: Long): Array[Byte] = {
    val status = getFileStatus(fs, hadoopPath, path)
    val fileLength = status.getLen
    if (fileLength > limit) {
      throw QueryExecutionErrors.loadFileContentTooLargeError(path, fileLength, limit)
    }
    readFrom(fs, hadoopPath, path, 0L, fileLength, Some(status), isRange = false)
  }

  private def readRange(
      fs: FileSystem,
      hadoopPath: Path,
      path: String,
      start: Long,
      length: Long,
      limit: Long): Array[Byte] = {
    if (length > limit) {
      throw QueryExecutionErrors.loadFileContentTooLargeError(path, length, limit)
    }
    if (start > 0) {
      // The range must lie inside the file, so that a wrong `size` cannot make us allocate memory
      // for bytes the file does not have.
      val status = checkedRangeStatus(fs, hadoopPath, path, start, length)
      readFrom(fs, hadoopPath, path, start, length, Some(status), isRange = true)
    } else {
      // The length of the file is not checked, so that a range that ends beyond it fails with
      // `SHORT_READ` when the stream ends.
      readFrom(fs, hadoopPath, path, start, length, None, isRange = true)
    }
  }

  // The status of the file, after checking that the range that starts after the beginning of the
  // file lies inside it.
  private def checkedRangeStatus(
      fs: FileSystem,
      hadoopPath: Path,
      path: String,
      start: Long,
      length: Long): FileStatus = {
    val status = getFileStatus(fs, hadoopPath, path)
    val fileLength = status.getLen
    if (start > fileLength || length > fileLength - start) {
      throw QueryExecutionErrors.loadFileContentInvalidByteRangeError(
        path, start, length, fileLength)
    }
    status
  }

  // Reads `length` bytes at `start`, and fails if the file has fewer. `length` is at most the
  // limit, so it fits an Int. When the status of the file is given, `length` has been checked
  // against it, so the array is allocated once. Otherwise `length` may be forged, and the array
  // grows with the bytes that are actually read.
  private def readFrom(
      fs: FileSystem,
      hadoopPath: Path,
      path: String,
      start: Long,
      length: Long,
      status: Option[FileStatus],
      isRange: Boolean): Array[Byte] = {
    Utils.tryWithResource(openAt(fs, hadoopPath, path, start, length, status, isRange)) { in =>
      if (status.isDefined) {
        val array = new Array[Byte](length.toInt)
        val count = in.readNBytes(array, 0, array.length)
        if (count < array.length) {
          throw QueryExecutionErrors.loadFileContentShortReadError(
            path, start, length, count.toLong)
        }
        array
      } else {
        val bytes = in.readNBytes(length.toInt)
        if (bytes.length < length) {
          throw QueryExecutionErrors.loadFileContentShortReadError(
            path, start, length, bytes.length.toLong)
        }
        bytes
      }
    }
  }

  // Opens the file at `start`. A range is declared to the file system as the split to read, as
  // `HadoopLineRecordReader` declares its split, so that a connector can fetch only those bytes.
  // A connector that ignores the options is unaffected.
  private def openAt(
      fs: FileSystem,
      hadoopPath: Path,
      path: String,
      start: Long,
      length: Long,
      status: Option[FileStatus],
      isRange: Boolean): FSDataInputStream = {
    val builder = fs.openFile(hadoopPath)
    status.foreach(builder.withFileStatus)
    if (isRange) {
      builder.optLong(FS_OPTION_OPENFILE_SPLIT_START, start)
      builder.optLong(FS_OPTION_OPENFILE_SPLIT_END, start + length)
    }
    val stream = FutureIO.awaitFuture(builder.build())
    if (start > 0 && length > 0) {
      try stream.seek(start) catch {
        // The position after a failed seek is not specified, so the stream is not read from it.
        // The file ended before `start`, for example because it shrank since its status was
        // read, so none of the range is there.
        case _: EOFException =>
          Utils.closeQuietly(stream)
          throw QueryExecutionErrors.loadFileContentShortReadError(path, start, length, 0L)
        case NonFatal(e) =>
          Utils.closeQuietly(stream)
          throw e
      }
    }
    stream
  }
}

/**
 * The `length` bytes of a range that `in` is positioned at, which fails with `SHORT_READ` when
 * `in` ends before them.
 */
private class RangeInputStream(in: InputStream, path: String, start: Long, length: Long)
  extends InputStream {

  private var remaining = length

  override def read(): Int = {
    if (remaining == 0) {
      -1
    } else {
      val b = in.read()
      if (b < 0) throw shortRead()
      remaining -= 1
      b
    }
  }

  override def read(buffer: Array[Byte], offset: Int, len: Int): Int = {
    java.util.Objects.checkFromIndexSize(offset, len, buffer.length)
    if (len == 0) {
      0
    } else if (remaining == 0) {
      -1
    } else {
      val count = in.read(buffer, offset, math.min(len.toLong, remaining).toInt)
      if (count < 0) throw shortRead()
      remaining -= count
      count
    }
  }

  override def available(): Int = math.min(in.available().toLong, remaining).toInt

  override def close(): Unit = in.close()

  private def shortRead(): Throwable =
    QueryExecutionErrors.loadFileContentShortReadError(path, start, length, length - remaining)
}
