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

import java.nio.file.AccessDeniedException
import java.util.Locale

import scala.util.control.NonFatal

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileAlreadyExistsException, Path, PathIsDirectoryException}
import org.apache.hadoop.security.AccessControlException

import org.apache.spark.{SparkException, TaskContext}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.expressions.{Expression, GenericInternalRow}
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.errors.QueryErrorsBase
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BinaryType, DataType, FileType}
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.Utils

/**
 * The `if_file_exists` mode of a function that writes a file, which decides what a write does when
 * a file already exists at its destination. The names are the accepted values, in lower case.
 */
sealed trait IfFileExistsMode {
  def name: String
  override def toString: String = name
}

object IfFileExistsMode {

  /** Fails with the error of the existing file, which is the default. */
  case object Error extends IfFileExistsMode { val name = "error" }

  /** Replaces the existing file. Not retry safe, see [[FileCreatingExpression]]. */
  case object Overwrite extends IfFileExistsMode { val name = "overwrite" }

  /**
   * Keeps the existing file, whatever its content, and returns a reference to it with its size
   * and checksum, and no content type. The new content is not compared with it, and is not
   * written. It writes the file when none exists. A concurrent write of the same destination may
   * still be writing when the metadata is returned, so the size and checksum can be those of an
   * incomplete file. See [[FileStorageInterface.writeFile]] for the file systems that do not
   * detect an existing file or a concurrent write.
   */
  case object Skip extends IfFileExistsMode { val name = "skip" }

  /**
   * Parses `input`, case insensitively. An unknown value fails with the error that `invalid`
   * builds from it.
   */
  def parse(input: String, invalid: String => Throwable): IfFileExistsMode =
    input.toLowerCase(Locale.ROOT) match {
      case Error.name => Error
      case Overwrite.name => Overwrite
      case Skip.name => Skip
      case _ => throw invalid(input)
    }
}

/**
 * An expression that writes a file and returns the FILE value that refers to it, as CREATE_FILE,
 * COPY_FILE and TRY_COPY_FILE do. The file is written through the Hadoop FileSystem of its path,
 * with the Hadoop configuration of the session, which the analyzer binds.
 *
 * The result is not the same for two evaluations of the same row: each evaluation writes a file.
 * So the expression is non-deterministic and not foldable, and no planner evaluates it on the
 * driver while a query is planned; see [[LoadFileContent.readsFile]]. The optimizer does not
 * push it, and it is not used in a runtime filter. Range partitioning moves suitable writes above
 * sampling and rejects the remaining writes below a range exchange before they run. Writes in the
 * repeatedly evaluated inputs of Cartesian products and broadcast nested-loop outer joins are
 * rejected too. Task retries, micro-batch replays and repeated actions on an uncached foreachBatch
 * input can evaluate it again. The default mode can then fail because the file exists. "skip" keeps
 * the existing file; "overwrite" can replace a file that another attempt has already written.
 *
 * The destination is resolved using the writing task's file system. The file system controls
 * when the write becomes visible and whether a failed write can leave a partial destination. If
 * the file system reports an existing destination as a directory, it is a failed write rather than
 * an existing file that "skip" or "overwrite" could keep or replace.
 */
trait FileCreatingExpression
  extends FileStorageExpression with CodegenFallback with QueryErrorsBase {

  override def nullable: Boolean = true

  override lazy val deterministic: Boolean = false

  override def foldable: Boolean = false

  override def stateful: Boolean = true

  override def expensive: Boolean = true

  override def dataType: DataType = FileType.external

  @transient private lazy val fileSystemConf: Configuration =
    hadoopConf.map(_.value.value).getOrElse(LoadFileContent.fallbackHadoopConf())

  // Like LoadFileContent, close task-local storage when the task completes. Driver storage, for
  // example when a top-N collect evaluates its projection with the restriction off, is not closed.
  @transient protected lazy val storage: FileStorageInterface = {
    if (hadoopConf.isEmpty && Utils.isTesting && TaskContext.get() != null) {
      // The analyzer binds the configuration, so that a task never has to guess it.
      throw SparkException.internalError(s"A task evaluates $prettyName without the Hadoop " +
        "configuration of the session.")
    }
    val fileStorage = FileStorageInterface.get(SQLConf.get, fileSystemConf)
    Option(TaskContext.get()).foreach(_.addTaskCompletionListener[Unit](_ => fileStorage.close()))
    fileStorage
  }

  /** Writes the file and returns a reference using the same resolved destination as the write. */
  protected def writeFile(
      path: String,
      mode: IfFileExistsMode,
      content: Array[Byte],
      contentType: Option[String],
      failure: (String, Throwable) => Throwable): InternalRow = {
    try {
      val destination = new Path(path)
      val qualified = destination.getFileSystem(fileSystemConf).makeQualified(destination).toString
      val (metadata, skipped) = try {
        FileCreatingExpression.write(storage, qualified, mode, content)
      } catch {
        // A directory is not a file that "skip" or "overwrite" could keep or replace, so it is a
        // failed write, not the error of an existing file that suggests those modes.
        case e if FileCreatingExpression.isAlreadyExists(e) &&
            FileCreatingExpression.isDirectory(storage, qualified) =>
          throw new PathIsDirectoryException(qualified)
      }
      // Storage does not report the content type of a file that already existed.
      FileCreatingExpression.fileRow(qualified, metadata, if (skipped) None else contentType)
    } catch {
      case e: Throwable => throw failure(path, e)
    }
  }

  /** Checks that `child` has a type that `accepts`, as the argument at `index` of the function. */
  protected def checkArgument(
      child: Expression,
      index: Int,
      accepts: DataType => Boolean,
      requiredType: String): TypeCheckResult = {
    if (accepts(child.dataType)) {
      TypeCheckResult.TypeCheckSuccess
    } else {
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(index),
          "requiredType" -> requiredType,
          "inputSql" -> toSQLExpr(child),
          "inputType" -> toSQLType(child.dataType)))
    }
  }

  /** The bytes of a STRING or BINARY value. */
  protected def contentBytes(value: Any, dataType: DataType): Array[Byte] = dataType match {
    case BinaryType => value.asInstanceOf[Array[Byte]]
    case _ => value.asInstanceOf[UTF8String].getBytes
  }

  /** The `if_file_exists` mode of `value`, which is the default when it is NULL. */
  protected def modeOf(value: Any, invalid: String => Throwable): IfFileExistsMode =
    if (value == null) IfFileExistsMode.Error
    else IfFileExistsMode.parse(value.toString, invalid)
}

object FileCreatingExpression {

  // The number of leading bytes of a file that its content type is inferred from.
  private[fileref] val HeaderBytes = 8192

  /** The name of the file at `path`, the part after its last `/`, when there is one. */
  private[fileref] def fileName(path: String): Option[String] =
    Some(path.substring(path.lastIndexOf('/') + 1)).filter(_.nonEmpty)

  /**
   * The FILE value of a file at `uri` with `metadata`. The offset is NULL, as the file is the whole
   * file, and the inline bytes are not set.
   */
  private[fileref] def fileRow(
      uri: String,
      metadata: FileMetadata,
      contentType: Option[String]): InternalRow = {
    val row = new GenericInternalRow(FileType.FIELDS.length)
    row.update(FileType.URI_INDEX, UTF8String.fromString(uri))
    row.update(FileType.SIZE_INDEX, metadata.size)
    contentType.foreach(ct => row.update(FileType.CONTENT_TYPE_INDEX, UTF8String.fromString(ct)))
    metadata.checksum.foreach(c => row.update(FileType.CHECKSUM_INDEX, UTF8String.fromString(c)))
    row
  }

  /**
   * Writes `content` to `path` in `mode`. Returns the metadata of the file, and whether the file
   * already existed and was kept, which only "skip" does.
   */
  private[fileref] def write(
      storage: FileStorageInterface,
      path: String,
      mode: IfFileExistsMode,
      content: Array[Byte]): (FileMetadata, Boolean) = {
    def create(overwrite: Boolean): FileMetadata =
      storage.writeFile(path, overwrite)(out => out.write(content))
    mode match {
      case IfFileExistsMode.Overwrite => (create(overwrite = true), false)
      case IfFileExistsMode.Error => (create(overwrite = false), false)
      case IfFileExistsMode.Skip =>
        try {
          (create(overwrite = false), false)
        } catch {
          case e if isAlreadyExists(e) => (storage.getFileMetadata(path), true)
        }
    }
  }

  /** Whether `e` says that a file already exists at its path. */
  private[fileref] def isAlreadyExists(e: Throwable): Boolean = e match {
    case _: FileAlreadyExistsException | _: java.nio.file.FileAlreadyExistsException => true
    case _ => false
  }

  /** Whether `path` is a directory. A failed lookup is not a directory. */
  private[fileref] def isDirectory(storage: FileStorageInterface, path: String): Boolean = {
    try {
      storage.getFileMetadata(path)
      false
    } catch {
      case _: PathIsDirectoryException => true
      case NonFatal(_) => false
    }
  }

  /** Whether `e` says that the access to a file is denied. */
  private[fileref] def isAccessDenied(e: Throwable): Boolean = e match {
    case _: AccessDeniedException | _: AccessControlException => true
    case _ => false
  }
}
