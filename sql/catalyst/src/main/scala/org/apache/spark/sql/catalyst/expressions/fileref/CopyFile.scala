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

import java.io.IOException

import org.apache.spark.SparkRuntimeException
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.{ExpressionBuilder, TypeCheckResult}
import org.apache.spark.sql.catalyst.expressions.{Expression, ExpressionDescription, Literal}
import org.apache.spark.sql.catalyst.plans.logical.{FunctionSignature, InputParameter}
import org.apache.spark.sql.catalyst.trees.TreePattern.{COPY_FILE, TreePattern}
import org.apache.spark.sql.catalyst.util.TypeUtils
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataType, FileType, NullType, StringType}
import org.apache.spark.util.SerializableConfiguration

/**
 * Copies the bytes of a FILE value to a destination path and returns the FILE value of the copy.
 * The bytes are the inline bytes of the value, or else the bytes of its range in the file, read
 * as [[FileContentReader]] reads them, so that the copy is limited by
 * `spark.sql.fileType.maxBytesToRead`.
 * The source is read into memory before the destination is checked or written, even in "skip" or
 * "error" mode. This keeps source failures from being hidden by an existing destination. The
 * content type is that of the source when it is set, or else it is
 * inferred as for CREATE_FILE. See [[FileCreatingExpression]] for the rules of a write.
 *
 * A NULL file gives NULL, and a NULL destination fails with
 * `COPY_FILE_ILLEGAL_USAGE.DESTINATION_PATH_REQUIRED`.
 */
trait CopyFileBase extends FileCreatingExpression {

  def file: Expression

  def destination: Expression

  def ifFileExists: Expression

  /**
   * Whether a source that the file system reports as missing (`LOAD_FILE_ERROR.FILE_NOT_EXISTS`)
   * or as not readable by the caller (`LOAD_FILE_ERROR.READ_UNAUTHORIZED`) gives NULL instead of
   * an error, and nothing is written. It does not swallow every source error: a failed read, a
   * read over the byte limit and a value with no data are still errors, as are the destination
   * and the mode, which are checked before the source is read. A local file system can report
   * a denied open as not found. The read then finds the file in a status lookup and fails with
   * `LOAD_FILE_ERROR.FAILED_TO_READ_FILE`, which is not swallowed.
   */
  protected def swallowSourceErrors: Boolean

  override def children: Seq[Expression] = Seq(file, destination, ifFileExists)

  // The source is read at most this many bytes, as LoadFileContent reads it.
  @transient private lazy val maxBytes: Long =
    SQLConf.get.getConf(SQLConf.FILE_TYPE_MAX_BYTES_TO_READ)

  override def checkInputDataTypes(): TypeCheckResult = {
    def isString(dataType: DataType): Boolean = dataType.isInstanceOf[StringType] ||
      dataType == NullType
    def isFile(dataType: DataType): Boolean = dataType.isInstanceOf[FileType]
    val checks = Seq(
      checkArgument(file, 0, isFile, "FILE"),
      checkArgument(destination, 1, isString, "STRING"),
      checkArgument(ifFileExists, 2, isString, "STRING"))
    checks.find(_.isFailure).getOrElse(TypeCheckResult.TypeCheckSuccess)
  }

  override def eval(input: InternalRow): Any = {
    val sourceValue = file.eval(input)
    if (sourceValue == null) {
      return null
    }
    val destinationValue = destination.eval(input)
    if (destinationValue == null) {
      throw QueryExecutionErrors.copyFileDestinationRequiredError(prettyName)
    }
    val destinationPath = destinationValue.toString
    val mode = modeOf(ifFileExists.eval(input),
      QueryExecutionErrors.copyFileIfFileExistsModeError(prettyName, _))
    val source = sourceValue.asInstanceOf[InternalRow]
    readSource(source, destinationPath) match {
      case None => null
      case Some(bytes) =>
        val label = CopyFileBase.sourceLabel(source)
        val declared = CopyFileBase.contentTypeOf(source)
        val inferred = declared.orElse(ContentTypes.infer(
          bytes.take(FileCreatingExpression.HeaderBytes),
          FileCreatingExpression.fileName(destinationPath)))
        writeFile(destinationPath, mode, bytes, inferred,
          (path, e) => CopyFileBase.writeError(label, path, e))
    }
  }

  // The bytes of the source, or None for a missing source or a denied read when
  // swallowSourceErrors is set. Other failures of the source are errors of the copy.
  private def readSource(source: InternalRow, destinationPath: String): Option[Array[Byte]] = {
    try {
      Some(FileContentReader.read(source, storage, maxBytes))
    } catch {
      case e: SparkRuntimeException =>
        val label = CopyFileBase.sourceLabel(source)
        e.getCondition match {
          case "LOAD_FILE_ERROR.FILE_NOT_EXISTS" | "LOAD_FILE_ERROR.READ_UNAUTHORIZED"
              if swallowSourceErrors => None
          case "LOAD_FILE_ERROR.FILE_NOT_EXISTS" =>
            throw QueryExecutionErrors.copyFileFileNotExistsError(label, e)
          case "LOAD_FILE_ERROR.READ_UNAUTHORIZED" =>
            throw QueryExecutionErrors.copyFileReadUnauthorizedError(label, e)
          case "LOAD_FILE_ERROR.INVALID_FILE_REFERENCE" =>
            throw QueryExecutionErrors.copyFileNoUriError()
          case condition if condition.startsWith("LOAD_FILE_ERROR.") =>
            throw QueryExecutionErrors.copyFileFailedToCopyError(label, destinationPath, e)
          case _ => throw e
        }
    }
  }
}

object CopyFileBase {

  // The uri of the source, or null when it has none.
  private def uriOf(row: InternalRow): String =
    if (row.isNullAt(FileType.URI_INDEX)) null else row.getUTF8String(FileType.URI_INDEX).toString

  /** The source as a message names it: its uri, or the inline content when it has bytes inline. */
  private[fileref] def sourceLabel(row: InternalRow): String =
    if (!row.isNullAt(FileType.INLINE_INDEX)) "the inline content" else uriOf(row)

  /** The content type that the source sets, if it does. */
  private[fileref] def contentTypeOf(row: InternalRow): Option[String] =
    if (row.isNullAt(FileType.CONTENT_TYPE_INDEX)) None
    else Some(row.getUTF8String(FileType.CONTENT_TYPE_INDEX).toString)

  /** The error of a write of the copy to `path` from `source` that failed with `e`. */
  private[fileref] def writeError(source: String, path: String, e: Throwable): Throwable =
    e match {
      case _ if FileCreatingExpression.isAlreadyExists(e) =>
        QueryExecutionErrors.copyFileFileAlreadyExistsError(path)
      case _ if FileCreatingExpression.isAccessDenied(e) =>
        QueryExecutionErrors.copyFileWriteUnauthorizedError(path, e)
      case _: IOException | _: IllegalArgumentException =>
        QueryExecutionErrors.copyFileFailedToCopyError(source, path, e)
      case other => other
    }
}

/**
 * COPY_FILE: a source that is missing or unreadable is an error.
 */
case class CopyFile(
    file: Expression,
    destination: Expression,
    ifFileExists: Expression,
    hadoopConf: Option[Broadcast[SerializableConfiguration]] = None)
  extends CopyFileBase {

  override def prettyName: String = "copy_file"

  final override val nodePatterns: Seq[TreePattern] = Seq(COPY_FILE)

  override protected def swallowSourceErrors: Boolean = false

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): CopyFile =
    copy(file = newChildren(0), destination = newChildren(1), ifFileExists = newChildren(2))

  override def withHadoopConf(conf: Broadcast[SerializableConfiguration]): CopyFile =
    copy(hadoopConf = Some(conf))

  // Without the Hadoop configuration, which is noise in a plan.
  override def toString: String = s"$prettyName(${children.mkString(", ")})"

  override lazy val canonicalized: Expression = copy(
    file = file.canonicalized,
    destination = destination.canonicalized,
    ifFileExists = ifFileExists.canonicalized,
    hadoopConf = None)
}

/**
 * TRY_COPY_FILE returns NULL, without a write, when the file system reports the source file as
 * missing or access to it as denied. This holds in every mode, also when the destination exists.
 * Other source failures, a NULL destination, invalid modes and destination write failures remain
 * errors, including a denied open that a local file system reports as not found, which fails the
 * read.
 */
case class TryCopyFile(
    file: Expression,
    destination: Expression,
    ifFileExists: Expression,
    hadoopConf: Option[Broadcast[SerializableConfiguration]] = None)
  extends CopyFileBase {

  override def prettyName: String = "try_copy_file"

  final override val nodePatterns: Seq[TreePattern] = Seq(COPY_FILE)

  override protected def swallowSourceErrors: Boolean = true

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): TryCopyFile =
    copy(file = newChildren(0), destination = newChildren(1), ifFileExists = newChildren(2))

  override def withHadoopConf(conf: Broadcast[SerializableConfiguration]): TryCopyFile =
    copy(hadoopConf = Some(conf))

  // Without the Hadoop configuration, which is noise in a plan.
  override def toString: String = s"$prettyName(${children.mkString(", ")})"

  override lazy val canonicalized: Expression = copy(
    file = file.canonicalized,
    destination = destination.canonicalized,
    ifFileExists = ifFileExists.canonicalized,
    hadoopConf = None)
}

/**
 * Builds [[CopyFile]] or [[TryCopyFile]] from named or positional arguments. The destination is
 * optional in the signature, so that a call without it fails with the error of a NULL destination.
 */
trait CopyFileExpressionBuilderBase extends ExpressionBuilder {

  /** The copy expression that the arguments of the signature build. */
  protected def newExpression(
      file: Expression,
      destination: Expression,
      ifFileExists: Expression): CopyFileBase

  override def functionSignature: Option[FunctionSignature] = Some(
    FunctionSignature(Seq(
      InputParameter("file"),
      InputParameter("destination", default = Some(Literal.create(null, StringType))),
      InputParameter("if_file_exists", default = Some(Literal.create(null, StringType))))))

  override def build(funcName: String, expressions: Seq[Expression]): Expression = {
    TypeUtils.failIfFileTypeDisabled(FileType.external, SQLConf.get)
    newExpression(expressions(0), expressions(1), expressions(2))
  }
}

// scalastyle:off line.size.limit line.contains.tab
@ExpressionDescription(
  usage = "_FUNC_(file, destination [, if_file_exists]) - Copies the bytes of a FILE value to " +
    "destination, the path of a file, and returns a FILE value that refers to the copy. The " +
    "copy is written only by a statement that stores its result, such as INSERT or CREATE " +
    "TABLE AS SELECT, or by a streaming query regardless of its sink. Range partitioning " +
    "writes each file after sampling when possible and otherwise fails before writing. Task " +
    "retries, replayed micro-batches and repeated actions on an uncached foreachBatch input " +
    "can write a file again. The default mode fails if the file was already written.",
  arguments = """
    Arguments:
      * file - The FILE value to copy. Its inline bytes are copied, or else the bytes of its range in the file, which are read through the Hadoop configuration of the session and are limited by spark.sql.fileType.maxBytesToRead. It reads the source even if the destination already exists.
      * destination - The path of the file to write, the entire file path and not a directory. The returned URI is qualified by the file system used to write the file.
      * if_file_exists - (optional) What to do when a file already exists at destination, one of "error" (default), "overwrite" or "skip", case insensitive. "skip" keeps the existing file, whatever its content and without comparing it with the new content, and the FILE value refers to it with its size and checksum, and with a NULL content_type. "skip" writes the file when none exists.
  """,
  examples = """
    Examples:
      > CREATE TABLE copies (f FILE EXTERNAL) USING parquet;
      > INSERT INTO copies SELECT _FUNC_(create_file('hello, world', '/tmp/spark-examples/copy_file/hello.txt', 'overwrite'), '/tmp/spark-examples/copy_file/copy.txt', 'overwrite');
      > SELECT CAST(f AS STRING), f.size, f.content_type FROM copies;
       hello, world	12	text/plain
      > DROP TABLE copies;
  """,
  since = "4.5.0",
  group = "misc_funcs")
// scalastyle:on line.size.limit line.contains.tab
object CopyFileExpressionBuilder extends CopyFileExpressionBuilderBase {
  override protected def newExpression(
      file: Expression,
      destination: Expression,
      ifFileExists: Expression): CopyFileBase = CopyFile(file, destination, ifFileExists)
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(file, destination [, if_file_exists]) - Copies a FILE value like copy_file, and returns NULL, without a write, when the file system reports the source file as missing or access to it as denied. Like copy_file, it writes only in a statement that stores its result, such as INSERT or CREATE TABLE AS SELECT, or in a streaming query regardless of its sink. Other source failures, a NULL destination, an invalid if_file_exists mode and destination write failures are still errors, including a denied open that a local file system reports as not found, which is a failed read.
  """,
  arguments = """
    Arguments:
      * file - The FILE value to copy, as for copy_file.
      * destination - The path of the file to write, as for copy_file.
      * if_file_exists - (optional) What to do when a file already exists at destination, as for copy_file.
  """,
  examples = """
    Examples:
      > CREATE TABLE try_copies (f FILE EXTERNAL) USING parquet;
      > INSERT INTO try_copies SELECT _FUNC_(CAST(named_struct('uri', 'file:///no/such/dir/hello.txt', 'offset', CAST(NULL AS BIGINT), 'size', CAST(NULL AS BIGINT), 'content_type', CAST(NULL AS STRING), 'checksum', CAST(NULL AS STRING)) AS FILE), '/tmp/spark-examples/try_copy_file/copy.txt');
      > SELECT f IS NULL FROM try_copies;
       true
      > DROP TABLE try_copies;
  """,
  since = "4.5.0",
  group = "misc_funcs")
// scalastyle:on line.size.limit
object TryCopyFileExpressionBuilder extends CopyFileExpressionBuilderBase {
  override protected def newExpression(
      file: Expression,
      destination: Expression,
      ifFileExists: Expression): CopyFileBase = TryCopyFile(file, destination, ifFileExists)
}
