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

import org.apache.spark.broadcast.Broadcast
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.{ExpressionBuilder, TypeCheckResult}
import org.apache.spark.sql.catalyst.expressions.{Expression, ExpressionDescription, Literal}
import org.apache.spark.sql.catalyst.plans.logical.{FunctionSignature, InputParameter}
import org.apache.spark.sql.catalyst.trees.TreePattern.{CREATE_FILE, TreePattern}
import org.apache.spark.sql.catalyst.util.TypeUtils
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BinaryType, DataType, FileType, NullType, StringType}
import org.apache.spark.util.SerializableConfiguration

/**
 * Writes string or binary content to a destination path and returns the FILE value of the file,
 * see [[FileCreatingExpression]] for the rules of a write. The content type is `content_type`, or
 * it is inferred from the content and the name of the file when it is NULL, see [[ContentTypes]].
 *
 * It returns NULL when the content is NULL, without a write. A NULL destination path fails with
 * `CREATE_FILE_ILLEGAL_USAGE.DESTINATION_PATH_REQUIRED`. The mode is read for each row.
 *
 * @param content the content of the file, a STRING or BINARY value
 * @param destinationPath the path of the file, a STRING value
 * @param ifFileExists the mode, a STRING value, or NULL for "error"
 * @param contentType the content type, a STRING value, or NULL to infer it
 * @param hadoopConf the Hadoop configuration of the session, see [[FileStorageExpression]]
 */
case class CreateFile(
    content: Expression,
    destinationPath: Expression,
    ifFileExists: Expression,
    contentType: Expression,
    hadoopConf: Option[Broadcast[SerializableConfiguration]] = None)
  extends FileCreatingExpression {

  override def children: Seq[Expression] = Seq(content, destinationPath, ifFileExists, contentType)

  override def prettyName: String = "create_file"

  final override val nodePatterns: Seq[TreePattern] = Seq(CREATE_FILE)

  override def checkInputDataTypes(): TypeCheckResult = {
    def isString(dataType: DataType): Boolean = dataType.isInstanceOf[StringType] ||
      dataType == NullType
    def isContent(dataType: DataType): Boolean = isString(dataType) || dataType == BinaryType
    val checks = Seq(
      checkArgument(content, 0, isContent, "STRING or BINARY"),
      checkArgument(destinationPath, 1, isString, "STRING"),
      checkArgument(ifFileExists, 2, isString, "STRING"),
      checkArgument(contentType, 3, isString, "STRING"))
    checks.find(_.isFailure).getOrElse(TypeCheckResult.TypeCheckSuccess)
  }

  override def eval(input: InternalRow): Any = {
    val contentValue = content.eval(input)
    if (contentValue == null) {
      return null
    }
    val destinationValue = destinationPath.eval(input)
    if (destinationValue == null) {
      throw QueryExecutionErrors.createFileDestinationRequiredError()
    }
    val destination = destinationValue.toString
    val mode = modeOf(ifFileExists.eval(input),
      QueryExecutionErrors.createFileIfFileExistsModeError)
    val bytes = contentBytes(contentValue, content.dataType)
    val declared = Option(contentType.eval(input)).map(_.toString)
    val inferred = declared.orElse(
      ContentTypes.infer(bytes.take(FileCreatingExpression.HeaderBytes),
        FileCreatingExpression.fileName(destination)))
    writeFile(destination, mode, bytes, inferred, CreateFile.writeError)
  }

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): CreateFile =
    copy(
      content = newChildren(0),
      destinationPath = newChildren(1),
      ifFileExists = newChildren(2),
      contentType = newChildren(3))

  override def withHadoopConf(conf: Broadcast[SerializableConfiguration]): CreateFile =
    copy(hadoopConf = Some(conf))

  // Without the Hadoop configuration, which is noise in a plan.
  override def toString: String = s"$prettyName(${children.mkString(", ")})"

  override lazy val canonicalized: Expression = copy(
    content = content.canonicalized,
    destinationPath = destinationPath.canonicalized,
    ifFileExists = ifFileExists.canonicalized,
    contentType = contentType.canonicalized,
    hadoopConf = None)
}

object CreateFile {

  /** The error of a write of the file at `path` that failed with `e`. */
  private[fileref] def writeError(path: String, e: Throwable): Throwable = e match {
    case _ if FileCreatingExpression.isAlreadyExists(e) =>
      QueryExecutionErrors.createFileFileAlreadyExistsError(path)
    case _ if FileCreatingExpression.isAccessDenied(e) =>
      QueryExecutionErrors.createFileWriteUnauthorizedError(path, e)
    case _: IOException | _: IllegalArgumentException =>
      QueryExecutionErrors.createFileFailedToWriteFileError(path, e)
    case other => other
  }
}

/**
 * Builds [[CreateFile]] from named or positional arguments. The content has no default that a
 * NULL could take: a call without it fails with `CREATE_FILE_ILLEGAL_USAGE.CONTENT_REQUIRED`, and
 * an explicit NULL content gives NULL.
 */
// scalastyle:off line.size.limit line.contains.tab
@ExpressionDescription(
  usage = "_FUNC_(content, destination_path [, if_file_exists] [, content_type]) - " +
    "Writes string or binary content to destination_path and returns a FILE value that refers " +
    "to the new file. The file is written only by a statement that stores its result, such as " +
    "INSERT or CREATE TABLE AS SELECT, or by a streaming query regardless of its sink. Range " +
    "partitioning writes each file after sampling when possible and otherwise fails before " +
    "writing. Task retries, replayed micro-batches and repeated actions on an uncached " +
    "foreachBatch input can write a file again. The default mode fails if the file was " +
    "already written.",
  arguments = """
    Arguments:
      * content - The content of the file, a STRING, which is written as UTF-8, or a BINARY. NULL gives NULL.
      * destination_path - The path of the file to write. The returned URI is qualified by the file system used to write the file.
      * if_file_exists - (optional) What to do when a file already exists at destination_path, one of "error" (default), "overwrite" or "skip", case insensitive. "skip" keeps the existing file, whatever its content and without comparing it with the new content, and the FILE value refers to it with its size and checksum, and with a NULL content_type. "skip" writes the file when none exists.
      * content_type - (optional) The content type of the file. When it is NULL, it is inferred from the content and the name of the file.
  """,
  examples = """
    Examples:
      > CREATE TABLE greetings (f FILE EXTERNAL) USING parquet;
      > INSERT INTO greetings SELECT _FUNC_('hello, world', '/tmp/spark-examples/create_file/hello.txt', 'overwrite');
      > SELECT CAST(f AS STRING), f.size, f.content_type FROM greetings;
       hello, world	12	text/plain
      > DROP TABLE greetings;
  """,
  since = "4.5.0",
  group = "misc_funcs")
// scalastyle:on line.size.limit line.contains.tab
object CreateFileExpressionBuilder extends ExpressionBuilder {

  // A sentinel NULL literal. An explicit NULL content is a different object, so the builder
  // distinguishes a missing argument from an explicit NULL by reference.
  private val MissingContent: Expression = Literal.create(null, NullType)

  override def functionSignature: Option[FunctionSignature] = Some(
    FunctionSignature(Seq(
      InputParameter("content", default = Some(MissingContent)),
      InputParameter("destination_path", default = Some(Literal.create(null, StringType))),
      InputParameter("if_file_exists", default = Some(Literal.create(null, StringType))),
      InputParameter("content_type", default = Some(Literal.create(null, StringType))))))

  override def build(funcName: String, expressions: Seq[Expression]): Expression = {
    TypeUtils.failIfFileTypeDisabled(FileType.external, SQLConf.get)
    val content = expressions(0)
    if (content eq MissingContent) {
      throw QueryExecutionErrors.createFileContentRequiredError()
    }
    CreateFile(content, expressions(1), expressions(2), expressions(3))
  }
}
