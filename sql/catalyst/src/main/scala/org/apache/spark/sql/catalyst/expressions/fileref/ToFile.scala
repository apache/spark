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

import java.io.FileNotFoundException
import java.nio.file.AccessDeniedException

import scala.util.control.NonFatal

import org.apache.hadoop.fs.PathIsDirectoryException
import org.apache.hadoop.security.AccessControlException

import org.apache.spark.broadcast.Broadcast
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.expressions.{Expression, ExpressionDescription, GenericInternalRow, UnaryExpression}
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, ExprCode}
import org.apache.spark.sql.catalyst.trees.TreePattern.{TO_FILE, TreePattern}
import org.apache.spark.sql.catalyst.util.TypeUtils
import org.apache.spark.sql.errors.{QueryErrorsBase, QueryExecutionErrors}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataType, FileType, NullType, StringType}
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.SerializableConfiguration

/**
 * Makes a FILE value from the path of a file, with the metadata that the Hadoop FileSystem
 * configured for the path reports about it. The `uri` of the value is the path as it is given,
 * which the reads of the value resolve again, so a relative path resolves where it is read. The
 * `size` is the length of the file and the `checksum` its `ETAG` when the file system reports
 * one (see [[FileChecksums]]); `offset`, `content_type` and the inline bytes are not set. The
 * value is a FILE of unknown mode, which can be written to a FILE EXTERNAL column.
 *
 * The metadata is looked up where the expression is evaluated, as the bytes of
 * [[LoadFileContent]] are read: in the tasks, or on the driver for the operators that evaluate
 * expressions there while a query runs, such as the projection of a top-N collect whose sort
 * order looks up no file and the build keys of a broadcast hash join. A sort or join key looks
 * up the file for each row each time the key is evaluated, such as on the shuffle map side and
 * on both sides of a sort-merge join. Broadcast build keys are evaluated on the driver, one row
 * after another. It is never looked up while the query is planned: the expression is not
 * foldable, and planners that evaluate expressions on the driver leave it to the tasks, see
 * [[LoadFileContent.readsFile]]. It is
 * deterministic and expensive, so that the optimizer pushes a filter that does not use its
 * result below the projection that makes it, and keeps one that does above, and no metadata is
 * looked up for the rows that the pushed filter drops.
 *
 * A missing file fails with `TO_FILE_ERROR.FILE_NOT_EXISTS`, a file that the file system refuses
 * to look up with an access-denied error with `TO_FILE_AUTHORIZATION_ERROR.READ_UNAUTHORIZED`,
 * and a directory, an invalid path and any other failure with `TO_FILE_ERROR.FAILED_TO_READ_FILE`.
 * `TRY_TO_FILE` returns NULL for a missing file, a refused lookup, a directory and an invalid
 * path; other failures, which may be transient, and interrupts fail as they do for `TO_FILE`.
 * Only the metadata is looked up, so a file whose status can be read but not its bytes, as a
 * local file that the process may not read, makes a value whose reads fail later.
 */
sealed trait ToFileBase
  extends UnaryExpression with FileStorageExpression with QueryErrorsBase {

  /** Whether a repeatable failure throws, rather than give NULL. */
  protected def failOnError: Boolean

  override def dataType: DataType = FileType()

  // Not foldable, as the result depends on a file that can change, and its metadata must not be
  // looked up while the query is planned.
  override def foldable: Boolean = false

  override def nullIntolerant: Boolean = true

  // Each evaluation is a call to storage, as a UDF may be, so that PushPredicateThroughNonJoin
  // does not copy it into a filter that it pushes below a projection.
  override def expensive: Boolean = true

  final override val nodePatterns: Seq[TreePattern] = Seq(TO_FILE)

  // Without the broadcast, which is noise in a plan.
  override def toString: String = s"$prettyName($child)"

  override def checkInputDataTypes(): TypeCheckResult = {
    TypeUtils.failIfFileTypeDisabled(dataType, SQLConf.get)
    child.dataType match {
      case _: StringType | NullType => TypeCheckResult.TypeCheckSuccess
      case other =>
        DataTypeMismatch(
          errorSubClass = "UNEXPECTED_INPUT_TYPE",
          messageParameters = Map(
            "paramIndex" -> ordinalNumber(0),
            "requiredType" -> toSQLType(StringType),
            "inputSql" -> toSQLExpr(child),
            "inputType" -> toSQLType(other)))
    }
  }

  @transient private lazy val storage: FileStorageInterface = LoadFileContent.createStorage(this)

  /**
   * The FILE value of the non-null `path`, or NULL for a repeatable failure when `failOnError`
   * is false. Called by the generated code.
   */
  def toFile(path: UTF8String): InternalRow = {
    val pathString = path.toString
    // Forced before the try, so that a failure to set up the storage keeps its own error.
    val fileStorage = storage
    val metadata = try fileStorage.getFileMetadata(pathString) catch {
      case NonFatal(e) =>
        // A transient failure must fail the task, so that two evaluations of one row cannot see
        // different values.
        if (!failOnError && ToFileBase.isRepeatable(e) && !LoadFileContent.isInterrupt(e)) {
          return null
        }
        throw ToFileBase.toFileError(pathString, e)
    }
    val values = new Array[Any](FileType.FIELDS.length)
    values(FileType.URI_INDEX) = path
    values(FileType.SIZE_INDEX) = metadata.size
    values(FileType.CHECKSUM_INDEX) = metadata.checksum.map(UTF8String.fromString).orNull
    new GenericInternalRow(values)
  }

  override protected def nullSafeEval(input: Any): Any = toFile(input.asInstanceOf[UTF8String])

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val expr = ctx.addReferenceObj("toFile", this, getClass.getName)
    nullSafeCodeGen(ctx, ev, path => {
      val nullCheck = if (failOnError) "" else s"${ev.isNull} = ${ev.value} == null;"
      // The cast is for a NULL child, whose Java type is not UTF8String.
      s"""
        ${ev.value} = $expr.toFile((UTF8String) $path);
        $nullCheck
      """
    })
  }
}

object ToFileBase {

  // Whether a failed lookup of the metadata of a file is repeatable, rather than one that a
  // second lookup may not have.
  private def isRepeatable(e: Throwable): Boolean = e match {
    case _: FileNotFoundException | _: AccessDeniedException | _: AccessControlException |
         _: PathIsDirectoryException | _: InvalidFilePathException => true
    case _ => false
  }

  // The error of a failed lookup of the metadata of `path`.
  private def toFileError(path: String, e: Throwable): Throwable = e match {
    case _: FileNotFoundException => QueryExecutionErrors.toFileNotExistsError(path, e)
    case _: AccessDeniedException | _: AccessControlException =>
      QueryExecutionErrors.toFileReadUnauthorizedError(path, e)
    case _ => QueryExecutionErrors.toFileFailedToReadError(path, e)
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(path) - Returns a FILE value for the file at `path`, with the size and checksum that
      storage reports for the file. Only the metadata is looked up; the file is not opened, so
      a file whose content cannot be read still gives a value if its metadata can be looked up.
      Fails if the file does not exist, the file system refuses the lookup, `path` is a directory
      or not a valid path, or the lookup fails otherwise.
  """,
  arguments = """
    Arguments:
      * path - a STRING expression, the path of a file. It is stored in the `uri` of the result as it is given.
  """,
  examples = """
    Examples:
      > SELECT typeof(_FUNC_('/path/to/report.pdf'));
       file
      > SELECT _FUNC_(NULL);
       NULL
  """,
  since = "4.5.0",
  group = "conversion_funcs")
// scalastyle:on line.size.limit
case class ToFile(
    child: Expression,
    hadoopConf: Option[Broadcast[SerializableConfiguration]] = None)
  extends ToFileBase {

  def this(child: Expression) = this(child, None)

  override protected def failOnError: Boolean = true

  override def prettyName: String = "to_file"

  // A failed lookup throws, so a filter that comes before must keep the rows that it drops away.
  override lazy val throwable: Boolean = true

  // The canonical form leaves out the bound Hadoop configuration, as for LoadFileContent.
  override lazy val canonicalized: Expression =
    copy(child = child.canonicalized, hadoopConf = None)

  override protected def withNewChildInternal(newChild: Expression): ToFile =
    copy(child = newChild)

  override def withHadoopConf(conf: Broadcast[SerializableConfiguration]): ToFile =
    copy(hadoopConf = Some(conf))
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(path) - Returns a FILE value for the file at `path`, as `to_file` does, or NULL when
      the file does not exist, the file system refuses the lookup, or `path` is a directory or
      not a valid path. Other failures, which may be transient, and interrupted lookups fail as
      they do for `to_file`. Only the metadata is looked up, so a file whose content cannot be
      read still gives a value if its metadata can be looked up.
  """,
  arguments = """
    Arguments:
      * path - a STRING expression, the path of a file. It is stored in the `uri` of the result as it is given.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('/no/such/file.pdf');
       NULL
  """,
  since = "4.5.0",
  group = "conversion_funcs")
// scalastyle:on line.size.limit
case class TryToFile(
    child: Expression,
    hadoopConf: Option[Broadcast[SerializableConfiguration]] = None)
  extends ToFileBase {

  def this(child: Expression) = this(child, None)

  override protected def failOnError: Boolean = false

  override def prettyName: String = "try_to_file"

  override def nullable: Boolean = true

  // The canonical form leaves out the bound Hadoop configuration, as for LoadFileContent.
  override lazy val canonicalized: Expression =
    copy(child = child.canonicalized, hadoopConf = None)

  override protected def withNewChildInternal(newChild: Expression): TryToFile =
    copy(child = newChild)

  override def withHadoopConf(conf: Broadcast[SerializableConfiguration]): TryToFile =
    copy(hadoopConf = Some(conf))
}
