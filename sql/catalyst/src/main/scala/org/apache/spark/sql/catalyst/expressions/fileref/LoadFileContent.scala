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

import java.nio.channels.ClosedByInterruptException

import org.apache.hadoop.conf.Configuration

import org.apache.spark.{SparkConf, SparkEnv, SparkException, SparkThrowable, TaskContext}
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.deploy.SparkHadoopUtil
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{
  ExpectsInputTypes, Expression, ScalaUDF, SubqueryExpression, UnaryExpression}
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, ExprCode}
import org.apache.spark.sql.catalyst.trees.TreePattern.{COPY_FILE, CREATE_FILE, LOAD_FILE_CONTENT, SCALA_UDF, TO_FILE, TreePattern}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{AbstractDataType, BinaryType, DataType, FileType}
import org.apache.spark.util.{SerializableConfiguration, Utils}

/**
 * Reads the bytes of a FILE value, see [[FileContentReader]] for which bytes it reads. The
 * analyzer puts it under the user's `CAST(file AS BINARY|STRING)` or `binary(file)` or
 * `string(file)`, see
 * [[org.apache.spark.sql.catalyst.analysis.FileCastCoercion]]; it is never written in a query.
 *
 * The expression reads when it is evaluated, in the tasks. It is marked expensive, as a UDF is,
 * so that the optimizer does not copy it into a filter that it pushes below a projection, which
 * would read each file twice. InjectRuntimeFilter rejects its `LOAD_FILE_CONTENT` tree pattern
 * in the creation side's filters and join key, including a key computed by a projection. This
 * prevents the bloom filter's subquery from reading the files again. It is not foldable, so that
 * the optimizer never folds a read into a constant.
 *
 * A read is evaluated each time an operator evaluates the expression that holds it, as any
 * deterministic expression is. A read in a sort key or a join key is evaluated several times for
 * one row: by the shuffle that partitions the rows, by the sort and its comparisons, and by the
 * join, so each such row reads its file more than once. To read each file once, project the read
 * into a column and sort or join on that column after it is materialized, for example with
 * `Dataset.localCheckpoint`, or join on another key and read the file after the join.
 *
 * No planner reads a file while it analyzes, optimizes or explains a query: planner paths that
 * evaluate expressions on the driver check for reads first; see [[LoadFileContent.readsFile]].
 * Operators that evaluate expressions on the driver while a query runs,
 * such as the projection of a top-N collect and the build keys of a broadcast hash join, read
 * there. A top-N collect whose sort order reads a file compares and projects its rows in tasks.
 *
 * A value near the largest size, 2147483632 bytes, can still fail after the read, when a row that
 * holds it is written, as the size of a row is limited as well. That failure is not a
 * `LOAD_FILE_ERROR`.
 *
 * It returns NULL for a NULL FILE. A failed read throws a `LOAD_FILE_ERROR`. Under `TRY_CAST`,
 * invalid references or ranges, missing files, short reads, oversized reads, reads that the file
 * system rejects with an access-denied error, and directories return NULL. Other I/O failures
 * fail the task so it can be retried. In particular, an existing file that fails to open with a
 * `FileNotFoundException`, as the local file system reports a file that the process may not
 * read, fails the task, as that may also be a transient failure.
 * Interrupts and failures to set up the reader also fail, including on the driver.
 *
 * @param child
 *   the FILE value
 * @param failOnError
 *   whether repeatable read failures throw instead of returning NULL
 * @param hadoopConf
 *   the Hadoop configuration of the session, which tasks read files with. The analyzer sets it,
 *   see the rule `BindFileTypeHadoopConf`, so it is the configuration at the time of the
 *   analysis: a Dataset that was analyzed before a setting changed keeps the old one. When it is
 *   not set, as for an expression that no analyzer bound, the configuration is made from the
 *   Spark configuration and the SQL configuration where the expression is evaluated: that of the
 *   active session on the driver, and in a task only the settings that propagate to tasks, whose
 *   keys begin with `spark`. Spark's own tests fail a task that would use it.
 */
case class LoadFileContent(
    child: Expression,
    failOnError: Boolean,
    hadoopConf: Option[Broadcast[SerializableConfiguration]] = None)
  extends UnaryExpression with ExpectsInputTypes with FileStorageExpression {

  override def inputTypes: Seq[AbstractDataType] = Seq(FileType())

  override def dataType: DataType = BinaryType

  // Always nullable, whatever the child and `failOnError` are, as the plan does not depend on them.
  override def nullable: Boolean = true

  // Not foldable, as the result depends on a file that can change, and a file must not be read
  // while the query is planned.
  override def foldable: Boolean = false

  override def nullIntolerant: Boolean = true

  // Each evaluation is a status lookup, an open and a read. Being expensive keeps
  // PushPredicateThroughNonJoin from copying it into a filter
  // below a projection; InjectRuntimeFilter keeps it out of a runtime filter by its
  // LOAD_FILE_CONTENT tree pattern, not by this flag, and OperationHelper keeps a filter on a
  // projected read above the projection. Operators still evaluate a read in a sort or join key
  // several times for one row, see the class doc.
  override def expensive: Boolean = true

  final override val nodePatterns: Seq[TreePattern] = Seq(LOAD_FILE_CONTENT)

  // Plans show the read as `loadfilecontent(c)`. Names of columns do not: a cast of a FILE column
  // is named after the column, as other casts are, and a cast in a larger expression is named as
  // written (see `AliasResolution` and `toPrettySQL`).
  override def prettyName: String = "loadfilecontent"

  // Without the flag and the broadcast, which are noise in a plan.
  override def toString: String = s"$prettyName($child)"

  // The canonical form leaves out the bound Hadoop configuration, so that plans that differ only
  // in it share exchanges, subqueries and cached data, as file scans do, whose identity does not
  // include the session's Hadoop configuration either. That configuration can change what a read
  // returns, through `fs.defaultFS`, `fs.<scheme>.impl` or the credentials, so a query that
  // combines reads bound to different configurations can read them all with one of them.
  override lazy val canonicalized: Expression =
    copy(child = child.canonicalized, hadoopConf = None)

  override protected def withNewChildInternal(newChild: Expression): LoadFileContent =
    copy(child = newChild)

  override def withHadoopConf(conf: Broadcast[SerializableConfiguration]): LoadFileContent =
    copy(hadoopConf = Some(conf))

  // The storage lives as long as the task that first reads, as an expression is copied for each
  // task, and is closed when that task completes. A storage created outside a task, for a read
  // that the driver evaluates while a query runs, is never closed. The maximum size is read there
  // too, so that it follows the configuration of the task.
  @transient private lazy val storage: FileStorageInterface = LoadFileContent.createStorage(this)

  @transient private lazy val maxBytes: Long =
    SQLConf.get.getConf(SQLConf.FILE_TYPE_MAX_BYTES_TO_READ)

  /** Reads the bytes of the non-null FILE `row`. Called by the generated code. */
  def readContent(row: InternalRow): Array[Byte] = {
    try {
      FileContentReader.read(row, storage, maxBytes)
    } catch {
      // Only repeatable read errors become NULL. A transient failure must fail the task so that
      // two evaluations cannot route and match the same row using different values.
      case e: SparkThrowable
          if !failOnError && LoadFileContent.isDeterministicReadError(e) &&
            !LoadFileContent.isInterrupt(e) =>
        null
    }
  }

  override protected def nullSafeEval(input: Any): Any =
    readContent(input.asInstanceOf[InternalRow])

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val expr = ctx.addReferenceObj("loadFileContent", this, classOf[LoadFileContent].getName)
    nullSafeCodeGen(ctx, ev, row => {
      // The result is NULL when the read fails and `failOnError` is false.
      val nullCheck = if (failOnError) "" else s"${ev.isNull} = ${ev.value} == null;"
      s"""
        ${ev.value} = $expr.readContent($row);
        $nullCheck
      """
    })
  }
}

object LoadFileContent {

  /**
   * Whether evaluating `e` reads or writes a file: a read of a FILE value, a metadata lookup, a
   * function that writes a file, see [[FileCreatingExpression]], or a resolved UDF whose arguments
   * or result hold a FILE. A planner that evaluates a deterministic expression on the driver while
   * a query is analyzed, optimized or explained checks this first, so that no file is read or
   * written there. What each does with such an expression:
   *  - Partition pruning of V1 and V2 file sources and of Hive tables, DSv2 partition
   *    predicates, metadata-only queries, `ConvertToLocalRelation` and outer join elimination
   *    leave the read to the tasks: the filter or projection stays where it is, and the query
   *    loses the pruning or the optimization.
   *  - The evaluation of the rows of VALUES leaves it to the tasks, or fails with
   *    `INVALID_INLINE_TABLE.CANNOT_EVALUATE_EXPRESSION_IN_INLINE_TABLE` when
   *    `spark.sql.inlineTable.nonFoldableExpressions.enabled` is off.
   *  - An OPTIONS value of a table fails with `INVALID_SQL_SYNTAX.OPTION_IS_INVALID`, and a
   *    time-travel timestamp with `INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.UNEVALUABLE`.
   *
   * FileSourceStrategy, HiveTableScans and PushDownUtils partition filters that accept subqueries
   * use [[readsFileInExpression]] instead: the subquery runs its own plan before the driver
   * applies the filter to partitions. The pattern check here includes subquery plans. A
   * maintainer who adds an evaluator on the driver adds it to this list.
   */
  def readsFile(e: Expression): Boolean = {
    e.containsAnyPattern(LOAD_FILE_CONTENT, TO_FILE, CREATE_FILE, COPY_FILE) ||
      (e.containsPattern(SCALA_UDF) &&
        (hasFileUdf(e) || e.collect { case subquery: SubqueryExpression => subquery.plan }
          .exists(_.collectWithSubqueries { case plan => plan.expressions }.flatten
            .exists(hasFileUdf))))
  }

  /**
   * Whether the expression itself reads or writes a file, excluding any subquery plans. The
   * pattern check settles the common case of no access without walking the expression.
   */
  def readsFileInExpression(e: Expression): Boolean =
    e.containsAnyPattern(LOAD_FILE_CONTENT, SCALA_UDF, TO_FILE, CREATE_FILE, COPY_FILE) &&
      e.exists {
        case _: FileStorageExpression => true
        case udf: ScalaUDF if udf.resolved => ScalaUDF.holdsFile(udf)
        case _ => false
      }

  private def hasFileUdf(e: Expression): Boolean = e.exists {
    case udf: ScalaUDF if udf.resolved => ScalaUDF.holdsFile(udf)
    case _ => false
  }

  /**
   * The storage of `expr`, which lives as long as the task that first uses it, as an expression
   * is copied for each task, and is closed when that task completes. A storage created outside a
   * task, for an expression that the driver evaluates while a query runs, is never closed.
   */
  private[fileref] def createStorage(expr: FileStorageExpression): FileStorageInterface = {
    if (expr.hadoopConf.isEmpty && Utils.isTesting && TaskContext.get() != null) {
      // The analyzer binds the configuration, so that a task never has to guess it.
      throw SparkException.internalError(s"A task evaluates ${expr.getClass.getSimpleName} " +
        "without the Hadoop configuration of the session.")
    }
    val conf = expr.hadoopConf.map(_.value.value).getOrElse(fallbackHadoopConf())
    val fileStorage = FileStorageInterface.get(SQLConf.get, conf)
    Option(TaskContext.get()).foreach(_.addTaskCompletionListener[Unit](_ => fileStorage.close()))
    fileStorage
  }

  private def isDeterministicReadError(e: SparkThrowable with Throwable): Boolean = {
    e.getCondition match {
      case "LOAD_FILE_ERROR.INVALID_FILE_REFERENCE" | "LOAD_FILE_ERROR.OFFSET_WITHOUT_SIZE" |
          "LOAD_FILE_ERROR.NEGATIVE_BYTE_RANGE" | "LOAD_FILE_ERROR.INVALID_BYTE_RANGE" |
          "LOAD_FILE_ERROR.SHORT_READ" | "LOAD_FILE_ERROR.FILE_NOT_EXISTS" |
          "LOAD_FILE_ERROR.CONTENT_TOO_LARGE" | "LOAD_FILE_ERROR.READ_UNAUTHORIZED" => true
      // FAILED_TO_READ_FILE also wraps transient failures, unlike these known input errors.
      case "LOAD_FILE_ERROR.FAILED_TO_READ_FILE" => e.getCause match {
        case _: FileIsDirectoryException | _: InvalidFilePathException => true
        case _ => false
      }
      case _ => false
    }
  }

  // A file system client may report an interrupt as an `InterruptedIOException` without an
  // `InterruptedException` cause, so the interrupt flag of the thread counts too. It is read
  // without clearing it. Not every `InterruptedIOException` is an interrupt, such as a
  // `SocketTimeoutException`, so the type of the exception alone does not decide.
  private[fileref] def isInterrupt(e: Throwable): Boolean = {
    val context = TaskContext.get()
    val causes = Iterator.iterate(e)(_.getCause).takeWhile(_ != null).take(10)
    (context != null && context.isInterrupted()) || Thread.currentThread().isInterrupted ||
      causes.exists {
        case _: InterruptedException | _: ClosedByInterruptException => true
        case _ => false
      }
  }

  // Used when no analyzer bound the Hadoop configuration of the session, as for an expression that
  // was built directly rather than by the analysis of a query. The reads of an analyzed plan on
  // the driver, such as the projection of a top-N collect, use the bound configuration.
  private[fileref] def fallbackHadoopConf(): Configuration = {
    val sparkConf = Option(SparkEnv.get).map(_.conf).getOrElse(new SparkConf(false))
    val conf = SparkHadoopUtil.get.newConfiguration(sparkConf)
    val hadoopPrefix = "spark.hadoop."
    SQLConf.get.getAllConfs.foreach { case (key, value) =>
      conf.set(key, value)
      if (key.startsWith(hadoopPrefix)) {
        conf.set(key.substring(hadoopPrefix.length), value)
      }
    }
    conf
  }
}
