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

import java.io.{File, FileNotFoundException, InterruptedIOException}
import java.net.SocketTimeoutException
import java.nio.channels.ClosedByInterruptException
import java.nio.charset.StandardCharsets
import java.nio.file.{AccessDeniedException, Files}

import org.apache.hadoop.fs.{FileStatus, FSDataInputStream, Path, RawLocalFileSystem}

import org.apache.spark.{SparkFunSuite, SparkRuntimeException, TaskContext}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.UnresolvedAttribute
import org.apache.spark.sql.catalyst.expressions.{Alias, BoundReference, Cast, CodegenObjectFactoryMode, EqualTo, ExpressionEvalHelper, GenericInternalRow, Literal, ScalarSubquery, ScalaUDF}
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, Project}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, BinaryType, FileType, IntegerType, StringType}
import org.apache.spark.unsafe.types.UTF8String

/**
 * Tests for [[LoadFileContent]], through the interpreted and the generated code. The content of
 * the files and the errors of the read are in [[FileContentReaderSuite]].
 */
class LoadFileContentSuite extends SparkFunSuite with ExpressionEvalHelper {

  private val digits = "0123456789".getBytes(StandardCharsets.UTF_8)

  private val fileRef = BoundReference(0, FileType(), nullable = true)

  private def fileRow(
      uri: String,
      offset: java.lang.Long = null,
      size: java.lang.Long = null,
      inline: Array[Byte] = null): InternalRow = new GenericInternalRow(Array[Any](
    if (uri == null) null else UTF8String.fromString(uri), offset, size, null, null, inline))

  private def input(row: InternalRow): InternalRow = new GenericInternalRow(Array[Any](row))

  private def load(failOnError: Boolean) = LoadFileContent(fileRef, failOnError)

  private def withFile(content: Array[Byte])(f: String => Unit): Unit = {
    withTempDir { dir =>
      val file = new File(dir, "data.bin")
      Files.write(file.toPath, content)
      f(file.toURI.toString)
    }
  }

  test("the type, nullability and folding") {
    assert(load(true).dataType === BinaryType)
    assert(load(true).foldable === false)
    assert(load(true).deterministic)
    assert(load(false).foldable === false)
    // Always nullable, whatever the child and the flag are.
    assert(LoadFileContent(BoundReference(0, FileType(), nullable = false), true).nullable)
    assert(LoadFileContent(BoundReference(0, FileType(), nullable = false), false).nullable)
    assert(load(true).nullable)
    // A literal child does not make it foldable: the file must not be read while planning.
    val literal = LoadFileContent(
      Literal.create(fileRow("file:///x", inline = Array[Byte](1)), FileType()), true)
    assert(!literal.foldable)
  }

  test("only a FILE is accepted") {
    val result = LoadFileContent(Literal(1), failOnError = true).checkInputDataTypes()
    assert(result.isFailure)
    assert(LoadFileContent(Literal.create(null, FileType.external), true)
      .checkInputDataTypes().isSuccess)
    assert(LoadFileContent(Literal.create(null, FileType()), true).checkInputDataTypes().isSuccess)
    assert(LoadFileContent(BoundReference(0, IntegerType, true), true).checkInputDataTypes()
      .isFailure)
  }

  test("sql and toString show the read") {
    val expr = load(true)
    assert(expr.sql === s"loadfilecontent(${fileRef.sql})")
    assert(expr.toString === s"loadfilecontent(${fileRef.toString})")
  }

  test("a NULL FILE is NULL, whether or not the read may fail") {
    Seq(true, false).foreach { failOnError =>
      checkEvaluation(load(failOnError), null, input(null))
    }
  }

  test("the inline bytes") {
    Seq(true, false).foreach { failOnError =>
      checkEvaluation(load(failOnError), Array[Byte](1, 2, 3),
        input(fileRow(null, inline = Array[Byte](1, 2, 3))))
      checkEvaluation(load(failOnError), Array.empty[Byte],
        input(fileRow("", inline = Array.empty[Byte])))
      // The inline bytes win, and no file is read.
      checkEvaluation(load(failOnError), Array[Byte](9),
        input(fileRow("file:///does/not/exist", 4L, 8L, Array[Byte](9))))
    }
  }

  test("the bytes of a file, whole or a range") {
    withFile(digits) { uri =>
      Seq(true, false).foreach { failOnError =>
        checkEvaluation(load(failOnError), digits, input(fileRow(uri)))
        checkEvaluation(load(failOnError), "0123".getBytes(StandardCharsets.UTF_8),
          input(fileRow(uri, size = 4L)))
        checkEvaluation(load(failOnError), "456".getBytes(StandardCharsets.UTF_8),
          input(fileRow(uri, 4L, 3L)))
      }
    }
  }

  test("bytes that are not UTF-8 and an empty file") {
    val bytes = Array[Byte](0xff.toByte, 0xfe.toByte, 0, 0x80.toByte)
    withFile(bytes) { uri =>
      checkEvaluation(load(true), bytes, input(fileRow(uri)))
    }
    withFile(Array.empty[Byte]) { uri =>
      checkEvaluation(load(true), Array.empty[Byte], input(fileRow(uri)))
    }
  }

  test("a failed read throws, or gives NULL if the expression may not fail") {
    withFile(digits) { uri =>
      val missing = "file:///does/not/exist/for/sure"
      val failures = Seq(
        (fileRow(missing), "LOAD_FILE_ERROR.FILE_NOT_EXISTS", Map("path" -> missing)),
        (fileRow(uri, offset = 3L), "LOAD_FILE_ERROR.OFFSET_WITHOUT_SIZE", Map("offset" -> "3")),
        (fileRow(uri, offset = 0L), "LOAD_FILE_ERROR.OFFSET_WITHOUT_SIZE", Map("offset" -> "0")),
        (fileRow(uri, size = -1L), "LOAD_FILE_ERROR.NEGATIVE_BYTE_RANGE",
          Map("offset" -> "0", "size" -> "-1")),
        (fileRow(uri, 8L, 4L), "LOAD_FILE_ERROR.INVALID_BYTE_RANGE",
          Map("path" -> uri, "offset" -> "8", "length" -> "4", "fileLength" -> "10")),
        (fileRow(uri, 0L, 20L), "LOAD_FILE_ERROR.SHORT_READ",
          Map("path" -> uri, "offset" -> "0", "expectedBytes" -> "20", "actualBytes" -> "10")),
        (fileRow(""), "LOAD_FILE_ERROR.INVALID_FILE_REFERENCE", Map.empty[String, String]),
        (fileRow(null), "LOAD_FILE_ERROR.INVALID_FILE_REFERENCE", Map.empty[String, String]))
      failures.foreach { case (row, condition, parameters) =>
        checkErrorInExpression[SparkRuntimeException](
          load(true), input(row), condition, parameters)
        checkEvaluation(load(false), null, input(row))
      }
    }
  }

  test("TRY_CAST returns NULL for a directory and an invalid path") {
    withTempDir { dir =>
      val uri = dir.toURI.toString
      Seq(fileRow(uri), fileRow(uri, 0L, 4L), fileRow(uri, 2L, 4L),
        fileRow("file:")).foreach { row =>
        checkEvaluation(load(false), null, input(row))
      }
    }
  }

  test("TRY_CAST fails on a generic file system I/O error") {
    withSQLConf(
        "spark.hadoop.fs.fake.impl" -> classOf[FileContentReaderSuite.FakeFileSystem].getName,
        "spark.hadoop.fs.fake.impl.disable.cache" -> "true") {
      val uri = "fake:///broken"
      Seq(true, false).foreach { failOnError =>
        checkErrorInExpression[SparkRuntimeException](
          load(failOnError), input(fileRow(uri)), "LOAD_FILE_ERROR.FAILED_TO_READ_FILE",
          Map("path" -> uri, "cause" -> "the disk is gone"))
      }
    }
  }

  test("TRY_CAST fails when an existing file cannot be opened as not found") {
    withFile(digits) { uri =>
      withSQLConf(
        "spark.hadoop.fs.file.impl" ->
          classOf[LoadFileContentSuite.MissingOnOpenFileSystem].getName,
        "spark.hadoop.fs.file.impl.disable.cache" -> "true") {
        Seq(true, false).foreach { failOnError =>
          checkErrorInExpression[SparkRuntimeException](
            load(failOnError), input(fileRow(uri)), "LOAD_FILE_ERROR.FAILED_TO_READ_FILE",
            Map("path" -> uri, "cause" -> "not found on open"))
        }
      }
    }
  }

  test("TRY_CAST fails when checking a missing open has a transient status failure") {
    withFile(digits) { uri =>
      withSQLConf(
        "spark.hadoop.fs.file.impl" ->
          classOf[LoadFileContentSuite.StatusTimingOutFileSystem].getName,
        "spark.hadoop.fs.file.impl.disable.cache" -> "true") {
        checkErrorInExpression[SparkRuntimeException](
          load(false), input(fileRow(uri, 0L, 4L)), "LOAD_FILE_ERROR.FAILED_TO_READ_FILE",
          Map("path" -> uri, "cause" -> "status timed out"))
      }
    }
  }

  test("the maximum size is the configured one") {
    withFile(digits) { uri =>
      withSQLConf(SQLConf.FILE_TYPE_MAX_BYTES_TO_READ.key -> "9") {
        checkErrorInExpression[SparkRuntimeException](
          load(true), input(fileRow(uri)), "LOAD_FILE_ERROR.CONTENT_TOO_LARGE",
          Map("path" -> uri, "size" -> "10", "maxBytes" -> "9"))
        checkEvaluation(load(false), null, input(fileRow(uri)))
        checkEvaluation(load(true), "012345678".getBytes(StandardCharsets.UTF_8),
          input(fileRow(uri, 0L, 9L)))
      }
      checkEvaluation(load(true), digits, input(fileRow(uri)))
    }
  }

  test("without a bound configuration, the configuration comes from the SQL configuration") {
    withFile(digits) { uri =>
      checkEvaluation(load(true), digits, input(fileRow(uri)))
      withSQLConf(
        "spark.hadoop.fs.file.impl" -> classOf[LoadFileContentSuite.DenyingFileSystem].getName,
        "spark.hadoop.fs.file.impl.disable.cache" -> "true") {
        checkErrorInExpression[SparkRuntimeException](
          load(true), input(fileRow(uri)), "LOAD_FILE_ERROR.READ_UNAUTHORIZED",
          Map("path" -> uri))
        checkEvaluation(load(false), null, input(fileRow(uri)))
      }
    }
  }

  test("a read that HDFS denies fails as unauthorized, and gives NULL under TRY_CAST") {
    withFile(digits) { uri =>
      withSQLConf(
        "spark.hadoop.fs.file.impl" ->
          classOf[LoadFileContentSuite.AccessControlDenyingFileSystem].getName,
        "spark.hadoop.fs.file.impl.disable.cache" -> "true") {
        checkErrorInExpression[SparkRuntimeException](
          load(true), input(fileRow(uri)), "LOAD_FILE_ERROR.READ_UNAUTHORIZED",
          Map("path" -> uri))
        checkEvaluation(load(false), null, input(fileRow(uri)))
      }
    }
  }

  test("readsFileInExpression finds a read in the expression, not in a subquery") {
    val read = LoadFileContent(fileRef, failOnError = true)
    assert(LoadFileContent.readsFileInExpression(EqualTo(Cast(read, StringType), Literal("x"))))
    assert(!LoadFileContent.readsFileInExpression(EqualTo(Literal("y"), Literal("x"))))
    // A subquery whose plan reads a file: the pattern check sees its plan, the walk does not.
    val subquery = ScalarSubquery(Project(Seq(Alias(Cast(read, StringType), "s")()),
      LocalRelation()))
    val filter = EqualTo(Literal("x"), subquery)
    assert(LoadFileContent.readsFile(filter))
    assert(!LoadFileContent.readsFileInExpression(filter))
  }

  test("readsFile recognizes resolved Scala UDFs whose arguments or results hold FILE") {
    val fileArgument = ScalaUDF((_: Any) => "x", StringType,
      Seq(BoundReference(0, FileType(), nullable = true)))
    val fileResult = ScalaUDF(() => null, FileType(), Nil)
    val nestedFileResult = ScalaUDF(() => null, ArrayType(FileType()), Nil)
    val plainUdf = ScalaUDF((_: Int) => "x", StringType,
      Seq(BoundReference(0, IntegerType, nullable = true)))
    val unresolvedUdf = ScalaUDF((_: Int) => null, FileType(), Seq(UnresolvedAttribute("f")))

    for (udf <- Seq(fileArgument, fileResult, nestedFileResult)) {
      assert(LoadFileContent.readsFile(udf))
      assert(LoadFileContent.readsFileInExpression(udf))
    }
    assert(!LoadFileContent.readsFile(plainUdf))
    assert(!LoadFileContent.readsFile(unresolvedUdf))

    // A resolved FILE UDF nested in the arguments of a UDF without FILE types, and among the
    // arguments of an unresolved UDF.
    val nestedArgument = ScalaUDF((_: Any) => "x", StringType, Seq(fileArgument))
    val unresolvedParent = ScalaUDF((_: Any, _: Any) => "x", StringType,
      Seq(fileResult, UnresolvedAttribute("g")))
    assert(!unresolvedParent.resolved)
    for (udf <- Seq(nestedArgument, unresolvedParent)) {
      assert(LoadFileContent.readsFile(udf))
      assert(LoadFileContent.readsFileInExpression(udf))
    }

    val subqueryUdf = ScalaUDF((_: Any) => "x", StringType,
      Seq(Literal.create(null, FileType())))
    val subquery = ScalarSubquery(Project(Seq(Alias(subqueryUdf, "s")()), LocalRelation()))
    val expression = EqualTo(Literal("x"), subquery)
    assert(LoadFileContent.readsFile(expression))
    assert(!LoadFileContent.readsFileInExpression(expression))
  }

  test("TRY_CAST does not turn an interrupted read into NULL") {
    withFile(digits) { uri =>
      withSQLConf(
        "spark.hadoop.fs.file.impl" -> classOf[LoadFileContentSuite.InterruptedFileSystem].getName,
        "spark.hadoop.fs.file.impl.disable.cache" -> "true") {
        // The exception has no message, so the error names its class.
        val cause = classOf[ClosedByInterruptException].getName
        Seq(true, false).foreach { failOnError =>
          checkErrorInExpression[SparkRuntimeException](
            load(failOnError), input(fileRow(uri)), "LOAD_FILE_ERROR.FAILED_TO_READ_FILE",
            Map("path" -> uri, "cause" -> cause))
        }
      }
    }
  }

  test("TRY_CAST does not turn a missing file into NULL when the read was interrupted") {
    // The two tests above end in FAILED_TO_READ_FILE, which TRY_CAST never turns into NULL for
    // their causes. Here the lookup of the status reports the file missing, an error that TRY_CAST
    // turns into NULL without an interrupt, so only the interrupt check keeps the error.
    withFile(digits) { uri =>
      withSQLConf(
        "spark.hadoop.fs.file.impl" ->
          classOf[LoadFileContentSuite.FlagInterruptingStatusFileSystem].getName,
        "spark.hadoop.fs.file.impl.disable.cache" -> "true") {
        assert(TaskContext.get() == null)
        try {
          val e = intercept[SparkRuntimeException](load(false).eval(input(fileRow(uri))))
          assert(e.getCondition === "LOAD_FILE_ERROR.FILE_NOT_EXISTS")
          assert(Thread.currentThread().isInterrupted, "The interrupt flag must stay set.")
        } finally {
          Thread.interrupted()
        }
      }
      // An interrupt among the causes keeps the error too, without the interrupt flag.
      withSQLConf(
        "spark.hadoop.fs.file.impl" ->
          classOf[LoadFileContentSuite.InterruptedStatusFileSystem].getName,
        "spark.hadoop.fs.file.impl.disable.cache" -> "true") {
        Seq(true, false).foreach { failOnError =>
          val e = intercept[SparkRuntimeException](load(failOnError).eval(input(fileRow(uri))))
          assert(e.getCondition === "LOAD_FILE_ERROR.FILE_NOT_EXISTS", s"$failOnError")
          assert(!Thread.currentThread().isInterrupted)
        }
      }
    }
  }

  test("TRY_CAST does not turn a read on an interrupted thread into NULL, outside a task too") {
    withFile(digits) { uri =>
      withSQLConf(
        "spark.hadoop.fs.file.impl" ->
          classOf[LoadFileContentSuite.FlagInterruptingFileSystem].getName,
        "spark.hadoop.fs.file.impl.disable.cache" -> "true") {
        assert(TaskContext.get() == null)
        try {
          // The InterruptedIOException has no InterruptedException cause, but the flag is set.
          val e = intercept[SparkRuntimeException](load(false).eval(input(fileRow(uri))))
          assert(e.getCondition === "LOAD_FILE_ERROR.FAILED_TO_READ_FILE")
          assert(e.getCause.isInstanceOf[InterruptedIOException])
          assert(Thread.currentThread().isInterrupted, "The interrupt flag must stay set.")
        } finally {
          Thread.interrupted()
        }
      }
      // A timeout is an InterruptedIOException too, but fails even without an interrupt because
      // it is transient and a second evaluation may succeed.
      withSQLConf(
        "spark.hadoop.fs.file.impl" -> classOf[LoadFileContentSuite.TimingOutFileSystem].getName,
        "spark.hadoop.fs.file.impl.disable.cache" -> "true") {
        Seq(true, false).foreach { failOnError =>
          checkErrorInExpression[SparkRuntimeException](
            load(failOnError), input(fileRow(uri)), "LOAD_FILE_ERROR.FAILED_TO_READ_FILE",
            Map("path" -> uri, "cause" -> "timed out"))
        }
        assert(!Thread.currentThread().isInterrupted)
      }
    }
  }

  test("each code generation mode") {
    // The generated code reads the FILE as a row, as the code of a column does.
    withFile(digits) { uri =>
      CodegenObjectFactoryMode.values.filter(_ != CodegenObjectFactoryMode.FALLBACK).foreach {
        mode =>
          withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> mode.toString) {
            checkEvaluation(load(true), digits, input(fileRow(uri)))
            checkEvaluation(load(false), null, input(fileRow(uri, offset = 3L)))
          }
      }
    }
  }
}

object LoadFileContentSuite {

  /** A local file system whose reads are interrupted. */
  class InterruptedFileSystem extends RawLocalFileSystem {
    override def open(path: Path, bufferSize: Int): FSDataInputStream =
      throw new ClosedByInterruptException()
  }

  /**
   * A local file system whose open is interrupted as a client can report it: it sets the interrupt
   * flag of the thread and throws an InterruptedIOException without an InterruptedException cause.
   */
  class FlagInterruptingFileSystem extends RawLocalFileSystem {
    override def open(path: Path, bufferSize: Int): FSDataInputStream = {
      Thread.currentThread().interrupt()
      throw new InterruptedIOException("interrupted")
    }
  }

  /**
   * A local file system whose lookup of a status sets the interrupt flag of the thread and
   * reports the file missing.
   */
  class FlagInterruptingStatusFileSystem extends RawLocalFileSystem {
    override def getFileStatus(path: Path): FileStatus = {
      Thread.currentThread().interrupt()
      throw new FileNotFoundException(s"$path")
    }
  }

  /** A local file system whose lookup of a status reports the file missing after an interrupt. */
  class InterruptedStatusFileSystem extends RawLocalFileSystem {
    override def getFileStatus(path: Path): FileStatus = {
      val e = new FileNotFoundException(s"$path")
      e.initCause(new ClosedByInterruptException())
      throw e
    }
  }

  /** A local file system whose open times out, without an interrupt. */
  class TimingOutFileSystem extends RawLocalFileSystem {
    override def open(path: Path, bufferSize: Int): FSDataInputStream =
      throw new SocketTimeoutException("timed out")
  }

  /** A local file system that cannot open an existing file. */
  class MissingOnOpenFileSystem extends RawLocalFileSystem {
    override def open(path: Path, bufferSize: Int): FSDataInputStream =
      throw new FileNotFoundException("not found on open")
  }

  /** An open reported missing whose status lookup times out. */
  class StatusTimingOutFileSystem extends RawLocalFileSystem {
    override def open(path: Path, bufferSize: Int): FSDataInputStream =
      throw new FileNotFoundException("not found on open")

    override def getFileStatus(path: Path): FileStatus =
      throw new SocketTimeoutException("status timed out")
  }

  /** A local file system that refuses to open a file as HDFS does. */
  class AccessControlDenyingFileSystem extends RawLocalFileSystem {
    override def open(path: Path, bufferSize: Int): FSDataInputStream =
      throw new org.apache.hadoop.security.AccessControlException(path.toString)
  }

  /** A local file system that refuses to open a file. */
  class DenyingFileSystem extends RawLocalFileSystem {
    override def open(path: Path, bufferSize: Int): FSDataInputStream =
      throw new AccessDeniedException(path.toString)
  }
}
