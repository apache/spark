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

import java.io.File
import java.net.SocketTimeoutException
import java.nio.charset.StandardCharsets
import java.nio.file.{AccessDeniedException, Files}

import org.apache.hadoop.fs.{EtagSource, FileStatus, Path, PathIsDirectoryException, RawLocalFileSystem}

import org.apache.spark.{SparkException, SparkFunSuite, SparkRuntimeException, TaskContext}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.expressions.{BoundReference, CodegenObjectFactoryMode, Expression, ExpressionEvalHelper, GenericInternalRow, GetStructField, Literal, Uuid}
import org.apache.spark.sql.catalyst.expressions.codegen.GenerateMutableProjection
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BinaryType, FileType, IntegerType, NullType, StringType}
import org.apache.spark.unsafe.types.UTF8String

/** Tests for [[ToFile]] and [[TryToFile]], through the interpreted and the generated code. */
class ToFileSuite extends SparkFunSuite with ExpressionEvalHelper {

  private val path = BoundReference(0, StringType, nullable = true)

  private def input(p: String): InternalRow =
    new GenericInternalRow(Array[Any](if (p == null) null else UTF8String.fromString(p)))

  private def fileRow(uri: String, size: Long, checksum: String = null): InternalRow =
    new GenericInternalRow(Array[Any](UTF8String.fromString(uri), null, size, null,
      if (checksum == null) null else UTF8String.fromString(checksum), null))

  private def withFile(content: String)(f: File => Unit): Unit = {
    withTempDir { dir =>
      val file = new File(dir, "report.txt")
      Files.write(file.toPath, content.getBytes(StandardCharsets.UTF_8))
      f(file)
    }
  }

  private def withFileSystem(cls: Class[_])(f: => Unit): Unit = {
    withSQLConf(
      "spark.hadoop.fs.file.impl" -> cls.getName,
      "spark.hadoop.fs.file.impl.disable.cache" -> "true")(f)
  }

  test("the type, nullability, determinism and folding") {
    Seq(ToFile(path), TryToFile(path)).foreach { expr =>
      assert(expr.dataType === FileType())
      assert(!expr.foldable)
      assert(expr.deterministic)
      assert(expr.expensive)
      assert(expr.nullIntolerant)
      assert(LoadFileContent.readsFile(expr))
      assert(LoadFileContent.readsFileInExpression(expr))
      // A literal path does not make it foldable: no file is looked up while planning.
      assert(!expr.withNewChildren(Seq(Literal("/x"))).foldable)
    }
    assert(ToFile(path).throwable)
    assert(!TryToFile(path).throwable)
    // TO_FILE gives NULL only for a NULL path, TRY_TO_FILE also for a failure.
    assert(!ToFile(Literal("/x")).nullable)
    assert(ToFile(path).nullable)
    assert(TryToFile(Literal("/x")).nullable)
    // A deterministic expression of a nondeterministic path is not deterministic.
    assert(!ToFile(Uuid(Some(0L))).deterministic)
  }

  test("sql, toString and the canonical form") {
    assert(ToFile(path).sql === s"to_file(${path.sql})")
    assert(TryToFile(path).sql === s"try_to_file(${path.sql})")
    assert(ToFile(path).toString === s"to_file(${path.toString})")
    assert(TryToFile(path).toString === s"try_to_file(${path.toString})")
    assert(ToFile(path).semanticEquals(ToFile(path)))
    assert(!ToFile(path).semanticEquals(TryToFile(path)))
  }

  test("a STRING of any collation, or NULL, is accepted") {
    Seq[String => Expression](
      p => ToFile(Literal(p)), p => TryToFile(Literal(p))).foreach { make =>
      assert(make("/x").checkInputDataTypes().isSuccess)
    }
    assert(ToFile(Literal.create("/x", StringType("UTF8_LCASE"))).checkInputDataTypes()
      .isSuccess)
    assert(ToFile(Literal(null, NullType)).checkInputDataTypes().isSuccess)
    assert(TryToFile(Literal(null, NullType)).checkInputDataTypes().isSuccess)
  }

  test("other types are rejected") {
    Seq(Literal(1), Literal(Array[Byte](1)), Literal(true)).foreach { child =>
      Seq(ToFile(child), TryToFile(child)).foreach { expr =>
        assert(expr.checkInputDataTypes() ===
          DataTypeMismatch(
            errorSubClass = "UNEXPECTED_INPUT_TYPE",
            messageParameters = Map(
              "paramIndex" -> "first",
              "requiredType" -> "\"STRING\"",
              "inputSql" -> s"\"${child.sql}\"",
              "inputType" -> s"\"${child.dataType.sql}\"")))
      }
    }
    assert(ToFile(Literal.create(null, BinaryType)).checkInputDataTypes().isFailure)
    assert(ToFile(Literal.create(null, IntegerType)).checkInputDataTypes().isFailure)
  }

  test("the FILE type must be enabled") {
    withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "false") {
      Seq(ToFile(Literal("/x")), TryToFile(Literal("/x"))).foreach { expr =>
        checkError(
          exception = intercept[AnalysisException](expr.checkInputDataTypes()),
          condition = "UNSUPPORTED_FILE_TYPE",
          parameters = Map.empty)
      }
    }
  }

  test("a NULL path is NULL") {
    Seq(ToFile(path), TryToFile(path)).foreach { expr =>
      checkEvaluation(expr, null, input(null))
    }
    checkEvaluation(ToFile(Literal(null, NullType)), null)
    checkEvaluation(TryToFile(Literal(null, NullType)), null)
  }

  test("the uri is the path as given, with the size of the file") {
    withFile("0123456789") { file =>
      val paths = Seq(
        file.getAbsolutePath,
        file.toURI.toString,
        "file://" + file.getAbsolutePath,
        // The path is not normalized.
        file.getParent + "/./" + file.getName,
        file.getParent + "//" + file.getName)
      paths.foreach { p =>
        Seq(ToFile(path), TryToFile(path)).foreach { expr =>
          // The local file system reports no etag, so there is no checksum.
          checkEvaluation(expr, fileRow(p, 10L), input(p))
        }
      }
    }
  }

  test("an empty file") {
    withFile("") { file =>
      checkEvaluation(ToFile(path), fileRow(file.getAbsolutePath, 0L), input(file.getAbsolutePath))
    }
  }

  test("the fields of the value") {
    withFile("abc") { file =>
      val p = file.getAbsolutePath
      val toFile = ToFile(Literal(p))
      def field(i: Int): Expression = GetStructField(toFile, i)
      checkEvaluation(field(FileType.URI_INDEX), UTF8String.fromString(p))
      checkEvaluation(field(FileType.OFFSET_INDEX), null)
      checkEvaluation(field(FileType.SIZE_INDEX), 3L)
      checkEvaluation(field(FileType.CONTENT_TYPE_INDEX), null)
      checkEvaluation(field(FileType.CHECKSUM_INDEX), null)
      checkEvaluation(field(FileType.INLINE_INDEX), null)
    }
  }

  test("the checksum is the etag that the file system reports") {
    withTempDir { dir =>
      val expected = Seq(
        "plain" -> "ETAG:\"abc\"",
        "quoted" -> "ETAG:\"abc\"",
        "weak" -> "ETAG:W/\"abc\"",
        "empty" -> null,
        "none" -> null)
      withFileSystem(classOf[ToFileSuite.EtagFileSystem]) {
        expected.foreach { case (name, checksum) =>
          val file = new File(dir, name)
          Files.write(file.toPath, Array[Byte](1, 2))
          val p = file.getAbsolutePath
          checkEvaluation(ToFile(path), fileRow(p, 2L, checksum), input(p))
        }
      }
    }
  }

  test("FileChecksums.fromStatus") {
    def status(etag: String): FileStatus = new ToFileSuite.EtagStatus(
      new FileStatus(1L, false, 1, 1L, 0L, new Path("/x")), etag)
    assert(FileChecksums.fromStatus(status("abc")) === Some("ETAG:\"abc\""))
    assert(FileChecksums.fromStatus(status("\"abc\"")) === Some("ETAG:\"abc\""))
    assert(FileChecksums.fromStatus(status("W/\"abc\"")) === Some("ETAG:W/\"abc\""))
    // Not quoted: a lone quote, and a weak marker without quotes.
    assert(FileChecksums.fromStatus(status("\"")) === Some("ETAG:\"\"\""))
    assert(FileChecksums.fromStatus(status("W/abc")) === Some("ETAG:\"W/abc\""))
    assert(FileChecksums.fromStatus(status("")) === None)
    assert(FileChecksums.fromStatus(status(null)) === None)
    assert(FileChecksums.fromStatus(new FileStatus(1L, false, 1, 1L, 0L, new Path("/x"))) === None)
  }

  test("a missing file fails, or gives NULL with TRY_TO_FILE") {
    withTempDir { dir =>
      val missing = new File(dir, "missing.txt").getAbsolutePath
      checkErrorInExpression[SparkRuntimeException](
        ToFile(path), input(missing), "TO_FILE_ERROR.FILE_NOT_EXISTS", Map("path" -> missing))
      checkEvaluation(TryToFile(path), null, input(missing))
    }
  }

  test("a directory and an invalid path fail, or give NULL with TRY_TO_FILE") {
    withTempDir { dir =>
      val p = dir.getAbsolutePath
      checkErrorInExpression[SparkRuntimeException](
        ToFile(path), input(p), "TO_FILE_ERROR.FAILED_TO_READ_FILE",
        Map("path" -> p, "cause" -> new PathIsDirectoryException(p).getMessage))
      checkEvaluation(TryToFile(path), null, input(p))
    }
    Seq("", "file:").foreach { p =>
      val e = intercept[SparkRuntimeException](ToFile(path).eval(input(p)))
      assert(e.getCondition === "TO_FILE_ERROR.FAILED_TO_READ_FILE")
      assert(e.getCause.isInstanceOf[IllegalArgumentException])
      checkEvaluation(TryToFile(path), null, input(p))
    }
  }

  test("a lookup that the file system denies fails as unauthorized") {
    withFile("abc") { file =>
      val p = file.getAbsolutePath
      Seq(classOf[ToFileSuite.DenyingFileSystem],
          classOf[ToFileSuite.AccessControlDenyingFileSystem]).foreach { cls =>
        withFileSystem(cls) {
          checkErrorInExpression[SparkRuntimeException](
            ToFile(path), input(p), "TO_FILE_AUTHORIZATION_ERROR.READ_UNAUTHORIZED",
            Map("path" -> p))
          checkEvaluation(TryToFile(path), null, input(p))
        }
      }
    }
  }

  test("a transient failure fails TRY_TO_FILE too") {
    withFile("abc") { file =>
      val p = file.getAbsolutePath
      withFileSystem(classOf[ToFileSuite.TimingOutFileSystem]) {
        Seq(ToFile(path), TryToFile(path)).foreach { expr =>
          checkErrorInExpression[SparkRuntimeException](
            expr, input(p), "TO_FILE_ERROR.FAILED_TO_READ_FILE",
            Map("path" -> p, "cause" -> "timed out"))
        }
      }
    }
    // A scheme without a file system may be a configuration that is not there yet.
    val p = "nosuchscheme:///x"
    Seq(ToFile(path), TryToFile(path)).foreach { expr =>
      val e = intercept[SparkRuntimeException](expr.eval(input(p)))
      assert(e.getCondition === "TO_FILE_ERROR.FAILED_TO_READ_FILE")
    }
  }

  test("a failure to set up the storage keeps its own error") {
    // In a task, the storage of an expression that no analyzer bound fails to be set up while
    // testing. That failure is not a failed lookup of the path, also for TRY_TO_FILE.
    Seq(ToFile(path), TryToFile(path)).foreach { expr =>
      // Compiled outside the task, whose SQL configuration is read-only.
      val generated = GenerateMutableProjection.generate(Seq(expr))
      Seq[InternalRow => Any](expr.eval, generated(_)).foreach { evaluate =>
        TaskContext.setTaskContext(TaskContext.empty())
        try {
          val e = intercept[SparkException](evaluate(input("/no/such/file")))
          assert(e.getCondition === "INTERNAL_ERROR", e)
          assert(e.getMessage.contains("without the Hadoop configuration of the session"), e)
        } finally {
          TaskContext.unset()
        }
      }
    }
  }

  test("TRY_TO_FILE does not turn a missing file into NULL when the lookup was interrupted") {
    withFile("abc") { file =>
      val p = file.getAbsolutePath
      withFileSystem(classOf[LoadFileContentSuite.FlagInterruptingStatusFileSystem]) {
        try {
          val e = intercept[SparkRuntimeException](TryToFile(path).eval(input(p)))
          assert(e.getCondition === "TO_FILE_ERROR.FILE_NOT_EXISTS")
          assert(Thread.currentThread().isInterrupted, "The interrupt flag must stay set.")
        } finally {
          Thread.interrupted()
        }
      }
      withFileSystem(classOf[LoadFileContentSuite.InterruptedStatusFileSystem]) {
        val e = intercept[SparkRuntimeException](TryToFile(path).eval(input(p)))
        assert(e.getCondition === "TO_FILE_ERROR.FILE_NOT_EXISTS")
        assert(!Thread.currentThread().isInterrupted)
      }
    }
  }

  test("each code generation mode") {
    withFile("abc") { file =>
      val p = file.getAbsolutePath
      CodegenObjectFactoryMode.values.filter(_ != CodegenObjectFactoryMode.FALLBACK).foreach {
        mode =>
          withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> mode.toString) {
            checkEvaluation(ToFile(path), fileRow(p, 3L), input(p))
            checkEvaluation(TryToFile(path), fileRow(p, 3L), input(p))
            checkEvaluation(TryToFile(path), null, input(p + ".missing"))
            checkEvaluation(ToFile(Literal(p)), fileRow(p, 3L))
          }
      }
    }
  }
}

object ToFileSuite {

  /** A status that reports `etag` through [[EtagSource]]. */
  class EtagStatus(status: FileStatus, etag: String) extends FileStatus(status) with EtagSource {
    override def getEtag: String = etag
  }

  /** A local file system whose statuses report an etag that depends on the name of the file. */
  class EtagFileSystem extends RawLocalFileSystem {
    override def getFileStatus(path: Path): FileStatus = {
      val status = super.getFileStatus(path)
      path.getName match {
        case "plain" => new EtagStatus(status, "abc")
        case "quoted" => new EtagStatus(status, "\"abc\"")
        case "weak" => new EtagStatus(status, "W/\"abc\"")
        case "empty" => new EtagStatus(status, "")
        case _ => status
      }
    }
  }

  /** A local file system that refuses to look up a status. */
  class DenyingFileSystem extends RawLocalFileSystem {
    override def getFileStatus(path: Path): FileStatus =
      throw new AccessDeniedException(path.toString)
  }

  /** A local file system that refuses to look up a status as HDFS does. */
  class AccessControlDenyingFileSystem extends RawLocalFileSystem {
    override def getFileStatus(path: Path): FileStatus =
      throw new org.apache.hadoop.security.AccessControlException(path.toString)
  }

  /** A local file system whose lookup of a status times out. */
  class TimingOutFileSystem extends RawLocalFileSystem {
    override def getFileStatus(path: Path): FileStatus =
      throw new SocketTimeoutException("timed out")
  }
}
