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
import java.nio.charset.StandardCharsets
import java.nio.file.Files

import org.apache.hadoop.fs.PathIsDirectoryException
import org.apache.hadoop.security.AccessControlException

import org.apache.spark.{SparkFunSuite, SparkRuntimeException}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.expressions.{EmptyRow, Literal}
import org.apache.spark.sql.types.{BinaryType, FileType, IntegerType, StringType}
import org.apache.spark.unsafe.types.UTF8String

/**
 * Tests [[CreateFile]] through its evaluation on the local file system. The storage and the
 * content types are in [[HadoopFileStorageWriteSuite]] and [[ContentTypesSuite]].
 */
class CreateFileSuite extends SparkFunSuite {

  private def str(s: String): Literal = Literal.create(UTF8String.fromString(s), StringType)

  private def nullStr: Literal = Literal.create(null, StringType)

  private def create(
      content: Literal,
      destination: String,
      mode: Literal = nullStr,
      contentType: Literal = nullStr): CreateFile =
    CreateFile(content, str(destination), mode, contentType)

  private def contentOf(path: String): String =
    new String(Files.readAllBytes(new File(path).toPath), StandardCharsets.UTF_8)

  // The fields of a FILE value that a write returns.
  private def uriOf(value: Any): String =
    value.asInstanceOf[InternalRow].getUTF8String(FileType.URI_INDEX).toString

  private def sizeOf(value: Any): Long =
    value.asInstanceOf[InternalRow].getLong(FileType.SIZE_INDEX)

  private def contentTypeOf(value: Any): Option[String] = {
    val row = value.asInstanceOf[InternalRow]
    if (row.isNullAt(FileType.CONTENT_TYPE_INDEX)) None
    else Some(row.getUTF8String(FileType.CONTENT_TYPE_INDEX).toString)
  }

  private def checksumOf(value: Any): Option[String] = {
    val row = value.asInstanceOf[InternalRow]
    if (row.isNullAt(FileType.CHECKSUM_INDEX)) None
    else Some(row.getUTF8String(FileType.CHECKSUM_INDEX).toString)
  }

  test("the type, the nullability and the flags of a write") {
    val expr = create(str("x"), "/unused")
    assert(expr.dataType === FileType.external)
    assert(expr.nullable)
    assert(!expr.deterministic)
    assert(!expr.foldable)
    assert(expr.stateful)
    assert(expr.expensive)
    assert(expr.prettyName === "create_file")
  }

  test("a STRING and a BINARY content are written, and the result is the file") {
    withTempDir { dir =>
      val text = new File(dir, "text.txt").getAbsolutePath
      val result = create(str("hello"), text).eval(EmptyRow)
      assert(contentOf(text) === "hello")
      assert(uriOf(result) === new File(text).toURI.toString)
      assert(sizeOf(result) === 5L)
      // The content type is inferred from the bytes, and the checksum is not reported locally.
      assert(contentTypeOf(result) === Some("text/plain"))
      assert(checksumOf(result) === None)

      // A name without an extension, so that the name tells nothing of the type.
      val binary = new File(dir, "data").getAbsolutePath
      val bytes = Literal.create(Array[Byte](1, 2, 3), BinaryType)
      val binaryResult = CreateFile(bytes, str(binary), nullStr, nullStr).eval(EmptyRow)
      assert(Files.readAllBytes(new File(binary).toPath).toSeq === Seq[Byte](1, 2, 3))
      assert(sizeOf(binaryResult) === 3L)
      assert(contentTypeOf(binaryResult) === None)
    }
  }

  test("binary content can take its type from the destination name") {
    withTempDir { dir =>
      val path = new File(dir, "data.pdf").getAbsolutePath
      val bytes = Literal.create(Array[Byte](1, 2, 3), BinaryType)
      assert(contentTypeOf(create(bytes, path).eval(EmptyRow)) === Some("application/pdf"))
    }
  }

  test("relative destinations return qualified references for a write and a skip") {
    withTempDir { dir =>
      val file = new File(dir, "relative.txt")
      val cwd = new File(System.getProperty("user.dir")).toPath
      val relative = cwd.relativize(file.toPath).toString
      val written = create(str("first"), relative).eval(EmptyRow)
      val skipped = create(str("second"), relative, str("skip")).eval(EmptyRow)
      assert(uriOf(written) === file.toURI.toString)
      assert(uriOf(skipped) === file.toURI.toString)
      assert(contentOf(file.getAbsolutePath) === "first")
    }
  }

  test("a content type that is given is the content type of the result") {
    withTempDir { dir =>
      val path = new File(dir, "a.txt").getAbsolutePath
      val result = create(str("hello"), path, contentType = str("application/x-custom"))
        .eval(EmptyRow)
      assert(contentTypeOf(result) === Some("application/x-custom"))
    }
  }

  test("a NULL content gives NULL, without a write") {
    withTempDir { dir =>
      val path = new File(dir, "a.txt").getAbsolutePath
      assert(create(nullStr, path).eval(EmptyRow) === null)
      assert(!new File(path).exists())
    }
  }

  test("a NULL destination path is an error") {
    checkError(
      exception = intercept[SparkRuntimeException] {
        CreateFile(str("x"), nullStr, nullStr, nullStr).eval(EmptyRow)
      },
      condition = "CREATE_FILE_ILLEGAL_USAGE.DESTINATION_PATH_REQUIRED",
      sqlState = Some("22023"),
      parameters = Map.empty)
  }

  test("an existing file fails the default write and is kept") {
    withTempDir { dir =>
      val path = new File(dir, "a.txt").getAbsolutePath
      create(str("first"), path).eval(EmptyRow)
      checkError(
        exception = intercept[SparkRuntimeException] {
          create(str("second"), path).eval(EmptyRow)
        },
        condition = "CREATE_FILE_ERROR.FILE_ALREADY_EXISTS",
        sqlState = Some("58030"),
        parameters = Map("path" -> path))
      assert(contentOf(path) === "first")
    }
  }

  test("a directory at the destination is a failed write, not an existing file") {
    withTempDir { dir =>
      val path = dir.getAbsolutePath
      // A directory is not a file that "skip" could keep or "overwrite" could replace, so no mode
      // answers with FILE_ALREADY_EXISTS, which suggests those modes.
      Seq("error", "skip", "overwrite").foreach { mode =>
        val e = intercept[SparkRuntimeException] {
          create(str("x"), path, mode = str(mode)).eval(EmptyRow)
        }
        assert(e.getCondition === "CREATE_FILE_ERROR.FAILED_TO_WRITE_FILE", mode)
        assert(e.getMessageParameters.get("path") === path)
      }
      checkError(
        exception = intercept[SparkRuntimeException] {
          create(str("x"), path).eval(EmptyRow)
        },
        condition = "CREATE_FILE_ERROR.FAILED_TO_WRITE_FILE",
        sqlState = Some("58030"),
        parameters = Map(
          "path" -> path,
          "cause" -> new PathIsDirectoryException("file:" + path).getMessage))
      assert(dir.isDirectory)
    }
  }

  test("the modes overwrite and skip, case insensitively") {
    withTempDir { dir =>
      val path = new File(dir, "a.txt").getAbsolutePath
      create(str("first"), path).eval(EmptyRow)

      create(str("second"), path, mode = str("OVERWRITE")).eval(EmptyRow)
      assert(contentOf(path) === "second")

      // A skipped write returns the existing file: its size and checksum, and no content type.
      val skipped = create(str("third"), path, mode = str("Skip"), contentType = str("text/x"))
        .eval(EmptyRow)
      assert(contentOf(path) === "second")
      assert(uriOf(skipped) === new File(path).toURI.toString)
      assert(sizeOf(skipped) === 6L)
      assert(contentTypeOf(skipped) === None)

      // A skip of a missing file writes it.
      val missing = new File(dir, "b.txt").getAbsolutePath
      create(str("new"), missing, mode = str("skip")).eval(EmptyRow)
      assert(contentOf(missing) === "new")
    }
  }

  test("an unknown mode is an error, whether or not the file exists") {
    withTempDir { dir =>
      val path = new File(dir, "a.txt").getAbsolutePath
      def assertUnknownMode(): Unit = {
        checkError(
          exception = intercept[SparkRuntimeException] {
            create(str("x"), path, mode = str("bogus")).eval(EmptyRow)
          },
          condition = "CREATE_FILE_ILLEGAL_USAGE.IF_FILE_EXISTS_MODE",
          sqlState = Some("22023"),
          parameters = Map("input" -> "bogus"))
      }
      assertUnknownMode()
      assert(!new File(path).exists())
      create(str("original"), path).eval(EmptyRow)
      assertUnknownMode()
      assert(contentOf(path) === "original")
    }
  }

  test("the content is a STRING or BINARY, and the arguments are STRING") {
    def check(expr: CreateFile): Boolean = expr.checkInputDataTypes().isSuccess
    assert(check(CreateFile(str("x"), str("/a"), nullStr, nullStr)))
    assert(check(CreateFile(Literal(null, IntegerType), str("/a"), nullStr, nullStr)) === false)
    assert(check(CreateFile(str("x"), Literal(1), nullStr, nullStr)) === false)
    assert(check(CreateFile(str("x"), str("/a"), Literal(1), nullStr)) === false)
    assert(check(CreateFile(str("x"), str("/a"), nullStr, Literal(1))) === false)
    assert(CreateFile(Literal(1), str("/a"), nullStr, nullStr).checkInputDataTypes()
      .isInstanceOf[DataTypeMismatch])
  }

  test("the write errors map the Hadoop exceptions to the error conditions") {
    val denied = CreateFile.writeError("/a", new AccessControlException("denied"))
    checkError(
      exception = denied.asInstanceOf[SparkRuntimeException],
      condition = "CREATE_FILE_AUTHORIZATION_ERROR.WRITE_UNAUTHORIZED",
      sqlState = Some("42501"),
      parameters = Map("path" -> "/a"))
    val failed = CreateFile.writeError("/a", new java.io.IOException("disk full"))
    assert(failed.asInstanceOf[SparkRuntimeException].getCondition ===
      "CREATE_FILE_ERROR.FAILED_TO_WRITE_FILE")
    val other = new IllegalStateException("bug")
    assert(CreateFile.writeError("/a", other) eq other)
  }
}
