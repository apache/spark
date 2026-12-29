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

import org.apache.hadoop.fs.{FileAlreadyExistsException, PathIsDirectoryException}
import org.apache.hadoop.security.AccessControlException

import org.apache.spark.{SparkFunSuite, SparkRuntimeException}
import org.apache.spark.sql.catalyst.{InternalRow, SQLConfHelper}
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.expressions.{BoundReference, GenericInternalRow, Literal}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{FileType, StringType}
import org.apache.spark.unsafe.types.UTF8String

/**
 * Tests [[CopyFile]] and [[TryCopyFile]] through their evaluation on the local file system. The
 * source is a FILE value: its inline bytes, or the bytes of its range in a file.
 */
class CopyFileSuite extends SparkFunSuite with SQLConfHelper {

  private val source = BoundReference(0, FileType(), nullable = true)

  private def str(s: String): Literal = Literal.create(UTF8String.fromString(s), StringType)

  private def nullStr: Literal = Literal.create(null, StringType)

  // A FILE value, in the order of its fields.
  private def fileRow(
      uri: String,
      offset: java.lang.Long = null,
      size: java.lang.Long = null,
      contentType: String = null,
      inline: Array[Byte] = null): InternalRow = new GenericInternalRow(Array[Any](
    if (uri == null) null else UTF8String.fromString(uri),
    offset,
    size,
    if (contentType == null) null else UTF8String.fromString(contentType),
    null,
    inline))

  private def run(expr: CopyFileBase, file: InternalRow): Any =
    expr.eval(new GenericInternalRow(Array[Any](file)))

  private def copy(destination: String, mode: Literal = nullStr): CopyFile =
    CopyFile(source, str(destination), mode)

  private def tryCopy(destination: String, mode: Literal = nullStr): TryCopyFile =
    TryCopyFile(source, str(destination), mode)

  private def contentOf(path: String): String =
    new String(Files.readAllBytes(new File(path).toPath), StandardCharsets.UTF_8)

  private def fileUri(file: File): String = file.toURI.toString

  // A file of the ten digits.
  private def withDigits(f: File => Unit): Unit = withTempDir { dir =>
    val file = new File(dir, "source.txt")
    Files.write(file.toPath, "0123456789".getBytes(StandardCharsets.UTF_8))
    f(file)
  }

  private def sizeOf(value: Any): Long =
    value.asInstanceOf[InternalRow].getLong(FileType.SIZE_INDEX)

  private def uriOf(value: Any): String =
    value.asInstanceOf[InternalRow].getUTF8String(FileType.URI_INDEX).toString

  private def contentTypeOf(value: Any): Option[String] = {
    val row = value.asInstanceOf[InternalRow]
    if (row.isNullAt(FileType.CONTENT_TYPE_INDEX)) None
    else Some(row.getUTF8String(FileType.CONTENT_TYPE_INDEX).toString)
  }

  test("the type and the flags of a copy") {
    assert(copy("/a").dataType === FileType.external)
    assert(copy("/a").nullable)
    assert(!copy("/a").deterministic)
    assert(!copy("/a").foldable)
    assert(copy("/a").prettyName === "copy_file")
    assert(tryCopy("/a").prettyName === "try_copy_file")
    assert(!copy("/a").checkInputDataTypes().isFailure)
    assert(CopyFile(Literal(1), str("/a"), nullStr).checkInputDataTypes()
      .isInstanceOf[DataTypeMismatch])
    assert(CopyFile(source, Literal(1), nullStr).checkInputDataTypes()
      .isInstanceOf[DataTypeMismatch])
  }

  test("a copy of a whole file writes its bytes and returns the copy") {
    withDigits { file =>
      withTempDir { dir =>
        val destination = new File(dir, "copy.txt").getAbsolutePath
        val result = run(copy(destination), fileRow(fileUri(file)))
        assert(contentOf(destination) === "0123456789")
        assert(uriOf(result) === fileUri(new File(destination)))
        assert(sizeOf(result) === 10L)
        // The source sets no content type, so the copy has the inferred one.
        assert(contentTypeOf(result) === Some("text/plain"))
      }
    }
  }

  test("the content type of the source is kept by the copy") {
    withDigits { file =>
      withTempDir { dir =>
        val destination = new File(dir, "copy.txt").getAbsolutePath
        val result = run(copy(destination),
          fileRow(fileUri(file), contentType = "application/x-source"))
        assert(contentTypeOf(result) === Some("application/x-source"))
      }
    }
  }

  test("a range copy returns a whole-file reference to the copied bytes") {
    withDigits { file =>
      withTempDir { dir =>
        val destination = new File(dir, "copy.txt").getAbsolutePath
        val result = run(copy(destination),
          fileRow(fileUri(file), offset = java.lang.Long.valueOf(2L),
            size = java.lang.Long.valueOf(3L)))
        assert(contentOf(destination) === "234")
        assert(sizeOf(result) === 3L)
        assert(result.asInstanceOf[InternalRow].isNullAt(FileType.OFFSET_INDEX))
      }
    }
  }

  test("inline bytes are copied, without a file, and take precedence over the uri") {
    withTempDir { dir =>
      val destination = new File(dir, "inline.txt").getAbsolutePath
      val result = run(copy(destination),
        fileRow(uri = null, inline = "inline!".getBytes(StandardCharsets.UTF_8)))
      assert(contentOf(destination) === "inline!")
      assert(sizeOf(result) === 7L)

      val second = new File(dir, "both.txt").getAbsolutePath
      val missing = new File(dir, "missing").toURI.toString
      run(copy(second), fileRow(missing, inline = Array[Byte](65, 66)))
      assert(contentOf(second) === "AB")
    }
  }

  test("a copy of unrecognized bytes can take its type from the destination name") {
    withTempDir { dir =>
      val destination = new File(dir, "copy.pdf").getAbsolutePath
      val result = run(copy(destination), fileRow(uri = null, inline = Array[Byte](1, 2, 3)))
      assert(contentTypeOf(result) === Some("application/pdf"))
    }
  }

  test("an inline source is named without a path in a copy failure") {
    val destination = "unknown-scheme:/copy"
    val e = intercept[SparkRuntimeException] {
      run(copy(destination), fileRow(uri = null, inline = Array[Byte](1)))
    }
    assert(e.getCondition === "COPY_FILE_ERROR.FAILED_TO_COPY_FILE")
    assert(e.getMessage.contains("Failed to copy the inline content to"))
  }

  test("a missing source is an error for COPY_FILE and NULL for TRY_COPY_FILE") {
    withTempDir { dir =>
      val missing = new File(dir, "missing.txt")
      val destination = new File(dir, "copy.txt").getAbsolutePath
      checkError(
        exception = intercept[SparkRuntimeException] {
          run(copy(destination), fileRow(fileUri(missing)))
        },
        condition = "COPY_FILE_ERROR.FILE_NOT_EXISTS",
        sqlState = Some("58030"),
        parameters = Map("path" -> fileUri(missing)))
      assert(run(tryCopy(destination), fileRow(fileUri(missing))) === null)
      assert(!new File(destination).exists())
    }
  }

  test("TRY_COPY_FILE of a missing source is NULL in every mode, even if the destination exists") {
    withTempDir { dir =>
      val missing = new File(dir, "missing.txt")
      val destination = new File(dir, "copy.txt")
      Files.write(destination.toPath, "kept".getBytes(StandardCharsets.UTF_8))
      Seq("error", "skip", "overwrite").foreach { mode =>
        assert(run(tryCopy(destination.getAbsolutePath, str(mode)), fileRow(fileUri(missing))) ===
          null, mode)
        assert(contentOf(destination.getAbsolutePath) === "kept", mode)
      }
    }
  }

  test("an existing destination fails, is kept by skip and replaced by overwrite") {
    withDigits { file =>
      withTempDir { dir =>
        val destination = new File(dir, "copy.txt").getAbsolutePath
        run(copy(destination), fileRow(fileUri(file)))
        checkError(
          exception = intercept[SparkRuntimeException] {
            run(copy(destination), fileRow(fileUri(file)))
          },
          condition = "COPY_FILE_ERROR.FILE_ALREADY_EXISTS",
          sqlState = Some("58030"),
          parameters = Map("path" -> destination))

        Files.write(new File(file.getAbsolutePath).toPath, "abc".getBytes(StandardCharsets.UTF_8))
        val skipped = run(copy(destination, str("skip")), fileRow(fileUri(file)))
        assert(contentOf(destination) === "0123456789")
        // The reference is to the existing file, which has its size and no content type.
        assert(uriOf(skipped) === fileUri(new File(destination)))
        assert(sizeOf(skipped) === 10L)
        assert(contentTypeOf(skipped) === None)

        run(copy(destination, str("OVERWRITE")), fileRow(fileUri(file)))
        assert(contentOf(destination) === "abc")
      }
    }
  }

  test("a directory at the destination is a failed copy, not an existing file") {
    withDigits { file =>
      withTempDir { dir =>
        val path = dir.getAbsolutePath
        // A directory is not a file that "skip" could keep or "overwrite" could replace, so no
        // mode answers with FILE_ALREADY_EXISTS, which suggests those modes.
        Seq("error", "skip", "overwrite").foreach { mode =>
          Seq(copy(path, str(mode)), tryCopy(path, str(mode))).foreach { expr =>
            val e = intercept[SparkRuntimeException] { run(expr, fileRow(fileUri(file))) }
            assert(e.getCondition === "COPY_FILE_ERROR.FAILED_TO_COPY_FILE", mode)
            assert(e.getMessageParameters.get("sourcePath") === fileUri(file))
            assert(e.getMessageParameters.get("destinationPath") === path)
          }
        }
        checkError(
          exception = intercept[SparkRuntimeException] {
            run(copy(path), fileRow(fileUri(file)))
          },
          condition = "COPY_FILE_ERROR.FAILED_TO_COPY_FILE",
          sqlState = Some("58030"),
          parameters = Map(
            "sourcePath" -> fileUri(file),
            "destinationPath" -> path,
            "cause" -> new PathIsDirectoryException("file:" + path).getMessage))
        assert(dir.isDirectory)
      }
    }
  }

  test("a destination that is not written is still an error for TRY_COPY_FILE") {
    withDigits { file =>
      withTempDir { dir =>
        val destination = new File(dir, "copy.txt").getAbsolutePath
        run(copy(destination), fileRow(fileUri(file)))
        checkError(
          exception = intercept[SparkRuntimeException] {
            run(tryCopy(destination), fileRow(fileUri(file)))
          },
          condition = "COPY_FILE_ERROR.FILE_ALREADY_EXISTS",
          sqlState = Some("58030"),
          parameters = Map("path" -> destination))
      }
    }
  }

  test("a NULL file gives NULL, and a NULL destination is an error that names the function") {
    withTempDir { dir =>
      assert(run(copy(new File(dir, "a").getAbsolutePath), null) === null)
      val destination = Literal.create(null, StringType)
      checkError(
        exception = intercept[SparkRuntimeException] {
          run(CopyFile(source, destination, nullStr), fileRow("file:///x"))
        },
        condition = "COPY_FILE_ILLEGAL_USAGE.DESTINATION_PATH_REQUIRED",
        sqlState = Some("22023"),
        parameters = Map("functionName" -> "copy_file"))
      checkError(
        exception = intercept[SparkRuntimeException] {
          run(TryCopyFile(source, destination, nullStr), fileRow("file:///x"))
        },
        condition = "COPY_FILE_ILLEGAL_USAGE.DESTINATION_PATH_REQUIRED",
        sqlState = Some("22023"),
        parameters = Map("functionName" -> "try_copy_file"))
    }
  }

  test("an unknown mode is an error that names the function") {
    checkError(
      exception = intercept[SparkRuntimeException] {
        run(copy("/a", str("bogus")), fileRow("file:///x"))
      },
      condition = "COPY_FILE_ILLEGAL_USAGE.IF_FILE_EXISTS_MODE",
      sqlState = Some("22023"),
      parameters = Map("functionName" -> "copy_file", "input" -> "bogus"))
    assert(CopyFile(source, str("/a"), Literal(1)).checkInputDataTypes()
      .isInstanceOf[DataTypeMismatch])
  }

  test("a value with no data is an error for COPY_FILE and TRY_COPY_FILE") {
    val value = fileRow(uri = null)
    Seq(copy("/unused"), tryCopy("/unused")).foreach { expr =>
      checkError(
        exception = intercept[SparkRuntimeException] {
          run(expr, value)
        },
        condition = "COPY_FILE_ERROR.NO_URI",
        sqlState = Some("58030"),
        parameters = Map.empty)
    }
  }

  test("COPY_FILE and TRY_COPY_FILE fail for invalid sources and reads over the byte limit") {
    withDigits { file =>
      withTempDir { dir =>
        val destination = new File(dir, "copy.txt").getAbsolutePath
        def check(value: InternalRow): Unit = {
          Seq(copy(destination), tryCopy(destination)).foreach { expr =>
            val e = intercept[SparkRuntimeException] {
              run(expr, value)
            }
            assert(e.getCondition === "COPY_FILE_ERROR.FAILED_TO_COPY_FILE")
          }
          assert(!new File(destination).exists())
        }
        check(fileRow(fileUri(dir)))
        check(fileRow(fileUri(file), offset = 8L, size = 3L))
        check(fileRow(fileUri(file), size = 11L))
        withSQLConf(SQLConf.FILE_TYPE_MAX_BYTES_TO_READ.key -> "4") {
          check(fileRow(fileUri(file)))
        }
      }
    }
  }

  test("the write errors map the Hadoop exceptions to the copy error conditions") {
    val exists = CopyFileBase.writeError("src", "/a", new FileAlreadyExistsException("/a"))
    assert(exists.asInstanceOf[SparkRuntimeException].getCondition ===
      "COPY_FILE_ERROR.FILE_ALREADY_EXISTS")
    val denied = CopyFileBase.writeError("src", "/a", new AccessControlException("denied"))
    checkError(
      exception = denied.asInstanceOf[SparkRuntimeException],
      condition = "COPY_FILE_AUTHORIZATION_ERROR.WRITE_UNAUTHORIZED",
      sqlState = Some("42501"),
      parameters = Map("path" -> "/a"))
    val failed = CopyFileBase.writeError("src", "/a", new java.io.IOException("disk full"))
    assert(failed.asInstanceOf[SparkRuntimeException].getCondition ===
      "COPY_FILE_ERROR.FAILED_TO_COPY_FILE")
    val other = new IllegalStateException("bug")
    assert(CopyFileBase.writeError("src", "/a", other) eq other)
  }

}
