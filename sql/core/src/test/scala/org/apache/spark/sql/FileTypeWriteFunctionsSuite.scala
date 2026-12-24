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
package org.apache.spark.sql

import java.io.File
import java.net.URI
import java.nio.charset.StandardCharsets
import java.nio.file.Files

import org.apache.hadoop.fs.{EtagSource, FileStatus, FileSystem, FSDataOutputStream, Path, RawLocalFileSystem}
import org.apache.hadoop.security.AccessControlException

import org.apache.spark.{SparkConf, SparkThrowable}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

/**
 * Tests CREATE_FILE, COPY_FILE and TRY_COPY_FILE in SQL: the writes of a statement that stores
 * the result, the modes, the arguments, and the errors. The errors of a task are wrapped by Spark,
 * so they are found in the causes of the exception.
 */
class FileTypeWriteFunctionsSuite extends QueryTest with SharedSparkSession {
  import FileTypeWriteFunctionsSuite._

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.FILE_TYPE_ENABLED.key, "true")
    .set(s"spark.hadoop.fs.$DeniedScheme.impl", classOf[DeniedFileSystem].getName)

  // The condition of the first error in the causes of `e` that has one.
  private def conditionOf(e: Throwable): String =
    Iterator.iterate(e)(_.getCause).takeWhile(_ != null).collectFirst {
      case t: SparkThrowable if t.getCondition != null => t.getCondition
    }.orNull

  private def failsWith(condition: String)(f: => Unit): Unit = {
    val e = intercept[Throwable] { f }
    assert(conditionOf(e) === condition, e.toString)
  }

  private def contentOf(path: String): String =
    new String(Files.readAllBytes(new File(path).toPath), StandardCharsets.UTF_8)

  private def fileExpr(uri: String): String =
    s"CAST(named_struct('uri', '$uri', 'offset', CAST(NULL AS BIGINT), " +
      "'size', CAST(NULL AS BIGINT), 'content_type', CAST(NULL AS STRING), " +
      "'checksum', CAST(NULL AS STRING)) AS FILE)"

  test("the default mode writes the file, and a table stores its reference") {
    withTempDir { dir =>
      val file = new File(dir, "hello.txt").getAbsolutePath
      withTable("t") {
        sql("CREATE TABLE t (id INT, f FILE EXTERNAL) USING parquet")
        sql(s"INSERT INTO t SELECT 1, create_file('hello, world', '$file')")
        assert(contentOf(file) === "hello, world")
        checkAnswer(
          sql("SELECT id, CAST(f AS STRING), f.size, f.content_type FROM t"),
          Seq(Row(1, "hello, world", 12L, "text/plain")))
      }
    }
  }

  test("create, skip and copy return the checksum reported by storage") {
    withTempDir { dir =>
      val sourceFile = new File(dir, "input.etag")
      val source = s"$DeniedScheme:${sourceFile.getAbsolutePath}"
      val localSource = fileExpr(sourceFile.toURI.toString)
      val copy = s"$DeniedScheme:${new File(dir, "copy.etag").getAbsolutePath}"
      withTable("etag_files") {
        sql("CREATE TABLE etag_files (id INT, f FILE EXTERNAL) USING parquet")
        sql(s"INSERT INTO etag_files SELECT 1, create_file('first', '$source')")
        sql(s"INSERT INTO etag_files SELECT 2, create_file('second', '$source', 'skip')")
        sql(s"INSERT INTO etag_files SELECT 3, copy_file($localSource, '$copy')")
        checkAnswer(sql("SELECT id, f.checksum FROM etag_files"), Seq(
          Row(1, "ETAG:\"input.etag\""), Row(2, "ETAG:\"input.etag\""),
          Row(3, "ETAG:\"copy.etag\"")))
      }
    }
  }

  test("the arguments can be named, and the content type is the one given") {
    withTempDir { dir =>
      val csv = new File(dir, "rows.csv").getAbsolutePath
      withTable("named") {
        sql("CREATE TABLE named (id INT, f FILE EXTERNAL) USING parquet")
        sql("INSERT INTO named SELECT 2, create_file(content => 'a,b', " +
          s"destination_path => '$csv', if_file_exists => 'Error', content_type => 'text/csv')")
        checkAnswer(
          sql("SELECT f.content_type, f.size FROM named"),
          Seq(Row("text/csv", 3L)))
      }
    }
  }

  test("the default mode fails for an existing file, and skip and overwrite do not") {
    withTempDir { dir =>
      val file = new File(dir, "a.txt").getAbsolutePath
      withTable("modes") {
        sql("CREATE TABLE modes (id INT, f FILE EXTERNAL) USING parquet")
        sql(s"INSERT INTO modes SELECT 1, create_file('first', '$file')")
        failsWith("CREATE_FILE_ERROR.FILE_ALREADY_EXISTS") {
          sql(s"INSERT INTO modes SELECT 2, create_file('second', '$file')")
        }
        // Skip keeps the existing file, and its reference has the size and no content type.
        sql(s"INSERT INTO modes SELECT 3, create_file('third', '$file', 'SKIP')")
        assert(contentOf(file) === "first")
        checkAnswer(
          sql("SELECT id, f.size, f.content_type FROM modes WHERE id = 3"),
          Seq(Row(3, 5L, null)))
        sql(s"INSERT INTO modes SELECT 4, create_file('fourth', '$file', 'Overwrite')")
        assert(contentOf(file) === "fourth")
      }
    }
  }

  test("copy_file copies a file into a table, and the copy keeps the content type") {
    withTempDir { dir =>
      val source = new File(dir, "source.txt").getAbsolutePath
      val copy = new File(dir, "copy.txt").getAbsolutePath
      withTable("src", "copies") {
        sql("CREATE TABLE src (id INT, f FILE EXTERNAL) USING parquet")
        sql("INSERT INTO src SELECT 1, create_file('copied bytes', '" + source +
          "', 'error', 'text/x-source')")
        sql("CREATE TABLE copies (id INT, f FILE EXTERNAL) USING parquet")
        sql(s"INSERT INTO copies SELECT id, copy_file(f, '$copy') FROM src")
        assert(contentOf(copy) === "copied bytes")
        checkAnswer(
          sql("SELECT id, CAST(f AS STRING), f.content_type FROM copies"),
          Seq(Row(1, "copied bytes", "text/x-source")))
      }
    }
  }

  test("try_copy_file gives NULL for a missing source, and copy_file is an error") {
    withTempDir { dir =>
      val missing = new File(dir, "missing.txt").getAbsolutePath
      val copy = new File(dir, "copy.txt").getAbsolutePath
      withTable("try_copies") {
        sql("CREATE TABLE try_copies (f FILE EXTERNAL) USING parquet")
        sql(s"INSERT INTO try_copies SELECT try_copy_file(${fileExpr(missing)}, '$copy')")
        checkAnswer(sql("SELECT f IS NULL FROM try_copies"), Seq(Row(true)))
        assert(!new File(copy).exists())
        failsWith("COPY_FILE_ERROR.FILE_NOT_EXISTS") {
          sql(s"INSERT INTO try_copies SELECT copy_file(${fileExpr(missing)}, '$copy')")
        }
      }
    }
  }

  test("a NULL content is NULL, and a missing content or destination is an error") {
    withTempDir { dir =>
      val file = new File(dir, "a.txt").getAbsolutePath
      withTable("nulls") {
        sql("CREATE TABLE nulls (id INT, f FILE EXTERNAL) USING parquet")
        sql(s"INSERT INTO nulls SELECT 1, create_file(NULL, '$file')")
        checkAnswer(sql("SELECT f IS NULL FROM nulls"), Seq(Row(true)))
        assert(!new File(file).exists())
        val e = intercept[SparkThrowable] {
          sql("SELECT create_file(destination_path => 'x')")
        }
        assert(e.getCondition === "CREATE_FILE_ILLEGAL_USAGE.CONTENT_REQUIRED")
        failsWith("CREATE_FILE_ILLEGAL_USAGE.DESTINATION_PATH_REQUIRED") {
          sql("INSERT INTO nulls SELECT 2, create_file('x', NULL)")
        }
      }
    }
  }

  test("an unknown mode is an error of the statement") {
    withTempDir { dir =>
      val file = new File(dir, "a.txt").getAbsolutePath
      withTable("bad_mode") {
        sql("CREATE TABLE bad_mode (f FILE EXTERNAL) USING parquet")
        failsWith("CREATE_FILE_ILLEGAL_USAGE.IF_FILE_EXISTS_MODE") {
          sql(s"INSERT INTO bad_mode SELECT create_file('x', '$file', 'bogus')")
        }
        failsWith("COPY_FILE_ILLEGAL_USAGE.IF_FILE_EXISTS_MODE") {
          sql(s"INSERT INTO bad_mode SELECT copy_file(${fileExpr(file)}, '$file', 'bogus')")
        }
      }
    }
  }

  test("the functions are rejected when the FILE type is disabled") {
    withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "false") {
      val e = intercept[AnalysisException] {
        sql("SELECT create_file('x', '/a')")
      }
      assert(e.getCondition === "UNSUPPORTED_FILE_TYPE")
    }
  }

  test("a write to a denied path and a copy of a denied file fail with the authorization errors") {
    withTempDir { dir =>
      val locked = s"$DeniedScheme://${new File(dir, "locked.txt").getAbsolutePath}"
      withTable("denied") {
        sql("CREATE TABLE denied (f FILE EXTERNAL) USING parquet")
        failsWith("CREATE_FILE_AUTHORIZATION_ERROR.WRITE_UNAUTHORIZED") {
          sql(s"INSERT INTO denied SELECT create_file('x', '$locked')")
        }
        val secret = new File(dir, "secret.txt")
        Files.write(secret.toPath, "top".getBytes(StandardCharsets.UTF_8))
        val source = s"$DeniedScheme://${secret.getAbsolutePath}"
        val copy = new File(dir, "copy.txt").getAbsolutePath
        failsWith("COPY_FILE_AUTHORIZATION_ERROR.READ_UNAUTHORIZED") {
          sql(s"INSERT INTO denied SELECT copy_file(${fileExpr(source)}, '$copy')")
        }
        // TRY_COPY_FILE gives NULL for a source that cannot be read.
        sql(s"INSERT INTO denied SELECT try_copy_file(${fileExpr(source)}, '$copy')")
        checkAnswer(sql("SELECT f IS NULL FROM denied"), Seq(Row(true)))
        assert(!new File(copy).exists())
      }
    }
  }
}

object FileTypeWriteFunctionsSuite {

  /** The scheme of the local file system that refuses some files, see [[DeniedFileSystem]]. */
  val DeniedScheme = "deniedlocal"

  /**
   * The local file system under a scheme of its own. It refuses to create a file whose name starts
   * with `locked`, and to read the status of a file whose name starts with `secret`. It reports
   * a synthetic ETag for .etag files to exercise checksum propagation without an object store.
   */
  class DeniedFileSystem extends RawLocalFileSystem {
    override def getScheme: String = DeniedScheme

    override def getUri: URI = URI.create(s"$DeniedScheme:///")

    override def create(f: Path, overwrite: Boolean): FSDataOutputStream = {
      if (f.getName.startsWith("locked")) throw new AccessControlException(s"Denied: $f")
      FileSystem.getLocal(getConf).getRawFileSystem.create(new Path(f.toUri.getPath), overwrite)
    }

    override def getFileStatus(f: Path): FileStatus = {
      if (f.getName.startsWith("secret")) throw new AccessControlException(s"Denied: $f")
      val local = FileSystem.getLocal(getConf).getRawFileSystem
      val status = local.getFileStatus(new Path(f.toUri.getPath))
      if (f.getName.endsWith(".etag")) {
        new FileStatus(status) with EtagSource {
          override def getEtag: String = f.getName
        }
      } else {
        status
      }
    }
  }
}
