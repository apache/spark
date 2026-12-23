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

package org.apache.spark.sql.execution.datasources

import java.io.File
import java.nio.charset.StandardCharsets

import org.apache.hadoop.fs.Path

import org.apache.spark.SparkThrowable
import org.apache.spark.sql.execution.datasources.orc.OrcUtils
import org.apache.spark.sql.internal.SQLConf

/**
 * Binds [[ArchiveReadSuiteBase]]'s hooks to ORC (entries unpacked to a local file for footer
 * random access). ORC is self-describing, so the base's schema-inference tests run too.
 */
trait OrcArchiveReadBase extends ArchiveReadSuiteBase {

  override protected def format: String = "orc"

  override protected def fileExtension: String = "orc"

  override protected def readOptions: Map[String, String] = Map.empty

  override protected def readSchema: String = "id INT, name STRING"

  // ORC has authoritative per-file schemas and only unions under `mergeSchema`, so it opts out of
  // the by-name default-inference union (covered by the shared localize-path tests instead).
  override protected def supportsSchemaMerge: Boolean = false

  // ORC samples one part-file for non-merge inference.
  override protected def inferenceSamplesOneFile: Boolean = true

  // ORC unpacks each entry to a local temp file for footer random access.
  override protected def localizesEntries: Boolean = true

  override protected def archiveTempDirPrefix: String = "orc-archive"

  override protected def vectorizedReaderConfKey: Option[String] =
    Some(SQLConf.ORC_VECTORIZED_READER_ENABLED.key)

  import testImplicits._

  // Archive-named entries that fail to open as archives without an IOException at the failure's
  // root: CANNOT_READ_NESTED_TAR_ARCHIVE, a tar header that fails to parse (an IOException caused
  // by an IllegalArgumentException), and CANNOT_READ_ZIP_ENTRY.
  private val unreadableNestedEntries = Seq(
    "a short tar-named entry" ->
      ("status.tar" -> "{\"error\": \"not found\"}".getBytes(StandardCharsets.UTF_8)),
    "a tar-named entry of text" ->
      ("status.tar" -> ("not a tar archive, " * 32).getBytes(StandardCharsets.UTF_8)),
    "a nested zip with an encrypted entry" ->
      ("inner.zip" -> ZipArchiveTestUtils.encryptedEntryZip(s"secret.$fileExtension", "x")))

  /** Writes good.<ext> with columns id and name, and bad.<ext>, holding `bad` between ORC files. */
  private def writeGoodAndBad(dir: File, bad: (String, Array[Byte])): (File, File) = {
    val good = new File(dir, s"good.${archiveExtensions.head}")
    writeArchive(good, Seq(entryName(0) -> encodeFile(sampleDf((1, "Alice")))))
    val badArchive = new File(dir, s"bad.${archiveExtensions.head}")
    writeArchive(badArchive, Seq(
      entryName(0) -> encodeFile(Seq((2, "Bob", "x")).toDF("id", "name", "extra")),
      bad,
      entryName(1) -> encodeFile(sampleDf((3, "Carol")))))
    (good, badArchive)
  }

  unreadableNestedEntries.foreach { case (label, bad) =>
    test(s"ORC mergeSchema inference skips an archive holding $label (ignoreCorruptFiles)") {
      withTempDir { dir =>
        writeGoodAndBad(dir, bad)
        withSQLConf(SQLConf.IGNORE_CORRUPT_FILES.key -> "true") {
          assert(inferredSchema(Seq(dir.getCanonicalPath), Map("mergeSchema" -> "true"))
            .fieldNames.toSeq == Seq("id", "name"))
        }
      }
    }
  }

  test("ORC inference skips an archive whose first entry is a short tar-named entry") {
    withTempDir { dir =>
      val good = new File(dir, s"good.${archiveExtensions.head}")
      writeArchive(good, Seq(entryName(0) -> encodeFile(sampleDf((1, "Alice")))))
      val bad = new File(dir, s"bad.${archiveExtensions.head}")
      writeArchive(bad, Seq(unreadableNestedEntries.head._2))
      val conf = spark.sessionState.newHadoopConf()
      // Listed bad first, so inference reaches the good archive only if it skips the bad one.
      val files = Seq(bad, good).map { f =>
        val path = new Path(f.toURI)
        path.getFileSystem(conf).getFileStatus(path)
      }
      withSQLConf(SQLConf.IGNORE_CORRUPT_FILES.key -> "true") {
        val schema = OrcUtils.readSchema(spark, files, Map.empty[String, String])
        assert(schema.map(_.fieldNames.toSeq) == Some(Seq("id", "name")))
      }
    }
  }

  test("ORC mergeSchema inference still fails on a short tar-named entry without " +
      "ignoreCorruptFiles") {
    withTempDir { dir =>
      writeGoodAndBad(dir, unreadableNestedEntries.head._2)
      withSQLConf(SQLConf.IGNORE_CORRUPT_FILES.key -> "false") {
        val e = intercept[Exception](
          inferredSchema(Seq(dir.getCanonicalPath), Map("mergeSchema" -> "true")))
        assert(Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).exists {
          case t: SparkThrowable => t.getCondition == "CANNOT_READ_NESTED_TAR_ARCHIVE"
          case _ => false
        }, s"got $e")
      }
    }
  }
}

class OrcTarArchiveReadSuite
  extends ArchiveReadSuiteBase
  with OrcArchiveReadBase
  with TarArchiveReadBase

class OrcZipArchiveReadSuite
  extends ArchiveReadSuiteBase
  with OrcArchiveReadBase
  with ZipArchiveReadBase

class OrcSevenZArchiveReadSuite
  extends ArchiveReadSuiteBase
  with OrcArchiveReadBase
  with SevenZArchiveReadBase
