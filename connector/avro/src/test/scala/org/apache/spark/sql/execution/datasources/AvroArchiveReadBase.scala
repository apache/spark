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

import java.io.{ByteArrayInputStream, IOException}

import org.apache.avro.file.{DataFileConstants, DataFileStream}
import org.apache.avro.generic.{GenericDatumReader, GenericRecord}

import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.internal.SQLConf

/**
 * Binds [[ArchiveReadSuiteBase]]'s hooks to Avro, adding the Avro-only tests that have no
 * format-agnostic analogue.
 */
trait AvroArchiveReadBase extends ArchiveReadSuiteBase {

  override protected def format: String = "avro"

  override protected def fileExtension: String = "avro"

  // Avro is self-describing; no read options needed.
  override protected def readOptions: Map[String, String] = Map.empty

  override protected def readSchema: String = "id INT, name STRING"

  // Avro takes a single file's writer schema for the whole dataset rather than unioning fields
  // across entries, so it opts out of the shared schema-merge tests.
  override protected def supportsSchemaMerge: Boolean = false

  // Avro's header types are fixed; it does not widen types across entries like content inference.
  override protected def excluded: Seq[String] = super.excluded ++ Seq(
    "archive inference widens a column's type across entries like a directory")

  // ----- Avro-specific tests -------------------------------------------------

  test("Avro: positionalFieldMatching resolves a pruned read against the full schema") {
    // This is a second deserializer construction site, and it is handed a pruned required schema
    // like the per-file reader is (SPARK-59108). The two columns have different types, so a wrong
    // pairing fails the read.
    withArchiveFile() { archive =>
      writeArchive(archive, Seq(entryName(0) -> encodeFile(sampleDf((1, "Alice"), (2, "Bob")))))
      val df = read(
        archive.getCanonicalPath,
        extraOptions = Map("positionalFieldMatching" -> "true"),
        schema = "num INT, label STRING")
      checkAnswer(df.select("label"), Seq(Row("Alice"), Row("Bob")))
      checkAnswer(df.select("num"), Seq(Row(1), Row(2)))
      checkAnswer(df, Seq(Row(1, "Alice"), Row(2, "Bob")))
    }
  }

  test("Avro: a truncated entry fails fast instead of spinning") {
    // A DataFileStream must throw on a truncated entry rather than loop forever. Cut at the header
    // and mid-file; the per-test timeout catches a regression to a spin.
    val full = encodeFile(sampleDf((1, "Alice"), (2, "Bob")))
    Seq(0, 2, DataFileConstants.MAGIC.length, full.length / 2).foreach { len =>
      val ex = intercept[Exception] {
        val stream = new DataFileStream[GenericRecord](
          new ByteArrayInputStream(full.take(len)), new GenericDatumReader[GenericRecord]())
        try while (stream.hasNext) stream.next() finally stream.close()
      }
      assert(ex.isInstanceOf[IOException] || ex.isInstanceOf[RuntimeException],
        s"truncated entry of length $len should fail fast, got $ex")
    }
  }

  test("Avro: a drip-fed entry reads fully under partial reads") {
    // Partial reads (count < requested) must make progress rather than spin. One byte per read
    // still reads every record.
    val full = encodeFile(sampleDf((1, "Alice"), (2, "Bob"), (3, "Carol")))
    val dripFed = new ByteArrayInputStream(full) {
      override def read(b: Array[Byte], off: Int, len: Int): Int =
        super.read(b, off, math.min(1, len))
    }
    val stream = new DataFileStream[GenericRecord](dripFed, new GenericDatumReader[GenericRecord]())
    try {
      var count = 0
      while (stream.hasNext) { stream.next(); count += 1 }
      assert(count == 3, s"expected all 3 records read through 1-byte reads, got $count")
    } finally stream.close()
  }

  test("SPARK-62725: Avro: the DSv2 path refuses to infer a schema for an archive " +
      "(UNABLE_TO_INFER_SCHEMA)") {
    // Forcing avro off the V1 source list routes the archive read through the DSv2 AvroTable,
    // which cannot read archives and must fail with UNABLE_TO_INFER_SCHEMA, not parse raw bytes.
    withArchiveFile() { archive =>
      writeArchive(archive, Seq(entryName(0) -> encodeFile(sampleDf((1, "Alice"), (2, "Bob")))))
      withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "") {
        val e = intercept[AnalysisException] {
          spark.read.options(readOptions).format(format).load(archive.getCanonicalPath)
        }
        assert(e.getCondition == "UNABLE_TO_INFER_SCHEMA",
          s"expected UNABLE_TO_INFER_SCHEMA on the DSv2 path, got " +
            s"${e.getCondition}: ${e.getMessage}")
      }
    }
  }
}

class AvroTarArchiveReadSuite
  extends ArchiveReadSuiteBase
  with AvroArchiveReadBase
  with TarArchiveReadBase

class AvroZipArchiveReadSuite
  extends ArchiveReadSuiteBase
  with AvroArchiveReadBase
  with ZipArchiveReadBase

class AvroSevenZArchiveReadSuite
  extends ArchiveReadSuiteBase
  with AvroArchiveReadBase
  with SevenZArchiveReadBase
