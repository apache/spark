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

package org.apache.spark.sql.execution.datasources.parquet

import java.util.UUID

import scala.jdk.CollectionConverters._

import org.apache.hadoop.fs.Path
import org.apache.parquet.column.statistics.BinaryStatistics
import org.apache.parquet.hadoop.{ParquetInputFormat, ParquetOutputFormat}
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.MessageTypeParser
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY

import org.apache.spark.sql.{sources, QueryTest, Row}
import org.apache.spark.sql.catalyst.util.{RebaseDateTime, UuidUtils}
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.execution.datasources.parquet.types.ops.ParquetTypeOps
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.internal.{LegacyBehaviorPolicy, SQLConf}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{BinaryType, IntegerType, Metadata, MetadataBuilder, StringType, StructType, UuidType}

class ParquetUuidFilterSuite extends QueryTest with ParquetTest with SharedSparkSession {
  private val zero = new UUID(0L, 0L)
  private val low = new UUID(0L, Long.MaxValue)
  private val lowNext = new UUID(0L, Long.MinValue)
  private val high = new UUID(Long.MaxValue, -1L)
  private val highNext = new UUID(Long.MinValue, 0L)
  private val max = new UUID(-1L, -1L)

  test("UUID filters require the annotated encoding, UUID read type and UUID values") {
    val schema = MessageTypeParser.parseMessageType(
      """message root {
        |  optional fixed_len_byte_array(16) id (UUID);
        |  optional fixed_len_byte_array(16) raw;
        |  optional binary bytes;
        |}""".stripMargin)
    val uuid = new StructType().add("id", UuidType).add("raw", UuidType).add("bytes", UuidType)
    def filters(read: Option[StructType]): ParquetFilters = {
      new ParquetFilters(schema, pushDownDate = true, pushDownTimestamp = true,
        pushDownDecimal = true, pushDownStringPredicate = true, pushDownInFilterThreshold = 2,
        caseSensitive = true,
        datetimeRebaseSpec = RebaseDateTime.RebaseSpec(LegacyBehaviorPolicy.CORRECTED),
        readSchema = read)
    }
    val annotation = schema.getType(0).getLogicalTypeAnnotation
    assert(ParquetTypeOps.filterOpsFor(annotation, FIXED_LEN_BYTE_ARRAY, 15).isEmpty)
    val parquet = filters(Some(uuid))
    val eq = sources.EqualTo("id", highNext)
    assert(parquet.createFilter(eq).isDefined)
    assert(parquet.createFilter(sources.EqualTo("raw", highNext)).isEmpty)
    assert(parquet.createFilter(sources.EqualTo("bytes", highNext)).isEmpty)
    assert(parquet.createFilter(sources.EqualTo("id", highNext.toString)).isEmpty)
    assert(parquet.createFilter(sources.EqualTo("id", UuidUtils.toBytes(highNext))).isEmpty)
    assert(parquet.createFilter(sources.In("id", Array(low, high, highNext.toString))).isEmpty)
    assert(filters(None).createFilter(eq).isEmpty)
    assert(filters(Some(new StructType().add("id", BinaryType))).createFilter(eq).isEmpty)

    // Nulls have the same meaning for UUID and BINARY. Pruning all groups for an incompatible
    // read schema, however, would hide the reader's type mismatch error.
    for (predicate <- Seq(sources.IsNull("id"), sources.IsNotNull("id"))) {
      assert(filters(None).createFilter(predicate).isEmpty)
      for (dt <- Seq(UuidType, BinaryType, IntegerType, StringType)) {
        val read = new StructType().add("id", dt)
        assert(filters(Some(read)).createFilter(predicate).isDefined ==
          (dt == UuidType || dt == BinaryType), s"$predicate as $dt")
      }
    }
  }

  test("UUID record filtering preserves unsigned order and SQL null semantics") {
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false",
        SQLConf.PARQUET_RECORD_FILTER_ENABLED.key -> "true",
        SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "true",
        SQLConf.PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD.key -> "1") {
      withTempPath { path =>
        val rows = Seq(null, low, lowNext, high, highNext, max).map(Row(_))
        spark.createDataFrame(rows.asJava, new StructType().add("id", UuidType))
          .coalesce(1).write.parquet(path.getPath)
        val df = spark.read.parquet(path.getPath)
        checkAnswer(df.where(s"id BETWEEN UUID '$lowNext' AND UUID '$high'"),
          Seq(Row(lowNext), Row(high)))
        checkAnswer(df.where(s"id IN (UUID '$low', UUID '$highNext', NULL)"),
          Seq(Row(low), Row(highNext)))
        checkAnswer(df.where(s"NOT (id <=> UUID '$max')"), rows.dropRight(1))
      }
    }
  }

  test("a UUID read by field ID must not filter the same-named physical column") {
    def fieldId(id: Long): Metadata =
      new MetadataBuilder().putLong(ParquetUtils.FIELD_ID_METADATA_KEY, id).build()
    val write = new StructType()
      .add("id", UuidType, true, fieldId(1))
      .add("other", UuidType, true, fieldId(2))
    val read = new StructType().add("id", UuidType, true, fieldId(2))
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "true",
        SQLConf.PARQUET_FIELD_ID_WRITE_ENABLED.key -> "true",
        SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> "true") {
      withTempPath { path =>
        spark.createDataFrame(Seq(Row(zero, max), Row(zero, null)).asJava, write)
          .coalesce(1).write.parquet(path.getPath)
        withAllParquetReaders {
          val df = spark.read.schema(read).parquet(path.getPath)
          checkAnswer(df.where(s"id = UUID '$max'"), Row(max))
          checkAnswer(df.where("id IS NULL"), Row(null))
        }
      }
    }
  }

  private val readers = for {
    v1 <- Seq(true, false)
    vectorized <- Seq(true, false)
  } yield (v1, vectorized)

  gridTest("UUID predicates prune Parquet row groups in unsigned byte order")(readers) {
      case (v1, vectorized) =>
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.USE_V1_SOURCE_LIST.key -> (if (v1) "parquet" else ""),
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
        SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> vectorized.toString,
        SQLConf.PARQUET_RECORD_FILTER_ENABLED.key -> "false",
        SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "false",
        SQLConf.PARQUET_VECTORIZED_READER_NESTED_COLUMN_ENABLED.key -> "true",
        SQLConf.NESTED_PREDICATE_PUSHDOWN_FILE_SOURCE_LIST.key -> "parquet",
        SQLConf.PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD.key -> "2",
        SQLConf.OPTIMIZER_INSET_CONVERSION_THRESHOLD.key -> "2",
        ParquetInputFormat.COLUMN_INDEX_FILTERING_ENABLED -> "false") {
      withTempPath { path =>
        // One file, two rows per group. Cross the sign bit of each half within a group.
        val ids = Seq(null, null, zero, zero, low, lowNext, high, highNext, max, max)
        val rows = ids.zipWithIndex.map { case (id, i) =>
          val literal = if (id == null) "NULL" else s"UUID '$id'"
          s"($i, $literal)"
        }
        sql(s"SELECT k, id, struct(id) AS s FROM VALUES ${rows.mkString(",")} AS t(k, id)")
          .coalesce(1).sortWithinPartitions("k").write
          .option(ParquetOutputFormat.BLOCK_ROW_COUNT_LIMIT, "2")
          .option(ParquetOutputFormat.ENABLE_DICTIONARY, "false")
          .parquet(path.getPath)
        val files = readAllFootersWithoutSummaryFiles(
          new Path(path.toURI), spark.sessionState.newHadoopConf())
        assert(files.size == 1)
        val groups = files.head.getParquetMetadata.getBlocks.asScala
        assert(groups.map(_.getRowCount).toSeq == Seq.fill(5)(2L))
        def binary(id: UUID): Binary = Binary.fromConstantByteArray(UuidUtils.toBytes(id))
        groups.zip(ids.grouped(2).toSeq).foreach { case (group, pair) =>
          val stats = group.getColumns.get(1).getStatistics.asInstanceOf[BinaryStatistics]
          assert(stats.getNumNulls == pair.count(_ == null))
          if (pair.head != null) {
            assert(stats.genericGetMin() == binary(pair.head))
            assert(stats.genericGetMax() == binary(pair.last))
          }
        }

        // Expected scan output, not the number of matching rows after Spark's residual filter.
        val cases = Seq(
          s"id = UUID '$highNext'" -> 2L,
          s"id <=> UUID '$max'" -> 2L,
          s"id <> UUID '$zero'" -> 6L,
          s"id < UUID '$highNext'" -> 6L,
          s"id <= UUID '$low'" -> 4L,
          s"id > UUID '$high'" -> 4L,
          s"id >= UUID '$lowNext'" -> 6L,
          s"id BETWEEN UUID '$lowNext' AND UUID '$high'" -> 4L,
          s"id IN (UUID '$low', UUID '$highNext')" -> 4L,
          s"id IN (UUID '$zero', UUID '$low', UUID '$lowNext')" -> 4L,
          "id IS NULL" -> 2L,
          "id IS NOT NULL" -> 8L,
          s"s.id = UUID '$lowNext'" -> 2L,
          s"s.id >= UUID '$highNext'" -> 4L,
          "s.id IS NULL" -> 2L)

        val data = spark.read.parquet(path.getPath)
        def scan(predicate: String, push: Boolean): (Seq[Int], Long) = {
          withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> push.toString) {
            val query = data.where(predicate).select("k")
            val result = query.collect().map(_.getInt(0)).sorted.toSeq
            val scan = query.queryExecution.executedPlan.collectFirst {
              case s: FileSourceScanExec if v1 => s
              case s: BatchScanExec if !v1 => s
            }
            assert(scan.exists(_.supportsColumnar == vectorized))
            (result, scan.get.metrics("numOutputRows").value)
          }
        }
        cases.foreach { case (predicate, expectedScanned) =>
          val (expected, allRows) = scan(predicate, push = false)
          val (result, scanned) = scan(predicate, push = true)
          assert(allRows == ids.size, predicate)
          assert(expected.nonEmpty, predicate)
          assert(result == expected, predicate)
          assert(scanned == expectedScanned, predicate)
        }
      }
    }
  }
}
