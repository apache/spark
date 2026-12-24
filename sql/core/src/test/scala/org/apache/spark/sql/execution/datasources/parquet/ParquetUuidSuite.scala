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

import java.nio.ByteBuffer
import java.util.UUID

import scala.jdk.CollectionConverters._

import org.apache.hadoop.fs.Path
import org.apache.parquet.column.ParquetProperties.WriterVersion
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.ParquetReader
import org.apache.parquet.hadoop.example.{ExampleParquetWriter, GroupReadSupport}
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.{LogicalTypeAnnotation, MessageType, Types}
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.{BINARY, FIXED_LEN_BYTE_ARRAY}

import org.apache.spark.{SparkException, SparkThrowable}
import org.apache.spark.sql.{AnalysisException, QueryTest, Row}
import org.apache.spark.sql.catalyst.util.UuidUtils
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.execution.datasources.VariantMetadata
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._

class ParquetUuidTestUDT extends UserDefinedType[UUID] {
  override def sqlType: DataType = UuidType
  override def serialize(obj: UUID): Any = UuidUtils.toBytes(obj)
  override def deserialize(datum: Any): UUID = UuidUtils.fromBytes(datum.asInstanceOf[Array[Byte]])
  override def userClass: Class[UUID] = classOf[UUID]
}

class ParquetUuidSuite extends QueryTest with ParquetTest with SharedSparkSession {
  private val id = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff")
  private val ids = Seq(id, new UUID(0L, 0L), new UUID(-1L, -1L), new UUID(Long.MinValue, 1L))
  private val uuidSchema = new StructType().add("id", UuidType)
  private val binarySchema = new StructType().add("id", BinaryType)

  private def bytes(u: UUID): Array[Byte] =
    ByteBuffer.allocate(16).putLong(u.getMostSignificantBits).putLong(u.getLeastSignificantBits)
      .array()

  // Write with parquet-mr directly so neither Spark's writer nor its schema metadata is involved.
  private def writeFile(
      path: Path,
      annotated: Boolean,
      dictionary: Boolean,
      metadata: Map[String, String] = Map.empty,
      extraValues: Seq[UUID] = Nil): Seq[UUID] = {
    val field = Types.optional(FIXED_LEN_BYTE_ARRAY).length(16)
    if (annotated) field.as(LogicalTypeAnnotation.uuidType())
    val schema = Types.buildMessage().addField(field.named("id")).named("root")
    val writer = ExampleParquetWriter.builder(path)
      .withType(schema)
      .withExtraMetaData(metadata.asJava)
      .withWriterVersion(if (dictionary) WriterVersion.PARQUET_2_0 else WriterVersion.PARQUET_1_0)
      .withDictionaryEncoding(dictionary)
      .withDictionaryPageSize(512)
      .withPageRowCountLimit(100)
      .build()
    val factory = new SimpleGroupFactory(schema)
    val values = Seq.fill(32)(ids :+ null).flatten ++ extraValues
    try {
      values.foreach { value =>
        val group = factory.newGroup()
        if (value != null) group.add("id", Binary.fromConstantByteArray(bytes(value)))
        writer.write(group)
      }
    } finally {
      writer.close()
    }
    values
  }

  test("SPARK-62609: vectorized UUID reads handle dictionary fallback within a batch") {
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "true",
        SQLConf.PARQUET_VECTORIZED_READER_BATCH_SIZE.key -> "1024") {
      withTempPath { file =>
        val path = new Path(file.toURI)
        // After a low-cardinality page, force the writer to abandon the dictionary.
        val values = writeFile(path, annotated = true, dictionary = true,
          extraValues = (1L to 256L).map(i => new UUID(i, -i)))
        val conf = spark.sessionState.newHadoopConf()
        val footer = readAllFootersWithoutSummaryFiles(path, conf).head
        val stats = footer.getParquetMetadata.getBlocks.get(0).getColumns.get(0).getEncodingStats
        assert(stats.hasDictionaryEncodedPages && stats.hasNonDictionaryEncodedPages)
        withAllParquetReaders {
          checkAnswer(spark.read.parquet(file.getPath), values.map(Row(_)))
          checkAnswer(spark.read.schema(binarySchema).parquet(file.getPath),
            values.map(v => Row(if (v == null) null else bytes(v))))
        }
      }
    }
  }

  test("SPARK-62609: read plain and dictionary UUID files with and without the preview") {
    for (dictionary <- Seq(false, true)) {
      withTempPath { file =>
        val path = new Path(file.toURI)
        val values = writeFile(path, annotated = true, dictionary = dictionary)
        val conf = spark.sessionState.newHadoopConf()
        val footer = readAllFootersWithoutSummaryFiles(path, conf).head
        val column = footer.getParquetMetadata.getBlocks.get(0).getColumns.get(0)
        assert(column.getEncodingStats.hasDictionaryEncodedPages == dictionary)
        val raw = values.map(v => Row(if (v == null) null else bytes(v)))
        withAllParquetReaders {
          withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
            val df = spark.read.parquet(file.getPath)
            assert(df.schema == uuidSchema)
            checkAnswer(df, values.map(Row(_)))
            checkAnswer(spark.read.schema(binarySchema).parquet(file.getPath), raw)
          }
          withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
            val df = spark.read.parquet(file.getPath)
            assert(df.schema == binarySchema)
            checkAnswer(df, raw)
          }
        }
      }
    }
  }

  test("SPARK-62609: vectorized UUID scans use V1 and V2 and preserve all bits in filters") {
    withTempPath { file =>
      val values = writeFile(new Path(file.toURI), annotated = true, dictionary = true)
      for (v1 <- Seq("parquet", ""); offHeap <- Seq("false", "true")) {
        withSQLConf(
            SQLConf.UUID_TYPE_ENABLED.key -> "true",
            SQLConf.USE_V1_SOURCE_LIST.key -> v1,
            SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "true",
            SQLConf.COLUMN_VECTOR_OFFHEAP_ENABLED.key -> offHeap,
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true") {
          val df = spark.read.schema(uuidSchema).parquet(file.getPath)
          val columnar = df.queryExecution.executedPlan.collectFirst {
            case s: FileSourceScanExec if v1.nonEmpty => s.supportsColumnar
            case s: BatchScanExec if v1.isEmpty => s.supportsColumnar
          }
          assert(columnar.contains(true), df.queryExecution.executedPlan)
          checkAnswer(df.filter(df("id") === id), values.filter(_ == id).map(Row(_)))
          checkAnswer(df.filter(df("id") > id),
            values.filter(v => v == ids(2) || v == ids(3)).map(Row(_)))
        }
      }
    }
  }

  test("SPARK-62609: write standard UUID bytes and respect the preview on Spark metadata") {
    withTempPath { dir =>
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
        spark.createDataFrame(Seq(Row(id)).asJava, uuidSchema)
          .coalesce(1).write.parquet(dir.getPath)
        val conf = spark.sessionState.newHadoopConf()
        val footer = readAllFootersWithoutSummaryFiles(new Path(dir.toURI), conf).head
        val schema = footer.getParquetMetadata.getFileMetaData.getSchema
        val field = schema.getType(0).asPrimitiveType()
        assert(field.getPrimitiveTypeName == FIXED_LEN_BYTE_ARRAY)
        assert(field.getTypeLength == 16)
        assert(field.getLogicalTypeAnnotation == LogicalTypeAnnotation.uuidType())
        val reader = ParquetReader.builder(new GroupReadSupport, footer.getFile).withConf(conf)
          .build()
        try {
          assert(reader.read().getBinary("id", 0).getBytes.sameElements(bytes(id)))
        } finally {
          reader.close()
        }
        withAllParquetReaders {
          checkAnswer(spark.read.parquet(dir.getPath), Row(id))
        }
      }
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
        val df = spark.read.parquet(dir.getPath)
        assert(df.schema == binarySchema)
        checkAnswer(df, Row(bytes(id)))
      }
    }
  }

  test("SPARK-62609: UUIDs nested in structs, arrays and maps") {
    val schema = new StructType().add("s", uuidSchema).add("a", ArrayType(UuidType))
      .add("m", MapType(UuidType, UuidType))
    val rows = Seq(Row(Row(id), ids :+ null, Map(id -> ids.last)), Row(null, null, null))
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.PARQUET_VECTORIZED_READER_NESTED_COLUMN_ENABLED.key -> "true") {
      withTempPath { dir =>
        spark.createDataFrame(rows.asJava, schema).write.parquet(dir.getPath)
        withAllParquetReaders {
          val df = spark.read.parquet(dir.getPath)
          assert(df.schema == schema)
          checkAnswer(df, rows)
          checkAnswer(df.selectExpr("s.id"), Seq(Row(id), Row(null)))
        }
        withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
          val df = spark.read.parquet(dir.getPath)
          assert(df.schema == schema.transformRecursively { case UuidType => BinaryType })
          checkAnswer(df.selectExpr("s.id"), Seq(Row(bytes(id)), Row(null)))
        }
      }
    }
  }

  test("SPARK-62609: a UUID read requires the annotation, not just 16 bytes") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      withTempPath { file =>
        writeFile(new Path(file.toURI), annotated = false, dictionary = false)
        assert(spark.read.parquet(file.getPath).schema == binarySchema)
        withAllParquetReaders {
          val e = intercept[SparkException] {
            spark.read.schema(uuidSchema).parquet(file.getPath).collect()
          }
          val errors = Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null)
            .collect { case t: SparkThrowable => t.getCondition }.toList
          assert(errors.contains("PARQUET_CONVERSION_FAILURE.UNSUPPORTED") ||
            errors.contains("FAILED_READ_FILE.PARQUET_COLUMN_DATA_TYPE_MISMATCH"), errors)
        }
      }
    }
  }

  test("SPARK-62609: reject UUID annotations on the wrong physical type or length") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val converter = new ParquetToSparkSchemaConverter(SQLConf.get)
      for (physical <- Seq(Types.optional(FIXED_LEN_BYTE_ARRAY).length(15).named("id"),
          Types.optional(BINARY).named("id"))) {
        val field = physical.withLogicalTypeAnnotation(LogicalTypeAnnotation.uuidType())
        val error = intercept[AnalysisException] {
          converter.convert(new MessageType("root", field))
        }
        assert(error.getCondition == "PARQUET_TYPE_ILLEGAL")
      }
    }
  }

  test("SPARK-62609: merging annotated UUID and plain fixed binary requires a binary schema") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      withTempDir { dir =>
        val path = new Path(dir.toURI)
        val uuids = writeFile(new Path(path, "a.parquet"), annotated = true, dictionary = true)
        val raw = writeFile(new Path(path, "b.parquet"), annotated = false, dictionary = false)
        val e = intercept[SparkException] {
          spark.read.option("mergeSchema", "true").parquet(dir.getPath)
        }
        assert(e.getCondition == "CANNOT_MERGE_SCHEMAS", e.getMessage)
        withAllParquetReaders {
          checkAnswer(spark.read.schema(binarySchema).parquet(dir.getPath),
            (uuids ++ raw).map(v => Row(if (v == null) null else bytes(v))))
        }
      }
    }
  }

  test("SPARK-62609: a catalog UUID does not turn into BINARY when the preview is disabled") {
    withTable("uuid_parquet") {
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
        sql("CREATE TABLE uuid_parquet (id UUID) USING parquet")
        spark.createDataFrame(Seq(Row(id)).asJava, uuidSchema).write.insertInto("uuid_parquet")
        checkAnswer(spark.table("uuid_parquet"), Row(id))
      }
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
        // COUNT does not need an external UUID encoder, so this tests the relation itself.
        val e = intercept[AnalysisException] { sql("SELECT count(id) FROM uuid_parquet").collect() }
        assert(e.getCondition == "UNSUPPORTED_UUID_TYPE", e.getMessage)
      }
    }
  }

  test("SPARK-62609: an explicit V2 UUID schema cannot bypass the disabled preview") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false", SQLConf.USE_V1_SOURCE_LIST.key -> "") {
      withTempPath { file =>
        writeFile(new Path(file.toURI), annotated = true, dictionary = true)
        val e = intercept[AnalysisException] {
          spark.read.schema(uuidSchema).parquet(file.getPath).selectExpr("count(id)").collect()
        }
        assert(e.getCondition == "UNSUPPORTED_UUID_TYPE", e.getMessage)
      }
    }
  }

  test("SPARK-62609: reject shredded Variant UUIDs instead of returning Variant BINARY") {
    withTempPath { file =>
      val schema = Types.buildMessage().optionalGroup().as(LogicalTypeAnnotation.variantType(1))
        .required(BINARY).named("metadata")
        .optional(BINARY).named("value")
        .optional(FIXED_LEN_BYTE_ARRAY).length(16).as(LogicalTypeAnnotation.uuidType())
        .named("typed_value").named("v").named("root")
      val writer = ExampleParquetWriter.builder(new Path(file.toURI)).withType(schema).build()
      try {
        val row = new SimpleGroupFactory(schema).newGroup()
        val v = row.addGroup("v")
        v.add("metadata", Binary.fromConstantByteArray(Array[Byte](1, 0, 0)))
        v.add("typed_value", Binary.fromConstantByteArray(bytes(id)))
        writer.write(row)
      } finally {
        writer.close()
      }
      for (enabled <- Seq(false, true); pushdown <- Seq(false, true)) {
        withSQLConf(
            SQLConf.UUID_TYPE_ENABLED.key -> enabled.toString,
            SQLConf.PUSH_VARIANT_INTO_SCAN.key -> pushdown.toString,
            SQLConf.VARIANT_ALLOW_READING_SHREDDED.key -> "true",
            SQLConf.USE_V1_SOURCE_LIST.key -> "parquet",
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
            SQLConf.PARQUET_VECTORIZED_READER_NESTED_COLUMN_ENABLED.key -> "true") {
          withAllParquetReaders {
            val df = spark.read.schema("v VARIANT").parquet(file.getPath)
            val plan = df.queryExecution.executedPlan
            val scan = plan.collectFirst { case s: FileSourceScanExec => s }.getOrElse {
              fail(s"Expected a Parquet scan: $plan")
            }
            assert(scan.supportsColumnar == SQLConf.get.parquetVectorizedReaderEnabled, plan)
            val requested = scan.requiredSchema("v").dataType
            if (pushdown) {
              assert(VariantMetadata.isVariantStruct(requested), plan)
            } else {
              assert(requested == VariantType, plan)
            }
            val e = intercept[SparkException] { df.collect() }
            val errors = Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null)
              .collect { case t: SparkThrowable => t.getCondition }.toList
            assert(errors.contains("PARQUET_TYPE_ILLEGAL"), errors)
          }
        }
      }
    }
  }

  test("SPARK-62609: preserve a UUID-backed UDT in the footer only with the preview enabled") {
    withTempPath { file =>
      val schema = new StructType().add("id", new ParquetUuidTestUDT)
      writeFile(new Path(file.toURI), annotated = true, dictionary = false,
        metadata = Map(ParquetReadSupport.SPARK_METADATA_KEY -> schema.json))
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
        assert(spark.read.parquet(file.getPath).schema == schema)
      }
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
        assert(spark.read.parquet(file.getPath).schema == binarySchema)
      }
    }
  }

  test("SPARK-62609: physical UUID annotation takes precedence over stale Spark metadata") {
    for (stored <- Seq(BinaryType, StringType)) {
      withTempPath { file =>
        val schema = new StructType().add("id", stored)
        writeFile(new Path(file.toURI), annotated = true, dictionary = false,
          metadata = Map(ParquetReadSupport.SPARK_METADATA_KEY -> schema.json))
        withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
          assert(spark.read.parquet(file.getPath).schema == uuidSchema)
        }
        withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
          assert(spark.read.parquet(file.getPath).schema == binarySchema)
        }
      }
    }
  }

  test("SPARK-62609: a nested UUID does not change inference of a sibling timestamp") {
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "INT96",
        SQLConf.PARQUET_INT96_AS_TIMESTAMP.key -> "false") {
      withTempPath { dir =>
        val nested = new StructType().add("id", UuidType).add("ts", TimestampType)
        val schema = new StructType().add("s", nested)
        val row = Row(Row(id, new java.sql.Timestamp(1000L)))
        spark.createDataFrame(Seq(row).asJava, schema).write.parquet(dir.getPath)
        val df = spark.read.parquet(dir.getPath)
        assert(df.schema == schema)
        checkAnswer(df, row)
      }
    }
  }

  test("SPARK-62609: CREATE TABLE LIKE checks the UUID preview and target format") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      withTable("uuid_src", "uuid_dest") {
        sql("CREATE TABLE uuid_src (id UUID) USING parquet")
        withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
          val error = intercept[AnalysisException] {
            sql("CREATE TABLE uuid_dest LIKE uuid_src")
          }
          assert(error.getCondition == "UNSUPPORTED_UUID_TYPE", error.getMessage)
          assert(!spark.catalog.tableExists("uuid_dest"))
        }
        val e = intercept[AnalysisException] {
          sql("CREATE TABLE uuid_dest LIKE uuid_src USING json")
        }
        assert(e.getCondition == "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE", e.getMessage)
        assert(!spark.catalog.tableExists("uuid_dest"))
        sql("CREATE TABLE uuid_dest LIKE uuid_src USING parquet")
        assert(spark.table("uuid_dest").schema == uuidSchema)
      }
    }
  }
}
