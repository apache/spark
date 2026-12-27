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
import org.apache.parquet.example.data.Group
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.ParquetReader
import org.apache.parquet.hadoop.example.{ExampleParquetWriter, GroupReadSupport}
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.{LogicalTypeAnnotation, MessageType, Types}
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.{BINARY, FIXED_LEN_BYTE_ARRAY, INT32}
import org.apache.parquet.schema.Type.Repetition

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

private[parquet] object ParquetUuidSuite {
  def writeWithFooter(
      path: Path,
      physical: MessageType,
      stored: StructType)(fill: Group => Unit): Unit = {
    val writer = ExampleParquetWriter.builder(path).withType(physical)
      .withExtraMetaData(Map(ParquetReadSupport.SPARK_METADATA_KEY -> stored.json).asJava)
      .build()
    try {
      val row = new SimpleGroupFactory(physical).newGroup()
      fill(row)
      writer.write(row)
    } finally {
      writer.close()
    }
  }
}

class ParquetUuidSuite extends QueryTest with ParquetTest with SharedSparkSession {
  import ParquetUuidSuite.writeWithFooter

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
        val wrapped = new StructType().add("id", new ParquetUuidTestUDT)
        for (schema <- Seq(uuidSchema, wrapped)) {
          val e = intercept[AnalysisException] {
            spark.read.schema(schema).parquet(file.getPath).selectExpr("count(id)").collect()
          }
          assert(e.getCondition == "UNSUPPORTED_UUID_TYPE", e.getMessage)
        }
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

  for (byId <- Seq(false, true)) {
    val mode = if (byId) "field ID" else "case-insensitive name"
    test(s"SPARK-62609: match nested UUID footer fields by $mode") {
      val physical = Types.buildMessage().optionalGroup()
        .optional(FIXED_LEN_BYTE_ARRAY).length(16).as(LogicalTypeAnnotation.uuidType())
        .id(42).named("ID")
        .optional(INT32).named("n").named("s").named("root")
      val metadata = new MetadataBuilder().putLong(ParquetUtils.FIELD_ID_METADATA_KEY, 42).build()
      def schema(dt: DataType): StructType = new StructType().add("s", new StructType()
        .add(if (byId) "renamed" else "id", dt, nullable = true, metadata = metadata)
        .add("n", IntegerType))
      withTempPath { file =>
        val path = new Path(file.toURI)
        writeWithFooter(path, physical, schema(StringType)) { row =>
          val group = row.addGroup("s")
          group.add("ID", Binary.fromConstantByteArray(bytes(id)))
          group.add("n", 7)
        }
        val footers = readAllFootersWithoutSummaryFiles(path, spark.sessionState.newHadoopConf())
        for (matches <- Seq(false, true); enabled <- Seq(false, true)) {
          withSQLConf(
              SQLConf.UUID_TYPE_ENABLED.key -> enabled.toString,
              SQLConf.CASE_SENSITIVE.key -> (byId || !matches).toString,
              SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> (byId && matches).toString,
              SQLConf.PARQUET_VECTORIZED_READER_NESTED_COLUMN_ENABLED.key -> "true") {
            val expectedType = if (!matches) StringType else if (enabled) UuidType else BinaryType
            val expected = if (!matches) null else if (enabled) id else bytes(id)
            assert(ParquetFileFormat.readSchema(footers, spark).contains(schema(expectedType)))
            withAllParquetReaders {
              val df = spark.read.parquet(file.getPath)
              assert(df.schema == schema(expectedType))
              checkAnswer(df, Row(Row(expected, 7)))
            }
          }
        }
      }
    }
  }

  test("SPARK-62609: a missing field ID does not inherit a same-name UUID annotation") {
    val physical = Types.buildMessage()
      .optional(FIXED_LEN_BYTE_ARRAY).length(16).as(LogicalTypeAnnotation.uuidType())
      .id(42).named("id").named("root")
    val metadata = new MetadataBuilder().putLong(ParquetUtils.FIELD_ID_METADATA_KEY, 43).build()
    val stored = new StructType().add("id", BinaryType, nullable = true, metadata = metadata)
    withTempPath { file =>
      writeWithFooter(new Path(file.toURI), physical, stored) { row =>
        row.add("id", Binary.fromConstantByteArray(bytes(id)))
      }
      withSQLConf(
          SQLConf.UUID_TYPE_ENABLED.key -> "true",
          SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> "true") {
        withAllParquetReaders {
          val df = spark.read.parquet(file.getPath)
          assert(df.schema == stored)
          checkAnswer(df, Row(null))
        }
      }
    }
  }

  test("SPARK-62609: defer ambiguous footer matches until a field is requested") {
    val physical = Types.buildMessage()
      .optional(FIXED_LEN_BYTE_ARRAY).length(16).as(LogicalTypeAnnotation.uuidType()).named("id")
      .optional(INT32).id(10).named("x").optional(INT32).id(10).named("X").named("root")
    val metadata = new MetadataBuilder().putLong(ParquetUtils.FIELD_ID_METADATA_KEY, 10).build()
    val stored = binarySchema.add("x", IntegerType, nullable = true, metadata = metadata)
    withTempPath { file =>
      writeWithFooter(new Path(file.toURI), physical, stored) { row =>
        row.add("id", Binary.fromConstantByteArray(bytes(id)))
        row.add("x", 1)
        row.add("X", 2)
      }
      for (byId <- Seq(false, true)) {
        withSQLConf(
            SQLConf.UUID_TYPE_ENABLED.key -> "true",
            SQLConf.CASE_SENSITIVE.key -> byId.toString,
            SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> byId.toString) {
          withAllParquetReaders {
            val df = spark.read.parquet(file.getPath)
            assert(df.select("id").schema == uuidSchema)
            checkAnswer(df.select("id"), Row(id))
            val e = intercept[SparkException] { df.select("x").collect() }
            val expected = if (byId) "_LEGACY_ERROR_TEMP_2094" else "_LEGACY_ERROR_TEMP_2093"
            assert(Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null)
              .collect { case t: SparkThrowable => t.getCondition }.contains(expected), e)
          }
        }
      }
    }
  }

  test("SPARK-62609: missing footer IDs do not expose UUIDs with the preview disabled") {
    def fieldId(n: Long): Metadata =
      new MetadataBuilder().putLong(ParquetUtils.FIELD_ID_METADATA_KEY, n).build()
    val nested = new StructType().add("a", ArrayType(MapType(IntegerType, UuidType)))
      .add("u", new ParquetUuidTestUDT)
    val stored = new StructType()
      .add("id", UuidType, nullable = true, metadata = fieldId(42))
      .add("s", nested, nullable = true, metadata = fieldId(43))
      .add("n", IntegerType)
    val row = Row(id, Row(Seq(Map(1 -> id)), id), 7)
    withTempPath { dir =>
      withSQLConf(
          SQLConf.UUID_TYPE_ENABLED.key -> "true",
          SQLConf.PARQUET_FIELD_ID_WRITE_ENABLED.key -> "false") {
        spark.createDataFrame(Seq(row).asJava, stored).coalesce(1).write.parquet(dir.getPath)
      }
      val footers = readAllFootersWithoutSummaryFiles(
        new Path(dir.toURI), spark.sessionState.newHadoopConf())
      val physical = footers.head.getParquetMetadata.getFileMetaData.getSchema
      assert(!ParquetReadSupport.containsFieldIds(physical))
      assert(physical.getType(0).getLogicalTypeAnnotation == LogicalTypeAnnotation.uuidType())
      withSQLConf(
          SQLConf.UUID_TYPE_ENABLED.key -> "false",
          SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> "true",
          SQLConf.IGNORE_MISSING_PARQUET_FIELD_ID.key -> "true",
          SQLConf.PARQUET_VECTORIZED_READER_NESTED_COLUMN_ENABLED.key -> "true") {
        val expected = stored.transformRecursively {
          case UuidType | _: ParquetUuidTestUDT => BinaryType
        }
        withAllParquetReaders {
          val df = spark.read.parquet(dir.getPath)
          assert(df.schema == expected)
          checkAnswer(df, Row(null, null, 7))
        }
      }
    }
  }

  test("SPARK-62609: stale nested fields in the footer do not block a UUID sibling") {
    val physical = Types.buildMessage()
      .optional(FIXED_LEN_BYTE_ARRAY).length(16).as(LogicalTypeAnnotation.uuidType()).named("id")
      .optionalGroup().optional(INT32).named("x").named("m")
      .optional(INT32).named("a").optional(INT32).named("s").named("root")
    def schema(idType: DataType, leaf: DataType): StructType = new StructType()
      .add("id", idType)
      .add("m", MapType(IntegerType, leaf))
      .add("a", ArrayType(leaf))
      .add("s", new StructType().add("u", leaf))
    withTempPath { file =>
      writeWithFooter(new Path(file.toURI), physical, schema(BinaryType, UuidType)) { row =>
        row.add("id", Binary.fromConstantByteArray(bytes(id)))
        row.addGroup("m").add("x", 1)
      }
      for (enabled <- Seq(false, true)) {
        withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> enabled.toString) {
          withAllParquetReaders {
            val df = spark.read.parquet(file.getPath)
            val expected = if (enabled) UuidType else BinaryType
            assert(df.schema == schema(expected, expected))
            checkAnswer(df.select("id"), Row(if (enabled) id else bytes(id)))
          }
        }
      }
    }
  }

  for ((layout, collection) <- Seq(
      "list with a non-repeated element" ->
        Types.optionalGroup().as(LogicalTypeAnnotation.listType())
          .optional(INT32).named("element").named("c"),
      "map without a value" ->
        Types.optionalGroup().as(LogicalTypeAnnotation.mapType()).repeatedGroup()
          .required(INT32).named("key").named("key_value").named("c"),
      "map with a primitive entry" ->
        Types.optionalGroup().as(LogicalTypeAnnotation.mapType())
          .repeated(INT32).named("key_value").named("c"))) {
    val isList = collection.getLogicalTypeAnnotation == LogicalTypeAnnotation.listType()
    val kind = if (isList) "list" else "map"
    gridTest(s"SPARK-62609: a malformed $layout must not block a UUID sibling")(
        Seq(IntegerType, new StructType().add("a", IntegerType))) { childType =>
      val message = s"Invalid $kind type"
      def checkInvalidColumn(read: => Unit): Unit = {
        val e = intercept[SparkException](read)
        val causes = Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).toList
        assert(causes.exists(t => Option(t.getMessage).exists(_.contains(message))),
          causes.mkString(" caused by "))
      }

      val physical = Types.buildMessage().addField(collection)
        .optional(FIXED_LEN_BYTE_ARRAY).length(16).as(LogicalTypeAnnotation.uuidType()).named("id")
        .named("root")
      val stored = binarySchema.add("c",
        if (isList) ArrayType(childType) else MapType(IntegerType, childType))
      withTempPath { file =>
        val path = new Path(file.toURI)
        writeWithFooter(path, physical, stored) { row =>
          row.add("id", Binary.fromConstantByteArray(bytes(id)))
        }
        val footer = readAllFootersWithoutSummaryFiles(path, spark.sessionState.newHadoopConf())
        for (enabled <- Seq(false, true)) {
          withSQLConf(
              SQLConf.UUID_TYPE_ENABLED.key -> enabled.toString,
              SQLConf.IGNORE_CORRUPT_FILES.key -> "false",
              SQLConf.PARQUET_VECTORIZED_READER_NESTED_COLUMN_ENABLED.key -> "true") {
            val expected = (if (enabled) uuidSchema else binarySchema)
              .add("c", stored("c").dataType)
            assert(ParquetFileFormat.readSchema(footer, spark).contains(expected))
            withAllParquetReaders {
              val df = spark.read.parquet(file.getPath)
              assert(df.schema == expected)
              checkAnswer(df.select("id"), Row(if (enabled) id else bytes(id)))
              checkInvalidColumn(df.select("c").collect())
              if (childType.isInstanceOf[StructType]) {
                // Clipping failures for a corrupt map are skippable, unlike invalid lists.
                val tolerant = spark.read.option("ignoreCorruptFiles", "true")
                  .schema(stored).parquet(file.getPath).select("c")
                if (isList) {
                  checkInvalidColumn(tolerant.collect())
                } else {
                  assert(tolerant.collect().isEmpty)
                }
              }
            }
            // Without a stored schema, conversion must still validate the physical layout.
            val e = intercept[AnalysisException] {
              new ParquetToSparkSchemaConverter(spark.sessionState.conf).convert(physical)
            }
            assert(e.getMessage.contains(message))
          }
        }
      }
    }
  }

  test("SPARK-62609: clipping a nested map still ignores extra entry fields") {
    val valueType = new StructType().add("a", IntegerType)
    val schema = new StructType().add("c", MapType(IntegerType, valueType))
    for (repetition <- Seq(Repetition.REPEATED, Repetition.REQUIRED)) {
      val physical = Types.buildMessage().optionalGroup().as(LogicalTypeAnnotation.mapType())
        .group(repetition).required(INT32).named("key")
        .optionalGroup().optional(INT32).named("a").named("value")
        .optional(INT32).named("extra").named("key_value").named("c").named("root")
      withTempPath { file =>
        val writer = ExampleParquetWriter.builder(new Path(file.toURI)).withType(physical).build()
        try {
          val row = new SimpleGroupFactory(physical).newGroup()
          val entry = row.addGroup("c").addGroup("key_value")
          entry.add("key", 1)
          entry.addGroup("value").add("a", 2)
          entry.add("extra", 3)
          writer.write(row)
        } finally {
          writer.close()
        }
        def checkMap(): Unit = {
          checkAnswer(spark.read.schema(schema).parquet(file.getPath), Row(Map(1 -> Row(2))))
        }
        withSQLConf(SQLConf.PARQUET_VECTORIZED_READER_NESTED_COLUMN_ENABLED.key -> "true") {
          if (repetition == Repetition.REPEATED) {
            withAllParquetReaders { checkMap() }
          } else {
            // Only the row reader supports a non-repeated entry group.
            withSQLConf(SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false") { checkMap() }
          }
        }
      }
    }
  }

  test("SPARK-62609: a missing UUID-backed UDT alone triggers footer reconciliation") {
    val physical = Types.buildMessage().optional(INT32).named("n").named("root")
    val stored = new StructType().add("u", new ParquetUuidTestUDT).add("n", IntegerType)
    val expected = new StructType().add("u", BinaryType).add("n", IntegerType)
    withTempPath { file =>
      val path = new Path(file.toURI)
      writeWithFooter(path, physical, stored)(_.add("n", 7))
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
        val footers = readAllFootersWithoutSummaryFiles(path, spark.sessionState.newHadoopConf())
        assert(ParquetFileFormat.readSchema(footers, spark).contains(expected))
        withAllParquetReaders {
          val df = spark.read.parquet(file.getPath)
          assert(df.schema == expected)
          checkAnswer(df, Row(null, 7))
        }
      }
    }
  }

  test("SPARK-62609: preserve a UUID-backed UDT in the footer only with the preview enabled") {
    withTempPath { file =>
      val schema = new StructType().add("id", new ParquetUuidTestUDT)
      val values = writeFile(new Path(file.toURI), annotated = true, dictionary = false,
        metadata = Map(ParquetReadSupport.SPARK_METADATA_KEY -> schema.json))
      withAllParquetReaders {
        withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
          val df = spark.read.parquet(file.getPath)
          assert(df.schema == schema)
          checkAnswer(df, values.map(Row(_)))
        }
        withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
          val df = spark.read.parquet(file.getPath)
          assert(df.schema == binarySchema)
          checkAnswer(df, values.map(v => Row(if (v == null) null else bytes(v))))
        }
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
