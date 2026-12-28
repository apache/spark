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

import java.io.File
import java.util.UUID

import org.apache.hadoop.fs.{FileStatus, Path}
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.{LogicalTypeAnnotation, Types}
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.{BINARY, FIXED_LEN_BYTE_ARRAY}

import org.apache.spark.sql.{AnalysisException, DataFrame, QueryTest, Row, SparkSession}
import org.apache.spark.sql.catalyst.{QualifiedTableName, TableIdentifier}
import org.apache.spark.sql.catalyst.catalog.{CatalogStorageFormat, CatalogTable, CatalogTableType}
import org.apache.spark.sql.catalyst.expressions.UuidAsStringTestUDT
import org.apache.spark.sql.catalyst.util.UuidUtils
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{BinaryType, DataType, MetadataBuilder, StringType, StructType, UuidType}
import org.apache.spark.util.LexicalThreadLocal

class ParquetUuidResolutionSuite extends QueryTest with ParquetTest with SharedSparkSession {
  private val id = "00112233-4455-6677-8899-aabbccddeeff"
  private val preview = SQLConf.UUID_TYPE_ENABLED.key

  // Legacy data source tables have no stored schema. SQL DDL would infer and store it.
  private def createInferredTable(dir: File, provider: String = "parquet"): Unit = {
    spark.sessionState.catalog.createTable(CatalogTable(
      identifier = TableIdentifier("src", Some("default")),
      tableType = CatalogTableType.EXTERNAL,
      storage = CatalogStorageFormat.empty.copy(locationUri = Some(dir.toURI)),
      schema = new StructType(),
      provider = Some(provider)), ignoreIfExists = false)
  }

  private def withUuidSource(provider: String = "parquet")(f: => Unit): Unit = {
    withTempPath { dir =>
      withTable("src", "dst") {
        withSQLConf(preview -> "true", SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_VIEW.key -> "false") {
          sql(s"SELECT UUID '$id' AS id, X'01' AS raw").write.parquet(dir.getPath)
          createInferredTable(dir, provider)
          f
        }
      }
    }
  }

  gridTest("an inferred catalog relation follows the UUID preview on new reads")(Seq(true, false)) {
    enabled =>
      withUuidSource() {
        withSQLConf(preview -> (!enabled).toString) {
          assert(spark.table("src").schema("id").dataType ==
            (if (enabled) BinaryType else UuidType))
        }
        withSQLConf(preview -> enabled.toString) {
          val catalog = spark.sessionState.catalog
          sql("CREATE TABLE dst USING parquet AS SELECT * FROM src")
          val stored = catalog.getTableMetadata(TableIdentifier("dst")).schema
          assert(stored("id").dataType == (if (enabled) UuidType else BinaryType))
          assert(stored("raw").dataType == BinaryType)
          val name = QualifiedTableName("spark_catalog", "default", "src")
          val cached = catalog.getCachedTable(name)
          assert(cached != null)
          assert(spark.table("src").schema == stored)
          assert(catalog.getCachedTable(name) eq cached)
          if (enabled) {
            checkAnswer(sql("SELECT CAST(id AS STRING) FROM dst"), Row(id))
          } else {
            checkAnswer(sql("SELECT hex(id) FROM dst"), Row("00112233445566778899AABBCCDDEEFF"))
          }
        }
      }
  }

  gridTest("a cached Parquet relation follows field ID reads")(Seq(BinaryType, StringType)) {
    storedType =>
      // One field matches by ID and another by name. Either one can be UUID-annotated.
      val uuidMatchesById = storedType == BinaryType
      val uuidName = if (uuidMatchesById) "new_name" else "x"
      val binaryName = if (uuidMatchesById) "old_name" else "y"
      val name = if (uuidMatchesById) binaryName else uuidName
      val physical = Types.buildMessage()
        .optional(FIXED_LEN_BYTE_ARRAY).length(16).as(LogicalTypeAnnotation.uuidType())
        .id(if (uuidMatchesById) 42 else 43).named(uuidName)
        .optional(BINARY).id(if (uuidMatchesById) 43 else 42).named(binaryName).named("root")
      val metadata = new MetadataBuilder().putLong(ParquetUtils.FIELD_ID_METADATA_KEY, 42).build()
      val stored = new StructType().add(name, storedType, nullable = true, metadata = metadata)
      val uuid = UUID.fromString(id)
      val plain = Binary.fromString("plain")
      withTempDir { dir =>
        val path = new Path(new Path(dir.toURI), "part")
        ParquetUuidSuite.writeWithFooter(path, physical, stored) { row =>
          row.add(uuidName, Binary.fromConstantByteArray(UuidUtils.toBytes(uuid)))
          row.add(binaryName, plain)
        }
        withTable("src") {
          createInferredTable(dir)
          withAllParquetReaders {
            for (useId <- Seq(true, false)) {
              withSQLConf(
                  preview -> "true",
                  SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> useId.toString) {
                val df = spark.table("src").select(name)
                val expectUuid = useId == uuidMatchesById
                assert(df.schema(name).dataType == (if (expectUuid) UuidType else storedType))
                val other = if (storedType == BinaryType) plain.getBytes else "plain"
                checkAnswer(df, Row(if (expectUuid) uuid else other))
              }
            }
          }
        }
      }
  }

  test("a cached Parquet relation follows case sensitivity") {
    val physical = Types.buildMessage()
      .optional(FIXED_LEN_BYTE_ARRAY).length(16).as(LogicalTypeAnnotation.uuidType())
      .named("ID").named("root")
    val stored = new StructType().add("id", BinaryType)
    val uuid = UUID.fromString(id)
    withTempDir { dir =>
      val path = new Path(new Path(dir.toURI), "part")
      ParquetUuidSuite.writeWithFooter(path, physical, stored) { row =>
        row.add("ID", Binary.fromConstantByteArray(UuidUtils.toBytes(uuid)))
      }
      withTable("src") {
        createInferredTable(dir)
        withAllParquetReaders {
          for (sensitive <- Seq(false, true)) {
            withSQLConf(preview -> "true", SQLConf.CASE_SENSITIVE.key -> sensitive.toString) {
              val df = spark.table("src")
              assert(df.schema("id").dataType == (if (sensitive) BinaryType else UuidType))
              checkAnswer(df, Row(if (sensitive) null else uuid))
            }
          }
        }
      }
    }
  }

  test("a preview change reuses a cached Parquet schema without UUID or BINARY") {
    withTempPath { dir =>
      sql("SELECT 1 AS n").write.parquet(dir.getPath)
      withTable("src") {
        createInferredTable(dir)
        val catalog = spark.sessionState.catalog
        val name = QualifiedTableName("spark_catalog", "default", "src")
        withSQLConf(preview -> "true") {
          checkAnswer(spark.table("src"), Row(1))
          val cached = catalog.getCachedTable(name)
          assert(cached != null)
          withSQLConf(preview -> "false") {
            checkAnswer(spark.table("src"), Row(1))
            assert(catalog.getCachedTable(name) eq cached)
          }
        }
      }
    }
  }

  private def providerChangingPreviewTo(enabled: Boolean): String = {
    if (enabled) {
      classOf[EnableUuidAfterInference].getName
    } else {
      classOf[DisableUuidDuringVerification].getName
    }
  }

  gridTest("skip caching when the UUID preview changes during resolution")(Seq(true, false)) {
    enabled =>
      withUuidSource(providerChangingPreviewTo(enabled)) {
        withSQLConf(preview -> (!enabled).toString) {
          spark.table("src").schema
          assert(spark.sessionState.conf.isUuidTypeEnabled == enabled)
          val catalog = spark.sessionState.catalog
          val name = QualifiedTableName("spark_catalog", "default", "src")
          assert(catalog.getCachedTable(name) == null)
          val expected = if (enabled) UuidType else BinaryType
          val schema = spark.table("src").schema
          assert(schema("id").dataType == expected)
          assert(schema("raw").dataType == BinaryType)
          sql("CREATE TABLE dst USING parquet AS SELECT * FROM src")
          assert(catalog.getTableMetadata(TableIdentifier("dst")).schema == schema)
        }
      }
  }

  gridTest("the UUID preview changes and changes back during resolution")(Seq(true, false)) {
    enabled =>
      withUuidSource(providerChangingPreviewTo(enabled)) {
        withSQLConf(
            preview -> enabled.toString,
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
          // Only the first lookup infers under the opposite setting. The provider restores
          // the original setting after inference or during verification.
          ChangeUuidBeforeInference.to(!enabled).runWith {
            assert(spark.table("src").schema("id").dataType ==
              (if (enabled) BinaryType else UuidType))
          }
          assert(spark.sessionState.conf.isUuidTypeEnabled == enabled)
          val schema = spark.table("src").schema
          assert(schema("id").dataType == (if (enabled) UuidType else BinaryType))
          assert(schema("raw").dataType == BinaryType)
          sql("CREATE TABLE dst USING parquet AS SELECT * FROM src")
          val catalog = spark.sessionState.catalog
          assert(catalog.getTableMetadata(TableIdentifier("dst")).schema == schema)
          if (!enabled) {
            checkAnswer(sql("SELECT hex(id) FROM dst"), Row("00112233445566778899AABBCCDDEEFF"))
          }
        }
      }
  }

  test("Parquet uses the current UUID preview even if it changed just before inference") {
    withUuidSource(classOf[ChangeUuidBeforeInference].getName) {
      withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
        ChangeUuidBeforeInference.to(false).runWith {
          assert(spark.table("src").schema("id").dataType == BinaryType)
        }
        val catalog = spark.sessionState.catalog
        val name = QualifiedTableName("spark_catalog", "default", "src")
        assert(catalog.getCachedTable(name) == null)
        val path = catalog.getTableMetadata(TableIdentifier("src")).location.toString
        for (enabled <- Seq(true, false)) {
          withSQLConf(
              preview -> enabled.toString,
              SQLConf.STREAMING_SCHEMA_INFERENCE.key -> "true") {
            assert(spark.readStream.parquet(path).schema("id").dataType ==
              (if (enabled) UuidType else BinaryType))
          }
        }
      }
    }
  }

  test("nested Parquet inference restores the outer UUID record after a failure") {
    def infer(enabled: Boolean): Unit = {
      withSQLConf(
          preview -> enabled.toString,
          SQLConf.CASE_SENSITIVE.key -> (!enabled).toString,
          SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> enabled.toString) {
        ParquetFileFormat.readSchema(Seq.empty, spark)
      }
    }
    val (_, settings) = ParquetFileFormat.withUuidInferenceSettings {
      intercept[IllegalStateException] {
        ParquetFileFormat.withUuidInferenceSettings {
          infer(false)
          throw new IllegalStateException("failed inference")
        }
      }
      infer(true)
    }
    assert(settings == Set(ParquetFileFormat.UuidInferenceSettings(
      uuidTypeEnabled = true, caseSensitive = false, useFieldId = true)))
  }

  test("a persistent view populates the cache with the session's UUID inference setting") {
    withUuidSource() {
      withView("v") {
        sql("CREATE VIEW v AS SELECT count(*) AS n FROM src")
        sql("REFRESH TABLE src")
        // The view still sees its captured setting, but Parquet inference uses the session.
        spark.conf.unset(preview)
        checkAnswer(spark.table("v"), Row(1L))
        withSQLConf(preview -> "true") {
          val direct = spark.table("src").schema("id").dataType
          sql("CREATE TABLE dst USING parquet AS SELECT * FROM src")
          val stored = spark.sessionState.catalog.getTableMetadata(TableIdentifier("dst")).schema
          assert((direct, stored("id").dataType) == (UuidType, UuidType))
        }
      }
    }
  }

  test("a persistent view checks a cached relation against the session's UUID setting") {
    withUuidSource() {
      withView("v") {
        sql("CREATE VIEW v AS SELECT typeof(id) AS t FROM src")
        assert(spark.table("src").schema("id").dataType == UuidType)
        spark.conf.unset(preview)
        checkAnswer(spark.table("v"), Row("binary"))
        sql("REFRESH TABLE src")
        checkAnswer(spark.table("v"), Row("binary"))
      }
    }
  }

  gridTest("a UUID-backed UDT alone makes the inferred schema preview-dependent")(
      Seq(true, false)) { enabled =>
    withTempPath { dir =>
      withTable("src") {
        val udt = new ParquetUuidTestUDT
        withSQLConf(preview -> "true") {
          writeMetadata(new StructType().add("id", udt), new Path(dir.toURI),
            spark.sessionState.newHadoopConf())
          createInferredTable(dir)
        }
        for (on <- Seq(enabled, !enabled)) {
          withSQLConf(preview -> on.toString) {
            assert(spark.table("src").schema("id").dataType == (if (on) udt else BinaryType))
          }
        }
      }
    }
  }

  private def createDeclaredTable(dir: File, schema: StructType): Unit = {
    spark.sessionState.catalog.createTable(CatalogTable(
      identifier = TableIdentifier("src", Some("default")),
      tableType = CatalogTableType.EXTERNAL,
      storage = CatalogStorageFormat.empty.copy(locationUri = Some(dir.toURI)),
      schema = schema,
      provider = Some("parquet")), ignoreIfExists = false)
  }

  test("SPARK-62609: a cached table cannot hide a UUID in a declared UDT") {
    withTempDir { dir =>
      withTable("src") {
        val schema = new StructType().add("id", new ParquetUuidTestUDT)
        withSQLConf(preview -> "true") {
          createDeclaredTable(dir, schema)
          assert(spark.table("src").schema == schema)
        }
        withSQLConf(preview -> "false") {
          checkError(
            exception = intercept[AnalysisException] {
              sql("SELECT count(id) FROM src").collect()
            },
            condition = "UNSUPPORTED_UUID_TYPE")
        }
      }
    }
  }

  gridTest("CREATE TABLE LIKE checks UUID storage inside a UDT")(
      Seq(true, false)) { enabled =>
    withTempDir { dir =>
      val schema = new StructType().add("id", new ParquetUuidTestUDT)
      withTable("src", "dst") {
        withSQLConf(preview -> "true") {
          createDeclaredTable(dir, schema)
        }
        withSQLConf(preview -> enabled.toString) {
          val supported = Seq("parquet", "json", "csv", "xml")
          val unsupported = if (enabled) Seq("orc") else supported
          for (format <- unsupported) {
            val err = intercept[AnalysisException](sql(s"CREATE TABLE dst LIKE src USING $format"))
            val expected = if (enabled) "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE"
              else "UNSUPPORTED_UUID_TYPE"
            assert(err.getCondition == expected, err.getMessage)
            assert(!spark.catalog.tableExists("dst"))
          }
          for (format <- Seq("json", "csv") if enabled) {
            sql(s"CREATE TABLE dst LIKE src USING $format")
            assert(spark.table("dst").schema == schema)
            val row = Row(UUID.fromString(id))
            spark.createDataFrame(java.util.Collections.singletonList(row), schema)
              .write.insertInto("dst")
            checkAnswer(spark.table("dst"), row)
            sql("DROP TABLE dst")
          }
        }
      }
    }
  }

  test("string-backed UDTs still support table copies and streams with UUID disabled") {
    val schema = new StructType().add("id", new UuidAsStringTestUDT)
    withSQLConf(preview -> "false") {
      withTempDir { dir =>
        withTable("src", "dst") {
          createDeclaredTable(dir, schema)
          sql("CREATE TABLE dst LIKE src USING parquet")
          assert(spark.table("dst").schema == schema)
          val stream = spark.readStream.schema(schema).parquet(dir.getPath)
          withTempPath { checkpoint =>
            val query = stream.writeStream.format("noop").trigger(Trigger.AvailableNow())
              .option("checkpointLocation", checkpoint.getPath).start()
            try {
              assert(query.awaitTermination(60000))
            } finally {
              query.stop()
            }
          }
        }
      }
    }
  }

  test("readStream.table checks a declared UUID before starting the stream") {
    withTempDir { dir =>
      withTable("t") {
        withSQLConf(preview -> "true") {
          sql(s"CREATE TABLE t (id UUID) USING parquet LOCATION '${dir.toURI}'")
          assert(spark.readStream.table("t").schema("id").dataType == UuidType)
        }
        withSQLConf(preview -> "false") {
          checkError(
            exception = intercept[AnalysisException] { spark.readStream.table("t") },
            condition = "UNSUPPORTED_UUID_TYPE")
        }
      }
    }
  }

  gridTest("readStream checks an explicit UUID schema even before the first file arrives")(
      Seq("UUID", "UDT")) { kind =>
    val dt = if (kind == "UUID") UuidType else new ParquetUuidTestUDT
    withTempDir { dir =>
      val schema = new StructType().add("id", dt)
      withSQLConf(preview -> "true") {
        assert(spark.readStream.schema(schema).parquet(dir.getPath).schema == schema)
      }
      withSQLConf(preview -> "false") {
        checkError(
          exception = intercept[AnalysisException] {
            spark.readStream.schema(schema).parquet(dir.getPath)
          },
          condition = "UNSUPPORTED_UUID_TYPE")
      }
    }
  }

  private def checkStartRejected(stream: DataFrame): Unit = {
    withSQLConf(preview -> "false") {
      withTempPath { checkpoint =>
        checkError(
          exception = intercept[AnalysisException] {
            val query = stream.writeStream.format("noop").trigger(Trigger.AvailableNow())
              .option("checkpointLocation", checkpoint.getPath).start()
            query.stop()
          },
          condition = "UNSUPPORTED_UUID_TYPE")
        assert(!checkpoint.exists())
      }
    }
  }

  gridTest("starting a resolved UUID file stream rechecks the preview before checkpointing")(
      Seq("UUID", "UDT")) { kind =>
    val dt = if (kind == "UUID") UuidType else new ParquetUuidTestUDT
    withTempDir { dir =>
      withSQLConf(preview -> "true") {
        val stream = spark.readStream.schema(new StructType().add("id", dt))
          .parquet(dir.getPath).selectExpr("id IS NOT NULL AS present")
        checkStartRejected(stream)
      }
    }
  }

  gridTest("starting a stream rechecks static Parquet inputs")(Seq(true, false)) { useV1 =>
    val v1 = if (useV1) "parquet" else ""
    withSQLConf(preview -> "true", SQLConf.USE_V1_SOURCE_LIST.key -> v1) {
      withTempDir { dir =>
        val events = new File(dir, "events").getPath
        val dim = new File(dir, "dim").getPath
        sql("SELECT 1 AS k").write.parquet(events)
        sql(s"SELECT 1 AS k, UUID '$id' AS id").write.parquet(dim)
        val stream = spark.readStream.schema("k INT").parquet(events)
        val dimension = spark.read.parquet(dim)
        if (useV1) {
          assert(dimension.queryExecution.analyzed.isInstanceOf[LogicalRelation])
        } else {
          assert(dimension.queryExecution.analyzed.isInstanceOf[DataSourceV2Relation])
        }
        checkStartRejected(stream.join(dimension, "k").selectExpr("hash(id) AS h"))
        checkStartRejected(stream.select(dimension.selectExpr("hash(id)").scalar()))
        val schema = new StructType().add("k", "int").add("id", new ParquetUuidTestUDT)
        val wrapped = spark.read.schema(schema).parquet(dim)
        checkStartRejected(stream.join(wrapped, "k").selectExpr("id IS NULL"))
      }
    }
  }

  test("streaming EXCEPT rechecks UUID before resolving the checkpoint for compatibility") {
    withTempDir { dir =>
      withSQLConf(preview -> "true", SQLConf.ALLOW_EXCEPT_ON_STREAMING_DATAFRAME.key -> "true") {
        val stream = spark.readStream.schema("k INT, id UUID").parquet(dir.getPath)
        checkStartRejected(stream.select("k").except(sql("SELECT 2 AS k")))
      }
    }
  }

  test("readStream respects both UUID inference and an explicit binary schema") {
    withTempPath { dir =>
      withSQLConf(preview -> "true") {
        sql(s"SELECT UUID '$id' AS id").write.parquet(dir.getPath)
      }
      val binary = new StructType().add("id", BinaryType)
      for (enabled <- Seq(true, false)) {
        withSQLConf(preview -> enabled.toString, SQLConf.STREAMING_SCHEMA_INFERENCE.key -> "true") {
          assert(spark.readStream.schema(binary).parquet(dir.getPath).schema == binary)
          assert(spark.readStream.parquet(dir.getPath).schema("id").dataType ==
            (if (enabled) UuidType else BinaryType))
        }
      }
    }
  }
}

// Simulate a concurrent SET at a deterministic point during resolution, without racing threads.
object ChangeUuidBeforeInference extends LexicalThreadLocal[Boolean] {
  def to(enabled: Boolean): Handle = createHandle(Some(enabled))
}

class ChangeUuidBeforeInference extends ParquetFileFormat {
  override def inferSchema(
      sparkSession: SparkSession,
      parameters: Map[String, String],
      files: Seq[FileStatus]): Option[StructType] = {
    ChangeUuidBeforeInference.get().foreach { enabled =>
      sparkSession.conf.set(SQLConf.UUID_TYPE_ENABLED.key, enabled)
    }
    super.inferSchema(sparkSession, parameters, files)
  }
}

class EnableUuidAfterInference extends ChangeUuidBeforeInference {
  override def inferSchema(
      sparkSession: SparkSession,
      parameters: Map[String, String],
      files: Seq[FileStatus]): Option[StructType] = {
    val schema = super.inferSchema(sparkSession, parameters, files)
    sparkSession.conf.set(SQLConf.UUID_TYPE_ENABLED.key, true)
    schema
  }
}

class DisableUuidDuringVerification extends ChangeUuidBeforeInference {
  override def supportDataType(dataType: DataType): Boolean = {
    // verifySchema has already checked the preview by the time it checks individual fields.
    if (dataType == UuidType) {
      SparkSession.active.conf.set(SQLConf.UUID_TYPE_ENABLED.key, false)
    }
    super.supportDataType(dataType)
  }
}
