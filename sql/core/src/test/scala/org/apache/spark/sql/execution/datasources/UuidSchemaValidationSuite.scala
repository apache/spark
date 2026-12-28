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

import org.apache.spark.SparkRuntimeException
import org.apache.spark.sql.{AnalysisException, QueryTest, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.{CatalogStorageFormat, CatalogTable, CatalogTableType,
  CatalogUtils}
import org.apache.spark.sql.catalyst.expressions.{ExprUtils, Literal, UuidAsStringTestUDT}
import org.apache.spark.sql.connector.write.LogicalWriteInfoImpl
import org.apache.spark.sql.execution.datasources.csv.CSVFileFormat
import org.apache.spark.sql.execution.datasources.json.JsonFileFormat
import org.apache.spark.sql.execution.datasources.parquet.{ParquetFileFormat, ParquetUuidTestUDT}
import org.apache.spark.sql.execution.datasources.v2.parquet.ParquetTable
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap

class UuidSchemaValidationSuite extends QueryTest with SharedSparkSession {

  gridTest("UUID storage cannot be rendered as a byte array identity")(
      Seq("format_string('%s', id)", "to_xml(named_struct('_id', id))")) { expr =>
    for (dt <- Seq(UuidType, new ParquetUuidTestUDT)) {
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
        val schema = new StructType().add("id", dt)
        val df = spark.createDataFrame(spark.sparkContext.emptyRDD[Row], schema)
        val err = intercept[AnalysisException](df.selectExpr(expr).queryExecution.analyzed)
        assert(err.getCondition == "DATATYPE_MISMATCH.UNSUPPORTED_INPUT_TYPE", err.getMessage)
      }
    }
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
      val schema = new StructType().add("id", new UuidAsStringTestUDT)
      spark.createDataFrame(spark.sparkContext.emptyRDD[Row], schema)
        .selectExpr(expr).queryExecution.analyzed
    }
  }

  test("JSON schema arguments check UUID storage with the preview disabled") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
      for (dt <- Seq(UuidType, new ParquetUuidTestUDT)) {
        val schema = new StructType().add("id", dt)
        checkError(
          exception = intercept[AnalysisException](ExprUtils.evalTypeExpr(Literal(schema.json))),
          condition = "UNSUPPORTED_UUID_TYPE")
      }
      val strings = new StructType().add("id", new UuidAsStringTestUDT)
      assert(ExprUtils.evalTypeExpr(Literal(strings.json)) == strings)
    }
  }

  test("SPARK-62609: Parquet and JSON accept UUID values with the preview enabled") {
    val types = Seq(
      UuidType,
      new ParquetUuidTestUDT,
      ArrayType(UuidType),
      MapType(UuidType, StringType),
      MapType(StringType, UuidType),
      new StructType().add("id", UuidType))
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      for (dataType <- types) {
        DataSource.validateSchema("Parquet", new StructType().add("id", dataType), SQLConf.get)
      }
      for (dataType <- types if dataType != MapType(UuidType, StringType)) {
        DataSource.validateSchema("JSON", new StructType().add("id", dataType), SQLConf.get)
      }
      for (format <- Seq("CSV", "XML", "ORC"); dataType <- types) {
        val expectedType = dataType match {
          case _: ParquetUuidTestUDT => """UDT("UUID")"""
          case _ => s""""${dataType.sql}""""
        }
        checkError(
          exception = intercept[AnalysisException] {
            DataSource.validateSchema(format, new StructType().add("id", dataType), SQLConf.get)
          },
          condition = "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
          parameters = Map(
            "columnName" -> "`id`",
            "columnType" -> expectedType,
            "format" -> format))
      }
      DataSource.validateSchema(
        "JSON", new StructType().add("id", StringType).add("raw", BinaryType), SQLConf.get)
    }
  }

  test("SPARK-62609: V1 UUID write checks use the resolved file format") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val schema = new StructType().add("id", UuidType)
      val json = new JsonFileFormat {
        override def toString: String = "RenamedJson"
      }
      DataSource.validateSchema(json, schema, SQLConf.get)
      DataSourceUtils.verifySchema(json, schema)
      val csv = new CSVFileFormat {
        override def toString: String = "JSON"
      }
      val error = intercept[AnalysisException] {
        DataSource.validateSchema(csv, schema, SQLConf.get)
      }
      assert(error.getCondition == "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE")
    }
  }

  test("SPARK-62609: JSON still rejects UUID map keys and disabled UUID columns") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val schema = new StructType().add("id", ArrayType(MapType(UuidType, LongType)))
      Seq[() => Unit](
        () => DataSource.validateSchema("JSON", schema, SQLConf.get),
        () => DataSourceUtils.verifySchema(new JsonFileFormat, schema)).foreach { validate =>
        val error = intercept[AnalysisException](validate())
        assert(error.getCondition == "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE")
      }
    }
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
      val schema = new StructType().add("id", ArrayType(UuidType))
      val error = intercept[AnalysisException] {
        DataSource.validateSchema("JSON", schema, SQLConf.get)
      }
      assert(error.getCondition == "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE")
    }
  }

  test("SPARK-62609: JSON output through RDDs uses the driver's UUID preview setting") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      withTempPath { path =>
        val id = "00112233-4455-6677-8899-aabbccddeeff"
        val expected = s"""{"id":"$id"}"""
        sql(s"SELECT UUID '$id' AS id").write.parquet(path.getCanonicalPath)
        for (dt <- Seq(UuidType, new ParquetUuidTestUDT)) {
          val df = spark.read.schema(new StructType().add("id", dt)).parquet(path.getCanonicalPath)
          val json = df.toJSON
          assert(json.rdd.collect().toSeq == Seq(expected))
          assert(json.toJavaRDD.collect().get(0) == expected)
        }
        val rows = spark.read.parquet(path.getCanonicalPath).selectExpr(
          "to_json(named_struct('id', id))", "json_array(id)", "json_object('id': id)")
        val expectedRow = Row(expected, s"""["$id"]""", expected)
        assert(rows.rdd.collect().toSeq == Seq(expectedRow))
        assert(rows.toJavaRDD.collect().get(0) == expectedRow)
      }
    }
  }

  test("SPARK-62609: JSON functions reject disabled UUIDs before overwriting files") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      withTempPath { path =>
        val id = "00112233-4455-6677-8899-aabbccddeeff"
        sql(s"SELECT UUID '$id' AS id").write.parquet(path.getCanonicalPath)
        val df = spark.read.parquet(path.getCanonicalPath)
        val enabled = df.toJSON
        withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
          for (expr <- Seq("to_json(named_struct('id', id))", "json_array(id)",
              "json_object('id': id)")) {
            val e = intercept[AnalysisException](df.selectExpr(expr).queryExecution.analyzed)
            assert(e.getCondition == "DATATYPE_MISMATCH.CANNOT_CONVERT_TO_JSON", e)
          }
          withTempPath { existing =>
            spark.range(2).write.parquet(existing.getCanonicalPath)
            val e = intercept[AnalysisException] {
              df.selectExpr("to_json(named_struct('id', id)) AS j")
                .write.mode("overwrite").parquet(existing.getCanonicalPath)
            }
            assert(e.getCondition == "DATATYPE_MISMATCH.CANNOT_CONVERT_TO_JSON", e)
            checkAnswer(spark.read.parquet(existing.getCanonicalPath), spark.range(2).toDF())
          }
          assert(enabled.collect().toSeq == Seq(s"""{"id":"$id"}"""))
        }
      }
    }
  }

  test("SPARK-62609: Dataset.toJSON preserves disabled UUID errors for plain and UDT inputs") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      withTempPath { path =>
        sql("SELECT UUID '00112233-4455-6677-8899-aabbccddeeff' AS id")
          .write.parquet(path.getCanonicalPath)
        val df = spark.read.parquet(path.getCanonicalPath)
        val schema = new StructType().add("id", new ParquetUuidTestUDT)
        val wrapped = spark.read.schema(schema).parquet(path.getCanonicalPath)
        withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
          checkError(
            exception = intercept[AnalysisException](df.toJSON),
            condition = "UNSUPPORTED_UUID_TYPE")
          val json = wrapped.toJSON
          checkError(
            exception = intercept[SparkRuntimeException](json.collect()),
            condition = "UNSUPPORTED_JSON_VALUE_TYPE",
            parameters = Map("dataType" -> "\"UUID\""))
        }
      }
    }
  }

  test("SPARK-62609: JSON Dataset and RDD readers reject disabled UUID schemas immediately") {
    import testImplicits._
    val id = java.util.UUID.fromString("00112233-4455-6677-8899-aabbccddeeff")
    val input = Seq(s"""{"id":"$id"}""").toDS()
    for (dt <- Seq(UuidType, new ParquetUuidTestUDT)) {
      val schema = new StructType().add("id", dt)
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
        checkError(
          exception = intercept[AnalysisException](spark.read.schema(schema).json(input)),
          condition = "UNSUPPORTED_UUID_TYPE")
        checkError(
          exception = intercept[AnalysisException](spark.read.schema(schema).json(input.rdd)),
          condition = "UNSUPPORTED_UUID_TYPE")
      }
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
        checkAnswer(spark.read.schema(schema).json(input), Row(id))
        checkAnswer(spark.read.schema(schema).json(input.rdd), Row(id))
      }
    }
  }

  test("SPARK-62609: JSON handles UUID storage inside a UDT") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      withTempPath { dir =>
        val id = java.util.UUID.fromString("ffffffff-ffff-ffff-ffff-ffffffffffff")
        val schema = new StructType().add("id", new ParquetUuidTestUDT)
        val rows = java.util.Collections.singletonList(Row(id))
        spark.createDataFrame(rows, schema).write.json(dir.getCanonicalPath)
        checkAnswer(spark.read.text(dir.getCanonicalPath), Row(s"""{"id":"$id"}"""))
        checkAnswer(spark.read.schema(schema).json(dir.getCanonicalPath), Row(id))
        withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
          checkError(
            exception = intercept[AnalysisException] {
              spark.read.schema(schema).json(dir.getCanonicalPath).collect()
            },
            condition = "UNSUPPORTED_UUID_TYPE")
        }
      }
    }
  }

  test("SPARK-62609: a rejected JSON map key does not overwrite existing files") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      withTempPath { dir =>
        val path = dir.getCanonicalPath
        spark.range(2).write.json(path)
        val df = sql("SELECT CAST(NULL AS MAP<UUID, BIGINT>) AS m")
        val e = intercept[AnalysisException](df.write.mode("overwrite").json(path))
        assert(e.getCondition == "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE")
        checkAnswer(spark.read.json(path), spark.range(2).toDF())
      }
    }
  }

  test("SPARK-62609: JSON tables with UUIDs still check unsupported sibling fields") {
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.GEOSPATIAL_ENABLED.key -> "true") {
      withTable("src", "dst") {
        sql("CREATE TABLE src (v STRUCT<id: UUID, g: GEOMETRY(0)>) USING parquet")
        val e = intercept[AnalysisException](sql("CREATE TABLE dst LIKE src USING json"))
        assert(e.getCondition == "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE")
        assert(!spark.catalog.tableExists("dst"))
      }
    }
  }

  test("SPARK-62609: JSON tables must be able to read keys of maps containing UUID values") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      withTable("t") {
        val e = intercept[AnalysisException] {
          sql("CREATE TABLE t (m MAP<INT, UUID>) USING json")
        }
        assert(e.getCondition == "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE")
        assert(!spark.catalog.tableExists("t"))
        val id = "00112233-4455-6677-8899-aabbccddeeff"
        checkAnswer(sql(s"SELECT to_json(map(1, UUID '$id'))"), Row(s"""{"1":"$id"}"""))
      }
    }
  }

  test("SPARK-62609: V1 CREATE TABLE still rejects unsupported UUID data columns") {
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.USE_V1_SOURCE_LIST.key -> "csv") {
      withTable("t") {
        val e = intercept[AnalysisException](sql("CREATE TABLE t (u UUID) USING csv"))
        assert(e.getCondition == "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE")
        assert(!spark.catalog.tableExists("t"))
      }
    }
  }

  test("SPARK-62609: JSON catalog tables read and write UUID values") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      withTable("t", "t2") {
        val id = java.util.UUID.fromString("00112233-4455-6677-8899-aabbccddeeff")
        sql("CREATE TABLE t (id UUID) USING json")
        sql(s"INSERT INTO t VALUES (UUID '$id')")
        sql("ALTER TABLE t ADD COLUMNS (ids ARRAY<UUID>)")
        checkAnswer(spark.table("t"), Row(id, null))
        sql("CREATE TABLE t2 LIKE t USING json")
        sql(s"INSERT INTO t2 VALUES (NULL, array(UUID '$id'))")
        checkAnswer(spark.table("t2"), Row(null, Seq(id)))
      }
    }
  }

  test("SPARK-62609: V2 Parquet batch writes accept UUID data columns only with the preview") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      withTempPath { dir =>
        // DataFrameWriter falls back to V1 for file sources, so use the V2 write builder directly.
        val schema = new StructType().add("u", UuidType)
        val options = CaseInsensitiveStringMap.empty()
        val table = ParquetTable("t", spark, options, Seq(dir.getCanonicalPath), Some(schema),
          classOf[ParquetFileFormat])
        val info = LogicalWriteInfoImpl("query-id", schema, options)
        val write = table.newWriteBuilder(info).build()
        withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
          checkError(
            exception = intercept[AnalysisException](write.toBatch()),
            condition = "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
            parameters = Map(
              "columnName" -> "`u`",
              "columnType" -> "\"UUID\"",
              "format" -> "Parquet"))
          assert(!dir.exists())
        }
        assert(table.newWriteBuilder(info).build().toBatch() != null)
      }
    }
  }

  test("SPARK-62609: UUID columns cannot be used as partition columns") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      withTable("t") {
        Seq(
          "CREATE TABLE t (id BIGINT, p UUID) USING parquet PARTITIONED BY (p)",
          "CREATE TABLE t USING parquet PARTITIONED BY (p) AS " +
            "SELECT 1L AS id, CAST(NULL AS UUID) AS p").foreach { statement =>
          checkError(
            exception = intercept[AnalysisException](sql(statement)),
            condition = "INVALID_PARTITION_COLUMN_DATA_TYPE",
            parameters = Map("type" -> "\"UUID\""))
          assert(!spark.catalog.tableExists("t"))
        }
      }
    }
  }

  test("SPARK-62609: file writes check UUID partition columns before deleting existing data") {
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.PARTITION_OVERWRITE_MODE.key -> "static") {
      withTempPath { dir =>
        withTable("t") {
          spark.range(3).write.parquet(dir.getCanonicalPath)
          // DDL rejects a UUID partition column, so register the table directly to reach the
          // write path.
          spark.sessionState.catalog.createTable(
            CatalogTable(
              identifier = TableIdentifier("t"),
              tableType = CatalogTableType.EXTERNAL,
              storage = CatalogStorageFormat.empty.copy(
                locationUri = Some(CatalogUtils.stringToURI(dir.getCanonicalPath))),
              schema = new StructType().add("id", LongType).add("p", UuidType),
              provider = Some("parquet"),
              partitionColumnNames = Seq("p"),
              tracksPartitionsInCatalog = true),
            ignoreIfExists = false)
          checkError(
            exception = intercept[AnalysisException] {
              sql("INSERT OVERWRITE TABLE t SELECT 3L, CAST(NULL AS UUID)")
            },
            condition = "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
            parameters = Map(
              "columnName" -> "`p`",
              "columnType" -> "\"UUID\"",
              "format" -> "Parquet"))
          checkAnswer(spark.read.parquet(dir.getCanonicalPath), spark.range(3).toDF())
        }
      }
    }
  }

  test("SPARK-62609: V1 Parquet tables can add missing UUID columns") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      withTable("t") {
        sql("CREATE TABLE t (id BIGINT) USING parquet")
        sql("INSERT INTO t VALUES (1)")
        sql("ALTER TABLE t ADD COLUMNS (ids ARRAY<UUID>)")
        assert(spark.table("t").schema("ids").dataType == ArrayType(UuidType))
        checkAnswer(spark.table("t"), Row(1L, null))
      }
    }
  }

  test("SPARK-62609: V1 ALTER TABLE ADD COLUMNS still rejects UUID map keys for JSON") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      withTable("t") {
        sql("CREATE TABLE t (id BIGINT) USING json")
        sql("INSERT INTO t VALUES (1)")
        checkError(
          exception = intercept[AnalysisException] {
            sql("ALTER TABLE t ADD COLUMNS (ids MAP<UUID, BIGINT>)")
          },
          condition = "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
          parameters = Map(
            "columnName" -> "`ids`",
            "columnType" -> "\"MAP<UUID, BIGINT>\"",
            "format" -> "json"))
        assert(spark.table("t").schema === new StructType().add("id", LongType))
        checkAnswer(spark.table("t"), Row(1L))
      }
    }
  }
}
