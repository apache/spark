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

import org.apache.spark.sql.{AnalysisException, QueryTest, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.{CatalogStorageFormat, CatalogTable, CatalogTableType,
  CatalogUtils}
import org.apache.spark.sql.catalyst.expressions.{ExprUtils, Literal, UuidAsStringTestUDT}
import org.apache.spark.sql.connector.write.LogicalWriteInfoImpl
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

  test("SPARK-62609: only Parquet accepts UUID data columns with the preview enabled") {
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
      for (format <- Seq("JSON", "CSV", "XML", "ORC"); dataType <- types) {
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

  test("SPARK-62609: V1 write schema validation rejects UUID columns") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      checkError(
        exception = intercept[AnalysisException] {
          DataSourceUtils.verifySchema(
            new JsonFileFormat, new StructType().add("id", ArrayType(UuidType)))
        },
        condition = "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
        parameters = Map(
          "columnName" -> "`id`",
          "columnType" -> "\"ARRAY<UUID>\"",
          "format" -> "JSON"))
    }
  }

  test("SPARK-62609: V1 CREATE TABLE still rejects UUID for unsupported formats") {
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.USE_V1_SOURCE_LIST.key -> "json") {
      withTable("t") {
        checkError(
          exception = intercept[AnalysisException] {
            sql("CREATE TABLE t (id BIGINT, u UUID) USING json")
          },
          condition = "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
          parameters = Map(
            "columnName" -> "`u`",
            "columnType" -> "\"UUID\"",
            "format" -> "JSON"))
        assert(!spark.catalog.tableExists("t"))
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

  test("SPARK-62609: V1 ALTER TABLE ADD COLUMNS still rejects UUID for JSON") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      withTable("t") {
        sql("CREATE TABLE t (id BIGINT) USING json")
        sql("INSERT INTO t VALUES (1)")
        checkError(
          exception = intercept[AnalysisException] {
            sql("ALTER TABLE t ADD COLUMNS (ids ARRAY<UUID>)")
          },
          condition = "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
          parameters = Map(
            "columnName" -> "`ids`",
            "columnType" -> "\"ARRAY<UUID>\"",
            "format" -> "json"))
        assert(spark.table("t").schema === new StructType().add("id", LongType))
        checkAnswer(spark.table("t"), Row(1L))
      }
    }
  }
}
