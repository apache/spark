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

import java.nio.file.Files

import org.apache.spark.SparkRuntimeException
import org.apache.spark.sql.{AnalysisException, DataFrame, QueryTest, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.{CatalogStatistics, ExternalCatalogUtils}
import org.apache.spark.sql.catalyst.expressions.{ExprUtils, Literal, UuidAsStringTestUDT}
import org.apache.spark.sql.connector.write.LogicalWriteInfoImpl
import org.apache.spark.sql.execution.datasources.json.JsonFileFormat
import org.apache.spark.sql.execution.datasources.parquet.{ParquetFileFormat, ParquetUuidTestUDT}
import org.apache.spark.sql.execution.datasources.v2.parquet.ParquetTable
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.util.Utils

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

  private val partitionId = "00112233-4455-6677-8899-aabbccddeeff"

  test("SPARK-62609: file partitions preserve UUIDs only with a declared schema") {
    val id = java.util.UUID.fromString(partitionId)
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      for (format <- Seq("parquet", "json", "csv")) {
        withTempPath { dir =>
          val path = dir.getCanonicalPath
          val df = sql(s"SELECT 1L AS i, UUID '$id' AS p UNION ALL SELECT 2L, NULL")
          df.write.format(format).partitionBy("p").save(path)
          val names = dir.listFiles().filter(_.isDirectory).map(_.getName).toSet
          assert(names == Set(s"p=$id", "p=__HIVE_DEFAULT_PARTITION__"))
          val read = spark.read.format(format).schema(df.schema).load(path)
          checkAnswer(read, Seq(Row(1L, id), Row(2L, null)))
          checkAnswer(read.where(s"p = UUID '$id'"), Row(1L, id))
          checkAnswer(read.where("p IS NULL"), Row(2L, null))
          val inferred = spark.read.format(format).load(path)
          assert(inferred.schema("p").dataType == StringType)
          checkAnswer(inferred.select("p"), Seq(Row(id.toString), Row(null)))
        }
      }
    }
  }

  test("SPARK-62609: ORC readers obtain UUID partitions from the directory") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      withTempPath { dir =>
        val id = java.util.UUID.fromString(partitionId)
        val input = sql(s"SELECT 1L AS i, 2L AS j, UUID '$id' AS p UNION ALL SELECT 3L, 4L, NULL")
        input.write.partitionBy("p").orc(dir.getCanonicalPath)
        for (v1 <- Seq("orc", ""); vectorized <- Seq("true", "false")) {
          withSQLConf(
              SQLConf.USE_V1_SOURCE_LIST.key -> v1,
              SQLConf.ORC_VECTORIZED_READER_ENABLED.key -> vectorized) {
            val df = spark.read.schema(input.schema).orc(dir.getCanonicalPath)
            checkAnswer(df.select("j", "p"), Seq(Row(2L, id), Row(4L, null)))
            checkAnswer(df.where(s"p = UUID '$id'").select("i"), Row(1L))
          }
        }
      }
    }
  }

  test("SPARK-62609: UUID partitions in CREATE TABLE, inserts and CTAS") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      withTable("t", "ct") {
        val id = java.util.UUID.fromString(partitionId)
        sql("CREATE TABLE t (i BIGINT, p UUID) USING parquet PARTITIONED BY (p)")
        sql(s"INSERT INTO t SELECT 1L, UUID '$id'")
        sql("INSERT INTO t SELECT 2L, CAST(NULL AS UUID)")
        checkAnswer(sql("SELECT * FROM t"), Seq(Row(1L, id), Row(2L, null)))
        checkAnswer(sql(s"SELECT i FROM t WHERE p = UUID '$id'"), Row(1L))
        sql("CREATE TABLE ct USING parquet PARTITIONED BY (p) AS SELECT * FROM t")
        checkAnswer(sql("SELECT * FROM ct"), Seq(Row(1L, id), Row(2L, null)))
        checkAnswer(sql("SHOW PARTITIONS ct"),
          Seq(Row(s"p=$id"), Row("p=__HIVE_DEFAULT_PARTITION__")))
      }
    }
  }

  test("SPARK-62609: static UUID partition specs use canonical paths") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val compact = "00112233445566778899AABBCCDDEEFF"
      withTable("t", "copy") {
        sql("CREATE TABLE t (i BIGINT, p UUID) USING csv PARTITIONED BY (p)")
        sql(s"INSERT INTO t PARTITION (p='$compact') SELECT 1L")
        checkAnswer(sql("SHOW PARTITIONS t"), Row(s"p=$partitionId"))
        for ((legacy, skip) <- Seq(("false", "false"), ("true", "false"), ("false", "true"))) {
          withSQLConf(
              SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> legacy,
              SQLConf.SKIP_TYPE_VALIDATION_ON_ALTER_PARTITION.key -> skip) {
            sql(s"INSERT OVERWRITE t PARTITION (p='$compact') SELECT 2L")
            checkAnswer(sql("SELECT * FROM t"), Row(2L, java.util.UUID.fromString(partitionId)))
          }
        }
        sql("INSERT INTO t PARTITION (p=NULL) SELECT 3L")
        checkAnswer(sql("SELECT i FROM t WHERE p IS NULL"), Row(3L))
        for (policy <- Seq("ANSI", "STRICT", "LEGACY")) {
          withSQLConf(SQLConf.STORE_ASSIGNMENT_POLICY.key -> policy) {
            intercept[AnalysisException] {
              sql(s"INSERT INTO t SELECT 4L, '$compact'")
            }
          }
        }
        sql("CREATE TABLE copy LIKE t USING csv")
        assert(spark.table("copy").schema("p").dataType == UuidType)
      }
    }
  }

  test("SPARK-62609: reject writes with only UUID partition columns") {
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.ALLOW_EMPTY_SCHEMAS_FOR_WRITES.key -> "false") {
      val df = sql(s"SELECT UUID '$partitionId' AS p")
      for (format <- Seq("csv", "parquet")) {
        withTempPath { path =>
          val error = intercept[AnalysisException] {
            df.write.partitionBy("p").format(format).save(path.getCanonicalPath)
          }
          assert(error.getCondition == "ALL_PARTITION_COLUMNS_NOT_ALLOWED", error)
          assert(!path.exists())
        }
      }
      withTempPath { path =>
        val error = intercept[AnalysisException] {
          df.selectExpr("struct() AS s", "p").write.partitionBy("p").parquet(path.getCanonicalPath)
        }
        assert(error.getCondition == "EMPTY_SCHEMA_NOT_SUPPORTED_FOR_DATASOURCE", error)
      }
    }
  }

  test("SPARK-62609: malformed static UUID partitions never write a null partition") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      withTable("t") {
        sql("CREATE TABLE t (i BIGINT, p UUID) USING parquet PARTITIONED BY (p)")
        for (policy <- Seq("ANSI", "STRICT", "LEGACY"); skip <- Seq("false", "true")) {
          withSQLConf(
              SQLConf.STORE_ASSIGNMENT_POLICY.key -> policy,
              SQLConf.SKIP_TYPE_VALIDATION_ON_ALTER_PARTITION.key -> skip) {
            val e = intercept[SparkRuntimeException] {
              sql("INSERT INTO t PARTITION (p='not-a-uuid') SELECT 1L")
            }
            assert(e.getCondition == "CAST_INVALID_INPUT", e)
            checkAnswer(sql("SHOW PARTITIONS t"), Nil)
            checkAnswer(sql("SELECT * FROM t"), Nil)
          }
        }
      }
    }
  }

  test("SPARK-62609: partition commands resolve compact UUIDs to the same catalog key") {
    val compact = "00112233445566778899AABBCCDDEEFF"
    for (skip <- Seq("false", "true")) {
      withSQLConf(
          SQLConf.UUID_TYPE_ENABLED.key -> "true",
          SQLConf.HIVE_MANAGE_FILESOURCE_PARTITIONS.key -> "true",
          SQLConf.SKIP_TYPE_VALIDATION_ON_ALTER_PARTITION.key -> skip) {
        withTable("t") {
          sql("CREATE TABLE t (i BIGINT, p UUID) USING parquet PARTITIONED BY (p)")
          sql(s"ALTER TABLE t ADD PARTITION (p='$compact')")
          checkAnswer(sql("SHOW PARTITIONS t"), Row(s"p=$partitionId"))
          checkAnswer(sql(s"SHOW PARTITIONS t PARTITION (p='$compact')"), Row(s"p=$partitionId"))
          sql(s"ALTER TABLE t DROP PARTITION (p='$compact')")
          checkAnswer(sql("SHOW PARTITIONS t"), Nil)
        }
      }
    }
  }

  test("SPARK-62609: ANALYZE compares a UUID partition with a typed value") {
    val compact = "00112233445566778899AABBCCDDEEFF"
    val catalog = spark.sessionState.catalog
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.LEGACY_PARSE_NULL_PARTITION_SPEC_AS_STRING_LITERAL.key -> "false",
        SQLConf.HIVE_MANAGE_FILESOURCE_PARTITIONS.key -> "true") {
      withTable("t") {
        sql("CREATE TABLE t (i BIGINT, p UUID) USING parquet PARTITIONED BY (p)")
        sql(s"INSERT INTO t VALUES (1L, UUID '$partitionId'), (2L, NULL)")
        sql(s"ANALYZE TABLE t PARTITION (p='$compact') COMPUTE STATISTICS")
        val part = catalog.getPartition(TableIdentifier("t"), Map("p" -> partitionId))
        assert(part.stats.flatMap(_.rowCount).contains(BigInt(1)))
        sql("ANALYZE TABLE t PARTITION (p=NULL) COMPUTE STATISTICS")
        val nullSpec = Map("p" -> ExternalCatalogUtils.DEFAULT_PARTITION_NAME)
        val nullPart = catalog.getPartition(TableIdentifier("t"), nullSpec)
        assert(nullPart.stats.flatMap(_.rowCount).contains(BigInt(1)))
      }
      withTable("t") {
        sql("CREATE TABLE t (i BIGINT, q STRING, p UUID) USING parquet PARTITIONED BY (q, p)")
        val other = "ffffffff-ffff-ffff-ffff-ffffffffffff"
        sql(s"""INSERT INTO t VALUES
               |(1L, 'a', UUID '$partitionId'), (2L, 'a', UUID '$partitionId'),
               |(3L, 'b', UUID '$partitionId'), (4L, 'a', UUID '$other')""".stripMargin)
        def stats(q: String, p: String): Option[CatalogStatistics] = {
          catalog.getPartition(TableIdentifier("t"), Map("q" -> q, "p" -> p)).stats
        }
        val otherString = stats("b", partitionId)
        val otherUuid = stats("a", other)
        sql(s"ANALYZE TABLE t PARTITION (q='a', p='$compact') COMPUTE STATISTICS")
        assert(stats("a", partitionId).flatMap(_.rowCount).contains(BigInt(2)))
        assert(stats("b", partitionId) == otherString)
        assert(stats("a", other) == otherUuid)
      }
    }
  }

  test("SPARK-62609: UUID partition parsing follows partition validation in both ANSI modes") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      withTempDir { dir =>
        val path = dir.getCanonicalPath
        val compact = "00112233445566778899AABBCCDDEEFF"
        spark.range(1).write.parquet(s"$path/p=$compact")
        val schema = new StructType().add("id", LongType).add("p", UuidType)
        def read: DataFrame = spark.read.schema(schema).parquet(path)
        checkAnswer(read, Row(0L, java.util.UUID.fromString(partitionId)))
        withSQLConf(
            SQLConf.UUID_TYPE_ENABLED.key -> "false",
            SQLConf.VALIDATE_PARTITION_COLUMNS.key -> "false") {
          checkError(
            exception = intercept[AnalysisException](read.collect()),
            condition = "UNSUPPORTED_UUID_TYPE")
        }
        spark.range(1, 2).write.parquet(s"$path/p=bad")
        for (ansi <- Seq("true", "false")) {
          withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
            withSQLConf(SQLConf.VALIDATE_PARTITION_COLUMNS.key -> "true") {
              checkError(
                exception = intercept[SparkRuntimeException](read.collect()),
                condition = "INVALID_PARTITION_VALUE",
                parameters = Map("value" -> "'bad'", "columnName" -> "`p`",
                  "dataType" -> "\"UUID\""))
            }
            withSQLConf(SQLConf.VALIDATE_PARTITION_COLUMNS.key -> "false") {
              checkAnswer(read, Seq(Row(0L, java.util.UUID.fromString(partitionId)), Row(1L, null)))
            }
          }
        }
      }
    }
  }

  test("SPARK-62609: dynamic overwrite by path replaces only matching directory names") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      withTempDir { dir =>
        val path = dir.getCanonicalPath
        val compact = "00112233445566778899AABBCCDDEEFF"
        spark.range(1).write.parquet(s"$path/p=$compact")
        spark.range(1, 2).write.parquet(s"$path/p=$partitionId")
        sql(s"SELECT 2L AS id, UUID '$partitionId' AS p").write.mode("overwrite")
          .option("partitionOverwriteMode", "dynamic").partitionBy("p").parquet(path)
        checkAnswer(spark.read.parquet(path), Seq(Row(0L, compact), Row(2L, partitionId)))
      }
    }
  }

  test("SPARK-62609: recovered UUID partitions keep their location under a canonical key") {
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.LEGACY_NON_IDENTIFIER_OUTPUT_CATALOG_NAME.key -> "false",
        SQLConf.HIVE_MANAGE_FILESOURCE_PARTITIONS.key -> "true") {
      withTempDir { dir =>
        withTable("recovered") {
          val compact = "00112233445566778899AABBCCDDEEFF"
          spark.range(1).write.parquet(s"${dir.getCanonicalPath}/p=$compact")
          sql(s"""CREATE TABLE recovered (id BIGINT, p UUID) USING parquet PARTITIONED BY (p)
                 |LOCATION '${dir.toURI}'""".stripMargin)
          sql("MSCK REPAIR TABLE recovered")
          checkAnswer(sql("SHOW PARTITIONS recovered"), Row(s"p=$partitionId"))
          sql("MSCK REPAIR TABLE recovered")
          checkAnswer(sql(s"SELECT id FROM recovered WHERE p = UUID '$partitionId'"), Row(0L))
          sql(s"INSERT OVERWRITE recovered PARTITION (p='$compact') SELECT 42L")
          checkAnswer(sql("SELECT id FROM recovered"), Row(42L))
          checkAnswer(spark.read.parquet(dir.getCanonicalPath).select("id"), Row(42L))
          spark.range(1).write.parquet(s"${dir.getCanonicalPath}/p=$partitionId")
          val repair = "MSCK REPAIR TABLE recovered"
          val recover = "ALTER TABLE recovered RECOVER PARTITIONS"
          val registered = dir.getCanonicalFile.toPath.resolve(s"p=$compact")
          val canonical = dir.getCanonicalFile.toPath.resolve(s"p=$partitionId")
          def checkConflict(cmd: String): Unit = {
            val error = intercept[AnalysisException](sql(cmd))
            assert(error.getCondition == "DUPLICATE_PARTITION_DIRECTORIES", error)
            val params = error.getMessageParameters
            assert(params.get("tableName") == "`spark_catalog`.`default`.`recovered`")
            assert(params.get("partitionSpec") == s"(`p` = '$partitionId')")
            assert(java.net.URI.create(params.get("firstPath")).getPath == registered.toString)
            assert(java.net.URI.create(params.get("secondPath")).getPath == canonical.toString)
          }
          checkConflict(repair)
          checkConflict(recover)
          // Consolidating into the second directory leaves a stale catalog location.
          registered.toFile.listFiles().filter(_.getName.endsWith(".parquet")).foreach { file =>
            Files.move(file.toPath, canonical.resolve(file.getName))
          }
          Utils.deleteRecursively(registered.toFile)
          checkConflict(repair)
          checkAnswer(sql("SHOW PARTITIONS recovered"), Row(s"p=$partitionId"))
          sql("MSCK REPAIR TABLE recovered SYNC PARTITIONS")
          checkAnswer(sql(s"SELECT id FROM recovered WHERE p = UUID '$partitionId'"),
            Seq(Row(0L), Row(42L)))
        }
      }
    }
  }

  test("SPARK-62609: repair checks registered locations only for UUID partitions") {
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.HIVE_MANAGE_FILESOURCE_PARTITIONS.key -> "true") {
      for (dt <- Seq("STRING", "UUID")) {
        withTempDir { root =>
          withTempDir { custom =>
            withTable("locations") {
              sql(s"""CREATE TABLE locations (id BIGINT, p $dt) USING parquet
                     |PARTITIONED BY (p) LOCATION '${root.toURI}'""".stripMargin)
              sql(s"""ALTER TABLE locations ADD PARTITION (p='$partitionId')
                     |LOCATION '${custom.toURI}'""".stripMargin)
              spark.range(1).write.parquet(s"${root.getCanonicalPath}/p=$partitionId")
              val repair = "MSCK REPAIR TABLE locations"
              if (dt == "UUID") {
                val error = intercept[AnalysisException](sql(repair))
                assert(error.getCondition == "DUPLICATE_PARTITION_DIRECTORIES", error)
              } else {
                sql(repair)
              }
              checkAnswer(sql("SHOW PARTITIONS locations"), Row(s"p=$partitionId"))
            }
          }
        }
      }
    }
  }

  test("SPARK-62609: repair canonicalizes only UUID keys in either partition order") {
    val compact = "00112233445566778899AABBCCDDEEFF"
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.HIVE_MANAGE_FILESOURCE_PARTITIONS.key -> "true") {
      for (keys <- Seq(Seq("q", "p"), Seq("p", "q"))) {
        withTempDir { dir =>
          withTable("recovered") {
            val path = keys.map(k => s"$k=$compact").mkString("/")
            spark.range(1).write.parquet(s"${dir.getCanonicalPath}/$path")
            sql(s"""CREATE TABLE recovered (id BIGINT, q STRING, p UUID) USING parquet
                   |PARTITIONED BY (${keys.mkString(", ")}) LOCATION '${dir.toURI}'""".stripMargin)
            sql("MSCK REPAIR TABLE recovered")
            val expected = Map("q" -> compact, "p" -> partitionId)
            checkAnswer(sql("SHOW PARTITIONS recovered"),
              Row(keys.map(k => s"$k=${expected(k)}").mkString("/")))
            checkAnswer(sql("SELECT q, p FROM recovered"),
              Row(compact, java.util.UUID.fromString(partitionId)))
          }
        }
      }
    }
  }

  test("SPARK-62609: recovered UUID partitions follow the directory validation policy") {
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.HIVE_MANAGE_FILESOURCE_PARTITIONS.key -> "true") {
      withTempDir { dir =>
        withTable("recovered") {
          spark.range(1).write.parquet(s"${dir.getCanonicalPath}/p=bad")
          sql(s"""CREATE TABLE recovered (id BIGINT, p UUID) USING parquet PARTITIONED BY (p)
                 |LOCATION '${dir.toURI}'""".stripMargin)
          sql("MSCK REPAIR TABLE recovered")
          for (ansi <- Seq("true", "false")) {
            withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
              withSQLConf(SQLConf.VALIDATE_PARTITION_COLUMNS.key -> "true") {
                checkError(
                  exception = intercept[SparkRuntimeException] {
                    sql("SELECT * FROM recovered").collect()
                  },
                  condition = "INVALID_PARTITION_VALUE",
                  parameters = Map("value" -> "'bad'", "columnName" -> "`p`",
                    "dataType" -> "\"UUID\""))
              }
              withSQLConf(SQLConf.VALIDATE_PARTITION_COLUMNS.key -> "false") {
                checkAnswer(sql("SELECT * FROM recovered"), Row(0L, null))
              }
            }
          }
        }
      }
    }
  }

  test("SPARK-62609: disabled UUID partitions fail before overwrite") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      spark.range(3).write.parquet(path)
      val df = withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
        sql(s"SELECT 3L AS id, UUID '$partitionId' AS p")
      }
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
        intercept[AnalysisException] {
          df.write.mode("overwrite").partitionBy("p").parquet(path)
        }
        checkAnswer(spark.read.parquet(path), spark.range(3).toDF())
      }
    }
  }

  test("SPARK-62609: a UUID partition does not enable UUID data in unsupported formats") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      withTempPath { dir =>
        val path = dir.getCanonicalPath
        spark.range(2).write.csv(path)
        val input = sql(s"SELECT UUID '$partitionId' AS p, CAST(NULL AS UUID) AS value")
        val error = intercept[AnalysisException] {
          input.write.mode("overwrite").partitionBy("p").csv(path)
        }
        assert(error.getCondition == "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE")
        checkAnswer(spark.read.csv(path), Seq(Row("0"), Row("1")))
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
