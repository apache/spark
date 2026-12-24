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

import org.apache.spark.sql.{AnalysisException, QueryTest, Row}
import org.apache.spark.sql.catalyst.{QualifiedTableName, TableIdentifier}
import org.apache.spark.sql.catalyst.catalog.{CatalogStorageFormat, CatalogTable, CatalogTableType}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{BinaryType, StructType, UuidType}

class ParquetUuidResolutionSuite extends QueryTest with SharedSparkSession {
  private val id = "00112233-4455-6677-8899-aabbccddeeff"
  private val preview = SQLConf.UUID_TYPE_ENABLED.key

  gridTest("an inferred catalog relation follows the UUID preview on new reads")(Seq(true, false)) {
    enabled =>
      withTempPath { dir =>
        withTable("src", "dst") {
          withSQLConf(preview -> "true") {
            sql(s"SELECT UUID '$id' AS id, X'01' AS raw").write.parquet(dir.getPath)
          }
          // Legacy data source tables have no stored schema. SQL DDL would infer and store it.
          val catalog = spark.sessionState.catalog
          catalog.createTable(CatalogTable(
            identifier = TableIdentifier("src", Some("default")),
            tableType = CatalogTableType.EXTERNAL,
            storage = CatalogStorageFormat.empty.copy(locationUri = Some(dir.toURI)),
            schema = new StructType(),
            provider = Some("parquet")), ignoreIfExists = false)
          withSQLConf(preview -> (!enabled).toString) {
            assert(spark.table("src").schema("id").dataType ==
              (if (enabled) BinaryType else UuidType))
          }
          withSQLConf(preview -> enabled.toString) {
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

  test("readStream checks an explicit UUID schema even before the first file arrives") {
    withTempDir { dir =>
      val schema = new StructType().add("id", UuidType)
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

  test("starting an already resolved UUID file stream rechecks the preview before checkpointing") {
    withTempDir { dir =>
      val stream = withSQLConf(preview -> "true") {
        spark.readStream.schema(new StructType().add("id", UuidType))
          .parquet(dir.getPath).selectExpr("id IS NOT NULL AS present")
      }
      withSQLConf(preview -> "false") {
        withTempPath { checkpoint =>
          checkError(
            exception = intercept[AnalysisException] {
              val query = stream.writeStream.format("noop")
                .option("checkpointLocation", checkpoint.getPath).start()
              query.stop()
            },
            condition = "UNSUPPORTED_UUID_TYPE")
          assert(!checkpoint.exists())
        }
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
