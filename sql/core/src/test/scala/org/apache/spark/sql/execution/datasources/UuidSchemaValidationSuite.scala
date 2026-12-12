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

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.execution.datasources.json.JsonFileFormat
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

class UuidSchemaValidationSuite extends SparkFunSuite with SQLHelper {

  test("SPARK-62609: file writes reject UUID schemas until value support is implemented") {
    val types = Seq(
      UuidType,
      ArrayType(UuidType),
      MapType(UuidType, StringType),
      MapType(StringType, UuidType),
      new StructType().add("id", UuidType))
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      for (format <- Seq("JSON", "CSV", "XML", "Parquet", "ORC"); dataType <- types) {
        checkError(
          exception = intercept[AnalysisException] {
            DataSource.validateSchema(format, new StructType().add("id", dataType), SQLConf.get)
          },
          condition = "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
          parameters = Map(
            "columnName" -> "`id`",
            "columnType" -> s""""${dataType.sql}"""",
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
}
