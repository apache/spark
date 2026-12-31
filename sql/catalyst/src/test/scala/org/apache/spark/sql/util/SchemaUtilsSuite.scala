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

package org.apache.spark.sql.util

import java.util.Locale

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.analysis._
import org.apache.spark.sql.types.{ArrayType, LongType, MapType, SqlObjectType, StructField, StructType}

class SchemaUtilsSuite extends SparkFunSuite {

  private def resolver(caseSensitiveAnalysis: Boolean): Resolver = {
    if (caseSensitiveAnalysis) {
      caseSensitiveResolution
    } else {
      caseInsensitiveResolution
    }
  }

  Seq((true, ("a", "a"), ("b", "b")), (false, ("a", "A"), ("b", "B"))).foreach {
      case (caseSensitive, (a0, a1), (b0, b1)) =>

    val testType = if (caseSensitive) "case-sensitive" else "case-insensitive"
    test(s"Check column name duplication in $testType cases") {
      def checkExceptionCases(schemaStr: String, duplicatedColumns: Seq[String]): Unit = {
          duplicatedColumns.sorted.map(c => s"`${c.toLowerCase(Locale.ROOT)}`").mkString(", ")
        val schema = StructType.fromDDL(schemaStr)
        checkError(
          exception = intercept[AnalysisException] {
            SchemaUtils.checkSchemaColumnNameDuplication(schema, caseSensitive)
          },
          condition = "COLUMN_ALREADY_EXISTS",
          parameters = Map("columnName" -> "`a`"))
        checkError(
          exception = intercept[AnalysisException] {
            SchemaUtils.checkColumnNameDuplication(schema.map(_.name), resolver(caseSensitive))
          },
          condition = "COLUMN_ALREADY_EXISTS",
          parameters = Map("columnName" -> "`a`"))
        checkError(
          exception = intercept[AnalysisException] {
            SchemaUtils.checkColumnNameDuplication(
              schema.map(_.name), caseSensitiveAnalysis = caseSensitive)
          },
          condition = "COLUMN_ALREADY_EXISTS",
          parameters = Map("columnName" -> "`a`"))
      }

      checkExceptionCases(s"$a0 INT, b INT, $a1 INT", a0 :: Nil)
      checkExceptionCases(s"$a0 INT, b INT, $a1 INT, $a0 INT", a0 :: Nil)
      checkExceptionCases(s"$a0 INT, $b0 INT, $a1 INT, $a0 INT, $b1 INT", b0 :: a0 :: Nil)
    }
  }

  test("Check no exception thrown for valid schemas") {
    def checkNoExceptionCases(schemaStr: String, caseSensitive: Boolean): Unit = {
      val schema = StructType.fromDDL(schemaStr)
      SchemaUtils.checkSchemaColumnNameDuplication(
        schema, caseSensitiveAnalysis = caseSensitive)
      SchemaUtils.checkColumnNameDuplication(
        schema.map(_.name), resolver(caseSensitive))
      SchemaUtils.checkColumnNameDuplication(
        schema.map(_.name), caseSensitiveAnalysis = caseSensitive)
    }

    checkNoExceptionCases("a INT, b INT, c INT", caseSensitive = true)
    checkNoExceptionCases("Aa INT, b INT, aA INT", caseSensitive = true)

    checkNoExceptionCases("a INT, b INT, c INT", caseSensitive = false)
  }

  test("SPARK-32431: duplicated fields in nested schemas") {
    val schemaA = new StructType()
      .add("LowerCase", LongType)
      .add("camelcase", LongType)
      .add("CamelCase", LongType)
    val schemaB = new StructType()
      .add("f1", LongType)
      .add("StructColumn1", schemaA)
    val schemaC = new StructType()
      .add("f2", LongType)
      .add("StructColumn2", schemaB)
    val schemaD = new StructType()
      .add("f3", ArrayType(schemaC))
    val schemaE = MapType(LongType, schemaD)
    val schemaF = MapType(schemaD, LongType)
    Seq(schemaA, schemaB, schemaC, schemaD, schemaE, schemaF).foreach { schema =>
      checkError(
        exception = intercept[AnalysisException] {
          SchemaUtils.checkSchemaColumnNameDuplication(schema)
        },
        condition = "COLUMN_ALREADY_EXISTS",
        parameters = Map("columnName" -> "`camelcase`"))
    }
  }

  test("SPARK-62156: duplicated attributes in nested OBJECT types") {
    val mixed = SqlObjectType(Array(StructField("a", LongType), StructField("A", LongType)))
    Seq(
      mixed,
      SqlObjectType(Array(StructField("o", mixed))),
      ArrayType(mixed),
      MapType(LongType, mixed),
      new StructType().add("o", mixed)).foreach { dataType =>
      SchemaUtils.checkSchemaColumnNameDuplication(dataType, caseSensitiveAnalysis = true)
      checkError(
        exception = intercept[AnalysisException] {
          SchemaUtils.checkSchemaColumnNameDuplication(dataType, caseSensitiveAnalysis = false)
        },
        condition = "OBJECT_DUPLICATE_ATTRIBUTE",
        parameters = Map(
          "attributeName" -> "`A`", "objectType" -> "\"OBJECT<a: BIGINT, A: BIGINT>\""))
    }
    // A STRUCT inside an OBJECT is checked like any other STRUCT.
    val struct = new StructType().add("a", LongType).add("A", LongType)
    checkError(
      exception = intercept[AnalysisException] {
        SchemaUtils.checkSchemaColumnNameDuplication(
          SqlObjectType(Array(StructField("s", struct))), caseSensitiveAnalysis = false)
      },
      condition = "COLUMN_ALREADY_EXISTS",
      parameters = Map("columnName" -> "`a`"))
  }
}
