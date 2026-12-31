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

package org.apache.spark.sql.catalyst.util

import org.apache.spark.{SparkException, SparkFunSuite}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, IsNull}
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.catalyst.plans.logical.Union
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

class StoredSqlTextSuite extends SparkFunSuite with SQLHelper {

  private val mixed =
    SqlObjectType(Array(StructField("a", IntegerType), StructField("A", IntegerType)))

  private def withCaseInsensitiveObjects(f: => Unit): Unit = {
    withSQLConf(
        SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
        SQLConf.CASE_SENSITIVE.key -> "false")(f)
  }

  test("SPARK-62156: stored text keeps the session settings and accepts OBJECT attributes") {
    withCaseInsensitiveObjects {
      val session = SQLConf.get
      Seq("OBJECT<a: INT, A: INT>", "array<object<a int, A int>>").foreach { text =>
        StoredSqlText.withStoredText {
          assert(SQLConf.get eq session)
          assert(!SQLConf.get.caseSensitiveAnalysis)
          assert(CatalystSqlParser.parseDataType(text).existsRecursively(_ == mixed))
        }
      }
      assert(SQLConf.get eq session)
      assert(!StoredSqlText.isParsingStoredText)
      // The flag is restored when a stored parse throws, and a nested call keeps the outer value.
      intercept[AnalysisException] {
        StoredSqlText.withStoredText(CatalystSqlParser.parseDataType("OBJECT<"))
      }
      assert(!StoredSqlText.isParsingStoredText)
      StoredSqlText.withStoredText {
        StoredSqlText.withStoredText(assert(StoredSqlText.isParsingStoredText))
        assert(StoredSqlText.isParsingStoredText)
      }
      assert(!StoredSqlText.isParsingStoredText)
      // Text that a user writes is still checked.
      val e = intercept[AnalysisException](CatalystSqlParser.parseDataType(mixed.sql))
      assert(e.getCondition === "OBJECT_DUPLICATE_ATTRIBUTE")
    }
  }

  test("SPARK-63482: the type string of a column can have an OBJECT when the type is disabled") {
    val rawType = SqlObjectType(Array(
      StructField("a", CharType(3)), StructField("l", ArrayType(mixed))))
    val metadata = new MetadataBuilder()
      .putString(CharVarcharUtils.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY, rawType.catalogString)
      .build()
    withSQLConf(
        SQLConf.OBJECT_TYPE_ENABLED.key -> "false",
        SQLConf.CASE_SENSITIVE.key -> "false") {
      assert(CharVarcharUtils.getRawType(metadata) === Some(rawType))
      assert(!StoredSqlText.isParsingColumnType)
      // All other text is still checked.
      Seq[(String => DataType)](
        CatalystSqlParser.parseDataType,
        text => StoredSqlText.withStoredText(CatalystSqlParser.parseDataType(text))
      ).foreach { parse =>
        val e = intercept[SparkException](parse("OBJECT<a: INT>"))
        assert(e.getCondition === "FEATURE_NOT_ENABLED")
      }
    }
  }

  test("SPARK-62156: restore CHAR/VARCHAR types with case-sensitive OBJECT attributes") {
    val rawType =
      SqlObjectType(Array(StructField("a", CharType(3)), StructField("A", IntegerType)))
    withCaseInsensitiveObjects {
      val schema = CharVarcharUtils.replaceCharVarcharWithStringInSchema(
        StructType(Seq(StructField("o", rawType))))
      assert(schema("o").metadata.getString(
        CharVarcharUtils.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY) === "object<a:char(3),A:int>")
      assert(CharVarcharUtils.getRawSchema(schema)("o").dataType === rawType)
      assert(CharVarcharUtils.getRawType(schema("o").metadata) === Some(rawType))
    }
  }

  test("SPARK-62159: restore CHAR/VARCHAR types next to other OBJECT attributes") {
    // The stored type string has no quotes around the names, and `timestamp` in it follows the
    // session's timestamp type.
    val withChar = SqlObjectType(Array(
      StructField("a b", CharType(3)), StructField("t", TimestampType)))
    val withoutChar = SqlObjectType(Array(
      StructField("a:b", IntegerType), StructField("t", TimestampType)))
    val schema = new StructType()
      .add("o", withChar)
      .add("s", new StructType().add("c", CharType(3)).add("o", withoutChar))
    withSQLConf(
        SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
        SQLConf.TIMESTAMP_TYPE.key -> "TIMESTAMP_NTZ") {
      val replaced = CharVarcharUtils.replaceCharVarcharWithStringInSchema(schema)
      assert(CharVarcharUtils.getRawSchema(replaced).map(_.dataType) === schema.map(_.dataType))
    }
  }

  test("SPARK-62156: widen the VARCHAR types of a union next to case-sensitive OBJECT attributes") {
    def output(length: Int): Seq[AttributeReference] = {
      val rawType = new StructType().add("v", VarcharType(length)).add("o", mixed)
      val metadata = new MetadataBuilder()
        .putString(CharVarcharUtils.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY, rawType.catalogString)
        .build()
      Seq(AttributeReference("c", CharVarcharUtils.replaceCharVarcharWithStringAlways(rawType),
        nullable = true, metadata)())
    }
    withCaseInsensitiveObjects {
      // Union merges VARCHAR types only when these are off.
      withSQLConf(
          SQLConf.LEGACY_UNION_VARCHAR_FIRST_CHILD_LENGTH.key -> "false",
          SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
          SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
        val merged = Union.mergeChildOutputs(Seq(output(3), output(5))).head
        assert(CharVarcharUtils.getRawTypeString(merged.metadata) ===
          Some("struct<v:varchar(5),o:object<a:int,A:int>>"))
      }
    }
  }

  test("SPARK-62156: read stored expressions with case-sensitive OBJECT attributes") {
    withCaseInsensitiveObjects {
      val text = s"CAST(NULL AS ${mixed.sql}) IS NULL"
      Seq(StoredExpressionText.parse(text), StoredExpressionText.parseWithSessionAnsi(text))
        .foreach {
          case IsNull(child) => assert(child.dataType === mixed)
          case other => fail(s"Unexpected expression: $other")
        }
    }
  }
}
