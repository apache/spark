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

package org.apache.spark.sql.types

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.expressions.{Literal, Uuid}
import org.apache.spark.sql.catalyst.parser.{CatalystSqlParser, ParseException}
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.catalyst.util.TypeUtils
import org.apache.spark.sql.internal.{DefaultSqlApiConf, SQLConf}

class UuidTypeSuite extends SparkFunSuite with SQLHelper {

  test("SPARK-62609: UUID schema identity and nested DDL and JSON round trips") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val uuid = CatalystSqlParser.parseDataType("UUID")
      assert(uuid eq UuidType)
      assert(DataTypes.UuidType eq UuidType)
      assert(uuid.asNullable eq UuidType)
      assert(uuid.isInstanceOf[AtomicType])
      assert(uuid.defaultSize == 16)
      assert(uuid.typeName == "uuid")
      assert(uuid.simpleString == "uuid")
      assert(uuid.catalogString == "uuid")
      assert(uuid.sql == "UUID")
      assert(uuid.json == "\"uuid\"")
      assert(CatalystSqlParser.parseDataType("uUiD") == uuid)
      assert(DataType.fromJson(uuid.json) == uuid)

      val schema = new StructType()
        .add("id", uuid)
        .add("ids", ArrayType(uuid, containsNull = false))
        .add("lookup", MapType(uuid, new StructType().add("id", uuid)))
      assert(DataType.fromJson(schema.json) == schema)
      // DDL does not preserve collection element nullability.
      assert(StructType.fromDDL(schema.toDDL) == schema.asNullable)
      assert(CatalystSqlParser.parseDataType(schema.catalogString) == schema.asNullable)
    }
  }

  test("SPARK-62609: UUID does not accept type parameters") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      Seq("UUID()", "UUID(16)", "UUID(1, 2)", "UUID(99999999999999999999)",
        "UUID COLLATE UTF8_BINARY").foreach { ddl =>
        intercept[ParseException] {
          CatalystSqlParser.parseDataType(ddl)
        }
      }
    }
  }

  test("SPARK-62609: UUID literals are non-null constants with canonical bytes and SQL") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val canonical = "UUID '00112233-4455-6677-8899-aabbccddeeff'"
      val expected = java.util.HexFormat.of().parseHex("00112233445566778899aabbccddeeff")
      Seq(canonical, "uUiD '00112233445566778899AaBbCcDdEeFf'").foreach { sql =>
        val expr = CatalystSqlParser.parseExpression(sql)
        assert(expr.isInstanceOf[Literal])
        assert(expr.dataType == UuidType && expr.foldable && !expr.nullable)
        assert(expr.eval().asInstanceOf[Array[Byte]].sameElements(expected))
        assert(expr.sql == canonical)
      }
    }
  }

  test("SPARK-62609: invalid bucket counts show the canonical UUID literal") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val transform = "bucket(UUID '00112233445566778899AABBCCDDEEFF', id)"
      val sql = s"CREATE TABLE t (id INT) USING parquet PARTITIONED BY ($transform)"
      val error = intercept[ParseException](CatalystSqlParser.parsePlan(sql))
      assert(error.getMessageParameters.get("describe") ==
        "UUID '00112233-4455-6677-8899-aabbccddeeff'")
      assert(error.getQueryContext.map(_.fragment()).toSeq == Seq(transform))
    }
  }

  test("SPARK-62609: UUID literals ignore only surrounding whitespace in both ANSI modes") {
    val uuid = "550e8400-e29b-41d4-a716-446655440000"
    val invalid = Seq("", uuid.dropRight(1), uuid + "0", uuid.dropRight(1) + "g",
      "   ", uuid.updated(7, ' '), uuid + 0xa0.toChar, s"{$uuid}", s"urn:uuid:$uuid",
      "550e8400-e29b41d4-a716446655440000",
      "550e-8400-e29b-41d4-a716-4466-5544-0000", "0011223344556677-8899aabbccddeeff")
    for (ansi <- Seq("true", "false")) {
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi, SQLConf.UUID_TYPE_ENABLED.key -> "true") {
        val padded = CatalystSqlParser.parseExpression(s"UUID ' $uuid '")
        assert(padded == CatalystSqlParser.parseExpression(s"UUID '${uuid.replace("-", "")}'"))
        invalid.foreach { value =>
          val sql = s"UUID '$value'"
          checkError(
            exception = intercept[ParseException](CatalystSqlParser.parseExpression(sql)),
            condition = "INVALID_TYPED_LITERAL",
            parameters = Map("valueType" -> "\"UUID\"", "value" -> s"'$value'"),
            context = ExpectedContext(fragment = sql, start = 0, stop = sql.length - 1))
        }
      }
    }
  }

  test("SPARK-62609: UUID remains an unsupported typed literal when the preview is off") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
      Seq("UUID '00112233445566778899aabbccddeeff'", "UUID 'bad'").foreach { sql =>
        checkError(
          exception = intercept[ParseException](CatalystSqlParser.parseExpression(sql)),
          condition = "UNSUPPORTED_TYPED_LITERAL",
          parameters = Map(
            "unsupportedType" -> "\"UUID\"",
            "supportedTypes" ->
              """"DATE", "TIMESTAMP_NTZ", "TIMESTAMP_LTZ", "TIMESTAMP", "INTERVAL", "X", "TIME""""),
          context = ExpectedContext(fragment = sql, start = 0, stop = sql.length - 1))
      }
    }
  }

  test("SPARK-62609: disabled UUID metadata remains decodable but fails type validation") {
    val uuidJson = "\"uuid\""
    val nestedJson =
      """{"type":"struct","fields":[{"name":"ids","type":{"type":"map","keyType":"uuid",
        |"valueType":{"type":"array","elementType":"uuid","containsNull":true},
        |"valueContainsNull":true},"nullable":true,"metadata":{}}]}""".stripMargin
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
      Seq(uuidJson, nestedJson).foreach { json =>
        val dataType = DataType.fromJson(json)
        assert(DataType.fromJson(dataType.json) == dataType)
        checkError(
          exception = intercept[AnalysisException] {
            TypeUtils.failUnsupportedDataType(dataType, SQLConf.get)
          },
          condition = "UNSUPPORTED_UUID_TYPE",
          parameters = Map.empty)
      }
      TypeUtils.failUnsupportedDataType(
        new StructType().add("id", StringType).add("raw", BinaryType), SQLConf.get)
    }
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      Seq(uuidJson, nestedJson).foreach { json =>
        TypeUtils.failUnsupportedDataType(DataType.fromJson(json), SQLConf.get)
      }
    }
  }

  test("SPARK-62609: UUID preview defaults to disabled") {
    val conf = new SQLConf
    assert(!conf.isUuidTypeEnabled)
    assert(SQLConf.UUID_TYPE_ENABLED.defaultValue.contains(false))
    assert(!DefaultSqlApiConf.isUuidTypeEnabled)
  }

  test("SPARK-62609: UUID DDL is gated recursively and uuid remains a non-reserved name") {
    for (enabled <- Seq("true", "false"); ansi <- Seq("true", "false")) {
      withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> enabled,
        SQLConf.ANSI_ENABLED.key -> ansi,
        SQLConf.ENFORCE_RESERVED_KEYWORDS.key -> "true") {
        assert(CatalystSqlParser.parseTableSchema("uuid STRING") ==
          new StructType().add("uuid", StringType))
        assert(CatalystSqlParser.parseExpression("uuid()").sql == "uuid()")
        assert(Uuid(Some(0L)).dataType == StringType)
        Seq("UUID", "ARRAY<UUID>", "MAP<UUID, STRING>", "STRUCT<id: UUID>").foreach { ddl =>
          if (enabled.toBoolean) {
            assert(CatalystSqlParser.parseDataType(ddl).existsRecursively(_ == UuidType))
          } else {
            checkError(
              exception = intercept[ParseException] {
                CatalystSqlParser.parseDataType(ddl)
              },
              condition = "UNSUPPORTED_UUID_TYPE",
              parameters = Map.empty)
          }
        }
      }
    }
  }
}
