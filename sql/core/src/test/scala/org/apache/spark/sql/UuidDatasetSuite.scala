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

package org.apache.spark.sql

import java.util.UUID

import scala.jdk.CollectionConverters._
import scala.util.Try

import org.apache.spark.{SPARK_DOC_ROOT, SparkRuntimeException, SparkUnsupportedOperationException}
import org.apache.spark.sql.catalyst.encoders.AgnosticEncoders
import org.apache.spark.sql.catalyst.expressions.{UuidAsStringTestUDT, UuidHolder}
import org.apache.spark.sql.execution.HiveResult
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._

case class UuidRecord(id: UUID, optional: Option[UUID], ids: Seq[UUID])

class UuidDatasetSuite extends QueryTest with SharedSparkSession {
  import testImplicits._

  // EncoderImplicits does not expose a UUID encoder while the type is in preview.
  private implicit val uuidEncoder: Encoder[UUID] = AgnosticEncoders.UuidEncoder

  private val value = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff")
  private val max = new UUID(-1L, -1L)

  test("typed UDFs use the column's UUID UDT when the preview is off") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
      assert(!UDTRegistration.exists(classOf[UUID].getName))
      val schema = new StructType().add("id", new UuidAsStringTestUDT)
      val df = spark.createDataFrame(Seq(Row(value), Row(max)).asJava, schema)
      val asText = functions.udf((id: UUID) => id.toString)
      checkAnswer(df.select(asText($"id")), Seq(Row(value.toString), Row(max.toString)))
    }
  }

  test("a product encoder probe can catch UnsupportedOperationException and use Kryo") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
      assert(!UDTRegistration.exists(classOf[UUID].getName))
      val encoder = try {
        Encoders.product[UuidHolder]
      } catch {
        case _: UnsupportedOperationException => Encoders.kryo[UuidHolder]
      }
      val records = Seq(UuidHolder(value), UuidHolder(max))
      assert(spark.createDataset(records)(encoder).collect().toSeq == records)
    }
  }

  test("a Try-based product encoder probe can fall back to Kryo when the UUID preview is off") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
      val probe = Try(Encoders.product[UuidHolder])
      checkError(
        exception = intercept[SparkUnsupportedOperationException](probe.get),
        condition = "ENCODER_NOT_FOUND",
        parameters = Map("typeName" -> "java.util.UUID", "docroot" -> SPARK_DOC_ROOT))
      val encoder = probe.getOrElse(Encoders.kryo[UuidHolder])
      val records = Seq(UuidHolder(value), UuidHolder(max))
      assert(spark.createDataset(records)(encoder).collect().toSeq == records)
    }
  }

  test("UUID datasets, products, options, collections, and external Rows round trip") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val values = Seq(value, max, null)
      val ds = values.toDS()
      assert(ds.schema == new StructType().add("value", UuidType))
      assert(ds.collect().toSeq == values)
      val records = Seq(
        UuidRecord(value, Some(max), values),
        UuidRecord(null, None, Seq.empty))
      val products = records.toDS()
      assert(products.schema("id").dataType == UuidType)
      assert(products.schema("optional").dataType == UuidType)
      assert(products.schema("ids").dataType == ArrayType(UuidType))
      assert(products.collect().toSeq == records)
      val rows = values.map(Row(_))
      val df = spark.createDataFrame(rows.asJava, ds.schema)
      checkAnswer(df, rows)
      assert(df.as[UUID].collect().toSeq == values)
      checkAnswer(spark.range(1).select(functions.lit(value)), Row(value))
      checkAnswer(spark.range(1).select(functions.typedLit(Seq(value, max))),
        Row(Seq(value, max)))
    }
  }

  test("UUID display, Row JSON, Hive output, and EXPLAIN use canonical text") {
    for (mode <- Seq("CODEGEN_ONLY", "NO_CODEGEN")) {
      withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.CODEGEN_FACTORY_MODE.key -> mode,
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> (mode == "CODEGEN_ONLY").toString) {
        val df = Seq(value).toDF("id")
        val shown = df.showString(10, truncate = 0)
        assert(shown.contains(value.toString), shown)
        val row = df.collect().head
        assert(row.json == s"""{"id":"$value"}""")
        assert(HiveResult.hiveResultString(df.queryExecution.executedPlan) ==
          Seq(value.toString))
        val literal = spark.range(1).select(functions.lit(value))
        assert(literal.queryExecution.explainString(
          org.apache.spark.sql.execution.ExplainMode.fromString("extended"))
          .contains(value.toString))
        val nested = Seq(UuidRecord(value, Some(max), Seq(value, null))).toDF()
        val json = nested.collect().head.json
        assert(json.contains(s""""id":"$value""""), json)
        assert(json.contains(s""""ids":["$value",null]"""), json)
        val hive = HiveResult.hiveResultString(nested.queryExecution.executedPlan).head
        assert(hive.contains(s"""["$value",null]"""), hive)
      }
    }
  }

  test("UUID expressions do not implicitly mix with STRING") {
    for (ansi <- Seq("true", "false")) {
      withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.ANSI_ENABLED.key -> ansi) {
        val df = Seq(value).toDF("id")
        Seq(
          "id = '00112233-4455-6677-8899-aabbccddeeff'",
          "id IN ('00112233-4455-6677-8899-aabbccddeeff')",
          "coalesce(id, 'x')",
          "array(id, 'x')",
          "concat(id, 'x')",
          "upper(id)").foreach { expression =>
          intercept[AnalysisException] { df.selectExpr(expression).collect() }
        }
        checkAnswer(df.selectExpr("cast(id as string)"), Row(value.toString))
      }
    }
  }

  test("cached UUID filters retain matching rows with batch pruning enabled") {
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.IN_MEMORY_PARTITION_PRUNING.key -> "true",
        SQLConf.OPTIMIZER_INSET_CONVERSION_THRESHOLD.key -> "10") {
      val df = Seq(value, max, null).toDF("id").cache()
      try {
        assert(df.count() == 3)
        val id = $"id"
        checkAnswer(df.filter(id === value), Row(value))
        checkAnswer(df.filter(id <=> value), Row(value))
        checkAnswer(df.filter(id >= max), Row(max))
        checkAnswer(df.filter(id <= value), Row(value))
        checkAnswer(df.filter(id.isin(value, new UUID(0L, 0L))), Row(value))
      } finally {
        df.unpersist()
      }
    }
  }

  test("Dataset.toJSON reports the UUID value type without rendering the byte array") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val df = Seq(value).toDF("id")
      Seq($"id", functions.struct($"id"), functions.array($"id"),
        functions.map(functions.lit("key"), $"id")).foreach { col =>
        val e = intercept[SparkRuntimeException] {
          df.select(col.as("v")).toJSON.collect()
        }
        checkError(
          exception = e,
          condition = "UNSUPPORTED_JSON_VALUE_TYPE",
          parameters = Map("dataType" -> "\"UUID\""))
        assert(!e.getMessage.contains("[B@"), e)
      }
      assert(df.select($"id".cast("string").as("v")).toJSON.collect().toSeq ==
        Seq(s"""{"v":"$value"}"""))
      assert(df.select(functions.lit(Array[Byte](1, 2)).as("v")).toJSON.collect().toSeq ==
        Seq("""{"v":"AQI="}"""))
    }
  }

  test("Dataset.toJSON fails for a UUID map key instead of naming it by a byte array") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val df = Seq(value).toDF("id")
      val e = intercept[SparkRuntimeException] {
        df.select(functions.map($"id", functions.lit(1)).as("m")).toJSON.collect()
      }
      checkError(
        exception = e,
        condition = "UNSUPPORTED_JSON_MAP_KEY_TYPE",
        parameters = Map("keyType" -> "\"UUID\""))
      assert(!e.getMessage.contains("[B@"), e)
      // BINARY keys and UUIDs cast to STRING keep their names.
      assert(df.select(functions.map($"id".cast("string"), functions.lit(1)).as("m"))
        .toJSON.collect().toSeq == Seq(s"""{"m":{"$value":1}}"""))
      assert(df.select(functions.map(functions.lit(Array[Byte](1, 2)), functions.lit(1)).as("m"))
        .toJSON.collect().toSeq == Seq("""{"m":{"AQI=":1}}"""))
    }
  }
}
