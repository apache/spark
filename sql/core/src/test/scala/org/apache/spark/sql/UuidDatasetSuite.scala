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

import java.nio.{ByteBuffer, ByteOrder}
import java.util.UUID

import scala.jdk.CollectionConverters._
import scala.util.Try

import org.apache.spark.{SPARK_DOC_ROOT, SparkRuntimeException, SparkUnsupportedOperationException}
import org.apache.spark.sql.api.java.UDF1
import org.apache.spark.sql.catalyst.encoders.AgnosticEncoders
import org.apache.spark.sql.catalyst.expressions.{UuidAsStringTestUDT, UuidHolder}
import org.apache.spark.sql.execution.HiveResult
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.StreamTest
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

case class UuidRecord(id: UUID, optional: Option[UUID], ids: Seq[UUID])

// The same UUID has different storage bytes in this UDT and in the native type.
class LittleEndianUuidTestUDT extends UserDefinedType[UUID] {
  override def sqlType: DataType = BinaryType
  override def userClass: Class[UUID] = classOf[UUID]
  override def serialize(id: UUID): Any =
    ByteBuffer.allocate(16).order(ByteOrder.LITTLE_ENDIAN)
      .putLong(id.getMostSignificantBits).putLong(id.getLeastSignificantBits).array()

  override def deserialize(datum: Any): UUID = {
    val data = ByteBuffer.wrap(datum.asInstanceOf[Array[Byte]]).order(ByteOrder.LITTLE_ENDIAN)
    new UUID(data.getLong(), data.getLong())
  }
}

// A UDT's declared class may be wider than the external values it returns.
class SerializableIdTestUDT extends UserDefinedType[java.io.Serializable] {
  override def sqlType: DataType = StringType
  override def userClass: Class[java.io.Serializable] = classOf[java.io.Serializable]
  override def serialize(id: java.io.Serializable): Any = UTF8String.fromString(id.toString)
  override def deserialize(datum: Any): UUID = UUID.fromString(datum.toString)
}

class UuidDatasetSuite extends StreamTest {
  import testImplicits._

  // EncoderImplicits does not expose a UUID encoder while the type is in preview.
  private implicit val uuidEncoder: Encoder[UUID] = AgnosticEncoders.UuidEncoder

  private val value = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff")
  private val max = new UUID(-1L, -1L)

  gridTest("UUID filter literals preserve a UDT's storage representation")(
      Seq("json" -> "string", "json" -> "binary", "csv" -> "string")) {
    case (format, storage) =>
      import org.apache.spark.sql.catalyst.expressions.Literal
      import org.apache.spark.sql.classic.ClassicConversions.column

      val udt = if (storage == "string") new UuidAsStringTestUDT else new LittleEndianUuidTestUDT
      val schema = new StructType().add("id", udt)
      val pushdown = if (format == "json") {
        SQLConf.JSON_FILTER_PUSHDOWN_ENABLED
      } else {
        SQLConf.CSV_FILTER_PUSHDOWN_ENABLED
      }
      withTempPath { path =>
        spark.createDataFrame(Seq(Row(value), Row(max)).asJava, schema)
          .write.format(format).save(path.getCanonicalPath)
        val id = column(Literal(udt.serialize(value), udt))
        for {
          v1 <- Seq(format, "")
          enabled <- Seq("false", "true")
          push <- Seq("false", "true")
        } {
          withSQLConf(
              SQLConf.UUID_TYPE_ENABLED.key -> enabled,
              SQLConf.USE_V1_SOURCE_LIST.key -> v1,
              pushdown.key -> push) {
            val df = spark.read.format(format).schema(schema).load(path.getCanonicalPath)
            checkAnswer(df.filter($"id" === id), Row(value))
            val other = column(Literal(udt.serialize(new UUID(1L, 2L)), udt))
            checkAnswer(df.filter($"id".isin(id, other)), Row(value))
          }
        }
      }
  }

  test("UUID filter literals use the external value even for a wider declared UDT class") {
    import org.apache.spark.sql.catalyst.expressions.Literal
    import org.apache.spark.sql.classic.ClassicConversions.column

    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "false",
        SQLConf.JSON_FILTER_PUSHDOWN_ENABLED.key -> "true",
        SQLConf.USE_V1_SOURCE_LIST.key -> "") {
      withTempPath { path =>
        Seq(s"""{"id":"$value"}""").toDS().write.text(path.getCanonicalPath)
        val udt = new SerializableIdTestUDT
        val df = spark.read.schema(new StructType().add("id", udt)).json(path.getCanonicalPath)
        val key = column(Literal(udt.serialize(value), udt))
        val other = column(Literal(udt.serialize(max), udt))
        checkAnswer(df.filter($"id" === key), Row(value))
        checkAnswer(df.filter($"id".isin(key, other)), Row(value))
      }
    }
  }

  test("UUID filter literals keep compound null checks ahead of malformed JSON fields") {
    withTempPath { path =>
      Seq(s"""{"id":"$value","n":1,"payload":"bad"}""").toDS().write.text(path.getCanonicalPath)
      val schema = new StructType().add("id", new UuidAsStringTestUDT)
        .add("n", IntegerType).add("payload", IntegerType)
      for (v1 <- Seq("json", "")) {
        withSQLConf(
            SQLConf.UUID_TYPE_ENABLED.key -> "false",
            SQLConf.JSON_FILTER_PUSHDOWN_ENABLED.key -> "true",
            SQLConf.USE_V1_SOURCE_LIST.key -> v1) {
          val df = spark.read.schema(schema).option("mode", "FAILFAST").json(path.getCanonicalPath)
          checkAnswer(df.filter($"id".isNull || $"n".isNull).select("payload"), Nil)
        }
      }
    }
  }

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

  private def testUuidUdf(name: String)(f: => Unit): Unit = {
    testWithWholeStageCodegenOnAndOff(name) { codegen =>
      val mode = if (codegen.toBoolean) "CODEGEN_ONLY" else "NO_CODEGEN"
      withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.CODEGEN_FACTORY_MODE.key -> mode)(f)
    }
  }

  testUuidUdf("registered Scala and Java scalar UDFs accept and return nullable UUIDs") {
    withUserDefinedFunction("scala_high" -> true, "java_low" -> true) {
      // Returning a UUID for null input distinguishes invocation from null propagation.
      val nullResultInput = max
      spark.udf.register("scala_high", (id: UUID) => {
        if (id == null) new UUID(1L, 0L)
        else if (id == nullResultInput) null
        else new UUID(id.getMostSignificantBits, 0L)
      })
      spark.udf.register("java_low", new UDF1[UUID, UUID] {
        override def call(id: UUID): UUID = {
          if (id == null) new UUID(0L, 1L)
          else if (id == nullResultInput) null
          else new UUID(0L, id.getLeastSignificantBits)
        }
      }, UuidType)
      val input = spark.createDataset(spark.sparkContext.parallelize(Seq(value, max, null)))
      val result = input.selectExpr("value", "scala_high(value)", "java_low(value)")
      assert(result.schema.map(_.dataType) == Seq(UuidType, UuidType, UuidType))
      checkAnswer(result, Seq(
        Row(value, UUID.fromString("00112233-4455-6677-0000-000000000000"),
          UUID.fromString("00000000-0000-0000-8899-aabbccddeeff")),
        Row(max, null, null),
        Row(null, new UUID(1L, 0L), new UUID(0L, 1L))))
    }
  }

  testUuidUdf("Scala and Java UDFs exchange nullable UUIDs through nested rows") {
    val pack = functions.udf((id: UUID) =>
      if (id == null) null else UuidRecord(id, None, Seq(null, id)))
    val swap = functions.udf(new UDF1[Row, UUID] {
      override def call(record: Row): UUID = {
        if (record == null) return new UUID(0L, 0L)
        val id = record.getList[UUID](2).get(1)
        new UUID(id.getLeastSignificantBits, id.getMostSignificantBits)
      }
    }, UuidType)
    val high = new UUID(Long.MinValue, 0L)
    val low = new UUID(0L, Long.MinValue)
    val input = spark.createDataset(spark.sparkContext.parallelize(Seq(high, low, null)))
    val nested = input.select(pack($"value").as("record"))
    val result = nested.select($"record", swap($"record").as("swapped"))
    assert(result.schema("record").dataType == Encoders.product[UuidRecord].schema)
    assert(result.schema("swapped").dataType == UuidType)
    checkAnswer(result, Seq(
      Row(Row(high, null, Seq(null, high)), low),
      Row(Row(low, null, Seq(null, low)), high),
      Row(null, new UUID(0L, 0L))))
  }

  test("a nested UUID UDF result requires the preview even for non-UUID inputs") {
    val ids = functions.udf(new UDF1[java.lang.Long, Array[UUID]] {
      override def call(n: java.lang.Long): Array[UUID] = Array(new UUID(0L, n), null)
    }, ArrayType(UuidType))
    // Even projecting just the length must validate the UDF's intermediate return type.
    def lengths: DataFrame = spark.range(1).select(functions.size(ids($"id")))
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      checkAnswer(spark.range(1).select(ids($"id")), Row(Seq(new UUID(0L, 0L), null)))
      checkAnswer(lengths, Row(2))
    }
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "false",
        SQLConf.DATA_FRAME_QUERY_CONTEXT_ENABLED.key -> "false") {
      checkError(
        exception = intercept[AnalysisException](lengths.queryExecution.assertAnalyzed()),
        condition = "UNSUPPORTED_UUID_TYPE")
    }
  }

  testUuidUdf("stateless streaming traverses UUID collections returned by a Scala UDF") {
    val stream = MemoryStream[UuidRecord](spark)
    val reverse = functions.udf((r: UuidRecord) => Seq(r.copy(ids = r.ids.reverse)))
    val records = stream.toDS().select(functions.inline(reverse(functions.struct($"*"))))
    val result = records.selectExpr("id", "posexplode(ids)")
    testStream(result)(
      AddData(stream, UuidRecord(value, None, Seq(value, null, max))),
      CheckAnswer(Row(value, 0, max), Row(value, 1, null), Row(value, 2, value)),
      AddData(stream, UuidRecord(null, Some(value), Seq(value))),
      CheckNewAnswer(Row(null, 0, value)))
  }

  testWithWholeStageCodegenOnAndOff(
      "UUID literal filters a UUID column in batch and streaming queries") { codegen =>
    val mode = if (codegen.toBoolean) "CODEGEN_ONLY" else "NO_CODEGEN"
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.CODEGEN_FACTORY_MODE.key -> mode) {
      val predicate = "id = UUID '00112233445566778899AABBCCDDEEFF'"
      val other = UUID.fromString("00112233-4455-6677-8899-aabbccddeefe")
      // Use an RDD so the optimizer cannot evaluate the filter on a LocalRelation.
      val input = spark.sparkContext.parallelize(Seq(value, other, null))
      val batch = spark.createDataset(input).toDF("id")
      checkAnswer(batch.filter(predicate), Row(value))

      val stream = MemoryStream[UUID](spark)
      testStream(stream.toDS().toDF("id").filter(predicate))(
        AddData(stream, value, other, null),
        CheckAnswer(Row(value)))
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

  test("UUID casts evaluate nonconstant input in interpreted and generated plans") {
    for (codegen <- Seq(true, false)) {
      withSQLConf(
          SQLConf.UUID_TYPE_ENABLED.key -> "true",
          SQLConf.CODEGEN_FACTORY_MODE.key -> (if (codegen) "CODEGEN_ONLY" else "NO_CODEGEN"),
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString) {
        val input = spark.range(4).selectExpr(
          s"CASE id WHEN 0 THEN '$value' WHEN 1 THEN 'bad' WHEN 2 THEN '$max' END AS s")
        val expected = Seq(Row(value, value.toString), Row(null, null), Row(max, max.toString),
          Row(null, null))
        checkAnswer(input.selectExpr("try_cast(s as uuid) AS u", "cast(u as string)"), expected)
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
          checkAnswer(input.selectExpr("cast(s as uuid) AS u", "cast(u as string)"), expected)
        }
      }
    }
  }

  test("SPARK-62609: UUID casts ignore CHAR padding even when read as STRING") {
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
        SQLConf.ANSI_ENABLED.key -> "true") {
      withTable("uuid_char_input") {
        sql("CREATE TABLE uuid_char_input (c CHAR(40)) USING parquet")
        sql(s"INSERT INTO uuid_char_input VALUES ('$value')")
        checkAnswer(sql("SELECT typeof(c), length(c) FROM uuid_char_input"), Row("string", 40))
        val query = "SELECT CAST(c AS UUID), TRY_CAST(c AS UUID) FROM uuid_char_input"
        checkAnswer(sql(query), Row(value, value))
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
          checkAnswer(sql(query), Row(value, value))
        }
        for (setting <- Seq(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS,
            SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO)) {
          withSQLConf(setting.key -> "true") {
            checkAnswer(sql(query), Row(value, value))
            checkAnswer(sql(s"SELECT TRY_CAST(UUID '$value' AS VARCHAR(35)), " +
              s"length(CAST(UUID '$value' AS CHAR(40)))"), Row(null, 40))
          }
        }
      }
    }
  }

  testWithWholeStageCodegenOnAndOff(
      "SPARK-62609: malformed CHAR to UUID reports the original value and cast") { codegen =>
    val mode = if (codegen.toBoolean) "CODEGEN_ONLY" else "NO_CODEGEN"
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true",
        SQLConf.CODEGEN_FACTORY_MODE.key -> mode) {
      withTable("uuid_bad_char") {
        sql("CREATE TABLE uuid_bad_char (c CHAR(40)) USING parquet")
        sql("INSERT INTO uuid_bad_char VALUES ('bad')")
        checkError(
          exception = intercept[SparkRuntimeException] {
            sql("SELECT CAST(c AS UUID) FROM uuid_bad_char").collect()
          },
          condition = "CAST_INVALID_INPUT",
          parameters = Map(
            "expression" -> s"'${"bad".padTo(40, ' ')}'",
            "sourceType" -> "\"CHAR(40)\"",
            "targetType" -> "\"UUID\"",
            "ansiConfig" -> "\"spark.sql.ansi.enabled\""),
          context = ExpectedContext(fragment = "CAST(c AS UUID)", start = 7, stop = 21))
      }
    }
  }

  test("SPARK-62609: nested UUID casts handle invalid elements and empty maps") {
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      for (ansi <- Seq("true", "false")) {
        withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
          checkAnswer(sql("SELECT CAST(CAST(map() AS MAP<UUID, INT>) AS MAP<CHAR(35), INT>)"),
            Row(Map.empty[String, Int]))
          checkAnswer(sql(
            s"""SELECT CAST(array('$value') AS ARRAY<UUID>),
               |       TRY_CAST(array('$value', 'bad') AS ARRAY<UUID>),
               |       TRY_CAST(map(1, '$value', 2, 'bad') AS MAP<INT, UUID>),
               |       TRY_CAST(array(UUID '$value') AS ARRAY<VARCHAR(35)>)""".stripMargin),
            Row(Seq(value), Seq(value, null), Map(1 -> value, 2 -> null), Seq(null)))
        }
      }
    }
  }

  private def checkUuidAssignmentError(query: String): Unit = {
    val e = intercept[AnalysisException] { sql(query).collect() }
    assert(e.getCondition == "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION", e.getMessage)
  }

  test("SPARK-62609: SQL function arguments, defaults and returns need explicit UUID casts") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      withUserDefinedFunction("uuid_id" -> true, "text_id" -> true, "bad_uuid" -> true) {
        sql("CREATE TEMPORARY FUNCTION uuid_id(x UUID) RETURNS UUID RETURN x")
        sql("CREATE TEMPORARY FUNCTION text_id(x STRING) RETURNS STRING RETURN x")
        for (ansi <- Seq("true", "false")) {
          withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
            checkUuidAssignmentError(s"SELECT uuid_id('$value')")
            checkUuidAssignmentError(s"SELECT text_id(UUID '$value')")
            checkUuidAssignmentError("CREATE TEMPORARY FUNCTION bad_uuid() " +
              s"RETURNS UUID RETURN '$value'")
            checkUuidAssignmentError("CREATE TEMPORARY FUNCTION bad_uuid(x UUID DEFAULT " +
              s"'$value') RETURNS UUID RETURN x")
            checkAnswer(sql(s"SELECT uuid_id(CAST('$value' AS UUID))"), Row(value))
          }
        }
      }
    }
  }

  test("SPARK-62609: SQL table function arguments and results need explicit UUID casts") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      withUserDefinedFunction("uuid_rows" -> true, "uuid_result" -> true) {
        sql("CREATE TEMPORARY FUNCTION uuid_rows(x UUID, n INT) " +
          "RETURNS TABLE(id UUID, num INT) RETURN SELECT x, n")
        checkUuidAssignmentError(s"SELECT * FROM uuid_rows('$value', 1)")
        checkAnswer(sql(s"SELECT * FROM uuid_rows(UUID '$value', '42')"), Row(value, 42))
        sql("CREATE TEMPORARY FUNCTION uuid_result() RETURNS TABLE(id UUID) " +
          s"RETURN SELECT '$value'")
        checkUuidAssignmentError("SELECT * FROM uuid_result()")
      }
    }
  }

  test("variable assignments require explicit UUID conversions") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      for ((target, input) <- Seq(("UUID", s"'$value'"), ("STRING", s"UUID '$value'"))) {
        try {
          checkUuidAssignmentError(s"DECLARE uuid_var $target DEFAULT $input")
          sql(s"DECLARE uuid_var $target")
          checkUuidAssignmentError(s"SET VAR uuid_var = $input")
          sql(s"SET VAR uuid_var = CAST($input AS $target)")
          checkAnswer(sql("SELECT CAST(uuid_var AS STRING)"), Row(value.toString))
        } finally {
          sql("DROP TEMPORARY VARIABLE IF EXISTS uuid_var")
        }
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
          s"id BETWEEN '$value' AND '$max'",
          "if(true, id, 'x')",
          "coalesce(id, 'x')",
          "array(id, 'x')",
          s"array_contains(array(id), '$value')",
          "length(id)",
          "concat(id, 'x')",
          "upper(id)").foreach { expression =>
          intercept[AnalysisException] { df.selectExpr(expression).collect() }
        }
        checkAnswer(df.selectExpr("cast(id as string)"), Row(value.toString))
        intercept[AnalysisException] { df.union(Seq(value.toString).toDF("id")).collect() }
        val pivotError = intercept[AnalysisException] {
          df.groupBy().pivot("id", Seq(value.toString)).count().collect()
        }
        assert(pivotError.getCondition == "PIVOT_VALUE_DATA_TYPE_MISMATCH")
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

  test("Dataset.toJSON renders UUID values as canonical strings") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val df = Seq(value).toDF("id")
      val json = df.select($"id", functions.struct($"id").as("s"),
        functions.array($"id").as("a"), functions.map(functions.lit("k"), $"id").as("m"))
      assert(json.toJSON.collect().toSeq == Seq(
        s"""{"id":"$value","s":{"id":"$value"},"a":["$value"],"m":{"k":"$value"}}"""))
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
