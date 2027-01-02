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

import java.io.File
import java.sql.{Date, Timestamp}
import java.time.LocalDateTime

import org.apache.spark.SparkThrowable
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.variant.VariantExpressionEvalUtils
import org.apache.spark.sql.catalyst.util.DateTimeConstants._
import org.apache.spark.sql.catalyst.util.DateTimeUtils._
import org.apache.spark.sql.execution.datasources.{LogicalRelation, VariantMetadata}
import org.apache.spark.sql.execution.datasources.parquet.{ParquetTest, SparkShreddingUtils}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.types.variant._
import org.apache.spark.unsafe.types.{UTF8String, VariantVal}

class VariantShreddingSuite extends SharedSparkSession with ParquetTest {
  def parseJson(s: String): VariantVal = {
    val v = VariantBuilder.parseJson(s, false)
    new VariantVal(v.getValue, v.getMetadata)
  }

  // Make a variant value binary by parsing a JSON string.
  def value(s: String): Array[Byte] = VariantBuilder.parseJson(s, false).getValue

  // Make a variant metadata binary that includes a set of keys.
  def metadata(keys: Seq[String]): Array[Byte] = {
    val builder = new VariantBuilder(false)
    keys.foreach(builder.addKey)
    builder.result().getMetadata
  }

  // Build a shredded variant value binary. Its IDs refer to the metadata built from `metadataKeys`,
  // which can include more keys than the JSON string contains.
  def shreddedValue(s: String, metadataKeys: Seq[String]): Array[Byte] = {
    val builder = new VariantBuilder(false)
    metadataKeys.foreach(builder.addKey)
    builder.appendVariant(VariantBuilder.parseJson(s, false))
    builder.result().getValue
  }

  // Given an expected schema of a Variant value, return a write schema with a single column `v`
  // with the corresponding shredding schema.
  def writeSchema(schema: DataType): StructType =
    StructType(Array(StructField("v", SparkShreddingUtils.variantShreddingSchema(schema))))

  def withPushConfigs(pushConfigs: Seq[Boolean] = Seq(true, false))(fn: => Unit): Unit = {
    for (push <- pushConfigs) {
      withSQLConf(SQLConf.PUSH_VARIANT_INTO_SCAN.key -> push.toString) {
        fn
      }
    }
  }

  def isPushEnabled: Boolean = SQLConf.get.getConf(SQLConf.PUSH_VARIANT_INTO_SCAN)

  def testWithTempPath(name: String)(block: File => Unit): Unit = test(name) {
    withSQLConf(SQLConf.VARIANT_ALLOW_READING_SHREDDED.key-> "true") {
      withPushConfigs() {
        withTempPath { path =>
          block(path)
        }
      }
    }
  }

  def writeRows(path: File, schema: StructType, rows: Row*): Unit =
    spark.createDataFrame(spark.sparkContext.parallelize(rows.map(Row(_)), numSlices = 1), schema)
      .write.mode("overwrite").parquet(path.getAbsolutePath)

  def writeRows(path: File, schema: String, rows: Row*): Unit =
    writeRows(path, StructType.fromDDL(schema), rows: _*)

  def read(path: File): DataFrame =
    spark.read.schema("v variant").parquet(path.getAbsolutePath)

  def checkExpr(path: File, expr: String, expected: Any*): Unit = withAllParquetReaders {
    checkAnswer(read(path).selectExpr(expr), expected.map(Row(_)))
  }

  def checkException(path: File, expr: String, msg: String): Unit = withAllParquetReaders {
    val ex = intercept[Exception with SparkThrowable] {
      read(path).selectExpr(expr).collect()
    }
    // When reading with the parquet-mr reader, the expected message can be nested in
    // `ex.getCause.getCause`.
    assert(ex.getMessage.contains(msg) || ex.getCause.getMessage.contains(msg)
      || ex.getCause.getCause.getMessage.contains(msg))
  }

  // Read `variantPath` as a string in the scan, as a requested variant field. A path with several
  // `[*]` is not pushed into the scan, so this is how the readers see one.
  def checkScanField(path: File, variantPath: String, expected: String*): Unit =
    withAllParquetReaders {
      val field = StructField("0", StringType,
        metadata = VariantMetadata(variantPath, failOnError = true, "UTC").toMetadata)
      val schema = StructType(Seq(StructField("v", StructType(Seq(field)))))
      checkAnswer(
        spark.read.schema(schema).parquet(path.getAbsolutePath).selectExpr("v.`0`"),
        expected.map(Row(_)))
    }

  // Whether the scan reads a map out of the variant for `expr`, as it does when the extraction to a
  // map is pushed into it.
  def readsMapInScan(path: File, expr: String): Boolean =
    read(path).selectExpr(expr).queryExecution.optimizedPlan.collectFirst {
      case r: LogicalRelation => r.output.exists(_.dataType match {
        case s: StructType if VariantMetadata.isVariantStruct(s) =>
          s.fields.exists(_.dataType.isInstanceOf[MapType])
        case _ => false
      })
    }.contains(true)

  testWithTempPath("scalar types rebuild") { path =>
    val scalarTypes = Array(
      BooleanType, ByteType, ShortType, IntegerType, LongType, FloatType, DoubleType,
      TimestampType, TimestampNTZType, DateType,
      StringType, BinaryType,
      DecimalType(9, 3), DecimalType(18, 6), DecimalType(22, 9))
    val schema = StructType(scalarTypes.zipWithIndex.map { case (t, i) =>
      StructField(i.toString, t)
    })

    val values = Seq[Any](
      true, 1.toByte, 2.toShort, 3, 4L, 5.5F, 6.6,
      new Timestamp(7), LocalDateTime.of(1, 1, 1, 0, 0, 8, 0), new Date(9),
      "str10", Array[Byte](11),
      Decimal("12.12"), Decimal("13.13"), Decimal("14.14")).map(Row(null, _))
    val row = Row(metadata(scalarTypes.indices.map(_.toString)), null, Row.fromSeq(values))

    writeRows(path, writeSchema(schema), row)
    for (tz <- Seq("Etc/UTC", "America/Los_Angeles")) {
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> tz) {
        val timestamp = if (tz == "Etc/UTC") {
          "1970-01-01 00:00:00.007+00:00"
        } else {
          "1969-12-31 16:00:00.007-08:00"
        }
        checkExpr(path, "to_json(v)",
          """{"0":true,"1":1,"10":"str10","11":"Cw==","12":12.12,"13":13.13,"14":14.14,""" +
            s""""2":2,"3":3,"4":4,"5":5.5,"6":6.6,"7":"$timestamp",""" +
            """"8":"0001-01-01 00:00:08","9":"1969-12-31"}""")
        checkExpr(path, "variant_get(v, '$.0', 'int')", 1)
        checkExpr(path, "variant_get(v, '$.2', 'boolean')", true)
        checkExpr(path, "variant_get(v, '$.6', 'float')", 6.6F)
        checkExpr(path, "variant_get(v, '$.11', 'string')", new String(Array[Byte](11)))
        checkExpr(path, "variant_get(v, '$.14', 'decimal(9, 1)')", BigDecimal("14.1"))
      }
    }
  }

  testWithTempPath("object rebuild") { path =>
    writeRows(path, writeSchema(StructType.fromDDL("b int, d int")),
      Row(metadata(Seq("b", "d")), null, Row(Row(null, 1), Row(null, null))),
      Row(metadata(Seq("b", "d")), null, Row(Row(null, 1), Row(value("null"), null))),
      Row(metadata(Seq("a", "b", "c", "d")),
        shreddedValue("""{"a": 1, "c": 3}""", Seq("a", "b", "c", "d")),
        Row(Row(null, 2), Row(value("4"), null))),
      Row(metadata(Nil), value("null"), null),
      null)
    checkExpr(path, "to_json(v)", """{"b":1}""", """{"b":1,"d":null}""",
      """{"a":1,"b":2,"c":3,"d":4}""", "null", null)
    checkExpr(path, "variant_get(v, '$.b', 'string')", "1", "1", "2", null, null)
    checkExpr(path, "variant_get(v, '$.d', 'string')", null, null, "4", null, null)
  }

  testWithTempPath("array rebuild") { path =>
    writeRows(path, writeSchema(ArrayType(IntegerType)),
      Row(metadata(Nil), null, Array(Row(null, 1), Row(null, 2), Row(value("3"), null))),
      Row(metadata(Seq("a", "b")), null, Array(
        Row(shreddedValue("""{"a": 1}""", Seq("a", "b")), null),
        Row(shreddedValue("""{"b": 2}""", Seq("a", "b")), null))),
      Row(metadata(Seq("a", "b")), value("""{"a": 1, "b": 2}"""), null))
    checkExpr(path, "to_json(v)", """[1,2,3]""", """[{"a":1},{"b":2}]""", """{"a":1,"b":2}""")
    checkExpr(path, "variant_get(v, '$[2]', 'int')", 3, null, null)
    checkExpr(path, "variant_get(v, '$[1].b', 'int')", null, 2, null)
    checkExpr(path, "variant_get(v, '$.a', 'long')", null, null, 1L)
  }

  testWithTempPath("malformed input") { path =>
    // Top-level variant must not be missing.
    writeRows(path, writeSchema(IntegerType), Row(metadata(Nil), null, null))
    checkException(path, "v", "MALFORMED_VARIANT")

    // Array-element variant must not be missing.
    writeRows(path, writeSchema(ArrayType(IntegerType)),
      Row(metadata(Nil), null, Array(Row(null, null))))
    checkException(path, "v", "MALFORMED_VARIANT")
    checkException(path, "variant_get(v, '$[0]')", "MALFORMED_VARIANT")
    checkException(path, "variant_get(v, '$[*]')", "MALFORMED_VARIANT")

    // Shredded field must not be null.
    // Construct the schema manually, because SparkShreddingUtils.variantShreddingSchema will make
    // `a` non-nullable, which would prevent us from writing the file.
    val schema = StructType(Seq(StructField("v", StructType(Seq(
      StructField("metadata", BinaryType),
      StructField("value", BinaryType),
      StructField("typed_value", StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("value", BinaryType),
          StructField("typed_value", BinaryType))))))))))))
    writeRows(path, schema, Row(metadata(Seq("a")), null, Row(null)))
    checkException(path, "v", "MALFORMED_VARIANT")
    checkException(path, "variant_get(v, '$.a')", "MALFORMED_VARIANT")

    // `value` must not contain any shredded field.
    writeRows(path, writeSchema(StructType.fromDDL("a int")),
      Row(metadata(Seq("a")), value("""{"a": 1}"""), Row(Row(null, null))))
    checkException(path, "v", "MALFORMED_VARIANT")
    checkException(path, "cast(v as map<string, int>)", "MALFORMED_VARIANT")
    if (isPushEnabled) {
      checkExpr(path, "cast(v as struct<a int>)", Row(null))
      checkExpr(path, "variant_get(v, '$.a', 'int')", null)
    } else {
      checkException(path, "cast(v as struct<a int>)", "MALFORMED_VARIANT")
      checkException(path, "variant_get(v, '$.a', 'int')", "MALFORMED_VARIANT")
    }

    // Scalar reader reads from `typed_value` if both `value` and `typed_value` are not null.
    // Cast from `value` succeeds, cast from `typed_value` fails.
    writeRows(path, "v struct<metadata binary, value binary, typed_value string>",
      Row(metadata(Nil), value("1"), "invalid"))
    checkException(path, "cast(v as int)", "INVALID_VARIANT_CAST")
    checkExpr(path, "try_cast(v as int)", null)

    // Cast from `value` fails, cast from `typed_value` succeeds.
    writeRows(path, "v struct<metadata binary, value binary, typed_value string>",
      Row(metadata(Nil), value("\"invalid\""), "1"))
    checkExpr(path, "cast(v as int)", 1)
    checkExpr(path, "try_cast(v as int)", 1)
  }

  testWithTempPath("extract from shredded object") { path =>
    val keys1 = Seq("a", "b", "c", "d")
    val keys2 = Seq("a", "b", "c", "e", "f")
    writeRows(path, "v struct<metadata binary, value binary, typed_value struct<" +
      "a struct<value binary, typed_value int>, b struct<value binary>," +
      "c struct<typed_value decimal(20, 10)>>>",
      // {"a":1,"b":"2","c":3.3,"d":4.4}, d is in the left over value.
      Row(metadata(keys1), shreddedValue("""{"d": 4.4}""", keys1),
        Row(Row(null, 1), Row(value("\"2\"")), Row(Decimal("3.3")))),
      // {"a":5.4,"b":-6,"e":{"f":[true]}}, e is in the left over value.
      Row(metadata(keys2), shreddedValue("""{"e": {"f": [true]}}""", keys2),
        Row(Row(value("5.4"), null), Row(value("-6")), Row(null))),
      // [{"a":1}], the unshredded array at the top-level is put into `value` as a whole.
      Row(metadata(Seq("a")), value("""[{"a": 1}]"""), null))

    checkAnswer(read(path).selectExpr("variant_get(v, '$.a', 'int')",
      "variant_get(v, '$.b', 'long')", "variant_get(v, '$.c', 'double')",
      "variant_get(v, '$.d', 'decimal(9, 4)')"),
      Seq(Row(1, 2L, 3.3, BigDecimal("4.4")), Row(5, -6L, null, null), Row(null, null, null, null)))
    checkExpr(path, "variant_get(v, '$.e.f[0]', 'boolean')", null, true, null)
    checkExpr(path, "variant_get(v, '$[0].a', 'boolean')", null, null, true)
    checkExpr(path, "try_cast(v as struct<a float, e variant>)",
      Row(1.0F, null), Row(5.4F, parseJson("""{"f": [true]}""")), null)

    // String "2" cannot be cast into boolean.
    checkException(path, "variant_get(v, '$.b', 'boolean')", "INVALID_VARIANT_CAST")
    // Decimal cannot be cast into date.
    checkException(path, "variant_get(v, '$.c', 'date')", "INVALID_VARIANT_CAST")
    // The value of `c` doesn't fit into `decimal(1, 1)`.
    checkException(path, "variant_get(v, '$.c', 'decimal(1, 1)')", "INVALID_VARIANT_CAST")
    checkExpr(path, "try_variant_get(v, '$.b', 'boolean')", null, true, null)
    // Scalar cannot be cast into struct.
    checkException(path, "variant_get(v, '$.a', 'struct<a int>')", "INVALID_VARIANT_CAST")
    checkExpr(path, "try_variant_get(v, '$.a', 'struct<a int>')", null, null, null)

    checkExpr(path, "try_cast(v as map<string, double>)",
      Map("a" -> 1.0, "b" -> 2.0, "c" -> 3.3, "d" -> 4.4),
      Map("a" -> 5.4, "b" -> -6.0, "e" -> null), null)
    checkExpr(path, "try_cast(v as array<string>)", null, null, Seq("""{"a":1}"""))

    val strings = Seq("""{"a":1,"b":"2","c":3.3,"d":4.4}""",
      """{"a":5.4,"b":-6,"e":{"f":[true]}}""", """[{"a":1}]""")
    checkExpr(path, "cast(v as string)", strings: _*)
    checkExpr(path, "v",
      VariantExpressionEvalUtils.castToVariant(
        InternalRow(1, UTF8String.fromString("2"), Decimal("3.3000000000"), Decimal("4.4")),
        StructType.fromDDL("a int, b string, c decimal(20, 10), d decimal(2, 1)")
      ),
      parseJson(strings(1)),
      parseJson(strings(2))
    )
  }

  testWithTempPath("extract from shredded array") { path =>
    val keys = Seq("a", "b")
    writeRows(path, "v struct<metadata binary, value binary, typed_value array<" +
      "struct<value binary, typed_value struct<a struct<value binary, typed_value string>>>>>",
      // [{"a":"2000-01-01"},{"a":"1000-01-01","b":[7]}], b is in the left over value.
      Row(metadata(keys), null, Array(
        Row(null, Row(Row(null, "2000-01-01"))),
        Row(shreddedValue("""{"b": [7]}""", keys), Row(Row(null, "1000-01-01"))))),
      // [null,{"a":null},{"a":"null"},{}]
      Row(metadata(keys), null, Array(
        Row(value("null"), null),
        Row(null, Row(Row(value("null"), null))),
        Row(null, Row(Row(null, "null"))),
        Row(null, Row(Row(null, null))))))

    val date1 = Date.valueOf("2000-01-01")
    val date2 = Date.valueOf("1000-01-01")
    checkExpr(path, "variant_get(v, '$[0].a', 'date')", date1, null)
    // try_cast succeeds.
    checkExpr(path, "try_variant_get(v, '$[1].a', 'date')", date2, null)
    // The first array returns null because of out-of-bound index.
    // The second array returns "null".
    checkExpr(path, "variant_get(v, '$[2].a', 'string')", null, "null")
    // Return null because of invalid cast.
    checkExpr(path, "try_variant_get(v, '$[1].a', 'int')", null, null)

    checkExpr(path, "variant_get(v, '$[0].b[0]', 'int')", null, null)
    checkExpr(path, "variant_get(v, '$[1].b[0]', 'int')", 7, null)
    // Validate timestamp-related casts uses the session time zone correctly.
    Seq("Etc/UTC", "America/Los_Angeles").foreach { tz =>
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> tz) {
        val expected = sql("select timestamp'1000-01-01', timestamp_ntz'1000-01-01'").head()
        checkAnswer(read(path).selectExpr("variant_get(v, '$[1].a', 'timestamp')",
          "variant_get(v, '$[1].a', 'timestamp_ntz')"), Seq(expected, Row(null, null)))
      }
    }
    checkException(path, "variant_get(v, '$[0]', 'int')", "INVALID_VARIANT_CAST")
    // An out-of-bound array access produces null. It never causes an invalid cast.
    checkExpr(path, "variant_get(v, '$[4]', 'int')", null, null)

    checkExpr(path, "cast(v as array<struct<a string, b array<int>>>)",
      Seq(Row("2000-01-01", null), Row("1000-01-01", Seq(7))),
      Seq(null, Row(null, null), Row("null", null), Row(null, null)))
    checkExpr(path, "cast(v as array<map<string, string>>)",
      Seq(Map("a" -> "2000-01-01"), Map("a" -> "1000-01-01", "b" -> "[7]")),
      Seq(null, Map("a" -> null), Map("a" -> "null"), Map()))
    checkExpr(path, "try_cast(v as array<map<string, date>>)",
      Seq(Map("a" -> date1), Map("a" -> date2, "b" -> null)),
      Seq(null, Map("a" -> null), Map("a" -> null), Map()))

    val strings = Seq("""[{"a":"2000-01-01"},{"a":"1000-01-01","b":[7]}]""",
      """[null,{"a":null},{"a":"null"},{}]""")
    checkExpr(path, "cast(v as string)", strings: _*)
    checkExpr(path, "v", strings.map(parseJson): _*)
  }

  testWithTempPath("extract with [*] from a shredded array") { path =>
    val keys = Seq("a", "b")
    writeRows(path, "v struct<metadata binary, value binary, typed_value array<" +
      "struct<value binary, typed_value struct<a struct<value binary, typed_value string>>>>>",
      // [{"a":"2000-01-01"},{"a":"1000-01-01","b":[7]}], b is in the left over value.
      Row(metadata(keys), null, Array(
        Row(null, Row(Row(null, "2000-01-01"))),
        Row(shreddedValue("""{"b": [7]}""", keys), Row(Row(null, "1000-01-01"))))),
      // [null,{"a":null},{"a":"null"},{},[8]]
      Row(metadata(keys), null, Array(
        Row(value("null"), null),
        Row(null, Row(Row(value("null"), null))),
        Row(null, Row(Row(null, "null"))),
        Row(null, Row(Row(null, null))),
        Row(value("[8]"), null))),
      // []
      Row(metadata(keys), null, Array()),
      // {"a":"x"}, which is not an array, is put into `value` as a whole.
      Row(metadata(keys), shreddedValue("""{"a": "x"}""", keys), null))

    def checkJson(expr: String, expected: String*): Unit =
      checkExpr(path, s"to_json($expr)", expected: _*)

    checkJson("variant_get(v, '$[*]')",
      """[{"a":"2000-01-01"},{"a":"1000-01-01","b":[7]}]""",
      """[null,{"a":null},{"a":"null"},{},[8]]""", "[]", null)
    // An element with no `a` is skipped, and a variant null is a match.
    checkJson("variant_get(v, '$[*].a')",
      """["2000-01-01","1000-01-01"]""", """[null,"null"]""", "[]", null)
    // `b` is not in `typed_value`.
    checkJson("variant_get(v, '$[*].b')", "[[7]]", "[]", "[]", null)
    checkJson("variant_get(v, '$[*].b[*]')", "[7]", "[]", "[]", null)
    checkJson("variant_get(v, '$[*].a.x')", "[]", "[]", "[]", null)
    checkJson("variant_get(v, '$[*][0]')", "[]", "[8]", "[]", null)
    checkJson("variant_get(v, '$[*][*]')", "[]", "[8]", "[]", null)
    checkScanField(path, "$[*].b[*]", "[7]", "[]", "[]", null)
    checkScanField(path, "$[*][*]", "[]", "[8]", "[]", null)
    // No array at the first `[*]`.
    checkJson("variant_get(v, '$[1][*]')", null, null, null, null)
    checkJson("variant_get(v, '$[4][*]')", null, "[8]", null, null)
    checkJson("variant_get(v, '$.a[*]')", null, null, null, null)

    // The type applies to the whole array.
    checkExpr(path, "variant_get(v, '$[*].a', 'string')",
      """["2000-01-01","1000-01-01"]""", """[null,"null"]""", "[]", null)
    checkExpr(path, "variant_get(v, '$[*].a', 'array<string>')",
      Seq("2000-01-01", "1000-01-01"), Seq(null, "null"), Seq(), null)
    checkExpr(path, "try_variant_get(v, '$[*].a', 'array<date>')",
      Seq(Date.valueOf("2000-01-01"), Date.valueOf("1000-01-01")), Seq(null, null), Seq(), null)
    checkExpr(path, "variant_get(v, '$[*].b[*]', 'array<int>')", Seq(7), Seq(), Seq(), null)
    checkExpr(path, "try_variant_get(v, '$[*].a', 'int')", null, null, null, null)
    // The string "null" cannot be cast into date, and an array cannot be cast into int.
    checkException(path, "variant_get(v, '$[*].a', 'array<date>')", "INVALID_VARIANT_CAST")
    checkException(path, "variant_get(v, '$[*].a', 'int')", "INVALID_VARIANT_CAST")

    // The array is in `value`, as `typed_value` is not an array.
    writeRows(path, writeSchema(IntegerType),
      Row(metadata(Nil), value("[1, [2, 3]]"), null), Row(metadata(Nil), null, 4))
    checkJson("variant_get(v, '$[*]')", "[1,[2,3]]", null)
    checkJson("variant_get(v, '$[*][*]')", "[2,3]", null)
    checkExpr(path, "variant_get(v, '$[*][1]', 'array<int>')", Seq(3), null)
    checkScanField(path, "$[*][*]", "[2,3]", null)
  }

  testWithTempPath("extract with [*] from shredded arrays in a shredded object") { path =>
    val keys = Seq("a", "b", "c", "u", "x")
    val b = "struct<value binary, typed_value array<struct<value binary, typed_value int>>>"
    writeRows(path, "v struct<metadata binary, value binary, typed_value struct<" +
      "a struct<value binary, typed_value array<" +
      s"struct<value binary, typed_value struct<b $b>>>>>>",
      // {"a":[{"b":[1,2]},{"b":[3]},{"c":4},{"b":[]}],"u":[{"x":5},{"x":6}]}, c and u are in the
      // left over values.
      Row(metadata(keys), shreddedValue("""{"u": [{"x": 5}, {"x": 6}]}""", keys), Row(Row(null,
        Array(
          Row(null, Row(Row(null, Array(Row(null, 1), Row(null, 2))))),
          Row(null, Row(Row(null, Array(Row(null, 3))))),
          Row(shreddedValue("""{"c": 4}""", keys), Row(Row(null, null))),
          Row(null, Row(Row(null, Array()))))))),
      // {"a":[{"b":7},{"b":["s",8]},9]}
      Row(metadata(keys), null, Row(Row(null,
        Array(
          Row(null, Row(Row(value("7"), null))),
          Row(null, Row(Row(null, Array(Row(value("\"s\""), null), Row(null, 8))))),
          Row(value("9"), null))))),
      // {"a":5}
      Row(metadata(keys), null, Row(Row(value("5"), null))),
      // {"a":null}
      Row(metadata(keys), null, Row(Row(value("null"), null))),
      // {}
      Row(metadata(keys), null, Row(Row(null, null))))

    def checkJson(expr: String, expected: String*): Unit =
      checkExpr(path, s"to_json($expr)", expected: _*)

    checkJson("variant_get(v, '$.a[*]')",
      """[{"b":[1,2]},{"b":[3]},{"c":4},{"b":[]}]""", """[{"b":7},{"b":["s",8]},9]""",
      null, null, null)
    checkJson("variant_get(v, '$.a[*].b')", "[[1,2],[3],[]]", """[7,["s",8]]""", null, null, null)
    // Several `[*]` give one flat array, and a `b` that is not an array is skipped.
    checkJson("variant_get(v, '$.a[*].b[*]')", "[1,2,3]", """["s",8]""", null, null, null)
    checkScanField(path, "$.a[*].b[*]", "[1,2,3]", """["s",8]""", null, null, null)
    checkJson("variant_get(v, '$.a[*].b[0]')", "[1,3]", """["s"]""", null, null, null)
    checkJson("variant_get(v, '$.a[*].b[1]')", "[2]", "[8]", null, null, null)
    checkJson("variant_get(v, '$.a[0].b[*]')", "[1,2]", null, null, null, null)
    checkJson("variant_get(v, '$.a[1].b[*]')", "[3]", """["s",8]""", null, null, null)
    checkJson("variant_get(v, '$.a[9].b[*]')", null, null, null, null, null)
    // Fields that are not in `typed_value`.
    checkJson("variant_get(v, '$.a[*].c')", "[4]", "[]", null, null, null)
    checkJson("variant_get(v, '$.u[*].x')", "[5,6]", null, null, null, null)
    checkJson("variant_get(v, '$.u[*]')", """[{"x":5},{"x":6}]""", null, null, null, null)

    checkExpr(path, "try_variant_get(v, '$.a[*].b[*]', 'array<int>')",
      Seq(1, 2, 3), Seq(null, 8), null, null, null)
    checkExpr(path, "variant_get(v, '$.a[*].b[1]', 'array<long>')",
      Seq(2L), Seq(8L), null, null, null)
    checkExpr(path, "variant_get(v, '$.a[*].b[*]', 'string')",
      "[1,2,3]", """["s",8]""", null, null, null)
    checkExpr(path, "variant_get(v, '$.u[*].x', 'array<int>')", Seq(5, 6), null, null, null, null)
    checkException(path, "variant_get(v, '$.a[*].b[*]', 'array<int>')", "INVALID_VARIANT_CAST")
  }

  testWithTempPath("missing fields") { path =>
    writeRows(path, "v struct<metadata binary, typed_value struct<" +
      "a struct<value binary, typed_value int>, b struct<typed_value int>>>",
      Row(metadata(Nil), Row(Row(null, null), Row(null))),
      Row(metadata(Nil), Row(Row(value("null"), null), Row(null))),
      Row(metadata(Nil), Row(Row(null, 1), Row(null))),
      Row(metadata(Nil), Row(Row(null, null), Row(2))),
      Row(metadata(Nil), Row(Row(value("null"), null), Row(2))),
      Row(metadata(Nil), Row(Row(null, 3), Row(4))))

    val strings = Seq("{}", """{"a":null}""", """{"a":1}""", """{"b":2}""", """{"a":null,"b":2}""",
      """{"a":3,"b":4}""")
    checkExpr(path, "cast(v as string)", strings: _*)
    checkExpr(path, "v", strings.map(parseJson): _*)

    checkExpr(path, "variant_get(v, '$.a', 'string')", null, null, "1", null, null, "3")
    checkExpr(path, "variant_get(v, '$.a')", null, parseJson("null"), parseJson("1"), null,
      parseJson("null"), parseJson("3"))
  }

  testWithTempPath("custom casts") { path =>
    writeRows(path, writeSchema(LongType),
      Row(metadata(Nil), null, Long.MaxValue / MICROS_PER_SECOND + 1),
      Row(metadata(Nil), null, Long.MaxValue / MICROS_PER_SECOND))

    // long -> timestamp
    checkException(path, "cast(v as timestamp)", "INVALID_VARIANT_CAST")
    checkExpr(path, "try_cast(v as timestamp)",
      null, toJavaTimestamp(Long.MaxValue / MICROS_PER_SECOND * MICROS_PER_SECOND))

    writeRows(path, writeSchema(DecimalType(38, 19)),
      Row(metadata(Nil), null, Decimal("1E18")),
      Row(metadata(Nil), null, Decimal("100")),
      Row(metadata(Nil), null, Decimal("10")),
      Row(metadata(Nil), null, Decimal("1")),
      Row(metadata(Nil), null, Decimal("0")),
      Row(metadata(Nil), null, Decimal("0.1")),
      Row(metadata(Nil), null, Decimal("0.01")),
      Row(metadata(Nil), null, Decimal("1E-18")))

    checkException(path, "cast(v as timestamp)", "INVALID_VARIANT_CAST")
    // decimal -> timestamp
    checkExpr(path, "try_cast(v as timestamp)",
      (null +: Seq(100000000, 10000000, 1000000, 0, 100000, 10000, 0).map(toJavaTimestamp(_))): _*)
    // decimal -> string
    checkExpr(path, "cast(v as string)",
      "1000000000000000000", "100", "10", "1", "0", "0.1", "0.01", "0.000000000000000001")
  }

  testWithTempPath("SPARK-62948: map with collated keys from a shredded object") { path =>
    // {"a":1,"A":2}, a is shredded and A is in the left over value, so a shredded read sees a
    // before A, while the object, sorted by name, has A first.
    writeRows(path, "v struct<metadata binary, value binary, typed_value struct<" +
      "a struct<value binary, typed_value int>>>",
      Row(metadata(Seq("a", "A")), shreddedValue("""{"A": 2}""", Seq("a", "A")),
        Row(Row(null, 1))),
      // {"a":3,"b":4}
      Row(metadata(Seq("a", "b")), shreddedValue("""{"b": 4}""", Seq("a", "b")),
        Row(Row(null, 3))))
    val mapType = "map<string collate utf8_lcase, int>"
    val strict = Seq(s"cast(v as $mapType)", s"variant_get(v, '$$', '$mapType')")
    val nonStrict = Seq(s"try_cast(v as $mapType)", s"try_variant_get(v, '$$', '$mapType')")
    // The scan reads the map from the shredded object only when the cast is pushed into it, which
    // a strict cast is only while cast errors are not deferred.
    withSQLConf(SQLConf.PUSH_VARIANT_INTO_SCAN_DEFER_CAST_ERROR.key -> "false") {
      (strict ++ nonStrict).foreach { expr =>
        assert(readsMapInScan(path, expr) == isPushEnabled, expr)
      }
    }
    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
      strict.foreach(checkException(path, _, "DUPLICATED_MAP_KEY"))
      nonStrict.foreach(checkExpr(path, _, null, Map("a" -> 3, "b" -> 4)))
    }
    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "LAST_WIN") {
      // The first key in the object's order is kept, with the last value.
      (strict ++ nonStrict).foreach(checkExpr(path, _, Map("A" -> 1), Map("a" -> 3, "b" -> 4)))
    }
    withSQLConf(
      SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION",
      SQLConf.LEGACY_CAST_MAP_ALLOW_DUPLICATE_KEYS.key -> "true") {
      (strict ++ nonStrict).foreach(
        checkExpr(path, _, Map("A" -> 2, "a" -> 1), Map("a" -> 3, "b" -> 4)))
    }
    // Keys whose collation has binary equality keep every entry.
    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
      checkExpr(path, "cast(v as map<string, int>)", Map("A" -> 2, "a" -> 1),
        Map("a" -> 3, "b" -> 4))
    }
  }

  testWithTempPath("SPARK-62948: deferred cast errors and a map with collated keys") { path =>
    // {"a":1,"A":2}, whose keys are equal under UTF8_LCASE, and {"a":3,"b":4}.
    writeRows(path, "v struct<metadata binary, value binary, typed_value struct<" +
      "a struct<value binary, typed_value int>>>",
      Row(metadata(Seq("a", "A")), shreddedValue("""{"A": 2}""", Seq("a", "A")),
        Row(Row(null, 1))),
      Row(metadata(Seq("a", "b")), shreddedValue("""{"b": 4}""", Seq("a", "b")),
        Row(Row(null, 3))))
    val mapType = "map<string collate utf8_lcase, int>"
    val strict = Seq(s"cast(v as $mapType)", s"variant_get(v, '$$', '$mapType')")
    withSQLConf(
      SQLConf.PUSH_VARIANT_INTO_SCAN_DEFER_CAST_ERROR.key -> "true",
      SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
      // The scan would raise a duplicate key error also for the rows the query does not cast, so
      // the strict casts are not pushed into it, while the TRY cast is.
      strict.foreach(expr => assert(!readsMapInScan(path, expr), expr))
      assert(readsMapInScan(path, s"try_cast(v as $mapType)") == isPushEnabled)
      strict.foreach { expr =>
        checkExpr(path, s"case when variant_get(v, '$$.b', 'int') is not null then $expr end",
          null, Map("a" -> 3, "b" -> 4))
        checkException(path, expr, "DUPLICATED_MAP_KEY")
      }
    }
  }

  testWithTempPath("SPARK-62948: a pushed map with collated keys keeps the planned legacy " +
      "config") { path =>
    // {"a":1,"A":2}, whose keys are equal under UTF8_LCASE, and {"a":3,"b":4}.
    writeRows(path, "v struct<metadata binary, value binary, typed_value struct<" +
      "a struct<value binary, typed_value int>>>",
      Row(metadata(Seq("a", "A")), shreddedValue("""{"A": 2}""", Seq("a", "A")),
        Row(Row(null, 1))),
      Row(metadata(Seq("a", "b")), shreddedValue("""{"b": 4}""", Seq("a", "b")),
        Row(Row(null, 3))))
    val mapType = "map<string collate utf8_lcase, int>"
    Seq(s"cast(v as $mapType)", s"variant_get(v, '$$', '$mapType')").foreach { strict =>
      // The query casts only the row with a field b.
      val query = s"case when variant_get(v, '$$.b', 'int') is not null then $strict end"
      val expected = Seq(Row(null), Row(Map("a" -> 3, "b" -> 4)))
      withAllParquetReaders {
        withSQLConf(
            SQLConf.PUSH_VARIANT_INTO_SCAN_DEFER_CAST_ERROR.key -> "true",
            SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION",
            SQLConf.LEGACY_CAST_MAP_ALLOW_DUPLICATE_KEYS.key -> "true") {
          // With the legacy config set, the map keeps duplicate keys, so the strict cast is pushed
          // into the scan also while cast errors are deferred.
          assert(readsMapInScan(path, query) == isPushEnabled, query)
          val df = read(path).selectExpr(query)
          checkAnswer(df, expected)
          // The same plan, run again after the config changes, reads the map as it was planned,
          // so the scan does not fail on the row that the query does not cast.
          withSQLConf(SQLConf.LEGACY_CAST_MAP_ALLOW_DUPLICATE_KEYS.key -> "false") {
            checkAnswer(df, expected)
          }
        }
      }
    }
  }

  test("SPARK-62175: read a VARIANT from Parquet as an OBJECT") {
    // The last row holds values of other types than the targets.
    val rows = Seq(
      """{"a":1,"n":{"y":2},"arr":[{"y":3}]}""",
      """{"a":4,"n":{},"arr":[]}""",
      """{"a":"x","n":5,"arr":{"y":6}}""")
    def exprs(tpe: String): Seq[String] = Seq(
      s"try_cast(v as $tpe<a int, missing int, n $tpe<y int>>)",
      s"try_variant_get(v, '$$', '$tpe<a int>')",
      s"try_variant_get(v, '$$.n', '$tpe<y int>')",
      s"try_variant_get(v, '$$.arr', 'array<$tpe<y int>>')")
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      // Both files where the fields are shredded and files where they are not.
      Seq(true, false).foreach { shred =>
        withSQLConf(
            SQLConf.VARIANT_WRITE_SHREDDING_ENABLED.key -> "true",
            SQLConf.VARIANT_INFER_SHREDDING_SCHEMA.key -> "false",
            SQLConf.VARIANT_FORCE_SHREDDING_SCHEMA_FOR_TEST.key ->
              (if (shred) "a int, n struct<y int>, arr array<struct<y int>>" else "")) {
          withTempDir { dir =>
            val path = new File(dir, "t").getCanonicalPath
            // Only rows that fit the targets: a cast pushed into the scan reads every row.
            val validPath = new File(dir, "valid").getCanonicalPath
            import testImplicits._
            Seq(path -> rows, validPath -> rows.init).foreach { case (p, r) =>
              r.toDF("j").selectExpr("parse_json(j) as v").coalesce(1).write.parquet(p)
            }
            withAllParquetReaders {
              withPushConfigs() {
                val df = spark.read.parquet(path)
                val expected = df.selectExpr(exprs("struct"): _*).collect().toSeq
                checkAnswer(df.selectExpr(exprs("object"): _*), expected)
                checkAnswer(
                  spark.read.parquet(validPath)
                    .selectExpr("cast(v as object<a int, n object<y int>>)"),
                  Seq(Row(Row(1, Row(2))), Row(Row(4, Row(null)))))
                val e = intercept[Exception] {
                  df.selectExpr("cast(v as object<a int>)").collect()
                }
                assert(Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).exists {
                  case t: SparkThrowable => t.getCondition == "INVALID_VARIANT_CAST"
                  case _ => false
                })
              }
            }
          }
        }
      }
    }
  }
}
