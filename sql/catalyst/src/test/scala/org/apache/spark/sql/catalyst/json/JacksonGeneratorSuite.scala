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

package org.apache.spark.sql.catalyst.json

import java.io.CharArrayWriter

import org.apache.spark.{SparkFunSuite, SparkUnsupportedOperationException}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.UnsafeProjection
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.catalyst.util.{ArrayBasedMapData, DateTimeUtils, GenericArrayData}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

class JacksonGeneratorSuite extends SparkFunSuite with SQLHelper {

  val utcId = DateTimeUtils.TimeZoneUTC.getID
  val option = new JSONOptions(Map.empty, utcId)

  test("SPARK-62609: a UUID-backed UDT map key cannot be named by its byte array identity") {
    val key = new PythonUserDefinedType(UuidType, "test.Id", "")
    val schema = MapType(key, IntegerType)
    val map = new ArrayBasedMapData(
      new GenericArrayData(Array[Any](new Array[Byte](16))),
      new GenericArrayData(Array(1)))
    val json = new JacksonGenerator(schema, new CharArrayWriter(), option)
    try {
      val e = intercept[org.apache.spark.SparkRuntimeException](json.write(map))
      assert(e.getCondition === "UNSUPPORTED_JSON_MAP_KEY_TYPE")
      assert(!e.getMessage.contains("[B@"))
    } finally {
      json.close()
    }
  }

  test("SPARK-62609: direct JSON generation uses the driver's UUID decision") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
      val schema = new StructType().add("id", UuidType)
      val gen = new JacksonGenerator(schema, new CharArrayWriter(), option, allowUuid = false)
      try {
        val e = intercept[org.apache.spark.SparkRuntimeException] {
          gen.write(InternalRow(new Array[Byte](16)))
        }
        assert(e.getCondition == "UNSUPPORTED_JSON_VALUE_TYPE")
      } finally {
        gen.close()
      }
      val writer = new CharArrayWriter()
      val allowed = new JacksonGenerator(schema, writer, option, allowUuid = true)
      try {
        allowed.write(InternalRow(new Array[Byte](16)))
        allowed.flush()
        assert(writer.toString == """{"id":"00000000-0000-0000-0000-000000000000"}""")
      } finally {
        allowed.close()
      }
    }
  }

  test("initial with StructType and write out a row") {
    val dataType = StructType(StructField("a", IntegerType) :: Nil)
    val input = InternalRow(1)
    val writer = new CharArrayWriter()
    val gen = new JacksonGenerator(dataType, writer, option)
    gen.write(input)
    gen.flush()
    assert(writer.toString === """{"a":1}""")
  }

  test("SPARK-29444: initial with StructType and write out an empty row " +
      "with ignoreNullFields=false") {
    val dataType = StructType(StructField("a", IntegerType) :: Nil)
    val input = InternalRow(null)
    val writer = new CharArrayWriter()
    val allowNullOption =
      new JSONOptions(Map("ignoreNullFields" -> "false"), utcId)
    val gen = new JacksonGenerator(dataType, writer, allowNullOption)
    gen.write(input)
    gen.flush()
    assert(writer.toString === """{"a":null}""")
  }

  test("SPARK-29444: initial with StructType field and write out a row " +
    "with ignoreNullFields=false and struct inner null") {
    val fieldType = StructType(StructField("b", IntegerType) :: Nil)
    val dataType = StructType(StructField("a", fieldType) :: Nil)
    val input = InternalRow(InternalRow(null))
    val writer = new CharArrayWriter()
    val allowNullOption =
      new JSONOptions(Map("ignoreNullFields" -> "false"), utcId)
    val gen = new JacksonGenerator(dataType, writer, allowNullOption)
    gen.write(input)
    gen.flush()
    assert(writer.toString === """{"a":{"b":null}}""")
  }

  test("SPARK-63172: preserve root and nested field order across rows with or without sortKeys") {
    val element = StructType(Seq(
      StructField("b", IntegerType), StructField("a", BooleanType), StructField("b", LongType)))
    val schema = StructType(Seq(
      StructField("z", ArrayType(element)), StructField("id", IntegerType)))
    val rows = Seq(
      InternalRow(new GenericArrayData(Seq(InternalRow(1, true, 2L), InternalRow(3, null, 4L))), 5),
      InternalRow(new GenericArrayData(Seq(InternalRow(6, false, 7L))), 8))
    for (sort <- Seq(false, true)) {
      val options = new JSONOptions(
        Map("sortKeys" -> sort.toString, "ignoreNullFields" -> "true"), utcId)
      val writer = new CharArrayWriter()
      val gen = new JacksonGenerator(schema, writer, options)
      val actual = rows.map { row =>
        writer.reset()
        gen.write(row)
        gen.flush()
        writer.toString
      }
      val expected = if (sort) {
        Seq("""{"id":5,"z":[{"a":true,"b":1,"b":2},{"b":3,"b":4}]}""",
          """{"id":8,"z":[{"a":false,"b":6,"b":7}]}""")
      } else {
        Seq("""{"z":[{"b":1,"a":true,"b":2},{"b":3,"b":4}],"id":5}""",
          """{"z":[{"b":6,"a":false,"b":7}],"id":8}""")
      }
      assert(actual === expected)
    }
  }

  test("initial with StructType and write out rows") {
    val dataType = StructType(StructField("a", IntegerType) :: Nil)
    val input = new GenericArrayData(InternalRow(1) :: InternalRow(2) :: Nil)
    val writer = new CharArrayWriter()
    val gen = new JacksonGenerator(dataType, writer, option)
    gen.write(input)
    gen.flush()
    assert(writer.toString === """[{"a":1},{"a":2}]""")
  }

  test("initial with StructType and write out an array with single empty row") {
    val dataType = StructType(StructField("a", IntegerType) :: Nil)
    val input = new GenericArrayData(InternalRow(null) :: Nil)
    val writer = new CharArrayWriter()
    val gen = new JacksonGenerator(dataType, writer, option)
    gen.write(input)
    gen.flush()
    assert(writer.toString === """[{}]""")
  }

  test("initial with StructType and write out an empty array") {
    val dataType = StructType(StructField("a", IntegerType) :: Nil)
    val input = new GenericArrayData(Nil)
    val writer = new CharArrayWriter()
    val gen = new JacksonGenerator(dataType, writer, option)
    gen.write(input)
    gen.flush()
    assert(writer.toString === """[]""")
  }

  test("initial with Map and write out a map data") {
    val dataType = MapType(StringType, IntegerType)
    val input = ArrayBasedMapData(Map(UTF8String.fromString("a") -> 1))
    val writer = new CharArrayWriter()
    val gen = new JacksonGenerator(dataType, writer, option)
    gen.write(input)
    gen.flush()
    assert(writer.toString === """{"a":1}""")
  }

  test("initial with Map and write out an array of maps") {
    val dataType = MapType(StringType, IntegerType)
    val input = new GenericArrayData(
      ArrayBasedMapData(Map(UTF8String.fromString("a") -> 1)) ::
        ArrayBasedMapData(Map(UTF8String.fromString("b") -> 2)) :: Nil)
    val writer = new CharArrayWriter()
    val gen = new JacksonGenerator(dataType, writer, option)
    gen.write(input)
    gen.flush()
    assert(writer.toString === """[{"a":1},{"b":2}]""")
  }

  test("SPARK-63172: serialize string map keys with and without sortKeys") {
    val input = ArrayBasedMapData(
      Array(UTF8String.fromString("b"), UTF8String.fromString("Z")), Array[Any](1, null))
    for (keyType <- Seq(StringType, StringType("UTF8_LCASE"))) {
      val mapType = MapType(keyType, IntegerType)
      val projection = UnsafeProjection.create(Array[DataType](mapType))
      val unsafeMap = projection(InternalRow(input)).getMap(0)
      for (map <- Seq(input, unsafeMap); sort <- Seq(false, true)) {
        val writer = new CharArrayWriter()
        val options = new JSONOptions(Map("sortKeys" -> sort.toString), utcId)
        val gen = new JacksonGenerator(mapType, writer, options)
        gen.write(map)
        gen.flush()
        // JSON sorts the rendered names, not the keys under their collation.
        val expected = if (sort) { """{"Z":null,"b":1}""" } else { """{"b":1,"Z":null}""" }
        assert(writer.toString === expected)
      }
    }
  }

  test("write BINARY map keys in base64, the encoding of BINARY values") {
    def toJson(dataType: DataType, write: JacksonGenerator => Unit): String = {
      val writer = new CharArrayWriter()
      val gen = new JacksonGenerator(dataType, writer, option)
      write(gen)
      gen.flush()
      writer.toString
    }
    val cafe = Array[Byte](0xCA.toByte, 0xFE.toByte)
    // Long enough that an encoding with line breaks would break the name.
    val long = Array.tabulate[Byte](100)(_.toByte)
    val longBase64 = java.util.Base64.getEncoder.encodeToString(long)
    // BINARY values are written in base64.
    val valueType = StructType(StructField("c", BinaryType) :: StructField("l", BinaryType) :: Nil)
    assert(toJson(valueType, _.write(InternalRow(cafe, long))) ===
      s"""{"c":"yv4=","l":"$longBase64"}""")
    // Map keys use the same encoding. The keys are copies, so equal bytes give equal names.
    val mapType = MapType(BinaryType, IntegerType)
    val map = ArrayBasedMapData(Array[Any](cafe.clone(), long.clone()), Array[Any](1, 2))
    val mapJson = s"""{"yv4=":1,"$longBase64":2}"""
    assert(toJson(mapType, _.write(map)) === mapJson)
    // The same holds for a map in a struct or in an array.
    val structType = StructType(StructField("m", mapType) :: Nil)
    assert(toJson(structType, _.write(InternalRow(map))) === s"""{"m":$mapJson}""")
    assert(toJson(mapType, _.write(new GenericArrayData(Array[Any](map)))) === s"[$mapJson]")
  }

  test("sort BINARY map keys by their base64 names with sortKeys") {
    val sortKeysOption = new JSONOptions(Map("sortKeys" -> "true"), utcId)
    def toJson(map: ArrayBasedMapData, keyType: DataType, options: JSONOptions): String = {
      val writer = new CharArrayWriter()
      val gen = new JacksonGenerator(MapType(keyType, IntegerType), writer, options)
      gen.write(map)
      gen.flush()
      writer.toString
    }
    // X'00', X'7F' and X'FF' are AA==, fw== and /w== in base64.
    val binaryKeys = ArrayBasedMapData(
      Array[Any](Array[Byte](0), Array[Byte](0x7F), Array[Byte](0xFF.toByte)),
      Array[Any](1, 2, 3))
    assert(toJson(binaryKeys, BinaryType, option) === """{"AA==":1,"fw==":2,"/w==":3}""")
    assert(toJson(binaryKeys, BinaryType, sortKeysOption) === """{"/w==":3,"AA==":1,"fw==":2}""")
    // Keys of other types are still written and sorted by their `toString`.
    val intKeys = ArrayBasedMapData(Array[Any](9, 10), Array[Any](1, 2))
    assert(toJson(intKeys, IntegerType, option) === """{"9":1,"10":2}""")
    assert(toJson(intKeys, IntegerType, sortKeysOption) === """{"10":2,"9":1}""")
  }

  test("read each large BINARY map key once, with or without sortKeys") {
    val sortKeysOption = new JSONOptions(Map("sortKeys" -> "true"), utcId)
    // Enough keys that sorting them takes many comparisons. Their base64 names are not in the
    // order of the keys, and each key has its own value.
    val n = 100
    val keyBytes = Array.tabulate(n)(i => Array.tabulate[Byte](4096)(j => (i * 7 + j).toByte))
    var keyReads = 0
    val keys = new GenericArrayData(keyBytes.map(_.clone(): Any)) {
      override def getBinary(ordinal: Int): Array[Byte] = {
        keyReads += 1
        super.getBinary(ordinal)
      }
    }
    val map = new ArrayBasedMapData(keys, new GenericArrayData(Array.tabulate[Any](n)(i => i)))
    val names = keyBytes.map(java.util.Base64.getEncoder.encodeToString)
    def expected(order: Seq[Int]): String =
      order.map(i => s""""${names(i)}":$i""").mkString("{", ",", "}")
    def toJson(options: JSONOptions): String = {
      keyReads = 0
      val writer = new CharArrayWriter()
      val gen = new JacksonGenerator(MapType(BinaryType, IntegerType), writer, options)
      gen.write(map)
      gen.flush()
      writer.toString
    }
    assert(toJson(option) === expected(0 until n))
    assert(keyReads === n)
    val sortedOrder = (0 until n).sortBy(names(_))
    assert(sortedOrder !== (0 until n))
    assert(toJson(sortKeysOption) === expected(sortedOrder))
    assert(keyReads === n)
  }

  test("legacy BINARY map key names keep large keys short and values in base64") {
    val keys = Array[Any](Array.fill[Byte](1024 * 1024)(1), Array[Byte](0))
    val names = keys.map(_.toString)
    val cafe = Array[Byte](0xCA.toByte, 0xFE.toByte)
    val map = ArrayBasedMapData(keys, Array[Any](cafe, cafe.clone()))
    val mapType = MapType(BinaryType, BinaryType)
    for (sortKeys <- Seq(false, true)) {
      withSQLConf(SQLConf.LEGACY_JSON_BINARY_MAP_KEY_TO_STRING.key -> "true") {
        val options = new JSONOptions(Map("sortKeys" -> sortKeys.toString), utcId)
        def toJson(dataType: DataType, write: JacksonGenerator => Unit): String = {
          val writer = new CharArrayWriter()
          val gen = new JacksonGenerator(dataType, writer, options)
          try {
            write(gen)
            gen.flush()
            writer.toString
          } finally {
            gen.close()
          }
        }
        val order = if (sortKeys) names.indices.sortBy(names(_)) else names.indices
        val expected = order.map(i => s""""${names(i)}":"yv4="""").mkString("{", ",", "}")
        assert(expected.length < 100)
        assert(toJson(mapType, _.write(map)) === expected)
        val structType = StructType(StructField("m", mapType) :: Nil)
        assert(toJson(structType, _.write(InternalRow(map))) === s"""{"m":$expected}""")
        assert(toJson(mapType, _.write(new GenericArrayData(Array[Any](map)))) ===
          s"[$expected]")
        val nestedType = MapType(IntegerType, mapType)
        val nested = ArrayBasedMapData(Array[Any](1), Array[Any](map))
        assert(toJson(nestedType, _.write(nested)) === s"""{"1":$expected}""")
      }
    }
  }

  test("BINARY map keys preserve bytes across the default JSON reader name length limit") {
    val factory = option.buildJsonFactory()
    val maxNameLength = factory.streamReadConstraints().getMaxNameLength
    val maxBinaryLength = maxNameLength / 4 * 3
    for (size <- Seq(0, maxBinaryLength, maxBinaryLength + 1, 1024 * 1024)) {
      val bytes = Array.tabulate[Byte](size)(_.toByte)
      val name = java.util.Base64.getEncoder.encodeToString(bytes)
      assert(name.length === 4 * ((size + 2) / 3))
      val writer = new CharArrayWriter()
      val gen = new JacksonGenerator(MapType(BinaryType, IntegerType), writer, option)
      try {
        gen.write(ArrayBasedMapData(Array[Any](bytes), Array[Any](1)))
        gen.flush()
        val json = writer.toString
        assert(json === s"""{"$name":1}""")
        val parser = factory.createParser(json)
        try {
          if (name.length <= maxNameLength) {
            parser.nextToken()
            parser.nextToken()
            assert(java.util.Base64.getDecoder.decode(parser.currentName()) === bytes)
          } else {
            intercept[com.fasterxml.jackson.core.exc.StreamConstraintsException] {
              while (parser.nextToken() != null) {}
            }
          }
        } finally {
          parser.close()
        }
      } finally {
        gen.close()
      }
    }
  }

  test("name the keys of a map in a map by the key type of each map") {
    def toJson(dataType: MapType, map: ArrayBasedMapData): String = {
      val writer = new CharArrayWriter()
      val gen = new JacksonGenerator(dataType, writer, option)
      gen.write(map)
      gen.flush()
      writer.toString
    }
    val cafe = Array[Byte](0xCA.toByte, 0xFE.toByte)
    val binaryKeys = ArrayBasedMapData(Array[Any](cafe), Array[Any](2))
    val intKeys = ArrayBasedMapData(Array[Any](1), Array[Any](2))
    val intOfBinary = ArrayBasedMapData(Array[Any](1), Array[Any](binaryKeys))
    assert(toJson(MapType(IntegerType, MapType(BinaryType, IntegerType)), intOfBinary) ===
      """{"1":{"yv4=":2}}""")
    val binaryOfInt = ArrayBasedMapData(Array[Any](cafe), Array[Any](intKeys))
    assert(toJson(MapType(BinaryType, MapType(IntegerType, IntegerType)), binaryOfInt) ===
      """{"yv4=":{"1":2}}""")
  }

  test("error handling: initial with StructType but error calling write a map") {
    val dataType = StructType(StructField("a", IntegerType) :: Nil)
    val input = ArrayBasedMapData(Map("a" -> 1))
    val writer = new CharArrayWriter()
    val gen = new JacksonGenerator(dataType, writer, option)
    intercept[SparkUnsupportedOperationException] {
      gen.write(input)
    }
  }

  test("error handling: initial with MapType and write out a row") {
    val dataType = MapType(StringType, IntegerType)
    val input = InternalRow(1)
    val writer = new CharArrayWriter()
    val gen = new JacksonGenerator(dataType, writer, option)
    intercept[SparkUnsupportedOperationException] {
      gen.write(input)
    }
  }

}
