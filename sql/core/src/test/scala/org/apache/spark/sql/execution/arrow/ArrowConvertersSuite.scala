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
package org.apache.spark.sql.execution.arrow

import java.io.{ByteArrayOutputStream, DataOutputStream, File}
import java.nio.file.Files
import java.sql.{Date, Timestamp}
import java.text.SimpleDateFormat
import java.time.LocalTime
import java.util.Locale

import scala.jdk.CollectionConverters._

import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.{VectorLoader, VectorSchemaRoot}
import org.apache.arrow.vector.ipc.JsonFileReader
import org.apache.arrow.vector.ipc.message.ArrowMessage
import org.apache.arrow.vector.types.FloatingPointPrecision
import org.apache.arrow.vector.types.pojo.{ArrowType, DictionaryEncoding, Field, FieldType, Schema}
import org.apache.arrow.vector.util.{ByteArrayReadableSeekableByteChannel, Validator}

import org.apache.spark.{SparkException, TaskContext}
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.UnsafeProjection
import org.apache.spark.sql.catalyst.util.{DateTimeUtils, GenericArrayData}
import org.apache.spark.sql.classic.DataFrame
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{ArrayType, BinaryType, DataType, Decimal, FileType, IntegerType, NullType, SqlObjectType, StringType, StructField, StructType, TimestampLTZNanosType, TimestampNTZNanosType}
import org.apache.spark.sql.util.{AbstractMessageIterator, ArrowUtils, ConcatenatingArrowStreamReader}
import org.apache.spark.unsafe.types.{TimestampNanosVal, UTF8String}
import org.apache.spark.util.Utils


class ArrowConvertersSuite extends SharedSparkSession {
  import testImplicits._

  test("SPARK-62609: UUID registration between IPC chunks preserves schema equality") {
    // Model a registry change without modifying the global registry used by concurrent tests.
    val tag = Map("ARROW:extension:name" -> "arrow.uuid")
    def storage(
        name: String = "id",
        metadata: Map[String, String] = tag,
        width: Int = 16,
        nullable: Boolean = true): Field = {
      val t = new FieldType(nullable, new ArrowType.FixedSizeBinary(width), null, metadata.asJava)
      new Field(name, t, null)
    }
    def nested(child: Field): Field = new Field(
      "s", FieldType.nullable(ArrowType.Struct.INSTANCE), Seq(child).asJava)

    def read(first: Field, second: Field): Unit = {
      readEmptyStreams(new Schema(Seq(first).asJava), new Schema(Seq(second).asJava))
    }

    val native = ArrowUtils.toArrowField("id", org.apache.spark.sql.types.UuidType, true, "UTC")
    read(storage(), native)
    read(native, storage())
    read(nested(storage()), nested(native))
    for (other <- Seq(
        storage(name = "other"),
        storage(metadata = Map.empty),
        storage(metadata = Map("ARROW:extension:name" -> "example.other")),
        storage(metadata = tag + ("user" -> "value")),
        storage(width = 15),
        storage(nullable = false))) {
      val ex = intercept[SparkException](read(nested(native), nested(other)))
      assert(ex.getMessage.contains("IPC Streams have different schemas."))
    }
  }

  test("SPARK-62609: IPC chunks must agree on fields and metadata outside UUIDs") {
    val integer = new ArrowType.Int(32, true)
    val id = ArrowUtils.toArrowField("id", org.apache.spark.sql.types.UuidType, true, "UTC")
    def schema(
        tag: String = "a",
        batchTag: String = "first",
        dictionary: DictionaryEncoding = null,
        valueType: ArrowType = integer,
        extra: Boolean = false): Schema = {
      val fieldType = new FieldType(true, valueType, dictionary, Map("tag" -> tag).asJava)
      val value = new Field("value", fieldType, null)
      val children = if (extra) Seq(value, Field.nullable("n", integer)) else Seq(value)
      val group = new Field("s", FieldType.nullable(ArrowType.Struct.INSTANCE), children.asJava)
      new Schema(Seq(id, group).asJava, Map("batch" -> batchTag).asJava)
    }
    val first = schema()
    readEmptyStreams(first, schema())
    val extraColumn = new Schema(
      (first.getFields.asScala.toSeq :+ Field.nullable("extra", integer)).asJava,
      first.getCustomMetadata)
    for (different <- Seq(
        extraColumn,
        schema(tag = "b"),
        schema(batchTag = "second"),
        schema(dictionary = new DictionaryEncoding(1L, false, integer)),
        schema(valueType = new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE)),
        schema(extra = true))) {
      val ex = intercept[SparkException](readEmptyStreams(first, different))
      assert(ex.getMessage.contains("IPC Streams have different schemas."))
    }
  }

  private def readEmptyStreams(first: Schema, second: Schema): Unit = {
    def chunk(input: Schema): AbstractMessageIterator = new AbstractMessageIterator {
      override val schema: Schema = input
      override def bytesRead: Long = 0L
      override def hasNext: Boolean = false
      override def next(): ArrowMessage = throw new NoSuchElementException()
    }
    val reader = new ConcatenatingArrowStreamReader(
      ArrowUtils.rootAllocator, Iterator(chunk(first), chunk(second)), destructive = true)
    try {
      reader.getVectorSchemaRoot
      assert(!reader.loadNextBatch())
    } finally {
      reader.close()
    }
  }

  private var tempDataPath: String = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    tempDataPath = Utils.createTempDir(namePrefix = "arrow").getAbsolutePath
  }

  test("collect to arrow record batch") {
    val indexData = (1 to 6).toDF("i")
    val arrowBatches = indexData.toArrowBatchRdd.collect()
    assert(arrowBatches.nonEmpty)
    assert(arrowBatches.length == indexData.rdd.getNumPartitions)
    val allocator = new RootAllocator(Long.MaxValue)
    val arrowRecordBatches = arrowBatches.map(ArrowConverters.loadBatch(_, allocator))
    val rowCount = arrowRecordBatches.map(_.getLength).sum
    assert(rowCount === indexData.count())
    arrowRecordBatches.foreach(batch => assert(!batch.getNodes.isEmpty))
    arrowRecordBatches.foreach(_.close())
    allocator.close()
  }

  test("short conversion") {
    val json =
      s"""
         |{
         |  "schema" : {
         |    "fields" : [ {
         |      "name" : "a_s",
         |      "type" : {
         |        "name" : "int",
         |        "isSigned" : true,
         |        "bitWidth" : 16
         |      },
         |      "nullable" : false,
         |      "children" : [ ]
         |    }, {
         |      "name" : "b_s",
         |      "type" : {
         |        "name" : "int",
         |        "isSigned" : true,
         |        "bitWidth" : 16
         |      },
         |      "nullable" : true,
         |      "children" : [ ]
         |    } ]
         |  },
         |  "batches" : [ {
         |    "count" : 6,
         |    "columns" : [ {
         |      "name" : "a_s",
         |      "count" : 6,
         |      "VALIDITY" : [ 1, 1, 1, 1, 1, 1 ],
         |      "DATA" : [ 1, -1, 2, -2, 32767, -32768 ]
         |    }, {
         |      "name" : "b_s",
         |      "count" : 6,
         |      "VALIDITY" : [ 1, 0, 0, 1, 0, 1 ],
         |      "DATA" : [ 1, 0, 0, -2, 0, -32768 ]
         |    } ]
         |  } ]
         |}
       """.stripMargin

    val a_s = List[Short](1, -1, 2, -2, 32767, -32768)
    val b_s = List[Option[Short]](Some(1), None, None, Some(-2), None, Some(-32768))
    val df = a_s.zip(b_s).toDF("a_s", "b_s")

    collectAndValidate(df, json, "integer-16bit.json")
  }

  test("int conversion") {
    val json =
      s"""
         |{
         |  "schema" : {
         |    "fields" : [ {
         |      "name" : "a_i",
         |      "type" : {
         |        "name" : "int",
         |        "isSigned" : true,
         |        "bitWidth" : 32
         |      },
         |      "nullable" : false,
         |      "children" : [ ]
         |    }, {
         |      "name" : "b_i",
         |      "type" : {
         |        "name" : "int",
         |        "isSigned" : true,
         |        "bitWidth" : 32
         |      },
         |      "nullable" : true,
         |      "children" : [ ]
         |    } ]
         |  },
         |  "batches" : [ {
         |    "count" : 6,
         |    "columns" : [ {
         |      "name" : "a_i",
         |      "count" : 6,
         |      "VALIDITY" : [ 1, 1, 1, 1, 1, 1 ],
         |      "DATA" : [ 1, -1, 2, -2, 2147483647, -2147483648 ]
         |    }, {
         |      "name" : "b_i",
         |      "count" : 6,
         |      "VALIDITY" : [ 1, 0, 0, 1, 0, 1 ],
         |      "DATA" : [ 1, 0, 0, -2, 0, -2147483648 ]
         |    } ]
         |  } ]
         |}
       """.stripMargin

    val a_i = List[Int](1, -1, 2, -2, 2147483647, -2147483648)
    val b_i = List[Option[Int]](Some(1), None, None, Some(-2), None, Some(-2147483648))
    val df = a_i.zip(b_i).toDF("a_i", "b_i")

    collectAndValidate(df, json, "integer-32bit.json")
  }

  test("long conversion") {
    val json =
      s"""
         |{
         |  "schema" : {
         |    "fields" : [ {
         |      "name" : "a_l",
         |      "type" : {
         |        "name" : "int",
         |        "isSigned" : true,
         |        "bitWidth" : 64
         |      },
         |      "nullable" : false,
         |      "children" : [ ]
         |    }, {
         |      "name" : "b_l",
         |      "type" : {
         |        "name" : "int",
         |        "isSigned" : true,
         |        "bitWidth" : 64
         |      },
         |      "nullable" : true,
         |      "children" : [ ]
         |    } ]
         |  },
         |  "batches" : [ {
         |    "count" : 6,
         |    "columns" : [ {
         |      "name" : "a_l",
         |      "count" : 6,
         |      "VALIDITY" : [ 1, 1, 1, 1, 1, 1 ],
         |      "DATA" : [ 1, -1, 2, -2, 9223372036854775807, -9223372036854775808 ]
         |    }, {
         |      "name" : "b_l",
         |      "count" : 6,
         |      "VALIDITY" : [ 1, 0, 0, 1, 0, 1 ],
         |      "DATA" : [ 1, 0, 0, -2, 0, -9223372036854775808 ]
         |    } ]
         |  } ]
         |}
       """.stripMargin

    val a_l = List[Long](1, -1, 2, -2, 9223372036854775807L, -9223372036854775808L)
    val b_l = List[Option[Long]](Some(1), None, None, Some(-2), None, Some(-9223372036854775808L))
    val df = a_l.zip(b_l).toDF("a_l", "b_l")

    collectAndValidate(df, json, "integer-64bit.json")
  }

  test("float conversion") {
    val json =
      s"""
         |{
         |  "schema" : {
         |    "fields" : [ {
         |      "name" : "a_f",
         |      "type" : {
         |        "name" : "floatingpoint",
         |        "precision" : "SINGLE"
         |      },
         |      "nullable" : false,
         |      "children" : [ ]
         |    }, {
         |      "name" : "b_f",
         |      "type" : {
         |        "name" : "floatingpoint",
         |        "precision" : "SINGLE"
         |      },
         |      "nullable" : true,
         |      "children" : [ ]
         |    } ]
         |  },
         |  "batches" : [ {
         |    "count" : 6,
         |    "columns" : [ {
         |      "name" : "a_f",
         |      "count" : 6,
         |      "VALIDITY" : [ 1, 1, 1, 1, 1, 1 ],
         |      "DATA" : [ 1.0, 2.0, 0.01, 200.0, 0.0001, 20000.0 ]
         |    }, {
         |      "name" : "b_f",
         |      "count" : 6,
         |      "VALIDITY" : [ 1, 0, 0, 1, 0, 1 ],
         |      "DATA" : [ 1.1, 0.0, 0.0, 2.2, 0.0, 3.3 ]
         |    } ]
         |  } ]
         |}
       """.stripMargin

    val a_f = List(1.0f, 2.0f, 0.01f, 200.0f, 0.0001f, 20000.0f)
    val b_f = List[Option[Float]](Some(1.1f), None, None, Some(2.2f), None, Some(3.3f))
    val df = a_f.zip(b_f).toDF("a_f", "b_f")

    collectAndValidate(df, json, "floating_point-single_precision.json")
  }

  test("double conversion") {
    val json =
      s"""
         |{
         |  "schema" : {
         |    "fields" : [ {
         |      "name" : "a_d",
         |      "type" : {
         |        "name" : "floatingpoint",
         |        "precision" : "DOUBLE"
         |      },
         |      "nullable" : false,
         |      "children" : [ ]
         |    }, {
         |      "name" : "b_d",
         |      "type" : {
         |        "name" : "floatingpoint",
         |        "precision" : "DOUBLE"
         |      },
         |      "nullable" : true,
         |      "children" : [ ]
         |    } ]
         |  },
         |  "batches" : [ {
         |    "count" : 6,
         |    "columns" : [ {
         |      "name" : "a_d",
         |      "count" : 6,
         |      "VALIDITY" : [ 1, 1, 1, 1, 1, 1 ],
         |      "DATA" : [ 1.0, 2.0, 0.01, 200.0, 1.0E-4, 20000.0 ]
         |    }, {
         |      "name" : "b_d",
         |      "count" : 6,
         |      "VALIDITY" : [ 1, 0, 0, 1, 0, 1 ],
         |      "DATA" : [ 1.1, 0.0, 0.0, 2.2, 0.0, 3.3 ]
         |    } ]
         |  } ]
         |}
       """.stripMargin

    val a_d = List(1.0, 2.0, 0.01, 200.0, 0.0001, 20000.0)
    val b_d = List[Option[Double]](Some(1.1), None, None, Some(2.2), None, Some(3.3))
    val df = a_d.zip(b_d).toDF("a_d", "b_d")

    collectAndValidate(df, json, "floating_point-double_precision.json")
  }

  test("decimal conversion") {
    val json =
      s"""
         |{
         |  "schema" : {
         |    "fields" : [ {
         |      "name" : "a_d",
         |      "type" : {
         |        "name" : "decimal",
         |        "precision" : 38,
         |        "scale" : 18
         |      },
         |      "nullable" : true,
         |      "children" : [ ]
         |    }, {
         |      "name" : "b_d",
         |      "type" : {
         |        "name" : "decimal",
         |        "precision" : 38,
         |        "scale" : 18
         |      },
         |      "nullable" : true,
         |      "children" : [ ]
         |    } ]
         |  },
         |  "batches" : [ {
         |    "count" : 7,
         |    "columns" : [ {
         |      "name" : "a_d",
         |      "count" : 7,
         |      "VALIDITY" : [ 1, 1, 1, 1, 1, 1, 1 ],
         |      "DATA" : [
         |        "1000000000000000000",
         |        "2000000000000000000",
         |        "10000000000000000",
         |        "200000000000000000000",
         |        "100000000000000",
         |        "20000000000000000000000",
         |        "30000000000000000000" ]
         |    }, {
         |      "name" : "b_d",
         |      "count" : 7,
         |      "VALIDITY" : [ 1, 0, 0, 1, 0, 1, 0 ],
         |      "DATA" : [
         |        "1100000000000000000",
         |        "0",
         |        "0",
         |        "2200000000000000000",
         |        "0",
         |        "3300000000000000000",
         |        "0" ]
         |    } ]
         |  } ]
         |}
       """.stripMargin

    val a_d = List(1.0, 2.0, 0.01, 200.0, 0.0001, 20000.0, 30.0).map(Decimal(_))
    val b_d = List(Some(Decimal(1.1)), None, None, Some(Decimal(2.2)), None, Some(Decimal(3.3)),
      Some(Decimal("123456789012345678901234567890")))
    val df = a_d.zip(b_d).toDF("a_d", "b_d")

    collectAndValidate(df, json, "decimalData.json")
  }

  test("index conversion") {
    val data = List[Int](1, 2, 3, 4, 5, 6)
    val json =
      s"""
         |{
         |  "schema" : {
         |    "fields" : [ {
         |      "name" : "i",
         |      "type" : {
         |        "name" : "int",
         |        "isSigned" : true,
         |        "bitWidth" : 32
         |      },
         |      "nullable" : false,
         |      "children" : [ ]
         |    } ]
         |  },
         |  "batches" : [ {
         |    "count" : 6,
         |    "columns" : [ {
         |      "name" : "i",
         |      "count" : 6,
         |      "VALIDITY" : [ 1, 1, 1, 1, 1, 1 ],
         |      "DATA" : [ 1, 2, 3, 4, 5, 6 ]
         |    } ]
         |  } ]
         |}
       """.stripMargin
    val df = data.toDF("i")

    collectAndValidate(df, json, "indexData-ints.json")
  }

  test("mixed numeric type conversion") {
    val json =
      s"""
         |{
         |  "schema" : {
         |    "fields" : [ {
         |      "name" : "a",
         |      "type" : {
         |        "name" : "int",
         |        "isSigned" : true,
         |        "bitWidth" : 16
         |      },
         |      "nullable" : false,
         |      "children" : [ ]
         |    }, {
         |      "name" : "b",
         |      "type" : {
         |        "name" : "floatingpoint",
         |        "precision" : "SINGLE"
         |      },
         |      "nullable" : false,
         |      "children" : [ ]
         |    }, {
         |      "name" : "c",
         |      "type" : {
         |        "name" : "int",
         |        "isSigned" : true,
         |        "bitWidth" : 32
         |      },
         |      "nullable" : false,
         |      "children" : [ ]
         |    }, {
         |      "name" : "d",
         |      "type" : {
         |        "name" : "floatingpoint",
         |        "precision" : "DOUBLE"
         |      },
         |      "nullable" : false,
         |      "children" : [ ]
         |    }, {
         |      "name" : "e",
         |      "type" : {
         |        "name" : "int",
         |        "isSigned" : true,
         |        "bitWidth" : 64
         |      },
         |      "nullable" : false,
         |      "children" : [ ]
         |    } ]
         |  },
         |  "batches" : [ {
         |    "count" : 6,
         |    "columns" : [ {
         |      "name" : "a",
         |      "count" : 6,
         |      "VALIDITY" : [ 1, 1, 1, 1, 1, 1 ],
         |      "DATA" : [ 1, 2, 3, 4, 5, 6 ]
         |    }, {
         |      "name" : "b",
         |      "count" : 6,
         |      "VALIDITY" : [ 1, 1, 1, 1, 1, 1 ],
         |      "DATA" : [ 1.0, 2.0, 3.0, 4.0, 5.0, 6.0 ]
         |    }, {
         |      "name" : "c",
         |      "count" : 6,
         |      "VALIDITY" : [ 1, 1, 1, 1, 1, 1 ],
         |      "DATA" : [ 1, 2, 3, 4, 5, 6 ]
         |    }, {
         |      "name" : "d",
         |      "count" : 6,
         |      "VALIDITY" : [ 1, 1, 1, 1, 1, 1 ],
         |      "DATA" : [ 1.0, 2.0, 3.0, 4.0, 5.0, 6.0 ]
         |    }, {
         |      "name" : "e",
         |      "count" : 6,
         |      "VALIDITY" : [ 1, 1, 1, 1, 1, 1 ],
         |      "DATA" : [ 1, 2, 3, 4, 5, 6 ]
         |    } ]
         |  } ]
         |}
       """.stripMargin

    val data = List(1, 2, 3, 4, 5, 6)
    val data_tuples = for (d <- data) yield {
      (d.toShort, d.toFloat, d.toInt, d.toDouble, d.toLong)
    }
    val df = data_tuples.toDF("a", "b", "c", "d", "e")

    collectAndValidate(df, json, "mixed_numeric_types.json")
  }

  test("string type conversion") {
    val json =
      s"""
         |{
         |  "schema" : {
         |    "fields" : [ {
         |      "name" : "upper_case",
         |      "type" : {
         |        "name" : "utf8"
         |      },
         |      "nullable" : true,
         |      "children" : [ ]
         |    }, {
         |      "name" : "lower_case",
         |      "type" : {
         |        "name" : "utf8"
         |      },
         |      "nullable" : true,
         |      "children" : [ ]
         |    }, {
         |      "name" : "null_str",
         |      "type" : {
         |        "name" : "utf8"
         |      },
         |      "nullable" : true,
         |      "children" : [ ]
         |    } ]
         |  },
         |  "batches" : [ {
         |    "count" : 3,
         |    "columns" : [ {
         |      "name" : "upper_case",
         |      "count" : 3,
         |      "VALIDITY" : [ 1, 1, 1 ],
         |      "OFFSET" : [ 0, 1, 2, 3 ],
         |      "DATA" : [ "A", "B", "C" ]
         |    }, {
         |      "name" : "lower_case",
         |      "count" : 3,
         |      "VALIDITY" : [ 1, 1, 1 ],
         |      "OFFSET" : [ 0, 1, 2, 3 ],
         |      "DATA" : [ "a", "b", "c" ]
         |    }, {
         |      "name" : "null_str",
         |      "count" : 3,
         |      "VALIDITY" : [ 1, 1, 0 ],
         |      "OFFSET" : [ 0, 2, 5, 5 ],
         |      "DATA" : [ "ab", "CDE", "" ]
         |    } ]
         |  } ]
         |}
       """.stripMargin

    val upperCase = Seq("A", "B", "C")
    val lowerCase = Seq("a", "b", "c")
    val nullStr = Seq("ab", "CDE", null)
    val df = upperCase.lazyZip(lowerCase).lazyZip(nullStr).toList
      .toDF("upper_case", "lower_case", "null_str")

    collectAndValidate(df, json, "stringData.json")
  }

  test("boolean type conversion") {
    val json =
      s"""
         |{
         |  "schema" : {
         |    "fields" : [ {
         |      "name" : "a_bool",
         |      "type" : {
         |        "name" : "bool"
         |      },
         |      "nullable" : false,
         |      "children" : [ ]
         |    } ]
         |  },
         |  "batches" : [ {
         |    "count" : 4,
         |    "columns" : [ {
         |      "name" : "a_bool",
         |      "count" : 4,
         |      "VALIDITY" : [ 1, 1, 1, 1 ],
         |      "DATA" : [ true, true, false, true ]
         |    } ]
         |  } ]
         |}
       """.stripMargin
    val df = Seq(true, true, false, true).toDF("a_bool")
    collectAndValidate(df, json, "boolData.json")
  }

  test("byte type conversion") {
    val json =
      s"""
         |{
         |  "schema" : {
         |    "fields" : [ {
         |      "name" : "a_byte",
         |      "type" : {
         |        "name" : "int",
         |        "isSigned" : true,
         |        "bitWidth" : 8
         |      },
         |      "nullable" : false,
         |      "children" : [ ]
         |    } ]
         |  },
         |  "batches" : [ {
         |    "count" : 4,
         |    "columns" : [ {
         |      "name" : "a_byte",
         |      "count" : 4,
         |      "VALIDITY" : [ 1, 1, 1, 1 ],
         |      "DATA" : [ 1, -1, 64, 127 ]
         |    } ]
         |  } ]
         |}
         |
       """.stripMargin
    val df = List[Byte](1.toByte, (-1).toByte, 64.toByte, Byte.MaxValue).toDF("a_byte")
    collectAndValidate(df, json, "byteData.json")
  }

  test("binary type conversion") {
    val json =
      s"""
         |{
         |  "schema" : {
         |    "fields" : [ {
         |      "name" : "a_binary",
         |      "type" : {
         |        "name" : "binary"
         |      },
         |      "nullable" : true,
         |      "children" : [ ]
         |    } ]
         |  },
         |  "batches" : [ {
         |    "count" : 3,
         |    "columns" : [ {
         |      "name" : "a_binary",
         |      "count" : 3,
         |      "VALIDITY" : [ 1, 1, 1 ],
         |      "OFFSET" : [ 0, 3, 4, 6 ],
         |      "DATA" : [ "616263", "64", "6566" ]
         |    } ]
         |  } ]
         |}
       """.stripMargin

    val data = Seq("abc", "d", "ef")
    val rdd = sparkContext.parallelize(data.map(s => Row(s.getBytes("utf-8"))))
    val df = spark.createDataFrame(rdd, StructType(Seq(StructField("a_binary", BinaryType))))

    collectAndValidate(df, json, "binaryData.json")
  }

  test("date type conversion") {
    val json =
      s"""
         |{
         |  "schema" : {
         |    "fields" : [ {
         |      "name" : "date",
         |      "type" : {
         |        "name" : "date",
         |        "unit" : "DAY"
         |      },
         |      "nullable" : true,
         |      "children" : [ ]
         |    } ]
         |  },
         |  "batches" : [ {
         |    "count" : 4,
         |    "columns" : [ {
         |      "name" : "date",
         |      "count" : 4,
         |      "VALIDITY" : [ 1, 1, 1, 1 ],
         |      "DATA" : [ -1, 0, 16533, 382607 ]
         |    } ]
         |  } ]
         |}
       """.stripMargin

    val d1 = DateTimeUtils.toJavaDate(-1)  // "1969-12-31"
    val d2 = DateTimeUtils.toJavaDate(0)  // "1970-01-01"
    val d3 = Date.valueOf("2015-04-08")
    val d4 = Date.valueOf("3017-07-18")

    val df = Seq(d1, d2, d3, d4).toDF("date")

    collectAndValidate(df, json, "dateData.json")
  }

  test("timestamp type conversion") {
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
      val json =
        s"""
           |{
           |  "schema" : {
           |    "fields" : [ {
           |      "name" : "timestamp",
           |      "type" : {
           |        "name" : "timestamp",
           |        "unit" : "MICROSECOND",
           |        "timezone" : "America/Los_Angeles"
           |      },
           |      "nullable" : true,
           |      "children" : [ ]
           |    } ]
           |  },
           |  "batches" : [ {
           |    "count" : 4,
           |    "columns" : [ {
           |      "name" : "timestamp",
           |      "count" : 4,
           |      "VALIDITY" : [ 1, 1, 1, 1 ],
           |      "DATA" : [ -1234, 0, 1365383415567000, 33057298500000000 ]
           |    } ]
           |  } ]
           |}
         """.stripMargin

      val sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS z", Locale.US)
      val ts1 = DateTimeUtils.toJavaTimestamp(-1234L)
      val ts2 = DateTimeUtils.toJavaTimestamp(0L)
      val ts3 = new Timestamp(sdf.parse("2013-04-08 01:10:15.567 UTC").getTime)
      val ts4 = new Timestamp(sdf.parse("3017-07-18 14:55:00.000 UTC").getTime)
      val data = Seq(ts1, ts2, ts3, ts4)

      val df = data.toDF("timestamp")

      collectAndValidate(df, json, "timestampData.json", "America/Los_Angeles")
    }
  }

  test("time type conversion") {
    val json =
      s"""
         |{
         |  "schema" : {
         |    "fields" : [ {
         |      "name" : "time",
         |      "type" : {
         |        "name" : "time",
         |        "unit" : "NANOSECOND",
         |        "bitWidth" : 64
         |      },
         |      "nullable" : true,
         |      "children" : [ ],
         |      "metadata" : [ {
         |        "key" : "SPARK::time::precision",
         |        "value" : "6"
         |      } ]
         |    } ]
         |  },
         |  "batches" : [ {
         |    "count" : 3,
         |    "columns" : [ {
         |      "name" : "time",
         |      "count" : 3,
         |      "VALIDITY" : [ 1, 1, 1 ],
         |      "DATA" : [ 0, 43200000000000, 3723123456789 ]
         |    } ]
         |  } ]
         |}
       """.stripMargin

    val t1 = LocalTime.of(0, 0, 0)
    val t2 = LocalTime.of(12, 0, 0)
    val t3 = LocalTime.of(1, 2, 3, 123456789)

    val df = Seq(t1, t2, t3).toDF("time")

    collectAndValidate(df, json, "timeData.json")
  }

  test("floating-point NaN") {
    val json =
      s"""
         |{
         |  "schema" : {
         |    "fields" : [ {
         |      "name" : "NaN_f",
         |      "type" : {
         |        "name" : "floatingpoint",
         |        "precision" : "SINGLE"
         |      },
         |      "nullable" : false,
         |      "children" : [ ]
         |    }, {
         |      "name" : "NaN_d",
         |      "type" : {
         |        "name" : "floatingpoint",
         |        "precision" : "DOUBLE"
         |      },
         |      "nullable" : false,
         |      "children" : [ ]
         |    } ]
         |  },
         |  "batches" : [ {
         |    "count" : 2,
         |    "columns" : [ {
         |      "name" : "NaN_f",
         |      "count" : 2,
         |      "VALIDITY" : [ 1, 1 ],
         |      "DATA" : [ 1.2000000476837158, NaN ]
         |    }, {
         |      "name" : "NaN_d",
         |      "count" : 2,
         |      "VALIDITY" : [ 1, 1 ],
         |      "DATA" : [ NaN, 1.2 ]
         |    } ]
         |  } ]
         |}
       """.stripMargin

    val fnan = Seq(1.2F, Float.NaN)
    val dnan = Seq(Double.NaN, 1.2)
    val df = fnan.zip(dnan).toDF("NaN_f", "NaN_d")

    collectAndValidate(df, json, "nanData-floating_point.json")
  }

  test("array type conversion") {
    val json =
      s"""
         |{
         |  "schema" : {
         |    "fields" : [ {
         |      "name" : "a_arr",
         |      "nullable" : true,
         |      "type" : {
         |        "name" : "list"
         |      },
         |      "children" : [ {
         |        "name" : "element",
         |        "nullable" : false,
         |        "type" : {
         |          "name" : "int",
         |          "bitWidth" : 32,
         |          "isSigned" : true
         |        },
         |        "children" : [ ]
         |      } ]
         |    }, {
         |      "name" : "b_arr",
         |      "nullable" : true,
         |      "type" : {
         |        "name" : "list"
         |      },
         |      "children" : [ {
         |        "name" : "element",
         |        "nullable" : false,
         |        "type" : {
         |          "name" : "int",
         |          "bitWidth" : 32,
         |          "isSigned" : true
         |        },
         |        "children" : [ ]
         |      } ]
         |    }, {
         |      "name" : "c_arr",
         |      "nullable" : true,
         |      "type" : {
         |        "name" : "list"
         |      },
         |      "children" : [ {
         |        "name" : "element",
         |        "nullable" : true,
         |        "type" : {
         |          "name" : "int",
         |          "bitWidth" : 32,
         |          "isSigned" : true
         |        },
         |        "children" : [ ]
         |      } ]
         |    }, {
         |      "name" : "d_arr",
         |      "nullable" : true,
         |      "type" : {
         |        "name" : "list"
         |      },
         |      "children" : [ {
         |        "name" : "element",
         |        "nullable" : true,
         |        "type" : {
         |          "name" : "list"
         |        },
         |        "children" : [ {
         |          "name" : "element",
         |          "nullable" : false,
         |          "type" : {
         |            "name" : "int",
         |            "bitWidth" : 32,
         |            "isSigned" : true
         |          },
         |          "children" : [ ]
         |        } ]
         |      } ]
         |    } ]
         |  },
         |  "batches" : [ {
         |    "count" : 4,
         |    "columns" : [ {
         |      "name" : "a_arr",
         |      "count" : 4,
         |      "VALIDITY" : [ 1, 1, 1, 1 ],
         |      "OFFSET" : [ 0, 2, 4, 4, 5 ],
         |      "children" : [ {
         |        "name" : "element",
         |        "count" : 5,
         |        "VALIDITY" : [ 1, 1, 1, 1, 1 ],
         |        "DATA" : [ 1, 2, 3, 4, 5 ]
         |      } ]
         |    }, {
         |      "name" : "b_arr",
         |      "count" : 4,
         |      "VALIDITY" : [ 1, 0, 1, 0 ],
         |      "OFFSET" : [ 0, 2, 2, 2, 2 ],
         |      "children" : [ {
         |        "name" : "element",
         |        "count" : 2,
         |        "VALIDITY" : [ 1, 1 ],
         |        "DATA" : [ 1, 2 ]
         |      } ]
         |    }, {
         |      "name" : "c_arr",
         |      "count" : 4,
         |      "VALIDITY" : [ 1, 1, 1, 1 ],
         |      "OFFSET" : [ 0, 2, 4, 4, 5 ],
         |      "children" : [ {
         |        "name" : "element",
         |        "count" : 5,
         |        "VALIDITY" : [ 1, 1, 1, 0, 1 ],
         |        "DATA" : [ 1, 2, 3, 0, 5 ]
         |      } ]
         |    }, {
         |      "name" : "d_arr",
         |      "count" : 4,
         |      "VALIDITY" : [ 1, 1, 1, 1 ],
         |      "OFFSET" : [ 0, 1, 3, 3, 4 ],
         |      "children" : [ {
         |        "name" : "element",
         |        "count" : 4,
         |        "VALIDITY" : [ 1, 1, 1, 1 ],
         |        "OFFSET" : [ 0, 2, 3, 3, 4 ],
         |        "children" : [ {
         |          "name" : "element",
         |          "count" : 4,
         |          "VALIDITY" : [ 1, 1, 1, 1 ],
         |          "DATA" : [ 1, 2, 3, 5 ]
         |        } ]
         |      } ]
         |    } ]
         |  } ]
         |}
       """.stripMargin

    val aArr = Seq(Seq(1, 2), Seq(3, 4), Seq(), Seq(5))
    val bArr = Seq(Some(Seq(1, 2)), None, Some(Seq()), None)
    val cArr = Seq(Seq(Some(1), Some(2)), Seq(Some(3), None), Seq(), Seq(Some(5)))
    val dArr = Seq(Seq(Seq(1, 2)), Seq(Seq(3), Seq()), Seq(), Seq(Seq(5)))

    val df = aArr.zip(bArr).zip(cArr).zip(dArr).map {
      case (((a, b), c), d) => (a, b, c, d)
    }.toDF("a_arr", "b_arr", "c_arr", "d_arr")

    collectAndValidate(df, json, "arrayData.json")
  }

  test("struct type conversion") {
    val json =
      s"""
         |{
         |  "schema" : {
         |    "fields" : [ {
         |      "name" : "a_struct",
         |      "nullable" : false,
         |      "type" : {
         |        "name" : "struct"
         |      },
         |      "children" : [ {
         |        "name" : "i",
         |        "nullable" : false,
         |        "type" : {
         |          "name" : "int",
         |          "bitWidth" : 32,
         |          "isSigned" : true
         |        },
         |        "children" : [ ]
         |      } ]
         |    }, {
         |      "name" : "b_struct",
         |      "nullable" : true,
         |      "type" : {
         |        "name" : "struct"
         |      },
         |      "children" : [ {
         |        "name" : "i",
         |        "nullable" : false,
         |        "type" : {
         |          "name" : "int",
         |          "bitWidth" : 32,
         |          "isSigned" : true
         |        },
         |        "children" : [ ]
         |      } ]
         |    }, {
         |      "name" : "c_struct",
         |      "nullable" : false,
         |      "type" : {
         |        "name" : "struct"
         |      },
         |      "children" : [ {
         |        "name" : "i",
         |        "nullable" : true,
         |        "type" : {
         |          "name" : "int",
         |          "bitWidth" : 32,
         |          "isSigned" : true
         |        },
         |        "children" : [ ]
         |      } ]
         |    }, {
         |      "name" : "d_struct",
         |      "nullable" : true,
         |      "type" : {
         |        "name" : "struct"
         |      },
         |      "children" : [ {
         |        "name" : "nested",
         |        "nullable" : true,
         |        "type" : {
         |          "name" : "struct"
         |        },
         |        "children" : [ {
         |          "name" : "i",
         |          "nullable" : true,
         |          "type" : {
         |            "name" : "int",
         |            "bitWidth" : 32,
         |            "isSigned" : true
         |          },
         |          "children" : [ ]
         |        } ]
         |      } ]
         |    } ]
         |  },
         |  "batches" : [ {
         |    "count" : 3,
         |    "columns" : [ {
         |      "name" : "a_struct",
         |      "count" : 3,
         |      "VALIDITY" : [ 1, 1, 1 ],
         |      "children" : [ {
         |        "name" : "i",
         |        "count" : 3,
         |        "VALIDITY" : [ 1, 1, 1 ],
         |        "DATA" : [ 1, 2, 3 ]
         |      } ]
         |    }, {
         |      "name" : "b_struct",
         |      "count" : 3,
         |      "VALIDITY" : [ 1, 0, 1 ],
         |      "children" : [ {
         |        "name" : "i",
         |        "count" : 3,
         |        "VALIDITY" : [ 1, 0, 1 ],
         |        "DATA" : [ 1, 2, 3 ]
         |      } ]
         |    }, {
         |      "name" : "c_struct",
         |      "count" : 3,
         |      "VALIDITY" : [ 1, 1, 1 ],
         |      "children" : [ {
         |        "name" : "i",
         |        "count" : 3,
         |        "VALIDITY" : [ 1, 0, 1 ],
         |        "DATA" : [ 1, 2, 3 ]
         |      } ]
         |    }, {
         |      "name" : "d_struct",
         |      "count" : 3,
         |      "VALIDITY" : [ 1, 0, 1 ],
         |      "children" : [ {
         |        "name" : "nested",
         |        "count" : 3,
         |        "VALIDITY" : [ 1, 0, 0 ],
         |        "children" : [ {
         |          "name" : "i",
         |          "count" : 3,
         |          "VALIDITY" : [ 1, 0, 0 ],
         |          "DATA" : [ 1, 2, 0 ]
         |        } ]
         |      } ]
         |    } ]
         |  } ]
         |}
       """.stripMargin

    val aStruct = Seq(Row(1), Row(2), Row(3))
    val bStruct = Seq(Row(1), null, Row(3))
    val cStruct = Seq(Row(1), Row(null), Row(3))
    val dStruct = Seq(Row(Row(1)), null, Row(null))
    val data = aStruct.zip(bStruct).zip(cStruct).zip(dStruct).map {
      case (((a, b), c), d) => Row(a, b, c, d)
    }

    val rdd = sparkContext.parallelize(data)
    val schema = new StructType()
      .add("a_struct", new StructType().add("i", IntegerType, nullable = false), nullable = false)
      .add("b_struct", new StructType().add("i", IntegerType, nullable = false), nullable = true)
      .add("c_struct", new StructType().add("i", IntegerType, nullable = true), nullable = false)
      .add("d_struct", new StructType().add("nested", new StructType().add("i", IntegerType)))
    val df = spark.createDataFrame(rdd, schema)

    collectAndValidate(df, json, "structData.json")
  }

  test("null type conversion") {
    val json =
      s"""
         |{
         |  "schema" : {
         |    "fields": [ {
         |      "name" : "a",
         |      "type" : {
         |        "name" : "null"
         |      },
         |      "nullable" : true,
         |      "children" : [ ]
         |    }, {
         |      "name" : "b",
         |      "type" : {
         |        "name" : "list"
         |      },
         |      "nullable" : true,
         |      "children" : [ {
         |        "name" : "element",
         |        "type" : {
         |          "name" : "null"
         |        },
         |        "nullable" : true,
         |        "children" : [ ]
         |      } ]
         |    } ]
         |  },
         |  "batches" : [ {
         |    "count" : 3,
         |    "columns" : [ {
         |      "name" : "a",
         |      "count" : 3
         |    }, {
         |      "name" : "b",
         |      "count" : 3,
         |      "VALIDITY" : [ 1, 1, 1 ],
         |      "OFFSET" : [ 0, 2, 4, 6 ],
         |      "children" : [ {
         |        "name" : "element",
         |        "count" : 6
         |      } ]
         |    } ]
         |  } ]
         |}
       """.stripMargin

    val data = Seq(null, null, null)
    val rdd = sparkContext.parallelize(data.map(n => Row(n, Seq(n, n))))
    val schema = new StructType().add("a", NullType).add("b", ArrayType(NullType))
    val df = spark.createDataFrame(rdd, schema)

    collectAndValidate(df, json, "nullData.json")
  }

  test("partitioned DataFrame") {
    val json1 =
      s"""
         |{
         |  "schema" : {
         |    "fields" : [ {
         |      "name" : "a",
         |      "type" : {
         |        "name" : "int",
         |        "isSigned" : true,
         |        "bitWidth" : 32
         |      },
         |      "nullable" : false,
         |      "children" : [ ]
         |    }, {
         |      "name" : "b",
         |      "type" : {
         |        "name" : "int",
         |        "isSigned" : true,
         |        "bitWidth" : 32
         |      },
         |      "nullable" : false,
         |      "children" : [ ]
         |    } ]
         |  },
         |  "batches" : [ {
         |    "count" : 3,
         |    "columns" : [ {
         |      "name" : "a",
         |      "count" : 3,
         |      "VALIDITY" : [ 1, 1, 1 ],
         |      "DATA" : [ 1, 1, 2 ]
         |    }, {
         |      "name" : "b",
         |      "count" : 3,
         |      "VALIDITY" : [ 1, 1, 1 ],
         |      "DATA" : [ 1, 2, 1 ]
         |    } ]
         |  } ]
         |}
       """.stripMargin
    val json2 =
      s"""
         |{
         |  "schema" : {
         |    "fields" : [ {
         |      "name" : "a",
         |      "type" : {
         |        "name" : "int",
         |        "isSigned" : true,
         |        "bitWidth" : 32
         |      },
         |      "nullable" : false,
         |      "children" : [ ]
         |    }, {
         |      "name" : "b",
         |      "type" : {
         |        "name" : "int",
         |        "isSigned" : true,
         |        "bitWidth" : 32
         |      },
         |      "nullable" : false,
         |      "children" : [ ]
         |    } ]
         |  },
         |  "batches" : [ {
         |    "count" : 3,
         |    "columns" : [ {
         |      "name" : "a",
         |      "count" : 3,
         |      "VALIDITY" : [ 1, 1, 1 ],
         |      "DATA" : [ 2, 3, 3 ]
         |    }, {
         |      "name" : "b",
         |      "count" : 3,
         |      "VALIDITY" : [ 1, 1, 1 ],
         |      "DATA" : [ 2, 1, 2 ]
         |    } ]
         |  } ]
         |}
       """.stripMargin

    val arrowBatches = testData2.toArrowBatchRdd.collect()
    // NOTE: testData2 should have 2 partitions -> 2 arrow batches
    assert(arrowBatches.length === 2)
    val schema = testData2.schema

    val tempFile1 = new File(tempDataPath, "testData2-ints-part1.json")
    val tempFile2 = new File(tempDataPath, "testData2-ints-part2.json")
    Files.writeString(tempFile1.toPath, json1)
    Files.writeString(tempFile2.toPath, json2)

    validateConversion(schema, arrowBatches(0), tempFile1)
    validateConversion(schema, arrowBatches(1), tempFile2)
  }

  test("empty frame collect") {
    val arrowBatches = spark.emptyDataFrame.toArrowBatchRdd.collect()
    assert(arrowBatches.isEmpty)

    val filteredDF = List[Int](1, 2, 3, 4, 5, 6).toDF("i")
    val filteredArrowBatches = filteredDF.filter("i < 0").toArrowBatchRdd.collect()
    assert(filteredArrowBatches.isEmpty)
  }

  test("empty partition collect") {
    val emptyPart = spark.sparkContext.parallelize(Seq(1), 2).toDF("i")
    val arrowBatches = emptyPart.toArrowBatchRdd.collect()
    assert(arrowBatches.length === 1)
    val allocator = new RootAllocator(Long.MaxValue)
    val arrowRecordBatches = arrowBatches.map(ArrowConverters.loadBatch(_, allocator))
    assert(arrowRecordBatches.head.getLength == 1)
    arrowRecordBatches.foreach(_.close())
    allocator.close()
  }

  test("max records in batch conf") {
    val totalRecords = 10
    val maxRecordsPerBatch = 3
    spark.conf.set(SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key, maxRecordsPerBatch)
    val df = spark.sparkContext.parallelize(1 to totalRecords, 2).toDF("i")
    val arrowBatches = df.toArrowBatchRdd.collect()
    assert(arrowBatches.length >= 4)
    val allocator = new RootAllocator(Long.MaxValue)
    val arrowRecordBatches = arrowBatches.map(ArrowConverters.loadBatch(_, allocator))
    var recordCount = 0
    arrowRecordBatches.foreach { batch =>
      assert(batch.getLength > 0)
      assert(batch.getLength <= maxRecordsPerBatch)
      recordCount += batch.getLength
      batch.close()
    }
    assert(recordCount == totalRecords)
    allocator.close()
    spark.conf.unset(SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key)
  }

  test("interval is supported for arrow") {
    val collected = calendarIntervalData.toArrowBatchRdd.collect()
    assert(collected.length == 1)
  }

  test("test Arrow Validator") {
    val json =
      s"""
         |{
         |  "schema" : {
         |    "fields" : [ {
         |      "name" : "a_i",
         |      "type" : {
         |        "name" : "int",
         |        "isSigned" : true,
         |        "bitWidth" : 32
         |      },
         |      "nullable" : false,
         |      "children" : [ ]
         |    }, {
         |      "name" : "b_i",
         |      "type" : {
         |        "name" : "int",
         |        "isSigned" : true,
         |        "bitWidth" : 32
         |      },
         |      "nullable" : true,
         |      "children" : [ ]
         |    } ]
         |  },
         |  "batches" : [ {
         |    "count" : 6,
         |    "columns" : [ {
         |      "name" : "a_i",
         |      "count" : 6,
         |      "VALIDITY" : [ 1, 1, 1, 1, 1, 1 ],
         |      "DATA" : [ 1, -1, 2, -2, 2147483647, -2147483648 ]
         |    }, {
         |      "name" : "b_i",
         |      "count" : 6,
         |      "VALIDITY" : [ 1, 0, 0, 1, 0, 1 ],
         |      "DATA" : [ 1, 0, 0, -2, 0, -2147483648 ]
         |    } ]
         |  } ]
         |}
       """.stripMargin
    val json_diff_col_order =
      s"""
         |{
         |  "schema" : {
         |    "fields" : [ {
         |      "name" : "b_i",
         |      "type" : {
         |        "name" : "int",
         |        "isSigned" : true,
         |        "bitWidth" : 32
         |      },
         |      "nullable" : true,
         |      "children" : [ ]
         |    }, {
         |      "name" : "a_i",
         |      "type" : {
         |        "name" : "int",
         |        "isSigned" : true,
         |        "bitWidth" : 32
         |      },
         |      "nullable" : false,
         |      "children" : [ ]
         |    } ]
         |  },
         |  "batches" : [ {
         |    "count" : 6,
         |    "columns" : [ {
         |      "name" : "a_i",
         |      "count" : 6,
         |      "VALIDITY" : [ 1, 1, 1, 1, 1, 1 ],
         |      "DATA" : [ 1, -1, 2, -2, 2147483647, -2147483648 ]
         |    }, {
         |      "name" : "b_i",
         |      "count" : 6,
         |      "VALIDITY" : [ 1, 0, 0, 1, 0, 1 ],
         |      "DATA" : [ 1, 0, 0, -2, 0, -2147483648 ]
         |    } ]
         |  } ]
         |}
       """.stripMargin

    val a_i = List[Int](1, -1, 2, -2, 2147483647, -2147483648)
    val b_i = List[Option[Int]](Some(1), None, None, Some(-2), None, Some(-2147483648))
    val df = a_i.zip(b_i).toDF("a_i", "b_i")

    // Different schema
    intercept[IllegalArgumentException] {
      collectAndValidate(df, json_diff_col_order, "validator_diff_schema.json")
    }

    // Different values
    intercept[IllegalArgumentException] {
      collectAndValidate(df.sort($"a_i".desc), json, "validator_diff_values.json")
    }
  }

  test("roundtrip arrow batches") {
    val inputRows = (0 until 9).map { i =>
      InternalRow(i)
    } :+ InternalRow(null)

    val schema = StructType(Seq(StructField("int", IntegerType, nullable = true)))

    val ctx = TaskContext.empty()
    val batchIter = ArrowConverters.toBatchIterator(
      inputRows.iterator, schema, 5, null, true, false, ctx)
    val outputRowIter = ArrowConverters.fromBatchIterator(
      batchIter, schema, null, true, false, ctx)

    var count = 0
    outputRowIter.zipWithIndex.foreach { case (row, i) =>
      if (i != 9) {
        assert(row.getInt(0) == i)
      } else {
        assert(row.isNullAt(0))
      }
      count += 1
    }

    assert(count == inputRows.length)
  }

  test("empty batches do not hide rows of later batches") {
    val schema = StructType(Seq(StructField("int", IntegerType, nullable = true)))
    val ctx = TaskContext.empty()

    def batches(rows: Seq[Int]): Seq[Array[Byte]] =
      ArrowConverters.toBatchIterator(
        rows.map(InternalRow(_)).iterator, schema, 5, null, true, false, ctx).toSeq

    val emptyBatch = {
      val iter = new ArrowConverters.ArrowBatchIterator(
        Iterator.empty, schema, 5, null, true, false, ctx) {
        override def hasNext: Boolean = true
      }
      iter.next()
    }

    // An empty batch in the middle, and one at the start, must both be skipped.
    Seq(
      batches(Seq(1, 2)) ++ Seq(emptyBatch) ++ batches(Seq(3)),
      Seq(emptyBatch) ++ batches(Seq(1, 2, 3))).foreach { input =>
      val output = ArrowConverters.fromBatchIterator(
        input.iterator, schema, null, true, false, ctx)
      assert(output.map(_.getInt(0)).toSeq === Seq(1, 2, 3))
    }

    // The same holds for batches that carry their schema.
    def batchesWithSchema(rows: Seq[Int]): Seq[Array[Byte]] =
      ArrowConverters.toBatchWithSchemaIterator(
        rows.map(InternalRow(_)).iterator, schema, 5, 1024 * 1024, null, true, false).toSeq
    val emptyWithSchema = ArrowConverters.createEmptyArrowBatch(schema, null, true, false)
    val input = batchesWithSchema(Seq(1, 2)) ++ Seq(emptyWithSchema) ++
      batchesWithSchema(Seq(3))
    val (output, outputType) =
      ArrowConverters.fromBatchWithSchemaIterator(input.iterator, ctx)
    assert(outputType === schema)
    assert(output.map(_.getInt(0)).toSeq === Seq(1, 2, 3))
  }

  test("SPARK-57159: roundtrip arrow batches with nanosecond timestamps") {
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      Seq[(DataType, String)](
        (TimestampNTZNanosType(9), null),
        (TimestampLTZNanosType(9), "UTC")).foreach { case (dt, timeZoneId) =>
        val values = Seq(
          TimestampNanosVal.fromParts(0L, 0.toShort),
          TimestampNanosVal.fromParts(0L, 999.toShort),
          TimestampNanosVal.fromParts(1234567L, 7.toShort),
          // pre-epoch instant with a sub-microsecond remainder
          TimestampNanosVal.fromParts(-1234567L, 13.toShort))
        // A trailing null exercises the null path.
        val inputRows = values.map(v => InternalRow(v)) :+ InternalRow(null)
        val schema = StructType(Seq(StructField("value", dt, nullable = true)))

        val ctx = TaskContext.empty()
        val batchIter = ArrowConverters.toBatchIterator(
          inputRows.iterator, schema, 5, timeZoneId, true, false, ctx)
        // The output iterator reuses a mutable row, so read each row before advancing.
        val outputRowIter = ArrowConverters.fromBatchIterator(
          batchIter, schema, timeZoneId, true, false, ctx)

        var count = 0
        outputRowIter.zipWithIndex.foreach { case (row, i) =>
          if (i < values.length) {
            val got = dt match {
              case _: TimestampNTZNanosType => row.getTimestampNTZNanos(0)
              case _: TimestampLTZNanosType => row.getTimestampLTZNanos(0)
            }
            assert(got.epochMicros === values(i).epochMicros)
            assert(got.nanosWithinMicro === values(i).nanosWithinMicro)
          } else {
            assert(row.isNullAt(0))
          }
          count += 1
        }
        assert(count === inputRows.length)
      }
    }
  }

  test("nanosecond timestamps read with a declared lower precision are floored") {
    // Mirrors createDataFrame from pandas: timestamp[ns] batches read at a lower precision.
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      Seq(7, 8).foreach { p =>
        Seq[(DataType, DataType, String)](
          (TimestampNTZNanosType(9), TimestampNTZNanosType(p), null),
          (TimestampLTZNanosType(9), TimestampLTZNanosType(p), "UTC")).foreach {
          case (writeType, readType, timeZoneId) =>
            val grid = if (p == 7) 100 else 10
            val values = Seq(
              TimestampNanosVal.fromParts(1234567L, 789.toShort),
              TimestampNanosVal.fromParts(1234567L, 712.toShort),
              TimestampNanosVal.fromParts(-1234567L, 999.toShort))
            val ctx = TaskContext.empty()
            // A trailing null exercises the null path.
            val batchIter = ArrowConverters.toBatchIterator(
              (values.map(v => InternalRow(v)) :+ InternalRow(null)).iterator,
              StructType(Seq(StructField("value", writeType))), 5, timeZoneId, true, false, ctx)
            val got = ArrowConverters.fromBatchIterator(
              batchIter, StructType(Seq(StructField("value", readType))), timeZoneId, true, false,
              ctx).map { row =>
              if (row.isNullAt(0)) null else readType match {
                case _: TimestampNTZNanosType => row.getTimestampNTZNanos(0)
                case _: TimestampLTZNanosType => row.getTimestampLTZNanos(0)
              }
            }.toSeq
            assert(got === values.map { v =>
              TimestampNanosVal.fromParts(
                v.epochMicros, (v.nanosWithinMicro / grid * grid).toShort)
            } :+ null)
        }
      }
    }
  }

  test("ArrowBatchStreamWriter roundtrip") {
    val inputRows = (0 until 9).map(InternalRow(_)) :+ InternalRow(null)

    val schema = StructType(Seq(StructField("int", IntegerType, nullable = true)))
    val ctx = TaskContext.empty()
    val batchIter = ArrowConverters.toBatchIterator(
      inputRows.iterator, schema, 5, null, true, false, ctx)

    // Write batches to Arrow stream format as a byte array
    val out = new ByteArrayOutputStream()
    Utils.tryWithResource(new DataOutputStream(out)) { dataOut =>
      val writer = new ArrowBatchStreamWriter(schema, dataOut, null, true, false)
      writer.writeBatches(batchIter)
      writer.end()
    }

    // Read Arrow stream into batches, then convert back to rows
    val in = new ByteArrayReadableSeekableByteChannel(out.toByteArray)
    val readBatches = ArrowConverters.getBatchesFromStream(in)
    val outputRowIter = ArrowConverters.fromBatchIterator(
      readBatches, schema, null, true, false, ctx)

    var count = 0
    outputRowIter.zipWithIndex.foreach { case (row, i) =>
      if (i != 9) {
        assert(row.getInt(0) == i)
      } else {
        assert(row.isNullAt(0))
      }
      count += 1
    }

    assert(count == inputRows.length)
  }

  test("roundtrip arrow batches with complex schema") {
    val rows = (0 until 9).map { i =>
      InternalRow(i, UTF8String.fromString(s"str-$i"), InternalRow(i))
    }

    val schema = StructType(Seq(
      StructField("int", IntegerType),
      StructField("str", StringType),
      StructField("struct", StructType(Seq(StructField("inner", IntegerType))))
    ))
    val inputRows = rows.map { row =>
      val proj = UnsafeProjection.create(schema)
      proj(row).copy()
    }
    val ctx = TaskContext.empty()
    val batchIter = ArrowConverters.toBatchWithSchemaIterator(
      inputRows.iterator, schema, 5, 1024 * 1024, null, true, false)
    val (outputRowIter, outputType) = ArrowConverters.fromBatchWithSchemaIterator(batchIter, ctx)

    var count = 0
    outputRowIter.zipWithIndex.foreach { case (row, i) =>
      assert(row.getInt(0) == i)
      assert(row.getString(1) == s"str-$i")
      assert(row.getStruct(2, 1).getInt(0) == i)
      count += 1
    }

    assert(count == inputRows.length)
    assert(schema == outputType)
  }

  test("roundtrip arrow batches with FILE columns") {
    val schema = StructType(
      Seq(
        StructField("id", IntegerType),
        StructField("f", FileType.external),
        StructField("g", FileType()),
        StructField("a", ArrayType(FileType.external))))
    def file(i: Int): InternalRow = InternalRow(
      UTF8String.fromString(s"s3://bucket/$i"),
      i.toLong,
      null,
      UTF8String.fromString("text/plain"),
      null,
      Array[Byte](i.toByte))
    val inputRows = (0 until 9).map { i =>
      val row = InternalRow(
        i,
        if (i % 3 == 0) null else file(i),
        file(i),
        new GenericArrayData(Array[Any](file(i), null)))
      UnsafeProjection.create(schema)(row).copy()
    }
    val ctx = TaskContext.empty()
    Seq(false, true).foreach { largeVarTypes =>
      val batchIter = ArrowConverters.toBatchWithSchemaIterator(
        inputRows.iterator,
        schema,
        4,
        1024 * 1024,
        null,
        true,
        largeVarTypes)
      val (outputRowIter, outputType) =
        ArrowConverters.fromBatchWithSchemaIterator(batchIter, ctx)
      assert(outputType === schema)
      val projection = UnsafeProjection.create(schema)
      val output = outputRowIter.map(r => projection(r).copy()).toSeq
      assert(output === inputRows)
      output.zipWithIndex.foreach { case (row, i) =>
        assert(row.isNullAt(1) === (i % 3 == 0))
        assert(row.getStruct(2, 6).getUTF8String(0) === UTF8String.fromString(s"s3://bucket/$i"))
        assert(row.getStruct(2, 6).getBinary(5) === Array[Byte](i.toByte))
      }
    }
  }

  test("empty arrow batch with a FILE column") {
    val schema = StructType(Seq(StructField("f", FileType.external)))
    val batch = ArrowConverters.createEmptyArrowBatch(schema, null, true, false)
    val (rows, outputType) =
      ArrowConverters.fromBatchWithSchemaIterator(Iterator(batch), TaskContext.empty())
    assert(rows.isEmpty)
    assert(outputType === schema)
  }

  test("roundtrip empty arrow batches") {
    val schema = StructType(Seq(StructField("int", IntegerType, nullable = true)))
    val ctx = TaskContext.empty()
    val batchIter =
      ArrowConverters.toBatchWithSchemaIterator(
        Iterator.empty, schema, 5, 1024 * 1024, null, true, false)
    val (outputRowIter, outputType) = ArrowConverters.fromBatchWithSchemaIterator(batchIter, ctx)

    assert(0 == outputRowIter.length)
    assert(outputType == null)
  }

  test("two batches with different schema") {
    val schema1 = StructType(Seq(StructField("field1", IntegerType, nullable = true)))
    val inputRows1 = Array(InternalRow(1)).map { row =>
      val proj = UnsafeProjection.create(schema1)
      proj(row).copy()
    }
    val batchIter1 = ArrowConverters.toBatchWithSchemaIterator(
      inputRows1.iterator, schema1, 5, 1024 * 1024, null, true, false)

    val schema2 = StructType(Seq(StructField("field2", IntegerType, nullable = true)))
    val inputRows2 = Array(InternalRow(1)).map { row =>
      val proj = UnsafeProjection.create(schema2)
      proj(row).copy()
    }
    val batchIter2 = ArrowConverters.toBatchWithSchemaIterator(
      inputRows2.iterator, schema2, 5, 1024 * 1024, null, true, false)

    val iter = batchIter1.toArray ++ batchIter2

    val ctx = TaskContext.empty()
    intercept[IllegalArgumentException] {
      ArrowConverters.fromBatchWithSchemaIterator(iter.iterator, ctx)._1.toArray
    }
  }

  test("roundtrip arrow batches with IPC stream - single batch") {
    val inputRows = (0 until 9).map(InternalRow(_)) :+ InternalRow(null)
    val schema = StructType(Seq(StructField("int", IntegerType, nullable = true)))
    val ctx = TaskContext.empty()

    val batchIter = ArrowConverters.toBatchIterator(
      inputRows.iterator, schema, 10, null, true, false, ctx)

    // Write batches to Arrow IPC stream format
    val out = new ByteArrayOutputStream()
    Utils.tryWithResource(new DataOutputStream(out)) { dataOut =>
      val writer = new ArrowBatchStreamWriter(schema, dataOut, null, true, false)
      writer.writeBatches(batchIter)
      writer.end()
    }

    // Test the new IPC stream converter with metrics
    val (iterator, outputSchema) = ArrowConverters.fromIPCStreamWithIterator(out.toByteArray, ctx)
    assert(outputSchema == schema)

    // Initially one batch loaded
    assert(iterator.batchesLoaded == 0)
    assert(iterator.totalRowsProcessed == 0)

    var count = 0
    iterator.zipWithIndex.foreach { case (row, i) =>
      if (i != 9) {
        assert(row.getInt(0) == i)
      } else {
        assert(row.isNullAt(0))
      }
      count += 1
    }
    assert(count == inputRows.length)

    // Verify metrics after consuming all rows
    assert(iterator.batchesLoaded == 1,
      s"Expected 1 batch loaded, got ${iterator.batchesLoaded}")
    assert(iterator.totalRowsProcessed == inputRows.length,
      s"Expected ${inputRows.length} rows processed, got ${iterator.totalRowsProcessed}")
  }

  test("multiple record batches in single IPC stream") {
    val inputRows = (0 until 25).map(InternalRow(_))
    val schema = StructType(Seq(StructField("int", IntegerType, nullable = true)))
    val ctx = TaskContext.empty()

    // Create multiple batches with small batch size
    val batchIter = ArrowConverters.toBatchIterator(
      inputRows.iterator, schema, 5, null, true, false, ctx)

    val out = new ByteArrayOutputStream()
    Utils.tryWithResource(new DataOutputStream(out)) { dataOut =>
      val writer = new ArrowBatchStreamWriter(schema, dataOut, null, true, false)
      writer.writeBatches(batchIter)
      writer.end()
    }

    val (iterator, outputSchema) = ArrowConverters.fromIPCStreamWithIterator(out.toByteArray, ctx)
    assert(outputSchema == schema)

    // Initially no batches loaded
    assert(iterator.batchesLoaded == 0)
    assert(iterator.totalRowsProcessed == 0)

    iterator.zipWithIndex.foreach { case (row, i) =>
      assert(row.getInt(0) == i)
    }

    // With batch size 5 and 25 rows, we expect 5 batches (25/5 = 5)
    val expectedBatches = 5
    assert(iterator.batchesLoaded == expectedBatches,
      s"Expected $expectedBatches batches loaded, got ${iterator.batchesLoaded}")
    assert(iterator.totalRowsProcessed == inputRows.length,
      s"Expected ${inputRows.length} rows processed, got ${iterator.totalRowsProcessed}")
  }

  test("multiple record batches in single stream without schema") {
    val inputRows = (0 until 15).map(InternalRow(_))
    val schema = StructType(Seq(StructField("int", IntegerType, nullable = true)))
    val ctx = TaskContext.empty()

    val batchIter = ArrowConverters.toBatchIterator(
      inputRows.iterator, schema, 7, null, true, false, ctx)

    val out = new ByteArrayOutputStream()
    Utils.tryWithResource(new DataOutputStream(out)) { dataOut =>
      val writer = new ArrowBatchStreamWriter(schema, dataOut, null, true, false)
      writer.writeBatches(batchIter)
      writer.end()
    }

    val (outputRowIter, outputSchema) = ArrowConverters.
      fromIPCStreamWithIterator(out.toByteArray, ctx)
    assert(outputSchema == schema)
    val res = outputRowIter.zipWithIndex.map { case (row, i) =>
      assert(row.getInt(0) == i)
      i
    }
    assert(res.length == inputRows.length)
  }

  test("roundtrip arrow batches with complex schema using IPC stream") {
    val rows = (0 until 12).map { i =>
      InternalRow(i, UTF8String.fromString(s"str-$i"), InternalRow(i * 2))
    }

    val schema = StructType(Seq(
      StructField("int", IntegerType),
      StructField("str", StringType),
      StructField("struct", StructType(Seq(StructField("inner", IntegerType))))
    ))

    val inputRows = rows.map { row =>
      val proj = UnsafeProjection.create(schema)
      proj(row).copy()
    }
    val ctx = TaskContext.empty()

    // Create multiple batches
    val batchIter = ArrowConverters.toBatchIterator(
      inputRows.iterator, schema, 4, null, true, false, ctx)

    val out = new ByteArrayOutputStream()
    Utils.tryWithResource(new DataOutputStream(out)) { dataOut =>
      val writer = new ArrowBatchStreamWriter(schema, dataOut, null, true, false)
      writer.writeBatches(batchIter)
      writer.end()
    }

    val (outputRowIter, outputSchema) = ArrowConverters
      .fromIPCStreamWithIterator(out.toByteArray, ctx)
    assert(outputSchema == schema)
    val outputRows = outputRowIter.zipWithIndex.map { case (row, i) =>
      assert(row.getInt(0) == i)
      assert(row.getUTF8String(1).toString == s"str-$i")
      val struct = row.getStruct(2, 1)
      assert(struct.getInt(0) == i * 2)
      i
    }
    assert(outputRows.length == inputRows.length)
  }

  test("IPC stream batch metrics validation") {
    val ctx = TaskContext.empty()
    val schema = StructType(Seq(StructField("int", IntegerType, nullable = true)))

    // Test with different batch sizes to validate metrics
    val testCases = Seq(
      (50, 7),  // 50 rows, batch size 7 -> 8 batches (7*7 + 1)
      (20, 4),  // 20 rows, batch size 4 -> 5 batches (4*4 + 4)
      (15, 15), // 15 rows, batch size 15 -> 1 batch
      (0, 5)    // 0 rows, any batch size -> 0 batches
    )

    testCases.foreach { case (rowCount, batchSize) =>
      val inputRows = (0 until rowCount).map(InternalRow(_))
      val batchIter = ArrowConverters.toBatchIterator(
        inputRows.iterator, schema, batchSize, null, true, false, ctx)

      val out = new ByteArrayOutputStream()
      Utils.tryWithResource(new DataOutputStream(out)) { dataOut =>
        val writer = new ArrowBatchStreamWriter(schema, dataOut, null, true, false)
        writer.writeBatches(batchIter)
        writer.end()
      }

      val (iterator, outputSchema) = ArrowConverters.fromIPCStreamWithIterator(out.toByteArray, ctx)
      assert(outputSchema == schema)

      // Initially no batches loaded
      assert(iterator.batchesLoaded == 0)
      assert(iterator.totalRowsProcessed == 0)

      // Consume all rows
      val proj = UnsafeProjection.create(schema)
      val outputRows = iterator.map(proj(_).copy())
      assert(outputRows.length == rowCount)

      if (rowCount > 0) {
        // Calculate expected batches
        val expectedBatches = Math.ceil(rowCount.toDouble / batchSize).toInt
        assert(iterator.batchesLoaded == expectedBatches,
          s"For $rowCount rows with batch size $batchSize: " +
          s"expected $expectedBatches batches, got ${iterator.batchesLoaded}")
        assert(iterator.totalRowsProcessed == rowCount,
          s"For $rowCount rows: expected $rowCount rows processed, " +
          s"got ${iterator.totalRowsProcessed}")
      } else {
        // Empty case - no batches should be loaded
        assert(iterator.batchesLoaded == 0)
        assert(iterator.totalRowsProcessed == 0)
      }
    }
  }

  test("SPARK-63465: the schema of an IPC stream keeps OBJECT") {
    val objectType = SqlObjectType(Array(StructField("a", IntegerType)))
    val schema = new StructType()
      .add("o", objectType)
      .add("arr", ArrayType(objectType))
      .add("s", new StructType().add("a", IntegerType))
    val ctx = TaskContext.empty()
    val row = InternalRow(InternalRow(1), new GenericArrayData(Array[Any](InternalRow(2), null)),
      InternalRow(3))
    val proj = UnsafeProjection.create(schema)
    val expected = Seq(proj(row).copy(), proj(InternalRow(null, null, null)).copy())

    val bytes = ArrowConverters.toBatchWithSchemaIterator(
      expected.iterator, schema, 10, Long.MaxValue, "UTC", true, false).toSeq
    val (streamRows, streamSchema) = ArrowConverters.fromIPCStream(bytes.head)
    assert(streamSchema === schema)
    assert(streamRows.map(proj(_).copy()).toSeq === expected)

    val (batchRows, batchSchema) =
      ArrowConverters.fromBatchWithSchemaIterator(bytes.iterator, ctx)
    assert(batchSchema === schema)
    assert(batchRows.map(proj(_).copy()).toSeq === expected)
    ctx.markTaskCompleted(None)
  }

  test("empty IPC stream") {
    val schema = StructType(Seq(StructField("int", IntegerType, nullable = true)))
    val ctx = TaskContext.empty()

    val batchIter = ArrowConverters.toBatchIterator(
      Iterator.empty, schema, 10, null, true, false, ctx)

    val out = new ByteArrayOutputStream()
    Utils.tryWithResource(new DataOutputStream(out)) { dataOut =>
      val writer = new ArrowBatchStreamWriter(schema, dataOut, null, true, false)
      writer.writeBatches(batchIter)
      writer.end()
    }

    val (iterator, outputSchema) = ArrowConverters.fromIPCStreamWithIterator(out.toByteArray, ctx)
    assert(outputSchema == schema)

    // Validate metrics for empty stream
    // assert(iterator.batchesLoaded == 0)
    assert(iterator.totalRowsProcessed == 0)
    assert(!iterator.hasNext)

    // Metrics should remain 0 after hasNext check
    // assert(iterator.batchesLoaded == 0)
    assert(iterator.totalRowsProcessed == 0)
  }

  test("IPC stream with invalid data") {
    val ctx = TaskContext.empty()
    val invalidData = Array[Byte](1, 2, 3, 4, 5)

    intercept[Exception] {
      ArrowConverters.fromIPCStreamWithIterator(invalidData, ctx)
    }
  }

  test("IPC stream with empty data") {
    val ctx = TaskContext.empty()
    val emptyData = Array.empty[Byte]

    intercept[Exception] {
      ArrowConverters.fromIPCStreamWithIterator(emptyData, ctx)
    }
  }

  test("IPC stream with null context") {
    val inputRows = (0 until 5).map(InternalRow(_))
    val schema = StructType(Seq(StructField("int", IntegerType, nullable = true)))
    val ctx = TaskContext.empty()

    val batchIter = ArrowConverters.toBatchIterator(
      inputRows.iterator, schema, 10, null, true, false, ctx)

    val out = new ByteArrayOutputStream()
    Utils.tryWithResource(new DataOutputStream(out)) { dataOut =>
      val writer = new ArrowBatchStreamWriter(schema, dataOut, null, true, false)
      writer.writeBatches(batchIter)
      writer.end()
    }

    // Test with null context - should still work but won't have cleanup registration
    val proj = UnsafeProjection.create(schema)
    val (outputRowIter, outputSchema) = ArrowConverters.
      fromIPCStreamWithIterator(out.toByteArray, null)
    assert(outputSchema == schema)
    assert(outputRowIter.peakMemoryAllocation == 0)
    val outputRows = outputRowIter.map(proj(_).copy()).toList
    assert(outputRowIter.peakMemoryAllocation > 0)
    assert(outputRowIter.allocatedMemory == 0)
    assert(outputRows.length == inputRows.length)
    outputRows.zipWithIndex.foreach { case (row, i) =>
      assert(row.getInt(0) == i)
    }
  }

  test("multi-batch iteration validation with varying batch sizes") {
    val inputRows = (0 until 100).map(InternalRow(_))
    val schema = StructType(Seq(StructField("int", IntegerType, nullable = true)))
    val ctx = TaskContext.empty()

    // Create many small batches
    val batchIter = ArrowConverters.toBatchIterator(
      inputRows.iterator, schema, 3, null, true, false, ctx)

    val out = new ByteArrayOutputStream()
    Utils.tryWithResource(new DataOutputStream(out)) { dataOut =>
      val writer = new ArrowBatchStreamWriter(schema, dataOut, null, true, false)
      writer.writeBatches(batchIter)
      writer.end()
    }

    val (iterator, outputSchema) = ArrowConverters.fromIPCStreamWithIterator(out.toByteArray, ctx)
    assert(outputSchema == schema)
    assert(iterator.peakMemoryAllocation == 0)

    // Initially no batches loaded
    assert(iterator.batchesLoaded == 0)
    assert(iterator.totalRowsProcessed == 0)

    // Test hasNext multiple times without calling next
    assert(iterator.hasNext)
    assert(iterator.hasNext)
    assert(iterator.hasNext)

    // After hasNext calls, first batch should be loaded
    assert(iterator.batchesLoaded == 1)
    assert(iterator.totalRowsProcessed == 0) // First batch has 3 rows

    // Consume all rows
    val proj = UnsafeProjection.create(schema)
    val outputRows = iterator.map(proj(_).copy()).toList
    assert(iterator.peakMemoryAllocation > 0)
    assert(iterator.allocatedMemory == 0)
    assert(outputRows.length == inputRows.length)
    outputRows.zipWithIndex.foreach { case (row, i) =>
      assert(row.getInt(0) == i)
    }

    // With batch size 3 and 100 rows, we expect 34 batches (ceiling(100/3) = 34)
    val expectedBatches = Math.ceil(inputRows.length.toDouble / 3).toInt
    assert(iterator.batchesLoaded == expectedBatches,
      s"Expected $expectedBatches batches loaded, got ${iterator.batchesLoaded}")
    assert(iterator.totalRowsProcessed == inputRows.length,
      s"Expected ${inputRows.length} rows processed, got ${iterator.totalRowsProcessed}")

    // Verify no more data
    assert(!iterator.hasNext)
  }

  test("multi-batch iteration with complex schema validation") {
    val inputRows = (0 until 50).map { i =>
      InternalRow(
        i,
        UTF8String.fromString(s"test-$i"),
        if (i % 2 == 0) null else InternalRow(i * 3),
        Array(i, i + 1, i + 2).map(x => x.toByte)
      )
    }

    val schema = StructType(Seq(
      StructField("id", IntegerType, nullable = false),
      StructField("name", StringType, nullable = false),
      StructField("nested", StructType(Seq(StructField("value", IntegerType))), nullable = true),
      StructField("bytes", BinaryType, nullable = false)
    ))

    val projectedRows = inputRows.map { row =>
      val proj = UnsafeProjection.create(schema)
      proj(row).copy()
    }
    val ctx = TaskContext.empty()

    // Use small batch size to create many batches
    val batchIter = ArrowConverters.toBatchIterator(
      projectedRows.iterator, schema, 7, null, true, false, ctx)

    val out = new ByteArrayOutputStream()
    Utils.tryWithResource(new DataOutputStream(out)) { dataOut =>
      val writer = new ArrowBatchStreamWriter(schema, dataOut, null, true, false)
      writer.writeBatches(batchIter)
      writer.end()
    }

    val (outputRowIter, outputSchema) = ArrowConverters.
      fromIPCStreamWithIterator(out.toByteArray, ctx)
    assert(outputRowIter.peakMemoryAllocation == 0)
    val proj = UnsafeProjection.create(schema)
    assert(outputSchema == schema)
    val outputRows = outputRowIter.map(proj(_).copy()).toList
    assert(outputRowIter.peakMemoryAllocation > 0)
    assert(outputRowIter.allocatedMemory == 0)
    assert(outputRows.length == inputRows.length)

    outputRows.zipWithIndex.foreach { case (row, i) =>
      assert(row.getInt(0) == i)
      assert(row.getUTF8String(1).toString == s"test-$i")
      if (i % 2 == 0) {
        assert(row.isNullAt(2))
      } else {
        val nested = row.getStruct(2, 1)
        assert(nested.getInt(0) == i * 3)
      }
      val expectedBytes = Array(i, i + 1, i + 2).map(_.toByte)
      assert(row.getBinary(3).sameElements(expectedBytes))
    }
  }

  test("IPC stream partial consumption metrics validation") {
    val inputRows = (0 until 30).map(InternalRow(_))
    val schema = StructType(Seq(StructField("int", IntegerType, nullable = true)))
    val ctx = TaskContext.empty()
    val batchSize = 7

    val batchIter = ArrowConverters.toBatchIterator(
      inputRows.iterator, schema, batchSize, null, true, false, ctx)

    val out = new ByteArrayOutputStream()
    Utils.tryWithResource(new DataOutputStream(out)) { dataOut =>
      val writer = new ArrowBatchStreamWriter(schema, dataOut, null, true, false)
      writer.writeBatches(batchIter)
      writer.end()
    }

    val (iterator, outputSchema) = ArrowConverters.fromIPCStreamWithIterator(out.toByteArray, ctx)
    assert(outputSchema == schema)
    assert(iterator.peakMemoryAllocation == 0)

    // Initially no batches loaded
    assert(iterator.batchesLoaded == 0)
    assert(iterator.totalRowsProcessed == 0)

    // Consume first 10 rows (should load 2 batches: 7 + 3)
    val firstBatch = iterator.take(10).toList
    assert(firstBatch.length == 10)

    // After consuming 10 rows, we should have loaded at least 2 batches
    assert(iterator.batchesLoaded >= 2,
      s"Expected at least 2 batches loaded after 10 rows, got ${iterator.batchesLoaded}")
    assert(iterator.totalRowsProcessed >= 10,
      s"Expected at least 10 rows processed, got ${iterator.totalRowsProcessed}")

    // Consume remaining rows
    val remainingRows = iterator.toList
    val totalConsumed = firstBatch.length + remainingRows.length
    assert(totalConsumed == inputRows.length)
    assert(iterator.peakMemoryAllocation > 0)
    assert(iterator.allocatedMemory == 0)

    // Final metrics should show all batches loaded
    val expectedBatches = Math.ceil(inputRows.length.toDouble / batchSize).toInt
    assert(iterator.batchesLoaded == expectedBatches,
      s"Expected $expectedBatches batches loaded, got ${iterator.batchesLoaded}")
    assert(iterator.totalRowsProcessed == inputRows.length,
      s"Expected ${inputRows.length} rows processed, got ${iterator.totalRowsProcessed}")
  }

  /** Test that a converted DataFrame to Arrow record batch equals batch read from JSON file */
  private def collectAndValidate(
      df: DataFrame,
      json: String,
      file: String,
      timeZoneId: String = null,
      errorOnDuplicatedFieldNames: Boolean = true): Unit = {
    // NOTE: coalesce to single partition because can only load 1 batch in validator
    val batchBytes = df.coalesce(1).toArrowBatchRdd.collect().head
    val tempFile = new File(tempDataPath, file)
    Files.writeString(tempFile.toPath, json)
    validateConversion(df.schema, batchBytes, tempFile, timeZoneId, errorOnDuplicatedFieldNames)
  }

  private def validateConversion(
      sparkSchema: StructType,
      batchBytes: Array[Byte],
      jsonFile: File,
      timeZoneId: String = null,
      errorOnDuplicatedFieldNames: Boolean = true,
      largeVarTypes: Boolean = false): Unit = {
    val allocator = new RootAllocator(Long.MaxValue)
    val jsonReader = new JsonFileReader(jsonFile, allocator)

    val arrowSchema = ArrowUtils.toArrowSchema(
      sparkSchema, timeZoneId, errorOnDuplicatedFieldNames, largeVarTypes)
    val jsonSchema = jsonReader.start()
    Validator.compareSchemas(arrowSchema, jsonSchema)

    val arrowRoot = VectorSchemaRoot.create(arrowSchema, allocator)
    val vectorLoader = new VectorLoader(arrowRoot)
    val arrowRecordBatch = ArrowConverters.loadBatch(batchBytes, allocator)
    vectorLoader.load(arrowRecordBatch)
    val jsonRoot = jsonReader.read()
    Validator.compareVectorSchemaRoot(arrowRoot, jsonRoot)

    jsonRoot.close()
    jsonReader.close()
    arrowRecordBatch.close()
    arrowRoot.close()
    allocator.close()
  }
}
