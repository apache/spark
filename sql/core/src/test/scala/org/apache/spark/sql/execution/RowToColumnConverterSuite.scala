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

package org.apache.spark.sql.execution

import org.apache.spark.SparkFunSuite
import org.apache.spark.memory.MemoryMode
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.types.ops.FileTypeOps
import org.apache.spark.sql.catalyst.util.{ArrayBasedMapData, ArrayData, GenericArrayData}
import org.apache.spark.sql.execution.vectorized.{OffHeapColumnVector, OnHeapColumnVector, WritableColumnVector}
import org.apache.spark.sql.test.ExamplePointUDT
import org.apache.spark.sql.types._
import org.apache.spark.sql.vectorized.{ColumnarBatch, ColumnVector}
import org.apache.spark.unsafe.types.{TimestampNanosVal, UTF8String}
import org.apache.spark.util.ArrayImplicits._

private class StructBackedUDT extends UserDefinedType[InternalRow] {
  override def sqlType: DataType = new StructType().add("x", IntegerType).add("y", IntegerType)
  override def serialize(obj: InternalRow): Any = obj
  override def deserialize(datum: Any): InternalRow = datum.asInstanceOf[InternalRow]
  override def userClass: Class[InternalRow] = classOf[InternalRow]
}

class RowToColumnConverterSuite extends SparkFunSuite {
  test("OBJECT nested nullable row conversion") {
    val nested = SqlObjectType(Array(StructField("value", IntegerType)))
    val outer = SqlObjectType(Array(StructField("nested", nested)))
    val schema = StructType(Seq(StructField("object", outer)))
    val rows = Seq(InternalRow(InternalRow(InternalRow(42))),
      InternalRow(InternalRow(InternalRow(null))), InternalRow(InternalRow(null)),
      InternalRow(InternalRow(InternalRow(43))), InternalRow(null))
    val vector = convertRows(rows, schema).head
    try {
      assert(vector.getStruct(0).getStruct(0, 1).getInt(0) == 42)
      assert(vector.getStruct(1).getStruct(0, 1).isNullAt(0))
      assert(!vector.isNullAt(2))
      assert(vector.getStruct(2).isNullAt(0))
      assert(vector.getStruct(3).getStruct(0, 1).getInt(0) == 43)
      assert(vector.isNullAt(4))
    } finally {
      vector.close()
    }
  }

  def convertRows(rows: Seq[InternalRow], schema: StructType): Seq[WritableColumnVector] = {
    val converter = new RowToColumnConverter(schema)
    val vectors =
      schema.map(f => new OnHeapColumnVector(5, f.dataType)).toArray[WritableColumnVector]
    for (row <- rows) {
      converter.convert(row, vectors)
    }
    vectors.toImmutableArraySeq
  }

  test("integer column") {
    val schema = StructType(Seq(StructField("i", IntegerType)))
    val rows = (0 until 100).map(i => InternalRow(i))
    val vectors = convertRows(rows, schema)
    rows.zipWithIndex.map { case (row, i) =>
      assert(vectors.head.getInt(i) === row.getInt(0))
    }
  }

  test("array column") {
    val schema = StructType(Seq(StructField("a", ArrayType(IntegerType))))
    val rows = (0 until 100).map { i =>
      InternalRow(new GenericArrayData(0 until i))
    }
    val vectors = convertRows(rows, schema)
    rows.zipWithIndex.map { case (row, i) =>
      assert(vectors.head.getArray(i).array().array === row.getArray(0).array)
    }
  }

  test("non-nullable array column with null elements") {
    val arrayType = ArrayType(IntegerType, containsNull = true)
    val schema = StructType(Seq(StructField("a", arrayType, nullable = false)))
    val rows = (0 until 100).map { i =>
      InternalRow(new GenericArrayData((0 until i).map { j =>
        if (j % 3 == 0) {
          null
        } else {
          j
        }
      }))
    }
    val vectors = convertRows(rows, schema)
    rows.zipWithIndex.map { case (row, i) =>
      assert(vectors.head.getArray(i).array().array === row.getArray(0).array)
    }
  }

  test("nested array column") {
    val arrayType = ArrayType(ArrayType(IntegerType))
    val schema = StructType(Seq(StructField("a", arrayType)))
    val rows = (0 until 100).map { i =>
      InternalRow(new GenericArrayData((0 until i).map(j => new GenericArrayData(0 until j))))
    }
    val vectors = convertRows(rows, schema)
    rows.zipWithIndex.map { case (row, i) =>
      val result = vectors.head.getArray(i).array().array
        .map(_.asInstanceOf[ArrayData].array)
      val expected = row.getArray(0).array
        .map(_.asInstanceOf[ArrayData].array)
      assert(result === expected)
    }
  }

  test("map column") {
    val mapType = MapType(IntegerType, StringType)
    val schema = StructType(Seq(StructField("m", mapType)))
    val rows = (0 until 100).map { i =>
      InternalRow(new ArrayBasedMapData(
        new GenericArrayData(0 until i),
        new GenericArrayData((0 until i).map(j => UTF8String.fromString(s"str$j")))))
    }
    val vectors = convertRows(rows, schema)
    rows.zipWithIndex.map { case (row, i) =>
      val result = vectors.head.getMap(i)
      val expected = row.getMap(0)
      assert(result.keyArray().array().array === expected.keyArray().array)
      assert(result.valueArray().array().array === expected.valueArray().array)
    }
  }

  test("SPARK-59273: CHAR/VARCHAR columns") {
    val schema = StructType(Seq(
      StructField("c", CharType(3)),
      StructField("v", VarcharType(3)),
      StructField("a", ArrayType(CharType(3)))))
    val rows = Seq(InternalRow(
      UTF8String.fromString("a  "),
      UTF8String.fromString("bc"),
      new GenericArrayData(Seq(UTF8String.fromString("d  ")))))
    val vectors = convertRows(rows, schema)

    assert(vectors(0).getUTF8String(0).toString === "a  ")
    assert(vectors(1).getUTF8String(0).toString === "bc")
    assert(vectors(2).getArray(0).getUTF8String(0).toString === "d  ")
  }

  test("non-nullable map column with null values") {
    val mapType = MapType(IntegerType, StringType, valueContainsNull = true)
    val schema = StructType(Seq(StructField("m", mapType, nullable = false)))
    val rows = (0 until 100).map { i =>
      InternalRow(new ArrayBasedMapData(
        new GenericArrayData(0 until i),
        new GenericArrayData((0 until i).map { j =>
          if (j % 3 == 0) {
            null
          } else {
            UTF8String.fromString(s"str$j")
          }
        })))
    }
    val vectors = convertRows(rows, schema)
    rows.zipWithIndex.map { case (row, i) =>
      val result = vectors.head.getMap(i)
      val expected = row.getMap(0)
      assert(result.keyArray().array().array === expected.keyArray().array)
      assert(result.valueArray().array().array === expected.valueArray().array)
    }
  }

  test("TimestampNTZNanosType column roundtrip") {
    Seq(7, 8, 9).foreach { precision =>
      val t = TimestampNTZNanosType(precision)
      val schema = StructType(Seq(StructField("ts", t)))
      val values = Seq(
        TimestampNanosVal.fromParts(0L, 0.toShort),
        TimestampNanosVal.fromParts(1_000_000L, 999.toShort),
        TimestampNanosVal.fromParts(-1L, 123.toShort))
      val rows = values.map(v => InternalRow(v))
      val vectors = convertRows(rows, schema)
      values.zipWithIndex.foreach { case (v, i) =>
        assert(vectors.head.getTimestampNTZNanos(i) === v)
      }
    }
  }

  test("TimestampNTZNanosType column with nulls") {
    val t = TimestampNTZNanosType(9)
    val schema = StructType(Seq(StructField("ts", t, nullable = true)))
    val rows = Seq(
      InternalRow(TimestampNanosVal.fromParts(100L, 42.toShort)),
      InternalRow(null),
      InternalRow(TimestampNanosVal.fromParts(200L, 1.toShort)))
    val vectors = convertRows(rows, schema)
    assert(vectors.head.getTimestampNTZNanos(0) === TimestampNanosVal.fromParts(100L, 42.toShort))
    assert(vectors.head.isNullAt(1))
    assert(vectors.head.getTimestampNTZNanos(2) === TimestampNanosVal.fromParts(200L, 1.toShort))
  }

  test("TimestampLTZNanosType column roundtrip") {
    Seq(7, 8, 9).foreach { precision =>
      val t = TimestampLTZNanosType(precision)
      val schema = StructType(Seq(StructField("ts", t)))
      val values = Seq(
        TimestampNanosVal.fromParts(0L, 0.toShort),
        TimestampNanosVal.fromParts(1_000_000L, 999.toShort),
        TimestampNanosVal.fromParts(-1L, 123.toShort))
      val rows = values.map(v => InternalRow(v))
      val vectors = convertRows(rows, schema)
      values.zipWithIndex.foreach { case (v, i) =>
        assert(vectors.head.getTimestampLTZNanos(i) === v)
      }
    }
  }

  test("TimestampLTZNanosType column with nulls") {
    val t = TimestampLTZNanosType(9)
    val schema = StructType(Seq(StructField("ts", t, nullable = true)))
    val rows = Seq(
      InternalRow(TimestampNanosVal.fromParts(100L, 42.toShort)),
      InternalRow(null),
      InternalRow(TimestampNanosVal.fromParts(200L, 1.toShort)))
    val vectors = convertRows(rows, schema)
    assert(vectors.head.getTimestampLTZNanos(0) === TimestampNanosVal.fromParts(100L, 42.toShort))
    assert(vectors.head.isNullAt(1))
    assert(vectors.head.getTimestampLTZNanos(2) === TimestampNanosVal.fromParts(200L, 1.toShort))
  }

  test("TimeType column roundtrip") {
    Seq(0, 3, 6).foreach { precision =>
      val schema = StructType(Seq(StructField("t", TimeType(precision))))
      val values = Seq(0L, 12L * 60 * 60 * 1000 * 1000 * 1000, 86399999999999L)
      val rows = values.map(v => InternalRow(v))
      val vectors = convertRows(rows, schema)
      values.zipWithIndex.foreach { case (v, i) =>
        assert(vectors.head.getLong(i) === v)
      }
    }
  }

  test("TimeType column with nulls") {
    val schema = StructType(Seq(StructField("t", TimeType(6), nullable = true)))
    val rows = Seq(
      InternalRow(0L),
      InternalRow(null),
      InternalRow(86399999999999L))
    val vectors = convertRows(rows, schema)
    assert(vectors.head.getLong(0) === 0L)
    assert(vectors.head.isNullAt(1))
    assert(vectors.head.getLong(2) === 86399999999999L)
  }

  test("FileType columns, with null values, null fields and nested FILEs") {
    def file(uri: String, size: java.lang.Long, inline: Array[Byte]): InternalRow =
      InternalRow(UTF8String.fromString(uri), null, size, null, null, inline)
    val f1 = file("s3://bucket/a.pdf", 10L, Array[Byte](1, 2))
    val f2 = file("/b.txt", null, null)
    val fileStruct = new StructType().add("f", FileType())
    val schema = new StructType()
      .add("f", FileType.external)
      .add("fs", ArrayType(FileType(), containsNull = true))
      .add("s", fileStruct)
    val rows = Seq(
      InternalRow(f1, new GenericArrayData(Array[Any](f2, null)), InternalRow(f2)),
      InternalRow(null, null, InternalRow(null)),
      InternalRow(f2, new GenericArrayData(Array[Any](f1)), null))
    def toFileRef(row: InternalRow): FileRef = FileTypeOps.toFileRef(row)
    Seq(MemoryMode.ON_HEAP, MemoryMode.OFF_HEAP).foreach { mode =>
      val vectors = schema.map { f =>
        if (mode == MemoryMode.ON_HEAP) new OnHeapColumnVector(5, f.dataType)
        else new OffHeapColumnVector(5, f.dataType)
      }.toArray[WritableColumnVector]
      try {
        // A FILE vector has one child vector per field.
        assert(vectors.head.getChild(FileType.FIELDS.length - 1) != null)
        val converter = new RowToColumnConverter(schema)
        rows.foreach(converter.convert(_, vectors))
        val batch = new ColumnarBatch(vectors.toArray[ColumnVector], rows.length)
        val numFields = FileType.FIELDS.length

        val r0 = batch.getRow(0)
        assert(toFileRef(r0.getStruct(0, numFields)) === toFileRef(f1), mode)
        assert(toFileRef(r0.get(0, FileType.external).asInstanceOf[InternalRow]) === toFileRef(f1))
        val array = r0.getArray(1)
        assert(toFileRef(array.getStruct(0, numFields)) === toFileRef(f2), mode)
        assert(array.isNullAt(1), mode)
        assert(toFileRef(r0.getStruct(2, 1).getStruct(0, numFields)) === toFileRef(f2), mode)

        val r1 = batch.getRow(1)
        assert(r1.isNullAt(0) && r1.isNullAt(1), mode)
        assert(r1.getStruct(2, 1).isNullAt(0), mode)

        val r2 = batch.getRow(2)
        assert(toFileRef(r2.getStruct(0, numFields)) === toFileRef(f2), mode)
        assert(toFileRef(r2.getArray(1).getStruct(0, numFields)) === toFileRef(f1), mode)
        assert(r2.isNullAt(2), mode)
      } finally {
        vectors.foreach(_.close())
      }
    }
  }

  test("SPARK-60325: null type column") {
    Seq(
      StructType(Seq(StructField("n", NullType))),
      StructType(Seq(StructField("n", NullType, nullable = false)))).foreach { schema =>
      val vectors = convertRows(Seq.fill(10)(InternalRow(null)), schema)
      (0 until 10).foreach(i => assert(vectors.head.isNullAt(i)))
    }
  }

  test("SPARK-60325: reused null type vectors do not grow across batches") {
    val batchSize = 10
    val schema = StructType(Seq(
      StructField("n", NullType),
      StructField("s", new StructType().add("n", NullType))))
    val converter = new RowToColumnConverter(schema)
    val vectors =
      schema.map(f => new OnHeapColumnVector(5, f.dataType)).toArray[WritableColumnVector]
    (0 until 5).foreach { _ =>
      vectors.foreach(_.reset())
      (0 until batchSize).foreach { i =>
        converter.convert(InternalRow(null, if (i % 2 == 0) null else InternalRow(null)), vectors)
      }
      // Nulls of a top-level NullType column are not appended at all.
      assert(vectors(0).getElementsAppended === 0)
      // A null struct appends a null to its NullType child, which reset() must clear.
      assert(vectors(1).getChild(0).getElementsAppended <= batchSize)
      (0 until batchSize).foreach { i =>
        assert(vectors(0).isNullAt(i))
        assert(vectors(1).isNullAt(i) === (i % 2 == 0))
        if (i % 2 == 1) assert(vectors(1).getStruct(i).isNullAt(0))
      }
    }
  }

  test("SPARK-60325: user-defined type columns hold their SQL type") {
    // A null of a struct-backed type must be appended as a struct.
    val arrayBacked = new ExamplePointUDT
    val arrayRows = Seq(InternalRow(new GenericArrayData(Array(1.0, 2.0))), InternalRow(null))
    val arrayVectors = convertRows(arrayRows, StructType(Seq(StructField("p", arrayBacked))))
    assert(arrayVectors.head.getArray(0).toDoubleArray() === Array(1.0, 2.0))
    assert(arrayVectors.head.isNullAt(1))

    val structBacked = new StructBackedUDT
    val structRows = Seq(InternalRow(InternalRow(1, 2)), InternalRow(null))
    val structVectors = convertRows(structRows, StructType(Seq(StructField("s", structBacked))))
    assert(structVectors.head.getStruct(0).getInt(0) === 1)
    assert(structVectors.head.getStruct(0).getInt(1) === 2)
    assert(structVectors.head.isNullAt(1))
  }

  test("multiple columns") {
    val schema = StructType(
      Seq(StructField("s", ShortType), StructField("i", IntegerType), StructField("l", LongType)))
    val rows = (0 until 100).map { i =>
      InternalRow((3 * i).toShort, 3 * i + 1, (3 * i + 2).toLong)
    }
    val vectors = convertRows(rows, schema)
    rows.zipWithIndex.map { case (row, i) =>
      assert(vectors(0).getShort(i) === row.getShort(0))
      assert(vectors(1).getInt(i) === row.getInt(1))
      assert(vectors(2).getLong(i) === row.getLong(2))
    }
  }
}
