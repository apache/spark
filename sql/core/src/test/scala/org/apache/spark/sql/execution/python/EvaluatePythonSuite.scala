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

package org.apache.spark.sql.execution.python

import org.apache.spark.{SparkFunSuite, SparkIllegalArgumentException, SparkRuntimeException}
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema
import org.apache.spark.sql.catalyst.util.STUtils
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.{BinaryView, UTF8String}

class EvaluatePythonSuite extends SparkFunSuite {

  // POINT(1 2) in WKB, little-endian.
  private val pointWkb: Array[Byte] = "010100000000000000000031400000000000001C40"
    .grouped(2).map(Integer.parseInt(_, 16).toByte).toArray

  private def pyGeo(srid: Int, wkb: Array[Byte]): java.util.HashMap[String, Any] = {
    val m = new java.util.HashMap[String, Any]()
    m.put("srid", srid)
    m.put("wkb", wkb)
    m
  }

  // ----- GeographyType -----

  test("makeFromJava(GeographyType): preserves per-row SRID for fixed-SRID columns") {
    // Geography supports a variety of geographic SRIDs beyond the default 4326. Ensure that the
    // SRID is preserved on the Python -> Catalyst conversion path.
    Seq(4267, 4269, 4326, 4612, 37001, 104030).foreach { srid =>
      val convert = EvaluatePython.makeFromJava(GeographyType(srid))
      val result = convert(pyGeo(srid, pointWkb))
      assert(result.isInstanceOf[BinaryView])
      assert(STUtils.stGeogSrid(result.asInstanceOf[BinaryView]) === srid)
    }
  }

  test("makeFromJava(GeographyType ANY): preserves per-row SRID for mixed-SRID columns") {
    val convert = EvaluatePython.makeFromJava(GeographyType("ANY"))
    Seq(4267, 4269, 4326).foreach { srid =>
      val result = convert(pyGeo(srid, pointWkb))
      assert(result.isInstanceOf[BinaryView])
      assert(STUtils.stGeogSrid(result.asInstanceOf[BinaryView]) === srid)
    }
  }

  test("makeFromJava(GeographyType): rejects SRID mismatch on a fixed-SRID column") {
    val convert = EvaluatePython.makeFromJava(GeographyType(4326))
    checkError(
      exception = intercept[SparkRuntimeException] {
        convert(pyGeo(4267, pointWkb))
      },
      condition = "GEO_ENCODER_SRID_MISMATCH_ERROR",
      parameters = Map("type" -> "GEOGRAPHY", "valueSrid" -> "4267", "typeSrid" -> "4326"))
  }

  test("makeFromJava(GeographyType ANY): rejects non-geographic SRID") {
    val convert = EvaluatePython.makeFromJava(GeographyType("ANY"))
    // SRID 0 is not a geographic SRID; even mixed-SRID columns must reject it.
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        convert(pyGeo(0, pointWkb))
      },
      condition = "ST_INVALID_SRID_VALUE",
      parameters = Map("srid" -> "0"))
    // SRID 3857 is a valid Cartesian SRID but not geographic.
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        convert(pyGeo(3857, pointWkb))
      },
      condition = "ST_INVALID_SRID_VALUE",
      parameters = Map("srid" -> "3857"))
  }

  test("makeFromJava(GeographyType): null is preserved") {
    val convert = EvaluatePython.makeFromJava(GeographyType(4326))
    assert(convert(null) === null)
  }

  // ----- GeometryType -----

  test("makeFromJava(GeometryType): preserves per-row SRID for fixed-SRID columns") {
    // Geometry supports both the default SRID 0 and a variety of Cartesian/geographic SRIDs.
    Seq(0, 3857, 4267, 4269, 4326, 32601, 102964).foreach { srid =>
      val convert = EvaluatePython.makeFromJava(GeometryType(srid))
      val result = convert(pyGeo(srid, pointWkb))
      assert(result.isInstanceOf[BinaryView])
      assert(STUtils.stGeomSrid(result.asInstanceOf[BinaryView]) === srid)
    }
  }

  test("makeFromJava(GeometryType ANY): preserves per-row SRID for mixed-SRID columns") {
    val convert = EvaluatePython.makeFromJava(GeometryType("ANY"))
    Seq(0, 3857, 4267, 4269, 4326).foreach { srid =>
      val result = convert(pyGeo(srid, pointWkb))
      assert(result.isInstanceOf[BinaryView])
      assert(STUtils.stGeomSrid(result.asInstanceOf[BinaryView]) === srid)
    }
  }

  test("makeFromJava(GeometryType): rejects SRID mismatch on a fixed-SRID column") {
    val convert = EvaluatePython.makeFromJava(GeometryType(0))
    checkError(
      exception = intercept[SparkRuntimeException] {
        convert(pyGeo(4326, pointWkb))
      },
      condition = "GEO_ENCODER_SRID_MISMATCH_ERROR",
      parameters = Map("type" -> "GEOMETRY", "valueSrid" -> "4326", "typeSrid" -> "0"))
  }

  test("makeFromJava(GeometryType ANY): rejects unsupported SRID") {
    val convert = EvaluatePython.makeFromJava(GeometryType("ANY"))
    // SRID 1 is not a registered SRID, so even mixed-SRID columns must reject it.
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        convert(pyGeo(1, pointWkb))
      },
      condition = "ST_INVALID_SRID_VALUE",
      parameters = Map("srid" -> "1"))
  }

  test("makeFromJava(GeometryType): null is preserved") {
    val convert = EvaluatePython.makeFromJava(GeometryType(0))
    assert(convert(null) === null)
  }

  // ----- FileType -----

  private val fileRow: InternalRow = InternalRow(
    UTF8String.fromString("s3://bucket/a.pdf"), 0L, 11L, UTF8String.fromString("application/pdf"),
    UTF8String.fromString("ETAG:1"), null)

  test("FileType needs conversion in Python, also nested") {
    Seq(FileType(), FileType.external).foreach { ft =>
      assert(EvaluatePython.needConversionInPython(ft))
      assert(EvaluatePython.needConversionInPython(ArrayType(ft)))
      assert(EvaluatePython.needConversionInPython(MapType(StringType, ft)))
    }
  }

  test("SPARK-62609: UUID values contribute to the pickle batch byte cap") {
    val acc = new PickledSizeAccumulator
    for (asBytes <- Seq(false, true)) {
      val bytes = new Array[Byte](16)
      acc.addValue(bytes.length.toLong)
      val size = acc.getAndReset()
      val uuid = EvaluatePython.toJava(bytes, UuidType, asBytes, Some(acc))
      assert(uuid.asInstanceOf[EvaluatePython.BytesWrapper].data eq bytes)
      assert(acc.getAndReset() == size)
      val binary = EvaluatePython.toJava(bytes, BinaryType, asBytes, Some(acc))
      if (asBytes) {
        assert(binary.asInstanceOf[EvaluatePython.BytesWrapper].data eq bytes)
      } else {
        assert(binary.asInstanceOf[Array[Byte]] eq bytes)
      }
      assert(acc.getAndReset() == size)
      EvaluatePython.toJava(null, UuidType, asBytes, Some(acc))
      assert(acc.getAndReset() > 0L)
    }
  }

  test("toJava(FileType): a FILE value is a row of the FILE fields") {
    Seq(FileType(), FileType.external).foreach { ft =>
      val result = EvaluatePython.toJava(fileRow, ft, binaryAsBytes = true)
      assert(result.isInstanceOf[GenericRowWithSchema])
      val row = result.asInstanceOf[Row]
      assert(row.schema === FileType.asStruct)
      assert(row.toSeq === Seq("s3://bucket/a.pdf", 0L, 11L, "application/pdf", "ETAG:1", null))
      assert(EvaluatePython.toJava(null, ft, binaryAsBytes = true) === null)
    }
  }

  test("toJava(FileType): accounts the size of the value for the byte cap of a batch") {
    val acc = new PickledSizeAccumulator
    EvaluatePython.toJava(fileRow, FileType(), binaryAsBytes = true, Some(acc))
    // The strings are accounted at their length, so the estimate covers at least the payload.
    assert(acc.getAndReset() >= "s3://bucket/a.pdf".length + "application/pdf".length)
    EvaluatePython.toJava(null, FileType(), binaryAsBytes = true, Some(acc))
    assert(acc.getAndReset() > 0L)
  }

  test("toJava(FileType): the inline bytes are given as bytes") {
    val inline = Array[Byte](1, 2, 3)
    val row = InternalRow(null, null, 3L, null, null, inline)
    val result = EvaluatePython.toJava(row, FileType(), binaryAsBytes = true)
      .asInstanceOf[Row]
    assert(result.getAs[AnyRef](FileType.INLINE_INDEX)
      .isInstanceOf[EvaluatePython.BytesWrapper])
  }

  test("makeFromJava(FileType): builds the FILE row from the array of its fields") {
    Seq(FileType(), FileType.external).foreach { ft =>
      val convert = EvaluatePython.makeFromJava(ft)
      val result = convert(
        Array[Any]("s3://bucket/a.pdf", 0L, 11L, "application/pdf", "ETAG:1", null))
        .asInstanceOf[InternalRow]
      assert(result.numFields === FileType.FIELDS.length)
      assert(result.getUTF8String(FileType.URI_INDEX).toString === "s3://bucket/a.pdf")
      assert(result.getLong(FileType.OFFSET_INDEX) === 0L)
      assert(result.getLong(FileType.SIZE_INDEX) === 11L)
      assert(result.getUTF8String(FileType.CONTENT_TYPE_INDEX).toString === "application/pdf")
      assert(result.getUTF8String(FileType.CHECKSUM_INDEX).toString === "ETAG:1")
      assert(result.isNullAt(FileType.INLINE_INDEX))
      assert(convert(null) === null)
    }
  }

  test("makeFromJava(FileType): a value with inline bytes and no uri is valid") {
    val convert = EvaluatePython.makeFromJava(FileType())
    val inline = Array[Byte](1, 2, 3)
    val result = convert(Array[Any](null, null, 3L, null, null, inline))
      .asInstanceOf[InternalRow]
    assert(result.isNullAt(FileType.URI_INDEX))
    assert(result.getBinary(FileType.INLINE_INDEX).toSeq === inline.toSeq)
  }

  test("makeFromJava(FileType): rejects an array of the wrong length") {
    val convert = EvaluatePython.makeFromJava(FileType())
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        convert(Array[Any]("s3://bucket/a.pdf", 0L, 11L))
      },
      condition = "STRUCT_ARRAY_LENGTH_MISMATCH",
      parameters = Map("expected" -> "6", "actual" -> "3"))
  }

  test("makeFromJava(FileType): rejects a value with neither uri nor inline bytes") {
    val convert = EvaluatePython.makeFromJava(FileType())
    checkError(
      exception = intercept[SparkRuntimeException] {
        convert(Array[Any](null, null, 3L, "text/plain", null, null))
      },
      condition = "MALFORMED_FILE_REF.EMPTY_VALUE",
      parameters = Map.empty[String, String])
  }

  test("makeFromJava(FileType): converts a FILE nested in an array and a struct") {
    val dt = StructType(Seq(
      StructField("a", ArrayType(FileType())),
      StructField("s", StructType(Seq(StructField("f", FileType.external))))))
    val convert = EvaluatePython.makeFromJava(dt)
    val file = Array[Any]("s3://bucket/a.pdf", null, null, null, null, null)
    val list = new java.util.ArrayList[Any]()
    list.add(file)
    list.add(null)
    val result = convert(Array[Any](list, Array[Any](file))).asInstanceOf[InternalRow]
    val array = result.getArray(0)
    assert(array.numElements() === 2)
    assert(array.getStruct(0, FileType.FIELDS.length).getUTF8String(FileType.URI_INDEX)
      .toString === "s3://bucket/a.pdf")
    assert(array.isNullAt(1))
    assert(result.getStruct(1, 1).getStruct(0, FileType.FIELDS.length)
      .getUTF8String(FileType.URI_INDEX).toString === "s3://bucket/a.pdf")
  }
}
