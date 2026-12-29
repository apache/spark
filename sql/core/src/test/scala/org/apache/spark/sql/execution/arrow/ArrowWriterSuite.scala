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

import java.io.{DataOutputStream, IOException, OutputStream}

import scala.jdk.CollectionConverters._

import org.apache.arrow.vector.{TimeStampVector, VectorSchemaRoot, ViewVarBinaryVector, ViewVarCharVector}
import org.apache.arrow.vector.complex.ListViewVector
import org.apache.arrow.vector.types.pojo.{ArrowType, FieldType}

import org.apache.spark.{SparkArithmeticException, SparkFunSuite, SparkUnsupportedOperationException, TaskContext}
import org.apache.spark.sql.Row
import org.apache.spark.sql.YearUDT
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.encoders.ExpressionEncoder
import org.apache.spark.sql.catalyst.encoders.RowEncoder.{encoderFor => toRowEncoder}
import org.apache.spark.sql.catalyst.expressions.{GenericInternalRow, UnsafeProjection}
import org.apache.spark.sql.catalyst.util._
import org.apache.spark.sql.catalyst.util.{Geography => InternalGeography, Geometry => InternalGeometry}
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.ArrowUtils
import org.apache.spark.sql.vectorized._
import org.apache.spark.unsafe.types.{BinaryView, CalendarInterval, TimestampNanosVal, UTF8String}
import org.apache.spark.util.MaybeNull

class ArrowWriterSuite extends SparkFunSuite {

  test("SPARK-62609: UUIDs keep network order and nulls through Arrow IPC") {
    val schema = new StructType().add("id", UuidType).add("ids", ArrayType(UuidType))
    val bytes = Array.tabulate[Byte](16)(i => (i * 17).toByte)
    val writer = ArrowWriter.create(schema, "UTC")
    val out = new java.io.ByteArrayOutputStream()
    val stream = new org.apache.arrow.vector.ipc.ArrowStreamWriter(writer.root, null, out)
    try {
      writer.write(InternalRow(bytes, new GenericArrayData(Array[Any](bytes, null))))
      writer.write(InternalRow(null, null))
      writer.finish()
      stream.start()
      stream.writeBatch()
      stream.end()
    } finally {
      stream.close()
      writer.root.close()
    }

    val reader = new org.apache.arrow.vector.ipc.ArrowStreamReader(
      new java.io.ByteArrayInputStream(out.toByteArray), ArrowUtils.rootAllocator)
    try {
      assert(reader.loadNextBatch())
      val root = reader.getVectorSchemaRoot
      assert(ArrowUtils.fromArrowSchema(root.getSchema) == schema)
      val vector = root.getVector(0)
      val expected = java.util.UUID.fromString("00112233-4455-6677-8899-aabbccddeeff")
      assert(vector.getObject(0) == expected)
      val id = new ArrowColumnVector(vector)
      assert(id.getValueVector eq vector)
      assert(id.getBinary(0).sameElements(bytes))
      assert(id.isNullAt(1))
      val ids = new ArrowColumnVector(root.getVector(1))
      assert(ids.getArray(0).getBinary(0).sameElements(bytes))
      assert(ids.getArray(0).isNullAt(1))
      assert(ids.isNullAt(1))
    } finally {
      reader.close()
    }
  }

  test("SPARK-62609: read and write the tagged UUID storage vector without an extension") {
    val metadata = Map("ARROW:extension:name" -> "arrow.uuid").asJava
    val storage = new FieldType(true, new ArrowType.FixedSizeBinary(16), null, metadata)
    val field = new org.apache.arrow.vector.types.pojo.Field("id", storage, null)
    val root = VectorSchemaRoot.create(
      new org.apache.arrow.vector.types.pojo.Schema(Seq(field).asJava), ArrowUtils.rootAllocator)
    try {
      val writer = ArrowWriter.create(root)
      val bytes = Array.fill[Byte](16)(-1)
      writer.write(InternalRow(bytes))
      writer.write(InternalRow(null))
      writer.finish()
      val id = new ArrowColumnVector(root.getVector(0))
      assert(id.dataType() == UuidType)
      assert(id.getBinary(0).sameElements(bytes))
      assert(id.isNullAt(1))
    } finally {
      root.close()
    }
  }

  test("simple") {
    def check(
        dt: DataType,
        data: Seq[Any],
        timeZoneId: String = null,
        largeVarTypes: Boolean = false): Unit = {
      val datatype = dt match {
        case _: DayTimeIntervalType => DayTimeIntervalType()
        case _: YearMonthIntervalType => YearMonthIntervalType()
        case _: TimeType => TimeType()
        case u: UserDefinedType[_] => u.sqlType
        case tpe => tpe
      }
      val schema = new StructType().add("value", datatype, nullable = true)
      val writer = ArrowWriter.create(schema, timeZoneId)
      assert(writer.schema === schema)

      data.foreach { datum =>
        writer.write(InternalRow(datum))
      }
      writer.finish()

      val dataModified = data.map { datum =>
        dt match {
          case _: GeometryType => datum.asInstanceOf[BinaryView].getBytes
          case _: GeographyType => datum.asInstanceOf[BinaryView].getBytes
          case _ => datum
        }
      }

      val reader = new ArrowColumnVector(writer.root.getFieldVectors().get(0))
      dataModified.zipWithIndex.foreach {
        case (null, rowId) => assert(reader.isNullAt(rowId))
        case (datum, rowId) =>
          val value = datatype match {
            case BooleanType => reader.getBoolean(rowId)
            case ByteType => reader.getByte(rowId)
            case ShortType => reader.getShort(rowId)
            case IntegerType => reader.getInt(rowId)
            case LongType => reader.getLong(rowId)
            case FloatType => reader.getFloat(rowId)
            case DoubleType => reader.getDouble(rowId)
            case DecimalType.Fixed(precision, scale) => reader.getDecimal(rowId, precision, scale)
            case StringType => reader.getUTF8String(rowId)
            case BinaryType => reader.getBinary(rowId)
            case DateType => reader.getInt(rowId)
            case TimestampType => reader.getLong(rowId)
            case TimestampNTZType => reader.getLong(rowId)
            case _: TimeType => reader.getLong(rowId)
            case _: YearMonthIntervalType => reader.getInt(rowId)
            case _: DayTimeIntervalType => reader.getLong(rowId)
            case CalendarIntervalType => reader.getInterval(rowId)
            case _: GeometryType => reader.getBinaryView(rowId).getBytes
            case _: GeographyType => reader.getBinaryView(rowId).getBytes
          }
          assert(value === datum)
      }

      writer.root.close()
    }

    val wkbs = Seq("010100000000000000000031400000000000001c40",
      "010100000000000000000034400000000000003540")
      .map { x =>
        x.grouped(2).map(Integer.parseInt(_, 16).toByte).toArray
    }

    val geographies = wkbs.map(x => InternalGeography.fromWkb(x, 4326).getValue)
    val geographies4267 = wkbs.map(x => InternalGeography.fromWkb(x, 4267).getValue)
    val geographies4269 = wkbs.map(x => InternalGeography.fromWkb(x, 4269).getValue)
    val geometries = wkbs.map(x => InternalGeometry.fromWkb(x, 0).getValue)
    val mixedGeometries = wkbs.zip(Seq(0, 4326)).map {
      case (g, srid) => InternalGeometry.fromWkb(g, srid).getValue
    }
    val mixedGeographies = wkbs.zip(Seq(4267, 4269)).map {
      case (g, srid) => InternalGeography.fromWkb(g, srid).getValue
    }

    check(GeometryType(0), geometries)
    check(GeographyType(4326), geographies)
    check(GeographyType(4267), geographies4267)
    check(GeographyType(4269), geographies4269)
    check(GeometryType("ANY"), mixedGeometries)
    check(GeographyType("ANY"), geographies)
    check(GeographyType("ANY"), mixedGeographies)
    check(BooleanType, Seq(true, null, false))
    check(ByteType, Seq(1.toByte, 2.toByte, null, 4.toByte))
    check(ShortType, Seq(1.toShort, 2.toShort, null, 4.toShort))
    check(IntegerType, Seq(1, 2, null, 4))
    check(LongType, Seq(1L, 2L, null, 4L))
    check(FloatType, Seq(1.0f, 2.0f, null, 4.0f))
    check(DoubleType, Seq(1.0d, 2.0d, null, 4.0d))
    check(DecimalType.SYSTEM_DEFAULT, Seq(Decimal(1), Decimal(2), null, Decimal(4)))
    check(StringType, Seq("a", "b", null, "d").map(UTF8String.fromString))
    check(StringType, Seq("a", "b", null, "d").map(UTF8String.fromString), null, true)
    check(BinaryType, Seq("a".getBytes(), "b".getBytes(), null, "d".getBytes()))
    check(BinaryType, Seq("a".getBytes(), "b".getBytes(), null, "d".getBytes()), null, true)
    check(DateType, Seq(0, 1, 2, null, 4))
    check(TimestampType, Seq(0L, 3.6e9.toLong, null, 8.64e10.toLong), "America/Los_Angeles")
    check(TimestampNTZType, Seq(0L, 3.6e9.toLong, null, 8.64e10.toLong))
    DataTypeTestUtils.timeTypes.foreach(check(_, Seq(0L, 4.32e4.toLong, null, 3723123456789L)))
    check(NullType, Seq(null, null, null))
    DataTypeTestUtils.yearMonthIntervalTypes
      .foreach(check(_, Seq(null, 0, 1, -1, Int.MaxValue, Int.MinValue)))
    DataTypeTestUtils.dayTimeIntervalTypes.foreach(check(_,
      Seq(null, 0L, 1000L, -1000L, (Long.MaxValue - 807L), (Long.MinValue + 808L))))
    check(CalendarIntervalType,
      Seq(new CalendarInterval(1, 2, 3),
        new CalendarInterval(11, 22, 33),
        new CalendarInterval(-1, -2, -3),
        new CalendarInterval(-11, -22, -33),
        null))
    check(new YearUDT, Seq(2020, 2021, null, 2022))
  }

  test("view vectors are rejected with UNSUPPORTED_ARROWTYPE") {
    // The view types are readable through ArrowColumnVector but have no field writers; the error
    // must name the Arrow type, not the Spark type its schema maps to.
    val allocator = ArrowUtils.rootAllocator.newChildAllocator("view", 0, Long.MaxValue)
    val listView = ListViewVector.empty("arr", allocator)
    listView.addOrGetVector(FieldType.nullable(new ArrowType.Int(8 * 4, true)))
    val vectors = Seq(
      new ViewVarCharVector("str", allocator),
      new ViewVarBinaryVector("bin", allocator),
      listView)
    vectors.foreach { vector =>
      checkError(
        exception = intercept[SparkUnsupportedOperationException] {
          ArrowWriter.createFieldWriter(vector)
        },
        condition = "UNSUPPORTED_ARROWTYPE",
        parameters = Map("typeName" -> vector.getField.getType.toString))
      vector.close()
    }
    allocator.close()
  }

  test("timestamp nanos round-trip") {
    // Decompose an int64 epoch-nanoseconds value into the (epochMicros, nanosWithinMicro) pair,
    // matching how the Arrow reader reconstructs it.
    def fromEpochNanos(nanos: Long): TimestampNanosVal =
      TimestampNanosVal.fromParts(Math.floorDiv(nanos, 1000L), Math.floorMod(nanos, 1000L).toShort)

    val values = Seq(
      TimestampNanosVal.fromParts(0L, 0.toShort),
      TimestampNanosVal.fromParts(0L, 999.toShort),
      TimestampNanosVal.fromParts(1234567L, 7.toShort),
      // pre-epoch instant with a sub-microsecond remainder
      TimestampNanosVal.fromParts(-1234567L, 13.toShort),
      // large positive/negative epoch-nanoseconds within the representable range
      fromEpochNanos(9000000000000000000L),
      fromEpochNanos(-9000000000000000000L),
      // the Arrow limits: the int64 minimum itself is NaT in pandas (see the test below)
      fromEpochNanos(Long.MaxValue),
      fromEpochNanos(Long.MinValue + 1))

    def check(dt: DataType, timeZoneId: String, grid: Int): Unit = {
      val schema = new StructType().add("value", dt, nullable = true)
      val writer = ArrowWriter.create(schema, timeZoneId)
      assert(writer.schema === schema)
      // Append a trailing null to exercise the null path.
      (values.map(Option(_)) :+ None).foreach { v =>
        writer.write(InternalRow(v.orNull))
      }
      writer.finish()

      val vector = writer.root.getFieldVectors().get(0).asInstanceOf[TimeStampVector]
      val reader = new ArrowColumnVector(vector)
      values.zipWithIndex.foreach { case (v, rowId) =>
        assert(vector.get(rowId) === v.epochMicros * 1000L + v.nanosWithinMicro)
        val got = dt match {
          case _: TimestampNTZNanosType => reader.getTimestampNTZNanos(rowId)
          case _: TimestampLTZNanosType => reader.getTimestampLTZNanos(rowId)
        }
        assert(got.epochMicros === v.epochMicros)
        assert(got.nanosWithinMicro === v.nanosWithinMicro / grid * grid)
      }
      assert(reader.isNullAt(values.length))
      writer.root.close()
    }

    check(TimestampNTZNanosType(9), null, grid = 1)
    check(TimestampLTZNanosType(9), "UTC", grid = 1)
    // The writer packs the full value regardless of precision; the reader floors it.
    check(TimestampNTZNanosType(7), null, grid = 100)
    check(TimestampLTZNanosType(7), "UTC", grid = 100)
  }

  test("timestamp nanos array elements and map keys / values are floored on read") {
    def ts(nanosWithinMicro: Int): TimestampNanosVal =
      TimestampNanosVal.fromParts(123456L, nanosWithinMicro.toShort)
    val schema = new StructType()
      .add("arr", ArrayType(TimestampNTZNanosType(7)))
      .add("map", MapType(TimestampNTZNanosType(7), TimestampLTZNanosType(8)))
    val writer = ArrowWriter.create(schema, "UTC")
    writer.write(InternalRow(
      new GenericArrayData(Array[Any](ts(789), null)),
      new ArrayBasedMapData(
        new GenericArrayData(Array[Any](ts(789), ts(812))),
        new GenericArrayData(Array[Any](ts(789), null)))))
    writer.finish()

    val arr = new ArrowColumnVector(writer.root.getFieldVectors().get(0)).getArray(0)
    assert(arr.getTimestampNTZNanos(0) === ts(700))
    assert(arr.isNullAt(1))
    val map = new ArrowColumnVector(writer.root.getFieldVectors().get(1)).getMap(0)
    assert(map.keyArray().getTimestampNTZNanos(0) === ts(700))
    assert(map.keyArray().getTimestampNTZNanos(1) === ts(800))
    assert(map.valueArray().getTimestampLTZNanos(0) === ts(780))
    assert(map.valueArray().isNullAt(1))
    writer.root.close()
  }

  test("timestamp nanos out of range raises DATETIME_OVERFLOW") {
    def check(dt: DataType, timeZoneId: String): Unit = {
      val schema = new StructType().add("value", dt, nullable = true)
      val writer = ArrowWriter.create(schema, timeZoneId)
      // epochMicros past the int64 epoch-nanosecond range overflows when packed, but still
      // renders as a valid Instant/LocalDateTime in the error message. One nanosecond past either
      // limit overflows too.
      Seq(
        TimestampNanosVal.fromParts(Long.MaxValue / 1000L + 1L, 0.toShort),
        TimestampNanosVal.fromParts(Long.MaxValue / 1000L, 808.toShort),
        TimestampNanosVal.fromParts(Long.MinValue / 1000L - 1L, 191.toShort)).foreach { v =>
        val e = intercept[SparkArithmeticException] {
          writer.write(InternalRow(v))
        }
        assert(e.getCondition === "DATETIME_OVERFLOW")
        assert(e.getMessage.contains("Arrow INT64"))
      }
      // The int64 minimum is rejected too: pandas/numpy read it as NaT.
      val int64Min = TimestampNanosVal.fromParts(Long.MinValue / 1000L - 1L, 192.toShort)
      val rendered = dt match {
        case _: TimestampNTZNanosType => "1677-09-21T00:12:43.145224192"
        case _ => "1677-09-21T00:12:43.145224192Z"
      }
      checkError(
        exception = intercept[SparkArithmeticException] {
          writer.write(InternalRow(int64Min))
        },
        condition = "DATETIME_OVERFLOW",
        parameters = Map("operation" ->
          (s"write the timestamp value $rendered as Arrow INT64 epoch-nanoseconds " +
            "(supported range: 1677-09-21T00:12:43.145224193Z to 2262-04-11T23:47:16.854775807Z)")))
      writer.root.close()
    }

    check(TimestampNTZNanosType(9), null)
    check(TimestampLTZNanosType(9), "UTC")
  }

  test("timestamp nanos lossless struct round-trip covers the full value domain") {
    // The default int64 epoch-nanoseconds mapping only covers roughly years 1677-2262 (see the
    // DATETIME_OVERFLOW test above). The lossless struct representation stores the raw
    // (epochMicros, nanosWithinMicro) pair, so the full domain of the Spark types (years
    // 0001-9999) must round-trip -- including values that overflow the default mapping.
    def losslessWriter(schema: StructType): ArrowWriter = {
      val arrowSchema =
        ArrowUtils.toArrowSchema(schema, null, true, false, losslessInternalTypes = true)
      val root = VectorSchemaRoot.create(arrowSchema, ArrowUtils.rootAllocator)
      ArrowWriter.create(root)
    }

    val values = Seq(
      TimestampNanosVal.fromParts(0L, 0.toShort),
      TimestampNanosVal.fromParts(1234567L, 789.toShort),
      // pre-epoch instant with a sub-microsecond remainder
      TimestampNanosVal.fromParts(-1234567L, 13.toShort),
      // 9999-12-31T23:59:59.999999999: epochNanos would be ~2.5e20, far past Long.MaxValue
      TimestampNanosVal.fromParts(253402300799999999L, 999.toShort),
      // 0001-01-01T00:00:00.000000001: epochNanos would be ~-6.2e19, far below Long.MinValue
      TimestampNanosVal.fromParts(-62135596800000000L, 1.toShort))

    def check(dt: DataType): Unit = {
      val schema = new StructType().add("value", dt, nullable = true)
      val writer = losslessWriter(schema)
      (values.map(Option(_)) :+ None).foreach(v => writer.write(InternalRow(v.orNull)))
      writer.finish()

      val reader = new ArrowColumnVector(writer.root.getFieldVectors().get(0))
      assert(reader.dataType() === dt)
      values.zipWithIndex.foreach { case (v, rowId) =>
        val got = dt match {
          case _: TimestampNTZNanosType => reader.getTimestampNTZNanos(rowId)
          case _: TimestampLTZNanosType => reader.getTimestampLTZNanos(rowId)
        }
        assert(got === v)
      }
      assert(reader.isNullAt(values.length))
      writer.root.close()
    }

    check(TimestampNTZNanosType(9))
    check(TimestampLTZNanosType(9))
    // Precision is schema metadata, not part of the value encoding.
    check(TimestampNTZNanosType(7))
    check(TimestampLTZNanosType(7))
  }

  test("timestamp nanos lossless struct round-trip inside nested types") {
    val v1 = TimestampNanosVal.fromParts(253402300799999999L, 999.toShort)
    val v2 = TimestampNanosVal.fromParts(-62135596800000000L, 1.toShort)

    def losslessWriter(schema: StructType): ArrowWriter = {
      val arrowSchema =
        ArrowUtils.toArrowSchema(schema, null, true, false, losslessInternalTypes = true)
      val root = VectorSchemaRoot.create(arrowSchema, ArrowUtils.rootAllocator)
      ArrowWriter.create(root)
    }

    // array<timestamp_ntz(9)>
    {
      val schema = new StructType().add("arr", ArrayType(TimestampNTZNanosType(9)))
      val writer = losslessWriter(schema)
      writer.write(InternalRow(new GenericArrayData(Array[Any](v1, null, v2))))
      writer.finish()
      val reader = new ArrowColumnVector(writer.root.getFieldVectors().get(0))
      val arr = reader.getArray(0)
      assert(arr.numElements() === 3)
      assert(arr.getTimestampNTZNanos(0) === v1)
      assert(arr.isNullAt(1))
      assert(arr.getTimestampNTZNanos(2) === v2)
      writer.root.close()
    }

    // struct<ts: timestamp_ltz(9)>
    {
      val schema = new StructType()
        .add("struct", new StructType().add("ts", TimestampLTZNanosType(9)))
      val writer = losslessWriter(schema)
      writer.write(InternalRow(InternalRow(v1)))
      writer.finish()
      val reader = new ArrowColumnVector(writer.root.getFieldVectors().get(0))
      assert(reader.getStruct(0).getTimestampLTZNanos(0) === v1)
      writer.root.close()
    }

    // map<int, timestamp_ntz(9)>
    {
      val schema = new StructType().add("map", MapType(IntegerType, TimestampNTZNanosType(9)))
      val writer = losslessWriter(schema)
      writer.write(InternalRow(
        new ArrayBasedMapData(
          new GenericArrayData(Array[Any](1, 2)),
          new GenericArrayData(Array[Any](v1, v2)))))
      writer.finish()
      val reader = new ArrowColumnVector(writer.root.getFieldVectors().get(0))
      val map = reader.getMap(0)
      assert(map.numElements() === 2)
      assert(map.valueArray().getTimestampNTZNanos(0) === v1)
      assert(map.valueArray().getTimestampNTZNanos(1) === v2)
      writer.root.close()
    }
  }

  test("calendar interval overflow raises DATETIME_OVERFLOW at the conversion site") {
    // The default IntervalMonthDayNano mapping multiplies microseconds by 1000 into Arrow's
    // int64 nanosecond field. The overflow must surface as the structured DATETIME_OVERFLOW
    // (not a raw ArithmeticException), and the translation must be scoped to the conversion:
    // an unrelated (Spark)ArithmeticException raised by upstream evaluation must pass through
    // unchanged, which the writer guarantees by catching only around Math.multiplyExact.
    val schema = new StructType().add("value", CalendarIntervalType, nullable = true)
    val writer = ArrowWriter.create(schema, "UTC")
    // A normal interval still writes fine.
    writer.write(InternalRow(new CalendarInterval(1, 2, 3000000L)))
    val tooLarge = new CalendarInterval(0, 0, Long.MaxValue / 1000L + 1L)
    val e = intercept[SparkArithmeticException] {
      writer.write(InternalRow(tooLarge))
    }
    assert(e.getCondition === "DATETIME_OVERFLOW")
    assert(e.getMessage.contains("IntervalMonthDayNano"))

    // The other half of the invariant: an arithmetic exception raised by upstream evaluation
    // (here, a lazily-throwing getInterval standing in for e.g. an ANSI DIVIDE_BY_ZERO from a
    // WholeStageCodegen iterator) must escape unchanged -- the same instance, not relabeled as
    // DATETIME_OVERFLOW. SparkArithmeticException extends ArithmeticException, so this pins the
    // catch to the Math.multiplyExact expression: a future refactor that widened the try to
    // cover input.getInterval would fail here.
    val upstreamError = new SparkArithmeticException(
      errorClass = "DIVIDE_BY_ZERO",
      messageParameters = Map("config" -> "spark.sql.ansi.enabled"),
      context = Array.empty,
      summary = "")
    val throwingRow = new GenericInternalRow(Array[Any](new CalendarInterval(0, 0, 0L))) {
      override def getInterval(ordinal: Int): CalendarInterval = throw upstreamError
    }
    val escaped = intercept[SparkArithmeticException] {
      writer.write(throwingRow)
    }
    assert(escaped eq upstreamError,
      "the upstream exception must escape unchanged, not be wrapped or relabeled")
    assert(escaped.getCondition === "DIVIDE_BY_ZERO")
    writer.root.close()
  }

  test("calendar interval lossless struct round-trip covers the full value domain") {
    // The default IntervalMonthDayNano mapping only covers |microseconds| <= Long.MaxValue / 1000
    // (see the DATETIME_OVERFLOW test above). The lossless struct representation stores the raw
    // (months, days, microseconds) components, so the full Long microsecond domain must
    // round-trip -- including values that overflow the default mapping.
    def losslessWriter(schema: StructType): ArrowWriter = {
      val arrowSchema =
        ArrowUtils.toArrowSchema(schema, null, true, false, losslessInternalTypes = true)
      val root = VectorSchemaRoot.create(arrowSchema, ArrowUtils.rootAllocator)
      ArrowWriter.create(root)
    }

    val values = Seq(
      new CalendarInterval(0, 0, 0L),
      new CalendarInterval(1, 2, 3000000L),
      new CalendarInterval(-1, -2, -3000000L),
      // beyond the default mapping's +/-(Long.MaxValue / 1000) nanosecond-conversion limit
      new CalendarInterval(0, 0, Long.MaxValue / 1000L + 1L),
      new CalendarInterval(0, 0, Long.MaxValue),
      new CalendarInterval(0, 0, Long.MinValue),
      new CalendarInterval(Int.MaxValue, Int.MaxValue, Long.MaxValue),
      new CalendarInterval(Int.MinValue, Int.MinValue, Long.MinValue))

    val schema = new StructType().add("value", CalendarIntervalType, nullable = true)
    val writer = losslessWriter(schema)
    (values.map(Option(_)) :+ None).foreach(v => writer.write(InternalRow(v.orNull)))
    writer.finish()

    val reader = new ArrowColumnVector(writer.root.getFieldVectors().get(0))
    assert(reader.dataType() === CalendarIntervalType)
    values.zipWithIndex.foreach { case (v, rowId) =>
      assert(reader.getInterval(rowId) === v)
    }
    assert(reader.isNullAt(values.length))
    writer.root.close()
  }

  test("calendar interval lossless struct round-trip inside nested types") {
    val v1 = new CalendarInterval(0, 0, Long.MaxValue)
    val v2 = new CalendarInterval(Int.MinValue, Int.MinValue, Long.MinValue)

    def losslessWriter(schema: StructType): ArrowWriter = {
      val arrowSchema =
        ArrowUtils.toArrowSchema(schema, null, true, false, losslessInternalTypes = true)
      val root = VectorSchemaRoot.create(arrowSchema, ArrowUtils.rootAllocator)
      ArrowWriter.create(root)
    }

    // array<interval>
    {
      val schema = new StructType().add("arr", ArrayType(CalendarIntervalType))
      val writer = losslessWriter(schema)
      writer.write(InternalRow(new GenericArrayData(Array[Any](v1, null, v2))))
      writer.finish()
      val reader = new ArrowColumnVector(writer.root.getFieldVectors().get(0))
      val arr = reader.getArray(0)
      assert(arr.numElements() === 3)
      assert(arr.getInterval(0) === v1)
      assert(arr.isNullAt(1))
      assert(arr.getInterval(2) === v2)
      writer.root.close()
    }

    // struct<i: interval>
    {
      val schema = new StructType()
        .add("struct", new StructType().add("i", CalendarIntervalType))
      val writer = losslessWriter(schema)
      writer.write(InternalRow(InternalRow(v1)))
      writer.finish()
      val reader = new ArrowColumnVector(writer.root.getFieldVectors().get(0))
      assert(reader.getStruct(0).getInterval(0) === v1)
      writer.root.close()
    }

    // map<int, interval>
    {
      val schema = new StructType().add("map", MapType(IntegerType, CalendarIntervalType))
      val writer = losslessWriter(schema)
      writer.write(InternalRow(
        new ArrayBasedMapData(
          new GenericArrayData(Array[Any](1, 2)),
          new GenericArrayData(Array[Any](v1, v2)))))
      writer.finish()
      val reader = new ArrowColumnVector(writer.root.getFieldVectors().get(0))
      val map = reader.getMap(0)
      assert(map.numElements() === 2)
      assert(map.valueArray().getInterval(0) === v1)
      assert(map.valueArray().getInterval(1) === v2)
      writer.root.close()
    }
  }

  test("nested geographies") {
    def check(
      dt: StructType,
      data: Seq[InternalRow]): Unit = {
      val writer = ArrowWriter.create(dt.asInstanceOf[StructType], "UTC")

      // Write data to arrow.
      data.toSeq.foreach { datum =>
        writer.write(datum)
      }
      writer.finish()

      // Create arrow vector readers.
      val vectors = writer.root.getFieldVectors.asScala
        .map { new ArrowColumnVector(_) }.toArray.asInstanceOf[Array[ColumnVector]]

      val batch = new ColumnarBatch(vectors, writer.root.getRowCount.toInt)

      data.zipWithIndex.foreach { case (datum, i) =>
        // Read data from arrow.
        val internalRow = batch.getRow(i)

        // All nullable results first must check whether the value is null.
        if (datum.getStruct(0, 4) == null || internalRow.getStruct(0, 4) == null) {
          assert(datum.getStruct(0, 4) == null && internalRow.getStruct(0, 4) == null)
        } else {
          val expectedStruct = datum.getStruct(0, 4)
          val actualStruct = internalRow.getStruct(0, 4)
          assert(expectedStruct.getInt(0) === actualStruct.getInt(0))
          assert(expectedStruct.getInt(2) === actualStruct.getInt(2))

          if (expectedStruct.getBinaryView(1) == null ||
            actualStruct.getBinaryView(1) == null) {
            assert(expectedStruct.getBinaryView(1) == null && actualStruct.getBinaryView(1) == null)
          } else {
            assert(expectedStruct.getBinaryView(1).getBytes ===
              actualStruct.getBinaryView(1).getBytes)
          }
          if (expectedStruct.getBinaryView(3) == null ||
            actualStruct.getBinaryView(3) == null) {
            assert(expectedStruct.getBinaryView(3) == null && actualStruct.getBinaryView(3) == null)
          } else {
            assert(expectedStruct.getBinaryView(3).getBytes ===
              actualStruct.getBinaryView(3).getBytes)
          }

          if (datum.getArray(1) == null ||
            internalRow.getArray(1) == null) {
            assert(internalRow.getArray(1) == null && datum.getArray(1) == null)
          } else {
            internalRow.getArray(1).toSeq[BinaryView](GeographyType(4326))
              .zip(datum.getArray(1).toSeq[BinaryView](GeographyType(4326))).foreach {
                case (actual, expected) =>
                  assert(actual.getBytes === expected.getBytes)
              }
          }

          if (datum.getMap(2) == null ||
            internalRow.getMap(2) == null) {
            assert(internalRow.getMap(2) == null && datum.getMap(2) == null)
          } else {
            assert(internalRow.getMap(2).keyArray().toSeq(StringType) ===
              datum.getMap(2).keyArray().toSeq(StringType))
            internalRow.getMap(2).valueArray().toSeq[BinaryView](GeographyType("ANY"))
              .zip(datum.getMap(2).valueArray().toSeq[BinaryView](GeographyType("ANY"))).foreach {
                case (actual, expected) =>
                  assert((actual == null && expected == null) ||
                    actual.getBytes === expected.getBytes)
              }
          }
        }
      }

      writer.root.close()
    }

    val point1 = "010100000000000000000031400000000000001C40"
      .grouped(2).map(Integer.parseInt(_, 16).toByte).toArray
    val point2 = "010100000000000000000035400000000000001E40"
      .grouped(2).map(Integer.parseInt(_, 16).toByte).toArray

    val schema = new StructType()
      .add(
        "s",
        new StructType()
          .add("i1", "int")
          .add("g0", "geography(4326)")
          .add("i2", "int")
          .add("g1", "geography(4326)"))
      .add("a", "array<geography(4326)>")
      .add("m", "map<string, geography(ANY)>")

    val maybeNull5 = MaybeNull(5)
    val maybeNull7 = MaybeNull(7)
    val maybeNull11 = MaybeNull(11)
    val maybeNull13 = MaybeNull(13)
    val maybeNull17 = MaybeNull(17)

    val nestedGeographySerializer = ExpressionEncoder(toRowEncoder(schema)).createSerializer()
    val data = Iterator
      .tabulate(100)(i =>
        nestedGeographySerializer.apply(
          (Row(
            maybeNull5(
              Row(
                i,
                maybeNull7(org.apache.spark.sql.types.Geography.fromWKB(point1)),
                i + 1,
                maybeNull11(org.apache.spark.sql.types.Geography.fromWKB(point2, 4326)))),
            maybeNull7((0 until 10).map(j =>
              org.apache.spark.sql.types.Geography.fromWKB(point2, 4326))),
            maybeNull13(
              Map((i.toString, maybeNull17(
                org.apache.spark.sql.types.Geography.fromWKB(point1, 4326)))))))))
      .map(_.copy()).toSeq

    check(schema, data)
  }

  test("nested geometries") {
    def check(
      dt: StructType,
      data: Seq[InternalRow]): Unit = {
      val writer = ArrowWriter.create(dt.asInstanceOf[StructType], "UTC")

      // Write data to arrow.
      data.toSeq.foreach { datum =>
        writer.write(datum)
      }
      writer.finish()

      // Create arrow vector readers.
      val vectors = writer.root.getFieldVectors.asScala
        .map { new ArrowColumnVector(_) }.toArray.asInstanceOf[Array[ColumnVector]]

      val batch = new ColumnarBatch(vectors, writer.root.getRowCount.toInt)
      data.zipWithIndex.foreach { case (datum, i) =>
        // Read data from arrow.
        val internalRow = batch.getRow(i)

        // All nullable results first must check whether the value is null.
        if (datum.getStruct(0, 4) == null || internalRow.getStruct(0, 4) == null) {
          assert(datum.getStruct(0, 4) == null && internalRow.getStruct(0, 4) == null)
        } else {
          val expectedStruct = datum.getStruct(0, 4)
          val actualStruct = internalRow.getStruct(0, 4)
          assert(expectedStruct.getInt(0) === actualStruct.getInt(0))
          assert(expectedStruct.getInt(2) === actualStruct.getInt(2))

          if (expectedStruct.getBinaryView(1) == null ||
            actualStruct.getBinaryView(1) == null) {
            assert(expectedStruct.getBinaryView(1) == null && actualStruct.getBinaryView(1) == null)
          } else {
            assert(expectedStruct.getBinaryView(1).getBytes ===
              actualStruct.getBinaryView(1).getBytes)
          }
          if (expectedStruct.getBinaryView(3) == null ||
            actualStruct.getBinaryView(3) == null) {
            assert(expectedStruct.getBinaryView(3) == null && actualStruct.getBinaryView(3) == null)
          } else {
            assert(expectedStruct.getBinaryView(3).getBytes ===
              actualStruct.getBinaryView(3).getBytes)
          }

          if (datum.getArray(1) == null ||
            internalRow.getArray(1) == null) {
            assert(internalRow.getArray(1) == null && datum.getArray(1) == null)
          } else {
            internalRow.getArray(1).toSeq[BinaryView](GeometryType(0))
              .zip(datum.getArray(1).toSeq[BinaryView](GeometryType(0))).foreach {
                case (actual, expected) =>
                  assert(actual.getBytes === expected.getBytes)
              }
          }

          if (datum.getMap(2) == null ||
            internalRow.getMap(2) == null) {
            assert(internalRow.getMap(2) == null && datum.getMap(2) == null)
          } else {
            assert(internalRow.getMap(2).keyArray().toSeq(StringType) ===
              datum.getMap(2).keyArray().toSeq(StringType))
            internalRow.getMap(2).valueArray().toSeq[BinaryView](GeometryType("ANY"))
              .zip(datum.getMap(2).valueArray().toSeq[BinaryView](GeometryType("ANY"))).foreach {
                case (actual, expected) =>
                  assert((actual == null && expected == null) ||
                    actual.getBytes === expected.getBytes)
              }
          }
        }
      }

      writer.root.close()
    }

    val point1 = "010100000000000000000031400000000000001C40"
      .grouped(2).map(Integer.parseInt(_, 16).toByte).toArray
    val point2 = "010100000000000000000035400000000000001E40"
      .grouped(2).map(Integer.parseInt(_, 16).toByte).toArray

    val schema = new StructType()
      .add(
        "s",
        new StructType()
          .add("i1", "int")
          .add("g0", "geometry(0)")
          .add("i2", "int")
          .add("g4326", "geometry(4326)"))
      .add("a", "array<geometry(0)>")
      .add("m", "map<string, geometry(ANY)>")

    val maybeNull5 = MaybeNull(5)
    val maybeNull7 = MaybeNull(7)
    val maybeNull11 = MaybeNull(11)
    val maybeNull13 = MaybeNull(13)
    val maybeNull17 = MaybeNull(17)

    val nestedGeometrySerializer = ExpressionEncoder(toRowEncoder(schema)).createSerializer()
    val data = Iterator
      .tabulate(100) { i =>
        val mixedSrid = if (i % 2 == 0) 0 else 4326

        nestedGeometrySerializer.apply(
          (Row(
            maybeNull5(
              Row(
                i,
                maybeNull7(org.apache.spark.sql.types.Geometry.fromWKB(point1, 0)),
                i + 1,
                maybeNull11(org.apache.spark.sql.types.Geometry.fromWKB(point2, 4326)))),
            maybeNull7((0 until 10).map(j =>
              org.apache.spark.sql.types.Geometry.fromWKB(point2, 0))),
            maybeNull13(
              Map((i.toString, maybeNull17(
                org.apache.spark.sql.types.Geometry.fromWKB(point1, mixedSrid))))))))
      }.map(_.copy()).toSeq

    check(schema, data)
  }

  test("get multiple") {
    def check(dt: DataType, data: Seq[Any], timeZoneId: String = null): Unit = {
      val datatype = dt match {
        case _: DayTimeIntervalType => DayTimeIntervalType()
        case _: YearMonthIntervalType => YearMonthIntervalType()
        case _: TimeType => TimeType()
        case u: UserDefinedType[_] => u.sqlType
        case tpe => tpe
      }
      val schema = new StructType().add("value", datatype, nullable = false)
      val writer = ArrowWriter.create(schema, timeZoneId)
      assert(writer.schema === schema)

      data.foreach { datum =>
        writer.write(InternalRow(datum))
      }
      writer.finish()

      val reader = new ArrowColumnVector(writer.root.getFieldVectors().get(0))
      val values = datatype match {
        case BooleanType => reader.getBooleans(0, data.size)
        case ByteType => reader.getBytes(0, data.size)
        case ShortType => reader.getShorts(0, data.size)
        case IntegerType => reader.getInts(0, data.size)
        case LongType => reader.getLongs(0, data.size)
        case FloatType => reader.getFloats(0, data.size)
        case DoubleType => reader.getDoubles(0, data.size)
        case DateType => reader.getInts(0, data.size)
        case TimestampType => reader.getLongs(0, data.size)
        case TimestampNTZType => reader.getLongs(0, data.size)
        case _: TimeType => reader.getLongs(0, data.size)
        case _: YearMonthIntervalType => reader.getInts(0, data.size)
        case _: DayTimeIntervalType => reader.getLongs(0, data.size)
      }
      assert(values === data)

      writer.root.close()
    }
    check(BooleanType, Seq(true, false))
    check(ByteType, (0 until 10).map(_.toByte))
    check(ShortType, (0 until 10).map(_.toShort))
    check(IntegerType, (0 until 10))
    check(LongType, (0 until 10).map(_.toLong))
    check(FloatType, (0 until 10).map(_.toFloat))
    check(DoubleType, (0 until 10).map(_.toDouble))
    check(DateType, (0 until 10))
    check(TimestampType, (0 until 10).map(_ * 4.32e10.toLong), "America/Los_Angeles")
    check(TimestampNTZType, (0 until 10).map(_ * 4.32e10.toLong))
    DataTypeTestUtils.timeTypes.foreach(check(_, (0 until 10).map(_ * 4.32e10.toLong)))
    DataTypeTestUtils.yearMonthIntervalTypes.foreach(check(_, (0 until 14)))
    DataTypeTestUtils.dayTimeIntervalTypes.foreach(check(_, (-10 until 10).map(_ * 1000.toLong)))
    check(new YearUDT, 2018 to 2029)
  }

  test("write multiple, over initial capacity") {
    def createArrowWriter(
        schema: StructType,
        timeZoneId: String): (ArrowWriter, Int) = {
      val arrowSchema =
        ArrowUtils.toArrowSchema(
          schema, timeZoneId, errorOnDuplicatedFieldNames = true, largeVarTypes = false)
      val root = VectorSchemaRoot.create(arrowSchema, ArrowUtils.rootAllocator)
      val vector = root.getFieldVectors.get(0)
      vector.allocateNew()
      val cap = vector.getValueCapacity
      val writer = new ArrowWriter(root, Array(ArrowWriter.createFieldWriter(vector)))
      (writer, cap)
    }
    def check(dt: DataType, data: Seq[Any], timeZoneId: String = null): Unit = {
      val dataType = dt match {
        case _: DayTimeIntervalType => DayTimeIntervalType()
        case _: YearMonthIntervalType => YearMonthIntervalType()
        case tpe => tpe
      }
      val schema = new StructType().add("value", dataType, nullable = false)
      val (writer, initialCapacity) = createArrowWriter(schema, timeZoneId)

      assert(writer.schema === schema)

      // Write more values than the initial capacity of the vector
      val iterations = (initialCapacity / data.length) + 1
      (0 until iterations).foreach { _ =>
        data.foreach { datum =>
          writer.write(InternalRow(datum))
        }
      }
      writer.finish()

      val reader = new ArrowColumnVector(writer.root.getFieldVectors.get(0))
      (0 until iterations)
        .map(i => i * data.size)
        .foreach { offset =>
        val values = dt match {
          case BooleanType => reader.getBooleans(offset, data.size)
          case ByteType => reader.getBytes(offset, data.size)
          case ShortType => reader.getShorts(offset, data.size)
          case IntegerType => reader.getInts(offset, data.size)
          case LongType => reader.getLongs(offset, data.size)
          case FloatType => reader.getFloats(offset, data.size)
          case DoubleType => reader.getDoubles(offset, data.size)
          case DateType => reader.getInts(offset, data.size)
          case TimestampType => reader.getLongs(offset, data.size)
          case TimestampNTZType => reader.getLongs(offset, data.size)
          case _: YearMonthIntervalType => reader.getInts(offset, data.size)
          case _: DayTimeIntervalType => reader.getLongs(offset, data.size)
        }
        assert(values === data)
      }
      writer.root.close()
    }
    check(BooleanType, Seq(true, false))
    check(ByteType, (0 until 10).map(_.toByte))
    check(ShortType, (0 until 10).map(_.toShort))
    check(IntegerType, (0 until 10))
    check(LongType, (0 until 10).map(_.toLong))
    check(FloatType, (0 until 10).map(_.toFloat))
    check(DoubleType, (0 until 10).map(_.toDouble))
    check(DateType, (0 until 10))
    check(TimestampType, (0 until 10).map(_ * 4.32e10.toLong), "America/Los_Angeles")
    check(TimestampNTZType, (0 until 10).map(_ * 4.32e10.toLong))
    DataTypeTestUtils.yearMonthIntervalTypes.foreach(check(_, (0 until 14)))
    DataTypeTestUtils.dayTimeIntervalTypes.foreach(check(_, (-10 until 10).map(_ * 1000.toLong)))
  }

  test("array") {
    val schema = new StructType()
      .add("arr", ArrayType(IntegerType, containsNull = true), nullable = true)
    val writer = ArrowWriter.create(schema, null)
    assert(writer.schema === schema)

    writer.write(InternalRow(ArrayData.toArrayData(Array(1, 2, 3))))
    writer.write(InternalRow(ArrayData.toArrayData(Array(4, 5))))
    writer.write(InternalRow(null))
    writer.write(InternalRow(ArrayData.toArrayData(Array.empty[Int])))
    writer.write(InternalRow(ArrayData.toArrayData(Array(6, null, 8))))
    writer.finish()

    val reader = new ArrowColumnVector(writer.root.getFieldVectors().get(0))

    val array0 = reader.getArray(0)
    assert(array0.numElements() === 3)
    assert(array0.getInt(0) === 1)
    assert(array0.getInt(1) === 2)
    assert(array0.getInt(2) === 3)

    val array1 = reader.getArray(1)
    assert(array1.numElements() === 2)
    assert(array1.getInt(0) === 4)
    assert(array1.getInt(1) === 5)

    assert(reader.isNullAt(2))

    val array3 = reader.getArray(3)
    assert(array3.numElements() === 0)

    val array4 = reader.getArray(4)
    assert(array4.numElements() === 3)
    assert(array4.getInt(0) === 6)
    assert(array4.isNullAt(1))
    assert(array4.getInt(2) === 8)

    writer.root.close()
  }

  test("nested array") {
    val schema = new StructType().add("nested", ArrayType(ArrayType(IntegerType)))
    val writer = ArrowWriter.create(schema, null)
    assert(writer.schema === schema)

    writer.write(InternalRow(ArrayData.toArrayData(Array(
      ArrayData.toArrayData(Array(1, 2, 3)),
      ArrayData.toArrayData(Array(4, 5)),
      null,
      ArrayData.toArrayData(Array.empty[Int]),
      ArrayData.toArrayData(Array(6, null, 8))))))
    writer.write(InternalRow(null))
    writer.write(InternalRow(ArrayData.toArrayData(Array.empty)))
    writer.finish()

    val reader = new ArrowColumnVector(writer.root.getFieldVectors().get(0))

    val array0 = reader.getArray(0)
    assert(array0.numElements() === 5)

    val array00 = array0.getArray(0)
    assert(array00.numElements() === 3)
    assert(array00.getInt(0) === 1)
    assert(array00.getInt(1) === 2)
    assert(array00.getInt(2) === 3)

    val array01 = array0.getArray(1)
    assert(array01.numElements() === 2)
    assert(array01.getInt(0) === 4)
    assert(array01.getInt(1) === 5)

    assert(array0.isNullAt(2))

    val array03 = array0.getArray(3)
    assert(array03.numElements() === 0)

    val array04 = array0.getArray(4)
    assert(array04.numElements() === 3)
    assert(array04.getInt(0) === 6)
    assert(array04.isNullAt(1))
    assert(array04.getInt(2) === 8)

    assert(reader.isNullAt(1))

    val array2 = reader.getArray(2)
    assert(array2.numElements() === 0)

    writer.root.close()
  }

  test("null array") {
    val schema = new StructType()
      .add("arr", ArrayType(NullType, containsNull = true), nullable = true)
    val writer = ArrowWriter.create(schema, null)
    assert(writer.schema === schema)

    writer.write(InternalRow(ArrayData.toArrayData(Array(null, null, null))))
    writer.write(InternalRow(ArrayData.toArrayData(Array(null, null))))
    writer.write(InternalRow(null))
    writer.write(InternalRow(ArrayData.toArrayData(Array.empty[Int])))
    writer.write(InternalRow(ArrayData.toArrayData(Array(null, null, null))))
    writer.finish()

    val reader = new ArrowColumnVector(writer.root.getFieldVectors().get(0))

    val array0 = reader.getArray(0)
    assert(array0.numElements() === 3)
    assert(array0.isNullAt(0))
    assert(array0.isNullAt(1))
    assert(array0.isNullAt(2))

    val array1 = reader.getArray(1)
    assert(array1.numElements() === 2)
    assert(array1.isNullAt(0))
    assert(array1.isNullAt(1))

    assert(reader.isNullAt(2))

    val array3 = reader.getArray(3)
    assert(array3.numElements() === 0)

    val array4 = reader.getArray(4)
    assert(array4.numElements() === 3)
    assert(array4.isNullAt(0))
    assert(array4.isNullAt(1))
    assert(array4.isNullAt(2))

    writer.root.close()
  }

  test("FILE") {
    def file(
        uri: String,
        offset: java.lang.Long = null,
        size: java.lang.Long = null,
        contentType: String = null,
        checksum: String = null,
        inline: Array[Byte] = null): InternalRow = InternalRow(
      UTF8String.fromString(uri),
      offset,
      size,
      UTF8String.fromString(contentType),
      UTF8String.fromString(checksum),
      inline)
    def checkFile(
        struct: InternalRow,
        uri: String,
        offset: java.lang.Long,
        size: java.lang.Long,
        contentType: String,
        checksum: String,
        inline: Array[Byte]): Unit = {
      assert(struct.numFields === 6)
      assert(struct.getUTF8String(0) === UTF8String.fromString(uri))
      assert(if (offset == null) struct.isNullAt(1) else struct.getLong(1) === offset)
      assert(if (size == null) struct.isNullAt(2) else struct.getLong(2) === size)
      assert(struct.getUTF8String(3) === UTF8String.fromString(contentType))
      assert(struct.getUTF8String(4) === UTF8String.fromString(checksum))
      if (inline == null) assert(struct.isNullAt(5)) else assert(struct.getBinary(5) === inline)
    }

    Seq(FileType(), FileType.external).foreach { ft =>
      Seq(false, true).foreach { largeVarTypes =>
        val schema = new StructType().add("value", ft)
        // GenericInternalRow input and UnsafeRow input take different paths to getStruct.
        val rows = Seq(
          file("s3://bucket/a.pdf", 10L, 2048L, "application/pdf", "MD5:abc", Array[Byte](1, 2)),
          file("/data/b.txt"),
          null,
          file("/data/c.txt", inline = Array.empty[Byte])).map(f => InternalRow(f))
        val unsafeRows = rows.map(r => UnsafeProjection.create(schema)(r).copy())
        Seq(rows, unsafeRows).foreach { input =>
          val writer = ArrowWriter.create(schema, null, largeVarTypes = largeVarTypes)
          assert(writer.schema === schema)
          input.foreach(writer.write)
          writer.finish()

          val reader = new ArrowColumnVector(writer.root.getFieldVectors().get(0))
          assert(reader.dataType === ft)
          checkFile(
            reader.getStruct(0),
            "s3://bucket/a.pdf",
            10L,
            2048L,
            "application/pdf",
            "MD5:abc",
            Array[Byte](1, 2))
          checkFile(reader.getStruct(1), "/data/b.txt", null, null, null, null, null)
          assert(reader.isNullAt(2))
          checkFile(reader.getStruct(3), "/data/c.txt", null, null, null, null, Array.empty[Byte])

          // Reset and write again.
          writer.reset()
          writer.write(InternalRow(file("/data/d.txt")))
          writer.finish()
          val again = new ArrowColumnVector(writer.root.getFieldVectors().get(0))
          checkFile(again.getStruct(0), "/data/d.txt", null, null, null, null, null)
          writer.root.close()
        }
      }
    }
  }

  test("nested FILE") {
    val schema = new StructType()
      .add("s", new StructType().add("f", FileType.external))
      .add("a", ArrayType(FileType()))
      .add("m", MapType(StringType, FileType.external))
    val f = InternalRow(UTF8String.fromString("/data/b.txt"), null, null, null, null, null)
    val writer = ArrowWriter.create(schema, null)
    assert(writer.schema === schema)
    writer.write(
      InternalRow(
        InternalRow(f),
        new GenericArrayData(Array[Any](f, null)),
        ArrayBasedMapData(Array[Any](UTF8String.fromString("k")), Array[Any](f))))
    writer.write(InternalRow(InternalRow(null), null, null))
    writer.finish()

    val s = new ArrowColumnVector(writer.root.getFieldVectors().get(0))
    assert(s.dataType === schema("s").dataType)
    assert(
      s.getStruct(0).getStruct(0, 6).getUTF8String(0) === UTF8String.fromString("/data/b.txt"))
    assert(s.getStruct(1).isNullAt(0))
    val a = new ArrowColumnVector(writer.root.getFieldVectors().get(1))
    assert(a.dataType === ArrayType(FileType()))
    val arr = a.getArray(0)
    assert(arr.numElements() === 2)
    assert(arr.getStruct(0, 6).getUTF8String(0) === UTF8String.fromString("/data/b.txt"))
    assert(arr.isNullAt(1))
    val m = new ArrowColumnVector(writer.root.getFieldVectors().get(2))
    assert(m.dataType === MapType(StringType, FileType.external))
    val map = m.getMap(0)
    assert(
      map.valueArray().getStruct(0, 6).getUTF8String(0) ===
        UTF8String.fromString("/data/b.txt"))
    writer.root.close()
  }

  test("struct") {
    val schema = new StructType()
      .add("struct", new StructType().add("i", IntegerType).add("str", StringType))
    val writer = ArrowWriter.create(schema, null)
    assert(writer.schema === schema)

    writer.write(InternalRow(InternalRow(1, UTF8String.fromString("str1"))))
    writer.write(InternalRow(InternalRow(null, null)))
    writer.write(InternalRow(null))
    writer.write(InternalRow(InternalRow(4, null)))
    writer.write(InternalRow(InternalRow(null, UTF8String.fromString("str5"))))
    writer.finish()

    val reader = new ArrowColumnVector(writer.root.getFieldVectors().get(0))

    val struct0 = reader.getStruct(0)
    assert(struct0.getInt(0) === 1)
    assert(struct0.getUTF8String(1) === UTF8String.fromString("str1"))

    val struct1 = reader.getStruct(1)
    assert(struct1.isNullAt(0))
    assert(struct1.isNullAt(1))

    assert(reader.isNullAt(2))

    val struct3 = reader.getStruct(3)
    assert(struct3.getInt(0) === 4)
    assert(struct3.isNullAt(1))

    val struct4 = reader.getStruct(4)
    assert(struct4.isNullAt(0))
    assert(struct4.getUTF8String(1) === UTF8String.fromString("str5"))

    writer.root.close()
  }

  test("nested struct") {
    val schema = new StructType().add("struct",
      new StructType().add("nested", new StructType().add("i", IntegerType).add("str", StringType)))
    val writer = ArrowWriter.create(schema, null)
    assert(writer.schema === schema)

    writer.write(InternalRow(InternalRow(InternalRow(1, UTF8String.fromString("str1")))))
    writer.write(InternalRow(InternalRow(InternalRow(null, null))))
    writer.write(InternalRow(InternalRow(null)))
    writer.write(InternalRow(null))
    writer.finish()

    val reader = new ArrowColumnVector(writer.root.getFieldVectors().get(0))

    val struct00 = reader.getStruct(0).getStruct(0, 2)
    assert(struct00.getInt(0) === 1)
    assert(struct00.getUTF8String(1) === UTF8String.fromString("str1"))

    val struct10 = reader.getStruct(1).getStruct(0, 2)
    assert(struct10.isNullAt(0))
    assert(struct10.isNullAt(1))

    val struct2 = reader.getStruct(2)
    assert(struct2.isNullAt(0))

    assert(reader.isNullAt(3))

    writer.root.close()
  }

  test("null struct") {
    val schema = new StructType()
      .add("struct", new StructType().add("n1", NullType).add("n2", NullType))
    val writer = ArrowWriter.create(schema, null)
    assert(writer.schema === schema)

    writer.write(InternalRow(InternalRow(null, null)))
    writer.write(InternalRow(null))
    writer.write(InternalRow(InternalRow(null, null)))
    writer.finish()

    val reader = new ArrowColumnVector(writer.root.getFieldVectors().get(0))

    val struct0 = reader.getStruct(0)
    assert(struct0.isNullAt(0))
    assert(struct0.isNullAt(1))

    assert(reader.isNullAt(1))

    val struct2 = reader.getStruct(2)
    assert(struct2.isNullAt(0))
    assert(struct2.isNullAt(1))

    writer.root.close()
  }

  test("map") {
    val schema = new StructType()
      .add("map", MapType(IntegerType, StringType), nullable = true)
    val writer = ArrowWriter.create(schema, null)
    assert(writer.schema == schema)

    writer.write(InternalRow(ArrayBasedMapData(
      keys = Array(1, 2, 3),
      values = Array(
        UTF8String.fromString("v2"),
        UTF8String.fromString("v3"),
        UTF8String.fromString("v4")
      )
    )))
    writer.write(InternalRow(ArrayBasedMapData(Array(43),
      Array(UTF8String.fromString("v5"))
    )))
    writer.write(InternalRow(ArrayBasedMapData(Array(43), Array(null))))
    writer.write(InternalRow(null))

    writer.finish()

    val reader = new ArrowColumnVector(writer.root.getFieldVectors.get(0))
    val map0 = reader.getMap(0)
    assert(map0.numElements() == 3)
    assert(map0.keyArray().array().mkString(",") == Array(1, 2, 3).mkString(","))
    assert(map0.valueArray().array().mkString(",") == Array("v2", "v3", "v4").mkString(","))

    val map1 = reader.getMap(1)
    assert(map1.numElements() == 1)
    assert(map1.keyArray().array().mkString(",") == Array(43).mkString(","))
    assert(map1.valueArray().array().mkString(",") == Array("v5").mkString(","))

    val map2 = reader.getMap(2)
    assert(map2.numElements() == 1)
    assert(map2.keyArray().array().mkString(",") == Array(43).mkString(","))
    assert(map2.valueArray().array().mkString(",") == Array(null).mkString(","))

    val map3 = reader.getMap(3)
    assert(map3 == null)
    writer.root.close()
  }

  test("empty map") {
    val schema = new StructType()
      .add("map", MapType(IntegerType, StringType), nullable = true)
    val writer = ArrowWriter.create(schema, null)
    assert(writer.schema == schema)
    writer.write(InternalRow(ArrayBasedMapData(Array(), Array())))
    writer.finish()

    val reader = new ArrowColumnVector(writer.root.getFieldVectors.get(0))

    val map0 = reader.getMap(0)
    assert(map0.numElements() == 0)
    writer.root.close()
  }

  test("null value map") {
    val schema = new StructType()
      .add("map", MapType(IntegerType, NullType), nullable = true)
    val writer = ArrowWriter.create(schema, null)
    assert(writer.schema == schema)

    writer.write(InternalRow(ArrayBasedMapData(
      keys = Array(1, 2, 3),
      values = Array(null, null, null)
    )))
    writer.write(InternalRow(ArrayBasedMapData(Array(43), Array(null))))
    writer.write(InternalRow(null))

    writer.finish()

    val reader = new ArrowColumnVector(writer.root.getFieldVectors.get(0))
    val map0 = reader.getMap(0)
    assert(map0.numElements() == 3)
    assert(map0.keyArray().array().mkString(",") == Array(1, 2, 3).mkString(","))
    assert(map0.valueArray().array().mkString(",") == Array(null, null, null).mkString(","))

    val map1 = reader.getMap(1)
    assert(map1.numElements() == 1)
    assert(map1.keyArray().array().mkString(",") == Array(43).mkString(","))
    assert(map1.valueArray().array().mkString(",") == Array(null).mkString(","))

    val map2 = reader.getMap(3)
    assert(map2 == null)
    writer.root.close()
  }

  test("nested map") {
    val valueSchema = new StructType()
      .add("name", StringType)
      .add("age", IntegerType)

    val schema = new StructType()
      .add("map",
        MapType(
          keyType = IntegerType,
          valueType = valueSchema
        ),
        nullable = true)
    val writer = ArrowWriter.create(schema, null)
    assert(writer.schema == schema)

    writer.write(InternalRow(
      ArrayBasedMapData(
        keys = Array(1),
        values = Array(InternalRow(UTF8String.fromString("jon"), 20))
      )))

    writer.write(InternalRow(
      ArrayBasedMapData(
        keys = Array(1),
        values = Array(InternalRow(UTF8String.fromString("alice"), 30))
      )))

    writer.write(InternalRow(
      ArrayBasedMapData(
        keys = Array(1),
        values = Array(InternalRow(UTF8String.fromString("bob"), 40))
      )))


    writer.finish()

    val reader = new ArrowColumnVector(writer.root.getFieldVectors.get(0))

    def stringRepr(map: ColumnarMap): String = {
      map.valueArray().getStruct(0, 2).toSeq(valueSchema).mkString(",")
    }

    val map0 = reader.getMap(0)
    assert(map0.numElements() == 1)
    assert(map0.keyArray().array().mkString(",") == Array(1).mkString(","))
    assert(stringRepr(map0) == Array("jon", "20").mkString(","))

    val map1 = reader.getMap(1)
    assert(map1.numElements() == 1)
    assert(map1.keyArray().array().mkString(",") == Array(1).mkString(","))
    assert(stringRepr(map1) == Array("alice", "30").mkString(","))

    val map2 = reader.getMap(2)
    assert(map2.numElements() == 1)
    assert(map2.keyArray().array().mkString(",") == Array(1).mkString(","))
    assert(stringRepr(map2) == Array("bob", "40").mkString(","))
  }

  test("SPARK-55056: triple nested array with empty outer array") {
    // Schema: array<array<array<string>>>
    // This used to trigger SIGSEGV before the upstream arrow-java fix.
    // When the outer array is empty, the second-level ArrayWriter is never
    // invoked, so its count stays 0. Arrow format requires ListArray offset
    // buffer to have N+1 entries even when N=0, but getBufferSizeFor(0)
    // returns 0 and the buffer is omitted.
    val schema = new StructType()
      .add("data", ArrayType(ArrayType(ArrayType(StringType))))
    val writer = ArrowWriter.create(schema, null)
    assert(writer.schema === schema)

    // Write a row with an empty outer array
    writer.write(InternalRow(ArrayData.toArrayData(Array.empty)))
    writer.finish()

    val reader = new ArrowColumnVector(writer.root.getFieldVectors().get(0))
    val array0 = reader.getArray(0)
    assert(array0.numElements() === 0)

    writer.root.close()
  }

  test("SPARK-55056: nested array with map inside empty outer array") {
    // Schema: array<array<map<string, string>>>
    val schema = new StructType()
      .add("data", ArrayType(ArrayType(MapType(StringType, StringType))))
    val writer = ArrowWriter.create(schema, null)
    assert(writer.schema === schema)

    // Write a row with an empty outer array
    writer.write(InternalRow(ArrayData.toArrayData(Array.empty)))
    writer.finish()

    val reader = new ArrowColumnVector(writer.root.getFieldVectors().get(0))
    val array0 = reader.getArray(0)
    assert(array0.numElements() === 0)

    writer.root.close()
  }

  test("SPARK-60737: ArrowWriterWrapper closes its allocator on task completion if starting the " +
      "stream fails") {
    val failingOut = new DataOutputStream(new OutputStream {
      override def write(b: Int): Unit = throw new IOException("write failure")
    })
    val context = TaskContext.empty()
    try {
      intercept[IOException] {
        val input = new ArrowWriterWrapper.InputWriter(context)
        input.withInputWrite {
          input.createAndStartArrowWriter(new StructType().add("s", StringType),
            "UTC", "ArrowWriterSuite", largeVarTypes = false, failingOut)
        }
      }
    } finally {
      context.markTaskCompleted(None)
    }
    assert(!ArrowUtils.rootAllocator.getChildAllocators.asScala
      .exists(_.getName == "stdout writer for ArrowWriterSuite"))
  }
}
