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
package org.apache.spark.sql.connect.client.arrow

import java.io.{ByteArrayOutputStream, File}
import java.math.BigInteger
import java.net.URLClassLoader
import java.time.{Duration, LocalTime, Period, ZoneOffset}
import java.time.temporal.ChronoUnit
import java.util
import java.util.{Collections, Objects}
import java.util.concurrent.{ConcurrentLinkedQueue, CyclicBarrier}

import scala.beans.BeanProperty
import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.reflect.classTag
import scala.reflect.runtime.{universe => ru}

import org.apache.arrow.memory.{BufferAllocator, RootAllocator}
import org.apache.arrow.vector.{BaseVariableWidthViewVector, FieldVector, FixedSizeBinaryVector, VarBinaryVector, VectorSchemaRoot, ViewVarBinaryVector, ViewVarCharVector}
import org.apache.arrow.vector.ipc.ArrowStreamWriter
import org.apache.arrow.vector.types.pojo.{ArrowType, FieldType}

import org.apache.spark.{SparkRuntimeException, SparkUnsupportedOperationException}
import org.apache.spark.connect.proto
import org.apache.spark.sql.{Encoders, Row}
import org.apache.spark.sql.catalyst.{DefinedByConstructorParams, JavaTypeInference, ScalaReflection}
import org.apache.spark.sql.catalyst.encoders.{AgnosticEncoder, Codec, OuterScopes}
import org.apache.spark.sql.catalyst.encoders.AgnosticEncoders.{agnosticEncoderFor, BinaryEncoder, BoxedBooleanEncoder, BoxedByteEncoder, BoxedDoubleEncoder, BoxedFloatEncoder, BoxedIntEncoder, BoxedLongEncoder, BoxedShortEncoder, CalendarIntervalEncoder, DateEncoder, DayTimeIntervalEncoder, EncoderField, FileRefEncoder, InstantEncoder, IterableEncoder, JavaDecimalEncoder, LocalDateEncoder, LocalDateTimeEncoder, NullEncoder, PrimitiveBooleanEncoder, PrimitiveByteEncoder, PrimitiveDoubleEncoder, PrimitiveFloatEncoder, PrimitiveIntEncoder, PrimitiveLongEncoder, PrimitiveShortEncoder, RowEncoder, ScalaDecimalEncoder, StringEncoder, TimestampEncoder, TransformingEncoder, UDTEncoder, UuidEncoder, YearMonthIntervalEncoder}
import org.apache.spark.sql.catalyst.encoders.RowEncoder.{encoderFor => toRowEncoder, encoderForResultSchema => toResultRowEncoder}
import org.apache.spark.sql.catalyst.util.{DateFormatter, TimestampFormatter}
import org.apache.spark.sql.catalyst.util.DateTimeConstants.MICROS_PER_SECOND
import org.apache.spark.sql.catalyst.util.IntervalStringStyles.ANSI_STYLE
import org.apache.spark.sql.catalyst.util.SparkDateTimeUtils._
import org.apache.spark.sql.catalyst.util.SparkIntervalUtils._
import org.apache.spark.sql.connect.client.arrow.FooEnum.FooEnum
import org.apache.spark.sql.connect.common.DataTypeProtoConverter
import org.apache.spark.sql.connect.common.types.ops.ConnectTypeOps
import org.apache.spark.sql.connect.test.ConnectFunSuite
import org.apache.spark.sql.types.{ArrayType, CharType, DataType, DayTimeIntervalType, Decimal, DecimalType, FileRef, FileRefInternals, FileType, FileTypeMode, Geography, Geometry, IntegerType, MapType, Metadata, SqlObjectType, SQLUserDefinedType, StringType, StructField, StructType, TimeType, UserDefinedType, UuidType, VarcharType, YearMonthIntervalType}
import org.apache.spark.sql.util.{ArrowUtils, CloseableIterator}
import org.apache.spark.unsafe.types.VariantVal
import org.apache.spark.util.{MaybeNull, SparkStringUtils}

/**
 * Tests for encoding external data to and from arrow.
 */
class ArrowEncoderSuite extends ConnectFunSuite {
  private val allocator = new RootAllocator()

  private def newAllocator(name: String): BufferAllocator = {
    allocator.newChildAllocator(name, 0, allocator.getLimit)
  }

  protected override def afterAll(): Unit = {
    super.afterAll()
    allocator.close()
  }

  private def withAllocator[T](f: BufferAllocator => T): T = {
    val allocator = newAllocator("allocator")
    try f(allocator)
    finally {
      allocator.close()
    }
  }

  private def roundTrip[T](
      encoder: AgnosticEncoder[T],
      iterator: Iterator[T],
      maxRecordsPerBatch: Int = 4 * 1024,
      maxBatchSize: Long = 16 * 1024,
      batchSizeCheckInterval: Int = 128,
      inspectBatch: Array[Byte] => Unit = null): CloseableIterator[T] = {
    roundTripWithDifferentIOEncoders(
      encoder,
      encoder,
      iterator,
      maxRecordsPerBatch,
      maxBatchSize,
      batchSizeCheckInterval,
      inspectBatch)
  }

  private def roundTripWithDifferentIOEncoders[I, O](
      inputEncoder: AgnosticEncoder[I],
      outputEncoder: AgnosticEncoder[O],
      iterator: Iterator[I],
      maxRecordsPerBatch: Int = 4 * 1024,
      maxBatchSize: Long = 16 * 1024,
      batchSizeCheckInterval: Int = 128,
      inspectBatch: Array[Byte] => Unit = null): CloseableIterator[O] = {
    // Use different allocators so we can pinpoint memory leaks better.
    val serializerAllocator = newAllocator("serialization")
    val deserializerAllocator = newAllocator("deserialization")

    try {
      val arrowIterator = ArrowSerializer.serialize(
        input = iterator,
        enc = inputEncoder,
        allocator = serializerAllocator,
        maxRecordsPerBatch = maxRecordsPerBatch,
        maxBatchSize = maxBatchSize,
        batchSizeCheckInterval = batchSizeCheckInterval,
        timeZoneId = "UTC",
        largeVarTypes = false)

      val inspectedIterator = if (inspectBatch != null) {
        arrowIterator.map { batch =>
          inspectBatch(batch)
          batch
        }
      } else {
        arrowIterator
      }

      val resultIterator =
        ArrowDeserializers.deserializeFromArrow(
          inspectedIterator,
          outputEncoder,
          deserializerAllocator,
          timeZoneId = "UTC")
      new CloseableIterator[O] {
        override def close(): Unit = {
          arrowIterator.close()
          resultIterator.close()
          serializerAllocator.close()
          deserializerAllocator.close()
        }

        override def hasNext: Boolean = resultIterator.hasNext

        override def next(): O = resultIterator.next()
      }
    } catch {
      case e: Throwable =>
        serializerAllocator.close()
        deserializerAllocator.close()
        throw e
    }
  }

  private def roundTripAndCheck[T](
      encoder: AgnosticEncoder[T],
      toInputIterator: () => Iterator[Any],
      toOutputIterator: () => Iterator[T],
      maxRecordsPerBatch: Int = 4 * 1024,
      maxBatchSize: Long = 16 * 1024,
      batchSizeCheckInterval: Int = 128,
      inspectBatch: Array[Byte] => Unit = null): Unit = {
    val iterator = roundTrip(
      encoder,
      toInputIterator().asInstanceOf[Iterator[T]], // Erasure hack :)
      maxRecordsPerBatch,
      maxBatchSize,
      batchSizeCheckInterval,
      inspectBatch)
    try {
      compareIterators(toOutputIterator(), iterator)
    } finally {
      iterator.close()
    }
  }

  private def roundTripAndCheckIdentical[T](
      encoder: AgnosticEncoder[T],
      maxRecordsPerBatch: Int = 4 * 1024,
      maxBatchSize: Long = 16 * 1024,
      batchSizeCheckInterval: Int = 128,
      inspectBatch: Array[Byte] => Unit = null)(toIterator: () => Iterator[T]): Unit = {
    roundTripAndCheck(
      encoder,
      toIterator,
      toIterator,
      maxRecordsPerBatch,
      maxBatchSize,
      batchSizeCheckInterval,
      inspectBatch)
  }

  private def serializeToArrow[T](
      input: Iterator[T],
      encoder: AgnosticEncoder[T],
      allocator: BufferAllocator): CloseableIterator[Array[Byte]] = {
    ArrowSerializer.serialize(
      input,
      encoder,
      allocator,
      maxRecordsPerBatch = 1024,
      maxBatchSize = 8 * 1024,
      timeZoneId = "UTC",
      largeVarTypes = false)
  }

  private def compareIterators[T](expected: Iterator[T], actual: Iterator[T]): Unit = {
    while (expected.hasNext && actual.hasNext) {
      assert(expected.next() == actual.next())
    }
    assert(!expected.hasNext, "Less results produced than expected.")
    assert(!actual.hasNext, "More results produced than expected.")
  }

  private class CountingBatchInspector extends (Array[Byte] => Unit) {
    private var _numBatches: Int = 0
    private var _sizeInBytes: Long = 0
    def numBatches: Int = _numBatches
    def sizeInBytes: Long = _sizeInBytes
    def sizeInBytesPerBatch: Long = sizeInBytes / numBatches
    override def apply(batch: Array[Byte]): Unit = {
      _numBatches += 1
      _sizeInBytes += batch.length
    }
  }

  private def javaBigDecimal(i: Int): java.math.BigDecimal = {
    javaBigDecimal(i, DecimalType.DEFAULT_SCALE)
  }

  private def javaBigDecimal(i: Int, scale: Int): java.math.BigDecimal = {
    java.math.BigDecimal.valueOf(i).setScale(scale)
  }

  private val singleIntEncoder = RowEncoder(
    EncoderField("i", BoxedIntEncoder, nullable = false, Metadata.empty) :: Nil)

  /* ******************************************************************** *
   * Iterator behavior tests.
   * ******************************************************************** */

  test("empty") {
    val inspector = new CountingBatchInspector
    roundTripAndCheckIdentical(singleIntEncoder, inspectBatch = inspector) { () =>
      Iterator.empty
    }
    // We always write a batch with a schema.
    assert(inspector.numBatches == 1)
    assert(inspector.sizeInBytes > 0)
  }

  test("deserializing empty iterator") {
    withAllocator { allocator =>
      val iterator = ArrowDeserializers.deserializeFromArrow(
        Iterator.empty,
        singleIntEncoder,
        allocator,
        timeZoneId = "UTC")
      assert(iterator.isEmpty)
      assert(allocator.getAllocatedMemory == 0)
    }
  }

  test("deserializing string and binary view vectors") {
    // The client never produces view-encoded batches itself, but it can receive them, so the
    // readers must handle them. Mix short (inline, <= 12 bytes) and long (stored in a data
    // buffer) values to exercise both view-storage paths.
    val values = Seq("a", "a-string-longer-than-twelve-bytes", null)

    def serializeViewVector(vector: BaseVariableWidthViewVector): Array[Byte] = {
      vector.allocateNew()
      values.zipWithIndex.foreach {
        case (null, i) => vector.setNull(i)
        case (s, i) =>
          val bytes = s.getBytes("utf8")
          vector.setSafe(i, bytes, 0, bytes.length)
      }
      vector.setValueCount(values.size)
      val root = new VectorSchemaRoot(Collections.singletonList[FieldVector](vector))
      try {
        val out = new ByteArrayOutputStream()
        val writer = new ArrowStreamWriter(root, null, out)
        writer.start()
        writer.writeBatch()
        writer.end()
        out.toByteArray
      } finally {
        root.close()
      }
    }

    withAllocator { allocator =>
      val strings = ArrowDeserializers.deserializeFromArrow(
        Iterator.single(serializeViewVector(new ViewVarCharVector("s", allocator))),
        StringEncoder,
        allocator,
        timeZoneId = "UTC")
      compareIterators(values.iterator, strings)
      strings.close()

      val binaries = ArrowDeserializers.deserializeFromArrow(
        Iterator.single(serializeViewVector(new ViewVarBinaryVector("b", allocator))),
        BinaryEncoder,
        allocator,
        timeZoneId = "UTC")
      compareIterators(
        values.iterator.map(Option(_).map(_.getBytes("utf8").toSeq)),
        binaries.map(Option(_).map(_.toSeq)))
      binaries.close()
    }
  }

  test("SPARK-58794, SPARK-59276: char/varchar round trip") {
    // The client cannot see the server's charVarchar configuration, so a result schema carrying
    // CHAR/VARCHAR must be decodable regardless of the local one. Values are padded and length
    // checked by the server, so the client passes them through unchanged.
    val encoder = toResultRowEncoder(
      new StructType()
        .add("c", CharType(4, "UTF8_LCASE"))
        .add("v", VarcharType(6, "UNICODE_CI"))
        .add("s", new StructType().add("c", CharType(4)))
        .add("a", ArrayType(VarcharType(6))))
    roundTripAndCheckIdentical(encoder) { () =>
      val maybeNull = MaybeNull(7)
      Iterator.tabulate(101) { i =>
        Row(
          maybeNull("ab  "),
          maybeNull("cd"),
          maybeNull(Row("ef  ")),
          maybeNull(mutable.ArraySeq.make[String](Array("gh"))))
      }
    }
  }

  test("SPARK-60346: TIME(p) round trip keeps the precision") {
    val nanos = localTimeToNanos(LocalTime.parse("12:00:00.123456789"))
    (TimeType.MIN_PRECISION to TimeType.MAX_PRECISION).foreach { p =>
      val schema = new StructType().add("t", TimeType(p)).add("a", ArrayType(TimeType(p)))
      val encoder = toResultRowEncoder(schema)
      assert(encoder.schema === schema)
      val time = nanosToLocalTime(truncateTimeToPrecision(nanos, p))
      roundTripAndCheckIdentical(encoder) { () =>
        Iterator.single(Row(time, mutable.ArraySeq.make(Array(time))))
      }
    }
  }

  test("SPARK-59276: local data physical schema does not unwrap UDTs") {
    val schema = new StructType().add("udt", new UDTNotSupported)
    val physicalSchema =
      DataType.replaceCharVarcharWithCollationPreservingString(schema).asInstanceOf[StructType]
    assert(physicalSchema === schema)
  }

  test("single batch") {
    val inspector = new CountingBatchInspector
    roundTripAndCheckIdentical(singleIntEncoder, inspectBatch = inspector) { () =>
      Iterator.tabulate(10)(i => Row(i))
    }
    assert(inspector.numBatches == 1)
  }

  test("geography round trip") {
    val point1 = "010100000000000000000031400000000000001C40"
      .grouped(2)
      .map(Integer.parseInt(_, 16).toByte)
      .toArray
    val point2 = "010100000000000000000035400000000000001E40"
      .grouped(2)
      .map(Integer.parseInt(_, 16).toByte)
      .toArray

    val geographyEncoder = toRowEncoder(new StructType().add("g", "geography(4326)"))
    roundTripAndCheckIdentical(geographyEncoder) { () =>
      val maybeNull = MaybeNull(7)
      Iterator.tabulate(101)(i => Row(maybeNull(Geography.fromWKB(point1, 4326))))
    }

    val nestedGeographyEncoder = toRowEncoder(
      new StructType()
        .add(
          "s",
          new StructType()
            .add("i1", "int")
            .add("g0", "geography(4326)")
            .add("i2", "int")
            .add("g4326", "geography(4326)"))
        .add("a", "array<geography(4326)>")
        .add("m", "map<string, geography(ANY)>"))

    roundTripAndCheckIdentical(nestedGeographyEncoder) { () =>
      val maybeNull5 = MaybeNull(5)
      val maybeNull7 = MaybeNull(7)
      val maybeNull11 = MaybeNull(11)
      val maybeNull13 = MaybeNull(13)
      val maybeNull17 = MaybeNull(17)
      Iterator
        .tabulate(100)(i =>
          Row(
            maybeNull5(
              Row(
                i,
                maybeNull7(Geography.fromWKB(point1)),
                i + 1,
                maybeNull11(Geography.fromWKB(point2, 4326)))),
            maybeNull7((0 until 10).map(j => Geography.fromWKB(point2, 0))),
            maybeNull13(Map((i.toString, maybeNull17(Geography.fromWKB(point1, 4326)))))))
    }
  }

  test("geometry round trip") {
    val point1 = "010100000000000000000031400000000000001C40"
      .grouped(2)
      .map(Integer.parseInt(_, 16).toByte)
      .toArray
    val point2 = "010100000000000000000035400000000000001E40"
      .grouped(2)
      .map(Integer.parseInt(_, 16).toByte)
      .toArray

    val geometryEncoder = toRowEncoder(new StructType().add("g", "geometry(0)"))
    roundTripAndCheckIdentical(geometryEncoder) { () =>
      val maybeNull = MaybeNull(7)
      Iterator.tabulate(101)(i => Row(maybeNull(Geometry.fromWKB(point1, 0))))
    }

    val nestedGeometryEncoder = toRowEncoder(
      new StructType()
        .add(
          "s",
          new StructType()
            .add("i1", "int")
            .add("g0", "geometry(0)")
            .add("i2", "int")
            .add("g4326", "geometry(4326)"))
        .add("a", "array<geometry(0)>")
        .add("m", "map<string, geometry(ANY)>"))

    roundTripAndCheckIdentical(nestedGeometryEncoder) { () =>
      val maybeNull5 = MaybeNull(5)
      val maybeNull7 = MaybeNull(7)
      val maybeNull11 = MaybeNull(11)
      val maybeNull13 = MaybeNull(13)
      val maybeNull17 = MaybeNull(17)
      Iterator
        .tabulate(100)(i =>
          Row(
            maybeNull5(
              Row(
                i,
                maybeNull7(Geometry.fromWKB(point1, 0)),
                i + 1,
                maybeNull11(Geometry.fromWKB(point2, 4326)))),
            maybeNull7((0 until 10).map(j => Geometry.fromWKB(point2, 0))),
            maybeNull13(Map((i.toString, maybeNull17(Geometry.fromWKB(point1, 4326)))))))
    }
  }

  test("variant round trip") {
    val variantEncoder = toRowEncoder(new StructType().add("v", "variant"))
    roundTripAndCheckIdentical(variantEncoder) { () =>
      val maybeNull = MaybeNull(7)
      Iterator.tabulate(101)(i =>
        Row(maybeNull(new VariantVal(Array[Byte](12, i.toByte), Array[Byte](1, 0, 0)))))
    }

    val nestedVariantEncoder = toRowEncoder(
      new StructType()
        .add(
          "s",
          new StructType()
            .add("i1", "int")
            .add("v1", "variant")
            .add("i2", "int")
            .add("v2", "variant"))
        .add("a", "array<variant>")
        .add("m", "map<string, variant>"))

    roundTripAndCheckIdentical(nestedVariantEncoder) { () =>
      val maybeNull5 = MaybeNull(5)
      val maybeNull7 = MaybeNull(7)
      val maybeNull11 = MaybeNull(11)
      val maybeNull13 = MaybeNull(13)
      val maybeNull17 = MaybeNull(17)
      Iterator
        .tabulate(100)(i =>
          Row(
            maybeNull5(
              Row(
                i,
                maybeNull7(new VariantVal(Array[Byte](12, i.toByte), Array[Byte](1, 0, 0))),
                i + 1,
                maybeNull11(
                  new VariantVal(Array[Byte](12, (i + 1).toByte), Array[Byte](1, 0, 0))))),
            maybeNull7((0 until 10).map(j =>
              new VariantVal(Array[Byte](12, (i + j).toByte), Array[Byte](1, 0, 0)))),
            maybeNull13(
              Map(
                (
                  i.toString,
                  maybeNull17(
                    new VariantVal(Array[Byte](12, (i + 2).toByte), Array[Byte](1, 0, 0))))))))
    }
  }

  private def file(i: Int, inline: Array[Byte] = null): FileRef = {
    if (i % 3 == 0) {
      new FileRef(s"/data/$i.txt", null, null, null, null)
    } else {
      FileRefInternals.create(
        s"s3://bucket/$i",
        i.toLong,
        i * 10L,
        "text/plain",
        s"MD5:$i",
        inline)
    }
  }

  test("FILE round trip") {
    // Top level, with nulls and the inline bytes, which only Spark can set.
    roundTripAndCheckIdentical(FileRefEncoder()) { () =>
      val maybeNull = MaybeNull(7)
      Iterator.tabulate(101)(i => maybeNull(file(i, if (i % 2 == 0) null else Array(i.toByte))))
    }
    roundTripAndCheckIdentical(FileRefEncoder(FileTypeMode.EXTERNAL)) { () =>
      Iterator.tabulate(10)(i => file(i, Array.empty[Byte]))
    }

    // Row, with both modes.
    val rowEncoder = toRowEncoder(
      new StructType().add("f", FileType.external).add("g", FileType()).add("i", IntegerType))
    roundTripAndCheckIdentical(rowEncoder) { () =>
      val maybeNull = MaybeNull(5)
      Iterator.tabulate(100)(i => Row(maybeNull(file(i)), maybeNull(file(i + 1)), i))
    }

    val nestedEncoder = toRowEncoder(
      new StructType()
        .add("s", new StructType().add("i1", "int").add("f1", FileType.external).add("i2", "int"))
        .add("a", ArrayType(FileType.external))
        .add("m", MapType(StringType, FileType())))
    roundTripAndCheckIdentical(nestedEncoder) { () =>
      val maybeNull5 = MaybeNull(5)
      val maybeNull7 = MaybeNull(7)
      val maybeNull13 = MaybeNull(13)
      val maybeNull17 = MaybeNull(17)
      Iterator.tabulate(100)(i =>
        Row(
          maybeNull5(Row(i, maybeNull7(file(i)), i + 1)),
          maybeNull7((0 until 10).map(j => maybeNull13(file(i + j, Array(j.toByte))))),
          maybeNull13(Map(i.toString -> maybeNull17(file(i + 2))))))
    }
  }

  test("FILE round trip: case class and bean") {
    val caseClassEncoder = ScalaReflection.encoderFor[FileData]
    assert(caseClassEncoder.schema("file").dataType === FileType())
    roundTripAndCheckIdentical(caseClassEncoder) { () =>
      val maybeNull = MaybeNull(5)
      Iterator.tabulate(100)(i => FileData(i, maybeNull(file(i)), Seq(file(i + 1), null)))
    }

    val beanEncoder = JavaTypeInference.encoderFor[FileBean](classOf[FileBean])
    roundTripAndCheckIdentical(beanEncoder) { () =>
      val maybeNull = MaybeNull(5)
      Iterator.tabulate(100) { i =>
        val bean = new FileBean
        bean.setFile(maybeNull(file(i, Array[Byte](1))))
        bean
      }
    }
  }

  test("FILE round trip: batches and large var types") {
    val inspector = new CountingBatchInspector
    roundTripAndCheckIdentical(
      FileRefEncoder(),
      maxRecordsPerBatch = 10,
      inspectBatch = inspector) { () =>
      Iterator.tabulate(100)(i => file(i, Array[Byte](1)))
    }
    assert(inspector.numBatches == 10)

    val bySize = new CountingBatchInspector
    roundTripAndCheckIdentical(
      FileRefEncoder(),
      maxBatchSize = 1024,
      batchSizeCheckInterval = 1,
      inspectBatch = bySize) { () =>
      Iterator.tabulate(1000)(i => file(i, new Array[Byte](100)))
    }
    assert(bySize.numBatches > 1)

    Seq(false, true).foreach { large =>
      val serializerAllocator = newAllocator("serialization")
      val deserializerAllocator = newAllocator("deserialization")
      val batches = ArrowSerializer.serialize(
        Iterator.tabulate(10)(i => file(i, Array[Byte](1))),
        FileRefEncoder(FileTypeMode.EXTERNAL),
        serializerAllocator,
        maxRecordsPerBatch = 4,
        maxBatchSize = 16 * 1024,
        timeZoneId = "UTC",
        largeVarTypes = large)
      val result = ArrowDeserializers.deserializeFromArrow(
        batches,
        FileRefEncoder(FileTypeMode.EXTERNAL),
        deserializerAllocator,
        timeZoneId = "UTC")
      try {
        compareIterators(Iterator.tabulate(10)(i => file(i, Array[Byte](1))), result)
      } finally {
        result.close()
        batches.close()
        serializerAllocator.close()
        deserializerAllocator.close()
      }
    }
  }

  test("FILE: unsupported vectors and literals") {
    withAllocator { allocator =>
      // A FILE is not a leaf vector.
      intercept[RuntimeException] {
        ArrowSerializer.serializerFor(FileRefEncoder(), new VarBinaryVector("bytes", allocator))
      }
      val vector = new VarBinaryVector("bytes", allocator)
      try {
        intercept[RuntimeException](
          ArrowDeserializers.deserializerFor(FileRefEncoder(), vector, "UTC"))
        intercept[UnsupportedOperationException](
          ConnectTypeOps(FileType()).get.createArrowVectorReader(vector))
      } finally {
        vector.close()
      }
    }
    val ops = ConnectTypeOps(FileType.external).get
    intercept[UnsupportedOperationException](
      ops.toLiteralProto(file(1), proto.Expression.Literal.newBuilder()))
    intercept[UnsupportedOperationException](ops
      .toLiteralProtoWithType(file(1), FileType.external, proto.Expression.Literal.newBuilder()))
    intercept[UnsupportedOperationException](
      ops.getScalaConverter(proto.Expression.Literal.getDefaultInstance))
  }

  test("FILE proto types") {
    Seq(
      FileType() -> proto.DataType.FileTypeMode.FILE_TYPE_MODE_UNKNOWN,
      FileType.external -> proto.DataType.FileTypeMode.FILE_TYPE_MODE_EXTERNAL).foreach {
      case (ft, mode) =>
        val protoType = DataTypeProtoConverter.toConnectProtoType(ft)
        assert(protoType.getKindCase === proto.DataType.KindCase.FILE)
        assert(protoType.getFile.getMode === mode)
        assert(DataTypeProtoConverter.toCatalystType(protoType) === ft)
        assert(ConnectTypeOps.forEncoder(FileRefEncoder(ft.mode)).get.dataType === ft)
    }
    // An unspecified mode is a FILE of unknown mode.
    val unspecified = proto.DataType
      .newBuilder()
      .setFile(proto.DataType.File.newBuilder().build())
      .build()
    assert(DataTypeProtoConverter.toCatalystType(unspecified) === FileType())
  }

  test("multiple batches - split by record count") {
    val inspector = new CountingBatchInspector
    roundTripAndCheckIdentical(
      singleIntEncoder,
      inspectBatch = inspector,
      maxBatchSize = 32 * 1024) { () =>
      Iterator.tabulate(1024 * 1024)(i => Row(i))
    }
    assert(inspector.numBatches == 256)
  }

  test("multiple batches - split by size") {
    val dataGen = { () =>
      Iterator.tabulate(4 * 1024)(i => Row(i))
    }

    // Normal interval
    val inspector1 = new CountingBatchInspector
    roundTripAndCheckIdentical(singleIntEncoder, maxBatchSize = 1024, inspectBatch = inspector1)(
      dataGen)
    assert(inspector1.numBatches == 16)
    assert(inspector1.sizeInBytesPerBatch >= 1024)
    assert(inspector1.sizeInBytesPerBatch <= 1024 + 128 * 5)

    // Lowest possible interval
    val inspector2 = new CountingBatchInspector
    roundTripAndCheckIdentical(
      singleIntEncoder,
      maxBatchSize = 1024,
      batchSizeCheckInterval = 1,
      inspectBatch = inspector2)(dataGen)
    assert(inspector2.numBatches == 20)
    assert(inspector2.sizeInBytesPerBatch >= 1024)
    assert(inspector2.sizeInBytesPerBatch <= 1024 + 128 * 2)
    assert(inspector2.sizeInBytesPerBatch < inspector1.sizeInBytesPerBatch)
  }

  test("use after close") {
    val iterator = serializeToArrow(Iterator.single(Row(0)), singleIntEncoder, allocator)
    assert(iterator.hasNext)
    iterator.close()
    assert(!iterator.hasNext)
    intercept[NoSuchElementException](iterator.next())
  }

  /* ******************************************************************** *
   * Encoder specification tests
   * ******************************************************************** */
  // Lenient mode
  // Errors

  test("primitive fields") {
    val encoder = ScalaReflection.encoderFor[PrimitiveData]
    roundTripAndCheckIdentical(encoder) { () =>
      Iterator.tabulate(10) { i =>
        PrimitiveData(i, i, i.toDouble, i.toFloat, i.toShort, i.toByte, i < 4)
      }
    }
  }

  test("boxed primitive fields") {
    val encoder = ScalaReflection.encoderFor[BoxedData]
    roundTripAndCheckIdentical(encoder) { () =>
      val maybeNull = MaybeNull(3)
      Iterator.tabulate(100) { i =>
        BoxedData(
          intField = maybeNull(i),
          longField = maybeNull(i),
          doubleField = maybeNull(i.toDouble),
          floatField = maybeNull(i.toFloat),
          shortField = maybeNull(i.toShort),
          byteField = maybeNull(i.toByte),
          booleanField = maybeNull(i > 4))
      }
    }
  }

  test("special floating point numbers") {
    val floatIterator = roundTrip(
      PrimitiveFloatEncoder,
      Iterator[Float](Float.NaN, Float.NegativeInfinity, Float.PositiveInfinity))
    assert(java.lang.Float.isNaN(floatIterator.next()))
    assert(floatIterator.next() == Float.NegativeInfinity)
    assert(floatIterator.next() == Float.PositiveInfinity)
    assert(!floatIterator.hasNext)
    floatIterator.close()

    val doubleIterator = roundTrip(
      PrimitiveDoubleEncoder,
      Iterator[Double](Double.NaN, Double.NegativeInfinity, Double.PositiveInfinity))
    assert(java.lang.Double.isNaN(doubleIterator.next()))
    assert(doubleIterator.next() == Double.NegativeInfinity)
    assert(doubleIterator.next() == Double.PositiveInfinity)
    assert(!doubleIterator.hasNext)
    doubleIterator.close()
  }

  test("nullable fields") {
    val encoder = ScalaReflection.encoderFor[NullableData]
    // SPARK-44457: Similar to SPARK-42770, calling `truncatedTo(ChronoUnit.MICROS)`
    // on `Instant.now()` and `LocalDateTime.now()` to ensure microsecond accuracy is used.
    val instant = java.time.Instant.now().truncatedTo(ChronoUnit.MICROS)
    val now = java.time.LocalDateTime.now().truncatedTo(ChronoUnit.MICROS)
    val today = java.time.LocalDate.now()
    roundTripAndCheckIdentical(encoder) { () =>
      val maybeNull = MaybeNull(3)
      Iterator.tabulate(100) { i =>
        NullableData(
          string = maybeNull(if (i % 7 == 0) "" else "s" + i),
          month = maybeNull(java.time.Month.of(1 + (i % 12))),
          foo = maybeNull(FooEnum(i % FooEnum.maxId)),
          decimal = maybeNull(Decimal(i)),
          scalaBigDecimal = maybeNull(BigDecimal(javaBigDecimal(i + 1))),
          javaBigDecimal = maybeNull(javaBigDecimal(i + 2)),
          scalaBigInt = maybeNull(BigInt(i + 3)),
          javaBigInteger = maybeNull(java.math.BigInteger.valueOf(i + 4)),
          duration = maybeNull(java.time.Duration.ofDays(i)),
          period = maybeNull(java.time.Period.ofMonths(i)),
          date = maybeNull(java.sql.Date.valueOf(today.plusDays(i))),
          localDate = maybeNull(today.minusDays(i)),
          timestamp = maybeNull(java.sql.Timestamp.valueOf(now.plusSeconds(i))),
          instant = maybeNull(instant.plusSeconds(i * 100)),
          localDateTime = maybeNull(now.minusHours(i)))
      }
    }
  }

  test("binary field") {
    val encoder = ScalaReflection.encoderFor[BinaryData]
    roundTripAndCheckIdentical(encoder) { () =>
      val maybeNull = MaybeNull(3)
      Iterator.tabulate(100) { i =>
        BinaryData(maybeNull(Array.tabulate(i % 100)(_.toByte)))
      }
    }
  }

  // Row and Scala class are already covered in other tests
  test("javabean") {
    val encoder = JavaTypeInference.encoderFor[DummyBean](classOf[DummyBean])
    roundTripAndCheckIdentical(encoder) { () =>
      val maybeNull = MaybeNull(6)
      Iterator.tabulate(100) { i =>
        val bean = new DummyBean()
        bean.setBigInteger(maybeNull(java.math.BigInteger.valueOf(i)))
        bean
      }
    }
  }

  test("defined by constructor parameters") {
    val encoder = ScalaReflection.encoderFor[NonProduct]
    roundTripAndCheckIdentical(encoder) { () =>
      Iterator.tabulate(100) { i =>
        new NonProduct("k" + i, i.toDouble)
      }
    }
  }

  test("option") {
    val encoder = ScalaReflection.encoderFor[Option[String]]
    roundTripAndCheckIdentical(encoder) { () =>
      val maybeNull = MaybeNull(6)
      Iterator.tabulate(100) { i =>
        Option(maybeNull("v" + i))
      }
    }
  }

  test("arrays") {
    val encoder = ScalaReflection.encoderFor[ArrayData]
    roundTripAndCheckIdentical(encoder) { () =>
      val maybeNull = MaybeNull(5)
      Iterator.tabulate(100) { i =>
        ArrayData(
          maybeNull(Array.tabulate[Double](i % 9)(_.toDouble)),
          maybeNull(Array.tabulate[String](i % 21)(i => maybeNull("s" + i))),
          maybeNull(Array.tabulate[Array[Int]](i % 13) { i =>
            maybeNull {
              Array.fill(i % 29)(i)
            }
          }))
      }
    }
  }

  test("scala iterables") {
    val encoder = ScalaReflection.encoderFor[ListData]
    roundTripAndCheckIdentical(encoder) { () =>
      val maybeNull = MaybeNull(5)
      Iterator.tabulate(100) { i =>
        ListData(
          maybeNull(Seq.tabulate[String](i % 9)(i => maybeNull("s" + i))),
          maybeNull(Seq.tabulate[Int](i % 10)(identity)),
          maybeNull(Set(i.toLong, i.toLong - 1, i.toLong - 33)),
          maybeNull(mutable.Queue.tabulate(5 + i % 6) { i =>
            Option(maybeNull(BigInt(i)))
          }))
      }
    }
  }

  test("java lists") {
    def genJavaData[E](n: Int, collection: util.Collection[E])(f: Int => E): Unit = {
      Iterator.tabulate(n)(f).foreach(collection.add)
    }
    val encoder = JavaTypeInference.encoderFor(classOf[JavaListData])
    roundTripAndCheckIdentical(encoder) { () =>
      val maybeNull = MaybeNull(7)
      Iterator.tabulate(1) { i =>
        val bean = new JavaListData
        bean.setListOfDecimal(maybeNull {
          val list = new util.ArrayList[java.math.BigDecimal]
          genJavaData(i % 7, list) { i => maybeNull(java.math.BigDecimal.valueOf(i * 33)) }
          list
        })
        bean.setListOfBigInt(maybeNull {
          val list = new util.LinkedList[java.math.BigInteger]
          genJavaData(10, list) { i => maybeNull(java.math.BigInteger.valueOf(i * 50)) }
          list
        })
        bean.setListOfStrings(maybeNull {
          val list = new util.ArrayList[String]
          genJavaData((i + 5) % 50, list) { i => maybeNull("v" + (i * 2)) }
          list
        })
        bean.setListOfBytes(maybeNull(Collections.singletonList(i.toByte)))
        bean
      }
    }
  }

  test("wrapped array") {
    val encoder = ScalaReflection.encoderFor[mutable.ArraySeq[Int]]
    val input = mutable.ArraySeq.make[Int](Array(1, 98, 7, 6))
    val iterator = roundTrip(encoder, Iterator.single(input))
    val Seq(result) = iterator.toSeq
    assert(result == input)
    assert(result.array.getClass == classOf[Array[Int]])
    iterator.close()
  }

  test("wrapped array - empty") {
    val schema = new StructType().add("names", "array<string>")
    val encoder = toRowEncoder(schema)
    val iterator = roundTrip(encoder, Iterator.single(Row(Seq())))
    val Seq(Row(raw)) = iterator.toSeq
    val seq = raw.asInstanceOf[mutable.ArraySeq[String]]
    assert(seq.isEmpty)
    assert(seq.array.getClass == classOf[Array[String]])
    iterator.close()
  }

  test("maps") {
    val encoder = ScalaReflection.encoderFor[MapData]
    roundTripAndCheckIdentical(encoder) { () =>
      val maybeNull = MaybeNull(5)
      Iterator.tabulate(100) { i =>
        MapData(
          maybeNull(
            Iterator
              .tabulate(i % 9) { i =>
                i -> maybeNull("s" + i)
              }
              .toMap),
          maybeNull(
            Iterator
              .tabulate(i % 10) { i =>
                ("s" + 1) -> maybeNull(Array.tabulate[Long]((i + 5) % 20)(_.toLong))
              }
              .toMap))
      }
    }
  }

  test("java maps") {
    val encoder = JavaTypeInference.encoderFor(classOf[JavaMapData])
    roundTripAndCheckIdentical(encoder) { () =>
      val maybeNull = MaybeNull(11)
      Iterator.tabulate(100) { i =>
        val bean = new JavaMapData
        bean.setMetricMap(maybeNull {
          val map = new util.HashMap[String, util.List[java.lang.Double]]
          (0 until (i % 20)).foreach { i =>
            val values = Array.tabulate(i % 40) { j =>
              Double.box(j.toDouble)
            }
            map.put("k" + i, maybeNull(util.Arrays.asList(values: _*)))
          }
          map
        })
        bean.setDummyToStringMap(maybeNull {
          val map = new util.HashMap[DummyBean, String]
          (0 until (i % 5)).foreach { j =>
            val dummy = new DummyBean
            dummy.setBigInteger(maybeNull(java.math.BigInteger.valueOf(i * j)))
            map.put(dummy, maybeNull("s" + i + "v" + j))
          }
          map
        })
        bean
      }
    }
  }

  test("map with null key") {
    val encoder = ScalaReflection.encoderFor[Map[String, String]]
    withAllocator { allocator =>
      val iterator = ArrowSerializer.serialize(
        Iterator(Map((null.asInstanceOf[String], "kaboom?"))),
        encoder,
        allocator,
        maxRecordsPerBatch = 128,
        maxBatchSize = 1024,
        timeZoneId = "UTC",
        largeVarTypes = false)
      intercept[NullPointerException] {
        iterator.next()
      }
      iterator.close()
    }
  }

  // TODO follow-up with more null tests here:
  // - Null primitive
  // - Non-nullable map value
  // - Non-nullable structfield
  // - Non-nullable array element.

  test("lenient field serialization - date/localdate") {
    val base = java.time.LocalDate.now()
    val localDates = () => Iterator.tabulate(10)(i => base.plusDays(i * i * 60))
    val dates = () => localDates().map(java.sql.Date.valueOf)
    val combo = () => localDates() ++ dates()
    roundTripAndCheck(DateEncoder(true), dates, dates)
    roundTripAndCheck(DateEncoder(true), localDates, dates)
    roundTripAndCheck(DateEncoder(true), combo, () => dates() ++ dates())
    roundTripAndCheck(LocalDateEncoder(true), dates, localDates)
    roundTripAndCheck(LocalDateEncoder(true), localDates, localDates)
    roundTripAndCheck(LocalDateEncoder(true), combo, () => localDates() ++ localDates())
  }

  test("lenient field serialization - timestamp/instant") {
    // SPARK-44457: Similar to SPARK-42770, calling `truncatedTo(ChronoUnit.MICROS)`
    // on `Instant.now()` to ensure microsecond accuracy is used.
    val base = java.time.Instant.now().truncatedTo(ChronoUnit.MICROS)
    val instants = () => Iterator.tabulate(10)(i => base.plusSeconds(i * i * 60))
    val timestamps = () => instants().map(java.sql.Timestamp.from)
    val combo = () => instants() ++ timestamps()
    roundTripAndCheck(InstantEncoder(true), instants, instants)
    roundTripAndCheck(InstantEncoder(true), timestamps, instants)
    roundTripAndCheck(InstantEncoder(true), combo, () => instants() ++ instants())
    roundTripAndCheck(TimestampEncoder(true), instants, timestamps)
    roundTripAndCheck(TimestampEncoder(true), timestamps, timestamps)
    roundTripAndCheck(TimestampEncoder(true), combo, () => timestamps() ++ timestamps())
  }

  test("lenient field serialization - decimal") {
    val base = javaBigDecimal(137, DecimalType.DEFAULT_SCALE)
    val bigDecimals = () =>
      Iterator.tabulate(100) { i =>
        base.multiply(javaBigDecimal(i)).setScale(DecimalType.DEFAULT_SCALE)
      }
    val bigInts = () => bigDecimals().map(_.toBigInteger)
    val scalaBigDecimals = () => bigDecimals().map(BigDecimal.apply)
    val scalaBigInts = () => bigDecimals().map(v => BigInt(v.toBigInteger))
    val sparkDecimals = () => bigDecimals().map(Decimal.apply)
    val encoder = JavaDecimalEncoder(DecimalType.SYSTEM_DEFAULT, lenientSerialization = true)
    roundTripAndCheck(encoder, bigDecimals, bigDecimals)
    roundTripAndCheck(encoder, bigInts, bigDecimals)
    roundTripAndCheck(encoder, scalaBigDecimals, bigDecimals)
    roundTripAndCheck(encoder, scalaBigInts, bigDecimals)
    roundTripAndCheck(encoder, sparkDecimals, bigDecimals)
    roundTripAndCheck(
      encoder,
      () => bigDecimals() ++ bigInts() ++ scalaBigDecimals() ++ scalaBigInts() ++ sparkDecimals(),
      () => Iterator.fill(5)(bigDecimals()).flatten)
  }

  test("lenient field serialization - iterables") {
    val encoder = IterableEncoder(
      classTag[Seq[Int]],
      BoxedIntEncoder,
      containsNull = true,
      lenientSerialization = true)
    val elements = Seq(Array(1, 7, 8), Array.emptyIntArray, Array(88))
    val primitiveArrays = () => elements.iterator
    val genericArrays = () => elements.iterator.map(v => v.map(Int.box))
    val lists = () => elements.iterator.map(v => java.util.Arrays.asList(v.map(Int.box): _*))
    val seqs = () => elements.iterator.map(_.toSeq)
    roundTripAndCheck(encoder, seqs, seqs)
    roundTripAndCheck(encoder, primitiveArrays, seqs)
    roundTripAndCheck(encoder, genericArrays, seqs)
    roundTripAndCheck(encoder, lists, seqs)
    roundTripAndCheck(
      encoder,
      () => lists() ++ seqs() ++ genericArrays() ++ primitiveArrays(),
      () => Iterator.fill(4)(seqs()).flatten)
  }

  private val wideSchemaEncoder = toRowEncoder(
    new StructType()
      .add("b", "string")
      .add(
        "c",
        new StructType()
          .add("ca", "array<int>")
          .add("cb", "binary")
          .add("cc", "float"))
      .add(
        "d",
        ArrayType(
          new StructType()
            .add("da", "decimal(20, 10)")
            .add("db", "string")
            .add("dc", "boolean"))))

  private val narrowSchemaEncoder = toRowEncoder(
    new StructType()
      .add("b", "string")
      .add(
        "C",
        new StructType()
          .add("Ca", "array<int>")
          .add("Cb", "binary"))
      .add(
        "d",
        ArrayType(
          new StructType()
            .add("da", "decimal(20, 10)")
            .add("db", "string"))))

  test("bind to schema") {
    // Binds to a wider schema. The narrow schema has fewer (nested) fields, and uses different
    // cased names in a couple of places.
    withAllocator { allocator =>
      val input = Row(
        "foo",
        Row(Seq(1, 7, 5), Array[Byte](8.toByte, 756.toByte), 5f),
        Seq(Row(null, "a", false), Row(javaBigDecimal(57853, 10), "b", false)))
      val expected = Row(
        "foo",
        Row(Seq(1, 7, 5), Array[Byte](8.toByte, 756.toByte)),
        Seq(Row(null, "a"), Row(javaBigDecimal(57853, 10), "b")))
      val arrowBatches = serializeToArrow(Iterator.single(input), wideSchemaEncoder, allocator)
      val result =
        ArrowDeserializers.deserializeFromArrow(
          arrowBatches,
          narrowSchemaEncoder,
          allocator,
          timeZoneId = "UTC")
      try {
        val actual = result.next()
        assert(result.isEmpty)
        assert(expected === actual)
      } finally {
        result.close()
        arrowBatches.close()
      }
    }
  }

  test("unknown field") {
    withAllocator { allocator =>
      val arrowBatches = serializeToArrow(Iterator.empty, narrowSchemaEncoder, allocator)
      intercept[SparkRuntimeException] {
        ArrowDeserializers.deserializeFromArrow(
          arrowBatches,
          wideSchemaEncoder,
          allocator,
          timeZoneId = "UTC")
      }
      arrowBatches.close()
    }
  }

  test("duplicate fields") {
    // Arrow data with [foO, Foo] decoded into [foo]: positional matching binds foo → foO (pos 0),
    // and the extra Foo column is ignored (over-complete schema is allowed).
    val duplicateSchemaEncoder = toRowEncoder(
      new StructType()
        .add("foO", "string")
        .add("Foo", "string"))
    val fooSchemaEncoder = toRowEncoder(
      new StructType()
        .add("foo", "string"))
    withAllocator { allocator =>
      val arrowBatches = serializeToArrow(Iterator.empty, duplicateSchemaEncoder, allocator)
      // Should not throw: RowEncoder uses positional binding, so foo binds to foO at position 0.
      val result = ArrowDeserializers.deserializeFromArrow(
        arrowBatches,
        fooSchemaEncoder,
        allocator,
        timeZoneId = "UTC")
      assert(!result.hasNext)
      arrowBatches.close()
      result.close()
    }
  }

  test("row with duplicate column names") {
    // Spark DataFrames allow duplicate column names. collect() must round-trip such rows
    // without throwing AMBIGUOUS_COLUMN_OR_FIELD.
    val schema = new StructType()
      .add("channel", "string")
      .add("channel", "string")
    val encoder = toRowEncoder(schema)
    val rows = Seq(Row("a", "b"), Row("c", "d"), Row(null, "e"))
    val iterator = roundTrip(encoder, rows.iterator)
    try {
      compareIterators(rows.iterator, iterator)
    } finally {
      iterator.close()
    }
  }

  test("row schema validation - column name mismatch") {
    val serializeEncoder = toRowEncoder(new StructType().add("a", "string").add("b", "string"))
    val deserializeEncoder = toRowEncoder(new StructType().add("a", "string").add("x", "string"))
    withAllocator { allocator =>
      val arrowBatches = serializeToArrow(Iterator.empty, serializeEncoder, allocator)
      val e = intercept[SparkRuntimeException] {
        ArrowDeserializers.deserializeFromArrow(
          arrowBatches,
          deserializeEncoder,
          allocator,
          timeZoneId = "UTC")
      }
      assert(e.getCondition == "ARROW_SCHEMA_FIELD_NAME_MISMATCH")
      arrowBatches.close()
    }
  }

  test("row schema validation - encoder has more fields than Arrow data") {
    val serializeEncoder = toRowEncoder(new StructType().add("a", "string"))
    val deserializeEncoder =
      toRowEncoder(new StructType().add("a", "string").add("b", "string"))
    withAllocator { allocator =>
      val arrowBatches = serializeToArrow(Iterator.empty, serializeEncoder, allocator)
      val e = intercept[SparkRuntimeException] {
        ArrowDeserializers.deserializeFromArrow(
          arrowBatches,
          deserializeEncoder,
          allocator,
          timeZoneId = "UTC")
      }
      assert(e.getCondition == "ARROW_SCHEMA_FIELD_COUNT_MISMATCH")
      arrowBatches.close()
    }
  }

  case class MyTestClass(value: Int)
  OuterScopes.addOuterScope(this)

  test("REPL generated classes") {
    val encoder = ScalaReflection.encoderFor[MyTestClass]
    roundTripAndCheckIdentical(encoder) { () =>
      Iterator.tabulate(10)(MyTestClass)
    }
  }

  test("java serialization") {
    val encoder = agnosticEncoderFor(Encoders.javaSerialization[(Int, String)])
    roundTripAndCheckIdentical(encoder) { () =>
      Iterator.tabulate(10)(i => (i, "itr_" + i))
    }
  }

  test("kryo serialization") {
    val e = intercept[SparkRuntimeException] {
      val encoder = agnosticEncoderFor(Encoders.kryo[(Int, String)])
      roundTripAndCheckIdentical(encoder) { () =>
        Iterator.tabulate(10)(i => (i, "itr_" + i))
      }
    }
    assert(e.getCondition == "CANNOT_USE_KRYO")
  }

  test("transforming encoder") {
    val schema = new StructType()
      .add("key", IntegerType)
      .add("value", StringType)
    val encoder =
      TransformingEncoder(classTag[(Int, String)], toRowEncoder(schema), () => new TestCodec)
    roundTripAndCheckIdentical(encoder) { () =>
      Iterator.tabulate(10)(i => (i, "v" + i))
    }
  }

  /* ******************************************************************** *
   * Arrow deserialization upcasting
   * ******************************************************************** */
  // Not supported: UDT, CalendarInterval
  // Not tested: Char/Varchar.
  private case class UpCastTestCase[I](input: AgnosticEncoder[I], generator: Int => I) {
    def test[O](output: AgnosticEncoder[O], convert: I => O): this.type = {
      val name = "upcast " + input.dataType.catalogString + " to " + output.dataType.catalogString
      ArrowEncoderSuite.this.test(name) {
        def data: Iterator[I] = Iterator.tabulate(5)(generator)
        val result = roundTripWithDifferentIOEncoders(input, output, data)
        try {
          compareIterators(data.map(convert), result)
        } finally {
          result.close()
        }
      }
      this
    }

    def nullTest[O](e: AgnosticEncoder[O]): this.type = {
      test(e, _.asInstanceOf[O])
    }
  }

  private val timestampFormatter = TimestampFormatter.getFractionFormatter(ZoneOffset.UTC)
  private val dateFormatter = DateFormatter()

  private def scalaDecimalEncoder(precision: Int, scale: Int = 0): ScalaDecimalEncoder = {
    ScalaDecimalEncoder(DecimalType(precision, scale))
  }

  UpCastTestCase(NullEncoder, _ => null)
    .nullTest(BoxedBooleanEncoder)
    .nullTest(BoxedByteEncoder)
    .nullTest(BoxedShortEncoder)
    .nullTest(BoxedIntEncoder)
    .nullTest(BoxedLongEncoder)
    .nullTest(BoxedFloatEncoder)
    .nullTest(BoxedDoubleEncoder)
    .nullTest(StringEncoder)
    .nullTest(DateEncoder(false))
    .nullTest(TimestampEncoder(false))
  UpCastTestCase(PrimitiveBooleanEncoder, _ % 2 == 0)
    .test(StringEncoder, _.toString)
  UpCastTestCase(PrimitiveByteEncoder, i => i.toByte)
    .test(PrimitiveShortEncoder, _.toShort)
    .test(PrimitiveIntEncoder, _.toInt)
    .test(PrimitiveLongEncoder, _.toLong)
    .test(PrimitiveFloatEncoder, _.toFloat)
    .test(PrimitiveDoubleEncoder, _.toDouble)
    .test(scalaDecimalEncoder(3), BigDecimal(_))
    .test(scalaDecimalEncoder(5, 2), BigDecimal(_))
    .test(StringEncoder, _.toString)
  UpCastTestCase(PrimitiveShortEncoder, i => i.toShort)
    .test(PrimitiveIntEncoder, _.toInt)
    .test(PrimitiveLongEncoder, _.toLong)
    .test(PrimitiveFloatEncoder, _.toFloat)
    .test(PrimitiveDoubleEncoder, _.toDouble)
    .test(scalaDecimalEncoder(5), BigDecimal(_))
    .test(scalaDecimalEncoder(10, 5), BigDecimal(_))
    .test(StringEncoder, _.toString)
  UpCastTestCase(PrimitiveIntEncoder, i => i)
    .test(PrimitiveLongEncoder, _.toLong)
    .test(PrimitiveFloatEncoder, _.toFloat)
    .test(PrimitiveDoubleEncoder, _.toDouble)
    .test(scalaDecimalEncoder(10), BigDecimal(_))
    .test(scalaDecimalEncoder(13, 3), BigDecimal(_))
    .test(StringEncoder, _.toString)
  UpCastTestCase(PrimitiveLongEncoder, i => i.toLong)
    .test(PrimitiveFloatEncoder, _.toFloat)
    .test(PrimitiveDoubleEncoder, _.toDouble)
    .test(scalaDecimalEncoder(20), BigDecimal(_))
    .test(scalaDecimalEncoder(25, 5), BigDecimal(_))
    .test(TimestampEncoder(false), s => toJavaTimestamp(s * MICROS_PER_SECOND))
    .test(StringEncoder, _.toString)
  UpCastTestCase(PrimitiveFloatEncoder, i => i.toFloat)
    .test(PrimitiveDoubleEncoder, _.toDouble)
    .test(StringEncoder, _.toString)
  UpCastTestCase(PrimitiveDoubleEncoder, i => i.toDouble)
    .test(StringEncoder, _.toString)
  UpCastTestCase(scalaDecimalEncoder(2), BigDecimal(_))
    .test(PrimitiveByteEncoder, _.toByte)
    .test(PrimitiveShortEncoder, _.toShort)
    .test(PrimitiveIntEncoder, _.toInt)
    .test(PrimitiveLongEncoder, _.toLong)
    .test(scalaDecimalEncoder(7, 5), identity)
    .test(StringEncoder, _.toString())
  UpCastTestCase(scalaDecimalEncoder(4), BigDecimal(_))
    .test(PrimitiveShortEncoder, _.toShort)
    .test(PrimitiveIntEncoder, _.toInt)
    .test(PrimitiveLongEncoder, _.toLong)
    .test(scalaDecimalEncoder(10, 1), identity)
    .test(StringEncoder, _.toString())
  UpCastTestCase(scalaDecimalEncoder(9), BigDecimal(_))
    .test(PrimitiveIntEncoder, _.toInt)
    .test(PrimitiveLongEncoder, _.toLong)
    .test(scalaDecimalEncoder(13, 4), identity)
    .test(StringEncoder, _.toString())
  UpCastTestCase(scalaDecimalEncoder(18), BigDecimal(_))
    .test(PrimitiveLongEncoder, _.toLong)
    .test(scalaDecimalEncoder(23, 1), identity)
    .test(StringEncoder, _.toString())
  UpCastTestCase(scalaDecimalEncoder(7, 3), BigDecimal(_))
    .test(scalaDecimalEncoder(9, 5), identity)
    .test(scalaDecimalEncoder(23, 3), identity)
  UpCastTestCase(DateEncoder(false), i => toJavaDate(i))
    .test(
      TimestampEncoder(false),
      date => toJavaTimestamp(daysToMicros(fromJavaDate(date), ZoneOffset.UTC)))
    .test(
      LocalDateTimeEncoder,
      date => microsToLocalDateTime(daysToMicros(fromJavaDate(date), ZoneOffset.UTC)))
    .test(StringEncoder, date => dateFormatter.format(date))
  UpCastTestCase(TimestampEncoder(false), i => toJavaTimestamp(i))
    .test(PrimitiveLongEncoder, ts => Math.floorDiv(fromJavaTimestamp(ts), MICROS_PER_SECOND))
    .test(LocalDateTimeEncoder, ts => microsToLocalDateTime(fromJavaTimestamp(ts)))
    .test(StringEncoder, ts => timestampFormatter.format(ts))
  UpCastTestCase(LocalDateTimeEncoder, i => microsToLocalDateTime(i))
    .test(TimestampEncoder(false), ldt => toJavaTimestamp(localDateTimeToMicros(ldt)))
    .test(StringEncoder, ldt => timestampFormatter.format(ldt))
  UpCastTestCase(DayTimeIntervalEncoder, i => Duration.ofDays(i))
    .test(
      StringEncoder,
      { i =>
        toDayTimeIntervalString(
          durationToMicros(i),
          ANSI_STYLE,
          DayTimeIntervalType.DEFAULT.startField,
          DayTimeIntervalType.DEFAULT.endField)
      })

  for (micros <- Seq(Long.MinValue, Long.MaxValue, -1L, 0L, 1L, 10000000000000000L)) {
    test(s"day-time intervals retain full microsecond range: $micros") {
      val duration = Duration.of(micros, ChronoUnit.MICROS)
      val values = Seq(duration, null, Duration.ZERO)
      val result = roundTrip(DayTimeIntervalEncoder, values.iterator)
      try {
        assert(result.toSeq == values)
      } finally {
        result.close()
      }
      val strings =
        roundTripWithDifferentIOEncoders(DayTimeIntervalEncoder, StringEncoder, values.iterator)
      try {
        assert(strings.toSeq == values.map { value =>
          if (value == null) {
            null
          } else {
            toDayTimeIntervalString(
              durationToMicros(value),
              ANSI_STYLE,
              DayTimeIntervalType.DEFAULT.startField,
              DayTimeIntervalType.DEFAULT.endField)
          }
        })
      } finally {
        strings.close()
      }
    }
  }

  UpCastTestCase(YearMonthIntervalEncoder, i => Period.ofMonths(i))
    .test(
      StringEncoder,
      { i =>
        toYearMonthIntervalString(
          periodToMonths(i),
          ANSI_STYLE,
          YearMonthIntervalType.DEFAULT.startField,
          YearMonthIntervalType.DEFAULT.endField)
      })
  UpCastTestCase(BinaryEncoder, i => Array.tabulate(10)(j => (64 + j + i).toByte))
    .test(StringEncoder, bytes => SparkStringUtils.getHexString(bytes))

  /* ******************************************************************** *
   * Arrow serialization/deserialization specific errors
   * ******************************************************************** */
  test("unsupported encoders") {
    // CalendarIntervalEncoder
    val data = null.asInstanceOf[AnyRef]
    intercept[SparkUnsupportedOperationException](
      ArrowSerializer.serializerFor(CalendarIntervalEncoder, data))

    // UDT
    val udtEncoder = UDTEncoder(new UDTNotSupported, classOf[UDTNotSupported])
    intercept[SparkUnsupportedOperationException](ArrowSerializer.serializerFor(udtEncoder, data))
  }

  test("SPARK-62609: UUID round trips for scalars and nested fields across batches") {
    val id = java.util.UUID.fromString("00112233-4455-6677-8899-aabbccddeeff")
    val nil = new java.util.UUID(0L, 0L)
    val max = new java.util.UUID(-1L, -1L)
    roundTripAndCheckIdentical(UuidEncoder, maxRecordsPerBatch = 2) { () =>
      Iterator(id, null, nil, max)
    }
    val schema = new StructType()
      .add("id", UuidType)
      .add("ids", MapType(UuidType, ArrayType(UuidType)))
    roundTripAndCheckIdentical(toRowEncoder(schema), maxRecordsPerBatch = 1) { () =>
      Iterator(Row(id, Map(nil -> Seq(id, null, max))), Row(null, null), Row(max, Map.empty))
    }
  }

  test("SPARK-62609: decode tagged UUID storage before extension registration") {
    withAllocator { allocator =>
      val metadata = Map("ARROW:extension:name" -> "arrow.uuid").asJava
      val fieldType = new FieldType(true, new ArrowType.FixedSizeBinary(16), null, metadata)
      val vector = new FixedSizeBinaryVector("id", fieldType, allocator)
      try {
        vector.setSafe(0, Array.tabulate[Byte](16)(i => (i * 17).toByte))
        vector.setNull(1)
        vector.setValueCount(2)
        val reader = ArrowDeserializers.deserializerFor(UuidEncoder, vector, "UTC")
        assert(reader.get(0) == java.util.UUID.fromString("00112233-4455-6677-8899-aabbccddeeff"))
        assert(reader.get(1) == null)
      } finally {
        vector.close()
      }
    }
  }

  test("SPARK-62609: untagged fixed-size binary is not UUID") {
    withAllocator { allocator =>
      val vector = new FixedSizeBinaryVector("id", allocator, 16)
      try {
        val error = intercept[SparkUnsupportedOperationException] {
          ArrowSerializer.serializerFor(UuidEncoder, vector)
        }
        assert(error.getCondition == "UNSUPPORTED_DATATYPE")
        assert(error.getMessageParameters.get("typeName") == "\"UUID\"")
        intercept[SparkUnsupportedOperationException] {
          ArrowDeserializers.deserializerFor(UuidEncoder, vector, "UTC")
        }
      } finally {
        vector.close()
      }
    }
  }

  test("SPARK-63310: OBJECT is not supported") {
    val objectType = SqlObjectType(Array(StructField("a", IntegerType)))
    val objectEncoder = toRowEncoder(new StructType().add("o", objectType))
    val structSchema = new StructType().add("o", new StructType().add("a", IntegerType))
    def check(f: => Any): Unit = {
      val e = intercept[SparkUnsupportedOperationException](f)
      assert(e.getCondition == "UNSUPPORTED_DATATYPE")
      assert(e.getMessageParameters.get("typeName") == "\"OBJECT<a: INT>\"")
    }

    withAllocator { allocator =>
      check(ArrowSerializer.serialize(Iterator.empty, objectEncoder, allocator, "UTC", false))

      // The vectors of a STRUCT column with the same name and fields.
      val root = VectorSchemaRoot.create(
        ArrowUtils.toArrowSchema(structSchema, "UTC", true, false),
        allocator)
      try {
        check(ArrowSerializer.serializerFor(objectEncoder, root))
        check(ArrowDeserializers.deserializerFor(objectEncoder, root, "UTC"))
      } finally {
        root.close()
      }
    }
  }

  test("unsupported encoder/vector combinations") {
    // Also add a test for the serializer...
    withAllocator { allocator =>
      intercept[RuntimeException] {
        ArrowSerializer.serializerFor(StringEncoder, new VarBinaryVector("bytes", allocator))
      }
    }
  }

  // SPARK-57371: ArrowDeserializers resolves Scala collection companions and Enumeration modules
  // via runtime reflection, which is not thread-safe (scala/bug#6240): a concurrent
  // `mirror.classSymbol(cls).companion/.module.asModule` can observe the symbol as `NoSymbol` and
  // throw `ScalaReflectionException: <none> is not a module`. ArrowDeserializers serializes the
  // reflection through a single monitor. The race only manifests while a mirror's symbol table is
  // cold, so each repetition below builds a fresh mirror over a classloader parented at the
  // platform loader (so `scala.*` is reloaded cold) and drives the real synchronized method from
  // several threads released at once; without the lock it races red.

  private val collectionCompanionClassNames = Seq(
    "scala.collection.immutable.List",
    "scala.collection.immutable.Vector",
    "scala.collection.immutable.Set",
    "scala.collection.immutable.Map",
    "scala.collection.mutable.ArrayBuffer",
    "scala.collection.mutable.HashMap")

  /** A fresh classloader parented at the platform loader, so `scala.*` is reloaded cold. */
  private def newColdLoader(): URLClassLoader = {
    val urls = System
      .getProperty("java.class.path")
      .split(File.pathSeparator)
      .filter(_.nonEmpty)
      .map(p => new File(p).toURI.toURL)
    new URLClassLoader(urls, ClassLoader.getPlatformClassLoader)
  }

  // Drive `resolve` against a fresh cold mirror from 8 threads, 50 times; fail on any error/hang.
  private def hammerReflection(
      names: Seq[String],
      resolve: (ru.Mirror, Class[_]) => Any): Unit = {
    val errors = new ConcurrentLinkedQueue[Throwable]()
    for (_ <- 0 until 50) {
      val loader = newColdLoader()
      val mirror = ru.runtimeMirror(loader)
      val classes = names.map(loader.loadClass)
      val barrier = new CyclicBarrier(8)
      val threads = (0 until 8).map { _ =>
        new Thread(() => {
          barrier.await() // release all threads simultaneously onto the cold mirror
          classes.foreach { cls =>
            try resolve(mirror, cls)
            catch { case e: Throwable => errors.add(e) }
          }
        })
      }
      threads.foreach(_.start())
      threads.foreach { t =>
        t.join(60000)
        assert(!t.isAlive, "thread did not finish within 60s (possible deadlock)")
      }
    }
    assert(
      errors.isEmpty,
      s"reflection raced under concurrent access (${errors.size} error(s)): " +
        errors.asScala.map(e => s"${e.getClass.getName}: ${e.getMessage}").toSet.mkString("; "))
  }

  test("SPARK-57371: resolveCompanion is thread-safe under concurrent cold-mirror access") {
    hammerReflection(
      collectionCompanionClassNames,
      (m, c) => ArrowDeserializers.resolveCompanionFromMirror(m, c))
  }

  test("SPARK-57371: resolveEnum is thread-safe under concurrent cold-mirror access") {
    hammerReflection(
      Seq(FooEnum.getClass.getName),
      (m, c) => ArrowDeserializers.resolveEnumFromMirror(m, c))
  }
}

// TODO fix actual Null fields, e.g.: nullable: Null
case class FileData(id: Int, file: FileRef, files: Seq[FileRef])

class FileBean {
  @BeanProperty var file: FileRef = _
  override def equals(other: Any): Boolean = other match {
    case b: FileBean => file == b.file
    case _ => false
  }
  override def hashCode(): Int = Objects.hashCode(file)
}

case class NullableData(
    string: String,
    month: java.time.Month,
    foo: FooEnum,
    decimal: Decimal,
    scalaBigDecimal: BigDecimal,
    javaBigDecimal: java.math.BigDecimal,
    scalaBigInt: BigInt,
    javaBigInteger: java.math.BigInteger,
    duration: java.time.Duration,
    period: java.time.Period,
    date: java.sql.Date,
    localDate: java.time.LocalDate,
    timestamp: java.sql.Timestamp,
    instant: java.time.Instant,
    localDateTime: java.time.LocalDateTime)

case class BinaryData(binary: Array[Byte]) {
  def canEqual(other: Any): Boolean = other.isInstanceOf[BinaryData]

  override def equals(other: Any): Boolean = other match {
    case that: BinaryData if that.canEqual(this) =>
      java.util.Arrays.equals(binary, that.binary)
    case _ => false
  }

  override def hashCode(): Int = java.util.Arrays.hashCode(binary)
}

class NonProduct(val name: String, val value: Double) extends DefinedByConstructorParams {

  def canEqual(other: Any): Boolean = other.isInstanceOf[NonProduct]

  override def equals(other: Any): Boolean = other match {
    case that: NonProduct =>
      (that canEqual this) &&
      name == that.name &&
      value == that.value
    case _ => false
  }

  override def hashCode(): Int = {
    val state = Seq(name, value)
    state.map(_.hashCode()).foldLeft(0)((a, b) => 31 * a + b)
  }
}

case class ArrayData(doubles: Array[Double], strings: Array[String], nested: Array[Array[Int]]) {
  def canEqual(other: Any): Boolean = other.isInstanceOf[ArrayData]

  override def equals(other: Any): Boolean = other match {
    case that: ArrayData if that.canEqual(this) =>
      Objects.deepEquals(that.doubles, doubles) &&
      Objects.deepEquals(that.strings, strings) &&
      Objects.deepEquals(that.nested, nested)
    case _ => false
  }

  override def hashCode(): Int = {
    val state = Seq(doubles, strings, nested)
    state.map(_.hashCode()).foldLeft(0)((a, b) => 31 * a + b)
  }
}

case class ListData(
    seqOfStrings: Seq[String],
    seqOfInts: Seq[Int],
    setOfLongs: Set[Long],
    queueOfBigIntOptions: mutable.Queue[Option[BigInt]])

class JavaListData {
  @scala.beans.BeanProperty
  var listOfDecimal: java.util.ArrayList[java.math.BigDecimal] = _
  @scala.beans.BeanProperty
  var listOfBigInt: java.util.LinkedList[java.math.BigInteger] = _
  @scala.beans.BeanProperty
  var listOfStrings: java.util.AbstractList[String] = _
  @scala.beans.BeanProperty
  var listOfBytes: java.util.List[java.lang.Byte] = _

  def canEqual(other: Any): Boolean = other.isInstanceOf[JavaListData]

  override def equals(other: Any): Boolean = other match {
    case that: JavaListData if that canEqual this =>
      Objects.equals(listOfDecimal, that.listOfDecimal) &&
      Objects.equals(listOfBigInt, that.listOfBigInt) &&
      Objects.equals(listOfStrings, that.listOfStrings) &&
      Objects.equals(listOfBytes, that.listOfBytes)
    case _ => false
  }

  override def hashCode(): Int = {
    val state = Seq(listOfDecimal, listOfBigInt, listOfStrings, listOfBytes)
    state.map(Objects.hashCode).foldLeft(0)((a, b) => 31 * a + b)
  }

  override def toString: String = {
    s"JavaListData(listOfDecimal=$listOfDecimal, " +
      s"listOfBigInt=$listOfBigInt, " +
      s"listOfStrings=$listOfStrings, " +
      s"listOfBytes=$listOfBytes)"
  }
}

case class MapData(intStringMap: Map[Int, String], metricMap: Map[String, Array[Long]]) {
  def canEqual(other: Any): Boolean = other.isInstanceOf[MapData]

  private def sameMetricMap(other: Map[String, Array[Long]]): Boolean = {
    if (metricMap == null && other == null) {
      true
    } else if (metricMap == null || other == null || metricMap.keySet != other.keySet) {
      false
    } else {
      metricMap.forall { case (key, values) =>
        java.util.Arrays.equals(values, other(key))
      }
    }
  }

  override def equals(other: Any): Boolean = other match {
    case that: MapData if that canEqual this =>
      Objects.deepEquals(intStringMap, that.intStringMap) &&
      sameMetricMap(that.metricMap)
    case _ => false
  }

  override def hashCode(): Int = {
    java.util.Arrays.deepHashCode(Array(intStringMap, metricMap))
  }
}

class JavaMapData {
  @scala.beans.BeanProperty
  var dummyToStringMap: java.util.Map[DummyBean, String] = _

  @scala.beans.BeanProperty
  var metricMap: java.util.HashMap[String, java.util.List[java.lang.Double]] = _

  def canEqual(other: Any): Boolean = other.isInstanceOf[JavaMapData]

  override def equals(other: Any): Boolean = other match {
    case that: JavaMapData if that canEqual this =>
      dummyToStringMap == that.dummyToStringMap &&
      metricMap == that.metricMap
    case _ => false
  }

  override def hashCode(): Int = {
    java.util.Arrays.deepHashCode(Array(dummyToStringMap, metricMap))
  }
}

class DummyBean {
  @BeanProperty var bigInteger: BigInteger = _

  override def hashCode(): Int = Objects.hashCode(bigInteger)

  override def equals(obj: Any): Boolean = obj match {
    case bean: DummyBean => Objects.equals(bigInteger, bean.bigInteger)
    case _ => false
  }
}

object FooEnum extends Enumeration {
  type FooEnum = Value
  val E1, E2 = Value
}

case class PrimitiveData(
    intField: Int,
    longField: Long,
    doubleField: Double,
    floatField: Float,
    shortField: Short,
    byteField: Byte,
    booleanField: Boolean)

case class BoxedData(
    intField: java.lang.Integer,
    longField: java.lang.Long,
    doubleField: java.lang.Double,
    floatField: java.lang.Float,
    shortField: java.lang.Short,
    byteField: java.lang.Byte,
    booleanField: java.lang.Boolean)

/** For testing UDT for a case class */
@SQLUserDefinedType(udt = classOf[UDTNotSupported])
case class UDTNotSupportedClass(i: Int)

class UDTNotSupported extends UserDefinedType[UDTNotSupportedClass] {
  override def sqlType: DataType = IntegerType
  override def userClass: Class[UDTNotSupportedClass] = classOf[UDTNotSupportedClass]
  override def serialize(obj: UDTNotSupportedClass): Int = obj.i
  override def deserialize(datum: Any): UDTNotSupportedClass = datum match {
    case i: Int => UDTNotSupportedClass(i)
  }
}

class TestCodec extends Codec[(Int, String), Row] {
  override def encode(in: (Int, String)): Row = Row(in._1, in._2)
  override def decode(out: Row): (Int, String) = (out.getInt(0), out.getString(1))
}
