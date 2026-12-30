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

import java.io.Writer

import com.fasterxml.jackson.core._
import com.fasterxml.jackson.core.util.DefaultPrettyPrinter

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.SpecializedGetters
import org.apache.spark.sql.catalyst.util._
import org.apache.spark.sql.catalyst.util.LegacyDateFormats.FAST_DATE_FORMAT
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.VariantVal

/**
 * `JackGenerator` can only be initialized with a `StructType`, a `SqlObjectType`, a `MapType`, an
 * `ArrayType` or a `VariantType`. A `SqlObjectType` is written as a `StructType`.
 * Once it is initialized with `StructType`, it can be used to write out a struct or an array of
 * struct. Once it is initialized with `MapType`, it can be used to write out a map or an array
 * of map. An exception will be thrown if trying to write out a struct if it is initialized with
 * a `MapType`, and vice verse.
 */
class JacksonGenerator(
    dataType: DataType,
    writer: Writer,
    options: JSONOptions,
    allowUuid: Boolean) {
  // JSON expressions and file writes validate their input on the driver. Dataset.toJSON
  // passes its own decision because an RDD action need not propagate the session SQLConf.
  def this(dataType: DataType, writer: Writer, options: JSONOptions) =
    this(dataType, writer, options, allowUuid = true)

  // A `ValueWriter` is responsible for writing a field of an `InternalRow` to appropriate
  // JSON data. Here we are using `SpecializedGetters` rather than `InternalRow` so that
  // we can directly access data in `ArrayData` without the help of `SpecificMutableRow`.
  private type ValueWriter = (SpecializedGetters, Int) => Unit

  // A `MapKeyNamer` returns the JSON field name of the key at an ordinal of the key array of a map.
  // Like a `ValueWriter`, it is made once for a type, the key type of the map.
  private type MapKeyNamer = (ArrayData, Int) => String

  // `JackGenerator` can only be initialized with a `StructType`, a `SqlObjectType`, a `MapType`,
  // an `ArrayType` or a `VariantType`.
  require(StructLike.unapply(dataType).isDefined || dataType.isInstanceOf[MapType]
    || dataType.isInstanceOf[ArrayType] || dataType.isInstanceOf[VariantType],
    s"JacksonGenerator only supports to be initialized with a ${StructType.simpleString}, " +
      s"object, ${MapType.simpleString}, ${ArrayType.simpleString} or " +
      s"${VariantType.simpleString} but got ${dataType.catalogString}")

  private lazy val rootStructWriter: StructWriter = dataType match {
    case StructLike(fields) => new StructWriter(StructType(fields))
    case _ => throw QueryExecutionErrors.initialTypeNotTargetDataTypeError(
      dataType, StructType.simpleString)
  }

  // `ValueWriter` for array data storing rows of the schema.
  private lazy val arrElementWriter: ValueWriter = dataType match {
    case at: ArrayType => makeWriter(at.elementType)
    case StructLike(_) | _: MapType => makeWriter(dataType)
    case _ => throw QueryExecutionErrors.initialTypeNotTargetDataTypesError(dataType)
  }

  private lazy val mapElementWriter: ValueWriter = dataType match {
    case mt: MapType => makeWriter(mt.valueType)
    case _ => throw QueryExecutionErrors.initialTypeNotTargetDataTypeError(
      dataType, MapType.simpleString)
  }

  private lazy val mapKeyNamer: MapKeyNamer = dataType match {
    case mt: MapType => makeMapKeyNamer(mt.keyType)
    case _ => throw QueryExecutionErrors.initialTypeNotTargetDataTypeError(
      dataType, MapType.simpleString)
  }

  private val gen = {
    val generator = new JsonFactory().createGenerator(writer).setRootValueSeparator(null)
    if (options.pretty) {
      generator.setPrettyPrinter(
        new DefaultPrettyPrinter(PrettyPrinter.DEFAULT_SEPARATORS.withRootSeparator("")))
    }
    if (options.writeNonAsciiCharacterAsCodePoint) {
      generator.setHighestNonEscapedChar(0x7F)
    }
    generator
  }

  private val lineSeparator: String = options.lineSeparatorInWrite

  private val timestampFormatter = TimestampFormatter(
    options.timestampFormatInWrite,
    options.zoneId,
    options.locale,
    legacyFormat = FAST_DATE_FORMAT,
    isParsing = false)
  private val timestampNTZFormatter = TimestampFormatter(
    options.timestampNTZFormatInWrite,
    options.zoneId,
    legacyFormat = FAST_DATE_FORMAT,
    isParsing = false,
    forTimestampNTZ = true)
  private val dateFormatter = DateFormatter(
    options.dateFormatInWrite,
    options.locale,
    legacyFormat = FAST_DATE_FORMAT,
    isParsing = false)
  private val timeFormatter = options.timeFormatInWrite match {
    case TimeFormatter.defaultPattern => TimeFormatter.getFractionFormatter()
    case customPattern => TimeFormatter(customPattern, isParsing = false)
  }

  private def makeWriter(dataType: DataType): ValueWriter = dataType match {
    case NullType =>
      (row: SpecializedGetters, ordinal: Int) =>
        gen.writeNull()

    case BooleanType =>
      (row: SpecializedGetters, ordinal: Int) =>
        gen.writeBoolean(row.getBoolean(ordinal))

    case ByteType =>
      (row: SpecializedGetters, ordinal: Int) =>
        gen.writeNumber(row.getByte(ordinal))

    case ShortType =>
      (row: SpecializedGetters, ordinal: Int) =>
        gen.writeNumber(row.getShort(ordinal))

    case IntegerType =>
      (row: SpecializedGetters, ordinal: Int) =>
        gen.writeNumber(row.getInt(ordinal))

    case LongType =>
      (row: SpecializedGetters, ordinal: Int) =>
        gen.writeNumber(row.getLong(ordinal))

    case FloatType =>
      (row: SpecializedGetters, ordinal: Int) =>
        gen.writeNumber(row.getFloat(ordinal))

    case DoubleType =>
      (row: SpecializedGetters, ordinal: Int) =>
        gen.writeNumber(row.getDouble(ordinal))

    case _: StringType =>
      (row: SpecializedGetters, ordinal: Int) =>
        gen.writeString(row.getUTF8String(ordinal).toString)

    case TimestampType =>
      (row: SpecializedGetters, ordinal: Int) =>
        val timestampString = timestampFormatter.format(row.getLong(ordinal))
        gen.writeString(timestampString)

    case TimestampNTZType =>
      (row: SpecializedGetters, ordinal: Int) =>
      val timestampString =
        timestampNTZFormatter.format(DateTimeUtils.microsToLocalDateTime(row.getLong(ordinal)))
      gen.writeString(timestampString)

    case t: TimestampLTZNanosType =>
      (row: SpecializedGetters, ordinal: Int) =>
        val timestampString =
          timestampFormatter.formatNanos(row.getTimestampLTZNanos(ordinal), t.precision)
        gen.writeString(timestampString)

    case t: TimestampNTZNanosType =>
      (row: SpecializedGetters, ordinal: Int) =>
        val timestampString =
          timestampNTZFormatter.formatWithoutTimeZoneNanos(
            row.getTimestampNTZNanos(ordinal), t.precision)
        gen.writeString(timestampString)

    case DateType =>
      (row: SpecializedGetters, ordinal: Int) =>
        val dateString = dateFormatter.format(row.getInt(ordinal))
        gen.writeString(dateString)

    case CalendarIntervalType =>
      (row: SpecializedGetters, ordinal: Int) =>
        gen.writeString(row.getInterval(ordinal).toString)

    case YearMonthIntervalType(start, end) =>
      (row: SpecializedGetters, ordinal: Int) =>
        val ymString = IntervalUtils.toYearMonthIntervalString(
          row.getInt(ordinal),
          IntervalStringStyles.ANSI_STYLE,
          start,
          end)
        gen.writeString(ymString)

    case DayTimeIntervalType(start, end) =>
      (row: SpecializedGetters, ordinal: Int) =>
        val dtString = IntervalUtils.toDayTimeIntervalString(
          row.getLong(ordinal),
          IntervalStringStyles.ANSI_STYLE,
          start,
          end)
        gen.writeString(dtString)

    case _: TimeType =>
      (row: SpecializedGetters, ordinal: Int) =>
        val timeString = timeFormatter.format(row.getLong(ordinal))
        gen.writeString(timeString)

    case BinaryType =>
      (row: SpecializedGetters, ordinal: Int) =>
        gen.writeBinary(row.getBinary(ordinal))

    case UuidType if allowUuid =>
      (row: SpecializedGetters, ordinal: Int) =>
        gen.writeString(UuidUtils.fromBytes(row.getBinary(ordinal)).toString)

    case UuidType =>
      (_: SpecializedGetters, _: Int) =>
        throw QueryExecutionErrors.unsupportedJsonValueTypeError(dataType)

    case dt: DecimalType =>
      (row: SpecializedGetters, ordinal: Int) =>
        gen.writeNumber(row.getDecimal(ordinal, dt.precision, dt.scale).toJavaBigDecimal)

    case StructLike(fields) =>
      val structWriter = new StructWriter(StructType(fields))
      (row: SpecializedGetters, ordinal: Int) =>
        writeObject(structWriter.writeFields(row.getStruct(ordinal, fields.length)))

    case at: ArrayType =>
      val elementWriter = makeWriter(at.elementType)
      (row: SpecializedGetters, ordinal: Int) =>
        writeArray(writeArrayData(row.getArray(ordinal), elementWriter))

    case mt: MapType =>
      val keyNamer = makeMapKeyNamer(mt.keyType)
      val valueWriter = makeWriter(mt.valueType)
      (row: SpecializedGetters, ordinal: Int) =>
        writeObject(writeMapData(row.getMap(ordinal), keyNamer, valueWriter))

    case VariantType =>
      (row: SpecializedGetters, ordinal: Int) => write(row.getVariant(ordinal))

    // For UDT values, they should be in the SQL type's corresponding value type.
    // We should not see values in the user-defined class at here.
    // For example, VectorUDT's SQL type is an array of double. So, we should expect that v is
    // an ArrayData at here, instead of a Vector.
    case t: UserDefinedType[_] =>
      makeWriter(t.sqlType)

    case _ =>
      (row: SpecializedGetters, ordinal: Int) =>
        val v = row.get(ordinal, dataType)
        throw QueryExecutionErrors.failToConvertValueToJsonError(v, v.getClass, dataType)
  }

  private def writeObject(f: => Unit): Unit = {
    gen.writeStartObject()
    f
    gen.writeEndObject()
  }

  private final class StructWriter(schema: StructType) {
    private val fieldWriters = schema.fields.map(f => makeWriter(f.dataType))
    private val indices = if (options.sortKeys) {
      schema.fields.indices.sortBy(i => schema(i).name).toArray
    } else {
      null
    }

    def writeFields(row: InternalRow): Unit = {
      var j = 0
      while (j < row.numFields) {
        val i = if (indices != null) indices(j) else j
        val field = schema(i)
        if (!row.isNullAt(i)) {
          gen.writeFieldName(field.name)
          fieldWriters(i).apply(row, i)
        } else if (!options.ignoreNullFields ||
          (options.writeNullIfWithDefaultValue && field.getExistenceDefaultValue().isDefined)) {
          gen.writeFieldName(field.name)
          gen.writeNull()
        }
        j += 1
      }
    }
  }

  private def writeArray(f: => Unit): Unit = {
    gen.writeStartArray()
    f
    gen.writeEndArray()
  }

  private def writeArrayData(
      array: ArrayData, fieldWriter: ValueWriter): Unit = {
    var i = 0
    while (i < array.numElements()) {
      if (!array.isNullAt(i)) {
        fieldWriter.apply(array, i)
      } else {
        gen.writeNull()
      }
      i += 1
    }
  }

  private def writeMapData(
      map: MapData, keyNamer: MapKeyNamer, fieldWriter: ValueWriter): Unit = {
    val keyArray = map.keyArray()
    val valueArray = map.valueArray()
    def keyName(i: Int): String = {
      // A map read from a file can hold a null key, which has no field name.
      if (keyArray.isNullAt(i)) {
        throw QueryExecutionErrors.nullAsMapKeyNotAllowedError()
      }
      keyNamer(keyArray, i)
    }
    // With sortKeys, compute the name of each key once, before writing the map, and sort by the
    // names: sorting by `keyNamer` would compute it for both keys of every comparison.
    val names = if (options.sortKeys) {
      Array.tabulate(map.numElements())(keyName)
    } else {
      null
    }
    val indices = if (names != null) names.indices.sortBy(i => names(i)).toArray else null
    var j = 0
    while (j < map.numElements()) {
      val i = if (indices != null) indices(j) else j
      val name = if (names != null) names(i) else keyName(i)
      gen.writeFieldName(name)
      if (!valueArray.isNullAt(i)) {
        fieldWriter.apply(valueArray, i)
      } else {
        gen.writeNull()
      }
      j += 1
    }
  }

  // Makes the `MapKeyNamer` for a map with keys of `keyType`. A key is named by its `toString`,
  // except for a BINARY key: the `toString` of a byte array is its JVM identity, so a BINARY key
  // is written in base64, with the variant `writeBinary` uses, unless legacy naming is enabled.
  // A key whose type contains UUID cannot be named yet: its `toString` would be a byte array's
  // JVM identity too, so naming one fails with UNSUPPORTED_JSON_MAP_KEY_TYPE, which names the key
  // type but not the key. The expressions reject such keys at analysis; this covers
  // `Dataset.toJSON`, which has no check.
  private def makeMapKeyNamer(keyType: DataType): MapKeyNamer = keyType match {
    case _ if TypeUtils.containsUuid(keyType) =>
      (_: ArrayData, _: Int) => throw QueryExecutionErrors.unsupportedJsonMapKeyTypeError(keyType)
    case _: StringType =>
      (keyArray: ArrayData, ordinal: Int) => keyArray.getUTF8String(ordinal).toString
    case BinaryType if !options.legacyBinaryMapKeyToString =>
      val base64 = Base64Variants.getDefaultVariant
      (keyArray: ArrayData, ordinal: Int) => base64.encode(keyArray.getBinary(ordinal))
    // The names of other key types are deliberately left unchanged for now, although some do not
    // identify the key. A user-defined type over BINARY does not match the case above, so its key
    // is still named by the JVM identity of a byte array, while its value is written in base64.
    // An ARRAY or STRUCT key is named by the `toString` of its internal form, which differs
    // between the generic and unsafe forms of the same key. A GEOMETRY or GEOGRAPHY key is named
    // by a hash of its bytes, and a DATE or TIMESTAMP key by its internal day or microsecond
    // count.
    case _ =>
      (keyArray: ArrayData, ordinal: Int) => keyArray.get(ordinal, keyType).toString
  }

  def close(): Unit = gen.close()

  def flush(): Unit = gen.flush()

  /**
   * Transforms a single `InternalRow` to JSON object using Jackson.
   * Accessing `rootStructWriter` validates that the root type is a struct.
   *
   * @param row The row to convert
   */
  def write(row: InternalRow): Unit = {
    writeObject(rootStructWriter.writeFields(row))
  }

  /**
   * Transforms multiple `InternalRow`s or `MapData`s to JSON array using Jackson
   *
   * @param array The array of rows or maps to convert
   */
  def write(array: ArrayData): Unit = writeArray(writeArrayData(array, arrElementWriter))

  /**
   * Transforms a single `MapData` to JSON object using Jackson
   * This api calling will will be validated through accessing `mapElementWriter`.
   *
   * @param map a map to convert
   */
  def write(map: MapData): Unit = {
    writeObject(writeMapData(
      fieldWriter = mapElementWriter,
      keyNamer = mapKeyNamer,
      map = map))
  }

  def write(v: VariantVal): Unit = {
    gen.writeRawValue(v.toJson(options.zoneId))
  }

  def writeLineEnding(): Unit = {
    // Note that JSON uses writer with UTF-8 charset. This string will be written out as UTF-8.
    gen.writeRaw(lineSeparator)
  }

  // --- Incremental object construction --------------------------------------------------------
  // The whole-container `write(...)` methods above each serialize one row/array/map in a single
  // call. The SQL/JSON constructors (JSON_OBJECT) instead assemble an object member by member --
  // dynamic field names, per-member raw splicing, mixed value types -- so they drive the generator
  // directly through the primitives below, writing every member into one generator lifecycle
  // rather than serializing each member separately and splicing the text.

  def writeStartObject(): Unit = gen.writeStartObject()

  def writeEndObject(): Unit = gen.writeEndObject()

  def writeFieldName(name: String): Unit = gen.writeFieldName(name)

  def writeNull(): Unit = gen.writeNull()

  // Splice already-JSON text as one value. Uses `writeRawValue` (not `writeRaw`) so the generator
  // still registers that a value was written and commas the following member correctly.
  def writeRawValue(json: String): Unit = gen.writeRawValue(json)

  // A writer that renders one value of `dataType` into this generator, reading it from a
  // `SpecializedGetters` at the given ordinal (e.g. a one-field carrier row). Build it once per
  // value type and reuse it across rows.
  def makeValueWriter(dataType: DataType): (SpecializedGetters, Int) => Unit = makeWriter(dataType)
}
