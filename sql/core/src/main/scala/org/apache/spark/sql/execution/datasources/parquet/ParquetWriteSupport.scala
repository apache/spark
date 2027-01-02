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

package org.apache.spark.sql.execution.datasources.parquet

import java.nio.{ByteBuffer, ByteOrder}
import java.util

import scala.jdk.CollectionConverters.MapHasAsJava

import org.apache.hadoop.conf.Configuration
import org.apache.parquet.column.ParquetProperties
import org.apache.parquet.hadoop.ParquetOutputFormat
import org.apache.parquet.hadoop.api.WriteSupport
import org.apache.parquet.hadoop.api.WriteSupport.WriteContext
import org.apache.parquet.io.api.{Binary, RecordConsumer}

import org.apache.spark.{SPARK_VERSION_SHORT, SparkException, SparkUnsupportedOperationException}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.{SPARK_LEGACY_DATETIME_METADATA_KEY, SPARK_LEGACY_INT96_METADATA_KEY, SPARK_TIMEZONE_METADATA_KEY, SPARK_VERSION_METADATA_KEY}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{SpecializedGetters, UnsafeArrayData, UnsafeRow}
import org.apache.spark.sql.catalyst.util.{DateTimeUtils, ObjectTypeEncoding, STUtils}
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.execution.datasources.DataSourceUtils
import org.apache.spark.sql.execution.datasources.parquet.types.ops.ParquetTypeOps
import org.apache.spark.sql.internal.{LegacyBehaviorPolicy, SQLConf}
import org.apache.spark.sql.types._
import org.apache.spark.types.variant.Variant
import org.apache.spark.unsafe.Platform

/**
 * A Parquet [[WriteSupport]] implementation that writes Catalyst [[InternalRow]]s as Parquet
 * messages.  This class can write Parquet data in two modes:
 *
 *  - Standard mode: Parquet data are written in standard format defined in parquet-format spec.
 *  - Legacy mode: Parquet data are written in legacy format compatible with Spark 1.4 and prior.
 *
 * This behavior can be controlled by SQL option `spark.sql.parquet.writeLegacyFormat`.  The value
 * of this option is propagated to this class by the `init()` method and its Hadoop configuration
 * argument.
 */
class ParquetWriteSupport extends WriteSupport[InternalRow] with Logging {
  // A `ValueWriter` is responsible for writing a field of an `InternalRow` to the record consumer.
  // Here we are using `SpecializedGetters` rather than `InternalRow` so that we can directly access
  // data in `ArrayData` without the help of `SpecificMutableRow`.
  private type ValueWriter = (SpecializedGetters, Int) => Unit

  // Schema of the `InternalRow`s to be written
  private var schema: StructType = _

  // Schema of the `InternalRow`s to be written, with VariantType replaced with its shredding
  // schema, if appropriate.
  private var shreddedSchema: StructType = _

  // `ValueWriter`s for all fields of the schema
  private var rootFieldWriters: Array[ValueWriter] = _

  // The path of the top level for the NULL check, or null if all fields of the schema are nullable
  private var rootPath: Seq[String] = _

  // The Parquet `RecordConsumer` to which all `InternalRow`s are written
  private var recordConsumer: RecordConsumer = _

  // Whether to write data in legacy Parquet format compatible with Spark 1.4 and prior versions
  private var writeLegacyParquetFormat: Boolean = _

  // Which parquet timestamp type to use when writing.
  private var outputTimestampType: SQLConf.ParquetOutputTimestampType.Value = _

  // Reusable byte array used to write timestamps as Parquet INT96 values
  private val timestampBuffer = new Array[Byte](12)

  // Reusable byte array used to write decimal values
  private val decimalBuffer =
    new Array[Byte](Decimal.minBytesForPrecision(DecimalType.MAX_PRECISION))

  private val datetimeRebaseMode = SQLConf.get.getConf(SQLConf.PARQUET_REBASE_MODE_IN_WRITE)

  private val dateRebaseFunc = DataSourceUtils.createDateRebaseFuncInWrite(
    datetimeRebaseMode, "Parquet")

  private val timestampRebaseFunc = DataSourceUtils.createTimestampRebaseFuncInWrite(
    datetimeRebaseMode, "Parquet")

  private val int96RebaseMode = SQLConf.get.getConf(SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE)

  private val int96RebaseFunc = DataSourceUtils.createTimestampRebaseFuncInWrite(
    int96RebaseMode, "Parquet INT96")

  override def init(configuration: Configuration): WriteContext = {
    val schemaString = configuration.get(ParquetWriteSupport.SPARK_ROW_SCHEMA)
    val shreddedSchemaString = configuration.get(ParquetWriteSupport.SPARK_VARIANT_SHREDDING_SCHEMA)
    this.schema = StructType.fromString(schemaString)
    // If shreddingSchemaString is provided, we use that everywhere in the writer, except for
    // setting the spark schema in the Parquet metadata. If it isn't provided, it means that there
    // are no shredded Variant columns, so it is identical to this.schema.
    this.shreddedSchema = if (shreddedSchemaString == null) {
      this.schema
    } else {
      StructType.fromString(shreddedSchemaString)
    }
    this.writeLegacyParquetFormat = {
      // `SQLConf.PARQUET_WRITE_LEGACY_FORMAT` should always be explicitly set in ParquetRelation
      assert(configuration.get(SQLConf.PARQUET_WRITE_LEGACY_FORMAT.key) != null)
      configuration.get(SQLConf.PARQUET_WRITE_LEGACY_FORMAT.key).toBoolean
    }

    this.outputTimestampType = {
      val key = SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key
      assert(configuration.get(key) != null)
      SQLConf.ParquetOutputTimestampType.withName(configuration.get(key))
    }

    this.rootFieldWriters = shreddedSchema
      .map(f => makeWriter(f.dataType, inShredded = false, Seq(f.name))).toArray[ValueWriter]
    this.rootPath = if (shreddedSchema.forall(_.nullable)) null else Nil

    val messageType = new SparkToParquetSchemaConverter(configuration).convert(shreddedSchema)
    // Spark versions without the OBJECT type can read the stored form of the schema.
    val storedSchema = ObjectTypeEncoding.encode(this.schema)
    val metadata = Map(
      SPARK_VERSION_METADATA_KEY -> SPARK_VERSION_SHORT,
      ParquetReadSupport.SPARK_METADATA_KEY -> storedSchema.json
    ) ++ {
      if (datetimeRebaseMode == LegacyBehaviorPolicy.LEGACY) {
        Map(
          SPARK_LEGACY_DATETIME_METADATA_KEY -> "",
          SPARK_TIMEZONE_METADATA_KEY -> SQLConf.get.sessionLocalTimeZone)
      } else {
        Map.empty
      }
    } ++ {
      if (int96RebaseMode == LegacyBehaviorPolicy.LEGACY) {
        Map(
          SPARK_LEGACY_INT96_METADATA_KEY -> "",
          SPARK_TIMEZONE_METADATA_KEY -> SQLConf.get.sessionLocalTimeZone)
      } else {
        Map.empty
      }
    }

    if (shreddedSchemaString == null) {
      logDebug(
        s"""Initialized Parquet WriteSupport with Catalyst schema:
           |${schema.prettyJson}
           |and corresponding Parquet message type:
           |$messageType
         """.stripMargin)
    } else {
      logDebug(
        s"""Initialized Parquet WriteSupport with Catalyst schema:
           |${schema.prettyJson}
           |and shredding schema:
           |${shreddedSchema.prettyJson}
           |and corresponding Parquet message type:
           |$messageType
         """.stripMargin)
    }
    new WriteContext(messageType, metadata.asJava)
  }

  override def prepareForWrite(recordConsumer: RecordConsumer): Unit = {
    this.recordConsumer = recordConsumer
  }

  override def write(row: InternalRow): Unit = {
    consumeMessage {
      writeFields(row, shreddedSchema.fields, rootFieldWriters, rootPath)
    }
  }

  private def writeFields(
      row: InternalRow,
      fields: Array[StructField],
      fieldWriters: Array[ValueWriter],
      path: Seq[String]): Unit = {
    var i = 0
    while (i < row.numFields) {
      if (!row.isNullAt(i)) {
        consumeField(fields(i).name, i) {
          fieldWriters(i).apply(row, i)
        }
      } else if ((path ne null) && !fields(i).nullable) {
        throw notNullAssertViolation(path :+ fields(i).name)
      }
      i += 1
    }
  }

  // `inShredded` indicates whether the current traversal is nested within a shredded Variant
  // schema. This affects how timestamp values are written.
  private def makeWriter(
      dataType: DataType, inShredded: Boolean, path: Seq[String]): ValueWriter = {
    // Types Framework: framework FIRST, original match as fallback.
    // The recursive callback passes makeWriter (framework-first) so that sub-fields of
    // struct-backed types also go through the framework, consistent with schema conversion.
    // NOTE: recordConsumer is null during init() when makeWriter is first called -
    // it's set later in prepareForWrite(). The existing code works because closures
    // over `this.recordConsumer` (a var field) capture the var reference, not its value.
    // We wrap in a lambda to achieve the same lazy evaluation for the ops method.
    ParquetTypeOps(dataType)
      .map(_.makeWriter(() => recordConsumer, makeWriter(_, inShredded, path)))
      .getOrElse(makeWriterDefault(dataType, inShredded, path))
  }

  private def makeWriterDefault(
      dataType: DataType, inShredded: Boolean, path: Seq[String]): ValueWriter =
    dataType match {
      case NullType => // No values of NullType should ever be written, as all values are null.
        (_: SpecializedGetters, _: Int) => throw SparkUnsupportedOperationException()

      case BooleanType =>
        (row: SpecializedGetters, ordinal: Int) =>
          recordConsumer.addBoolean(row.getBoolean(ordinal))

      case ByteType =>
        (row: SpecializedGetters, ordinal: Int) =>
          recordConsumer.addInteger(row.getByte(ordinal))

      case ShortType =>
        (row: SpecializedGetters, ordinal: Int) =>
          recordConsumer.addInteger(row.getShort(ordinal))

      case DateType =>
        (row: SpecializedGetters, ordinal: Int) =>
          recordConsumer.addInteger(dateRebaseFunc(row.getInt(ordinal)))

      case IntegerType | _: YearMonthIntervalType =>
        (row: SpecializedGetters, ordinal: Int) =>
          recordConsumer.addInteger(row.getInt(ordinal))

      case LongType | _: DayTimeIntervalType =>
        (row: SpecializedGetters, ordinal: Int) =>
          recordConsumer.addLong(row.getLong(ordinal))

      case FloatType =>
        (row: SpecializedGetters, ordinal: Int) =>
          recordConsumer.addFloat(row.getFloat(ordinal))

      case DoubleType =>
        (row: SpecializedGetters, ordinal: Int) =>
          recordConsumer.addDouble(row.getDouble(ordinal))

      case _: StringType =>
        (row: SpecializedGetters, ordinal: Int) =>
          val value = row.getUTF8String(ordinal)
          recordConsumer.addBinary(value.getBaseObject match {
            case bytes: Array[Byte] =>
              // Mark the bytes as reused so Parquet copies values that it retains.
              if (value.getBaseOffset == Platform.BYTE_ARRAY_OFFSET &&
                  value.numBytes() == bytes.length) {
                Binary.fromReusedByteArray(bytes)
              } else {
                Binary.fromReusedByteArray(bytes,
                  (value.getBaseOffset - Platform.BYTE_ARRAY_OFFSET).toInt, value.numBytes())
              }
            case _ => Binary.fromConstantByteArray(value.getBytes)
          })

      case TimestampType =>
        if (inShredded) {
          // The Parquet Variant Shredding schema states that timestamp types must be stored as
          // INT64. The Spark Timestamp type always has microsecond granularity and therefore, we
          // always write shredded timestamps in the TIMESTAMP_MICROS configuration.
          (row: SpecializedGetters, ordinal: Int) =>
            val micros = row.getLong(ordinal)
            recordConsumer.addLong(timestampRebaseFunc(micros))
        } else {
          outputTimestampType match {
            case SQLConf.ParquetOutputTimestampType.INT96 =>
              (row: SpecializedGetters, ordinal: Int) =>
                val micros = int96RebaseFunc(row.getLong(ordinal))
                val (julianDay, timeOfDayNanos) = DateTimeUtils.toJulianDay(micros)
                val buf = ByteBuffer.wrap(timestampBuffer)
                buf.order(ByteOrder.LITTLE_ENDIAN).putLong(timeOfDayNanos).putInt(julianDay)
                recordConsumer.addBinary(Binary.fromReusedByteArray(timestampBuffer))

            case SQLConf.ParquetOutputTimestampType.TIMESTAMP_MICROS =>
              (row: SpecializedGetters, ordinal: Int) =>
                val micros = row.getLong(ordinal)
                recordConsumer.addLong(timestampRebaseFunc(micros))

            case SQLConf.ParquetOutputTimestampType.TIMESTAMP_MILLIS =>
              (row: SpecializedGetters, ordinal: Int) =>
                val micros = row.getLong(ordinal)
                val millis = DateTimeUtils.microsToMillis(timestampRebaseFunc(micros))
                recordConsumer.addLong(millis)
          }
        }

      case TimestampNTZType =>
        // For TimestampNTZType column, Spark always output as INT64 with Timestamp annotation in
        // MICROS time unit.
        (row: SpecializedGetters, ordinal: Int) => recordConsumer.addLong(row.getLong(ordinal))

      case BinaryType =>
        (row: SpecializedGetters, ordinal: Int) =>
          recordConsumer.addBinary(row match {
            case _: UnsafeRow | _: UnsafeArrayData =>
              val value = row.getBinaryView(ordinal)
              value.getBaseObject match {
                case bytes: Array[Byte] =>
                  // Mark the bytes as reused so Parquet copies values that it retains.
                  Binary.fromReusedByteArray(bytes,
                    (value.getBaseOffset - Platform.BYTE_ARRAY_OFFSET).toInt, value.numBytes())
                case _ => Binary.fromConstantByteArray(value.getBytes)
              }
            // Generic rows and arrays hold Array[Byte], so getBinaryView would fail on them.
            case _ => Binary.fromReusedByteArray(row.getBinary(ordinal))
          })

      case _: GeometryType =>
        (row: SpecializedGetters, ordinal: Int) =>
          // Data is written to Parquet using the WKB format, as per spec:
          // https://parquet.apache.org/docs/file-format/types/geospatial/.
          val wkb = STUtils.stGeomAsBinary(row.getBinaryView(ordinal))
          recordConsumer.addBinary(Binary.fromReusedByteArray(wkb))

      case _: GeographyType =>
        (row: SpecializedGetters, ordinal: Int) =>
          // Data is written to Parquet using the WKB format, as per spec:
          // https://parquet.apache.org/docs/file-format/types/geospatial/.
          val wkb = STUtils.stGeogAsBinary(row.getBinaryView(ordinal))
          recordConsumer.addBinary(Binary.fromReusedByteArray(wkb))

      case DecimalType.Fixed(precision, scale) =>
        makeDecimalWriter(precision, scale)

      case VariantType =>
        (row: SpecializedGetters, ordinal: Int) =>
          val v = row.getVariant(ordinal)
          consumeGroup {
            consumeField("value", 0) {
              recordConsumer.addBinary(Binary.fromReusedByteArray(v.getValue))
            }
            consumeField("metadata", 1) {
              recordConsumer.addBinary(Binary.fromReusedByteArray(v.getMetadata))
            }
          }

      case s: StructType if SparkShreddingUtils.isVariantShreddingStruct(s) =>
        val fieldWriters = s
          .map(f => makeWriter(f.dataType, inShredded = true, path :+ f.name)).toArray[ValueWriter]
        val variantShreddingSchema = SparkShreddingUtils.buildVariantSchema(s)
        (row: SpecializedGetters, ordinal: Int) =>
          val v = row.getVariant(ordinal)
          val variant = new Variant(v.getValue, v.getMetadata)
          val shreddedValues = SparkShreddingUtils.castShredded(variant, variantShreddingSchema)
          consumeGroup {
            writeFields(shreddedValues, s.fields, fieldWriters, null)
          }

      case StructLike(fields) =>
        val fieldWriters =
          fields.map(f => makeWriter(f.dataType, inShredded, path :+ f.name)).toArray[ValueWriter]
        val structPath = if (inShredded || fields.forall(_.nullable)) null else path
        (row: SpecializedGetters, ordinal: Int) =>
          consumeGroup {
            writeFields(row.getStruct(ordinal, fields.length), fields, fieldWriters, structPath)
          }

      case t: ArrayType => makeArrayWriter(t, inShredded, path)

      case t: MapType => makeMapWriter(t, inShredded, path)

      case t: UserDefinedType[_] => makeWriter(t.sqlType, inShredded, path)

      case _ => throw SparkException.internalError(s"Unsupported data type $dataType.")
    }

  private def makeDecimalWriter(precision: Int, scale: Int): ValueWriter = {
    assert(
      precision <= DecimalType.MAX_PRECISION,
      s"Decimal precision $precision exceeds max precision ${DecimalType.MAX_PRECISION}")

    val numBytes = Decimal.minBytesForPrecision(precision)

    val int32Writer =
      (row: SpecializedGetters, ordinal: Int) => {
        val unscaledLong = row.getDecimal(ordinal, precision, scale).toUnscaledLong
        recordConsumer.addInteger(unscaledLong.toInt)
      }

    val int64Writer =
      (row: SpecializedGetters, ordinal: Int) => {
        val unscaledLong = row.getDecimal(ordinal, precision, scale).toUnscaledLong
        recordConsumer.addLong(unscaledLong)
      }

    val binaryWriterUsingUnscaledLong =
      (row: SpecializedGetters, ordinal: Int) => {
        // When the precision is low enough (<= 18) to squeeze the decimal value into a `Long`, we
        // can build a fixed-length byte array with length `numBytes` using the unscaled `Long`
        // value and the `decimalBuffer` for better performance.
        val unscaled = row.getDecimal(ordinal, precision, scale).toUnscaledLong
        var i = 0
        var shift = 8 * (numBytes - 1)

        while (i < numBytes) {
          decimalBuffer(i) = (unscaled >> shift).toByte
          i += 1
          shift -= 8
        }

        recordConsumer.addBinary(Binary.fromReusedByteArray(decimalBuffer, 0, numBytes))
      }

    val binaryWriterUsingUnscaledBytes =
      (row: SpecializedGetters, ordinal: Int) => {
        val decimal = row.getDecimal(ordinal, precision, scale)
        val bytes = decimal.toJavaBigDecimal.unscaledValue().toByteArray
        val fixedLengthBytes = if (bytes.length == numBytes) {
          // If the length of the underlying byte array of the unscaled `BigInteger` happens to be
          // `numBytes`, just reuse it, so that we don't bother copying it to `decimalBuffer`.
          bytes
        } else {
          // Otherwise, the length must be less than `numBytes`.  In this case we copy contents of
          // the underlying bytes with padding sign bytes to `decimalBuffer` to form the result
          // fixed-length byte array.
          val signByte = if (bytes.head < 0) -1: Byte else 0: Byte
          util.Arrays.fill(decimalBuffer, 0, numBytes - bytes.length, signByte)
          System.arraycopy(bytes, 0, decimalBuffer, numBytes - bytes.length, bytes.length)
          decimalBuffer
        }

        recordConsumer.addBinary(Binary.fromReusedByteArray(fixedLengthBytes, 0, numBytes))
      }

    writeLegacyParquetFormat match {
      // Standard mode, 1 <= precision <= 9, writes as INT32
      case false if precision <= Decimal.MAX_INT_DIGITS => int32Writer

      // Standard mode, 10 <= precision <= 18, writes as INT64
      case false if precision <= Decimal.MAX_LONG_DIGITS => int64Writer

      // Legacy mode, 1 <= precision <= 18, writes as FIXED_LEN_BYTE_ARRAY
      case true if precision <= Decimal.MAX_LONG_DIGITS => binaryWriterUsingUnscaledLong

      // Either standard or legacy mode, 19 <= precision <= 38, writes as FIXED_LEN_BYTE_ARRAY
      case _ => binaryWriterUsingUnscaledBytes
    }
  }

  def makeArrayWriter(
      arrayType: ArrayType, inShredded: Boolean, path: Seq[String]): ValueWriter = {
    // The shredded schema should not have an array inside
    val elementPath = path :+ "element"
    val elementWriter = makeWriter(arrayType.elementType, inShredded, elementPath)

    def threeLevelArrayWriter(repeatedGroupName: String, elementFieldName: String): ValueWriter =
      (row: SpecializedGetters, ordinal: Int) => {
        val array = row.getArray(ordinal)
        consumeGroup {
          // Only creates the repeated field if the array is non-empty.
          if (array.numElements() > 0) {
            consumeField(repeatedGroupName, 0) {
              var i = 0
              while (i < array.numElements()) {
                consumeGroup {
                  // Only creates the element field if the current array element is not null.
                  if (!array.isNullAt(i)) {
                    consumeField(elementFieldName, 0) {
                      elementWriter.apply(array, i)
                    }
                  }
                }
                i += 1
              }
            }
          }
        }
      }

    // Same as `threeLevelArrayWriter`, but fails on a NULL element.
    def threeLevelArrayWriterWithNullCheck(
        repeatedGroupName: String, elementFieldName: String): ValueWriter =
      (row: SpecializedGetters, ordinal: Int) => {
        val array = row.getArray(ordinal)
        consumeGroup {
          // Only creates the repeated field if the array is non-empty.
          if (array.numElements() > 0) {
            consumeField(repeatedGroupName, 0) {
              var i = 0
              while (i < array.numElements()) {
                if (array.isNullAt(i)) {
                  throw notNullAssertViolation(elementPath)
                }
                consumeGroup {
                  consumeField(elementFieldName, 0) {
                    elementWriter.apply(array, i)
                  }
                }
                i += 1
              }
            }
          }
        }
      }

    def twoLevelArrayWriter(repeatedFieldName: String): ValueWriter =
      (row: SpecializedGetters, ordinal: Int) => {
        val array = row.getArray(ordinal)
        consumeGroup {
          // Only creates the repeated field if the array is non-empty.
          if (array.numElements() > 0) {
            consumeField(repeatedFieldName, 0) {
              var i = 0
              while (i < array.numElements()) {
                elementWriter.apply(array, i)
                i += 1
              }
            }
          }
        }
      }

    // Same as `twoLevelArrayWriter`, but fails on a NULL element.
    def twoLevelArrayWriterWithNullCheck(repeatedFieldName: String): ValueWriter =
      (row: SpecializedGetters, ordinal: Int) => {
        val array = row.getArray(ordinal)
        consumeGroup {
          // Only creates the repeated field if the array is non-empty.
          if (array.numElements() > 0) {
            consumeField(repeatedFieldName, 0) {
              var i = 0
              while (i < array.numElements()) {
                if (array.isNullAt(i)) {
                  throw notNullAssertViolation(elementPath)
                }
                elementWriter.apply(array, i)
                i += 1
              }
            }
          }
        }
      }

    (writeLegacyParquetFormat, arrayType.containsNull) match {
      case (legacyMode @ false, nullableElements @ false) if !inShredded =>
        // Standard mode, with non-nullable elements, in the same layout as below
        threeLevelArrayWriterWithNullCheck(repeatedGroupName = "list", elementFieldName = "element")

      case (legacyMode @ false, _) =>
        // Standard mode:
        //
        //   <list-repetition> group <name> (LIST) {
        //     repeated group list {
        //                    ^~~~  repeatedGroupName
        //       <element-repetition> <element-type> element;
        //                                           ^~~~~~~  elementFieldName
        //     }
        //   }
        threeLevelArrayWriter(repeatedGroupName = "list", elementFieldName = "element")

      case (legacyMode @ true, nullableElements @ true) =>
        // Legacy mode, with nullable elements:
        //
        //   <list-repetition> group <name> (LIST) {
        //     optional group bag {
        //                    ^~~  repeatedGroupName
        //       repeated <element-type> array;
        //                               ^~~~~ elementFieldName
        //     }
        //   }
        threeLevelArrayWriter(repeatedGroupName = "bag", elementFieldName = "array")

      case (legacyMode @ true, nullableElements @ false) if !inShredded =>
        // Legacy mode, with non-nullable elements, in the same layout as below
        twoLevelArrayWriterWithNullCheck(repeatedFieldName = "array")

      case (legacyMode @ true, nullableElements @ false) =>
        // Legacy mode, with non-nullable elements:
        //
        //   <list-repetition> group <name> (LIST) {
        //     repeated <element-type> array;
        //                             ^~~~~  repeatedFieldName
        //   }
        twoLevelArrayWriter(repeatedFieldName = "array")
    }
  }

  private def makeMapWriter(
      mapType: MapType, inShredded: Boolean, path: Seq[String]): ValueWriter = {
    // TODO: If maps are ever supported in the shredded schema, we should add a test in
    //  `ParquetVariantShreddingSuite` to make sure that timestamps within maps are shredded
    //  correctly as INT64.
    val keyWriter = makeWriter(mapType.keyType, inShredded, path :+ "key")
    val valuePath = path :+ "value"
    val valueWriter = makeWriter(mapType.valueType, inShredded, valuePath)
    val repeatedGroupName = if (writeLegacyParquetFormat) {
      // Legacy mode:
      //
      //   <map-repetition> group <name> (MAP) {
      //     repeated group map (MAP_KEY_VALUE) {
      //                    ^~~  repeatedGroupName
      //       required <key-type> key;
      //       <value-repetition> <value-type> value;
      //     }
      //   }
      "map"
    } else {
      // Standard mode:
      //
      //   <map-repetition> group <name> (MAP) {
      //     repeated group key_value {
      //                    ^~~~~~~~~  repeatedGroupName
      //       required <key-type> key;
      //       <value-repetition> <value-type> value;
      //     }
      //   }
      "key_value"
    }

    if (mapType.valueContainsNull) {
      (row: SpecializedGetters, ordinal: Int) => {
        val map = row.getMap(ordinal)
        val keyArray = map.keyArray()
        val valueArray = map.valueArray()

        consumeGroup {
          // Only creates the repeated field if the map is non-empty.
          if (map.numElements() > 0) {
            consumeField(repeatedGroupName, 0) {
              var i = 0
              while (i < map.numElements()) {
                consumeGroup {
                  consumeField("key", 0) {
                    keyWriter.apply(keyArray, i)
                  }

                  // Only creates the "value" field if the value if non-empty
                  if (!map.valueArray().isNullAt(i)) {
                    consumeField("value", 1) {
                      valueWriter.apply(valueArray, i)
                    }
                  }
                }
                i += 1
              }
            }
          }
        }
      }
    } else {
      (row: SpecializedGetters, ordinal: Int) => {
        val map = row.getMap(ordinal)
        val keyArray = map.keyArray()
        val valueArray = map.valueArray()

        consumeGroup {
          // Only creates the repeated field if the map is non-empty.
          if (map.numElements() > 0) {
            consumeField(repeatedGroupName, 0) {
              var i = 0
              while (i < map.numElements()) {
                if (valueArray.isNullAt(i)) {
                  throw notNullAssertViolation(valuePath)
                }
                consumeGroup {
                  consumeField("key", 0) {
                    keyWriter.apply(keyArray, i)
                  }
                  consumeField("value", 1) {
                    valueWriter.apply(valueArray, i)
                  }
                }
                i += 1
              }
            }
          }
        }
      }
    }
  }

  private def consumeMessage(f: => Unit): Unit = {
    recordConsumer.startMessage()
    f
    recordConsumer.endMessage()
  }

  private def consumeGroup(f: => Unit): Unit = {
    recordConsumer.startGroup()
    f
    recordConsumer.endGroup()
  }

  private def consumeField(field: String, index: Int)(f: => Unit): Unit = {
    recordConsumer.startField(field, index)
    f
    recordConsumer.endField(field, index)
  }

  private def notNullAssertViolation(path: Seq[String]): Throwable =
    QueryExecutionErrors.notNullAssertViolation(path.mkString("\n", "\n", "\n"))
}

object ParquetWriteSupport {
  val SPARK_ROW_SCHEMA: String = "org.apache.spark.sql.parquet.row.attributes"
  // A version of `SPARK_ROW_SCHEMA`, where one or more Variant attributes have been replace with a
  // shredded struct schema.
  val SPARK_VARIANT_SHREDDING_SCHEMA: String =
    "org.apache.spark.sql.parquet.variant.shredding.attributes"

  def setSchema(schema: StructType, configuration: Configuration): Unit = {
    configuration.set(SPARK_ROW_SCHEMA, schema.json)
    configuration.setIfUnset(
      ParquetOutputFormat.WRITER_VERSION,
      ParquetProperties.WriterVersion.PARQUET_1_0.toString)
  }

  def setShreddingSchema(shreddingSchema: StructType, configuration: Configuration): Unit = {
    configuration.set(SPARK_VARIANT_SHREDDING_SCHEMA, shreddingSchema.json)
  }
}
