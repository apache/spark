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

package org.apache.spark.sql.avro

import java.util.Locale

import scala.collection.mutable
import scala.jdk.CollectionConverters._

import org.apache.avro.{LogicalTypes, Schema, SchemaBuilder, SchemaFormatter}
import org.apache.avro.LogicalTypes.{Decimal, _}
import org.apache.avro.Schema.Type._
import org.apache.avro.SchemaBuilder.FieldAssembler

import org.apache.spark.annotation.DeveloperApi
import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys.{FIELD_NAME, FIELD_TYPE, RECURSIVE_DEPTH}
import org.apache.spark.sql.avro.AvroOptions.RECURSIVE_FIELD_MAX_DEPTH_LIMIT
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.types._
import org.apache.spark.sql.types.Decimal.minBytesForPrecision

/**
 * This object contains method that are used to convert sparkSQL schemas to avro schemas and vice
 * versa.
 */
@DeveloperApi
object SchemaConverters extends Logging {
  private lazy val nullSchema = Schema.create(Schema.Type.NULL)

  /**
   * Internal wrapper for SQL data type and nullability.
   *
   * @since 2.4.0
   */
  case class SchemaType(dataType: DataType, nullable: Boolean)

  /**
   * Converts an Avro schema to a corresponding Spark SQL schema.
 *
   * @param avroSchema The Avro schema to convert.
   * @param useStableIdForUnionType If true, Avro schema is deserialized into Spark SQL schema,
   *                                and the Avro Union type is transformed into a structure where
   *                                the field names remain consistent with their respective types.
   * @param stableIdPrefixForUnionType The prefix to use to configure the prefix for fields of
   *                                   Avro Union type
   * @param recursiveFieldMaxDepth The maximum depth to recursively process fields in Avro schema.
   *                               -1 means not supported.
   * @since 4.0.0
   */
  def toSqlType(
      avroSchema: Schema,
      useStableIdForUnionType: Boolean,
      stableIdPrefixForUnionType: String,
      recursiveFieldMaxDepth: Int = -1): SchemaType = {
    toSqlType(
      avroSchema,
      inferTimeType = true,
      useStableIdForUnionType = useStableIdForUnionType,
      stableIdPrefixForUnionType = stableIdPrefixForUnionType,
      recursiveFieldMaxDepth = recursiveFieldMaxDepth)
  }

  private[avro] def toSqlType(
      avroSchema: Schema,
      inferTimeType: Boolean,
      useStableIdForUnionType: Boolean,
      stableIdPrefixForUnionType: String,
      recursiveFieldMaxDepth: Int): SchemaType = {
    val schema = toSqlTypeHelper(avroSchema, Map.empty, useStableIdForUnionType,
      stableIdPrefixForUnionType, recursiveFieldMaxDepth, inferTimeType)
    // the top level record should never return null
    assert(schema != null)
    schema
  }
  /**
   * Converts an Avro schema to a corresponding Spark SQL schema.
   *
   * @since 2.4.0
   */
  def toSqlType(avroSchema: Schema): SchemaType = {
    toSqlType(avroSchema, false, "", -1)
  }

  @deprecated("using toSqlType(..., useStableIdForUnionType: Boolean) instead", "4.0.0")
  def toSqlType(avroSchema: Schema, options: Map[String, String]): SchemaType = {
    val avroOptions = AvroOptions(options)
    toSqlType(
      avroSchema,
      avroOptions.useStableIdForUnionType,
      avroOptions.stableIdPrefixForUnionType,
      avroOptions.recursiveFieldMaxDepth)
  }

  // The property specifies Catalyst type of the given field
  private val CATALYST_TYPE_PROP_NAME = "spark.sql.catalyst.type"
  // The value of the property for a record that stores an OBJECT. Spark versions without the OBJECT
  // type ignore the property of a record.
  private val OBJECT_TYPE_NAME = "object"
  // Avro map keys are always STRING; stamp CHAR/VARCHAR key types on the map schema.
  private val CATALYST_MAP_KEY_TYPE_PROP_NAME = "spark.sql.catalyst.mapKey.type"

  private def avroStringSchema(catalystType: StringType): Schema = {
    val stringSchema = SchemaBuilder.builder().stringType()
    CharVarcharUtils.charVarcharTypeName(catalystType).foreach { name =>
      stringSchema.addProp(CATALYST_TYPE_PROP_NAME, name)
    }
    stringSchema
  }

  private def avroMapSchema(keyType: StringType, valueSchema: Schema): Schema = {
    val mapSchema = SchemaBuilder.builder().map().values(valueSchema)
    CharVarcharUtils.charVarcharTypeName(keyType).foreach { name =>
      mapSchema.addProp(CATALYST_MAP_KEY_TYPE_PROP_NAME, name)
    }
    mapSchema
  }

  // Parses a Catalyst type carried in an Avro property (`spark.sql.catalyst.type` or, for map
  // keys, `spark.sql.catalyst.mapKey.type`) with the recursive-descent Catalyst parser. A
  // pathologically deep type string can exhaust the stack while parsing; the parser only converts
  // `ParseException`, so such a `StackOverflowError` would otherwise escape as an unhandled error.
  // Convert it into an `IncompatibleSchemaException`, naming the property it came from, so it
  // surfaces as a normal schema error. This runs on both the driver (schema inference) and
  // executors (`AvroDeserializer`).
  private def parseCatalystType(
      catalystTypeAttrValue: String,
      propName: String = CATALYST_TYPE_PROP_NAME): DataType = {
    try {
      CatalystSqlParser.parseDataType(catalystTypeAttrValue)
    } catch {
      case e: StackOverflowError =>
        throw new IncompatibleSchemaException(
          s"Cannot parse the $propName Avro schema property because it is nested " +
            "too deeply.", e)
    }
  }

  private def parseStampedStringType(
      catalystTypeAttrValue: String,
      propName: String = CATALYST_TYPE_PROP_NAME): StringType = {
    parseCatalystType(catalystTypeAttrValue, propName) match {
      case s: StringType => s
      case other =>
        throw new IncompatibleSchemaException(
          s"Avro $propName for STRING must be a STRING subtype, got $other")
    }
  }

  private def toSqlTypeHelper(
      avroSchema: Schema,
      existingRecordNames: Map[String, Int],
      useStableIdForUnionType: Boolean,
      stableIdPrefixForUnionType: String,
      recursiveFieldMaxDepth: Int,
      inferTimeType: Boolean): SchemaType = {
    avroSchema.getType match {
      case INT => avroSchema.getLogicalType match {
        case _: Date => SchemaType(DateType, nullable = false)
        case _ =>
          val catalystTypeAttrValue = avroSchema.getProp(CATALYST_TYPE_PROP_NAME)
          val catalystType = if (catalystTypeAttrValue == null) {
            IntegerType
          } else {
            parseCatalystType(catalystTypeAttrValue)
          }
          SchemaType(catalystType, nullable = false)
      }
      case STRING =>
        val catalystTypeAttrValue = avroSchema.getProp(CATALYST_TYPE_PROP_NAME)
        val catalystType = if (catalystTypeAttrValue == null) {
          StringType
        } else {
          parseStampedStringType(catalystTypeAttrValue)
        }
        SchemaType(catalystType, nullable = false)
      case BOOLEAN => SchemaType(BooleanType, nullable = false)
      case BYTES | FIXED => avroSchema.getLogicalType match {
        // For FIXED type, if the precision requires more bytes than fixed size, the logical
        // type will be null, which is handled by Avro library.
        case d: Decimal => SchemaType(DecimalType(d.getPrecision, d.getScale), nullable = false)
        case _ => SchemaType(BinaryType, nullable = false)
      }

      case DOUBLE => SchemaType(DoubleType, nullable = false)
      case FLOAT => SchemaType(FloatType, nullable = false)
      case LONG => avroSchema.getLogicalType match {
        case d: CustomDecimal =>
          SchemaType(DecimalType(d.precision, d.scale), nullable = false)
        case _: TimestampMillis | _: TimestampMicros => SchemaType(TimestampType, nullable = false)
        case _: LocalTimestampMillis | _: LocalTimestampMicros =>
          SchemaType(TimestampNTZType, nullable = false)
        case _: TimestampNanos =>
          // Avro stores nanoseconds-since-epoch in a long. The precision (7-9) is carried via the
          // spark.sql.catalyst.type property; external files without it default to nanoseconds.
          val catalystTypeAttrValue = avroSchema.getProp(CATALYST_TYPE_PROP_NAME)
          val nanosType = if (catalystTypeAttrValue == null) {
            TimestampLTZNanosType()
          } else {
            parseCatalystType(catalystTypeAttrValue)
              .asInstanceOf[TimestampLTZNanosType]
          }
          SchemaType(nanosType, nullable = false)
        case _: LocalTimestampNanos =>
          val catalystTypeAttrValue = avroSchema.getProp(CATALYST_TYPE_PROP_NAME)
          val nanosType = if (catalystTypeAttrValue == null) {
            TimestampNTZNanosType()
          } else {
            parseCatalystType(catalystTypeAttrValue)
              .asInstanceOf[TimestampNTZNanosType]
          }
          SchemaType(nanosType, nullable = false)
        case _: LogicalTypes.TimeMicros =>
          val catalystTypeAttrValue = avroSchema.getProp(CATALYST_TYPE_PROP_NAME)
          val catalystType = if (catalystTypeAttrValue != null) {
            parseCatalystType(catalystTypeAttrValue).asInstanceOf[TimeType]
          } else if (inferTimeType) {
            TimeType(TimeType.MICROS_PRECISION)
          } else {
            LongType
          }
          SchemaType(catalystType, nullable = false)
        case _ =>
          val catalystTypeAttrValue = avroSchema.getProp(CATALYST_TYPE_PROP_NAME)
          val catalystType = if (catalystTypeAttrValue == null) {
            LongType
          } else {
            parseCatalystType(catalystTypeAttrValue)
          }
          SchemaType(catalystType, nullable = false)
      }

      case ENUM => SchemaType(StringType, nullable = false)

      case NULL => SchemaType(NullType, nullable = true)

      case RECORD =>
        val recursiveDepth: Int = existingRecordNames.getOrElse(avroSchema.getFullName, 0)
        if (recursiveDepth > 0 && recursiveFieldMaxDepth <= 0) {
          val formattedAvroSchema = SchemaFormatter.format(AvroUtils.JSON_PRETTY_FORMAT, avroSchema)
          throw new IncompatibleSchemaException(s"""
            |Found recursive reference in Avro schema, which can not be processed by Spark by
            | default: $formattedAvroSchema. Try setting the option `recursiveFieldMaxDepth`
            | to 1 - $RECURSIVE_FIELD_MAX_DEPTH_LIMIT.
          """.stripMargin)
        } else if (recursiveDepth > 0 && recursiveDepth >= recursiveFieldMaxDepth) {
          logInfo(
            log"The field ${MDC(FIELD_NAME, avroSchema.getFullName)} of type " +
              log"${MDC(FIELD_TYPE, avroSchema.getType.getName)} is dropped at recursive depth " +
              log"${MDC(RECURSIVE_DEPTH, recursiveDepth)}."
          )
          null
        } else {
          val newRecordNames =
            existingRecordNames + (avroSchema.getFullName -> (recursiveDepth + 1))
          val fields = avroSchema.getFields.asScala.map { f =>
            val schemaType = toSqlTypeHelper(
              f.schema(),
              newRecordNames,
              useStableIdForUnionType,
              stableIdPrefixForUnionType,
              recursiveFieldMaxDepth,
              inferTimeType)
            if (schemaType == null) {
              null
            }
            else {
              StructField(f.name, schemaType.dataType, schemaType.nullable)
            }
          }.filter(_ != null).toSeq

          val dataType = if (avroSchema.getProp(CATALYST_TYPE_PROP_NAME) == OBJECT_TYPE_NAME) {
            SqlObjectType(fields.toArray)
          } else {
            StructType(fields)
          }
          SchemaType(dataType, nullable = false)
        }

      case ARRAY =>
        val schemaType = toSqlTypeHelper(
          avroSchema.getElementType,
          existingRecordNames,
          useStableIdForUnionType,
          stableIdPrefixForUnionType,
          recursiveFieldMaxDepth,
          inferTimeType)
        if (schemaType == null) {
          logInfo(
            log"Dropping ${MDC(FIELD_NAME, avroSchema.getFullName)} of type " +
              log"${MDC(FIELD_TYPE, avroSchema.getType.getName)} as it does not have any " +
              log"fields left likely due to recursive depth limit."
          )
          null
        } else {
          SchemaType(
            ArrayType(schemaType.dataType, containsNull = schemaType.nullable),
            nullable = false)
        }

      case MAP =>
        val schemaType = toSqlTypeHelper(avroSchema.getValueType,
          existingRecordNames, useStableIdForUnionType, stableIdPrefixForUnionType,
          recursiveFieldMaxDepth, inferTimeType)
        if (schemaType == null) {
          logInfo(
            log"Dropping ${MDC(FIELD_NAME, avroSchema.getFullName)} of type " +
              log"${MDC(FIELD_TYPE, avroSchema.getType.getName)} as it does not have any " +
              log"fields left likely due to recursive depth limit."
          )
          null
        } else {
          val keyAttr = avroSchema.getProp(CATALYST_MAP_KEY_TYPE_PROP_NAME)
          val keyType = if (keyAttr == null) {
            StringType
          } else {
            parseStampedStringType(keyAttr, CATALYST_MAP_KEY_TYPE_PROP_NAME)
          }
          SchemaType(
            MapType(keyType, schemaType.dataType, valueContainsNull = schemaType.nullable),
            nullable = false)
        }

      case UNION =>
        if (avroSchema.getTypes.asScala.exists(_.getType == NULL)) {
          // In case of a union with null, eliminate it and make a recursive call
          val remainingUnionTypes = AvroUtils.nonNullUnionBranches(avroSchema)
          val remainingSchema =
            if (remainingUnionTypes.size == 1) {
              remainingUnionTypes.head
            } else {
              Schema.createUnion(remainingUnionTypes.asJava)
            }
          val schemaType = toSqlTypeHelper(
            remainingSchema,
            existingRecordNames,
            useStableIdForUnionType,
            stableIdPrefixForUnionType,
            recursiveFieldMaxDepth,
            inferTimeType)

          if (schemaType == null) {
            logInfo(
              log"Dropping ${MDC(FIELD_NAME, avroSchema.getFullName)} of type " +
                log"${MDC(FIELD_TYPE, avroSchema.getType.getName)} as it does not have any " +
                log"fields left likely due to recursive depth limit."
            )
            null
          } else {
            schemaType.copy(nullable = true)
          }
        } else avroSchema.getTypes.asScala.map(_.getType).toSeq match {
          case Seq(t1) =>
            toSqlTypeHelper(avroSchema.getTypes.get(0),
              existingRecordNames, useStableIdForUnionType, stableIdPrefixForUnionType,
              recursiveFieldMaxDepth, inferTimeType)
          case Seq(t1, t2) if Set(t1, t2) == Set(INT, LONG) =>
            SchemaType(LongType, nullable = false)
          case Seq(t1, t2) if Set(t1, t2) == Set(FLOAT, DOUBLE) =>
            SchemaType(DoubleType, nullable = false)
          case _ =>
            // When avroOptions.useStableIdForUnionType is false, convert complex unions to struct
            // types where field names are member0, member1, etc. This is consistent with the
            // behavior when converting between Avro and Parquet.
            // If avroOptions.useStableIdForUnionType is true, include type name in field names
            // so that users can drop or add fields and keep field name stable.
            val fieldNameSet : mutable.Set[String] = mutable.Set()
            val fields = avroSchema.getTypes.asScala.zipWithIndex.map {
              case (s, i) =>
                val schemaType = toSqlTypeHelper(
                  s,
                  existingRecordNames,
                  useStableIdForUnionType,
                  stableIdPrefixForUnionType,
                  recursiveFieldMaxDepth,
                  inferTimeType)
                if (schemaType == null) {
                  null
                } else {
                  val fieldName = if (useStableIdForUnionType) {
                    // Avro's field name may be case sensitive, so field names for two named type
                    // could be "a" and "A" and we need to distinguish them. In this case, we throw
                    // an exception.
                    // Stable id prefix can be empty so the name of the field can be just the type.
                    val tempFieldName = s"${stableIdPrefixForUnionType}${s.getName}"
                    if (!fieldNameSet.add(tempFieldName.toLowerCase(Locale.ROOT))) {
                      throw new IncompatibleSchemaException(
                        "Cannot generate stable identifier for Avro union type due to name " +
                          s"conflict of type name ${s.getName}")
                    }
                    tempFieldName
                  } else {
                    s"member$i"
                  }

                  // All fields are nullable because only one of them is set at a time
                  StructField(fieldName, schemaType.dataType, nullable = true)
                }
            }.filter(_ != null).toSeq

            SchemaType(StructType(fields), nullable = false)
        }

      case other => throw new IncompatibleSchemaException(s"Unsupported type $other")
    }
  }

  /**
   * Converts a Spark SQL schema to a corresponding Avro schema.
   *
   * @since 2.4.0
   */
  def toAvroType(
      catalystType: DataType,
      nullable: Boolean = false,
      recordName: String = "topLevelRecord",
      nameSpace: String = "")
    : Schema = {
    val builder = SchemaBuilder.builder()

    val schema = catalystType match {
      case BooleanType => builder.booleanType()
      case ByteType | ShortType | IntegerType => builder.intType()
      case LongType => builder.longType()
      case DateType =>
        LogicalTypes.date().addToSchema(builder.intType())
      case TimestampType =>
        LogicalTypes.timestampMicros().addToSchema(builder.longType())
      case TimestampNTZType =>
        LogicalTypes.localTimestampMicros().addToSchema(builder.longType())
      case t: TimestampLTZNanosType =>
        val tsSchema = LogicalTypes.timestampNanos().addToSchema(builder.longType())
        tsSchema.addProp(CATALYST_TYPE_PROP_NAME, t.typeName)
        tsSchema
      case t: TimestampNTZNanosType =>
        val tsSchema = LogicalTypes.localTimestampNanos().addToSchema(builder.longType())
        tsSchema.addProp(CATALYST_TYPE_PROP_NAME, t.typeName)
        tsSchema
      case t: TimeType =>
        val timeSchema = LogicalTypes.timeMicros().addToSchema(builder.longType())
        timeSchema.addProp(CATALYST_TYPE_PROP_NAME, t.typeName)
        timeSchema

      case FloatType => builder.floatType()
      case DoubleType => builder.doubleType()
      // CharType/VarcharType are StringType subclasses, not the StringType singleton.
      // Stamp spark.sql.catalyst.type so inference restores the length constraint.
      case s: StringType => avroStringSchema(s)
      case NullType => builder.nullType()
      case d: DecimalType =>
        val avroType = LogicalTypes.decimal(d.precision, d.scale)
        val fixedSize = minBytesForPrecision(d.precision)
        // Need to avoid naming conflict for the fixed fields
        val name = nameSpace match {
          case "" => s"$recordName.fixed"
          case _ => s"$nameSpace.$recordName.fixed"
        }
        avroType.addToSchema(SchemaBuilder.fixed(name).size(fixedSize))

      case BinaryType => builder.bytesType()
      case ArrayType(et, containsNull) =>
        builder.array()
          .items(toAvroType(et, containsNull, recordName, nameSpace))
      case MapType(kt: StringType, vt, valueContainsNull) =>
        avroMapSchema(kt, toAvroType(vt, valueContainsNull, recordName, nameSpace))
      case StructLike(fields) =>
        val childNameSpace = if (nameSpace != "") s"$nameSpace.$recordName" else recordName
        val recordBuilder = builder.record(recordName).namespace(nameSpace)
        if (catalystType.isInstanceOf[SqlObjectType]) {
          recordBuilder.prop(CATALYST_TYPE_PROP_NAME, OBJECT_TYPE_NAME)
        }
        val fieldsAssembler = recordBuilder.fields()
        fields.foreach { f =>
          val fieldAvroType =
            toAvroType(f.dataType, f.nullable, f.name, childNameSpace)
          fieldsAssembler.name(f.name).`type`(fieldAvroType).noDefault()
        }
        fieldsAssembler.endRecord()

      case ym: YearMonthIntervalType =>
        val ymIntervalType = builder.intType()
        ymIntervalType.addProp(CATALYST_TYPE_PROP_NAME, ym.typeName)
        ymIntervalType
      case dt: DayTimeIntervalType =>
        val dtIntervalType = builder.longType()
        dtIntervalType.addProp(CATALYST_TYPE_PROP_NAME, dt.typeName)
        dtIntervalType

      // This should never happen.
      case other => throw new IncompatibleSchemaException(s"Unexpected type $other.")
    }
    if (nullable && catalystType != NullType) {
      Schema.createUnion(schema, nullSchema)
    } else {
      schema
    }
  }

  // State schema evolution compares Avro types. Use a stable named fixed type, distinct from
  // both BYTES and STRING, and reuse its definition when a schema has multiple UUID fields.
  private lazy val stateUuidSchema = LogicalTypes.uuid().addToSchema(
    SchemaBuilder.fixed("org.apache.spark.sql.streaming.state.UUID").size(16))

  /**
   * Main entry point for converting a Spark SQL StructType to an Avro schema.
   * This method gives all fields default 'nulls' while preserving the structure.
   * The schema of a streaming state has no need to tell an OBJECT from a STRUCT, so an OBJECT gets
   * the record of a STRUCT.
   *
   * @param structType The Spark SQL StructType to convert
   * @return An Avro Schema representation of the input StructType
   */
  def toAvroTypeWithDefaults(structType: StructType): Schema = {
    toAvroTypeWithDefaults(structType, "topLevelRecord", "", 0)
  }

  /**
   * Internal method that handles the recursive conversion of Spark SQL types to Avro types.
   * This method handles the complexity of:
   * 1. Making all nested fields nullable by wrapping them in unions with null
   * 2. Preserving logical types (like Date, Timestamp)
   * 3. Managing namespaces and record names to avoid conflicts
   * 4. Tracking nesting depth to handle recursive types
   *
   * @param catalystType The Spark SQL DataType to convert
   * @param recordName Name for the record (used in struct type naming)
   * @param namespace Namespace for the record (used to avoid naming conflicts)
   * @param nestingLevel Current depth in the type hierarchy
   * @return An Avro Schema representation of the input type
   */
  private def toAvroTypeWithDefaults(
      catalystType: DataType,
      recordName: String,
      namespace: String,
      nestingLevel: Int): Schema = {
    val builder = SchemaBuilder.builder()

    def processStructFields(
        fields: Array[StructField],
        fieldsAssembler: FieldAssembler[Schema]): Unit = {
      fields.foreach { field =>
        val innerType = toAvroTypeWithDefaults(
          field.dataType,
          recordName = field.name,
          namespace = namespace,
          nestingLevel = nestingLevel + 1
        )

        // For leaf fields and complex types, create union with null
        val fieldType = if (field.dataType != NullType &&
          !innerType.getType.equals(Schema.Type.UNION)) {
          Schema.createUnion(nullSchema, innerType)
        } else {
          innerType
        }

        fieldsAssembler.name(field.name).`type`(fieldType).withDefault(null)
      }
    }

    val baseSchema = catalystType match {
      case StructLike(fields) =>
        val fieldsAssembler = builder.record(recordName).namespace(namespace).fields()
        processStructFields(fields, fieldsAssembler)
        val recordSchema = fieldsAssembler.endRecord()
        // For struct types, wrap in union with null
        if (nestingLevel > 0) {
          Schema.createUnion(nullSchema, recordSchema)
        } else {
          recordSchema
        }

      case BooleanType => builder.booleanType()
      case ByteType | ShortType | IntegerType => builder.intType()
      case LongType => builder.longType()
      case FloatType => builder.floatType()
      case DoubleType => builder.doubleType()
      case s: StringType => avroStringSchema(s)
      case NullType => builder.nullType()
      case DateType => LogicalTypes.date().addToSchema(builder.intType())
      case TimestampType => LogicalTypes.timestampMicros().addToSchema(builder.longType())
      case TimestampNTZType => LogicalTypes.localTimestampMicros().addToSchema(builder.longType())
      case t: TimestampLTZNanosType =>
        val tsSchema = LogicalTypes.timestampNanos().addToSchema(builder.longType())
        tsSchema.addProp(CATALYST_TYPE_PROP_NAME, t.typeName)
        tsSchema
      case t: TimestampNTZNanosType =>
        val tsSchema = LogicalTypes.localTimestampNanos().addToSchema(builder.longType())
        tsSchema.addProp(CATALYST_TYPE_PROP_NAME, t.typeName)
        tsSchema

      case d: DecimalType =>
        val avroType = LogicalTypes.decimal(d.precision, d.scale)
        val fixedSize = minBytesForPrecision(d.precision)
        val name = if (namespace.isEmpty) {
          s"$recordName.fixed"
        } else {
          s"$namespace.$recordName.fixed"
        }
        avroType.addToSchema(SchemaBuilder.fixed(name).size(fixedSize))

      case BinaryType => builder.bytesType()

      // Include null here as UUIDs can also be array elements and map values.
      case UuidType => Schema.createUnion(nullSchema, stateUuidSchema)

      case ArrayType(elementType, _) =>
        val arraySchema = builder.array()
          .items(toAvroTypeWithDefaults(elementType, recordName = recordName,
            namespace = namespace, nestingLevel = nestingLevel + 1))
        // Make array types nullable
        Schema.createUnion(nullSchema, arraySchema)

      case MapType(kt: StringType, valueType, _) =>
        val mapSchema = avroMapSchema(
          kt,
          toAvroTypeWithDefaults(valueType, recordName = recordName,
            namespace = namespace, nestingLevel = nestingLevel + 1))
        // Make map types nullable
        Schema.createUnion(nullSchema, mapSchema)

      // A FILE is stored as the struct of its fields, so its state schema is that struct's.
      // TODO(SPARK-59132): FILE state is not supported yet with
      // spark.sql.streaming.stateStore.encodingFormat set to avro, as AvroSerializer and
      // AvroDeserializer have no FILE conversion, so FILE state needs the default unsaferow
      // encoding.
      case _: FileType =>
        toAvroTypeWithDefaults(FileType.asStruct, recordName, namespace, nestingLevel)

      case other => throw new IncompatibleSchemaException(s"Unexpected type $other.")
    }

    baseSchema
  }
}

private[avro] class IncompatibleSchemaException(
  msg: String, ex: Throwable = null) extends Exception(msg, ex)

private[avro] class UnsupportedAvroTypeException(msg: String) extends Exception(msg)
