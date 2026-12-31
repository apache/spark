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

package org.apache.spark.sql.connect.common

import scala.jdk.CollectionConverters._

import org.apache.spark.connect.proto
import org.apache.spark.sql.catalyst.util.CollationFactory
import org.apache.spark.sql.connect.common.types.ops.ConnectTypeOps
import org.apache.spark.sql.errors.DataTypeErrors
import org.apache.spark.sql.types._
import org.apache.spark.util.ArrayImplicits._
import org.apache.spark.util.SparkClassUtils

/**
 * Helper class for conversions between [[DataType]] and [[proto.DataType]].
 */
object DataTypeProtoConverter {
  def toCatalystType(t: proto.DataType): DataType =
    ConnectTypeOps.toCatalystType(t).getOrElse(toCatalystTypeDefault(t))

  private def toCatalystTypeDefault(t: proto.DataType): DataType = {
    t.getKindCase match {
      case proto.DataType.KindCase.NULL => NullType

      case proto.DataType.KindCase.BINARY => BinaryType

      case proto.DataType.KindCase.UUID => UuidType

      case proto.DataType.KindCase.BOOLEAN => BooleanType

      case proto.DataType.KindCase.BYTE => ByteType
      case proto.DataType.KindCase.SHORT => ShortType
      case proto.DataType.KindCase.INTEGER => IntegerType
      case proto.DataType.KindCase.LONG => LongType

      case proto.DataType.KindCase.FLOAT => FloatType
      case proto.DataType.KindCase.DOUBLE => DoubleType
      case proto.DataType.KindCase.DECIMAL => toCatalystDecimalType(t.getDecimal)

      case proto.DataType.KindCase.STRING => toCatalystStringType(t.getString)
      case proto.DataType.KindCase.CHAR => toCatalystCharType(t.getChar)
      case proto.DataType.KindCase.VAR_CHAR => toCatalystVarcharType(t.getVarChar)

      case proto.DataType.KindCase.DATE => DateType
      case proto.DataType.KindCase.TIMESTAMP => TimestampType
      case proto.DataType.KindCase.TIMESTAMP_NTZ => TimestampNTZType
      case proto.DataType.KindCase.CALENDAR_INTERVAL => CalendarIntervalType
      case proto.DataType.KindCase.YEAR_MONTH_INTERVAL =>
        toCatalystYearMonthIntervalType(t.getYearMonthInterval)
      case proto.DataType.KindCase.DAY_TIME_INTERVAL =>
        toCatalystDayTimeIntervalType(t.getDayTimeInterval)

      case proto.DataType.KindCase.ARRAY => toCatalystArrayType(t.getArray)
      case proto.DataType.KindCase.VECTOR =>
        val vector = t.getVector
        if (!vector.hasElementType) {
          throw DataTypeErrors.missingVectorCoordinateTypeError()
        }
        VectorDataType(toCatalystType(vector.getElementType), vector.getDimension)
      case proto.DataType.KindCase.STRUCT => toCatalystStructType(t.getStruct)
      case proto.DataType.KindCase.OBJECT => toCatalystObjectType(t.getObject)
      case proto.DataType.KindCase.MAP => toCatalystMapType(t.getMap)
      case proto.DataType.KindCase.VARIANT => VariantType

      case proto.DataType.KindCase.GEOMETRY =>
        val srid = t.getGeometry.getSrid
        if (srid == GeometryType.MIXED_SRID) {
          GeometryType("ANY")
        } else {
          GeometryType(srid)
        }
      case proto.DataType.KindCase.GEOGRAPHY =>
        val srid = t.getGeography.getSrid
        if (srid == GeographyType.MIXED_SRID) {
          GeographyType("ANY")
        } else {
          GeographyType(srid)
        }

      case proto.DataType.KindCase.UDT => toCatalystUDT(t.getUdt)

      case _ =>
        throw InvalidPlanInput(
          "CONNECT_INVALID_PLAN.DATA_TYPE_UNSUPPORTED_PROTO_TO_CATALYST",
          Map("kindCase" -> t.getKindCase.toString))
    }
  }

  private def toCatalystDecimalType(t: proto.DataType.Decimal): DecimalType = {
    (t.hasPrecision, t.hasScale) match {
      case (true, true) => DecimalType(t.getPrecision, t.getScale)
      case (true, false) => new DecimalType(t.getPrecision)
      case _ => new DecimalType()
    }
  }

  private def toCatalystStringType(t: proto.DataType.String): StringType =
    if (t.getCollation.nonEmpty) StringType(t.getCollation) else StringType

  private def toCatalystCharType(t: proto.DataType.Char): CharType =
    if (t.hasCollation) CharType(t.getLength, t.getCollation) else CharType(t.getLength)

  private def toCatalystVarcharType(t: proto.DataType.VarChar): VarcharType =
    if (t.hasCollation) VarcharType(t.getLength, t.getCollation) else VarcharType(t.getLength)

  private def toCatalystYearMonthIntervalType(t: proto.DataType.YearMonthInterval) = {
    (t.hasStartField, t.hasEndField) match {
      case (true, true) => YearMonthIntervalType(t.getStartField.toByte, t.getEndField.toByte)
      case (true, false) => YearMonthIntervalType(t.getStartField.toByte)
      case _ => YearMonthIntervalType()
    }
  }

  private def toCatalystDayTimeIntervalType(t: proto.DataType.DayTimeInterval) = {
    (t.hasStartField, t.hasEndField) match {
      case (true, true) => DayTimeIntervalType(t.getStartField.toByte, t.getEndField.toByte)
      case (true, false) => DayTimeIntervalType(t.getStartField.toByte)
      case _ => DayTimeIntervalType()
    }
  }

  private def toCatalystArrayType(t: proto.DataType.Array): ArrayType = {
    ArrayType(toCatalystType(t.getElementType), t.getContainsNull)
  }

  private[common] def toCatalystStructType(t: proto.DataType.Struct): StructType =
    StructType(toCatalystStructFields(t.getFieldsList))

  private def toCatalystObjectType(t: proto.DataType.Object): SqlObjectType =
    SqlObjectType(toCatalystStructFields(t.getFieldsList))

  private def toCatalystStructFields(
      protoFields: java.util.List[proto.DataType.StructField]): Array[StructField] = {
    protoFields.asScala.map { protoField =>
      val metadata = if (protoField.hasMetadata) {
        Metadata.fromJson(protoField.getMetadata)
      } else {
        Metadata.empty
      }
      StructField(
        name = protoField.getName,
        dataType = toCatalystType(protoField.getDataType),
        nullable = protoField.getNullable,
        metadata = metadata)
    }.toArray
  }

  private def toCatalystMapType(t: proto.DataType.Map): MapType = {
    MapType(toCatalystType(t.getKeyType), toCatalystType(t.getValueType), t.getValueContainsNull)
  }

  private def toCatalystUDT(t: proto.DataType.UDT): UserDefinedType[_] = {
    if (t.getType != "udt") {
      throw InvalidPlanInput(
        "CONNECT_INVALID_PLAN.UDT_TYPE_FIELD_INVALID",
        Map("udtType" -> t.getType))
    }

    if (t.hasJvmClass) {
      // Verify the class is a UserDefinedType before constructing it. newInstance() runs the
      // class's no-arg constructor, so load it without initializing and check the type first,
      // rather than instantiating an arbitrary client-provided class name and relying on a
      // later cast (which happens only after the constructor has already run).
      val clazz =
        SparkClassUtils.classForName[UserDefinedType[_]](t.getJvmClass, initialize = false)
      if (!classOf[UserDefinedType[_]].isAssignableFrom(clazz)) {
        throw InvalidPlanInput(
          "CONNECT_INVALID_PLAN.UDT_JVM_CLASS_NOT_UDT",
          Map("jvmClass" -> t.getJvmClass))
      }
      clazz.getConstructor().newInstance()
    } else {
      if (!t.hasPythonClass || !t.hasSerializedPythonClass || !t.hasSqlType) {
        throw InvalidPlanInput("CONNECT_INVALID_PLAN.PYTHON_UDT_MISSING_FIELDS", Map.empty)
      }

      new PythonUserDefinedType(
        sqlType = toCatalystType(t.getSqlType),
        pyUDT = t.getPythonClass,
        serializedPyClass = t.getSerializedPythonClass)
    }
  }

  def toConnectProtoType(t: DataType, bytesToBinary: Boolean = false): proto.DataType = {
    toConnectProtoTypeInternal(t, bytesToBinary)
  }

  private def toConnectProtoTypeInternal(t: DataType, bytesToBinary: Boolean): proto.DataType =
    ConnectTypeOps(t)
      .map(_.toConnectProtoType)
      .getOrElse(toConnectProtoTypeDefault(t, bytesToBinary))

  private def toConnectProtoTypeDefault(t: DataType, bytesToBinary: Boolean): proto.DataType = {
    t match {
      case NullType => ProtoDataTypes.NullType

      case BooleanType => ProtoDataTypes.BooleanType

      case BinaryType => ProtoDataTypes.BinaryType

      case UuidType => ProtoDataTypes.UuidType

      case ByteType => ProtoDataTypes.ByteType

      case ShortType => ProtoDataTypes.ShortType

      case IntegerType => ProtoDataTypes.IntegerType

      case LongType => ProtoDataTypes.LongType

      case FloatType => ProtoDataTypes.FloatType

      case DoubleType => ProtoDataTypes.DoubleType

      case DecimalType.Fixed(precision, scale) =>
        proto.DataType
          .newBuilder()
          .setDecimal(
            proto.DataType.Decimal.newBuilder().setPrecision(precision).setScale(scale).build())
          .build()

      case c: CharType =>
        val charBuilder = proto.DataType.Char.newBuilder().setLength(c.length)
        c.collation.foreach { collationId =>
          charBuilder.setCollation(CollationFactory.fetchCollation(collationId).collationName)
        }
        proto.DataType
          .newBuilder()
          .setChar(charBuilder.build())
          .build()

      case v: VarcharType =>
        val varcharBuilder = proto.DataType.VarChar.newBuilder().setLength(v.length)
        v.collation.foreach { collationId =>
          varcharBuilder.setCollation(CollationFactory.fetchCollation(collationId).collationName)
        }
        proto.DataType
          .newBuilder()
          .setVarChar(varcharBuilder.build())
          .build()

      // StringType must be matched after CharType and VarcharType
      case s: StringType =>
        val stringBuilder = proto.DataType.String.newBuilder()
        // Send collation only for explicit collations (including explicit UTF8_BINARY).
        // Default STRING (case object) has no explicit collation and should omit it.
        if (!s.eq(StringType)) {
          stringBuilder.setCollation(CollationFactory.fetchCollation(s.collationId).collationName)
        }
        proto.DataType
          .newBuilder()
          .setString(stringBuilder.build())
          .build()

      case DateType => ProtoDataTypes.DateType

      case TimestampType => ProtoDataTypes.TimestampType

      case TimestampNTZType => ProtoDataTypes.TimestampNTZType

      case CalendarIntervalType => ProtoDataTypes.CalendarIntervalType

      case YearMonthIntervalType(startField, endField) =>
        proto.DataType
          .newBuilder()
          .setYearMonthInterval(
            proto.DataType.YearMonthInterval
              .newBuilder()
              .setStartField(startField)
              .setEndField(endField)
              .build())
          .build()

      case DayTimeIntervalType(startField, endField) =>
        proto.DataType
          .newBuilder()
          .setDayTimeInterval(
            proto.DataType.DayTimeInterval
              .newBuilder()
              .setStartField(startField)
              .setEndField(endField)
              .build())
          .build()

      case VectorDataType(elementType, dimension) =>
        proto.DataType
          .newBuilder()
          .setVector(
            proto.DataType.Vector
              .newBuilder()
              .setElementType(toConnectProtoTypeInternal(elementType, bytesToBinary))
              .setDimension(dimension))
          .build()

      case ArrayType(elementType: DataType, containsNull: Boolean) =>
        if (elementType == ByteType && bytesToBinary) {
          proto.DataType
            .newBuilder()
            .setBinary(proto.DataType.Binary.newBuilder().build())
            .build()
        } else {
          proto.DataType
            .newBuilder()
            .setArray(
              proto.DataType.Array
                .newBuilder()
                .setElementType(toConnectProtoTypeInternal(elementType, bytesToBinary))
                .setContainsNull(containsNull)
                .build())
            .build()
        }

      case StructType(fields) =>
        proto.DataType
          .newBuilder()
          .setStruct(
            proto.DataType.Struct
              .newBuilder()
              .addAllFields(toConnectProtoStructFields(fields, bytesToBinary))
              .build())
          .build()

      case SqlObjectType(fields) =>
        proto.DataType
          .newBuilder()
          .setObject(
            proto.DataType.Object
              .newBuilder()
              .addAllFields(toConnectProtoStructFields(fields, bytesToBinary))
              .build())
          .build()

      case MapType(keyType: DataType, valueType: DataType, valueContainsNull: Boolean) =>
        proto.DataType
          .newBuilder()
          .setMap(
            proto.DataType.Map
              .newBuilder()
              .setKeyType(toConnectProtoTypeInternal(keyType, bytesToBinary))
              .setValueType(toConnectProtoTypeInternal(valueType, bytesToBinary))
              .setValueContainsNull(valueContainsNull)
              .build())
          .build()

      case g: GeographyType =>
        proto.DataType
          .newBuilder()
          .setGeography(
            proto.DataType.Geography
              .newBuilder()
              .setSrid(g.srid)
              .build())
          .build()

      case g: GeometryType =>
        proto.DataType
          .newBuilder()
          .setGeometry(
            proto.DataType.Geometry
              .newBuilder()
              .setSrid(g.srid)
              .build())
          .build()

      case VariantType => ProtoDataTypes.VariantType

      case pyudt: PythonUserDefinedType =>
        // Python UDT
        proto.DataType
          .newBuilder()
          .setUdt(
            proto.DataType.UDT
              .newBuilder()
              .setType("udt")
              .setPythonClass(pyudt.pyUDT)
              .setSqlType(toConnectProtoTypeInternal(pyudt.sqlType, bytesToBinary))
              .setSerializedPythonClass(pyudt.serializedPyClass)
              .build())
          .build()

      case udt: UserDefinedType[_] =>
        // Scala/Java UDT
        udt.getClass.getName match {
          // To avoid making connect-common depend on ml,
          // we use class name to identify VectorUDT and MatrixUDT.
          case "org.apache.spark.ml.linalg.VectorUDT" =>
            ProtoDataTypes.VectorUDT

          case "org.apache.spark.ml.linalg.MatrixUDT" =>
            ProtoDataTypes.MatrixUDT

          case className =>
            val builder = proto.DataType.UDT.newBuilder()
            builder
              .setType("udt")
              .setJvmClass(className)
              .setSqlType(toConnectProtoTypeInternal(udt.sqlType, bytesToBinary))

            if (udt.pyUDT != null) {
              builder.setPythonClass(udt.pyUDT)
            }

            proto.DataType
              .newBuilder()
              .setUdt(builder.build())
              .build()
        }

      case _ =>
        throw InvalidPlanInput(
          "CONNECT_INVALID_PLAN.DATA_TYPE_UNSUPPORTED_CATALYST_TO_PROTO",
          Map("typeName" -> t.typeName))
    }
  }

  private def toConnectProtoStructFields(
      fields: Array[StructField],
      bytesToBinary: Boolean): java.util.List[proto.DataType.StructField] = {
    fields.toImmutableArraySeq.map { field =>
      val builder = proto.DataType.StructField
        .newBuilder()
        .setName(field.name)
        .setDataType(toConnectProtoTypeInternal(field.dataType, bytesToBinary))
        .setNullable(field.nullable)
      if (field.metadata != Metadata.empty) {
        builder.setMetadata(field.metadata.json)
      }
      builder.build()
    }.asJava
  }
}
