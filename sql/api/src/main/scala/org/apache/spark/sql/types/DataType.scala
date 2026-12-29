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

package org.apache.spark.sql.types

import java.util.Locale

import scala.collection.mutable
import scala.util.control.NonFatal

import com.fasterxml.jackson.databind.annotation.{JsonDeserialize, JsonSerialize}
import org.json4s._
import org.json4s.JsonAST.JValue
import org.json4s.JsonDSL._
import org.json4s.jackson.JsonMethods._

import org.apache.spark.{SparkClassNotFoundException, SparkIllegalArgumentException, SparkThrowable}
import org.apache.spark.annotation.Stable
import org.apache.spark.sql.catalyst.analysis.SqlApiAnalysis
import org.apache.spark.sql.catalyst.parser.DataTypeParser
import org.apache.spark.sql.catalyst.util.{CollationFactory, StringConcat}
import org.apache.spark.sql.catalyst.util.DataTypeJsonUtils.{DataTypeJsonDeserializer, DataTypeJsonSerializer}
import org.apache.spark.sql.errors.DataTypeErrors
import org.apache.spark.sql.internal.SqlApiConf
import org.apache.spark.sql.types.DayTimeIntervalType._
import org.apache.spark.sql.types.YearMonthIntervalType._
import org.apache.spark.util.SparkClassUtils

/**
 * The base type of all Spark SQL data types.
 *
 * @since 1.3.0
 */

@Stable
@JsonSerialize(using = classOf[DataTypeJsonSerializer])
@JsonDeserialize(using = classOf[DataTypeJsonDeserializer])
abstract class DataType extends AbstractDataType {

  /**
   * The default size of a value of this data type, used internally for size estimation.
   */
  def defaultSize: Int

  /** Name of the type used in JSON serialization. */
  def typeName: String = {
    this.getClass.getSimpleName
      .stripSuffix("$")
      .stripSuffix("Type")
      .stripSuffix("UDT")
      .toLowerCase(Locale.ROOT)
  }

  private[sql] def jsonValue: JValue = typeName

  /** The compact JSON representation of this data type. */
  def json: String = compact(render(jsonValue))

  /** The pretty (i.e. indented) JSON representation of this data type. */
  def prettyJson: String = pretty(render(jsonValue))

  /** Readable string representation for the type. */
  def simpleString: String = typeName

  /** String representation for the type saved in external catalogs. */
  def catalogString: String = simpleString

  /** Readable string representation for the type with truncation */
  private[sql] def simpleString(maxNumberFields: Int): String = simpleString

  def sql: String = simpleString.toUpperCase(Locale.ROOT)

  /**
   * Check if `this` and `other` are the same data type when ignoring nullability
   * (`StructField.nullable`, `ArrayType.containsNull`, and `MapType.valueContainsNull`).
   */
  private[spark] def sameType(other: DataType): Boolean =
    if (SqlApiConf.get.caseSensitiveAnalysis) {
      DataType.equalsIgnoreNullability(this, other)
    } else {
      DataType.equalsIgnoreCaseAndNullability(this, other)
    }

  /**
   * Like [[sameType]], but also ignores the nullability of OBJECT attributes. `sameType` compares
   * it because assignments rely on that.
   */
  private[sql] def sameTypeAsNullable(other: DataType): Boolean =
    sameType(other) || asNullable.sameType(other.asNullable)

  /**
   * Returns the same data type but set all nullability fields are true (`StructField.nullable`,
   * `ArrayType.containsNull`, and `MapType.valueContainsNull`).
   */
  private[spark] def asNullable: DataType

  /**
   * Returns true if any `DataType` of this DataType tree satisfies the given function `f`.
   */
  private[spark] def existsRecursively(f: (DataType) => Boolean): Boolean = f(this)

  /**
   * Recursively applies the provided partial function `f` to transform this DataType tree.
   */
  private[spark] def transformRecursively(f: PartialFunction[DataType, DataType]): DataType = {
    if (f.isDefinedAt(this)) f(this) else this
  }

  final override private[sql] def defaultConcreteType: DataType = this

  override private[sql] def acceptsType(other: DataType): Boolean = sameTypeAsNullable(other)
}

/**
 * @since 1.3.0
 */
@Stable
object DataType {

  private val FIXED_DECIMAL = """decimal\(\s*(\d+)\s*,\s*(\-?\d+)\s*\)""".r
  private val CHAR_TYPE = """char\(\s*(\d+)\s*\)""".r
  private val VARCHAR_TYPE = """varchar\(\s*(\d+)\s*\)""".r
  private val CHAR_TYPE_WITH_COLLATION = """char\(\s*(\d+)\s*\)\s+collate\s+(\w+)""".r
  private val VARCHAR_TYPE_WITH_COLLATION =
    """varchar\(\s*(\d+)\s*\)\s+collate\s+(\w+)""".r
  private val STRING_WITH_COLLATION = """string\s+collate\s+(\w+)""".r
  private val TIMESTAMP_LTZ_NANOS_TYPE = """timestamp_ltz\(\s*(\d+)\s*\)""".r
  private val TIMESTAMP_NTZ_NANOS_TYPE = """timestamp_ntz\(\s*(\d+)\s*\)""".r
  private val FILE_TYPE = """file(?:\s+(external|unknown))?""".r
  private val GEOMETRY_TYPE = """geometry\(\s*([\w]+:-?[\w]+)\s*\)""".r
  private val GEOGRAPHY_TYPE_CRS = """geography\(\s*(\w+:-?\w+)\s*\)""".r
  private val GEOGRAPHY_TYPE_ALG = """geography\(\s*(\w+)\s*\)""".r
  private val GEOGRAPHY_TYPE_CRS_ALG = """geography\(\s*(\w+:-?\w+)\s*,\s*(\w+)\s*\)""".r

  val COLLATIONS_METADATA_KEY = "__COLLATIONS"
  // CHAR/VARCHAR collations are stored separately so older readers that only understand
  // __COLLATIONS (and reject it on non-STRING types) still see uncollated char(n)/varchar(n).
  val CHAR_VARCHAR_COLLATIONS_METADATA_KEY = "__CHAR_VARCHAR_COLLATIONS"

  /**
   * Lowers CHAR/VARCHAR recursively to the physical STRING types used to encode local data,
   * preserving explicit collations. This does not apply CHAR/VARCHAR length semantics.
   */
  private[spark] def replaceCharVarcharWithCollationPreservingString(
      dataType: DataType): DataType = {
    dataType.transformRecursively {
      case c: CharType => c.toStringType
      case v: VarcharType => v.toStringType
    }
  }

  def fromDDL(ddl: String): DataType = {
    parseTypeWithFallback(
      ddl,
      DataTypeParser.parseDataType,
      fallbackParser = str => DataTypeParser.parseTableSchema(str))
  }

  /**
   * Parses data type from a string with schema. It calls `parser` for `schema`. If it fails,
   * calls `fallbackParser`. If the fallback function fails too, combines error message from
   * `parser` and `fallbackParser`.
   *
   * @param schema
   *   The schema string to parse by `parser` or `fallbackParser`.
   * @param parser
   *   The function that should be invoke firstly.
   * @param fallbackParser
   *   The function that is called when `parser` fails.
   * @return
   *   The data type parsed from the `schema` schema.
   */
  def parseTypeWithFallback(
      schema: String,
      parser: String => DataType,
      fallbackParser: String => DataType): DataType = {
    try {
      parser(schema)
    } catch {
      case NonFatal(e) =>
        try {
          fallbackParser(schema)
        } catch {
          case NonFatal(suppressed) =>
            e.addSuppressed(suppressed)
            if (e.isInstanceOf[SparkThrowable]) {
              throw e
            }
            throw DataTypeErrors.schemaFailToParseError(schema, e)
        }
    }
  }

  def fromJson(json: String): DataType = parseDataType(parse(json))

  private val otherTypes = {
    (Seq(
      NullType,
      DateType,
      TimestampType,
      BinaryType,
      UuidType,
      IntegerType,
      BooleanType,
      LongType,
      DoubleType,
      FloatType,
      ShortType,
      ByteType,
      StringType,
      CalendarIntervalType,
      DayTimeIntervalType(DAY),
      DayTimeIntervalType(DAY, HOUR),
      DayTimeIntervalType(DAY, MINUTE),
      DayTimeIntervalType(DAY, SECOND),
      DayTimeIntervalType(HOUR),
      DayTimeIntervalType(HOUR, MINUTE),
      DayTimeIntervalType(HOUR, SECOND),
      DayTimeIntervalType(MINUTE),
      DayTimeIntervalType(MINUTE, SECOND),
      DayTimeIntervalType(SECOND),
      YearMonthIntervalType(YEAR),
      YearMonthIntervalType(MONTH),
      YearMonthIntervalType(YEAR, MONTH),
      TimestampNTZType,
      VariantType) ++
      (TimeType.MIN_PRECISION to TimeType.MAX_PRECISION).map(TimeType(_)))
      .map(t => t.typeName -> t)
      .toMap
  }

  /**
   * Parses an integer type parameter captured from a JSON type name (e.g. the length in
   * `char(10)`). The capture group is `\d+`, an unbounded digit run, so a value outside the
   * 32-bit integer range surfaces a proper Spark error instead of a raw `NumberFormatException`.
   * Mirrors the guard on the parser path in `DataTypeAstBuilder`.
   */
  private def parseIntTypeParameterFromJson(
      text: String,
      parameter: String,
      typeName: String): Int = {
    try text.toInt
    catch {
      case _: NumberFormatException =>
        throw DataTypeErrors.datatypeParameterValueOutOfRangeError(parameter, text, typeName)
    }
  }

  /**
   * Parses the precision captured from a `decimal(p,s)` JSON type name, reusing the dedicated
   * `DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION` error when the value is outside the 32-bit integer
   * range.
   */
  private def parseDecimalPrecisionFromJson(text: String): Int = {
    try text.toInt
    catch {
      case _: NumberFormatException =>
        throw DataTypeErrors.decimalPrecisionExceedsMaxPrecisionError(
          text,
          DecimalType.MAX_PRECISION)
    }
  }

  /** Given the string representation of a type, return its DataType */
  private def nameToType(name: String, inStructField: Boolean = false): DataType = {
    name match {
      case "decimal" => DecimalType.USER_DEFAULT
      case FIXED_DECIMAL(precision, scale) =>
        DecimalType(
          parseDecimalPrecisionFromJson(precision),
          parseIntTypeParameterFromJson(scale, "scale", "DECIMAL"))
      case CHAR_TYPE(length) =>
        CharType(parseIntTypeParameterFromJson(length, "length", "CHAR"))
      case VARCHAR_TYPE(length) =>
        VarcharType(parseIntTypeParameterFromJson(length, "length", "VARCHAR"))
      case CHAR_TYPE_WITH_COLLATION(length, collation) =>
        CharType(parseIntTypeParameterFromJson(length, "length", "CHAR"), collation)
      case VARCHAR_TYPE_WITH_COLLATION(length, collation) =>
        VarcharType(parseIntTypeParameterFromJson(length, "length", "VARCHAR"), collation)
      case STRING_WITH_COLLATION(collation) => StringType(collation)
      // If the coordinate reference system (CRS) value is omitted, Parquet and other storage
      // formats (Delta, Iceberg) consider "OGC:CRS84" to be the default value of the crs.
      case "geometry" => GeometryType(GeometryType.GEOMETRY_DEFAULT_CRS)
      case GEOMETRY_TYPE(crs) => GeometryType(crs)
      case "geography" => GeographyType(GeographyType.GEOGRAPHY_DEFAULT_CRS)
      case GEOGRAPHY_TYPE_CRS(crs) =>
        GeographyType(crs, GeographyType.GEOGRAPHY_DEFAULT_ALGORITHM)
      case GEOGRAPHY_TYPE_ALG(alg) =>
        GeographyType(GeographyType.GEOGRAPHY_DEFAULT_CRS, alg)
      case GEOGRAPHY_TYPE_CRS_ALG(crs, alg) => GeographyType(crs, alg)
      // For backwards compatibility, previously the type name of NullType is "null"
      case "null" => NullType
      case TIMESTAMP_LTZ_NANOS_TYPE(precision) =>
        val p =
          try precision.toInt
          catch {
            case _: NumberFormatException =>
              throw DataTypeErrors.invalidTimestampPrecisionError(precision, "TIMESTAMP_LTZ")
          }
        // Precision 6 (microseconds) maps to the GA type and is accepted regardless of the
        // nanos timestamp types preview flag.
        if (p == 6) {
          TimestampType
        } else if (p < TimestampLTZNanosType.MIN_PRECISION ||
          p > TimestampLTZNanosType.MAX_PRECISION) {
          // Reject out-of-range precisions so the error is always INVALID_TIMESTAMP_PRECISION.
          throw DataTypeErrors.invalidTimestampPrecisionError(precision, "TIMESTAMP_LTZ")
        } else {
          // The nanos preview flag is intentionally NOT enforced here (SPARK-57835). This JSON
          // path is how a persisted schema is reconstructed from the catalog (e.g.
          // HiveExternalCatalog.getTable -> DataType.fromJson), so gating it would make a table
          // written with the flag on completely inaccessible once it is off -- DESCRIBE, SHOW
          // CREATE TABLE, and even DROP would fail. Instead we mirror TIME (also flag-gated but
          // reconstructed unconditionally): metadata reads succeed, and the flag is enforced at
          // analysis/execution time via TypeUtils.failUnsupportedDataType when the data is
          // actually read, written, or queried. The user-facing SQL parser path
          // (DataTypeAstBuilder) stays gated, so DDL like TIMESTAMP_LTZ(9) still fails fast.
          TimestampLTZNanosType(p)
        }
      case TIMESTAMP_NTZ_NANOS_TYPE(precision) =>
        val p =
          try precision.toInt
          catch {
            case _: NumberFormatException =>
              throw DataTypeErrors.invalidTimestampPrecisionError(precision, "TIMESTAMP_NTZ")
          }
        // Precision 6 (microseconds) maps to the GA type and is accepted regardless of the
        // nanos timestamp types preview flag.
        if (p == 6) {
          TimestampNTZType
        } else if (p < TimestampNTZNanosType.MIN_PRECISION ||
          p > TimestampNTZNanosType.MAX_PRECISION) {
          // Reject out-of-range precisions so the error is always INVALID_TIMESTAMP_PRECISION.
          throw DataTypeErrors.invalidTimestampPrecisionError(precision, "TIMESTAMP_NTZ")
        } else {
          // Not flag-gated on purpose (SPARK-57835); see the TIMESTAMP_LTZ branch above for the
          // rationale (catalog restoration must be able to reconstruct persisted nanos schemas
          // regardless of the preview flag).
          TimestampNTZNanosType(p)
        }
      case "timestamp_ltz" => TimestampType
      case FILE_TYPE(mode) =>
        // A bare `"file"` has no mode, as in a schema written without one, for example by
        // another engine: inside a StructField it is an external file, elsewhere an unknown
        // one. Spark itself writes a bare `"file"` only for an external file in a field.
        mode match {
          case "external" => FileType.external
          case "unknown" => FileType()
          case _ if inStructField => FileType.external
          case _ => FileType()
        }
      case other =>
        otherTypes.getOrElse(
          other,
          throw new SparkIllegalArgumentException(
            errorClass = "INVALID_JSON_DATA_TYPE",
            messageParameters = Map("invalidType" -> name)))
    }
  }

  private object JSortedObject {
    def unapplySeq(value: JValue): Option[List[(String, JValue)]] = value match {
      case JObject(seq) => Some(seq.sortBy(_._1))
      case _ => None
    }
  }

  private[sql] def parseDataType(json: JValue): DataType = {
    parseDataType(json, fieldPath = "", collationsMap = Map.empty)
  }

  // NOTE: Map fields must be sorted in alphabetical order to keep consistent with the Python side.
  private[sql] def parseDataType(
      json: JValue,
      fieldPath: String,
      collationsMap: Map[String, String],
      charVarcharCollationsMap: Map[String, String] = Map.empty,
      inStructField: Boolean = false): DataType = {
    val remainingCharVarcharPaths = mutable.Set.from(charVarcharCollationsMap.keySet)
    val parsedType = parseDataType(
      json,
      fieldPath,
      collationsMap,
      charVarcharCollationsMap,
      remainingCharVarcharPaths,
      inStructField)
    if (remainingCharVarcharPaths.nonEmpty) {
      throw new SparkIllegalArgumentException(
        errorClass = "INVALID_CHAR_VARCHAR_COLLATION_METADATA.UNRECOGNIZED_PATH",
        messageParameters = Map("fieldPath" -> remainingCharVarcharPaths.min))
    }
    parsedType
  }

  private def parseDataType(
      json: JValue,
      fieldPath: String,
      collationsMap: Map[String, String],
      charVarcharCollationsMap: Map[String, String],
      remainingCharVarcharPaths: mutable.Set[String],
      inStructField: Boolean): DataType = json match {
    case JString(name) =>
      val stringCollation = collationsMap.get(fieldPath)
      val charVarcharCollation = charVarcharCollationsMap.get(fieldPath)
      (stringCollation, charVarcharCollation) match {
        case (Some(_), Some(_)) =>
          throw new SparkIllegalArgumentException(
            errorClass = "INVALID_JSON_DATA_TYPE_FOR_COLLATIONS",
            messageParameters = Map("jsonType" -> name))
        case (None, Some(collation)) =>
          assertValidTypeForCharVarcharCollations(fieldPath, name, charVarcharCollationsMap)
          remainingCharVarcharPaths.remove(fieldPath)
          stringTypeWithCollation(name, collation)
        case (Some(collation), None) =>
          assertValidTypeForCollations(fieldPath, name, collationsMap)
          StringType(CollationFactory.collationNameToId(collation))
        case (None, None) =>
          nameToType(name, inStructField)
      }

    case JSortedObject(
          ("containsNull", JBool(n)),
          ("elementType", t: JValue),
          ("type", JString("array"))) =>
      assertValidTypeForCollations(fieldPath, "array", collationsMap)
      assertValidTypeForCharVarcharCollations(fieldPath, "array", charVarcharCollationsMap)
      val elementType = parseDataType(
        t,
        appendFieldToPath(fieldPath, "element"),
        collationsMap,
        charVarcharCollationsMap,
        remainingCharVarcharPaths,
        inStructField)
      ArrayType(elementType, n)

    case JSortedObject(
          ("keyType", k: JValue),
          ("type", JString("map")),
          ("valueContainsNull", JBool(n)),
          ("valueType", v: JValue)) =>
      assertValidTypeForCollations(fieldPath, "map", collationsMap)
      assertValidTypeForCharVarcharCollations(fieldPath, "map", charVarcharCollationsMap)
      val keyType = parseDataType(
        k,
        appendFieldToPath(fieldPath, "key"),
        collationsMap,
        charVarcharCollationsMap,
        remainingCharVarcharPaths,
        inStructField)
      val valueType = parseDataType(
        v,
        appendFieldToPath(fieldPath, "value"),
        collationsMap,
        charVarcharCollationsMap,
        remainingCharVarcharPaths,
        inStructField)
      MapType(keyType, valueType, n)

    case JSortedObject(("fields", JArray(fields)), ("type", JString("struct"))) =>
      assertValidTypeForCollations(fieldPath, "struct", collationsMap)
      assertValidTypeForCharVarcharCollations(fieldPath, "struct", charVarcharCollationsMap)
      StructType(fields.map(parseStructField))

    case JSortedObject(("fields", JArray(fields)), ("type", JString("object"))) =>
      assertValidTypeForCollations(fieldPath, "object", collationsMap)
      assertValidTypeForCharVarcharCollations(fieldPath, "object", charVarcharCollationsMap)
      SqlObjectType(fields.map(parseStructField).toArray)

    // Scala/Java UDT
    case JSortedObject(
          ("class", JString(udtClass)),
          ("pyClass", _),
          ("sqlType", _),
          ("type", JString("udt"))) =>
      assertValidTypeForCharVarcharCollations(fieldPath, "udt", charVarcharCollationsMap)
      if (!SqlApiConf.get.allowCreatingUDTFromString &&
        !SqlApiConf.get.allowedDynamicUDTClasses.contains(udtClass)) {
        throw DataTypeErrors.udtClassLoadingDisabledError(
          udtClass,
          SqlApiConf.get.allowedDynamicUDTClasses)
      }
      // Defense in depth: resolve the class without initializing it and verify that it really is a
      // UserDefinedType subclass before constructing it.
      val clazz =
        try {
          SparkClassUtils.classForName[UserDefinedType[_]](udtClass, initialize = false)
        } catch {
          case e: ClassNotFoundException =>
            throw new SparkClassNotFoundException(
              errorClass = "UDT_CLASS_NOT_FOUND.WITHOUT_USER_CLASS",
              messageParameters = Map("udtClass" -> udtClass),
              cause = e)
        }
      if (!classOf[UserDefinedType[_]].isAssignableFrom(clazz)) {
        throw DataTypeErrors.udtClassNotUserDefinedTypeError(udtClass)
      }
      clazz.getConstructor().newInstance()

    // Python UDT
    case JSortedObject(
          ("pyClass", JString(pyClass)),
          ("serializedClass", JString(serialized)),
          ("sqlType", v: JValue),
          ("type", JString("udt"))) =>
      assertValidTypeForCharVarcharCollations(fieldPath, "udt", charVarcharCollationsMap)
      new PythonUserDefinedType(parseDataType(v), pyClass, serialized)

    case JSortedObject(
          ("dimension", JInt(dimension)),
          ("elementType", t: JValue),
          ("type", JString("vector"))) =>
      if (!dimension.isValidInt) {
        throw DataTypeErrors.invalidVectorDimensionError(dimension.toString)
      }
      assertValidTypeForCollations(fieldPath, "vector", collationsMap)
      assertValidTypeForCharVarcharCollations(fieldPath, "vector", charVarcharCollationsMap)
      val elementType = parseDataType(
        t,
        appendFieldToPath(fieldPath, "element"),
        collationsMap,
        charVarcharCollationsMap,
        remainingCharVarcharPaths,
        inStructField)
      VectorDataType(elementType, dimension.toInt)

    case other =>
      throw new SparkIllegalArgumentException(
        errorClass = "INVALID_JSON_DATA_TYPE",
        messageParameters = Map("invalidType" -> compact(render(other))))
  }

  private def parseStructField(json: JValue): StructField = json match {
    case JSortedObject(
          ("metadata", JObject(metadataFields)),
          ("name", JString(name)),
          ("nullable", JBool(nullable)),
          ("type", dataType: JValue)) =>
      val collationsMap = getCollationsMap(metadataFields, COLLATIONS_METADATA_KEY)
      val charVarcharCollationsMap =
        getCollationsMap(metadataFields, CHAR_VARCHAR_COLLATIONS_METADATA_KEY)
      val metadataWithoutCollations = JObject(metadataFields.filterNot { field =>
        field._1 == COLLATIONS_METADATA_KEY ||
        field._1 == CHAR_VARCHAR_COLLATIONS_METADATA_KEY
      })
      StructField(
        name,
        parseDataType(
          dataType,
          name,
          collationsMap,
          charVarcharCollationsMap,
          inStructField = true),
        nullable,
        Metadata.fromJObject(metadataWithoutCollations))
    // Support reading schema when 'metadata' is missing.
    case JSortedObject(
          ("name", JString(name)),
          ("nullable", JBool(nullable)),
          ("type", dataType: JValue)) =>
      StructField(name, parseDataType(dataType, name, Map.empty, inStructField = true), nullable)
    // Support reading schema when 'nullable' is missing.
    case JSortedObject(("name", JString(name)), ("type", dataType: JValue)) =>
      StructField(name, parseDataType(dataType, name, Map.empty, inStructField = true))
    case other =>
      throw new SparkIllegalArgumentException(
        errorClass = "INVALID_JSON_DATA_TYPE",
        messageParameters = Map("invalidType" -> compact(render(other))))
  }

  private def assertValidTypeForCollations(
      fieldPath: String,
      fieldType: String,
      collationMap: Map[String, String]): Unit = {
    val isStringType = fieldType == "string"
    if (collationMap.contains(fieldPath) && !isStringType) {
      throw new SparkIllegalArgumentException(
        errorClass = "INVALID_JSON_DATA_TYPE_FOR_COLLATIONS",
        messageParameters = Map("jsonType" -> fieldType))
    }
  }

  private def assertValidTypeForCharVarcharCollations(
      fieldPath: String,
      fieldType: String,
      collationMap: Map[String, String]): Unit = {
    val isUncollatedCharVarchar = fieldType match {
      case CHAR_TYPE(_) | VARCHAR_TYPE(_) => true
      case _ => false
    }
    if (collationMap.contains(fieldPath) && !isUncollatedCharVarchar) {
      throw new SparkIllegalArgumentException(
        errorClass = "INVALID_JSON_DATA_TYPE_FOR_COLLATIONS",
        messageParameters = Map("jsonType" -> fieldType))
    }
  }

  /**
   * Appends a field name to a given path, using a dot separator if the path is not empty.
   */
  private[sql] def appendFieldToPath(basePath: String, fieldName: String): String = {
    if (basePath.isEmpty) fieldName else s"$basePath.$fieldName"
  }

  /**
   * Returns a map of field path to collation name.
   */
  private def getCollationsMap(
      metadataFields: List[JField],
      metadataKey: String): Map[String, String] = {
    val requireCompleteMap = metadataKey == CHAR_VARCHAR_COLLATIONS_METADATA_KEY
    metadataFields.find(_._1 == metadataKey).map(_._2) match {
      case Some(JObject(fields)) =>
        val parsed = Map.newBuilder[String, String]
        fields.foreach {
          case (fieldPath, JString(collation)) =>
            collation.split("\\.", 2) match {
              case Array(provider, collationName)
                  if requireCompleteMap && (provider.isEmpty || collationName.isEmpty) =>
                throw invalidCharVarcharCollationMetadata(JString(collation))
              case Array(provider, collationName) =>
                CollationFactory.assertValidProvider(provider)
                parsed += (fieldPath -> collationName)
              case _ if requireCompleteMap =>
                throw invalidCharVarcharCollationMetadata(JString(collation))
              case _ =>
            }
          case (_, invalid) if requireCompleteMap =>
            throw invalidCharVarcharCollationMetadata(invalid)
          case _ =>
        }
        parsed.result()
      case Some(invalid) if requireCompleteMap =>
        throw invalidCharVarcharCollationMetadata(invalid)
      case _ => Map.empty
    }
  }

  private def invalidCharVarcharCollationMetadata(
      invalid: JValue): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_CHAR_VARCHAR_COLLATION_METADATA.INVALID_VALUE",
      messageParameters = Map("value" -> compact(render(invalid))))
  }

  private def stringTypeWithCollation(typeName: String, collationName: String): StringType = {
    typeName match {
      case CHAR_TYPE(length) =>
        CharType(parseIntTypeParameterFromJson(length, "length", "CHAR"), collationName)
      case VARCHAR_TYPE(length) =>
        VarcharType(parseIntTypeParameterFromJson(length, "length", "VARCHAR"), collationName)
      case _ => StringType(CollationFactory.collationNameToId(collationName))
    }
  }

  protected[types] def buildFormattedString(
      dataType: DataType,
      prefix: String,
      stringConcat: StringConcat,
      maxDepth: Int): Unit = {
    dataType match {
      case array: ArrayType =>
        array.buildFormattedString(prefix, stringConcat, maxDepth - 1)
      case struct: StructType =>
        struct.buildFormattedString(prefix, stringConcat, maxDepth - 1)
      case SqlObjectType(fields) =>
        fields.foreach(_.buildFormattedString(prefix, stringConcat, maxDepth - 1))
      case map: MapType =>
        map.buildFormattedString(prefix, stringConcat, maxDepth - 1)
      case _ =>
    }
  }

  /**
   * Compares two types, ignoring compatible nullability of ArrayType, MapType, StructType.
   *
   * Compatible nullability is defined as follows:
   *   - If `from` and `to` are ArrayTypes, `from` has a compatible nullability with `to` if and
   *     only if `to.containsNull` is true, or both of `from.containsNull` and `to.containsNull`
   *     are false.
   *   - If `from` and `to` are MapTypes, `from` has a compatible nullability with `to` if and
   *     only if `to.valueContainsNull` is true, or both of `from.valueContainsNull` and
   *     `to.valueContainsNull` are false.
   *   - If `from` and `to` are StructTypes, `from` has a compatible nullability with `to` if and
   *     only if for all every pair of fields, `to.nullable` is true, or both of
   *     `fromField.nullable` and `toField.nullable` are false.
   */
  private[sql] def equalsIgnoreCompatibleNullability(from: DataType, to: DataType): Boolean = {
    equalsIgnoreCompatibleNullability(from, to, ignoreName = false)
  }

  /**
   * Compares two types, ignoring compatible nullability of ArrayType, MapType, StructType, and
   * also the field name. It compares based on the position.
   *
   * Compatible nullability is defined as follows:
   *   - If `from` and `to` are ArrayTypes, `from` has a compatible nullability with `to` if and
   *     only if `to.containsNull` is true, or both of `from.containsNull` and `to.containsNull`
   *     are false.
   *   - If `from` and `to` are MapTypes, `from` has a compatible nullability with `to` if and
   *     only if `to.valueContainsNull` is true, or both of `from.valueContainsNull` and
   *     `to.valueContainsNull` are false.
   *   - If `from` and `to` are StructTypes, `from` has a compatible nullability with `to` if and
   *     only if for all every pair of fields, `to.nullable` is true, or both of
   *     `fromField.nullable` and `toField.nullable` are false.
   */
  private[sql] def equalsIgnoreNameAndCompatibleNullability(
      from: DataType,
      to: DataType): Boolean = {
    equalsIgnoreCompatibleNullability(from, to, ignoreName = true)
  }

  private def equalsIgnoreCompatibleNullability(
      from: DataType,
      to: DataType,
      ignoreName: Boolean = false): Boolean = {
    (from, to) match {
      case (ArrayType(fromElement, fn), ArrayType(toElement, tn)) =>
        (tn || !fn) && equalsIgnoreCompatibleNullability(fromElement, toElement, ignoreName)

      case (MapType(fromKey, fromValue, fn), MapType(toKey, toValue, tn)) =>
        (tn || !fn) &&
        equalsIgnoreCompatibleNullability(fromKey, toKey, ignoreName) &&
        equalsIgnoreCompatibleNullability(fromValue, toValue, ignoreName)

      case (StructType(fromFields), StructType(toFields)) =>
        fromFields.length == toFields.length &&
        fromFields.zip(toFields).forall { case (fromField, toField) =>
          (ignoreName || fromField.name == toField.name) &&
          (toField.nullable || !fromField.nullable) &&
          equalsIgnoreCompatibleNullability(fromField.dataType, toField.dataType, ignoreName)
        }

      case (from: SqlObjectType, to: SqlObjectType) => equalsIgnoreFieldMetadata(from, to)

      case (fromDataType, toDataType) => fromDataType == toDataType
    }
  }

  /**
   * Compares two data types, ignoring compatible collation of StringType. If `checkComplexTypes`
   * is true, it will also ignore collations for nested types.
   */
  private[sql] def equalsIgnoreCompatibleCollation(
      from: DataType,
      to: DataType,
      checkComplexTypes: Boolean = true): Boolean = {
    def transform: PartialFunction[DataType, DataType] = {
      case dt @ (_: CharType | _: VarcharType) => dt
      case _: StringType => StringType
      // SPARK-53330 (see below)
      case _: DayTimeIntervalType => DayTimeIntervalType.DEFAULT
    }

    if (checkComplexTypes) {
      from.transformRecursively(transform) == to.transformRecursively(transform)
    } else {
      (from, to) match {
        case (a: StringType, b: StringType) => a.constraint == b.constraint
        // SPARK-53330: Arrow serialization always returns DayTimeIntervalType(0, 3)
        // as it has the maximum range, we can always assume that we can match
        // with the target type.
        case (x: DayTimeIntervalType, y: DayTimeIntervalType) => true

        case (fromDataType, toDataType) => fromDataType == toDataType
      }
    }
  }

  private[sql] def equalsIgnoreCompatibleCollation(
      from: Seq[DataType],
      to: Seq[DataType]): Boolean = {
    from.length == to.length &&
    from.zip(to).forall { case (fromDataType, toDataType) =>
      equalsIgnoreCompatibleCollation(fromDataType, toDataType)
    }
  }

  /** Returns `dataType` without the metadata of the fields of its STRUCTs and OBJECTs. */
  private[sql] def withoutFieldMetadata(dataType: DataType): DataType = {
    def clean(fields: Array[StructField]): Array[StructField] =
      fields.map(f => StructField(f.name, withoutFieldMetadata(f.dataType), f.nullable))
    dataType.transformRecursively {
      case StructType(fields) => StructType(clean(fields))
      case SqlObjectType(fields) => SqlObjectType(clean(fields))
    }
  }

  /**
   * Compares two types, ignoring only the metadata of fields. This is how OBJECT types are
   * compared: the names, order, types and nullability of their attributes must be equal, but not
   * the metadata, such as a column comment, which an attribute takes from its value and which can
   * change when the optimizer rewrites that value.
   */
  private[sql] def equalsIgnoreFieldMetadata(left: DataType, right: DataType): Boolean =
    left == right || withoutFieldMetadata(left) == withoutFieldMetadata(right)

  /**
   * Returns true if the two data types share the same "shape", i.e. the types are the same, but
   * the field names don't need to be the same.
   *
   * @param ignoreNullability
   *   whether to ignore nullability when comparing the types
   */
  def equalsStructurally(
      from: DataType,
      to: DataType,
      ignoreNullability: Boolean = false): Boolean = {
    (from, to) match {
      case (left: ArrayType, right: ArrayType) =>
        equalsStructurally(left.elementType, right.elementType, ignoreNullability) &&
        (ignoreNullability || left.containsNull == right.containsNull)

      case (left: MapType, right: MapType) =>
        equalsStructurally(left.keyType, right.keyType, ignoreNullability) &&
        equalsStructurally(left.valueType, right.valueType, ignoreNullability) &&
        (ignoreNullability || left.valueContainsNull == right.valueContainsNull)

      case (StructType(fromFields), StructType(toFields)) =>
        fromFields.length == toFields.length &&
        fromFields
          .zip(toFields)
          .forall { case (l, r) =>
            equalsStructurally(l.dataType, r.dataType, ignoreNullability) &&
            (ignoreNullability || l.nullable == r.nullable)
          }

      case (left: SqlObjectType, right: SqlObjectType) =>
        equalsIgnoreFieldMetadata(left, right)

      case (fromDataType, toDataType) => fromDataType == toDataType
    }
  }

  /**
   * Returns true if the two data types have the same field names in order recursively.
   */
  def equalsStructurallyByName(
      from: DataType,
      to: DataType,
      resolver: SqlApiAnalysis.Resolver): Boolean = {
    (from, to) match {
      case (left: ArrayType, right: ArrayType) =>
        equalsStructurallyByName(left.elementType, right.elementType, resolver)

      case (left: MapType, right: MapType) =>
        equalsStructurallyByName(left.keyType, right.keyType, resolver) &&
        equalsStructurallyByName(left.valueType, right.valueType, resolver)

      case (StructType(fromFields), StructType(toFields)) =>
        fromFields.length == toFields.length &&
        fromFields
          .zip(toFields)
          .forall { case (l, r) =>
            resolver(l.name, r.name) && equalsStructurallyByName(l.dataType, r.dataType, resolver)
          }

      case _ => true
    }
  }

  /**
   * Compares two types, ignoring nullability of ArrayType, MapType, StructType.
   */
  def equalsIgnoreNullability(left: DataType, right: DataType): Boolean = {
    (left, right) match {
      case (ArrayType(leftElementType, _), ArrayType(rightElementType, _)) =>
        equalsIgnoreNullability(leftElementType, rightElementType)
      case (MapType(leftKeyType, leftValueType, _), MapType(rightKeyType, rightValueType, _)) =>
        equalsIgnoreNullability(leftKeyType, rightKeyType) &&
        equalsIgnoreNullability(leftValueType, rightValueType)
      case (StructType(leftFields), StructType(rightFields)) =>
        leftFields.length == rightFields.length &&
        leftFields.zip(rightFields).forall { case (l, r) =>
          l.name == r.name && equalsIgnoreNullability(l.dataType, r.dataType)
        }
      case (l: SqlObjectType, r: SqlObjectType) => equalsIgnoreFieldMetadata(l, r)
      case (l, r) => l == r
    }
  }

  /**
   * Compares two types, ignoring nullability of ArrayType, MapType, StructType, and ignoring case
   * sensitivity of field names in StructType.
   */
  def equalsIgnoreCaseAndNullability(from: DataType, to: DataType): Boolean = {
    (from, to) match {
      case (ArrayType(fromElement, _), ArrayType(toElement, _)) =>
        equalsIgnoreCaseAndNullability(fromElement, toElement)

      case (MapType(fromKey, fromValue, _), MapType(toKey, toValue, _)) =>
        equalsIgnoreCaseAndNullability(fromKey, toKey) &&
        equalsIgnoreCaseAndNullability(fromValue, toValue)

      case (StructType(fromFields), StructType(toFields)) =>
        fromFields.length == toFields.length &&
        fromFields.zip(toFields).forall { case (l, r) =>
          l.name.equalsIgnoreCase(r.name) &&
          equalsIgnoreCaseAndNullability(l.dataType, r.dataType)
        }

      case (l: SqlObjectType, r: SqlObjectType) => equalsIgnoreFieldMetadata(l, r)

      case (fromDataType, toDataType) => fromDataType == toDataType
    }
  }
}
