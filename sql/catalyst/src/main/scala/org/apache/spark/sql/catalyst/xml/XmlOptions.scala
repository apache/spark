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
package org.apache.spark.sql.catalyst.xml

import java.nio.charset.StandardCharsets
import java.time.ZoneId
import java.util.Locale
import javax.xml.stream.XMLInputFactory

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.{DataSourceOptions, FileSourceOptions}
import org.apache.spark.sql.catalyst.util.{CaseInsensitiveMap, CompressionCodecs, DateFormatter, DateTimeUtils, ParseMode, PermissiveMode, TimeFormatter, TypeUtils}
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryExecutionErrors}
import org.apache.spark.sql.internal.{LegacyBehaviorPolicy, SQLConf}
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StructField, StructType, UserDefinedType, UuidType}

/**
 * Options for the XML data source.
 */
class XmlOptions(
    val parameters: CaseInsensitiveMap[String],
    private val defaultTimeZoneId: String,
    private val defaultColumnNameOfCorruptRecord: String,
    private val rowTagRequired: Boolean,
    // Set internally (e.g. by `from_xml` with a Variant schema) to parse each record as a
    // root Variant value. Not a user-facing option.
    val rootVariantType: Boolean)
  extends FileSourceOptions(parameters) with Logging {

  import XmlOptions._

  def this(
      parameters: Map[String, String] = Map.empty,
      defaultTimeZoneId: String = SQLConf.get.sessionLocalTimeZone,
      defaultColumnNameOfCorruptRecord: String = SQLConf.get.columnNameOfCorruptRecord,
      rowTagRequired: Boolean = false,
      rootVariantType: Boolean = false) = {
    this(
      CaseInsensitiveMap(parameters),
      defaultTimeZoneId,
      defaultColumnNameOfCorruptRecord,
      rowTagRequired,
      rootVariantType)
  }


  override def equals(obj: Any): Boolean = obj match {
    case other: XmlOptions =>
      (parameters == null && other.parameters == null ||
      parameters != null && parameters == other.parameters) &&
      defaultTimeZoneId == other.defaultTimeZoneId &&
      defaultColumnNameOfCorruptRecord == other.defaultColumnNameOfCorruptRecord &&
      rowTagRequired == other.rowTagRequired &&
      rootVariantType == other.rootVariantType
    case _ => false
  }

  override def hashCode(): Int = {
    var result = Option(parameters).map(_.hashCode()).getOrElse(0)
    result = 31 * result + defaultTimeZoneId.hashCode()
    result = 31 * result + defaultColumnNameOfCorruptRecord.hashCode()
    result = 31 * result + (if (rowTagRequired) 1 else 0)
    result = 31 * result + (if (rootVariantType) 1 else 0)
    result
  }

  private def getBool(paramName: String, default: Boolean = false): Boolean = {
    val paramValue = parameters.get(paramName)
    paramValue match {
      case None => default
      case Some(null) => default
      case Some(value) => value.toLowerCase(Locale.ROOT) match {
        case "true" => true
        case "false" => false
        case _ => throw QueryExecutionErrors.paramIsNotBooleanValueError(paramName)
      }
    }
  }

  val compressionCodec = parameters.get(COMPRESSION).map(CompressionCodecs.getCodecClassName)
  val rowTagOpt = parameters.get(XmlOptions.ROW_TAG).map(_.trim)

  if (rowTagRequired && rowTagOpt.isEmpty) {
    throw QueryCompilationErrors.xmlRowTagRequiredError(XmlOptions.ROW_TAG)
  }

  val rowTag = rowTagOpt.getOrElse(XmlOptions.DEFAULT_ROW_TAG)
  require(rowTag.nonEmpty, s"'$ROW_TAG' option should not be an empty string.")
  require(!rowTag.startsWith("<") && !rowTag.endsWith(">"),
          s"'$ROW_TAG' should not include angle brackets")
  val rootTag = parameters.getOrElse(ROOT_TAG, XmlOptions.DEFAULT_ROOT_TAG)
  require(!rootTag.startsWith("<") && !rootTag.endsWith(">"),
          s"'$ROOT_TAG' should not include angle brackets")
  val declaration = parameters.getOrElse(DECLARATION, XmlOptions.DEFAULT_DECLARATION)
  require(!declaration.startsWith("<") && !declaration.endsWith(">"),
          s"'$DECLARATION' should not include angle brackets")
  val arrayElementName = parameters.getOrElse(ARRAY_ELEMENT_NAME,
    XmlOptions.DEFAULT_ARRAY_ELEMENT_NAME)
  val samplingRatio = parameters.get(SAMPLING_RATIO).map(_.toDouble).getOrElse(1.0)
  require(samplingRatio > 0, s"$SAMPLING_RATIO ($samplingRatio) should be greater than 0")
  val excludeAttributeFlag = getBool(EXCLUDE_ATTRIBUTE, false)
  val attributePrefix =
    parameters.getOrElse(ATTRIBUTE_PREFIX, XmlOptions.DEFAULT_ATTRIBUTE_PREFIX)
  val valueTag = parameters.getOrElse(VALUE_TAG, XmlOptions.DEFAULT_VALUE_TAG)
  require(valueTag.nonEmpty, s"'$VALUE_TAG' option should not be empty string.")
  require(valueTag != attributePrefix,
    s"'$VALUE_TAG' and '$ATTRIBUTE_PREFIX' options should not be the same.")
  val nullValue = parameters.getOrElse(NULL_VALUE, XmlOptions.DEFAULT_NULL_VALUE)
  val columnNameOfCorruptRecord =
    parameters.getOrElse(COLUMN_NAME_OF_CORRUPT_RECORD, defaultColumnNameOfCorruptRecord)
  val ignoreSurroundingSpaces = getBool(IGNORE_SURROUNDING_SPACES, true)
  val parseMode = ParseMode.fromString(parameters.getOrElse(MODE, PermissiveMode.name))
  val inferSchema = getBool(INFER_SCHEMA, true)
  val rowValidationXSDPath = parameters.get(ROW_VALIDATION_XSD_PATH).orNull
  val wildcardColName =
    parameters.getOrElse(WILDCARD_COL_NAME, XmlOptions.DEFAULT_WILDCARD_COL_NAME)
  val ignoreNamespace = getBool(IGNORE_NAMESPACE, false)
  val prefersDecimal =
    parameters.get(PREFERS_DECIMAL).map(_.toBoolean).getOrElse(false)
  // setting indent to "" disables indentation in the generated XML.
  // Each row will be written in a new line.
  val indent = parameters.getOrElse(INDENT, DEFAULT_INDENT)
  val validateName = getBool(VALIDATE_NAME, true)

  /**
   * Infer columns with all valid date entries as date type (otherwise inferred as string or
   * timestamp type) if schema inference is enabled.
   *
   * Enabled by default.
   *
   * Not compatible with legacyTimeParserPolicy == LEGACY since legacy date parser will accept
   * extra trailing characters. Thus, disabled when legacyTimeParserPolicy == LEGACY
   */
  val preferDate = {
    if (SQLConf.get.legacyTimeParserPolicy == LegacyBehaviorPolicy.LEGACY) {
      false
    } else {
      getBool(PREFER_DATE, true)
    }
  }

  val dateFormatOption: Option[String] = parameters.get(DATE_FORMAT)
  // Provide a default value for dateFormatInRead when preferDate. This ensures that the
  // Iso8601DateFormatter (with strict date parsing) is used for date inference
  val dateFormatInRead: Option[String] =
  if (preferDate) {
    Option(dateFormatOption.getOrElse(DateFormatter.defaultPattern))
  } else {
    dateFormatOption
  }
  val dateFormatInWrite: String = parameters.getOrElse(DATE_FORMAT, DateFormatter.defaultPattern)


  val timestampFormatInRead: Option[String] =
    if (SQLConf.get.legacyTimeParserPolicy == LegacyBehaviorPolicy.LEGACY) {
      Some(parameters.getOrElse(TIMESTAMP_FORMAT,
        s"${DateFormatter.defaultPattern}'T'HH:mm:ss.SSSXXX"))
    } else {
      parameters.get(TIMESTAMP_FORMAT)
    }
  val timestampFormatInWrite: String =
    parameters.getOrElse(TIMESTAMP_FORMAT, commonTimestampFormat)

  val timestampNTZFormatInRead: Option[String] = parameters.get(TIMESTAMP_NTZ_FORMAT)
  val timestampNTZFormatInWrite: String =
    parameters.getOrElse(TIMESTAMP_NTZ_FORMAT, s"${DateFormatter.defaultPattern}'T'HH:mm:ss[.SSS]")

  val timeFormatInRead: Option[String] = parameters.get(TIME_FORMAT)
  val timeFormatInWrite: String = parameters.getOrElse(TIME_FORMAT, TimeFormatter.defaultPattern)

  val timezone = parameters.get("timezone")

  val zoneId: ZoneId = DateTimeUtils.getZoneId(
    parameters.getOrElse(DateTimeUtils.TIMEZONE_OPTION,
      parameters.getOrElse(TIME_ZONE, defaultTimeZoneId)))

  // A language tag in IETF BCP 47 format
  val locale: Locale = parameters.get(LOCALE).map(Locale.forLanguageTag).getOrElse(Locale.US)

  val multiLine = parameters.get(MULTI_LINE).map(_.toBoolean).getOrElse(true)
  val charset = parameters.getOrElse(ENCODING,
    parameters.getOrElse(CHARSET, XmlOptions.DEFAULT_CHARSET))

  // This option takes in a column name and specifies that the entire XML record should be stored
  // as a single VARIANT type column in the table with the given column name.
  // E.g. spark.read.format("xml").option("singleVariantColumn", "colName")
  val singleVariantColumn = parameters.get(SINGLE_VARIANT_COLUMN)

  // The value of the `variantPrimitivesAsString` option, or None if the user did not set it.
  val variantPrimitivesAsStringOpt: Option[Boolean] =
    parameters.get(VARIANT_PRIMITIVES_AS_STRING).flatMap(Option(_))
      .map(_ => getBool(VARIANT_PRIMITIVES_AS_STRING))

  // When true, XML text, attribute and value tag values read into a VARIANT are stored as strings
  // instead of a type inferred from their text. See
  // `DataSourceOptions.VARIANT_PRIMITIVES_AS_STRING`. When the option is not set, it falls back to
  // the deprecated `spark.sql.xml.variant.respectInferSchema` SQL conf, which keeps values as
  // strings only together with `inferSchema=false`.
  val variantPrimitivesAsString: Boolean = variantPrimitivesAsStringOpt.getOrElse(
    !inferSchema && SQLConf.get.xmlVariantRespectInferSchema)

  // When set to true, use the legacy XML parser for parsing XML files.
  // Compared to the default parser, the legacy parser has less stringent validation checks for
  // malformed content, but it's less memory-efficient
  val useLegacyXMLParser: Boolean = parameters.get(USE_LEGACY_XML_PARSER).map(_.toBoolean)
    .getOrElse(SQLConf.get.getConf(SQLConf.LEGACY_XML_PARSER_ENABLED))

  def buildXmlFactory(): XMLInputFactory = {
    XMLInputFactory.newInstance()
  }

  // Attribute values are scalar. Map keys are supplied by the rows and may themselves
  // name attributes. Repeated keys also cannot distinguish an array from duplicate keys.
  private[sql] def unsupportedUuidField(schema: StructType): Option[StructField] = {
    def unsupported(dt: DataType): Boolean = dt match {
      case st: StructType => st.exists(invalidField)
      case ArrayType(element, _) => unsupported(element)
      case MapType(_, value, _) => complexUuid(value)
      case u: UserDefinedType[_] => unsupported(u.sqlType)
      case _ => false
    }

    def complexUuid(dt: DataType): Boolean =
      UserDefinedType.sqlType(dt) != UuidType && TypeUtils.containsUuid(dt)

    def invalidField(f: StructField): Boolean = {
      val isAttribute = f.name.startsWith(attributePrefix) && f.name != valueTag
      (isAttribute && complexUuid(f.dataType)) || unsupported(f.dataType)
    }

    if (TypeUtils.containsUuid(schema)) schema.find(invalidField) else None
  }

  private[sql] def checkUuidFields(schema: StructType): Unit = {
    unsupportedUuidField(schema).foreach { field =>
      throw QueryCompilationErrors.dataTypeUnsupportedByDataSourceError("XML", field)
    }
  }
}

object XmlOptions extends DataSourceOptions {
  val DEFAULT_ATTRIBUTE_PREFIX = "_"
  val DEFAULT_VALUE_TAG = "_VALUE"
  val DEFAULT_ROW_TAG = "ROW"
  val DEFAULT_ROOT_TAG = "ROWS"
  val DEFAULT_DECLARATION = "version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\""
  val DEFAULT_ARRAY_ELEMENT_NAME = "item"
  val DEFAULT_CHARSET: String = StandardCharsets.UTF_8.name
  val DEFAULT_NULL_VALUE: String = null
  val DEFAULT_WILDCARD_COL_NAME = "xs_any"
  val DEFAULT_INDENT = "    "
  val ROW_TAG = newOption("rowTag")
  val ROOT_TAG = newOption("rootTag")
  val DECLARATION = newOption("declaration")
  val ARRAY_ELEMENT_NAME = newOption("arrayElementName")
  val EXCLUDE_ATTRIBUTE = newOption("excludeAttribute")
  val ATTRIBUTE_PREFIX = newOption("attributePrefix")
  val VALUE_TAG = newOption("valueTag")
  val NULL_VALUE = newOption("nullValue")
  val IGNORE_SURROUNDING_SPACES = newOption("ignoreSurroundingSpaces")
  val ROW_VALIDATION_XSD_PATH = newOption("rowValidationXSDPath")
  val WILDCARD_COL_NAME = newOption("wildcardColName")
  val IGNORE_NAMESPACE = newOption("ignoreNamespace")
  val INFER_SCHEMA = newOption("inferSchema")
  val PREFER_DATE = newOption("preferDate")
  val MODE = newOption("mode")
  val LOCALE = newOption("locale")
  val COMPRESSION = newOption("compression")
  val DECOMPRESSION = newOption(DataSourceOptions.DECOMPRESSION)
  val MULTI_LINE = newOption("multiLine")
  val SAMPLING_RATIO = newOption("samplingRatio")
  val COLUMN_NAME_OF_CORRUPT_RECORD = newOption(DataSourceOptions.COLUMN_NAME_OF_CORRUPT_RECORD)
  val DATE_FORMAT = newOption("dateFormat")
  val TIMESTAMP_FORMAT = newOption("timestampFormat")
  val TIMESTAMP_NTZ_FORMAT = newOption("timestampNTZFormat")
  val TIME_FORMAT = newOption("timeFormat")
  val TIME_ZONE = newOption("timeZone")
  val INDENT = newOption("indent")
  val PREFERS_DECIMAL = newOption("prefersDecimal")
  val VALIDATE_NAME = newOption("validateName")
  val SINGLE_VARIANT_COLUMN = newOption("singleVariantColumn")
  val VARIANT_PRIMITIVES_AS_STRING = newOption(DataSourceOptions.VARIANT_PRIMITIVES_AS_STRING)
  val USE_LEGACY_XML_PARSER = newOption("useLegacyXMLParser")
  // Options with alternative
  val ENCODING = "encoding"
  val CHARSET = "charset"
  newOption(ENCODING, CHARSET)

  def apply(parameters: Map[String, String]): XmlOptions =
    new XmlOptions(parameters)

  def apply(): XmlOptions =
    new XmlOptions(Map.empty)
}
