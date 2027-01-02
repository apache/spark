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
package org.apache.spark.sql.errors

import java.util.Locale

import org.apache.spark.{QueryContext, SparkArithmeticException, SparkException, SparkIllegalArgumentException, SparkNumberFormatException, SparkRuntimeException, SparkUnsupportedOperationException}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.trees.{CurrentOrigin, Origin}
import org.apache.spark.sql.catalyst.util.QuotingUtils
import org.apache.spark.sql.catalyst.util.QuotingUtils.toSQLSchema
import org.apache.spark.sql.internal.SqlApiConf
import org.apache.spark.sql.types.{DataType, Decimal, StringType, VectorDataType}
import org.apache.spark.unsafe.types.UTF8String

/**
 * Object for grouping error messages from (most) exceptions thrown during query execution. This
 * does not include exceptions thrown during the eager execution of commands, which are grouped
 * into [[CompilationErrors]].
 */
private[sql] object DataTypeErrors extends DataTypeErrorsBase {
  def unsupportedOperationExceptionError(): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException("_LEGACY_ERROR_TEMP_2225")
  }

  def decimalPrecisionExceedsMaxPrecisionError(
      precision: Int,
      maxPrecision: Int): SparkArithmeticException = {
    decimalPrecisionExceedsMaxPrecisionError(precision.toString, maxPrecision)
  }

  def decimalPrecisionExceedsMaxPrecisionError(
      precision: String,
      maxPrecision: Int): SparkArithmeticException = {
    new SparkArithmeticException(
      errorClass = "DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION",
      messageParameters = Map("precision" -> precision, "maxPrecision" -> maxPrecision.toString),
      context = Array.empty,
      summary = "")
  }

  def unsupportedRoundingMode(roundMode: BigDecimal.RoundingMode.Value): SparkException = {
    SparkException.internalError(s"Not supported rounding mode: ${roundMode.toString}.")
  }

  def outOfDecimalTypeRangeError(str: UTF8String): SparkArithmeticException = {
    new SparkArithmeticException(
      errorClass = "NUMERIC_OUT_OF_SUPPORTED_RANGE",
      messageParameters = Map("value" -> str.toString),
      context = Array.empty,
      summary = "")
  }

  def unsupportedJavaTypeError(clazz: Class[_]): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "_LEGACY_ERROR_TEMP_2121",
      messageParameters = Map("clazz" -> clazz.toString()))
  }

  def nullLiteralsCannotBeCastedError(name: String): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "_LEGACY_ERROR_TEMP_2226",
      messageParameters = Map("name" -> name))
  }

  def notUserDefinedTypeError(name: String, userClass: String): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2227",
      messageParameters = Map("name" -> name, "userClass" -> userClass),
      cause = null)
  }

  def cannotLoadUserDefinedTypeError(name: String, userClass: String): Throwable = {
    new SparkException(
      errorClass = "UDT_CLASS_NOT_FOUND.FOR_USER_CLASS",
      messageParameters = Map("udtClass" -> name, "userClass" -> userClass),
      cause = null)
  }

  def udtClassLoadingDisabledError(udtClass: String, allowed: Seq[String]): Throwable = {
    new SparkException(
      errorClass = "UDT_CLASS_LOADING_DISABLED",
      messageParameters =
        Map("udtClass" -> udtClass, "allowed" -> allowed.map(toSQLValue).mkString(", ")),
      cause = null)
  }

  def udtClassNotUserDefinedTypeError(udtClass: String): Throwable = {
    new SparkException(
      errorClass = "UDT_CLASS_NOT_USER_DEFINED_TYPE",
      messageParameters = Map("udtClass" -> udtClass),
      cause = null)
  }

  def unsupportedArrayTypeError(clazz: Class[_]): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "_LEGACY_ERROR_TEMP_2120",
      messageParameters = Map("clazz" -> clazz.toString()))
  }

  def schemaFailToParseError(schema: String, e: Throwable): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_SCHEMA.PARSE_ERROR",
      messageParameters = Map("inputSchema" -> toSQLSchema(schema), "reason" -> e.getMessage),
      cause = Some(e))
  }

  def invalidDayTimeIntervalType(startFieldName: String, endFieldName: String): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_INTERVAL_TYPE_FIELDS.START_FIELD_AFTER_END_FIELD",
      messageParameters = Map(
        "startField" -> startFieldName.toUpperCase(Locale.ROOT),
        "endField" -> endFieldName.toUpperCase(Locale.ROOT)))
  }

  def invalidDayTimeField(field: Byte, supportedIds: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_INTERVAL_TYPE_FIELDS.DAY_TIME_FIELD_ID",
      messageParameters =
        Map("field" -> field.toString, "supportedIds" -> supportedIds.mkString(", ")))
  }

  def invalidYearMonthField(field: Byte, supportedIds: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_INTERVAL_TYPE_FIELDS.YEAR_MONTH_FIELD_ID",
      messageParameters =
        Map("field" -> field.toString, "supportedIds" -> supportedIds.mkString(", ")))
  }

  def decimalCannotGreaterThanPrecisionError(scale: Int, precision: Int): Throwable = {
    new AnalysisException(
      errorClass = "DECIMAL_SCALE_EXCEEDS_PRECISION",
      messageParameters = Map("scale" -> scale.toString, "precision" -> precision.toString))
  }

  def negativeScaleNotAllowedError(scale: Int): Throwable = {
    val sqlConf = QuotingUtils.toSQLConf("spark.sql.legacy.allowNegativeScaleOfDecimal")
    new AnalysisException(
      errorClass = "NEGATIVE_SCALE_DISALLOWED",
      messageParameters = Map("scale" -> toSQLValue(scale), "sqlConf" -> sqlConf))
  }

  def attributeNameSyntaxError(name: String): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_ATTRIBUTE_NAME_SYNTAX",
      messageParameters = Map("name" -> name))
  }

  def cannotMergeIncompatibleDataTypesError(left: DataType, right: DataType): Throwable = {
    new SparkException(
      errorClass = "CANNOT_MERGE_INCOMPATIBLE_DATA_TYPE",
      messageParameters = Map("left" -> toSQLType(left), "right" -> toSQLType(right)),
      cause = null)
  }

  def cannotMergeDecimalTypesWithIncompatibleScaleError(
      leftScale: Int,
      rightScale: Int): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2124",
      messageParameters =
        Map("leftScale" -> leftScale.toString(), "rightScale" -> rightScale.toString()),
      cause = null)
  }

  def dataTypeUnsupportedError(dataType: String, failure: String): Throwable = {
    new SparkIllegalArgumentException(
      errorClass = "UNSUPPORTED_DATATYPE",
      messageParameters = Map("typeName" -> (dataType + failure)))
  }

  def invalidFieldName(fieldName: Seq[String], path: Seq[String], context: Origin): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_FIELD_NAME",
      messageParameters = Map("fieldName" -> toSQLId(fieldName), "path" -> toSQLId(path)),
      origin = context)
  }

  def unscaledValueTooLargeForPrecisionError(
      value: Decimal,
      decimalPrecision: Int,
      decimalScale: Int,
      context: QueryContext = null): ArithmeticException = {
    numericValueOutOfRange(value, decimalPrecision, decimalScale, context)
  }

  def cannotChangeDecimalPrecisionError(
      value: Decimal,
      decimalPrecision: Int,
      decimalScale: Int,
      context: QueryContext = null): ArithmeticException = {
    numericValueOutOfRange(value, decimalPrecision, decimalScale, context)
  }

  // A decimal whose scale is below -MAX_PLAIN_STRING_TRAILING_ZEROS (that is, with more than
  // this many zeros implied by a negative scale) is rendered in scientific notation in error
  // messages instead of plain notation.
  private val MAX_PLAIN_STRING_TRAILING_ZEROS = 1000

  private def numericValueOutOfRange(
      value: Decimal,
      decimalPrecision: Int,
      decimalScale: Int,
      context: QueryContext): ArithmeticException = {
    // A huge negative scale (legacy mode only) makes the plain string too long to build,
    // e.g. for 1E+2147483647.
    val valueString =
      if (value.scale < -MAX_PLAIN_STRING_TRAILING_ZEROS) value.toString else value.toPlainString
    new SparkArithmeticException(
      errorClass = "NUMERIC_VALUE_OUT_OF_RANGE.DEFAULT",
      messageParameters = Map(
        "value" -> valueString,
        "precision" -> decimalPrecision.toString,
        "scale" -> decimalScale.toString),
      context = getQueryContext(context),
      summary = getSummary(context))
  }

  def invalidInputInCastToNumberError(
      to: DataType,
      s: UTF8String,
      context: QueryContext): SparkNumberFormatException = {
    val convertedValueStr = "'" + s.toString.replace("\\", "\\\\").replace("'", "\\'") + "'"
    new SparkNumberFormatException(
      errorClass = "CAST_INVALID_INPUT",
      messageParameters = Map(
        "expression" -> convertedValueStr,
        "sourceType" -> toSQLType(StringType),
        "targetType" -> toSQLType(to),
        "ansiConfig" -> toSQLConf("spark.sql.ansi.enabled")),
      context = getQueryContext(context),
      summary = getSummary(context))
  }

  def ambiguousColumnOrFieldError(
      name: Seq[String],
      numMatches: Int,
      context: Origin): Throwable = {
    new AnalysisException(
      errorClass = "AMBIGUOUS_COLUMN_OR_FIELD",
      messageParameters = Map("name" -> toSQLId(name), "n" -> numMatches.toString),
      origin = context)
  }

  def castingCauseOverflowError(t: String, from: DataType, to: DataType): ArithmeticException = {
    new SparkArithmeticException(
      errorClass = "CAST_OVERFLOW",
      messageParameters = Map(
        "value" -> t,
        "sourceType" -> toSQLType(from),
        "targetType" -> toSQLType(to),
        "ansiConfig" -> toSQLConf("spark.sql.ansi.enabled")),
      context = Array.empty,
      summary = "")
  }

  def failedParsingStructTypeError(raw: String): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "FAILED_PARSE_STRUCT_TYPE",
      messageParameters = Map("raw" -> s"'$raw'"))
  }

  def fieldIndexOnRowWithoutSchemaError(fieldName: String): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "UNSUPPORTED_CALL.FIELD_INDEX",
      messageParameters = Map(
        "methodName" -> "fieldIndex",
        "className" -> "Row",
        "fieldName" -> toSQLId(fieldName)))
  }

  def valueIsNullError(index: Int): Throwable = {
    new SparkRuntimeException(
      errorClass = "ROW_VALUE_IS_NULL",
      messageParameters = Map("index" -> index.toString),
      cause = null)
  }

  def charOrVarcharTypeAsStringUnsupportedError(): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_CHAR_OR_VARCHAR_AS_STRING",
      messageParameters = Map.empty)
  }

  def userSpecifiedSchemaUnsupportedError(operation: String): Throwable = {
    new AnalysisException(
      errorClass = "USER_SPECIFIED_SCHEMA_NOT_SUPPORTED",
      messageParameters = Map("operation" -> operation))
  }

  def unsupportedTimePrecisionError(precision: Int): Throwable = {
    unsupportedTimePrecisionError(precision.toString)
  }

  def unsupportedTimePrecisionError(precision: String): Throwable = {
    new SparkException(
      errorClass = "UNSUPPORTED_TIME_PRECISION",
      messageParameters = Map("precision" -> precision),
      cause = null)
  }

  // Raised when an integer type parameter (CHAR/VARCHAR length or DECIMAL scale) is a well-formed
  // digit sequence outside the range of a 32-bit integer. The grammar accepts an unbounded run of
  // digits, so this guards the parameter conversion and surfaces a proper error instead of a raw
  // `NumberFormatException`. DECIMAL precision and TIME precision reuse their own dedicated errors;
  // GEOMETRY/GEOGRAPHY SRID reuses `ST_INVALID_SRID_VALUE`.
  def datatypeParameterValueOutOfRangeError(
      parameter: String,
      value: String,
      typeName: String): Throwable = {
    new SparkException(
      errorClass = "DATATYPE_PARAMETER_VALUE_OUT_OF_RANGE",
      messageParameters = Map("parameter" -> parameter, "value" -> value, "type" -> typeName),
      cause = null)
  }

  def vectorTypeNotEnabledError(): SparkException = {
    new SparkException(
      errorClass = "FEATURE_NOT_ENABLED",
      messageParameters = Map(
        "featureName" -> "VECTOR data type",
        "configKey" -> "spark.sql.vectorType.enabled",
        "configValue" -> "true"),
      cause = null)
  }

  def invalidVectorDimensionError(dimension: String): SparkIllegalArgumentException = {
    val context = CurrentOrigin.get.getQueryContext
    new SparkIllegalArgumentException(
      errorClass = "INVALID_VECTOR_TYPE.DIMENSION",
      messageParameters =
        Map("dimension" -> dimension, "maxDimension" -> VectorDataType.MAX_DIMENSION.toString),
      context = context,
      summary = context.headOption.fold("")(_.summary),
      cause = null)
  }

  def missingVectorCoordinateTypeError(): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_VECTOR_TYPE.COORDINATE_TYPE_MISSING",
      messageParameters = Map.empty[String, String])
  }

  def unsupportedVectorCoordinateTypeError(
      coordinateType: DataType): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_VECTOR_TYPE.COORDINATE_TYPE",
      messageParameters = Map(
        "coordinateType" -> toSQLType(coordinateType),
        "supportedTypes" ->
          VectorDataType.SUPPORTED_ELEMENT_TYPES.map(t => toSQLType(t)).mkString(", ")))
  }

  // Raised when a GEOMETRY/GEOGRAPHY SRID literal is a well-formed digit sequence outside the range
  // of a 32-bit integer. Reuses `ST_INVALID_SRID_VALUE` so an overflowing SRID surfaces the same
  // error as an in-range but unsupported SRID, instead of a raw `NumberFormatException`.
  def stInvalidSridValueError(srid: String): Throwable = {
    new SparkIllegalArgumentException(
      errorClass = "ST_INVALID_SRID_VALUE",
      messageParameters = Map("srid" -> srid))
  }

  def invalidTimestampPrecisionError(precision: String, typeName: String): Throwable = {
    new SparkException(
      errorClass = "INVALID_TIMESTAMP_PRECISION",
      messageParameters = Map("precision" -> precision, "type" -> typeName),
      cause = null)
  }

  def checkTimestampNanosTypesEnabled(): Unit = {
    if (!SqlApiConf.get.timestampNanosTypesEnabled) {
      throw timestampNanosTypesNotEnabledError()
    }
  }

  def timestampNanosTypesNotEnabledError(): Throwable = {
    new SparkException(
      errorClass = "FEATURE_NOT_ENABLED",
      messageParameters = Map(
        "featureName" -> "Nanosecond-precision timestamp types",
        "configKey" -> "spark.sql.timestampNanosTypes.enabled",
        "configValue" -> "true"),
      cause = null)
  }

  def fileRefStorageUnavailableError(method: String): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "FILE_TYPE_STORAGE_UNAVAILABLE",
      messageParameters = Map("method" -> s"FileRef.$method"))
  }

  def checkObjectTypeEnabled(): Unit = {
    if (!SqlApiConf.get.objectTypeEnabled) {
      throw objectTypeNotEnabledError()
    }
  }

  def objectTypeNotEnabledError(): Throwable = {
    new SparkException(
      errorClass = "FEATURE_NOT_ENABLED",
      messageParameters = Map(
        "featureName" -> "OBJECT type",
        "configKey" -> "spark.sql.objectType.enabled",
        "configValue" -> "true"),
      cause = null)
  }

  def objectDuplicateAttributeError(attributeName: String, objectType: DataType): Throwable = {
    new AnalysisException(
      errorClass = "OBJECT_DUPLICATE_ATTRIBUTE",
      messageParameters = Map(
        "attributeName" -> toSQLId(Seq(attributeName)),
        "objectType" -> toSQLType(objectType)),
      origin = CurrentOrigin.get)
  }

  def objectEmptyAttributeNameError(position: Int, objectType: DataType): Throwable = {
    new AnalysisException(
      errorClass = "OBJECT_EMPTY_ATTRIBUTE_NAME",
      messageParameters =
        Map("attributePosition" -> position.toString, "objectType" -> toSQLType(objectType)),
      origin = CurrentOrigin.get)
  }

}
