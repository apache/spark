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

import java.io.{File, IOException}
import java.lang.reflect.InvocationTargetException
import java.net.{URISyntaxException, URL}
import java.sql.SQLException
import java.time.DateTimeException
import java.util.Locale
import java.util.concurrent.TimeoutException

import scala.jdk.CollectionConverters._

import com.fasterxml.jackson.core.{JsonParser, JsonToken}
import org.apache.hadoop.fs.{FileAlreadyExistsException, FileStatus, Path}
import org.apache.hadoop.fs.permission.FsPermission
import org.codehaus.commons.compiler.{CompileException, InternalCompilerException}

import org.apache.spark._
import org.apache.spark.launcher.SparkLauncher
import org.apache.spark.memory.SparkOutOfMemoryError
import org.apache.spark.network.util.ByteUnit
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.UnresolvedGenerator
import org.apache.spark.sql.catalyst.catalog.{CatalogDatabase, CatalogTable}
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, Expression}
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.catalyst.plans.JoinType
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.ValueInterval
import org.apache.spark.sql.catalyst.plans.physical.KeyReducer
import org.apache.spark.sql.catalyst.trees.{Origin, TreeNode}
import org.apache.spark.sql.catalyst.util.{
  sideBySide, CharsetProvider, CharVarcharUtils, DateFormatter, DateTimeUtils, DefaultDateFormatter,
  FailFastMode, IntervalUtils, LegacyDateFormats, MapData
}
import org.apache.spark.sql.connector.catalog.{CatalogNotFoundException, CatalogPlugin, Identifier, Table, TableProvider}
import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.StaticSQLConf.GLOBAL_TEMP_DATABASE
import org.apache.spark.sql.streaming.OutputMode
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.array.ByteArrayMethods
import org.apache.spark.unsafe.types.{CalendarInterval, TimestampNanosVal, UTF8String}
import org.apache.spark.util.{CircularBuffer, Utils}

/**
 * Object for grouping error messages from (most) exceptions thrown during query execution.
 * This does not include exceptions thrown during the eager execution of commands, which are
 * grouped into [[QueryCompilationErrors]].
 */
private[sql] object QueryExecutionErrors extends QueryErrorsBase with ExecutionErrors {

  def cannotEvaluateExpressionError(expression: Expression): Throwable = {
    SparkException.internalError(s"Cannot evaluate expression: $expression")
  }

  def cannotGenerateCodeForExpressionError(expression: Expression): Throwable = {
    SparkException.internalError(s"Cannot generate code for expression: $expression")
  }

  def cannotTerminateGeneratorError(generator: UnresolvedGenerator): Throwable = {
    SparkException.internalError(s"Cannot terminate expression: $generator")
  }

  def castingCauseOverflowError(t: Any, from: DataType, to: DataType): ArithmeticException = {
    new SparkArithmeticException(
      errorClass = "CAST_OVERFLOW",
      messageParameters = Map(
        "value" -> toSQLValue(t, from),
        "sourceType" -> toSQLType(from),
        "targetType" -> toSQLType(to),
        "ansiConfig" -> toSQLConf("spark.sql.ansi.enabled")),
      context = Array.empty,
      summary = "")
  }

  def castingCauseOverflowErrorInTableInsert(
      from: DataType,
      to: DataType,
      columnName: String): ArithmeticException = {
    new SparkArithmeticException(
      errorClass = "CAST_OVERFLOW_IN_TABLE_INSERT",
      messageParameters = Map(
        "sourceType" -> toSQLType(from),
        "targetType" -> toSQLType(to),
        "columnName" -> toSQLId(columnName)),
      context = Array.empty,
      summary = ""
    )
  }

  def invalidInputSyntaxForCastError(
      s: UTF8String,
      from: DataType,
      to: DataType,
      context: QueryContext): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "CAST_INVALID_INPUT",
      messageParameters = Map(
        "expression" -> toSQLValue(s, StringType),
        "sourceType" -> toSQLType(from),
        "targetType" -> toSQLType(to),
        "ansiConfig" -> toSQLConf("spark.sql.ansi.enabled")),
      context = getQueryContext(context),
      summary = getSummary(context))
  }

  def invalidInputInCastToNumberError(
      to: DataType,
      s: UTF8String,
      context: QueryContext): SparkNumberFormatException = {
    new SparkNumberFormatException(
      errorClass = "CAST_INVALID_INPUT",
      messageParameters = Map(
        "expression" -> toSQLValue(s, StringType),
        "sourceType" -> toSQLType(StringType),
        "targetType" -> toSQLType(to),
        "ansiConfig" -> toSQLConf("spark.sql.ansi.enabled")),
      context = getQueryContext(context),
      summary = getSummary(context))
  }

  def invalidInputInConversionError(
      to: DataType,
      s: UTF8String,
      fmt: UTF8String,
      hint: String): SparkIllegalArgumentException = {
      new SparkIllegalArgumentException(
        errorClass = "CONVERSION_INVALID_INPUT",
        messageParameters = Map(
          "str" -> toSQLValue(s, StringType),
          "fmt" -> toSQLValue(fmt, StringType),
          "targetType" -> toSQLType(to),
          "suggestion" -> toSQLId(hint)))
  }

  def cannotCastFromNullTypeError(to: DataType): Throwable = {
    new SparkException(
      errorClass = "CANNOT_CAST_DATATYPE",
      messageParameters = Map(
        "sourceType" -> NullType.typeName,
        "targetType" -> to.typeName),
      cause = null)
  }

  def cannotCastError(from: DataType, to: DataType): Throwable = {
    new SparkException(
      errorClass = "CANNOT_CAST_DATATYPE",
      messageParameters = Map(
        "sourceType" -> from.typeName,
        "targetType" -> to.typeName),
      cause = null)
  }

  def castToFileTypeNullUriError(sourceType: DataType): RuntimeException = {
    new SparkRuntimeException(
      errorClass = "CAST_TO_FILE_TYPE.NULL_URI",
      messageParameters = Map("sourceType" -> toSQLType(sourceType)))
  }

  def castToFileTypeDuplicateFieldError(
      sourceType: DataType,
      fieldName: String): RuntimeException = {
    new SparkRuntimeException(
      errorClass = "CAST_TO_FILE_TYPE.DUPLICATE_FIELD",
      messageParameters = Map(
        "sourceType" -> toSQLType(sourceType),
        "fieldName" -> toSQLId(fieldName)))
  }

  def loadFileContentTooLargeError(path: String, size: Long, maxBytes: Long): Throwable = {
    new SparkRuntimeException(
      errorClass = "LOAD_FILE_ERROR.CONTENT_TOO_LARGE",
      messageParameters = Map(
        "path" -> path,
        "size" -> size.toString,
        "maxBytes" -> maxBytes.toString))
  }

  def loadFileContentFailedToReadError(path: String, cause: Throwable): Throwable = {
    new SparkRuntimeException(
      errorClass = "LOAD_FILE_ERROR.FAILED_TO_READ_FILE",
      messageParameters = Map(
        "path" -> path,
        "cause" -> Option(cause.getMessage).getOrElse(cause.getClass.getName)),
      cause = cause)
  }

  def loadFileContentNotExistsError(path: String, cause: Throwable): Throwable = {
    new SparkRuntimeException(
      errorClass = "LOAD_FILE_ERROR.FILE_NOT_EXISTS",
      messageParameters = Map("path" -> path),
      cause = cause)
  }

  def loadFileContentInvalidByteRangeError(
      path: String,
      offset: Long,
      length: Long,
      fileLength: Long): Throwable = {
    new SparkRuntimeException(
      errorClass = "LOAD_FILE_ERROR.INVALID_BYTE_RANGE",
      messageParameters = Map(
        "path" -> path,
        "offset" -> offset.toString,
        "length" -> length.toString,
        "fileLength" -> fileLength.toString))
  }

  def loadFileContentInvalidFileReferenceError(): Throwable = {
    new SparkRuntimeException(
      errorClass = "LOAD_FILE_ERROR.INVALID_FILE_REFERENCE",
      messageParameters = Map.empty)
  }

  def loadFileContentNegativeByteRangeError(offset: Long, size: Long): Throwable = {
    new SparkRuntimeException(
      errorClass = "LOAD_FILE_ERROR.NEGATIVE_BYTE_RANGE",
      messageParameters = Map("offset" -> offset.toString, "size" -> size.toString))
  }

  def loadFileContentOffsetWithoutSizeError(offset: Long): Throwable = {
    new SparkRuntimeException(
      errorClass = "LOAD_FILE_ERROR.OFFSET_WITHOUT_SIZE",
      messageParameters = Map("offset" -> offset.toString))
  }

  def loadFileContentReadUnauthorizedError(path: String, cause: Throwable): Throwable = {
    new SparkRuntimeException(
      errorClass = "LOAD_FILE_ERROR.READ_UNAUTHORIZED",
      messageParameters = Map("path" -> path),
      cause = cause)
  }

  def loadFileContentShortReadError(
      path: String,
      offset: Long,
      expectedBytes: Long,
      actualBytes: Long): Throwable = {
    new SparkRuntimeException(
      errorClass = "LOAD_FILE_ERROR.SHORT_READ",
      messageParameters = Map(
        "path" -> path,
        "offset" -> offset.toString,
        "expectedBytes" -> expectedBytes.toString,
        "actualBytes" -> actualBytes.toString))
  }

  def createFileContentRequiredError(): Throwable = {
    new SparkRuntimeException(
      errorClass = "CREATE_FILE_ILLEGAL_USAGE.CONTENT_REQUIRED",
      messageParameters = Map.empty)
  }

  def createFileDestinationRequiredError(): Throwable = {
    new SparkRuntimeException(
      errorClass = "CREATE_FILE_ILLEGAL_USAGE.DESTINATION_PATH_REQUIRED",
      messageParameters = Map.empty)
  }

  def createFileIfFileExistsModeError(input: String): Throwable = {
    new SparkRuntimeException(
      errorClass = "CREATE_FILE_ILLEGAL_USAGE.IF_FILE_EXISTS_MODE",
      messageParameters = Map("input" -> input))
  }

  def createFileFileAlreadyExistsError(path: String): Throwable = {
    new SparkRuntimeException(
      errorClass = "CREATE_FILE_ERROR.FILE_ALREADY_EXISTS",
      messageParameters = Map("path" -> path))
  }

  def createFileFailedToWriteFileError(path: String, cause: Throwable): Throwable = {
    new SparkRuntimeException(
      errorClass = "CREATE_FILE_ERROR.FAILED_TO_WRITE_FILE",
      messageParameters = Map(
        "path" -> path,
        "cause" -> Option(cause.getMessage).getOrElse(cause.getClass.getName)),
      cause = cause)
  }

  def fileRefDestinationExistsError(path: String, cause: Throwable): Throwable = {
    new SparkRuntimeException(
      errorClass = "FILE_TYPE_WRITE_ERROR.DESTINATION_EXISTS",
      messageParameters = Map("path" -> path),
      cause = cause)
  }

  def fileRefFailedToWriteError(path: String, cause: Throwable): Throwable = {
    new SparkRuntimeException(
      errorClass = "FILE_TYPE_WRITE_ERROR.FAILED_TO_WRITE_FILE",
      messageParameters = Map(
        "path" -> path,
        "cause" -> Option(cause.getMessage).getOrElse(cause.getClass.getName)),
      cause = cause)
  }

  def createFileWriteUnauthorizedError(path: String, cause: Throwable): Throwable = {
    new SparkRuntimeException(
      errorClass = "CREATE_FILE_AUTHORIZATION_ERROR.WRITE_UNAUTHORIZED",
      messageParameters = Map("path" -> path),
      cause = cause)
  }

  def fileRefInvalidDestinationPathError(path: String, cause: String): Throwable = {
    new SparkRuntimeException(
      errorClass = "FILE_TYPE_WRITE_ERROR.INVALID_DESTINATION_PATH",
      messageParameters = Map("path" -> path, "cause" -> cause))
  }

  def fileRefInvalidLocalFileError(
      path: String,
      localFile: String,
      cause: Throwable = null): Throwable = {
    new SparkRuntimeException(
      errorClass = "FILE_TYPE_WRITE_ERROR.INVALID_LOCAL_FILE",
      messageParameters = Map("path" -> path, "localFile" -> localFile),
      cause = cause)
  }

  def fileRefWriteUnauthorizedError(path: String, cause: Throwable): Throwable = {
    new SparkRuntimeException(
      errorClass = "FILE_TYPE_WRITE_ERROR.WRITE_UNAUTHORIZED",
      messageParameters = Map("path" -> path),
      cause = cause)
  }

  def copyFileDestinationRequiredError(functionName: String): Throwable = {
    new SparkRuntimeException(
      errorClass = "COPY_FILE_ILLEGAL_USAGE.DESTINATION_PATH_REQUIRED",
      messageParameters = Map("functionName" -> functionName))
  }

  def copyFileIfFileExistsModeError(functionName: String, input: String): Throwable = {
    new SparkRuntimeException(
      errorClass = "COPY_FILE_ILLEGAL_USAGE.IF_FILE_EXISTS_MODE",
      messageParameters = Map("functionName" -> functionName, "input" -> input))
  }

  def copyFileFileNotExistsError(path: String, cause: Throwable): Throwable = {
    new SparkRuntimeException(
      errorClass = "COPY_FILE_ERROR.FILE_NOT_EXISTS",
      messageParameters = Map("path" -> path),
      cause = cause)
  }

  def copyFileFileAlreadyExistsError(path: String): Throwable = {
    new SparkRuntimeException(
      errorClass = "COPY_FILE_ERROR.FILE_ALREADY_EXISTS",
      messageParameters = Map("path" -> path))
  }

  def copyFileFailedToCopyError(
      sourcePath: String,
      destinationPath: String,
      cause: Throwable): Throwable = {
    new SparkRuntimeException(
      errorClass = "COPY_FILE_ERROR.FAILED_TO_COPY_FILE",
      messageParameters = Map(
        "sourcePath" -> sourcePath,
        "destinationPath" -> destinationPath,
        "cause" -> Option(cause.getMessage).getOrElse(cause.getClass.getName)),
      cause = cause)
  }

  def copyFileNoUriError(): Throwable = {
    new SparkRuntimeException(
      errorClass = "COPY_FILE_ERROR.NO_URI",
      messageParameters = Map.empty)
  }

  def copyFileReadUnauthorizedError(path: String, cause: Throwable): Throwable = {
    new SparkRuntimeException(
      errorClass = "COPY_FILE_AUTHORIZATION_ERROR.READ_UNAUTHORIZED",
      messageParameters = Map("path" -> path),
      cause = cause)
  }

  def copyFileWriteUnauthorizedError(path: String, cause: Throwable): Throwable = {
    new SparkRuntimeException(
      errorClass = "COPY_FILE_AUTHORIZATION_ERROR.WRITE_UNAUTHORIZED",
      messageParameters = Map("path" -> path),
      cause = cause)
  }

  def fileCreatingExpressionNotAllowedError(functionName: String, origin: Origin): Throwable = {
    new AnalysisException(
      errorClass = "FILE_CREATING_EXPRESSION_NOT_ALLOWED.NOT_DML",
      messageParameters = Map("functionName" -> functionName),
      origin = origin)
  }

  def fileCreatingExpressionJoinInputError(functionName: String, origin: Origin): Throwable = {
    new AnalysisException(
      errorClass = "FILE_CREATING_EXPRESSION_NOT_ALLOWED.JOIN_INPUT",
      messageParameters = Map("functionName" -> functionName),
      origin = origin)
  }

  def fileCreatingExpressionRangeInputError(functionName: String, origin: Origin): Throwable = {
    new AnalysisException(
      errorClass = "FILE_CREATING_EXPRESSION_NOT_ALLOWED.RANGE_PARTITIONED_INPUT",
      messageParameters = Map("functionName" -> functionName),
      origin = origin)
  }

  def toFileNotExistsError(path: String, cause: Throwable): Throwable = {
    new SparkRuntimeException(
      errorClass = "TO_FILE_ERROR.FILE_NOT_EXISTS",
      messageParameters = Map("path" -> path),
      cause = cause)
  }

  def toFileFailedToReadError(path: String, cause: Throwable): Throwable = {
    new SparkRuntimeException(
      errorClass = "TO_FILE_ERROR.FAILED_TO_READ_FILE",
      messageParameters = Map(
        "path" -> path,
        "cause" -> Option(cause.getMessage).getOrElse(cause.getClass.getName)),
      cause = cause)
  }

  def toFileReadUnauthorizedError(path: String, cause: Throwable): Throwable = {
    new SparkRuntimeException(
      errorClass = "TO_FILE_AUTHORIZATION_ERROR.READ_UNAUTHORIZED",
      messageParameters = Map("path" -> path),
      cause = cause)
  }

  def cannotParseDecimalError(): Throwable = {
    new SparkRuntimeException(
      errorClass = "CANNOT_PARSE_DECIMAL",
      messageParameters = Map.empty)
  }

  def failedExecuteUserDefinedFunctionError(functionName: String, inputTypes: String,
      outputType: String, e: Throwable): Throwable = {
    new SparkException(
      errorClass = "FAILED_EXECUTE_UDF",
      messageParameters = Map(
        "functionName" -> toSQLId(functionName),
        "signature" -> inputTypes,
        "result" -> outputType,
        "reason" -> e.toString),
      cause = e)
  }

  def pythonUDFRowSizeExceededError(
      maxRowSize: Long, actualRowSize: Long): RuntimeException = {
    new SparkRuntimeException(
      errorClass = "UDF_LIMITS.ROW_SIZE",
      messageParameters = Map(
        "maxRowSize" -> maxRowSize.toString,
        "actualRowSize" -> actualRowSize.toString))
  }

  def divideByZeroError(context: QueryContext): ArithmeticException = {
    new SparkArithmeticException(
      errorClass = "DIVIDE_BY_ZERO",
      messageParameters = Map("config" -> toSQLConf(SQLConf.ANSI_ENABLED.key)),
      context = Array(context),
      summary = getSummary(context))
  }

  def remainderByZeroError(context: QueryContext): ArithmeticException = {
    new SparkArithmeticException(
      errorClass = "REMAINDER_BY_ZERO",
      messageParameters = Map("config" -> toSQLConf(SQLConf.ANSI_ENABLED.key)),
      context = Array(context),
      summary = getSummary(context))
  }

  def intervalDividedByZeroError(context: QueryContext): ArithmeticException = {
    new SparkArithmeticException(
      errorClass = "INTERVAL_DIVIDED_BY_ZERO",
      messageParameters = Map.empty,
      context = getQueryContext(context),
      summary = getSummary(context))
  }

  def invalidUTF8StringError(str: UTF8String): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_UTF8_STRING",
      messageParameters = Map(
        "str" -> str.getBytes.map(byte => f"\\x$byte%02X").mkString
      )
    )
  }

  def invalidArrayIndexError(
      index: Long,
      numElements: Int,
      context: QueryContext): ArrayIndexOutOfBoundsException = {
    new SparkArrayIndexOutOfBoundsException(
      errorClass = "INVALID_ARRAY_INDEX",
      messageParameters = Map(
        // Render the index as a number whatever its integral type, as for an INT index:
        // `toSQLValue` would add the `L` suffix of a BIGINT literal.
        "indexValue" -> index.toString,
        "arraySize" -> toSQLValue(numElements, IntegerType)),
      context = getQueryContext(context),
      summary = getSummary(context))
  }

  def invalidElementAtIndexError(
      index: Int,
      numElements: Int,
      context: QueryContext): ArrayIndexOutOfBoundsException = {
    new SparkArrayIndexOutOfBoundsException(
      errorClass = "INVALID_ARRAY_INDEX_IN_ELEMENT_AT",
      messageParameters = Map(
        "indexValue" -> toSQLValue(index, IntegerType),
        "arraySize" -> toSQLValue(numElements, IntegerType)),
      context = getQueryContext(context),
      summary = getSummary(context))
  }

  def invalidBitmapPositionError(bitPosition: Long,
                                 bitmapNumBytes: Long): ArrayIndexOutOfBoundsException = {
    new SparkArrayIndexOutOfBoundsException(
      errorClass = "INVALID_BITMAP_POSITION",
      messageParameters = Map(
        "bitPosition" -> s"$bitPosition",
        "bitmapNumBytes" -> s"$bitmapNumBytes",
        "bitmapNumBits" -> s"${bitmapNumBytes * 8}"),
      context = Array.empty,
      summary = "")
  }

  def bitmapInputTooLargeError(inputNumBytes: Int, maxNumBytes: Int): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "BITMAP_INPUT_TOO_LARGE",
      messageParameters = Map(
        "inputNumBytes" -> inputNumBytes.toString,
        "maxNumBytes" -> maxNumBytes.toString),
      cause = null)
  }

  def invalidFractionOfSecondError(secAndMicros: Double): DateTimeException = {
    new SparkDateTimeException(
      errorClass = "INVALID_FRACTION_OF_SECOND",
      messageParameters = Map(
        "secAndMicros" -> s"$secAndMicros"
      ),
      context = Array.empty,
      summary = "")
  }

  def ansiDateTimeParseError(e: Exception, suggestedFunc: String): SparkDateTimeException = {
    new SparkDateTimeException(
      errorClass = "CANNOT_PARSE_TIMESTAMP",
      messageParameters = Map(
        "message" -> e.getMessage,
        "func" -> toSQLId(suggestedFunc)
      ),
      context = Array.empty,
      summary = "")
  }

  def timeParseError(input: String, fmt: Option[String], e: Throwable): SparkDateTimeException = {
    new SparkDateTimeException(
      errorClass = "CANNOT_PARSE_TIME",
      messageParameters = Map(
        "input" -> toSQLValue(input, StringType),
        "format" -> toSQLValue(
          fmt.getOrElse("HH:mm:ss.SSSSSS"),
          StringType)),
      context = Array.empty,
      summary = "",
      cause = Some(e))
  }

  def ansiDateTimeArgumentOutOfRange(e: Throwable): SparkDateTimeException = {
    new SparkDateTimeException(
      errorClass = "DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION",
      messageParameters = Map("rangeMessage" -> e.getMessage),
      context = Array.empty,
      summary = "",
      cause = Some(e))
  }

  def invalidIntervalWithMicrosecondsAdditionError(): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(errorClass = "INVALID_INTERVAL_WITH_MICROSECONDS_ADDITION")
  }

  def overflowInSumOfDecimalError(
      context: QueryContext,
      suggestedFunc: String): ArithmeticException = {
    arithmeticOverflowError("Overflow in sum of decimals", suggestedFunc = suggestedFunc,
      context = context)
  }

  def overflowInIntegralDivideError(context: QueryContext): ArithmeticException = {
    arithmeticOverflowError("Overflow in integral divide", "try_divide", context)
  }

  def overflowInConvError(context: QueryContext): ArithmeticException = {
    arithmeticOverflowError("Overflow in function conv()", context = context)
  }

  def mapSizeExceedArraySizeWhenZipMapError(size: Int): SparkException = {
    SparkException.internalError(
      s"Unsuccessful try to zip maps with $size unique keys due to exceeding the array size " +
        s"limit ${ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH}.")
  }

  def literalTypeUnsupportedError(v: Any): RuntimeException = {
    new SparkRuntimeException(
      errorClass = "UNSUPPORTED_FEATURE.LITERAL_TYPE",
      messageParameters = Map(
        "value" -> v.toString,
        "type" ->  v.getClass.toString))
  }

  def pivotColumnUnsupportedError(v: Any, expr: Expression): RuntimeException = {
    new SparkRuntimeException(
      errorClass = "UNSUPPORTED_FEATURE.PIVOT_TYPE",
      messageParameters = Map(
        "value" -> v.toString,
        "type" -> (if (expr.resolved) toSQLType(expr.dataType) else "unknown")))
  }

  def noDefaultForDataTypeError(dataType: DataType): SparkException = {
    SparkException.internalError(s"No default value for type: ${toSQLType(dataType)}.")
  }

  def orderedOperationUnsupportedByDataTypeError(
      dataType: DataType): SparkIllegalArgumentException = {
    return orderedOperationUnsupportedByDataTypeError(dataType.toString())
  }

  def orderedOperationUnsupportedByDataTypeError(
      dataType: String): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "DATATYPE_CANNOT_ORDER",
      messageParameters = Map("dataType" -> dataType))
  }

  def invalidRegexGroupIndexError(
      funcName: String,
      groupCount: Int,
      groupIndex: Int): RuntimeException = {
    new SparkRuntimeException(
      errorClass = "INVALID_PARAMETER_VALUE.REGEX_GROUP_INDEX",
      messageParameters = Map(
        "parameter" -> toSQLId("idx"),
        "functionName" -> toSQLId(funcName),
        "groupCount" -> groupCount.toString(),
        "groupIndex" -> groupIndex.toString()))
  }

  def invalidRegexpReplaceError(
      source: String,
      pattern: String,
      replacement: String,
      position: Int,
      cause: Throwable): RuntimeException = {
    new SparkRuntimeException(
      errorClass = "INVALID_REGEXP_REPLACE",
      messageParameters = Map(
        "source" -> source,
        "pattern" -> pattern,
        "replacement" -> replacement,
        "position" -> position.toString
      ),
      cause = cause
    )
  }

  def invalidUrlError(url: UTF8String, e: URISyntaxException): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_URL",
      messageParameters = Map("url" -> url.toString),
      cause = e)
  }

  def illegalUrlError(url: UTF8String, e: IllegalArgumentException): Throwable = {
    new SparkIllegalArgumentException(
      errorClass = "CANNOT_DECODE_URL",
      messageParameters = Map("url" -> url.toString),
      cause = e
    )
  }

  def mergeUnsupportedByWindowFunctionError(funcName: String): Throwable = {
    SparkException.internalError(
      s"The aggregate window function ${toSQLId(funcName)} does not support merging.")
  }

  def negativeValueUnexpectedError(
      frequencyExpression: Expression, negativeValue: Long): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "NEGATIVE_VALUES_IN_FREQUENCY_EXPRESSION",
      messageParameters = Map(
        "frequencyExpression" -> toSQLExpr(frequencyExpression),
        "negativeValue" -> toSQLValue(negativeValue)))
  }

  def addNewFunctionMismatchedWithFunctionError(funcName: String): Throwable = {
    SparkException.internalError(
      "Cannot add new function to generated class, " +
        s"failed to match ${toSQLId(funcName)} at `addNewFunction`.")
  }

  def lambdaVariableAlreadyDefinedError(id: Long): Throwable = {
    new IllegalArgumentException(s"Lambda variable $id cannot be redefined")
  }

  def lambdaVariableNotDefinedError(id: Long): Throwable = {
    new IllegalArgumentException(
      s"Lambda variable $id is not defined in the current codegen scope")
  }

  def cannotGenerateCodeForIncomparableTypeError(
      codeType: String, dataType: DataType): Throwable = {
    SparkException.internalError(
      s"Cannot generate $codeType code for incomparable type: ${toSQLType(dataType)}.")
  }

  def cannotInterpolateClassIntoCodeBlockError(arg: Any): Throwable = {
    SparkException.internalError(s"Can not interpolate ${arg.getClass.getName} into code block.")
  }

  def customCollectionClsNotResolvedError(): SparkException = {
    SparkException.internalError(
      "Cannot determine the data type of an unresolved MapObjects without a collection class.")
  }

  def classUnsupportedByMapObjectsError(cls: Class[_]): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "CLASS_UNSUPPORTED_BY_MAP_OBJECTS",
      messageParameters = Map("cls" -> cls.getName))
  }

  def nullAsMapKeyNotAllowedError(): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "NULL_MAP_KEY",
      messageParameters = Map.empty)
  }

  def methodNotDeclaredError(name: String): Throwable = {
    SparkException.internalError(
      s"""A method named "$name" is not declared in any enclosing class nor any supertype""")
  }

  def methodNotFoundError(
      cls: Class[_],
      functionName: String,
      argClasses: Seq[Class[_]]): Throwable = {
    SparkException.internalError(
      s"Couldn't find method $functionName with arguments " +
        s"${argClasses.mkString("(", ", ", ")")} on $cls.")
  }

  def constructorNotFoundError(cls: String): SparkException = {
    SparkException.internalError(
      s"Couldn't find a valid constructor on <$cls>.")
  }

  def unsupportedNaturalJoinTypeError(joinType: JoinType): SparkException = {
    SparkException.internalError(
      s"Unsupported natural join type ${joinType.toString}")
  }

  def notExpectedUnresolvedEncoderError(attr: AttributeReference): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "NOT_UNRESOLVED_ENCODER",
      messageParameters = Map("attr" -> attr.toString()))
  }

  def invalidExpressionEncoderError(encoderType: String): Throwable = {
    new SparkRuntimeException(
      errorClass = "INVALID_EXPRESSION_ENCODER",
      messageParameters = Map(
        "encoderType" -> encoderType,
        "docroot" -> SPARK_DOC_ROOT
      )
    )
  }

  def invalidExternalTypeError(
      actualType: String,
      expectedType: DataType,
      childExpression: Expression): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "INVALID_EXTERNAL_TYPE",
      messageParameters = Map(
        "externalType" -> actualType,
        "type" -> toSQLType(expectedType),
        "expr" -> toSQLExpr(childExpression)
      )
    )
  }

  def notOverrideExpectedMethodsError(
      className: String, m1: String, m2: String): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "CLASS_NOT_OVERRIDE_EXPECTED_METHOD",
      messageParameters = Map("className" -> className, "method1" -> m1, "method2" -> m2))
  }

  def failToConvertValueToJsonError(
      value: AnyRef, cls: Class[_], dataType: DataType): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "_LEGACY_ERROR_TEMP_2026",
      messageParameters = Map(
        "value" -> value.toString(),
        "cls" -> cls.toString(),
        "dataType" -> dataType.toString()))
  }

  def unexpectedOperatorInCorrelatedSubquery(
      op: LogicalPlan, pos: String = ""): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "UNEXPECTED_OPERATOR_IN_CORRELATED_SUBQUERY",
      messageParameters = Map("operator" -> op.toString(), "positionHint" -> pos))
  }

  def resolveCannotHandleNestedSchema(plan: LogicalPlan): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "_LEGACY_ERROR_TEMP_2030",
      messageParameters = Map("plan" -> plan.toString()))
  }

  def inputExternalRowCannotBeNullError(): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "_LEGACY_ERROR_TEMP_2031",
      messageParameters = Map.empty)
  }

  def fieldCannotBeNullMsg(index: Int, fieldName: String): String = {
    s"The ${index}th field '$fieldName' of input row cannot be null."
  }

  def fieldCannotBeNullError(index: Int, fieldName: String): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "_LEGACY_ERROR_TEMP_2032",
      messageParameters = Map("fieldCannotBeNullMsg" -> fieldCannotBeNullMsg(index, fieldName)))
  }

  def unableToCreateDatabaseAsFailedToCreateDirectoryError(
      dbDefinition: CatalogDatabase, e: IOException): Throwable = {
    new SparkException(
      errorClass = "UNABLE_TO_CREATE_DATABASE_DIRECTORY",
      messageParameters = Map(
        "name" -> dbDefinition.name,
        "locationUri" -> dbDefinition.locationUri.toString()),
      cause = e)
  }

  def unableToDropDatabaseAsFailedToDeleteDirectoryError(
      dbDefinition: CatalogDatabase, e: IOException): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2034",
      messageParameters = Map(
        "name" -> dbDefinition.name,
        "locationUri" -> dbDefinition.locationUri.toString()),
      cause = e)
  }

  def unableToCreateTableAsFailedToCreateDirectoryError(
      table: String, defaultTableLocation: Path, e: IOException): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2035",
      messageParameters = Map(
        "table" -> table,
        "defaultTableLocation" -> defaultTableLocation.toString()),
      cause = e)
  }

  def unableToDeletePartitionPathError(partitionPath: Path, e: IOException): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2036",
      messageParameters = Map("partitionPath" -> partitionPath.toString()),
      cause = e)
  }

  def unableToDropTableAsFailedToDeleteDirectoryError(
      table: String, dir: Path, e: IOException): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2037",
      messageParameters = Map("table" -> table, "dir" -> dir.toString()),
      cause = e)
  }

  def unableToRenameTableAsFailedToRenameDirectoryError(
      oldName: String, newName: String, oldDir: Path, e: IOException): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2038",
      messageParameters = Map(
        "oldName" -> oldName,
        "newName" -> newName,
        "oldDir" -> oldDir.toString()),
      cause = e)
  }

  def unableToCreatePartitionPathError(partitionPath: Path, e: IOException): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2039",
      messageParameters = Map("partitionPath" -> partitionPath.toString()),
      cause = e)
  }

  def unableToRenamePartitionPathError(oldPartPath: Path, e: IOException): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2040",
      messageParameters = Map("oldPartPath" -> oldPartPath.toString()),
      cause = e)
  }

  def methodNotImplementedError(methodName: String): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "_LEGACY_ERROR_TEMP_2041",
      messageParameters = Map("methodName" -> methodName))
  }

  def externalUDFInBarrierTaskUnsupportedError(): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException("UNSUPPORTED_FEATURE.EXTERNAL_UDF_IN_BARRIER_TASK")
  }

  def binaryArithmeticCauseOverflowError(
      eval1: Short,
      symbol: String,
      eval2: Short,
      suggestedFunc: String): SparkArithmeticException = {
    new SparkArithmeticException(
      errorClass = "BINARY_ARITHMETIC_OVERFLOW",
      messageParameters = Map(
        "value1" -> toSQLValue(eval1, ShortType),
        "symbol" -> symbol,
        "value2" -> toSQLValue(eval2, ShortType),
        "functionName" -> toSQLId(suggestedFunc)),
      context = Array.empty,
      summary = "")
  }

  def stInvalidArgumentErrorInvalidEndiannessValue(
      endianness: String): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "ST_INVALID_ENDIANNESS_VALUE",
      messageParameters = Map("endianness" -> endianness)
    )
  }

  def stInvalidSridValueError(srid: String): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "ST_INVALID_SRID_VALUE",
      messageParameters = Map("srid" -> srid)
    )
  }

  def stInvalidSridValueError(srid: Int): SparkIllegalArgumentException = {
    stInvalidSridValueError(srid.toString)
  }

  def wkbParseError(msg: String, pos: String): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(errorClass = "WKB_PARSE_ERROR",
      messageParameters = Map("parseError" -> msg, "pos" -> pos))
  }

  def wkbParseError(msg: String, pos: Long): SparkIllegalArgumentException = {
    wkbParseError(msg, pos.toString)
  }

  def cannotMutateReadOnlyGeoValueError(): SparkRuntimeException = {
    // This guards an internal invariant: setSrid mutates the backing buffer in place, which only
    // works when the value owns a tight on-heap array. It is never reachable from user input (the
    // only caller copies first), so a misuse here is a Spark bug, hence INTERNAL_ERROR.
    new SparkRuntimeException(
      errorClass = "INTERNAL_ERROR",
      messageParameters = Map("message" ->
        ("setSrid requires a value that owns its backing buffer; call copy() before mutating a " +
          "value read directly from an UnsafeRow / ColumnVector buffer.")))
  }

  def withSuggestionIntervalArithmeticOverflowError(
      suggestedFunc: String,
      context: QueryContext): ArithmeticException = {
    new SparkArithmeticException(
      errorClass = "INTERVAL_ARITHMETIC_OVERFLOW.WITH_SUGGESTION",
      messageParameters = Map("functionName" -> toSQLId(suggestedFunc)),
      context = getQueryContext(context),
      summary = getSummary(context))
  }

  def withoutSuggestionIntervalArithmeticOverflowError(
    context: QueryContext): SparkArithmeticException = {
    new SparkArithmeticException(
      errorClass = "INTERVAL_ARITHMETIC_OVERFLOW.WITHOUT_SUGGESTION",
      messageParameters = Map(),
      context = getQueryContext(context),
      summary = getSummary(context))
  }

  def failedToCompileMsg(e: Exception): String = {
    s"Failed to compile: $e"
  }

  def internalCompilerError(e: InternalCompilerException): Throwable = {
    new InternalCompilerException(failedToCompileMsg(e), e)
  }

  def compilerError(e: CompileException): Throwable = {
    new CompileException(failedToCompileMsg(e), e.getLocation)
  }

  def unsupportedTableChangeError(e: IllegalArgumentException): Throwable = {
    new SparkException(
      errorClass = "UNSUPPORTED_TABLE_CHANGE",
      messageParameters = Map("message" -> e.getMessage),
      cause = e)
  }

  def notADatasourceRDDPartitionError(split: Partition): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2046",
      messageParameters = Map("split" -> split.toString()),
      cause = null)
  }

  def storageFilterCheckedColumnMissingError(
      factoryClass: String,
      numScanColumns: Int,
      numColumns: Int): Throwable = {
    new SparkException(
      errorClass = "DATA_SOURCE_STORAGE_FILTER_CHECKED_COLUMN_MISSING",
      messageParameters = Map(
        "class" -> factoryClass,
        "numScanColumns" -> numScanColumns.toString,
        "numColumns" -> numColumns.toString),
      cause = null)
  }

  def dataPathNotSpecifiedError(): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException("_LEGACY_ERROR_TEMP_2047")
  }

  def createStreamingSourceNotSpecifySchemaError(): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException("_LEGACY_ERROR_TEMP_2048")
  }

  def streamedOperatorUnsupportedByDataSourceError(
      className: String, operator: String): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "_LEGACY_ERROR_TEMP_2049",
      messageParameters = Map("className" -> className, "operator" -> operator))
  }

  def nonTimeWindowNotSupportedInStreamingError(
      windowFuncList: Seq[String],
      columnNameList: Seq[String],
      windowSpecList: Seq[String],
      origin: Origin): AnalysisException = {
    new AnalysisException(
      errorClass = "NON_TIME_WINDOW_NOT_SUPPORTED_IN_STREAMING",
      messageParameters = Map(
        "windowFunc" -> windowFuncList.map(toSQLStmt(_)).mkString(","),
        "columnName" -> columnNameList.map(toSQLId(_)).mkString(","),
        "windowSpec" -> windowSpecList.map(toSQLStmt(_)).mkString(",")),
        origin = origin)
  }

  def multiplePathsSpecifiedError(allPaths: Seq[String]): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "_LEGACY_ERROR_TEMP_2050",
      messageParameters = Map("paths" -> allPaths.mkString(", ")))
  }

  def dataSourceNotFoundError(
      provider: String, error: Throwable): SparkClassNotFoundException = {
    new SparkClassNotFoundException(
      errorClass = "DATA_SOURCE_NOT_FOUND",
      messageParameters = Map("provider" -> provider),
      cause = error)
  }

  def nativeDataSourceError(
      action: String, name: String, msg: String, cause: Throwable): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "NATIVE_DATA_SOURCE_ERROR",
      messageParameters = Map("action" -> action, "name" -> name, "msg" -> msg),
      cause = cause)
  }

  def invalidNativeDataSourcePackageError(
      path: String,
      subClass: String,
      messageParameters: Map[String, String],
      cause: Throwable = null): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = s"INVALID_NATIVE_DATA_SOURCE_PACKAGE.$subClass",
      messageParameters = Map("path" -> path) ++ messageParameters,
      cause = cause)
  }

  def nativeDataSourcePackageNotFoundError(
      fileName: String, checksum: String): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "NATIVE_DATA_SOURCE_PACKAGE_NOT_FOUND",
      messageParameters = Map("fileName" -> fileName, "checksum" -> checksum))
  }

  def invalidNativeDataSourceLibraryError(
      path: String,
      subClass: String,
      messageParameters: Map[String, String],
      cause: Throwable = null): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = s"INVALID_NATIVE_DATA_SOURCE_LIBRARY.$subClass",
      messageParameters = Map("path" -> path) ++ messageParameters,
      cause = cause)
  }

  def nativeDataSourceLibraryNotFoundError(
      fileName: String, checksum: String, path: String): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "NATIVE_DATA_SOURCE_LIBRARY_NOT_FOUND",
      messageParameters = Map("fileName" -> fileName, "checksum" -> checksum, "path" -> path))
  }

  def nativeDataSourceUnsupportedJavaVersionError(
      required: Int, current: Int): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "NATIVE_DATA_SOURCE_UNSUPPORTED_JAVA_VERSION",
      messageParameters = Map("required" -> required.toString, "current" -> current.toString))
  }

  def nativeDataSourceUnsupportedPlatformError(
      platform: String, cause: Throwable): SparkUnsupportedOperationException = {
    val e = new SparkUnsupportedOperationException(
      errorClass = "NATIVE_DATA_SOURCE_UNSUPPORTED_PLATFORM",
      messageParameters = Map("platform" -> platform, "reason" -> cause.toString))
    e.initCause(cause)
    e
  }

  def removedClassInSpark2Error(className: String, e: Throwable): SparkClassNotFoundException = {
    new SparkClassNotFoundException(
      errorClass = "_LEGACY_ERROR_TEMP_2052",
      messageParameters = Map("className" -> className),
      cause = e)
  }

  def incompatibleDataSourceRegisterError(e: Throwable): Throwable = {
    new SparkClassNotFoundException(
      errorClass = "INCOMPATIBLE_DATASOURCE_REGISTER",
      messageParameters = Map("message" -> e.getMessage),
      cause = e)
  }

  def sparkUpgradeInReadingDatesError(
      format: String, config: String, option: String): SparkUpgradeException = {
    new SparkUpgradeException(
      errorClass = "INCONSISTENT_BEHAVIOR_CROSS_VERSION.READ_ANCIENT_DATETIME",
      messageParameters = Map(
        "format" -> format,
        "config" -> toSQLConf(config),
        "option" -> toDSOption(option)),
      cause = null
    )
  }

  def sparkUpgradeInWritingDatesError(format: String, config: String): SparkUpgradeException = {
    new SparkUpgradeException(
      errorClass = "INCONSISTENT_BEHAVIOR_CROSS_VERSION.WRITE_ANCIENT_DATETIME",
      messageParameters = Map(
        "format" -> format,
        "config" -> toSQLConf(config)),
      cause = null
    )
  }

  def buildReaderUnsupportedForFileFormatError(
      format: String): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "_LEGACY_ERROR_TEMP_2053",
      messageParameters = Map("format" -> format))
  }

  def taskFailedWhileWritingRowsError(path: String, cause: Throwable): Throwable = {
    new SparkException(
      errorClass = "TASK_WRITE_FAILED",
      messageParameters = Map("path" -> path),
      cause = cause)
  }

  def saveModeUnsupportedError(saveMode: Any, pathExists: Boolean): Throwable = {
    val errorSubClass = if (pathExists) "EXISTENT_PATH" else "NON_EXISTENT_PATH"
    new SparkIllegalArgumentException(
      errorClass = s"UNSUPPORTED_SAVE_MODE.$errorSubClass",
      messageParameters = Map("saveMode" -> toSQLValue(saveMode, StringType)))
  }

  def cannotClearOutputDirectoryError(staticPrefixPath: Path): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2056",
      messageParameters = Map("staticPrefixPath" -> staticPrefixPath.toString()),
      cause = null)
  }

  def cannotClearPartitionDirectoryError(path: Path): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2057",
      messageParameters = Map("path" -> path.toString()),
      cause = null)
  }

  def failedToCastValueToDataTypeForPartitionColumnError(
      value: String, dataType: DataType, columnName: String): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "INVALID_PARTITION_VALUE",
      messageParameters = Map(
        "value" -> toSQLValue(value),
        "dataType" -> toSQLType(dataType),
        "columnName" -> toSQLId(columnName)))
  }

  def endOfStreamError(): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2059",
      messageParameters = Map.empty,
      cause = null)
  }

  def fallbackV1RelationReportsInconsistentSchemaError(
      v2Schema: StructType, v1Schema: StructType): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "_LEGACY_ERROR_TEMP_2060",
      messageParameters = Map("v2Schema" -> v2Schema.toString(), "v1Schema" -> v1Schema.toString()))
  }

  def noRecordsFromEmptyDataReaderError(): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2061",
      messageParameters = Map.empty,
      cause = null)
  }

  def fileNotExistError(path: String, e: Exception): Throwable = {
    new SparkException(
      errorClass = "FAILED_READ_FILE.FILE_NOT_EXIST",
      messageParameters = Map("path" -> path),
      cause = e)
  }

  def parquetColumnDataTypeMismatchError(
      path: String,
      column: String,
      expectedType: String,
      actualType: String,
      e: Exception): Throwable = {
    new SparkException(
      errorClass = "FAILED_READ_FILE.PARQUET_COLUMN_DATA_TYPE_MISMATCH",
      messageParameters = Map(
        "path" -> path,
        "column" -> column,
        "expectedType" -> expectedType,
        "actualType" -> actualType),
      cause = e)
  }

  def arrowDataTypeMismatchError(
      operation: String,
      outputTypes: Seq[DataType],
      actualDataTypes: Seq[DataType]): Throwable = {
    new SparkException(
      errorClass = "ARROW_TYPE_MISMATCH",
      messageParameters = Map(
        "operation" -> operation,
        "outputTypes" -> outputTypes.mkString(", "),
        "actualDataTypes" -> actualDataTypes.mkString(", ")),
      cause = null)
  }

  def cannotReadFilesError(
      e: Throwable,
      path: String): Throwable = {
    new SparkException(
      errorClass = "FAILED_READ_FILE.NO_HINT",
      messageParameters = Map("path" -> path),
      cause = e)
  }

  def decompressionCodecForArchiveUnsupportedError(
      path: String): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "UNSUPPORTED_FEATURE.DECOMPRESSION_CODEC_FOR_ARCHIVE",
      messageParameters = Map("option" -> toDSOption("decompression"), "path" -> path))
  }

  def archiveWithDataSourceV2UnsupportedError(
      format: String, path: String): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "UNSUPPORTED_FEATURE.ARCHIVE_WITH_DATA_SOURCE_V2",
      messageParameters = Map(
        "path" -> path,
        "format" -> format,
        "config" -> toSQLConf(SQLConf.USE_V1_SOURCE_LIST.key)))
  }

  def decompressionCodecWithLegacyLineReaderError(): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "UNSUPPORTED_FEATURE.DECOMPRESSION_CODEC_WITH_LEGACY_LINE_READER",
      messageParameters = Map(
        "option" -> toDSOption("decompression"),
        "config" -> toSQLConf(SQLConf.HADOOP_LINE_RECORD_READER_ENABLED.key)))
  }

  def cannotReadZipEntry(entry: String, path: String): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "CANNOT_READ_ZIP_ENTRY",
      messageParameters = Map("entry" -> entry, "path" -> path))
  }

  def archiveEntrySizeMismatchError(status: FileStatus): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "ARCHIVE_ENTRY_SIZE_MISMATCH",
      messageParameters = Map("path" -> status.getPath.toString, "size" -> status.getLen.toString))
  }

  def cannotCreateColumnarReaderError(): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2065",
      messageParameters = Map.empty,
      cause = null)
  }

  def invalidNamespaceNameError(namespace: Array[String]): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "_LEGACY_ERROR_TEMP_2066",
      messageParameters = Map("namespace" -> namespace.quoted))
  }

  def unsupportedPartitionTransformError(
      transform: Transform): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "UNSUPPORTED_PARTITION_TRANSFORM",
      messageParameters = Map("transform" -> toSQLId(transform.toString)))
  }

  def missingDatabaseLocationError(): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException("_LEGACY_ERROR_TEMP_2068")
  }

  def cannotRemoveReservedPropertyError(property: String): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "CANNOT_REMOVE_RESERVED_PROPERTY",
      messageParameters = Map("property" -> property))
  }

  def writingJobFailedError(cause: Throwable): Throwable = {
    new SparkException(
      errorClass = "WRITING_JOB_FAILED",
      messageParameters = Map.empty,
      cause = cause)
  }

  def commitDeniedError(
      partId: Int, taskId: Long, attemptId: Int, stageId: Int, stageAttempt: Int): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2071",
      messageParameters = Map(
        "partId" -> partId.toString(),
        "taskId" -> taskId.toString(),
        "attemptId" -> attemptId.toString(),
        "stageId" -> stageId.toString(),
        "stageAttempt" -> stageAttempt.toString()),
      cause = null)
  }

  def cannotCreateJDBCTableWithPartitionsError(): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException("_LEGACY_ERROR_TEMP_2073")
  }

  def unsupportedUserSpecifiedSchemaError(): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException("_LEGACY_ERROR_TEMP_2074")
  }

  def writeUnsupportedForBinaryFileDataSourceError(): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException("UNSUPPORTED_FEATURE.WRITE_FOR_BINARY_SOURCE")
  }

  def fileLengthExceedsMaxLengthError(status: FileStatus, maxLength: Int): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2076",
      messageParameters = Map(
        "path" -> status.getPath.toString(),
        "len" -> status.getLen.toString(),
        "maxLength" -> maxLength.toString()),
      cause = null)
  }

  def unsupportedFieldNameError(fieldName: String): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "_LEGACY_ERROR_TEMP_2077",
      messageParameters = Map("fieldName" -> fieldName))
  }

  def cannotSpecifyBothJdbcTableNameAndQueryError(
      jdbcTableName: String, jdbcQueryString: String): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "_LEGACY_ERROR_TEMP_2078",
      messageParameters = Map(
        "jdbcTableName" -> jdbcTableName,
        "jdbcQueryString" -> jdbcQueryString))
  }

  def missingJdbcTableNameAndQueryError(
      jdbcTableName: String, jdbcQueryString: String): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "_LEGACY_ERROR_TEMP_2079",
      messageParameters = Map(
        "jdbcTableName" -> jdbcTableName,
        "jdbcQueryString" -> jdbcQueryString))
  }

  def jdbcWriteTableOptionMissingError(option: String): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "JDBC_WRITE_TABLE_OPTION_MISSING",
      messageParameters = Map("option" -> toDSOption(option)))
  }

  def emptyOptionError(optionName: String): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "_LEGACY_ERROR_TEMP_2080",
      messageParameters = Map("optionName" -> optionName))
  }

  def invalidJdbcTxnIsolationLevelError(
      jdbcTxnIsolationLevel: String, value: String): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "_LEGACY_ERROR_TEMP_2081",
      messageParameters = Map("value" -> value, "jdbcTxnIsolationLevel" -> jdbcTxnIsolationLevel))
  }

  def cannotGetJdbcTypeError(dt: DataType): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "_LEGACY_ERROR_TEMP_2082",
      messageParameters = Map("catalogString" -> dt.catalogString))
  }

  def unrecognizedSqlTypeError(jdbcTypeId: String, typeName: String): Throwable = {
    new SparkSQLException(
      errorClass = "UNRECOGNIZED_SQL_TYPE",
      messageParameters = Map("typeName" -> typeName, "jdbcType" -> jdbcTypeId))
  }

  def unsupportedJdbcTypeError(content: String): SparkSQLException = {
    new SparkSQLException(
      errorClass = "_LEGACY_ERROR_TEMP_2083",
      messageParameters = Map("content" -> content))
  }

  def hintUnsupportedForJdbcDialectError(jdbcDialect: String): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "HINT_UNSUPPORTED_FOR_JDBC_DIALECT",
      messageParameters = Map("jdbcDialect" -> jdbcDialect))
  }

  def unsupportedArrayElementTypeBasedOnBinaryError(dt: DataType): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "_LEGACY_ERROR_TEMP_2084",
      messageParameters = Map("catalogString" -> dt.catalogString))
  }

  def nestedArraysUnsupportedError(): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException("_LEGACY_ERROR_TEMP_2085")
  }

  def cannotTranslateNonNullValueForFieldError(pos: Int): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "_LEGACY_ERROR_TEMP_2086",
      messageParameters = Map("pos" -> pos.toString()))
  }

  def invalidJdbcNumPartitionsError(
      n: Int, jdbcNumPartitions: String): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "_LEGACY_ERROR_TEMP_2087",
      messageParameters = Map("n" -> n.toString(), "jdbcNumPartitions" -> jdbcNumPartitions))
  }

  def jdbcExternalEngineSyntaxError(
      jdbcQuery: String,
      cause: SQLException,
      isSchemaResolution: Boolean): SparkException = {
    jdbcExternalEngineError(
      "JDBC_EXTERNAL_ENGINE_SYNTAX_ERROR", jdbcQuery, cause, isSchemaResolution)
  }

  def jdbcExternalEnginePermissionError(
      jdbcQuery: String,
      cause: SQLException,
      isSchemaResolution: Boolean): SparkException = {
    jdbcExternalEngineError(
      "JDBC_EXTERNAL_ENGINE_PERMISSION_ERROR", jdbcQuery, cause, isSchemaResolution)
  }

  private def jdbcExternalEngineError(
      condition: String,
      jdbcQuery: String,
      cause: SQLException,
      isSchemaResolution: Boolean): SparkException = {
    val subClass =
      if (isSchemaResolution) "DURING_OUTPUT_SCHEMA_RESOLUTION" else "DURING_QUERY_EXECUTION"
    new SparkException(
      errorClass = s"$condition.$subClass",
      messageParameters = Map(
        "jdbcQuery" -> jdbcQuery,
        "externalEngineError" -> cause.getMessage.replaceAll("\\.+$", ""),
        "externalEngineSqlState" ->
          Option(cause.getSQLState).filter(_.nonEmpty).getOrElse("unknown")),
      cause = cause)
  }

  def multiActionAlterError(tableName: String): Throwable = {
    new SparkSQLFeatureNotSupportedException(
      errorClass = "UNSUPPORTED_FEATURE.MULTI_ACTION_ALTER",
      messageParameters = Map("tableName" -> tableName))
  }

  def unsupportedOperationForDataTypeError(
      dataType: DataType): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "_LEGACY_ERROR_TEMP_2089",
      messageParameters = Map("catalogString" -> dataType.catalogString))
  }

  def inputFilterNotFullyConvertibleError(owner: String): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2090",
      messageParameters = Map("owner" -> owner),
      cause = null)
  }

  def cannotReadFooterForFileError(file: Path, e: Exception): Throwable = {
    new SparkException(
      errorClass = "FAILED_READ_FILE.CANNOT_READ_FILE_FOOTER",
      messageParameters = Map("path" -> file.toString()),
      cause = e)
  }

  def foundDuplicateFieldInCaseInsensitiveModeError(
      requiredFieldName: String, matchedOrcFields: String): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "_LEGACY_ERROR_TEMP_2093",
      messageParameters = Map(
        "requiredFieldName" -> requiredFieldName,
        "matchedOrcFields" -> matchedOrcFields))
  }

  def foundDuplicateFieldInFieldIdLookupModeError(
      requiredId: Int, matchedFields: String): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "_LEGACY_ERROR_TEMP_2094",
      messageParameters = Map(
        "requiredId" -> requiredId.toString(),
        "matchedFields" -> matchedFields))
  }

  def parquetFieldRequestedMoreThanOnceError(
      requestedFields: Seq[String], parquetField: String): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "PARQUET_FIELD_REQUESTED_MORE_THAN_ONCE",
      messageParameters = Map(
        "requestedFields" -> requestedFields.map(f => toSQLId(Seq(f))).mkString(", "),
        "parquetField" -> toSQLId(Seq(parquetField)),
        "fieldIdReadConf" -> toSQLConf(SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key)))
  }

  def failedToMergeIncompatibleSchemasError(
      left: StructType, right: StructType, e: Throwable = null): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2095",
      messageParameters = Map("left" -> left.toString(), "right" -> right.toString()),
      cause = e)
  }

  def ddlUnsupportedTemporarilyError(
      ddl: String,
      tableName: String): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
      messageParameters = Map("tableName" -> toSQLId(tableName), "operation" -> ddl))
  }

  def unsupportedTableOperationError(
      catalog: CatalogPlugin,
      ident: Identifier,
      operation: String): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
      messageParameters = Map(
        "tableName" -> toSQLId((catalog.name +: ident.namespace.toSeq) :+ ident.name),
        "operation" -> operation))
  }

  def executeBroadcastTimeoutError(timeout: Long, ex: Option[TimeoutException]): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2097",
      messageParameters = Map(
        "timeout" -> timeout.toString(),
        "broadcastTimeout" -> toSQLConf(SQLConf.BROADCAST_TIMEOUT.key),
        "autoBroadcastJoinThreshold" -> toSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key)),
      cause = ex.orNull)
  }

  def cannotCompareCostWithTargetCostError(cost: String): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "_LEGACY_ERROR_TEMP_2098",
      messageParameters = Map("cost" -> cost))
  }

  def notSupportTypeError(dataType: DataType): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2100",
      messageParameters = Map("dataType" -> dataType.toString()),
      cause = null)
  }

  def notSupportNonPrimitiveTypeError(): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "_LEGACY_ERROR_TEMP_2101",
      messageParameters = Map.empty)
  }

  def useDictionaryEncodingWhenDictionaryOverflowError(): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2103",
      messageParameters = Map.empty,
      cause = null)
  }

  def endOfIteratorError(): Throwable = {
    new SparkException(
      errorClass = "INTERNAL_ERROR",
      messageParameters = Map("message" -> "End of the iterator."),
      cause = null)
  }

  def cannotAllocateMemoryToGrowBytesToBytesMapError(): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2105",
      messageParameters = Map.empty,
      cause = null)
  }

  def cannotAcquireMemoryToBuildUnsafeHashedRelationError(): Throwable = {
    new SparkOutOfMemoryError(
      "_LEGACY_ERROR_TEMP_2107",
      new java.util.HashMap[String, String]())
  }

  def aggregateOutOfMemoryError(): SparkOutOfMemoryError = {
    new SparkOutOfMemoryError(
      "AGGREGATE_OUT_OF_MEMORY",
      new java.util.HashMap[String, String]())
  }

  def cannotAcquireMemoryForWindowAggregateError(
      requestedBytes: Long,
      receivedBytes: Long,
      consumerBreakdown: String): SparkOutOfMemoryError = {
    new SparkOutOfMemoryError(
      "UNABLE_TO_ACQUIRE_MEMORY",
      java.util.Map.of(
        "requestedBytes", requestedBytes.toString,
        "receivedBytes", receivedBytes.toString,
        "consumerBreakdown", consumerBreakdown))
  }

  def rowLargerThan256MUnsupportedError(): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException("_LEGACY_ERROR_TEMP_2108")
  }

  def cannotBuildHashedRelationWithUniqueKeysExceededError(): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException("_LEGACY_ERROR_TEMP_2109")
  }

  def cannotBuildHashedRelationLargerThan8GError(): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException("_LEGACY_ERROR_TEMP_2110")
  }

  def failedToPushRowIntoRowQueueError(rowQueue: String): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2111",
      messageParameters = Map("rowQueue" -> rowQueue),
      cause = null)
  }

  def unexpectedWindowFunctionFrameError(frame: String): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "_LEGACY_ERROR_TEMP_2112",
      messageParameters = Map("frame" -> frame))
  }

  def cannotParseStatisticAsPercentileError(
      stats: String, e: NumberFormatException): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "UNRECOGNIZED_STATISTIC",
      messageParameters = Map("stats" -> toSQLValue(stats)),
      cause = e)
  }

  def statisticNotRecognizedError(stats: String): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "UNRECOGNIZED_STATISTIC",
      messageParameters = Map("stats" -> toSQLValue(stats)))
  }

  def unknownColumnError(unknownColumn: String): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "_LEGACY_ERROR_TEMP_2115",
      messageParameters = Map("unknownColumn" -> unknownColumn))
  }

  def unexpectedAccumulableUpdateValueError(o: Any): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "_LEGACY_ERROR_TEMP_2116",
      messageParameters = Map("o" -> o.toString()))
  }

  def exceedMapSizeLimitError(size: Int): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "_LEGACY_ERROR_TEMP_2126",
      messageParameters = Map(
        "size" -> size.toString(),
        "maxRoundedArrayLength" -> ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH.toString()))
  }

  def duplicateMapKeyFoundError(key: Any): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "DUPLICATED_MAP_KEY",
      messageParameters = Map(
        "key" -> key.toString(),
        "mapKeyDedupPolicy" -> toSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key)))
  }

  def mapDataKeyArrayLengthDiffersFromValueArrayLengthError(): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "_LEGACY_ERROR_TEMP_2128",
      messageParameters = Map.empty)
  }

  def registeringStreamingQueryListenerError(e: Exception): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2131",
      messageParameters = Map.empty,
      cause = e)
  }

  def concurrentQueryInstanceError(): Throwable = {
    new SparkConcurrentModificationException(
      errorClass = "CONCURRENT_QUERY",
      messageParameters = Map.empty[String, String])
  }

  def concurrentStreamLogUpdate(batchId: Long): Throwable = {
    new SparkException(
      errorClass = "CONCURRENT_STREAM_LOG_UPDATE",
      messageParameters = Map("batchId" -> batchId.toString),
      cause = null)
  }

  def cannotParseJsonArraysAsStructsError(recordStr: String): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "MALFORMED_RECORD_IN_PARSING.CANNOT_PARSE_JSON_ARRAYS_AS_STRUCTS",
      messageParameters = Map(
        "badRecord" -> recordStr,
        "failFastMode" -> FailFastMode.name))
  }

  def cannotParseStringAsDataTypeError(
      recordStr: String,
      fieldName: String,
      fieldValue: String,
      dataType: DataType): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "MALFORMED_RECORD_IN_PARSING.CANNOT_PARSE_STRING_AS_DATATYPE",
      messageParameters = Map(
        "badRecord" -> recordStr,
        "failFastMode" -> FailFastMode.name,
        "fieldName" -> toSQLId(Seq(fieldName)),
        "fieldValue" -> toSQLValue(fieldValue, StringType),
        "inputType" -> StringType.toString,
        "targetType" -> dataType.toString))
  }

  def emptyJsonFieldValueError(dataType: DataType): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "EMPTY_JSON_FIELD_VALUE",
      messageParameters = Map("dataType" -> toSQLType(dataType)))
  }

  def cannotParseJSONFieldError(parser: JsonParser, jsonType: JsonToken, dataType: DataType)
  : SparkRuntimeException = {
    cannotParseJSONFieldError(parser.currentName, parser.getText, jsonType, dataType)
  }

  def cannotParseJSONFieldError(
      fieldName: String,
      fieldValue: String,
      jsonType: JsonToken,
      dataType: DataType): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "CANNOT_PARSE_JSON_FIELD",
      messageParameters = Map(
        "fieldName" -> toSQLValue(fieldName, StringType),
        "fieldValue" -> fieldValue,
        "jsonType" -> jsonType.toString(),
        "dataType" -> toSQLType(dataType)))
  }

  def wrongDatatypeInSomeRows(pos: Int, dataType: DataType): SparkSQLException = {
    new SparkSQLException(
      errorClass = "COLUMN_ARRAY_ELEMENT_TYPE_MISMATCH",
      messageParameters = Map("pos" -> pos.toString(), "type" -> toSQLType(dataType)))
  }

  def rootConverterReturnNullError(): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "INVALID_JSON_ROOT_FIELD",
      messageParameters = Map.empty)
  }

  def invalidJsonFormatJsonValueError(
      functionName: String, position: Int, value: String): SparkRuntimeException = {
    // Bound the echoed value: a FORMAT JSON argument can be a large payload column, and inlining it
    // whole would bloat task-failure messages, logs, and UI/event metadata. Show a capped preview
    // plus the full length instead.
    val maxPreviewLen = 100
    val preview = if (value.length > maxPreviewLen) {
      s"${value.take(maxPreviewLen)}... (${value.length} characters)"
    } else {
      value
    }
    new SparkRuntimeException(
      errorClass = "INVALID_JSON_FORMAT_JSON_VALUE",
      messageParameters = Map(
        "functionName" -> toSQLId(functionName),
        "position" -> position.toString,
        "value" -> toSQLValue(preview, StringType)))
  }

  def paramExceedOneCharError(paramName: String, actualValue: String): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "OPTION_VALUE_EXCEEDS_ONE_CHARACTER",
      messageParameters = Map(
        "paramName" -> paramName,
        "actualValue" -> actualValue))
  }

  def paramIsNotIntegerError(paramName: String, value: String): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "_LEGACY_ERROR_TEMP_2146",
      messageParameters = Map(
        "paramName" -> paramName,
        "value" -> value))
  }

  def paramIsNotBooleanValueError(paramName: String): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2147",
      messageParameters = Map(
        "paramName" -> paramName),
      cause = null)
  }

  def foundNullValueForNotNullableFieldError(name: String): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "_LEGACY_ERROR_TEMP_2148",
      messageParameters = Map(
        "name" -> name))
  }

  def malformedCSVRecordError(badRecord: String): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "MALFORMED_CSV_RECORD",
      messageParameters = Map("badRecord" -> badRecord))
  }

  def expressionDecodingError(e: Exception, expressions: Seq[Expression]): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "EXPRESSION_DECODING_FAILED",
      messageParameters = Map(
        "expressions" -> expressions.map(
          _.simpleString(SQLConf.get.maxToStringFields)).mkString("\n")),
      cause = e)
  }

  def expressionEncodingError(e: Exception, expressions: Seq[Expression]): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "EXPRESSION_ENCODING_FAILED",
      messageParameters = Map(
        "expressions" -> expressions.map(
          _.simpleString(SQLConf.get.maxToStringFields)).mkString("\n")),
      cause = e)
  }

  def classHasUnexpectedSerializerError(
      clsName: String, objSerializer: Expression): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "UNEXPECTED_SERIALIZER_FOR_CLASS",
      messageParameters = Map(
        "className" -> clsName,
        "expr" -> toSQLExpr(objSerializer)))
  }

  def unsupportedOperandTypeForSizeFunctionError(
      dataType: DataType): Throwable = {
    SparkException.internalError(
      s"The size function doesn't support the operand type ${toSQLType(dataType)}")
  }

  def unexpectedValueForStartInFunctionError(prettyName: String): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "INVALID_PARAMETER_VALUE.START",
      messageParameters = Map(
        "parameter" -> toSQLId("start"),
        "functionName" -> toSQLId(prettyName)))
  }

  def unexpectedValueForLengthInFunctionError(
      prettyName: String, length: Int): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "INVALID_PARAMETER_VALUE.LENGTH",
      messageParameters = Map(
        "parameter" -> toSQLId("length"),
        "length" -> length.toString,
        "functionName" -> toSQLId(prettyName)))
  }

  def invalidElementCountForTrimArrayError(
      prettyName: String, numElements: Int, length: Int): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "INVALID_PARAMETER_VALUE.TRIM_ARRAY_LENGTH",
      messageParameters = Map(
        "parameter" -> toSQLId("n"),
        "functionName" -> toSQLId(prettyName),
        "numElements" -> numElements.toString,
        "length" -> length.toString))
  }

  def invalidIndexOfZeroError(context: QueryContext): RuntimeException = {
    new SparkRuntimeException(
      errorClass = "INVALID_INDEX_OF_ZERO",
      cause = null,
      messageParameters = Map.empty,
      context = getQueryContext(context),
      summary = getSummary(context))
  }

  def arrayFunctionWithElementsExceedLimitError(
    prettyName: String, numberOfElements: Long): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "COLLECTION_SIZE_LIMIT_EXCEEDED.FUNCTION",
      messageParameters = Map(
        "numberOfElements" -> numberOfElements.toString(),
        "maxRoundedArrayLength" -> ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH.toString(),
        "functionName" -> toSQLId(prettyName)
      ))
  }

  def createArrayWithElementsExceedLimitError(
    prettyName: String, count: Any): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "COLLECTION_SIZE_LIMIT_EXCEEDED.PARAMETER",
      messageParameters = Map(
        "numberOfElements" -> count.toString,
        "functionName" -> toSQLId(prettyName),
        "maxRoundedArrayLength" -> ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH.toString(),
        "parameter" -> toSQLId("count")
      ))
  }

  def initialTypeNotTargetDataTypeError(
      dataType: DataType, target: String): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "_LEGACY_ERROR_TEMP_2163",
      messageParameters = Map(
        "dataType" -> dataType.catalogString,
        "target" -> target))
  }

  def initialTypeNotTargetDataTypesError(dataType: DataType): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "_LEGACY_ERROR_TEMP_2164",
      messageParameters = Map(
        "dataType" -> dataType.catalogString,
        "arrayType" -> ArrayType.simpleString,
        "structType" -> StructType.simpleString,
        "mapType" -> MapType.simpleString))
  }

  def malformedRecordsDetectedInSchemaInferenceError(e: Throwable, badRecord: String): Throwable = {
    new SparkException(
      errorClass = "MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION",
      messageParameters = Map(
        "badRecord" -> badRecord,
        "failFastMode" -> FailFastMode.name),
      cause = e)
  }

  def malformedJSONError(): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2166",
      messageParameters = Map.empty,
      cause = null)
  }

  def malformedRecordsDetectedInSchemaInferenceError(dataType: DataType): Throwable = {
    new SparkException(
      errorClass = "INVALID_JSON_RECORD_TYPE",
      messageParameters = Map(
        "failFastMode" -> FailFastMode.name,
        "invalidType" -> toSQLType(dataType)),
      cause = null)
  }

  def decorrelateInnerQueryThroughPlanUnsupportedError(
      plan: LogicalPlan): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "_LEGACY_ERROR_TEMP_2168",
      messageParameters = Map(
        "plan" -> plan.nodeName))
  }

  def methodCalledInAnalyzerNotAllowedError(): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "_LEGACY_ERROR_TEMP_2169",
      messageParameters = Map.empty)
  }

  def cannotSafelyMergeSerdePropertiesError(
      props1: Map[String, String],
      props2: Map[String, String],
      conflictKeys: Set[String]): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "_LEGACY_ERROR_TEMP_2170",
      messageParameters = Map(
        "props1" -> props1.map { case (k, v) => s"$k=$v" }.mkString("{", ",", "}"),
        "props2" -> props2.map { case (k, v) => s"$k=$v" }.mkString("{", ",", "}"),
        "conflictKeys" -> conflictKeys.mkString(", ")))
  }

  def pairUnsupportedAtFunctionError(
      r1: ValueInterval,
      r2: ValueInterval,
      function: String): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "_LEGACY_ERROR_TEMP_2171",
      messageParameters = Map(
        "r1" -> r1.toString(),
        "r2" -> r2.toString(),
        "function" -> function))
  }

  def onceStrategyIdempotenceIsBrokenForBatchError[TreeType <: TreeNode[_]](
      batchName: String, plan: TreeType, reOptimized: TreeType): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "_LEGACY_ERROR_TEMP_2172",
      messageParameters = Map(
        "batchName" -> batchName,
        "plan" -> sideBySide(plan.treeString, reOptimized.treeString).mkString("\n")))
  }

  def ruleIdNotFoundForRuleError(ruleName: String): Throwable = {
    new SparkException(
      errorClass = "RULE_ID_NOT_FOUND",
      messageParameters = Map("ruleName" -> ruleName),
      cause = null)
  }

  def cannotCreateArrayWithElementsExceedLimitError(
      numElements: Long, additionalErrorMessage: String): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "_LEGACY_ERROR_TEMP_2176",
      messageParameters = Map(
        "numElements" -> numElements.toString(),
        "maxRoundedArrayLength"-> ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH.toString(),
        "additionalErrorMessage" -> additionalErrorMessage))
  }

  def malformedRecordsDetectedInRecordParsingError(
      badRecord: String, e: Throwable): Throwable = {
    new SparkException(
      errorClass = "MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION",
      messageParameters = Map(
        "badRecord" -> badRecord,
        "failFastMode" -> FailFastMode.name),
      cause = e)
  }

  def jsonQueryOnEmptyError(functionName: String, path: String, cause: Throwable): Throwable = {
    new SparkRuntimeException(
      errorClass = "JSON_QUERY_ON_ERROR.EMPTY",
      messageParameters = Map("functionName" -> toSQLId(functionName), "path" -> toSQLValue(path)),
      cause = cause)
  }

  def jsonQueryOnErrorError(functionName: String, path: String, cause: Throwable): Throwable = {
    new SparkRuntimeException(
      errorClass = "JSON_QUERY_ON_ERROR.ERROR",
      messageParameters = Map("functionName" -> toSQLId(functionName), "path" -> toSQLValue(path)),
      cause = cause)
  }

  def jsonValueOnEmptyError(functionName: String, path: String, cause: Throwable): Throwable = {
    new SparkRuntimeException(
      errorClass = "JSON_VALUE_ON_ERROR.EMPTY",
      messageParameters = Map("functionName" -> toSQLId(functionName), "path" -> toSQLValue(path)),
      cause = cause)
  }

  def jsonValueOnErrorError(functionName: String, path: String, cause: Throwable): Throwable = {
    new SparkRuntimeException(
      errorClass = "JSON_VALUE_ON_ERROR.ERROR",
      messageParameters = Map("functionName" -> toSQLId(functionName), "path" -> toSQLValue(path)),
      cause = cause)
  }

  def jsonExistsOnError(functionName: String, path: String): Throwable = {
    new SparkRuntimeException(
      errorClass = "JSON_EXISTS_ON_ERROR",
      messageParameters = Map("functionName" -> toSQLId(functionName), "path" -> toSQLValue(path)))
  }

  // Returns the concrete `SparkRuntimeException` (not `Throwable`) so generated code can `throw` it
  // without a checked-exception declaration (see `JsonObjectKeyGuard.doGenCode`).
  def jsonObjectNullKeyError(): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "JSON_OBJECT_NULL_KEY",
      messageParameters = Map.empty)
  }

  def invalidKerberosConfigForHiveServer2Error(): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2179",
      messageParameters = Map.empty,
      cause = null)
  }

  def parentSparkUIToAttachTabNotFoundError(): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2180",
      messageParameters = Map.empty,
      cause = null)
  }

  def inferSchemaUnsupportedForHiveError(): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException("_LEGACY_ERROR_TEMP_2181")
  }

  def requestedPartitionsMismatchTablePartitionsError(
      table: CatalogTable, partition: Map[String, Option[String]]): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2182",
      messageParameters = Map(
        "tableIdentifier" -> table.identifier.table,
        "partitionKeys" -> partition.keys.mkString(","),
        "partitionColumnNames" -> table.partitionColumnNames.mkString(",")),
      cause = null)
  }

  def dynamicPartitionKeyNotAmongWrittenPartitionPathsError(key: String): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2183",
      messageParameters = Map(
        "key" -> toSQLValue(key, StringType)),
      cause = null)
  }

  def cannotRemovePartitionDirError(partitionPath: Path): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "_LEGACY_ERROR_TEMP_2184",
      messageParameters = Map(
        "partitionPath" -> partitionPath.toString()))
  }

  def cannotCreateStagingDirError(message: String, e: IOException): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "_LEGACY_ERROR_TEMP_2185",
      messageParameters = Map(
        "message" -> message),
      cause = e)
  }

  def serDeInterfaceNotFoundError(e: NoClassDefFoundError): SparkClassNotFoundException = {
    new SparkClassNotFoundException(
      errorClass = "INTERNAL_ERROR_SERDE_INTERFACE_NOT_FOUND",
      messageParameters = Map.empty[String, String],
      cause = e)
  }

  def convertHiveTableToCatalogTableError(
      e: SparkException, dbName: String, tableName: String): Throwable = {
    new SparkException(
      errorClass = "INTERNAL_ERROR_INVALID_HIVE_COLUMN_TYPE",
      messageParameters = Map(
        "dbName" -> dbName,
        "tableName" -> tableName),
      cause = e)
  }

  def cannotRecognizeHiveTypeError(
      e: ParseException, fieldType: String, fieldName: String): Throwable = {
    new SparkException(
      errorClass = "CANNOT_RECOGNIZE_HIVE_TYPE",
      messageParameters = Map(
        "fieldType" -> toSQLType(fieldType),
        "fieldName" -> toSQLId(fieldName)),
      cause = e)
  }

  def unsupportedHiveTypeError(fieldType: String, fieldName: String): Throwable = {
    new SparkUnsupportedOperationException(
      errorClass = "UNSUPPORTED_HIVE_TYPE",
      messageParameters = Map(
        "fieldType" -> toSQLType(fieldType),
        "fieldName" -> toSQLId(fieldName)))
  }
  def getTablesByTypeUnsupportedByHiveVersionError(): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "GET_TABLES_BY_TYPE_UNSUPPORTED_BY_HIVE_VERSION")
  }

  def invalidPartitionFilterError(): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException("INTERNAL_ERROR_INVALID_PARTITION_FILTER_VALUE")
  }

  def getPartitionMetadataByFilterError(e: Exception): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "INTERNAL_ERROR_HIVE_METASTORE_PARTITION_FILTER",
      messageParameters = Map(
        "hiveMetastorePartitionPruningFallbackOnException" ->
          SQLConf.HIVE_METASTORE_PARTITION_PRUNING_FALLBACK_ON_EXCEPTION.key),
      cause = e)
  }

  def unsupportedHiveMetastoreVersionError(
      version: String, key: String): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "_LEGACY_ERROR_TEMP_2194",
      messageParameters = Map(
        "version" -> version,
        "key" -> key))
  }

  def loadHiveClientCausesNoClassDefFoundError(
      cnf: NoClassDefFoundError,
      execJars: Seq[URL],
      key: String,
      e: InvocationTargetException): SparkClassNotFoundException = {
    new SparkClassNotFoundException(
      errorClass = "_LEGACY_ERROR_TEMP_2195",
      messageParameters = Map(
        "cnf" -> cnf.toString(),
        "execJars" -> execJars.mkString(", "),
        "key" -> key),
      cause = e)
  }

  def cannotFetchTablesOfDatabaseError(dbName: String, e: Exception): Throwable = {
    new SparkException(
      errorClass = "UNABLE_TO_FETCH_HIVE_TABLES",
      messageParameters = Map(
        "dbName" -> dbName),
      cause = e)
  }

  def renamePathAsExistsPathError(srcPath: Path, dstPath: Path): Throwable = {
    new SparkFileAlreadyExistsException(
      errorClass = "FAILED_RENAME_PATH",
      messageParameters = Map(
        "sourcePath" -> srcPath.toString,
        "targetPath" -> dstPath.toString))
  }

  def renameAsExistsPathError(dstPath: Path): SparkFileAlreadyExistsException = {
    new SparkFileAlreadyExistsException(
      errorClass = "_LEGACY_ERROR_TEMP_2198",
      messageParameters = Map(
        "dstPath" -> dstPath.toString()))
  }

  def renameSrcPathNotFoundError(srcPath: Path): Throwable = {
    new SparkFileNotFoundException(
      errorClass = "RENAME_SRC_PATH_NOT_FOUND",
      messageParameters = Map("sourcePath" -> srcPath.toString))
  }

  def failedRenameTempFileError(srcPath: Path, dstPath: Path): Throwable = {
    new SparkException(
      errorClass = "FAILED_RENAME_TEMP_FILE",
      messageParameters = Map(
        "srcPath" -> srcPath.toString(),
        "dstPath" -> dstPath.toString()),
      cause = null)
  }

  def legacyMetadataPathExistsError(metadataPath: Path, legacyMetadataPath: Path): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2200",
      messageParameters = Map(
        "metadataPath" -> metadataPath.toString(),
        "legacyMetadataPath" -> legacyMetadataPath.toString(),
        "StreamingCheckpointEscapedPathCheckEnabled" ->
          SQLConf.STREAMING_CHECKPOINT_ESCAPED_PATH_CHECK_ENABLED.key),
      cause = null)
  }

  def partitionColumnNotFoundInSchemaError(
      col: String, schema: StructType): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "_LEGACY_ERROR_TEMP_2201",
      messageParameters = Map(
        "col" -> col,
        "schema" -> schema.toString()))
  }

  def stateNotDefinedOrAlreadyRemovedError(): Throwable = {
      new NoSuchElementException("State is either not defined or has already been removed")
  }

  def statefulOperatorNotMatchInStateMetadataError(
      opsInMetadataSeq: Map[Long, String],
      opsInCurBatchSeq: Map[Long, String]): SparkRuntimeException = {
    def formatPairString(pair: (Long, String)): String
    = s"(OperatorId: ${pair._1} -> OperatorName: ${pair._2})"
    new SparkRuntimeException(
      errorClass = s"STREAMING_STATEFUL_OPERATOR_NOT_MATCH_IN_STATE_METADATA",
      messageParameters = Map(
        "OpsInMetadataSeq" -> opsInMetadataSeq.map(formatPairString).mkString(", "),
        "OpsInCurBatchSeq" -> opsInCurBatchSeq.map(formatPairString).mkString(", "))
    )
  }

  def cannotSetTimeoutDurationError(): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(errorClass = "_LEGACY_ERROR_TEMP_2203")
  }

  def cannotGetEventTimeWatermarkError(): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(errorClass = "_LEGACY_ERROR_TEMP_2204")
  }

  def cannotSetTimeoutTimestampError(): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(errorClass = "_LEGACY_ERROR_TEMP_2205")
  }

  def batchMetadataFileNotFoundError(batchMetadataFile: Path): SparkFileNotFoundException = {
    new SparkFileNotFoundException(
      errorClass = "BATCH_METADATA_NOT_FOUND",
      messageParameters = Map(
        "batchMetadataFile" -> batchMetadataFile.toString()))
  }

  def multiStreamingQueriesUsingPathConcurrentlyError(
      path: String, e: FileAlreadyExistsException): SparkConcurrentModificationException = {
    new SparkConcurrentModificationException(
      errorClass = "_LEGACY_ERROR_TEMP_2207",
      messageParameters = Map(
        "path" -> path),
      cause = e)
  }

  def addFilesWithAbsolutePathUnsupportedError(
      commitProtocol: String): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "_LEGACY_ERROR_TEMP_2208",
      messageParameters = Map(
        "commitProtocol" -> commitProtocol))
  }

  def microBatchUnsupportedByDataSourceError(
      srcName: String,
      disabledSources: String,
      table: Table): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "_LEGACY_ERROR_TEMP_2209",
      messageParameters = Map(
        "srcName" -> srcName,
        "disabledSources" -> disabledSources,
        "table" -> table.toString()))
  }

  def cannotExecuteStreamingRelationExecError(): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(errorClass = "_LEGACY_ERROR_TEMP_2210")
  }

  def unsupportedOutputModeForStreamingOperationError(
      outputMode: OutputMode,
      operation: String): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION",
      messageParameters = Map(
        "outputMode" -> outputMode.toString().toLowerCase(Locale.ROOT),
        "operation" -> operation))
  }

  def pythonStreamingDataSourceRuntimeError(
      action: String,
      message: String): SparkException = {
    new SparkException(
      errorClass = "PYTHON_STREAMING_DATA_SOURCE_RUNTIME_ERROR",
      messageParameters = Map("action" -> action, "msg" -> message),
      cause = null)
  }

  def invalidCatalogNameError(name: String): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2212",
      messageParameters = Map(
        "name" -> name),
      cause = null)
  }

  def catalogNotFoundError(name: String): Throwable = {
    new CatalogNotFoundException(
      errorClass = "CATALOG_NOT_FOUND",
      messageParameters = Map(
        "catalogName" -> toSQLId(name),
        "config" -> toSQLConf(s"spark.sql.catalog.$name")))
  }

  def catalogPluginClassNotImplementedError(name: String, pluginClassName: String): Throwable = {
    new SparkException(
      errorClass = "CANNOT_LOAD_CATALOG.NOT_A_CATALOG_PLUGIN",
      messageParameters = Map(
        "name" -> name,
        "pluginClassName" -> pluginClassName),
      cause = null)
  }

  def catalogPluginClassNotFoundForCatalogError(
      name: String,
      pluginClassName: String,
      e: Exception): Throwable = {
    new SparkException(
      errorClass = "CANNOT_LOAD_CATALOG.PLUGIN_CLASS_NOT_FOUND",
      messageParameters = Map(
        "name" -> name,
        "pluginClassName" -> pluginClassName),
      cause = e)
  }

  def catalogFailToFindPublicNoArgConstructorError(
      name: String,
      pluginClassName: String,
      e: Exception): Throwable = {
    new SparkException(
      errorClass = "CANNOT_LOAD_CATALOG.CONSTRUCTOR_NOT_FOUND",
      messageParameters = Map(
        "name" -> name,
        "pluginClassName" -> pluginClassName),
      cause = e)
  }

  def catalogFailToCallPublicNoArgConstructorError(
      name: String,
      pluginClassName: String,
      e: Exception): Throwable = {
    new SparkException(
      errorClass = "CANNOT_LOAD_CATALOG.CONSTRUCTOR_NOT_ACCESSIBLE",
      messageParameters = Map(
        "name" -> name,
        "pluginClassName" -> pluginClassName),
      cause = e)
  }

  def cannotInstantiateAbstractCatalogPluginClassError(
      name: String,
      pluginClassName: String,
      e: Exception): Throwable = {
    new SparkException(
      errorClass = "CANNOT_LOAD_CATALOG.ABSTRACT_CLASS",
      messageParameters = Map(
        "name" -> name,
        "pluginClassName" -> pluginClassName),
      cause = e.getCause)
  }

  def failedToInstantiateConstructorForCatalogError(
      name: String,
      pluginClassName: String,
      e: Exception): Throwable = {
    new SparkException(
      errorClass = "CANNOT_LOAD_CATALOG.CONSTRUCTOR_FAILURE",
      messageParameters = Map(
        "name" -> name,
        "pluginClassName" -> pluginClassName),
      cause = e.getCause)
  }

  def noSuchElementExceptionError(): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2220",
      messageParameters = Map.empty,
      cause = null)
  }

  def sqlConfigNotFoundError(key: String): SparkNoSuchElementException = {
    new SparkNoSuchElementException(
      errorClass = "SQL_CONF_NOT_FOUND",
      messageParameters = Map("sqlConf" -> toSQLConf(key)))
  }

  def cannotMutateReadOnlySQLConfError(): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(errorClass = "_LEGACY_ERROR_TEMP_2222")
  }

  def cannotCloneOrCopyReadOnlySQLConfError(): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(errorClass = "_LEGACY_ERROR_TEMP_2223")
  }

  def cannotGetSQLConfInSchedulerEventLoopThreadError(): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "_LEGACY_ERROR_TEMP_2224",
      messageParameters = Map.empty,
      cause = null)
  }

  def onlySupportDataSourcesProvidingFileFormatError(providingClass: String): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2233",
      messageParameters = Map(
        "providingClass" -> providingClass),
      cause = null)
  }

  def cannotRestorePermissionsForPathError(permission: FsPermission, path: Path): Throwable = {
    new SparkSecurityException(
      errorClass = "CANNOT_RESTORE_PERMISSIONS_FOR_PATH",
      messageParameters = Map(
        "permission" -> permission.toString,
        "path" -> path.toString))
  }

  def failToSetOriginalACLBackError(
      aclEntries: String, path: Path, e: Throwable): SparkSecurityException = {
    new SparkSecurityException(
      errorClass = "_LEGACY_ERROR_TEMP_2234",
      messageParameters = Map(
        "aclEntries" -> aclEntries,
        "path" -> path.toString(),
        "message" -> e.getMessage))
  }

  def multiFailuresInStageMaterializationError(errors: Seq[Throwable]): Throwable = {
    val failureDetails = errors.zipWithIndex.map { case (error, index) =>
      s"\n  ${index + 1}. ${error.getClass.getSimpleName}: ${error.getMessage}"
    }.mkString("")

    new SparkException(
      errorClass = "STAGE_MATERIALIZATION_MULTIPLE_FAILURES",
      messageParameters = Map(
        "failureCount" -> errors.size.toString,
        "failureDetails" -> failureDetails
      ),
      cause = errors.head)
  }

  def unrecognizedCompressionSchemaTypeIDError(typeId: Int): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "_LEGACY_ERROR_TEMP_2236",
      messageParameters = Map(
        "typeId" -> typeId.toString()))
  }

  def getParentLoggerNotImplementedError(
      className: String): SparkSQLFeatureNotSupportedException = {
    new SparkSQLFeatureNotSupportedException(
      errorClass = "_LEGACY_ERROR_TEMP_2237",
      messageParameters = Map(
        "className" -> className))
  }

  def cannotCreateParquetConverterForTypeError(
      t: DecimalType, parquetType: String): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "PARQUET_CONVERSION_FAILURE.WITHOUT_DECIMAL_METADATA",
      messageParameters = Map(
        "dataType" -> toSQLType(t),
        "parquetType" -> parquetType))
  }

  def cannotCreateParquetConverterForDecimalTypeError(
      t: DecimalType, parquetType: String): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "PARQUET_CONVERSION_FAILURE.DECIMAL",
      messageParameters = Map(
        "dataType" -> toSQLType(t),
        "parquetType" -> parquetType))
  }

  def cannotCreateParquetConverterForDataTypeError(
      t: DataType, parquetType: String): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "PARQUET_CONVERSION_FAILURE.UNSUPPORTED",
      messageParameters = Map(
        "dataType" -> toSQLType(t),
        "parquetType" -> parquetType))
  }

  def cannotAddMultiPartitionsOnNonatomicPartitionTableError(
      tableName: String): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "_LEGACY_ERROR_TEMP_2241",
      messageParameters = Map(
        "tableName" -> tableName))
  }

  def userSpecifiedSchemaUnsupportedByDataSourceError(
      provider: TableProvider): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "_LEGACY_ERROR_TEMP_2242",
      messageParameters = Map(
        "provider" -> provider.getClass.getSimpleName))
  }

  def cannotDropMultiPartitionsOnNonatomicPartitionTableError(
      tableName: String): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "_LEGACY_ERROR_TEMP_2243",
      messageParameters = Map(
        "tableName" -> tableName))
  }

  def truncateMultiPartitionUnsupportedError(
      tableName: String): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "_LEGACY_ERROR_TEMP_2244",
      messageParameters = Map(
        "tableName" -> tableName))
  }

  def overwriteTableByUnsupportedExpressionError(table: Table): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2245",
      messageParameters = Map(
        "table" -> table.toString()),
      cause = null)
  }

  def dynamicPartitionOverwriteUnsupportedByTableError(table: Table): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2246",
      messageParameters = Map(
        "table" -> table.toString()),
      cause = null)
  }

  def failedMergingSchemaError(
      leftSchema: StructType,
      rightSchema: StructType,
      e: SparkException): Throwable = {
    new SparkException(
      errorClass = "CANNOT_MERGE_SCHEMAS",
      messageParameters = Map("left" -> toSQLType(leftSchema), "right" -> toSQLType(rightSchema)),
      cause = e)
  }

  def cannotBroadcastTableOverMaxTableRowsError(
      maxBroadcastTableRows: Long, numRows: Long): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2248",
      messageParameters = Map(
        "maxBroadcastTableRows" -> maxBroadcastTableRows.toString(),
        "numRows" -> numRows.toString()),
      cause = null)
  }

  def cannotBroadcastTableOverMaxTableBytesError(
      maxBroadcastTableBytes: Long, dataSize: Long): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2249",
      messageParameters = Map(
        "maxBroadcastTableBytes" -> Utils.bytesToString(maxBroadcastTableBytes),
        "dataSize" -> Utils.bytesToString(dataSize)),
      cause = null)
  }

  def notEnoughMemoryToBuildAndBroadcastTableError(
      oe: OutOfMemoryError, tables: Seq[TableIdentifier]): Throwable = {
    val analyzeTblMsg = if (tables.nonEmpty) {
      " or analyze these tables through: " +
        s"`${tables.map(t => s"ANALYZE TABLE $t COMPUTE STATISTICS;").mkString(" ")}`"
    } else {
      ""
    }
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2250",
      messageParameters = Map(
        "autoBroadcastJoinThreshold" -> SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key,
        "driverMemory" -> SparkLauncher.DRIVER_MEMORY,
        "analyzeTblMsg" -> analyzeTblMsg),
      cause = oe.getCause)
  }

  def executeCodePathUnsupportedError(execName: String): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "_LEGACY_ERROR_TEMP_2251",
      messageParameters = Map(
        "execName" -> execName))
  }

  def cannotMergeClassWithOtherClassError(
      className: String, otherClass: String): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "_LEGACY_ERROR_TEMP_2252",
      messageParameters = Map(
        "className" -> className,
        "otherClass" -> otherClass))
  }

  def continuousProcessingUnsupportedByDataSourceError(
      sourceName: String): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "_LEGACY_ERROR_TEMP_2253",
      messageParameters = Map(
        "sourceName" -> sourceName))
  }

  def failedToReadDataError(failureReason: Throwable): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2254",
      messageParameters = Map.empty,
      cause = failureReason)
  }

  def failedToGenerateEpochMarkerError(failureReason: Throwable): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2255",
      messageParameters = Map.empty,
      cause = failureReason)
  }

  def foreachWriterAbortedDueToTaskFailureError(): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2256",
      messageParameters = Map.empty,
      cause = null)
  }

  def incorrectRampUpRate(rowsPerSecond: Long,
      maxSeconds: Long,
      rampUpTimeSeconds: Long): Throwable = {
    new SparkRuntimeException(
      errorClass = "INCORRECT_RAMP_UP_RATE",
      messageParameters = Map(
        "rowsPerSecond" -> rowsPerSecond.toString,
        "maxSeconds" -> maxSeconds.toString,
        "rampUpTimeSeconds" -> rampUpTimeSeconds.toString
      ))
  }

  def incorrectEndOffset(rowsPerSecond: Long,
      maxSeconds: Long,
      endSeconds: Long): Throwable = {
    SparkException.internalError(
      s"Max offset with ${rowsPerSecond.toString} rowsPerSecond is ${maxSeconds.toString}, " +
        s"but it's ${endSeconds.toString} now.")
  }

  def failedToReadDeltaFileKeySizeError(
      fileToRead: Path,
      clazz: String,
      keySize: Int): Throwable = {
    new SparkException(
      errorClass = "CANNOT_LOAD_STATE_STORE.CANNOT_READ_DELTA_FILE_KEY_SIZE",
      messageParameters = Map(
        "fileToRead" -> fileToRead.toString(),
        "clazz" -> clazz,
        "keySize" -> keySize.toString),
      cause = null)
  }

  def failedToReadDeltaFileNotExistsError(
      fileToRead: Path,
      clazz: String,
      f: Throwable): Throwable = {
    new SparkException(
      errorClass = "CANNOT_LOAD_STATE_STORE.CANNOT_READ_DELTA_FILE_NOT_EXISTS",
      messageParameters = Map(
        "fileToRead" -> fileToRead.toString(),
        "clazz" -> clazz),
      cause = f)
  }

  def failedToReadSnapshotFileKeySizeError(
      fileToRead: Path,
      clazz: String,
      keySize: Int): Throwable = {
    new SparkException(
      errorClass = "CANNOT_LOAD_STATE_STORE.CANNOT_READ_SNAPSHOT_FILE_KEY_SIZE",
      messageParameters = Map(
        "fileToRead" -> fileToRead.toString(),
        "clazz" -> clazz,
        "keySize" -> keySize.toString),
      cause = null)
  }

  def failedToReadSnapshotFileValueSizeError(
      fileToRead: Path,
      clazz: String,
      valueSize: Int): Throwable = {
    new SparkException(
      errorClass = "CANNOT_LOAD_STATE_STORE.CANNOT_READ_SNAPSHOT_FILE_VALUE_SIZE",
      messageParameters = Map(
        "fileToRead" -> fileToRead.toString(),
        "clazz" -> clazz,
        "valueSize" -> valueSize.toString),
      cause = null)
  }

  def failedToReadStreamingStateFileError(fileToRead: Path, f: Throwable): Throwable = {
    new SparkException(
      errorClass = "CANNOT_LOAD_STATE_STORE.CANNOT_READ_STREAMING_STATE_FILE",
      messageParameters = Map("fileToRead" -> fileToRead.toString()),
      cause = f)
  }

  def failedToCommitStateFileError(providerClass: String, f: Throwable): Throwable = {
    new SparkException(
      errorClass = "CANNOT_WRITE_STATE_STORE.CANNOT_COMMIT",
      messageParameters = Map("providerClass" -> providerClass),
      cause = f)
  }

  def unfinishedRepartitionDetectedError(batchId: Long, lastCommittedBatchId: Long): Throwable = {
    new SparkException(
      errorClass = "STREAMING_UNFINISHED_REPARTITION_DETECTED",
      messageParameters = Map(
        "batchId" -> batchId.toString,
        "lastCommittedBatchId" -> lastCommittedBatchId.toString),
      cause = null)
  }

  def streamingScanMissingColumnsError(source: Seq[String], columns: Seq[String]): Throwable = {
    new SparkException(
      errorClass = "STREAMING_SCAN_MISSING_COLUMNS",
      messageParameters = Map(
        "columns" -> columns.map(column => toSQLId(Seq(column))).mkString(", "),
        "source" -> toSQLId(source),
        "config" -> toSQLConf(SQLConf.STREAMING_V2_COLUMN_PRUNING_ENABLED.key)),
      cause = null)
  }

  def streamingScanFiltersChangedError(
      source: Seq[String],
      filters: Seq[Expression],
      cause: Throwable = null): Throwable = {
    new SparkException(
      errorClass = "STREAMING_SCAN_FILTERS_CHANGED",
      messageParameters = Map(
        "filters" -> filters.map(toSQLExpr).mkString(", "),
        "source" -> toSQLId(source),
        "config" -> toSQLConf(SQLConf.STREAMING_V2_FILTER_PUSHDOWN_ENABLED.key)),
      cause = cause)
  }

  def streamingScanInvalidReadSchemaError(
      source: Seq[String],
      reason: String,
      cause: Throwable = null): Throwable = {
    new SparkException(
      errorClass = "STREAMING_SCAN_INVALID_READ_SCHEMA",
      messageParameters = Map(
        "source" -> toSQLId(source),
        "reason" -> reason,
        "config" -> toSQLConf(SQLConf.STREAMING_V2_COLUMN_PRUNING_ENABLED.key)),
      cause = cause)
  }

  def cannotPurgeAsBreakInternalStateError(): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(errorClass = "_LEGACY_ERROR_TEMP_2260")
  }

  def cleanUpSourceFilesUnsupportedError(): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(errorClass = "_LEGACY_ERROR_TEMP_2261")
  }

  def latestOffsetNotCalledError(): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(errorClass = "_LEGACY_ERROR_TEMP_2262")
  }

  def legacyCheckpointDirectoryExistsError(
      checkpointPath: Path, legacyCheckpointDir: String): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2263",
      messageParameters = Map(
        "checkpointPath" -> checkpointPath.toString(),
        "legacyCheckpointDir" -> legacyCheckpointDir,
        "StreamingCheckpointEscapedPathCheckEnabled"
          -> SQLConf.STREAMING_CHECKPOINT_ESCAPED_PATH_CHECK_ENABLED.key),
      cause = null)
  }

  def subprocessExitedError(
      exitCode: Int, stderrBuffer: CircularBuffer, cause: Throwable): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2264",
      messageParameters = Map(
        "exitCode" -> exitCode.toString(),
        "stderrBuffer" -> stderrBuffer.toString()),
      cause = cause)
  }

  def scriptTransformWithoutSerdeUnsupportedTypeError(
      dt: DataType): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "UNSUPPORTED_FEATURE.TRANSFORM_WITHOUT_SERDE_TYPE",
      messageParameters = Map("dataType" -> toSQLType(dt)))
  }

  def invalidStartIndexError(
      numRows: Long, startIndex: Int): SparkArrayIndexOutOfBoundsException = {
    new SparkArrayIndexOutOfBoundsException(
      errorClass = "_LEGACY_ERROR_TEMP_2266",
      messageParameters = Map(
        "numRows" -> numRows.toString(),
        "startIndex" -> startIndex.toString()),
      context = Array.empty,
      summary = "")
  }

  def concurrentModificationOnExternalAppendOnlyUnsafeRowArrayError(
      className: String): SparkConcurrentModificationException = {
    new SparkConcurrentModificationException(
      errorClass = "_LEGACY_ERROR_TEMP_2267",
      messageParameters = Map(
        "className" -> className))
  }

  def windowFunctionPartitionSizeExceedsLimitError(numRows: Long): SparkException = {
    new SparkException(
      errorClass = "WINDOW_FUNCTION_PARTITION_SIZE_EXCEEDS_LIMIT",
      messageParameters = Map("numRows" -> numRows.toString()),
      cause = null)
  }

  def doExecuteBroadcastNotImplementedError(
      nodeName: String): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "_LEGACY_ERROR_TEMP_2268",
      messageParameters = Map(
        "nodeName" -> nodeName))
  }

  def defaultDatabaseNotExistsError(defaultDatabase: String): Throwable = {
    new SparkException(
      errorClass = "DEFAULT_DATABASE_NOT_EXISTS",
      messageParameters = Map("defaultDatabase" -> defaultDatabase),
      cause = null
    )
  }

  def databaseNameConflictWithSystemPreservedDatabaseError(globalTempDB: String): Throwable = {
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2269",
      messageParameters = Map(
        "globalTempDB" -> globalTempDB,
        "globalTempDatabase" -> GLOBAL_TEMP_DATABASE.key),
      cause = null)
  }

  def commentOnTableUnsupportedError(): SparkSQLFeatureNotSupportedException = {
    new SparkSQLFeatureNotSupportedException(
      errorClass = "_LEGACY_ERROR_TEMP_2270",
      messageParameters = Map.empty)
  }

  def unsupportedUpdateColumnNullabilityError(): SparkSQLFeatureNotSupportedException = {
    new SparkSQLFeatureNotSupportedException(
      errorClass = "UNSUPPORTED_FEATURE.UPDATE_COLUMN_NULLABILITY",
      messageParameters = Map.empty)
  }

  def renameColumnUnsupportedForOlderMySQLError(): SparkSQLFeatureNotSupportedException = {
    new SparkSQLFeatureNotSupportedException(
      errorClass = "_LEGACY_ERROR_TEMP_2272",
      messageParameters = Map.empty)
  }

  def failedToExecuteQueryError(e: Throwable): SparkException = {
    val message = "Hit an error when executing a query" +
      (if (e.getMessage == null) "" else s": ${e.getMessage}")
    new SparkException(
      errorClass = "_LEGACY_ERROR_TEMP_2273",
      messageParameters = Map(
        "message" -> message),
      cause = e)
  }

  def nestedFieldUnsupportedError(colName: String): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "UNSUPPORTED_FEATURE.REPLACE_NESTED_COLUMN",
      messageParameters = Map("colName" -> toSQLId(colName)))
  }

  def transformationsAndActionsNotInvokedByDriverError(): Throwable = {
    new SparkException(
      errorClass = "CANNOT_INVOKE_IN_TRANSFORMATIONS",
      messageParameters = Map.empty,
      cause = null)
  }

  def repeatedPivotsUnsupportedError(clause: String, operation: String): Throwable = {
    new SparkUnsupportedOperationException(
      errorClass = "REPEATED_CLAUSE",
      messageParameters = Map("clause" -> clause, "operation" -> operation))
  }

  def pivotNotAfterGroupByUnsupportedError(): Throwable = {
    new SparkUnsupportedOperationException(
      errorClass = "UNSUPPORTED_FEATURE.PIVOT_AFTER_GROUP_BY",
      messageParameters = Map.empty[String, String])
  }

  private val aesFuncName = toSQLId("aes_encrypt") + "/" + toSQLId("aes_decrypt")

  def invalidAesKeyLengthError(actualLength: Int): RuntimeException = {
    new SparkRuntimeException(
      errorClass = "INVALID_PARAMETER_VALUE.AES_KEY_LENGTH",
      messageParameters = Map(
        "parameter" -> toSQLId("key"),
        "functionName" -> aesFuncName,
        "actualLength" -> actualLength.toString()))
  }

  def aesModeUnsupportedError(mode: String, padding: String): RuntimeException = {
    new SparkRuntimeException(
      errorClass = "UNSUPPORTED_FEATURE.AES_MODE",
      messageParameters = Map(
        "mode" -> mode,
        "padding" -> padding,
        "functionName" -> aesFuncName))
  }

  def aesCryptoError(detailMessage: String): RuntimeException = {
    new SparkRuntimeException(
      errorClass = "INVALID_PARAMETER_VALUE.AES_CRYPTO_ERROR",
      messageParameters = Map(
        "parameter" -> (toSQLId("expr") + ", " + toSQLId("key")),
        "functionName" -> aesFuncName,
        "detailMessage" -> detailMessage))
  }

  def invalidAesIvLengthError(mode: String, actualLength: Int): RuntimeException = {
    new SparkRuntimeException(
      errorClass = "INVALID_PARAMETER_VALUE.AES_IV_LENGTH",
      messageParameters = Map(
        "mode" -> mode,
        "parameter" -> toSQLId("iv"),
        "functionName" -> aesFuncName,
        "actualLength" -> actualLength.toString()))
  }

  def aesUnsupportedIv(mode: String): RuntimeException = {
    new SparkRuntimeException(
      errorClass = "UNSUPPORTED_FEATURE.AES_MODE_IV",
      messageParameters = Map(
        "mode" -> mode,
        "functionName" -> toSQLId("aes_encrypt")))
  }

  def aesUnsupportedAad(mode: String): RuntimeException = {
    new SparkRuntimeException(
      errorClass = "UNSUPPORTED_FEATURE.AES_MODE_AAD",
      messageParameters = Map(
        "mode" -> mode,
        "functionName" -> toSQLId("aes_encrypt")))
  }

  def hmacUnsupportedAlgorithmError(algorithm: String): RuntimeException = {
    new SparkRuntimeException(
      errorClass = "INVALID_PARAMETER_VALUE.HMAC_ALGORITHM",
      messageParameters = Map(
        "parameter" -> toSQLId("algorithm"),
        "functionName" -> toSQLId("hmac"),
        "algorithm" -> toSQLValue(algorithm, StringType)))
  }

  def hmacCryptoError(detailMessage: String): RuntimeException = {
    new SparkRuntimeException(
      errorClass = "INVALID_PARAMETER_VALUE.HMAC_CRYPTO_ERROR",
      messageParameters = Map(
        "parameter" -> toSQLId("key"),
        "functionName" -> toSQLId("hmac"),
        "detailMessage" -> detailMessage))
  }

  def invalidNormalizeFormError(form: String): RuntimeException = {
    new SparkRuntimeException(
      errorClass = "INVALID_PARAMETER_VALUE.NORMALIZE_FORM",
      messageParameters = Map(
        "parameter" -> toSQLId("form"),
        "functionName" -> toSQLId("normalize"),
        "form" -> toSQLValue(form, StringType)))
  }

  def hiveTableWithAnsiIntervalsError(
      table: TableIdentifier): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "UNSUPPORTED_FEATURE.HIVE_WITH_ANSI_INTERVALS",
      messageParameters = Map("tableName" -> toSQLId(table.nameParts)))
  }

  def cannotConvertOrcTimestampToTimestampNTZError(): Throwable = {
    new SparkUnsupportedOperationException(
      errorClass = "UNSUPPORTED_FEATURE.ORC_TYPE_CAST",
      messageParameters = Map(
        "orcType" -> toSQLType(TimestampType),
        "toType" -> toSQLType(TimestampNTZType)))
  }

  def cannotConvertOrcTimestampNTZToTimestampLTZError(): Throwable = {
    new SparkUnsupportedOperationException(
      errorClass = "UNSUPPORTED_FEATURE.ORC_TYPE_CAST",
      messageParameters = Map(
        "orcType" -> toSQLType(TimestampNTZType),
        "toType" -> toSQLType(TimestampType)))
  }

  def cannotCastOrcTimestampError(orcType: DataType, toType: DataType): Throwable = {
    new SparkUnsupportedOperationException(
      errorClass = "UNSUPPORTED_FEATURE.ORC_TYPE_CAST",
      messageParameters = Map(
        "orcType" -> toSQLType(orcType),
        "toType" -> toSQLType(toType)))
  }

  def writePartitionExceedConfigSizeWhenDynamicPartitionError(
      numWrittenParts: Int,
      maxDynamicPartitions: Int,
      maxDynamicPartitionsKey: String): Throwable = {
    new SparkException(
      errorClass = "DYNAMIC_PARTITION_WRITE_PARTITION_NUM_LIMIT_EXCEEDED",
      messageParameters = Map(
        "numWrittenParts" -> numWrittenParts.toString,
        "maxDynamicPartitionsKey" -> maxDynamicPartitionsKey,
        "maxDynamicPartitions" -> maxDynamicPartitions.toString),
      cause = null)
  }

  def invalidNumberFormatError(
      dataType: DataType, input: String, format: String): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_FORMAT.MISMATCH_INPUT",
      messageParameters = Map(
        "inputType" -> toSQLType(dataType),
        "input" -> input,
        "format" -> format))
  }

  def unsupportedMultipleBucketTransformsError(): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "UNSUPPORTED_FEATURE.MULTIPLE_BUCKET_TRANSFORMS")
  }

  def unsupportedCommentNamespaceError(
      namespace: String): SparkSQLFeatureNotSupportedException = {
    new SparkSQLFeatureNotSupportedException(
      errorClass = "UNSUPPORTED_FEATURE.COMMENT_NAMESPACE",
      messageParameters = Map("namespace" -> toSQLId(namespace)))
  }

  def unsupportedRemoveNamespaceCommentError(
      namespace: String): SparkSQLFeatureNotSupportedException = {
    new SparkSQLFeatureNotSupportedException(
      errorClass = "UNSUPPORTED_FEATURE.REMOVE_NAMESPACE_COMMENT",
      messageParameters = Map("namespace" -> toSQLId(namespace)))
  }

  def unsupportedDropNamespaceError(
      namespace: String): SparkSQLFeatureNotSupportedException = {
    new SparkSQLFeatureNotSupportedException(
      errorClass = "UNSUPPORTED_FEATURE.DROP_NAMESPACE",
      messageParameters = Map("namespace" -> toSQLId(namespace)))
  }

  def exceedMaxLimit(limit: Int): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "EXCEED_LIMIT_LENGTH",
      messageParameters = Map("limit" -> limit.toString)
    )
  }

  // SQLSTATE is 0A000 (feature-not-supported), not the 54006 of the value-side
  // EXCEED_LIMIT_LENGTH: a too-long CHAR/VARCHAR value is truncatable overflow, but a JSON object
  // name is a key that is never padded or trimmed, so an off-width name has no representation in
  // a CHAR(n)/VARCHAR(n) map at all. It is a SparkRuntimeException (not
  // SparkSQLFeatureNotSupportedException) because it is raised while parsing a row and must flow
  // through Jackson's throw/catch parse-mode model (PERMISSIVE wraps it as a bad record, FAILFAST
  // surfaces it).
  def unsupportedJsonCharVarcharMapKey(
      key: UTF8String, dataType: DataType): SparkRuntimeException = {
    val displayKey = CharVarcharUtils.truncateMapKeyForError(key)
    new SparkRuntimeException(
      errorClass = "UNSUPPORTED_JSON_CHAR_VARCHAR_MAP_KEY",
      messageParameters = Map(
        "key" -> toSQLValue(displayKey, StringType),
        "dataType" -> toSQLType(dataType)))
  }

  // A map key whose type contains UUID cannot be written as a JSON object name yet: its value
  // is a byte array, whose `toString` is the array's JVM identity, so the message names only the
  // key type and never renders the key.
  def unsupportedJsonMapKeyTypeError(keyType: DataType): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "UNSUPPORTED_JSON_MAP_KEY_TYPE",
      messageParameters = Map("keyType" -> toSQLType(keyType)))
  }

  def unsupportedJsonValueTypeError(dataType: DataType): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "UNSUPPORTED_JSON_VALUE_TYPE",
      messageParameters = Map("dataType" -> toSQLType(dataType)))
  }

  /**
   * Restricting CHAR/VARCHAR XML map keys is a parser limitation (SQLSTATE 0A000),
   * but this is a SparkRuntimeException so XML parse modes can handle it: PERMISSIVE
   * wraps a bad record and FAILFAST surfaces the failure.
   */
  def unsupportedXmlCharVarcharMapKey(
      key: UTF8String, dataType: DataType): SparkRuntimeException = {
    val displayKey = CharVarcharUtils.truncateMapKeyForError(key)
    new SparkRuntimeException(
      errorClass = "UNSUPPORTED_XML_CHAR_VARCHAR_MAP_KEY",
      messageParameters = Map(
        "key" -> toSQLValue(displayKey, StringType),
        "dataType" -> toSQLType(dataType)))
  }

  /**
   * Restricting CHAR/VARCHAR Avro map keys is a serde limitation (SQLSTATE 0A000),
   * but this is a SparkRuntimeException so from_avro parse modes can handle it:
   * PERMISSIVE nulls the record and FAILFAST surfaces the failure. Avro file scans
   * do not apply per-row PERMISSIVE around this error.
   */
  def unsupportedAvroCharVarcharMapKey(
      key: UTF8String, dataType: DataType): SparkRuntimeException = {
    val displayKey = CharVarcharUtils.truncateMapKeyForError(key)
    new SparkRuntimeException(
      errorClass = "UNSUPPORTED_AVRO_CHAR_VARCHAR_MAP_KEY",
      messageParameters = Map(
        "key" -> toSQLValue(displayKey, StringType),
        "dataType" -> toSQLType(dataType)))
  }

  def timestampAddOverflowError(micros: Long, amount: Long, unit: String): ArithmeticException = {
    new SparkArithmeticException(
      errorClass = "DATETIME_OVERFLOW",
      messageParameters = Map(
        "operation" -> (s"add ${toSQLValue(amount, LongType)} $unit to " +
          s"${toSQLValue(DateTimeUtils.microsToInstant(micros), TimestampType)}")),
      context = Array.empty,
      summary = "")
  }

  // A DATE as a SQL literal in the proleptic Gregorian calendar of DATE values, whatever
  // `spark.sql.legacy.timeParserPolicy` is. Under LEGACY, `toSQLValue(_, DateType)` formats with
  // the legacy formatter, whose rebasing to the Julian calendar overflows for the dates within
  // about 44,500 days of the minimum DATE, so building the error would throw instead.
  private def toSQLDate(days: Int): String = {
    val formatter = new DefaultDateFormatter(
      DateFormatter.defaultLocale, LegacyDateFormats.LENIENT_SIMPLE_DATE_FORMAT, isParsing = false)
    s"DATE '${formatter.format(days)}'"
  }

  def dateAddDaysOverflowError(
      days: Int,
      numDays: Int,
      context: QueryContext): SparkArithmeticException = {
    new SparkArithmeticException(
      errorClass = "DATETIME_OVERFLOW",
      messageParameters = Map(
        "operation" -> s"add ${toSQLValue(numDays, IntegerType)} days to ${toSQLDate(days)}"),
      context = getQueryContext(context),
      summary = getSummary(context))
  }

  def dateSubtractDaysOverflowError(
      days: Int,
      numDays: Int,
      context: QueryContext): SparkArithmeticException = {
    new SparkArithmeticException(
      errorClass = "DATETIME_OVERFLOW",
      messageParameters = Map(
        "operation" ->
          s"subtract ${toSQLValue(numDays, IntegerType)} days from ${toSQLDate(days)}"),
      context = getQueryContext(context),
      summary = getSummary(context))
  }

  def nextDayOverflowError(days: Int, dayOfWeek: String): SparkArithmeticException = {
    new SparkArithmeticException(
      errorClass = "DATETIME_OVERFLOW",
      messageParameters = Map(
        "operation" -> s"find the next $dayOfWeek after ${toSQLDate(days)}"),
      context = Array.empty,
      summary = "")
  }

  def lastDayOverflowError(days: Int): SparkArithmeticException = {
    new SparkArithmeticException(
      errorClass = "DATETIME_OVERFLOW",
      messageParameters = Map(
        "operation" -> s"find the last day of the month of ${toSQLDate(days)}"),
      context = Array.empty,
      summary = "")
  }

  def truncDateOverflowError(days: Int, unit: String): SparkArithmeticException = {
    new SparkArithmeticException(
      errorClass = "DATETIME_OVERFLOW",
      messageParameters = Map(
        "operation" -> s"truncate ${toSQLDate(days)} to $unit"),
      context = Array.empty,
      summary = "")
  }

  def subtractDatesOverflowError(
      endDay: Int,
      startDay: Int,
      context: QueryContext): SparkArithmeticException = {
    val end = toSQLDate(endDay)
    val start = toSQLDate(startDay)
    new SparkArithmeticException(
      errorClass = "DATETIME_OVERFLOW",
      messageParameters = Map("operation" -> s"subtract $start from $end"),
      context = getQueryContext(context),
      summary = getSummary(context))
  }

  def calendarIntervalArrowNanosOverflowError(
      interval: CalendarInterval): SparkArithmeticException = {
    new SparkArithmeticException(
      errorClass = "DATETIME_OVERFLOW",
      messageParameters = Map(
        "operation" -> (s"write the interval value $interval as Arrow IntervalMonthDayNano " +
          "nanoseconds (the microseconds component must be in +/-(Long.MaxValue / 1000), " +
          "roughly +/-292 years)")),
      context = Array.empty,
      summary = "")
  }

  def timestampNanosEpochNanosOverflowError(
      value: TimestampNanosVal,
      isNtz: Boolean,
      sink: String,
      minInstant: String = "1677-09-21T00:12:43.145224192Z"): SparkArithmeticException = {
    // Render TIMESTAMP_NTZ values without a zone (LocalDateTime, no trailing `Z`); TIMESTAMP_LTZ
    // values are absolute instants and render as UTC with a trailing `Z`.
    val rendered =
      if (isNtz) DateTimeUtils.timestampNanosToLocalDateTime(value).toString
      else DateTimeUtils.timestampNanosToInstant(value).toString
    new SparkArithmeticException(
      errorClass = "DATETIME_OVERFLOW",
      messageParameters = Map(
        "operation" -> (s"write the timestamp value $rendered as $sink " +
          "epoch-nanoseconds " +
          s"(supported range: $minInstant to 2262-04-11T23:47:16.854775807Z)")),
      context = Array.empty,
      summary = "")
  }

  def timestampNanosAddIntervalOverflowError(
      start: TimestampNanosVal,
      startType: DataType,
      interval: Any,
      intervalType: DataType): SparkArithmeticException = {
    new SparkArithmeticException(
      errorClass = "DATETIME_OVERFLOW",
      messageParameters = Map(
        "operation" ->
          s"add ${toSQLValue(interval, intervalType)} to ${toSQLValue(start, startType)}"),
      context = Array.empty,
      summary = "")
  }

  def timestampNanosOverflowError(nanos: java.math.BigInteger): SparkArithmeticException = {
    new SparkArithmeticException(
      errorClass = "DATETIME_OVERFLOW",
      messageParameters = Map(
        "operation" ->
          s"create a TIMESTAMP_LTZ(9) from $nanos nanoseconds since the epoch"),
      context = Array.empty,
      summary = "")
  }

  def timestampConstructorOverflowError(
      value: Any,
      valueType: DataType,
      unit: String): SparkArithmeticException = {
    new SparkArithmeticException(
      errorClass = "DATETIME_OVERFLOW",
      messageParameters = Map(
        "operation" ->
          s"create a TIMESTAMP from ${toSQLValue(value, valueType)} $unit since the epoch"),
      context = Array.empty,
      summary = "")
  }

  def timeAddIntervalOverflowError(
      time: Long,
      timePrecision: Int,
      interval: Long,
      intervalEndField: Byte): ArithmeticException = {
    val i = toSQLValue(IntervalUtils.microsToDuration(interval),
      DayTimeIntervalType(intervalEndField))
    val t = toSQLValue(DateTimeUtils.nanosToLocalTime(time), TimeType(timePrecision))
    new SparkArithmeticException(
      errorClass = "DATETIME_OVERFLOW",
      messageParameters = Map("operation" -> s"add $i to the time value $t"),
      context = Array.empty,
      summary = "")
  }

  def invalidBucketFile(path: String): Throwable = {
    new SparkException(
      errorClass = "INVALID_BUCKET_FILE",
      messageParameters = Map("path" -> path),
      cause = null)
  }

  def multipleRowScalarSubqueryError(context: QueryContext): Throwable = {
    new SparkException(
      errorClass = "SCALAR_SUBQUERY_TOO_MANY_ROWS",
      messageParameters = Map.empty,
      cause = null,
      context = getQueryContext(context),
      summary = getSummary(context))
  }

  def scalarSubqueryReturnsMultipleRows(): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "SCALAR_SUBQUERY_TOO_MANY_ROWS",
      messageParameters = Map.empty)
  }

  def comparatorReturnsNull(firstValue: String, secondValue: String): Throwable = {
    new SparkException(
      errorClass = "COMPARATOR_RETURNS_NULL",
      messageParameters = Map("firstValue" -> firstValue, "secondValue" -> secondValue),
      cause = null)
  }

  def invalidPatternError(
      funcName: String,
      pattern: String,
      cause: Throwable): RuntimeException = {
    new SparkRuntimeException(
      errorClass = "INVALID_PARAMETER_VALUE.PATTERN",
      messageParameters = Map(
        "parameter" -> toSQLId("regexp"),
        "functionName" -> toSQLId(funcName),
        "value" -> toSQLValue(pattern, StringType)),
      cause = cause)
  }

  def tooManyArrayElementsError(
      numElements: Long,
      maxRoundedArrayLength: Int): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "COLLECTION_SIZE_LIMIT_EXCEEDED.INITIALIZE",
      messageParameters = Map(
        "numberOfElements" -> numElements.toString,
        "maxRoundedArrayLength" -> maxRoundedArrayLength.toString)
    )
  }

  def invalidEmptyLocationError(location: String): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_EMPTY_LOCATION",
      messageParameters = Map("location" -> location))
  }

  def malformedProtobufMessageDetectedInMessageParsingError(e: Throwable): Throwable = {
    new SparkException(
      errorClass = "MALFORMED_PROTOBUF_MESSAGE",
      messageParameters = Map(
        "failFastMode" -> FailFastMode.name),
      cause = e)
  }

  def locationAlreadyExists(tableId: TableIdentifier, location: Path): Throwable = {
    new SparkRuntimeException(
      errorClass = "LOCATION_ALREADY_EXISTS",
      messageParameters = Map(
        "location" -> toSQLValue(location.toString, StringType),
        "identifier" -> toSQLId(tableId.nameParts)))
  }

  def cannotConvertCatalystValueToProtobufEnumTypeError(
      sqlColumn: Seq[String],
      protobufColumn: String,
      data: String,
      enumString: String): Throwable = {
    new AnalysisException(
      errorClass = "CANNOT_CONVERT_SQL_VALUE_TO_PROTOBUF_ENUM_TYPE",
      messageParameters = Map(
        "sqlColumn" -> toSQLId(sqlColumn),
        "protobufColumn" -> protobufColumn,
        "data" -> data,
        "enumString" -> enumString))
  }

  def unreleasedThreadError(
      loggingId: String,
      opType: String,
      newAcquiredThreadInfo: String,
      acquiredThreadInfo: String,
      timeWaitedMs: Long,
      stackTraceOutput: String): Throwable = {
    new SparkException (
      errorClass = "CANNOT_LOAD_STATE_STORE.UNRELEASED_THREAD_ERROR",
      messageParameters = Map(
        "loggingId" -> loggingId,
        "operationType" -> opType,
        "newAcquiredThreadInfo" -> newAcquiredThreadInfo,
        "acquiredThreadInfo" -> acquiredThreadInfo,
        "timeWaitedMs" -> timeWaitedMs.toString,
        "stackTraceOutput" -> stackTraceOutput),
      cause = null)
  }

  def checkpointFileChecksumVerificationFailed(
      file: Path,
      expectedSize: Long,
      expectedChecksum: Int,
      computedSize: Long,
      computedChecksum: Int): Throwable = {
    new SparkException(
      errorClass = "CHECKPOINT_FILE_CHECKSUM_VERIFICATION_FAILED",
      messageParameters = Map(
        "fileName" -> file.toString,
        "expectedSize" -> expectedSize.toString,
        "expectedChecksum" -> expectedChecksum.toString,
        "computedSize" -> computedSize.toString,
        "computedChecksum" -> computedChecksum.toString),
      cause = null)
  }

  def cannotReadCheckpoint(expectedVersion: String, actualVersion: String): Throwable = {
    new SparkException (
      errorClass = "CANNOT_LOAD_STATE_STORE.CANNOT_READ_CHECKPOINT",
      messageParameters = Map(
        "expectedVersion" -> expectedVersion,
        "actualVersion" -> actualVersion),
      cause = null)
  }

  def cannotFindBaseSnapshotCheckpoint(lineage: String): Throwable = {
    new SparkException (
      errorClass =
        "CANNOT_LOAD_STATE_STORE.CANNOT_FIND_BASE_SNAPSHOT_CHECKPOINT",
      messageParameters = Map("lineage" -> lineage),
      cause = null)
  }

  def unexpectedFileSize(
      dfsFile: Path,
      localFile: File,
      expectedSize: Long,
      localFileSize: Long): Throwable = {
    new SparkException(
      errorClass = "CANNOT_LOAD_STATE_STORE.UNEXPECTED_FILE_SIZE",
      messageParameters = Map(
        "dfsFile" -> dfsFile.toString,
        "localFile" -> localFile.toString,
        "expectedSize" -> expectedSize.toString,
        "localFileSize" -> localFileSize.toString),
      cause = null)
  }

  def unexpectedStateStoreVersion(version: Long): Throwable = {
    new SparkException(
      errorClass = "CANNOT_LOAD_STATE_STORE.UNEXPECTED_VERSION",
      messageParameters = Map("version" -> version.toString),
      cause = null)
  }

  def malformedLogFile(text: String): Throwable = {
    new SparkIllegalStateException(
      errorClass = "MALFORMED_LOG_FILE",
      messageParameters = Map("text" -> text),
      cause = null
    )
  }

  def logVersionGreaterThanSupported(version: Int, maxSupportedVersion: Int): Throwable = {
    new SparkIllegalStateException(
      errorClass = "INVALID_LOG_VERSION.MAX_SUPPORTED_VERSION",
      messageParameters = Map(
        "version" -> version.toString,
        "maxSupportedVersion" -> maxSupportedVersion.toString),
      cause = null
    )
  }

  def logVersionNotMatch(version: Int, matchVersion: Int): Throwable = {
    new SparkIllegalStateException(
      errorClass = "INVALID_LOG_VERSION.EXACT_MATCH_VERSION",
      messageParameters = Map(
        "version" -> version.toString,
        "matchVersion" -> matchVersion.toString),
      cause = null
    )
  }

  def invalidChangeLogReaderVersion(version: Long): Throwable = {
    new SparkException(
      errorClass = "CANNOT_LOAD_STATE_STORE.INVALID_CHANGE_LOG_READER_VERSION",
      messageParameters = Map("version" -> version.toString),
      cause = null
    )
  }

  def invalidChangeLogWriterVersion(version: Long): Throwable = {
    new SparkException(
      errorClass = "CANNOT_LOAD_STATE_STORE.INVALID_CHANGE_LOG_WRITER_VERSION",
      messageParameters = Map("version" -> version.toString),
      cause = null
    )
  }

  def invalidCheckpointLineage(lineage: String, message: String): Throwable = {
    new SparkException(
      errorClass = "CANNOT_LOAD_STATE_STORE.INVALID_CHECKPOINT_LINEAGE",
      messageParameters = Map(
        "lineage" -> lineage,
        "message" -> message
      ),
      cause = null
    )
  }

  def notEnoughMemoryToLoadStore(
      stateStoreId: String,
      stateStoreProviderName: String,
      e: Throwable): Throwable = {
    new SparkException(
      errorClass = s"CANNOT_LOAD_STATE_STORE.${stateStoreProviderName}_OUT_OF_MEMORY",
      messageParameters = Map("stateStoreId" -> stateStoreId),
      cause = e
    )
  }

  def cannotLoadStore(e: Throwable): Throwable = {
    new SparkException(
      errorClass = "CANNOT_LOAD_STATE_STORE.UNCATEGORIZED",
      messageParameters = Map.empty,
      cause = e)
  }

  def hllInvalidLgK(function: String, min: Int, max: Int, value: Int): Throwable = {
    new SparkRuntimeException(
      errorClass = "HLL_INVALID_LG_K",
      messageParameters = Map(
        "function" -> toSQLId(function),
        "min" -> toSQLValue(min, IntegerType),
        "max" -> toSQLValue(max, IntegerType),
        "value" -> toSQLValue(value, IntegerType)))
  }

  def hllKMustBeConstantError(function: String): Throwable = {
    new SparkRuntimeException(
      errorClass = "HLL_K_MUST_BE_CONSTANT",
      messageParameters = Map("function" -> toSQLId(function)))
  }

  def hllInvalidInputSketchBuffer(function: String): Throwable = {
    new SparkRuntimeException(
      errorClass = "HLL_INVALID_INPUT_SKETCH_BUFFER",
      messageParameters = Map(
        "function" -> toSQLId(function)))
  }

  def kllInvalidInputSketchBuffer(function: String, reason: String = ""): Throwable = {
    new SparkRuntimeException(
      errorClass = "KLL_INVALID_INPUT_SKETCH_BUFFER",
      messageParameters = Map(
        "function" -> toSQLId(function)))
  }

  def hllUnionDifferentLgK(left: Int, right: Int, function: String): Throwable = {
    new SparkRuntimeException(
      errorClass = "HLL_UNION_DIFFERENT_LG_K",
      messageParameters = Map(
        "left" -> toSQLValue(left, IntegerType),
        "right" -> toSQLValue(right, IntegerType),
        "function" -> toSQLId(function)))
  }

  def approxTopKNonPositiveValue(argName: String, argValue: Int): Throwable = {
    new SparkRuntimeException(
      errorClass = "APPROX_TOP_K_NON_POSITIVE_ARG",
      messageParameters = Map(
        "argName" -> toSQLId(argName),
        "argValue" -> toSQLValue(argValue, IntegerType)))
  }

  def approxTopKNullArg(argName: String): Throwable = {
    new SparkRuntimeException(
      errorClass = "APPROX_TOP_K_NULL_ARG",
      messageParameters = Map("argName" -> toSQLId(argName)))
  }

  def approxTopKMaxItemsTrackedLessThanK(maxItemsTracked: Int, k: Int): Throwable = {
    new SparkRuntimeException(
      errorClass = "APPROX_TOP_K_MAX_ITEMS_TRACKED_LESS_THAN_K",
      messageParameters = Map(
        "maxItemsTracked" -> toSQLValue(maxItemsTracked, IntegerType),
        "k" -> toSQLValue(k, IntegerType)))
  }

  def approxTopKMaxItemsTrackedExceedsLimit(maxItemsTracked: Int, limit: Int): Throwable = {
    new SparkRuntimeException(
      errorClass = "APPROX_TOP_K_MAX_ITEMS_TRACKED_EXCEEDS_LIMIT",
      messageParameters = Map(
        "maxItemsTracked" -> toSQLValue(maxItemsTracked, IntegerType),
        "limit" -> toSQLValue(limit, IntegerType)))
  }

  def approxTopKSketchSizeNotMatch(size1: Int, size2: Int): Throwable = {
    new SparkRuntimeException(
      errorClass = "APPROX_TOP_K_SKETCH_SIZE_NOT_MATCH",
      messageParameters = Map(
        "size1" -> toSQLValue(size1, IntegerType),
        "size2" -> toSQLValue(size2, IntegerType)))
  }

  def approxTopKSketchTypeNotMatch(type1: DataType, type2: DataType): Throwable = {
    new SparkRuntimeException(
      errorClass = "APPROX_TOP_K_SKETCH_TYPE_NOT_MATCH",
      messageParameters = Map(
        "type1" -> toSQLType(type1),
        "type2" -> toSQLType(type2)))
  }

  def mergeCardinalityViolationError(): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "MERGE_CARDINALITY_VIOLATION",
      messageParameters = Map.empty)
  }

  def unsupportedPurgePartitionError(): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException("UNSUPPORTED_FEATURE.PURGE_PARTITION")
  }

  def unsupportedPurgeTableError(): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException("UNSUPPORTED_FEATURE.PURGE_TABLE")
  }

  def raiseError(
      errorClass: UTF8String,
      errorParms: MapData): RuntimeException = {
    val errorClassStr = if (errorClass != null) {
      errorClass.toString.toUpperCase(Locale.ROOT)
    } else {
      "null"
    }
    val errorParmsMap = if (errorParms != null) {
      val errorParmsMutable = collection.mutable.Map[String, String]()
      errorParms.foreach(StringType, StringType, { case (key, value) =>
        errorParmsMutable += (key.toString ->
          (if (value == null) { "null" } else { value.toString } ))
      })
      errorParmsMutable.toMap
    } else {
      Map.empty[String, String]
    }

    // Is the error class a known error class? If not raise an error
    if (!SparkThrowableHelper.isValidErrorClass(errorClassStr)) {
      new SparkRuntimeException(
        errorClass = "USER_RAISED_EXCEPTION_UNKNOWN_ERROR_CLASS",
        messageParameters = Map("errorClass" -> toSQLValue(errorClassStr)))
    } else {
      // Did the user provide all parameters? If not raise an error
      val expectedParms = SparkThrowableHelper.getMessageParameters(errorClassStr).sorted
      val providedParms = errorParmsMap.keys.toSeq.sorted
      if (expectedParms != providedParms) {
        new SparkRuntimeException(
          errorClass = "USER_RAISED_EXCEPTION_PARAMETER_MISMATCH",
          messageParameters = Map("errorClass" -> toSQLValue(errorClassStr),
            "expectedParms" -> expectedParms.map { p => toSQLValue(p) }.mkString(","),
            "providedParms" -> providedParms.map { p => toSQLValue(p) }.mkString(",")))
      } else if (errorClassStr == "_LEGACY_ERROR_USER_RAISED_EXCEPTION") {
        // Don't break old raise_error() if asked
        new RuntimeException(errorParmsMap.head._2)
      } else {
        // All good, raise the error
        new SparkRuntimeException(
          errorClass = errorClassStr,
          messageParameters = errorParmsMap)
      }
    }
  }

  def bitPositionRangeError(funcName: String, pos: Int, size: Int): Throwable = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_PARAMETER_VALUE.BIT_POSITION_RANGE",
      messageParameters = Map(
        "parameter" -> toSQLId("pos"),
        "functionName" -> toSQLId(funcName),
        "upper" -> size.toString,
        "invalidValue" -> pos.toString))
  }

  def variantConstructorSizeLimitError(sizeLimit: Int): Throwable = {
    new SparkRuntimeException(
      errorClass = "VARIANT_CONSTRUCTOR_SIZE_LIMIT",
      messageParameters = Map("sizeLimit" -> s"${ByteUnit.BYTE.toMiB(sizeLimit)} MiB"))
  }

  def variantSizeLimitError(sizeLimit: Int, functionName: String): Throwable = {
    new SparkRuntimeException(
      errorClass = "VARIANT_SIZE_LIMIT",
      messageParameters = Map(
        "sizeLimit" -> Utils.bytesToString(sizeLimit),
        "functionName" -> toSQLId(functionName)))
  }

  def invalidVariantCast(value: String, dataType: DataType): Throwable = {
    new SparkRuntimeException(
      errorClass = "INVALID_VARIANT_CAST",
      messageParameters = Map("value" -> value, "dataType" -> toSQLType(dataType)))
  }

  def invalidVariantGetPath(path: String, functionName: String): Throwable = {
    new SparkRuntimeException(
      errorClass = "INVALID_VARIANT_GET_PATH",
      messageParameters = Map("path" -> path, "functionName" -> toSQLId(functionName)))
  }

  def invalidVariantPath(path: String, functionName: String): Throwable = {
    new SparkRuntimeException(
      errorClass = "INVALID_VARIANT_PATH",
      messageParameters = Map("path" -> path, "functionName" -> toSQLId(functionName)))
  }

  def variantPathTypeMismatch(path: String, failedAt: String, functionName: String): Throwable = {
    new SparkRuntimeException(
      errorClass = "VARIANT_PATH_TYPE_MISMATCH",
      messageParameters =
        Map("path" -> path, "failedAt" -> failedAt, "functionName" -> toSQLId(functionName)))
  }

  def malformedVariant(): Throwable = new SparkRuntimeException(
    "MALFORMED_VARIANT",
    Map.empty
  )

  def invalidFileExtensionError(functionName: String, extension: String): RuntimeException = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_PARAMETER_VALUE.EXTENSION",
      messageParameters = Map(
        "functionName" -> toSQLId(functionName),
        "parameter" -> toSQLId("extension"),
        "invalidValue" -> toSQLId(extension)))
  }

  def invalidCharsetError(functionName: String, charset: String): RuntimeException = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_PARAMETER_VALUE.CHARSET",
      messageParameters = Map(
        "functionName" -> toSQLId(functionName),
        "parameter" -> toSQLId("charset"),
        "charset" -> charset,
        "charsets" -> CharsetProvider.VALID_CHARSETS.mkString(", ")))
  }

  def malformedCharacterCoding(functionName: String, charset: String): RuntimeException = {
    new SparkRuntimeException(
      errorClass = "MALFORMED_CHARACTER_CODING",
      messageParameters = Map(
        "function" -> toSQLId(functionName),
        "charset" -> charset))
  }

  def invalidWriterCommitMessageError(details: String): Throwable = {
    new SparkRuntimeException(
      errorClass = "INVALID_WRITER_COMMIT_MESSAGE",
      messageParameters = Map("detail" -> details))
  }

  def codecNotAvailableError(codecName: String, availableCodecs: String): Throwable = {
    new SparkIllegalArgumentException(
      errorClass = "CODEC_NOT_AVAILABLE.WITH_AVAILABLE_CODECS_SUGGESTION",
      messageParameters = Map(
        "codecName" -> codecName,
        "availableCodecs" -> availableCodecs))
  }

  def partitionNumMismatchError(numFields: Int, schemaLen: Int): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "_LEGACY_ERROR_TEMP_3208",
      messageParameters = Map(
        "numFields" -> numFields.toString,
        "schemaLen" -> schemaLen.toString))
  }

  def emittedRowsAreOlderThanWatermark(
      currentWatermark: Long, emittedRowEventTime: Long): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "EMITTING_ROWS_OLDER_THAN_WATERMARK_NOT_ALLOWED",
      messageParameters = Map(
        "currentWatermark" -> currentWatermark.toString,
        "emittedRowEventTime" -> emittedRowEventTime.toString
      )
    )
  }

  def notNullAssertViolation(walkedTypePath: String): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "NOT_NULL_ASSERT_VIOLATION",
      messageParameters = Map(
        "walkedTypePath" -> walkedTypePath
      )
    )
  }

  def invalidNotNullPartitionValueError(columnName: String): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "INVALID_NOT_NULL_PARTITION_VALUE",
      messageParameters = Map("columnName" -> toSQLId(columnName)))
  }

  def invalidDatetimeUnitError(
      functionName: String,
      invalidValue: String): Throwable = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_PARAMETER_VALUE.DATETIME_UNIT",
      messageParameters = Map(
        "functionName" -> toSQLId(functionName),
        "parameter" -> toSQLId("unit"),
        "invalidValue" -> s"'$invalidValue'"))
  }

  def unsupportedStreamingOperatorWithoutWatermark(
      outputMode: String,
      statefulOperator: String): AnalysisException = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_STREAMING_OPERATOR_WITHOUT_WATERMARK",
      messageParameters = Map(
        "outputMode" -> outputMode,
        "statefulOperator" -> statefulOperator)
    )
  }

  def emptyPartitionColumnNameError(columnSpec: String): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "EMPTY_PARTITION_COLUMN_NAME",
      messageParameters = Map("columnSpec" -> columnSpec)
    )
  }

  def emptyPartitionColumnValueError(columnSpec: String): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "EMPTY_PARTITION_COLUMN_VALUE",
      messageParameters = Map("columnSpec" -> columnSpec)
    )
  }

  def conflictingDirectoryStructuresError(
      discoveredBasePaths: Seq[String]): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "CONFLICTING_DIRECTORY_STRUCTURES",
      messageParameters = Map(
        "discoveredBasePaths" -> discoveredBasePaths.distinct.mkString("\n\t", "\n\t", "\n")
      )
    )
  }

  def conflictingPartitionColumnNamesError(
      distinctPartColLists: Seq[String],
      suspiciousPaths: Seq[Path]): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "CONFLICTING_PARTITION_COLUMN_NAMES",
      messageParameters = Map(
        "distinctPartColLists" -> distinctPartColLists.mkString("\n\t", "\n\t", "\n"),
        "suspiciousPaths" -> suspiciousPaths.map("\t" + _).mkString("\n", "\n", "")
      )
    )
  }

  def partitionColumnNotFoundInTheTableSchemaError(
      column: Seq[String],
      schema: StructType): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "PARTITION_COLUMN_NOT_FOUND_IN_SCHEMA",
      messageParameters = Map(
        "column" -> toSQLId(column),
        "schema" -> toSQLType(schema)
      )
    )
  }

  def nullDataSourceOption(option: String): Throwable = {
    new SparkIllegalArgumentException(
      errorClass = "NULL_DATA_SOURCE_OPTION",
      messageParameters = Map("option" -> option)
    )
  }

  def storagePartitionJoinKeyTypeMismatchError(
      transform: String,
      columnType: DataType,
      inputTypes: Seq[DataType],
      key: Expression,
      cause: Throwable): Throwable = {
    new SparkException(
      errorClass = "STORAGE_PARTITION_JOIN_KEY_TYPE_MISMATCH",
      messageParameters = Map(
        "transform" -> transform,
        "columnType" -> toSQLType(columnType),
        "inputTypes" -> inputTypes.map(toSQLType).mkString("(", ", ", ")"),
        "key" -> toSQLExpr(key),
        "keyType" -> toSQLType(key.dataType)),
      cause = cause)
  }

  def storagePartitionJoinIncompatibleReducedTypesError(
      leftReducers: Option[Seq[Option[KeyReducer]]],
      leftReducedDataTypes: Seq[DataType],
      rightReducers: Option[Seq[Option[KeyReducer]]],
      rightReducedDataTypes: Seq[DataType]): Throwable = {
    def reducersNames(reducers: Option[Seq[Option[KeyReducer]]]) = {
      reducers.toSeq.flatMap(_.map(_.map(_.reducer.displayName()).getOrElse("identity")))
        .mkString("[", ", ", "]")
    }

    def dataTypeNames(dataTypes: Seq[DataType]) = {
      dataTypes.map(toSQLType).mkString("[", ", ", "]")
    }

    new SparkException(
      errorClass = "STORAGE_PARTITION_JOIN_INCOMPATIBLE_REDUCED_TYPES",
      messageParameters = Map(
        "leftReducers" -> reducersNames(leftReducers),
        "leftReducedDataTypes" -> dataTypeNames(leftReducedDataTypes),
        "rightReducers" -> reducersNames(rightReducers),
        "rightReducedDataTypes" -> dataTypeNames(rightReducedDataTypes)),
      cause = null)
  }

  def adbcMissingOptionError(option: String): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_ADBC_OPTIONS.MISSING_OPTION",
      messageParameters = Map("option" -> toDSOption(option)))
  }

  def adbcMissingIdentifierQuoteCharError(option: String): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_ADBC_OPTIONS.MISSING_IDENTIFIER_QUOTE_CHAR",
      messageParameters = Map("option" -> toDSOption(option)))
  }

  def adbcEmptyOptionError(option: String): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_ADBC_OPTIONS.EMPTY_OPTION",
      messageParameters = Map("option" -> toDSOption(option)))
  }

  def adbcBothTableAndQueryError(
      tableOption: String, queryOption: String): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_ADBC_OPTIONS.BOTH_TABLE_AND_QUERY",
      messageParameters = Map(
        "tableOption" -> toDSOption(tableOption),
        "queryOption" -> toDSOption(queryOption)))
  }

  def adbcMissingTableOrQueryError(
      tableOption: String, queryOption: String): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_ADBC_OPTIONS.MISSING_TABLE_OR_QUERY",
      messageParameters = Map(
        "tableOption" -> toDSOption(tableOption),
        "queryOption" -> toDSOption(queryOption)))
  }

  def adbcInvalidOptionValueError(
      option: String, value: String, validValues: Seq[String]): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_ADBC_OPTIONS.INVALID_OPTION_VALUE",
      messageParameters = Map(
        "option" -> toDSOption(option),
        "value" -> toSQLValue(value, StringType),
        "validValues" -> validValues.map(toSQLValue(_, StringType)).mkString(", ")))
  }

  def adbcDriverClassNotFoundError(
      driver: String, cause: Throwable): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_ADBC_OPTIONS.DRIVER_CLASS_NOT_FOUND",
      messageParameters = Map("driver" -> toSQLValue(driver, StringType)),
      cause = cause)
  }

  def adbcInvalidDriverClassError(
      driver: String, factoryClass: String): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_ADBC_OPTIONS.INVALID_DRIVER_CLASS",
      messageParameters = Map(
        "driver" -> toSQLValue(driver, StringType),
        "factoryClass" -> factoryClass))
  }

  def adbcIncompletePartitionOptionsError(options: Seq[String]): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_ADBC_OPTIONS.INCOMPLETE_PARTITION_OPTIONS",
      messageParameters = Map("options" -> options.map(toDSOption).mkString(", ")))
  }

  def adbcPartitionOptionsInCatalogError(options: Seq[String]): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_ADBC_OPTIONS.PARTITION_OPTIONS_IN_CATALOG",
      messageParameters = Map("options" -> options.map(toDSOption).mkString(", ")))
  }

  def adbcInvalidPartitionBoundsError(
      lowerBoundOption: String,
      lowerBound: Long,
      upperBoundOption: String,
      upperBound: Long): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_ADBC_OPTIONS.INVALID_PARTITION_BOUNDS",
      messageParameters = Map(
        "lowerBoundOption" -> toDSOption(lowerBoundOption),
        "lowerBound" -> lowerBound.toString,
        "upperBoundOption" -> toDSOption(upperBoundOption),
        "upperBound" -> upperBound.toString))
  }

  def adbcInvalidPartitionColumnError(column: String): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_ADBC_OPTIONS.INVALID_PARTITION_COLUMN",
      messageParameters = Map("column" -> toSQLId(Seq(column))))
  }

  def adbcNotAnIntegerOptionError(option: String, value: String): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_ADBC_OPTIONS.NOT_AN_INTEGER",
      messageParameters = Map(
        "option" -> toDSOption(option), "value" -> toSQLValue(value, StringType)))
  }

  def adbcNotAPositiveIntegerOptionError(
      option: String, value: String): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_ADBC_OPTIONS.NOT_A_POSITIVE_INTEGER",
      messageParameters = Map(
        "option" -> toDSOption(option), "value" -> toSQLValue(value, StringType)))
  }

  def adbcSchemaWithQueryError(
      schemaOption: String,
      tableOption: String,
      queryOption: String): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_ADBC_OPTIONS.SCHEMA_WITH_QUERY",
      messageParameters = Map(
        "schemaOption" -> toDSOption(schemaOption),
        "tableOption" -> toDSOption(tableOption),
        "queryOption" -> toDSOption(queryOption)))
  }

  def adbcDictionaryEncodedError(column: String): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "UNSUPPORTED_ARROWTYPE",
      messageParameters = Map("typeName" -> s"dictionary-encoded column ${toSQLId(Seq(column))}"))
  }

  def adbcWriteWithQueryError(
      queryOption: String, tableOption: String): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_ADBC_OPTIONS.WRITE_WITH_QUERY",
      messageParameters = Map(
        "queryOption" -> toDSOption(queryOption),
        "tableOption" -> toDSOption(tableOption)))
  }

  def adbcSchemaMismatchError(expected: StructType, actual: StructType): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "ADBC_SCHEMA_MISMATCH",
      messageParameters = Map("expected" -> toSQLType(expected), "actual" -> toSQLType(actual)))
  }

  def notAbsolutePathError(path: Path): SparkException = {
    SparkException.internalError(s"$path is not absolute path.")
  }

  // Throws a SparkRuntimeException when a CHECK constraint is violated, including details of the
  // violation.
  def checkViolation(
      constraintName: String,
      sqlStr: String,
      values: Map[String, Any]): SparkRuntimeException = {
    // Sort by the column name to generate consistent error messages in Scala 2.12 and 2.13.
    val valueLines = values.toSeq.sortBy(_._1).map {
      case (column, value) =>
        s" - $column : $value"
    }.mkString("\n")
    new SparkRuntimeException(
      errorClass = "CHECK_CONSTRAINT_VIOLATION",
      messageParameters = Map(
        "constraintName" -> constraintName,
        "expression" -> sqlStr,
        "values" -> valueLines
      )
    )
  }

  // Throws a SparkIllegalArgumentException when an invalid time unit is specified.
  // Note that the supported units are: HOUR, MINUTE, SECOND, MILLISECOND, MICROSECOND.
  def invalidTimeUnitError(
      functionName: String,
      invalidValue: String): Throwable = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_PARAMETER_VALUE.TIME_UNIT",
      messageParameters = Map(
        "functionName" -> toSQLId(functionName),
        "parameter" -> toSQLId("unit"),
        "invalidValue" -> toSQLValue(invalidValue)
      )
    )
  }

  // Throws a SparkRuntimeException when a CHECK constraint is violated, including details of the
  // violation. This is a Java-friendly version of the above method.
  def checkViolationJava(
      constraintName: String,
      sqlStr: String,
      columns: java.util.List[String],
      values: java.util.List[Any]): SparkRuntimeException = {
    checkViolation(constraintName, sqlStr, columns.asScala.zip(values.asScala).toMap)
  }

  def newCheckViolation(sqlStr: String, tableName: String): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "NEW_CHECK_CONSTRAINT_VIOLATION",
      messageParameters = Map(
        "expression" -> sqlStr,
        "tableName" -> tableName
      )
    )
  }

  def thetaInvalidInputSketchBuffer(function: String): Throwable = {
    new SparkRuntimeException(
      errorClass = "THETA_INVALID_INPUT_SKETCH_BUFFER",
      messageParameters = Map("function" -> toSQLId(function)))
  }

  def sketchInvalidLgNomEntries(function: String, min: Int, max: Int, value: Int): Throwable = {
    new SparkRuntimeException(
      errorClass = "SKETCH_INVALID_LG_NOM_ENTRIES",
      messageParameters = Map(
        "function" -> toSQLId(function),
        "min" -> toSQLValue(min, IntegerType),
        "max" -> toSQLValue(max, IntegerType),
        "value" -> toSQLValue(value, IntegerType)))
  }

  def thetaLgNomEntriesMustBeConstantError(function: String): Throwable = {
    new SparkRuntimeException(
      errorClass = "THETA_LG_NOM_ENTRIES_MUST_BE_CONSTANT",
      messageParameters = Map("function" -> toSQLId(function)))
  }

  def kllSketchInvalidQuantileRangeError(function: String): Throwable = {
    new SparkRuntimeException(
      errorClass = "KLL_SKETCH_INVALID_QUANTILE_RANGE",
      messageParameters = Map(
        "functionName" -> toSQLId(function)))
  }

  def kllSketchKMustBeConstantError(function: String): Throwable = {
    new SparkRuntimeException(
      errorClass = "KLL_SKETCH_K_MUST_BE_CONSTANT",
      messageParameters = Map("functionName" -> toSQLId(function)))
  }

  def kllSketchKOutOfRangeError(function: String, k: Int): Throwable = {
    new SparkRuntimeException(
      errorClass = "KLL_SKETCH_K_OUT_OF_RANGE",
      messageParameters = Map(
        "functionName" -> toSQLId(function),
        "k" -> toSQLValue(k, IntegerType)))
  }

  def vectorDimensionMismatchError(
    function: String,
    leftDim: Int,
    rightDim: Int): RuntimeException = {
    new SparkRuntimeException(
      errorClass = "VECTOR_DIMENSION_MISMATCH",
      messageParameters = Map(
        "functionName" -> toSQLId(function),
        "leftDim" -> leftDim.toString,
        "rightDim" -> rightDim.toString))
  }

  def invalidVectorNormDegreeError(
    function: String,
    degree: Float): RuntimeException = {
    new SparkRuntimeException(
      errorClass = "INVALID_VECTOR_NORM_DEGREE",
      messageParameters = Map(
        "functionName" -> toSQLId(function),
        "degree" -> degree.toString))
  }

  def tupleInvalidInputSketchBuffer(function: String): Throwable = {
    new SparkRuntimeException(
      errorClass = "TUPLE_INVALID_INPUT_SKETCH_BUFFER",
      messageParameters = Map("function" -> toSQLId(function)))
  }

  def tupleInvalidMode(function: String, mode: String, validModes: Seq[String]): Throwable = {
    new SparkRuntimeException(
      errorClass = "TUPLE_INVALID_SKETCH_MODE",
      messageParameters = Map(
        "function" -> toSQLId(function),
        "mode" -> mode,
        "validModes" -> validModes.mkString(", ")))
  }

  def tupleInvalidInputSketchBufferFamily(
      function: String,
      expectedFamily: String,
      actualFamily: String): Throwable = {
    new SparkRuntimeException(
      errorClass = "TUPLE_INVALID_INPUT_SKETCH_BUFFER_FAMILY",
      messageParameters = Map(
        "function" -> toSQLId(function),
        "expectedFamily" -> expectedFamily,
        "actualFamily" -> actualFamily))
  }

  def thetaInvalidInputSketchBufferFamily(
      function: String,
      expectedFamily: String,
      actualFamily: String): Throwable = {
    new SparkRuntimeException(
      errorClass = "THETA_INVALID_INPUT_SKETCH_BUFFER_FAMILY",
      messageParameters = Map(
        "function" -> toSQLId(function),
        "expectedFamily" -> expectedFamily,
        "actualFamily" -> actualFamily))
  }

  def lineSepCannotBeNullError(): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_LINE_SEPARATOR.NULL")
  }

  def lineSepCannotBeEmptyError(): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_LINE_SEPARATOR.EMPTY")
  }

  def lineSepTooLongError(length: Int): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_LINE_SEPARATOR.TOO_LONG",
      messageParameters = Map("length" -> length.toString))
  }

  def invalidOccurrenceError(functionName: String, occurrence: Int): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "INVALID_PARAMETER_VALUE.OCCURRENCE",
      messageParameters = Map(
        "functionName" -> toSQLId(functionName),
        "parameter" -> toSQLId("occurrence"),
        "actual" -> occurrence.toString
      )
    )
  }

  def binByInvalidRangeError(rangeStart: String, rangeEnd: String): Throwable = {
    new SparkRuntimeException(
      errorClass = "BIN_BY_INVALID_RANGE",
      messageParameters = Map("rangeStart" -> rangeStart, "rangeEnd" -> rangeEnd)
    )
  }

  def binByOverflowError(): SparkArithmeticException = {
    new SparkArithmeticException(
      errorClass = "DATETIME_OVERFLOW",
      messageParameters = Map("operation" -> "compute BIN BY bucket boundaries"),
      context = Array.empty,
      summary = "")
  }

  def gapFillOverflowError(context: QueryContext): SparkArithmeticException = {
    new SparkArithmeticException(
      errorClass = "GAP_FILL_DATETIME_OVERFLOW",
      messageParameters = Map.empty,
      context = getQueryContext(context),
      summary = getSummary(context))
  }

  def gapFillTooManyRowsError(
      numRows: Long,
      limit: Long,
      context: QueryContext): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "GAP_FILL_TOO_MANY_ROWS",
      messageParameters = Map("numRows" -> numRows.toString, "limit" -> limit.toString),
      context = getQueryContext(context),
      summary = getSummary(context))
  }

  def invalidParseSqlContext(parameter: String, value: String): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "INVALID_PARAMETER_VALUE.PARSE_SQL_CONTEXT",
      messageParameters = Map(
        "functionName" -> toSQLId("parse_sql"),
        "parameter" -> toSQLId(parameter),
        "invalidValue" -> toSQLValue(value, StringType)))
  }

  /** A duplicate identity in a parse_sql context array. */
  def invalidParseSqlContextDuplicate(parameter: String, value: String): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "INVALID_PARAMETER_VALUE.PARSE_SQL_CONTEXT",
      messageParameters = Map(
        "functionName" -> toSQLId("parse_sql"),
        "parameter" -> toSQLId(parameter),
        "invalidValue" ->
          s"${toSQLValue(value, StringType)}, which has the same identity as an earlier entry"))
  }

  /** A NULL element or field of a parse_sql context argument. The value is named as is. */
  def invalidParseSqlContextNull(parameter: String, nullPart: String): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "INVALID_PARAMETER_VALUE.PARSE_SQL_CONTEXT",
      messageParameters = Map(
        "functionName" -> toSQLId("parse_sql"),
        "parameter" -> toSQLId(parameter),
        "invalidValue" -> nullPart))
  }

  def parseSqlAnalyzeRequiresSession(): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "PARSE_SQL_ANALYZE_REQUIRES_SESSION",
      messageParameters = Map("functionName" -> toSQLId("parse_sql")))
  }

  def parseSqlAnalyzeUnsupportedScript(): SparkRuntimeException = {
    new SparkRuntimeException(
      errorClass = "PARSE_SQL_ANALYZE_UNSUPPORTED_SCRIPT",
      messageParameters = Map("functionName" -> toSQLId("parse_sql")))
  }

  def invalidDataSourceExternalLookupError(
      table: String,
      errorSubClass: String,
      messageParameters: Map[String, String] = Map.empty): Throwable = {
    new SparkRuntimeException(
      errorClass = s"DATA_SOURCE_INVALID_EXTERNAL_LOOKUP.$errorSubClass",
      messageParameters = Map("table" -> toSQLFreeFormId(table)) ++ messageParameters)
  }

  /**
   * An external lookup join node with a join type that its formation never produces. The type is
   * named by `toString`, because `JoinType.sql` throws for some types, such as `ExistenceJoin`.
   */
  def unexpectedExternalLookupJoinTypeError(joinType: JoinType): SparkException = {
    new SparkException(
      errorClass = "INTERNAL_ERROR_EXTERNAL_LOOKUP_JOIN.UNEXPECTED_JOIN_TYPE",
      messageParameters = Map("joinType" -> joinType.toString),
      cause = null)
  }

  /** The null-safe flags of an external lookup join do not match its lookup parameters. */
  def externalLookupNullSemanticsMismatchError(
      numParameters: Int,
      numNullSemantics: Int): SparkException = {
    new SparkException(
      errorClass = "INTERNAL_ERROR_EXTERNAL_LOOKUP_JOIN.NULL_SEMANTICS_MISMATCH",
      messageParameters = Map(
        "numParameters" -> numParameters.toString,
        "numNullSemantics" -> numNullSemantics.toString),
      cause = null)
  }

  /**
   * The output of an external lookup join, or of one of its batches, read past its end. It is a
   * NoSuchElementException, as the contract of `Iterator.next()` requires.
   */
  def externalLookupJoinOutputExhaustedError(): SparkNoSuchElementException = {
    new SparkNoSuchElementException(
      errorClass = "INTERNAL_ERROR_EXTERNAL_LOOKUP_JOIN.OUTPUT_EXHAUSTED",
      messageParameters = Map.empty)
  }

  /** The empty result cursor of an external lookup join read past its end. */
  def externalLookupCursorExhaustedError(): SparkNoSuchElementException = {
    new SparkNoSuchElementException(
      errorClass = "INTERNAL_ERROR_EXTERNAL_LOOKUP_JOIN.CURSOR_EXHAUSTED",
      messageParameters = Map.empty)
  }

  /** An external lookup reader used after it was closed. */
  def externalLookupReaderClosedError(): SparkException = {
    new SparkException(
      errorClass = "INTERNAL_ERROR_EXTERNAL_LOOKUP_JOIN.READER_CLOSED",
      messageParameters = Map.empty,
      cause = null)
  }

  /**
   * A failure of a Python data source while a task runs, with the error class of
   * [[QueryCompilationErrors.pythonDataSourceError]], which reports one during planning.
   */
  def pythonDataSourceExecutionError(action: String, tpe: String, msg: String): Throwable = {
    new SparkRuntimeException(
      errorClass = "PYTHON_DATA_SOURCE_ERROR",
      messageParameters = Map("action" -> action, "type" -> tpe, "msg" -> msg))
  }
}
