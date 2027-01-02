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

import org.apache.hadoop.fs.Path

import org.apache.spark.{SPARK_DOC_ROOT, SparkException, SparkIllegalArgumentException, SparkThrowable, SparkUnsupportedOperationException}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.{ExtendedAnalysisException, FunctionIdentifier, InternalRow, QualifiedTableName, TableIdentifier}
import org.apache.spark.sql.catalyst.analysis.{CannotReplaceMissingTableException, FunctionAlreadyExistsException, NamedRelation, NamespaceAlreadyExistsException, NoSuchFunctionException, NoSuchNamespaceException, NoSuchPartitionException, NoSuchTableException, Star, TableAlreadyExistsException, UnresolvedPlanId, UnresolvedRegex}
import org.apache.spark.sql.catalyst.catalog.{BucketSpec, CatalogTable, InvalidUDFClassException}
import org.apache.spark.sql.catalyst.catalog.CatalogTypes.TablePartitionSpec
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeReference, AttributeSet, CreateMap, CreateStruct, Expression, GroupingID, Literal, NamedExpression, SortOrder, SpecifiedWindowFrame, UnaryMinus, WindowFrame, WindowFunction, WindowSpecDefinition}
import org.apache.spark.sql.catalyst.expressions.aggregate.AnyValue
import org.apache.spark.sql.catalyst.plans.JoinType
import org.apache.spark.sql.catalyst.plans.logical.{Assignment, InputParameter, Join, LogicalPlan, SerdeInfo, Window}
import org.apache.spark.sql.catalyst.trees.{Origin, TreeNode}
import org.apache.spark.sql.catalyst.util.{quoteIdentifier, FileTypeColumnUsage, ParseMode}
import org.apache.spark.sql.connector.catalog._
import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._
import org.apache.spark.sql.connector.expressions.{BucketTransform, ClusterByTransform, SortedBucketTransform, Transform}
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.SQLConf.LEGACY_CTE_PRECEDENCE_POLICY
import org.apache.spark.sql.internal.StaticSQLConf
import org.apache.spark.sql.sources.Filter
import org.apache.spark.sql.streaming.OutputMode
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.SchemaUtils.ColumnPath
import org.apache.spark.util.ArrayImplicits._

/**
 * Object for grouping error messages from exceptions thrown during query compilation.
 * As commands are executed eagerly, this also includes errors thrown during the execution of
 * commands, which users can see immediately.
 */
private[sql] object QueryCompilationErrors extends QueryErrorsBase with CompilationErrors {

  def unexpectedRequiredParameter(
      routineName: String, parameters: Seq[InputParameter]): Throwable = {
    val errorMessage = s"Routine ${toSQLId(routineName)} has an unexpected required argument for" +
      s" the provided routine signature ${parameters.mkString("[", ", ", "]")}." +
      s" All required arguments should come before optional arguments."
    SparkException.internalError(errorMessage)
  }

  def namedArgumentsNotSupported(functionName: String) : Throwable = {
    new AnalysisException(
      errorClass = "NAMED_PARAMETERS_NOT_SUPPORTED",
      messageParameters = Map("functionName" -> toSQLId(functionName))
    )
  }

  def invalidUDFParameterPlaceholder(placeholder: String): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_UDF_PARAMETER_PLACEHOLDER",
      messageParameters = Map("placeholder" -> placeholder)
    )
  }

  def invalidUDFParameterPlaceholderIndex(index: Int, numParams: Int): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_UDF_PARAMETER_PLACEHOLDER_INDEX",
      messageParameters = Map(
        "index" -> index.toString,
        "numParams" -> numParams.toString)
    )
  }

  def charVarcharNotSupportedInPython(feature: String, dataType: String): Throwable = {
    new AnalysisException(
      errorClass = "CHAR_VARCHAR_NOT_SUPPORTED_IN_PYTHON",
      messageParameters = Map("feature" -> feature, "data_type" -> dataType))
  }

  def positionalAndNamedArgumentDoubleReference(
      routineName: String, parameterName: String): Throwable = {
    val errorClass =
      "DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT.BOTH_POSITIONAL_AND_NAMED"
    new AnalysisException(
      errorClass = errorClass,
      messageParameters = Map(
        "routineName" -> toSQLId(routineName),
        "parameterName" -> toSQLId(parameterName))
    )
  }

  def doubleNamedArgumentReference(
      routineName: String, parameterName: String): Throwable = {
    val errorClass =
      "DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT.DOUBLE_NAMED_ARGUMENT_REFERENCE"
    new AnalysisException(
      errorClass = errorClass,
      messageParameters = Map(
        "routineName" -> toSQLId(routineName),
        "parameterName" -> toSQLId(parameterName))
    )
  }

  def requiredParameterNotFound(
      routineName: String, parameterName: String, index: Int) : Throwable = {
    new AnalysisException(
      errorClass = "REQUIRED_PARAMETER_NOT_FOUND",
      messageParameters = Map(
        "routineName" -> toSQLId(routineName),
        "parameterName" -> toSQLId(parameterName),
        "index" -> index.toString)
    )
  }

  def unrecognizedParameterName(
      routineName: String, argumentName: String, candidates: Seq[String]): Throwable = {
    import org.apache.spark.sql.catalyst.util.StringUtils.orderSuggestedIdentifiersBySimilarity

    val inputs = candidates.map(candidate => Seq(candidate))
    val recommendations = orderSuggestedIdentifiersBySimilarity(argumentName, inputs)
      .take(3)
    new AnalysisException(
      errorClass = "UNRECOGNIZED_PARAMETER_NAME",
      messageParameters = Map(
        "routineName" -> toSQLId(routineName),
        "argumentName" -> toSQLId(argumentName),
        "proposal" -> recommendations.mkString(" "))
    )
  }

  def multipartCatalogNameNotAllowed(nameParts: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_SQL_SYNTAX.MULTI_PART_NAME",
      messageParameters = Map(
        "statement" -> toSQLStmt("SET CATALOG"),
        "name" -> toSQLId(nameParts))
    )
  }

  def unexpectedPositionalArgument(
      routineName: String,
      precedingNamedArgument: String): Throwable = {
    new AnalysisException(
      errorClass = "UNEXPECTED_POSITIONAL_ARGUMENT",
      messageParameters = Map(
        "routineName" -> toSQLId(routineName),
        "parameterName" -> toSQLId(precedingNamedArgument))
    )
  }

  def groupingIDMismatchError(groupingID: GroupingID, groupByExprs: Seq[Expression]): Throwable = {
    new AnalysisException(
      errorClass = "GROUPING_ID_COLUMN_MISMATCH",
      messageParameters = Map(
        "groupingIdColumn" -> groupingID.groupByExprs.mkString(","),
        "groupByColumns" -> groupByExprs.mkString(",")))
  }

  def groupingColInvalidError(groupingCol: Expression, groupByExprs: Seq[Expression]): Throwable = {
    new AnalysisException(
      errorClass = "GROUPING_COLUMN_MISMATCH",
      messageParameters = Map(
        "grouping" -> groupingCol.toString,
        "groupingColumns" -> groupByExprs.mkString(",")))
  }

  def groupingSizeTooLargeError(sizeLimit: Int): Throwable = {
    new AnalysisException(
      errorClass = "GROUPING_SIZE_LIMIT_EXCEEDED",
      messageParameters = Map("maxSize" -> sizeLimit.toString))
  }

  def zeroArgumentIndexError(): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_PARAMETER_VALUE.ZERO_INDEX",
      messageParameters = Map(
        "parameter" -> toSQLId("strfmt"),
        "functionName" -> toSQLId("format_string")))
  }

  def binaryFormatError(funcName: String, invalidFormat: String): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_PARAMETER_VALUE.BINARY_FORMAT",
      messageParameters = Map(
        "parameter" -> toSQLId("format"),
        "functionName" -> toSQLId(funcName),
        "invalidFormat" -> toSQLValue(invalidFormat, StringType)))
  }

  def nullArgumentError(funcName: String, parameter: String): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_PARAMETER_VALUE.NULL",
      messageParameters = Map(
        "parameter" -> toSQLId(parameter),
        "functionName" -> toSQLId(funcName)))
  }

  def invalidRandomSeedParameter(functionName: String, invalidValue: Expression): Throwable = {
    invalidParameter("LONG", functionName, "seed", invalidValue)
  }

  def invalidReverseParameter(invalidValue: Expression): Throwable = {
    invalidParameter("BOOLEAN", "collect_top_k", "reverse", invalidValue)
  }

  def invalidNumParameter(invalidValue: Expression): Throwable = {
    invalidParameter("INTEGER", "collect_top_k", "num", invalidValue)
  }

  def invalidIgnoreNullsParameter(functionName: String, invalidValue: Expression): Throwable = {
    invalidParameter("BOOLEAN", functionName, "ignoreNulls", invalidValue)
  }

  def invalidIgnoreNAParameter(functionName: String, invalidValue: Expression): Throwable = {
    invalidParameter("BOOLEAN", functionName, "ignoreNA", invalidValue)
  }

  def invalidDdofParameter(functionName: String, invalidValue: Expression): Throwable = {
    invalidParameter("INTEGER", functionName, "ddof", invalidValue)
  }

  def invalidAlphaParameter(invalidValue: Expression): Throwable = {
    invalidParameter("DOUBLE", "ewm", "alpha", invalidValue)
  }

  def invalidStringParameter(
      functionName: String,
      parameter: String,
      invalidValue: Expression): Throwable = {
    invalidParameter("STRING", functionName, parameter, invalidValue)
  }

  def invalidParameter(
      subClass: String,
      functionName: String,
      parameter: String,
      invalidValue: Expression): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_PARAMETER_VALUE." + subClass,
      messageParameters = Map(
        "functionName" -> toSQLId(functionName),
        "parameter" -> toSQLId(parameter),
        "invalidValue" -> toSQLExpr(invalidValue)))
  }

  def invalidParseSqlMode(mode: Expression): Throwable = {
    invalidParameter("PARSE_SQL_MODE", "parse_sql", "mode", mode)
  }

  def cannotEvaluateParameterError(
      functionName: String,
      parameter: String,
      invalidValue: Expression,
      cause: Throwable): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_PARAMETER_VALUE.EVALUATION_ERROR",
      messageParameters = Map(
        "functionName" -> toSQLId(functionName),
        "parameter" -> toSQLId(parameter),
        "invalidValue" -> toSQLExpr(invalidValue)),
      cause = Some(cause))
  }

  def duplicateKeyError(key: String): Throwable = {
    new AnalysisException(
      errorClass = "DUPLICATE_KEY",
      messageParameters = Map("keyColumn" -> toSQLId(Seq(key))))
  }

  def unorderablePivotColError(pivotCol: Expression): Throwable = {
    new AnalysisException(
      errorClass = "INCOMPARABLE_PIVOT_COLUMN",
      messageParameters = Map("columnName" -> toSQLId(pivotCol.sql)))
  }

  def nonLiteralPivotValError(pivotVal: Expression): Throwable = {
    new AnalysisException(
      errorClass = "NON_LITERAL_PIVOT_VALUES",
      messageParameters = Map("expression" -> toSQLExpr(pivotVal)))
  }

  def pivotValDataTypeMismatchError(pivotVal: Expression, pivotCol: Expression): Throwable = {
    new AnalysisException(
      errorClass = "PIVOT_VALUE_DATA_TYPE_MISMATCH",
      messageParameters = Map(
        "value" -> pivotVal.toString,
        "valueType" -> pivotVal.dataType.simpleString,
        "pivotType" -> pivotCol.dataType.catalogString))
  }

  // Wrap `given` in backticks due to it will become a keyword in Scala 3.
  def unpivotRequiresAttributes(
      `given`: String,
      empty: String,
      expressions: Seq[NamedExpression]): Throwable = {
    val nonAttributes = expressions.filterNot(_.isInstanceOf[Attribute]).map(toSQLExpr)
    new AnalysisException(
      errorClass = "UNPIVOT_REQUIRES_ATTRIBUTES",
      messageParameters = Map(
        "given" -> `given`,
        "empty" -> empty,
        "expressions" -> nonAttributes.mkString(", ")))
  }

  def unpivotRequiresValueColumns(): Throwable = {
    new AnalysisException(
      errorClass = "UNPIVOT_REQUIRES_VALUE_COLUMNS",
      messageParameters = Map.empty)
  }

  def unpivotValueSizeMismatchError(names: Int): Throwable = {
    new AnalysisException(
      errorClass = "UNPIVOT_VALUE_SIZE_MISMATCH",
      messageParameters = Map("names" -> names.toString))
  }

  def unpivotValueDataTypeMismatchError(values: Seq[Seq[NamedExpression]]): Throwable = {
    val dataTypes = values.map {
      case Seq(value) => value
      // wrap multiple values into a struct to get a nice name for them
      case seq => Some(CreateStruct(seq)).map(e => Alias(e, e.sql)()).get
    }
      .groupBy(_.dataType)
      .transform((_, values) => values.map(value => toSQLId(value.name)).sorted)
      .transform((_, values) => if (values.length > 3) values.take(3) :+ "..." else values)
      .toList.sortBy(_._1.sql)
      .map { case (dataType, values) => s"${toSQLType(dataType)} (${values.mkString(", ")})" }

    new AnalysisException(
      errorClass = "UNPIVOT_VALUE_DATA_TYPE_MISMATCH",
      messageParameters = Map("types" -> dataTypes.mkString(", ")))
  }

  def binByAlignToTypeMismatchError(
      originType: DataType,
      rangeType: DataType): Throwable = {
    new AnalysisException(
      errorClass = "BIN_BY_ALIGN_TO_TYPE_MISMATCH",
      messageParameters = Map(
        "originType" -> toSQLType(originType),
        "rangeType" -> toSQLType(rangeType)))
  }

  def binByDisabledError(): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.BIN_BY",
      messageParameters = Map.empty)
  }

  def gapFillNotSupportedError(): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.GAP_FILL",
      messageParameters = Map.empty)
  }

  def gapFillColumnsNotInInputError(clause: String, column: Attribute): Throwable = {
    new AnalysisException(
      errorClass = "GAP_FILL_COLUMNS_NOT_IN_INPUT",
      messageParameters = Map(
        "columnName" -> toSQLId(column.qualifier :+ column.name),
        "clause" -> clause))
  }

  def gapFillRequiresTopLevelColumnError(column: Expression): Throwable = {
    new AnalysisException(
      errorClass = "GAP_FILL_REQUIRES_TOP_LEVEL_COLUMN",
      messageParameters = Map("columnName" -> toSQLExpr(column)))
  }

  def gapFillTimeTypeMismatchError(columnName: String, columnType: DataType): Throwable = {
    new AnalysisException(
      errorClass = "GAP_FILL_TIME_TYPE_MISMATCH",
      messageParameters = Map(
        "columnName" -> toSQLId(Seq(columnName)),
        "columnType" -> toSQLType(columnType)))
  }

  def gapFillInvalidPartitionColumnError(columnName: String): Throwable = {
    new AnalysisException(
      errorClass = "GAP_FILL_INVALID_PARTITION_COLUMN",
      messageParameters = Map("columnName" -> toSQLId(Seq(columnName))))
  }

  def gapFillInvalidFillColumnError(columnName: String): Throwable = {
    new AnalysisException(
      errorClass = "GAP_FILL_INVALID_FILL_COLUMN",
      messageParameters = Map("columnName" -> toSQLId(Seq(columnName))))
  }

  def gapFillDuplicateFillColumnError(columnName: String): Throwable = {
    new AnalysisException(
      errorClass = "GAP_FILL_DUPLICATE_FILL_COLUMN",
      messageParameters = Map("columnName" -> toSQLId(Seq(columnName))))
  }

  def gapFillInvalidIntervalTypeError(clause: String, expr: Expression): Throwable = {
    new AnalysisException(
      errorClass = "GAP_FILL_INVALID_INTERVAL_TYPE",
      messageParameters = Map("clause" -> clause, "inputType" -> toSQLType(expr.dataType)))
  }

  def gapFillArgumentTypeMismatchError(
      clause: String,
      argType: DataType,
      timeType: DataType): Throwable = {
    new AnalysisException(
      errorClass = "GAP_FILL_ARGUMENT_TYPE_MISMATCH",
      messageParameters = Map(
        "clause" -> clause,
        "argType" -> toSQLType(argType),
        "timeType" -> toSQLType(timeType)))
  }

  def gapFillValueOutOfRangeError(
      clause: String,
      expr: Expression,
      micros: Long,
      maxMicros: Long): Throwable = {
    val intervalType = DayTimeIntervalType()
    new AnalysisException(
      errorClass = "DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE",
      messageParameters = Map(
        "sqlExpr" -> toSQLExpr(expr),
        "exprName" -> toSQLId(clause),
        "valueRange" ->
          s"(${toSQLValue(0L, intervalType)}, ${toSQLValue(maxMicros, intervalType)}]",
        "currentValue" -> toSQLValue(micros, expr.dataType)))
  }

  def gapFillInvalidDateBinWidthError(micros: Long, dataType: DataType): Throwable = {
    new AnalysisException(
      errorClass = "GAP_FILL_INVALID_DATE_BIN_WIDTH",
      messageParameters = Map("binWidth" -> toSQLValue(micros, dataType)))
  }

  def gapFillConstantTypeMismatchError(
      valueType: DataType,
      columnName: String,
      columnType: DataType): Throwable = {
    new AnalysisException(
      errorClass = "GAP_FILL_CONSTANT_TYPE_MISMATCH",
      messageParameters = Map(
        "valueType" -> toSQLType(valueType),
        "columnType" -> toSQLType(columnType),
        "columnName" -> toSQLId(Seq(columnName))))
  }

  def gapFillInvalidRangeError(rangeStart: Any, rangeEnd: Any, timeType: DataType): Throwable = {
    new AnalysisException(
      errorClass = "GAP_FILL_INVALID_RANGE",
      messageParameters = Map(
        "rangeStart" -> toSQLValue(rangeStart, timeType),
        "rangeEnd" -> toSQLValue(rangeEnd, timeType)))
  }

  def gapFillLinearTypeMismatchError(columnName: String, columnType: DataType): Throwable = {
    new AnalysisException(
      errorClass = "GAP_FILL_LINEAR_TYPE_MISMATCH",
      messageParameters = Map(
        "columnName" -> toSQLId(Seq(columnName)),
        "columnType" -> toSQLType(columnType)))
  }

  def gapFillPartitionKeyTypeNotSupportedError(
      columnName: String,
      columnType: DataType): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.GAP_FILL_PARTITION_KEY_TYPE",
      messageParameters = Map(
        "columnName" -> toSQLId(Seq(columnName)),
        "columnType" -> toSQLType(columnType)))
  }

  def gapFillTimestampNanosNotSupportedError(
      columnName: String,
      columnType: DataType): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.GAP_FILL_TIMESTAMP_NANOS",
      messageParameters = Map(
        "columnName" -> toSQLId(Seq(columnName)),
        "columnType" -> toSQLType(columnType)))
  }

  def interpolateFunctionNotSupportedError(funcName: String): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.INTERPOLATE_WINDOW_FUNCTION",
      messageParameters = Map("funcName" -> toSQLId(funcName)))
  }

  def windowFunctionRequiresSingleOrderByError(
      funcName: String,
      count: Int,
      origin: Origin): Throwable = {
    new AnalysisException(
      errorClass = "WINDOW_FUNCTION_REQUIRES_SINGLE_ORDER_BY",
      messageParameters = Map("funcName" -> toSQLId(funcName), "count" -> count.toString),
      origin = origin)
  }

  def interpolateOrderByTypeMismatchError(
      funcName: String,
      orderBy: Expression,
      origin: Origin): Throwable = {
    new AnalysisException(
      errorClass = "INTERPOLATE_ORDER_BY_TYPE_MISMATCH",
      messageParameters = Map(
        "funcName" -> toSQLId(funcName),
        "orderBy" -> toSQLExpr(orderBy),
        "orderByType" -> toSQLType(orderBy.dataType)),
      origin = origin)
  }

  def interpolateTimestampNanosNotSupportedError(
      funcName: String,
      orderBy: Expression,
      origin: Origin): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.INTERPOLATE_TIMESTAMP_NANOS",
      messageParameters = Map(
        "funcName" -> toSQLId(funcName),
        "orderBy" -> toSQLExpr(orderBy),
        "orderByType" -> toSQLType(orderBy.dataType)),
      origin = origin)
  }

  def interpolateStreamingNotSupportedError(funcName: String, origin: Origin): Throwable = {
    new AnalysisException(
      errorClass = "INTERPOLATE_STREAMING_NOT_SUPPORTED",
      messageParameters = Map("funcName" -> toSQLId(funcName)),
      origin = origin)
  }

  def restrictedModeFeatureError(feature: String): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.SQL_RESTRICTED_MODE",
      messageParameters = Map(
        "feature" -> feature,
        "config" -> toSQLConf(StaticSQLConf.RESTRICTED_MODE_ENABLED.key)))
  }

  def binByRequiresTopLevelColumnError(reference: Expression): Throwable = {
    new AnalysisException(
      errorClass = "BIN_BY_REQUIRES_TOP_LEVEL_COLUMN",
      messageParameters = Map("columnName" -> toSQLExpr(reference)))
  }

  def binByInvalidDistributeColumnTypeError(
      columnName: String,
      columnType: DataType): Throwable = {
    new AnalysisException(
      errorClass = "BIN_BY_INVALID_DISTRIBUTE_COLUMN_TYPE",
      messageParameters = Map(
        "columnName" -> toSQLId(columnName),
        "columnType" -> toSQLType(columnType)))
  }

  def binByDuplicateDistributeColumnError(columnName: String): Throwable = {
    new AnalysisException(
      errorClass = "BIN_BY_DUPLICATE_DISTRIBUTE_COLUMN",
      messageParameters = Map("columnName" -> toSQLId(columnName)))
  }

  def binByInvalidAlignToError(expr: Expression): Throwable = {
    new AnalysisException(
      errorClass = "BIN_BY_INVALID_ALIGN_TO",
      messageParameters = Map("expr" -> toSQLExpr(expr)))
  }

  def binByInvalidBinWidthError(expr: Expression): Throwable = {
    new AnalysisException(
      errorClass = "BIN_BY_INVALID_BIN_WIDTH",
      messageParameters = Map("expr" -> toSQLExpr(expr)))
  }

  def binByNonPositiveBinWidthError(expr: Expression): Throwable = {
    new AnalysisException(
      errorClass = "BIN_BY_NON_POSITIVE_BIN_WIDTH",
      messageParameters = Map("expr" -> toSQLExpr(expr)))
  }

  def binByInvalidBinWidthTypeError(expr: Expression): Throwable = {
    new AnalysisException(
      errorClass = "BIN_BY_INVALID_BIN_WIDTH_TYPE",
      messageParameters = Map("inputType" -> toSQLType(expr.dataType)))
  }

  def binByMissingDistributeError(): Throwable = {
    new AnalysisException(
      errorClass = "BIN_BY_MISSING_DISTRIBUTE",
      messageParameters = Map.empty)
  }

  def nonFoldableClauseInputError(clause: String, expr: Expression): Throwable = {
    new AnalysisException(
      errorClass = "DATATYPE_MISMATCH.NON_FOLDABLE_INPUT",
      messageParameters = Map(
        "sqlExpr" -> toSQLExpr(expr),
        "inputName" -> toSQLId(clause),
        "inputType" -> toSQLType(expr.dataType),
        "inputExpr" -> toSQLExpr(expr)))
  }

  def binByNullArgumentError(clause: String): Throwable = {
    new AnalysisException(
      errorClass = "BIN_BY_NULL_ARGUMENT",
      messageParameters = Map("clause" -> clause))
  }

  def binByRangeTypeMismatchError(
      columnName: String,
      columnType: DataType): Throwable = {
    new AnalysisException(
      errorClass = "BIN_BY_RANGE_TYPE_MISMATCH",
      messageParameters = Map(
        "columnName" -> toSQLId(columnName),
        "columnType" -> toSQLType(columnType)))
  }

  def unsupportedIfNotExistsError(tableName: String): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.INSERT_PARTITION_SPEC_IF_NOT_EXISTS",
      messageParameters = Map("tableName" -> toSQLId(tableName)))
  }

  def unsupportedSetOperationOnMapType(mapCol: Attribute, origin: Origin): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.SET_OPERATION_ON_MAP_TYPE",
      messageParameters = Map(
        "colName" -> toSQLId(mapCol.name),
        "dataType" -> toSQLType(mapCol.dataType)
      ),
      origin = origin
    )
  }

  def unsupportedSetOperationOnVariantType(variantCol: Attribute, origin: Origin): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.SET_OPERATION_ON_VARIANT_TYPE",
      messageParameters = Map(
        "colName" -> toSQLId(variantCol.name),
        "dataType" -> toSQLType(variantCol.dataType)
      ),
      origin = origin
    )
  }

  def unsupportedSetOperationOnFileType(fileCol: Attribute, origin: Origin): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.SET_OPERATION_ON_FILE_TYPE",
      messageParameters = Map(
        "colName" -> toSQLId(fileCol.name),
        "dataType" -> toSQLType(fileCol.dataType)
      ),
      origin = origin
    )
  }

  def nonPartitionColError(partitionName: String): Throwable = {
    new AnalysisException(
      errorClass = "NON_PARTITION_COLUMN",
      messageParameters = Map("columnName" -> toSQLId(partitionName)))
  }

  def missingStaticPartitionColumn(staticName: String): Throwable = {
    SparkException.internalError(s"Unknown static partition column: $staticName.")
  }

  def staticPartitionInUserSpecifiedColumnsError(staticName: String): Throwable = {
    new AnalysisException(
      errorClass = "STATIC_PARTITION_COLUMN_IN_INSERT_COLUMN_LIST",
      messageParameters = Map("staticName" -> staticName))
  }

  def nestedGeneratorError(trimmedNestedGenerator: Expression): Throwable = {
    new AnalysisException(errorClass = "UNSUPPORTED_GENERATOR.NESTED_IN_EXPRESSIONS",
      messageParameters = Map("expression" -> toSQLExpr(trimmedNestedGenerator)))
  }

  def moreThanOneGeneratorError(generators: Seq[Expression]): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_GENERATOR.MULTI_GENERATOR",
      messageParameters = Map(
        "num" -> generators.size.toString,
        "generators" -> generators.map(toSQLExpr).mkString(", ")))
  }

  def generatorOutsideSelectError(plan: LogicalPlan): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_GENERATOR.OUTSIDE_SELECT",
      messageParameters = Map("plan" -> plan.simpleString(SQLConf.get.maxToStringFields)))
  }

  def legacyStoreAssignmentPolicyError(): Throwable = {
    val configKey = SQLConf.STORE_ASSIGNMENT_POLICY.key
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1000",
      messageParameters = Map("configKey" -> configKey))
  }

  def namedArgumentsNotEnabledError(functionName: String, argumentName: String): Throwable = {
    new AnalysisException(
      errorClass = "NAMED_PARAMETER_SUPPORT_DISABLED",
      messageParameters = Map(
        "functionName" -> toSQLId(functionName),
        "argument" -> toSQLId(argumentName))
    )
  }

  def collatedStringsInMapKeysNotSupportedError(): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.COLLATIONS_IN_MAP_KEYS",
      messageParameters = Map.empty)
  }

  def objectLevelCollationsNotEnabledError(): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.OBJECT_LEVEL_COLLATIONS",
      messageParameters = Map.empty
    )
  }

  def schemaLevelCollationsNotEnabledError(): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.SCHEMA_LEVEL_COLLATIONS",
      messageParameters = Map.empty
    )
  }

  def trailingCommaInSelectError(origin: Origin): Throwable = {
    new AnalysisException(
      errorClass = "TRAILING_COMMA_IN_SELECT",
      messageParameters = Map.empty,
      origin = origin
    )
  }

  def unresolvedUsingColForJoinError(
      colName: String, suggestion: String, side: String): Throwable = {
    new AnalysisException(
      errorClass = "UNRESOLVED_USING_COLUMN_FOR_JOIN",
      messageParameters = Map(
        "colName" -> toSQLId(colName),
        "side" -> side,
        "suggestion" -> suggestion))
  }

  def unresolvedAttributeError(
      errorClass: String,
      colName: String,
      candidates: Seq[String],
      origin: Origin): Throwable = {
    val commonParam = Map("objectName" -> toSQLId(colName))
    val proposalParam = if (candidates.isEmpty) {
        Map.empty[String, String]
      } else {
        Map("proposal" -> candidates.take(5).map(toSQLId).mkString(", "))
      }
    val errorSubClass = if (candidates.isEmpty) "WITHOUT_SUGGESTION" else "WITH_SUGGESTION"
    new AnalysisException(
      errorClass = s"$errorClass.$errorSubClass",
      messageParameters = commonParam ++ proposalParam,
      origin = origin
    )
  }

  def unresolvedColumnError(columnName: String, proposal: Seq[String]): Throwable = {
    val commonParam = Map("objectName" -> toSQLId(columnName))
    val proposalParam = if (proposal.isEmpty) {
      Map.empty[String, String]
    } else {
      Map("proposal" -> proposal.take(5).map(toSQLId).mkString(", "))
    }
    val errorSubClass = if (proposal.isEmpty) "WITHOUT_SUGGESTION" else "WITH_SUGGESTION"
    new AnalysisException(
      errorClass = s"UNRESOLVED_COLUMN.$errorSubClass",
      messageParameters = commonParam ++ proposalParam)
  }

  def unresolvedFieldError(
      fieldName: String,
      columnPath: Seq[String],
      proposal: Seq[String]): Throwable = {
    val commonParams = Map(
      "fieldName" -> toSQLId(fieldName),
      "columnPath" -> toSQLId(columnPath))
    val proposalParam = if (proposal.isEmpty) {
        Map.empty[String, String]
      } else {
        Map("proposal" -> proposal.map(toSQLId).mkString(", "))
      }
    val errorSubClass = if (proposal.isEmpty) "WITHOUT_SUGGESTION" else "WITH_SUGGESTION"
    new AnalysisException(
      errorClass = s"UNRESOLVED_FIELD.$errorSubClass",
      messageParameters = commonParams ++ proposalParam)
  }

  def dataTypeMismatchForDeserializerError(
      dataType: DataType, desiredType: String): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_DESERIALIZER.DATA_TYPE_MISMATCH",
      messageParameters = Map(
        "desiredType" -> toSQLType(desiredType),
        "dataType" -> toSQLType(dataType)))
  }

  def fieldNumberMismatchForDeserializerError(
      schema: DataType, maxOrdinal: Int): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_DESERIALIZER.FIELD_NUMBER_MISMATCH",
      messageParameters = Map(
        "schema" -> toSQLType(schema),
        "ordinal" -> (maxOrdinal + 1).toString))
  }

  def upCastFailureError(
      fromStr: String, from: Expression, to: DataType, walkedTypePath: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "CANNOT_UP_CAST_DATATYPE",
      messageParameters = Map(
        "expression" -> fromStr,
        "sourceType" -> toSQLType(from.dataType),
        "targetType" ->  toSQLType(to),
        "details" -> (s"The type path of the target object is:\n" +
          walkedTypePath.mkString("", "\n", "\n") +
          "You can either add an explicit cast to the input data or choose a higher precision " +
          "type of the field in the target object"))
    )
  }

  def outerScopeFailureForNewInstanceError(className: String): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1002",
      messageParameters = Map("className" -> className))
  }

  def referenceColNotFoundForAlterTableChangesError(
      fieldName: String, fields: Array[String]): Throwable = {
    new AnalysisException(
      errorClass = "FIELD_NOT_FOUND",
      messageParameters = Map(
        "fieldName" -> toSQLId(fieldName),
        "fields" -> fields.mkString(", ")))
  }

  def windowSpecificationNotDefinedError(windowName: String): Throwable = {
    new AnalysisException(
      errorClass = "MISSING_WINDOW_SPECIFICATION",
      messageParameters = Map(
        "windowName" -> windowName,
        "docroot" -> SPARK_DOC_ROOT)
      )
  }

  def nonDeterministicGroupingSetExpressionError(expr: Expression): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_NON_DETERMINISTIC_EXPRESSIONS",
      messageParameters = Map("sqlExprs" -> toSQLExpr(expr)),
      origin = expr.origin)
  }

  def groupingMustWithGroupingSetsOrCubeOrRollupError(): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_GROUPING_EXPRESSION",
      messageParameters = Map.empty)
  }

  def pandasUDFAggregateNotSupportedInPivotError(): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.PANDAS_UDAF_IN_PIVOT",
      messageParameters = Map.empty)
  }

  def nonAggregatedColumnInPivotError(column: Attribute): Throwable = {
    new AnalysisException(
      errorClass = "NON_AGGREGATED_COLUMN_IN_PIVOT",
      messageParameters = Map("columnName" -> toSQLId(Seq(column.name))),
      origin = column.origin)
  }

  def writeIntoTempViewNotAllowedError(quoted: String): Throwable = {
    new AnalysisException(
      errorClass = "VIEW_WRITE_NOT_ALLOWED",
      messageParameters = Map("name" -> quoted))
  }

  def readNonStreamingTempViewError(nameParts: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "CANNOT_READ_VIEW_AS_STREAM.BATCH_TEMP_VIEW",
      messageParameters = Map("viewName" -> toSQLId(nameParts)))
  }

  def viewDepthExceedsMaxResolutionDepthError(
      viewNameParts: Seq[String], maxNestedDepth: Int, t: TreeNode[_]): Throwable = {
    new AnalysisException(
      errorClass = "VIEW_EXCEED_MAX_NESTED_DEPTH",
      messageParameters = Map(
        "viewName" -> toSQLId(viewNameParts),
        "maxNestedDepth" -> maxNestedDepth.toString),
      origin = t.origin)
  }

  def insertIntoViewNotAllowedError(identifier: TableIdentifier, t: TreeNode[_]): Throwable = {
    new AnalysisException(
      errorClass = "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE",
      messageParameters = Map(
        "viewName" -> toSQLId(identifier.nameParts),
        "operation" -> "INSERT"),
      origin = t.origin)
  }

  def unsupportedInsertWithSchemaEvolution(): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_INSERT_WITH_SCHEMA_EVOLUTION",
      messageParameters = Map.empty)
  }

  def unsupportedInsertReplaceOnOrUsing(tableName: String): Throwable = {
    unsupportedTableOperationError(tableName, "INSERT INTO ... REPLACE ON/USING")
  }

  def unsupportedInsertReplaceWhere(tableName: String): Throwable = {
    unsupportedTableOperationError(tableName, "INSERT INTO ... REPLACE WHERE")
  }

  def writeIntoViewNotAllowedError(identifier: TableIdentifier, t: TreeNode[_]): Throwable = {
    writeIntoViewNotAllowedError(identifier.nameParts, t.origin)
  }

  def writeIntoViewNotAllowedError(
      nameParts: Seq[String],
      origin: Origin = Origin()): Throwable = {
    new AnalysisException(
      errorClass = "VIEW_WRITE_NOT_ALLOWED",
      messageParameters = Map("name" -> toSQLId(nameParts)),
      origin = origin)
  }

  def writeIntoV1TableNotAllowedError(identifier: TableIdentifier, t: TreeNode[_]): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.DATAFRAME_WRITER_V2_TO_V1_TABLE",
      messageParameters = Map("tableName" -> toSQLId(identifier.nameParts)),
      origin = t.origin)
  }

  def expectTableNotViewError(
      nameParts: Seq[String],
      cmd: String,
      suggestAlternative: Boolean,
      t: TreeNode[_]): Throwable = {
    new AnalysisException(
      errorClass = if (suggestAlternative) {
        "EXPECT_TABLE_NOT_VIEW.USE_ALTER_VIEW"
      } else {
        "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE"
      },
      messageParameters = Map(
        "viewName" -> toSQLId(nameParts),
        "operation" -> cmd),
      origin = t.origin)
  }

  def expectViewNotTableError(
      nameParts: Seq[String],
      cmd: String,
      suggestAlternative: Boolean,
      t: TreeNode[_]): Throwable = {
    new AnalysisException(
      errorClass = if (suggestAlternative) {
        "EXPECT_VIEW_NOT_TABLE.USE_ALTER_TABLE"
      } else {
        "EXPECT_VIEW_NOT_TABLE.NO_ALTERNATIVE"
      },
      messageParameters = Map(
        "tableName" -> toSQLId(nameParts),
        "operation" -> cmd),
      origin = t.origin)
  }

  def expectPermanentViewNotTempViewError(
      nameParts: Seq[String],
      cmd: String,
      t: TreeNode[_]): Throwable = {
    new AnalysisException(
      errorClass = "EXPECT_PERMANENT_VIEW_NOT_TEMP",
      messageParameters = Map(
        "viewName" -> toSQLId(nameParts),
        "operation" -> cmd),
      origin = t.origin)
  }

  def expectPersistentFuncError(
      name: String, cmd: String, mismatchHint: Option[String], t: TreeNode[_]): Throwable = {
    val alternative = mismatchHint.map(" " + _).getOrElse("")
    new AnalysisException(
      errorClass = "EXPECT_PERSISTENT_FUNCTION_NOT_TEMP",
      messageParameters = Map(
        "functionName" -> toSQLId(name),
        "operation" -> toSQLStmt(cmd),
        "alternative" -> alternative),
      origin = t.origin)
  }

  def permanentViewNotSupportedByStreamingReadingAPIError(nameParts: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "CANNOT_READ_VIEW_AS_STREAM.PERMANENT_VIEW",
      messageParameters = Map("viewName" -> toSQLId(nameParts)))
  }

  def starNotAllowedWhenGroupByOrdinalPositionUsedError(): Throwable = {
    new AnalysisException(
      errorClass = "STAR_GROUP_BY_POS",
      messageParameters = Map.empty)
  }

  def invalidStarUsageError(prettyName: String, stars: Seq[Star]): Throwable = {
    val regExpr = stars.collect{ case UnresolvedRegex(pattern, _, _) => s"'$pattern'" }
    val resExprMsg = Option(regExpr.distinct).filter(_.nonEmpty).map {
      case Seq(p) => s"regular expression $p"
      case patterns => s"regular expressions ${patterns.mkString(", ")}"
    }
    val starMsg = if (stars.length - regExpr.length > 0) {
      Some("'*'")
    } else {
      None
    }
    val elem = Seq(starMsg, resExprMsg).flatten.mkString(" and ")
    new AnalysisException(
      errorClass = "INVALID_USAGE_OF_STAR_OR_REGEX",
      messageParameters = Map("elem" -> elem, "prettyName" -> prettyName))
  }

  def singleTableStarInCountNotAllowedError(targetString: String): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_USAGE_OF_STAR_WITH_TABLE_IDENTIFIER_IN_COUNT",
      messageParameters = Map("tableName" -> toSQLId(targetString)))
  }

  def orderByPositionRangeError(index: Int, size: Int, t: TreeNode[_]): Throwable = {
    new AnalysisException(
      errorClass = "ORDER_BY_POS_OUT_OF_RANGE",
      messageParameters = Map(
        "index" -> index.toString,
        "size" -> size.toString),
      origin = t.origin)
  }

  def groupByPositionRefersToAggregateFunctionError(
      index: Int,
      expr: Expression): Throwable = {
    new AnalysisException(
      errorClass = "GROUP_BY_POS_AGGREGATE",
      messageParameters = Map(
        "index" -> index.toString,
        "aggExpr" -> expr.sql))
  }

  def groupByPositionRangeError(index: Int, size: Int): Throwable = {
    new AnalysisException(
      errorClass = "GROUP_BY_POS_OUT_OF_RANGE",
      messageParameters = Map(
        "index" -> index.toString,
        "size" -> size.toString))
  }

  def generatorNotExpectedError(name: FunctionIdentifier, classCanonicalName: String): Throwable = {
    new AnalysisException(errorClass = "UNSUPPORTED_GENERATOR.NOT_GENERATOR",
      messageParameters = Map(
        "functionName" -> toSQLId(name.toString),
        "classCanonicalName" -> classCanonicalName))
  }

  def functionWithUnsupportedSyntaxError(prettyName: String, syntax: String): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX",
      messageParameters = Map("prettyName" -> toSQLId(prettyName), "syntax" -> toSQLStmt(syntax)))
  }

  def pythonUDFInLambdaError(udf: Expression, origin: Origin): AnalysisException = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.LAMBDA_FUNCTION_WITH_PYTHON_UDF",
      messageParameters = Map("funcName" -> toSQLExpr(udf)),
      origin = origin)
  }

  def subqueryExpressionInLambdaOrHigherOrderFunctionNotAllowedError(): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.HIGHER_ORDER_FUNCTION",
      messageParameters = Map.empty)
  }

  def nonDeterministicFilterInAggregateError(filterExpr: Expression): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_AGGREGATE_FILTER.NON_DETERMINISTIC",
      messageParameters = Map("filterExpr" -> toSQLExpr(filterExpr)))
  }

  def nonBooleanFilterInAggregateError(filterExpr: Expression): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_AGGREGATE_FILTER.NOT_BOOLEAN",
      messageParameters = Map("filterExpr" -> toSQLExpr(filterExpr)))
  }

  def aggregateInAggregateFilterError(
      filterExpr: Expression,
      aggExpr: Expression): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_AGGREGATE_FILTER.CONTAINS_AGGREGATE",
      messageParameters = Map(
        "filterExpr" -> toSQLExpr(filterExpr),
        "aggExpr" -> toSQLExpr(aggExpr)))
  }

  def windowFunctionInAggregateFilterError(
      filterExpr: Expression,
      windowExpr: Expression): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_AGGREGATE_FILTER.CONTAINS_WINDOW_FUNCTION",
      messageParameters = Map(
        "filterExpr" -> toSQLExpr(filterExpr),
        "windowExpr" -> toSQLExpr(windowExpr)))
  }

  def distinctWithOrderingFunctionUnsupportedError(funcName: String): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_WITHIN_GROUP_EXPRESSION.DISTINCT_UNSUPPORTED",
      messageParameters = Map("funcName" -> toSQLId(funcName))
    )
  }

  def functionMissingWithinGroupError(funcName: String): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_WITHIN_GROUP_EXPRESSION.WITHIN_GROUP_MISSING",
      messageParameters = Map("funcName" -> toSQLId(funcName))
    )
  }

  def wrongNumOrderingsForFunctionError(
      funcName: String,
      validOrderingsNumber: Int,
      actualOrderingsNumber: Int): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_WITHIN_GROUP_EXPRESSION.WRONG_NUM_ORDERINGS",
      messageParameters = Map(
        "funcName" -> toSQLId(funcName),
        "expectedNum" -> validOrderingsNumber.toString,
        "actualNum" -> actualOrderingsNumber.toString
      )
    )
  }

  def aliasNumberNotMatchColumnNumberError(
      columnSize: Int, outputSize: Int, t: TreeNode[_]): Throwable = {
    new AnalysisException(
      errorClass = "ASSIGNMENT_ARITY_MISMATCH",
      messageParameters = Map(
        "numExpr" -> columnSize.toString,
        "numTarget" -> outputSize.toString),
      origin = t.origin)
  }

  def aliasesNumberNotMatchUDTFOutputError(
      aliasesSize: Int, aliasesNames: String): Throwable = {
    new AnalysisException(
      errorClass = "UDTF_ALIAS_NUMBER_MISMATCH",
      messageParameters = Map(
        "aliasesSize" -> aliasesSize.toString,
        "aliasesNames" -> aliasesNames))
  }

  def invalidSortOrderInUDTFOrderingColumnFromAnalyzeMethodHasAlias(
      aliasName: String): Throwable = {
    new AnalysisException(
      errorClass = "UDTF_INVALID_ALIAS_IN_REQUESTED_ORDERING_STRING_FROM_ANALYZE_METHOD",
      messageParameters = Map("aliasName" -> aliasName))
  }

  def invalidUDTFSelectExpressionFromAnalyzeMethodNeedsAlias(expression: String): Throwable = {
    new AnalysisException(
      errorClass = "UDTF_INVALID_REQUESTED_SELECTED_EXPRESSION_FROM_ANALYZE_METHOD_REQUIRES_ALIAS",
      messageParameters = Map("expression" -> expression))
  }

  def windowFunctionInsideAggregateFunctionNotAllowedError(aggExpr: Expression): Throwable = {
    new AnalysisException(
      errorClass = "WINDOW_FUNCTION_IN_AGGREGATE_FUNCTION",
      messageParameters = Map.empty,
      origin = aggExpr.origin)
  }

  def expressionWithoutWindowExpressionError(expr: NamedExpression): Throwable = {
    SparkException.internalError(s"$expr does not contain a window expression.")
  }

  def expressionWithMultiWindowExpressionsError(
      expr: NamedExpression, distinctWindowSpec: Seq[WindowSpecDefinition]): Throwable = {
    SparkException.internalError(
      s"$expr has multiple window specifications: ${distinctWindowSpec.mkString(", ")}.")
  }

  def windowFunctionNotAllowedError(clauseName: String): Throwable = {
    new AnalysisException(
      errorClass = "WINDOW_FUNCTION_NOT_ALLOWED_IN_CLAUSE",
      messageParameters = Map("clauseName" -> clauseName))
  }

  def qualifyRequiresWindowFunctionError(): Throwable = {
    new AnalysisException(
      errorClass = "QUALIFY_REQUIRES_WINDOW_FUNCTION",
      messageParameters = Map.empty)
  }

  def aggregateInQualifyNotAllowedError(aggregateExpr: Expression): Throwable = {
    new AnalysisException(
      errorClass = "QUALIFY_AGGREGATE_NOT_ALLOWED",
      messageParameters = Map("aggregateExpr" -> toSQLExpr(aggregateExpr)),
      origin = aggregateExpr.origin)
  }

  def cannotSpecifyWindowFrameError(funcName: String, origin: Origin): Throwable = {
    new AnalysisException(
      errorClass = "WINDOW_FUNCTION_FRAME_NOT_ALLOWED",
      messageParameters = Map("funcName" -> toSQLId(funcName)),
      origin = origin)
  }

  def windowFrameNotMatchRequiredFrameError(
      wf: WindowFunction, f: SpecifiedWindowFrame): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_WINDOW_FRAME_FOR_FUNCTION.REQUIRED_FRAME_MISMATCH",
      messageParameters = Map(
        "funcName" -> toSQLId(wf.prettyName),
        "requiredFrame" -> toSQLWindowFrame(wf.frame),
        "windowFrame" -> toSQLWindowFrame(f)))
  }

  // A frame bound can be a negative literal, such as one from `Window.rowsBetween(-1, 1)`.
  // `SpecifiedWindowFrame.sql` shows -1 as `-1 FOLLOWING`, so show it as `1 PRECEDING`, the way
  // it is written in SQL.
  private def toSQLWindowFrame(frame: WindowFrame): String = {
    toSQLExpr(frame.transform {
      case Literal(v: Int, IntegerType) if v < 0 && v != Int.MinValue => UnaryMinus(Literal(-v))
      case Literal(v: Long, LongType) if v < 0 && v != Long.MinValue => UnaryMinus(Literal(-v))
    })
  }

  def windowFunctionWithWindowFrameNotOrderedError(wf: WindowFunction): Throwable = {
    new AnalysisException(
      errorClass = "WINDOW_FUNCTION_FRAME_NOT_ORDERED",
      messageParameters = Map(
        "wf_name" -> wf.prettyName,
        "wf_expr" -> wf.sql))
  }

  def multiTimeWindowExpressionsNotSupportedError(t: TreeNode[_]): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.MULTIPLE_TIME_WINDOW_EXPRESSIONS",
      messageParameters = Map.empty,
      origin = t.origin)
  }

  def sessionWindowGapDurationDataTypeError(gapDuration: Expression): Throwable = {
    unexpectedInputDataTypeError("session_window", 2, CalendarIntervalType, gapDuration)
  }

  def duplicateAssignmentsError(nameList: String): Throwable = {
    new AnalysisException(
      errorClass = "DUPLICATE_ASSIGNMENTS",
      messageParameters = Map("nameList" -> nameList))
  }

  def overlappingAssignmentsError(target1: String, target2: String): Throwable = {
    new AnalysisException(
      errorClass = "OVERLAPPING_ASSIGNMENTS",
      messageParameters = Map("target1" -> target1, "target2" -> target2))
  }

  def invalidDefaultAssignmentTargetError(target: String, origin: Origin): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_DEFAULT_ASSIGNMENT_TARGET",
      messageParameters = Map("target" -> target),
      origin = origin)
  }

  def invalidUnsetAssignmentTargetError(target: String, origin: Origin): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_UNSET_ASSIGNMENT_TARGET",
      messageParameters = Map("target" -> target),
      origin = origin)
  }

  def assignmentSubscriptNotConstantError(
      subscript: String, target: String, origin: Origin): Throwable = {
    new AnalysisException(
      errorClass = "ASSIGNMENT_SUBSCRIPT_NOT_CONSTANT",
      messageParameters = Map("sqlExpr" -> subscript, "target" -> target),
      origin = origin)
  }

  def nonDeterministicAssignmentSubscriptError(subscript: String, origin: Origin): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_NON_DETERMINISTIC_EXPRESSIONS",
      messageParameters = Map("sqlExprs" -> subscript),
      origin = origin)
  }

  def subqueryInAssignmentTargetError(target: String, origin: Origin): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.ASSIGNMENT_TARGET",
      messageParameters = Map("target" -> target),
      origin = origin)
  }

  def unsupportedAssignmentTargetError(
      target: String,
      origin: Origin,
      withSchemaEvolution: Boolean = false): Throwable = {
    val subClass = if (withSchemaEvolution) {
      "ASSIGNMENT_TARGET_WITH_SCHEMA_EVOLUTION"
    } else {
      "ASSIGNMENT_TARGET"
    }
    new AnalysisException(
      errorClass = s"UNSUPPORTED_FEATURE.$subClass",
      messageParameters = Map("target" -> target),
      origin = origin)
  }

  def unresolvedVariableError(
      name: Seq[String],
      pathEntries: Seq[Seq[String]],
      origin: Origin): Throwable = {
    new AnalysisException(
      errorClass = "UNRESOLVED_VARIABLE",
      messageParameters = Map(
        "variableName" -> toSQLId(name),
        "searchPath" -> pathEntries.map(toSQLId).mkString("[", ", ", "]")),
      origin = origin)
  }

  def failedToLoadRoutineError(nameParts: Seq[String], e: Exception): Throwable = {
    new AnalysisException(
      errorClass = "FAILED_TO_LOAD_ROUTINE",
      messageParameters = Map("routineName" -> toSQLId(nameParts)),
      cause = Some(e))
  }

  def unresolvedRoutineError(name: FunctionIdentifier, searchPath: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "UNRESOLVED_ROUTINE",
      messageParameters = Map(
        "routineName" -> toSQLId(name.funcName),
        "searchPath" -> searchPath.map(toSQLId).mkString("[", ", ", "]")))
  }

  def unresolvedRoutineError(
      nameParts: Seq[String],
      searchPath: Seq[String],
      context: Origin): Throwable = {
    new AnalysisException(
      errorClass = "UNRESOLVED_ROUTINE",
      messageParameters = Map(
        "routineName" -> toSQLId(nameParts),
        "searchPath" -> searchPath.map(toSQLId).mkString("[", ", ", "]")
      ),
      origin = context)
  }

  /**
   * Raises TABLE_OR_VIEW_NOT_FOUND with a formatted list of resolution path entries.
   *
   * @param quotedResolutionPathEntries each string is already a display-ready path entry (typically
   *        `toSQLId` of each segment from `SQLConf.resolutionSearchPath`). They are joined with
   *        ", " inside square brackets. This differs from
   *        [[org.apache.spark.sql.catalyst.analysis.NoSuchItemExceptionHelper.formatSearchPath]],
   *        which builds one dotted bracketed path from a single search path.
   */
  def tableOrViewNotFoundWithSearchPath(
      name: Seq[String],
      quotedResolutionPathEntries: Seq[String],
      origin: Origin): Throwable = {
    // Payload is data only: path list or fallback when empty. Template adds "Search path: " label.
    val searchPathValue = if (quotedResolutionPathEntries.isEmpty) {
      "not available"
    } else {
      quotedResolutionPathEntries.mkString("[", ", ", "]")
    }
    new AnalysisException(
      errorClass = "TABLE_OR_VIEW_NOT_FOUND",
      messageParameters = Map(
        "relationName" -> toSQLId(name),
        "searchPath" -> searchPathValue
      ),
      origin = origin)
  }

  def notAScalarFunctionError(
      functionName: String,
      u: TreeNode[_]): Throwable = {
    new AnalysisException(
      errorClass = "NOT_A_SCALAR_FUNCTION",
      messageParameters = Map("functionName" -> toSQLId(functionName)),
      origin = u.origin)
  }

  def notATableFunctionError(functionName: String): Throwable = {
    new AnalysisException(
      errorClass = "NOT_A_TABLE_FUNCTION",
      messageParameters = Map("functionName" -> toSQLId(functionName)))
  }

  /**
   * The documentation root used by the `WRONG_NUM_ARGS.WITHOUT_SUGGESTION` error to point users
   * at the SQL built-in functions reference (`<docroot>/sql-ref-functions.html`).
   */
  def sqlFunctionsDocumentationRoot: String = "https://spark.apache.org/docs/latest"

  def wrongNumArgsError(
      name: String,
      validParametersCount: Seq[Any],
      actualNumber: Int,
      legacyNum: String = "",
      legacyConfKey: String = "",
      legacyConfValue: String = ""): Throwable = {
    val expectedNumberOfParameters = if (validParametersCount.isEmpty) {
      "0"
    } else if (validParametersCount.length == 1) {
      validParametersCount.head.toString
    } else {
      validParametersCount.mkString("[", ", ", "]")
    }
    if (legacyNum.isEmpty) {
      new AnalysisException(
        errorClass = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
        messageParameters = Map(
          "functionName" -> toSQLId(name),
          "expectedNum" -> expectedNumberOfParameters,
          "actualNum" -> actualNumber.toString,
          "docroot" -> sqlFunctionsDocumentationRoot))
    } else {
      new AnalysisException(
        errorClass = "WRONG_NUM_ARGS.WITH_SUGGESTION",
        messageParameters = Map(
          "functionName" -> toSQLId(name),
          "expectedNum" -> expectedNumberOfParameters,
          "actualNum" -> actualNumber.toString,
          "legacyNum" -> legacyNum,
          "legacyConfKey" -> legacyConfKey,
          "legacyConfValue" -> legacyConfValue)
      )
    }
  }

  def alterV2TableSetLocationWithPartitionNotSupportedError(): Throwable = {
    notSupportedForV2TablesError("ALTER TABLE ... PARTITION ... SET LOCATION")
  }

  def joinStrategyHintParameterNotSupportedError(
      hintName: String, unsupported: Expression): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_HINT_PARAMETER.JOIN_STRATEGY_RELATION",
      messageParameters = Map(
        "hintName" -> hintName,
        "parameter" -> toSQLExpr(unsupported)))
  }

  def invalidHintParameterError(
      hintName: String, invalidParams: Seq[Expression]): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_HINT_PARAMETER.PARTITIONING_EXPRESSION",
      messageParameters = Map(
        "hintName" -> hintName,
        "parameters" -> invalidParams.map(toSQLExpr).mkString(", ")))
  }

  def invalidCoalesceHintParameterError(hintName: String): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_HINT_PARAMETER.COALESCE_PARTITION_NUMBER",
      messageParameters = Map("hintName" -> hintName))
  }

  def invalidRebalanceBySizeHintParameterError(
      hintName: String, advisoryPartitionSize: String): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_REBALANCE_BY_SIZE_HINT_PARAMETER",
      messageParameters = Map(
        "hintName" -> hintName,
        "advisoryPartitionSize" -> advisoryPartitionSize))
  }

  def starExpandDataTypeNotSupportedError(
      attribute: Seq[String], dataType: DataType): Throwable = {
    new AnalysisException(
      errorClass = "STAR_EXPAND_NON_STRUCT_TYPE",
      messageParameters = Map(
        "attribute" -> toSQLId(attribute),
        "dataType" -> toSQLType(dataType)))
  }

  def cannotResolveStarExpandGivenInputColumnsError(
      targetString: String, columns: String): Throwable = {
    new AnalysisException(
      errorClass = "CANNOT_RESOLVE_STAR_EXPAND",
      messageParameters = Map(
        "targetString" -> toSQLId(targetString),
        "columns" -> columns))
  }

  def addColumnWithV1TableCannotSpecifyNotNullError(): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1052",
      messageParameters = Map.empty)
  }

  def unsupportedTableOperationError(
      catalog: CatalogPlugin,
      ident: Identifier,
      operation: String): Throwable = {
    unsupportedTableOperationError(
      (catalog.name +: ident.namespace :+ ident.name).toImmutableArraySeq, operation)
  }

  def unsupportedTableOperationError(
      ident: TableIdentifier,
      operation: String): Throwable = {
    unsupportedTableOperationError(
      Seq(ident.catalog.get, ident.database.get, ident.table), operation)
  }

  private def unsupportedTableOperationError(
      qualifiedTableName: Seq[String],
      operation: String): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
      messageParameters = Map(
        "tableName" -> toSQLId(qualifiedTableName),
        "operation" -> operation))
  }

  private def unsupportedTableOperationError(
      tableName: String,
      operation: String): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
      messageParameters = Map(
        // `Table.name()` need not parse as an identifier, for example for a file source table.
        "tableName" -> toSQLFreeFormId(tableName),
        "operation" -> operation))
  }

  def unsupportedBatchReadError(table: Table): Throwable = {
    unsupportedTableOperationError(table.name(), "batch scan")
  }

  def unsupportedTableOperationError(table: Table, operation: String): Throwable = {
    unsupportedTableOperationError(table.name(), operation)
  }

  def unsupportedBatchWriteError(table: Table): Throwable = {
    unsupportedTableOperationError(table.name(), "batch write")
  }

  def unsupportedStreamingScanError(table: Table): Throwable = {
    unsupportedTableOperationError(table.name(), "either micro-batch or continuous scan")
  }

  def unsupportedAppendInBatchModeError(name: String): Throwable = {
    unsupportedTableOperationError(name, "append in batch mode")
  }

  def unsupportedDynamicOverwriteInBatchModeError(table: Table): Throwable = {
    unsupportedTableOperationError(table.name(), "dynamic overwrite in batch mode")
  }

  def unsupportedTruncateInBatchModeError(table: Table): Throwable = {
    unsupportedTableOperationError(table.name(), "truncate in batch mode")
  }

  def unsupportedOverwriteByFilterInBatchModeError(name: String): Throwable = {
    unsupportedTableOperationError(name, "overwrite by filter in batch mode")
  }

  def catalogOperationNotSupported(catalog: CatalogPlugin, operation: String): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.CATALOG_OPERATION",
      messageParameters = Map(
        "catalogName" -> toSQLId(Seq(catalog.name())),
        "operation" -> operation))
  }

  def functionAndOrderExpressionMismatchError(
      functionName: String,
      functionArg: Expression,
      orderExpr: Seq[SortOrder]): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_WITHIN_GROUP_EXPRESSION.MISMATCH_WITH_DISTINCT_INPUT",
      messageParameters = Map(
        "funcName" -> toSQLId(functionName),
        "funcArg" -> toSQLExpr(functionArg),
        "orderingExpr" -> orderExpr.map(order => toSQLExpr(order.child)).mkString(", ")))
  }

  def functionAndOrderExpressionUnsafeCastError(
      functionName: String,
      inputType: DataType,
      castType: DataType): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_WITHIN_GROUP_EXPRESSION.MISMATCH_WITH_DISTINCT_INPUT_UNSAFE_CAST",
      messageParameters = Map(
        "funcName" -> toSQLId(functionName),
        "inputType" -> toSQLType(inputType),
        "castType" -> toSQLType(castType)))
  }

  def wrongCommandForObjectTypeError(
      operation: String,
      requiredType: String,
      objectName: String,
      foundType: String,
      alternative: String): Throwable = {
    new AnalysisException(
      errorClass = "WRONG_COMMAND_FOR_OBJECT_TYPE",
      messageParameters = Map(
        "operation" -> operation,
        "requiredType" -> requiredType,
        "objectName" -> objectName,
        "foundType" -> foundType,
        "alternative" -> alternative
      )
    )
  }

  def showColumnsWithConflictNamespacesError(
      namespaceA: Seq[String],
      namespaceB: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "SHOW_COLUMNS_WITH_CONFLICT_NAMESPACE",
      messageParameters = Map(
        "namespaceA" -> toSQLId(namespaceA),
        "namespaceB" -> toSQLId(namespaceB)))
  }

  def invalidFileFormatForStoredAsError(serdeInfo: SerdeInfo): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1059",
      messageParameters = Map("serdeInfo" -> serdeInfo.storedAs.get))
  }

  def describeNestedColumnNotSupportedError(columnNameParts: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.DESC_TABLE_NESTED_COLUMN",
      messageParameters = Map("columnName" -> toSQLId(columnNameParts)))
  }

  def renameTempViewToExistingViewError(newName: String): Throwable = {
    new TableAlreadyExistsException(newName)
  }

  def cannotDropNonemptyDatabaseError(db: String): Throwable = {
    new AnalysisException(errorClass = "SCHEMA_NOT_EMPTY",
      Map("schemaName" -> toSQLId(db)))
  }

  def cannotDropNonemptyNamespaceError(namespace: Seq[String]): Throwable = {
    new AnalysisException(errorClass = "SCHEMA_NOT_EMPTY",
      Map("schemaName" -> namespace.map(part => quoteIdentifier(part)).mkString(".")))
  }

  def invalidNameForTableOrDatabaseError(name: String): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_SCHEMA_OR_RELATION_NAME",
      messageParameters = Map("name" -> toSQLId(name)))
  }

  def cannotCreateDatabaseWithSameNameAsPreservedDatabaseError(database: String): Throwable = {
    new AnalysisException(
      errorClass = "RESERVED_DATABASE_NAME",
      messageParameters = Map("database" -> toSQLId(database)))
  }

  def cannotDropDefaultDatabaseError(nameParts: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.DROP_DATABASE",
      messageParameters = Map("database" -> toSQLId(nameParts)))
  }

  def cannotUsePreservedDatabaseAsCurrentDatabaseError(database: String): Throwable = {
    new AnalysisException(
      errorClass = "CANNOT_USE_RESERVED_DATABASE_AS_CURRENT",
      messageParameters = Map("database" -> toSQLId(database)))
  }

  def createExternalTableWithoutLocationError(): Throwable = {
    new AnalysisException(
      errorClass = "CREATE_EXTERNAL_TABLE_WITHOUT_LOCATION",
      messageParameters = Map.empty)
  }

  def dropNonExistentColumnsNotSupportedError(
      tableName: TableIdentifier, nonExistentColumnNames: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.DROP_COLUMNS_FROM_DATA_SCHEMA",
      messageParameters = Map(
        "tableName" -> toSQLId(tableName.nameParts),
        "columnNames" -> nonExistentColumnNames.map(name => toSQLId(Seq(name))).mkString(", ")))
  }

  def cannotRetrieveTableOrViewNotInSameDatabaseError(
      qualifiedTableNames: Seq[QualifiedTableName]): Throwable = {
    new AnalysisException(
      errorClass = "TABLES_OR_VIEWS_NOT_IN_SAME_DATABASE",
      messageParameters = Map("qualifiedTableNames" -> qualifiedTableNames.toString()))
  }

  def renameTableSourceAndDestinationMismatchError(db: String, newDb: String): Throwable = {
    new AnalysisException(
      errorClass = "RENAME_TABLE_SOURCE_DESTINATION_DATABASE_MISMATCH",
      messageParameters = Map("db" -> toSQLId(db), "newDb" -> toSQLId(newDb)))
  }

  def cannotRenameTempViewWithDatabaseSpecifiedError(
      oldName: TableIdentifier, newName: TableIdentifier): Throwable = {
    new AnalysisException(
      errorClass = "RENAME_TEMP_VIEW_WITH_DATABASE",
      messageParameters = Map(
        "oldName" -> toSQLId(oldName.nameParts),
        "newName" -> toSQLId(newName.nameParts),
        "db" -> toSQLId(newName.database.get)))
  }

  def cannotRenameTempViewToExistingTableError(newName: TableIdentifier): Throwable = {
    new TableAlreadyExistsException(newName.nameParts)
  }

  def invalidPartitionSpecError(details: String): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_PARTITION_SPEC",
      messageParameters = Map("details" -> details))
  }

  def functionAlreadyExistsError(func: FunctionIdentifier): Throwable = {
    new FunctionAlreadyExistsException(func.nameParts)
  }

  def cannotInstantiateFunctionClassError(
      className: String, func: FunctionIdentifier, cause: Throwable): Throwable = {
    new AnalysisException(
      errorClass = "CANNOT_INSTANTIATE_FUNCTION_CLASS",
      messageParameters = Map(
        "className" -> className,
        "functionName" -> toSQLId(func.toString),
        "msg" -> Option(cause.getMessage).getOrElse(cause.getClass.getName)),
      cause = Some(cause))
  }

  def cannotLoadClassWhenRegisteringFunctionError(
      className: String, func: FunctionIdentifier): Throwable = {
    new AnalysisException(
      errorClass = "CANNOT_LOAD_FUNCTION_CLASS",
      messageParameters = Map(
        "className" -> className,
        "functionName" -> toSQLId(func.toString)))
  }

  def resourceTypeNotSupportedError(resourceType: String): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_RESOURCE_TYPE_FOR_FUNCTION",
      messageParameters = Map("resourceType" -> resourceType))
  }

  def tableNotSpecifyDatabaseError(identifier: TableIdentifier): Throwable = {
    new AnalysisException(
      errorClass = "TABLE_DATABASE_NOT_SPECIFIED",
      messageParameters = Map("identifier" -> identifier.toString))
  }

  def tableNotSpecifyLocationUriError(identifier: TableIdentifier): Throwable = {
    new AnalysisException(
      errorClass = "TABLE_LOCATION_URI_NOT_SPECIFIED",
      messageParameters = Map("identifier" -> identifier.toString))
  }

  def partitionNotSpecifyLocationUriError(specString: String): Throwable = {
    new AnalysisException(
      errorClass = "PARTITION_LOCATION_URI_NOT_SPECIFIED",
      messageParameters = Map("specString" -> specString))
  }

  def invalidBucketNumberError(bucketingMaxBuckets: Int, numBuckets: Int): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_BUCKET_COUNT",
      messageParameters = Map(
        "bucketingMaxBuckets" -> bucketingMaxBuckets.toString,
        "numBuckets" -> numBuckets.toString))
  }

  def corruptedTableNameContextInCatalogError(numParts: Int, index: Int): Throwable = {
    new AnalysisException(
      errorClass = "INTERNAL_ERROR_METADATA_CATALOG.TABLE_NAME_CONTEXT",
      messageParameters = Map(
        "numParts" -> numParts.toString,
        "index" -> index.toString))
  }

  def corruptedViewSQLConfigsInCatalogError(e: Exception): Throwable = {
    new AnalysisException(
      errorClass = "INTERNAL_ERROR_METADATA_CATALOG.SQL_CONFIG",
      messageParameters = Map.empty,
      cause = Some(e))
  }

  def corruptedViewQueryOutputColumnsInCatalogError(numCols: String, index: Int): Throwable = {
    new AnalysisException(
      errorClass = "INTERNAL_ERROR_METADATA_CATALOG.VIEW_QUERY_COLUMN_ARITY",
      messageParameters = Map(
        "numCols" -> numCols,
        "index" -> index.toString))
  }

  def corruptedViewReferredTempViewInCatalogError(e: Exception): Throwable = {
    new AnalysisException(
      errorClass = "INTERNAL_ERROR_METADATA_CATALOG.TEMP_VIEW_REFERENCE",
      messageParameters = Map.empty,
      cause = Some(e))
  }

  def corruptedViewReferredTempFunctionsInCatalogError(e: Exception): Throwable = {
    new AnalysisException(
      errorClass = "INTERNAL_ERROR_METADATA_CATALOG.TEMP_FUNCTION_REFERENCE",
      messageParameters = Map.empty,
      cause = Some(e))
  }

  def columnStatisticsDeserializationNotSupportedError(
      name: String, dataType: DataType): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1089",
      messageParameters = Map("name" -> name, "dataType" -> dataType.toString))
  }

  def columnStatisticsSerializationNotSupportedError(
      colName: String, dataType: DataType): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1090",
      messageParameters = Map("colName" -> colName, "dataType" -> dataType.toString))
  }

  def insufficientTablePropertyError(key: String): Throwable = {
    new AnalysisException(
      errorClass = "INSUFFICIENT_TABLE_PROPERTY.MISSING_KEY",
      messageParameters = Map("key" -> toSQLConf(key)))
  }

  def insufficientTablePropertyPartError(
      key: String, totalAmountOfParts: String): Throwable = {
    new AnalysisException(
      errorClass = "INSUFFICIENT_TABLE_PROPERTY.MISSING_KEY_PART",
      messageParameters = Map(
        "key" -> toSQLConf(key),
        "totalAmountOfParts" -> totalAmountOfParts))
  }

  def unexpectedSchemaTypeError(exp: Expression): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_SCHEMA.NON_STRING_LITERAL",
      messageParameters = Map("inputSchema" -> toSQLExpr(exp)))
  }

  def schemaIsNotStructTypeError(exp: Expression, dataType: DataType): Throwable = {
    schemaIsNotStructTypeError(toSQLExpr(exp), dataType)
  }

  def schemaIsNotStructTypeError(inputSchema: String, dataType: DataType): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_SCHEMA.NON_STRUCT_TYPE",
      messageParameters = Map(
        "inputSchema" -> inputSchema,
        "dataType" -> toSQLType(dataType)
      ))
  }

  def keyValueInMapNotStringError(m: CreateMap): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_OPTIONS.NON_STRING_TYPE",
      messageParameters = Map("mapType" -> toSQLType(m.dataType)))
  }

  def nonMapFunctionNotAllowedError(): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_OPTIONS.NON_MAP_FUNCTION",
      messageParameters = Map.empty)
  }

  def invalidFieldTypeForCorruptRecordError(columnName: String, actualType: DataType): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_CORRUPT_RECORD_TYPE",
      messageParameters = Map(
        "columnName" -> toSQLId(columnName), "actualType" -> toSQLType(actualType)))
  }

  def dataTypeUnsupportedByClassError(x: DataType, className: String): Throwable = {
    SparkException.internalError(s"Unexpected data type $x for $className.")
  }

  def parseModeUnsupportedError(funcName: String, mode: ParseMode): Throwable = {
    new AnalysisException(
      errorClass = "PARSE_MODE_UNSUPPORTED",
      messageParameters = Map(
        "funcName" -> toSQLId(funcName),
        "mode" -> mode.name))
  }

  def nestedCallError(origin: Origin): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.NESTED_CALL",
      messageParameters = Map.empty,
      origin = origin)
  }

  def nonFoldableArgumentError(
      funcName: String,
      paramName: String,
      paramType: DataType): Throwable = {
    new AnalysisException(
      errorClass = "NON_FOLDABLE_ARGUMENT",
      messageParameters = Map(
        "funcName" -> toSQLId(funcName),
        "paramName" -> toSQLId(paramName),
        "paramType" -> toSQLType(paramType)))
  }

  def literalTypeUnsupportedForSourceTypeError(field: String, source: Expression): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_EXTRACT_FIELD",
      messageParameters = Map(
        "field" -> toSQLId(field),
        "expr" -> toSQLExpr(source)))
  }

  def arrayComponentTypeUnsupportedError(clz: Class[_]): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.LITERAL_ARRAY_ELEMENT_TYPE",
      messageParameters = Map("elementClass" -> clz.toString))
  }

  def secondArgumentNotDoubleLiteralError(
      functionName: String, relativeSD: Expression): Throwable = {
    invalidParameter("DOUBLE", functionName, "relativeSD", relativeSD)
  }

  def dataTypeUnsupportedByExtractValueError(
      dataType: DataType, extraction: Expression, child: Expression): Throwable = {
    dataType match {
      case StructLike(_) =>
        new AnalysisException(
          errorClass = "INVALID_EXTRACT_FIELD_TYPE",
          messageParameters = Map("extraction" -> toSQLExpr(extraction)))
      case other =>
        new AnalysisException(
          errorClass = "INVALID_EXTRACT_BASE_FIELD_TYPE",
          messageParameters = Map(
            "base" -> toSQLExpr(child),
            "other" -> toSQLType(other)))
    }
  }

  def noHandlerForUDAFError(name: String): Throwable = {
    new InvalidUDFClassException(
      errorClass = "NO_HANDLER_FOR_UDAF",
      messageParameters = Map("functionName" -> name))
  }

  def batchWriteCapabilityError(
      table: Table, v2WriteClassName: String, v1WriteClassName: String): Throwable = {
    SparkException.internalError(
      s"Table ${table.name} has the ${TableCapability.V1_BATCH_WRITE} capability, but its " +
        s"write builder built $v2WriteClassName instead of $v1WriteClassName.")
  }

  def unsupportedDeleteByConditionWithSubqueryError(condition: Expression): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.DELETE_BY_SUBQUERY",
      messageParameters = Map.empty,
      origin = condition.origin)
  }

  def cannotTranslateExpressionToSourceFilterError(f: Expression): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1109",
      messageParameters = Map("f" -> f.toString))
  }

  def cannotDeleteTableWhereFiltersError(table: Table, filters: Array[Predicate]): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1110",
      messageParameters = Map(
        "table" -> table.name,
        "filters" -> filters.mkString("[", ", ", "]")))
  }

  def cannotReplaceMissingTableError(
      tableIdentifier: Identifier): Throwable = {
    new CannotReplaceMissingTableException(tableIdentifier)
  }

  def cannotReplaceMissingTableError(
      tableIdentifier: Identifier, cause: Option[Throwable]): Throwable = {
    new CannotReplaceMissingTableException(tableIdentifier, cause)
  }

  def cannotReplaceMissingTableError(
      tableIdentifier: Identifier,
      searchPath: Seq[String]): Throwable = {
    new CannotReplaceMissingTableException(tableIdentifier, None, searchPath)
  }

  def cannotReplaceMissingTableError(
      tableIdentifier: Identifier,
      searchPath: Seq[String],
      cause: Option[Throwable]): Throwable = {
    new CannotReplaceMissingTableException(tableIdentifier, cause, searchPath)
  }

  def cannotReplaceMissingTableError(
      catalogName: String,
      tableIdentifier: Identifier): Throwable = {
    new CannotReplaceMissingTableException(
      tableIdentifier,
      None,
      catalogName +: tableIdentifier.namespace().toSeq)
  }

  def cannotReplaceMissingTableError(
      catalogName: String,
      tableIdentifier: Identifier,
      cause: Option[Throwable]): Throwable = {
    new CannotReplaceMissingTableException(
      tableIdentifier,
      cause,
      catalogName +: tableIdentifier.namespace().toSeq)
  }

  def streamingSourcesDoNotSupportCommonExecutionModeError(
      microBatchSources: Seq[String],
      continuousSources: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.MIXED_STREAMING_SOURCE_EXECUTION_MODES",
      messageParameters = Map(
        "microBatchSources" -> microBatchSources.map(toSQLFreeFormId).mkString("[", ", ", "]"),
        "continuousSources" -> continuousSources.map(toSQLFreeFormId).mkString("[", ", ", "]")))
  }

  def noSuchTableError(catalogName: String, ident: Identifier): NoSuchTableException = {
    new NoSuchTableException(catalogName +: ident.asMultipartIdentifier)
  }

  def objectMetadataInvalidValueError(
      columnName: Seq[String],
      metadataKey: String,
      value: String): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_OBJECT_TYPE_METADATA.INVALID_VALUE",
      messageParameters = Map(
        "columnName" -> toSQLId(columnName),
        "metadataKey" -> metadataKey,
        "value" -> value))
  }

  def objectMetadataUnresolvedPathError(
      columnName: Seq[String],
      metadataKey: String,
      path: String,
      dataType: DataType): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_OBJECT_TYPE_METADATA.UNRESOLVED_PATH",
      messageParameters = Map(
        "columnName" -> toSQLId(columnName),
        "metadataKey" -> metadataKey,
        "path" -> quoteByDefault(path),
        "dataType" -> toSQLType(dataType)))
  }

  def objectMetadataPathNotStructError(
      columnName: Seq[String],
      metadataKey: String,
      path: String,
      dataType: DataType): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_OBJECT_TYPE_METADATA.NOT_A_STRUCT",
      messageParameters = Map(
        "columnName" -> toSQLId(columnName),
        "metadataKey" -> metadataKey,
        "path" -> quoteByDefault(path),
        "dataType" -> toSQLType(dataType)))
  }

  def objectNotSelectableError(
      catalogName: String,
      ident: Identifier,
      cause: Throwable): Throwable = {
    new AnalysisException(
      errorClass = "JDBC_OBJECT_NOT_SELECTABLE",
      messageParameters = Map(
        "objectName" -> toSQLId(catalogName +: ident.asMultipartIdentifier)),
      cause = Some(cause))
  }

  /**
   * Table or view not found (TABLE_OR_VIEW_NOT_FOUND). The `searchPath` segment uses
   * `nameParts.dropRight(1)` when `nameParts` has more than one part (catalog plus namespace);
   * see [[NoSuchTableException]].
   */
  def noSuchTableError(nameParts: Seq[String]): Throwable = {
    new NoSuchTableException(nameParts)
  }

  def noSuchNamespaceError(namespace: Array[String]): Throwable = {
    new NoSuchNamespaceException(namespace)
  }

  def tableAlreadyExistsError(ident: Identifier): Throwable = {
    new TableAlreadyExistsException(ident.asMultipartIdentifier)
  }

  def requiresSinglePartNamespaceError(identifier: Seq[String]): Throwable = {
    // Callers must pass the full multipart identifier (e.g. namespace :+ name for table/view)
    // so the message shows the full name like "`t`" or "`a`.`b`.`c`", not empty or namespace-only.
    new AnalysisException(
      errorClass = "REQUIRES_SINGLE_PART_NAMESPACE",
      messageParameters = Map(
        "sessionCatalog" -> CatalogManager.SESSION_CATALOG_NAME,
        "identifier" -> toSQLId(identifier)))
  }

  def namespaceAlreadyExistsError(namespace: Array[String]): Throwable = {
    new NamespaceAlreadyExistsException(namespace)
  }

  private def notSupportedInJDBCCatalog(cmd: String): Throwable = {
    new AnalysisException(
      errorClass = "NOT_SUPPORTED_IN_JDBC_CATALOG.COMMAND",
      messageParameters = Map("cmd" -> toSQLStmt(cmd)))
  }

  private def notSupportedInJDBCCatalog(cmd: String, property: String): Throwable = {
    new AnalysisException(
      errorClass = "NOT_SUPPORTED_IN_JDBC_CATALOG.COMMAND_WITH_PROPERTY",
      messageParameters = Map(
        "cmd" -> toSQLStmt(cmd),
        "property" -> toSQLConf(property)))
  }

  def cannotCreateJDBCTableUsingProviderError(): Throwable = {
    notSupportedInJDBCCatalog("CREATE TABLE ... USING ...")
  }

  def showPartitionsAsJsonNotSupportedForV2TablesError(): Throwable = {
    notSupportedForV2TablesError("SHOW PARTITIONS AS JSON")
  }

  def cannotCreateJDBCTableUsingLocationError(): Throwable = {
    notSupportedInJDBCCatalog("CREATE TABLE ... LOCATION ...")
  }

  def cannotCreateJDBCNamespaceUsingProviderError(): Throwable = {
    notSupportedInJDBCCatalog("CREATE NAMESPACE ... LOCATION ...")
  }

  def cannotCreateJDBCNamespaceWithPropertyError(property: String): Throwable = {
    notSupportedInJDBCCatalog(s"CREATE NAMESPACE", property)
  }

  def cannotSetJDBCNamespaceWithPropertyError(property: String): Throwable = {
    notSupportedInJDBCCatalog("SET NAMESPACE", property)
  }

  def cannotUnsetJDBCNamespaceWithPropertyError(property: String): Throwable = {
    notSupportedInJDBCCatalog("UNSET NAMESPACE", property)
  }

  def unsupportedJDBCNamespaceChangeInCatalogError(changes: Seq[NamespaceChange]): Throwable = {
    SparkException.internalError(
      s"Unexpected JDBC namespace changes: ${changes.map(_.toString).mkString("; ")}")
  }

  def tableDoesNotSupportReadsError(table: Table): Throwable = {
    unsupportedTableOperationError(table, "reads")
  }

  def tableDoesNotSupportWritesError(table: Table): Throwable = {
    unsupportedTableOperationError(table, "writes")
  }

  def tableDoesNotSupportDeletesError(table: Table): Throwable = {
    unsupportedTableOperationError(table, "deletes")
  }

  def tableDoesNotSupportTruncatesError(table: Table): Throwable = {
    unsupportedTableOperationError(table, "truncates")
  }

  def tableDoesNotSupportPartitionManagementError(table: Table): Throwable = {
    unsupportedTableOperationError(table, "partition management")
  }

  def tableDoesNotSupportAtomicPartitionManagementError(table: Table): Throwable = {
    unsupportedTableOperationError(table, "atomic partition management")
  }

  def tableIsNotRowLevelOperationTableError(table: Table): Throwable = {
    SparkException.internalError(s"Table ${table.name()} is not a row-level operation table.")
  }

  private def notSupportedForV2TablesError(cmd: String): Throwable = {
    new AnalysisException(
      errorClass = "NOT_SUPPORTED_COMMAND_FOR_V2_TABLE",
      messageParameters = Map("cmd" -> toSQLStmt(cmd)))
  }

  def analyzeTableNotSupportedForV2TablesError(): Throwable = {
    notSupportedForV2TablesError("ANALYZE TABLE")
  }

  def alterTableRecoverPartitionsNotSupportedForV2TablesError(): Throwable = {
    notSupportedForV2TablesError("ALTER TABLE ... RECOVER PARTITIONS")
  }

  def alterTableSerDePropertiesNotSupportedForV2TablesError(): Throwable = {
    notSupportedForV2TablesError("ALTER TABLE ... SET [SERDE|SERDEPROPERTIES]")
  }

  def describeAsJsonNotSupportedForV2TablesError(): Throwable = {
    notSupportedForV2TablesError("DESCRIBE TABLE AS JSON")
  }

  def loadDataNotSupportedForV2TablesError(): Throwable = {
    notSupportedForV2TablesError("LOAD DATA")
  }

  def showCreateTableAsSerdeNotSupportedForV2TablesError(): Throwable = {
    notSupportedForV2TablesError("SHOW CREATE TABLE AS SERDE")
  }

  def repairTableNotSupportedForV2TablesError(): Throwable = {
    notSupportedForV2TablesError("MSCK REPAIR TABLE")
  }

  def databaseFromV1SessionCatalogNotSpecifiedError(): Throwable = {
    new AnalysisException(
      errorClass = "MISSING_DATABASE_FOR_V1_SESSION_CATALOG",
      messageParameters = Map.empty)
  }

  def nestedDatabaseUnsupportedByV1SessionCatalogError(namespace: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "NESTED_DATABASE_UNSUPPORTED_BY_V1_SESSION_CATALOG",
      messageParameters = Map("namespace" -> toSQLId(namespace)))
  }

  def invalidRepartitionExpressionsError(sortOrders: Seq[Any]): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1127",
      messageParameters = Map("sortOrders" -> sortOrders.toString()))
  }

  def partitionColumnNotSpecifiedError(format: String, partitionColumn: String): Throwable = {
    SparkException.internalError(
      s"The table schema for $format omits the partition column $partitionColumn.")
  }

  def dataSchemaNotSpecifiedError(format: String): Throwable = {
    new AnalysisException(
      errorClass = "UNABLE_TO_INFER_SCHEMA",
      messageParameters = Map("format" -> format))
  }

  def dataPathNotExistError(path: String): Throwable = {
    new AnalysisException(
      errorClass = "PATH_NOT_FOUND",
      messageParameters = Map("path" -> path))
  }

  def dataSourceOutputModeUnsupportedError(
      className: String, outputMode: OutputMode): AnalysisException = {
    new AnalysisException(
      errorClass = "STREAMING_OUTPUT_MODE.UNSUPPORTED_DATASOURCE",
      messageParameters = Map(
        "className" -> className,
        "outputMode" -> outputMode.toString.toLowerCase(Locale.ROOT)))
  }

  def unsupportedOutputModeForStreamingOperationError(
      outputMode: OutputMode, operation: String): AnalysisException = {
    new AnalysisException(
      errorClass = "STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION",
      messageParameters = Map(
        "outputMode" -> outputMode.toString().toLowerCase(Locale.ROOT),
        "operation" -> operation))
  }

  def streamStreamJoinRepeatedTimeColumnError(
      joinType: JoinType, comparison: Expression, column: Attribute): AnalysisException = {
    new AnalysisException(
      errorClass = "STREAM_STREAM_JOIN_REPEATED_TIME_COLUMN",
      messageParameters = Map(
        "joinType" -> joinType.toString,
        "comparison" -> toSQLExpr(comparison),
        "column" -> toSQLId(Seq(column.name))))
  }

  def userSpecifiedSchemaMismatchActualSchemaError(
      schema: StructType, actualSchema: StructType): Throwable = {
    new AnalysisException(
      errorClass = "USER_SPECIFIED_AND_ACTUAL_SCHEMA_MISMATCH",
      messageParameters = Map(
        "schema" -> schema.toDDL,
        "actualSchema" -> actualSchema.toDDL))
  }

  def invalidDataSourceError(className: String): Throwable = {
    new AnalysisException(
      errorClass = "DATA_SOURCE_BATCH_SCAN_NOT_SUPPORTED",
      messageParameters = Map("description" -> className))
  }

  def orcNotUsedWithHiveEnabledError(): Throwable = {
    new AnalysisException(
      errorClass = "ORC_DATA_SOURCE_REQUIRES_HIVE_SUPPORT",
      messageParameters = Map.empty)
  }

  def failedToFindAvroDataSourceError(provider: String): Throwable = {
    new AnalysisException(
      errorClass = "AVRO_DATA_SOURCE_NOT_ENABLED",
      messageParameters = Map("provider" -> provider))
  }

  def failedToFindKafkaDataSourceError(provider: String): Throwable = {
    new AnalysisException(
      errorClass = "KAFKA_DATA_SOURCE_NOT_ENABLED",
      messageParameters = Map("provider" -> provider))
  }

  def failedToCreatePlanForDirectQueryError(
      dataSourceType: String, cause: Throwable): Throwable = {
    new AnalysisException(
      errorClass = "FAILED_TO_CREATE_PLAN_FOR_DIRECT_QUERY",
      messageParameters = Map("dataSourceType" -> dataSourceType),
      cause = Some(cause))
  }

  def nativeDataSourcePackageConflictError(name: String, packages: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "NATIVE_DATA_SOURCE_PACKAGE_CONFLICT",
      messageParameters = Map("name" -> name, "packages" -> packages.mkString(", ")))
  }

  def findMultipleDataSourceError(provider: String, sourceNames: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "MULTIPLE_DATA_SOURCES",
      messageParameters = Map(
        "provider" -> provider,
        "sourceNames" -> sourceNames.mkString(", ")))
  }

  def writeEmptySchemasUnsupportedByDataSourceError(format: String): Throwable = {
    new AnalysisException(
      errorClass = "EMPTY_SCHEMA_NOT_SUPPORTED_FOR_DATASOURCE",
      messageParameters = Map("format" -> format))
  }

  def insertMismatchedColumnNumberError(
      targetAttributes: Seq[Attribute],
      sourceAttributes: Seq[Attribute],
      staticPartitionsSize: Int): Throwable = {
    SparkException.internalError(
      s"The target table has ${targetAttributes.size} columns, but the INSERT provides " +
        s"${sourceAttributes.size} columns and $staticPartitionsSize static partition values.")
  }

  def insertMismatchedPartitionNumberError(
      targetPartitionSchema: StructType,
      providedPartitionsSize: Int): Throwable = {
    SparkException.internalError(
      s"The target table has ${targetPartitionSchema.fields.length} partition columns, but the " +
        s"INSERT specifies $providedPartitionsSize partition columns.")
  }

  def invalidPartitionColumnError(
      partKey: String, targetPartitionSchema: StructType): Throwable = {
    SparkException.internalError(
      s"$partKey is not a partition column of the target table. Partition columns: " +
        targetPartitionSchema.fieldNames.mkString("[", ", ", "]"))
  }

  def multiplePartitionColumnValuesSpecifiedError(
      field: StructField, potentialSpecs: Map[String, String]): Throwable = {
    SparkException.internalError(
      s"The partition column ${field.name} has multiple static values: " +
        potentialSpecs.mkString("[", ", ", "]"))
  }

  def invalidOrderingForConstantValuePartitionColumnError(
      staticPartitionColumn: String,
      dynamicPartitionColumn: String): Throwable = {
    new AnalysisException(
      errorClass = "STATIC_PARTITION_AFTER_DYNAMIC_PARTITION",
      messageParameters = Map(
        "staticPartitionColumn" -> toSQLId(Seq(staticPartitionColumn)),
        "dynamicPartitionColumn" -> toSQLId(Seq(dynamicPartitionColumn))))
  }

  def cannotWriteDataToRelationsWithMultiplePathsError(paths: Seq[Path]): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_INSERT.MULTI_PATH",
      messageParameters = Map(
        "paths" -> paths.mkString("[", ",", "]")))
  }

  def failedToRebuildExpressionError(filter: Filter): Throwable = {
    SparkException.internalError(s"Missing translated expression for filter $filter.")
  }

  def dataTypeUnsupportedByDataSourceError(format: String, column: StructField): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
      messageParameters = Map(
        "columnName" -> toSQLId(column.name),
        "columnType" -> toSQLType(column.dataType),
        "format" -> format))
  }

  def failToResolveDataSourceForTableError(table: CatalogTable, key: String): Throwable = {
    new AnalysisException(
      errorClass = "CONFLICTING_EXTRA_OPTION_WITH_TABLE_PROPERTY",
      messageParameters = Map(
        "table" -> toSQLId(table.identifier.nameParts),
        "key" -> toSQLValue(key),
        "config" -> toSQLConf(SQLConf.LEGACY_EXTRA_OPTIONS_BEHAVIOR.key)))
  }

  def outputPathAlreadyExistsError(outputPath: Path): Throwable = {
    new AnalysisException(
      errorClass = "PATH_ALREADY_EXISTS",
      messageParameters = Map("outputPath" -> outputPath.toString))
  }

  def invalidPartitionColumnDataTypeError(field: StructField): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_PARTITION_COLUMN_DATA_TYPE",
      messageParameters = Map("type" -> toSQLType(field.dataType)))
  }

  def cannotUseAllColumnsForPartitionColumnsError(): Throwable = {
    new AnalysisException(
      errorClass = "ALL_PARTITION_COLUMNS_NOT_ALLOWED",
      messageParameters = Map.empty)
  }

  def partitionColumnNotFoundInSchemaError(col: String, schema: StructType): Throwable = {
    new AnalysisException(
      errorClass = "PARTITION_COLUMN_NOT_FOUND_IN_SCHEMA",
      messageParameters = Map(
        "column" -> toSQLId(Seq(col)),
        "schema" -> toSQLType(schema)))
  }

  def columnNotFoundInSchemaError(
      colType: DataType,
      colName: String,
      tableName: String,
      tableCols: Array[String]): Throwable = {
    new AnalysisException(
      errorClass = "COLUMN_NOT_DEFINED_IN_TABLE",
      messageParameters = Map(
        "colType" -> toSQLType(colType),
        "colName" -> toSQLId(colName),
        "tableName" -> toSQLId(tableName),
        "tableCols" -> tableCols.map(toSQLId).mkString(", "))
    )
  }

  def mismatchedTableFormatError(
      tableNameParts: Seq[String],
      existingFormat: String,
      specifiedFormat: String): Throwable = {
    new AnalysisException(
      errorClass = "TABLE_FORMAT_MISMATCH",
      messageParameters = Map(
        "tableName" -> toSQLId(tableNameParts),
        "specifiedFormat" -> toSQLValue(specifiedFormat),
        "existingFormat" -> toSQLValue(existingFormat)))
  }

  def mismatchedTableLocationError(
      identifier: TableIdentifier,
      existingTable: CatalogTable,
      tableDesc: CatalogTable): Throwable = {
    new AnalysisException(
      errorClass = "TABLE_LOCATION_MISMATCH",
      messageParameters = Map(
        "tableName" -> toSQLId(identifier.nameParts),
        "specifiedLocation" -> toSQLValue(tableDesc.location.toString),
        "existingLocation" -> toSQLValue(existingTable.location.toString)))
  }

  def mismatchedTableColumnNumberError(
      identifier: TableIdentifier,
      existingTable: CatalogTable,
      query: LogicalPlan): Throwable = {
    // The append is a write into the existing table, so it reports the counts as INSERT does.
    val tableColumns = existingTable.schema.map(_.name)
    if (query.output.length > tableColumns.length) {
      cannotWriteTooManyColumnsToTableError(identifier.quotedString, tableColumns, query.output)
    } else {
      cannotWriteNotEnoughColumnsToTableError(identifier.quotedString, tableColumns, query.output)
    }
  }

  def mismatchedTablePartitionColumnError(
      tableNameParts: Seq[String],
      specifiedPartCols: Seq[String],
      existingPartCols: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "PARTITION_COLUMNS_MISMATCH",
      messageParameters = Map(
        "tableName" -> toSQLId(tableNameParts),
        "specifiedPartitionColumns" -> specifiedPartCols.map(c => toSQLId(Seq(c))).mkString(", "),
        "existingPartitionColumns" -> existingPartCols.map(c => toSQLId(Seq(c))).mkString(", ")))
  }

  def fileStreamSinkPartitioningMismatchError(
      tableName: String,
      expectedPartCols: Seq[String],
      recordedPartCols: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "STREAMING_FILE_SINK_PARTITIONING_MISMATCH",
      messageParameters = Map(
        "tableName" -> tableName,
        "expectedPartCols" -> expectedPartCols.mkString(", "),
        "recordedPartCols" -> recordedPartCols.mkString(", ")))
  }

  def mismatchedTableBucketingError(
      identifier: TableIdentifier,
      specifiedBucketSpec: Option[BucketSpec],
      existingBucketSpec: Option[BucketSpec]): Throwable = {
    def toBucketingString(bucketSpec: Option[BucketSpec]): String = bucketSpec.map { spec =>
      def toColumnList(names: Seq[String]): String =
        names.map(name => toSQLId(Seq(name))).mkString("[", ", ", "]")
      val sortColumns = if (spec.sortColumnNames.nonEmpty) {
        s", sort columns: ${toColumnList(spec.sortColumnNames)}"
      } else {
        ""
      }
      s"${spec.numBuckets} buckets, bucket columns: ${toColumnList(spec.bucketColumnNames)}" +
        sortColumns
    }.getOrElse("not bucketed")
    new AnalysisException(
      errorClass = "BUCKETING_MISMATCH",
      messageParameters = Map(
        "tableName" -> toSQLId(identifier.nameParts),
        "specifiedBucketing" -> toBucketingString(specifiedBucketSpec),
        "existingBucketing" -> toBucketingString(existingBucketSpec)))
  }

  def mismatchedTableClusteringError(
      tableName: String,
      specifiedClusteringString: String,
      existingClusteringString: String): Throwable = {
    new AnalysisException(
      errorClass = "CLUSTERING_COLUMNS_MISMATCH",
      messageParameters = Map(
        "tableName" -> tableName,
        "specifiedClusteringString" -> specifiedClusteringString,
        "existingClusteringString" -> existingClusteringString))
  }

  def specifyPartitionNotAllowedWhenTableSchemaNotDefinedError(
      partitioning: Seq[Transform]): Throwable = {
    // A v2 CREATE TABLE keeps the CLUSTERED BY and CLUSTER BY clauses in its partitioning too.
    val errorClass = if (partitioning.exists {
        case _: BucketTransform | _: SortedBucketTransform => true
        case _ => false
      }) {
      "SPECIFY_BUCKETING_IS_NOT_ALLOWED"
    } else if (partitioning.exists(_.isInstanceOf[ClusterByTransform])) {
      "SPECIFY_CLUSTER_BY_IS_NOT_ALLOWED"
    } else {
      "SPECIFY_PARTITION_IS_NOT_ALLOWED"
    }
    new AnalysisException(errorClass = errorClass, messageParameters = Map.empty)
  }

  def specifyWriteOrderingNotAllowedWhenTableSchemaNotDefinedError(origin: Origin): Throwable = {
    new AnalysisException(
      errorClass = "SPECIFY_WRITE_ORDERING_IS_NOT_ALLOWED",
      messageParameters = Map.empty,
      origin = origin)
  }

  def bucketingColumnCannotBePartOfPartitionColumnsError(
      bucketCol: String, normalizedPartCols: Seq[String]): Throwable = {
    // These names are already resolved against the table schema, so each is quoted as a single
    // part. The `String` overload of `toSQLId` would parse them instead.
    new AnalysisException(
      errorClass = "BUCKET_COLUMN_IN_PARTITION_COLUMNS",
      messageParameters = Map(
        "bucketColumn" -> toSQLId(Seq(bucketCol)),
        "partitionColumns" -> normalizedPartCols.map(c => toSQLId(Seq(c))).mkString(", ")))
  }

  def bucketSortingColumnCannotBePartOfPartitionColumnsError(
      sortCol: String, normalizedPartCols: Seq[String]): Throwable = {
    // Quoted as single parts, as in bucketingColumnCannotBePartOfPartitionColumnsError above.
    new AnalysisException(
      errorClass = "BUCKET_SORT_COLUMN_IN_PARTITION_COLUMNS",
      messageParameters = Map(
        "sortColumn" -> toSQLId(Seq(sortCol)),
        "partitionColumns" -> normalizedPartCols.map(c => toSQLId(Seq(c))).mkString(", ")))
  }

  def invalidBucketColumnDataTypeError(dataType: DataType): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_BUCKET_COLUMN_DATA_TYPE",
      messageParameters = Map("type" -> toSQLType(dataType)))
  }

  def requestedPartitionsMismatchTablePartitionsError(
      tableName: String,
      normalizedPartSpec: Map[String, Option[String]],
      partColNames: StructType): Throwable = {
    // The keys of the normalized spec are partition columns of the table, so the spec lacks some.
    val missingPartitionColumns = partColNames.fieldNames.filterNot(normalizedPartSpec.contains)
    new AnalysisException(
      errorClass = "INSERT_PARTITION_SPEC_INCOMPLETE",
      messageParameters = Map(
        "tableName" -> toSQLId(tableName),
        "missingPartitionColumns" ->
          missingPartitionColumns.map(c => toSQLId(Seq(c))).mkString(", ")))
  }

  def ddlWithoutHiveSupportEnabledError(cmd: String): Throwable = {
    new AnalysisException(
      errorClass = "NOT_SUPPORTED_COMMAND_WITHOUT_HIVE_SUPPORT",
      messageParameters = Map("cmd" -> cmd))
  }

  def createTableColumnTypesOptionColumnNotFoundInSchemaError(
      col: String, schema: StructType): Throwable = {
    new AnalysisException(
      errorClass = "DATA_SOURCE_OPTION_COLUMN_NOT_FOUND",
      messageParameters = Map(
        "option" -> toDSOption("createTableColumnTypes"),
        "columnName" -> toSQLId(Seq(col)),
        "schema" -> toSQLType(schema)))
  }

  def invalidVariantMissingFieldError(field: String): Throwable = {
    new AnalysisException(errorClass = "INVALID_VARIANT_FROM_PARQUET.MISSING_FIELD",
      messageParameters = Map("field" -> field))
  }

  def invalidVariantNullableOrNotBinaryFieldError(field: String): Throwable = {
    new AnalysisException(errorClass = "INVALID_VARIANT_FROM_PARQUET.NULLABLE_OR_NOT_BINARY_FIELD",
      messageParameters = Map("field" -> field))
  }

  def invalidVariantShreddingSchema(schema: DataType): Throwable = {
    new AnalysisException(errorClass = "INVALID_VARIANT_SHREDDING_SCHEMA",
      messageParameters = Map("schema" -> toSQLType(schema)))
  }

  def invalidVariantWrongNumFieldsError(): Throwable = {
    new AnalysisException(errorClass = "INVALID_VARIANT_FROM_PARQUET.WRONG_NUM_FIELDS",
      messageParameters = Map.empty)
  }

  def parquetTypeUnsupportedYetError(parquetType: String): Throwable = {
    new AnalysisException(
      errorClass = "PARQUET_TYPE_NOT_SUPPORTED",
      messageParameters = Map("parquetType" -> parquetType))
  }

  def illegalParquetTypeError(parquetType: String): Throwable = {
    new AnalysisException(
      errorClass = "PARQUET_TYPE_ILLEGAL",
      messageParameters = Map("parquetType" -> parquetType))
  }

  def unrecognizedParquetTypeError(field: String): Throwable = {
    new AnalysisException(
      errorClass = "PARQUET_TYPE_NOT_RECOGNIZED",
      messageParameters = Map("field" -> field))
  }

  def cannotConvertDataTypeToParquetTypeError(field: StructField): Throwable = {
    new AnalysisException(
      errorClass = "INTERNAL_ERROR",
      messageParameters = Map("message" ->
        s"Cannot convert Spark data type ${toSQLType(field.dataType)} to any Parquet type."))
  }

  def incompatibleViewSchemaChangeError(
      viewName: String,
      colName: String,
      expectedNum: Int,
      actualCols: Seq[Attribute],
      viewDDL: Option[String]): Throwable = {
    viewDDL.map { v =>
      new AnalysisException(
        errorClass = "INCOMPATIBLE_VIEW_SCHEMA_CHANGE",
        messageParameters = Map(
          "viewName" -> viewName,
          "colName" -> colName,
          "expectedNum" -> expectedNum.toString,
          "actualCols" -> actualCols.map(_.name).mkString("[", ",", "]"),
          "suggestion" -> v))
    }.getOrElse {
      new AnalysisException(
        errorClass = "INCOMPATIBLE_VIEW_SCHEMA_CHANGE",
        messageParameters = Map(
          "viewName" -> viewName,
          "colName" -> colName,
          "expectedNum" -> expectedNum.toString,
          "actualCols" -> actualCols.map(_.name).mkString("[", ",", "]"),
          "suggestion" -> "CREATE OR REPLACE TEMPORARY VIEW"))
    }
  }

  def tableIdChangedAfterAnalysis(
      tableName: String,
      capturedTableId: String,
      currentTableId: String): Throwable = {
    new AnalysisException(
      errorClass = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.TABLE_ID_MISMATCH",
      messageParameters = Map(
        "tableName" -> toSQLId(tableName),
        "capturedTableId" -> capturedTableId,
        "currentTableId" -> currentTableId))
  }

  def changelogChangedAfterAnalysis(
      tableName: String,
      changedProperties: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.CHANGELOG_METADATA_MISMATCH",
      messageParameters = Map(
        "tableName" -> toSQLId(tableName),
        "changedProperties" -> changedProperties.mkString(", ")))
  }

  def columnsChangedAfterAnalysis(
      tableName: String,
      errors: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
      messageParameters = Map(
        "tableName" -> toSQLId(tableName),
        "errors" -> errors.mkString("- ", "\n- ", "")))
  }

  def metadataColumnsChangedAfterAnalysis(
      tableName: String,
      errors: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.METADATA_COLUMNS_MISMATCH",
      messageParameters = Map(
        "tableName" -> toSQLId(tableName),
        "errors" -> errors.mkString("- ", "\n- ", "")))
  }

  def numberOfPartitionsNotAllowedWithUnspecifiedDistributionError(): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_WRITE_DISTRIBUTION.PARTITION_NUM_WITH_UNSPECIFIED_DISTRIBUTION",
      messageParameters = Map.empty)
  }

  def partitionSizeNotAllowedWithUnspecifiedDistributionError(): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_WRITE_DISTRIBUTION.PARTITION_SIZE_WITH_UNSPECIFIED_DISTRIBUTION",
      messageParameters = Map.empty)
  }

  def numberAndSizeOfPartitionsNotAllowedTogether(): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_WRITE_DISTRIBUTION.PARTITION_NUM_AND_SIZE",
      messageParameters = Map.empty)
  }

  /** Like `unexpectedInputDataTypeError`, for a required type given by its rendered name. */
  def unexpectedInputTypeNameError(
      functionName: String,
      paramIndex: Int,
      typeName: String,
      expression: Expression): Throwable = {
    new AnalysisException(
      errorClass = "UNEXPECTED_INPUT_TYPE",
      messageParameters = Map(
        "paramIndex" -> ordinalNumber(paramIndex - 1),
        "functionName" -> toSQLId(functionName),
        "requiredType" -> typeName,
        "inputSql" -> toSQLExpr(expression),
        "inputType" -> toSQLType(expression.dataType)))
  }

  def unexpectedInputDataTypeError(
      functionName: String,
      paramIndex: Int,
      dataType: DataType,
      expression: Expression): Throwable = {
    unexpectedInputTypeNameError(functionName, paramIndex, toSQLType(dataType), expression)
  }

  def unexpectedNullError(exprName: String, expression: Expression): Throwable = {
    new AnalysisException(
      errorClass = "DATATYPE_MISMATCH.UNEXPECTED_NULL",
      messageParameters = Map(
        "exprName" -> toSQLId(exprName),
        "sqlExpr" -> toSQLExpr(expression)
      ))
  }

  def streamJoinStreamWithoutEqualityPredicateUnsupportedError(plan: LogicalPlan): Throwable = {
    new ExtendedAnalysisException(
      new AnalysisException(errorClass = "_LEGACY_ERROR_TEMP_1181", messageParameters = Map.empty),
      plan = plan)
  }

  def invalidPandasUDFPlacementError(
      groupAggPandasUDFNames: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_PANDAS_UDF_PLACEMENT",
      messageParameters = Map(
        "functionList" -> groupAggPandasUDFNames.map(toSQLId).mkString(", ")))
  }

  def invalidPythonAggregatePlacementError(
      pythonAggregateNames: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_PYTHON_UDF_PLACEMENT",
      messageParameters = Map(
        "functionList" -> pythonAggregateNames.map(toSQLId).mkString(", ")))
  }

  def invalidIncrementalPythonAggregatorBufferError(
      name: String, bufferType: DataType): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_PYTHON_AGGREGATOR_BUFFER_SCHEMA",
      messageParameters = Map(
        "functionName" -> toSQLId(name),
        "bufferType" -> Option(bufferType).map(toSQLType).getOrElse("NULL")))
  }

  def ambiguousAttributesInSelfJoinError(
      ambiguousAttrs: Seq[AttributeReference]): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1182",
      messageParameters = Map(
        "ambiguousAttrs" -> ambiguousAttrs.mkString(", "),
        "config" -> SQLConf.FAIL_AMBIGUOUS_SELF_JOIN_ENABLED.key))
  }

  def ambiguousColumnOrFieldError(
      name: Seq[String], numMatches: Int, context: Origin): Throwable = {
    DataTypeErrors.ambiguousColumnOrFieldError(name, numMatches, context)
  }

  def ambiguousReferenceError(name: String, ambiguousReferences: Seq[Attribute]): Throwable = {
    new AnalysisException(
      errorClass = "AMBIGUOUS_REFERENCE",
      messageParameters = Map(
        "name" -> toSQLId(name),
        "referenceNames" ->
          ambiguousReferences.map(ar => toSQLId(ar.qualifiedName)).sorted.mkString("[", ", ", "]")))
  }

  /** A one-part variable name that names two supplied locals, as in `a.p` and `b.p` for `p`. */
  def ambiguousSuppliedLocalError(name: Seq[String], candidates: Seq[Seq[String]]): Throwable = {
    new AnalysisException(
      errorClass = "AMBIGUOUS_REFERENCE",
      messageParameters = Map(
        "name" -> toSQLId(name),
        "referenceNames" -> candidates.map(toSQLId(_)).sorted.mkString("[", ", ", "]")))
  }

  def cannotUseIntervalTypeInTableSchemaError(
      columnName: Seq[String], dataType: DataType): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.INTERVAL_TYPE_IN_TABLE",
      messageParameters = Map(
        "columnName" -> toSQLId(columnName),
        "columnType" -> toSQLType(dataType)))
  }

  def missingCatalogFunctionsAbilityError(plugin: CatalogPlugin): Throwable = {
    new AnalysisException(
      errorClass = "MISSING_CATALOG_ABILITY.FUNCTIONS",
      messageParameters = Map("plugin" -> plugin.name))
  }

  def missingCatalogTableValuedFunctionsAbilityError(plugin: CatalogPlugin): Throwable = {
    new AnalysisException(
      errorClass = "MISSING_CATALOG_ABILITY.TABLE_VALUED_FUNCTIONS",
      messageParameters = Map("plugin" -> plugin.name))
  }

  def unsupportedProcedureCatalogError(plugin: CatalogPlugin): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_PROCEDURE_CATALOG",
      messageParameters = Map("catalog" -> plugin.name))
  }

  def missingCatalogCreateFunctionAbilityError(plugin: CatalogPlugin): Throwable = {
    new AnalysisException(
      errorClass = "MISSING_CATALOG_ABILITY.CREATE_FUNCTION",
      messageParameters = Map("plugin" -> plugin.name))
  }

  def missingCatalogDropFunctionAbilityError(plugin: CatalogPlugin): Throwable = {
    new AnalysisException(
      errorClass = "MISSING_CATALOG_ABILITY.DROP_FUNCTION",
      messageParameters = Map("plugin" -> plugin.name))
  }

  def missingCatalogRefreshFunctionAbilityError(plugin: CatalogPlugin): Throwable = {
    new AnalysisException(
      errorClass = "MISSING_CATALOG_ABILITY.REFRESH_FUNCTION",
      messageParameters = Map("plugin" -> plugin.name))
  }

  def missingCatalogNamespacesAbilityError(plugin: CatalogPlugin): Throwable = {
    new AnalysisException(
      errorClass = "MISSING_CATALOG_ABILITY.NAMESPACES",
      messageParameters = Map("plugin" -> plugin.name))
  }

  def missingCatalogProceduresAbilityError(plugin: CatalogPlugin): Throwable = {
    new AnalysisException(
      errorClass = "MISSING_CATALOG_ABILITY.PROCEDURES",
      messageParameters = Map("plugin" -> plugin.name))
  }

  def missingCatalogTablesAbilityError(plugin: CatalogPlugin): Throwable = {
    new AnalysisException(
      errorClass = "MISSING_CATALOG_ABILITY.TABLES",
      messageParameters = Map("plugin" -> plugin.name))
  }

  def missingCatalogViewsAbilityError(plugin: CatalogPlugin): Throwable = {
    new AnalysisException(
      errorClass = "MISSING_CATALOG_ABILITY.VIEWS",
      messageParameters = Map("plugin" -> plugin.name))
  }

  def tableValuedArgumentsNotYetImplementedForSqlFunctions(
      action: String, functionName: String): Throwable = {
    new AnalysisException(
      errorClass = "TABLE_VALUED_ARGUMENTS_NOT_YET_IMPLEMENTED_FOR_SQL_FUNCTIONS",
      messageParameters = Map(
        "action" -> action,
        "functionName" -> functionName))
  }

  def tableValuedFunctionTooManyTableArgumentsError(num: Int): Throwable = {
    new AnalysisException(
      errorClass = "TABLE_VALUED_FUNCTION_TOO_MANY_TABLE_ARGUMENTS",
      messageParameters = Map("num" -> num.toString)
    )
  }

  def tableValuedFunctionFailedToAnalyseInPythonError(msg: String): Throwable = {
    new AnalysisException(
      errorClass = "TABLE_VALUED_FUNCTION_FAILED_TO_ANALYZE_IN_PYTHON",
      messageParameters = Map("msg" -> msg)
    )
  }

  def pythonDataSourceError(action: String, tpe: String, msg: String): Throwable = {
    new AnalysisException(
      errorClass = "PYTHON_DATA_SOURCE_ERROR",
      messageParameters = Map("action" -> action, "type" -> tpe, "msg" -> msg)
    )
  }

  def identifierTooManyNamePartsError(originalIdentifier: String): Throwable = {
    new AnalysisException(
      errorClass = "IDENTIFIER_TOO_MANY_NAME_PARTS",
      messageParameters = Map(
        "identifier" -> toSQLId(originalIdentifier),
        "limit" -> "2"))
  }

  def identifierTooManyNamePartsError(names: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "IDENTIFIER_TOO_MANY_NAME_PARTS",
      messageParameters = Map(
        "identifier" -> toSQLId(names),
        "limit" -> "2"))
  }

  def emptyMultipartIdentifierError(): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1186",
      messageParameters = Map.empty)
  }

  def cannotOperateOnHiveDataSourceFilesError(operation: String): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.HIVE_DATA_SOURCE_FILES",
      messageParameters = Map("operation" -> operation))
  }

  def setPathOptionAndCallWithPathParameterError(method: String): Throwable = {
    new AnalysisException(
      errorClass = "CONFLICTING_PATH_OPTION",
      messageParameters = Map(
        "method" -> method,
        "config" -> toSQLConf(SQLConf.LEGACY_PATH_OPTION_BEHAVIOR.key)))
  }

  def invalidSqlPathSchemaReferenceError(qualifiedName: String): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_SQL_PATH_SCHEMA_REFERENCE",
      messageParameters = Map("qualifiedName" -> qualifiedName))
  }

  def userSpecifiedSchemaUnsupportedError(operation: String): Throwable = {
    DataTypeErrors.userSpecifiedSchemaUnsupportedError(operation)
  }

  def queryNameNotSpecifiedForMemorySinkError(): Throwable = {
    new AnalysisException(
      errorClass = "MEMORY_SINK_QUERY_NAME_MISSING",
      messageParameters = Map.empty)
  }

  def sourceNotSupportedWithContinuousTriggerError(source: String): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.CONTINUOUS_TRIGGER_FOR_SINK",
      messageParameters = Map("sink" -> source))
  }

  def unnamedStreamingSourcesWithEnforcementError(sourceInfo: String): Throwable = {
    new AnalysisException(
      errorClass = "STREAMING_QUERY_EVOLUTION_ERROR.UNNAMED_STREAMING_SOURCES_WITH_ENFORCEMENT",
      messageParameters = Map("sourceInfo" -> sourceInfo))
  }

  def streamingSourceNamingNotSupportedError(name: String): Throwable = {
    new AnalysisException(
      errorClass = "STREAMING_QUERY_EVOLUTION_ERROR.SOURCE_NAMING_NOT_SUPPORTED",
      messageParameters = Map("name" -> name))
  }

  def invalidStreamingSourceNameError(sourceName: String): Throwable = {
    new AnalysisException(
      errorClass = "STREAMING_QUERY_EVOLUTION_ERROR.INVALID_SOURCE_NAME",
      messageParameters = Map("sourceName" -> sourceName))
  }

  def invalidStreamingSinkNameError(sinkName: String): Throwable = {
    new AnalysisException(
      errorClass = "STREAMING_QUERY_EVOLUTION_ERROR.INVALID_SINK_NAME",
      messageParameters = Map("sinkName" -> sinkName))
  }

  def duplicateStreamingSourceNamesError(duplicateNames: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "STREAMING_QUERY_EVOLUTION_ERROR.DUPLICATE_SOURCE_NAMES",
      messageParameters = Map("names" -> duplicateNames.mkString(", ")))
  }

  def cannotEnableSourceEvolutionOnExistingCheckpointError(existingVersion: Int): Throwable = {
    new AnalysisException(
      errorClass = "STREAMING_QUERY_EVOLUTION_ERROR.CANNOT_ENABLE_ON_EXISTING_CHECKPOINT",
      messageParameters = Map("existingVersion" -> existingVersion.toString))
  }

  def columnNotFoundInExistingColumnsError(
      columnType: String, columnName: String, validColumnNames: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "COLUMN_NOT_FOUND_IN_EXISTING_COLUMNS",
      messageParameters = Map(
        "columnType" -> columnType,
        "columnName" -> toSQLId(Seq(columnName)),
        "validColumnNames" -> validColumnNames.map(name => toSQLId(Seq(name))).mkString(", ")))
  }

  def mixedRefsInAggFunc(funcStr: String, origin: Origin): Throwable = {
    new AnalysisException(
      errorClass =
        "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.AGGREGATE_FUNCTION_MIXED_OUTER_LOCAL_REFERENCES",
      origin = origin,
      messageParameters = Map("function" -> funcStr))
  }

  def subqueryReturnMoreThanOneColumn(number: Int, origin: Origin): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_SUBQUERY_EXPRESSION." +
        "SCALAR_SUBQUERY_RETURN_MORE_THAN_ONE_OUTPUT_COLUMN",
      origin = origin,
      messageParameters = Map("number" -> number.toString))
  }

  def unsupportedCorrelatedReferenceDataTypeError(
      expr: Expression,
      dataType: DataType,
      origin: Origin): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
        "UNSUPPORTED_CORRELATED_REFERENCE_DATA_TYPE",
      origin = origin,
      messageParameters = Map("expr" -> expr.sql, "dataType" -> dataType.typeName))
  }

  def unsupportedCorrelatedSubqueryInJoinConditionError(
      unsupportedSubqueryExpressions: Seq[Expression]): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
        "UNSUPPORTED_CORRELATED_EXPRESSION_IN_JOIN_CONDITION",
      messageParameters = Map("subqueryExpression" ->
        unsupportedSubqueryExpressions.map(_.sql).mkString(", ")))
  }

  def nestedSubqueryReferencingOuterAndInnerQueryError(
      unsupportedSubqueryExpressions: Seq[Expression]): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
        "NESTED_SUBQUERY_REFERENCING_OUTER_AND_INNER_QUERY",
      messageParameters = Map("subqueryExpression" ->
        unsupportedSubqueryExpressions.map(_.sql).mkString(", ")))
  }

  def nestedInSubqueryWithUnknownResultError(
      unsupportedSubqueryExpressions: Seq[Expression]): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
        "NESTED_IN_SUBQUERY_WITH_UNKNOWN_RESULT",
      messageParameters = Map("subqueryExpression" ->
        unsupportedSubqueryExpressions.map(_.sql).mkString(", ")))
  }

  def functionCannotProcessInputError(
      functionName: String,
      arguments: Seq[Expression],
      unsupported: UnsupportedOperationException): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1198",
      messageParameters = Map(
        "unbound" -> functionName,
        "arguments" -> arguments.map(_.dataType.simpleString).mkString(", "),
        "unsupported" -> unsupported.getMessage),
      cause = Some(unsupported))
  }

  def v2FunctionInvalidInputTypeLengthError(
      functionName: String,
      argsLength: Int,
      inputTypesLength: Int): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1199",
      messageParameters = Map(
        "bound" -> functionName,
        "argsLen" -> argsLength.toString,
        "inputTypesLen" -> inputTypesLength.toString))
  }

  def cannotResolveColumnNameAmongAttributesError(
      colName: String, fieldNames: String): Throwable = {
    new AnalysisException(
      errorClass = "UNRESOLVED_COLUMN_AMONG_FIELD_NAMES",
      messageParameters = Map(
        "colName" -> colName,
        "fieldNames" -> fieldNames))
  }

  def cannotWriteTooManyColumnsToTableError(
      tableName: String,
      expected: Seq[String],
      queryOutput: Seq[Attribute]): Throwable = {
    new AnalysisException(
      errorClass = "INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS",
      messageParameters = Map(
        "tableName" -> toSQLId(tableName),
        "tableColumns" -> expected.map(c => toSQLId(Seq(c))).mkString(", "),
        "dataColumns" -> queryOutput.map(c => toSQLId(Seq(c.name))).mkString(", ")))
  }

  def cannotWriteNotEnoughColumnsToTableError(
      tableName: String,
      expected: Seq[String],
      queryOutput: Seq[Attribute]): Throwable = {
    new AnalysisException(
      errorClass = "INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS",
      messageParameters = Map(
        "tableName" -> toSQLId(tableName),
        "tableColumns" -> expected.map(c => toSQLId(Seq(c))).mkString(", "),
        "dataColumns" -> queryOutput.map(c => toSQLId(Seq(c.name))).mkString(", ")))
  }

  def incompatibleDataToTableCannotFindDataError(
      tableName: String, colName: String): Throwable = {
    new AnalysisException(
      errorClass = "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA",
      messageParameters = Map(
        "tableName" -> toSQLId(tableName),
        "colName" -> toSQLId(colName)
      )
    )
  }

  def incompatibleDataToTableAmbiguousColumnNameError(
      tableName: String, colName: String): Throwable = {
    new AnalysisException(
      errorClass = "INCOMPATIBLE_DATA_FOR_TABLE.AMBIGUOUS_COLUMN_NAME",
      messageParameters = Map(
        "tableName" -> toSQLId(tableName),
        "colName" -> toSQLId(colName)
      )
    )
  }

  def incompatibleDataToTableExtraColumnsError(
      tableName: String, extraColumns: String): Throwable = {
    new AnalysisException(
      errorClass = "INCOMPATIBLE_DATA_FOR_TABLE.EXTRA_COLUMNS",
      messageParameters = Map(
        "tableName" -> toSQLId(tableName),
        "extraColumns" -> extraColumns
      )
    )
  }

  def incompatibleDataToTableExtraStructFieldsError(
      tableName: String, colName: String, extraFields: String): Throwable = {
    new AnalysisException(
      errorClass = "INCOMPATIBLE_DATA_FOR_TABLE.EXTRA_STRUCT_FIELDS",
      messageParameters = Map(
        "tableName" -> toSQLId(tableName),
        "colName" -> toSQLId(colName),
        "extraFields" -> extraFields
      )
    )
  }

  def incompatibleDataToTableNullableColumnError(
      tableName: String, colName: String): Throwable = {
    new AnalysisException(
      errorClass = "INCOMPATIBLE_DATA_FOR_TABLE.NULLABLE_COLUMN",
      messageParameters = Map(
        "tableName" -> toSQLId(tableName),
        "colName" -> toSQLId(colName)
      )
    )
  }

  def incompatibleDataToTableNullableArrayElementsError(
      tableName: String, colName: String): Throwable = {
    new AnalysisException(
      errorClass = "INCOMPATIBLE_DATA_FOR_TABLE.NULLABLE_ARRAY_ELEMENTS",
      messageParameters = Map(
        "tableName" -> toSQLId(tableName),
        "colName" -> toSQLId(colName)
      )
    )
  }

  def incompatibleDataToTableNullableMapValuesError(
      tableName: String, colName: String): Throwable = {
    new AnalysisException(
      errorClass = "INCOMPATIBLE_DATA_FOR_TABLE.NULLABLE_MAP_VALUES",
      messageParameters = Map(
        "tableName" -> toSQLId(tableName),
        "colName" -> toSQLId(colName)
      )
    )
  }

  def incompatibleDataToTableCannotSafelyCastError(
      tableName: String, colName: String, srcType: String, targetType: String): Throwable = {
    new AnalysisException(
      errorClass = "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST",
      messageParameters = Map(
        "tableName" -> toSQLId(tableName),
        "colName" -> toSQLId(colName),
        "srcType" -> toSQLType(srcType),
        "targetType" -> toSQLType(targetType)
      )
    )
  }

  def incompatibleDataToTableStructMissingFieldsError(
      tableName: String, colName: String, missingFields: String): Throwable = {
    new AnalysisException(
      errorClass = "INCOMPATIBLE_DATA_FOR_TABLE.STRUCT_MISSING_FIELDS",
      messageParameters = Map(
        "tableName" -> toSQLId(tableName),
        "colName" -> toSQLId(colName),
        "missingFields" -> missingFields
      )
    )
  }

  def incompatibleDataToTableUnexpectedColumnNameError(
     tableName: String,
     colName: String,
     order: Int,
     expected: String,
     found: String): Throwable = {
    new AnalysisException(
      errorClass = "INCOMPATIBLE_DATA_FOR_TABLE.UNEXPECTED_COLUMN_NAME",
      messageParameters = Map(
        "tableName" -> toSQLId(tableName),
        "colName" -> toSQLId(colName),
        "order" -> order.toString,
        "expected" -> toSQLId(expected),
        "found" -> toSQLId(found)
      )
    )
  }

  def invalidRowLevelOperationAssignments(
      assignments: Seq[Assignment],
      errors: Seq[String]): Throwable = {

    new AnalysisException(
      errorClass = "DATATYPE_MISMATCH.INVALID_ROW_LEVEL_OPERATION_ASSIGNMENTS",
      messageParameters = Map(
        "sqlExpr" -> assignments.map(toSQLExpr).mkString(", "),
        "errors" -> errors.mkString("\n- ", "\n- ", "")))
  }

  def invalidEscapeChar(sqlExpr: Expression): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_ESCAPE_CHAR",
      messageParameters = Map("sqlExpr" -> toSQLExpr(sqlExpr)))
  }

  def secondArgumentOfFunctionIsNotIntegerError(
      function: String, e: NumberFormatException): Throwable = {
    // The second argument of {function} function needs to be an integer
    new AnalysisException(
      errorClass = "SECOND_FUNCTION_ARGUMENT_NOT_INTEGER",
      messageParameters = Map("functionName" -> function),
      cause = Some(e))
  }

  def nonPartitionPruningPredicatesNotExpectedError(
      nonPartitionPruningPredicates: Seq[Expression]): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1205",
      messageParameters = Map(
        "nonPartitionPruningPredicates" -> nonPartitionPruningPredicates.toString()))
  }

  def columnNotDefinedInTableError(
      colType: String, colName: String, tableName: String, tableCols: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "COLUMN_NOT_DEFINED_IN_TABLE",
      messageParameters = Map(
        "colType" -> colType,
        "colName" -> toSQLId(colName),
        "tableName" -> toSQLId(tableName),
        "tableCols" -> tableCols.map(toSQLId).mkString(", ")))
  }

  def invalidLiteralForWindowDurationError(): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1207",
      messageParameters = Map.empty)
  }

  def invalidMetricViewYamlError(message: String, cause: Throwable): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_METRIC_VIEW_YAML",
      messageParameters = Map("message" -> message),
      cause = Some(cause))
  }

  def noSuchStructFieldInGivenFieldsError(
      fieldName: String, fields: Array[StructField]): Throwable = {
    new AnalysisException(
      errorClass = "FIELD_NOT_FOUND",
      messageParameters = Map(
        "fieldName" -> toSQLId(fieldName),
        "fields" -> fields.map(f => toSQLId(f.name)).mkString(", ")))
  }

  def ambiguousReferenceToFieldsError(field: String, numberOfAppearance: Int): Throwable = {
    new AnalysisException(
      errorClass = "AMBIGUOUS_REFERENCE_TO_FIELDS",
      messageParameters = Map("field" -> toSQLId(field), "count" -> numberOfAppearance.toString))
  }

  def secondArgumentInFunctionIsNotBooleanLiteralError(funcName: String): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1210",
      messageParameters = Map("funcName" -> funcName))
  }

  def joinConditionMissingOrTrivialError(
      join: Join, left: LogicalPlan, right: LogicalPlan): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1211",
      messageParameters = Map(
        "joinType" -> join.joinType.sql,
        "leftPlan" -> left.treeString(false).trim,
        "rightPlan" -> right.treeString(false).trim))
  }

  def usePythonUDFInJoinConditionUnsupportedError(joinType: JoinType): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.PYTHON_UDF_IN_ON_CLAUSE",
      messageParameters = Map("joinType" -> toSQLStmt(joinType.sql)))
  }

  def useExternalUDFInJoinConditionUnsupportedError(joinType: JoinType): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.EXTERNAL_UDF_IN_ON_CLAUSE",
      messageParameters = Map("joinType" -> toSQLStmt(joinType.sql)))
  }

  def externalUDFsDisabledError(config: String): SparkUnsupportedOperationException = {
    new SparkUnsupportedOperationException(
      errorClass = "UNSUPPORTED_FEATURE.EXTERNAL_UDF",
      messageParameters = Map("config" -> toSQLConf(config)))
  }

  def externalUDFWithMultipleChildrenUnsupportedError(udf: Expression): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.EXTERNAL_UDF_WITH_MULTIPLE_CHILDREN",
      messageParameters = Map("funcName" -> toSQLExpr(udf)))
  }

  def conflictingAttributesInJoinConditionError(
      conflictingAttrs: AttributeSet, outerPlan: LogicalPlan, subplan: LogicalPlan): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1212",
      messageParameters = Map(
        "conflictingAttrs" -> conflictingAttrs.mkString(","),
        "outerPlan" -> outerPlan.toString,
        "subplan" -> subplan.toString))
  }

  def emptyWindowExpressionError(expr: Window): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1213",
      messageParameters = Map("expr" -> expr.toString))
  }

  def foundDifferentWindowFunctionTypeError(windowExpressions: Seq[NamedExpression]): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1214",
      messageParameters = Map("windowExpressions" -> windowExpressions.toString()))
  }

  def multiplePythonUDFTypesInWindowError(functionNames: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.MULTIPLE_PYTHON_UDF_TYPES_IN_WINDOW",
      messageParameters = Map("functionList" -> functionNames.map(toSQLId).mkString(", ")))
  }

  def escapeCharacterInTheMiddleError(pattern: String, char: String): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_FORMAT.ESC_IN_THE_MIDDLE",
      messageParameters = Map(
        "format" -> toSQLValue(pattern, StringType),
        "char" -> toSQLValue(char, StringType)))
  }

  def escapeCharacterAtTheEndError(pattern: String): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_FORMAT.ESC_AT_THE_END",
      messageParameters = Map("format" -> toSQLValue(pattern, StringType)))
  }

  def tableIdentifierExistsError(tableIdentifier: TableIdentifier): Throwable = {
    new TableAlreadyExistsException(tableIdentifier.nameParts)
  }

  def tableIdentifierNotConvertedToHadoopFsRelationError(
      tableIdentifier: TableIdentifier): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1218",
      messageParameters = Map("tableIdentifier" -> tableIdentifier.toString))
  }

  def alterDatabaseLocationUnsupportedError(): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1219",
      messageParameters = Map.empty)
  }

  def hiveTableTypeUnsupportedError(tableName: String, tableType: String): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.HIVE_TABLE_TYPE",
      messageParameters = Map(
        "tableName" -> toSQLId(tableName),
        "tableType" -> tableType))
  }

  def unknownHiveResourceTypeError(resourceType: String): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1222",
      messageParameters = Map("resourceType" -> resourceType))
  }

  def configRemovedInVersionError(
      configName: String,
      version: String,
      comment: String): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1226",
      messageParameters = Map(
        "configName" -> configName,
        "version" -> version,
        "comment" -> comment))
  }

  def invalidPartitionColumnKeyInTableError(key: String, tableName: String): Throwable = {
    new AnalysisException(
      errorClass = "PARTITIONS_NOT_FOUND",
      messageParameters = Map(
        "partitionList" -> toSQLId(key),
        "tableName" -> toSQLId(tableName)))
  }

  def invalidPartitionSpecError(
      specKeys: String,
      partitionColumnNames: Seq[String],
      tableName: String): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1232",
      messageParameters = Map(
        "specKeys" -> specKeys,
        "partitionColumnNames" -> partitionColumnNames.mkString(", "),
        "tableName" -> toSQLId(tableName)))
  }

  def columnAlreadyExistsError(columnName: String): Throwable = {
    new AnalysisException(
      errorClass = "COLUMN_ALREADY_EXISTS",
      messageParameters = Map("columnName" -> toSQLId(columnName)))
  }

  def noSuchTableError(db: String, table: String): Throwable = {
    new NoSuchTableException(db = db, table = table)
  }

  def tempViewNotCachedForAnalyzingColumnsError(tableIdent: TableIdentifier): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.ANALYZE_UNCACHED_TEMP_VIEW",
      messageParameters = Map("viewName" -> toSQLId(tableIdent.toString)))
  }

  def columnTypeNotSupportStatisticsCollectionError(
      name: String,
      tableIdent: TableIdentifier,
      dataType: DataType): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.ANALYZE_UNSUPPORTED_COLUMN_TYPE",
      messageParameters = Map(
        "columnType" -> toSQLType(dataType),
        "columnName" -> toSQLId(name),
        "tableName" -> toSQLId(tableIdent.toString)))
  }

  def analyzeTableNotSupportedOnViewsError(): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.ANALYZE_VIEW",
      messageParameters = Map.empty)
  }

  def unexpectedPartitionColumnPrefixError(
      table: String,
      database: String,
      schemaColumns: String,
      specColumns: String): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1237",
      messageParameters = Map(
        "table" -> table,
        "database" -> database,
        "schemaColumns" -> schemaColumns,
        "specColumns" -> specColumns))
  }

  def noSuchPartitionError(
      db: String,
      table: String,
      partition: TablePartitionSpec): Throwable = {
    new NoSuchPartitionException(db, table, partition)
  }

  def duplicatePartitionDirectoriesError(
      tableName: String,
      spec: TablePartitionSpec,
      firstPath: Path,
      secondPath: Path): Throwable = {
    val partitionSpec = spec.toSeq.sortBy(_._1).map { case (name, value) =>
      s"${toSQLId(Seq(name))} = ${toSQLValue(value, StringType)}"
    }.mkString("(", ", ", ")")
    new AnalysisException(
      errorClass = "DUPLICATE_PARTITION_DIRECTORIES",
      messageParameters = Map(
        "tableName" -> tableName,
        "partitionSpec" -> partitionSpec,
        "firstPath" -> firstPath.toString,
        "secondPath" -> secondPath.toString))
  }

  def notExistPartitionError(
      table: Identifier,
      partitionIdent: InternalRow,
      partitionSchema: StructType): Throwable = {
    new NoSuchPartitionException(table.toString, partitionIdent, partitionSchema)
  }

  def analyzingColumnStatisticsNotSupportedForColumnTypeError(
      name: String,
      dataType: DataType): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1239",
      messageParameters = Map(
        "name" -> name,
        "dataType" -> dataType.toString))
  }

  def tableAlreadyExistsError(table: String): Throwable = {
    new TableAlreadyExistsException(table)
  }

  def createTableAsSelectWithNonEmptyDirectoryError(tablePath: String): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1241",
      messageParameters = Map(
        "tablePath" -> tablePath,
        "config" -> SQLConf.ALLOW_NON_EMPTY_LOCATION_IN_CTAS.key))
  }

  def alterTableChangeColumnNotSupportedForColumnTypeError(
      tableName: String,
      originColumn: StructField,
      newColumn: StructField,
      origin: Origin): Throwable = {
    new AnalysisException(
      errorClass = "NOT_SUPPORTED_CHANGE_COLUMN",
      messageParameters = Map(
        "table" -> tableName,
        "originName" -> toSQLId(originColumn.name),
        "originType" -> toSQLType(originColumn.dataType),
        "newName" -> toSQLId(newColumn.name),
        "newType"-> toSQLType(newColumn.dataType)),
      origin = origin
    )
  }

  def cannotAlterPartitionColumn(
      tableName: String,
      columnName: String): Throwable = {
    new AnalysisException(
      errorClass = "CANNOT_ALTER_PARTITION_COLUMN",
      messageParameters =
        Map("tableName" -> toSQLId(tableName), "columnName" -> toSQLId(columnName))
    )
  }

  def cannotAlterCollationBucketColumn(tableName: String, columnName: String): Throwable = {
    new AnalysisException(
      errorClass = "CANNOT_ALTER_COLLATION_BUCKET_COLUMN",
      messageParameters =
        Map("tableName" -> toSQLId(tableName), "columnName" -> toSQLId(columnName))
    )
  }

  def cannotFindColumnError(name: String, fieldNames: Array[String]): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1246",
      messageParameters = Map(
        "name" -> name,
        "fieldNames" -> fieldNames.mkString("[`", "`, `", "`]")))
  }

  def alterTableSetSerdeForSpecificPartitionNotSupportedError(): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1247",
      messageParameters = Map.empty)
  }

  def alterTableSetSerdeNotSupportedError(tableName: String): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.ALTER_TABLE_SERDE_FOR_DATASOURCE_TABLE",
      messageParameters = Map("tableName" -> toSQLId(tableName)))
  }

  def cmdOnlyWorksOnPartitionedTablesError(
      operation: String,
      tableIdentWithDB: String): Throwable = {
    new AnalysisException(
      errorClass = "NOT_A_PARTITIONED_TABLE",
      messageParameters = Map(
        "operation" -> toSQLStmt(operation),
        "tableIdentWithDB" -> tableIdentWithDB))
  }

  def cmdOnlyWorksOnTableWithLocationError(cmd: String, tableIdentWithDB: String): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_2446",
      messageParameters = Map(
        "cmd" -> cmd,
        "tableIdentWithDB" -> tableIdentWithDB))
  }

  def actionNotAllowedOnTableWithFilesourcePartitionManagementDisabledError(
      action: String,
      tableName: String): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1250",
      messageParameters = Map(
        "action" -> action,
        "tableName" -> tableName))
  }

  def actionNotAllowedOnTableSincePartitionMetadataNotStoredError(
     action: String,
     tableName: String): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1251",
      messageParameters = Map(
        "action" -> action,
        "tableName" -> tableName))
  }

  def cannotAlterViewWithAlterTableError(viewName: String): Throwable = {
    new AnalysisException(
      errorClass = "EXPECT_TABLE_NOT_VIEW.USE_ALTER_VIEW",
      messageParameters = Map(
        "operation" -> "ALTER TABLE",
        "viewName" -> toSQLId(viewName)
      )
    )
  }

  def cannotAlterTableWithAlterViewError(tableName: String): Throwable = {
    new AnalysisException(
      errorClass = "EXPECT_VIEW_NOT_TABLE.USE_ALTER_TABLE",
      messageParameters = Map(
        "operation" -> "ALTER VIEW",
        "tableName" -> toSQLId(tableName)
      )
    )
  }

  def cannotOverwritePathBeingReadFromError(path: String): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_OVERWRITE.PATH",
      messageParameters = Map("path" -> path))
  }

  def cannotOverwriteTableThatIsBeingReadFromError(tableIdent: TableIdentifier): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_OVERWRITE.TABLE",
      messageParameters = Map("table" -> toSQLId(tableIdent.nameParts)))
  }

  def cannotDropBuiltinFuncError(functionName: String): Throwable = {
    operationNotAllowedOnBuiltinFunctionError("DROP", functionName)
  }

  def operationNotAllowedOnBuiltinFunctionError(
      statement: String,
      functionName: String): Throwable = {
    operationNotAllowedOnBuiltinNamespaceError(statement, "FUNCTION", functionName)
  }

  /**
   * Error when an operation is not allowed on the builtin namespace.
   * Uses objectType so callers can pass TABLE, VIEW, or FUNCTION as appropriate.
   */
  def operationNotAllowedOnBuiltinNamespaceError(
      statement: String,
      objectType: String,
      objectName: String): Throwable = {
    new AnalysisException(
      errorClass = "FORBIDDEN_OPERATION",
      messageParameters = Map(
        "statement" -> toSQLStmt(statement),
        "objectType" -> objectType,
        "objectName" -> toSQLId(objectName)))
  }

  def cannotRefreshBuiltInFuncError(functionName: String, t: TreeNode[_]): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1256",
      messageParameters = Map("functionName" -> functionName),
      origin = t.origin)
  }

  def cannotRefreshTempFuncError(functionName: String, t: TreeNode[_]): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1257",
      messageParameters = Map("functionName" -> functionName),
      origin = t.origin)
  }

  def noSuchFunctionError(identifier: FunctionIdentifier): Throwable = {
    new NoSuchFunctionException(identifier.database.get, identifier.funcName)
  }

  def alterAddColNotSupportViewError(table: TableIdentifier): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1259",
      messageParameters = Map("table" -> table.toString))
  }

  def alterAddColNotSupportDatasourceTableError(
      tableType: Any,
      table: TableIdentifier): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1260",
      messageParameters = Map(
        "tableType" -> tableType.toString,
        "table" -> table.toString))
  }

  def loadDataNotSupportedForDatasourceTablesError(tableIdentWithDB: String): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1261",
      messageParameters = Map("tableIdentWithDB" -> tableIdentWithDB))
  }

  def loadDataWithoutPartitionSpecProvidedError(tableIdentWithDB: String): Throwable = {
     new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1262",
      messageParameters = Map("tableIdentWithDB" -> tableIdentWithDB))
  }

  def loadDataPartitionSizeNotMatchNumPartitionColumnsError(
      tableIdentWithDB: String,
      partitionSize: Int,
      targetTableSize: Int): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1263",
      messageParameters = Map(
        "partitionSize" -> partitionSize.toString,
        "targetTableSize" -> targetTableSize.toString,
        "tableIdentWithDB" -> tableIdentWithDB))
  }

  def loadDataTargetTableNotPartitionedButPartitionSpecWasProvidedError(
      tableIdentWithDB: String): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1264",
      messageParameters = Map("tableIdentWithDB" -> tableIdentWithDB))
  }

  def loadDataInputPathNotExistError(path: String): Throwable = {
    new AnalysisException(
      errorClass = "LOAD_DATA_PATH_NOT_EXISTS",
      messageParameters = Map("path" -> path))
  }

  def truncateTableOnExternalTablesError(tableIdentWithDB: String): Throwable = {
    new AnalysisException(
      errorClass = "CANNOT_TRUNCATE_EXTERNAL_TABLE",
      messageParameters = Map("tableName" -> tableIdentWithDB))
  }

  def truncateTablePartitionNotSupportedForNotPartitionedTablesError(
      tableIdentWithDB: String): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1267",
      messageParameters = Map("tableIdentWithDB" -> tableIdentWithDB))
  }

  def failToTruncateTableWhenRemovingDataError(
      tableIdentWithDB: String,
      path: Path,
      e: Throwable): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1268",
      messageParameters = Map(
        "tableIdentWithDB" -> tableIdentWithDB,
        "path" -> path.toString),
      cause = Some(e))
  }

  def descPartitionNotAllowedOnTempView(table: String): Throwable = {
    new AnalysisException(
      errorClass = "FORBIDDEN_OPERATION",
      messageParameters = Map(
        "statement" -> toSQLStmt("DESC PARTITION"),
        "objectType" -> "TEMPORARY VIEW",
        "objectName" -> toSQLId(table)))
  }

  def descPartitionNotAllowedOnView(table: String): Throwable = {
    new AnalysisException(
      errorClass = "FORBIDDEN_OPERATION",
      messageParameters = Map(
        "statement" -> toSQLStmt("DESC PARTITION"),
        "objectType" -> "VIEW",
        "objectName" -> toSQLId(table)))
  }

  def showPartitionNotAllowedOnTableNotPartitionedError(tableIdentWithDB: String): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_PARTITION_OPERATION.PARTITION_SCHEMA_IS_EMPTY",
      messageParameters = Map("name" -> toSQLId(tableIdentWithDB)))
  }

  def showCreateTableNotSupportedOnTempView(table: String): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_SHOW_CREATE_TABLE.ON_TEMPORARY_VIEW",
      messageParameters = Map("tableName" -> toSQLId(table)))
  }

  def showCreateTableNotSupportedOnMetricViewError(table: String): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_SHOW_CREATE_TABLE.ON_METRIC_VIEW",
      messageParameters = Map("tableName" -> toSQLId(table)))
  }

  def showCreateTableNotSupportTransactionalHiveTableError(table: CatalogTable): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_SHOW_CREATE_TABLE.ON_TRANSACTIONAL_HIVE_TABLE",
      messageParameters = Map("tableName" -> toSQLId(table.identifier.nameParts)))
  }

  def showCreateTableFailToExecuteUnsupportedConfError(
      table: TableIdentifier,
      configs: String): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_SHOW_CREATE_TABLE.WITH_UNSUPPORTED_SERDE_CONFIGURATION",
      messageParameters = Map(
        "tableName" -> toSQLId(table.nameParts),
        "configs" -> configs))
  }

  def showCreateTableAsSerdeNotAllowedOnSparkDataSourceTableError(
      table: TableIdentifier): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_SHOW_CREATE_TABLE.ON_DATA_SOURCE_TABLE_WITH_AS_SERDE",
      messageParameters = Map("tableName" -> toSQLId(table.nameParts)))
  }

  def showCreateTableOrViewFailToExecuteUnsupportedFeatureError(
      table: CatalogTable,
      unsupportedFeatures: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_SHOW_CREATE_TABLE.WITH_UNSUPPORTED_FEATURE",
      messageParameters = Map(
        "tableName" -> toSQLId(table.identifier.nameParts),
        "unsupportedFeatures" -> unsupportedFeatures.map(" - " + _).mkString("\n")))
  }

  def logicalPlanForViewNotAnalyzedError(): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1276",
      messageParameters = Map.empty)
  }

  def cannotCreateViewTooManyColumnsError(
      viewNameParts: Seq[String],
      expected: Seq[String],
      query: LogicalPlan): Throwable = {
    new AnalysisException(
      errorClass = "CREATE_VIEW_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS",
      messageParameters = Map(
        "viewName" -> toSQLId(viewNameParts),
        "viewColumns" -> expected.map(c => toSQLId(c)).mkString(", "),
        "dataColumns" -> query.output.map(c => toSQLId(c.name)).mkString(", ")))
  }

  def cannotCreateViewNotEnoughColumnsError(
      viewNameParts: Seq[String],
      expected: Seq[String],
      query: LogicalPlan): Throwable = {
    new AnalysisException(
      errorClass = "CREATE_VIEW_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS",
      messageParameters = Map(
        "viewName" -> toSQLId(viewNameParts),
        "viewColumns" -> expected.map(c => toSQLId(c)).mkString(", "),
        "dataColumns" -> query.output.map(c => toSQLId(c.name)).mkString(", ")))
  }

  def cannotAlterTempViewWithSchemaBindingError() : Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.TEMPORARY_VIEW_WITH_SCHEMA_BINDING_MODE",
      messageParameters = Map.empty)
  }

  def unsupportedCreateOrReplaceViewOnTableError(
      nameParts: Seq[String], replace: Boolean): Throwable = {
    if (replace) {
      new AnalysisException(
        errorClass = "EXPECT_VIEW_NOT_TABLE.NO_ALTERNATIVE",
        messageParameters = Map(
          "tableName" -> toSQLId(nameParts),
          "operation" -> "CREATE OR REPLACE VIEW"
        )
      )
    } else {
      new AnalysisException(
        errorClass = "TABLE_OR_VIEW_ALREADY_EXISTS",
        messageParameters = Map(
          "relationName" -> toSQLId(nameParts)
        )
      )
    }
  }

  def viewAlreadyExistsError(nameParts: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "TABLE_OR_VIEW_ALREADY_EXISTS",
      messageParameters = Map("relationName" -> toSQLId(nameParts)))
  }

  def createPersistedViewFromDatasetAPINotAllowedError(): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1280",
      messageParameters = Map.empty)
  }

  def recursiveViewDetectedError(
      viewIdent: Seq[String],
      newPath: Seq[Seq[String]]): Throwable = {
    new AnalysisException(
      errorClass = "RECURSIVE_VIEW",
      messageParameters = Map(
        "viewIdent" -> toSQLId(viewIdent),
        "newPath" -> newPath.map(toSQLId).mkString(" -> ")))
  }

  def recursiveFileLookupNotSupportedForPartitionedDataSourceError(): Throwable = {
    new AnalysisException(
      errorClass = "RECURSIVE_FILE_LOOKUP_NOT_SUPPORTED_FOR_PARTITIONED_DATA_SOURCE",
      messageParameters = Map.empty)
  }

  def notAllowedToCreatePermanentViewWithoutAssigningAliasForExpressionError(
      viewNameParts: Seq[String],
      attr: Attribute): Throwable = {
    new AnalysisException(
      errorClass = "CREATE_PERMANENT_VIEW_WITHOUT_ALIAS",
      messageParameters = Map(
        "name" -> toSQLId(viewNameParts),
        "attr" -> toSQLExpr(attr)))
  }

  def notAllowedToCreatePermanentViewByReferencingTempViewError(
      viewNameParts: Seq[String],
      tempViewNameParts: String): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_TEMP_OBJ_REFERENCE",
      messageParameters = Map(
        "obj" -> "VIEW",
        "objName" -> toSQLId(viewNameParts),
        "tempObj" -> "VIEW",
        "tempObjName" -> toSQLId(tempViewNameParts)))
  }

  def notAllowedToCreatePermanentViewByReferencingTempFuncError(
      viewNameParts: Seq[String],
      funcName: String): Throwable = {
     new AnalysisException(
      errorClass = "INVALID_TEMP_OBJ_REFERENCE",
      messageParameters = Map(
        "obj" -> "VIEW",
        "objName" -> toSQLId(viewNameParts),
        "tempObj" -> "FUNCTION",
        "tempObjName" -> toSQLId(funcName)))
  }

  def notAllowedToCreatePermanentViewByReferencingTempVarError(
      viewNameParts: Seq[String],
      varName: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_TEMP_OBJ_REFERENCE",
      messageParameters = Map(
        "obj" -> "VIEW",
        "objName" -> toSQLId(viewNameParts),
        "tempObj" -> "VARIABLE",
        "tempObjName" -> toSQLId(varName)))
  }

  def queryFromRawFilesIncludeCorruptRecordColumnError(): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.QUERY_ONLY_CORRUPT_RECORD_COLUMN",
      messageParameters = Map.empty)
  }

  def userDefinedPartitionNotFoundInJDBCRelationError(
      columnName: String, schema: String): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1286",
      messageParameters = Map(
        "columnName" -> columnName,
        "schema" -> schema))
  }

  def invalidPartitionColumnTypeError(column: StructField): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1287",
      messageParameters = Map(
        "numericType" -> NumericType.simpleString,
        "dateType" -> DateType.catalogString,
        "timestampType" -> TimestampType.catalogString,
        "dataType" -> column.dataType.catalogString))
  }

  def invalidJdbcPartitionBoundError(
      optionName: String,
      value: String,
      dataType: DataType): SparkIllegalArgumentException = {
    new SparkIllegalArgumentException(
      errorClass = "INVALID_JDBC_PARTITION_BOUND",
      messageParameters = Map(
        "option" -> toDSOption(optionName),
        "value" -> toSQLConfVal(value),
        "dataType" -> toSQLType(dataType)))
  }

  def tableOrViewAlreadyExistsError(name: String): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1288",
      messageParameters = Map("name" -> name))
  }

  def invalidColumnNameAsPathError(datasource: String, columnName: String): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_COLUMN_NAME_AS_PATH",
      messageParameters = Map(
        "datasource" -> datasource,
        "columnName" -> toSQLId(columnName)
      )
    )
  }

  def dataframeInputNotSingleColumnError(numColumns: Int): Throwable = {
    new AnalysisException(
      errorClass = "DATAFRAME_INPUT_NOT_SINGLE_COLUMN",
      messageParameters = Map("numColumns" -> numColumns.toString))
  }

  def dataframeInputNotStringTypeError(dataType: DataType): Throwable = {
    new AnalysisException(
      errorClass = "DATAFRAME_INPUT_NOT_STRING_TYPE",
      messageParameters = Map("dataType" -> toSQLType(dataType)))
  }

  def textDataSourceWithMultiColumnsError(schema: StructType): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1290",
      messageParameters = Map("schemaSize" -> schema.size.toString))
  }

  def cannotFindPartitionColumnInPartitionSchemaError(
      readField: StructField, partitionSchema: StructType): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1291",
      messageParameters = Map(
        "readField" -> readField.name,
        "partitionSchema" -> partitionSchema.toString()))
  }

  def cannotSpecifyDatabaseForTempViewError(tableIdent: TableIdentifier): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1292",
      messageParameters = Map("tableIdent" -> tableIdent.toString))
  }

  def cannotCreateTempViewUsingHiveDataSourceError(): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1293",
      messageParameters = Map.empty)
  }

  def invalidTimestampProvidedForStrategyError(
      strategy: String, timeString: String): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1294",
      messageParameters = Map(
        "strategy" -> strategy,
        "timeString" -> timeString))
  }

  def hostOptionNotSetError(): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1295",
      messageParameters = Map.empty)
  }

  def portOptionNotSetError(): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1296",
      messageParameters = Map.empty)
  }

  def invalidIncludeTimestampValueError(): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1297",
      messageParameters = Map.empty)
  }

  def checkpointLocationNotSpecifiedError(): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1298",
      messageParameters = Map("config" -> SQLConf.CHECKPOINT_LOCATION.key))
  }

  def recoverQueryFromCheckpointUnsupportedError(checkpointPath: Path): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1299",
      messageParameters = Map("checkpointPath" -> checkpointPath.toString))
  }

  def cannotFindColumnInRelationOutputError(
      colName: String, relation: LogicalPlan): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1300",
      messageParameters = Map(
        "colName" -> colName,
        "actualColumns" -> relation.output.map(_.name).mkString(", ")))
  }

  def tableOrViewNotFound(ident: Seq[String]): Throwable = {
    new NoSuchTableException(ident)
  }

  def unsupportedTableChangeInJDBCCatalogError(
      change: TableChange, tableName: String): Throwable = {
    val sanitizedTableName = tableName.replaceAll("\"", "")
    new AnalysisException(
      errorClass = "UNSUPPORTED_TABLE_CHANGE_IN_JDBC_CATALOG",
      messageParameters = Map(
        "change" -> change.toString, "tableName" -> toSQLId(sanitizedTableName)))
  }

  def unsupportedAutoSchemaEvolutionChangesError(
      catalog: CatalogPlugin,
      ident: Identifier,
      remainingChanges: Seq[TableChange]): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_AUTO_SCHEMA_EVOLUTION_CHANGES.PARTIAL_EVOLUTION",
      messageParameters = Map(
        "tableName" -> toSQLId(ident.toQualifiedNameParts(catalog)),
        "changes" -> remainingChanges.mkString("; ")))
  }

  def unsupportedAutoSchemaEvolutionError(table: LogicalPlan): Throwable = {
    val name = table match {
      case r: NamedRelation => toSQLId(r.name)
      case _ => table.nodeName
    }
    new AnalysisException(
      errorClass = "UNSUPPORTED_AUTO_SCHEMA_EVOLUTION_CHANGES.TABLE_NOT_SUPPORTED",
      messageParameters = Map("tableName" -> name))
  }

  def failedAutoSchemaEvolutionError(
      catalog: CatalogPlugin,
      ident: Identifier,
      cause: Throwable): Throwable = {
    val detail = Option(cause.getMessage).getOrElse("Unknown error")
    new AnalysisException(
      errorClass = "UNSUPPORTED_AUTO_SCHEMA_EVOLUTION_CHANGES.FAILED_EVOLUTION",
      messageParameters = Map(
        "tableName" -> toSQLId(ident.toQualifiedNameParts(catalog)),
        "detail" -> detail),
      cause = Some(cause))
  }

  def pathOptionNotSetCorrectlyWhenReadingError(): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1306",
      messageParameters = Map(
        "config" -> SQLConf.LEGACY_PATH_OPTION_BEHAVIOR.key))
  }

  def pathOptionNotSetCorrectlyWhenWritingError(): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1307",
      messageParameters = Map(
        "config" -> SQLConf.LEGACY_PATH_OPTION_BEHAVIOR.key))
  }

  def invalidSingleVariantColumn(schema: DataType): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_SINGLE_VARIANT_COLUMN",
      messageParameters = Map("schema" -> toSQLType(schema)))
  }

  def invalidExplodeEmbeddedArraySchema(schema: DataType): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_EXPLODE_EMBEDDED_ARRAY_SCHEMA",
      messageParameters = Map("schema" -> toSQLType(schema)))
  }

  def explodeEmbeddedArrayConflictingOption(option: String): Throwable = {
    new AnalysisException(
      errorClass = "EXPLODE_EMBEDDED_ARRAY_CONFLICTING_OPTION",
      messageParameters = Map("option" -> option))
  }

  def explodeEmbeddedArrayUnsupportedUsage(usage: String): Throwable = {
    new AnalysisException(
      errorClass = "EXPLODE_EMBEDDED_ARRAY_UNSUPPORTED_USAGE",
      messageParameters = Map("usage" -> usage))
  }

  def writeWithSaveModeUnsupportedBySourceError(source: String, createMode: String): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_DATA_SOURCE_SAVE_MODE",
      messageParameters = Map(
        "source" -> source,
        "createMode" -> toDSOption(createMode)))
  }

  def schemaEvolutionNotSupportedForCreateTableWriteError(): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_SCHEMA_EVOLUTION.CREATE_TABLE",
      messageParameters = Map.empty)
  }

  def schemaEvolutionNotSupportedForReplaceTableWriteError(): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_SCHEMA_EVOLUTION.REPLACE_TABLE",
      messageParameters = Map.empty)
  }

  def schemaEvolutionNotSupportedForV1TableWriteError(): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_SCHEMA_EVOLUTION.V1_TABLE",
      messageParameters = Map.empty)
  }

  def partitionByDoesNotAllowedWhenUsingInsertIntoError(tableName: String): Throwable = {
    new AnalysisException(
      errorClass = "PARTITION_BY_NOT_ALLOWED_WITH_INSERT_INTO",
      messageParameters = Map("tableName" -> tableName))
  }

  def cannotFindCatalogToHandleIdentifierError(quote: String): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1310",
      messageParameters = Map("quote" -> quote))
  }

  def tableAlreadyExistsError(tableIdent: TableIdentifier): Throwable = {
    new TableAlreadyExistsException(tableIdent.nameParts)
  }

  def invalidPartitionTransformationError(expr: Expression): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1316",
      messageParameters = Map("expr" -> expr.sql))
  }

  def unresolvedColumnError(colName: String, fields: Array[String]): AnalysisException = {
    new AnalysisException(
      errorClass = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
      messageParameters = Map(
        "objectName" -> toSQLId(colName),
        "proposal" -> fields.map(toSQLId).mkString(", ")
      )
    )
  }

  def unresolvedColumnError(fieldName: Seq[String], fields: Array[String]): AnalysisException = {
    new AnalysisException(
      errorClass = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
      messageParameters = Map(
        "objectName" -> toSQLId(fieldName),
        // The candidates are the names of output columns, so each one is a single part.
        "proposal" -> fields.map(name => toSQLId(Seq(name))).mkString(", ")))
  }

  def unresolvedColumnError(
      fieldName: Seq[String], fields: Array[String], context: Origin): AnalysisException = {
    new AnalysisException(
      errorClass = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
      messageParameters = Map(
        "objectName" -> toSQLId(fieldName),
        "proposal" -> fields.map(toSQLId).mkString(", ")),
      origin = context)
  }

  def cannotParseIntervalError(delayThreshold: String, e: Throwable): Throwable = {
    val threshold = if (delayThreshold == null) "" else delayThreshold
    new AnalysisException(
      errorClass = "CANNOT_PARSE_INTERVAL",
      messageParameters = Map("intervalString" -> toSQLValue(threshold, StringType)),
      cause = Some(e))
  }

  def invalidJoinTypeInJoinWithError(joinType: JoinType): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_JOIN_TYPE_FOR_JOINWITH",
      messageParameters = Map("joinType" -> joinType.sql))
  }

  def cannotPassTypedColumnInUntypedSelectError(typedCol: String): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1320",
      messageParameters = Map("typedCol" -> typedCol))
  }

  def invalidViewNameError(viewName: String): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1321",
      messageParameters = Map("viewName" -> viewName))
  }

  def invalidBucketsNumberError(numBuckets: String, e: String): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1322",
      messageParameters = Map("numBuckets" -> numBuckets, "e" -> e))
  }

  def aggregationFunctionAppliedOnNonNumericColumnError(colName: String): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1323",
      messageParameters = Map("colName" -> colName))
  }

  def aggregationFunctionAppliedOnNonNumericColumnError(
      pivotColumn: String, maxValues: Int): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1324",
      messageParameters = Map(
        "pivotColumn" -> pivotColumn,
        "maxValues" -> maxValues.toString,
        "config" -> SQLConf.DATAFRAME_PIVOT_MAX_VALUES.key))
  }

  def commandExecutionInRunnerUnsupportedError(runner: String): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1327",
      messageParameters = Map("runner" -> runner))
  }

  def udfClassDoesNotImplementAnyUDFInterfaceError(className: String): Throwable = {
    new AnalysisException(
      errorClass = "NO_UDF_INTERFACE",
      messageParameters = Map("className" -> className))
  }

  def udfClassImplementMultiUDFInterfacesError(className: String): Throwable = {
    new AnalysisException(
      errorClass = "MULTI_UDF_INTERFACE_ERROR",
      messageParameters = Map("className" -> className))
  }

  def udfClassWithTooManyTypeArgumentsError(n: Int): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.TOO_MANY_TYPE_ARGUMENTS_FOR_UDF_CLASS",
      messageParameters = Map("num" -> s"$n"))
  }

  def classWithoutPublicNonArgumentConstructorError(className: String): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1328",
      messageParameters = Map("className" -> className))
  }

  def cannotLoadClassNotOnClassPathError(className: String): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1329",
      messageParameters = Map("className" -> className))
  }

  def classDoesNotImplementUserDefinedAggregateFunctionError(className: String): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1330",
      messageParameters = Map("className" -> className))
  }

  def invalidFieldName(fieldName: Seq[String], path: Seq[String], context: Origin): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_FIELD_NAME",
      messageParameters = Map(
        "fieldName" -> toSQLId(fieldName),
        "path" -> toSQLId(path)),
      origin = context)
  }

  def invalidJsonSchema(schema: DataType): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_JSON_SCHEMA_MAP_TYPE",
      messageParameters = Map("jsonSchema" -> toSQLType(schema)))
  }

  def invalidXmlSchema(schema: DataType): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_XML_SCHEMA_MAP_TYPE",
      messageParameters = Map("xmlSchema" -> toSQLType(schema)))
  }

  def tableIndexNotSupportedError(errorMessage: String): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1332",
      messageParameters = Map("errorMessage" -> errorMessage))
  }

  def invalidTimeTravelSpecError(): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_TIME_TRAVEL_SPEC",
      messageParameters = Map.empty)
  }

  def invalidTimestampExprForTimeTravel(errorClass: String, expr: Expression): Throwable = {
    new AnalysisException(
      errorClass = errorClass,
      messageParameters = Map("expr" -> toSQLExpr(expr)))
  }

  def timeTravelUnsupportedError(relationId: String): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.TIME_TRAVEL",
      messageParameters = Map("relationId" -> relationId))
  }

  def cdcUnsupportedOnRelationError(relationId: String): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.CHANGE_DATA_CAPTURE_ON_RELATION",
      messageParameters = Map("relationId" -> relationId))
  }

  def cdcNotSupportedError(catalogName: String): AnalysisException = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.CHANGE_DATA_CAPTURE",
      messageParameters = Map("catalogName" -> catalogName))
  }

  def cdcUpdateDetectionRequiresCarryOverRemoval(
      changelogName: String): AnalysisException = {
    new AnalysisException(
      errorClass = "INVALID_CDC_OPTION.UPDATE_DETECTION_REQUIRES_CARRY_OVER_REMOVAL",
      messageParameters = Map("changelogName" -> changelogName))
  }

  def changelogMissingColumnError(
      changelogName: String, columnName: String): AnalysisException = {
    new AnalysisException(
      errorClass = "INVALID_CHANGELOG_SCHEMA.MISSING_COLUMN",
      messageParameters = Map(
        "changelogName" -> changelogName,
        "columnName" -> columnName))
  }

  def changelogInvalidColumnTypeError(
      changelogName: String,
      columnName: String,
      expectedType: String,
      actualType: String): AnalysisException = {
    new AnalysisException(
      errorClass = "INVALID_CHANGELOG_SCHEMA.INVALID_COLUMN_TYPE",
      messageParameters = Map(
        "changelogName" -> changelogName,
        "columnName" -> columnName,
        "expectedType" -> expectedType,
        "actualType" -> actualType))
  }

  def changelogMissingRowIdError(changelogName: String): AnalysisException = {
    new AnalysisException(
      errorClass = "INVALID_CHANGELOG_SCHEMA.MISSING_ROW_ID",
      messageParameters = Map("changelogName" -> changelogName))
  }

  def invalidCdcOptionConflictingRangeTypes(): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_CDC_OPTION.CONFLICTING_RANGE_TYPES",
      messageParameters = Map.empty[String, String])
  }

  def invalidCdcOptionInvalidDeduplicationMode(mode: String): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_CDC_OPTION.INVALID_DEDUPLICATION_MODE",
      messageParameters = Map("mode" -> mode))
  }

  def invalidCdcOptionMissingStartingVersion(): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_CDC_OPTION.MISSING_STARTING_VERSION",
      messageParameters = Map.empty[String, String])
  }

  def invalidCdcOptionMissingStartingTimestamp(): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_CDC_OPTION.MISSING_STARTING_TIMESTAMP",
      messageParameters = Map.empty[String, String])
  }

  def invalidCdcOptionInvalidTimestamp(timestamp: String): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_CDC_OPTION.INVALID_TIMESTAMP",
      messageParameters = Map("timestamp" -> timestamp))
  }

  def invalidCdcOptionInvalidTimestampExpr(): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_CDC_OPTION.INVALID_TIMESTAMP_EXPR",
      messageParameters = Map.empty[String, String])
  }

  def writeDistributionAndOrderingNotSupportedInContinuousExecution(): Throwable = {
    new AnalysisException(
      errorClass = "_LEGACY_ERROR_TEMP_1338",
      messageParameters = Map.empty)
  }

  // Return a more descriptive error message if the user tries to nest a DEFAULT column reference
  // inside some other expression (such as DEFAULT + 1) in an INSERT INTO command's VALUES list;
  // this is not allowed.
  def defaultReferencesNotAllowedInComplexExpressionsInInsertValuesList(): Throwable = {
    new AnalysisException(
      errorClass = "DEFAULT_PLACEMENT_INVALID",
      messageParameters = Map.empty)
  }

  // Return a descriptive error message in the presence of INSERT INTO commands with explicit
  // DEFAULT column references and explicit column lists, since this is not implemented yet.
  def defaultReferencesNotAllowedInComplexExpressionsInUpdateSetClause(): Throwable = {
    new AnalysisException(
      errorClass = "DEFAULT_PLACEMENT_INVALID",
      messageParameters = Map.empty)
  }

  def defaultReferencesNotAllowedInComplexExpressionsInMergeInsertsOrUpdates(): Throwable = {
    new AnalysisException(
      errorClass = "DEFAULT_PLACEMENT_INVALID",
      messageParameters = Map.empty)
  }

  def nonBooleanMergeCondition(cond: Expression): Throwable = {
    new AnalysisException(
      errorClass = "DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN",
      messageParameters = Map(
        "sqlExpr" -> toSQLExpr(cond),
        "filter" -> toSQLExpr(cond),
        "type" -> toSQLType(cond.dataType)),
      origin = cond.origin)
  }

  def nonDeterministicMergeCondition(condName: String, cond: Expression): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_MERGE_CONDITION.NON_DETERMINISTIC",
      messageParameters = Map(
        "condName" -> condName,
        "cond" -> toSQLExpr(cond)))
  }

  def subqueryNotAllowedInMergeCondition(condName: String, cond: Expression): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_MERGE_CONDITION.SUBQUERY",
      messageParameters = Map(
        "condName" -> condName,
        "cond" -> toSQLExpr(cond)))
  }

  def aggregationNotAllowedInMergeCondition(condName: String, cond: Expression): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_MERGE_CONDITION.AGGREGATE",
      messageParameters = Map(
        "condName" -> condName,
        "cond" -> toSQLExpr(cond)))
  }

  def aggregationNotAllowedInMergeValue(actionName: String, aggExpr: Expression): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_MERGE_ACTION_VALUE.AGGREGATE",
      messageParameters = Map(
        "actionName" -> actionName,
        "aggExpr" -> toSQLExpr(aggExpr)))
  }

  def defaultReferencesNotAllowedInDataSource(
      statementType: String, dataSource: String): Throwable = {
    new AnalysisException(
      errorClass = "DEFAULT_UNSUPPORTED",
      messageParameters = Map(
        "statementType" -> toSQLStmt(statementType),
        "dataSource" -> dataSource))
  }

  def addNewDefaultColumnToExistingTableNotAllowed(
      statementType: String, dataSource: String): Throwable = {
    new AnalysisException(
      errorClass = "ADD_DEFAULT_UNSUPPORTED",
      messageParameters = Map(
        "statementType" -> toSQLStmt(statementType),
        "dataSource" -> dataSource))
  }

  def defaultValuesDataTypeError(
      statement: String,
      colName: String,
      defaultValue: String,
      expectedType: DataType,
      actualType: DataType): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_DEFAULT_VALUE.DATA_TYPE",
      messageParameters = Map(
        "statement" -> toSQLStmt(statement),
        "colName" -> toSQLId(colName),
        "defaultValue" -> defaultValue,
        "actualType" -> toSQLType(actualType),
        "expectedType" -> toSQLType(expectedType)))
  }

  def defaultValuesUnresolvedExprError(
      statement: String,
      colName: String,
      defaultValue: String,
      cause: Throwable): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_DEFAULT_VALUE.UNRESOLVED_EXPRESSION",
      messageParameters = Map(
        "statement" -> toSQLStmt(statement),
        "colName" -> toSQLId(colName),
        "defaultValue" -> defaultValue
      ),
      cause = Option(cause))
  }

  def defaultValuesMayNotContainSubQueryExpressions(
      statement: String,
      colName: String,
      defaultValue: String): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_DEFAULT_VALUE.SUBQUERY_EXPRESSION",
      messageParameters = Map(
        "statement" -> toSQLStmt(statement),
        "colName" -> toSQLId(colName),
        "defaultValue" -> defaultValue))
  }

  def defaultValueNotConstantError(
      statement: String,
      colName: String,
      defaultValue: String): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_DEFAULT_VALUE.NOT_CONSTANT",
      messageParameters = Map(
        "statement" -> toSQLStmt(statement),
        "colName" -> toSQLId(colName),
        "defaultValue" -> defaultValue
      ))
  }

  def defaultValueNonDeterministicError(
      statement: String,
      colName: String,
      defaultValue: String): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_DEFAULT_VALUE.NON_DETERMINISTIC",
      messageParameters = Map(
        "statement" -> toSQLStmt(statement),
        "colName" -> toSQLId(colName),
        "defaultValue" -> defaultValue
      ))
  }

  def nullableColumnOrFieldError(name: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "NULLABLE_COLUMN_OR_FIELD",
      messageParameters = Map("name" -> toSQLId(name)))
  }

  def notNullConstraintViolationArrayElementError(path: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "NOT_NULL_CONSTRAINT_VIOLATION.ARRAY_ELEMENT",
      messageParameters = Map("columnPath" -> toSQLId(path)))
  }

  def notNullConstraintViolationMapValueError(path: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "NOT_NULL_CONSTRAINT_VIOLATION.MAP_VALUE",
      messageParameters = Map("columnPath" -> toSQLId(path)))
  }

  def invalidColumnOrFieldDataTypeError(
      name: Seq[String],
      dt: DataType,
      expected: DataType): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_COLUMN_OR_FIELD_DATA_TYPE",
      messageParameters = Map(
        "name" -> toSQLId(name),
        "type" -> toSQLType(dt),
        "expectedType" -> toSQLType(expected)))
  }

  def columnNotInGroupByClauseError(expression: Expression): Throwable = {
    new AnalysisException(
      errorClass = "MISSING_AGGREGATION",
      messageParameters = Map(
        "expression" -> toSQLExpr(expression),
        "expressionAnyValue" -> toSQLExpr(new AnyValue(expression)))
    )
  }

  def explicitCollationMismatchError(explicitTypes: Seq[StringType]): Throwable = {
    new AnalysisException(
      errorClass = "COLLATION_MISMATCH.EXPLICIT",
      messageParameters = Map(
        "explicitTypes" -> explicitTypes.map(toSQLType).mkString(", ")
      )
    )
  }

  def indeterminateCollationInSchemaError(columnPaths: Seq[ColumnPath]): Throwable = {
    new AnalysisException(
      errorClass = "INDETERMINATE_COLLATION_IN_SCHEMA",
      messageParameters = Map(
        "columnPaths" -> columnPaths.map(_.toString).mkString(", ")
      )
    )
  }

  def cannotConvertProtobufTypeToSqlTypeError(
      protobufColumn: String,
      sqlColumn: Seq[String],
      protobufType: String,
      sqlType: DataType): Throwable = {
    new AnalysisException(
      errorClass = "CANNOT_CONVERT_PROTOBUF_FIELD_TYPE_TO_SQL_TYPE",
      messageParameters = Map(
        "protobufColumn" -> protobufColumn,
        "sqlColumn" -> toSQLId(sqlColumn),
        "protobufType" -> protobufType,
        "sqlType" -> toSQLType(sqlType)))
  }

  def cannotConvertCatalystTypeToProtobufTypeError(
      sqlColumn: Seq[String],
      protobufColumn: String,
      sqlType: DataType,
      protobufType: String): Throwable = {
    new AnalysisException(
      errorClass = "CANNOT_CONVERT_SQL_TYPE_TO_PROTOBUF_FIELD_TYPE",
      messageParameters = Map(
        "sqlColumn" -> toSQLId(sqlColumn),
        "protobufColumn" -> protobufColumn,
        "sqlType" -> toSQLType(sqlType),
        "protobufType" -> protobufType))
  }

  def cannotConvertProtobufTypeToCatalystTypeError(
      protobufType: String,
      sqlType: DataType,
      cause: Throwable): Throwable = {
    new AnalysisException(
      errorClass = "CANNOT_CONVERT_PROTOBUF_MESSAGE_TYPE_TO_SQL_TYPE",
      messageParameters = Map(
        "protobufType" -> protobufType,
        "toType" -> toSQLType(sqlType)),
      cause = Option(cause))
  }

  def cannotConvertSqlTypeToProtobufError(
      protobufType: String,
      sqlType: DataType,
      cause: Throwable): Throwable = {
    new AnalysisException(
      errorClass = "UNABLE_TO_CONVERT_TO_PROTOBUF_MESSAGE_TYPE",
      messageParameters = Map(
        "protobufType" -> protobufType,
        "toType" -> toSQLType(sqlType)),
      cause = Option(cause))
  }

  def protobufTypeUnsupportedYetError(protobufType: String): Throwable = {
    new AnalysisException(
      errorClass = "PROTOBUF_TYPE_NOT_SUPPORT",
      messageParameters = Map("protobufType" -> protobufType))
  }

  def unknownProtobufMessageTypeError(
      descriptorName: String,
      containingType: String): Throwable = {
    new AnalysisException(
      errorClass = "UNKNOWN_PROTOBUF_MESSAGE_TYPE",
      messageParameters = Map(
        "descriptorName" -> descriptorName,
        "containingType" -> containingType))
  }

  def cannotFindCatalystTypeInProtobufSchemaError(catalystFieldPath: String): Throwable = {
    new AnalysisException(
      errorClass = "NO_SQL_TYPE_IN_PROTOBUF_SCHEMA",
      messageParameters = Map("catalystFieldPath" -> catalystFieldPath))
  }

  def cannotFindProtobufFieldInCatalystError(field: String): Throwable = {
    new AnalysisException(
      errorClass = "PROTOBUF_FIELD_MISSING_IN_SQL_SCHEMA",
      messageParameters = Map("field" -> field))
  }

  def protobufFieldMatchError(field: String,
      protobufSchema: String,
      matchSize: String,
      matches: String): Throwable = {
    new AnalysisException(
      errorClass = "PROTOBUF_FIELD_MISSING",
      messageParameters = Map(
        "field" -> field,
        "protobufSchema" -> protobufSchema,
        "matchSize" -> matchSize,
        "matches" -> matches))
  }

  def unableToLocateProtobufMessageError(messageName: String): Throwable = {
    new AnalysisException(
      errorClass = "PROTOBUF_MESSAGE_NOT_FOUND",
      messageParameters = Map("messageName" -> messageName))
  }

  def foundRecursionInProtobufSchema(fieldDescriptor: String): Throwable = {
    new AnalysisException(
      errorClass = "RECURSIVE_PROTOBUF_SCHEMA",
      messageParameters = Map("fieldDescriptor" -> fieldDescriptor))
  }

  def protobufFieldTypeMismatchError(field: String): Throwable = {
    new AnalysisException(
      errorClass = "PROTOBUF_FIELD_TYPE_MISMATCH",
      messageParameters = Map("field" -> field))
  }

  def protobufClassLoadError(
      protobufClassName: String,
      explanation: String,
      cause: Throwable = null): Throwable = {
    new AnalysisException(
      errorClass = "CANNOT_LOAD_PROTOBUF_CLASS",
      messageParameters = Map(
        "protobufClassName" -> protobufClassName,
        "explanation" -> explanation
      ),
      cause = Option(cause))
  }

  def protobufDescriptorDependencyError(dependencyName: String): Throwable = {
    new AnalysisException(
      errorClass = "PROTOBUF_DEPENDENCY_NOT_FOUND",
      messageParameters = Map("dependencyName" -> dependencyName))
  }

  def invalidByteStringFormatError(unsupported: Any): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_BYTE_STRING",
      messageParameters = Map(
        "unsupported" -> unsupported.toString,
        "class" -> unsupported.getClass.toString))
  }

  def funcBuildError(funcName: String, cause: Exception): Throwable = {
    cause.getCause match {
      case st: SparkThrowable with Throwable => st
      case other =>
        new AnalysisException(
          errorClass = "FAILED_FUNCTION_CALL",
          messageParameters = Map("funcName" -> toSQLId(funcName)),
          cause = Option(other))
    }
  }

  def ambiguousRelationAliasNameInNestedCTEError(name: String): Throwable = {
    new AnalysisException(
      errorClass = "AMBIGUOUS_ALIAS_IN_NESTED_CTE",
      messageParameters = Map(
        "name" -> toSQLId(name),
        "config" -> toSQLConf(LEGACY_CTE_PRECEDENCE_POLICY.key),
        "docroot" -> SPARK_DOC_ROOT))
  }

  def materializedCTEWithOuterReferenceError(reference: NamedExpression): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.MATERIALIZED_CTE_WITH_OUTER_REFERENCE",
      messageParameters = Map("colName" -> toSQLId(reference.name)),
      origin = reference.origin)
  }

  def materializedCTEAlwaysInlinedError(cteName: String, origin: Origin): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.MATERIALIZED_CTE_ALWAYS_INLINED",
      messageParameters = Map("cteName" -> toSQLId(cteName)),
      origin = origin)
  }

  def materializedCTEInCorrelatedSubqueryError(cteName: String, origin: Origin): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.MATERIALIZED_CTE_IN_CORRELATED_SUBQUERY",
      messageParameters = Map("cteName" -> toSQLId(cteName)),
      origin = origin)
  }

  def materializedCTEInTimeTravelTimestampError(cteName: String, origin: Origin): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.MATERIALIZED_CTE_IN_TIME_TRAVEL_TIMESTAMP",
      messageParameters = Map("cteName" -> toSQLId(cteName)),
      origin = origin)
  }

  def optionalReferenceInDmlNotSupportedError(statement: String, origin: Origin): Throwable = {
    new AnalysisException(
      errorClass = "OPTIONAL_REFERENCE_NOT_SUPPORTED.IN_DML",
      messageParameters = Map("context" -> toSQLStmt(statement)),
      origin = origin)
  }

  def optionalReferenceInDdlNotSupportedError(clause: String, origin: Origin): Throwable = {
    new AnalysisException(
      errorClass = "OPTIONAL_REFERENCE_NOT_SUPPORTED.IN_DDL",
      messageParameters = Map("context" -> toSQLStmt(clause)),
      origin = origin)
  }

  def unusedSqlParameterValuesError(numMarkers: Int, numValues: Int): Throwable = {
    new AnalysisException(
      errorClass = "UNUSED_SQL_PARAMETER_VALUES",
      messageParameters = Map(
        "numMarkers" -> numMarkers.toString,
        "numValues" -> numValues.toString))
  }

  def ambiguousLateralColumnAliasError(name: String, numOfMatches: Int): Throwable = {
    new AnalysisException(
      errorClass = "AMBIGUOUS_LATERAL_COLUMN_ALIAS",
      messageParameters = Map(
        "name" -> toSQLId(name),
        "n" -> numOfMatches.toString
      )
    )
  }
  def ambiguousLateralColumnAliasError(nameParts: Seq[String], numOfMatches: Int): Throwable = {
    new AnalysisException(
      errorClass = "AMBIGUOUS_LATERAL_COLUMN_ALIAS",
      messageParameters = Map(
        "name" -> toSQLId(nameParts),
        "n" -> numOfMatches.toString
      )
    )
  }

  def lateralColumnAliasInAggFuncUnsupportedError(
      lcaNameParts: Seq[String], aggExpr: Expression): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_AGGREGATE_FUNC",
      messageParameters = Map(
        "lca" -> toSQLId(lcaNameParts),
        "aggFunc" -> toSQLExpr(aggExpr)
      )
    )
  }

  def lateralColumnAliasInWindowUnsupportedError(
      lcaNameParts: Seq[String], windowExpr: Expression): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_WINDOW",
      messageParameters = Map(
        "lca" -> toSQLId(lcaNameParts),
        "windowExpr" -> toSQLExpr(windowExpr)
      )
    )
  }

  def lateralColumnAliasInAggWithWindowAndHavingUnsupportedError(
      lcaNameParts: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_AGGREGATE_WITH_WINDOW_AND_HAVING",
      messageParameters = Map(
        "lca" -> toSQLId(lcaNameParts)
      )
    )
  }

  def dataTypeOperationUnsupportedError(): Throwable = {
    SparkException.internalError(
      "The operation `dataType` is not supported.")
  }

  def nullableRowIdError(nullableRowIdAttrs: Seq[AttributeReference]): Throwable = {
    new AnalysisException(
      errorClass = "NULLABLE_ROW_ID_ATTRIBUTES",
      messageParameters = Map("nullableRowIdAttrs" -> nullableRowIdAttrs.mkString(", ")))
  }

  private def columnSQLId(parts: Seq[String]): String =
    if (parts.isEmpty) "<empty>" else toSQLId(parts)

  private def columnSQLIds(columns: Seq[Seq[String]]): String =
    columns.map(columnSQLId).mkString("[", ", ", "]")

  def duplicateRequiredDataAttributeError(
      connectorClass: String,
      duplicateAttributes: Seq[Seq[String]]): Throwable = {
    new AnalysisException(
      errorClass = "COLUMN_UPDATE_DUPLICATE_REQUIRED_DATA_ATTRIBUTE",
      messageParameters = Map(
        "connector" -> connectorClass,
        "duplicateAttributes" -> columnSQLIds(duplicateAttributes)))
  }

  def metadataRequiredDataAttributeError(
      connectorClass: String,
      metadataAttributes: Seq[Seq[String]]): Throwable = {
    new AnalysisException(
      errorClass = "COLUMN_UPDATE_METADATA_REQUIRED_DATA_ATTRIBUTE",
      messageParameters = Map(
        "connector" -> connectorClass,
        "metadataAttributes" -> columnSQLIds(metadataAttributes)))
  }

  def nestedRequiredDataAttributeError(
      connectorClass: String,
      nestedAttributes: Seq[Seq[String]]): Throwable = {
    new AnalysisException(
      errorClass = "COLUMN_UPDATE_NESTED_REQUIRED_DATA_ATTRIBUTE",
      messageParameters = Map(
        "connector" -> connectorClass,
        "nestedAttributes" -> columnSQLIds(nestedAttributes)))
  }

  def requiredDataAttributesMissingUpdatedColumnsError(
      connectorClass: String,
      missingColumns: Seq[Seq[String]]): Throwable = {
    new AnalysisException(
      errorClass = "COLUMN_UPDATE_REQUIRED_DATA_ATTRIBUTES_MISSING_UPDATED_COLUMNS",
      messageParameters = Map(
        "connector" -> connectorClass,
        "missingColumns" -> columnSQLIds(missingColumns)))
  }

  def unknownRequiredDataAttributeError(
      connectorClass: String,
      unknownAttributes: Seq[Seq[String]]): Throwable = {
    new AnalysisException(
      errorClass = "COLUMN_UPDATE_UNKNOWN_REQUIRED_DATA_ATTRIBUTE",
      messageParameters = Map(
        "connector" -> connectorClass,
        "unknownAttributes" -> columnSQLIds(unknownAttributes)))
  }

  /**
   * `columns` holds the name parts of each column with, when resolving it failed with an error
   * instead of finding no column, that error's condition.
   */
  def undeclaredWriteRequirementColumnsError(
      connectorClass: String,
      columns: Seq[(Seq[String], Option[String])]): Throwable = {
    val names = columns.map {
      case (parts, Some(condition)) => s"${toSQLId(parts)} ($condition)"
      case (parts, _) => columnSQLId(parts)
    }
    new AnalysisException(
      errorClass = "COLUMN_UPDATE_UNDECLARED_WRITE_REQUIREMENT_COLUMNS",
      messageParameters = Map(
        "connector" -> connectorClass,
        "columns" -> names.mkString("[", ", ", "]")))
  }

  def cannotRenameTableAcrossSchemaError(): Throwable = {
    new SparkUnsupportedOperationException(
      errorClass = "CANNOT_RENAME_ACROSS_SCHEMA", messageParameters = Map("type" -> "table")
    )
  }

  def unsupportedCreatePipelineFlowQueryExecutionError(): Throwable = {
    new SparkUnsupportedOperationException(
      errorClass = "UNSUPPORTED_FEATURE.CREATE_FLOW_QUERY_EXECUTION"
    )
  }

  def unsupportedCreatePipelineDatasetQueryExecutionError(
      pipelineDatasetType: String): Throwable = {
    new SparkUnsupportedOperationException(
      errorClass = "UNSUPPORTED_FEATURE.CREATE_PIPELINE_DATASET_QUERY_EXECUTION",
      messageParameters = Map("pipelineDatasetType" -> pipelineDatasetType)
    )
  }

  def avroIncompatibleReadError(
      avroPath: String,
      sqlPath: String,
      avroType: String,
      sqlType: String): Throwable = {
    new AnalysisException(
      errorClass = "AVRO_INCOMPATIBLE_READ_TYPE",
      messageParameters = Map(
        "avroPath" -> avroPath,
        "sqlPath" -> sqlPath,
        "avroType" -> avroType,
        "sqlType" -> toSQLType(sqlType)
      )
    )
  }

  def optionMustBeLiteralString(key: String): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_SQL_SYNTAX.OPTION_IS_INVALID",
      messageParameters = Map(
        "key" -> key,
        "supported" -> "literal strings"))
  }

  def optionMustBeConstant(key: String, cause: Option[Throwable] = None): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_SQL_SYNTAX.OPTION_IS_INVALID",
      messageParameters = Map(
        "key" -> key,
        "supported" -> "constant expressions"),
      cause = cause)
  }

  def tableValuedFunctionRequiredMetadataIncompatibleWithCall(
      functionName: String,
      requestedMetadata: String,
      invalidFunctionCallProperty: String): Throwable = {
    new AnalysisException(
      errorClass = "TABLE_VALUED_FUNCTION_REQUIRED_METADATA_INCOMPATIBLE_WITH_CALL",
      messageParameters = Map(
        "functionName" -> functionName,
        "requestedMetadata" -> requestedMetadata,
        "invalidFunctionCallProperty" -> invalidFunctionCallProperty))
  }

  def tableValuedFunctionRequiredMetadataInvalid(
      functionName: String,
      reason: String): Throwable = {
    new AnalysisException(
      errorClass = "TABLE_VALUED_FUNCTION_REQUIRED_METADATA_INVALID",
      messageParameters = Map(
        "functionName" -> functionName,
        "reason" -> reason))
  }

  def dataSourceAlreadyExists(name: String): Throwable = {
    new AnalysisException(
      errorClass = "DATA_SOURCE_ALREADY_EXISTS",
      messageParameters = Map("provider" -> name))
  }

  def dataSourceDoesNotExist(name: String): Throwable = {
    new AnalysisException(
      errorClass = "DATA_SOURCE_NOT_EXIST",
      messageParameters = Map("provider" -> name))
  }

  def externalDataSourceException(cause: Throwable): Throwable = {
    new AnalysisException(
      errorClass = "DATA_SOURCE_EXTERNAL_ERROR",
      messageParameters = Map(),
      cause = Some(cause)
    )
  }

  def cannotResolveDataSourceRuntimeFilterAttributeError(
      attribute: Array[String],
      method: String,
      scanClass: String,
      relationOutput: StructType,
      cause: AnalysisException): AnalysisException = {
    invalidDataSourceRuntimeFilterAttributeError(
      attribute, method, scanClass, relationOutput, "CANNOT_RESOLVE", Some(cause))
  }

  def nestedDataSourceFullyPushedRuntimeFilterAttributeError(
      attribute: Array[String],
      scanClass: String,
      relationOutput: StructType): AnalysisException = {
    invalidDataSourceRuntimeFilterAttributeError(
      attribute,
      "fullyPushedFilterAttributes()",
      scanClass,
      relationOutput,
      "NOT_TOP_LEVEL",
      None)
  }

  def fullyPushedDataSourceRuntimeFilterAttributeNotFilterableError(
      attribute: Array[String],
      scanClass: String,
      relationOutput: StructType): AnalysisException = {
    invalidDataSourceRuntimeFilterAttributeError(
      attribute,
      "fullyPushedFilterAttributes()",
      scanClass,
      relationOutput,
      "NOT_IN_FILTER_ATTRIBUTES",
      None)
  }

  private def invalidDataSourceRuntimeFilterAttributeError(
      attribute: Array[String],
      method: String,
      scanClass: String,
      relationOutput: StructType,
      errorSubClass: String,
      cause: Option[AnalysisException]): AnalysisException = {
    new AnalysisException(
      errorClass = s"DATA_SOURCE_INVALID_RUNTIME_FILTER_ATTRIBUTE.$errorSubClass",
      messageParameters = Map(
        "attribute" -> toSQLId(attribute.toImmutableArraySeq),
        "method" -> method,
        "scanClass" -> scanClass,
        "relationOutput" -> toSQLType(relationOutput)),
      cause = cause)
  }

  def invalidExternalLookupHintError(
      errorSubClass: String,
      messageParameters: Map[String, String] = Map.empty): Throwable = {
    new AnalysisException(
      errorClass = s"INVALID_EXTERNAL_LOOKUP_HINT.$errorSubClass",
      messageParameters = messageParameters)
  }

  def invalidExternalLookupOptionError(
      option: String,
      errorSubClass: String,
      messageParameters: Map[String, String] = Map.empty): Throwable = {
    invalidExternalLookupHintError(
      errorSubClass, Map("option" -> toDSOption(option)) ++ messageParameters)
  }

  def unsupportedExternalLookupJoinError(
      errorSubClass: String,
      messageParameters: Map[String, String] = Map.empty): Throwable = {
    new AnalysisException(
      errorClass = s"EXTERNAL_LOOKUP_JOIN_UNSUPPORTED.$errorSubClass",
      messageParameters = messageParameters)
  }

  /**
   * An argument of the `EXTERNAL_LOOKUP` hint that is neither a relation name nor a string option.
   * The grammar accepts any expression there, so this is an invalid value rather than a syntax
   * error, as for INVALID_REBALANCE_BY_SIZE_HINT_PARAMETER.
   */
  def externalLookupHintParameterError(parameter: String): Throwable = {
    new AnalysisException(
      errorClass = "INVALID_EXTERNAL_LOOKUP_HINT_PARAMETER",
      messageParameters = Map("parameter" -> parameter))
  }

  /**
   * An invalid value of a supported option of the `EXTERNAL_LOOKUP` hint. The subclass names the
   * kind of value that the option takes.
   */
  def invalidExternalLookupOptionValueError(option: String, errorSubClass: String): Throwable = {
    new AnalysisException(
      errorClass = s"INVALID_EXTERNAL_LOOKUP_HINT_OPTION_VALUE.$errorSubClass",
      messageParameters = Map("option" -> toDSOption(option)))
  }

  /** The relations that the `EXTERNAL_LOOKUP` hint names but cannot mark in the query. */
  def externalLookupHintRelationNotFoundError(relations: String): Throwable = {
    new AnalysisException(
      errorClass = "EXTERNAL_LOOKUP_HINT_RELATION_NOT_FOUND",
      messageParameters = Map("relations" -> relations))
  }

  def invalidDataSourceExternalLookupError(
      table: String,
      errorSubClass: String,
      messageParameters: Map[String, String] = Map.empty): Throwable = {
    new AnalysisException(
      errorClass = s"DATA_SOURCE_INVALID_EXTERNAL_LOOKUP.$errorSubClass",
      messageParameters = Map("table" -> toSQLFreeFormId(table)) ++ messageParameters)
  }

  def foundMultipleXMLDataSourceError(provider: String,
      sourceNames: Seq[String],
      externalSource: String): Throwable = {
    new AnalysisException(
      errorClass = "MULTIPLE_XML_DATA_SOURCE",
      messageParameters = Map("provider" -> provider,
        "sourceNames" -> sourceNames.mkString(", "),
        "externalSource" -> externalSource)
    )
  }

  def xmlRowTagRequiredError(optionName: String): Throwable = {
    new AnalysisException(
      errorClass = "XML_ROW_TAG_MISSING",
      messageParameters = Map("rowTag" -> toSQLId(optionName))
    )
  }

  def invalidUDFClassError(invalidClass: String): Throwable = {
    new InvalidUDFClassException(
      errorClass = "_LEGACY_ERROR_TEMP_2450",
      messageParameters = Map("clazz" -> invalidClass))
  }

  def cannotInstantiateHiveFunctionError(clazz: String, e: Throwable): Throwable = {
    new AnalysisException(
      errorClass = "CANNOT_INSTANTIATE_HIVE_FUNCTION",
      messageParameters = Map("clazz" -> clazz),
      cause = Some(e))
  }

  def unsupportedParameterExpression(expr: Expression): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_EXPR_FOR_PARAMETER",
      messageParameters = Map(
        "invalidExprSql" -> toSQLExpr(expr)),
      origin = expr.origin)
  }

  def invalidQueryAllParametersMustBeNamed(expr: Seq[Expression]): Throwable = {
    new AnalysisException(
      errorClass = "ALL_PARAMETERS_MUST_BE_NAMED",
      messageParameters = Map("exprs" -> expr.map(e => toSQLExpr(e)).mkString(", ")))
  }

  def invalidQueryMixedQueryParameters(): Throwable = {
    throw new AnalysisException(
      errorClass = "INVALID_QUERY_MIXED_QUERY_PARAMETERS",
      messageParameters = Map.empty)
  }

  def invalidExecuteImmediateExpressionType(dataType: DataType): Throwable = {
    throw new AnalysisException(
      errorClass = "INVALID_EXPR_TYPE_FOR_QUERY_EXECUTE_IMMEDIATE",
      messageParameters = Map("exprType" -> toSQLType(dataType)))
  }

  def nullSQLStringExecuteImmediate(varName: String): Throwable = {
    throw new AnalysisException(
      errorClass = "NULL_QUERY_STRING_EXECUTE_IMMEDIATE",
      messageParameters = Map("varName" -> toSQLId(varName)))
  }

  def invalidStatementForExecuteInto(queryString: String): Throwable = {
    throw new AnalysisException(
      errorClass = "INVALID_STATEMENT_FOR_EXECUTE_INTO",
      messageParameters = Map("sqlString" -> toSQLStmt(queryString)))
  }

  def sqlScriptInExecuteImmediate(sqlScriptString: String): Throwable = {
    throw new AnalysisException(
      errorClass = "SQL_SCRIPT_IN_EXECUTE_IMMEDIATE",
      messageParameters = Map("sqlString" -> toSQLStmt(sqlScriptString)))
  }

  def dataSourceTableSchemaMismatchError(
      dsSchema: StructType, expectedSchema: StructType): Throwable = {
    new AnalysisException(
      errorClass = "DATA_SOURCE_TABLE_SCHEMA_MISMATCH",
      messageParameters = Map(
        "dsSchema" -> toSQLType(dsSchema),
        "expectedSchema" -> toSQLType(expectedSchema)))
  }

  def cannotResolveDataFrameColumn(e: Expression): Throwable = {
    new AnalysisException(
      errorClass = "CANNOT_RESOLVE_DATAFRAME_COLUMN",
      messageParameters = Map("name" -> toSQLExpr(e)),
      origin = e.origin
    )
  }

  def subqueryPlanNotAttached(u: UnresolvedPlanId): Throwable = {
    new AnalysisException(
      errorClass = "CONNECT_INVALID_PLAN.SUBQUERY_PLAN_NOT_ATTACHED",
      messageParameters = Map("planId" -> u.planId.toString),
      origin = u.origin
    )
  }

  def ambiguousColumnReferences(e: Expression): Throwable = {
    new AnalysisException(
      errorClass = "AMBIGUOUS_COLUMN_REFERENCE",
      messageParameters = Map("name" -> toSQLExpr(e)),
      origin = e.origin
    )
  }

  private def callDeprecatedMethodError(oldMethod: String, newMethod: String): Throwable = {
    SparkException.internalError(s"The method `$oldMethod` is deprecated, " +
      s"please use `$newMethod` instead.")
  }

  def createTableDeprecatedError(): Throwable = {
    callDeprecatedMethodError("createTable(..., StructType, ...)",
      "createTable(..., Array[Column], ...)")
  }

  def mustOverrideOneMethodError(methodName: String): RuntimeException = {
    val msg = s"You must override one `$methodName`. It's preferred to not override the " +
      "deprecated one."
    SparkException.mustOverrideOneMethodError(msg)
  }

  def cannotAssignEventTimeColumn(): Throwable = {
    new AnalysisException(
      errorClass = "CANNOT_ASSIGN_EVENT_TIME_COLUMN_WITHOUT_WATERMARK",
      messageParameters = Map()
    )
  }

  def unsupportedSinglePassAnalyzerFeature(feature: String): AnalysisException = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_SINGLE_PASS_ANALYZER_FEATURE",
      messageParameters = Map("feature" -> feature)
    )
  }

  def ambiguousResolverExtension(
      operator: LogicalPlan,
      extensionNames: Seq[String]): AnalysisException = {
    new AnalysisException(
      errorClass = "AMBIGUOUS_RESOLVER_EXTENSION",
      messageParameters = Map(
        "operator" -> operator.getClass.getName,
        "extensions" -> extensionNames.mkString(", ")
      )
    )
  }

  def fixedPointFailedSinglePassSucceeded(
      singlePassResult: LogicalPlan,
      fixedPointException: Throwable): Throwable = {
    new ExtendedAnalysisException(
      new AnalysisException(
        errorClass = "HYBRID_ANALYZER_EXCEPTION.FIXED_POINT_FAILED_SINGLE_PASS_SUCCEEDED",
        messageParameters = Map("singlePassOutput" -> singlePassResult.toString),
        cause = Some(fixedPointException)
      ),
      plan = singlePassResult
    )
  }

  def singlePassFailedFixedPointSucceeded(
      fixedPointResult: LogicalPlan,
      singlePassException: Throwable): Throwable = {
    new ExtendedAnalysisException(
      new AnalysisException(
        errorClass = "HYBRID_ANALYZER_EXCEPTION.SINGLE_PASS_FAILED_FIXED_POINT_SUCCEEDED",
        messageParameters = Map("fixedPointOutput" -> fixedPointResult.toString),
        cause = Some(singlePassException)
      ),
      plan = fixedPointResult
    )
  }

  def hybridAnalyzerOutputSchemaComparisonMismatch(
      fixedPointOutputSchema: StructType,
      singlePassOutputSchema: StructType): Throwable = {

    def structToString(struct: StructType) =
      struct.fields.map(structFieldToStringWithMetadata(_)).mkString(",")

    def structFieldToStringWithMetadata(sf: StructField) =
      s"(${sf.name},${sf.dataType},${sf.nullable},${sf.metadata})"

    new AnalysisException(
      errorClass = "HYBRID_ANALYZER_EXCEPTION.OUTPUT_SCHEMA_COMPARISON_MISMATCH",
      messageParameters = Map(
        "fixedPointOutputSchema" -> structToString(fixedPointOutputSchema),
        "singlePassOutputSchema" -> structToString(singlePassOutputSchema)
      )
    )
  }

  def hybridAnalyzerLogicalPlanComparisonMismatch(
      fixedPointOutput: LogicalPlan,
      singlePassOutput: LogicalPlan): Throwable = {
    new AnalysisException(
      errorClass = "HYBRID_ANALYZER_EXCEPTION.LOGICAL_PLAN_COMPARISON_MISMATCH",
      messageParameters = Map(
        "fixedPointOutput" -> fixedPointOutput.toString,
        "singlePassOutput" -> singlePassOutput.toString
      )
    )
  }

  def missingAttributesError(
      operator: LogicalPlan,
      missingInput: Iterable[Attribute],
      input: Iterable[Attribute],
      attributesWithSameName: Iterable[Attribute]): Throwable = {
    val missingAttributes = missingInput.map(toSQLExpr).mkString(", ")
    val inputAttributes = input.map(toSQLExpr).mkString(", ")
    val operatorString = operator.simpleString(SQLConf.get.maxToStringFields)
    if (attributesWithSameName.nonEmpty) {
      new AnalysisException(
        errorClass = "MISSING_ATTRIBUTES.RESOLVED_ATTRIBUTE_APPEAR_IN_OPERATION",
        messageParameters = Map(
          "missingAttributes" -> missingAttributes,
          "input" -> inputAttributes,
          "operator" -> operatorString,
          "operation" -> attributesWithSameName.map(toSQLExpr).mkString(", ")
        ),
        origin = operator.origin
      )
    } else {
      new AnalysisException(
        errorClass = "MISSING_ATTRIBUTES.RESOLVED_ATTRIBUTE_MISSING_FROM_INPUT",
        messageParameters = Map(
          "missingAttributes" -> missingAttributes,
          "input" -> inputAttributes,
          "operator" -> operatorString
        ),
        origin = operator.origin
      )
    }
  }

  def resolutionValidationError(cause: Throwable, plan: LogicalPlan): Throwable = {
    new ExtendedAnalysisException(
      new AnalysisException(
        errorClass = "INTERNAL_ERROR",
        cause = Some(cause),
        messageParameters = Map(
          "message" -> ("The analysis phase failed with an internal error. Reason: " +
            cause.getMessage)
        )
      ),
      plan = plan
    )
  }

  def avroNotLoadedSqlFunctionsUnusable(functionName: String): Throwable = {
    new AnalysisException(
      errorClass = "AVRO_NOT_LOADED_SQL_FUNCTIONS_UNUSABLE",
      messageParameters = Map("functionName" -> functionName)
    )
  }

  def avroOptionsException(optionName: String, message: String): Throwable = {
    new AnalysisException(
      errorClass = "STDS_INVALID_OPTION_VALUE.WITH_MESSAGE",
      messageParameters = Map("optionName" -> optionName, "message" -> message)
    )
  }

  def protobufNotLoadedSqlFunctionsUnusable(functionName: String): Throwable = {
    new AnalysisException(
      errorClass = "PROTOBUF_NOT_LOADED_SQL_FUNCTIONS_UNUSABLE",
      messageParameters = Map("functionName" -> functionName)
    )
  }

  def pipeOperatorAggregateExpressionContainsNoAggregateFunction(expr: Expression): Throwable = {
    new AnalysisException(
      errorClass = "PIPE_OPERATOR_AGGREGATE_EXPRESSION_CONTAINS_NO_AGGREGATE_FUNCTION",
      messageParameters = Map(
        "expr" -> expr.toString),
      origin = expr.origin)
  }

  def pipeOperatorContainsAggregateFunction(expr: Expression, clause: String): Throwable = {
    new AnalysisException(
      errorClass = "PIPE_OPERATOR_CONTAINS_AGGREGATE_FUNCTION",
      messageParameters = Map(
        "expr" -> expr.toString,
        "clause" -> clause),
      origin = expr.origin)
  }

  def inlineTableContainsScalarSubquery(inlineTable: LogicalPlan): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.SCALAR_SUBQUERY_IN_VALUES",
      messageParameters = Map.empty,
      origin = inlineTable.origin
    )
  }

  def subqueryInCallError(procedureName: String, origin: Origin): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.SUBQUERY_IN_CALL",
      messageParameters = Map("procedureName" -> toSQLId(procedureName)),
      origin = origin)
  }

  def ordinalOutOfBoundsError(
      ordinal: Int,
      attributes: Seq[Attribute]): Throwable = {
    new AnalysisException(
      errorClass = "COLUMN_ORDINAL_OUT_OF_BOUNDS",
      messageParameters = Map(
        "ordinal" -> ordinal.toString,
        "attributesLength" -> attributes.length.toString,
        "attributes" -> attributes.map(attr => toSQLId(attr.name)).mkString(", ")
      )
    )
  }

  def numColumnsMismatch(
      operator: String,
      firstNumColumns: Int,
      invalidOrdinalNum: Int,
      invalidNumColumns: Int,
      origin: Origin): Throwable = {
    new AnalysisException(
      errorClass = "NUM_COLUMNS_MISMATCH",
      messageParameters = Map(
        "operator" -> toSQLStmt(operator),
        "firstNumColumns" -> firstNumColumns.toString,
        "invalidOrdinalNum" -> ordinalNumber(invalidOrdinalNum),
        "invalidNumColumns" -> invalidNumColumns.toString
      ),
      origin = origin
    )
  }

  def incompatibleColumnTypeError(
      operator: String,
      columnOrdinalNumber: Int,
      tableOrdinalNumber: Int,
      dataType1: DataType,
      dataType2: DataType,
      hint: String,
      origin: Origin): Throwable = {
    new AnalysisException(
      errorClass = "INCOMPATIBLE_COLUMN_TYPE",
      messageParameters = Map(
        "operator" -> toSQLStmt(operator),
        "columnOrdinalNumber" -> ordinalNumber(columnOrdinalNumber),
        "tableOrdinalNumber" -> ordinalNumber(tableOrdinalNumber),
        "dataType1" -> toSQLType(dataType1),
        "dataType2" -> toSQLType(dataType2),
        "hint" -> hint
      ),
      origin = origin
    )
  }

  def pythonWorkerLoggingNotEnabledError(): Throwable = {
    new AnalysisException(
      errorClass = "FEATURE_NOT_ENABLED",
      messageParameters = Map(
        "featureName" -> "Python Worker Logging",
        "configKey" -> "spark.sql.pyspark.worker.logging.enabled",
        "configValue" -> "true"
      )
    )
  }

  def columnsChangedAfterViewWithPlanCreation(
      viewName: Seq[String],
      tableName: Seq[String],
      errors: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "INCOMPATIBLE_COLUMN_CHANGES_AFTER_VIEW_WITH_PLAN_CREATION",
      messageParameters = Map(
        "viewName" -> toSQLId(viewName),
        "tableName" -> toSQLId(tableName),
        "colType" -> "data",
        "errors" -> errors.mkString("- ", "\n- ", "")))
  }

  def metadataColumnsChangedAfterViewWithPlanCreation(
      viewName: Seq[String],
      tableName: Seq[String],
      errors: Seq[String]): Throwable = {
    new AnalysisException(
      errorClass = "INCOMPATIBLE_COLUMN_CHANGES_AFTER_VIEW_WITH_PLAN_CREATION",
      messageParameters = Map(
        "viewName" -> toSQLId(viewName),
        "tableName" -> toSQLId(tableName),
        "colType" -> "metadata",
        "errors" -> errors.mkString("- ", "\n- ", "")))
  }

  def unsupportedFileTypeError(): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_FILE_TYPE",
      messageParameters = Map.empty)
  }

  def fileTypeMissingQualifierError(colPath: Seq[String], dataType: DataType): Throwable = {
    new AnalysisException(
      errorClass = "FILE_TYPE_MISSING_QUALIFIER",
      messageParameters = Map("colName" -> toSQLId(colPath), "dataType" -> toSQLType(dataType)))
  }

  def fileTypeUnknownWriteError(colPaths: Seq[Seq[String]]): Throwable = {
    new AnalysisException(
      errorClass = "FILE_TYPE_UNKNOWN_WRITE",
      messageParameters = Map("colNames" -> colPaths.map(toSQLId).mkString("[", ", ", "]")))
  }

  def fileTypeUnsupportedColumnUsageError(
      colPath: Seq[String],
      dataType: DataType,
      usage: FileTypeColumnUsage): Throwable = {
    new AnalysisException(
      errorClass = s"FILE_TYPE_UNSUPPORTED_COLUMN_USAGE.${usage.errorSubClass}",
      messageParameters = Map("colName" -> toSQLId(colPath), "dataType" -> toSQLType(dataType)))
  }

  def fileTypeInRoutineSignatureUnsupportedQualifierError(routineName: String): Throwable = {
    new AnalysisException(
      errorClass = "FILE_TYPE_IN_ROUTINE_SIGNATURE_UNSUPPORTED_QUALIFIER",
      messageParameters = Map("routineName" -> routineName))
  }

  def fileTypeInRoutineSignatureUnsupportedMapKeyError(routineName: String): Throwable = {
    new AnalysisException(
      errorClass = "FILE_TYPE_IN_ROUTINE_SIGNATURE_UNSUPPORTED_MAP_KEY",
      messageParameters = Map("routineName" -> routineName))
  }

  def unsupportedTimeTypeError(): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_TIME_TYPE",
      messageParameters = Map.empty)
  }

  def unsupportedUuidTypeError(): Throwable = {
    new AnalysisException(
      errorClass = "UNSUPPORTED_UUID_TYPE",
      messageParameters = Map.empty)
  }

  def asOfJoinMatchConditionTableReferenceError(
      expr1: Expression,
      expr2: Expression): Throwable = {
    new AnalysisException(
      errorClass = "ASOF_JOIN_MATCH_CONDITION_TABLE_REFERENCE",
      messageParameters = Map(
        "refs1" -> toSQLExpr(expr1),
        "refs2" -> toSQLExpr(expr2)))
  }

  def asOfJoinKeyReferenceError(expr1: Expression, expr2: Expression): Throwable = {
    new AnalysisException(
      errorClass = "AS_OF_JOIN.KEY_REFERENCE",
      messageParameters = Map(
        "refs1" -> toSQLExpr(expr1),
        "refs2" -> toSQLExpr(expr2)))
  }

  def nestedSequentialStreamingUnionError(): Throwable = {
    new AnalysisException(
      errorClass = "NESTED_SEQUENTIAL_STREAMING_UNION",
      messageParameters = Map(
        "hint" -> "Use chained followedBy calls instead: df1.followedBy(df2).followedBy(df3)"))
  }

  def notStreamingDatasetError(operator: String): Throwable = {
    new AnalysisException(
      errorClass = "NOT_STREAMING_DATASET",
      messageParameters = Map("operator" -> operator))
  }

  def statefulChildrenNotSupportedInSequentialStreamingUnionError(): Throwable = {
    new AnalysisException(
      errorClass = "STATEFUL_CHILDREN_NOT_SUPPORTED_IN_SEQUENTIAL_STREAMING_UNION",
      messageParameters = Map.empty)
  }

  def unresolvableCheckConstraintError(
      constraintName: String,
      condition: String,
      cause: AnalysisException): Throwable = {
    new AnalysisException(
      errorClass = "UNRESOLVABLE_CHECK_CONSTRAINT",
      messageParameters = Map(
        "constraintName" -> constraintName,
        "checkCondition" -> condition,
        "cause" -> cause.getSimpleMessage),
      cause = Some(cause))
  }
}
