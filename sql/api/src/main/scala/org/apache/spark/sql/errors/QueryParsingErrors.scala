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

import org.antlr.v4.runtime.{ParserRuleContext, Token}

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.catalyst.parser.SqlBaseParser._
import org.apache.spark.sql.catalyst.trees.Origin
import org.apache.spark.sql.catalyst.util.SparkParserUtils
import org.apache.spark.sql.types.DataType

/**
 * Object for grouping all error messages of the query parsing. Currently it includes all
 * ParseException.
 */
private[sql] object QueryParsingErrors extends DataTypeErrorsBase {

  def invalidInsertIntoError(ctx: InsertIntoContext): Throwable = {
    SparkException.internalError(s"Unexpected INSERT statement: ${ctx.getClass.getSimpleName}.")
  }

  def parserStackOverflow(parserRuleContext: ParserRuleContext): Throwable = {
    throw new ParseException(errorClass = "FAILED_TO_PARSE_TOO_COMPLEX", ctx = parserRuleContext)
  }

  def insertOverwriteDirectoryUnsupportedError(): Throwable = {
    SparkException.internalError("INSERT OVERWRITE DIRECTORY is not supported.")
  }

  def insertReplaceOnNotEnabled(ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "INSERT_REPLACE_ON_NOT_ENABLED",
      messageParameters = Map.empty,
      ctx)
  }

  def insertReplaceOnByNameNotEnabled(ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "INSERT_REPLACE_ON_BY_NAME_NOT_ENABLED",
      messageParameters = Map.empty,
      ctx)
  }

  def insertReplaceOnColumnListNotAllowed(ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "INSERT_REPLACE_ON_COLUMN_LIST_NOT_ALLOWED",
      messageParameters = Map.empty,
      ctx)
  }

  def insertReplaceUsingNotEnabled(ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "INSERT_REPLACE_USING_NOT_ENABLED",
      messageParameters = Map.empty,
      ctx)
  }

  def insertReplaceUsingByNameNotEnabled(ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "INSERT_REPLACE_USING_BY_NAME_NOT_ENABLED",
      messageParameters = Map.empty,
      ctx)
  }

  def insertReplaceWhereColumnListNotEnabled(ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "INSERT_REPLACE_WHERE_COLUMN_LIST_NOT_ENABLED",
      messageParameters = Map.empty,
      ctx)
  }

  def insertReplaceWhereTableAliasNotAllowed(ctx: TableAliasContext): Throwable = {
    new ParseException(
      errorClass = "INSERT_REPLACE_WHERE_TABLE_ALIAS_NOT_ALLOWED",
      messageParameters = Map.empty,
      ctx)
  }

  def columnAliasInOperationNotAllowedError(op: String, ctx: TableAliasContext): Throwable = {
    new ParseException(
      errorClass = "COLUMN_ALIASES_NOT_ALLOWED",
      messageParameters = Map("op" -> toSQLStmt(op)),
      ctx.identifierList())
  }

  def emptySourceForMergeError(ctx: MergeIntoTableContext): Throwable = {
    SparkException.internalError("MERGE INTO has neither a source table nor a source query.")
  }

  def insertedValueNumberNotMatchColumnNumberError(
      expectedCount: Int,
      actualCount: Int,
      ctx: NotMatchedClauseContext): Throwable = {
    new ParseException(
      errorClass = "MERGE_INSERT_VALUE_COUNT_MISMATCH",
      messageParameters =
        Map("expectedCount" -> expectedCount.toString, "actualCount" -> actualCount.toString),
      ctx.notMatchedAction())
  }

  def mergeStatementWithoutWhenClauseError(ctx: MergeIntoTableContext): Throwable = {
    new ParseException(errorClass = "MERGE_WITHOUT_WHEN", ctx)
  }

  def nonLastMatchedClauseOmitConditionError(ctx: MergeIntoTableContext): Throwable = {
    new ParseException(errorClass = "NON_LAST_MATCHED_CLAUSE_OMIT_CONDITION", ctx)
  }

  def nonLastNotMatchedClauseOmitConditionError(ctx: MergeIntoTableContext): Throwable = {
    new ParseException(errorClass = "NON_LAST_NOT_MATCHED_BY_TARGET_CLAUSE_OMIT_CONDITION", ctx)
  }

  def nonLastNotMatchedBySourceClauseOmitConditionError(ctx: MergeIntoTableContext): Throwable = {
    new ParseException(errorClass = "NON_LAST_NOT_MATCHED_BY_SOURCE_CLAUSE_OMIT_CONDITION", ctx)
  }

  def emptyPartitionKeyError(key: String, ctx: PartitionSpecContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_SQL_SYNTAX.EMPTY_PARTITION_VALUE",
      messageParameters = Map("partKey" -> toSQLId(key)),
      ctx)
  }

  def duplicateJsonTableColumnError(columnName: String, ctx: JsonTableContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_SQL_SYNTAX.DUPLICATE_JSON_TABLE_COLUMN",
      messageParameters = Map("columnName" -> toSQLId(columnName)),
      ctx)
  }

  def clausesWithPipeOperatorsUnsupportedError(
      ctx: QueryOrganizationContext,
      clauses: String): Throwable = {
    new ParseException(
      errorClass = "UNSUPPORTED_FEATURE.CLAUSE_WITH_PIPE_OPERATORS",
      messageParameters = Map("clauses" -> clauses),
      ctx)
  }

  def multipleQueryResultClausesWithPipeOperatorsUnsupportedError(
      ctx: QueryOrganizationContext,
      clause1: String,
      clause2: String): Throwable = {
    new ParseException(
      errorClass = "MULTIPLE_QUERY_RESULT_CLAUSES_WITH_PIPE_OPERATORS",
      messageParameters = Map("clause1" -> clause1, "clause2" -> clause2),
      ctx)
  }

  def combinationQueryResultClausesUnsupportedError(ctx: QueryOrganizationContext): Throwable = {
    new ParseException(errorClass = "UNSUPPORTED_FEATURE.COMBINATION_QUERY_RESULT_CLAUSES", ctx)
  }

  def pipeOperatorAggregateUnsupportedCaseError(
      caseArgument: String,
      ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "UNSUPPORTED_FEATURE.PIPE_OPERATOR_AGGREGATE_UNSUPPORTED_CASE",
      messageParameters = Map("case" -> caseArgument),
      ctx)
  }

  def windowClauseInPipeOperatorWhereClauseNotAllowedError(ctx: ParserRuleContext): Throwable = {
    new ParseException(errorClass = "NOT_ALLOWED_IN_PIPE_OPERATOR_WHERE.WINDOW_CLAUSE", ctx)
  }

  def distributeByUnsupportedError(ctx: QueryOrganizationContext): Throwable = {
    new ParseException(errorClass = "UNSUPPORTED_FEATURE.DISTRIBUTE_BY", ctx)
  }

  def transformNotSupportQuantifierError(ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "UNSUPPORTED_FEATURE.TRANSFORM_DISTINCT_ALL",
      messageParameters = Map.empty,
      ctx)
  }

  def transformWithSerdeUnsupportedError(ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "UNSUPPORTED_FEATURE.TRANSFORM_NON_HIVE",
      messageParameters = Map.empty,
      ctx)
  }

  def unpivotWithPivotInFromClauseNotAllowedError(ctx: ParserRuleContext): Throwable = {
    new ParseException(errorClass = "NOT_ALLOWED_IN_FROM.UNPIVOT_WITH_PIVOT", ctx)
  }

  def lateralWithPivotInFromClauseNotAllowedError(ctx: ParserRuleContext): Throwable = {
    new ParseException(errorClass = "NOT_ALLOWED_IN_FROM.LATERAL_WITH_PIVOT", ctx)
  }

  def lateralWithUnpivotInFromClauseNotAllowedError(ctx: ParserRuleContext): Throwable = {
    new ParseException(errorClass = "NOT_ALLOWED_IN_FROM.LATERAL_WITH_UNPIVOT", ctx)
  }

  def lateralJoinWithUsingJoinUnsupportedError(ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "UNSUPPORTED_FEATURE.LATERAL_JOIN_USING",
      messageParameters = Map.empty,
      ctx)
  }

  def unsupportedLateralJoinTypeError(ctx: ParserRuleContext, joinType: String): Throwable = {
    new ParseException(
      errorClass = "INVALID_LATERAL_JOIN_TYPE",
      messageParameters = Map("joinType" -> toSQLStmt(joinType)),
      ctx)
  }

  def invalidLateralJoinRelationError(ctx: RelationPrimaryContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_SQL_SYNTAX.LATERAL_WITHOUT_SUBQUERY_OR_TABLE_VALUED_FUNC",
      ctx)
  }

  def nearestByJoinWithLateralUnsupportedError(ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "UNSUPPORTED_FEATURE.LATERAL_JOIN_NEAREST_BY",
      messageParameters = Map.empty,
      ctx)
  }

  def unsupportedNearestByJoinTypeError(
      ctx: ParserRuleContext,
      joinType: String,
      supported: String): Throwable = {
    new ParseException(
      errorClass = "NEAREST_BY_JOIN.UNSUPPORTED_JOIN_TYPE",
      messageParameters = Map("joinType" -> toSQLStmt(joinType), "supported" -> supported),
      ctx)
  }

  def nearestByJoinNumResultsOutOfRangeError(
      ctx: ParserRuleContext,
      numResults: String,
      max: Int): Throwable = {
    new ParseException(
      errorClass = "NEAREST_BY_JOIN.NUM_RESULTS_OUT_OF_RANGE",
      messageParameters = Map("numResults" -> numResults, "min" -> "1", "max" -> max.toString),
      ctx)
  }

  def sqlAsOfJoinDisabled(configKey: String, ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "UNSUPPORTED_FEATURE.ASOF_JOIN",
      messageParameters = Map("config" -> toSQLConf(configKey)),
      ctx)
  }

  def sqlAsOfJoinMatchConditionInvalidOperator(
      operator: String,
      ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "ASOF_JOIN_MATCH_CONDITION_INVALID_OPERATOR",
      messageParameters = Map("operator" -> operator),
      ctx)
  }

  def orderByInArgumentsAndWithinGroupError(
      funcName: String,
      ctx: FunctionCallContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_SQL_SYNTAX.ORDER_BY_IN_ARGUMENTS_AND_WITHIN_GROUP",
      messageParameters = Map("funcName" -> toSQLId(funcName)),
      ctx)
  }

  def repetitiveWindowDefinitionError(name: String, ctx: WindowClauseContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_SQL_SYNTAX.REPETITIVE_WINDOW_DEFINITION",
      messageParameters = Map("windowName" -> toSQLId(name)),
      ctx)
  }

  def invalidWindowReferenceError(name: String, ctx: WindowClauseContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_SQL_SYNTAX.INVALID_WINDOW_REFERENCE",
      messageParameters = Map("windowName" -> toSQLId(name)),
      ctx)
  }

  def cannotResolveWindowReferenceError(name: String, ctx: WindowClauseContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_SQL_SYNTAX.UNRESOLVED_WINDOW_REFERENCE",
      messageParameters = Map("windowName" -> toSQLId(name)),
      ctx)
  }

  def incompatibleJoinTypesError(
      joinType1: String,
      joinType2: String,
      ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "INCOMPATIBLE_JOIN_TYPES",
      messageParameters = Map(
        "joinType1" -> joinType1.toUpperCase(Locale.ROOT),
        "joinType2" -> joinType2.toUpperCase(Locale.ROOT)),
      ctx = ctx)
  }

  def emptyInputForTableSampleError(ctx: ParserRuleContext): Throwable = {
    new ParseException(errorClass = "INVALID_SQL_SYNTAX.EMPTY_TABLESAMPLE", ctx)
  }

  def tableSampleByBytesUnsupportedError(
      sampleMethod: String,
      ctx: SampleMethodContext): Throwable = {
    new ParseException(
      errorClass = "UNSUPPORTED_FEATURE.TABLESAMPLE_METHOD",
      messageParameters = Map("sampleMethod" -> sampleMethod),
      ctx)
  }

  def invalidByteLengthLiteralError(
      sampleMethod: String,
      ctx: SampleByBytesContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_SQL_SYNTAX.INVALID_TABLESAMPLE_METHOD",
      messageParameters = Map("sampleMethod" -> sampleMethod),
      ctx)
  }

  def invalidTableSampleFractionError(fraction: Double, ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_TABLESAMPLE_FRACTION",
      messageParameters = Map("fraction" -> fraction.toString),
      ctx)
  }

  def invalidTableSampleBucketError(
      bucket: String,
      numBuckets: String,
      ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_TABLESAMPLE_BUCKET",
      messageParameters = Map(
        "bucket" -> bucket,
        "numBuckets" -> numBuckets,
        "maxNumBuckets" -> Int.MaxValue.toString),
      ctx)
  }

  def unsupportedRowFormatLinesTerminatedByError(
      value: String,
      ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_SQL_SYNTAX.UNSUPPORTED_ROW_FORMAT_LINES_TERMINATED_BY",
      messageParameters = Map("value" -> value),
      ctx)
  }

  def invalidTableFunctionTableArgumentPartitioningError(
      clause: String,
      ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_SQL_SYNTAX.INVALID_TABLE_FUNCTION_TABLE_ARGUMENT_PARTITIONING",
      messageParameters = Map("clause" -> clause),
      ctx)
  }

  def emptyQuantifiedPatternError(ctx: ParserRuleContext): Throwable = {
    new ParseException(errorClass = "INVALID_SQL_SYNTAX.EMPTY_QUANTIFIED_PATTERN", ctx)
  }

  def invalidWindowFrameBoundError(ctx: ParserRuleContext): Throwable = {
    new ParseException(errorClass = "INVALID_SQL_SYNTAX.INVALID_WINDOW_FRAME_BOUND", ctx)
  }

  def emptyRefreshResourcePathError(ctx: ParserRuleContext): Throwable = {
    new ParseException(errorClass = "INVALID_SQL_SYNTAX.EMPTY_REFRESH_RESOURCE_PATH", ctx)
  }

  def invalidRefreshResourcePathError(ctx: ParserRuleContext): Throwable = {
    new ParseException(errorClass = "INVALID_SQL_SYNTAX.INVALID_REFRESH_RESOURCE_PATH", ctx)
  }

  def invalidEscapeStringError(invalidEscape: String, ctx: PredicateContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_ESC",
      messageParameters = Map("invalidEscape" -> toSQLValue(invalidEscape)),
      ctx)
  }

  def trimOptionUnsupportedError(trimOption: Int, ctx: TrimContext): Throwable = {
    SparkException.internalError(s"Unexpected TRIM option token type: $trimOption.")
  }

  def functionNameUnsupportedError(functionName: String, ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_SQL_SYNTAX.UNSUPPORTED_FUNC_NAME",
      messageParameters = Map("funcName" -> toSQLId(functionName)),
      ctx)
  }

  def cannotParseValueTypeError(
      valueType: String,
      value: String,
      ctx: TypeConstructorContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_TYPED_LITERAL",
      messageParameters = Map("valueType" -> toSQLType(valueType), "value" -> toSQLValue(value)),
      ctx)
  }

  def timestampLiteralPrecisionExceedsMaxError(
      value: String,
      ctx: TypeConstructorContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_TIMESTAMP_LITERAL_PRECISION",
      messageParameters = Map("value" -> toSQLValue(value)),
      ctx)
  }

  def timeLiteralPrecisionExceedsMaxError(
      value: String,
      ctx: TypeConstructorContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_TIME_LITERAL_PRECISION",
      messageParameters = Map("value" -> toSQLValue(value)),
      ctx)
  }

  def literalValueTypeUnsupportedError(
      unsupportedType: String,
      supportedTypes: Seq[String],
      ctx: TypeConstructorContext): Throwable = {
    new ParseException(
      errorClass = "UNSUPPORTED_TYPED_LITERAL",
      messageParameters = Map(
        "unsupportedType" -> toSQLType(unsupportedType),
        "supportedTypes" -> supportedTypes.map(toSQLType).mkString(", ")),
      ctx)
  }

  def invalidNumericLiteralRangeError(
      rawStrippedQualifier: String,
      minValue: BigDecimal,
      maxValue: BigDecimal,
      typeName: String,
      ctx: NumberContext): Throwable =
    invalidNumericLiteralRangeError(
      rawStrippedQualifier,
      minValue,
      maxValue,
      typeName,
      ctx: ParserRuleContext)

  def invalidNumericLiteralRangeError(
      rawStrippedQualifier: String,
      minValue: BigDecimal,
      maxValue: BigDecimal,
      typeName: String,
      ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_NUMERIC_LITERAL_RANGE",
      messageParameters = Map(
        "rawStrippedQualifier" -> rawStrippedQualifier,
        "minValue" -> minValue.toString(),
        "maxValue" -> maxValue.toString(),
        "typeName" -> typeName),
      ctx)
  }

  def fromToIntervalWithOtherUnitsError(ctx: ParserRuleContext): Throwable = {
    new ParseException(errorClass = "INVALID_SQL_SYNTAX.FROM_TO_INTERVAL_WITH_OTHER_UNITS", ctx)
  }

  def invalidIntervalFormError(value: String, ctx: MultiUnitsIntervalContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_INTERVAL_FORMAT.NON_NUMERIC_MULTI_UNIT_VALUE",
      messageParameters = Map("input" -> value),
      ctx)
  }

  def invalidFromToUnitValueError(ctx: IntervalValueContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_INTERVAL_FORMAT.FROM_TO_VALUE_NOT_STRING",
      messageParameters = Map("input" -> ctx.getText),
      ctx)
  }

  def fromToIntervalUnsupportedError(
      from: String,
      to: String,
      ctx: ParserRuleContext): Throwable = {
    val intervalInput = ctx.getText()
    val pattern = "'([^']*)'".r
    val input = pattern.findFirstMatchIn(intervalInput) match {
      case Some(m) => m.group(1)
      case None => ""
    }

    new ParseException(
      errorClass = "INVALID_INTERVAL_FORMAT.UNSUPPORTED_FROM_TO_EXPRESSION",
      messageParameters = Map("input" -> input, "from" -> from, "to" -> to),
      ctx)
  }

  def mixedIntervalUnitsError(input: String, ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_INTERVAL_FORMAT.MIXED_YEAR_MONTH_AND_DAY_TIME_FIELDS",
      messageParameters = Map("input" -> input),
      ctx)
  }

  def dataTypeUnsupportedError(dataType: String, ctx: PrimitiveDataTypeContext): Throwable = {
    new ParseException(
      errorClass = "UNSUPPORTED_DATATYPE",
      messageParameters = Map("typeName" -> toSQLType(dataType)),
      ctx)
  }

  def unsupportedUuidTypeError(ctx: PrimitiveDataTypeContext): Throwable = {
    new ParseException(errorClass = "UNSUPPORTED_UUID_TYPE", messageParameters = Map.empty, ctx)
  }

  def charVarcharTypeMissingLengthError(
      dataType: String,
      ctx: PrimitiveDataTypeContext): Throwable = {
    new ParseException(
      errorClass = "DATATYPE_MISSING_SIZE",
      messageParameters = Map("type" -> toSQLType(dataType)),
      ctx)
  }

  def nestedTypeMissingElementTypeError(
      dataType: String,
      ctx: ComplexDataTypeContext): Throwable = {
    dataType.toUpperCase(Locale.ROOT) match {
      case "ARRAY" =>
        new ParseException(
          errorClass = "INCOMPLETE_TYPE_DEFINITION.ARRAY",
          messageParameters = Map("elementType" -> "<INT>"),
          ctx)
      case "STRUCT" =>
        new ParseException(
          errorClass = "INCOMPLETE_TYPE_DEFINITION.STRUCT",
          messageParameters = Map.empty,
          ctx)
      case "MAP" =>
        new ParseException(
          errorClass = "INCOMPLETE_TYPE_DEFINITION.MAP",
          messageParameters = Map.empty,
          ctx)
    }
  }

  def partitionTransformNotExpectedError(
      name: String,
      expr: String,
      ctx: ApplyTransformContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_SQL_SYNTAX.INVALID_COLUMN_REFERENCE",
      messageParameters = Map("transform" -> toSQLId(name), "expr" -> expr),
      ctx)
  }

  def wrongNumberArgumentsForTransformError(
      name: String,
      actualNum: Int,
      ctx: ApplyTransformContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_SQL_SYNTAX.TRANSFORM_WRONG_NUM_ARGS",
      messageParameters = Map(
        "transform" -> toSQLId(name),
        "expectedNum" -> "1",
        "actualNum" -> actualNum.toString),
      ctx)
  }

  def invalidBucketsNumberError(describe: String, ctx: ApplyTransformContext): Throwable = {
    new ParseException(
      errorClass = "_LEGACY_ERROR_TEMP_0031",
      messageParameters = Map("describe" -> describe),
      ctx)
  }

  def cannotCleanReservedNamespacePropertyError(
      property: String,
      ctx: ParserRuleContext,
      msg: String): Throwable = {
    new ParseException(
      errorClass = "UNSUPPORTED_FEATURE.SET_NAMESPACE_PROPERTY",
      messageParameters = Map("property" -> property, "msg" -> msg),
      ctx)
  }

  def propertiesAndDbPropertiesBothSpecifiedError(ctx: CreateNamespaceContext): Throwable = {
    new ParseException(
      errorClass = "UNSUPPORTED_FEATURE.SET_PROPERTIES_AND_DBPROPERTIES",
      messageParameters = Map.empty,
      ctx)
  }

  def cannotCleanReservedTablePropertyError(
      property: String,
      ctx: ParserRuleContext,
      msg: String): Throwable = {
    new ParseException(
      errorClass = "UNSUPPORTED_FEATURE.SET_TABLE_PROPERTY",
      messageParameters = Map("property" -> property, "msg" -> msg),
      ctx)
  }

  def duplicatedTablePathsFoundError(
      pathOne: String,
      pathTwo: String,
      ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "DUPLICATE_TABLE_PATH",
      messageParameters = Map("pathOne" -> pathOne, "pathTwo" -> pathTwo),
      ctx)
  }

  def storedAsAndStoredByBothSpecifiedError(): Throwable = {
    SparkException.internalError("Expected either STORED AS or STORED BY, not both.")
  }

  def changeColumnRenameUnsupportedError(ctx: StatementContext): Throwable = {
    new ParseException(errorClass = "UNSUPPORTED_CHANGE_COLUMN.RENAME", ctx)
  }

  def changeColumnNotNullUnsupportedError(ctx: StatementContext): Throwable = {
    new ParseException(errorClass = "UNSUPPORTED_CHANGE_COLUMN.NOT_NULL", ctx)
  }

  def replaceColumnsNestedColumnUnsupportedError(
      columnName: Seq[String],
      ctx: StatementContext): Throwable = {
    new ParseException(
      errorClass = "UNSUPPORTED_REPLACE_COLUMNS.NESTED_COLUMN",
      messageParameters = Map("columnName" -> toSQLId(columnName)),
      ctx)
  }

  def replaceColumnsNotNullUnsupportedError(ctx: StatementContext): Throwable = {
    new ParseException(errorClass = "UNSUPPORTED_REPLACE_COLUMNS.NOT_NULL", ctx)
  }

  def replaceColumnsColumnPositionUnsupportedError(ctx: StatementContext): Throwable = {
    new ParseException(errorClass = "UNSUPPORTED_REPLACE_COLUMNS.COLUMN_POSITION", ctx)
  }

  def operationNotAllowedError(message: String, ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "_LEGACY_ERROR_TEMP_0035",
      messageParameters = Map("message" -> message),
      ctx)
  }

  def tableSampleBucketOnRepeatableError(ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "UNSUPPORTED_FEATURE.TABLESAMPLE_BUCKET_ON_REPEATABLE",
      messageParameters = Map.empty,
      ctx)
  }

  def tableSampleSystemRepeatableError(ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "UNSUPPORTED_FEATURE.TABLESAMPLE_SYSTEM_REPEATABLE",
      messageParameters = Map.empty,
      ctx)
  }

  def tableSampleSystemSampleMethodError(
      sampleMethod: String,
      ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "UNSUPPORTED_FEATURE.TABLESAMPLE_SYSTEM_SAMPLE_METHOD",
      messageParameters = Map("sampleMethod" -> sampleMethod),
      ctx)
  }

  def invalidStatementError(operation: String, ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_STATEMENT_OR_CLAUSE",
      messageParameters = Map("operation" -> toSQLStmt(operation)),
      ctx)
  }

  def descColumnForPartitionUnsupportedError(ctx: DescribeRelationContext): Throwable = {
    new ParseException(
      errorClass = "UNSUPPORTED_FEATURE.DESC_TABLE_COLUMN_PARTITION",
      messageParameters = Map.empty,
      ctx)
  }

  def computeStatisticsNotExpectedError(ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_SQL_SYNTAX.ANALYZE_TABLE_UNEXPECTED_NOSCAN",
      messageParameters = Map("ctx" -> toSQLStmt(ctx.getText)),
      ctx)
  }

  def addCatalogInCacheTableAsSelectNotAllowedError(
      nameParts: Seq[String],
      ctx: CacheTableContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_SQL_SYNTAX.MULTI_PART_NAME",
      messageParameters =
        Map("statement" -> toSQLStmt("CACHE TABLE ... AS SELECT"), "name" -> toSQLId(nameParts)),
      ctx)
  }

  def showFunctionsUnsupportedError(identifier: String, ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_SQL_SYNTAX.SHOW_FUNCTIONS_INVALID_SCOPE",
      messageParameters = Map("scope" -> toSQLId(identifier)),
      ctx)
  }

  def showFunctionsInvalidPatternError(pattern: String, ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_SQL_SYNTAX.SHOW_FUNCTIONS_INVALID_PATTERN",
      messageParameters = Map("pattern" -> toSQLId(pattern)),
      ctx)
  }

  def duplicateCteDefinitionNamesError(duplicateNames: String, ctx: CtesContext): Throwable = {
    new ParseException(
      errorClass = "DUPLICATED_CTE_NAMES",
      messageParameters = Map("duplicateNames" -> duplicateNames),
      ctx)
  }

  def sqlStatementUnsupportedError(sqlText: String, position: Origin): Throwable = {
    new ParseException(
      command = Option(sqlText),
      start = position,
      errorClass = "INVALID_SQL_SYNTAX.UNSUPPORTED_SQL_STATEMENT",
      messageParameters = Map("sqlText" -> sqlText))
  }

  def invalidIdentifierError(ident: String, ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_IDENTIFIER",
      messageParameters = Map("ident" -> ident),
      ctx)
  }

  def duplicateClausesError(clauseName: String, ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "DUPLICATE_CLAUSES",
      messageParameters = Map("clauseName" -> clauseName),
      ctx)
  }

  def duplicateKeysError(key: String, ctx: ParserRuleContext): Throwable = {
    // Found duplicate keys '$key'
    new ParseException(
      errorClass = "DUPLICATE_KEY",
      messageParameters = Map("keyColumn" -> toSQLId(key)),
      ctx)
  }

  def unexpectedFormatForSetConfigurationError(ctx: ParserRuleContext): Throwable = {
    new ParseException(errorClass = "INVALID_SET_SYNTAX", ctx)
  }

  def invalidPropertyKeyForSetQuotedConfigurationError(
      keyCandidate: String,
      valueStr: String,
      ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_PROPERTY_KEY",
      messageParameters = Map("key" -> toSQLConf(keyCandidate), "value" -> toSQLConf(valueStr)),
      ctx)
  }

  def invalidPropertyValueForSetQuotedConfigurationError(
      valueCandidate: String,
      keyStr: String,
      ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_PROPERTY_VALUE",
      messageParameters = Map("value" -> toSQLConf(valueCandidate), "key" -> toSQLConf(keyStr)),
      ctx)
  }

  def unexpectedFormatForResetConfigurationError(ctx: ResetConfigurationContext): Throwable = {
    new ParseException(errorClass = "INVALID_RESET_COMMAND_FORMAT", ctx)
  }

  def intervalValueOutOfRangeError(input: String, ctx: IntervalContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_INTERVAL_FORMAT.TIMEZONE_INTERVAL_OUT_OF_RANGE",
      messageParameters = Map("input" -> input),
      ctx)
  }

  def invalidTimeZoneDisplacementValueError(ctx: SetTimeZoneContext): Throwable = {
    new ParseException(errorClass = "INVALID_SQL_SYNTAX.SET_TIME_ZONE_INVALID_VALUE", ctx)
  }

  def createTempTableNotSpecifyProviderError(ctx: CreateTableContext): Throwable = {
    new ParseException(errorClass = "INVALID_SQL_SYNTAX.CREATE_TEMP_TABLE_WITHOUT_PROVIDER", ctx)
  }

  def rowFormatNotUsedWithStoredAsError(ctx: CreateTableLikeContext): Throwable = {
    new ParseException(errorClass = "INVALID_SQL_SYNTAX.ROW_FORMAT_SERDE_WITHOUT_STORED_AS", ctx)
  }

  def useDefinedRecordReaderOrWriterClassesError(ctx: ParserRuleContext): Throwable = {
    new ParseException(errorClass = "UNSUPPORTED_FEATURE.TRANSFORM_RECORD_READER_WRITER", ctx)
  }

  def directoryPathAndOptionsPathBothSpecifiedError(ctx: InsertOverwriteDirContext): Throwable = {
    new ParseException(errorClass = "INSERT_OVERWRITE_DIRECTORY_PATH.BOTH_SPECIFIED", ctx)
  }

  def directoryPathMissingError(ctx: InsertOverwriteDirContext): Throwable = {
    new ParseException(errorClass = "INSERT_OVERWRITE_DIRECTORY_PATH.MISSING", ctx)
  }

  def unsupportedLocalFileSchemeError(
      ctx: InsertOverwriteDirContext,
      actualSchema: String): Throwable = {
    new ParseException(
      errorClass = "LOCAL_MUST_WITH_SCHEMA_FILE",
      messageParameters = Map("actualSchema" -> actualSchema),
      ctx)
  }

  def invalidGroupingSetError(element: String, ctx: GroupingAnalyticsContext): Throwable = {
    new ParseException(
      errorClass = "UNSUPPORTED_FEATURE.EMPTY_GROUPING_SET_IN_CUBE_OR_ROLLUP",
      messageParameters = Map("element" -> element),
      ctx)
  }

  def identityColumnUnsupportedDataType(
      ctx: IdentityColumnContext,
      dataType: String): Throwable = {
    new ParseException("IDENTITY_COLUMNS_UNSUPPORTED_DATA_TYPE", Map("dataType" -> dataType), ctx)
  }

  def identityColumnIllegalStep(ctx: IdentityColSpecContext): Throwable = {
    new ParseException("IDENTITY_COLUMNS_ILLEGAL_STEP", Map.empty, ctx)
  }

  def identityColumnDuplicatedSequenceGeneratorOption(
      ctx: IdentityColSpecContext,
      sequenceGeneratorOption: String): Throwable = {
    new ParseException(
      "IDENTITY_COLUMNS_DUPLICATED_SEQUENCE_GENERATOR_OPTION",
      Map("sequenceGeneratorOption" -> sequenceGeneratorOption),
      ctx)
  }

  def createViewWithBothIfNotExistsAndReplaceError(
      viewName: String,
      ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "CREATE_VIEW_WITH_IF_NOT_EXISTS_AND_REPLACE",
      messageParameters = Map("viewName" -> viewName),
      ctx)
  }

  def temporaryViewWithSchemaBindingMode(ctx: StatementContext): Throwable = {
    new ParseException(
      errorClass = "UNSUPPORTED_FEATURE.TEMPORARY_VIEW_WITH_SCHEMA_BINDING_MODE",
      messageParameters = Map.empty,
      ctx)
  }

  def parameterMarkerNotAllowed(statement: String, origin: Origin): Throwable = {
    new ParseException(
      command = origin.sqlText,
      start = origin,
      errorClass = "UNSUPPORTED_FEATURE.PARAMETER_MARKER_IN_UNEXPECTED_STATEMENT",
      messageParameters = Map("statement" -> statement))
  }

  def defineTempViewWithIfNotExistsError(ctx: CreateViewContext): Throwable = {
    new ParseException(errorClass = "INVALID_SQL_SYNTAX.CREATE_TEMP_VIEW_WITH_IF_NOT_EXISTS", ctx)
  }

  def notAllowedToAddDBPrefixForTempViewError(
      nameParts: Seq[String],
      ctx: CreateViewContext): Throwable = {
    new ParseException(
      errorClass = "TEMP_VIEW_NAME_TOO_MANY_NAME_PARTS",
      messageParameters = Map("actualName" -> toSQLId(nameParts)),
      ctx)
  }

  def createFuncWithBothIfNotExistsAndReplaceError(ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_SQL_SYNTAX.CREATE_ROUTINE_WITH_IF_NOT_EXISTS_AND_REPLACE",
      ctx)
  }

  def createTempTableUsingProviderError(ctx: CreateTableContext): Throwable = {
    new ParseException(errorClass = "INVALID_SQL_SYNTAX.CREATE_TEMP_TABLE_USING_PROVIDER", ctx)
  }

  def createFuncWithGeneratedColumnsError(ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_SQL_SYNTAX.CREATE_FUNC_WITH_GENERATED_COLUMNS_AS_PARAMETERS",
      ctx)
  }

  def createFuncWithConstraintError(ctx: ParserRuleContext): Throwable = {
    new ParseException(errorClass = "INVALID_SQL_SYNTAX.CREATE_FUNC_WITH_COLUMN_CONSTRAINTS", ctx)
  }

  def defineTempFuncWithIfNotExistsError(ctx: ParserRuleContext): Throwable = {
    new ParseException(errorClass = "INVALID_SQL_SYNTAX.CREATE_TEMP_FUNC_WITH_IF_NOT_EXISTS", ctx)
  }

  def invalidTempObjQualifierError(
      objectType: String,
      objectName: String,
      qualifier: String,
      ctx: ParserRuleContext): Throwable = {
    new ParseException(
      "INVALID_TEMP_OBJ_QUALIFIER",
      Map(
        "objectType" -> objectType,
        "objectName" -> toSQLId(objectName),
        "qualifier" -> toSQLId(qualifier)),
      ctx)
  }

  def unsupportedFunctionNameError(funcName: Seq[String], ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_SQL_SYNTAX.MULTI_PART_NAME",
      messageParameters =
        Map("statement" -> toSQLStmt("CREATE TEMPORARY FUNCTION"), "name" -> toSQLId(funcName)),
      ctx)
  }

  def specifyingDBInCreateTempFuncError(
      databaseName: String,
      ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_SQL_SYNTAX.CREATE_TEMP_FUNC_WITH_DATABASE",
      messageParameters = Map("database" -> toSQLId(databaseName)),
      ctx)
  }

  def invalidTableValuedFunctionNameError(
      name: Seq[String],
      ctx: TableValuedFunctionContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_SQL_SYNTAX.INVALID_TABLE_VALUED_FUNC_NAME",
      messageParameters = Map("funcName" -> toSQLId(name)),
      ctx)
  }

  def castModifierWithoutObjectError(
      modifier: String,
      targetType: DataType,
      ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_SQL_SYNTAX.CAST_MODIFIER_WITHOUT_OBJECT",
      messageParameters = Map("modifier" -> modifier, "targetType" -> toSQLType(targetType)),
      ctx)
  }

  def unclosedBracketedCommentError(command: String, start: Origin, stop: Origin): Throwable = {
    new ParseException(
      command = Some(command),
      start = start,
      errorClass = "UNCLOSED_BRACKETED_COMMENT",
      messageParameters = Map.empty)
  }

  def timeTravelTimestampReferencesColumnsError(ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.COLUMN_REFERENCE",
      messageParameters = Map("expr" -> quoteByDefault(SparkParserUtils.source(ctx))),
      ctx)
  }

  def invalidAtSyntaxTimestamp(
      timestamp: String,
      format: String,
      ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_TIME_TRAVEL_TIMESTAMP_FORMAT",
      messageParameters = Map("timestamp" -> timestamp, "format" -> format),
      ctx)
  }

  def multipleTimeTravelSpec(ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "MULTIPLE_TIME_TRAVEL_SPEC",
      messageParameters = Map.empty,
      ctx)
  }

  def timeTravelAtSyntaxDisabled(configKey: String, ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "UNSUPPORTED_FEATURE.TIME_TRAVEL_AT_SYNTAX",
      messageParameters = Map("config" -> toSQLConf(configKey)),
      ctx)
  }

  def invalidNameForDropTempFunc(name: Seq[String], ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_SQL_SYNTAX.MULTI_PART_NAME",
      messageParameters =
        Map("statement" -> toSQLStmt("DROP TEMPORARY FUNCTION"), "name" -> toSQLId(name)),
      ctx)
  }

  def defaultColumnNotImplementedYetError(ctx: ParserRuleContext): Throwable = {
    new ParseException(errorClass = "UNSUPPORTED_DEFAULT_VALUE.WITHOUT_SUGGESTION", ctx)
  }

  def defaultColumnNotEnabledError(ctx: ParserRuleContext): Throwable = {
    new ParseException(errorClass = "UNSUPPORTED_DEFAULT_VALUE.WITH_SUGGESTION", ctx)
  }

  def defaultColumnReferencesNotAllowedInPartitionSpec(ctx: ParserRuleContext): Throwable = {
    new ParseException(errorClass = "REF_DEFAULT_VALUE_IS_NOT_ALLOWED_IN_PARTITION", ctx)
  }

  def duplicateArgumentNamesError(arguments: Seq[String], ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "EXEC_IMMEDIATE_DUPLICATE_ARGUMENT_ALIASES",
      messageParameters = Map("aliases" -> arguments.map(toSQLId).mkString(", ")),
      ctx)
  }

  def duplicateTableColumnDescriptor(
      ctx: ParserRuleContext,
      columnName: String,
      optionName: String,
      isCreate: Boolean = true,
      alterType: String = "ADD"): Throwable = {
    val errorClass =
      if (isCreate) {
        "CREATE_TABLE_COLUMN_DESCRIPTOR_DUPLICATE"
      } else {
        "ALTER_TABLE_COLUMN_DESCRIPTOR_DUPLICATE"
      }
    val alterTypeMap: Map[String, String] =
      if (isCreate) {
        Map.empty
      } else {
        Map("type" -> alterType)
      }
    new ParseException(
      errorClass = errorClass,
      messageParameters =
        alterTypeMap ++ Map("columnName" -> columnName, "optionName" -> optionName),
      ctx)
  }

  def missingClausesForOperation(
      ctx: ParserRuleContext,
      clauses: String,
      operation: String): Throwable =
    new ParseException(
      errorClass = "MISSING_CLAUSES_FOR_OPERATION",
      messageParameters = Map("clauses" -> clauses, "operation" -> operation),
      ctx)

  def invalidDatetimeUnitError(
      ctx: ParserRuleContext,
      functionName: String,
      invalidValue: String): Throwable = {
    new ParseException(
      errorClass = "INVALID_PARAMETER_VALUE.DATETIME_UNIT",
      messageParameters = Map(
        "functionName" -> toSQLId(functionName),
        "parameter" -> toSQLId("unit"),
        "invalidValue" -> invalidValue),
      ctx)
  }

  def invalidTableFunctionIdentifierArgumentMissingParentheses(
      ctx: ParserRuleContext,
      argumentName: String): Throwable = {
    new ParseException(
      errorClass =
        "INVALID_SQL_SYNTAX.INVALID_TABLE_FUNCTION_IDENTIFIER_ARGUMENT_MISSING_PARENTHESES",
      messageParameters = Map("argumentName" -> toSQLId(argumentName)),
      ctx)
  }

  def clusterByWithPartitionedBy(ctx: ParserRuleContext): Throwable = {
    new ParseException(errorClass = "SPECIFY_CLUSTER_BY_WITH_PARTITIONED_BY_IS_NOT_ALLOWED", ctx)
  }

  def clusterByWithBucketing(ctx: ParserRuleContext): Throwable = {
    new ParseException(errorClass = "SPECIFY_CLUSTER_BY_WITH_BUCKETING_IS_NOT_ALLOWED", ctx)
  }

  def clusterByWithDistributedByPartition(ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "SPECIFY_CLUSTER_BY_WITH_DISTRIBUTED_BY_PARTITION_IS_NOT_ALLOWED",
      ctx)
  }

  def distributedByPartitionWithoutPartitioningError(ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "SPECIFY_DISTRIBUTED_BY_PARTITION_WITHOUT_PARTITIONING_IS_NOT_ALLOWED",
      ctx)
  }

  def invalidConstraintCharacteristics(
      ctx: ParserRuleContext,
      characteristics: String): Throwable = {
    new ParseException(
      errorClass = "INVALID_CONSTRAINT_CHARACTERISTICS",
      messageParameters = Map("characteristics" -> characteristics),
      ctx)
  }

  def multiplePrimaryKeysError(ctx: ParserRuleContext, columns: String): Throwable = {
    new ParseException(
      errorClass = "MULTIPLE_PRIMARY_KEYS",
      messageParameters = Map("columns" -> columns),
      ctx)
  }

  def emptyInPredicateError(ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "INVALID_SQL_SYNTAX.EMPTY_IN_PREDICATE",
      messageParameters = Map.empty,
      ctx)
  }

  /**
   * Throws an internal error for unexpected parameter markers found during AST building. This
   * should be unreachable in normal operation due to grammar-level blocking.
   *
   * @param ctx
   *   The parser context containing the parameter marker
   * @throws ParseException
   *   Always throws this exception
   */
  def unexpectedUseOfParameterMarker(ctx: ParserRuleContext): Nothing = {
    throw new ParseException(
      errorClass = "UNEXPECTED_USE_OF_PARAMETER_MARKER",
      messageParameters = Map("parameterMarker" -> ctx.getText),
      ctx = ctx)
  }

  def optionalReferenceInDmlNotSupportedError(
      statement: String,
      ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "OPTIONAL_REFERENCE_NOT_SUPPORTED.IN_DML",
      messageParameters = Map("context" -> toSQLStmt(statement)),
      ctx)
  }

  def optionalReferenceInDdlNotSupportedError(
      clause: String,
      ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "OPTIONAL_REFERENCE_NOT_SUPPORTED.IN_DDL",
      messageParameters = Map("context" -> toSQLStmt(clause)),
      ctx)
  }

  def optionalReferenceInPartitionSpecNotSupportedError(ctx: ParserRuleContext): Throwable = {
    new ParseException(
      errorClass = "OPTIONAL_REFERENCE_NOT_SUPPORTED.IN_PARTITION_SPEC",
      messageParameters = Map("context" -> toSQLStmt("PARTITION")),
      ctx)
  }

  /**
   * The syntax error for the `?` optional-reference marker `marker` of the reference `ctx` where
   * the grammar accepts the marker but it has no meaning, e.g. after a regular expression that
   * selects columns. Like the syntax error that the parser raises for any other unexpected token,
   * it points at the token.
   */
  def unexpectedOptionalReferenceMarkerError(ctx: ParserRuleContext, marker: Token): Throwable = {
    new ParseException(
      command = Option(SparkParserUtils.command(ctx)),
      start = SparkParserUtils.position(marker),
      errorClass = "PARSE_SYNTAX_ERROR",
      messageParameters = Map("error" -> "'?'", "hint" -> ""),
      queryContext = Array.empty)
  }

  /**
   * Returns an exception for a cursor reference that has more than one qualifier. Valid: cursor
   * or label.cursor Invalid: a.b.cursor
   *
   * @param cursorName
   *   The fully qualified cursor name with multiple qualifiers
   * @return
   *   A ParseException to be thrown by the caller
   */
  def cursorInvalidQualifierError(cursorName: String): Throwable = {
    new ParseException(
      errorClass = "CURSOR_REFERENCE_INVALID_QUALIFIER",
      messageParameters = Map("cursorName" -> toSQLId(cursorName)),
      ctx = null)
  }
}
