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

package org.apache.spark.sql.catalyst.catalog

import scala.collection.mutable

import org.json4s.JsonAST.{JArray, JString}
import org.json4s.jackson.JsonMethods.{compact, render}

import org.apache.spark.SparkException
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.catalog.UserDefinedFunction._
import org.apache.spark.sql.catalyst.expressions.{Cast, Expression, ExpressionInfo, ScalarSubquery}
import org.apache.spark.sql.catalyst.expressions.objects.AssertNestedNotNull
import org.apache.spark.sql.catalyst.parser.ParserInterface
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, OneRowRelation, Project}
import org.apache.spark.sql.catalyst.util.StoredSqlText
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataType, ExplicitUTF8BinaryStringType, StructType}

/**
 * Represent a SQL function.
 *
 * @param name qualified name of the SQL function
 * @param inputParam function input parameters
 * @param returnType function return type
 * @param exprText function body as an expression
 * @param queryText function body as a query
 * @param comment function comment
 * @param collation function default collation
 * @param deterministic whether the function is deterministic
 * @param containsSQL whether the function has data access routine to be CONTAINS SQL
 * @param isTableFunc whether the function is a table function
 * @param properties additional properties to be serialized for the SQL function
 * @param owner owner of the function
 * @param createTimeMs function creation time in milliseconds
 */
case class SQLFunction(
    name: FunctionIdentifier,
    inputParam: Option[StructType],
    returnType: Either[DataType, StructType],
    exprText: Option[String],
    queryText: Option[String],
    comment: Option[String],
    collation: Option[String],
    deterministic: Option[Boolean],
    containsSQL: Option[Boolean],
    isTableFunc: Boolean,
    properties: Map[String, String],
    owner: Option[String] = None,
    createTimeMs: Long = System.currentTimeMillis) extends UserDefinedFunction {

  assert(exprText.nonEmpty || queryText.nonEmpty,
    "SQL function '" + name + "' is missing function body. " +
    "Either exprText or queryText must be defined. " +
    "Found: exprText=" + exprText + ", queryText=" + queryText + ".")
  assert((isTableFunc && returnType.isRight) || (!isTableFunc && returnType.isLeft),
    "SQL function '" + name + "' has mismatched function type and return type. " +
    "isTableFunc=" + isTableFunc + ", returnType.isRight=" + returnType.isRight + ", " +
    "returnType.isLeft=" + returnType.isLeft + ". " +
    "Table functions require Right[StructType] and scalar functions require Left[DataType].")

  import SQLFunction._

  override val language: RoutineLanguage = LanguageSQL

  /**
   * Optionally get the function body as an expression or query using the given parser.
   */
  def getExpressionAndQuery(
      parser: ParserInterface,
      isTableFunc: Boolean): (Option[Expression], Option[LogicalPlan]) = {
    // The RETURN clause of the CREATE FUNCTION statement looks like this in the parser:
    // RETURN (query | expression)
    // If the 'query' matches and parses as a SELECT clause of one item with no FROM clause, and
    // this is a scalar function, we skip a level of subquery expression wrapping by using the
    // referenced expression directly.
    val parsedExpression = exprText.map(parser.parseExpression)
    val parsedQuery = queryText.map(parser.parsePlan)
    (parsedExpression, parsedQuery) match {
      case (None, Some(Project(expr :: Nil, _: OneRowRelation)))
        if !isTableFunc =>
        (Some(expr), None)
      case (Some(ScalarSubquery(Project(expr :: Nil, _: OneRowRelation), _, _, _, _, _, _)), None)
        if !isTableFunc =>
        (Some(expr), None)
      case (_, _) =>
        (parsedExpression, parsedQuery)
    }
  }

  /** Get scalar function return data type. */
  def getScalarFuncReturnType: DataType = returnType match {
    case Left(dataType) => dataType
    case Right(_) =>
      throw SparkException.internalError(
        "This function is a table function, not a scalar function.")
  }

  /** Get table function return columns. */
  def getTableFuncReturnCols: StructType = returnType match {
    case Left(_) =>
      throw SparkException.internalError(
        "This function is a scalar function, not a table function.")
    case Right(columns) => columns
  }

  /**
   * Convert the SQL function to a [[CatalogFunction]].
   */
  def toCatalogFunction: CatalogFunction = {
    // Persist function metadata (owner, createTime) alongside the SQL function
    // body so the values survive a session restart and can be rendered by
    // DESCRIBE FUNCTION EXTENDED.
    val props = sqlFunctionToProps ++ functionMetadataToProps ++ properties
    CatalogFunction(
      identifier = name,
      className = SQL_FUNCTION_PREFIX,
      resources = propertiesToFunctionResources(props, name))
  }

  /**
   * Convert the SQL function to an [[ExpressionInfo]].
   */
  def toExpressionInfo: ExpressionInfo = {
    val props = sqlFunctionToProps ++ functionMetadataToProps ++ properties
    val usage = mapper.writeValueAsString(props)
    new ExpressionInfo(
      SQL_FUNCTION_PREFIX,
      name.database.orNull,
      name.funcName,
      usage,
      "",
      "",
      "",
      "",
      "",
      "",
      "sql_udf")
  }

  /**
   * Convert the SQL function fields into properties.
   */
  private def sqlFunctionToProps: Map[String, String] = {
    val props = new mutable.HashMap[String, String]
    val inputParamText = inputParam.map(ExplicitUTF8BinaryStringType.transform(_)
      .asInstanceOf[StructType].fields.map(_.toDDL).mkString(", "))
    inputParamText.foreach(props.put(INPUT_PARAM, _))
    val returnTypeText = returnType match {
      case Left(dataType) => ExplicitUTF8BinaryStringType.transform(dataType).sql
      case Right(columns) =>
        ExplicitUTF8BinaryStringType.transform(columns).asInstanceOf[StructType].toDDL
    }
    props.put(RETURN_TYPE, returnTypeText)
    exprText.foreach(props.put(EXPRESSION, _))
    queryText.foreach(props.put(QUERY, _))
    comment.foreach(props.put(COMMENT, _))
    collation.foreach(props.put(COLLATION, _))
    deterministic.foreach(d => props.put(DETERMINISTIC, d.toString))
    containsSQL.foreach(x => props.put(CONTAINS_SQL, x.toString))
    props.put(IS_TABLE_FUNC, isTableFunc.toString)
    props.toMap
  }

  private def functionMetadataToProps: Map[String, String] = {
    val props = new mutable.HashMap[String, String]
    owner.foreach(props.put(OWNER, _))
    props.put(CREATE_TIME, createTimeMs.toString)
    props.toMap
  }

  /** Frozen PATH string persisted when the function was created with SQL PATH enabled. */
  def functionStoredResolutionPath: Option[String] =
    properties.get(SQLFunction.FUNCTION_RESOLUTION_PATH)
}

object SQLFunction {

  val SCALAR = "SCALAR"
  val TABLE = "TABLE"

  /**
   * Persisted frozen PATH for SQL function bodies when created with [[SQLConf.PATH_ENABLED]].
   * Serialized as a JSON array of path entries (same format as
   * [[CatalogTable.VIEW_RESOLUTION_PATH]]).
   */
  val FUNCTION_RESOLUTION_PATH: String = "function.resolutionPath"

  private val SQL_FUNCTION_PREFIX = "sqlFunction."

  private val INPUT_PARAM: String = SQL_FUNCTION_PREFIX + "inputParam"
  private val RETURN_TYPE: String = SQL_FUNCTION_PREFIX + "returnType"
  private val EXPRESSION: String = SQL_FUNCTION_PREFIX + "expression"
  private val QUERY: String = SQL_FUNCTION_PREFIX + "query"
  private val COMMENT: String = SQL_FUNCTION_PREFIX + "comment"
  private val COLLATION: String = SQL_FUNCTION_PREFIX + "collation"
  private val DETERMINISTIC: String = SQL_FUNCTION_PREFIX + "deterministic"
  private val CONTAINS_SQL: String = SQL_FUNCTION_PREFIX + "containsSQL"
  private val IS_TABLE_FUNC: String = SQL_FUNCTION_PREFIX + "isTableFunc"
  private val OWNER: String = SQL_FUNCTION_PREFIX + "owner"
  private val CREATE_TIME: String = SQL_FUNCTION_PREFIX + "createTime"

  private val FUNCTION_CATALOG_AND_NAMESPACE = "catalogAndNamespace.numParts"
  private val FUNCTION_CATALOG_AND_NAMESPACE_PART_PREFIX = "catalogAndNamespace.part."

  private val FUNCTION_REFERRED_TEMP_VIEW_NAMES = "referredTempViewNames"
  private val FUNCTION_REFERRED_TEMP_FUNCTION_NAMES = "referredTempFunctionsNames"
  private val FUNCTION_REFERRED_TEMP_VARIABLE_NAMES = "referredTempVariableNames"

  /**
   * Convert a [[CatalogFunction]] into a SQL function.
   */
  def fromCatalogFunction(function: CatalogFunction, parser: ParserInterface): SQLFunction = {
    try {
      val parts = function.resources.collect { case FunctionResource(FileResource, uri) =>
        val index = uri.substring(0, INDEX_LENGTH).toInt
        val body = uri.substring(INDEX_LENGTH)
        index -> body
      }
      val blob = parts.sortBy(_._1).map(_._2).mkString
      val props = mapper.readValue(blob, classOf[Map[String, String]])
      fromProps(props, function.identifier, parser)
    } catch {
      // The function uses a type, such as OBJECT, for which the parser reports that it is disabled
      // in this session. The function is not corrupted.
      case e: SparkException if e.getCondition == "FEATURE_NOT_ENABLED" => throw e
      case e: Exception =>
        throw new AnalysisException(
          errorClass = "CORRUPTED_CATALOG_FUNCTION",
          messageParameters = Map(
            "identifier" -> s"${function.identifier}",
            "className" -> s"${function.className}"), cause = Some(e)
        )
    }
  }

  /**
   * Convert an [[ExpressionInfo]] into a SQL function.
   */
  def fromExpressionInfo(info: ExpressionInfo, parser: ParserInterface): SQLFunction = {
    try {
      val props = mapper.readValue(info.getUsage, classOf[Map[String, String]])
      fromProps(props, FunctionIdentifier(info.getName, Option(info.getDb)), parser)
    } catch {
      case e: SparkException if e.getCondition == "FEATURE_NOT_ENABLED" => throw e
      case e: Exception =>
        throw new AnalysisException(
          errorClass = "CORRUPTED_CATALOG_FUNCTION",
          messageParameters = Map(
            "identifier" -> s"${info.getDb}.${info.getName}",
            "className" -> s"${info.getClassName}"), cause = Some(e)
        )
    }
  }

  /**
   * Build a [[SQLFunction]] from a deserialized property map and a function identifier.
   * Shared by both [[fromCatalogFunction]] and [[fromExpressionInfo]] so all readers
   * stay in sync as new properties are added.
   *
   * `OWNER` is optional and defaults to `None` when missing; `CREATE_TIME` falls back
   * to the current wall-clock time so functions persisted before metadata was added
   * to the catalog payload still load.
   */
  private def fromProps(
      props: Map[String, String],
      identifier: FunctionIdentifier,
      parser: ParserInterface): SQLFunction = {
    val isTableFunc = props(IS_TABLE_FUNC).toBoolean
    val collation = props.get(COLLATION)
    val returnType = StoredSqlText.withStoredText {
      parseReturnTypeText(props(RETURN_TYPE), isTableFunc, parser, collation)
    }
    val inputParam = props.get(INPUT_PARAM).map { text =>
      StoredSqlText.withStoredText(parseRoutineParam(text, parser, collation))
    }
    SQLFunction(
      name = identifier,
      inputParam = inputParam,
      returnType = returnType.get,
      exprText = props.get(EXPRESSION),
      queryText = props.get(QUERY),
      comment = props.get(COMMENT),
      collation = collation,
      deterministic = props.get(DETERMINISTIC).map(_.toBoolean),
      containsSQL = props.get(CONTAINS_SQL).map(_.toBoolean),
      isTableFunc = isTableFunc,
      properties = props.filterNot(_._1.startsWith(SQL_FUNCTION_PREFIX)),
      owner = props.get(OWNER),
      createTimeMs = props.get(CREATE_TIME).map(_.toLong).getOrElse(System.currentTimeMillis))
  }

  def parseDefault(text: String, parser: ParserInterface): Expression = {
    parser.parseExpression(text)
  }

  /**
   * Binds a value to a parameter or a declared result. This is an assignment, not a user-written
   * cast: as for a variable, only an actual NULL in a nested field that is declared as NOT NULL
   * fails. The case sensitivity of `conf` decides whether the attribute names of an OBJECT match.
   *
   * A query can answer from the type of a parameter or a result without evaluating it, e.g.
   * `coalesce(s, named_struct('a', 1)).a IS NULL` if `a` is NOT NULL, and would then not run the
   * check. So in a call, the nested values are nullable if the cast of `child` to `target` fails
   * its type check in the cast's own eval mode. That is the case if the type of `child` allows a
   * NULL that `target` does not, and also for a cast that the rules of its eval mode say can
   * return a NULL there, such as STRING to INT in a function created with ANSI mode off. Other
   * calls keep the declared type, which the stored schema of a view or a streaming state can
   * depend on. This leaves one case in which such a query misses a NULL: a cast that returns NULL
   * for a value that is not NULL, although the ANSI rules accept it for a NOT NULL field, such as
   * STRING to INTERVAL.
   *
   * @param name the name of the parameter, function or result column, shown in the error
   * @param isCall whether this is for a call, not for the validation of the function by CREATE
   */
  private[sql] def bindValue(
      child: Expression,
      name: String,
      target: DataType,
      conf: SQLConf = SQLConf.get,
      isCall: Boolean = true): Expression = {
    val nestedNullable = if (isCall) None else Some(false)
    AssertNestedNotNull.assign(target, Seq(name), nestedNullable) { nullableTarget =>
      Cast.tagAssignment(Cast(child, nullableTarget), Cast.BY_VARIABLE_ASSIGNMENT, conf)
    }
  }

  /**
   * Pads `arguments` with the trailing parameters' declared defaults so the result aligns
   * one-to-one with `param`'s fields, parsing each default and casting it to the parameter type.
   * A missing parameter without a default raises [[QueryCompilationErrors.wrongNumArgsError]].
   */
  def padArgumentsWithDefaults(
      arguments: Seq[Expression],
      param: StructType,
      functionName: String,
      parser: ParserInterface): Seq[Expression] = {
    arguments ++ param.takeRight(param.size - arguments.size).map { field =>
      field.getDefault() match {
        case Some(default) =>
          bindValue(parseDefault(default, parser), field.name, field.dataType)
        case None =>
          throw QueryCompilationErrors.wrongNumArgsError(
            functionName, param.size.toString, arguments.size)
      }
    }
  }

  /**
   * This method returns an optional DataType indicating, when present, either the return type for
   * scalar user-defined functions, or a StructType indicating the names and types of the columns in
   * the output schema for table functions. If the optional value is empty, this indicates that the
   * CREATE FUNCTION statement did not have any RETURNS clause at all (for scalar functions), or
   * that it included a RETURNS TABLE clause but without any specified output schema (for table
   * functions), prompting the analyzer to infer these metadata instead.
   */
  def parseReturnTypeText(
      text: String,
      isTableFunc: Boolean,
      parser: ParserInterface,
      collation: Option[String]): Option[Either[DataType, StructType]] = {
    if (!isTableFunc) {
      // This is a scalar user-defined function.
      if (text.isEmpty) {
        // The CREATE FUNCTION statement did not have any RETURNS clause.
        Option.empty[Either[DataType, StructType]]
      } else {
        // The CREATE FUNCTION statement included a RETURNS clause with an explicit return type.
        Some(Left(parseDataType(text, parser, collation)))
      }
    } else {
      // This is a table function.
      if (text.equalsIgnoreCase("table")) {
        // The CREATE FUNCTION statement had a RETURNS TABLE clause but without any explicit schema.
        Option.empty[Either[DataType, StructType]]
      } else {
        // The CREATE FUNCTION statement included a RETURNS TABLE clause with an explicit schema.
        Some(Right(parseTableSchema(text, parser, collation)))
      }
    }
  }

  def isSQLFunction(className: String): Boolean = className == SQL_FUNCTION_PREFIX

  /**
   * Convert the current catalog and namespace to properties.
   */
  def catalogAndNamespaceToProps(
      currentCatalog: String,
      currentNamespace: Seq[String]): Map[String, String] = {
    val props = new mutable.HashMap[String, String]
    val parts = currentCatalog +: currentNamespace
    if (parts.nonEmpty) {
      props.put(FUNCTION_CATALOG_AND_NAMESPACE, parts.length.toString)
      parts.zipWithIndex.foreach { case (name, index) =>
        props.put(s"$FUNCTION_CATALOG_AND_NAMESPACE_PART_PREFIX$index", name)
      }
    }
    props.toMap
  }

  /**
   * Convert the temporary object names to properties.
   */
  def referredTempNamesToProps(
      viewNames: Seq[Seq[String]],
      functionsNames: Seq[String],
      variableNames: Seq[Seq[String]]): Map[String, String] = {
    val viewNamesJson =
      JArray(viewNames.map(nameParts => JArray(nameParts.map(JString).toList)).toList)
    val functionsNamesJson = JArray(functionsNames.map(JString).toList)
    val variableNamesJson =
      JArray(variableNames.map(nameParts => JArray(nameParts.map(JString).toList)).toList)

    val props = new mutable.HashMap[String, String]
    props.put(FUNCTION_REFERRED_TEMP_VIEW_NAMES, compact(render(viewNamesJson)))
    props.put(FUNCTION_REFERRED_TEMP_FUNCTION_NAMES, compact(render(functionsNamesJson)))
    props.put(FUNCTION_REFERRED_TEMP_VARIABLE_NAMES, compact(render(variableNamesJson)))
    props.toMap
  }
}
