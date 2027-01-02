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

package org.apache.spark.sql.execution

import java.time.ZoneOffset
import java.util.{Locale, TimeZone}

import scala.jdk.CollectionConverters._

import org.antlr.v4.runtime.ParserRuleContext
import org.antlr.v4.runtime.tree.{ParseTree, TerminalNode}

import org.apache.spark.sql.catalyst.{FunctionIdentifier, TableIdentifier}
import org.apache.spark.sql.catalyst.analysis.{CurrentNamespace,
  GlobalTempView, LocalTempView, PersistedView,
  SchemaEvolution, SchemaTypeEvolution, UnresolvedAttribute,
  UnresolvedIdentifier, UnresolvedNamespace, UnresolvedPartitionSpec, UnresolvedProcedure,
  UnresolvedTableOrViewSearchPathMode}
import org.apache.spark.sql.catalyst.catalog._
import org.apache.spark.sql.catalyst.expressions.{Expression, Literal}
import org.apache.spark.sql.catalyst.parser._
import org.apache.spark.sql.catalyst.parser.SqlBaseParser
import org.apache.spark.sql.catalyst.parser.SqlBaseParser._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.trees.{CurrentOrigin, Origin}
import org.apache.spark.sql.catalyst.util.{DateTimeConstants, WriteDistributionAndOrdering}
import org.apache.spark.sql.connector.catalog.CatalogManager
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryParsingErrors, SqlScriptingErrors}
import org.apache.spark.sql.execution.command._
import org.apache.spark.sql.execution.datasources._
import org.apache.spark.sql.internal.{HiveSerDe, SQLConf, VariableSubstitution}
import org.apache.spark.sql.internal.StaticSQLConf.CATALOG_IMPLEMENTATION
import org.apache.spark.sql.metricview.logical.CreateMetricView
import org.apache.spark.sql.types.{DataType, MetadataBuilder, StringType, StructField, StructType}
import org.apache.spark.util.Utils.getUriBuilder

/**
 * Concrete parser for Spark SQL statements.
 */
class SparkSqlParser extends AbstractSqlParser {
  val astBuilder = new SparkSqlAstBuilder()

  private val substitutor = new VariableSubstitution()

  /**
   * Parse SQL with explicit parameter context, avoiding thread-local usage.
   * This is the preferred method for parsing SQL with parameters.
   *
   * @param command The SQL text to parse
   * @param parameterContext The parameter context containing parameter values
   * @param toResult Function to convert the parser result
   * @return The parsed result
   */
  def parseWithParameters[T](
      command: String,
      parameterContext: ParameterContext)
      (toResult: SqlBaseParser => T): T = {
    parseInternal(command, Some(parameterContext))(toResult)
  }

  /**
   * Parse SQL plan with explicit parameter context, avoiding thread-local usage.
   * This is the preferred method for parsing SQL plans with parameters.
   *
   * @param sqlText The SQL text to parse
   * @param parameterContext The parameter context containing parameter values
   * @return The parsed logical plan
   */
  override def parsePlanWithParameters(
      sqlText: String,
      parameterContext: ParameterContext): LogicalPlan = {
    parseWithParameters(sqlText, parameterContext) { parser =>
      val ctx = parser.compoundOrSingleStatement()
      withErrorHandling(ctx, Some(sqlText)) {
        astBuilder.visitCompoundOrSingleStatement(ctx) match {
          case compoundBody: CompoundPlanStatement => compoundBody
          case plan: LogicalPlan => plan
          case _ =>
            val position = Origin(None, None)
            throw QueryParsingErrors.sqlStatementUnsupportedError(sqlText, position)
        }
      }
    }
  }

  protected override def parse[T](command: String)(toResult: SqlBaseParser => T): T = {
    parseInternal(command, None)(toResult)
  }

  /**
   * Split a SQL string into individual statements at `;` boundaries.
   *
   * The emitted statements are pieces of the original input -- `${...}` variable
   * references are NOT expanded here, so they survive into each emitted statement
   * and are substituted for real per-statement at parse time (see [[parseInternal]]).
   * This is important for the `spark-sql` CLI's batch mode: a `${x}` whose value
   * comes from a `SET x=...` in the same batch must resolve to the post-`SET`
   * value, which is only available *after* the earlier statement executes.
   *
   * To still recognize `BEGIN ... END` compound block boundaries when a body
   * contains a `${...}` reference, the splitter is invoked with a validation
   * preprocessor that replaces every `${...}` with a fixed valid identifier.
   * The placeholder makes the candidate region parse-equivalent regardless of
   * whether (or how) the variable is set, while the emitted statement keeps
   * the original `${...}` so per-statement substitution at execution still
   * runs against the real session config (with earlier `SET`s applied).
   */
  override def splitStatements(sqlText: String): SqlStatementSplitResult =
    SqlStatementSplitter.split(sqlText, SparkSqlParser.substituteVariablesForValidation)

  /** Split statements while retaining their positions in the original SQL text. */
  private[sql] def splitStatementsWithPositions(
      sqlText: String): PositionedSqlStatementSplitResult =
    SqlStatementSplitter.splitWithPositions(
      sqlText,
      SparkSqlParser.substituteVariablesForValidation)

  /**
   * Internal parse method that handles both parameter substitution and regular parsing.
   *
   * @param command The SQL text to parse
   * @param parameterContext Optional parameter context for parameter substitution
   * @param toResult Function to convert the parser result
   * @return The parsed result
   */
  private def parseInternal[T](
      command: String,
      parameterContext: Option[ParameterContext])
      (toResult: SqlBaseParser => T): T = {

    // Step 1: Apply variable substitution to expand any variable references.
    val variableSubstituted = substitutor.substitute(command)

    // Step 2: Apply parameter substitution if a parameter context is provided.
    val (paramSubstituted, positionMapper, hasParameters) = parameterContext match {
      case Some(context) =>
        // Check if the context actually contains parameters
        val contextHasParams = context match {
          case NamedParameterContext(params) => params.nonEmpty
          case PositionalParameterContext(params) => params.nonEmpty
          case HybridParameterContext(args, _) => args.nonEmpty
          case AnalyzeParameterContext(params, _) => params.args.nonEmpty
        }
        if (SQLConf.get.legacyParameterSubstitutionConstantsOnly) {
          // Legacy mode: Parameters are detected but substitution is deferred to analysis phase.
          // Only set hasParameters if the context actually contains parameters.
          (variableSubstituted, PositionMapper.identity(variableSubstituted), contextHasParams)
        } else {
          // Modern mode: Perform parameter substitution during parsing.
          val substitution =
            ParameterHandler.substituteParameters(variableSubstituted, context)
          // Only set hasParameters if the context actually contains parameters.
          (substitution.sqlText, substitution.positionMapper, contextHasParams)
        }
      case None =>
        // No parameter context provided; skip parameter substitution.
        (variableSubstituted, PositionMapper.identity(variableSubstituted), false)
    }

    // Step 3: Set up the origin with SQL text and position mapper to enable
    // parameter-aware error reporting.
    val currentOrigin = CurrentOrigin.get
    val originToUse = if (hasParameters) {
      // Set up origin with the substituted SQL text and position mapper for
      // proper error reporting.
      currentOrigin.copy(
        sqlText = Some(paramSubstituted),
        startIndex = Some(0),
        stopIndex = Some(paramSubstituted.codePointCount(0, paramSubstituted.length) - 1),
        positionMapper = Some(positionMapper)
      )
    } else {
      // No substitution occurred; use the existing origin unchanged.
      currentOrigin
    }

    // Parse with the origin containing position mapper.
    // CurrentOrigin.withOrigin automatically restores the previous origin.
    CurrentOrigin.withOrigin(originToUse) {
      super.parse(paramSubstituted)(toResult)
    }
  }
}

object SparkSqlParser {

  /**
   * Identifier used to stand in for every `${...}` variable reference when
   * the splitter validates a candidate compound block. It is intentionally
   * shaped so that a real user identifier cannot collide with it; it is also
   * a structurally well-formed Spark SQL identifier (letters + underscores
   * only) so the parser accepts it in nearly every position a `${...}` might
   * appear.
   */
  private[execution] val VariableRefPlaceholder = "__SPARK_VAR_PLACEHOLDER__"

  /**
   * Regex matching a `${...}` variable reference. Mirrors
   * [[org.apache.spark.internal.config.ConfigReader.REF_RE]]: an optional
   * `prefix:` followed by a non-whitespace name, enclosed in `${ }`.
   */
  private val variableRefRe = """\$\{(?:\w+?:)?\S+?\}""".r

  /**
   * Validation-time preprocessor for the splitter (see
   * [[SparkSqlParser.splitStatements]]): replaces every `${...}` reference
   * with [[VariableRefPlaceholder]] so candidate regions parse regardless of
   * whether the referenced variable is set. The emitted statement keeps the
   * original `${...}` and is substituted for real at execution time. If
   * variable substitution is disabled in the session conf, the input is
   * returned unchanged (matching the behavior of the real substituter).
   */
  private[execution] def substituteVariablesForValidation(input: String): String = {
    if (input == null || input.isEmpty || !input.contains("${")) return input
    if (!SQLConf.get.variableSubstituteEnabled) return input
    variableRefRe.replaceAllIn(
      input, _ => scala.util.matching.Regex.quoteReplacement(VariableRefPlaceholder))
  }
}

/**
 * Builder that converts an ANTLR ParseTree into a LogicalPlan/Expression/TableIdentifier.
 */
class SparkSqlAstBuilder extends AstBuilder {
  import org.apache.spark.sql.catalyst.parser.ParserUtils._
  import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._

  private val configKeyValueDef = """([a-zA-Z_\d\\.:]+)\s*=([^;]*);*""".r
  private val configKeyDef = """([a-zA-Z_\d\\.:]+)\s*$""".r
  private val configValueDef = """([^;]*);*""".r
  private val strLiteralDef = """(".*?[^\\]"|'.*?[^\\]'|[^ \n\r\t"']+)""".r

  /**
   * Extract the actual function name from a potentially qualified temporary function name.
   * Supports: funcName, session.funcName, system.session.funcName
   * Throws an error for any other qualification pattern.
   */
  private def extractTempFunctionName(
      functionIdentifier: Seq[String],
      ctx: ParserRuleContext,
      forDrop: Boolean = false): String = {
    functionIdentifier.length match {
      case 1 =>
        // Simple unqualified name
        functionIdentifier.head
      case 2 =>
        // Check if it's session.funcName
        if (functionIdentifier.head.equalsIgnoreCase(CatalogManager.SESSION_NAMESPACE)) {
          functionIdentifier.last
        } else {
          // Otherwise it's an invalid qualifier (e.g., database name)
          val funcName = functionIdentifier.last
          val qualifier = functionIdentifier.head
          throw QueryParsingErrors.invalidTempObjQualifierError(
            "FUNCTION", funcName, qualifier, ctx)
        }
      case 3 =>
        // Check if it's system.session.funcName
        if (functionIdentifier(0).equalsIgnoreCase(CatalogManager.SYSTEM_CATALOG_NAME) &&
            functionIdentifier(1).equalsIgnoreCase(CatalogManager.SESSION_NAMESPACE)) {
          functionIdentifier.last
        } else {
          // Invalid three-part qualifier
          val funcName = functionIdentifier.last
          val qualifier = functionIdentifier.init.mkString(".")
          throw QueryParsingErrors.invalidTempObjQualifierError(
            "FUNCTION", funcName, qualifier, ctx)
        }
      case _ =>
        // More than 3 parts - invalid
        val funcName = functionIdentifier.last
        val qualifier = functionIdentifier.init.mkString(".")
        throw QueryParsingErrors.invalidTempObjQualifierError(
          "FUNCTION", funcName, qualifier, ctx)
    }
  }

  /**
   * Normalizes a multi-part identifier for CREATE/DROP TEMPORARY VIEW.
   * Allows: 1-part (v), 2-part session.v, 3-part system.session.v.
   * Returns the single view name. Throws INVALID_TEMP_OBJ_QUALIFIER for invalid qualifiers.
   */
  private def normalizeTempViewIdentifier(
      viewIdentifier: Seq[String],
      ctx: ParserRuleContext): String = {
    viewIdentifier.length match {
      case 1 => viewIdentifier.head
      case 2 =>
        if (viewIdentifier.head.equalsIgnoreCase(CatalogManager.SESSION_NAMESPACE)) {
          viewIdentifier.last
        } else {
          throw QueryParsingErrors.invalidTempObjQualifierError(
            "VIEW", viewIdentifier.last, viewIdentifier.head, ctx)
        }
      case 3 =>
        if (viewIdentifier(0).equalsIgnoreCase(CatalogManager.SYSTEM_CATALOG_NAME) &&
            viewIdentifier(1).equalsIgnoreCase(CatalogManager.SESSION_NAMESPACE)) {
          viewIdentifier.last
        } else {
          throw QueryParsingErrors.invalidTempObjQualifierError(
            "VIEW", viewIdentifier.last, viewIdentifier.init.mkString("."), ctx)
        }
      case _ =>
        throw QueryParsingErrors.invalidTempObjQualifierError(
          "VIEW", viewIdentifier.last, viewIdentifier.init.mkString("."), ctx)
    }
  }

  /**
   * Create a [[SetCommand]] logical plan.
   *
   * Note that we assume that everything after the SET keyword is assumed to be a part of the
   * key-value pair. The split between key and value is made by searching for the first `=`
   * character in the raw string.
   */
  override def visitSetConfiguration(ctx: SetConfigurationContext): LogicalPlan = withOrigin(ctx) {
    if (ctx.configKey() != null) {
      val keyStr = ctx.configKey().getText
      if (ctx.EQ() != null) {
        remainder(ctx.EQ().getSymbol).trim match {
          case configValueDef(valueStr) => SetCommand(Some(keyStr -> Option(valueStr)))
          case other => throw QueryParsingErrors.invalidPropertyValueForSetQuotedConfigurationError(
            other, keyStr, ctx)
        }
      } else {
        SetCommand(Some(keyStr -> None))
      }
    } else {
      remainder(ctx.SET.getSymbol).trim.replaceAll(";+$", "") match {
        case configKeyValueDef(key, value) =>
          SetCommand(Some(key -> Option(value.trim)))
        case configKeyDef(key) =>
          SetCommand(Some(key -> None))
        case s if s.trim == "-v" =>
          SetCommand(Some("-v" -> None))
        case s if s.trim.isEmpty =>
          SetCommand(None)
        case _ => throw QueryParsingErrors.unexpectedFormatForSetConfigurationError(ctx)
      }
    }
  }

  override def visitSetQuotedConfiguration(
      ctx: SetQuotedConfigurationContext): LogicalPlan = withOrigin(ctx) {
    assert(ctx.configValue() != null)
    if (ctx.configKey() != null) {
      SetCommand(Some(ctx.configKey().getText -> Option(ctx.configValue().getText)))
    } else {
      val valueStr = ctx.configValue().getText
      val keyCandidate = interval(ctx.SET().getSymbol, ctx.EQ().getSymbol).trim
      keyCandidate match {
        case configKeyDef(key) => SetCommand(Some(key -> Option(valueStr)))
        case _ => throw QueryParsingErrors.invalidPropertyKeyForSetQuotedConfigurationError(
          keyCandidate, valueStr, ctx)
      }
    }
  }

  /**
   * Create a [[ResetCommand]] logical plan.
   * Example SQL :
   * {{{
   *   RESET;
   *   RESET spark.sql.session.timeZone;
   * }}}
   */
  override def visitResetConfiguration(
      ctx: ResetConfigurationContext): LogicalPlan = withOrigin(ctx) {
    remainder(ctx.RESET.getSymbol).trim.replaceAll(";+$", "") match {
      case configKeyDef(key) =>
        ResetCommand(Some(key))
      case s if s.trim.isEmpty =>
        ResetCommand(None)
      case _ => throw QueryParsingErrors.unexpectedFormatForResetConfigurationError(ctx)
    }
  }

  override def visitResetQuotedConfiguration(
      ctx: ResetQuotedConfigurationContext): LogicalPlan = withOrigin(ctx) {
    ResetCommand(Some(ctx.configKey().getText))
  }

  /**
   * Create a [[SetPathCommand]] to set the session SQL path.
   * Example SQL :
   * {{{
   *   SET PATH = spark_catalog.default, system.builtin;
   *   SET PATH = DEFAULT_PATH;
   *   SET PATH = SYSTEM_PATH, spark_catalog.myschema;
   * }}}
   */
  override def visitSetPath(ctx: SetPathContext): LogicalPlan = withOrigin(ctx) {
    SetPathCommand(ctx.pathElement().asScala.map(visitPathElement).toSeq)
  }

  /**
   * Create a [[SetCommand]] logical plan to set [[SQLConf.SESSION_LOCAL_TIMEZONE]]
   * Example SQL :
   * {{{
   *   SET TIME ZONE LOCAL;
   *   SET TIME ZONE 'Asia/Shanghai';
   *   SET TIME ZONE INTERVAL 10 HOURS;
   * }}}
   */
  override def visitSetTimeZone(ctx: SetTimeZoneContext): LogicalPlan = withOrigin(ctx) {
    val key = SQLConf.SESSION_LOCAL_TIMEZONE.key
    if (ctx.interval != null) {
      val interval = parseIntervalLiteral(ctx.interval)
      if (interval.months != 0) {
        throw QueryParsingErrors.intervalValueOutOfRangeError(
          toSQLValue(interval.months),
          ctx.interval()
        )
      }
      else if (interval.days != 0) {
        throw QueryParsingErrors.intervalValueOutOfRangeError(
          toSQLValue(interval.days),
          ctx.interval()
        )
      }
      else if (math.abs(interval.microseconds) > 18 * DateTimeConstants.MICROS_PER_HOUR) {
        throw QueryParsingErrors.intervalValueOutOfRangeError(
          toSQLValue((math.abs(interval.microseconds) / DateTimeConstants.MICROS_PER_HOUR).toInt),
          ctx.interval()
        )
      }
      else if (interval.microseconds % DateTimeConstants.MICROS_PER_SECOND != 0) {
        throw QueryParsingErrors.intervalValueOutOfRangeError(
          toSQLValue((interval.microseconds / DateTimeConstants.MICROS_PER_SECOND).toInt),
          ctx.interval()
        )
      } else {
        val seconds = (interval.microseconds / DateTimeConstants.MICROS_PER_SECOND).toInt
        SetCommand(Some(key -> Some(ZoneOffset.ofTotalSeconds(seconds).toString)))
      }
    } else if (ctx.timezone != null) {
      SetCommand(Some(key -> Some(visitTimezone(ctx.timezone()))))
    } else {
      throw QueryParsingErrors.invalidTimeZoneDisplacementValueError(ctx)
    }
  }

  override def visitTimezone (ctx: TimezoneContext): String = {
    if (ctx.stringLit() != null) {
      string(visitStringLit(ctx.stringLit()))
    } else {
      TimeZone.getDefault.getID
    }
  }

  /**
   * Create a [[RefreshResource]] logical plan.
   */
  override def visitRefreshResource(ctx: RefreshResourceContext): LogicalPlan = withOrigin(ctx) {
    val path = if (ctx.stringLit != null) {
      string(visitStringLit(ctx.stringLit))
    } else {
      extractUnquotedResourcePath(ctx)
    }
    RefreshResource(path)
  }

  private def extractUnquotedResourcePath(ctx: RefreshResourceContext): String = withOrigin(ctx) {
    val unquotedPath = remainder(ctx.REFRESH.getSymbol).trim
    if (unquotedPath == null || unquotedPath.isEmpty) {
      throw QueryParsingErrors.emptyRefreshResourcePathError(ctx)
    }
    val forbiddenSymbols = Seq(" ", "\n", "\r", "\t")
    if (forbiddenSymbols.exists(unquotedPath.contains(_))) {
      throw QueryParsingErrors.invalidRefreshResourcePathError(ctx)
    }
    unquotedPath
  }

  /**
   * Create a [[ClearCacheCommand]] logical plan.
   */
  override def visitClearCache(ctx: ClearCacheContext): LogicalPlan = withOrigin(ctx) {
    ClearCacheCommand
  }

  /**
   * Create an [[ExplainCommand]] logical plan.
   * The syntax of using this command in SQL is:
   * {{{
   *   EXPLAIN (EXTENDED | CODEGEN | COST | FORMATTED) SELECT * FROM ...
   * }}}
   */
  override def visitExplain(ctx: ExplainContext): LogicalPlan = withOrigin(ctx) {
    if (ctx.LOGICAL != null) {
      invalidStatement("EXPLAIN LOGICAL", ctx)
    }

    val statement = plan(Option(ctx.statement()).getOrElse(ctx.setResetStatement()))
    if (statement == null) {
      null  // This is enough since ParseException will raise later.
    } else {
      ExplainCommand(
        logicalPlan = statement,
        mode = {
          if (ctx.EXTENDED != null) ExtendedMode
          else if (ctx.CODEGEN != null) CodegenMode
          else if (ctx.COST != null) CostMode
          else if (ctx.FORMATTED != null) FormattedMode
          else SimpleMode
        })
    }
  }

  /**
   * Create a [[DescribeQueryCommand]] logical command.
   */
  override def visitDescribeQuery(ctx: DescribeQueryContext): LogicalPlan = withOrigin(ctx) {
    DescribeQueryCommand(source(ctx.query), visitQuery(ctx.query))
  }

  /**
   * Create a [[ShowCurrentNamespaceCommand]] logical command.
   */
  override def visitShowCurrentNamespace(
      ctx: ShowCurrentNamespaceContext) : LogicalPlan = withOrigin(ctx) {
    ShowCurrentNamespaceCommand()
  }

  /**
   * Create a [[SetNamespaceCommand]] logical command.
   */
  override def visitUseNamespace(ctx: UseNamespaceContext): LogicalPlan = withOrigin(ctx) {
    withIdentClause(ctx.identifierReference, SetNamespaceCommand(_))
  }

  /**
   * Create a [[SetCatalogCommand]] logical command.
   */
  override def visitSetCatalog(ctx: SetCatalogContext): LogicalPlan = withOrigin(ctx) {
    val expr = expression(ctx.expression())
    SetCatalogCommand(expr)
  }

  /**
   * Create a [[ShowCatalogsCommand]] logical command.
   */
  override def visitShowCatalogs(ctx: ShowCatalogsContext) : LogicalPlan = withOrigin(ctx) {
    ShowCatalogsCommand(Option(ctx.pattern).map(x => string(visitStringLit(x))))
  }

  /**
   * Create a [[ShowCollationsCommand]] logical command.
   */
  override def visitShowCollations(ctx: ShowCollationsContext): LogicalPlan = withOrigin(ctx) {
    ShowCollationsCommand(Option(ctx.pattern).map(x => string(visitStringLit(x))))
  }

  /**
   * Converts a multi-part identifier to a TableIdentifier.
   *
   * If the multi-part identifier has too many parts, this will throw a ParseException.
   */
  def tableIdentifier(
      multipart: Seq[String],
      command: String,
      ctx: ParserRuleContext): TableIdentifier = {
    multipart match {
      case Seq(tableName) =>
        TableIdentifier(tableName)
      case Seq(database, tableName) =>
        TableIdentifier(tableName, Some(database))
      case _ =>
        operationNotAllowed(s"$command does not support multi-part identifiers", ctx)
    }
  }

  private def hasWriteClauses(ctx: CreateTableClausesContext): Boolean = {
    !ctx.writeDistributionSpec.isEmpty || !ctx.writeOrderingSpec.isEmpty
  }

  /**
   * Create a table, returning a [[CreateTable]] logical plan.
   *
   * This is used to produce CreateTempViewUsing from CREATE TEMPORARY TABLE.
   *
   * TODO: Remove this. It is used because CreateTempViewUsing is not a Catalyst plan.
   * Either move CreateTempViewUsing into catalyst as a parsed logical plan, or remove it because
   * it is deprecated.
   */
  override def visitCreateTable(ctx: CreateTableContext): LogicalPlan = withOrigin(ctx) {
    val (identCtx, temp, ifNotExists, external) = visitCreateTableHeader(ctx.createTableHeader)

    if (!temp || ctx.query != null) {
      super.visitCreateTable(ctx)
    } else {
      if (external) {
        invalidStatement("CREATE EXTERNAL TABLE ... USING", ctx)
      }
      if (ifNotExists) {
        // Unlike CREATE TEMPORARY VIEW USING, CREATE TEMPORARY TABLE USING does not support
        // IF NOT EXISTS. Users are not allowed to replace the existing temp table.
        invalidStatement("CREATE TEMPORARY TABLE IF NOT EXISTS", ctx)
      }

      if (hasWriteClauses(ctx.createTableClauses())) {
        // A temp view cannot record a write distribution or ordering.
        invalidStatement(s"CREATE TEMPORARY TABLE ... ${WriteDistributionAndOrdering.CLAUSES}", ctx)
      }

      val (_, _, _, _, options, location, _, _, _, _) =
        visitCreateTableClauses(ctx.createTableClauses())
      val provider = Option(ctx.tableProvider).map(_.multipartIdentifier.getText).getOrElse(
        throw QueryParsingErrors.createTempTableNotSpecifyProviderError(ctx))
      val schema = Option(ctx.tableElementList()).map(createSchema)

      if (ctx.tableProvider != null
        && conf.getConf(SQLConf.BLOCK_CREATE_TEMP_TABLE_USING_PROVIDER)) {
        throw QueryParsingErrors.createTempTableUsingProviderError(ctx)
      }
      else {
        logWarning(s"CREATE TEMPORARY TABLE ... USING ... is deprecated, please use " +
          "CREATE TEMPORARY VIEW ... USING ... instead")
      }

      withIdentClause(identCtx, ident => {
        val viewName = normalizeTempViewIdentifier(ident, ctx)
        val table = TableIdentifier(viewName)
        val optionsList: Map[String, String] =
          options.options.map { case (key, value) =>
            val newValue: String =
              if (value == null) {
                null
              } else value match {
                case Literal(_, _: StringType) => value.toString
                case _ => throw QueryCompilationErrors.optionMustBeLiteralString(key)
              }
            (key, newValue)
          }.toMap
        val optionsWithLocation =
          location.map(l => optionsList + ("path" -> l)).getOrElse(optionsList)
        CreateTempViewUsing(table, schema, replace = false, global = false, provider,
          optionsWithLocation)
      })
    }
  }

  /**
   * Creates a [[CreateTempViewUsing]] logical plan.
   */
  override def visitCreateTempViewUsing(
      ctx: CreateTempViewUsingContext): LogicalPlan = withOrigin(ctx) {
    val ti = visitTableIdentifier(ctx.tableIdentifier())
    val tableIdent = if (ctx.GLOBAL != null) {
      ti
    } else {
      val parts = ti.database.toSeq :+ ti.table
      TableIdentifier(normalizeTempViewIdentifier(parts, ctx))
    }
    CreateTempViewUsing(
      tableIdent = tableIdent,
      userSpecifiedSchema = Option(ctx.colTypeList()).map(createSchema),
      replace = ctx.REPLACE != null,
      global = ctx.GLOBAL != null,
      provider = ctx.tableProvider.multipartIdentifier.getText,
      options = Option(ctx.propertyList).map(visitPropertyKeyValues).getOrElse(Map.empty))
  }

  /**
   * Convert a nested constants list into a sequence of string sequences.
   */
  override def visitNestedConstantList(
      ctx: NestedConstantListContext): Seq[Seq[String]] = withOrigin(ctx) {
    ctx.constantList.asScala.map(visitConstantList).toSeq
  }

  /**
   * Convert a constants list into a String sequence.
   */
  override def visitConstantList(ctx: ConstantListContext): Seq[String] = withOrigin(ctx) {
    ctx.constant.asScala.map(v => visitStringConstant(v)).toSeq
  }

  /**
   * Fail an unsupported Hive native command (SET ROLE is handled separately).
   */
  override def visitFailNativeCommand(
      ctx: FailNativeCommandContext): LogicalPlan = withOrigin(ctx) {
    val keywords = ctx.unsupportedHiveNativeCommands.children.asScala.collect {
      case n: TerminalNode => n.getText
    }.mkString(" ")
    invalidStatement(keywords, ctx)
  }

  override def visitFailSetRole(ctx: FailSetRoleContext): LogicalPlan = withOrigin(ctx) {
    invalidStatement("SET ROLE", ctx)
  }

  /**
   * Create a [[AddFilesCommand]], [[AddJarsCommand]], [[AddArchivesCommand]],
   * [[ListFilesCommand]], [[ListJarsCommand]] or [[ListArchivesCommand]]
   * command depending on the requested operation on resources.
   * Expected format:
   * {{{
   *   ADD (FILE[S] <filepath ...> | JAR[S] <jarpath ...>)
   *   LIST (FILE[S] [filepath ...] | JAR[S] [jarpath ...])
   * }}}
   *
   * Note that filepath/jarpath can be given as follows;
   *  - /path/to/fileOrJar
   *  - "/path/to/fileOrJar"
   *  - '/path/to/fileOrJar'
   */
  override def visitManageResource(ctx: ManageResourceContext): LogicalPlan = withOrigin(ctx) {
    val rawArg = remainder(ctx.simpleIdentifier).trim
    val maybePaths = strLiteralDef.findAllIn(rawArg).toSeq.map {
      case p if p.startsWith("\"") || p.startsWith("'") => unescapeSQLString(p)
      case p => p
    }

    ctx.op.getType match {
      case SqlBaseParser.ADD =>
        ctx.simpleIdentifier.getText.toLowerCase(Locale.ROOT) match {
          case "files" | "file" => AddFilesCommand(maybePaths)
          case "jars" | "jar" => AddJarsCommand(maybePaths)
          case "archives" | "archive" => AddArchivesCommand(maybePaths)
          case other => operationNotAllowed(s"ADD with resource type '$other'", ctx)
        }
      case SqlBaseParser.LIST =>
        ctx.simpleIdentifier.getText.toLowerCase(Locale.ROOT) match {
          case "files" | "file" =>
            if (maybePaths.length > 0) {
              ListFilesCommand(maybePaths)
            } else {
              ListFilesCommand()
            }
          case "jars" | "jar" =>
            if (maybePaths.length > 0) {
              ListJarsCommand(maybePaths)
            } else {
              ListJarsCommand()
            }
          case "archives" | "archive" =>
            if (maybePaths.length > 0) {
              ListArchivesCommand(maybePaths)
            } else {
              ListArchivesCommand()
            }
          case other => operationNotAllowed(s"LIST with resource type '$other'", ctx)
        }
      case _ => operationNotAllowed(s"Other types of operation on resources", ctx)
    }
  }

  /**
   * Create or replace a view. This creates a [[CreateViewCommand]].
   *
   * For example:
   * {{{
   *   CREATE [OR REPLACE] [[GLOBAL] TEMPORARY] VIEW [IF NOT EXISTS] multi_part_name
   *   [(column_name [COMMENT column_comment], ...) ]
   *   create_view_clauses
   *
   *   AS SELECT ...;
   *
   *   create_view_clauses (order insensitive):
   *     [COMMENT view_comment]
   *     [DEFAULT COLLATION collation_name]
   *     [TBLPROPERTIES (property_name = property_value, ...)]
   * }}}
   */
  override def visitCreateView(ctx: CreateViewContext): LogicalPlan = withOrigin(ctx) {
    if (!ctx.identifierList.isEmpty) {
      invalidStatement("CREATE VIEW ... PARTITIONED ON", ctx)
    }

    checkDuplicateClauses(ctx.commentSpec(), "COMMENT", ctx)
    checkDuplicateClauses(ctx.collationSpec(), "DEFAULT COLLATION", ctx)
    checkDuplicateClauses(ctx.schemaBinding(), "WITH SCHEMA", ctx)
    checkDuplicateClauses(ctx.PARTITIONED, "PARTITIONED ON", ctx)
    checkDuplicateClauses(ctx.TBLPROPERTIES, "TBLPROPERTIES", ctx)

    val userSpecifiedColumns = Option(ctx.identifierCommentList).toSeq.flatMap { icl =>
      icl.identifierComment.asScala.map { ic =>
        // Use getIdentifierText to handle both regular identifiers and IDENTIFIER('literal')
        getIdentifierText(ic.identifier) -> Option(ic.commentSpec()).map(visitCommentSpec)
      }
    }

    if (ctx.EXISTS != null && ctx.REPLACE != null) {
      throw QueryParsingErrors.createViewWithBothIfNotExistsAndReplaceError(
        ctx.identifierReference().getText, ctx)
    }

    val properties = ctx.propertyList.asScala.headOption.map(visitPropertyKeyValues)
      .getOrElse(Map.empty)
    if (ctx.TEMPORARY != null && !properties.isEmpty) {
      operationNotAllowed("TBLPROPERTIES can't coexist with CREATE TEMPORARY VIEW", ctx)
    }

    if (ctx.TEMPORARY != null && ctx.schemaBinding(0) != null) {
      throw QueryParsingErrors.temporaryViewWithSchemaBindingMode(ctx)
    }

    val viewType = if (ctx.TEMPORARY == null) {
      PersistedView
    } else if (ctx.GLOBAL != null) {
      GlobalTempView
    } else {
      LocalTempView
    }
    val qPlan: LogicalPlan = plan(ctx.query)

    // Disallow parameter markers in the query of the view.
    // We need this limitation because we store the original query text, pre substitution.
    // To lift this we would need to reconstitute the query with parameter markers replaced with the
    // values given at CREATE VIEW time, or we would need to store the parameter values alongside
    // the text.
    // The same rule can be found in CACHE TABLE builder.
    checkInvalidParameter(qPlan, "the query of CREATE VIEW")
    if (viewType == PersistedView) {
      val originalText = source(ctx.query)
      assert(Option(originalText).isDefined,
        "'originalText' must be provided to create permanent view")
      val schemaBinding = visitSchemaBinding(ctx.schemaBinding(0))
      val finalSchemaBinding =
        if (schemaBinding == SchemaEvolution && userSpecifiedColumns.nonEmpty) {
          SchemaTypeEvolution
        } else {
          schemaBinding
        }
      CreateView(
        withIdentClause(ctx.identifierReference(), UnresolvedIdentifier(_)),
        userSpecifiedColumns,
        visitCommentSpecList(ctx.commentSpec()),
        visitCollationSpecList(ctx.collationSpec()),
        properties,
        Some(originalText),
        qPlan,
        ctx.EXISTS != null,
        ctx.REPLACE != null,
        finalSchemaBinding)
    } else {
      // Disallows 'CREATE TEMPORARY VIEW IF NOT EXISTS' to be consistent with
      // 'CREATE TEMPORARY TABLE'
      if (ctx.EXISTS != null) {
        throw QueryParsingErrors.defineTempViewWithIfNotExistsError(ctx)
      }

      val plan = withIdentClause(ctx.identifierReference(), Seq(qPlan), (ident, otherPlans) => {
        val viewName = normalizeTempViewIdentifier(ident, ctx)
        val tableIdentifier = TableIdentifier(viewName)

        CreateViewCommand(
          tableIdentifier,
          userSpecifiedColumns,
          visitCommentSpecList(ctx.commentSpec()),
          visitCollationSpecList(ctx.collationSpec()),
          properties,
          Option(source(ctx.query)),
          otherPlans.head,
          ctx.EXISTS != null,
          ctx.REPLACE != null,
          viewType = viewType)
      })
      // With an IDENTIFIER clause, the view command is built only after the analysis of the query.
      if (!plan.isInstanceOf[DefinesView]) {
        plan.setTagValue(DefinesView.BUILDER_TAG, ())
      }
      plan
    }
  }

  override def visitCreateMetricView(ctx: CreateMetricViewContext): LogicalPlan = withOrigin(ctx) {
    checkDuplicateClauses(ctx.commentSpec(), "COMMENT", ctx)
    checkDuplicateClauses(ctx.TBLPROPERTIES, "TBLPROPERTIES", ctx)
    checkDuplicateClauses(ctx.routineLanguage(), "LANGUAGE", ctx)
    checkDuplicateClauses(ctx.METRICS(), "WITH METRICS", ctx)
    val userSpecifiedColumns = Option(ctx.identifierCommentList).toSeq.flatMap { icl =>
      icl.identifierComment.asScala.map { ic =>
        ic.identifier.getText -> Option(ic.commentSpec()).map(visitCommentSpec)
      }
    }

    if (ctx.EXISTS != null && ctx.REPLACE != null) {
      throw QueryParsingErrors.createViewWithBothIfNotExistsAndReplaceError(
        ctx.identifierReference().getText, ctx)
    }

    if (ctx.METRICS(0) == null) {
      throw QueryParsingErrors.missingClausesForOperation(
        ctx, "WITH METRICS", "CREATE METRIC VIEW")
    }

    if (ctx.routineLanguage(0) == null) {
      throw QueryParsingErrors.missingClausesForOperation(
        ctx, "LANGUAGE", "CREATE METRIC VIEW")
    }

    val languageCtx = ctx.routineLanguage(0)
    if (languageCtx.SQL() != null) {
      operationNotAllowed("Unsupported language for metric view: SQL", languageCtx)
    }
    val name: String = languageCtx.IDENTIFIER().getText
    if (!name.equalsIgnoreCase("YAML")) {
      operationNotAllowed(s"Unsupported language for metric view: $name", languageCtx)
    }

    val properties = ctx.propertyList.asScala.headOption
      .map(visitPropertyKeyValues)
      .getOrElse(Map.empty)
    val codeLiteral = visitCodeLiteral(ctx.codeLiteral())

    CreateMetricView(
      withIdentClause(ctx.identifierReference(), UnresolvedIdentifier(_)),
      userSpecifiedColumns,
      visitCommentSpecList(ctx.commentSpec()),
      properties,
      codeLiteral,
      allowExisting = ctx.EXISTS != null,
      replace = ctx.REPLACE != null
    )
  }

  /**
   * Create a [[CreateFunctionCommand]].
   *
   * For example:
   * {{{
   *   CREATE [OR REPLACE] [TEMPORARY] FUNCTION [IF NOT EXISTS] [db_name.]function_name
   *   AS class_name [USING JAR|FILE|ARCHIVE 'file_uri' [, JAR|FILE|ARCHIVE 'file_uri']];
   * }}}
   */
  override def visitCreateFunction(ctx: CreateFunctionContext): LogicalPlan = withOrigin(ctx) {
    val resources = ctx.resource.asScala.map { resource =>
      val resourceType = resource.simpleIdentifier.getText.toLowerCase(Locale.ROOT)
      resourceType match {
        case "jar" | "file" | "archive" =>
          FunctionResource(FunctionResourceType.fromString(resourceType),
            string(visitStringLit(resource.stringLit())))
        case other =>
          operationNotAllowed(s"CREATE FUNCTION with resource type '$resourceType'", ctx)
      }
    }

    if (ctx.EXISTS != null && ctx.REPLACE != null) {
      throw QueryParsingErrors.createFuncWithBothIfNotExistsAndReplaceError(ctx)
    }

    withIdentClause(ctx.identifierReference(), functionIdentifier => {
      if (ctx.TEMPORARY == null) {
        CreateFunction(
          UnresolvedIdentifier(functionIdentifier),
          string(visitStringLit(ctx.className)),
          resources.toSeq,
          ctx.EXISTS != null,
          ctx.REPLACE != null)
      } else {
        // Disallow to define a temporary function with `IF NOT EXISTS`
        if (ctx.EXISTS != null) {
          throw QueryParsingErrors.defineTempFuncWithIfNotExistsError(ctx)
        }

        // Extract the actual function name, handling session qualification
        val funcName = extractTempFunctionName(functionIdentifier, ctx)
        CreateFunctionCommand(
          FunctionIdentifier(funcName),
          string(visitStringLit(ctx.className)),
          resources.toSeq,
          true,
          ctx.EXISTS != null,
          ctx.REPLACE != null)
      }
    })
  }

  /**
   * Create a [[CreateUserDefinedFunctionCommand]].
   *
   * For example:
   * {{{
   *   CREATE [OR REPLACE] [TEMPORARY] FUNCTION [IF NOT EXISTS] [db_name.]function_name
   *   ([param_name param_type [COMMENT param_comment], ...])
   *   RETURNS {ret_type | TABLE (ret_name ret_type [COMMENT ret_comment], ...])}
   *   [routine_characteristic]
   *   RETURN {expression | query };
   *
   *   routine_characteristic
   *   { LANGUAGE {SQL | IDENTIFIER} |
   *     [NOT] DETERMINISTIC |
   *     COMMENT function_comment |
   *     [CONTAINS SQL | READS SQL DATA] }
   * }}}
   */
  override def visitCreateUserDefinedFunction(ctx: CreateUserDefinedFunctionContext): LogicalPlan =
    withOrigin(ctx) {
      assert(ctx.expression != null || ctx.query != null)

      if (ctx.EXISTS != null && ctx.REPLACE != null) {
        throw QueryParsingErrors.createFuncWithBothIfNotExistsAndReplaceError(ctx)
      }

      // Reject invalid options and validate parameter data types eagerly so that errors
      // are reported with correct line numbers relative to the full SQL statement.
      for {
        parameters <- Option(ctx.parameters)
        colDefinition <- parameters.colDefinition().asScala
      } {
        // Trigger data type validation now (while the original parse tree positions are
        // available) so that any type errors (e.g. STRUCT without <>) report the correct
        // line/position. The result is unused; this call is purely for its side effect of
        // throwing a parse exception with accurate location information.
        typedVisit[DataType](colDefinition.dataType())
        for (option <- colDefinition.colDefinitionOption().asScala) {
          if (option.generationExpression() != null) {
            throw QueryParsingErrors.createFuncWithGeneratedColumnsError(ctx.parameters)
          }
          if (option.columnConstraintDefinition() != null) {
            throw QueryParsingErrors.createFuncWithConstraintError(ctx.parameters)
          }
        }
      }

      val inputParamText = Option(ctx.parameters).map(source)
      // Validate return type eagerly for the same reason as parameter data types above:
      // trigger type errors now so they report correct positions.
      // Skip validation when the return type is TABLE (for table-valued functions):
      // "RETURNS TABLE" or "RETURNS TABLE(...)" is not a real data type to validate.
      Option(ctx.dataType).foreach { dt =>
        if (!source(dt).equalsIgnoreCase("table")) {
          typedVisit[DataType](dt)
        }
      }
      Option(ctx.returnParams).foreach { params =>
        params.colType().asScala.foreach { colType =>
          typedVisit[DataType](colType.dataType())
        }
      }
      val returnTypeText: String =
        if (ctx.RETURNS != null &&
          (Option(ctx.dataType).nonEmpty || Option(ctx.returnParams).nonEmpty)) {
          source(Option(ctx.dataType).getOrElse(ctx.returnParams))
        } else {
          ""
        }
      val exprText = Option(ctx.expression()).map(source)
      val queryText = Option(ctx.query()).map(source)

      val (containsSQL, deterministic, comment, collation, optionalLanguage) =
        visitRoutineCharacteristics(ctx.routineCharacteristics())
      val language: RoutineLanguage = optionalLanguage.getOrElse(LanguageSQL)
      val isTableFunc = ctx.TABLE() != null || returnTypeText.equalsIgnoreCase("table")

      withIdentClause(ctx.identifierReference(), functionIdentifier => {
        if (ctx.TEMPORARY == null) {
          CreateUserDefinedFunction(
            UnresolvedIdentifier(functionIdentifier),
            inputParamText,
            returnTypeText,
            exprText,
            queryText,
            comment,
            collation,
            deterministic,
            containsSQL,
            language,
            isTableFunc,
            ctx.EXISTS != null,
            ctx.REPLACE != null)
        } else {
          // Disallow to define a temporary function with `IF NOT EXISTS`
          if (ctx.EXISTS != null) {
            throw QueryParsingErrors.defineTempFuncWithIfNotExistsError(ctx)
          }

          // Extract the actual function name, handling session qualification
          val funcName = extractTempFunctionName(functionIdentifier, ctx)
          CreateUserDefinedFunctionCommand(
            FunctionIdentifier(funcName),
            inputParamText,
            returnTypeText,
            exprText,
            queryText,
            comment,
            collation,
            deterministic,
            containsSQL,
            language,
            isTableFunc,
            isTemp = true,
            ctx.EXISTS != null,
            ctx.REPLACE != null
          )
        }
      })
    }

  override def visitProcedureParamList(ctx: ProcedureParamListContext): Seq[StructField] =
    withOrigin(ctx) {
      ctx.procedureParam().asScala.map(visitProcedureParam).toSeq
    }

  override def visitProcedureParam(ctx: ProcedureParamContext): StructField = withOrigin(ctx) {
    val name = getIdentifierText(ctx.paramName)
    val mode = Option(ctx.procedureParamMode())
    if (mode.exists(m => m.OUT() != null || m.INOUT() != null) &&
        ctx.defaultExpression() != null) {
      throw new ParseException(
        errorClass = "PROCEDURE_CREATION_PARAMETER_OUT_INOUT_WITH_DEFAULT",
        messageParameters = Map("parameterName" -> name, "parameterMode" -> mode.get.getText),
        ctx)
    }
    val default = Option(ctx.defaultExpression()).map(visitDefaultExpression)
    if (ctx.NULL() != null && default.exists(_.child match {
        case Literal(null, _) => true
        case _ => false
      })) {
      throw new ParseException(
        errorClass = "PROCEDURE_CREATION_PARAMETER_NOT_NULL_DEFAULT",
        messageParameters = Map("parameterName" -> name),
        ctx)
    }
    val metadata = new MetadataBuilder
    Option(ctx.commentSpec()).map(visitCommentSpec).foreach {
      metadata.putString(StoredProcedureArg.COMMENT, _)
    }
    default.map(_.originalSQL).foreach {
      metadata.putString(StoredProcedureArg.DEFAULT, _)
    }
    mode.map(_.getText).foreach(metadata.putString(StoredProcedureArg.MODE, _))
    blockBang(ctx.errorCapturingNot())
    StructField(name, typedVisit[DataType](ctx.dataType()), ctx.NULL() == null, metadata.build())
  }

  /** Create a logical plan for a SQL stored procedure. */
  override def visitCreateProcedure(ctx: CreateProcedureContext): LogicalPlan = withOrigin(ctx) {
    checkSqlStoredProcedureEnabled()
    if (!conf.getConf(SQLConf.SQL_SCRIPTING_ENABLED)) {
      throw SqlScriptingErrors.sqlScriptingNotEnabled(CurrentOrigin.get)
    }
    if (ctx.EXISTS != null && ctx.REPLACE != null) {
      throw QueryParsingErrors.createFuncWithBothIfNotExistsAndReplaceError(ctx)
    }
    blockBang(ctx.errorCapturingNot())
    val (deterministic, comment, collation, language) =
      visitProcedureRoutineCharacteristics(ctx.routineCharacteristics())
    val paramText = Option(ctx.parameters).map(source)
    val paramSchema = Option(ctx.parameters).map(p => StructType(visitProcedureParamList(p)))
    checkParameterMarkersInProcedureBody(ctx.body)
    withOrigin(ctx.body) {
      visitBeginEndCompoundBlockImpl(ctx.body, new SqlScriptingParsingContext)
    }
    // Resolve an IDENTIFIER() name in the child, as DROP PROCEDURE does, so that the statement
    // stays a CreateProcedure.
    CreateProcedure(
      withIdentClause(ctx.identifierReference(),
        createUnresolvedIdentifier(ctx.identifierReference(), _)),
      paramText, paramSchema, Some(source(ctx.body)),
      comment, collation, deterministic, language, ctx.EXISTS != null, ctx.REPLACE != null)
  }

  /**
   * In the default mode, parameter values given with the statement are substituted into the SQL
   * text before parsing. With the legacy constants-only substitution the markers are parsed
   * instead and would stay in the stored body text, where a CALL cannot bind them, so reject
   * them here, as CREATE VIEW does. A cursor query binds its own markers at OPEN ... USING.
   */
  private def checkParameterMarkersInProcedureBody(tree: ParseTree): Unit = {
    // Walk the tree with an explicit stack, not recursion, so that a deep body, such as a long
    // AND/OR chain, cannot overflow the call stack. Children are pushed in reverse to visit them
    // in order, so the first marker in the text is the one reported.
    def walk(root: ParseTree): Unit = {
      val stack = new java.util.ArrayDeque[ParseTree]()
      stack.push(root)
      while (!stack.isEmpty) {
        stack.pop() match {
          case _: DeclareCursorStatementContext =>
          case c @ (_: PosParameterLiteralContext | _: NamedParameterLiteralContext) =>
            val origin = withOrigin(c.asInstanceOf[ParserRuleContext]) { CurrentOrigin.get }
            throw QueryParsingErrors.parameterMarkerNotAllowed(
              "the body of CREATE PROCEDURE", origin)
          case node =>
            var i = node.getChildCount - 1
            while (i >= 0) {
              stack.push(node.getChild(i))
              i -= 1
            }
        }
      }
    }
    // The setting is read once for the statement, not at every node of the body.
    if (conf.legacyParameterSubstitutionConstantsOnly) {
      walk(tree)
    }
  }

  /** SQL stored procedures are an opt-in feature: reject their statements while it is off. */
  private def checkSqlStoredProcedureEnabled(): Unit = {
    if (!conf.getConf(SQLConf.SQL_STORED_PROCEDURE_ENABLED)) {
      throw SqlScriptingErrors.sqlStoredProcedureNotSupported(CurrentOrigin.get)
    }
  }

  /** Create a logical plan for DROP PROCEDURE. */
  override def visitDropProcedure(ctx: DropProcedureContext): LogicalPlan = withOrigin(ctx) {
    checkSqlStoredProcedureEnabled()
    DropProcedure(
      withIdentClause(ctx.identifierReference(),
        createUnresolvedIdentifier(ctx.identifierReference(), _)),
      ctx.EXISTS != null)
  }

  private def visitProcedureRoutineCharacteristics(ctx: RoutineCharacteristicsContext)
      : (Option[Boolean], Option[String], Option[String], RoutineLanguage) = withOrigin(ctx) {
    checkDuplicateClauses(ctx.routineLanguage(), "LANGUAGE", ctx)
    checkDuplicateClauses(ctx.specificName(), "SPECIFIC", ctx)
    checkDuplicateClauses(ctx.sqlDataAccess(), "SQL DATA ACCESS", ctx)
    checkDuplicateClauses(ctx.nullCall(), "NULL CALL", ctx)
    checkDuplicateClauses(ctx.deterministic(), "DETERMINISTIC", ctx)
    checkDuplicateClauses(ctx.commentSpec(), "COMMENT", ctx)
    checkDuplicateClauses(ctx.rightsClause(), "SECURITY RIGHTS", ctx)
    checkDuplicateClauses(ctx.collationSpec(), "DEFAULT COLLATION", ctx)

    val language = ctx.routineLanguage().asScala.headOption.map { languageCtx =>
      if (languageCtx.SQL() == null) {
        invalidStatement(s"CREATE PROCEDURE ... LANGUAGE ${languageCtx.IDENTIFIER().getText}",
          languageCtx)
      }
      LanguageSQL
    }.getOrElse(LanguageSQL)
    ctx.specificName().asScala.headOption.foreach { c =>
      invalidStatement("CREATE PROCEDURE ... SPECIFIC", c)
    }
    ctx.nullCall().asScala.headOption.foreach { c =>
      val clause = if (c.RETURNS() != null) "RETURNS NULL ON NULL INPUT" else "CALLED ON NULL INPUT"
      invalidStatement(s"CREATE PROCEDURE ... $clause", c)
    }
    ctx.sqlDataAccess().asScala.headOption.foreach { c =>
      if (c.NO() != null) invalidStatement("CREATE PROCEDURE ... LANGUAGE SQL ... NO SQL", c)
      if (c.CONTAINS() != null) invalidStatement("CREATE PROCEDURE ... CONTAINS SQL", c)
      if (c.READS() != null) invalidStatement("CREATE PROCEDURE ... READS SQL DATA", c)
    }
    ctx.rightsClause().asScala.headOption.foreach { c =>
      if (c.DEFINER() != null) {
        invalidStatement("CREATE PROCEDURE ... LANGUAGE SQL ... SQL SECURITY DEFINER", c)
      }
    }
    val deterministic = ctx.deterministic().asScala.headOption.map { c =>
      val value = visitDeterminism(c)
      if (value) invalidStatement("CREATE PROCEDURE ... LANGUAGE SQL ... DETERMINISTIC", c)
      value
    }
    val comment = visitCommentSpecList(ctx.commentSpec())
    val collation = ctx.collationSpec().asScala.headOption.map(visitCollationSpec)
    (deterministic, comment, collation, language)
  }

  /**
   * SQL function routine characteristics.
   * Currently only deterministic clause and comment clause are used.
   *
   * routine language: [LANGUAGE SQL | IDENTIFIER]
   * specific name: [SPECIFIC specific_name]
   * routine data access: [NO SQL | CONTAINS SQL | READS SQL DATA | MODIFIES SQL DATA]
   * routine null call: [RETURNS NULL ON NULL INPUT | CALLED ON NULL INPUT]
   * routine determinism: [DETERMINISTIC | NOT DETERMINISTIC]
   * comment: [COMMENT function_comment]
   * rights: [SQL SECURITY INVOKER | SQL SECURITY DEFINER]
   */
  override def visitRoutineCharacteristics(ctx: RoutineCharacteristicsContext)
  : (Option[Boolean], Option[Boolean], Option[String], Option[String], Option[RoutineLanguage]) =
    withOrigin(ctx) {
      checkDuplicateClauses(ctx.routineLanguage(), "LANGUAGE", ctx)
      checkDuplicateClauses(ctx.specificName(), "SPECIFIC", ctx)
      checkDuplicateClauses(ctx.sqlDataAccess(), "SQL DATA ACCESS", ctx)
      checkDuplicateClauses(ctx.nullCall(), "NULL CALL", ctx)
      checkDuplicateClauses(ctx.deterministic(), "DETERMINISTIC", ctx)
      checkDuplicateClauses(ctx.commentSpec(), "COMMENT", ctx)
      checkDuplicateClauses(ctx.collationSpec(), "DEFAULT COLLATION", ctx)
      checkDuplicateClauses(ctx.rightsClause(), "SQL SECURITY RIGHTS", ctx)

      val language: Option[RoutineLanguage] = ctx
        .routineLanguage()
        .asScala
        .headOption
        .map(x => {
          if (x.SQL() != null) {
            LanguageSQL
          } else {
            val name: String = x.IDENTIFIER().getText()
            operationNotAllowed(s"Unsupported language for user defined functions: $name", x)
          }
        })

      val deterministic = ctx.deterministic().asScala.headOption.map(visitDeterminism)
      val comment = visitCommentSpecList(ctx.commentSpec())
      val collation = ctx.collationSpec().asScala.headOption.map(visitCollationSpec)

      ctx.specificName().asScala.headOption.foreach(checkSpecificName)
      ctx.nullCall().asScala.headOption.foreach(checkNullCall)
      ctx.rightsClause().asScala.headOption.foreach(checkRightsClause)
      val containsSQL: Option[Boolean] =
        ctx.sqlDataAccess().asScala.headOption.map(visitDataAccess)
      (containsSQL, deterministic, comment, collation, language)
    }

  /**
   * Check if the function has a SPECIFIC name,
   * which is a way to provide an alternative name for the function.
   * This check applies for all user defined functions.
   * Use functionName to specify the function that is currently checked.
   */
  private def checkSpecificName(ctx: SpecificNameContext): Unit =
    withOrigin(ctx) {
      operationNotAllowed(s"SQL function with SPECIFIC name is not supported", ctx)
    }

  private def checkNullCall(ctx: NullCallContext): Unit = withOrigin(ctx) {
    if (ctx.RETURNS() != null) {
      operationNotAllowed("SQL function with RETURNS NULL ON NULL INPUT is not supported", ctx)
    }
  }

  /**
   * Check SQL function data access clause. Currently only READS SQL DATA and CONTAINS SQL
   * are supported. Return true if the data access routine is CONTAINS SQL.
   */
  private def visitDataAccess(ctx: SqlDataAccessContext): Boolean = withOrigin(ctx) {
    if (ctx.NO() != null) {
      operationNotAllowed("SQL function with NO SQL is not supported", ctx)
    }
    if (ctx.MODIFIES() != null) {
      operationNotAllowed("SQL function with MODIFIES SQL DATA is not supported", ctx)
    }
    return ctx.READS() == null
  }

  private def checkRightsClause(ctx: RightsClauseContext): Unit = withOrigin(ctx) {
    if (ctx.INVOKER() != null) {
      operationNotAllowed("SQL function with SQL SECURITY INVOKER is not supported", ctx)
    }
  }

  private def visitDeterminism(ctx: DeterministicContext): Boolean = withOrigin(ctx) {
    blockBang(ctx.errorCapturingNot())
    ctx.errorCapturingNot() == null
  }

  /**
   * Create a DROP FUNCTION statement.
   *
   * For example:
   * {{{
   *   DROP [TEMPORARY] FUNCTION [IF EXISTS] function;
   * }}}
   */
  override def visitDropFunction(ctx: DropFunctionContext): LogicalPlan = withOrigin(ctx) {
    val isTemp = ctx.TEMPORARY != null
    val identCtx = ctx.identifierReference()
    if (isTemp) {
      withIdentClause(identCtx, functionName => {
        // Extract the actual function name, handling session qualification
        val funcName = extractTempFunctionName(functionName, ctx, forDrop = true)
        DropFunctionCommand(
          identifier = FunctionIdentifier(funcName),
          ifExists = ctx.EXISTS != null,
          isTemp = true)
      })
    } else {
      DropFunction(
        withIdentClause(identCtx, createUnresolvedIdentifier(identCtx, _)),
        ctx.EXISTS != null)
    }
  }

  private def toStorageFormat(
      location: Option[String],
      maybeSerdeInfo: Option[SerdeInfo],
      ctx: ParserRuleContext): CatalogStorageFormat = {
    HiveSerDe.buildStorageFormat(
      location,
      maybeSerdeInfo,
      si => QueryParsingErrors.operationNotAllowedError(
        s"STORED AS with file format '${si.storedAs.get}'", ctx))
  }

  /**
   * Create a [[CreateTableLike]] logical plan.
   *
   * For example:
   * {{{
   *   CREATE TABLE [IF NOT EXISTS] [db_name.]table_name
   *   LIKE [other_db_name.]existing_table_name
   *   [USING provider |
   *    [
   *     [ROW FORMAT row_format]
   *     [STORED AS file_format] [WITH SERDEPROPERTIES (...)]
   *    ]
   *   ]
   *   [locationSpec]
   *   [TBLPROPERTIES (property_name=property_value, ...)]
   * }}}
   */
  override def visitCreateTableLike(ctx: CreateTableLikeContext): LogicalPlan = withOrigin(ctx) {
    checkDuplicateClauses(ctx.tableProvider, "PROVIDER", ctx)
    checkDuplicateClauses(ctx.createFileFormat, "STORED AS/BY", ctx)
    checkDuplicateClauses(ctx.rowFormat, "ROW FORMAT", ctx)
    checkDuplicateClauses(ctx.locationSpec, "LOCATION", ctx)
    checkDuplicateClauses(ctx.TBLPROPERTIES, "TBLPROPERTIES", ctx)
    val provider = ctx.tableProvider.asScala.headOption.map(_.multipartIdentifier.getText)
    val location = visitLocationSpecList(ctx.locationSpec())
    val serdeInfo = getSerdeInfo(
      ctx.rowFormat.asScala.toSeq, ctx.createFileFormat.asScala.toSeq, ctx)
    if (provider.isDefined && serdeInfo.isDefined) {
      invalidStatement(s"CREATE TABLE LIKE ... USING ... ${serdeInfo.get.describe}", ctx)
    }

    // For "CREATE TABLE dst LIKE src ROW FORMAT SERDE xxx" which doesn't specify the file format,
    // it's a bit weird to use the default file format, but it's also weird to get file format
    // from the source table while the serde class is user-specified.
    // Here we require both serde and format to be specified, to avoid confusion.
    serdeInfo match {
      case Some(SerdeInfo(storedAs, formatClasses, serde, _)) =>
        if (storedAs.isEmpty && formatClasses.isEmpty && serde.isDefined) {
          throw QueryParsingErrors.rowFormatNotUsedWithStoredAsError(ctx)
        }
      case _ =>
    }

    val properties = Option(ctx.tableProps).map(visitPropertyKeyValues).getOrElse(Map.empty)
    val cleanedProperties = cleanTableProperties(ctx, properties)
    CreateTableLike(
      name = withIdentClause(ctx.target, UnresolvedIdentifier(_)),
      source = createUnresolvedTableOrView(ctx.source, "CREATE TABLE LIKE", allowTempView = true),
      location = location,
      provider = provider,
      serdeInfo = serdeInfo,
      properties = cleanedProperties,
      ifNotExists = ctx.EXISTS != null)
  }

  /**
   * Create a [[ScriptInputOutputSchema]].
   */
  override protected def withScriptIOSchema(
      ctx: ParserRuleContext,
      inRowFormat: RowFormatContext,
      recordWriter: StringLitContext,
      outRowFormat: RowFormatContext,
      recordReader: StringLitContext,
      schemaLess: Boolean): ScriptInputOutputSchema = {
    if (recordWriter != null || recordReader != null) {
      throw QueryParsingErrors.useDefinedRecordReaderOrWriterClassesError(ctx)
    }

    if (!conf.getConf(CATALOG_IMPLEMENTATION).equals("hive")) {
      super.withScriptIOSchema(
        ctx,
        inRowFormat,
        recordWriter,
        outRowFormat,
        recordReader,
        schemaLess)
    } else {
      def format(
          fmt: RowFormatContext,
          configKey: String,
          defaultConfigValue: String): ScriptIOFormat = fmt match {
        case c: RowFormatDelimitedContext =>
          getRowFormatDelimited(c)

        case c: RowFormatSerdeContext =>
          // Use a serde format.
          val SerdeInfo(None, None, Some(name), props) = visitRowFormatSerde(c)

          // SPARK-10310: Special cases LazySimpleSerDe
          val recordHandler = if (name == "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe") {
            Option(conf.getConfString(configKey, defaultConfigValue))
          } else {
            None
          }
          val finalProps = props ++ Seq("field.delim" -> props.getOrElse("field.delim", "\t"))
          (Seq.empty, Option(name), finalProps.toSeq, recordHandler)

        case null =>
          // Use default (serde) format.
          val name = conf.getConfString("hive.script.serde",
            "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe")
          val props = Seq(
            "field.delim" -> "\t",
            "serialization.last.column.takes.rest" -> "true")
          val recordHandler = Option(conf.getConfString(configKey, defaultConfigValue))
          (Nil, Option(name), props, recordHandler)
      }

      // The Writer uses inFormat to feed input data into the running script and
      // the reader uses outFormat to read the output from the running script,
      // this behavior is same with hive.
      val (inFormat, inSerdeClass, inSerdeProps, writer) =
        format(
          inRowFormat, "hive.script.recordwriter",
          "org.apache.hadoop.hive.ql.exec.TextRecordWriter")

      val (outFormat, outSerdeClass, outSerdeProps, reader) =
        format(
          outRowFormat, "hive.script.recordreader",
          "org.apache.hadoop.hive.ql.exec.TextRecordReader")

      ScriptInputOutputSchema(
        inFormat, outFormat,
        inSerdeClass, outSerdeClass,
        inSerdeProps, outSerdeProps,
        reader, writer,
        schemaLess)
    }
  }

  /**
   * Create a clause for DISTRIBUTE BY.
   */
  override protected def withRepartitionByExpression(
      ctx: QueryOrganizationContext,
      expressions: Seq[Expression],
      query: LogicalPlan): LogicalPlan = {
    RepartitionByExpression(expressions, query, None)
  }

  /**
   * Return the parameters for [[InsertIntoDir]] logical plan.
   *
   * Expected format:
   * {{{
   *   INSERT OVERWRITE [LOCAL] DIRECTORY
   *   [path]
   *   [OPTIONS table_property_list]
   *   select_statement;
   * }}}
   */
  override def visitInsertOverwriteDir(
      ctx: InsertOverwriteDirContext): InsertDirParams = withOrigin(ctx) {
    val options = Option(ctx.options).map(visitPropertyKeyValues).getOrElse(Map.empty)
    var storage = DataSource.buildStorageFormatFromOptions(options)

    val path = Option(ctx.path).map(x => string(visitStringLit(x))).getOrElse("")

    if (path.nonEmpty && storage.locationUri.nonEmpty) {
      throw QueryParsingErrors.directoryPathAndOptionsPathBothSpecifiedError(ctx)
    }
    if (path.isEmpty && storage.locationUri.isEmpty) {
      throw QueryParsingErrors.directoryPathMissingError(ctx)
    }

    if (!path.isEmpty) {
      val customLocation = Some(CatalogUtils.stringToURI(path))
      storage = storage.copy(locationUri = customLocation)
    }

    if (ctx.LOCAL() != null) {
      // assert if directory is local when LOCAL keyword is mentioned
      val scheme = Option(storage.locationUri.get.getScheme)
      scheme match {
        case Some(pathScheme) if (!pathScheme.equals("file")) =>
          throw QueryParsingErrors.unsupportedLocalFileSchemeError(ctx, pathScheme)
        case _ =>
          // force scheme to be file rather than fs.default.name
          val loc = Some(getUriBuilder(CatalogUtils.stringToURI(path)).scheme("file").build())
          storage = storage.copy(locationUri = loc)
      }
    }

    val provider = ctx.tableProvider.multipartIdentifier.getText

    (false, storage, Some(provider))
  }

  /**
   * Return the parameters for [[InsertIntoDir]] logical plan.
   *
   * Expected format:
   * {{{
   *   INSERT OVERWRITE [LOCAL] DIRECTORY
   *   path
   *   [ROW FORMAT row_format]
   *   [STORED AS file_format]
   *   select_statement;
   * }}}
   */
  override def visitInsertOverwriteHiveDir(
      ctx: InsertOverwriteHiveDirContext): InsertDirParams = withOrigin(ctx) {
    val serdeInfo = getSerdeInfo(
      Option(ctx.rowFormat).toSeq, Option(ctx.createFileFormat).toSeq, ctx)
    val path = string(visitStringLit(ctx.path))
    // The path field is required
    if (path.isEmpty) {
      operationNotAllowed("INSERT OVERWRITE DIRECTORY must be accompanied by path", ctx)
    }

    val default = HiveSerDe.getDefaultStorage(conf)
    val storage = toStorageFormat(Some(path), serdeInfo, ctx)
    val finalStorage = storage.copy(
      inputFormat = storage.inputFormat.orElse(default.inputFormat),
      outputFormat = storage.outputFormat.orElse(default.outputFormat),
      serde = storage.serde.orElse(default.serde))

    (ctx.LOCAL != null, finalStorage, Some(DDLUtils.HIVE_PROVIDER))
  }

  /**
   * Create a [[UnsetNamespacePropertiesCommand]] command.
   *
   * Expected format:
   * {{{
   *   ALTER (DATABASE|SCHEMA|NAMESPACE) database
   *   UNSET (DBPROPERTIES | PROPERTIES) ('key1', 'key2');
   * }}}
   */
  override def visitUnsetNamespaceProperties(
      ctx: UnsetNamespacePropertiesContext): LogicalPlan = withOrigin(ctx) {
    val properties = visitPropertyKeys(ctx.propertyList)
    val cleanedProperties = cleanNamespaceProperties(properties.map(_ -> "").toMap, ctx).keys.toSeq
    UnsetNamespacePropertiesCommand(
      withIdentClause(ctx.identifierReference(), UnresolvedNamespace(_)),
      cleanedProperties)
  }

  /**
   * Create an [[SetNamespaceCollation]] logical plan.
   *
   * For example:
   * {{{
   *   ALTER (DATABASE|SCHEMA|NAMESPACE) namespace DEFAULT COLLATION collation;
   * }}}
   */
  override def visitSetNamespaceCollation(ctx: SetNamespaceCollationContext): LogicalPlan = {
    withOrigin(ctx) {
      if (!SQLConf.get.schemaLevelCollationsEnabled) {
        throw QueryCompilationErrors.schemaLevelCollationsNotEnabledError()
      }
      SetNamespaceCollationCommand(
        withIdentClause(ctx.identifierReference, UnresolvedNamespace(_)),
        visitCollationSpec(ctx.collationSpec()))
    }
  }

  /**
   * Create a [[DescribeColumn]], [[DescribeRelation]], [[DescribeTablePartition]], or
   * [[DescribeRelationJsonCommand]] command.
   */
  override def visitDescribeRelation(ctx: DescribeRelationContext): LogicalPlan = withOrigin(ctx) {
    val isExtended = ctx.EXTENDED != null || ctx.FORMATTED != null
    val asJson = ctx.JSON != null
    if (asJson && !isExtended) {
      val tableName = ctx.identifierReference.getText.split("\\.").lastOption.getOrElse("table")
      throw QueryCompilationErrors.describeJsonNotExtendedError(tableName)
    }
    val relation = createUnresolvedTableOrView(
      ctx.identifierReference,
      "DESCRIBE TABLE",
      allowTempView = true,
      UnresolvedTableOrViewSearchPathMode.QueryLike)
    if (ctx.describeColName != null) {
      if (ctx.partitionSpec != null) {
        throw QueryParsingErrors.descColumnForPartitionUnsupportedError(ctx)
      } else if (asJson) {
        throw QueryCompilationErrors.describeColJsonUnsupportedError()
      } else {
        DescribeColumn(
          relation,
          UnresolvedAttribute(ctx.describeColName.nameParts.asScala.map(getIdentifierText).toSeq),
          isExtended)
      }
    } else {
      val rawSpec = if (ctx.partitionSpec != null) {
        // According to the syntax, visitPartitionSpec returns `Map[String, Option[String]]`.
        visitPartitionSpec(ctx.partitionSpec).map {
          case (key, Some(value)) => key -> value
          case (key, _) =>
            throw QueryParsingErrors.emptyPartitionKeyError(key, ctx.partitionSpec)
        }
      } else {
        Map.empty[String, String]
      }
      if (asJson) {
        // DescribeRelationJsonCommand uses the raw Map directly (V1 path only).
        DescribeRelationJsonCommand(relation, rawSpec, isExtended)
      } else if (rawSpec.nonEmpty) {
        DescribeTablePartition(relation, UnresolvedPartitionSpec(rawSpec), isExtended)
      } else {
        DescribeRelation(relation, isExtended)
      }
    }
  }

  /**
   * Overrides `SHOW PARTITIONS` parsing to intercept the `AS JSON` variant.
   *
   * When `AS JSON` is absent, parsing is delegated to the superclass
   * ([[AstBuilder#visitShowPartitions]]), which produces a [[ShowPartitions]] logical plan.
   *
   * When `AS JSON` is present, this method produces a [[ShowPartitionsJsonCommand]] directly -
   * a runnable command that returns partition metadata as a single-row JSON document.
   *
   * The syntax of using this command in SQL is:
   * {{{
   *   SHOW PARTITIONS multi_part_name [partition_spec] [AS JSON];
   * }}}
   */
  override def visitShowPartitions(ctx: ShowPartitionsContext): LogicalPlan = withOrigin(ctx) {
    if (ctx.JSON == null) return super.visitShowPartitions(ctx)
    val relation = createUnresolvedTable(ctx.identifierReference, "SHOW PARTITIONS AS JSON")
    val partitionKeys = Option(ctx.partitionSpec).map { specCtx =>
      UnresolvedPartitionSpec(visitNonOptionalPartitionSpec(specCtx), None)
    }
    ShowPartitionsJsonCommand(relation, partitionKeys.map(_.spec))
  }

  /**
   * Create a [[ShowTablePropertiesJsonCommand]] or [[ShowTableProperties]] command.
   *
   * When `AS JSON` is absent, parsing is delegated to the superclass
   * ([[AstBuilder#visitShowTblProperties]]), which produces a [[ShowTableProperties]] logical
   * plan.
   *
   * When `AS JSON` is present, this method produces a [[ShowTablePropertiesJsonCommand]]
   * directly, bypassing the [[ShowTableProperties]] logical node. Both V1 (session catalog)
   * and V2 tables/views are supported.
   *
   * The syntax of using this command in SQL is:
   * {{{
   *   SHOW TBLPROPERTIES multi_part_name[('propertyKey')] [AS JSON];
   * }}}
   */
  override def visitShowTblProperties(
      ctx: ShowTblPropertiesContext): LogicalPlan = withOrigin(ctx) {
    if (ctx.JSON == null) return super.visitShowTblProperties(ctx)
    val relation = createUnresolvedTableOrView(
      ctx.table, "SHOW TBLPROPERTIES AS JSON", allowTempView = true)
    ShowTablePropertiesJsonCommand(relation, Option(ctx.key).map(visitPropertyKeyOrStringLit))
  }

  override def visitShowProcedures(ctx: ShowProceduresContext): LogicalPlan = withOrigin(ctx) {
    val ns = if (ctx.identifierReference != null) {
      withIdentClause(ctx.identifierReference, UnresolvedNamespace(_))
    } else {
      CurrentNamespace
    }
    ShowProceduresCommand(ns)
  }

  override def visitShowNamespaces(ctx: ShowNamespacesContext): LogicalPlan = withOrigin(ctx) {
    val multiPart = Option(ctx.multipartIdentifier).map(visitMultipartIdentifier)
    ShowNamespacesCommand(
      UnresolvedNamespace(multiPart.getOrElse(Seq.empty[String])),
      Option(ctx.pattern).map(x => string(visitStringLit(x))))
  }

  /**
   * Create a [[ShowTablesJsonCommand]] or [[ShowTables]] command.
   */
  override def visitShowTables(ctx: ShowTablesContext): LogicalPlan = withOrigin(ctx) {
    if (ctx.JSON == null) return super.visitShowTables(ctx)
    val ns = if (ctx.identifierReference() != null) {
      withIdentClause(ctx.identifierReference, UnresolvedNamespace(_))
    } else {
      CurrentNamespace
    }
    val pattern = Option(ctx.pattern).map(x => string(visitStringLit(x)))
    ShowTablesJsonCommand(ns, pattern, isExtended = false)
  }

  /**
   * Create a [[ShowTablesJsonCommand]], [[ShowTablesExtended]], or [[ShowTablePartition]] command.
   */
  override def visitShowTableExtended(
      ctx: ShowTableExtendedContext): LogicalPlan = withOrigin(ctx) {
    val asJson = ctx.JSON != null
    if (asJson && ctx.partitionSpec != null) {
      throw QueryCompilationErrors.showTableExtendedJsonWithPartitionError()
    }
    if (!asJson || ctx.partitionSpec != null) return super.visitShowTableExtended(ctx)
    val ns = if (ctx.identifierReference() != null) {
      withIdentClause(ctx.identifierReference, UnresolvedNamespace(_))
    } else {
      CurrentNamespace
    }
    ShowTablesJsonCommand(ns, Some(string(visitStringLit(ctx.pattern))), isExtended = true)
  }

  override def visitDescribeProcedure(
      ctx: DescribeProcedureContext): LogicalPlan = withOrigin(ctx) {
    withIdentClause(ctx.identifierReference(), procIdentifier =>
      DescribeProcedureCommand(UnresolvedProcedure(procIdentifier)))
  }

  override def visitCreatePipelineInsertIntoFlow(
      ctx: CreatePipelineInsertIntoFlowContext): LogicalPlan = withOrigin(ctx) {
    val createPipelineFlowHeaderCtx = ctx.createPipelineFlowHeader()
    val ident = withIdentClause(createPipelineFlowHeaderCtx.flowName, UnresolvedIdentifier(_))
    val commentOpt = Option(createPipelineFlowHeaderCtx.commentSpec()).map(visitCommentSpec)
    val flowOperation = withInsertInto(ctx.insertInto(), visitQuery(ctx.query()),
      queryAliasCtx = null)
    CreateFlowCommand(
      name = ident,
      flowOperation = flowOperation,
      comment = commentOpt
    )
  }

  override def visitCreateFlowAutoCdc(
      ctx: CreateFlowAutoCdcContext): LogicalPlan = withOrigin(ctx) {
    val flowHeaderCtx = ctx.createPipelineFlowHeader()
    val ident = withIdentClause(flowHeaderCtx.flowName, UnresolvedIdentifier(_))
    val commentOpt = Option(flowHeaderCtx.commentSpec()).map(visitCommentSpec)
    val autoCdcInto = buildAutoCdcInto(ctx.autoCdcCommand())
    CreateFlowCommand(
      name = ident,
      flowOperation = autoCdcInto,
      comment = commentOpt
    )
  }

  override def visitCreatePipelineDataset(
      ctx: CreatePipelineDatasetContext): LogicalPlan = withOrigin(ctx) {
    val createPipelineDatasetHeaderCtx = ctx.createPipelineDatasetHeader()

    val syntaxTypeErrorStr = if (createPipelineDatasetHeaderCtx.materializedView() != null) {
      "MATERIALIZED VIEW"
    } else if (createPipelineDatasetHeaderCtx.streamingTable() != null) {
      "STREAMING TABLE"
    } else {
      // Should never be possible based on grammar definition.
      throw invalidStatement(ctx.getText, ctx)
    }

    val ifNotExists = createPipelineDatasetHeaderCtx.EXISTS() != null
    val provider = Option(ctx.tableProvider).map(_.multipartIdentifier.getText)
    val (colDefs, colConstraints) = Option(ctx.tableElementList()).map(visitTableElementList)
      .getOrElse((Nil, Nil))

    if (colConstraints.nonEmpty) {
      throw operationNotAllowed("Pipeline datasets do not currently support column constraints. " +
        "Please remove any CHECK, UNIQUE, PK, and FK constraints specified on the pipeline " +
        "dataset.", ctx)
    }

    val (partTransforms, partCols, bucketSpec,
    properties, options, location, comment, collation, serdeInfoOpt,
    clusterBySpec) = visitCreateTableClauses(ctx.createTableClauses())

    val partitioning =
      partitionExpressions(partTransforms, partCols, ctx) ++
        clusterBySpec.map(_.asTransform)

    // Because the createTableClauses grammar is reused for pipeline datasets but pipeline
    // datasets don't support bucketing, options, storage location, Hive SerDe, or a write
    // distribution and ordering, validate they are not set.
    if (bucketSpec.isDefined) {
      throw operationNotAllowed(s"Bucketing is not supported for CREATE $syntaxTypeErrorStr " +
        "statements. Please remove any bucket spec specified in the statement.", ctx)
    }
    if (options.options.nonEmpty) {
      throw operationNotAllowed(s"Options are not supported for CREATE $syntaxTypeErrorStr " +
        "statements. Please remove any OPTIONS lists specified in the statement.", ctx)
    }
    serdeInfoOpt.map(serdeInfo => if (serdeInfo.storedAs.nonEmpty) {
      throw operationNotAllowed(s"The STORED AS syntax is not supported for CREATE " +
        s"$syntaxTypeErrorStr statements. Consider using the Data Source based USING clause "
        + "instead.", ctx)
    } else {
      throw operationNotAllowed(s"Hive SerDe format options are not supported for CREATE " +
        s"$syntaxTypeErrorStr statements.", ctx)
    })
    if (location.nonEmpty) {
      throw operationNotAllowed(s"Specifying location is not supported for CREATE " +
        s"$syntaxTypeErrorStr statements. The storage location for a pipeline dataset is " +
        "managed by the pipeline itself.", ctx)
    }
    if (hasWriteClauses(ctx.createTableClauses())) {
      invalidStatement(
        s"CREATE $syntaxTypeErrorStr ... ${WriteDistributionAndOrdering.CLAUSES}", ctx)
    }

    val spec = TableSpec(
      properties = properties,
      provider = provider,
      options = Map.empty,
      location = location,
      comment = comment,
      collation = collation,
      serde = None,
      external = false,
      constraints = Seq.empty
    )

    val datasetIdentifier = withIdentClause(
      createPipelineDatasetHeaderCtx.identifierReference,
      UnresolvedIdentifier(_)
    )

    if (createPipelineDatasetHeaderCtx.materializedView() != null) {
      if (ctx.autoCdcBody() != null) {
        throw operationNotAllowed(
          "AUTO CDC is only supported for STREAMING TABLE, not MATERIALIZED VIEW.", ctx)
      }
      val query: ParserRuleContext = Option(ctx.query).getOrElse(
        throw operationNotAllowed(
          s"Unable to find query for CREATE $syntaxTypeErrorStr statement.", ctx)
      )
      CreateMaterializedViewAsSelect(
        name = datasetIdentifier,
        columns = colDefs,
        partitioning = partitioning,
        tableSpec = spec,
        query = plan(query),
        originalText = source(query),
        ifNotExists = ifNotExists
      )
    } else if (createPipelineDatasetHeaderCtx.streamingTable() != null) {
      if (ctx.autoCdcBody() != null) {
        val params = parseAutoCdcParams(ctx.autoCdcBody().autoCdcParameters())
        CreateStreamingTableAutoCdc(
          name = datasetIdentifier,
          columns = colDefs,
          partitioning = partitioning,
          tableSpec = spec,
          ifNotExists = ifNotExists,
          source = params.source,
          keys = params.keys,
          deleteCondition = params.deleteCondition,
          sequenceByExpr = params.sequencing,
          includeColumns = params.includeColumns,
          excludeColumns = params.excludeColumns,
          storedAsScdType = params.storedAsScdType,
          trackHistoryColumns = params.trackHistoryColumns,
          trackHistoryExceptColumns = params.trackHistoryExceptColumns,
          ignoreNullUpdates = params.ignoreNullUpdates,
          ignoreNullUpdatesColumns = params.ignoreNullUpdatesColumns,
          ignoreNullUpdatesExceptColumns = params.ignoreNullUpdatesExceptColumns
        )
      } else {
        Option(ctx.query) match {
          case Some(query) =>
            CreateStreamingTableAsSelect(
              name = datasetIdentifier,
              columns = colDefs,
              partitioning = partitioning,
              tableSpec = spec,
              query = plan(query),
              originalText = source(query),
              ifNotExists = ifNotExists
            )
          case None =>
            CreateStreamingTable(
              name = datasetIdentifier,
              columns = colDefs,
              partitioning = partitioning,
              tableSpec = spec,
              ifNotExists = ifNotExists
            )
        }
      }
    } else {
      // Should never be possible based on grammar definition.
      throw invalidStatement(ctx.getText, ctx)
    }
  }
}
