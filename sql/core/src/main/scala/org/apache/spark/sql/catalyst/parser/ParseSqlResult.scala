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

package org.apache.spark.sql.catalyst.parser

import java.util.{Locale, UUID}

import scala.collection.immutable.VectorMap
import scala.collection.mutable
import scala.jdk.CollectionConverters._

import org.antlr.v4.runtime.{ParserRuleContext, TokenStreamRewriter}
import org.antlr.v4.runtime.tree.{ParseTree, Trees}
import org.json4s._
import org.json4s.jackson.JsonMethods.{compact, parse => parseJson, render}

import org.apache.spark.{
  ErrorMessageFormat, SparkRuntimeException, SparkThrowable, SparkThrowableHelper
}
import org.apache.spark.sql.{AnalysisException, SaveMode}
import org.apache.spark.sql.catalyst.{SqlScriptingContextManager, TableIdentifier}
import org.apache.spark.sql.catalyst.analysis._
import org.apache.spark.sql.catalyst.catalog.{HiveTableRelation, SessionCatalog}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.trees.{CurrentOrigin, Origin, SQLQueryContext, TreeNodeTag}
import org.apache.spark.sql.catalyst.util.{removeInternalMetadata, CharVarcharUtils}
import org.apache.spark.sql.catalyst.util.TypeUtils.toSQLId
import org.apache.spark.sql.classic.{SparkSession => ClassicSparkSession}
import org.apache.spark.sql.connector.catalog.{
  AnalysisCatalogManager, CatalogManager, CatalogV2Util, Identifier, PathElement,
  SupportsNamespaces, TableCatalog, ViewCatalog
}
import org.apache.spark.sql.errors.{
  QueryCompilationErrors, QueryExecutionErrors, SqlScriptingErrors
}
import org.apache.spark.sql.exceptions.SqlScriptingException
import org.apache.spark.sql.execution.{
  CommandExecutionMode, QueryExecution, SparkSqlAstBuilder, SparkSqlParser
}
import org.apache.spark.sql.execution.command.{
  AlterViewAsCommand,
  CreateDataSourceTableCommand,
  CreateTableCommand,
  CreateTableLikeCommand,
  CreateViewCommand,
  DataWritingCommand,
  DescribeQueryCommand,
  DescribeRelationJsonCommand,
  DropTableCommand,
  DropTempViewCommand,
  ExplainCommand,
  LeafRunnableCommand,
  V1CreateTableAsSelectCommand
}
import org.apache.spark.sql.execution.datasources.{
  CreateTempViewUsing, DataSource, InsertIntoDataSourceCommand,
  InsertIntoHadoopFsRelationCommand, LogicalRelation
}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.metricview.logical.ResolvedMetricView
import org.apache.spark.sql.types.{ArrayType, BooleanType, DataType, MapType, StructType}

/**
 * Mode for [[ParseSqlResult.fromSql]]. `PARSE` is unresolved. `ANALYZE` types
 * the select list and fully qualifies resolved relations and routines.
 */
object ParseSqlMode {
  val Parse = "PARSE"
  val Analyze = "ANALYZE"

  def parse(value: String): Option[String] = value.trim.toUpperCase(Locale.ROOT) match {
    case Parse => Some(Parse)
    case Analyze => Some(Analyze)
    case _ => None
  }
}

/**
 * Optional ANALYZE-only context for [[ParseSqlResult.fromSql]]. An absent value
 * keeps the invoker's session setting. A value applies to one call and never
 * changes the session.
 */
case class ParseSqlAnalyzeContext(
    catalog: Option[String] = None,
    schema: Option[String] = None,
    path: Option[String] = None,
    variables: Seq[(String, String)] = Nil,
    relations: Seq[(String, String)] = Nil,
    parameterMarkers: Seq[(String, String)] = Nil)

object ParseSqlAnalyzeContext {
  val empty: ParseSqlAnalyzeContext = ParseSqlAnalyzeContext()
}

/**
 * Parses a SQL batch string and returns a compact JSON array describing its
 * statements. `PARSE` mode is unresolved (no catalog resolution). `ANALYZE`
 * mode also types selected columns and fully qualifies relation / routine
 * names using the active session catalog. ANALYZE uses the invoker's current
 * catalog, schema, and SQL path unless the call gives its own, and never
 * changes them.
 *
 * Uses a stock [[SparkSqlParser]] (ThreadLocal) so statement coverage matches
 * the default production parser (EXPLAIN / SET / ADD JAR / temp views / etc.).
 * Session-specific [[org.apache.spark.sql.SparkSessionExtensions]] parser
 * wrappers are intentionally not applied: `parse_sql` must evaluate on
 * executors without a session, so only the stock parser is available under
 * distributed eval.
 *
 * Every statement object includes its 1-based character `start` in the
 * original batch and its character `length`, excluding surrounding
 * whitespace and the terminating semicolon. Characters are Unicode code
 * points (Spark SQL `length()` / UTF-8 strings): a supplementary-plane
 * emoji is one character. Java `String` offsets are UTF-16 (emoji = 2);
 * ANTLR `CodePointCharStream` offsets are already code points (emoji = 1).
 * The splitter maps ANTLR indexes to UTF-16 for `substring`; JSON converts
 * those spans back to code points. On success it also includes
 * `parse_success`, the statement
 * identifier/code (ISO/IEC 9075-2:2023 Table 39), and omits unused optional
 * fields (`target_table_references`, `source_table_references`,
 * `function_references`, `select_list`, `parameter_markers`) when empty. On
 * parse failure the statement object contains `parse_success: false` with
 * source location and a nested STANDARD-format error object, and parsing
 * continues with later statements. Nested `queryContext` uses the STANDARD
 * renderer, with script origins relative to the nested statement. View and EXECUTE IMMEDIATE
 * bodies keep their own text; `start` is relative to the original batch. An empty or
 * closed-comment-only batch produces an empty array. PARSE converts
 * [[ParseException]] / [[SqlScriptingException]] to JSON.
 * ANALYZE also reports non-internal analysis errors as JSON;
 * unexpected / internal failures propagate so the function fails.
 * Nested error locations are statement-relative Unicode code points.
 */
object ParseSqlResult {

  private case class CursorSyntax(refs: PlanReferences, columns: Seq[JObject])
  private val cursorSyntaxTag = TreeNodeTag[CursorSyntax]("parseSqlCursorSyntax")
  private case class OpenedCursor(parsed: LogicalPlan, analyzed: LogicalPlan)

  private class BatchParser extends SparkSqlParser {
    import SqlBaseParser._

    // The declaration and its enclosing blocks share this parsed node within one fromSql call.
    def cursorSyntax(d: DeclareCursor): CursorSyntax = d.getTagValue(cursorSyntaxTag).getOrElse {
      val syntax = parseCursorSyntax(d.queryText)
      d.setTagValue(cursorSyntaxTag, syntax)
      syntax
    }

    // DECLARE stores SQL text, not a child plan. Inspect its syntax without binding any names.
    private def parseCursorSyntax(text: String): CursorSyntax = parse(text) { p =>
      val ctx = p.singleQuery()
      val locations = new SubstituteParmsAstBuilder().extractParameterLocations(ctx)
      val names = locations.namedParameterLocations.toSeq.sortBy(_._2.map(_.start).min).map(_._1)
      val markers = markerJson(names, locations.positionalParameterLocations.size)
      withErrorHandling(ctx, Some(text)) {
        // Unlike expression markers, literal-only markers have no AST until OPEN substitutes
        // their values. Do not visit them as numbers, data types, string literals, etc.
        try {
          val literals = if (markers.isEmpty) Nil else {
            Trees.findAllRuleNodes(ctx, RULE_parameterMarker).asScala.toSeq
          }
          val unknown = if (literals.nonEmpty) UUID.randomUUID().toString.replace("-", "") else ""
          def unknownName(name: String): Boolean = unknown.nonEmpty && name.contains(unknown)
          val query = if (literals.isEmpty) astBuilder.visitSingleQuery(ctx) else {
            cursorShape(p, literals, unknown)
          }
          val refs = collectPlanReferences(query)
          val columns = collectSelectList(query).map { col =>
            val parts = (col \ "name").children.collect { case JString(s) => s }
            if (parts.exists(unknownName)) JObject("name" -> partsToJArray(Nil)) else col
          }
          CursorSyntax(refs.copy(sourceTables = refs.sourceTables.filterNot(_.exists(unknownName)),
            pathNames = refs.pathNames.filterNot(unknownName),
            routines = refs.routines.filterNot(_.parts.exists(unknownName)),
            parameterMarkers = markers), columns)
        } catch {
          // The grammar can accept a body whose AST builder rejects it (e.g. DECIMAL(99)).
          // That error belongs to OPEN. Without a buildable plan we can still report the markers.
          case e: SparkThrowable with Throwable if !isInternalError(e) =>
            CursorSyntax(PlanReferences(Nil, Nil, Set.empty, Nil, markers), Nil)
        }
      }
    }

    // Keep the stock AST's CTE scoping, projection and routine rules, including special syntax
    // such as JSON_VALUE. String-built names that depend on a marker are tagged and omitted.
    // This plan is for collecting syntax only; it is never passed to analysis or execution.
    private def cursorShape(
        p: SqlBaseParser,
        literals: Seq[ParseTree],
        unknown: String): LogicalPlan = {
      val rewriter = new TokenStreamRewriter(p.getTokenStream)
      literals.map { marker =>
        val slot = marker.getParent.asInstanceOf[ParserRuleContext]
        val ancestors = Trees.getAncestors(marker).asScala
        ancestors.reverseIterator.collectFirst {
          // Precision and scale, or a bucket numerator and denominator, are not independent.
          case c: PrimitiveDataTypeContext => (c, "INT")
          case c: SampleByBucketContext => (c, "0 PERCENT")
          case c: SampleByPercentileContext => (c, "0 PERCENT")
          case c: IntervalContext => (c, "INTERVAL '1' DAY")
        }.getOrElse {
          val inName = ancestors.exists {
            case _: IdentifierLiteralContext | _: IdentifierReferenceContext |
                 _: FunctionNameContext => true
            case f: FunctionCallContext => f.functionName().identFunc != null
            case _ => false
          }
          val value = if (slot.isInstanceOf[ParameterIntegerValueContext]) {
            "1"
          } else if (inName) {
            s"'__${unknown}_${slot.start.getTokenIndex}'"
          } else {
            "'1'"
          }
          (slot, value)
        }
      }.distinct.foreach { case (site, value) =>
        rewriter.replace(site.start, site.stop, s" $value ")
      }
      parseQuery(rewriter.getText())
    }
  }

  private val parser = ThreadLocal.withInitial(() => new BatchParser)

  // IDENTIFIER(expr)(args) has no routine name until the analyzer invokes its builder.
  // Retain the call it builds so OPEN can report the routine in source order without
  // evaluating expr again or guessing the routine from its resolved implementation.
  private class OpenedRoutine[A, R](build: (Seq[String], Seq[A]) => R)
    extends ((Seq[String], Seq[A]) => R) {
    var result: Option[R] = None

    override def apply(name: Seq[String], args: Seq[A]): R = {
      val call = build(name, args)
      result = Some(call)
      call
    }
  }

  private class CursorQueryParser extends SparkSqlParser {
    def parseCursor(
        text: String,
        params: AnalyzeParameterContext): LogicalPlan = parseWithParameters(text, params) { p =>
      // Substitution has finished. A type-only argument can bind as an expression, but it does
      // not provide a value for literal-only grammar such as TABLESAMPLE or DECIMAL precision.
      if (params.deferredPositions.nonEmpty) p.parameter_substitution_enabled = false
      val ctx = p.singleQuery()
      withErrorHandling(ctx, Some(text))(astBuilder.visitSingleQuery(ctx))
    }

    override val astBuilder: SparkSqlAstBuilder = new SparkSqlAstBuilder {
      override protected def withFuncIdentClause(
          ctx: SqlBaseParser.FunctionNameContext,
          args: Seq[Expression],
          builder: (Seq[String], Seq[Expression]) => Expression): Expression =
        super.withFuncIdentClause(ctx, args, new OpenedRoutine(builder))

      override protected def withFuncIdentClause(
          ctx: SqlBaseParser.FunctionNameContext,
          args: Seq[LogicalPlan],
          builder: (Seq[String], Seq[LogicalPlan]) => LogicalPlan): LogicalPlan =
        super.withFuncIdentClause(ctx, args, new OpenedRoutine(builder))
    }
  }

  private val cursorQueryParser = ThreadLocal.withInitial(() => new CursorQueryParser)

  /** Parse `sql` as a batch and render the JSON result array. */
  def fromSql(
      sql: String,
      mode: String = ParseSqlMode.Parse,
      context: ParseSqlAnalyzeContext = ParseSqlAnalyzeContext.empty): String = {
    val split = parser.get().splitStatementsWithPositions(sql)
    val statements = split.completeStatements ++ split.partialStatement
    val spans = statementSpans(sql, statements)
    val json = if (mode == ParseSqlMode.Analyze) {
      analyzeBatch(statements, spans, context)
    } else {
      JArray(statements.zip(spans).map { case (segment, span) =>
        parsePlanOrError(segment, span) match {
          case ParseFailed(errorObj) => errorObj
          case Parsed(script: CompoundBody) =>
            val nested = mutable.ListBuffer.empty[JObject]
            walkScript(script, None, { (plan, origin, _, _) =>
              nested += successJson(plan, None, None, None, nestedSpan(span, origin))
              None
            })
            scriptJson(successJson(script, None, None, None, span), nested.toSeq,
              analyzeMode = false)
          case Parsed(plan) =>
            successJson(plan, analyzed = None, analyzeError = None, None, span)
        }
      }.toList)
    }
    compact(render(json))
  }

  private sealed trait ParsedStatement
  private case class Parsed(plan: LogicalPlan) extends ParsedStatement
  private case class ParseFailed(errorObj: JObject) extends ParsedStatement

  /**
   * Parse every statement, then analyze each against the invoker session, or against the call's
   * own catalog, schema and path when the context gives one. A call-local registry carries known
   * variable types and relation schemas across statements without executing them.
   */
  private def analyzeBatch(
      statements: Seq[PositionedSqlStatement],
      spans: Seq[StatementSpan],
      context: ParseSqlAnalyzeContext): JArray = {
    val parsed = statements.zip(spans).map { case (segment, span) =>
      parsePlanOrError(segment, span)
    }
    val session = ClassicSparkSession.getActiveSession
      .getOrElse(throw QueryExecutionErrors.parseSqlAnalyzeRequiresSession())
    val (analyzerOpt, callConf) =
      if (context.catalog.isEmpty && context.schema.isEmpty && context.path.isEmpty) {
        (None, None)
      } else {
        val (analyzer, conf) = contextAnalyzer(session, context)
        (Some(analyzer), conf)
      }
    // Overlay names are canonicalized, and reported names qualified, by the catalog manager
    // the batch analyzes with.
    val analyzer = analyzerOpt.getOrElse(session.sessionState.analyzer)
    val analysisMgr = analyzer.catalogManager
    // A bad overlay spec is reported on every statement, like an analysis error.
    val overlays = try {
      val variables = context.variables.map(parseKnownVariable).map { case (name, dataType) =>
        SuppliedVariableRegistry.canonicalize(name) -> dataType
      }
      checkDistinctIdentities("variables",
        variables.map(_._1).zip(context.variables.map(_._1)),
        SuppliedVariableRegistry.sameIdentity(_, _, SQLConf.get.resolver))
      val relations = context.relations.map { spec =>
        val (name, schema) = parseKnownRelation(spec)
        val identity = try {
          SuppliedRelationRegistry.canonicalize(analysisMgr, name)
        } catch {
          // A name the call's catalog cannot hold, such as spark_catalog.t, is a bad entry.
          case _: AnalysisException =>
            throw QueryExecutionErrors.invalidParseSqlContext("relations", spec._1)
        }
        identity -> SuppliedRelation(Some(schema), SuppliedRelation.Unspecified)
      }
      checkDistinctIdentities("relations",
        relations.map(_._1).zip(context.relations.map(_._1)),
        SuppliedNames.sameName(_, _, SQLConf.get.resolver))
      val markers = context.parameterMarkers.map(parseKnownParameterMarker)
      // A repeated named marker is ambiguous, but each `?` binds the next positional marker.
      checkDistinctIdentities("parameter_markers",
        markers.zip(context.parameterMarkers.map(_._1)).collect {
          case ((name, _), text) if name != "?" => Seq(name) -> text
        },
        _ == _)
      scala.Right(new AnalyzeState(
        session, analysisMgr, analyzerOpt, markers, variables, relations))
    } catch {
      case e: SparkRuntimeException => scala.Left(e)
    }
    val emptyScope = AnalysisScope(session, analyzer, Nil)
    def statement(
        state: Either[SparkThrowable with Throwable, AnalyzeState],
        plan: LogicalPlan,
        span: StatementSpan,
        scopes: List[LocalScope],
        isCondition: Boolean = false): (JObject, Option[LogicalPlan]) = state match {
      case scala.Left(e) => (successJson(plan, None, Some(e), Some(emptyScope), span), None)
      case scala.Right(s) => s.statement(plan, span, scopes, isCondition)
    }
    // The batch is analyzed on its own: a SQL script that calls parse_sql does
    // not lend it its locals or cursors, and CALL is not run.
    SqlScriptingContextManager.create(null).runWith {
      InvokeProcedures.withoutInvocation {
        inCallConf(callConf) {
          JArray(parsed.zip(spans).map {
            case (ParseFailed(errorObj), _) => errorObj
            case (Parsed(script: CompoundBody), span) =>
              val base = successJson(script, None, None, None, span)
              val state = overlays.flatMap(_.forScript(base \ "parameter_markers"))
              val nested = mutable.ListBuffer.empty[JObject]
              walkScript(script, state.toOption, { (plan, origin, scopes, isCondition) =>
                val (json, analyzed) =
                  statement(state, plan, nestedSpan(span, origin), scopes, isCondition)
                nested += json
                analyzed
              })
              scriptJson(base, nested.toSeq, analyzeMode = true,
                error = state.swap.toOption.map(errorObject(_, span)))
            case (Parsed(plan), span) => statement(overlays, plan, span, Nil)._1
          }.toList)
        }
      }
    }
  }

  /** Analyze `plan`, including nested EXPLAIN / DESCRIBE QUERY payloads. */
  private def analyzePlan(
      session: ClassicSparkSession,
      analyzerOpt: Option[Analyzer],
      plan: LogicalPlan): LogicalPlan = {
    // Checked here, before QueryExecution, because QueryExecution executes a script (also
    // when named parameter markers wrap it) as soon as analysis starts. A script under a
    // supervising command is refused by the recursive call below.
    if (QueryExecution.isUnresolvedPlanSqlScript(plan)) {
      throw QueryExecutionErrors.parseSqlAnalyzeUnsupportedScript()
    }
    val toAnalyze = plan match {
      case s: SupervisingCommand =>
        s.withTransformedSupervisedPlan(inner => analyzePlan(session, analyzerOpt, inner))
      case other => other
    }
    new QueryExecution(
      session,
      toAnalyze,
      mode = CommandExecutionMode.SKIP,
      analyzerOpt = analyzerOpt).analyzed
  }

  /**
   * Run `f` under the call's conf when the call gives its own SQL path. The copy enables the
   * path feature for this call only; the invoker's conf is not changed.
   */
  private def inCallConf[T](conf: Option[SQLConf])(f: => T): T = conf match {
    case Some(c) => SQLConf.withExistingConf(c)(f)
    case None => f
  }

  /**
   * The analyzer for one ANALYZE call with `current_catalog` / `current_schema` /
   * `current_path` overrides, and the conf to run it under when the call gives a path.
   * The session is not changed: the call gets its own catalog manager, v1 catalog and conf.
   */
  private def contextAnalyzer(
      session: ClassicSparkSession,
      context: ParseSqlAnalyzeContext): (Analyzer, Option[SQLConf]) = {
    val state = session.sessionState
    val mgr = state.catalogManager
    val invokerCatalog = mgr.currentCatalog.name()
    val target = context.catalog.map(checkedContextValue("current_catalog", _))
      .map(mgr.catalog)
      .getOrElse(mgr.currentCatalog)
    val catalogName = target.name()
    val isSession = CatalogV2Util.isSessionCatalog(target)
    val switched = catalogName != invokerCatalog
    val namespace: Array[String] = context.schema match {
      case Some(schema) => checkedNamespace(schema, isSession)
      case None if switched =>
        if (isSession) Array(state.conf.defaultDatabase) else target.defaultNamespace()
      case None => mgr.currentNamespace
    }
    // Only a schema the caller names is checked. A namespace derived from the catalog or the
    // invoker is not, as with USE CATALOG, because a catalog's default namespace need not exist.
    target match {
      case ns: SupportsNamespaces
          if context.schema.isDefined && !isSession && !ns.namespaceExists(namespace) =>
        throw QueryCompilationErrors.noSuchNamespaceError(catalogName +: namespace)
      case _ =>
    }
    val v1 = perCallSessionCatalog(session)
    if (isSession) {
      // Only a schema the caller names must exist. A namespace taken from the invoker is kept as
      // it is, so a database dropped since the invoker made it current does not fail the call.
      if (context.schema.isDefined) {
        v1.setCurrentDatabase(namespace.head)
      } else {
        v1.setCurrentDatabaseWithNameCheck(namespace.head, _ => ())
      }
    }
    val callConf = context.path.map { _ =>
      val copy = state.conf.clone()
      copy.setConf(SQLConf.PATH_ENABLED, true)
      copy
    }
    // PATH in the call's path means the invoker's path, as in SET PATH. CURRENT_SCHEMA
    // stays a marker that resolves against the call's schema.
    val pathOverride = (context.path, callConf) match {
      case (Some(path), Some(conf)) => callPathOverride(path, conf, mgr)
      case _ => None
    }
    val analysisMgr = new AnalysisCatalogManager(mgr, catalogName, namespace, v1, pathOverride)
    // Unqualified function lookups in the per-call v1 catalog follow this call's path, so the
    // catalog manager is bound to it once both exist.
    v1.bindCatalogManagerForSessionFunctionKinds(analysisMgr)
    val analyzer = state.analyzer.withCatalogManager(analysisMgr)
    (analyzer, callConf)
  }

  /**
   * The SQL path of one call. A blank path clears it to the conf default, as `SET PATH`
   * does. A path that expands to nothing does the same.
   */
  private def callPathOverride(
      path: String,
      conf: SQLConf,
      mgr: CatalogManager): Option[Option[Seq[CatalogManager.SessionPathEntry]]] = {
    if (path.trim.isEmpty) {
      Some(None)
    } else {
      val elements = try {
        parser.get().parsePathElements(path)
      } catch {
        case _: ParseException =>
          throw QueryExecutionErrors.invalidParseSqlContext("current_path", path)
      }
      val expanded = PathElement.validateNoStaticDuplicates(
        PathElement.expand(elements, conf, mgr),
        conf.caseSensitiveAnalysis)
      if (expanded.isEmpty) Some(None) else Some(Some(expanded))
    }
  }

  private def checkedContextValue(parameter: String, value: String): String = {
    if (value.trim.isEmpty) {
      throw QueryExecutionErrors.invalidParseSqlContext(parameter, value)
    }
    value
  }

  /** A `current_schema` value as a namespace. The session catalog takes one part. */
  private def checkedNamespace(schema: String, isSession: Boolean): Array[String] = {
    val parts = try {
      parser.get().parseMultipartIdentifier(checkedContextValue("current_schema", schema))
    } catch {
      case _: ParseException =>
        throw QueryExecutionErrors.invalidParseSqlContext("current_schema", schema)
    }
    if (parts.isEmpty || (isSession && parts.length != 1)) {
      throw QueryExecutionErrors.invalidParseSqlContext("current_schema", schema)
    }
    parts.toArray
  }

  /**
   * Rejects an entry whose identity an earlier entry already has: the call could not tell which of
   * the two the analysis would use. `entries` pairs each identity with the text it came from.
   */
  private def checkDistinctIdentities(
      parameter: String,
      entries: Seq[(Seq[String], String)],
      sameAs: (Seq[String], Seq[String]) => Boolean): Unit = {
    entries.zipWithIndex.foreach { case ((identity, text), i) =>
      val repeated = entries.take(i).exists { case (other, _) =>
        sameAs(other, identity)
      }
      if (repeated) {
        throw QueryExecutionErrors.invalidParseSqlContextDuplicate(parameter, text)
      }
    }
  }

  /** A v1 catalog copy with the invoker's temp views and current database. */
  private def perCallSessionCatalog(session: ClassicSparkSession): SessionCatalog = {
    val state = session.sessionState
    val catalog = new SessionCatalog(
      () => session.sharedState.externalCatalog,
      () => session.sharedState.globalTempViewManager,
      state.functionRegistry,
      state.tableFunctionRegistry,
      state.newHadoopConf(),
      state.sqlParser,
      state.resourceLoader,
      state.catalog.functionExpressionBuilder)
    state.catalog.copyStateTo(catalog)
    // Persistent function loads are served by the session catalog, see sessionCatalog.
    catalog.sessionCatalog = Some(state.catalog)
    catalog
  }

  /** INTERNAL_ERROR / SQLSTATE XX are Spark bugs, not analysis results. */
  private def isInternalError(e: SparkThrowable): Boolean =
    e.isInternalError || Option(e.getSqlState).exists(_.startsWith("XX"))

  /** One source per parser invocation, shared by every nested span in a script. */
  private class StatementSource(val sql: String) {
    val length: Int = sql.codePointCount(0, sql.length)

    // Only error rendering needs a slice. Index a supplementary-character script at most once.
    private lazy val codePoints = sql.codePoints().toArray

    def slice(offset: Int, size: Int): String = {
      if (length == sql.length) sql.substring(offset, offset + size)
      else new String(codePoints, offset, size)
    }
  }

  /** `start` is 1-based in the batch; `offset` is 0-based in the parser's source. */
  private case class StatementSpan(
      start: Int,
      length: Int,
      source: StatementSource,
      offset: Int = 0) {
    def text: String = source.slice(offset, length)
  }

  /**
   * Code-point `start` for each statement in one forward pass over `batch`.
   * Statements are in source order, so prefix counts are not repeated.
   */
  private def statementSpans(
      batch: String,
      statements: Seq[PositionedSqlStatement]): Seq[StatementSpan] = {
    var lastUtf16 = 0
    var lastCp = 0
    statements.map { segment =>
      lastCp += batch.codePointCount(lastUtf16, segment.start)
      lastUtf16 = segment.start
      val source = new StatementSource(segment.statement)
      StatementSpan(lastCp + 1, source.length, source)
    }
  }

  /**
   * Span of a statement nested in a SQL script. Parser origins are ANTLR code-point offsets into
   * the enclosing top-level statement.
   */
  private def nestedSpan(parent: StatementSpan, origin: Origin): StatementSpan =
    (origin.startIndex, origin.stopIndex) match {
      case (Some(from), Some(to))
          if from >= parent.offset && from <= to && to - parent.offset < parent.length =>
        StatementSpan(parent.start + (from - parent.offset), to - from + 1, parent.source, from)
      case _ => parent
    }

  /** A lexical SQL script scope whose locals and cursors are known so far. */
  private final class LocalScope(val label: String) {
    private var declared = VectorMap.empty[String, DataType]
    var cursors = Map.empty[String, SuppliedCursor]
    private var changed = Set.empty[String]

    def declare(name: String, dataType: DataType): Unit =
      declared = declared.updated(SuppliedVariableRegistry.variableNameKey(name), dataType)
    def contains(name: String): Boolean = declared.contains(name)

    def snapshot: SuppliedLocalScope = SuppliedLocalScope(label, declared.toList, cursors)

    def fork(): LocalScope = {
      val result = new LocalScope(label)
      result.declared = declared
      result.cursors = cursors
      result
    }

    def putCursor(name: String, cursor: SuppliedCursor): Unit = {
      cursors += name -> cursor
      changed += name
    }

    // A branch contributes its final state for each changed name once, even after redeclarations.
    def cursorChanges: List[(String, SuppliedCursor)] =
      changed.iterator.map(name => name -> cursors(name)).toList

    def joinCursors(paths: Seq[List[(String, SuppliedCursor)]]): Unit = {
      val pathCount = paths.size
      paths.flatten.groupMap(_._1)(_._2).foreach { case (name, definitions) =>
        val common = definitions.reduce(_.join(_))
        val joined = if (definitions.size == pathCount) common else {
          // Arms that did not touch this name still carry its entry state.
          cursors.get(name).fold(common.copy(definite = false))(_.join(common))
        }
        putCursor(name, joined)
      }
    }
  }

  private type ScriptStatementVisitor =
    (LogicalPlan, Origin, List[LocalScope], Boolean) => Option[LogicalPlan]

  private case class KnownBindings(
      variables: Seq[(Seq[String], DataType)],
      relations: Seq[(Seq[String], SuppliedRelation)]) {
    def intersect(other: KnownBindings, unchangedOnly: Boolean = false): KnownBindings = {
      def common[T](
          left: Seq[(Seq[String], T)],
          right: Seq[(Seq[String], T)])(
          same: (Seq[String], Seq[String]) => Boolean): Seq[(Seq[String], T)] = {
        if (left eq right) {
          left
        } else {
          left.filter { entry =>
            // Recording a definition makes a fresh pair, retaining untouched pairs. A definition
            // of the same type on the first iteration might infer a new type on the next one.
            right.exists { candidate =>
              (entry eq candidate) || (!unchangedOnly &&
                same(entry._1, candidate._1) && entry._2 == candidate._2)
            }
          }
        }
      }
      lazy val resolver = SQLConf.get.resolver
      KnownBindings(
        common(variables, other.variables)(SuppliedVariableRegistry.sameIdentity(_, _, resolver)),
        common(relations, other.relations)(SuppliedNames.sameName(_, _, resolver)))
    }
  }

  /**
   * Walk a SQL script without executing it. Visit the SQL statements and control-flow conditions,
   * whether or not the interpreter would reach them, but not control-only nodes. A BEGIN ... END
   * block opens a local scope (named by its label); a FOR loop opens a scope named by its loop
   * variable that declares one local per query column, as the interpreter does. Exception handler
   * bodies are visited after the statements of their block. A simple CASE is visited as one
   * `operand = value` condition per WHEN, as the interpreter evaluates it.
   *
   * Bindings propagate in order through ordinary blocks. After IF or CASE only identical
   * bindings on every arm survive, including a no-op arm for a missing ELSE. Cursor names are
   * tracked separately from their bodies: FETCH and CLOSE need a definite name, but OPEN also
   * needs a single query text. Conditional names can still shadow an outer cursor. Loops are
   * visited once for coverage; after a loop only unchanged bindings are certain.
   * Handlers start with bindings unchanged along the normal path of their block. EXIT handler
   * outcomes join the normal exit; a CONTINUE handler can resume in the middle of the block, so
   * only untouched bindings survive that block. We do not execute conditions, replay iterations
   * or simulate exception dispatch at each leaf. Forgetting a stand-in allows catalog lookup.
   */
  private def walkScript(
      script: CompoundBody,
      state: Option[AnalyzeState],
      visit: ScriptStatementVisitor): Unit = {
    val empty = KnownBindings(Nil, Nil)
    def snapshot: KnownBindings = state.fold(empty)(_.snapshot)
    def restore(saved: KnownBindings): Unit = state.foreach(_.restore(saved))

    // Collect only the intersection, not every intermediate state. Nested loops/handlers also
    // contribute their intermediate states to the enclosing region.
    var invariant: Option[KnownBindings] = None
    def stableDuring(f: => Unit): KnownBindings = {
      val outer = invariant
      invariant = state.map(_.snapshot)
      f
      val stable = invariant.getOrElse(empty)
      invariant = outer.map(_.intersect(stable, unchangedOnly = true))
      stable
    }

    def alternatives[A](arms: Seq[A], entry: KnownBindings, fallback: Option[KnownBindings])(
        walkArm: A => Unit): Unit = {
      var common = fallback
      arms.foreach { arm =>
        restore(entry)
        walkArm(arm)
        val exit = snapshot
        common = Some(common.fold(exit)(_.intersect(exit)))
      }
      common.foreach(restore)
    }

    // Visit even the suffix after a jump, but do not assume it ran at the target's exit.
    // Jump targets are loops (whose additions are conditional) or blocks (which pop their scope).
    // Only batch-wide bindings need to travel with the jump.
    val jumps = mutable.Map.empty[String, KnownBindings]
    def jump(label: String): Unit = state.foreach { _ =>
      val exit = snapshot
      jumps.update(label, jumps.get(label).fold(exit)(_.intersect(exit)))
    }
    def joinJumps(label: Option[String]): Unit =
      label.flatMap(jumps.remove).foreach(exit => restore(snapshot.intersect(exit)))

    def walk(node: CompoundPlanStatement, scopes: List[LocalScope]): Unit = {
      def statement(
          plan: LogicalPlan,
          origin: Origin,
          isCondition: Boolean,
          localScopes: List[LocalScope] = scopes): Option[LogicalPlan] = {
        val analyzed = visit(plan, origin, localScopes, isCondition)
        invariant = invariant.map(_.intersect(snapshot, unchangedOnly = true))
        analyzed
      }
      def walkCondition(s: SingleStatement): Unit =
        statement(s.parsedPlan, s.origin, isCondition = true)
      def branches(bodies: Seq[CompoundBody], otherwise: Option[CompoundBody]): Unit = {
        val scope = scopes.head
        val entry = snapshot
        val paths = Seq.newBuilder[List[(String, SuppliedCursor)]]
        if (otherwise.isEmpty) paths += Nil
        alternatives(bodies ++ otherwise, entry, Option.when(otherwise.isEmpty)(entry)) { body =>
          val arm = scope.fork()
          walk(body, arm :: scopes.tail)
          paths += arm.cursorChanges
        }
        scope.joinCursors(paths.result())
      }
      def loop(label: Option[String])(f: List[LocalScope] => Unit): Unit = {
        val iteration = scopes.head.fork()
        restore(stableDuring { f(iteration :: scopes.tail) })
        scopes.head.joinCursors(Seq(Nil, iteration.cursorChanges))
        joinJumps(label)
      }
      node match {
        case s: SingleStatement =>
          statement(s.parsedPlan, s.origin, isCondition = false)
        case body: CompoundBody =>
          val inner = if (body.isScope) {
            new LocalScope(body.label.getOrElse("")) :: scopes
          } else {
            scopes
          }
          if (body.handlers.isEmpty) {
            body.collection.foreach(walk(_, inner))
          } else {
            def walkHandledBlock(): Unit = {
              // Handlers are active from block entry. Successful cursor declarations just
              // register their text, but a failed declaration or a variable initializer can
              // dispatch before later cursors are declared.
              var handlerCursors = inner.head.cursors
              var inSafeHeader = true
              val handlerEntry = stableDuring {
                body.collection.foreach {
                  case s: SingleStatement if inSafeHeader =>
                    val resolved =
                      statement(s.parsedPlan, s.origin, isCondition = false, localScopes = inner)
                    resolved match {
                      case Some(_: DeclareCursor) => handlerCursors = inner.head.cursors
                      case Some(v: CreateVariable) =>
                        inSafeHeader = v.defaultExpr.child match {
                          case _: Literal => true
                          case c: Cast if c.child.isInstanceOf[Literal] =>
                            Cast.canUpCast(c.child.dataType, c.dataType)
                          case _ => false
                        }
                      case _ => inSafeHeader = false
                    }
                  case child =>
                    inSafeHeader = false
                    walk(child, inner)
                }
              }
              // Later declarations may shadow an outer cursor before an exception is raised.
              val handlerScope = inner.head.fork()
              handlerScope.cursors = handlerCursors
              val later = inner.head.cursorChanges.filterNot { case (name, cursor) =>
                handlerCursors.get(name).contains(cursor)
              }
              handlerScope.joinCursors(Seq(Nil, later))
              alternatives(body.handlers, handlerEntry, Some(snapshot)) { handler =>
                // A single-statement handler can itself be a DECLARE without a BEGIN scope.
                walk(handler, handlerScope.fork() :: inner.tail)
              }
              inner.head.cursors = handlerScope.cursors
            }
            if (body.handlers.exists(_.handlerType == ExceptionHandlerType.CONTINUE)) {
              restore(stableDuring { walkHandledBlock() })
            } else {
              walkHandledBlock()
            }
          }
          joinJumps(body.label)
        case handler: ExceptionHandler if handler.body.isScope =>
          walk(handler.body, scopes)
        case handler: ExceptionHandler =>
          // A single-statement handler body carries the origin of the whole DECLARE ... HANDLER;
          // its parsed plan has the statement's own span.
          handler.body.collection.foreach {
            case s: SingleStatement =>
              val origin = s.parsedPlan.origin
              val span = if (origin.startIndex.isDefined && origin.stopIndex.isDefined) {
                origin
              } else {
                s.origin
              }
              statement(s.parsedPlan, span, isCondition = false)
            case other => walk(other, scopes)
          }
        case i: IfElseStatement =>
          i.conditions.foreach(walkCondition)
          branches(i.conditionalBodies, i.elseBody)
        case c: SearchedCaseStatement =>
          c.conditions.foreach(walkCondition)
          branches(c.conditionalBodies, c.elseBody)
        case c: SimpleCaseStatement =>
          c.conditionExpressions.foreach { e =>
            val equal = EqualTo(c.caseVariableExpression, e)
            val plan = Project(Seq(Alias(equal, "condition")()), OneRowRelation())
            statement(plan, e.origin, isCondition = true)
          }
          branches(c.conditionalBodies, c.elseBody)
        case w: WhileStatement =>
          walkCondition(w.condition)
          loop(w.label) { walk(w.body, _) }
        case r: RepeatStatement =>
          loop(r.label) { iteration =>
            walk(r.body, iteration)
            statement(r.condition.parsedPlan, r.condition.origin, isCondition = true,
              localScopes = iteration)
          }
        case l: LoopStatement =>
          loop(l.label) { walk(l.body, _) }
        case f: ForStatement =>
          val analyzed = statement(f.query.parsedPlan, f.query.origin, isCondition = false)
          val loopScope = new LocalScope(f.variableName.getOrElse(UUID.randomUUID().toString))
          analyzed.foreach(_.output.foreach(a => loopScope.declare(a.name, a.dataType)))
          restore(stableDuring { walk(f.body, loopScope :: scopes) })
          joinJumps(f.label)
        case l: LeaveStatement => jump(l.label)
        case i: IterateStatement => jump(i.label)
        case _: ErrorCondition =>
      }
    }
    walk(script, Nil)
  }

  /** The types known at this point in one batch, shared by its top-level and nested statements. */
  private final class AnalyzeState(
      session: ClassicSparkSession,
      mgr: CatalogManager,
      analyzerOpt: Option[Analyzer],
      markers: Seq[(String, DataType)],
      private var variables: Seq[(Seq[String], DataType)],
      private var relations: Seq[(Seq[String], SuppliedRelation)]) {

    def snapshot: KnownBindings = KnownBindings(variables, relations)

    def restore(saved: KnownBindings): Unit = {
      variables = saved.variables
      relations = saved.relations
    }

    // SparkSession.sql checks marker forms across the whole script before it rejects positional
    // arguments. Checking only at a leaf could accept a mixture or bind the first value twice.
    def forScript(used: JValue): Either[SparkThrowable with Throwable, AnalyzeState] = {
      try {
        if ((used \ "named") != JNothing && (used \ "unnamed_count") != JNothing) {
          throw QueryCompilationErrors.invalidQueryMixedQueryParameters()
        }
        if (markers.exists(_._1 == "?")) {
          throw SqlScriptingErrors.positionalParametersAreNotSupportedWithSqlScripting()
        }
        scala.Right(this)
      } catch {
        case e: SparkThrowable with Throwable if !isInternalError(e) => scala.Left(e)
      }
    }

    def statement(
        plan: LogicalPlan,
        span: StatementSpan,
        scopes: List[LocalScope],
        isCondition: Boolean = false): (JObject, Option[LogicalPlan]) = {
      val scope = AnalysisScope(session, analyzerOpt.getOrElse(session.sessionState.analyzer),
        relations.map(_._1))
      val (result, failure, opened) = try {
        val (analyzed, query) = CallAnalyzerRegistry.create(analyzerOpt).runWith {
          SuppliedVariableRegistry.create(variables).runWith {
            SuppliedRelationRegistry.create(relations).runWith {
              SuppliedLocalScopeRegistry.create(scopes.reverse.map(_.snapshot)).runWith {
                val resolved = analyze(session, analyzerOpt, resolveTempDrop(plan), markers)
                if (isCondition) checkCondition(resolved, span)
                (resolved, openedCursorBody(resolved))
              }
            }
          }
        }
        // Record only effects possible on paths where the analyzed statement succeeds.
        record(analyzed, scopes)
        (Some(analyzed), None, query)
      } catch {
        case e: SparkThrowable with Throwable if !isInternalError(e) => (None, Some(e), None)
      }
      (successJson(plan, result, failure, Some(scope), span, opened), result)
    }

    // A dynamic OPEN's USING expressions were resolved with script locals hidden. At execution
    // the cursor body sees the OPEN site's locals again. Follow only commands that would run it:
    // an OPEN inside EXPLAIN, for example, does not open the cursor.
    @scala.annotation.tailrec
    private def openedCursorBody(plan: LogicalPlan): Option[OpenedCursor] = plan match {
      case ExecuteImmediateCommand(payload) => openedCursorBody(payload)
      case OpenCursor(ref: CursorReference, args, names) =>
        val name = ref.scopeLabel.toSeq :+ ref.normalizedName
        if (SuppliedLocalScopeRegistry.lookupCursor(name).exists(!_.uniqueBody)) {
          throw new AnalysisException("PARSE_SQL_ANALYZE_AMBIGUOUS_CURSOR",
            Map("cursorName" -> toSQLId(ref.nameParts)), ref.origin)
        }
        Some(analyzeOpenCursor(ref.definition, args, names))
      case _ => None
    }

    private def recordCursor(d: DeclareCursor, scope: Option[LocalScope]): Unit = {
      val name = SuppliedVariableRegistry.variableNameKey(d.cursorName)
      def reject(condition: String): Nothing =
        throw new AnalysisException(condition, Map("cursorName" -> toSQLId(d.cursorName)), d.origin)
      val local = scope.getOrElse(reject("CURSOR_OUTSIDE_SCRIPT"))
      val declaration = SuppliedCursor(d.queryText)
      local.cursors.get(name).foreach { previous =>
        if (previous.definite) reject("CURSOR_ALREADY_EXISTS")
        // Where the cursor existed it keeps its body; everywhere else DECLARE installs this one.
        local.putCursor(name, previous.join(declaration).copy(definite = true))
        reject("PARSE_SQL_ANALYZE_AMBIGUOUS_CURSOR")
      }
      local.putCursor(name, declaration)
    }

    /**
     * OPEN resolves USING expressions in its own scope. The cursor query has a separate marker
     * namespace: only those arguments, never the outer script's supplied markers, bind it.
     * Keep literals, but stand in for every other permitted argument by type, without eval.
     */
    private def analyzeOpenCursor(
        definition: CursorDefinition,
        args: Seq[Expression],
        names: Seq[String]): OpenedCursor = {
      val legacy = SQLConf.get.legacyParameterSubstitutionConstantsOnly
      val arguments = args.map {
        // Literal.sql drops complex types on NULL, and CAST cannot spell element nullability.
        case lit @ Literal(null, _: ArrayType | _: MapType | _: StructType) =>
          lit -> !legacy
        case lit: Literal => lit -> false
        case e if e.foldable || e.isInstanceOf[VariableReference] =>
          Literal.create(null, e.dataType) -> !legacy
        case e => throw QueryCompilationErrors.unsupportedParameterExpression(e)
      }
      val text = definition.queryText
      // Repeated aliases must select the last argument's value and deferred status together.
      val normalized = HybridParameterContext.normalize(arguments, names)(identity)
      val values = normalized.map(_._1)
      val deferred = normalized.indices.filter(i => normalized(i)._2)
      val params = AnalyzeParameterContext(HybridParameterContext(values, names), deferred.toSet)
      val origin = Origin(
        objectType = Some(CursorDefinition.OriginObjectType),
        objectName = Some(definition.name),
        sqlText = Some(text),
        startIndex = Some(0),
        stopIndex = Some(text.codePointCount(0, text.length) - 1))
      CurrentOrigin.withOrigin(origin) {
        val query = try {
          cursorQueryParser.get().parseCursor(text, params)
        } catch {
          // The parameter pre-parser supplies its own contexts (e.g. for an unbound marker).
          case e: AnalysisException if !isInternalError(e) =>
            throw e.copy(context = e.getQueryContext.map {
              case c: SQLQueryContext
                  if c.originObjectType.isEmpty && c.sqlText.exists(_ eq text) =>
                c.copy(originObjectType = origin.objectType, originObjectName = origin.objectName)
              case c => c
            })
        }
        val bound = if (arguments.nonEmpty && legacy) {
          val optional = SQLConf.get.optionalReferencesEnabled &&
            OptionalReferences.hasOptionalReferences(query)
          // Legacy positional binding uses the original argument order even for repeated names.
          GeneralParameterizedQuery(query, arguments.map(_._1), names, optional)
        } else if (deferred.nonEmpty) {
          // The pre-parser already validated the original argument list against optional markers.
          GeneralParameterizedQuery(
            query, deferred.map(values), deferred.map(names), hasOptionalReferences = false)
        } else {
          query
        }
        OpenedCursor(query, analyzePlan(session, analyzerOpt, bound))
      }
    }

    private def sameName(left: Seq[String], right: Seq[String]): Boolean =
      SuppliedNames.sameName(left, right, SQLConf.get.resolver)

    private def tempIdentity(parts: Seq[String]): Option[Seq[String]] = {
      if (parts.length == 1 || CatalogManager.isSessionQualifiedViewName(parts)) {
        Some(sessionIdent(parts.last))
      } else if (parts.length == 2 && mgr.v1SessionCatalog.isGlobalTempViewDB(parts.head)) {
        Some(Seq(mgr.v1SessionCatalog.globalTempDatabase, parts.last))
      } else {
        None
      }
    }

    // DROP of a bare name prefers a temp view, even when it exists only in this call. Bind just
    // this command's identifier, so its reported target agrees with the overlay being removed.
    private def resolveTempDrop(plan: LogicalPlan): LogicalPlan = plan match {
      case d @ (_: DropTable | _: DropView) if relations.nonEmpty =>
        def bind(child: LogicalPlan): LogicalPlan = child match {
          case u @ UnresolvedIdentifier(parts, _) =>
            if (tempIdentity(parts).exists(id => relations.exists(r => sameName(r._1, id)))) {
              val ident = Identifier.of(parts.init.toArray, parts.last)
              ResolvedIdentifier(FakeSystemCatalog, ident)
            } else {
              u
            }
          case p: PlanWithUnresolvedIdentifier =>
            p.copy(planBuilder = (parts, children) => bind(p.planBuilder(parts, children)))
          case other => other
        }
        d.withNewChildren(d.children.map(bind))
      case _ => plan
    }

    private def relationExists(id: Seq[String]): Boolean = relations.exists(r =>
      sameName(r._1, id)) || {
      if (CatalogManager.isSessionQualifiedViewName(id)) {
        mgr.v1SessionCatalog.getRawTempView(id.last).isDefined
      } else if (id.length == 2 && mgr.v1SessionCatalog.isGlobalTempViewDB(id.head)) {
        mgr.v1SessionCatalog.getRawGlobalTempView(id.last).isDefined
      } else {
        val catalog = mgr.catalog(id.head)
        val ident = Identifier.of(id.tail.init.toArray, id.last)
        (catalog match {
          case t: TableCatalog => t.tableExists(ident)
          case _ => false
        }) || (catalog match {
          case v: ViewCatalog => v.viewExists(ident)
          case _ => false
        })
      }
    }

    private def createMode(ifNotExists: Boolean, replace: Boolean = false): SaveMode = {
      if (ifNotExists) SaveMode.Ignore
      else if (replace) SaveMode.Overwrite
      else SaveMode.ErrorIfExists
    }

    private def carriedKind(id: Seq[String]): Option[SuppliedRelation.Kind] =
      SuppliedNames.find(relations, id, SQLConf.get.resolver).map(_.kind)

    private def create(
        id: Seq[String],
        schema: => Option[StructType],
        mode: SaveMode,
        kind: SuppliedRelation.Kind = SuppliedRelation.Table): Unit = mode match {
      case SaveMode.Ignore | SaveMode.Append if relationExists(id) =>
        // Neither IF NOT EXISTS nor appending data changes the schema of an existing relation.
      case SaveMode.ErrorIfExists if relationExists(id) =>
        if (CatalogManager.isSessionQualifiedViewName(id) ||
            id.length == 2 && mgr.v1SessionCatalog.isGlobalTempViewDB(id.head)) {
          throw new TempTableAlreadyExistsException(toSQLId(Seq(id.last)))
        }
        throw new TableAlreadyExistsException(id)
      case _ =>
        if (mode == SaveMode.Overwrite) {
          (kind, carriedKind(id)) match {
            case (SuppliedRelation.View, Some(SuppliedRelation.Table)) =>
              throw QueryCompilationErrors.unsupportedCreateOrReplaceViewOnTableError(id, true)
            case (SuppliedRelation.Table, Some(SuppliedRelation.View)) =>
              throw new TableAlreadyExistsException(id)
            case _ =>
          }
        }
        putRelation(id, schema, kind)
    }

    private def putRelation(
        id: Seq[String],
        schema: Option[StructType],
        kind: SuppliedRelation.Kind): Unit = {
      relations = (id -> SuppliedRelation(schema, kind)) +:
        relations.filterNot(r => sameName(r._1, id))
    }

    private def createV2Table(c: V2CreateTablePlan): Unit = c.name match {
      case ResolvedIdentifier(catalog: TableCatalog, ident) =>
        val id = catalogIdentParts(catalog.name(), ident)
        def schema: Option[StructType] = c match {
          case t: V2CreateTableAsSelectPlan =>
            Some(ctasSchema(t.query.schema, catalog.useNullableQuerySchema()))
          case _ => Option.when(c.columns.nonEmpty)(c.tableSchema)
        }
        def replace(orCreate: Boolean): Unit = {
          if (!orCreate && (carriedKind(id).contains(SuppliedRelation.View) ||
              !relationExists(id))) {
            throw QueryCompilationErrors.cannotReplaceMissingTableError(catalog.name(), ident)
          }
          create(id, schema, SaveMode.Overwrite)
        }
        c match {
          case t: CreateTable => create(id, schema, createMode(t.ignoreIfExists))
          case t: CreateTableAsSelect => create(id, schema, createMode(t.ignoreIfExists))
          case t: ReplaceTable => replace(t.orCreate)
          case t: ReplaceTableAsSelect => replace(t.orCreate)
          case _ =>
        }
      case _ =>
    }

    private def viewSchema(
        id: Seq[String],
        query: LogicalPlan,
        columns: Seq[(String, Option[String])]): StructType = {
      val names = columns.map(_._1)
      if (names.isEmpty) {
        query.schema
      } else {
        if (names.length > query.output.length) {
          throw QueryCompilationErrors.cannotCreateViewNotEnoughColumnsError(id, names, query)
        } else if (names.length < query.output.length) {
          throw QueryCompilationErrors.cannotCreateViewTooManyColumnsError(id, names, query)
        }
        DataWritingCommand.logicalPlanOutputWithNames(query, names).toStructType
      }
    }

    private def createV2View(v: CreateView, catalog: ViewCatalog, ident: Identifier): Unit = {
      val id = catalogIdentParts(catalog.name(), ident)
      val carried = carriedKind(id)
      // A caller-supplied schema establishes existence but not kind. Where kind matters, the
      // catalog can still tell us whether this identity names a real view or table.
      def hasKind(kind: SuppliedRelation.Kind)(inCatalog: => Boolean): Boolean = carried match {
        case None | Some(SuppliedRelation.Unspecified) => inCatalog
        case Some(found) => found == kind
      }
      def viewExists: Boolean = hasKind(SuppliedRelation.View)(catalog.viewExists(ident))
      def tableExists: Boolean = hasKind(SuppliedRelation.Table) {
        catalog match {
          case tables: TableCatalog => tables.tableExists(ident)
          case _ => false
        }
      }

      // CreateV2ViewExec skips schema validation only for an existing view. A table collision
      // is handled after validation, including for IF NOT EXISTS and OR REPLACE.
      if (v.allowExisting && viewExists) return
      val schema = viewSchema(id, v.query, v.userSpecifiedColumns)
      if (v.allowExisting) {
        if (carried.isDefined || tableExists) return
      } else if (v.replace) {
        if (tableExists) {
          throw QueryCompilationErrors.unsupportedCreateOrReplaceViewOnTableError(id, true)
        }
      } else if (carried.isDefined || tableExists || viewExists) {
        throw QueryCompilationErrors.viewAlreadyExistsError(id)
      }
      putRelation(id, Some(schema), SuppliedRelation.View)
    }

    private def ctasSchema(schema: StructType, nullable: Boolean): StructType = {
      val raw = CharVarcharUtils.getRawSchema(removeInternalMetadata(schema), SQLConf.get)
      if (nullable) raw.asNullable else raw
    }

    private def drop(id: Seq[String], isView: Boolean): Unit = {
      carriedKind(id) match {
        case Some(SuppliedRelation.Table) if isView =>
          throw QueryCompilationErrors.wrongCommandForObjectTypeError(
            "DROP VIEW", "VIEW", toSQLId(id), "TABLE", "DROP TABLE")
        case Some(SuppliedRelation.View) if !isView =>
          throw QueryCompilationErrors.wrongCommandForObjectTypeError(
            "DROP TABLE", "TABLE", toSQLId(id), "VIEW", "DROP VIEW")
        case _ =>
      }
      relations = relations.filterNot(r => sameName(r._1, id))
    }

    private def recordDeclaration(c: CreateVariable, scope: Option[LocalScope]): Unit = {
      // Use the analyzed names, including those computed by IDENTIFIER. As in CreateVariableExec,
      // validate the whole list before adding any names: a failed DECLARE may not shadow a
      // previously visible variable or leave its earlier declarators in scope.
      val names = c.names.map { r =>
        val ident = r.asInstanceOf[ResolvedIdentifier].identifier
        SuppliedVariableRegistry.variableNameKey(ident.name())
      }
      val seen = mutable.HashSet.empty[String]
      def reject(condition: String, name: String): Nothing = {
        val parts = scope.map(s => Seq(s.label, name)).getOrElse(sessionIdent(name))
        throw new AnalysisException(condition, Map("variableName" -> toSQLId(parts)), c.origin)
      }
      def exists(name: String): Boolean = scope match {
        case Some(local) => local.contains(name)
        case None =>
          variables.exists(_._1 == sessionIdent(name)) ||
            mgr.tempVariableManager.get(Seq(name)).isDefined
      }
      names.foreach { name =>
        if (!seen.add(name)) reject("DUPLICATE_VARIABLE_NAME_INSIDE_DECLARE", name)
        if (!c.replace && exists(name)) reject("VARIABLE_ALREADY_EXISTS", name)
      }
      val dataType = c.defaultExpr.child.dataType
      scope match {
        case Some(local) => names.foreach(local.declare(_, dataType))
        case None =>
          val additions = names.map(name => sessionIdent(name) -> dataType)
          variables = additions ++ variables.filterNot(v => additions.exists(_._1 == v._1))
      }
    }

    /**
     * Record only the direct command's type or schema. Other effects (including ALTER, USE, SET
     * and commands inside EXPLAIN or EXECUTE IMMEDIATE) are not simulated. Catalog-only DDL
     * still analyzes against real objects; CREATE LIKE gets its schema from its catalog source.
     * DROP removes a stand-in and never hides or removes the underlying catalog object.
     */
    private def record(analyzed: LogicalPlan, scopes: List[LocalScope]): Unit = analyzed match {
      case d: DeclareCursor => recordCursor(d, scopes.headOption)
      case c: CreateVariable => recordDeclaration(c, scopes.headOption)
      case DropVariable(ResolvedIdentifier(_, ident), _) if scopes.isEmpty =>
        val id = SuppliedVariableRegistry.sessionIdentity(ident.name())
        variables = variables.filterNot(_._1 == id)
      case c: CreateDataSourceTableCommand =>
        create(persistedTableParts(c.table.identifier),
          Option.when(c.table.schema.nonEmpty)(c.table.schema),
          createMode(c.ignoreIfExists))
      case c: CreateTableCommand =>
        create(persistedTableParts(c.table.identifier),
          Option.when(c.table.schema.nonEmpty)(c.table.schema),
          createMode(c.ignoreIfExists))
      case c: V1CreateTableAsSelectCommand =>
        val output = DataWritingCommand.logicalPlanOutputWithNames(c.query, c.outputColumnNames)
        create(persistedTableParts(c.tableIdentifier),
          Some(ctasSchema(output.toStructType, c.useNullableQuerySchema)), c.mode)
      case c: V2CreateTablePlan => createV2Table(c)
      case c: CreateTableLikeCommand =>
        create(persistedTableParts(c.targetTable),
          Some(mgr.v1SessionCatalog.getTempViewOrPermanentTableMetadata(c.sourceTable).schema),
          createMode(c.ifNotExists))
      case c @ CreateTableLike(ResolvedIdentifier(catalog, ident), source, _, _, _, _, _) =>
        create(catalogIdentParts(catalog.name(), ident), Some(source match {
          case v: ResolvedTempView => v.metadata.schema
          case _ => source.schema
        }), createMode(c.ifNotExists))
      case v: CreateViewCommand =>
        val id = v.viewType match {
          case LocalTempView => sessionIdent(v.name.table)
          case GlobalTempView => Seq(mgr.v1SessionCatalog.globalTempDatabase, v.name.table)
          case PersistedView => persistedTableParts(v.name)
        }
        // CreateViewCommand validates the column list even when IF NOT EXISTS is a no-op.
        val schema = viewSchema(id, v.plan, v.userSpecifiedColumns)
        create(id, Some(schema), createMode(v.allowExisting, v.replace), SuppliedRelation.View)
      case v: CreateView => v.child match {
        case ResolvedIdentifier(catalog: ViewCatalog, ident) => createV2View(v, catalog, ident)
        case _ =>
      }
      case v: CreateTempViewUsing =>
        val id = if (v.global) {
          Seq(mgr.v1SessionCatalog.globalTempDatabase, v.tableIdent.table)
        } else {
          sessionIdent(v.tableIdent.table)
        }
        create(id, v.userSpecifiedSchema,
          createMode(ifNotExists = false, replace = v.replace), SuppliedRelation.View)
      case d: DropTempViewCommand =>
        val parts = d.ident.namespace().toSeq :+ d.ident.name()
        // DROP TABLE may also drop a local or global temporary view.
        tempIdentity(parts).foreach(drop(_, isView = true))
      case d: DropTableCommand => drop(persistedTableParts(d.tableName), d.isView)
      case DropTable(ResolvedIdentifier(catalog, ident), _, _) =>
        drop(catalogIdentParts(catalog.name(), ident), isView = false)
      case DropView(ResolvedIdentifier(catalog, ident), _) =>
        drop(catalogIdentParts(catalog.name(), ident), isView = true)
      case _ =>
    }
  }

  private def checkCondition(analyzed: LogicalPlan, span: StatementSpan): Unit = {
    if (analyzed.output.map(_.dataType) != Seq(BooleanType)) {
      val text = span.text
      val origin = Origin(
        startIndex = Some(0),
        stopIndex = Some(span.length - 1),
        sqlText = Some(text))
      throw SqlScriptingErrors.invalidBooleanStatement(origin, text)
    }
  }

  /**
   * JSON for a SQL script: the script's own statement object plus a `statements` array with one
   * object per SQL statement and control-flow condition, ordered by `start`. In ANALYZE mode
   * the script succeeds only with valid bindings and successful nested statements, and its
   * table / routine references are the union of the qualified nested ones.
   */
  private def scriptJson(
      base: JObject,
      nested: Seq[JObject],
      analyzeMode: Boolean,
      error: Option[JObject] = None): JObject = {
    val ordered = nested.zipWithIndex.sortBy { case (obj, index) =>
      val start = obj \ "start" match {
        case JInt(n) => n.toInt
        case _ => 0
      }
      (start, index)
    }.map(_._1)
    val refKeys = Seq("target_table_references", "source_table_references", "function_references")
    val fields = if (!analyzeMode) {
      base.obj
    } else {
      val analyzeSuccess = "analyze_success" -> JBool(
        error.isEmpty && ordered.forall(o => (o \ "analyze_success") == JBool(true)))
      val nestedRefs = refKeys.flatMap { key =>
        val refs = ordered.flatMap(o => o \ key match {
          case JArray(values) => values
          case _ => Nil
        }).distinct
        if (refs.isEmpty) None else Some(key -> JArray(refs.toList))
      }
      val kept = base.obj.filterNot(f => refKeys.contains(f._1))
      val (head, tail) = kept.splitAt(kept.indexWhere(_._1 == "statement_code") + 1)
      head ++ (analyzeSuccess +: nestedRefs) ++ tail ++ error.map("error" -> _)
    }
    JObject(fields :+ ("statements" -> JArray(ordered.toList)))
  }

  /** Parsed plan, or parse-failure JSON for this statement. */
  private def parsePlanOrError(
      segment: PositionedSqlStatement,
      span: StatementSpan): ParsedStatement = {
    val sql = segment.statement
    try {
      // Do not inherit the outer query's origin from the parse_sql expression.
      // Errors and parsed nodes refer to the individual statement.
      val origin = if (sql.nonEmpty) {
        Origin(
          startIndex = Some(0),
          stopIndex = Some(span.length - 1),
          sqlText = Some(sql))
      } else {
        Origin(sqlText = Some(sql))
      }
      CurrentOrigin.withOrigin(origin) {
        Parsed(parser.get().parsePlan(sql))
      }
    } catch {
      case e: ParseException =>
        ParseFailed(errorJson(e, span))
      case e: SqlScriptingException =>
        ParseFailed(errorJson(e, span))
    }
  }

  /**
   * Analyze `plan` without executing it. Scripts never reach QueryExecution, which runs
   * a script when analysis starts; [[analyzePlan]] refuses them before that.
   */
  private def analyze(
      session: ClassicSparkSession,
      analyzerOpt: Option[Analyzer],
      plan: LogicalPlan,
      markers: Seq[(String, DataType)]): LogicalPlan = {
    // Refuse a script before any binding wraps it, as [[analyzePlan]] does after.
    if (QueryExecution.isUnresolvedPlanSqlScript(plan)) {
      throw QueryExecutionErrors.parseSqlAnalyzeUnsupportedScript()
    }
    analyzePlan(session, analyzerOpt, bindSuppliedParameterMarkers(plan, markers))
  }

  private def parseKnownVariable(spec: (String, String)): (Seq[String], DataType) = {
    val (name, typeDdl) = spec
    val parts = parseKnownName(name, "variables")
    // A session variable has at most three parts (system.session.v), a local two (proc.p).
    val maxParts = if (SuppliedVariableRegistry.isSessionName(parts)) 3 else 2
    if (parts.length > maxParts) {
      throw QueryExecutionErrors.invalidParseSqlContext("variables", name)
    }
    val dataType = try {
      DataType.fromDDL(typeDdl)
    } catch {
      case e: SparkThrowable if !e.isInternalError =>
        throw QueryExecutionErrors.invalidParseSqlContext("variables", typeDdl)
    }
    (parts, dataType)
  }

  private def parseKnownRelation(spec: (String, String)): (Seq[String], StructType) = {
    val (name, schemaDdl) = spec
    val parts = parseKnownName(name, "relations")
    val dataType = try {
      DataType.fromDDL(schemaDdl)
    } catch {
      case e: SparkThrowable if !e.isInternalError =>
        throw QueryExecutionErrors.invalidParseSqlContext("relations", schemaDdl)
    }
    dataType match {
      case schema: StructType if schema.nonEmpty => (parts, schema)
      case _ =>
        throw QueryExecutionErrors.invalidParseSqlContext("relations", schemaDdl)
    }
  }

  private def parseKnownName(name: String, parameter: String): Seq[String] = {
    val parts = try {
      parser.get().parseMultipartIdentifier(name)
    } catch {
      case _: ParseException =>
        throw QueryExecutionErrors.invalidParseSqlContext(parameter, name)
    }
    if (parts.isEmpty) {
      throw QueryExecutionErrors.invalidParseSqlContext(parameter, name)
    }
    parts
  }

  private def parseKnownParameterMarker(spec: (String, String)): (String, DataType) = {
    val (name, typeDdl) = spec
    val dataType = try {
      DataType.fromDDL(typeDdl)
    } catch {
      case e: SparkThrowable if !e.isInternalError =>
        throw QueryExecutionErrors.invalidParseSqlContext("parameter_markers", typeDdl)
    }
    val trimmed = name.trim
    if (trimmed == "?") {
      ("?", dataType)
    } else {
      val parts = parseKnownName(trimmed, "parameter_markers")
      if (parts.length != 1) {
        throw QueryExecutionErrors.invalidParseSqlContext("parameter_markers", name)
      }
      (parts.head, dataType)
    }
  }

  /**
   * Bind each caller-supplied marker to a typed NULL literal through [[BindParameters]], for
   * analysis only. A marker in a position that must be a non-null constant, such as LIMIT or
   * OFFSET, therefore fails analysis. Markers the plan does not use leave it unchanged.
   */
  private def bindSuppliedParameterMarkers(
      plan: LogicalPlan,
      markers: Seq[(String, DataType)]): LogicalPlan = plan match {
    // EXPLAIN and DESCRIBE QUERY hold the statement they supervise, so its markers are bound there.
    case s: SupervisingCommand if markers.nonEmpty =>
      s.withTransformedSupervisedPlan(bindSuppliedParameterMarkers(_, markers))
    case _ => bindOwnParameterMarkers(plan, markers)
  }

  private def bindOwnParameterMarkers(
      plan: LogicalPlan,
      markers: Seq[(String, DataType)]): LogicalPlan = {
    val used = if (markers.isEmpty) None else collectPlanReferences(plan).parameterMarkers
    if (used.isEmpty) {
      plan
    } else {
      // The bound values are built during constant folding of parse_sql, so they would
      // otherwise inherit the outer call's origin. Build them without one, so an error on a
      // marker does not report the outer query text as its context.
      def nullValue(dataType: DataType): Literal =
        CurrentOrigin.withOrigin(Origin()) { Literal.create(null, dataType) }
      val namedArgs = markers.collect {
        case (name, dataType) if name != "?" => name -> nullValue(dataType)
      }
      val posArgs = markers.collect {
        case ("?", dataType) => nullValue(dataType)
      }
      val usesNamed = used.exists(m => (m \ "named") != JNothing)
      val usesPos = used.exists(m => (m \ "unnamed_count") != JNothing)
      val wrapped = if (usesNamed && namedArgs.nonEmpty) {
        NameParameterizedQuery(plan, namedArgs.toMap)
      } else if (usesPos && posArgs.nonEmpty) {
        // Same flag as the session's sql(text, args) path, so the unused-argument check agrees.
        PosParameterizedQuery(plan, posArgs,
          SQLConf.get.optionalReferencesEnabled && OptionalReferences.hasOptionalReferences(plan))
      } else {
        plan
      }
      BindParameters(wrapped)
    }
  }

  /**
   * The session, the analyzer one ANALYZE call resolves names with, and the canonical
   * identities of the relations the call supplies.
   */
  private case class AnalysisScope(
      session: ClassicSparkSession,
      analyzer: Analyzer,
      suppliedIdentities: Seq[Seq[String]]) {
    def catalogManager: CatalogManager = analyzer.catalogManager
    def catalog: SessionCatalog = catalogManager.v1SessionCatalog

    def isSupplied(identity: Seq[String]): Boolean =
      suppliedIdentities.exists(SuppliedNames.sameName(_, identity, SQLConf.get.resolver))

    /** Whether `parts` names a supplied global temp relation (`<global_temp>.<name>`). */
    def isSuppliedGlobalTempRelation(parts: Seq[String]): Boolean = {
      val globalTemp = SQLConf.get.getConf(StaticSQLConf.GLOBAL_TEMP_DATABASE)
      parts.length == 2 && parts.head.equalsIgnoreCase(globalTemp) &&
        isSupplied(Seq(globalTemp, parts(1)))
    }
  }

  /** Build success JSON from an already-parsed unresolved plan. */
  private def successJson(
      plan: LogicalPlan,
      analyzed: Option[LogicalPlan],
      analyzeError: Option[SparkThrowable with Throwable],
      scope: Option[AnalysisScope],
      span: StatementSpan,
      opened: Option[OpenedCursor] = None): JObject = {
    val classification = SqlStatementCodes.classify(plan)
    val fields = mutable.ListBuffer.empty[JField]
    fields += "start" -> JInt(span.start)
    fields += "length" -> JInt(span.length)
    fields += "parse_success" -> JBool(true)
    fields += "statement_identifier" -> JString(classification.statementIdentifier)
    fields += "statement_code" -> JInt(classification.statementCode)
    if (scope.nonEmpty) {
      fields += "analyze_success" -> JBool(analyzed.isDefined)
    }
    // Omit unused collections / markers so consumers can treat absence as empty.
    // Parse names decide which references exist and in which role. ANALYZE
    // qualifies those names from the analyzed plan when it can match them.
    val declaration = plan match {
      case d: DeclareCursor => Some(parser.get().cursorSyntax(d))
      case _ => None
    }
    // DECLARE has syntactic lineage in PARSE only. In ANALYZE the same definition may read
    // different objects at each OPEN, depending on the scope and bindings at that statement.
    val ownRefs = declaration.filter(_ => scope.isEmpty).map(_.refs)
      .getOrElse(collectPlanReferences(plan))
    val parseRefs = opened.fold(ownRefs)(o => ownRefs.withLineage(collectPlanReferences(o.parsed)))
    val openedRefs = opened.map(o => collectPlanReferences(o.analyzed))
    val analyzedRefs = analyzed.map { p =>
      val refs = collectPlanReferences(p)
      openedRefs.fold(refs)(refs.withLineage)
    }
    val (targetTables, sourceTables, functions) = try {
      scope.map { s =>
        val analyzedTargets = analyzedRefs.map(_.targetTables).getOrElse(Nil)
        val analyzedSources = analyzedRefs.map(_.sourceTables).getOrElse(Nil)
        val analysisSucceeded = analyzed.isDefined
        def existing(parts: Seq[String]): Seq[String] =
          qualifySource(parts, s, parseRefs.pathNames)
        (
          uniqueIdentities(
            qualifyParseIdentities(
              parseRefs.targetTables, analyzedTargets, analysisSucceeded, s,
              qualifyTarget(_, plan, s, existing)),
            s),
          uniqueIdentities(
            qualifyParseIdentities(
              parseRefs.sourceTables, analyzedSources, analysisSucceeded, s,
              existing) ++ openedRefs.toSeq.flatMap(_.sourceTables),
            s),
          uniqueIdentities(qualifyRoutines(parseRefs.routines, s), s)
        )
      }.getOrElse(
        (parseRefs.targetTables, parseRefs.sourceTables, parseRefs.functionNames))
    } catch {
      case e: SparkThrowable with Throwable if !isInternalError(e) =>
        (parseRefs.targetTables, parseRefs.sourceTables, parseRefs.functionNames)
    }
    if (targetTables.nonEmpty) {
      fields += "target_table_references" ->
        JArray(targetTables.map(partsToJArray).toList)
    }
    if (sourceTables.nonEmpty) {
      fields += "source_table_references" ->
        JArray(sourceTables.map(partsToJArray).toList)
    }
    if (functions.nonEmpty) {
      fields += "function_references" -> JArray(functions.map(partsToJArray).toList)
    }
    val selectList = opened match {
      case Some(body) => collectTypedSelectList(body.analyzed, body.parsed)
      case None => declaration.map(_.columns).getOrElse {
        analyzed.map(collectTypedSelectList(_, plan)).getOrElse(collectSelectList(plan))
      }
    }
    if (selectList.nonEmpty) {
      fields += "select_list" -> JArray(selectList.toList)
    }
    val markers = declaration.fold(ownRefs.parameterMarkers)(_.refs.parameterMarkers)
    markers.foreach(m => fields += "parameter_markers" -> m)
    analyzeError.foreach { e =>
      fields += "error" -> errorObject(e, span)
    }
    JObject(fields.toList)
  }

  /** STANDARD JSON, with script-owned contexts expressed in the nested statement's coordinates. */
  private def errorObject(e: SparkThrowable with Throwable, span: StatementSpan): JObject = {
    val error = parseJson(
      SparkThrowableHelper.getMessage(e, ErrorMessageFormat.STANDARD)).asInstanceOf[JObject]
    if (span.offset == 0) return error

    // STANDARD renders the contexts in order but omits their source SQL. Inspect the actual
    // contexts: a view, an EXECUTE IMMEDIATE body, or a separately parsed expression can have
    // indexes that happen to fall within this span.
    JObject(error.obj.map {
      case ("queryContext", JArray(contexts)) =>
        "queryContext" -> JArray(contexts.zip(e.getQueryContext.iterator).map {
          case (obj: JObject, c: SQLQueryContext)
              if c.originObjectType.isEmpty && c.sqlText.exists(_ eq span.source.sql) =>
            val inSpan = c.startIndex >= span.offset && c.stopIndex >= c.startIndex &&
              c.stopIndex - span.offset < span.length
            JObject(obj.obj.flatMap {
              // A shared CASE operand has no position in the WHEN value. Keep its fragment.
              case (key @ ("startIndex" | "stopIndex"), JInt(n)) =>
                Option.when(inSpan)(key -> JInt(n - span.offset))
              case other => Some(other)
            })
          case (obj, _) => obj
        })
      case other => other
    })
  }

  private def errorJson(e: SparkThrowable with Throwable, span: StatementSpan): JObject = {
    val errorObj = errorObject(e, span)
    val origin = e match {
      case p: ParseException => Some(p.start)
      case s: SqlScriptingException => Some(s.origin)
      case _ => None
    }
    val locationFields = origin.toSeq.flatMap(originFields)
    val contextFields = if (errorObj.obj.exists(_._1 == "queryContext")) {
      Nil
    } else {
      origin.toSeq.flatMap(queryContextField)
    }
    JObject(
      "start" -> JInt(span.start),
      "length" -> JInt(span.length),
      "parse_success" -> JBool(false),
      "error" -> JObject(errorObj.obj ++ contextFields ++ locationFields)
    )
  }

  private def queryContextField(origin: Origin): Option[JField] = origin.context match {
    case context: SQLQueryContext if context.isValid =>
      Some("queryContext" -> JArray(List(JObject(
        "objectType" -> JString(context.objectType),
        "objectName" -> JString(context.objectName),
        "startIndex" -> JInt(context.startIndex + 1),
        "stopIndex" -> JInt(context.stopIndex + 1),
        "fragment" -> JString(context.fragment)
      ))))
    case _ => None
  }

  private def originFields(origin: Origin): Seq[JField] = Seq(
    origin.line.map(line => "line" -> JInt(line)),
    origin.startPosition.map(position => "position" -> JInt(position))).flatten

  private def partsToJArray(parts: Seq[String]): JArray =
    JArray(parts.map(JString).toList)

  /**
   * Walk expressions in all product fields, including wrappers such as column
   * definitions that [[LogicalPlan.expressions]] does not descend into.
   */
  private def foreachExpressionDeep(plan: LogicalPlan)(f: Expression => Unit): Unit = {
    def visit(value: Any): Unit = value match {
      case e: Expression => f(e)
      case _: LogicalPlan =>
      case values: Iterable[_] => values.foreach(visit)
      case value: Product => value.productIterator.foreach(visit)
      case _ =>
    }
    plan.productIterator.foreach(visit)
  }

  /** Whether a command's single `child` names the statement target table/view. */
  private def isTargetTableChild(parent: LogicalPlan): Boolean = parent match {
    case _: DeleteFromTable | _: DeleteFromTableWithFilters | _: UpdateTable |
         _: CreateTable | _: ReplaceTable | _: DropTable | _: DropView |
         _: TruncateTable | _: TruncatePartition | _: AlterTableCommand |
         _: RenameTable | _: SetViewProperties | _: RefreshTable |
         _: UncacheTable | _: CommentOnTable | _: CreateIndex =>
      true
    case _ => false
  }

  /** CTE aliases visible at a given point of the walk, normalized for lookup. */
  private type CteScope = Set[String]

  /** Whether a table/view reference names the statement target or a read source. */
  private sealed trait TableRefRole
  private object TableRefRole {
    case object Target extends TableRefRole
    case object Source extends TableRefRole
    // The query of a row-level rewrite or insert-only MERGE. It re-reads the write target, so
    // the role marks the re-read for the walk. Subqueries in the query are Source again.
    case object RewriteRead extends TableRefRole
  }

  private def normalizeCteName(name: String): String =
    name.toLowerCase(java.util.Locale.ROOT)

  private def childScope(parent: LogicalPlan, scope: CteScope): CteScope = parent match {
    case w: UnresolvedWith => scope ++ w.cteRelations.map(r => normalizeCteName(r.name))
    case _ => scope
  }

  /**
   * The CTE aliases that can shadow a statement target, such as the target of DELETE, UPDATE or
   * MERGE, given the aliases in `scope`. The analyzer never resolves such a target against a CTE,
   * unless `spark.sql.legacy.cteSubstituteDmlTarget` restores the substitution.
   */
  private def targetScope(scope: CteScope): CteScope =
    if (SQLConf.get.getConf(SQLConf.LEGACY_CTE_SUBSTITUTE_DML_TARGET)) scope else Set.empty

  /**
   * Deep plan walk that hands each node the CTE aliases in scope there and the
   * table-reference role for relation nodes at that position, and covers tree
   * slots that standard `collect` / `collectWithSubqueries` miss.
   */
  private def foreachPlanDeep(
      plan: LogicalPlan)(f: (LogicalPlan, CteScope, TableRefRole) => Unit): Unit =
    visitPlan(plan, Set.empty, TableRefRole.Source)(f)

  private def visitPlan(
      plan: LogicalPlan,
      scope: CteScope,
      role: TableRefRole)(f: (LogicalPlan, CteScope, TableRefRole) => Unit): Unit = {
    f(plan, scope, role)
    plan match {
      case PlanWithUnresolvedIdentifier(_, _, call: OpenedRoutine[_, _]) =>
        // A dynamic TVF builds its arguments together with the named plan, not as children of
        // the placeholder. Walk that plan just as for a statically named TVF.
        call.result.collect { case p: LogicalPlan => p }.foreach(visitPlan(_, scope, role)(f))
      case s: SingleStatement =>
        visitPlan(s.parsedPlan, scope, role)(f)
      case _ =>
        visitNonChildSlots(plan, scope, role)(f)
        visitChildPlans(plan, scope, role)(f)
    }
  }

  private def visitChildPlans(
      parent: LogicalPlan,
      scope: CteScope,
      role: TableRefRole)(f: (LogicalPlan, CteScope, TableRefRole) => Unit): Unit = {
    val nextScope = childScope(parent, scope)
    parent match {
      case m: MergeIntoTable =>
        visitPlan(m.targetTable, targetScope(scope), TableRefRole.Target)(f)
        visitPlan(m.sourceTable, scope, TableRefRole.Source)(f)
      case i: UnresolvedInsert =>
        visitPlan(i.table, scope, TableRefRole.Target)(f)
        visitPlan(i.query, nextScope, TableRefRole.Source)(f)
      case i: InsertIntoStatement =>
        visitPlan(i.query, nextScope, TableRefRole.Source)(f)
      case i: InsertIntoSuppliedRelation =>
        // The supplied relation is the target, held outside the children.
        visitPlan(i.table, scope, TableRefRole.Target)(f)
        visitPlan(i.query, nextScope, TableRefRole.Source)(f)
      case c: CreateTableAsSelect =>
        visitPlan(c.name, scope, TableRefRole.Target)(f)
        visitPlan(c.query, nextScope, TableRefRole.Source)(f)
      case r: ReplaceTableAsSelect =>
        visitPlan(r.name, scope, TableRefRole.Target)(f)
        visitPlan(r.query, nextScope, TableRefRole.Source)(f)
      case c: CreateTableLike =>
        visitPlan(c.name, scope, TableRefRole.Target)(f)
        visitPlan(c.source, scope, TableRefRole.Source)(f)
      case cv: CreateView =>
        visitPlan(cv.child, scope, TableRefRole.Target)(f)
        visitPlan(cv.query, nextScope, TableRefRole.Source)(f)
      case cts: CacheTableAsSelect =>
        visitPlan(cts.plan, nextScope, TableRefRole.Source)(f)
      case _: CacheTable =>
        // Name is taken from multipartIdentifier or the non-child `table` slot.
      case _: View | _: ResolvedMetricView =>
        // The named object is the reference; do not collect tables from its body.
      case w: V2WriteCommand =>
        visitPlan(w.table, scope, TableRefRole.Target)(f)
        val queryRole = w match {
          case _: ReplaceData | _: WriteDelta | _: InsertOnlyMerge => TableRefRole.RewriteRead
          case _ => TableRefRole.Source
        }
        visitPlan(w.query, nextScope, queryRole)(f)
      case a: AlterViewAs =>
        visitPlan(a.child, scope, TableRefRole.Target)(f)
        visitPlan(a.query, nextScope, TableRefRole.Source)(f)
      case w: WithCTE =>
        w.cteDefs.foreach(d => visitPlan(d, nextScope, TableRefRole.Source)(f))
        visitPlan(w.plan, nextScope, role)(f)
      case SubqueryAlias(_, child) =>
        visitPlan(child, nextScope, role)(f)
      case _: org.apache.spark.sql.catalyst.analysis.SQLFunctionNode =>
        // The body of a SQL table function is the routine's own text, not this statement's.
      case _ =>
        statementSubqueries(parent).foreach(sq => visitPlan(sq, nextScope, TableRefRole.Source)(f))
        parent.children.foreach { child =>
          if (isTargetTableChild(parent)) {
            visitPlan(child, targetScope(nextScope), TableRefRole.Target)(f)
          } else {
            visitPlan(child, nextScope, role)(f)
          }
        }
    }
  }

  /**
   * Subquery plans of `plan` that belong to the statement. Subqueries inside the body of a SQL
   * scalar function belong to the routine, so only that function's arguments are kept.
   */
  private def statementSubqueries(plan: LogicalPlan): Seq[LogicalPlan] = {
    def visit(e: Expression): Seq[LogicalPlan] = e match {
      case p: PlanExpression[_] => p.plan match {
        case sub: LogicalPlan => Seq(sub)
        case _ => Nil
      }
      case s: SQLScalarFunction => s.inputs.flatMap(visit)
      case other => other.children.flatMap(visit)
    }
    plan.expressions.flatMap(visit)
  }

  /** Visit plan slots that are not exposed via `children` / subqueries. */
  private def visitNonChildSlots(
      plan: LogicalPlan,
      scope: CteScope,
      role: TableRefRole)(f: (LogicalPlan, CteScope, TableRefRole) => Unit): Unit = {
    plan match {
      case w: UnresolvedWith =>
        // A CTE definition sees the aliases defined before it, plus its own
        // name when the clause is RECURSIVE. Later aliases are not in scope,
        // so a definition naming one refers to the real table.
        var definitionScope = scope
        w.cteRelations.foreach { cteRelation =>
          val normalized = normalizeCteName(cteRelation.name)
          val bodyScope =
            if (w.allowRecursion) definitionScope + normalized else definitionScope
          visitPlan(cteRelation.plan, bodyScope, TableRefRole.Source)(f)
          definitionScope += normalized
        }
      // An INSERT target is never resolved against a CTE, so no alias shadows it.
      case i: InsertIntoStatement =>
        visitPlan(i.table, Set.empty, TableRefRole.Target)(f)
      case c: CacheTable if c.multipartIdentifier.isEmpty || c.isAnalyzed =>
        visitPlan(c.table, scope, TableRefRole.Target)(f)
      // The query of a v1 CTAS, CREATE VIEW, ALTER VIEW or INSERT is not a child after analysis.
      case c: V1CreateTableAsSelectCommand =>
        visitPlan(c.query, scope, TableRefRole.Source)(f)
      case c: CreateViewCommand =>
        visitPlan(c.plan, scope, TableRefRole.Source)(f)
      case c: AlterViewAsCommand =>
        visitPlan(c.query, scope, TableRefRole.Source)(f)
      case i: InsertIntoHadoopFsRelationCommand =>
        visitPlan(i.query, scope, TableRefRole.Source)(f)
      case i: InsertIntoDataSourceCommand =>
        visitPlan(i.query, scope, TableRefRole.Source)(f)
      case c: CompoundBody =>
        c.handlers.foreach(h => visitPlan(h, scope, TableRefRole.Source)(f))
      case s: SimpleCaseStatement =>
        s.elseBody.foreach(b => visitPlan(b, scope, TableRefRole.Source)(f))
      case ExplainCommand(logicalPlan, _) =>
        visitPlan(logicalPlan, scope, TableRefRole.Source)(f)
      case DescribeQueryCommand(_, queryPlan) =>
        visitPlan(queryPlan, scope, TableRefRole.Source)(f)
      case _ =>
    }
  }

  private def tableIdentifierParts(id: TableIdentifier): Seq[String] =
    id.catalog.toSeq ++ id.database.toSeq :+ id.table

  private def persistedTableParts(id: TableIdentifier): Seq[String] = {
    val parts = tableIdentifierParts(id)
    if (id.catalog.isDefined) {
      parts
    } else {
      CatalogManager.SESSION_CATALOG_NAME +: parts
    }
  }

  private case class RoutineReference(parts: Seq[String], tableFunction: Boolean)

  private final case class PlanReferences(
      targetTables: Seq[Seq[String]],
      sourceTables: Seq[Seq[String]],
      pathNames: Set[String],
      routines: Seq[RoutineReference],
      parameterMarkers: Option[JObject]) {
    def functionNames: Seq[Seq[String]] = routines.map(_.parts).distinct

    // Combine OPEN's USING references with its cursor query, keeping their markers separate.
    def withLineage(other: PlanReferences): PlanReferences = copy(
      targetTables = (targetTables ++ other.targetTables).distinct,
      sourceTables = (sourceTables ++ other.sourceTables).distinct,
      pathNames = pathNames ++ other.pathNames,
      routines = (routines ++ other.routines).distinct)
  }

  /**
   * Collect multipart table/view identifiers, function names, and parameter
   * markers for lineage in a single deep walk. Target references name the
   * table/view a DML or DDL statement writes to or alters; source references
   * name tables read in FROM clauses and query bodies. A single-part name is
   * dropped only when a CTE alias in scope at that node shadows it. Function /
   * variable identifiers are not collected as tables. Deduplicates while
   * preserving first-seen order within each category.
   */
  private def collectPlanReferences(plan: LogicalPlan): PlanReferences = {
    val targetTables = mutable.LinkedHashSet.empty[Seq[String]]
    val sourceTables = mutable.LinkedHashSet.empty[Seq[String]]
    val pathNames = mutable.HashSet.empty[String]
    val routines = mutable.LinkedHashSet.empty[RoutineReference]
    // Targets of row-level rewrites. The rewritten query reads the target again in a
    // RewriteRead position, so that read is not a table the statement names. A subquery in the
    // same statement that reads the target is still a source.
    val rewriteTargets = mutable.HashSet.empty[Seq[String]]
    val namedParams = mutable.LinkedHashSet.empty[String]
    var unnamedCount = 0

    def isCteName(parts: Seq[String], scope: CteScope): Boolean = parts match {
      case Seq(name) => scope.contains(normalizeCteName(name))
      case _ => false
    }

    def addTable(parts: Seq[String], scope: CteScope, role: TableRefRole): Unit = {
      if (parts.nonEmpty && !isCteName(parts, scope)) {
        role match {
          case TableRefRole.Target => targetTables += parts
          case TableRefRole.Source | TableRefRole.RewriteRead => sourceTables += parts
        }
      }
    }

    def addFunction(parts: Seq[String], tableFunction: Boolean = false): Unit = {
      if (parts.nonEmpty) routines += RoutineReference(parts, tableFunction)
    }

    def visitExpr(e: Expression): Unit = e.foreach {
      case f: UnresolvedFunction => addFunction(f.nameParts)
      case ExpressionWithUnresolvedIdentifier(_, _, call: OpenedRoutine[_, _]) =>
        call.result.collect { case f: UnresolvedFunction => f.nameParts }.foreach(addFunction(_))
      // A routed JSON constructor is a function call too (a routine may own it).
      case j: UnresolvedJsonConstructor if j.routeThroughResolution =>
        addFunction(Seq(j.prettyName))
      case n: NamedParameter => namedParams += n.name
      case _: PosParameter => unnamedCount += 1
      case _ =>
    }

    def addTarget(parts: Seq[String]): Unit = {
      if (parts.nonEmpty) targetTables += parts
    }

    foreachPlanDeep(plan) { (p, scope, role) =>
      foreachExpressionDeep(p)(visitExpr)
      def add(parts: Seq[String]): Unit = addTable(parts, scope, role)
      p match {
        case d: DeclareCursor if d ne plan =>
          // A script reads the cursor's tables and routines. Its parameter bindings, however,
          // do not extend into a cursor body; those markers belong to the DECLARE alone.
          val refs = parser.get().cursorSyntax(d).refs
          sourceTables ++= refs.sourceTables
          routines ++= refs.routines
          pathNames ++= refs.pathNames
        case u: UnresolvedRelation =>
          val parts = u.multipartIdentifier
          add(parts)
          // Reads and DML search PATH; catalog commands (e.g. the source of LIKE) do not.
          if (parts.length == 1 && !isCteName(parts, scope)) pathNames += parts.head
        case u: UnresolvedTable => add(u.multipartIdentifier)
        case u: UnresolvedView => add(u.multipartIdentifier)
        case u: UnresolvedTableOrView => add(u.multipartIdentifier)
        case u: UnresolvedIdentifier if role == TableRefRole.Target => add(u.nameParts)
        case c: CreateViewCommand => addTarget(Seq(c.name.table))
        case c: CreateTempViewUsing => addTarget(Seq(c.tableIdent.table))
        case c: CreateDataSourceTableCommand =>
          addTarget(persistedTableParts(c.table.identifier))
        case c: V1CreateTableAsSelectCommand =>
          addTarget(persistedTableParts(c.tableIdentifier))
        case c: CreateTableCommand =>
          addTarget(persistedTableParts(c.table.identifier))
        case c: CreateTableLikeCommand =>
          addTarget(persistedTableParts(c.targetTable))
          val source = tableIdentifierParts(c.sourceTable)
          if (source.length == 1 || CatalogManager.isSessionQualifiedViewName(source)) {
            sourceTables += sessionIdent(source.last)
          } else {
            sourceTables += persistedTableParts(c.sourceTable)
          }
        case c: DropTableCommand =>
          addTarget(tableIdentifierParts(c.tableName))
        case c: DropTempViewCommand =>
          addTarget(tempViewParts(c.ident))
        case c: CacheTable if c.multipartIdentifier.nonEmpty && !c.isAnalyzed =>
          addTarget(c.multipartIdentifier)
        case i: InsertIntoHadoopFsRelationCommand =>
          i.catalogTable.foreach(t => addTarget(persistedTableParts(t.identifier)))
        case i: InsertIntoDataSourceCommand =>
          i.logicalRelation.catalogTable.foreach(t => addTarget(persistedTableParts(t.identifier)))
        case u: UnresolvedTableValuedFunction => addFunction(u.name, tableFunction = true)
        case w: ReplaceData => rewriteTargets ++= rewriteTargetParts(w.table)
        case w: WriteDelta => rewriteTargets ++= rewriteTargetParts(w.table)
        case w: InsertOnlyMerge => rewriteTargets ++= rewriteTargetParts(w.table)
        case r: DataSourceV2Relation =>
          v2RelationParts(r)
            .filterNot(parts => role == TableRefRole.RewriteRead && rewriteTargets.contains(parts))
            .foreach(add)
        case r: LogicalRelation =>
          logicalRelationParts(r).foreach(add)
        case h: HiveTableRelation =>
          add(tableIdentifierParts(h.tableMeta.identifier))
        case v: View =>
          add(viewParts(v))
        case r: ResolvedTable =>
          add(catalogIdentParts(r.catalog.name(), r.identifier))
        case r: ResolvedPersistentView =>
          add(catalogIdentParts(r.catalog.name(), r.identifier))
        case r: ResolvedTempView =>
          add(tempViewParts(r.identifier))
        case r: ResolvedIdentifier if role == TableRefRole.Target =>
          add(catalogIdentParts(r.catalog.name(), r.identifier))
        case l: LocalRelation =>
          // A caller-supplied relation (relations overlay) is named by its canonical identity.
          // A global temp view's identity holds only the database name, so it is qualified here.
          l.getTagValue(SuppliedRelationRegistry.IDENTITY_TAG).foreach {
            case Seq(db, name) if db == SQLConf.get.getConf(StaticSQLConf.GLOBAL_TEMP_DATABASE) =>
              add(globalTempIdent(name))
            case identity => add(identity)
          }
        case _ =>
      }
    }

    PlanReferences(targetTables.toSeq, sourceTables.toSeq, pathNames.toSet, routines.toSeq,
      markerJson(namedParams.toSeq, unnamedCount))
  }

  private def markerJson(names: Seq[String], unnamedCount: Int): Option[JObject] = {
    if (names.isEmpty && unnamedCount == 0) return None
    val fields = mutable.ListBuffer.empty[JField]
    if (names.nonEmpty) fields += "named" -> JArray(names.toList.map(JString))
    if (unnamedCount > 0) fields += "unnamed_count" -> JInt(unnamedCount)
    Some(JObject(fields.toList))
  }

  /**
   * Collect the primary select list as `{name}` objects (multipart name
   * parts only). Empty for non-query statements without a projected query body.
   */
  private def collectSelectList(plan: LogicalPlan): Seq[JObject] = {
    val query = primaryQueryPlan(plan)
    val named: Seq[NamedExpression] = query match {
      case p: Project => p.projectList
      case a: Aggregate => a.aggregateExpressions
      case _ => Nil
    }
    named.map(selectListItem)
  }

  /**
   * Select-list items with SQL types from the analyzed query output, so `*`
   * is expanded and names match analysis. INSERT reports the write projection
   * (target columns), not the user's SELECT aliases. DELETE, UPDATE and MERGE
   * have no select list, so their affected-row counts are not reported.
   */
  private def collectTypedSelectList(
      analyzed: LogicalPlan,
      parsed: LogicalPlan): Seq[JObject] = {
    val query = primaryQueryPlan(analyzed)
    // A query such as SELECT * EXCEPT (id) can have a known, empty output. Do not fall back
    // to the parsed star just because analysis expanded it to zero columns.
    if (query.resolved && !isRowLevelDmlCommand(query) &&
        (query.output.nonEmpty || !query.isInstanceOf[Command])) {
      query.output.map { attr =>
        JObject(
          "name" -> partsToJArray(Seq(attr.name)),
          "type" -> DescribeRelationJsonCommand.jsonType(
            CharVarcharUtils.getRawType(attr.dataType, attr.metadata).getOrElse(attr.dataType)))
      }
    } else {
      collectSelectList(parsed)
    }
  }

  /** Whether `plan` is a DELETE, UPDATE or MERGE command, whose output is row counts. */
  private def isRowLevelDmlCommand(plan: LogicalPlan): Boolean = plan match {
    case _: RowLevelWrite | _: InsertOnlyMerge | _: DeleteFromTable | _: UpdateTable |
         _: MergeIntoTable =>
      true
    case _ => false
  }

  private def uniqueIdentities(
      ids: Seq[Seq[String]],
      scope: AnalysisScope): Seq[Seq[String]] = {
    val sensitive = scope.session.sessionState.conf.caseSensitiveAnalysis
    val seen = mutable.LinkedHashSet.empty[Seq[String]]
    ids.filter { parts =>
      val key = if (sensitive) parts else parts.map(_.toLowerCase(Locale.ROOT))
      seen.add(key)
    }
  }

  private def sessionIdent(name: String): Seq[String] =
    Seq(CatalogManager.SYSTEM_CATALOG_NAME, CatalogManager.SESSION_NAMESPACE, name)

  private def catalogIdentParts(catalog: String, ident: Identifier): Seq[String] =
    Seq(catalog) ++ ident.namespace() :+ ident.name()

  private def v2RelationParts(r: DataSourceV2Relation): Option[Seq[String]] =
    (r.catalog, r.identifier) match {
      case (Some(catalog), Some(ident)) => Some(catalogIdentParts(catalog.name(), ident))
      case _ => None
    }

  private def rewriteTargetParts(table: NamedRelation): Option[Seq[String]] = table match {
    case d: DataSourceV2Relation => v2RelationParts(d)
    case _ => None
  }

  private def logicalRelationParts(r: LogicalRelation): Option[Seq[String]] =
    r.catalogTable.map { t =>
      val id = t.identifier
      if (id.catalog.isEmpty && id.database.isDefined) {
        CatalogManager.SESSION_CATALOG_NAME +: tableIdentifierParts(id)
      } else {
        tableIdentifierParts(id)
      }
    }

  private def viewParts(v: View): Seq[String] = {
    val id = v.desc.identifier
    if (v.isTempView) {
      val globalTemp = SQLConf.get.getConf(StaticSQLConf.GLOBAL_TEMP_DATABASE)
      if (id.database.exists(_.equalsIgnoreCase(globalTemp))) {
        Seq(id.catalog.getOrElse(CatalogManager.SESSION_CATALOG_NAME)) ++
          id.database.toSeq :+ id.table
      } else {
        sessionIdent(id.table)
      }
    } else {
      tableIdentifierParts(id)
    }
  }

  private def tempViewParts(ident: Identifier): Seq[String] = {
    val parts = ident.namespace().toSeq :+ ident.name()
    val globalTemp = SQLConf.get.getConf(StaticSQLConf.GLOBAL_TEMP_DATABASE)
    val ns = ident.namespace()
    if (ns.length == 1 && ns.head.equalsIgnoreCase(globalTemp)) {
      Seq(CatalogManager.SESSION_CATALOG_NAME, ns.head, ident.name())
    } else if (ns.isEmpty || CatalogManager.isSessionQualifiedViewName(parts)) {
      sessionIdent(ident.name())
    } else {
      catalogIdentParts(CatalogManager.SESSION_CATALOG_NAME, ident)
    }
  }

  private def globalTempIdent(name: String): Seq[String] =
    Seq(
      CatalogManager.SESSION_CATALOG_NAME,
      SQLConf.get.getConf(StaticSQLConf.GLOBAL_TEMP_DATABASE),
      name)

  /**
   * Match each parse name to an analyzed identity at most once. Longer parse
   * names claim first so `spark_catalog.db.t` is not stolen by a later bare
   * `t`. Equal-length matches count: a 3-part parse name is already complete.
   */
  private def qualifyParseIdentities(
      parseIds: Seq[Seq[String]],
      analyzedIds: Seq[Seq[String]],
      analysisSucceeded: Boolean,
      scope: AnalysisScope,
      fallback: Seq[String] => Seq[String]): Seq[Seq[String]] = {
    val remaining = analyzedIds.to(mutable.ArrayBuffer)
    val assigned = Array.fill[Option[Seq[String]]](parseIds.length)(None)
    parseIds.zipWithIndex.sortBy { case (parts, _) => -parts.length }.foreach {
      case (parts, i) =>
        matchingIdentity(parts, remaining.toSeq) match {
          case Some(matched) =>
            val matchedKey = matched.map(_.toLowerCase(Locale.ROOT))
            val idx = remaining.indexWhere { analyzed =>
              analyzed.map(_.toLowerCase(Locale.ROOT)) == matchedKey
            }
            if (idx >= 0) {
              remaining.remove(idx)
            }
            assigned(i) = Some(matched)
          case None =>
            val ident =
              if (isPathReference(parts) ||
                  (analysisSucceeded && isFileReference(parts, scope))) {
                parts
              } else {
                fallback(parts)
              }
            assigned(i) = Some(ident)
        }
    }
    assigned.map(_.get).toSeq
  }

  private def matchingIdentity(
      parseParts: Seq[String],
      analyzedIds: Seq[Seq[String]]): Option[Seq[String]] = {
    val parsed = parseParts.map(_.toLowerCase(Locale.ROOT))
    analyzedIds.find { analyzed =>
      val ident = analyzed.map(_.toLowerCase(Locale.ROOT))
      ident.endsWith(parsed) &&
        (ident.length > parsed.length ||
          ident.length == parsed.length && parsed.length >= 2)
    }
  }

  /** Absolute or URI-like path written in the statement text. */
  private def isPathReference(parts: Seq[String]): Boolean = parts match {
    case Seq(_, path) => path.contains("/") || path.contains(":")
    case Seq(path) => path.contains("/") || path.startsWith("file:")
    case _ => false
  }

  /**
   * A `format`.`path` reference that analysis resolved to a file relation without a catalog
   * table. With `spark.sql.runSQLOnFiles` (default on) and the session catalog current, a
   * two-part name whose first part is a data source and not a session database is read as a
   * path, relative or not. The analyzed plan carries no identity for it, so the name is
   * reported as written.
   */
  private def isFileReference(parts: Seq[String], scope: AnalysisScope): Boolean = {
    val mgr = scope.catalogManager
    parts match {
      case Seq(format, _)
          if mgr.currentCatalog.name().equalsIgnoreCase(CatalogManager.SESSION_CATALOG_NAME) =>
        val isDataSource =
          try {
            DataSource.lookupDataSource(format, scope.session.sessionState.conf)
            true
          } catch {
            case _: ClassNotFoundException => false
          }
        isDataSource && !scope.catalog.databaseExists(format)
      case _ => false
    }
  }

  private def qualifyTarget(
      parts: Seq[String],
      plan: LogicalPlan,
      scope: AnalysisScope,
      existing: Seq[String] => Seq[String]): Seq[String] = plan match {
    case ExplainCommand(inner, _) =>
      qualifyTarget(parts, inner, scope, existing)
    case c: CreateViewCommand if c.viewType == LocalTempView =>
      sessionIdent(parts.last)
    case c: CreateViewCommand if c.viewType == GlobalTempView =>
      globalTempIdent(parts.last)
    case c: CreateTempViewUsing if c.global =>
      globalTempIdent(parts.last)
    case _: CreateTempViewUsing =>
      sessionIdent(parts.last)
    case _: CreateTableAsSelect | _: ReplaceTableAsSelect | _: CreateTable | _: CreateTableLike |
         _: ReplaceTable | _: CreateView =>
      // Persistent DDL never names a temp view, even if one shares the name.
      qualifyWithCurrentNamespace(parts, scope)
    case _ =>
      existing(parts)
  }

  /** Best-effort identity when a read or DML target has no match in the analyzed plan. */
  private def qualifyOnPath(name: String, scope: AnalysisScope): Seq[String] = {
    val fallback = qualifyWithCurrentNamespace(Seq(name), scope)
    val entries = scope.catalogManager.resolutionPathEntriesForAnalysis(None, Nil)
      .filterNot(CatalogManager.isSystemBuiltinPathEntry)
    // Probing the current namespace as the final entry cannot change the fallback.
    val search = if (entries.lastOption.contains(fallback.init)) entries.dropRight(1) else entries
    try {
      search.iterator.flatMap { entry =>
        if (CatalogManager.isSystemSessionPathEntry(entry)) {
          val id = sessionIdent(name)
          Option.when(scope.isSupplied(id) || scope.catalog.getRawTempView(name).isDefined)(id)
        } else {
          val id = SuppliedRelationRegistry.canonicalize(scope.catalogManager, entry :+ name)
          if (scope.isSupplied(id)) {
            Some(id)
          } else {
            scope.analyzer.getRelationResolution.lookupTableOrView(id).flatMap {
              case ResolvedV1TableIdentifier(t) => Some(persistedTableParts(t))
              case r => collectPlanReferences(r).sourceTables.headOption
            }
          }
        }
      }.nextOption().getOrElse(fallback)
    } catch {
      case e: SparkThrowable with Throwable if !isInternalError(e) => Seq(name)
    }
  }

  private def qualifySource(
      parts: Seq[String],
      scope: AnalysisScope,
      pathNames: Set[String]): Seq[String] = {
    if (parts.length == 1 && pathNames.contains(parts.head)) {
      qualifyOnPath(parts.head, scope)
    } else if (CatalogManager.isSessionQualifiedViewName(parts)) {
      // `session.v` and `system.session.v` name a temp view even when it does not exist.
      sessionIdent(parts.last)
    } else if (parts.length == 1 && scope.isSupplied(sessionIdent(parts.head))) {
      sessionIdent(parts.head)
    } else if (scope.isSuppliedGlobalTempRelation(parts)) {
      globalTempIdent(parts(1))
    } else if (scope.catalog.isTempView(parts)) {
      val globalTemp = SQLConf.get.getConf(StaticSQLConf.GLOBAL_TEMP_DATABASE)
      val last = parts.last
      if (parts.exists(_.equalsIgnoreCase(globalTemp))) {
        globalTempIdent(last)
      } else {
        sessionIdent(last)
      }
    } else {
      qualifyWithCurrentNamespace(parts, scope)
    }
  }

  private def qualifyRoutines(
      routines: Seq[RoutineReference],
      scope: AnalysisScope): Seq[Seq[String]] = {
    if (routines.isEmpty) return Nil
    // Like the nested statement's analysis, use a fresh context. The caller's memoized PATH
    // and view restrictions do not apply to a statement in the batch.
    AnalysisContext.withNewAnalysisContext {
      routines.map { ref =>
        try {
          scope.analyzer.lookupFunctionIdentity(ref.parts, ref.tableFunction).getOrElse {
            if (ref.parts.length == 3 &&
                ref.parts.head.equalsIgnoreCase(CatalogManager.SYSTEM_CATALOG_NAME)) {
              ref.parts
            } else {
              qualifyWithCurrentNamespace(ref.parts, scope)
            }
          }
        } catch {
          // A catalog error stopped the search; do not claim a later candidate owns the name.
          case e: SparkThrowable with Throwable if !isInternalError(e) => ref.parts
        }
      }
    }
  }

  /**
   * Qualify `parts` using the current catalog/namespace without loading a
   * catalog plugin. `isCatalogRegistered` instantiates the plugin.
   */
  private def qualifyWithCurrentNamespace(
      parts: Seq[String],
      scope: AnalysisScope): Seq[String] = {
    val mgr = scope.catalogManager
    val catalogName = mgr.currentCatalog.name()
    val namespace = mgr.currentNamespace.toSeq
    parts match {
      case Seq(name) => Seq(catalogName) ++ namespace :+ name
      case other if isKnownCatalogName(other.head, scope) => other
      case other => catalogName +: other
    }
  }

  private def isKnownCatalogName(
      name: String,
      scope: AnalysisScope): Boolean = {
    val mgr = scope.catalogManager
    // The session catalog name matches case-insensitively, as CatalogManager.catalog does.
    // Other catalogs are stored and loaded by their exact name.
    name.equalsIgnoreCase(CatalogManager.SESSION_CATALOG_NAME) ||
      name == mgr.currentCatalog.name() ||
      scope.session.sessionState.conf.contains("spark.sql.catalog." + name)
  }

  private def primaryQueryPlan(plan: LogicalPlan): LogicalPlan = plan match {
    case UnresolvedWith(child, _, _) => primaryQueryPlan(child)
    case WithCTE(child, _) => primaryQueryPlan(child)
    case UnresolvedInsert(_, _, _, query, _, _, _, _, _) =>
      primaryQueryPlan(query)
    case i: InsertIntoStatement => primaryQueryPlan(i.query)
    case i: InsertIntoSuppliedRelation => primaryQueryPlan(i.query)
    case d: DataWritingCommand => primaryQueryPlan(d.query)
    // DELETE, UPDATE and MERGE have no select list: stop before a row-level rewrite's write
    // query or a DML command's target relation.
    case p if isRowLevelDmlCommand(p) => p
    case w: V2WriteCommand => primaryQueryPlan(w.query)
    case c: CreateTableAsSelect => primaryQueryPlan(c.query)
    case r: ReplaceTableAsSelect => primaryQueryPlan(r.query)
    case c: CreateView => primaryQueryPlan(c.query)
    case c: CreateViewCommand => primaryQueryPlan(c.plan)
    case c: CacheTableAsSelect => primaryQueryPlan(c.plan)
    case ExplainCommand(logicalPlan, _) => primaryQueryPlan(logicalPlan)
    case DescribeQueryCommand(_, queryPlan) => primaryQueryPlan(queryPlan)
    case cmd: LeafRunnableCommand =>
      cmd.innerChildren.collectFirst { case p: LogicalPlan => primaryQueryPlan(p) }
        .getOrElse(cmd)
    case SubqueryAlias(_, child) => primaryQueryPlan(child)
    case Sort(_, _, child, _) => primaryQueryPlan(child)
    case Filter(_, child) => primaryQueryPlan(child)
    case UnresolvedHaving(_, child) => primaryQueryPlan(child)
    case UnresolvedQualify(_, child) => primaryQueryPlan(child)
    case Distinct(child) => primaryQueryPlan(child)
    case GlobalLimit(_, child) => primaryQueryPlan(child)
    case LocalLimit(_, child) => primaryQueryPlan(child)
    case Offset(_, child) => primaryQueryPlan(child)
    case Repartition(_, _, child) => primaryQueryPlan(child)
    case RepartitionByExpression(_, child, _, _, _) => primaryQueryPlan(child)
    case Sample(_, _, _, _, child, _) => primaryQueryPlan(child)
    case other => other
  }

  private def selectListItem(ne: NamedExpression): JObject = ne match {
    case Alias(_, name) =>
      JObject("name" -> partsToJArray(Seq(name)))
    case _: UnresolvedAlias =>
      JObject("name" -> partsToJArray(Nil))
    case s: UnresolvedStar =>
      val name = s.target.map(_ :+ "*").getOrElse(Seq("*"))
      JObject("name" -> partsToJArray(name))
    case a: UnresolvedAttribute =>
      JObject("name" -> partsToJArray(a.nameParts))
    case other =>
      JObject("name" -> partsToJArray(Seq(other.name)))
  }
}
