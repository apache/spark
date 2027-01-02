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

import java.util.UUID

import scala.jdk.CollectionConverters._

import org.antlr.v4.runtime.{ParserRuleContext, TokenStreamRewriter}
import org.antlr.v4.runtime.tree.{ParseTree, Trees}
import org.json4s.{JArray, JObject, JString}

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.analysis.{GeneralParameterizedQuery, OptionalReferences}
import org.apache.spark.sql.catalyst.expressions.{
  CursorDefinition, Expression, Literal, VariableReference
}
import org.apache.spark.sql.catalyst.optimizer.ReplaceExpressions
import org.apache.spark.sql.catalyst.plans.logical.{DeclareCursor, LogicalPlan}
import org.apache.spark.sql.catalyst.trees.{CurrentOrigin, Origin, SQLQueryContext, TreeNodeTag}
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution.{SparkSqlAstBuilder, SparkSqlParser}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, MapType, StructType}

/** Unbound DECLARE syntax and per-OPEN query analysis for parse_sql. */
private[parser] object ParseSqlCursors {
  import ParseSqlResult.{collectPlanReferences, collectSelectList, markerJson, PlanReferences,
    UserError}

  case class CursorSyntax(refs: PlanReferences, columns: Seq[JObject])
  private val cursorSyntaxTag = TreeNodeTag[CursorSyntax]("parseSqlCursorSyntax")

  class BatchParser extends SparkSqlParser {
    // A wildcard import would bring SqlBaseParser.UUID into scope alongside java.util.UUID.
    import SqlBaseParser.{
      FunctionCallContext, FunctionNameContext, IdentifierLiteralContext,
      IdentifierReferenceContext, IntervalContext, ParameterIntegerValueContext,
      PrimitiveDataTypeContext, RULE_parameterMarker, SampleByBucketContext,
      SampleByPercentileContext
    }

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
            if (parts.exists(unknownName)) JObject("name" -> JArray(Nil)) else col
          }
          CursorSyntax(refs.copy(sourceTables = refs.sourceTables.filterNot(_.exists(unknownName)),
            pathNames = refs.pathNames.filterNot(unknownName),
            routines = refs.routines.filterNot(_.parts.exists(unknownName)),
            parameterMarkers = markers), columns)
        } catch {
          // The grammar can accept a body whose AST builder rejects it (e.g. DECIMAL(99)).
          // That error belongs to OPEN. Without a buildable plan we can still report the markers.
          case UserError(_) =>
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

  // IDENTIFIER(expr)(args) has no routine name until the analyzer invokes its builder.
  // Retain the call it builds so OPEN can report the routine in source order without
  // evaluating expr again or guessing the routine from its resolved implementation.
  class OpenedRoutine[A, R](build: (Seq[String], Seq[A]) => R)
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
  private case class OpenArgument(value: Literal, deferred: Boolean)
  case class OpenedCursor(parsed: LogicalPlan, analyzed: LogicalPlan)

  /**
   * OPEN resolves USING expressions in its own scope. The cursor query has a separate marker
   * namespace: only those arguments, never the outer script's supplied markers, bind it.
   * Keep literals, but stand in for every other permitted argument by type, without eval.
   */
  def analyzeOpenCursor(
      definition: CursorDefinition,
      args: Seq[Expression],
      names: Seq[String])(analyze: LogicalPlan => LogicalPlan): OpenedCursor = {
    val legacy = SQLConf.get.legacyParameterSubstitutionConstantsOnly
    val arguments = args.map {
      // Literal.sql drops complex types on NULL, and CAST cannot spell element nullability.
      case lit @ Literal(null, _: ArrayType | _: MapType | _: StructType) =>
        OpenArgument(lit, deferred = !legacy)
      case lit: Literal => OpenArgument(lit, deferred = false)
      case e if ReplaceExpressions.replace(e).foldable || e.isInstanceOf[VariableReference] =>
        OpenArgument(Literal.create(null, e.dataType), deferred = !legacy)
      case e => throw QueryCompilationErrors.unsupportedParameterExpression(e)
    }
    val text = definition.queryText
    // Repeated aliases must select the last argument's value and deferred status together.
    val normalized = HybridParameterContext.normalize(arguments, names)(identity)
    val values = normalized.map(_.value)
    val deferred = normalized.indices.filter(i => normalized(i).deferred)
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
        case UserError(e: AnalysisException) =>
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
        GeneralParameterizedQuery(query, arguments.map(_.value), names, optional)
      } else if (deferred.nonEmpty) {
        // The pre-parser already validated the original argument list against optional markers.
        GeneralParameterizedQuery(
          query, deferred.map(values), deferred.map(names), hasOptionalReferences = false)
      } else {
        query
      }
      OpenedCursor(query, analyze(bound))
    }
  }
}
