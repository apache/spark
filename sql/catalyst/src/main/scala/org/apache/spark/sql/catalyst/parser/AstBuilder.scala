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

import java.time.{DateTimeException, LocalDateTime}
import java.util.{List, Locale}
import java.util.concurrent.TimeUnit

import scala.collection.mutable
import scala.collection.mutable.{ArrayBuffer, HashMap, ListBuffer}
import scala.jdk.CollectionConverters._

import org.antlr.v4.runtime.{ParserRuleContext, RuleContext, Token}
import org.antlr.v4.runtime.tree.{ParseTree, RuleNode, TerminalNode}

import org.apache.spark.{SparkArithmeticException, SparkException, SparkIllegalArgumentException, SparkThrowable, SparkThrowableHelper}
import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys.PARTITION_SPECIFICATION
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.{FunctionIdentifier, SQLConfHelper, TableIdentifier}
import org.apache.spark.sql.catalyst.analysis._
import org.apache.spark.sql.catalyst.analysis.FunctionRegistry.FUNC_ALIAS
import org.apache.spark.sql.catalyst.catalog.{BucketSpec, CatalogStorageFormat, ClusterBySpec}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AnyValue, First, Last}
import org.apache.spark.sql.catalyst.expressions.objects.AssertNestedNotNull
import org.apache.spark.sql.catalyst.expressions.variant.{ObjectExtraction, VariantPathParser}
import org.apache.spark.sql.catalyst.parser.SqlBaseParser._
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.trees.{CurrentOrigin, Origin}
import org.apache.spark.sql.catalyst.trees.TreePattern.{PARAMETER, UNRESOLVED_IDENTIFIER}
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.util.{CharVarcharUtils, CollationFactory, DateTimeConstants, DateTimeUtils, EvaluateUnresolvedInlineTable, IntervalUtils, UuidUtils, WriteDistributionAndOrdering}
import org.apache.spark.sql.catalyst.util.DateTimeUtils.{convertSpecialDate, convertSpecialTimestamp, convertSpecialTimestampNTZ, fractionalSecondsDigits, getZoneId, stringToDate, stringToTime, stringToTimestamp, stringToTimestampLTZNanos, stringToTimestampNTZNanos, stringToTimestampWithoutTimeZone}
import org.apache.spark.sql.connector.catalog.{CatalogV2Util, ChangelogContext, PathElement, SupportsNamespaces, TableCatalog, TableWritePrivilege, WriteDistributionMode}
import org.apache.spark.sql.connector.catalog.ChangelogRange.{TimestampRange, UnboundedRange, VersionRange}
import org.apache.spark.sql.connector.catalog.TableChange.ColumnPosition
import org.apache.spark.sql.connector.expressions.{ApplyTransform, BucketTransform, DaysTransform, Expression => V2Expression, FieldReference, HoursTransform, IdentityTransform, LiteralValue, LogicalExpressions, MonthsTransform, NullOrdering, SortDirection, SortOrder => V2SortOrder, Transform, YearsTransform}
import org.apache.spark.sql.errors.{DataTypeErrorsBase, QueryCompilationErrors, QueryParsingErrors, SqlScriptingErrors}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.SQLConf.{LEGACY_BANG_EQUALS_NOT, LEGACY_CONSECUTIVE_STRING_LITERALS}
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.unsafe.types.{CalendarInterval, UTF8String}
import org.apache.spark.util.ArrayImplicits._
import org.apache.spark.util.random.RandomSampler

/**
 * The AstBuilder converts an ANTLR4 ParseTree into a catalyst Expression, LogicalPlan or
 * TableIdentifier.
 */
class AstBuilder extends DataTypeAstBuilder
  with SQLConfHelper with Logging with DataTypeErrorsBase {
  import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._
  import ParserUtils._

  // Note: Do NOT add withOrigin(ctx) to this method. Builders often create full command plans
  // (e.g., ReplaceTable, CreateFunction), not just identifier plans. Wrapping the body with
  // withOrigin(ctx) would set CurrentOrigin to the identifier reference for ALL code in the
  // builder, including error-throwing validation. Since ParseException.getQueryContext() reads
  // from CurrentOrigin, this would cause error contexts to point to the identifier instead of
  // the full statement. If a specific call site needs the identifier Origin on the plan it
  // creates, add withOrigin(ctx) inside that call site's builder lambda instead.
  protected def withIdentClause(
      ctx: IdentifierReferenceContext,
      builder: Seq[String] => LogicalPlan): LogicalPlan = {
    val exprCtx = ctx.expression
    if (exprCtx != null) {
      expression(exprCtx) match {
        case Literal(value, _: StringType) if value != null =>
          val parts = parseMultipartIdentifier(value.toString)
          builder(parts)
        case expr =>
          PlanWithUnresolvedIdentifier(withOrigin(exprCtx) { expr }, Nil,
            (ident, _) => builder(ident))
      }
    } else {
      builder.apply(visitMultipartIdentifier(ctx.multipartIdentifier))
    }
  }

  protected def withIdentClause(
      ctx: IdentifierReferenceContext,
      otherPlans: Seq[LogicalPlan],
      builder: (Seq[String], Seq[LogicalPlan]) => LogicalPlan): LogicalPlan = {
    val exprCtx = ctx.expression
    if (exprCtx != null) {
      PlanWithUnresolvedIdentifier(withOrigin(exprCtx) { expression(exprCtx) }, otherPlans, builder)
    } else {
      builder.apply(visitMultipartIdentifier(ctx.multipartIdentifier), otherPlans)
    }
  }

  protected def withFuncIdentClause(
      ctx: FunctionNameContext,
      otherPlans: Seq[LogicalPlan],
      builder: (Seq[String], Seq[LogicalPlan]) => LogicalPlan): LogicalPlan = {
    val exprCtx = ctx.expression
    if (exprCtx != null) {
      PlanWithUnresolvedIdentifier(withOrigin(exprCtx) { expression(exprCtx) }, otherPlans, builder)
    } else {
      builder.apply(getFunctionMultiparts(ctx), otherPlans)
    }
  }

  protected def withFuncIdentClause(
      ctx: FunctionNameContext,
      otherExprs: Seq[Expression],
      builder: (Seq[String], Seq[Expression]) => Expression): Expression = {
    val exprCtx = ctx.expression
    if (exprCtx != null) {
      ExpressionWithUnresolvedIdentifier(
        withOrigin(exprCtx) { expression(exprCtx) },
        otherExprs,
        builder)
    } else {
      builder.apply(getFunctionMultiparts(ctx), otherExprs)
    }
  }

  /**
   * Override to provide actual multi-part identifier parsing using CatalystSqlParser. This allows
   * the base class to handle IDENTIFIER('qualified.identifier') without needing special case
   * logic in getIdentifierParts.
   */
  override protected def parseMultipartIdentifier(identifier: String): Seq[String] = {
    CatalystSqlParser.parseMultipartIdentifier(identifier)
  }

  /**
   * Retrieves the original input text for a given parser context, preserving all whitespace and
   * formatting.
   *
   * ANTLR's default getText method removes whitespace because lexer rules typically skip it.
   * This utility method extracts the exact text from the original input stream, using token
   * indices.
   *
   * @param ctx The parser context to retrieve original text from.
   * @return The original input text, including all whitespaces and formatting.
   */
  private def getOriginalText(ctx: ParserRuleContext): String = {
    source(ctx)
  }

  /**
   * Override the default behavior for all visit methods. This will only return a non-null result
   * when the context has only one child. This is done because there is no generic method to
   * combine the results of the context children. In all other cases null is returned.
   */
  override def visitChildren(node: RuleNode): AnyRef = {
    if (node.getChildCount == 1) {
      node.getChild(0).accept(this)
    } else {
      null
    }
  }

  override def visitCompoundOrSingleStatement(
      ctx: CompoundOrSingleStatementContext): LogicalPlan = withOrigin(ctx) {
    Option(ctx.singleCompoundStatement()).map { s =>
      if (!conf.getConf(SQLConf.SQL_SCRIPTING_ENABLED)) {
        throw SqlScriptingErrors.sqlScriptingNotEnabled(CurrentOrigin.get)
      }
      visit(s).asInstanceOf[CompoundBody]
    }.getOrElse {
      visitSingleStatement(ctx.singleStatement())
    }
  }

  override def visitSingleCompoundStatement(ctx: SingleCompoundStatementContext): CompoundBody = {
    val parsingCtx = new SqlScriptingParsingContext

    val labelText = parsingCtx.labelContext.enterLabeledScope(None, None)

    val script = Option(ctx.compoundBody())
      .map(visitCompoundBodyImpl(
        _,
        Some(labelText),
        parsingCtx,
        isScope = true
      )).getOrElse(CompoundBody(Seq.empty, Some(labelText), isScope = true))

    parsingCtx.labelContext.exitLabeledScope(None)
    script
  }

  private def assertSqlState(sqlState: String): Unit = {
    val sqlStateRegex = "^[A-Za-z0-9]{5}$".r
    if (sqlStateRegex.findFirstIn(sqlState.toUpperCase(Locale.ROOT)).isEmpty
      || sqlState.startsWith("00")
      || sqlState.startsWith("01")
      || sqlState.startsWith("XX")) {
      throw SqlScriptingErrors.invalidSqlStateValue(CurrentOrigin.get, sqlState)
    }
  }

  private def visitConditionValueImpl(
      ctx: ConditionValueContext,
      handlerTriggers: ExceptionHandlerTriggers): Unit = {
    // Current element is SQLSTATE.
    Option(ctx.sqlStateValue())
      .foreach { sqlStateValueContext =>
        val sqlState = string(visitStringLit(sqlStateValueContext.stringLit()))
        assertSqlState(sqlState)
        handlerTriggers.addUniqueSqlState(sqlState)
      }

    // Current element is condition.
    Option(ctx.multipartIdentifier())
      .foreach { conditionContext =>
        val conditionNameParts = visitMultipartIdentifier(conditionContext)
        val conditionNameString = conditionNameParts.mkString(".").toUpperCase(Locale.ROOT)
        if (conditionNameParts.size > 1) {
          if (!SparkThrowableHelper.isValidErrorClass(conditionNameString)) {
            throw SqlScriptingErrors
              .conditionNotFound(CurrentOrigin.get, conditionNameString)
          }
        }
        handlerTriggers.addUniqueCondition(conditionNameString)
      }

    Option(ctx.SQLEXCEPTION())
      .foreach { _ =>
        handlerTriggers.addUniqueSqlException()
      }

    // It is sufficient to check only NOT for NOT FOUND handler.
    Option(ctx.NOT()).foreach { _ =>
      handlerTriggers.addUniqueNotFound()
    }
  }

  /**
   * Visit list of condition/sqlstate values in handler declaration.
   */
  private def visitConditionValuesImpl(
      ctx: ConditionValuesContext): ExceptionHandlerTriggers = {

    val handlerTriggers: ExceptionHandlerTriggers = new ExceptionHandlerTriggers()

    ctx.cvList.forEach { cvContext =>
      visitConditionValueImpl(cvContext, handlerTriggers)
    }

    if (handlerTriggers.sqlException || handlerTriggers.notFound) {
      if (handlerTriggers.conditions.nonEmpty || handlerTriggers.sqlStates.nonEmpty) {
        throw SqlScriptingErrors
          .sqlExceptionOrNotFoundCannotBeCombinedWithOtherConditions(CurrentOrigin.get)
      }

    }

    handlerTriggers
  }

  private def assertConditionName(condition: String): Unit = {
    val conditionRegex = "^[A-Za-z0-9_]+$".r
    if (conditionRegex.findFirstIn(condition).isEmpty) {
      throw SqlScriptingErrors
        .conditionDeclarationContainsSpecialCharacter(CurrentOrigin.get, condition)
    }
  }

  private def visitDeclareConditionStatementImpl(
      ctx: DeclareConditionStatementContext): ErrorCondition = {

    // If SQLSTATE is not provided, default to 45000.
    val sqlState = Option(ctx.sqlStateValue())
      .map(sqlStateValueContext => string(visitStringLit(sqlStateValueContext.stringLit())))
      .getOrElse("45000")

    assertSqlState(sqlState)

    // Get condition name.
    val conditionName = getIdentifierText(ctx.strictIdentifier())

    assertConditionName(conditionName)

    // Convert everything to upper case.
    ErrorCondition(conditionName.toUpperCase(Locale.ROOT), sqlState.toUpperCase(Locale.ROOT))
  }

  private def visitDeclareHandlerStatementImpl(
      ctx: DeclareHandlerStatementContext,
      parsingCtx: SqlScriptingParsingContext): ExceptionHandler = {
    val exceptionHandlerTriggers = visitConditionValuesImpl(ctx.conditionValues())

    val handlerType = if (Option(ctx.CONTINUE()).isDefined) {
      if (!conf.getConf(SQLConf.SQL_SCRIPTING_CONTINUE_HANDLER_ENABLED)) {
        throw SqlScriptingErrors.continueHandlerNotSupported(CurrentOrigin.get)
      }
      ExceptionHandlerType.CONTINUE
    } else {
      ExceptionHandlerType.EXIT
    }

    val body = if (Option(ctx.beginEndCompoundBlock()).isDefined) {
      visitBeginEndCompoundBlockImpl(
        ctx.beginEndCompoundBlock(),
        parsingCtx)
    } else {
      // If there is no compound body, then there must be a statement or set statement.
      // Single-statement handler bodies need a label for the CompoundBody, just like
      // BEGIN-END blocks do (see visitBeginEndCompoundBlockImpl). Generate a random UUID
      // label since no explicit label is defined.
      val labelText = parsingCtx.labelContext.enterLabeledScope(
        beginLabelCtx = None,
        endLabelCtx = None
      )
      val statement = Option(ctx.statement().asInstanceOf[ParserRuleContext])
        .orElse(Option(ctx.setStatementInsideSqlScript().asInstanceOf[ParserRuleContext]))
        .map { s =>
          SingleStatement(parsedPlan = visit(s).asInstanceOf[LogicalPlan])
        }
      val compoundBody = CompoundBody(Seq(statement.get), Some(labelText), isScope = false)
      parsingCtx.labelContext.exitLabeledScope(None)
      compoundBody
    }

    ExceptionHandler(exceptionHandlerTriggers, body, handlerType)
  }

  private def visitCompoundBodyImpl(
      ctx: CompoundBodyContext,
      label: Option[String],
      parsingCtx: SqlScriptingParsingContext,
      isScope: Boolean): CompoundBody = {
    val buff = ListBuffer[CompoundPlanStatement]()

    val handlers = ListBuffer[ExceptionHandler]()
    val currentConditions = HashMap[String, String]()

    val compoundBodyParserContext = new CompoundBodyParsingContext()

    ctx.compoundStatements.forEach(compoundStatement => {
      val stmt = visitCompoundStatementImpl(compoundStatement, parsingCtx)
      stmt match {
        case handler: ExceptionHandler =>
          compoundBodyParserContext.handler()
          // All conditions are already visited when we encounter a handler.
          handler.exceptionHandlerTriggers.conditions.foreach(conditionName => {
            // Everything is stored in upper case so we can make case-insensitive comparisons.
            // If condition is not spark-defined error condition, check if user defined it.
            if (!SparkThrowableHelper.isValidErrorClass(conditionName)) {
              if (!parsingCtx.conditionContext.contains(conditionName)) {
                throw SqlScriptingErrors
                  .conditionNotFound(CurrentOrigin.get, conditionName)
              }
            }
          })

          handlers += handler

        case condition: ErrorCondition =>
          compoundBodyParserContext.condition(condition, isScope)
          // Check for duplicate condition names in each scope.
          // When conditions are visited, everything is converted to upper-case
          // for case-insensitive comparisons.
          if (parsingCtx.conditionContext.contains(condition.conditionName)) {
            throw SqlScriptingErrors
              .duplicateConditionInScope(CurrentOrigin.get, condition.conditionName)
          }
          currentConditions += condition.conditionName -> condition.sqlState
          parsingCtx.conditionContext.add(condition)

        case statement =>
          statement match {
            case SingleStatement(createVariable: CreateVariable) =>
              compoundBodyParserContext.variable(createVariable, isScope)
            case SingleStatement(_: DeclareCursor) =>
              compoundBodyParserContext.cursor()
            case _ => compoundBodyParserContext.statement()
          }
          buff += statement
      }
    })

    parsingCtx.conditionContext.remove(currentConditions.keys)

    CompoundBody(buff.toSeq, label, isScope, handlers.toSeq, currentConditions)
  }

  protected def visitBeginEndCompoundBlockImpl(
      ctx: BeginEndCompoundBlockContext,
      parsingCtx: SqlScriptingParsingContext): CompoundBody = {
    val labelText =
      parsingCtx.labelContext.enterLabeledScope(Option(ctx.beginLabel()), Option(ctx.endLabel()))
    val body = Option(ctx.compoundBody())
      .map(visitCompoundBodyImpl(
        _,
        Some(labelText),
        parsingCtx,
        isScope = true
      )).getOrElse(CompoundBody(Seq.empty, Some(labelText), isScope = true))
    parsingCtx.labelContext.exitLabeledScope(Option(ctx.beginLabel()))
    body
  }

  private def visitCompoundStatementImpl(
      ctx: CompoundStatementContext,
      parsingCtx: SqlScriptingParsingContext): CompoundPlanStatement =
    withOrigin(ctx) {
      Option(ctx.statement().asInstanceOf[ParserRuleContext])
        .orElse(Option(ctx.setStatementInsideSqlScript().asInstanceOf[ParserRuleContext]))
        .map { s =>
          SingleStatement(parsedPlan = visit(s).asInstanceOf[LogicalPlan])
        }.getOrElse {
          if (ctx.getChildCount == 1) {
            ctx.getChild(0) match {
              case compoundBodyContext: BeginEndCompoundBlockContext =>
                visitBeginEndCompoundBlockImpl(compoundBodyContext, parsingCtx)
              case whileStmtContext: WhileStatementContext =>
                visitWhileStatementImpl(whileStmtContext, parsingCtx)
              case repeatStmtContext: RepeatStatementContext =>
                visitRepeatStatementImpl(repeatStmtContext, parsingCtx)
              case loopStatementContext: LoopStatementContext =>
                visitLoopStatementImpl(loopStatementContext, parsingCtx)
              case ifElseStmtContext: IfElseStatementContext =>
                visitIfElseStatementImpl(ifElseStmtContext, parsingCtx)
              case searchedCaseContext: SearchedCaseStatementContext =>
                visitSearchedCaseStatementImpl(searchedCaseContext, parsingCtx)
              case simpleCaseContext: SimpleCaseStatementContext =>
                visitSimpleCaseStatementImpl(simpleCaseContext, parsingCtx)
              case forStatementContext: ForStatementContext =>
                visitForStatementImpl(forStatementContext, parsingCtx)
              case declareHandlerContext: DeclareHandlerStatementContext =>
                visitDeclareHandlerStatementImpl(declareHandlerContext, parsingCtx)
              case declareConditionContext: DeclareConditionStatementContext =>
                visitDeclareConditionStatementImpl(declareConditionContext)
              case stmt => visit(stmt).asInstanceOf[CompoundPlanStatement]
            }
          } else {
            null
          }
        }
    }

  private def visitIfElseStatementImpl(
      ctx: IfElseStatementContext,
      parsingCtx: SqlScriptingParsingContext): IfElseStatement = {
    IfElseStatement(
      conditions = ctx.booleanExpression().asScala.toList.map(boolExpr => withOrigin(boolExpr) {
        SingleStatement(
          Project(
            Seq(Alias(expression(boolExpr), "condition")()),
            OneRowRelation()))
      }),
      conditionalBodies = ctx.conditionalBodies.asScala.toList.map(
        body =>
          visitCompoundBodyImpl(body, None, parsingCtx, isScope = false)
      ),
      elseBody = Option(ctx.elseBody).map(
        body =>
          visitCompoundBodyImpl(body, None, parsingCtx, isScope = false)
      )
    )
  }

  private def visitWhileStatementImpl(
      ctx: WhileStatementContext,
      parsingCtx: SqlScriptingParsingContext): WhileStatement = {
    val labelText =
      parsingCtx.labelContext.enterLabeledScope(Option(ctx.beginLabel()), Option(ctx.endLabel()))
    val boolExpr = ctx.booleanExpression()

    val condition = withOrigin(boolExpr) {
      SingleStatement(
        Project(
          Seq(Alias(expression(boolExpr), "condition")()),
          OneRowRelation()))}
    val body = visitCompoundBodyImpl(
      ctx.compoundBody(),
      None,
      parsingCtx,
      isScope = false
    )
    parsingCtx.labelContext.exitLabeledScope(Option(ctx.beginLabel()))

    WhileStatement(condition, body, Some(labelText))
  }

  private def visitSearchedCaseStatementImpl(
      ctx: SearchedCaseStatementContext,
      parsingCtx: SqlScriptingParsingContext): SearchedCaseStatement = {
    val conditions = ctx.conditions.asScala.toList.map(boolExpr => withOrigin(boolExpr) {
      SingleStatement(
        Project(
          Seq(Alias(expression(boolExpr), "condition")()),
          OneRowRelation()))
    })
    val conditionalBodies =
      ctx.conditionalBodies.asScala.toList.map(
        body =>
          visitCompoundBodyImpl(body, None, parsingCtx, isScope = false)
      )

    if (conditions.length != conditionalBodies.length) {
      throw SparkException.internalError(
        s"Mismatched number of conditions ${conditions.length} and condition bodies" +
          s" ${conditionalBodies.length} in case statement")
    }

    SearchedCaseStatement(
      conditions = conditions,
      conditionalBodies = conditionalBodies,
      elseBody = Option(ctx.elseBody).map(
        body =>
          visitCompoundBodyImpl(body, None, parsingCtx, isScope = false)
      ))
  }

  private def visitSimpleCaseStatementImpl(
      ctx: SimpleCaseStatementContext,
      parsingCtx: SqlScriptingParsingContext): SimpleCaseStatement = {
    val caseVariableExpr = withOrigin(ctx.caseVariable) {
      expression(ctx.caseVariable)
    }
    val conditionExpressions =
      ctx.conditionExpressions.asScala.toList
        .map(exprCtx => withOrigin(exprCtx) {
          expression(exprCtx)
        })
    val conditionalBodies =
      ctx.conditionalBodies.asScala.toList.map(
        body =>
          visitCompoundBodyImpl(body, None, parsingCtx, isScope = false)
      )

    if (conditionExpressions.length != conditionalBodies.length) {
      throw SparkException.internalError(
        s"Mismatched number of conditions ${conditionExpressions.length} and condition bodies" +
          s" ${conditionalBodies.length} in case statement")
    }

    SimpleCaseStatement(
      caseVariableExpr,
      conditionExpressions,
      conditionalBodies,
      elseBody = Option(ctx.elseBody).map(
        body =>
          visitCompoundBodyImpl(body, None, parsingCtx, isScope = false)
      ))
  }

  private def visitRepeatStatementImpl(
      ctx: RepeatStatementContext,
      parsingCtx: SqlScriptingParsingContext): RepeatStatement = {
    val labelText =
      parsingCtx.labelContext.enterLabeledScope(Option(ctx.beginLabel()), Option(ctx.endLabel()))
    val boolExpr = ctx.booleanExpression()

    val condition = withOrigin(boolExpr) {
      SingleStatement(
        Project(
          Seq(Alias(expression(boolExpr), "condition")()),
          OneRowRelation()))}
    val body = visitCompoundBodyImpl(
      ctx.compoundBody(),
      None,
      parsingCtx,
      isScope = false
    )
    parsingCtx.labelContext.exitLabeledScope(Option(ctx.beginLabel()))

    RepeatStatement(condition, body, Some(labelText))
  }

  private def visitForStatementImpl(
      ctx: ForStatementContext,
      parsingCtx: SqlScriptingParsingContext): ForStatement = {
    val labelText = parsingCtx.labelContext.enterLabeledScope(
      Option(ctx.beginLabel()), Option(ctx.endLabel()))

    val queryCtx = ctx.query()
    val query = withOrigin(queryCtx) {
      SingleStatement(visitQuery(queryCtx))
    }
    parsingCtx.labelContext.enterForScope(Option(ctx.strictIdentifier()))
    val varName = Option(ctx.strictIdentifier()).map(getIdentifierText)
    val body = visitCompoundBodyImpl(
      ctx.compoundBody(),
      None,
      parsingCtx,
      isScope = false
    )
    parsingCtx.labelContext.exitForScope(Option(ctx.strictIdentifier()))
    parsingCtx.labelContext.exitLabeledScope(Option(ctx.beginLabel()))

    ForStatement(query, varName, body, Some(labelText))
  }

  private def leaveOrIterateContextHasLabel(
      ctx: RuleContext, label: String, isIterate: Boolean): Boolean = {
    ctx match {
      case c: BeginEndCompoundBlockContext
        if Option(c.beginLabel()).exists { b =>
          getIdentifierText(b.strictIdentifier()).toLowerCase(Locale.ROOT).equals(label)
        } => if (isIterate) {
          throw SqlScriptingErrors.invalidIterateLabelUsageForCompound(CurrentOrigin.get, label)
        }
        true
      case c: WhileStatementContext
        if Option(c.beginLabel()).exists { b =>
          getIdentifierText(b.strictIdentifier()).toLowerCase(Locale.ROOT).equals(label)
        } => true
      case c: RepeatStatementContext
        if Option(c.beginLabel()).exists { b =>
          getIdentifierText(b.strictIdentifier()).toLowerCase(Locale.ROOT).equals(label)
        } => true
      case c: LoopStatementContext
        if Option(c.beginLabel()).exists { b =>
          getIdentifierText(b.strictIdentifier()).toLowerCase(Locale.ROOT).equals(label)
        } => true
      case c: ForStatementContext
        if Option(c.beginLabel()).exists { b =>
          getIdentifierText(b.strictIdentifier()).toLowerCase(Locale.ROOT).equals(label)
        } => true
      case _ => false
    }
  }

  override def visitLeaveStatement(ctx: LeaveStatementContext): LeaveStatement =
    withOrigin(ctx) {
      val labelText = getIdentifierText(ctx.strictIdentifier()).toLowerCase(Locale.ROOT)
      var parentCtx = ctx.parent

      // A label is only visible inside the procedure body that contains the statement:
      // do not follow the parse tree into the script around a CREATE PROCEDURE.
      while (Option(parentCtx).isDefined && !parentCtx.isInstanceOf[CreateProcedureContext]) {
        if (leaveOrIterateContextHasLabel(parentCtx, labelText, isIterate = false)) {
          return LeaveStatement(labelText)
        }
        parentCtx = parentCtx.parent
      }

      throw SqlScriptingErrors.labelDoesNotExist(
        CurrentOrigin.get, labelText, "LEAVE")
    }

  override def visitIterateStatement(ctx: IterateStatementContext): IterateStatement =
    withOrigin(ctx) {
      val labelText = getIdentifierText(ctx.strictIdentifier()).toLowerCase(Locale.ROOT)
      var parentCtx = ctx.parent

      // A label is only visible inside the procedure body that contains the statement:
      // do not follow the parse tree into the script around a CREATE PROCEDURE.
      while (Option(parentCtx).isDefined && !parentCtx.isInstanceOf[CreateProcedureContext]) {
        if (leaveOrIterateContextHasLabel(parentCtx, labelText, isIterate = true)) {
          return IterateStatement(labelText)
        }
        parentCtx = parentCtx.parent
      }

      throw SqlScriptingErrors.labelDoesNotExist(
        CurrentOrigin.get, labelText, "ITERATE")
    }

  private def visitLoopStatementImpl(
      ctx: LoopStatementContext,
      parsingCtx: SqlScriptingParsingContext): LoopStatement = {
    val labelText =
      parsingCtx.labelContext.enterLabeledScope(Option(ctx.beginLabel()), Option(ctx.endLabel()))
    val body = visitCompoundBodyImpl(
      ctx.compoundBody(),
      None,
      parsingCtx,
      isScope = false
    )
    parsingCtx.labelContext.exitLabeledScope(Option(ctx.beginLabel()))

    LoopStatement(body, Some(labelText))
  }

  override def visitSingleStatement(ctx: SingleStatementContext): LogicalPlan = withOrigin(ctx) {
    Option(ctx.statement().asInstanceOf[ParserRuleContext])
      .orElse(Option(ctx.setResetStatement().asInstanceOf[ParserRuleContext]))
      .map { s => visit(s).asInstanceOf[LogicalPlan] }
      .get
  }

  override def visitSingleExpression(ctx: SingleExpressionContext): Expression = withOrigin(ctx) {
    visitNamedExpression(ctx.namedExpression)
  }

  override def visitSingleTableIdentifier(
      ctx: SingleTableIdentifierContext): TableIdentifier = withOrigin(ctx) {
    visitTableIdentifier(ctx.tableIdentifier)
  }

  override def visitSingleFunctionIdentifier(
      ctx: SingleFunctionIdentifierContext): FunctionIdentifier = withOrigin(ctx) {
    visitFunctionIdentifier(ctx.functionIdentifier)
  }

  override def visitSingleMultipartIdentifier(
      ctx: SingleMultipartIdentifierContext): Seq[String] = withOrigin(ctx) {
    visitMultipartIdentifier(ctx.multipartIdentifier)
  }

  override def visitSingleTemporalTableIdentifier(
      ctx: SingleTemporalTableIdentifierContext): TemporalIdentifier = withOrigin(ctx) {
    visitTemporalTableIdentifier(ctx.temporalTableIdentifier)
  }

  override def visitSinglePathElementList(
      ctx: SinglePathElementListContext): Seq[PathElement] = withOrigin(ctx) {
    ctx.pathElement().asScala.map(visitPathElement).toSeq
  }

  override def visitPathElement(ctx: PathElementContext): PathElement = withOrigin(ctx) {
    if (ctx.DEFAULT_PATH() != null) PathElement.DefaultPath
    else if (ctx.SYSTEM_PATH() != null) PathElement.SystemPath
    else if (ctx.PATH() != null) PathElement.PathRef
    else if (ctx.CURRENT_DATABASE() != null || ctx.CURRENT_SCHEMA() != null) {
      PathElement.CurrentSchema
    } else {
      val parts = visitMultipartIdentifier(ctx.multipartIdentifier())
      if (parts.length < 2) {
        throw QueryCompilationErrors.invalidSqlPathSchemaReferenceError(parts.mkString("."))
      }
      PathElement.SchemaInPath(parts)
    }
  }

  override def visitSingleDataType(ctx: SingleDataTypeContext): DataType = withOrigin(ctx) {
    typedVisit[DataType](ctx.dataType)
  }

  override def visitSingleTableSchema(ctx: SingleTableSchemaContext): StructType = {
    val schema = StructType(visitColTypeList(ctx.colTypeList))
    withOrigin(ctx)(schema)
  }

  /* ********************************************************************************************
   * Plan parsing
   * ******************************************************************************************** */
  protected def plan(tree: ParserRuleContext): LogicalPlan = typedVisit(tree)

  override def visitSingleQuery(ctx: SingleQueryContext): LogicalPlan = withOrigin(ctx) {
    visitQuery(ctx.query())
  }

  /**
   * Create a top-level plan with Common Table Expressions.
   */
  override def visitQuery(ctx: QueryContext): LogicalPlan = withOrigin(ctx) {
    val query = plan(ctx.queryTerm).optionalMap(ctx.queryOrganization)(
      withQueryResultClauses(_, _, forPipeOperators = false))

    // Apply CTEs
    query.optionalMap(ctx.ctes)(withCTE)
  }

  override def visitDmlStatement(ctx: DmlStatementContext): AnyRef = withOrigin(ctx) {
    val dmlStmt = plan(ctx.dmlStatementNoWith)
    // Apply CTEs
    dmlStmt.optionalMap(ctx.ctes)(withCTE)
  }

  private def withCTE(ctx: CtesContext, plan: LogicalPlan): LogicalPlan = {
    val ctes = ctx.namedQuery.asScala.map { nCtx =>
      val namedQuery = visitNamedQuery(nCtx)
      val maxDepth: Option[Int] = if (nCtx.integerValue() != null) {
        if (ctx.RECURSIVE() == null) {
          operationNotAllowed("Cannot specify MAX RECURSION LEVEL when the CTE is not marked as " +
            "RECURSIVE", ctx)
        }
        Some(getIntegerValue(nCtx.integerValue()))
      } else {
        None
      }
      val materialized = if (nCtx.MATERIALIZED() != null) Some(nCtx.NOT() == null) else None
      UnresolvedCTERelation(namedQuery.alias, namedQuery, maxDepth, materialized)
    }
    // Check for duplicate names.
    val duplicates = ctes.groupBy(_.name.toLowerCase(Locale.ROOT)).filter(_._2.size > 1).keys
    if (duplicates.nonEmpty) {
      throw QueryParsingErrors.duplicateCteDefinitionNamesError(
        duplicates.map(toSQLId).mkString(", "), ctx)
    }
    UnresolvedWith(plan, ctes.toSeq, ctx.RECURSIVE() != null)
  }

  /**
   * Create a logical query plan for a hive-style FROM statement body.
   */
  private def withFromStatementBody(
      ctx: FromStatementBodyContext, plan: LogicalPlan): LogicalPlan = withOrigin(ctx) {
    // two cases for transforms and selects
    if (ctx.transformClause != null) {
      withTransformQuerySpecification(
        ctx,
        ctx.transformClause,
        ctx.lateralView,
        ctx.whereClause,
        ctx.aggregationClause,
        ctx.havingClause,
        ctx.windowClause,
        plan
      )
    } else {
      withSelectQuerySpecification(
        ctx,
        ctx.selectClause,
        ctx.lateralView,
        ctx.whereClause,
        ctx.aggregationClause,
        ctx.havingClause,
        ctx.windowClause,
        ctx.qualifyClause,
        plan,
        isPipeOperatorSelect = false
      )
    }
  }

  override def visitFromStatement(ctx: FromStatementContext): LogicalPlan = withOrigin(ctx) {
    val from = visitFromClause(ctx.fromClause)
    val selects = ctx.fromStatementBody.asScala.map { body =>
      withFromStatementBody(body, from).
        // Add organization statements.
        optionalMap(body.queryOrganization)(withQueryResultClauses(_, _, forPipeOperators = false))
    }
    // If there are multiple SELECT just UNION them together into one query.
    if (selects.length == 0) {
      // This is a "FROM <tableName>" clause with no other syntax.
      from
    } else if (selects.length == 1) {
      selects.head
    } else {
      Union(selects.toSeq)
    }
  }

  /**
   * Create a named logical plan.
   *
   * This is only used for Common Table Expressions.
   */
  override def visitNamedQuery(ctx: NamedQueryContext): SubqueryAlias = withOrigin(ctx) {
    val subQuery: LogicalPlan = plan(ctx.query).optionalMap(ctx.columnAliases)(
      (columnAliases, plan) =>
        UnresolvedSubqueryColumnAliases(visitIdentifierList(columnAliases), plan)
    )
    // Use getIdentifierText to handle both regular identifiers and IDENTIFIER('literal')
    SubqueryAlias(getIdentifierText(ctx.name), subQuery)
  }

  /**
   * Create a logical plan which allows for multiple inserts using one 'from' statement. These
   * queries have the following SQL form:
   * {{{
   *   [WITH cte...]?
   *   FROM src
   *   [INSERT INTO tbl1 SELECT *]+
   * }}}
   * For example:
   * {{{
   *   FROM db.tbl1 A
   *   INSERT INTO dbo.tbl1 SELECT * WHERE A.value = 10 LIMIT 5
   *   INSERT INTO dbo.tbl2 SELECT * WHERE A.value = 12
   * }}}
   * This (Hive) feature cannot be combined with set-operators.
   */
  override def visitMultiInsertQuery(ctx: MultiInsertQueryContext): LogicalPlan = withOrigin(ctx) {
    val from = visitFromClause(ctx.fromClause)

    // Build the insert clauses.
    val inserts = ctx.multiInsertQueryBody.asScala.map { body =>
      withInsertInto(body.insertInto,
        withFromStatementBody(body.fromStatementBody, from).
          optionalMap(body.fromStatementBody.queryOrganization)(
            withQueryResultClauses(_, _, forPipeOperators = false)),
        queryAliasCtx = null)
    }

    // If there are multiple INSERTS just UNION them together into one query.
    if (inserts.length == 1) {
      inserts.head
    } else {
      Union(inserts.toSeq)
    }
  }

  /**
   * Create a logical plan for a regular (single-insert) query.
   */
  override def visitSingleInsertQuery(
      ctx: SingleInsertQueryContext): LogicalPlan = withOrigin(ctx) {
    withInsertInto(ctx.insertInto(), visitQuery(ctx.query), queryAliasCtx = ctx.queryAlias)
  }

  /**
   * Parameters used for writing query to a table.
   */
  case class InsertTableParams(
      relationCtx: IdentifierReferenceContext,
      options: Option[OptionsClauseContext],
      userSpecifiedCols: Seq[String],
      partitionSpec: Map[String, Option[String]],
      ifPartitionNotExists: Boolean,
      byName: Boolean,
      replaceCriteriaOpt: Option[InsertReplaceCriteria] = None)

  /**
   * Parameters used for writing query to a directory: (isLocal, CatalogStorageFormat, provider).
   */
  type InsertDirParams = (Boolean, CatalogStorageFormat, Option[String])

  /**
   * Add an
   * {{{
   *   INSERT [WITH SCHEMA EVOLUTION] OVERWRITE
   *     TABLE tableIdentifier [partitionSpec [IF NOT EXISTS]]? [identifierList]
   *   INSERT [WITH SCHEMA EVOLUTION] INTO
   *     [TABLE] tableIdentifier [partitionSpec] ([BY NAME] | [identifierList])
   *   INSERT [WITH SCHEMA EVOLUTION] INTO [TABLE] tableIdentifier tableAlias [BY NAME]
   *     REPLACE (WHERE | ON) booleanExpression
   *   INSERT [WITH SCHEMA EVOLUTION] INTO [TABLE] tableIdentifier tableAlias [BY NAME]
   *     REPLACE USING identifierList
   *   INSERT OVERWRITE [LOCAL] DIRECTORY STRING [rowFormat] [createFileFormat]
   *   INSERT OVERWRITE [LOCAL] DIRECTORY [STRING] tableProvider [OPTIONS tablePropertyList]
   * }}}
   * operation to logical plan
   */
  protected def withInsertInto(
      ctx: InsertIntoContext,
      query: LogicalPlan,
      queryAliasCtx: TableAliasContext): LogicalPlan = withOrigin(ctx) {
    ctx match {
      case table: InsertIntoTableContext =>
        val insertParams = visitInsertIntoTable(table)
        createInsertIntoStatement(
          insertParams = insertParams,
          query = query,
          overwrite = false,
          withSchemaEvolution = table.EVOLUTION() != null,
          writePrivileges = Set(TableWritePrivilege.INSERT))
      case table: InsertOverwriteTableContext =>
        val insertParams = visitInsertOverwriteTable(table)
        createInsertIntoStatement(
          insertParams = insertParams,
          query = query,
          overwrite = true,
          withSchemaEvolution = table.EVOLUTION() != null,
          writePrivileges = Set(TableWritePrivilege.INSERT, TableWritePrivilege.DELETE))
      case ctx: InsertIntoReplaceBooleanCondContext =>
        // Although REPLACE WHERE and REPLACE ON share a unified grammar rule, they have
        // different SQL semantics:
        // - REPLACE WHERE deletes table rows that satisfy the given predicate.
        // - REPLACE ON only deletes table rows that match at least one source row.
        // For example, with an empty source query, REPLACE ON never deletes any table rows,
        // while REPLACE WHERE still can.
        val isInsertReplaceWhere = ctx.WHERE() != null
        if (isInsertReplaceWhere) {
          val insertParams = visitInsertIntoReplaceWhere(ctx)
          createInsertIntoStatement(
            insertParams = insertParams,
            query = query,
            overwrite = true,
            withSchemaEvolution = ctx.EVOLUTION() != null,
            writePrivileges = Set(TableWritePrivilege.INSERT, TableWritePrivilege.DELETE))
        } else {
          val insertParams = visitInsertIntoReplaceOn(ctx)
          val finalQuery = {
            val queryAliasOpt =
              getTableAliasWithoutColumnAlias(queryAliasCtx, "INSERT REPLACE ON")
            queryAliasOpt.map { queryAlias =>
              withOrigin(queryAliasCtx) {
                SubqueryAlias(queryAlias, child = query)
              }
            }.getOrElse(query)
          }
          createInsertIntoStatement(
            insertParams = insertParams,
            query = finalQuery,
            overwrite = true,
            withSchemaEvolution = ctx.EVOLUTION() != null,
            writePrivileges = Set(TableWritePrivilege.INSERT, TableWritePrivilege.DELETE))
        }
      case ctx: InsertIntoReplaceUsingContext =>
        val insertParams = visitInsertIntoReplaceUsing(ctx)
        createInsertIntoStatement(
          insertParams = insertParams,
          query = query,
          overwrite = true,
          withSchemaEvolution = ctx.EVOLUTION() != null,
          writePrivileges = Set(TableWritePrivilege.INSERT, TableWritePrivilege.DELETE))
      case dir: InsertOverwriteDirContext =>
        val (isLocal, storage, provider) = visitInsertOverwriteDir(dir)
        InsertIntoDir(isLocal, storage, provider, query, overwrite = true)
      case hiveDir: InsertOverwriteHiveDirContext =>
        val (isLocal, storage, provider) = visitInsertOverwriteHiveDir(hiveDir)
        InsertIntoDir(isLocal, storage, provider, query, overwrite = true)
      case _ =>
        throw QueryParsingErrors.invalidInsertIntoError(ctx)
    }
  }

  /**
   * Add an INSERT INTO TABLE operation to the logical plan.
   */
  override def visitInsertIntoTable(
      ctx: InsertIntoTableContext): InsertTableParams = withOrigin(ctx) {
    val userSpecifiedCols =
      Option(ctx.identifierList()).map(visitIdentifierList).getOrElse(Nil)
    val partitionSpec = Option(ctx.partitionSpec).map(visitPartitionSpec).getOrElse(Map.empty)

    blockBang(ctx.errorCapturingNot())

    if (ctx.EXISTS != null) {
      invalidStatement("INSERT INTO ... IF NOT EXISTS", ctx)
    }

    InsertTableParams(
      relationCtx = ctx.identifierReference(),
      options = Option(ctx.optionsClause()),
      userSpecifiedCols = userSpecifiedCols,
      partitionSpec = partitionSpec,
      ifPartitionNotExists = false,
      byName = ctx.NAME() != null)
  }

  /**
   * Add an INSERT OVERWRITE TABLE operation to the logical plan.
   */
  override def visitInsertOverwriteTable(
      ctx: InsertOverwriteTableContext): InsertTableParams = withOrigin(ctx) {
    assert(ctx.OVERWRITE() != null)
    val userSpecifiedCols =
      Option(ctx.identifierList()).map(visitIdentifierList).getOrElse(Nil)
    val partitionSpec = Option(ctx.partitionSpec).map(visitPartitionSpec).getOrElse(Map.empty)

    blockBang(ctx.errorCapturingNot())

    val dynamicPartitionKeys: Map[String, Option[String]] = partitionSpec.filter(_._2.isEmpty)
    if (ctx.EXISTS != null && dynamicPartitionKeys.nonEmpty) {
      operationNotAllowed("IF NOT EXISTS with dynamic partitions: " +
        dynamicPartitionKeys.keys.mkString(", "), ctx)
    }

    InsertTableParams(
      relationCtx = ctx.identifierReference,
      options = Option(ctx.optionsClause()),
      userSpecifiedCols = userSpecifiedCols,
      partitionSpec = partitionSpec,
      ifPartitionNotExists = ctx.EXISTS() != null,
      byName = ctx.NAME() != null)
  }

  /**
   * Add an INSERT INTO REPLACE USING operation to the logical plan.
   */
  override def visitInsertIntoReplaceUsing(
      ctx: InsertIntoReplaceUsingContext): InsertTableParams = withOrigin(ctx) {
    if (!SQLConf.get.getConf(SQLConf.INSERT_INTO_REPLACE_USING_ENABLED)) {
      throw QueryParsingErrors.insertReplaceUsingNotEnabled(ctx)
    }
    val byName = ctx.NAME() != null
    if (byName && !SQLConf.get.getConf(SQLConf.INSERT_INTO_REPLACE_USING_BY_NAME_ENABLED)) {
      throw QueryParsingErrors.insertReplaceUsingByNameNotEnabled(ctx)
    }
    val replaceUsingCols = visitIdentifierList(ctx.identifierList())

    createInsertIntoReplaceParams(
      relationCtx = ctx.identifierReference(),
      optionsCtx = ctx.optionsClause(),
      userSpecifiedCols = Seq.empty,
      byName = byName,
      replaceCriteriaOpt = Some(InsertReplaceUsing(replaceUsingCols))
    )
  }

  /**
   * Add an INSERT INTO REPLACE ON operation to the logical plan.
   */
  def visitInsertIntoReplaceOn(
      ctx: InsertIntoReplaceBooleanCondContext): InsertTableParams = withOrigin(ctx) {
    if (!SQLConf.get.getConf(SQLConf.INSERT_INTO_REPLACE_ON_ENABLED)) {
      throw QueryParsingErrors.insertReplaceOnNotEnabled(ctx)
    }
    val byName = ctx.NAME() != null
    if (byName && !SQLConf.get.getConf(SQLConf.INSERT_INTO_REPLACE_ON_BY_NAME_ENABLED)) {
      throw QueryParsingErrors.insertReplaceOnByNameNotEnabled(ctx)
    }
    // Only REPLACE WHERE supports a column list, but the grammar rule is shared with REPLACE ON,
    // so reject the column list here.
    if (ctx.identifierList() != null) {
      throw QueryParsingErrors.insertReplaceOnColumnListNotAllowed(ctx.identifierList())
    }
    val replaceOnCond = expression(ctx.replaceCondition)
    val tableAliasOpt =
      getTableAliasWithoutColumnAlias(ctx.tableAlias(), "INSERT REPLACE ON")

    createInsertIntoReplaceParams(
      relationCtx = ctx.identifierReference(),
      optionsCtx = ctx.optionsClause(),
      userSpecifiedCols = Seq.empty,
      byName = byName,
      replaceCriteriaOpt = Some(InsertReplaceOn(replaceOnCond, tableAliasOpt))
    )
  }

  /**
   * Add an INSERT INTO REPLACE WHERE operation to the logical plan.
   */
  def visitInsertIntoReplaceWhere(
      ctx: InsertIntoReplaceBooleanCondContext): InsertTableParams = withOrigin(ctx) {
    // The grammar rule shared with REPLACE ON accepts a table alias, but REPLACE WHERE has no
    // use for it. Reject it explicitly for a clear parse error.
    if (ctx.tableAlias() != null && ctx.tableAlias().strictIdentifier() != null) {
      throw QueryParsingErrors.insertReplaceWhereTableAliasNotAllowed(ctx.tableAlias())
    }
    // BY NAME and a column list are mutually exclusive in the grammar.
    val userSpecifiedCols = Option(ctx.identifierList()).map(visitIdentifierList).getOrElse(Nil)
    if (userSpecifiedCols.nonEmpty &&
        !SQLConf.get.getConf(SQLConf.INSERT_INTO_REPLACE_WHERE_COLUMN_LIST_ENABLED)) {
      throw QueryParsingErrors.insertReplaceWhereColumnListNotEnabled(ctx.identifierList())
    }

    val deleteExpr = expression(ctx.replaceCondition)

    createInsertIntoReplaceParams(
      relationCtx = ctx.identifierReference(),
      optionsCtx = ctx.optionsClause(),
      userSpecifiedCols = userSpecifiedCols,
      byName = ctx.NAME() != null,
      replaceCriteriaOpt = Some(InsertReplaceWhere(deleteExpr))
    )
  }

  private def createInsertIntoReplaceParams(
      relationCtx: IdentifierReferenceContext,
      optionsCtx: OptionsClauseContext,
      userSpecifiedCols: Seq[String],
      byName: Boolean,
      replaceCriteriaOpt: Option[InsertReplaceCriteria]): InsertTableParams = {
    InsertTableParams(
      relationCtx = relationCtx,
      options = Option(optionsCtx),
      userSpecifiedCols = userSpecifiedCols,
      partitionSpec = Map[String, Option[String]](),
      ifPartitionNotExists = false,
      byName = byName,
      replaceCriteriaOpt = replaceCriteriaOpt)
  }

  /**
   * Creates an INSERT plan from [[InsertTableParams]]. A dynamic target is exposed only by the
   * temporary `UnresolvedInsert` plan. Once its identifier expression has been evaluated, analysis
   * continues with `InsertIntoStatement`, which a static target produces directly.
   */
  private def createInsertIntoStatement(
      insertParams: InsertTableParams,
      query: LogicalPlan,
      overwrite: Boolean,
      withSchemaEvolution: Boolean,
      writePrivileges: Set[TableWritePrivilege]): LogicalPlan = {
    val tableSlot = buildWriteTableSlot(
      insertParams.relationCtx, insertParams.options, writePrivileges)
    val unresolvedInsert = UnresolvedInsert(
      table = tableSlot,
      partitionSpec = insertParams.partitionSpec,
      userSpecifiedCols = insertParams.userSpecifiedCols,
      query = query,
      overwrite = overwrite,
      ifPartitionNotExists = insertParams.ifPartitionNotExists,
      byName = insertParams.byName,
      replaceCriteriaOpt = insertParams.replaceCriteriaOpt,
      withSchemaEvolution = withSchemaEvolution)

    tableSlot match {
      case target: UnresolvedInsertTarget =>
        unresolvedInsert.toInsertIntoStatement(target.toUnresolvedRelation)
      case _ => unresolvedInsert
    }
  }

  /**
   * Build the target of an INSERT. A dynamic IDENTIFIER remains inside `UnresolvedInsert` so its
   * expression receives normal analyzer traversal. The builder produces `UnresolvedInsertTarget`
   * rather than `UnresolvedRelation` so CTE substitution cannot interpret the target as a source.
   */
  private def buildWriteTableSlot(
      ctx: IdentifierReferenceContext,
      optionsClause: Option[OptionsClauseContext],
      writePrivileges: Set[TableWritePrivilege]): LogicalPlan = {
    val options = withOrigin(ctx) { resolveOptions(optionsClause) }
    withIdentClause(ctx, parts => withOrigin(ctx) {
      UnresolvedInsertTarget(parts, options, writePrivileges)
    })
  }

  /**
   * Write to a directory, returning a [[InsertIntoDir]] logical plan.
   */
  override def visitInsertOverwriteDir(
      ctx: InsertOverwriteDirContext): InsertDirParams = withOrigin(ctx) {
    throw QueryParsingErrors.insertOverwriteDirectoryUnsupportedError()
  }

  /**
   * Write to a directory, returning a [[InsertIntoDir]] logical plan.
   */
  override def visitInsertOverwriteHiveDir(
      ctx: InsertOverwriteHiveDirContext): InsertDirParams = withOrigin(ctx) {
    throw QueryParsingErrors.insertOverwriteDirectoryUnsupportedError()
  }

  private def getTableAliasWithoutColumnAlias(
      ctx: TableAliasContext, op: String): Option[String] = {
    if (ctx == null) {
      None
    } else {
      val ident = ctx.strictIdentifier()
      if (ctx.identifierList() != null) {
        throw QueryParsingErrors.columnAliasInOperationNotAllowedError(op, ctx)
      }
      if (ident != null) Some(ident.getText) else None
    }
  }

  override def visitDeleteFromTable(
      ctx: DeleteFromTableContext): LogicalPlan = withOrigin(ctx) {
    val table = createUnresolvedRelation(
      ctx.identifierReference, Option(ctx.optionsClause()),
      writePrivileges = Set(TableWritePrivilege.DELETE))
    val tableAlias = getTableAliasWithoutColumnAlias(ctx.tableAlias(), "DELETE")
    val aliasedTable = tableAlias.map(SubqueryAlias(_, table)).getOrElse(table)
    val predicate = if (ctx.whereClause() != null) {
      expression(ctx.whereClause().booleanExpression())
    } else {
      Literal.TrueLiteral
    }
    DeleteFromTable(aliasedTable, predicate)
  }

  override def visitUpdateTable(ctx: UpdateTableContext): LogicalPlan = withOrigin(ctx) {
    val table = createUnresolvedRelation(
      ctx.identifierReference, Option(ctx.optionsClause()),
      writePrivileges = Set(TableWritePrivilege.UPDATE))
    val tableAlias = getTableAliasWithoutColumnAlias(ctx.tableAlias(), "UPDATE")
    val aliasedTable = tableAlias.map(SubqueryAlias(_, table)).getOrElse(table)
    val assignments = withAssignments(ctx.setClause().assignmentList())
    val predicate = if (ctx.whereClause() != null) {
      Some(expression(ctx.whereClause().booleanExpression()))
    } else {
      None
    }

    UpdateTable(aliasedTable, assignments, predicate)
  }

  protected def withAssignments(assignCtx: SqlBaseParser.AssignmentListContext): Seq[Assignment] =
    withOrigin(assignCtx) {
      assignCtx.assignment().asScala.map { assign =>
        Assignment(assignmentTarget(assign.key, isUnsetKeyword(assign.value)),
          assignmentValue(assign.value))
      }.toSeq
    }

  /**
   * Creates the target of an assignment. A target that is only a name stays an
   * [[UnresolvedAttribute]], unless the value is `UNSET`.
   */
  private def assignmentTarget(ctx: AssignmentTargetContext, unset: Boolean): Expression = {
    val nameParts = visitMultipartIdentifier(ctx.name)
    if (ctx.subscripts.isEmpty && !unset) {
      UnresolvedAttribute(nameParts)
    } else {
      if (!assignmentTargetsEnabled) {
        throw QueryParsingErrors.assignmentTargetsNotEnabledError(
          SQLConf.ASSIGNMENT_TARGETS_ENABLED.key, ctx)
      }
      withOrigin(ctx) {
        val steps = ctx.subscripts.asScala.flatMap { step =>
          val subscript = withOrigin(step.subscript) {
            AssignmentSubscriptStep(expression(step.subscript), getOriginalText(step.subscript))
          }
          val names = step.fields.asScala.map { field =>
            withOrigin(field) { AssignmentNameStep(getIdentifierText(field)) }
          }
          subscript +: names
        }
        UnresolvedAssignmentTarget(nameParts, steps.toSeq)
      }
    }
  }

  private def assignmentTargetsEnabled: Boolean =
    conf.getConf(SQLConf.ASSIGNMENT_TARGETS_ENABLED)

  /** Creates the value of an assignment, which can be the keyword `UNSET`. */
  private def assignmentValue(ctx: ExpressionContext): Expression = {
    if (isUnsetKeyword(ctx)) {
      withOrigin(ctx) { UnsetAssignmentValue() }
    } else {
      checkNoUnsetKeyword(ctx)
      expression(ctx)
    }
  }

  /**
   * Whether an expression is only the keyword `UNSET`. Unlike `DEFAULT`, the keyword wins over a
   * column or variable of that name, which can be written as `` `unset` ``. It is a keyword only
   * if assignment targets are enabled.
   */
  private def isUnsetKeyword(ctx: ParserRuleContext): Boolean =
    (ctx.getStart eq ctx.getStop) && ctx.getStart.getType == SqlBaseParser.UNSET &&
      assignmentTargetsEnabled

  /** Fails if `UNSET` is used as a value anywhere in the expression, except in a subquery. */
  private def checkNoUnsetKeyword(ctx: ParserRuleContext): Unit = {
    val pending = mutable.Stack.empty[ParseTree]
    if (assignmentTargetsEnabled) {
      pending.push(ctx)
    }
    while (pending.nonEmpty) {
      pending.pop() match {
        case _: QueryContext =>
        case lambda: LambdaContext
            if lambda.identifier.asScala.exists(getIdentifierText(_).equalsIgnoreCase("unset")) =>
          // In the lambda function, `unset` is its parameter.
        case column: ColumnReferenceContext =>
          // `unset.a` is a field or column of something that is named `unset`.
          val isQualifier = column.getParent.isInstanceOf[DereferenceContext]
          if (!isQualifier && isUnsetKeyword(column)) {
            throw QueryParsingErrors.unsetPlacementInvalidError(column)
          }
        case node =>
          (0 until node.getChildCount).foreach(i => pending.push(node.getChild(i)))
      }
    }
  }

  /**
   * Fails if `UNSET` is used as a value in a select list or a `VALUES` clause that produces the
   * rows of the query.
   */
  private def checkNoUnsetKeywordInSelectList(ctx: ParserRuleContext): Unit = {
    val pending = mutable.Stack[ParserRuleContext](ctx)
    while (pending.nonEmpty) {
      pending.pop() match {
        case query: QueryContext => pending.push(query.queryTerm)
        case setOperation: SetOperationContext =>
          pending.push(setOperation.left, setOperation.right)
        case pipe: OperatorPipeStatementContext =>
          val right = pipe.operatorPipeRightSide
          // The expressions of SELECT, of EXTEND and AGGREGATE, and of SET and EVAL.
          val computed = Seq(
            Option(right.selectClause).map(_.namedExpressionSeq),
            Option(right.namedExpressionSeq),
            Option(right.operatorPipeSetAssignmentSeq)).flatten
          computed.foreach(checkNoUnsetKeyword)
          // Operators that can remove or replace columns only read their input, which can have a
          // column that is named `unset`. EXTEND and the remaining operators keep all columns.
          val keepsInput = right.EXTEND != null || (computed.isEmpty && right.AGGREGATE == null &&
            right.DROP == null && right.pivotClause == null && right.unpivotClause == null)
          if (keepsInput) {
            pending.push(pipe.left)
            Option(right.right).foreach(pending.push(_))
          }
        case term: QueryTermDefaultContext => pending.push(term.queryPrimary)
        case subquery: SubqueryContext => pending.push(subquery.query)
        case primary: QueryPrimaryDefaultContext => pending.push(primary.querySpecification)
        case select: RegularQuerySpecificationContext =>
          checkNoUnsetKeyword(select.selectClause.namedExpressionSeq)
        case from: FromStmtContext =>
          from.fromStatement.fromStatementBody.asScala.flatMap(body => Option(body.selectClause))
            .foreach(select => checkNoUnsetKeyword(select.namedExpressionSeq))
        case values: InlineTableDefault1Context =>
          values.inlineTable.expression.asScala.foreach(checkNoUnsetKeyword)
        case _ =>
      }
    }
  }

  override def visitMergeIntoTable(ctx: MergeIntoTableContext): LogicalPlan = withOrigin(ctx) {
    val withSchemaEvolution = ctx.EVOLUTION() != null

    // The target and source may each carry their own dynamic table options via `WITH (...)`.
    val sourceTableOrQuery = if (ctx.source != null) {
      createUnresolvedRelation(ctx.source, Option(ctx.sourceOptions))
    } else if (ctx.sourceQuery != null) {
      visitQuery(ctx.sourceQuery)
    } else {
      throw QueryParsingErrors.emptySourceForMergeError(ctx)
    }
    val sourceTableAlias = getTableAliasWithoutColumnAlias(ctx.sourceAlias, "MERGE")
    val aliasedSource =
      sourceTableAlias.map(SubqueryAlias(_, sourceTableOrQuery)).getOrElse(sourceTableOrQuery)

    val mergeCondition = expression(ctx.mergeCondition)

    val matchedActions = ctx.matchedClause().asScala.map {
      clause => {
        if (clause.matchedAction().DELETE() != null) {
          DeleteAction(Option(clause.matchedCond).map(expression))
        } else if (clause.matchedAction().UPDATE() != null) {
          val condition = Option(clause.matchedCond).map(expression)
          if (clause.matchedAction().ASTERISK() != null) {
            UpdateStarAction(condition)
          } else {
            UpdateAction(condition, withAssignments(clause.matchedAction().assignmentList()))
          }
        } else {
          throw SparkException.internalError(
            s"Unrecognized matched action: ${clause.matchedAction().getText}")
        }
      }
    }.toSeq
    val notMatchedActions = ctx.notMatchedClause().asScala.map {
      clause => {
        if (clause.notMatchedAction().INSERT() != null) {
          val condition = Option(clause.notMatchedCond).map(expression)
          if (clause.notMatchedAction().ASTERISK() != null) {
            InsertStarAction(condition)
          } else {
            val columns = clause.notMatchedAction().columns.multipartIdentifier()
                .asScala.map(attr => UnresolvedAttribute(visitMultipartIdentifier(attr)))
            val values = clause.notMatchedAction().expression().asScala.map(expression)
            if (columns.size != values.size) {
              throw QueryParsingErrors.insertedValueNumberNotMatchColumnNumberError(
                columns.size, values.size, clause)
            }
            InsertAction(condition, columns.zip(values).map(kv => Assignment(kv._1, kv._2)).toSeq)
          }
        } else {
          throw SparkException.internalError(
            s"Unrecognized matched action: ${clause.notMatchedAction().getText}")
        }
      }
    }.toSeq
    val notMatchedBySourceActions = ctx.notMatchedBySourceClause().asScala.map {
      clause => {
        val notMatchedBySourceAction = clause.notMatchedBySourceAction()
        if (notMatchedBySourceAction.DELETE() != null) {
          DeleteAction(Option(clause.notMatchedBySourceCond).map(expression))
        } else if (notMatchedBySourceAction.UPDATE() != null) {
          val condition = Option(clause.notMatchedBySourceCond).map(expression)
          UpdateAction(condition,
            withAssignments(clause.notMatchedBySourceAction().assignmentList()))
        } else {
          throw SparkException.internalError(
            s"Unrecognized matched action: ${clause.notMatchedBySourceAction().getText}")
        }
      }
    }.toSeq
    if (matchedActions.isEmpty && notMatchedActions.isEmpty && notMatchedBySourceActions.isEmpty) {
      throw QueryParsingErrors.mergeStatementWithoutWhenClauseError(ctx)
    }
    // children being empty means that the condition is not set
    val matchedActionSize = matchedActions.length
    if (matchedActionSize >= 2 && !matchedActions.init.forall(_.condition.nonEmpty)) {
      throw QueryParsingErrors.nonLastMatchedClauseOmitConditionError(ctx)
    }
    val notMatchedActionSize = notMatchedActions.length
    if (notMatchedActionSize >= 2 && !notMatchedActions.init.forall(_.condition.nonEmpty)) {
      throw QueryParsingErrors.nonLastNotMatchedClauseOmitConditionError(ctx)
    }
    val notMatchedBySourceActionSize = notMatchedBySourceActions.length
    if (notMatchedBySourceActionSize >= 2 &&
     !notMatchedBySourceActions.init.forall(_.condition.nonEmpty)) {
      throw QueryParsingErrors.nonLastNotMatchedBySourceClauseOmitConditionError(ctx)
    }

    val targetTable = createUnresolvedRelation(
      ctx.target,
      Option(ctx.targetOptions),
      writePrivileges = MergeIntoTable.getWritePrivileges(
        matchedActions, notMatchedActions, notMatchedBySourceActions))
    val targetTableAlias = getTableAliasWithoutColumnAlias(ctx.targetAlias, "MERGE")
    val aliasedTarget = targetTableAlias.map(SubqueryAlias(_, targetTable)).getOrElse(targetTable)
    MergeIntoTable(
      aliasedTarget,
      aliasedSource,
      mergeCondition,
      matchedActions,
      notMatchedActions,
      notMatchedBySourceActions,
      withSchemaEvolution)
  }

  protected def buildAutoCdcInto(ctx: AutoCdcCommandContext): AutoCdcInto =
    withOrigin(ctx) {
      val target = UnresolvedIdentifier(visitMultipartIdentifier(ctx.target))
      val params = parseAutoCdcParams(ctx.autoCdcParameters())
      AutoCdcInto(
        targetTable = target,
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
        ignoreNullUpdatesExceptColumns = params.ignoreNullUpdatesExceptColumns)
    }

  protected def parseAutoCdcParams(params: AutoCdcParametersContext): AutoCdcParams =
    withOrigin(params) {
      // The source is parsed as a general `relationPrimary` to allow richer streaming queries
      // (e.g. streaming TVFs, or a STREAM(...) source with options and watermark). It must still
      // read from a streaming source; a batch relation is not a valid AUTO CDC source.
      val source = plan(params.source)
      if (!source.isStreaming) {
        withOrigin(params.source) {
          operationNotAllowed(
            "AUTO CDC source must be a streaming query, e.g. STREAM(<table>).", params.source)
        }
      }
      val keys = visitIdentifierSeq(params.keys).map(UnresolvedAttribute.quoted)

      // The optional clauses may appear in any order after `KEYS (...)`, so the grammar accepts
      // each any number of times; reject an accidental repeat here rather than silently taking
      // the last occurrence.
      checkDuplicateClauses(params.autoCdcDeleteClause(), "APPLY AS DELETE WHEN", params)
      checkDuplicateClauses(params.autoCdcSequenceByClause(), "SEQUENCE BY", params)
      checkDuplicateClauses(params.autoCdcColumnsClause(), "COLUMNS", params)
      checkDuplicateClauses(params.autoCdcStoredAsClause(), "STORED AS SCD TYPE", params)
      checkDuplicateClauses(params.autoCdcTrackHistoryClause(), "TRACK HISTORY ON", params)
      checkDuplicateClauses(params.autoCdcIgnoreNullClause(), "IGNORE NULL UPDATES", params)

      val deleteCondition = params.autoCdcDeleteClause().asScala.headOption
        .map(c => expression(c.deleteCondition))

      // SEQUENCE BY is mandatory, but the grammar accepts the clauses as an unordered set, so
      // require it explicitly here.
      val sequenceByClause = params.autoCdcSequenceByClause().asScala.headOption.getOrElse {
        throw QueryParsingErrors.missingClausesForOperation(params, "SEQUENCE BY", "AUTO CDC")
      }
      val sequencing = expression(sequenceByClause.sequence)

      val columnsClause = params.autoCdcColumnsClause().asScala.headOption
      val includeColumns = columnsClause.collect {
        case c if c.columns != null =>
          visitIdentifierSeq(c.columns).map(UnresolvedAttribute.quoted)
      }
      val excludeColumns = columnsClause.collect {
        case c if c.exceptCols != null =>
          visitIdentifierSeq(c.exceptCols).map(UnresolvedAttribute.quoted)
      }

      // STORED AS SCD TYPE <n>. Absent clause defaults to SCD Type 1. Only 1 and 2 are
      // supported; reject anything else (including oversized numeric literals) with a clear
      // error rather than a generic parse failure or NumberFormatException. Match on the token
      // text rather than parsing to Int so an overflowing literal cannot throw.
      val storedAsScdType = params.autoCdcStoredAsClause().asScala.headOption match {
        case Some(c) =>
          c.scdType.getText match {
            case "1" => 1
            case "2" => 2
            case other =>
              operationNotAllowed(
                s"Unsupported SCD type: $other. AUTO CDC only supports STORED AS SCD TYPE 1 " +
                  "or SCD TYPE 2.", c)
          }
        case None => 1
      }

      val trackHistoryClause = params.autoCdcTrackHistoryClause().asScala.headOption
      val trackHistoryColumns = trackHistoryClause.collect {
        case c if c.trackCols != null =>
          visitIdentifierSeq(c.trackCols).map(UnresolvedAttribute.quoted)
      }
      val trackHistoryExceptColumns = trackHistoryClause.collect {
        case c if c.nonTrackCols != null =>
          visitIdentifierSeq(c.nonTrackCols).map(UnresolvedAttribute.quoted)
      }

      // IGNORE NULL UPDATES [ON (cols) | ON * EXCEPT (cols)]. The bare clause ignores nulls on all
      // columns; the two subset forms are mutually exclusive by construction. `ignoreNullUpdates`
      // records whether the clause is present at all, which distinguishes "ignore nulls on all
      // columns" (present, no subset) from "off" (absent) when both column lists are empty.
      val ignoreNullClause = params.autoCdcIgnoreNullClause().asScala.headOption
      val ignoreNullUpdates = ignoreNullClause.isDefined
      val ignoreNullUpdatesColumns = ignoreNullClause.collect {
        case c if c.ignoreNullCols != null =>
          visitIdentifierSeq(c.ignoreNullCols).map(UnresolvedAttribute.quoted)
      }
      val ignoreNullUpdatesExceptColumns = ignoreNullClause.collect {
        case c if c.ignoreNullExceptCols != null =>
          visitIdentifierSeq(c.ignoreNullExceptCols).map(UnresolvedAttribute.quoted)
      }

      AutoCdcParams(
        source = source,
        keys = keys,
        deleteCondition = deleteCondition,
        sequencing = sequencing,
        includeColumns = includeColumns,
        excludeColumns = excludeColumns,
        storedAsScdType = storedAsScdType,
        trackHistoryColumns = trackHistoryColumns,
        trackHistoryExceptColumns = trackHistoryExceptColumns,
        ignoreNullUpdates = ignoreNullUpdates,
        ignoreNullUpdatesColumns = ignoreNullUpdatesColumns,
        ignoreNullUpdatesExceptColumns = ignoreNullUpdatesExceptColumns)
    }

  /**
   * Returns the parameters for [[UnresolvedExecuteImmediate]] logical plan.
   * Expected format:
   * {{{
   *   EXECUTE IMMEDIATE {query_string|string_literal}
   *   [INTO target1, target2] [USING param1, param2, ...]
   * }}}
   */
  override def visitExecuteImmediate(ctx: ExecuteImmediateContext): LogicalPlan = withOrigin(ctx) {
    // With the new grammar, queryParam is now an expression
    val queryParam = expression(ctx.queryParam)

    val targetVars = Option(ctx.targetVariable).toSeq
      .flatMap(v => visitMultipartIdentifierList(v))
    val exprs = Option(ctx.executeImmediateUsing).map {
      visitExecuteImmediateUsing(_)
    }.getOrElse{ Seq.empty }

    UnresolvedExecuteImmediate(queryParam, exprs, targetVars)
  }

  override def visitExecuteImmediateUsing(
      ctx: ExecuteImmediateUsingContext): Seq[Expression] = withOrigin(ctx) {
    val expressions = Option(ctx).toSeq
      .flatMap(ctx => visitNamedExpressionSeq(ctx.params))
    val resultExpr = expressions.map(e => e._1)

    validateExecImmediateArguments(resultExpr, ctx)
    resultExpr
  }

  /**
   * Performs validation on the arguments to EXECUTE IMMEDIATE.
   */
  private def validateExecImmediateArguments(
    expressions: Seq[Expression],
    ctx : ExecuteImmediateUsingContext) : Unit = {
    val duplicateAliases = expressions
      .filter(_.isInstanceOf[Alias])
      .groupBy {
        case Alias(arg, name) => name
      }.filter(group => group._2.size > 1)

    if (duplicateAliases.nonEmpty) {
      throw QueryParsingErrors.duplicateArgumentNamesError(duplicateAliases.keys.toSeq, ctx)
    }
  }

  override def visitMultipartIdentifierList(
      ctx: MultipartIdentifierListContext): Seq[UnresolvedAttribute] = withOrigin(ctx) {
    ctx.multipartIdentifier.asScala.map(typedVisit[Seq[String]]).map(new UnresolvedAttribute(_))
      .toSeq
  }

/**
   * Create a partition specification map.
   */
  override def visitPartitionSpec(
      ctx: PartitionSpecContext): Map[String, Option[String]] = withOrigin(ctx) {
    val legacyNullAsString =
      conf.getConf(SQLConf.LEGACY_PARSE_NULL_PARTITION_SPEC_AS_STRING_LITERAL)
    val keepPartitionSpecAsString =
      conf.getConf(SQLConf.LEGACY_KEEP_PARTITION_SPEC_AS_STRING_LITERAL)

    val parts = ctx.partitionVal.asScala.map { pVal =>
      // Check if the query attempted to refer to a DEFAULT column value within the PARTITION clause
      // and return a specific error to help guide the user, since this is not allowed.
      if (pVal.DEFAULT != null) {
        throw QueryParsingErrors.defaultColumnReferencesNotAllowedInPartitionSpec(ctx)
      }
      val name = getIdentifierText(pVal.identifier)
      val value = Option(pVal.constant).map(v => {
        visitStringConstant(v, legacyNullAsString, keepPartitionSpecAsString)
      })
      name -> value
    }
    // Before calling `toMap`, we check duplicated keys to avoid silently ignore partition values
    // in partition spec like PARTITION(a='1', b='2', a='3'). The real semantical check for
    // partition columns will be done in analyzer.
    if (conf.caseSensitiveAnalysis) {
      checkDuplicateKeys(parts.toSeq, ctx)
    } else {
      checkDuplicateKeys(parts.map(kv => kv._1.toLowerCase(Locale.ROOT) -> kv._2).toSeq, ctx)
    }
    parts.toMap
  }

  /**
   * Create a partition specification map without optional values.
   */
  protected def visitNonOptionalPartitionSpec(
      ctx: PartitionSpecContext): Map[String, String] = withOrigin(ctx) {
    visitPartitionSpec(ctx).map {
      case (key, None) => throw QueryParsingErrors.emptyPartitionKeyError(key, ctx)
      case (key, Some(value)) => key -> value
    }
  }

  /**
   * Convert a constant of any type into a string. This is typically used in DDL commands, and its
   * main purpose is to prevent slight differences due to back to back conversions i.e.:
   * String -> Literal -> String.
   */
  protected def visitStringConstant(
      ctx: ConstantContext,
      legacyNullAsString: Boolean = false,
      keepPartitionSpecAsString: Boolean = false): String = withOrigin(ctx) {
    expression(ctx) match {
      case Literal(null, _) if !legacyNullAsString => null
      case l @ Literal(null, _) => l.toString
      case l: Literal =>
        if (keepPartitionSpecAsString && !ctx.isInstanceOf[StringLiteralContext]) {
          ctx.getText
        } else {
          // TODO For v2 commands, we will cast the string back to its actual value,
          //  which is a waste and can be improved in the future.
          Cast(l, StringType, Some(conf.sessionLocalTimeZone)).eval().toString
        }
      case other =>
        throw new SparkIllegalArgumentException(
          errorClass = "_LEGACY_ERROR_TEMP_3222",
          messageParameters = Map("expr" -> other.sql)
        )
    }
  }

  /**
   * Add ORDER BY/SORT BY/CLUSTER BY/DISTRIBUTE BY/LIMIT/WINDOWS clauses to the logical plan. These
   * clauses determine the shape (ordering/partitioning/rows) of the query result.
   *
   * If 'forPipeOperators' is true, throws an error if the WINDOW clause is present (since it breaks
   * the composability of the pipe operators) or if more than one clause is present (this can be
   * useful when parsing clauses used with pipe operations which only allow one instance of these
   * clauses each).
   */
  private def withQueryResultClauses(
      ctx: QueryOrganizationContext,
      query: LogicalPlan,
      forPipeOperators: Boolean): LogicalPlan = withOrigin(ctx) {
    import ctx._
    var clause = ""

    // Handle ORDER BY, SORT BY, DISTRIBUTE BY, and CLUSTER BY clause.
    val withOrder = if (
      !order.isEmpty && sort.isEmpty && distributeBy.isEmpty && clusterBy.isEmpty) {
      clause = PipeOperators.orderByClause
      Sort(order.asScala.map(visitSortItemAndReplaceOrdinals).toSeq, global = true, query)
    } else if (order.isEmpty && !sort.isEmpty && distributeBy.isEmpty && clusterBy.isEmpty) {
      clause = PipeOperators.sortByClause
      Sort(sort.asScala.map(visitSortItemAndReplaceOrdinals).toSeq, global = false, query)
    } else if (order.isEmpty && sort.isEmpty && !distributeBy.isEmpty && clusterBy.isEmpty) {
      clause = PipeOperators.distributeByClause
      withRepartitionByExpression(ctx, expressionList(distributeBy), query)
    } else if (order.isEmpty && !sort.isEmpty && !distributeBy.isEmpty && clusterBy.isEmpty) {
      clause = PipeOperators.sortByDistributeByClause
      Sort(
        sort.asScala.map(visitSortItemAndReplaceOrdinals).toSeq,
        global = false,
        withRepartitionByExpression(ctx, expressionList(distributeBy), query))
    } else if (order.isEmpty && sort.isEmpty && distributeBy.isEmpty && !clusterBy.isEmpty) {
      clause = PipeOperators.clusterByClause
      val expressions = expressionList(clusterBy)
      Sort(
        expressions.map(SortOrder(_, Ascending)),
        global = false,
        withRepartitionByExpression(ctx, expressions, query))
    } else if (order.isEmpty && sort.isEmpty && distributeBy.isEmpty && clusterBy.isEmpty) {
      // [EMPTY]
      query
    } else {
      throw QueryParsingErrors.combinationQueryResultClausesUnsupportedError(ctx)
    }

    // WINDOWS
    val withWindow = withOrder.optionalMap(windowClause) {
      withWindowClause(_, _, forPipeOperators)
    }
    if (forPipeOperators && windowClause != null) {
      throw QueryParsingErrors.clausesWithPipeOperatorsUnsupportedError(
        ctx, s"the ${PipeOperators.windowClause} clause")
    }

    // OFFSET
    // - OFFSET 0 is the same as omitting the OFFSET clause
    val withOffset = withWindow.optional(offset) {
      if (forPipeOperators && clause.nonEmpty) {
        throw QueryParsingErrors.multipleQueryResultClausesWithPipeOperatorsUnsupportedError(
          ctx, clause, PipeOperators.offsetClause)
      }
      clause = PipeOperators.offsetClause
      Offset(typedVisit(offset), withWindow)
    }

    // LIMIT
    if (forPipeOperators && clause.nonEmpty
      && clause != PipeOperators.offsetClause && limit != null) {
      throw QueryParsingErrors.multipleQueryResultClausesWithPipeOperatorsUnsupportedError(
        ctx, clause, PipeOperators.limitClause)
    }
    // LIMIT ALL creates LimitAll node which can be used for infinite recursions in recursive CTEs.
    if (ctx.ALL() != null) {
      clause = PipeOperators.limitClause
      LimitAll(withOffset)
    } else {
      withOffset.optional(limit) {
        clause = PipeOperators.limitClause
        Limit(typedVisit(limit), withOffset)
      }
    }
  }

  /**
   * Create a clause for DISTRIBUTE BY.
   */
  protected def withRepartitionByExpression(
      ctx: QueryOrganizationContext,
      expressions: Seq[Expression],
      query: LogicalPlan): LogicalPlan = {
    throw QueryParsingErrors.distributeByUnsupportedError(ctx)
  }

  override def visitTransformQuerySpecification(
      ctx: TransformQuerySpecificationContext): LogicalPlan = withOrigin(ctx) {
    val from = OneRowRelation().optional(ctx.fromClause) {
      visitFromClause(ctx.fromClause)
    }
    withTransformQuerySpecification(
      ctx,
      ctx.transformClause,
      ctx.lateralView,
      ctx.whereClause,
      ctx.aggregationClause,
      ctx.havingClause,
      ctx.windowClause,
      from
    )
  }

  override def visitRegularQuerySpecification(
      ctx: RegularQuerySpecificationContext): LogicalPlan = withOrigin(ctx) {
    val from = OneRowRelation().optional(ctx.fromClause) {
      visitFromClause(ctx.fromClause)
    }
    withSelectQuerySpecification(
      ctx,
      ctx.selectClause,
      ctx.lateralView,
      ctx.whereClause,
      ctx.aggregationClause,
      ctx.havingClause,
      ctx.windowClause,
      ctx.qualifyClause,
      from,
      isPipeOperatorSelect = false
    )
  }

  private def getAliasFunc(ctx: ParseTree): Option[Expression => String] = {
    if (conf.getConf(SQLConf.STABLE_DERIVED_COLUMN_ALIAS_ENABLED)) {
      Some(_ => toExprAlias(ctx))
    } else {
      None
    }
  }

  override def visitNamedExpressionSeq(
      ctx: NamedExpressionSeqContext): Seq[(Expression, Option[Expression => String])] = {
    Option(ctx).toSeq
      .flatMap(_.namedExpression.asScala)
      .map(ctx => (typedVisit[Expression](ctx), getAliasFunc(ctx)))
  }

  override def visitExpressionSeq(
      ctx: ExpressionSeqContext): Seq[(Expression, Option[Expression => String])] = {
    Option(ctx).toSeq
      .flatMap(_.expression.asScala)
      .map(ctx => (typedVisit[Expression](ctx), getAliasFunc(ctx)))
  }

  /**
   * Create a logical plan using a having clause.
   */
  private def withHavingClause(
      ctx: HavingClauseContext, plan: LogicalPlan): LogicalPlan = {
    // Note that we add a cast to non-predicate expressions. If the expression itself is
    // already boolean, the optimizer will get rid of the unnecessary cast.
    val predicate = expression(ctx.booleanExpression) match {
      case p: Predicate => p
      case e => Cast(e, BooleanType)
    }
    UnresolvedHaving(predicate, plan)
  }

  /**
   * Create a logical plan using a qualify clause.
   */
  private def withQualifyClause(
      ctx: QualifyClauseContext, plan: LogicalPlan): LogicalPlan = {
    val predicate = expression(ctx.booleanExpression) match {
      case p: Predicate => p
      case e => Cast(e, BooleanType)
    }
    UnresolvedQualify(predicate, plan)
  }

  /**
   * Create a logical plan using a where clause.
   */
  private def withWhereClause(ctx: WhereClauseContext, plan: LogicalPlan): LogicalPlan = {
    Filter(expression(ctx.booleanExpression), plan)
  }

  /**
   * Add a hive-style transform (SELECT TRANSFORM/MAP/REDUCE) query specification to a logical plan.
   */
  private def withTransformQuerySpecification(
      ctx: ParserRuleContext,
      transformClause: TransformClauseContext,
      lateralView: java.util.List[LateralViewContext],
      whereClause: WhereClauseContext,
      aggregationClause: AggregationClauseContext,
      havingClause: HavingClauseContext,
      windowClause: WindowClauseContext,
      relation: LogicalPlan): LogicalPlan = withOrigin(ctx) {
    if (transformClause.setQuantifier != null) {
      throw QueryParsingErrors.transformNotSupportQuantifierError(transformClause.setQuantifier)
    }
    // Create the attributes. Script I/O is always unbounded STRING (Hive wire format).
    // Declared CHAR/VARCHAR types are assigned in a Project below when first-class types
    // are enabled, using the original schema so quoted field names are not re-parsed.
    val (attributes, schema, schemaLess) = if (transformClause.colTypeList != null) {
      // Typed return columns.
      val origSchema = createSchema(transformClause.colTypeList)
      val replacedSchema = CharVarcharUtils.replaceCharVarcharWithStringInSchemaAlways(origSchema)
      (DataTypeUtils.toAttributes(replacedSchema), origSchema, false)
    } else if (transformClause.identifierSeq != null) {
      // Untyped return columns.
      val attrs = visitIdentifierSeq(transformClause.identifierSeq).map { name =>
        AttributeReference(name, StringType, nullable = true)()
      }
      (attrs, StructType(Nil), false)
    } else {
      (Seq(AttributeReference("key", StringType)(),
        AttributeReference("value", StringType)()), StructType(Nil), true)
    }

    val plan = visitCommonSelectQueryClausePlan(
      relation,
      visitExpressionSeq(transformClause.expressionSeq),
      lateralView,
      whereClause,
      aggregationClause,
      havingClause,
      windowClause,
      qualifyClause = null,
      isDistinct = false,
      isPipeOperatorSelect = false)

    val scriptTransform = ScriptTransformation(
      string(visitStringLit(transformClause.script)),
      attributes,
      plan,
      withScriptIOSchema(
        ctx,
        transformClause.inRowFormat,
        transformClause.recordWriter,
        transformClause.outRowFormat,
        transformClause.recordReader,
        schemaLess
      )
    )
    // First-class CHAR/VARCHAR (standard semantics or preserveCharVarcharTypeInfo):
    // assign declared types in a Project so the result matches AS (...). Flag off keeps
    // the historical STRING result with no pad and no EXCEED_LIMIT_LENGTH. The check can
    // be pruned like scan-side assignment when the column is unreferenced.
    if (conf.charVarcharFirstClassTypes &&
        schema.exists(f => CharVarcharUtils.hasCharVarchar(f.dataType))) {
      Project(
        attributes.zip(schema).map { case (a, field) =>
          if (CharVarcharUtils.hasCharVarchar(field.dataType)) {
            // Keep the raw CHAR/VARCHAR metadata, matching scan-side
            // readSidePadding. First-class CHAR vs STRING still promotes to
            // STRING equality, so this metadata does not pad the literal.
            Alias(
              CharVarcharUtils.stringLengthCheck(a, field.dataType),
              a.name)(explicitMetadata = Some(a.metadata))
          } else {
            a
          }
        },
        scriptTransform)
    } else {
      scriptTransform
    }
  }

  /**
   * Add a regular (SELECT) query specification to a logical plan. The query specification
   * is the core of the logical plan, this is where sourcing (FROM clause), projection (SELECT),
   * aggregation (GROUP BY ... HAVING ...) and filtering (WHERE) takes place.
   * If 'isPipeOperatorSelect' is true, wraps each projected expression with a [[PipeExpression]]
   * expression for future validation of the expressions during analysis.
   *
   * Note that query hints are ignored (both by the parser and the builder).
   */
  private def withSelectQuerySpecification(
      ctx: ParserRuleContext,
      selectClause: SelectClauseContext,
      lateralView: java.util.List[LateralViewContext],
      whereClause: WhereClauseContext,
      aggregationClause: AggregationClauseContext,
      havingClause: HavingClauseContext,
      windowClause: WindowClauseContext,
      qualifyClause: QualifyClauseContext,
      relation: LogicalPlan,
      isPipeOperatorSelect: Boolean): LogicalPlan = withOrigin(ctx) {
    val isDistinct = selectClause.setQuantifier() != null &&
      selectClause.setQuantifier().DISTINCT() != null

    val plan = visitCommonSelectQueryClausePlan(
      relation,
      visitNamedExpressionSeq(selectClause.namedExpressionSeq),
      lateralView,
      whereClause,
      aggregationClause,
      havingClause,
      windowClause,
      qualifyClause,
      isDistinct,
      isPipeOperatorSelect)

    // Hint
    selectClause.hints.asScala.foldRight(plan)(withHints)
  }

  def visitCommonSelectQueryClausePlan(
      relation: LogicalPlan,
      expressions: Seq[(Expression, Option[Expression => String])],
      lateralView: java.util.List[LateralViewContext],
      whereClause: WhereClauseContext,
      aggregationClause: AggregationClauseContext,
      havingClause: HavingClauseContext,
      windowClause: WindowClauseContext,
      qualifyClause: QualifyClauseContext,
      isDistinct: Boolean,
      isPipeOperatorSelect: Boolean): LogicalPlan = {
    // Add lateral views.
    val withLateralView = lateralView.asScala.foldLeft(relation)(withGenerate)

    // Add where.
    val withFilter = withLateralView.optionalMap(whereClause)(withWhereClause)

    // Add aggregation or a project.
    val namedExpressions = expressions.map {
      case (e: NamedExpression, _) => e
      case (e: Expression, aliasFunc) => UnresolvedAlias(e, aliasFunc)
    }

    def createProject() = if (namedExpressions.nonEmpty) {
      val newProjectList: Seq[NamedExpression] = if (isPipeOperatorSelect) {
        // If this is a pipe operator |> SELECT clause, add a [[PipeExpression]] wrapping
        // each alias in the project list, so the analyzer can check invariants later.
        def withPipeExpression(node: UnaryExpression): NamedExpression = {
          node.withNewChildren(Seq(
              PipeExpression(node.child, isAggregate = false, PipeOperators.selectClause)))
            .asInstanceOf[NamedExpression]
        }
        namedExpressions.map {
          case a: Alias =>
            withPipeExpression(a)
          case u: UnresolvedAlias =>
            withPipeExpression(u)
          case other =>
            other
        }
      } else {
        namedExpressions
      }
      Project(newProjectList, withFilter)
    } else {
      withFilter
    }

    val withProject = if (aggregationClause == null && havingClause != null) {
      if (conf.getConf(SQLConf.LEGACY_HAVING_WITHOUT_GROUP_BY_AS_WHERE)) {
        // If the legacy conf is set, treat HAVING without GROUP BY as WHERE.
        val predicate = expression(havingClause.booleanExpression) match {
          case p: Predicate => p
          case e => Cast(e, BooleanType)
        }
        Filter(predicate, createProject())
      } else {
        // According to SQL standard, HAVING without GROUP BY means global aggregate.
        withHavingClause(havingClause, Aggregate(Nil, namedExpressions, withFilter))
      }
    } else if (aggregationClause != null) {
      val aggregate = withAggregationClause(
        aggregationClause, namedExpressions, withFilter, allowNamedGroupingExpressions = false)
      aggregate.optionalMap(havingClause)(withHavingClause)
    } else {
      // When hitting this branch, `having` must be null.
      createProject()
    }

    // Qualify
    val withQualify = if (qualifyClause != null) {
      withQualifyClause(qualifyClause, withProject)
    } else {
      withProject
    }

    // Distinct
    val withDistinct = if (isDistinct) {
      Distinct(withQualify)
    } else {
      withQualify
    }

    // Window
    val withWindow = withDistinct.optionalMap(windowClause) {
      withWindowClause(_, _, isPipeOperatorSelect)
    }

    withWindow
  }

  // Script Transform's input/output format.
  type ScriptIOFormat =
    (Seq[(String, String)], Option[String], Seq[(String, String)], Option[String])

  protected def getRowFormatDelimited(ctx: RowFormatDelimitedContext): ScriptIOFormat = {

    def entry(key: String, value: StringLitContext): Seq[(String, String)] = {
      Option(value).toSeq.map(x => key -> string(visitStringLit(x)))
    }

    // TODO we should use the visitRowFormatDelimited function here. However HiveScriptIOSchema
    // expects a seq of pairs in which the old parsers' token names are used as keys.
    // Transforming the result of visitRowFormatDelimited would be quite a bit messier than
    // retrieving the key value pairs ourselves.
    val entries = entry("TOK_TABLEROWFORMATFIELD", ctx.fieldsTerminatedBy) ++
      entry("TOK_TABLEROWFORMATCOLLITEMS", ctx.collectionItemsTerminatedBy) ++
      entry("TOK_TABLEROWFORMATMAPKEYS", ctx.keysTerminatedBy) ++
      entry("TOK_TABLEROWFORMATNULL", ctx.nullDefinedAs) ++
      Option(ctx.linesSeparatedBy).toSeq.map { stringLitCtx =>
        val value = string(visitStringLit(stringLitCtx))
        if (value != "\n") {
          throw QueryParsingErrors.unsupportedRowFormatLinesTerminatedByError(value, ctx)
        }
        "TOK_TABLEROWFORMATLINES" -> value
      }

    (entries, None, Seq.empty, None)
  }

  /**
   * Create a [[ScriptInputOutputSchema]].
   */
  protected def withScriptIOSchema(
      ctx: ParserRuleContext,
      inRowFormat: RowFormatContext,
      recordWriter: StringLitContext,
      outRowFormat: RowFormatContext,
      recordReader: StringLitContext,
      schemaLess: Boolean): ScriptInputOutputSchema = {

    def format(fmt: RowFormatContext): ScriptIOFormat = fmt match {
      case c: RowFormatDelimitedContext =>
        getRowFormatDelimited(c)

      case c: RowFormatSerdeContext =>
        throw QueryParsingErrors.transformWithSerdeUnsupportedError(ctx)

      // SPARK-32106: When there is no definition about format, we return empty result
      // to use a built-in default Serde in SparkScriptTransformationExec.
      case null =>
        (Nil, None, Seq.empty, None)
    }

    val (inFormat, inSerdeClass, inSerdeProps, reader) = format(inRowFormat)

    val (outFormat, outSerdeClass, outSerdeProps, writer) = format(outRowFormat)

    ScriptInputOutputSchema(
      inFormat, outFormat,
      inSerdeClass, outSerdeClass,
      inSerdeProps, outSerdeProps,
      reader, writer,
      schemaLess)
  }

  /**
   * Create a logical plan for a given 'FROM' clause. Note that we support multiple (comma
   * separated) relations here, these get converted into a single plan by condition-less inner join.
   */
  override def visitFromClause(ctx: FromClauseContext): LogicalPlan = withOrigin(ctx) {
    val from = ctx.relation.asScala.foldLeft(null: LogicalPlan) { (left, relation) =>
      val relationPrimary = relation.relationPrimary()
      val right = if (conf.ansiRelationPrecedence) {
        visitRelation(relation)
      } else {
        plan(relationPrimary)
      }
      val join = right.optionalMap(left) { (left, right) =>
        if (relation.LATERAL != null) {
          relationPrimary match {
            case _: AliasedQueryContext =>
            case _: TableValuedFunctionContext =>
            case _: UnnestTableContext =>
            case _: JsonTableRelationContext =>
            case other =>
              throw QueryParsingErrors.invalidLateralJoinRelationError(other)
          }
          LateralJoin(left, LateralSubquery(right), Inner, None)
        } else {
          Join(left, right, Inner, None, JoinHint.NONE)
        }
      }
      if (conf.ansiRelationPrecedence) join else withRelationExtensions(relation, join)
    }
    if (ctx.pivotClause() != null) {
      if (ctx.unpivotClause() != null) {
        throw QueryParsingErrors.unpivotWithPivotInFromClauseNotAllowedError(ctx)
      }
      if (!ctx.lateralView.isEmpty) {
        throw QueryParsingErrors.lateralWithPivotInFromClauseNotAllowedError(ctx)
      }
      withPivot(ctx.pivotClause, from)
    } else if (ctx.unpivotClause() != null) {
      if (!ctx.lateralView.isEmpty) {
        throw QueryParsingErrors.lateralWithUnpivotInFromClauseNotAllowedError(ctx)
      }
      withUnpivot(ctx.unpivotClause, from)
    } else {
      ctx.lateralView.asScala.foldLeft(from)(withGenerate)
    }
  }

  /**
   * Connect two queries by a Set operator.
   *
   * Supported Set operators are:
   * - UNION [ DISTINCT | ALL ]
   * - EXCEPT [ DISTINCT | ALL ]
   * - MINUS [ DISTINCT | ALL ]
   * - INTERSECT [DISTINCT | ALL]
   */
  override def visitSetOperation(ctx: SetOperationContext): LogicalPlan = withOrigin(ctx) {
    val all = Option(ctx.setQuantifier()).exists(_.ALL != null)
    visitSetOperationImpl(plan(ctx.left), plan(ctx.right), all, ctx.operator.getType)
  }

  private def visitSetOperationImpl(
      left: LogicalPlan, right: LogicalPlan, all: Boolean, operatorType: Int): LogicalPlan = {
    operatorType match {
      case SqlBaseParser.UNION if all =>
        Union(left, right)
      case SqlBaseParser.UNION =>
        Distinct(Union(left, right))
      case SqlBaseParser.INTERSECT if all =>
        Intersect(left, right, isAll = true)
      case SqlBaseParser.INTERSECT =>
        Intersect(left, right, isAll = false)
      case SqlBaseParser.EXCEPT if all =>
        Except(left, right, isAll = true)
      case SqlBaseParser.EXCEPT =>
        Except(left, right, isAll = false)
      case SqlBaseParser.SETMINUS if all =>
        Except(left, right, isAll = true)
      case SqlBaseParser.SETMINUS =>
        Except(left, right, isAll = false)
    }
  }

  /**
   * Add a [[WithWindowDefinition]] operator to a logical plan, or for pipe SQL, substitute
   * [[UnresolvedWindowExpression]]s with [[WindowExpression]]s directly.
   */
  private def withWindowClause(
      ctx: WindowClauseContext,
      query: LogicalPlan,
      forPipeSQL: Boolean): LogicalPlan = withOrigin(ctx) {
    // Collect all window specifications defined in the WINDOW clause.
    val baseWindowTuples = ctx.namedWindow.asScala.map {
      wCtx =>
        // Use getIdentifierText to handle both regular identifiers and IDENTIFIER('literal')
        (getIdentifierText(wCtx.name), typedVisit[WindowSpec](wCtx.windowSpec))
    }
    baseWindowTuples.groupBy(_._1).foreach { kv =>
      if (kv._2.size > 1) {
        throw QueryParsingErrors.repetitiveWindowDefinitionError(kv._1, ctx)
      }
    }
    val baseWindowMap = baseWindowTuples.toMap

    // Handle cases like
    // window w1 as (partition by p_mfgr order by p_name
    //               range between 2 preceding and 2 following),
    //        w2 as w1
    val windowMapView = baseWindowMap.transform {
      case (_, WindowSpecReference(name)) =>
        baseWindowMap.get(name) match {
          case Some(spec: WindowSpecDefinition) =>
            spec
          case Some(ref) =>
            throw QueryParsingErrors.invalidWindowReferenceError(name, ctx)
          case None =>
            throw QueryParsingErrors.cannotResolveWindowReferenceError(name, ctx)
        }
      case (_, spec: WindowSpecDefinition) => spec
    }

    // Note that mapValues creates a view instead of materialized map. We force materialization by
    // mapping over identity.
    val windowDefinitions = windowMapView.map(identity)
    if (forPipeSQL) {
      // For pipe SQL, substitute window references directly. Each pipe operator's WINDOW clause
      // is scoped to that operator only, and the definitions and expressions are in the same
      // grammar rule, so we can resolve them here without a WithWindowDefinition wrapper.
      query.transformExpressions {
        case UnresolvedWindowExpression(child, WindowSpecReference(windowName)) =>
          val spec = windowDefinitions.getOrElse(windowName,
            throw QueryCompilationErrors.windowSpecificationNotDefinedError(windowName))
          WindowExpression(child, spec)
      }
    } else {
      WithWindowDefinition(windowDefinitions, query)
    }
  }

  /**
   * Add an [[Aggregate]] to a logical plan.
   */
  private def withAggregationClause(
      ctx: AggregationClauseContext,
      selectExpressions: Seq[NamedExpression],
      query: LogicalPlan,
      allowNamedGroupingExpressions: Boolean): LogicalPlan = withOrigin(ctx) {
    if (ctx.groupingExpressionsWithGroupingAnalytics.isEmpty) {
      val groupByExpressions: Seq[Expression] =
        ctx.groupingExpressions.asScala.map { n: NamedExpressionContext =>
          if (!allowNamedGroupingExpressions && (n.name != null || n.identifierList != null)) {
            // If we do not allow grouping expressions to have aliases in this context, we throw a
            // syntax error here accordingly.
            val error: String = (if (n.name != null) n.name else n.identifierList).getText
            throw new ParseException(
              command = Some(command(n)),
              start = Origin(),
              errorClass = "PARSE_SYNTAX_ERROR",
              messageParameters = Map(
                "error" -> s"'$error'",
                "hint" -> s": extra input '$error'"),
              queryContext = Array.empty)
          }
          visitNamedExpression(n)
        }.toSeq
      val groupByExpressionsWithOrdinals =
        replaceOrdinalsInGroupingExpressions(groupByExpressions)
      if (ctx.GROUPING != null) {
        // GROUP BY ... GROUPING SETS (...)
        // `groupByExpressions` can be non-empty for Hive compatibility. It may add extra grouping
        // expressions that do not exist in GROUPING SETS (...), and the value is always null.
        // For example, `SELECT a, b, c FROM ... GROUP BY a, b, c GROUPING SETS (a, b)`, the output
        // of column `c` is always null.
        val groupingSetsWithOrdinals = visitGroupingSetAndReplaceOrdinals(ctx.groupingSet)
        Aggregate(
          Seq(GroupingSets(groupingSetsWithOrdinals, groupByExpressionsWithOrdinals)),
          selectExpressions, query
        )
      } else {
        // GROUP BY .... (WITH CUBE | WITH ROLLUP)?
        val mappedGroupByExpressions = if (ctx.CUBE != null) {
          Seq(Cube(groupByExpressionsWithOrdinals.map(Seq(_))))
        } else if (ctx.ROLLUP != null) {
          Seq(Rollup(groupByExpressionsWithOrdinals.map(Seq(_))))
        } else {
          groupByExpressionsWithOrdinals
        }
        Aggregate(mappedGroupByExpressions, selectExpressions, query)
      }
    } else {
      val groupByExpressions =
        ctx.groupingExpressionsWithGroupingAnalytics.asScala
          .map(groupByExpr => {
            val groupingAnalytics = groupByExpr.groupingAnalytics
            if (groupingAnalytics != null) {
              visitGroupingAnalytics(groupingAnalytics)
            } else {
              expression(groupByExpr.expression)
            }
          }).toSeq
      Aggregate(
        groupingExpressions = replaceOrdinalsInGroupingExpressions(groupByExpressions),
        aggregateExpressions = selectExpressions,
        child = query
      )
    }
  }

  override def visitGroupingAnalytics(
      groupingAnalytics: GroupingAnalyticsContext): BaseGroupingSets = {
    val groupingSets = groupingAnalytics.groupingSet.asScala
      .map(_.expression.asScala.map(e => expression(e)).toSeq)
    val baseGroupingSet = if (groupingAnalytics.CUBE != null) {
      // CUBE(A, B, (A, B), ()) is not supported.
      if (groupingSets.exists(_.isEmpty)) {
        throw QueryParsingErrors.invalidGroupingSetError("CUBE", groupingAnalytics)
      }
      Cube(groupingSets.toSeq)
    } else if (groupingAnalytics.ROLLUP != null) {
      // ROLLUP(A, B, (A, B), ()) is not supported.
      if (groupingSets.exists(_.isEmpty)) {
        throw QueryParsingErrors.invalidGroupingSetError("ROLLUP", groupingAnalytics)
      }
      Rollup(groupingSets.toSeq)
    } else {
      assert(groupingAnalytics.GROUPING != null && groupingAnalytics.SETS != null)
      val groupingSets = groupingAnalytics.groupingElement.asScala.flatMap { expr =>
        val groupingAnalytics = expr.groupingAnalytics()
        if (groupingAnalytics != null) {
          visitGroupingAnalytics(groupingAnalytics).selectedGroupByExprs
        } else {
          Seq(expr.groupingSet().expression().asScala.map(e => expression(e)).toSeq)
        }
      }
      GroupingSets(groupingSets.toSeq)
    }
    baseGroupingSet.withNewChildren(
      newChildren = replaceOrdinalsInGroupingExpressions(baseGroupingSet.children)
    ).asInstanceOf[BaseGroupingSets]
  }

  /**
   * Add [[UnresolvedHint]]s to a logical plan.
   */
  private def withHints(
      ctx: HintContext,
      query: LogicalPlan): LogicalPlan = withOrigin(ctx) {
    var plan = query
    ctx.hintStatements.asScala.reverse.foreach { stmt =>
      // Hint names use simpleIdentifier, so .getText() is correct.
      plan = UnresolvedHint(stmt.hintName.getText,
        stmt.parameters.asScala.map(expression).toSeq, plan)
    }
    plan
  }

  /**
   * Add a [[Pivot]] to a logical plan.
   */
  private def withPivot(
      ctx: PivotClauseContext,
      query: LogicalPlan): LogicalPlan = withOrigin(ctx) {
    val aggregates = Option(ctx.aggregates).toSeq
      .flatMap(_.namedExpression.asScala)
      .map(typedVisit[Expression])
    val pivotColumn = if (ctx.pivotColumn.identifiers.size == 1) {
      UnresolvedAttribute.quoted(getIdentifierText(ctx.pivotColumn.errorCapturingIdentifier))
    } else {
      CreateStruct(
        ctx.pivotColumn.identifiers.asScala.map(
          identifier => UnresolvedAttribute.quoted(getIdentifierText(identifier))).toSeq)
    }
    val pivotValues = ctx.pivotValues.asScala.map(visitPivotValue)
    val pivot = Pivot(None, pivotColumn, pivotValues.toSeq, aggregates, query)

    if (ctx.errorCapturingIdentifier() != null) {
      val alias = getIdentifierText(ctx.errorCapturingIdentifier())
      SubqueryAlias(alias, pivot)
    } else {
      pivot
    }
  }

  /**
   * Create a Pivot column value with or without an alias.
   */
  override def visitPivotValue(ctx: PivotValueContext): Expression = withOrigin(ctx) {
    val e = expression(ctx.expression)
    if (ctx.errorCapturingIdentifier != null) {
      Alias(e, getIdentifierText(ctx.errorCapturingIdentifier))()
    } else {
      e
    }
  }

  /**
   * Add an [[Unpivot]] to a logical plan.
   */
  private def withUnpivot(
      ctx: UnpivotClauseContext,
      query: LogicalPlan): LogicalPlan = withOrigin(ctx) {
    // this is needed to create unpivot and to filter unpivot for nulls further down
    val valueColumnNames =
      Option(ctx.unpivotOperator().unpivotSingleValueColumnClause())
        .map(vc => getIdentifierText(vc.unpivotValueColumn().identifier()))
        .map(Seq(_))
      .getOrElse(
        Option(ctx.unpivotOperator().unpivotMultiValueColumnClause())
          .map(_.unpivotValueColumns.asScala.map(vc =>
            getIdentifierText(vc.identifier())).toSeq)
          .get
      )

    val unpivot = if (ctx.unpivotOperator().unpivotSingleValueColumnClause() != null) {
      val unpivotClause = ctx.unpivotOperator().unpivotSingleValueColumnClause()
      val variableColumnName = getIdentifierText(unpivotClause.unpivotNameColumn().identifier())
      val (unpivotColumns, unpivotAliases) =
        unpivotClause.unpivotColumns.asScala.map(visitUnpivotColumnAndAlias).toSeq.unzip

      Unpivot(
        None,
        Some(unpivotColumns.map(Seq(_))),
        // None when all elements are None
        Some(unpivotAliases).filter(_.exists(_.isDefined)),
        variableColumnName,
        valueColumnNames,
        query
      )
    } else {
      val unpivotClause = ctx.unpivotOperator().unpivotMultiValueColumnClause()
      val variableColumnName = getIdentifierText(unpivotClause.unpivotNameColumn().identifier())
      val (unpivotColumns, unpivotAliases) =
        unpivotClause.unpivotColumnSets.asScala.map(visitUnpivotColumnSet).toSeq.unzip

      Unpivot(
        None,
        Some(unpivotColumns),
        // None when all elements are None
        Some(unpivotAliases).filter(_.exists(_.isDefined)),
        variableColumnName,
        valueColumnNames,
        query
      )
    }

    // exclude null values by default
    val filtered = if (ctx.nullOperator == null || ctx.nullOperator.EXCLUDE() != null) {
      val valueColumns = valueColumnNames.map(UnresolvedAttribute(_))
      val condition = if (valueColumns.length == 1) {
        // Keep the single-value plan stable; unary Coalesce does not require type coercion.
        IsNotNull(Coalesce(valueColumns))
      } else {
        // Multi-value columns can have unrelated types, so test each for null independently.
        valueColumns.map(IsNotNull).reduceLeft(Or)
      }
      Filter(condition, unpivot)
    } else {
      unpivot
    }

    // alias unpivot result
    if (ctx.errorCapturingIdentifier() != null) {
      val alias = getIdentifierText(ctx.errorCapturingIdentifier())
      SubqueryAlias(alias, filtered)
    } else {
      filtered
    }
  }

  /**
   * Create an Unpivot column.
   */
  override def visitUnpivotColumn(ctx: UnpivotColumnContext): NamedExpression = withOrigin(ctx) {
    UnresolvedAttribute(visitMultipartIdentifier(ctx.multipartIdentifier))
  }

  /**
   * Create an Unpivot column.
   */
  override def visitUnpivotColumnAndAlias(ctx: UnpivotColumnAndAliasContext):
  (NamedExpression, Option[String]) = withOrigin(ctx) {
    val attr = visitUnpivotColumn(ctx.unpivotColumn())
    val alias = Option(ctx.unpivotAlias()).map(a => getIdentifierText(a.errorCapturingIdentifier()))
    (attr, alias)
  }

  /**
   * Create an Unpivot struct column with or without an alias.
   * Each struct field is renamed to the respective value column name.
   */
  override def visitUnpivotColumnSet(ctx: UnpivotColumnSetContext):
  (Seq[NamedExpression], Option[String]) =
    withOrigin(ctx) {
      val exprs = ctx.unpivotColumns.asScala.map(visitUnpivotColumn).toSeq
      val alias =
        Option(ctx.unpivotAlias()).map(a => getIdentifierText(a.errorCapturingIdentifier()))
      (exprs, alias)
    }

  /**
   * Add an [[UnresolvedBinBy]] to a logical plan; the analyzer rewrites it to [[BinBy]] during
   * analysis.
   */
  private def withBinBy(
      ctx: BinByClauseContext,
      query: LogicalPlan): LogicalPlan = withOrigin(ctx) {
    val binWidth = expression(ctx.binWidth)
    val originExpr = Option(ctx.origin).map(expression)
    val rangeStart = UnresolvedAttribute(visitMultipartIdentifier(ctx.rangeStart))
    val rangeEnd = UnresolvedAttribute(visitMultipartIdentifier(ctx.rangeEnd))
    val distributeColumns = ctx.distributeCol.asScala
      .map(c => UnresolvedAttribute(visitMultipartIdentifier(c))).toSeq
    val outputAliases = BinByOutputAliases(
      binStart = Option(ctx.binStartAlias).map(getIdentifierText),
      binEnd = Option(ctx.binEndAlias).map(getIdentifierText),
      binRatio = Option(ctx.binRatioAlias).map(getIdentifierText))

    val binBy = UnresolvedBinBy(
      binWidthExpr = binWidth,
      rangeStartCol = rangeStart,
      rangeEndCol = rangeEnd,
      originExpr = originExpr,
      distributeColumns = distributeColumns,
      outputAliases = outputAliases,
      child = query)

    if (ctx.tblAlias != null) {
      SubqueryAlias(getIdentifierText(ctx.tblAlias), binBy)
    } else {
      binBy
    }
  }

  /**
   * Add an [[UnresolvedGapFill]] to a logical plan. The feature gate is checked later, by the
   * analyzer rule `ResolveGapFill`.
   */
  private def withGapFill(
      ctx: GapFillClauseContext,
      query: LogicalPlan): LogicalPlan = withOrigin(ctx) {
    checkDuplicateClauses(ctx.ALIGN, "ALIGN TO", ctx)
    checkDuplicateClauses(ctx.RANGE, "RANGE BETWEEN", ctx)
    checkDuplicateClauses(ctx.gapFillFillClause, "FILL", ctx)
    checkDuplicateClauses(ctx.MAX, "MAX GAP", ctx)
    checkDuplicateClauses(ctx.BIN_START, "BIN_START", ctx)
    checkDuplicateClauses(ctx.IS_GENERATED, "IS_GENERATED", ctx)

    val gapFill = UnresolvedGapFill(
      partitionColumns = ctx.partitionCol.asScala.map(gapFillColumnRef).toSeq,
      timeColumn = gapFillColumnRef(ctx.timeCol),
      binWidthExpr = expression(ctx.binWidth),
      originExpr = Option(ctx.origin).map(expression),
      rangeStartExpr = Option(ctx.rangeStart).map(expression),
      rangeEndExpr = Option(ctx.rangeEnd).map(expression),
      fillColumns = ctx.gapFillFillClause.asScala.flatMap(_.fillColumns.asScala).map { c =>
        GapFillColumn(gapFillColumnRef(c.multipartIdentifier), toGapFillMethod(c.gapFillMethod))
      }.toSeq,
      maxGapExpr = Option(ctx.maxGap).map(expression),
      binStart = ctx.BIN_START.asScala.headOption.map { _ =>
        GapFillOutputColumn(Option(ctx.binStartAlias).map(getIdentifierText))
      },
      isGenerated = ctx.IS_GENERATED.asScala.headOption.map { _ =>
        GapFillOutputColumn(Option(ctx.isGeneratedAlias).map(getIdentifierText))
      },
      child = query)

    if (ctx.tblAlias != null) {
      SubqueryAlias(getIdentifierText(ctx.tblAlias), gapFill)
    } else {
      gapFill
    }
  }

  /** A GAP FILL column name with its own origin, so that an error about it points at it. */
  private def gapFillColumnRef(ctx: MultipartIdentifierContext): Expression = withOrigin(ctx) {
    UnresolvedAttribute(visitMultipartIdentifier(ctx))
  }

  private def toGapFillMethod(ctx: GapFillMethodContext): GapFillMethod = withOrigin(ctx) {
    if (ctx.LINEAR != null) {
      GapFillMethod.Linear
    } else if (ctx.FFILL != null || ctx.FORWARD != null) {
      GapFillMethod.ForwardFill
    } else if (ctx.BFILL != null || ctx.BACKWARD != null) {
      GapFillMethod.BackwardFill
    } else if (ctx.fillValue != null) {
      GapFillMethod.Constant(expression(ctx.fillValue))
    } else {
      GapFillMethod.Null
    }
  }

  /**
   * Add a [[Generate]] (Lateral View) to a logical plan.
   */
  private def withGenerate(
      query: LogicalPlan,
      ctx: LateralViewContext): LogicalPlan = withOrigin(ctx) {
    val expressions = expressionList(ctx.expression)
    Generate(
      UnresolvedGenerator(visitFunctionName(ctx.qualifiedName), expressions),
      unrequiredChildIndex = Nil,
      outer = ctx.OUTER != null,
      // scalastyle:off caselocale
      Some(getIdentifierText(ctx.tblName).toLowerCase),
      // scalastyle:on caselocale
      ctx.colName.asScala.map(getIdentifierText).map(UnresolvedAttribute.quoted).toSeq,
      query)
  }

  /**
   * Add an [[EventTimeWatermark]] to a logical plan.
   */
  private def withWatermark(
      ctx: WatermarkClauseContext,
      query: LogicalPlan): LogicalPlan = withOrigin(ctx) {
    val expression = visitNamedExpression(ctx.namedExpression())

    val namedExpression = expression match {
      // Need to check this earlier since MultiAlias is also a NamedExpression
      case _: MultiAlias =>
        throw new AnalysisException(
          errorClass = "CANNOT_USE_MULTI_ALIASES_IN_WATERMARK_CLAUSE",
          messageParameters = Map()
        )
      case e: NamedExpression => e
      case e => UnresolvedAlias(e)
    }

    val delayInterval = visitInterval(ctx.delay)

    val delay = IntervalUtils.fromIntervalString(delayInterval.toString)
    require(!IntervalUtils.isNegative(delay),
      s"delay threshold (${delayInterval.toString}) should not be negative.")

    UnresolvedEventTimeWatermark(namedExpression, delay, query)
  }

  /**
   * Create a single relation referenced in a FROM clause. This method is used when a part of the
   * join condition is nested, for example:
   * {{{
   *   select * from t1 join (t2 cross join t3) on col1 = col2
   * }}}
   */
  override def visitRelation(ctx: RelationContext): LogicalPlan = withOrigin(ctx) {
    withRelationExtensions(ctx, plan(ctx.relationPrimary))
  }

  private def withRelationExtensions(ctx: RelationContext, query: LogicalPlan): LogicalPlan = {
    ctx.relationExtension().asScala.foldLeft(query) { (left, extension) =>
      if (extension.joinRelation() != null) {
        withJoinRelation(extension.joinRelation(), left)
      } else if (extension.pivotClause() != null) {
        withPivot(extension.pivotClause(), left)
      } else if (extension.unpivotClause() != null) {
        withUnpivot(extension.unpivotClause(), left)
      } else if (extension.gapFillClause() != null) {
        withGapFill(extension.gapFillClause(), left)
      } else {
        assert(extension.binByClause() != null)
        withBinBy(extension.binByClause(), left)
      }
    }
  }

  /**
   * Join one more [[LogicalPlan]] to the current logical plan.
   */
  private def withJoinRelation(ctx: JoinRelationContext, base: LogicalPlan): LogicalPlan = {
    withOrigin(ctx) {
      val baseJoinType = ctx.joinType match {
        case null => Inner
        case jt if jt.CROSS != null => Cross
        case jt if jt.FULL != null => FullOuter
        case jt if jt.SEMI != null => LeftSemi
        case jt if jt.ANTI != null => LeftAnti
        case jt if jt.LEFT != null => LeftOuter
        case jt if jt.RIGHT != null => RightOuter
        case _ => Inner
      }

      if (ctx.LATERAL != null) {
        ctx.right match {
          case _: AliasedQueryContext =>
          case _: TableValuedFunctionContext =>
          case _: UnnestTableContext =>
          case _: JsonTableRelationContext =>
          case other =>
            throw QueryParsingErrors.invalidLateralJoinRelationError(other)
        }
      }

      val joinPostfix = Option(ctx.joinPostfix)
      val joinCriteriaCtx = joinPostfix.flatMap(p => Option(p.joinCriteria))
      val nearestByClauseCtx = joinPostfix.flatMap(p => Option(p.nearestByClause))

      if (ctx.asofJoinCriteria != null) {
        withAsOfJoin(ctx, base, ctx.asofJoinCriteria)
      } else if (nearestByClauseCtx.isDefined) {
        withNearestByJoin(ctx, base, baseJoinType, nearestByClauseCtx.get)
      } else {
        // Resolve the join type and join condition
        val (joinType, condition) = joinCriteriaCtx match {
          case Some(c) if c.USING != null =>
            if (ctx.LATERAL != null) {
              throw QueryParsingErrors.lateralJoinWithUsingJoinUnsupportedError(ctx)
            }
            (UsingJoin(baseJoinType, visitIdentifierList(c.identifierList)), None)
          case Some(c) if c.booleanExpression != null =>
            (baseJoinType, Option(expression(c.booleanExpression)))
          case Some(c) =>
            throw SparkException.internalError(s"Unimplemented joinCriteria: $c")
          case None if ctx.NATURAL != null =>
            if (ctx.LATERAL != null) {
              throw QueryParsingErrors.incompatibleJoinTypesError(
                joinType1 = ctx.LATERAL.toString, joinType2 = ctx.NATURAL.toString, ctx = ctx
              )
            }
            if (baseJoinType == Cross) {
              throw QueryParsingErrors.incompatibleJoinTypesError(
                joinType1 = ctx.NATURAL.toString, joinType2 = baseJoinType.toString, ctx = ctx
              )
            }
            (NaturalJoin(baseJoinType), None)
          case None =>
            (baseJoinType, None)
        }
        if (ctx.LATERAL != null) {
          if (!Seq(Inner, Cross, LeftOuter).contains(joinType)) {
            throw QueryParsingErrors.unsupportedLateralJoinTypeError(ctx, joinType.sql)
          }
          LateralJoin(base, LateralSubquery(plan(ctx.right)), joinType, condition)
        } else {
          Join(base, plan(ctx.right), joinType, condition, JoinHint.NONE)
        }
      }
    }
  }

  private def asOfMatchConditionFromExpression(
      expr: Expression,
      ctx: ParserRuleContext): (Expression, MatchComparisonOperator, Expression) = {
    expr match {
      case GreaterThanOrEqual(left, right) => (left, GreaterThanOrEqualOp, right)
      case GreaterThan(left, right) => (left, GreaterThanOp, right)
      case LessThanOrEqual(left, right) => (left, LessThanOrEqualOp, right)
      case LessThan(left, right) => (left, LessThanOp, right)
      case _ =>
        throw QueryParsingErrors.sqlAsOfJoinMatchConditionInvalidOperator(
          asOfMatchConditionInvalidOperatorText(expr, ctx), ctx)
    }
  }

  /**
   * Map a rejected MATCH_CONDITION expression back to the SQL operator the user wrote.
   *
   * Catalyst has no `NotEqualTo` class: both `<>` and `!=` parse to `Not(EqualTo(...))`, and
   * both `<=>` and `IS NOT DISTINCT FROM` parse to `EqualNullSafe(...)`. Walk the match
   * expression parse tree (not `prettyName`) to recover the token the user wrote.
   */
  private def asOfMatchConditionInvalidOperatorText(
      expr: Expression,
      ctx: ParserRuleContext): String = {
    expr match {
      case And(_, _) => "AND"
      case Or(_, _) => "OR"
      case _ =>
        findFirstComparisonContext(ctx)
          .map(comparisonOperatorText)
          .orElse(findPredicatedContext(ctx).flatMap(distinctFromOperatorText))
          .getOrElse(getOriginalText(ctx).trim)
    }
  }

  private def findFirstComparisonContext(ctx: ParserRuleContext): Option[ComparisonContext] = {
    ctx match {
      case comparison: ComparisonContext => Some(comparison)
      case _ =>
        Option(ctx.children).iterator.flatMap(_.asScala).collectFirst {
          case child: ParserRuleContext => findFirstComparisonContext(child)
        }.flatten
    }
  }

  private def findPredicatedContext(ctx: ParserRuleContext): Option[PredicatedContext] = {
    ctx match {
      case predicated: PredicatedContext => Some(predicated)
      case _ =>
        Option(ctx.children).iterator.flatMap(_.asScala).collectFirst {
          case child: ParserRuleContext => findPredicatedContext(child)
        }.flatten
    }
  }

  private def comparisonOperatorText(ctx: ComparisonContext): String = {
    val operator = ctx.comparisonOperator().getChild(0).asInstanceOf[TerminalNode]
    operator.getSymbol.getType match {
      case SqlBaseParser.EQ => "="
      case SqlBaseParser.NSEQ => "<=>"
      case SqlBaseParser.NEQ => "<>"
      case SqlBaseParser.NEQJ => "!="
      case SqlBaseParser.LT => "<"
      case SqlBaseParser.LTE => "<="
      case SqlBaseParser.GT => ">"
      case SqlBaseParser.GTE => ">="
      case _ => source(ctx.comparisonOperator())
    }
  }

  private def distinctFromOperatorText(predicated: PredicatedContext): Option[String] = {
    Option(predicated.predicate).flatMap { predicate =>
      Option(predicate.kind).filter(_.getType == SqlBaseParser.DISTINCT).map { _ =>
        if (predicate.errorCapturingNot != null) "IS NOT DISTINCT FROM" else "IS DISTINCT FROM"
      }
    }
  }

  /**
   * Build an [[AsOfJoin]] from the parsed `ASOF JOIN ... MATCH_CONDITION` clause.
   */
  private def withAsOfJoin(
      ctx: JoinRelationContext,
      base: LogicalPlan,
      criteria: AsofJoinCriteriaContext): AsOfJoin = {
    if (!conf.sqlAsOfJoinEnabled) {
      throw QueryParsingErrors.sqlAsOfJoinDisabled(SQLConf.SQL_ASOF_JOIN_ENABLED.key, ctx)
    }
    val joinType = Option(ctx.asofJoinType) match {
      case None => Inner
      case Some(jt) if jt.LEFT != null => LeftOuter
      case _ => Inner
    }
    val (leftExpr, operator, rightExpr) =
      asOfMatchConditionFromExpression(expression(criteria.matchExpr), criteria.matchExpr)
    val (condition, usingColumns) =
      (Option(criteria.onExpr), Option(criteria.identifierList)) match {
      case (Some(expr), None) => (Some(expression(expr)), None)
      case (None, Some(ids)) => (None, Some(visitIdentifierList(ids)))
      case (None, None) => (None, None)
      case _ =>
        throw SparkException.internalError(s"Unimplemented asofJoinCriteria: $criteria")
    }
    AsOfJoin.fromMatchCondition(
      base, plan(ctx.right), leftExpr, operator, rightExpr, condition, joinType, usingColumns)
  }

  /**
   * Build a [[NearestByJoin]] from the parsed `NEAREST BY` clause attached to a join relation.
   * Validates that the clause is not combined with `LATERAL` and that the base join type is one
   * of the supported types (`INNER` or `LEFT OUTER`), parses `num_results` (with bounds checks),
   * the direction (`DISTANCE` / `SIMILARITY`), and the ranking expression.
   */
  private def withNearestByJoin(
      ctx: JoinRelationContext,
      base: LogicalPlan,
      baseJoinType: JoinType,
      nearestByClause: NearestByClauseContext): NearestByJoin = {
    if (ctx.LATERAL != null) {
      throw QueryParsingErrors.nearestByJoinWithLateralUnsupportedError(ctx)
    }
    if (!Seq(Inner, LeftOuter).contains(baseJoinType)) {
      throw QueryParsingErrors.unsupportedNearestByJoinTypeError(
        ctx, baseJoinType.sql, NearestByJoinType.supportedDisplay)
    }
    val clause = nearestByClause
    val approx = clause.APPROX != null
    val numResults = Option(clause.num).map { n =>
      // Guard against literals that overflow Long.
      val value = try n.getText.toLong catch {
        case _: NumberFormatException =>
          throw QueryParsingErrors.nearestByJoinNumResultsOutOfRangeError(
            ctx, n.getText, NearestByJoin.MaxNumResults)
      }
      if (value < 1 || value > NearestByJoin.MaxNumResults) {
        throw QueryParsingErrors.nearestByJoinNumResultsOutOfRangeError(
          ctx, value.toString, NearestByJoin.MaxNumResults)
      }
      value.toInt
    }.getOrElse(1)
    val direction = if (clause.DISTANCE != null) NearestByDistance else NearestBySimilarity
    val rankingExpr = expression(clause.expression)
    NearestByJoin(
      base, plan(ctx.right), baseJoinType, approx, numResults, rankingExpr, direction)
  }

  /**
   * Add a [[Sample]] to a logical plan.
   *
   * This currently supports the following sampling methods:
   * - TABLESAMPLE(x ROWS): Sample the table down to the given number of rows.
   * - TABLESAMPLE(x PERCENT) [REPEATABLE (y)]: Sample the table down to the given percentage with
   * seed 'y'. Note that percentages are defined as a number between 0 and 100.
   * - TABLESAMPLE SYSTEM(x PERCENT): Sample by data-source-dependent blocks or file splits.
   * - TABLESAMPLE(BUCKET x OUT OF y) [REPEATABLE (z)]: Sample the table down to a 'x' divided by
   * 'y' fraction with seed 'z'.
   */
  private def withSample(ctx: SampleContext, query: LogicalPlan): LogicalPlan = withOrigin(ctx) {
    val isSystem = ctx.sampleType != null &&
      ctx.sampleType.getType == SqlBaseParser.SYSTEM

    // Create a sampled plan if we need one.
    def sample(fraction: Double, seed: Option[Long]): Sample = {
      // The range of fraction accepted by Sample is [0, 1]. Because Hive's block sampling
      // function takes X PERCENT as the input and the range of X is [0, 100], we need to
      // adjust the fraction.
      val eps = RandomSampler.roundingEpsilon
      if (fraction < 0.0 - eps || fraction > 1.0 + eps) {
        throw QueryParsingErrors.invalidTableSampleFractionError(fraction, ctx)
      }
      val method = if (isSystem) SampleMethod.System else SampleMethod.Bernoulli
      Sample(0.0, fraction, withReplacement = false, seed, query, method)
    }

    if (ctx.sampleMethod() == null) {
      throw QueryParsingErrors.emptyInputForTableSampleError(ctx)
    }

    if (isSystem && ctx.seed != null) {
      throw QueryParsingErrors.tableSampleSystemRepeatableError(ctx)
    }

    val seed: Option[Long] = Option(ctx.seed).map { s =>
      s.getText.toLongOption.getOrElse {
        throw QueryParsingErrors.invalidNumericLiteralRangeError(
          s.getText, Long.MinValue, Long.MaxValue, LongType.simpleString, s)
      }
    }

    ctx.sampleMethod() match {
      case ctx: SampleByRowsContext =>
        if (isSystem) {
          throw QueryParsingErrors.tableSampleSystemSampleMethodError("ROWS", ctx)
        }
        Limit(expression(ctx.expression), query)

      case ctx: SampleByPercentileContext =>
        val fraction = if (ctx.DECIMAL_VALUE() != null) { ctx.DECIMAL_VALUE().getText.toDouble }
        else {
          getIntegerValue(ctx.integerValue()).toDouble
        }
        val sign = if (ctx.negativeSign == null) 1 else -1
        sample(sign * fraction / 100.0d, seed)

      case ctx: SampleByBytesContext =>
        if (isSystem) {
          throw QueryParsingErrors.tableSampleSystemSampleMethodError("BYTES", ctx)
        }
        val bytesStr = ctx.bytes.getText
        if (bytesStr.matches("[0-9]+[bBkKmMgG]")) {
          throw QueryParsingErrors.tableSampleByBytesUnsupportedError("BYTES", ctx)
        } else {
          throw QueryParsingErrors.invalidByteLengthLiteralError(source(ctx.bytes), ctx)
        }

      case ctx: SampleByBucketContext if ctx.ON() != null =>
        if (isSystem) {
          throw QueryParsingErrors.tableSampleSystemSampleMethodError("BUCKET", ctx)
        }
        if (ctx.identifier != null) {
          throw QueryParsingErrors.tableSampleByBytesUnsupportedError(
            "BUCKET x OUT OF y ON column", ctx)
        } else {
          throw QueryParsingErrors.tableSampleByBytesUnsupportedError(
            "BUCKET x OUT OF y ON function()", ctx)
        }

      case ctx: SampleByBucketContext =>
        if (isSystem) {
          throw QueryParsingErrors.tableSampleSystemSampleMethodError("BUCKET", ctx)
        }
        sample(ctx.numerator.getText.toDouble / ctx.denominator.getText.toDouble, seed)
    }
  }

  /**
   * Create a logical plan for a sub-query.
   */
  override def visitSubquery(ctx: SubqueryContext): LogicalPlan = withOrigin(ctx) {
    plan(ctx.query)
  }

  /**
   * Create an un-aliased table reference. This is typically used for top-level table references,
   * for example:
   * {{{
   *   INSERT INTO db.tbl2
   *   TABLE db.tbl1
   * }}}
   */
  override def visitTable(ctx: TableContext): LogicalPlan = withOrigin(ctx) {
    createUnresolvedRelation(ctx.identifierReference)
  }

  /**
   * Create an aliased table reference. This is typically used in FROM clauses.
   */
  override def visitTableName(ctx: TableNameContext): LogicalPlan = withOrigin(ctx) {
    val ttCtx = ctx.temporalTableIdentifierReference
    val relation = createUnresolvedRelation(ttCtx.identifierReference, Option(ctx.optionsClause))
    val withTimeTravelSpec = withTableTimeTravel(relation, ttCtx, ctx.temporalClause)
    val table = mayApplyAliasPlan(ctx.tableAlias, withTimeTravelSpec)
    val sample = table.optionalMap(ctx.sample)(withSample)
    sample.optionalMap(ctx.watermarkClause)(withWatermark)
  }

  /**
   * Applies the table-name '@' time travel suffix and/or the `AS OF` clause to `relation`.
   */
  private def withTableTimeTravel(
      relation: LogicalPlan,
      ttCtx: TemporalTableIdentifierReferenceContext,
      clause: TemporalClauseContext): LogicalPlan = {
    val (atTimestamp, atVersion) = temporalSpec(ttCtx, ttCtx.timestamp, ttCtx.version)
    val hasAtSpec = atTimestamp.isDefined || atVersion.isDefined
    if (hasAtSpec && clause != null) {
      withOrigin(clause) {
        throw QueryParsingErrors.multipleTimeTravelSpec(clause)
      }
    }
    val withAtSpec =
      if (hasAtSpec) RelationTimeTravel(relation, atTimestamp, atVersion) else relation
    withAtSpec.optionalMap(clause)(withTimeTravel)
  }

  override def visitTemporalTableIdentifier(
      ctx: TemporalTableIdentifierContext): TemporalIdentifier = withOrigin(ctx) {
    val (timestamp, version) = temporalSpec(ctx, ctx.timestamp, ctx.version)
    TemporalIdentifier(visitMultipartIdentifier(ctx.id), timestamp, version)
  }

  /**
   * Parse the digits of an '@' time travel timestamp (format yyyyMMddHHmmssSSS) to
   * microseconds since epoch in the session time zone.
   */
  private def parseAtSyntaxTimestamp(text: String, ctx: ParserRuleContext): Long = {
    val format = TemporalIdentifier.TimestampFormat
    if (text.length != format.length) {
      throw QueryParsingErrors.invalidAtSyntaxTimestamp(text, format, ctx)
    }
    try {
      val localDateTime = LocalDateTime.of(
        text.substring(0, 4).toInt,
        text.substring(4, 6).toInt,
        text.substring(6, 8).toInt,
        text.substring(8, 10).toInt,
        text.substring(10, 12).toInt,
        text.substring(12, 14).toInt,
        text.substring(14, 17).toInt * DateTimeConstants.NANOS_PER_MILLIS.toInt)
      DateTimeUtils.instantToMicros(
        localDateTime.atZone(getZoneId(conf.sessionLocalTimeZone)).toInstant)
    } catch {
      case _: DateTimeException =>
        throw QueryParsingErrors.invalidAtSyntaxTimestamp(text, format, ctx)
    }
  }

  /**
   * Extract the optional '@' time travel suffix of a table identifier: '@<timestamp>'
   * (format yyyyMMddHHmmssSSS) or '@v<version>'.
   */
  private def temporalSpec(
      ctx: ParserRuleContext,
      timestampToken: Token,
      versionCtx: VersionContext): (Option[Expression], Option[String]) = {
    if (timestampToken == null && versionCtx == null) {
      (None, None)
    } else {
      if (!conf.getConf(SQLConf.TIME_TRAVEL_AT_SYNTAX_ENABLED)) {
        throw QueryParsingErrors.timeTravelAtSyntaxDisabled(
          SQLConf.TIME_TRAVEL_AT_SYNTAX_ENABLED.key, ctx)
      }
      if (timestampToken != null) {
        val micros = parseAtSyntaxTimestamp(timestampToken.getText, ctx)
        (Some(Literal(micros, TimestampType)), None)
      } else {
        (None, visitVersion(versionCtx))
      }
    }
  }

  override def visitVersion(ctx: VersionContext): Option[String] = {
    if (ctx != null) {
      if (ctx.INTEGER_VALUE() != null) {
        Some(ctx.INTEGER_VALUE().getText)
      } else {
        Option(string(visitStringLit(ctx.stringLit())))
      }
    } else {
      None
    }
  }

  private def extractNamedArgument(expr: FunctionArgumentContext, funcName: String) : Expression = {
    Option(expr.namedArgumentExpression).map { n =>
      if (conf.getConf(SQLConf.ALLOW_NAMED_FUNCTION_ARGUMENTS)) {
        NamedArgumentExpression(n.key.getText, expression(n.value))
      } else {
        throw QueryCompilationErrors.namedArgumentsNotEnabledError(funcName, n.key.getText)
      }
    }.getOrElse {
      expression(expr)
    }
  }

  private def withTimeTravel(
      ctx: TemporalClauseContext, plan: LogicalPlan): LogicalPlan = withOrigin(ctx) {
    val v = ctx.version
    val version = visitVersion(ctx.version)
    val timestamp = Option(ctx.timestamp).map(expression)
    if (timestamp.exists(_.references.nonEmpty)) {
      throw QueryParsingErrors.timeTravelTimestampReferencesColumnsError(ctx.timestamp)
    }
    RelationTimeTravel(plan, timestamp, version)
  }

  /**
   * Create a changelog (CDC) relation from: table CHANGES FROM VERSION/TIMESTAMP ...
   */
  override def visitChangelogTableName(ctx: ChangelogTableNameContext): LogicalPlan =
    withOrigin(ctx) {
      val relation = createUnresolvedRelation(ctx.identifierReference, Option(ctx.optionsClause))
      val options = resolveOptions(Option(ctx.optionsClause))
      val changelogContext = buildChangelogContext(ctx.changesClause, options)
      val result = RelationChanges(relation, changelogContext)
      mayApplyAliasPlan(ctx.tableAlias, result)
    }

  /**
   * Build a [[ChangelogContext]] from a batch changesClause context and optional WITH options.
   */
  private def buildChangelogContext(
      ctx: ChangesClauseContext,
      options: CaseInsensitiveStringMap): ChangelogContext = {
    val startExclusive = ctx.startExclusive != null
    val endExclusive = ctx.endExclusive != null
    val startInclusive = !startExclusive
    val endInclusive = !endExclusive

    val range = if (ctx.startingVersion != null) {
      // Version-based range
      val startVersion = visitVersion(ctx.startingVersion).get
      val endVersion = visitVersion(ctx.endingVersion)
      new VersionRange(
        startVersion,
        java.util.Optional.ofNullable(endVersion.orNull),
        startInclusive,
        endInclusive)
    } else {
      // Timestamp-based range
      val startTs = expression(ctx.startingTimestamp)
      if (startTs.references.nonEmpty) {
        throw QueryParsingErrors.timeTravelTimestampReferencesColumnsError(ctx.startingTimestamp)
      }
      if (SubqueryExpression.hasSubquery(startTs)) {
        throw QueryCompilationErrors.invalidCdcOptionInvalidTimestampExpr()
      }
      val endTs = Option(ctx.endingTimestamp).map(expression)
      if (endTs.exists(_.references.nonEmpty)) {
        throw QueryParsingErrors.timeTravelTimestampReferencesColumnsError(ctx.endingTimestamp)
      }
      if (endTs.exists(SubqueryExpression.hasSubquery)) {
        throw QueryCompilationErrors.invalidCdcOptionInvalidTimestampExpr()
      }
      val startTsValue = resolveTimestampForChanges(startTs)
      val endTsValue = endTs.map(resolveTimestampForChanges)
      new TimestampRange(
        startTsValue,
        endTsValue.map(java.lang.Long.valueOf)
          .map(java.util.Optional.of[java.lang.Long])
          .getOrElse(java.util.Optional.empty[java.lang.Long]),
        startInclusive,
        endInclusive)
    }

    val (deduplicationMode, computeUpdates) = resolveChangelogOptions(options)
    new ChangelogContext(range, deduplicationMode, computeUpdates)
  }

  /**
   * Build a [[ChangelogContext]] from a streaming streamChangesClause context and optional
   * WITH options.
   */
  private def buildStreamChangelogContext(
      ctx: StreamChangesClauseContext,
      options: CaseInsensitiveStringMap): ChangelogContext = {
    val startExclusive = ctx.startExclusive != null
    val startInclusive = !startExclusive

    val range = if (ctx.startingVersion != null) {
      val startVersion = visitVersion(ctx.startingVersion).get
      new VersionRange(
        startVersion,
        java.util.Optional.empty(),
        startInclusive,
        true)
    } else if (ctx.startingTimestamp != null) {
      val startTs = expression(ctx.startingTimestamp)
      if (startTs.references.nonEmpty) {
        throw QueryParsingErrors.timeTravelTimestampReferencesColumnsError(ctx.startingTimestamp)
      }
      if (SubqueryExpression.hasSubquery(startTs)) {
        throw QueryCompilationErrors.invalidCdcOptionInvalidTimestampExpr()
      }
      val startTsValue = resolveTimestampForChanges(startTs)
      new TimestampRange(
        startTsValue,
        java.util.Optional.empty(),
        startInclusive,
        true)
    } else {
      new UnboundedRange()
    }

    val (deduplicationMode, computeUpdates) = resolveChangelogOptions(options)
    new ChangelogContext(range, deduplicationMode, computeUpdates)
  }

  /**
   * Extract deduplicationMode and computeUpdates from WITH options for CDC queries.
   * Defaults: DROP_CARRYOVERS for deduplicationMode, false for computeUpdates.
   */
  private def resolveChangelogOptions(
      options: CaseInsensitiveStringMap): (ChangelogContext.DeduplicationMode, Boolean) = {
    val deduplicationMode = ChangelogContextUtils.parseDeduplicationMode(options)
    val computeUpdates = options.getBoolean("computeUpdates", false)
    (deduplicationMode, computeUpdates)
  }

  /**
   * Resolve a timestamp expression to a Long (microseconds since epoch) for CDC queries.
   * Delegates to shared utility in [[TimeTravelSpec]].
   */
  private def resolveTimestampForChanges(ts: Expression): Long = {
    TimeTravelSpec.resolveTimestampExpression(ts, conf.sessionLocalTimeZone)
  }

  /**
   * Create a relation argument for a table-valued function argument.
   */
  override def visitFunctionTableSubqueryArgument(
      ctx: FunctionTableSubqueryArgumentContext): Expression = withOrigin(ctx) {
    val p = Option(ctx.identifierReference).map { r =>
      // Make sure that the identifier after the TABLE keyword is surrounded by parentheses, as
      // required by the SQL standard. If not, return an informative error message.
      if (ctx.LEFT_PAREN() == null) {
        throw QueryParsingErrors.invalidTableFunctionIdentifierArgumentMissingParentheses(
          ctx, argumentName = ctx.identifierReference().getText)
      }
      createUnresolvedRelation(r)
    }.getOrElse {
      plan(ctx.query)
    }
    var withSinglePartition = false
    var partitionByExpressions = Seq.empty[Expression]
    var orderByExpressions = Seq.empty[SortOrder]
    Option(ctx.tableArgumentPartitioning).foreach { p =>
      if (p.SINGLE != null) {
        withSinglePartition = true
      }
      partitionByExpressions = p.partition.asScala.map(expression).toSeq
      orderByExpressions = p.sortItem.asScala.map(visitSortItem).toSeq
      Option(p.invalidMultiPartitionExpression).foreach { invalidCtx =>
        throw QueryParsingErrors.invalidTableFunctionTableArgumentPartitioningError(
          "PARTITION BY",
          invalidCtx)
      }
      Option(p.invalidMultiSortItem).foreach { invalidCtx =>
        throw QueryParsingErrors.invalidTableFunctionTableArgumentPartitioningError(
          "ORDER BY",
          invalidCtx)
      }
    }
    FunctionTableSubqueryArgumentExpression(
      plan = p,
      partitionByExpressions = partitionByExpressions,
      withSinglePartition = withSinglePartition,
      orderByExpressions = orderByExpressions)
  }

  private def extractFunctionTableNamedArgument(
      expr: FunctionTableReferenceArgumentContext, funcName: String) : Expression = {
    Option(expr.functionTableNamedArgumentExpression).map { n =>
      if (conf.getConf(SQLConf.ALLOW_NAMED_FUNCTION_ARGUMENTS)) {
        NamedArgumentExpression(
          n.key.getText, visitFunctionTableSubqueryArgument(n.functionTableSubqueryArgument))
      } else {
        throw QueryCompilationErrors.namedArgumentsNotEnabledError(funcName, n.key.getText)
      }
    }.getOrElse {
      visitFunctionTableSubqueryArgument(expr.functionTableSubqueryArgument)
    }
  }

  /**
   * Build an UnresolvedTableValuedFunction from a tableFunctionCall context.
   * Used by both visitTableValuedFunction and stream TVF visitors.
   */
  private def buildTvfFromTableFunctionCall(
      funcCallCtx: TableFunctionCallContext,
      tableAliasCtx: TableAliasContext,
      watermarkClauseCtx: WatermarkClauseContext): LogicalPlan = {
    val aliases = if (tableAliasCtx != null && tableAliasCtx.identifierList != null) {
      visitIdentifierList(tableAliasCtx.identifierList)
    } else {
      Seq.empty
    }
    withFuncIdentClause(
      funcCallCtx.funcName,
      Nil,
      (ident, _) => {
        // Allow qualified table-valued function names (e.g., builtin.range, system.session.my_tvf)
        // Removed artificial restriction on multi-part identifiers
        val funcName = funcCallCtx.funcName.getText
        val args = funcCallCtx.functionTableArgument.asScala.map { e =>
          Option(e.functionArgument).map(extractNamedArgument(_, funcName))
            .getOrElse {
              extractFunctionTableNamedArgument(e.functionTableReferenceArgument, funcName)
            }
        }.toSeq

        val tvf = UnresolvedTableValuedFunction(ident, args)

        val tvfAliases = if (aliases.nonEmpty) UnresolvedTVFAliases(ident, tvf, aliases) else tvf
        val tvfWithWatermark = tvfAliases.optionalMap(watermarkClauseCtx)(withWatermark)
        Option(tableAliasCtx).map { c =>
          tvfWithWatermark.optionalMap(c.strictIdentifier)(aliasPlan)
        }.getOrElse {
          tvfWithWatermark
        }
      }
    )
  }

  /**
   * Create a table-valued function call with arguments, e.g. range(1000)
   */
  override def visitTableValuedFunction(ctx: TableValuedFunctionContext)
      : LogicalPlan = withOrigin(ctx) {
    // IDENTIFIED BY is only valid for streaming TVFs
    if (ctx.tableFunctionCallWithTrailingClauses.identifiedByClause != null) {
      operationNotAllowed("IDENTIFIED BY clause is only supported for streaming sources", ctx)
    }
    visitTableFunctionCallWithTrailingClauses(ctx.tableFunctionCallWithTrailingClauses)
  }

  /**
   * Create a table-valued function call with optional trailing clauses.
   */
  override def visitTableFunctionCallWithTrailingClauses(
      ctx: TableFunctionCallWithTrailingClausesContext): LogicalPlan = withOrigin(ctx) {
    buildTvfFromTableFunctionCall(ctx.tableFunctionCall, ctx.tableAlias, ctx.watermarkClause)
  }

  /**
   * Create a plan for the ANSI SQL `UNNEST(array [, array ...]) [WITH ORDINALITY]` relation used
   * in the FROM clause. It is desugared into a [[Generate]] over a [[OneRowRelation]] backed by the
   * [[Unnest]] generator, then wrapped with the optional table/column aliases via the shared
   * FROM-clause aliasing helper. Correlated references (e.g. `FROM t, LATERAL UNNEST(t.arr)`) are
   * handled by the surrounding `LATERAL` machinery, exactly like generator table functions such as
   * `explode`.
   */
  override def visitUnnestTable(ctx: UnnestTableContext): LogicalPlan = withOrigin(ctx) {
    val unnest = ctx.unnest
    val expressions = expressionList(unnest.expression)
    val withOrdinality = unnest.ORDINALITY != null
    val generate = Generate(
      Unnest(expressions, withOrdinality),
      unrequiredChildIndex = Nil,
      outer = false,
      qualifier = None,
      generatorOutput = Nil,
      child = OneRowRelation())
    mayApplyAliasPlan(unnest.tableAlias, generate)
  }

  /**
   * Create a plan for the SQL:2016 `JSON_TABLE` table-valued function. This builds a
   * [[Generate]] over the [[JsonTable]] generator (reusing the existing Generate operator), so a
   * downstream `SELECT` sees one output column per COLUMNS entry.
   */
  override def visitJsonTableRelation(
      ctx: JsonTableRelationContext): LogicalPlan = withOrigin(ctx) {
    val jt = ctx.jsonTable
    val jsonExpr = expression(jt.jsonExpr)
    val rowPath = string(visitStringLit(jt.rowPath))

    val columns = jt.jsonTableColumn.asScala.map(buildJsonTableColumn).toSeq
    // Column names must be unique within a single JSON_TABLE. Whether two names that differ only
    // in case collide follows the configured resolver, so `a` and `A` stay distinct under
    // `spark.sql.caseSensitive`.
    val normalize: String => String =
      if (conf.caseSensitiveAnalysis) identity else _.toLowerCase(Locale.ROOT)
    val duplicate = columns.groupBy(c => normalize(c.name)).collectFirst {
      case (_, cols) if cols.length > 1 => cols.head.name
    }
    duplicate.foreach { name =>
      throw QueryParsingErrors.duplicateJsonTableColumnError(name, jt)
    }

    val errorMode = if (jt.jsonTableOnErrorClause != null && jt.jsonTableOnErrorClause.ERROR != null
        && jt.jsonTableOnErrorClause.NULL == null) {
      JsonTableErrorMode.ErrorOnError
    } else {
      JsonTableErrorMode.NullOnError
    }

    val generator = JsonTable(jsonExpr, rowPath, columns, errorMode)
    val generate = Generate(
      generator,
      unrequiredChildIndex = Nil,
      outer = false,
      qualifier = None,
      generatorOutput = columns.map(c => UnresolvedAttribute.quoted(c.name)),
      child = OneRowRelation())
    mayApplyAliasPlan(jt.tableAlias, generate)
  }

  /**
   * The implicit JSON path for a column with no explicit PATH: the column name as a single JSON
   * object key. Bracket syntax (`$['name']`) is used rather than `$.name` so a column name that
   * contains a dot (e.g. `a.b`) reads the literal key `"a.b"` instead of the nested path `a.b`. A
   * name containing a single quote cannot be represented and yields an unparseable path, which
   * `JsonTable.checkInputDataTypes` rejects (such a column must use an explicit PATH).
   */
  private def implicitJsonTablePath(name: String): String = s"$$['$name']"

  /**
   * Build a single [[JsonTableColumn]] from a `jsonTableColumn` grammar context. A value column
   * with no explicit PATH gets an implicit path derived from its name (see
   * [[implicitJsonTablePath]]), matching the SQL standard / Oracle behavior.
   */
  private def buildJsonTableColumn(ctx: JsonTableColumnContext): JsonTableColumn = withOrigin(ctx) {
    ctx match {
      case ord: JsonTableOrdinalityColumnContext =>
        JsonTableColumn(
          name = getIdentifierText(ord.colName),
          dataType = LongType,
          path = None,
          kind = JsonTableColumnKind.Ordinality)
      case ex: JsonTableExistsColumnContext =>
        val name = getIdentifierText(ex.colName)
        val path = Option(ex.path).map(p => string(visitStringLit(p)))
          .getOrElse(implicitJsonTablePath(name))
        JsonTableColumn(
          name = name,
          // A column value is produced by a `Cast` to the declared type, so normalize CHAR/VARCHAR
          // to STRING exactly as `visitCast` does; a raw CHAR/VARCHAR target has no encoder.
          dataType = CharVarcharUtils.replaceCharVarcharWithStringForCast(
            typedVisit[DataType](ex.dataType)),
          path = Some(path),
          kind = JsonTableColumnKind.Exists)
      case v: JsonTableValueColumnContext =>
        val name = getIdentifierText(v.colName)
        val path = Option(v.path).map(p => string(visitStringLit(p)))
          .getOrElse(implicitJsonTablePath(name))
        JsonTableColumn(
          name = name,
          dataType = CharVarcharUtils.replaceCharVarcharWithStringForCast(
            typedVisit[DataType](v.dataType)),
          path = Some(path),
          kind = JsonTableColumnKind.Value)
    }
  }

  /**
   * Extract the source name from an identifiedByClause context.
   */
  private def extractSourceName(ctx: IdentifiedByClauseContext): Option[String] = {
    Option(ctx).map(c => c.sourceName.identifier.getText)
  }

  override def visitStreamRelation(ctx: StreamRelationContext): LogicalPlan =
    withOrigin(ctx) {
      val sourceName = extractSourceName(ctx.identifiedByClause)
      Option(ctx.multipartIdentifier).map { multipartIdentifier =>
        val ident = visitMultipartIdentifier(multipartIdentifier)
        var relation: LogicalPlan = createUnresolvedRelation(
          ctx = ctx,
          ident = ident,
          optionsClause = Option(ctx.optionsClause),
          writePrivileges = Set.empty,
          isStreaming = true)

        Option(ctx.streamChangesClause).foreach { changesCtx =>
          val options = resolveOptions(Option(ctx.optionsClause))
          val changelogContext = buildStreamChangelogContext(changesCtx, options)
          relation = RelationChanges(relation, changelogContext)
        }
        relation = NamedStreamingRelation.withUserProvidedName(relation, sourceName)
        relation = mayApplyAliasPlan(ctx.tableAlias, relation)
        relation.optionalMap(ctx.watermarkClause)(withWatermark)
      }.getOrElse {
        val tvfPlan = buildTvfFromTableFunctionCall(
          ctx.tableFunctionCall, ctx.tableAlias, ctx.watermarkClause)
        tvfPlan.transformUp {
          case tvf: UnresolvedTableValuedFunction =>
            NamedStreamingRelation.withUserProvidedName(tvf.copy(isStreaming = true), sourceName)
        }
      }
    }

  /**
   * Create an inline table (a virtual table in Hive parlance).
   */
  override def visitInlineTable(ctx: InlineTableContext): LogicalPlan = withOrigin(ctx) {
    // Get the backing expressions.
    val rows = ctx.expression.asScala.map { e =>
      expression(e) match {
        // inline table comes in two styles:
        // style 1: values (1), (2), (3)  -- multiple columns are supported
        // style 2: values 1, 2, 3  -- only a single column is supported here
        // Strip Alias wrappers from row values - CreateStruct.apply preserves them for
        // expressions like `(1 AS id, 'a' AS name)`, but they are redundant here since
        // column names are determined by the table alias or generated defaults.
        case struct: CreateNamedStruct => struct.valExprs.map {
          case a: Alias => a.child
          case other => other
        } // style 1
        case child => Seq(child) // style 2
      }
    }

    val aliases = if (ctx.tableAlias.identifierList != null) {
      visitIdentifierList(ctx.tableAlias.identifierList)
    } else {
      Seq.tabulate(rows.head.size)(i => s"col${i + 1}")
    }

    val unresolvedTable = UnresolvedInlineTable(aliases, rows.toSeq)
    val table = if (canEagerlyEvaluateInlineTable(ctx, unresolvedTable)) {
      EvaluateUnresolvedInlineTable.evaluate(
        unresolvedTable, ignoreCollation = isInlineTableInsideInsertValuesClause(ctx))
    } else {
      unresolvedTable
    }
    table.optionalMap(ctx.tableAlias.strictIdentifier)(aliasPlan)
  }

  /**
   * Returns whether we can eagerly evaluate the given inline table at parse time.
   *
   * Eager evaluation is not allowed if the config is disabled, or if the inline table is part of
   * a `CREATE TABLE/VIEW` statement and contains expressions that need default collation
   * resolution (e.g., string literals or casts to string types). In those cases, the default
   * collation of the object must be applied during analysis, so the inline table cannot be
   * eagerly evaluated.
   */
  private def canEagerlyEvaluateInlineTable(
      ctx: InlineTableContext, table: UnresolvedInlineTable): Boolean = {
    def isDefaultCollationApplicable: Boolean = {
      isInsideCreateObjectWithDefaultCollationSupport(ctx) &&
        ApplyDefaultCollation.needsResolution(table.expressions)
    }

    conf.getConf(SQLConf.EAGER_EVAL_OF_UNRESOLVED_INLINE_TABLE_ENABLED) &&
      !isDefaultCollationApplicable
  }

  // Checks if the VALUES clause is directly part of an INSERT statement (e.g.,
  // `INSERT INTO t VALUES (...)`) by walking up the parser context tree. Returns false if a
  // FROM clause is found first, meaning the VALUES is inside a subquery
  // (e.g., `INSERT INTO t SELECT * FROM VALUES (...) AS T`).
  private def isInlineTableInsideInsertValuesClause(ctx: InlineTableContext): Boolean = {
    var currentContext: ParserRuleContext = ctx
    while (currentContext != null) {
      currentContext match {
        case c: SingleInsertQueryContext =>
          c.insertInto() match {
            case _: InsertIntoTableContext | _: InsertOverwriteTableContext |
                 _: InsertIntoReplaceUsingContext | _: InsertIntoReplaceBooleanCondContext =>
              return true
            case _ =>
              return false
          }
        case _: FromClauseContext =>
          return false
        case _ =>
          currentContext = currentContext.getParent
      }
    }
    false
  }

  private def isInsideCreateObjectWithDefaultCollationSupport(
      ctx: ParserRuleContext): Boolean = {
    var currentContext = ctx
    while (currentContext != null) {
      currentContext match {
        case _: CreateTableContext | _: ReplaceTableContext | _: CreateViewContext =>
          return true
        case _ =>
          currentContext = currentContext.getParent
      }
    }
    false
  }

  /**
   * Create an alias (SubqueryAlias) for a join relation. This is practically the same as
   * visitAliasedQuery and visitNamedExpression, ANTLR4 however requires us to use 3 different
   * hooks. We could add alias names for output columns, for example:
   * {{{
   *   SELECT a, b, c, d FROM (src1 s1 INNER JOIN src2 s2 ON s1.id = s2.id) dst(a, b, c, d)
   * }}}
   */
  override def visitAliasedRelation(ctx: AliasedRelationContext): LogicalPlan = withOrigin(ctx) {
    val relation = plan(ctx.relation).optionalMap(ctx.sample)(withSample)
    val watermark = relation.optionalMap(ctx.watermarkClause)(withWatermark)
    mayApplyAliasPlan(ctx.tableAlias, watermark)
  }

  /**
   * Create an alias (SubqueryAlias) for a sub-query. This is practically the same as
   * visitAliasedRelation and visitNamedExpression, ANTLR4 however requires us to use 3 different
   * hooks. We could add alias names for output columns, for example:
   * {{{
   *   SELECT col1, col2 FROM testData AS t(col1, col2)
   * }}}
   */
  override def visitAliasedQuery(ctx: AliasedQueryContext): LogicalPlan = withOrigin(ctx) {
    val relation = plan(ctx.query).optionalMap(ctx.sample)(withSample)
    val alias = if (ctx.tableAlias.strictIdentifier == null) {
      // For un-aliased subqueries, use a default alias name that is not likely to conflict with
      // normal subquery names, so that parent operators can only access the columns in subquery by
      // unqualified names. Users can still use this special qualifier to access columns if they
      // know it, but that's not recommended.
      SubqueryAlias(SubqueryAlias.generateSubqueryName(), relation)
    } else {
      mayApplyAliasPlan(ctx.tableAlias, relation)
    }
    alias.optionalMap(ctx.watermarkClause)(withWatermark)
  }

  /**
   * Create an alias ([[SubqueryAlias]]) for a [[LogicalPlan]].
   */
  private def aliasPlan(alias: ParserRuleContext, plan: LogicalPlan): LogicalPlan = {
    // Use getIdentifierText to handle both regular identifiers and IDENTIFIER('literal')
    SubqueryAlias(getIdentifierText(alias), plan)
  }

  /**
   * If aliases specified in a FROM clause, create a subquery alias ([[SubqueryAlias]]) and
   * column aliases for a [[LogicalPlan]].
   */
  private def mayApplyAliasPlan(tableAlias: TableAliasContext, plan: LogicalPlan): LogicalPlan = {
    if (tableAlias.strictIdentifier != null) {
      val alias = getIdentifierText(tableAlias.strictIdentifier)
      if (tableAlias.identifierList != null) {
        val columnNames = visitIdentifierList(tableAlias.identifierList)
        SubqueryAlias(alias, UnresolvedSubqueryColumnAliases(columnNames, plan))
      } else {
        SubqueryAlias(alias, plan)
      }
    } else {
      plan
    }
  }

  /**
   * Create a Sequence of Strings for a parenthesis enclosed alias list.
   */
  override def visitIdentifierList(ctx: IdentifierListContext): Seq[String] = withOrigin(ctx) {
    visitIdentifierSeq(ctx.identifierSeq)
  }

  /**
   * Create a Sequence of Strings for an identifier list.
   * Each identifier must be unqualified.
   * Handles both regular identifiers and IDENTIFIER('literal').
   */
  override def visitIdentifierSeq(ctx: IdentifierSeqContext): Seq[String] = withOrigin(ctx) {
    ctx.ident.asScala.map(id => getIdentifierText(id)).toSeq
  }

  /* ********************************************************************************************
   * Table Identifier parsing
   * ******************************************************************************************** */
  /**
   * Create a [[TableIdentifier]] from a 'tableName' or 'databaseName'.'tableName' pattern.
   * Handles identifier-lite with qualified identifiers.
   */
  override def visitTableIdentifier(
      ctx: TableIdentifierContext): TableIdentifier = withOrigin(ctx) {
    TableIdentifier(getIdentifierText(ctx.table), Option(ctx.db).map(getIdentifierText))
  }

  /**
   * Create a [[FunctionIdentifier]] from a 'functionName' or 'databaseName'.'functionName' pattern.
   * Handles identifier-lite with qualified identifiers.
   */
  override def visitFunctionIdentifier(
      ctx: FunctionIdentifierContext): FunctionIdentifier = withOrigin(ctx) {
    FunctionIdentifier(getIdentifierText(ctx.function), Option(ctx.db).map(getIdentifierText))
  }

  /* ********************************************************************************************
   * Expression parsing
   * ******************************************************************************************** */
  /**
   * Create an expression from the given context. This method just passes the context on to the
   * visitor and only takes care of typing (We assume that the visitor returns an Expression here).
   */
  protected def expression(ctx: ParserRuleContext): Expression = typedVisit(ctx)

  /**
   * Create sequence of expressions from the given sequence of contexts.
   */
  private def expressionList(trees: java.util.List[ExpressionContext]): Seq[Expression] = {
    trees.asScala.map(expression).toSeq
  }

  /**
   * Create a star (i.e. all) expression; this selects all elements (in the specified object).
   * Both un-targeted (global) and targeted aliases are supported.
   */
  override def visitStar(ctx: StarContext): Expression = withOrigin(ctx) {
    val target = Option(ctx.qualifiedName()).map(_.identifier.asScala.map(_.getText).toSeq)

    if (ctx.exceptClause != null) {
      visitStarExcept(ctx, target)
    }
    else {
      UnresolvedStar(target)
    }
  }

  /**
   * Create a star-except (i.e. all - except list) expression; this selects all elements in the
   * specified object except those in the except list.
   * Both un-targeted (global) and targeted aliases are supported.
   */
  def visitStarExcept(ctx: StarContext, target: Option[Seq[String]]): Expression = withOrigin(ctx) {
    val exceptCols = ctx.exceptClause
      .exceptCols.multipartIdentifier.asScala.map(typedVisit[Seq[String]])
    UnresolvedStarExceptOrReplace(
      target,
      exceptCols.toSeq,
      replacements = None)
  }

  /**
   * Check for the inappropriate usage of the '!' token.
   * '!' used to be a synonym for 'NOT' in the lexer, but that was too general.
   * '!' should only be a synonym for 'NOT' when used as a prefix in a logical operation.
   * We do that now explicitly.
   */
  def blockBang(ctx: ErrorCapturingNotContext): ErrorCapturingNotContext = {
    val tolerateBang = conf.getConf(LEGACY_BANG_EQUALS_NOT)
    if (ctx != null && ctx.BANG() != null && !tolerateBang) {
      withOrigin(ctx) {
        throw new ParseException(
          errorClass = "SYNTAX_DISCONTINUED.BANG_EQUALS_NOT",
          messageParameters = Map("clause" -> toSQLStmt("!")),
          ctx)
      }
    }
    ctx
  }

  /**
   * Create an aliased expression if an alias is specified. Both single and multi-aliases are
   * supported.
   */
  override def visitNamedExpression(ctx: NamedExpressionContext): Expression = withOrigin(ctx) {
    val e = expression(ctx.expression)
    if (ctx.name != null) {
      // Use getIdentifierText to handle both regular identifiers and IDENTIFIER('literal')
      Alias(e, getIdentifierText(ctx.name))()
    } else if (ctx.identifierList != null) {
      MultiAlias(e, visitIdentifierList(ctx.identifierList))
    } else {
      e
    }
  }

  /**
   * Combine a number of boolean expressions into a balanced expression tree. These expressions are
   * either combined by a logical [[And]] or a logical [[Or]].
   *
   * A balanced binary tree is created because regular left recursive trees cause considerable
   * performance degradations and can cause stack overflows.
   */
  override def visitLogicalBinary(ctx: LogicalBinaryContext): Expression = withOrigin(ctx) {
    val expressionType = ctx.operator.getType
    val expressionCombiner = expressionType match {
      case SqlBaseParser.AND => And.apply _
      case SqlBaseParser.OR => Or.apply _
    }

    // Collect all similar left hand contexts.
    val contexts = ArrayBuffer(ctx.right)
    var current = ctx.left
    def collectContexts: Boolean = current match {
      case lbc: LogicalBinaryContext if lbc.operator.getType == expressionType =>
        contexts += lbc.right
        current = lbc.left
        true
      case _ =>
        contexts += current
        false
    }
    while (collectContexts) {
      // No body - all updates take place in the collectContexts.
    }

    // Reverse the contexts to have them in the same sequence as in the SQL statement & turn them
    // into expressions.
    val expressions = contexts.reverseIterator.map(expression).to(ArrayBuffer)

    // Create a balanced tree.
    def reduceToExpressionTree(low: Int, high: Int): Expression = high - low match {
      case 0 =>
        expressions(low)
      case 1 =>
        expressionCombiner(expressions(low), expressions(high))
      case x =>
        val mid = low + x / 2
        expressionCombiner(
          reduceToExpressionTree(low, mid),
          reduceToExpressionTree(mid + 1, high))
    }
    reduceToExpressionTree(0, expressions.size - 1)
  }

  /**
   * Invert a boolean expression.
   */
  override def visitLogicalNot(ctx: LogicalNotContext): Expression = withOrigin(ctx) {
    Not(expression(ctx.booleanExpression()))
  }

  /**
   * Create a filtering correlated sub-query (EXISTS).
   */
  override def visitExists(ctx: ExistsContext): Expression = {
    Exists(plan(ctx.query))
  }

  /**
   * Create a comparison expression. This compares two expressions. The following comparison
   * operators are supported:
   * - Equal: '=' or '=='
   * - Null-safe Equal: '<=>'
   * - Not Equal: '<>' or '!='
   * - Less than: '<'
   * - Less than or Equal: '<='
   * - Greater than: '>'
   * - Greater than or Equal: '>='
   */
  override def visitComparison(ctx: ComparisonContext): Expression = withOrigin(ctx) {
    val left = expression(ctx.left)
    val right = expression(ctx.right)
    val operator = ctx.comparisonOperator().getChild(0).asInstanceOf[TerminalNode]
    val rowValues = for {
      leftRow <- rowValue(ctx.left, left)
      rightRow <- rowValue(ctx.right, right)
      if operator.getSymbol.getType != SqlBaseParser.NSEQ && !isInAsOfMatchCondition(ctx) &&
        !conf.legacyRowValueComparisonAsStruct
    } yield (leftRow, rightRow)
    operator.getSymbol.getType match {
      // A star field such as `(t.*, c)` stands for fields that are known only once the analyzer
      // expands it, so the degrees are compared then.
      case op if rowValues.exists { case (l, r) => hasStar(l) || hasStar(r) } =>
        UnresolvedFunction(
          Seq(RowValueComparison.compareRowsFunctionName),
          Seq(Literal(comparisonSymbol(op)), rowValues.get._1, rowValues.get._2),
          isDistinct = false,
          isInternal = true)
      case op if rowValues.exists { case (l, r) => l.valExprs.length == r.valExprs.length } =>
        compareRowValues(
          RowValueComparison.fields(rowValues.get._1), comparisonSymbol(op),
          RowValueComparison.fields(rowValues.get._2))
      case SqlBaseParser.EQ =>
        EqualTo(left, right)
      case SqlBaseParser.NSEQ =>
        EqualNullSafe(left, right)
      case SqlBaseParser.NEQ | SqlBaseParser.NEQJ =>
        Not(EqualTo(left, right))
      case SqlBaseParser.LT =>
        LessThan(left, right)
      case SqlBaseParser.LTE =>
        LessThanOrEqual(left, right)
      case SqlBaseParser.GT =>
        GreaterThan(left, right)
      case SqlBaseParser.GTE =>
        GreaterThanOrEqual(left, right)
    }
  }

  /**
   * Returns `e` if `ctx` is a row value constructor such as `(a, b)`, possibly in redundant
   * parentheses.
   */
  private def rowValue(ctx: ParserRuleContext, e: Expression): Option[CreateNamedStruct] = {
    (ctx, e) match {
      case (v: ValueExpressionDefaultContext, struct: CreateNamedStruct)
          if v.primaryExpression.isInstanceOf[RowConstructorContext] =>
        Some(struct)
      case (v: ValueExpressionDefaultContext, _) => v.primaryExpression match {
        case p: ParenthesizedExpressionContext => rowValue(p.expression, e)
        case _ => None
      }
      case (p: PredicatedContext, _) if p.predicate == null => rowValue(p.valueExpression, e)
      case (x: ExpressionContext, _) => rowValue(x.booleanExpression, e)
      case _ => None
    }
  }

  // A star written with an alias, as in `(t.* AS x, c)`, is a star field too, so the row takes
  // the star path, where the star stays inside the row's struct, rather than being counted as
  // one field and expanded among the arguments of the per-field functions.
  private def hasStar(row: CreateNamedStruct): Boolean =
    RowValueComparison.fields(row).exists(_.isInstanceOf[Star])

  private def comparisonSymbol(operator: Int): String = operator match {
    case SqlBaseParser.EQ => "="
    case SqlBaseParser.NEQ | SqlBaseParser.NEQJ => "<>"
    case SqlBaseParser.LT => "<"
    case SqlBaseParser.LTE => "<="
    case SqlBaseParser.GT => ">"
    case SqlBaseParser.GTE => ">="
  }

  /**
   * Whether `ctx` is in the MATCH_CONDITION of an ASOF JOIN, which orders its operands as structs,
   * so row values anywhere in it keep the struct comparison and null test. The ASOF JOIN's ON
   * clause, and a subquery in the match condition, which is a query of its own, compare row values
   * field by field.
   */
  private def isInAsOfMatchCondition(ctx: ParserRuleContext): Boolean = {
    var child: ParserRuleContext = ctx
    var parent = ctx.getParent
    while (parent != null) {
      parent match {
        case criteria: AsofJoinCriteriaContext => return criteria.matchExpr eq child
        case _: QueryContext => return false
        case _ =>
      }
      child = parent
      parent = parent.getParent
    }
    false
  }

  /**
   * Compares row values field by field (ISO/IEC 9075-2 8.2), so that a NULL field makes the
   * result unknown unless another field decides it: `(a, b) = (x, y)` is `a = x AND b = y`, and
   * `(a, b) < (x, y)` is `a < x OR (a = x AND b < y)` (see [[RowValueComparison]]). The
   * comparison is built once the fields are resolved, so that each pair is coerced as an ordering
   * of the pair would be (see `RowValueComparison.fieldEquality`), and it keeps the fields of both
   * rows until an aggregate that groups by one of them reads it (see `RowValuePredicate`).
   *
   * TODO: the inner fields of nested row values, row value IN lists (SPARK-24395),
   * BETWEEN and `CASE (a, b) WHEN` still compare row values as structs.
   */
  private def compareRowValues(
      left: Seq[Expression],
      symbol: String,
      right: Seq[Expression]): Expression = {
    UnresolvedFunction(
      Seq(RowValueComparison.comparisonFunctionNames(symbol)), left ++ right, isDistinct = false,
      isInternal = true)
  }

  /**
   * Create a predicated expression. A predicated expression is a normal expression with a
   * predicate attached to it, for example:
   * {{{
   *    a + 1 IS NULL
   * }}}
   */
  override def visitPredicated(ctx: PredicatedContext): Expression = withOrigin(ctx) {
    val e = expression(ctx.valueExpression)
    if (ctx.predicate != null) {
      withPredicate(e, ctx.predicate)
    } else {
      e
    }
  }

  /**
   * Add a predicate to the given expression. Supported expressions are:
   * - (NOT) BETWEEN
   * - (NOT) IN
   * - (NOT) (LIKE | ILIKE) (ANY | SOME | ALL)
   * - (NOT) RLIKE
   * - IS (NOT) NULL.
   * - IS (NOT) (TRUE | FALSE | UNKNOWN)
   * - IS (NOT) DISTINCT FROM
   */
  private def withPredicate(e: Expression, ctx: PredicateContext): Expression = withOrigin(ctx) {
    // Invert a predicate if it has a valid NOT clause.
    def invertIfNotDefined(e: Expression): Expression = {
      val withNot = blockBang(ctx.errorCapturingNot)
      withNot match {
        case null => e
        case _ => Not(e)
      }
    }

    def getValueExpressions(e: Expression): Seq[Expression] = e match {
      case c: CreateNamedStruct => c.valExprs
      case other => Seq(other)
    }

    def lowerLikeArgsIfNeeded(
        expr: Expression,
        patterns: Seq[UTF8String]): (Expression, Seq[UTF8String]) = ctx.kind.getType match {
      // scalastyle:off caselocale
      case SqlBaseParser.ILIKE =>
        (Lower(expr), patterns.map(pattern => Option(pattern).map(_.toLowerCase).orNull))
      // scalastyle:on caselocale
      case _ => (expr, patterns)
    }

    def getLike(expr: Expression, pattern: Expression): Expression = ctx.kind.getType match {
      case SqlBaseParser.ILIKE => new ILike(expr, pattern)
      case _ => new Like(expr, pattern)
    }

    def buildBalanced(
        expressions: Seq[Expression],
        combine: (Expression, Expression) => Expression): Expression = {
      assert(expressions.nonEmpty)
      if (expressions.length == 1) {
        expressions.head
      } else {
        val (left, right) = expressions.splitAt(expressions.length / 2)
        combine(buildBalanced(left, combine), buildBalanced(right, combine))
      }
    }

    val withNot = blockBang(ctx.errorCapturingNot)

    // Create the predicate.
    ctx.kind.getType match {
      case SqlBaseParser.BETWEEN =>
        if (!SQLConf.get.legacyDuplicateBetweenInput) {
          invertIfNotDefined(UnresolvedFunction(
            "between", Seq(e, expression(ctx.lower), expression(ctx.upper)), isDistinct = false))
        } else {
          invertIfNotDefined(And(
            GreaterThanOrEqual(e, expression(ctx.lower)),
            LessThanOrEqual(e, expression(ctx.upper))))
        }
      case SqlBaseParser.IN if ctx.query != null =>
        invertIfNotDefined(InSubquery(getValueExpressions(e), ListQuery(plan(ctx.query))))
      case SqlBaseParser.IN =>
        // Validate that IN clause is not empty
        if (ctx.expression.isEmpty) {
          throw QueryParsingErrors.emptyInPredicateError(ctx)
        }
        invertIfNotDefined(In(e, ctx.expression.asScala.map(expression).toSeq))
      case SqlBaseParser.LIKE | SqlBaseParser.ILIKE =>
        Option(ctx.quantifier).map(_.getType) match {
          case Some(SqlBaseParser.ANY) | Some(SqlBaseParser.SOME) =>
            if (ctx.expression.isEmpty) {
              throw QueryParsingErrors.emptyQuantifiedPatternError(ctx)
            }
            val expressions = expressionList(ctx.expression)
            if (expressions.forall(_.foldable) &&
                expressions.forall(
                  expression => expression.resolved &&
                    DataTypeUtils.isDefaultStringCharOrVarcharType(expression.dataType))) {
              // If there are many pattern expressions, will throw StackOverflowError.
              // So we use LikeAny or NotLikeAny instead.
              val patterns = expressions.map(_.eval(EmptyRow).asInstanceOf[UTF8String])
              val (expr, pat) = lowerLikeArgsIfNeeded(e, patterns)
              withNot match {
                case null => LikeAny(expr, pat)
                case _ => NotLikeAny(expr, pat)
              }
            } else {
              buildBalanced(
                expressions.map(p => invertIfNotDefined(getLike(e, p))),
                Or.apply)
            }
          case Some(SqlBaseParser.ALL) =>
            if (ctx.expression.isEmpty) {
              throw QueryParsingErrors.emptyQuantifiedPatternError(ctx)
            }
            val expressions = expressionList(ctx.expression)
            if (expressions.forall(_.foldable) &&
                expressions.forall(
                  expression => expression.resolved &&
                    DataTypeUtils.isDefaultStringCharOrVarcharType(expression.dataType))) {
              // If there are many pattern expressions, will throw StackOverflowError.
              // So we use LikeAll or NotLikeAll instead.
              val patterns = expressions.map(_.eval(EmptyRow).asInstanceOf[UTF8String])
              val (expr, pat) = lowerLikeArgsIfNeeded(e, patterns)
              withNot match {
                case null => LikeAll(expr, pat)
                case _ => NotLikeAll(expr, pat)
              }
            } else {
              buildBalanced(
                expressions.map(p => invertIfNotDefined(getLike(e, p))),
                And.apply)
            }
          case _ =>
            val escapeChar = Option(ctx.escapeChar)
              .map(stringLitCtx => string(visitStringLit(stringLitCtx))).map { str =>
              if (str.length != 1) {
                throw QueryParsingErrors.invalidEscapeStringError(str, ctx)
              }
              str.charAt(0)
            }.getOrElse('\\')
            val likeExpr = ctx.kind.getType match {
              case SqlBaseParser.ILIKE => ILike(e, expression(ctx.pattern), escapeChar)
              case _ => Like(e, expression(ctx.pattern), escapeChar)
            }
            invertIfNotDefined(likeExpr)
        }
      case SqlBaseParser.RLIKE =>
        invertIfNotDefined(RLike(e, expression(ctx.pattern)))
      case SqlBaseParser.NULL =>
        // A row value is NULL if every field is NULL and NOT NULL if no field is NULL
        // (ISO/IEC 9075-2 8.8), so `(1, NULL)` is neither.
        val isNull = withNot == null
        val row = ctx.getParent match {
          // Only a row value walks up for an ASOF match condition, as in `visitComparison`, so a
          // scalar null test does not pay for a walk that grows with its depth.
          case p: PredicatedContext if !conf.legacyRowValueComparisonAsStruct =>
            rowValue(p.valueExpression, e).filterNot(_ => isInAsOfMatchCondition(p))
          case _ => None
        }
        row match {
          // The fields of a star are known only once the analyzer expands it.
          case Some(r) if hasStar(r) =>
            val name = if (isNull) {
              RowValueComparison.isNullFunctionName
            } else {
              RowValueComparison.isNotNullFunctionName
            }
            UnresolvedFunction(Seq(name), Seq(r), isDistinct = false, isInternal = true)
          // Built once the fields are resolved, so that an aggregate that groups by the row can
          // read it (see `RowValuePredicate`).
          case Some(r) =>
            val name = if (isNull) {
              RowValueComparison.fieldsIsNullFunctionName
            } else {
              RowValueComparison.fieldsIsNotNullFunctionName
            }
            UnresolvedFunction(Seq(name), RowValueComparison.fields(r), isDistinct = false,
              isInternal = true)
          case None => if (isNull) IsNull(e) else IsNotNull(e)
        }
      case SqlBaseParser.TRUE => withNot match {
        case null => EqualNullSafe(e, Literal(true))
        case _ => Not(EqualNullSafe(e, Literal(true)))
      }
      case SqlBaseParser.FALSE => withNot match {
        case null => EqualNullSafe(e, Literal(false))
        case _ => Not(EqualNullSafe(e, Literal(false)))
      }
      case SqlBaseParser.UNKNOWN => withNot match {
        case null => IsUnknown(e)
        case _ => IsNotUnknown(e)
      }
      case SqlBaseParser.DISTINCT if withNot != null =>
        EqualNullSafe(e, expression(ctx.right))
      case SqlBaseParser.DISTINCT =>
        Not(EqualNullSafe(e, expression(ctx.right)))
    }
  }

  /**
   * Create a binary arithmetic expression. The following arithmetic operators are supported:
   * - Multiplication: '*'
   * - Division: '/'
   * - Hive Long Division: 'DIV'
   * - Modulo: '%'
   * - Addition: '+'
   * - Subtraction: '-'
   * - Binary AND: '&'
   * - Binary XOR
   * - Binary OR: '|'
   */
  override def visitArithmeticBinary(ctx: ArithmeticBinaryContext): Expression = withOrigin(ctx) {
    val left = expression(ctx.left)
    val right = expression(ctx.right)
    ctx.operator.getType match {
      case SqlBaseParser.ASTERISK =>
        Multiply(left, right)
      case SqlBaseParser.SLASH =>
        Divide(left, right)
      case SqlBaseParser.PERCENT =>
        Remainder(left, right)
      case SqlBaseParser.DIV =>
        IntegralDivide(left, right)
      case SqlBaseParser.PLUS =>
        Add(left, right)
      case SqlBaseParser.MINUS =>
        Subtract(left, right)
      case SqlBaseParser.CONCAT_PIPE =>
        Concat(left :: right :: Nil)
      case SqlBaseParser.AMPERSAND =>
        BitwiseAnd(left, right)
      case SqlBaseParser.HAT =>
        BitwiseXor(left, right)
      case SqlBaseParser.PIPE =>
        BitwiseOr(left, right)
    }
  }

  override def visitShiftExpression(ctx: ShiftExpressionContext): Expression = withOrigin(ctx) {
    val left = expression(ctx.left)
    val right = expression(ctx.right)
    val operator = ctx.shiftOperator().getChild(0).asInstanceOf[TerminalNode]
    val shift = operator.getSymbol.getType match {
      case SqlBaseParser.SHIFT_LEFT => ShiftLeft(left, right)
      case SqlBaseParser.SHIFT_RIGHT => ShiftRight(left, right)
      case SqlBaseParser.SHIFT_RIGHT_UNSIGNED => ShiftRightUnsigned(left, right)
    }
    shift.setTagValue(FUNC_ALIAS, operator.getText)
    shift
  }

  /**
   * Create a unary arithmetic expression. The following arithmetic operators are supported:
   * - Plus: '+'
   * - Minus: '-'
   * - Bitwise Not: '~'
   */
  override def visitArithmeticUnary(ctx: ArithmeticUnaryContext): Expression = withOrigin(ctx) {
    val value = expression(ctx.valueExpression)
    ctx.operator.getType match {
      case SqlBaseParser.PLUS =>
        UnaryPositive(value)
      case SqlBaseParser.MINUS =>
        UnaryMinus(value)
      case SqlBaseParser.TILDE =>
        BitwiseNot(value)
    }
  }

  override def visitCurrentLike(ctx: CurrentLikeContext): Expression = withOrigin(ctx) {
    if (conf.enforceReservedKeywords) {
      ctx.name.getType match {
        case SqlBaseParser.CURRENT_DATE =>
          CurrentDate()
        case SqlBaseParser.CURRENT_TIMESTAMP =>
          CurrentTimestamp()
        case SqlBaseParser.CURRENT_TIME | SqlBaseParser.LOCALTIME =>
          CurrentTime()
        case SqlBaseParser.CURRENT_PATH =>
          CurrentPath()
        case SqlBaseParser.CURRENT_USER | SqlBaseParser.USER | SqlBaseParser.SESSION_USER =>
          CurrentUser()
      }
    } else {
      ctx.name.getType match {
        case SqlBaseParser.CURRENT_PATH =>
          CurrentPath()
        case _ =>
          // If the parser is not in ansi mode, we should return `UnresolvedAttribute`, in case
          // there are columns named `CURRENT_DATE` or `CURRENT_TIMESTAMP` or `CURRENT_TIME`.
          UnresolvedAttribute.quoted(ctx.name.getText)
      }
    }
  }

  /**
   * Create a [[Collate]] expression.
   */
  override def visitCollate(ctx: CollateContext): Expression = withOrigin(ctx) {
    val collationName = visitCollateClause(ctx.collateClause())
    val unresolvedCollation = withOrigin(ctx.collateClause().collationName) {
      UnresolvedCollation(collationName)
    }
    Collate(expression(ctx.primaryExpression), unresolvedCollation)
  }

  override def visitCollateClause(ctx: CollateClauseContext): Seq[String] = withOrigin(ctx) {
    visitMultipartIdentifier(ctx.collationName)
  }

  /**
   * Create a [[Cast]] expression.
   */
  override def visitCast(ctx: CastContext): Expression = withOrigin(ctx) {
    val rawDataType = typedVisit[DataType](ctx.castTarget.dataType)
    val dataType = CharVarcharUtils.replaceCharVarcharWithStringForCast(rawDataType)
    val modifier = if (ctx.castTarget.ADD != null) {
      Some(CastModifier.ADD_FIELDS)
    } else {
      Option.when(ctx.castTarget.RENAME != null)(CastModifier.RENAME_FIELDS)
    }
    if (modifier.isDefined && !dataType.isInstanceOf[SqlObjectType]) {
      throw QueryParsingErrors.castModifierWithoutObjectError(
        modifier.get.toString, rawDataType, ctx)
    }
    ctx.name.getType match {
      case SqlBaseParser.CAST =>
        val cast = Cast(expression(ctx.expression), dataType, modifier = modifier)
        cast.setTagValue(Cast.USER_SPECIFIED_CAST, ())
        cast

      case SqlBaseParser.TRY_CAST =>
        val cast = Cast(
          expression(ctx.expression), dataType, evalMode = EvalMode.TRY, modifier = modifier)
        cast.setTagValue(Cast.USER_SPECIFIED_CAST, ())
        cast
    }
  }

  /**
   * Create a [[Cast]] expression for '::' syntax.
   */
  override def visitCastByColon(ctx: CastByColonContext): Expression = withOrigin(ctx) {
    val rawDataType = typedVisit[DataType](ctx.dataType())
    val dataType = CharVarcharUtils.replaceCharVarcharWithStringForCast(rawDataType)
    val cast = Cast(expression(ctx.primaryExpression), dataType)
    cast.setTagValue(Cast.USER_SPECIFIED_CAST, ())
    cast
  }

  /**
   * Create a [[CreateStruct]] expression.
   */
  override def visitStruct(ctx: StructContext): Expression = withOrigin(ctx) {
    CreateStruct.create(ctx.argument.asScala.map(expression).toSeq)
  }

  override def visitObjectConstructor(ctx: ObjectConstructorContext): Expression = withOrigin(ctx) {
    val constructor = ctx.objectConstructorExpression
    val values = constructor.values.asScala.map(expression).toSeq
    if (values.exists(_.isInstanceOf[Star])) {
      operationNotAllowed("Star is not allowed in OBJECT constructors", ctx)
    }
    val names = constructor.names.asScala.map(getIdentifierText).toSeq
    val args = names.zip(values).flatMap { case (name, value) => Seq(Literal(name), value) }
    // Resolve the built-in under the active session rather than validating during parsing.
    UnresolvedFunction(Seq("system", "builtin", "object"), args, isDistinct = false)
  }

  /**
   * Create a [[First]] expression.
   */
  override def visitFirst(ctx: FirstContext): Expression = withOrigin(ctx) {
    val ignoreNullsExpr = ctx.IGNORE != null
    First(expression(ctx.expression), ignoreNullsExpr).toAggregateExpression()
  }

  /**
   * Create an [[AnyValue]] expression.
   */
  override def visitAny_value(ctx: Any_valueContext): Expression = withOrigin(ctx) {
    val ignoreNullsExpr = ctx.IGNORE != null
    AnyValue(expression(ctx.expression), ignoreNullsExpr).toAggregateExpression()
  }

  /**
   * Create a [[Last]] expression.
   */
  override def visitLast(ctx: LastContext): Expression = withOrigin(ctx) {
    val ignoreNullsExpr = ctx.IGNORE != null
    Last(expression(ctx.expression), ignoreNullsExpr).toAggregateExpression()
  }

  /**
   * Create a Position expression.
   */
  override def visitPosition(ctx: PositionContext): Expression = withOrigin(ctx) {
    new StringLocate(expression(ctx.substr), expression(ctx.str))
  }

  /**
   * Create a Extract expression.
   */
  override def visitExtract(ctx: ExtractContext): Expression = withOrigin(ctx) {
    val arguments = Seq(Literal(ctx.field.getText), expression(ctx.source))
    UnresolvedFunction("extract", arguments, isDistinct = false)
  }

  /**
   * Create a Substring/Substr expression.
   */
  override def visitSubstring(ctx: SubstringContext): Expression = withOrigin(ctx) {
    if (ctx.len != null) {
      Substring(expression(ctx.str), expression(ctx.pos), expression(ctx.len))
    } else {
      new Substring(expression(ctx.str), expression(ctx.pos))
    }
  }

  /**
   * Create a Trim expression.
   */
  override def visitTrim(ctx: TrimContext): Expression = withOrigin(ctx) {
    val srcStr = expression(ctx.srcStr)
    val trimStr = Option(ctx.trimStr).map(expression)
    Option(ctx.trimOption).map(_.getType).getOrElse(SqlBaseParser.BOTH) match {
      case SqlBaseParser.BOTH =>
        StringTrim(srcStr, trimStr)
      case SqlBaseParser.LEADING =>
        StringTrimLeft(srcStr, trimStr)
      case SqlBaseParser.TRAILING =>
        StringTrimRight(srcStr, trimStr)
      case other =>
        throw QueryParsingErrors.trimOptionUnsupportedError(other, ctx)
    }
  }

  /**
   * Create a Overlay expression.
   */
  override def visitOverlay(ctx: OverlayContext): Expression = withOrigin(ctx) {
    val overlay = ctx.overlayExpression
    val input = expression(overlay.input)
    val replace = expression(overlay.replace)
    val position = expression(overlay.position)
    val lengthOpt = Option(overlay.length).map(expression)
    lengthOpt match {
      case Some(length) => Overlay(input, replace, position, length)
      case None => new Overlay(input, replace, position)
    }
  }

  /**
   * Resolve a `jsonValueBehavior` clause (`NULL` / `ERROR` / `DEFAULT <expr>`) into a
   * [[JsonValueBehavior]] and, for the `DEFAULT` case, its expression.
   */
  private def buildJsonValueBehavior(
      ctx: JsonValueBehaviorContext): (JsonValueBehavior, Option[Expression]) = ctx match {
    case _: JsonValueBehaviorNullContext => (JsonValueBehavior.Null, None)
    case _: JsonValueBehaviorErrorContext => (JsonValueBehavior.Error, None)
    case d: JsonValueBehaviorDefaultContext =>
      (JsonValueBehavior.Default, Some(expression(d.defaultExpr)))
  }

  // Whether `ctx` is a lexical value of an enclosing JSON constructor (a JSON_ARRAY element or a
  // JSON_OBJECT value). A clause-free call there still routes, but as a routed wrapper, so the
  // parent stays a JSON constructor that decides the splice once this call's owner is known. A
  // JSON_OBJECT key is excluded: keys are never spliced, so a call there is a plain function call.
  // Transparent wrappers (parentheses, a postfix COLLATE, a bare predicate) are walked through.
  private def isDirectJsonConstructorArgument(ctx: RuleContext): Boolean = {
    @scala.annotation.tailrec
    def loop(prev: RuleContext, parent: RuleContext): Boolean = parent match {
      case null => false
      case _: JsonArrayValueContext => true
      case m: JsonObjectMemberContext => prev eq m.valueExpr
      case m: JsonObjectCommaMemberContext => prev eq m.valueExpr
      case _: ExpressionContext | _: ValueExpressionDefaultContext |
          _: ParenthesizedExpressionContext | _: CollateContext =>
        loop(parent, parent.getParent)
      case p: PredicatedContext if p.predicate() == null =>
        loop(parent, parent.getParent)
      case _ => false
    }
    loop(ctx, ctx.getParent)
  }

  /**
   * Create a [[JsonValue]] expression for the SQL:2016 `JSON_VALUE` scalar function. The `ON EMPTY`
   * / `ON ERROR` clauses default to `NULL` when absent, per the standard.
   */
  override def visitJsonValue(ctx: JsonValueContext): Expression = withOrigin(ctx) {
    val jsonExpr = expression(ctx.jsonExpr)
    val path = string(visitStringLit(ctx.path))
    if (ctx.returning == null && ctx.emptyBehavior == null && ctx.errorBehavior == null) {
      UnresolvedFunction("json_value", Seq(jsonExpr, Literal(path)), isDistinct = false)
    } else {
      // Default RETURNING type is STRING. Normalize CHAR/VARCHAR to STRING for the cast, as the
      // value is produced by a `Cast` to the declared type (a raw CHAR/VARCHAR target has no
      // encoder).
      val returning = Option(ctx.returning)
        .map(dt => CharVarcharUtils.replaceCharVarcharWithStringForCast(typedVisit[DataType](dt)))
        .getOrElse(StringType)
      val (onEmpty, emptyDefault) = Option(ctx.emptyBehavior)
        .map(buildJsonValueBehavior).getOrElse((JsonValueBehavior.Null, None))
      val (onError, errorDefault) = Option(ctx.errorBehavior)
        .map(buildJsonValueBehavior).getOrElse((JsonValueBehavior.Null, None))
      JsonValue(jsonExpr, path, returning, onEmpty, onError, emptyDefault, errorDefault)
    }
  }

  /**
   * Create a [[JsonExists]] expression for the SQL:2016 `JSON_EXISTS` predicate. The `ON ERROR`
   * clause defaults to `FALSE` when absent, per the standard.
   */
  override def visitJsonExists(ctx: JsonExistsContext): Expression = withOrigin(ctx) {
    val jsonExpr = expression(ctx.jsonExpr)
    val path = string(visitStringLit(ctx.path))
    if (ctx.errorBehavior == null) {
      UnresolvedFunction("json_exists", Seq(jsonExpr, Literal(path)), isDistinct = false)
    } else {
      val onError = Option(ctx.errorBehavior).map { b =>
        if (b.TRUE != null) JsonExistsBehavior.True
        else if (b.FALSE != null) JsonExistsBehavior.False
        else if (b.UNKNOWN != null) JsonExistsBehavior.Unknown
        else JsonExistsBehavior.Error
      }.getOrElse(JsonExistsBehavior.False)
      JsonExists(jsonExpr, path, onError)
    }
  }

  /**
   * Resolve a `jsonQueryBehavior` clause (`NULL` / `ERROR` / `EMPTY ARRAY` / `EMPTY OBJECT`) into a
   * [[JsonQueryBehavior]].
   */
  private def buildJsonQueryBehavior(ctx: JsonQueryBehaviorContext): JsonQueryBehavior = ctx match {
    case _: JsonQueryBehaviorNullContext => JsonQueryBehavior.Null
    case _: JsonQueryBehaviorErrorContext => JsonQueryBehavior.Error
    case _: JsonQueryBehaviorEmptyArrayContext => JsonQueryBehavior.EmptyArray
    case _: JsonQueryBehaviorEmptyObjectContext => JsonQueryBehavior.EmptyObject
  }

  /**
   * Create a [[JsonQuery]] expression for the SQL:2016 `JSON_QUERY` function. The array wrapper
   * defaults to `WITHOUT ARRAY WRAPPER`, quotes to `KEEP QUOTES`, and both `ON EMPTY` / `ON ERROR`
   * to `NULL`, per the standard. `OMIT QUOTES` cannot be combined with an array wrapper.
   */
  override def visitJsonQuery(ctx: JsonQueryContext): Expression = withOrigin(ctx) {
    val jsonExpr = expression(ctx.jsonExpr)
    val path = string(visitStringLit(ctx.path))
    if (ctx.returning == null && ctx.wrapper == null && ctx.quotes == null &&
        ctx.emptyBehavior == null && ctx.errorBehavior == null) {
      if (isDirectJsonConstructorArgument(ctx)) {
        UnresolvedRoutedJsonQuery(jsonExpr, path)
      } else {
        UnresolvedFunction("json_query", Seq(jsonExpr, Literal(path)), isDistinct = false)
      }
    } else {
      // Default RETURNING is STRING. JSON_QUERY returns the fragment verbatim (no length-enforcing
      // cast), so a CHAR/VARCHAR RETURNING is normalized to STRING: the result type must not
      // advertise a length it cannot enforce. CharVarcharUtils is unusable here -- it honors
      // spark.sql.preserveCharVarcharTypeInfo and would keep the VARCHAR(n) length. A non-string
      // RETURNING is left intact for checkInputDataTypes to reject.
      val returning = Option(ctx.returning).map(typedVisit[DataType]).map {
        case c: CharType => c.toStringType
        case v: VarcharType => v.toStringType
        case other => other
      }.getOrElse(StringType)
      val wrapper = Option(ctx.wrapper).map {
        case _: JsonQueryWrapperWithoutContext => JsonQueryWrapper.Without
        case w: JsonQueryWrapperWithContext =>
          if (w.wrapperType != null && w.wrapperType.getType == SqlBaseParser.CONDITIONAL) {
            JsonQueryWrapper.Conditional
          } else {
            JsonQueryWrapper.Unconditional
          }
      }.getOrElse(JsonQueryWrapper.Without)
      val quotes = Option(ctx.quotes).map {
        case _: JsonQueryQuotesKeepContext => JsonQueryQuotes.Keep
        case _: JsonQueryQuotesOmitContext => JsonQueryQuotes.Omit
      }.getOrElse(JsonQueryQuotes.Keep)
      // The OMIT QUOTES + array-wrapper invariant is enforced in JsonQuery.checkInputDataTypes so
      // it holds for directly-constructed expressions too, not only this parser path.
      val onEmpty =
        Option(ctx.emptyBehavior).map(buildJsonQueryBehavior).getOrElse(JsonQueryBehavior.Null)
      val onError =
        Option(ctx.errorBehavior).map(buildJsonQueryBehavior).getOrElse(JsonQueryBehavior.Null)
      JsonQuery(jsonExpr, path, returning, wrapper, quotes, onEmpty, onError)
    }
  }

  /**
   * Resolve a `jsonConstructorNullBehavior` clause (`NULL` / `ABSENT`) into a
   * [[JsonConstructorNullBehavior]].
   */
  private def buildJsonConstructorNullBehavior(
      ctx: JsonConstructorNullBehaviorContext): JsonConstructorNullBehavior =
    ctx match {
      case _: JsonConstructorNullBehaviorNullContext =>
        JsonConstructorNullBehavior.Null
      case _: JsonConstructorNullBehaviorAbsentContext =>
        JsonConstructorNullBehavior.Absent
    }

  /**
   * Create a [[JsonArray]] expression for the SQL:2016 `JSON_ARRAY` constructor function.
   * The `ON NULL` clause defaults to `ABSENT ON NULL` (drops NULL elements), and RETURNING
   * defaults to STRING.
   */
  override def visitJsonArray(ctx: JsonArrayContext): Expression = withOrigin(ctx) {
    val arrayValues = ctx.values.asScala.map(v => expression(v.value)).toSeq
    // A clause-free call (no RETURNING, no ON NULL, no explicit FORMAT JSON) routes through
    // function resolution, so a routine can shadow it.
    val clauseFree = ctx.returning == null && ctx.nullBehavior == null &&
      !ctx.values.asScala.exists(_.FORMAT() != null)
    if (clauseFree && !arrayValues.exists(ImplicitlyFormattedAsJson.isImplicitlyJson) &&
        !isDirectJsonConstructorArgument(ctx)) {
      UnresolvedFunction("json_array", arrayValues, isDistinct = false)
    } else if (clauseFree) {
      // A nested JSON producer argument, or a call that is itself a constructor's value: the call
      // still routes, but the wrapper keeps the splice flags for the built-in.
      UnresolvedRoutedJsonArray(
        arrayValues, arrayValues.map(ImplicitlyFormattedAsJson.isLexicallySpliced))
    } else {
      // The parser's FORMAT JSON flags; analysis can still add a splice for a resolved
      // qualified or routed constructor (see [[StockJsonConstructor]]):
      //  - `formatJson`: splice the value -- an explicit `FORMAT JSON` or a nested constructor.
      //  - `needsValidation`: validate the text at eval -- an explicit `FORMAT JSON` on a value
      //    that is not a constructor.
      val formatArgs = ctx.values.asScala.zip(arrayValues).map { case (v, expr) =>
        val explicit = v.FORMAT() != null
        val implicitlyJson = ImplicitlyFormattedAsJson.isLexicallySpliced(expr)
        (explicit || implicitlyJson, explicit && !implicitlyJson)
      }.toSeq
      val formatJson = formatArgs.map(_._1)
      val needsValidation = formatArgs.map(_._2)
      // Default RETURNING type is STRING; the result is JSON text. A CHAR/VARCHAR RETURNING is
      // normalized to STRING unconditionally: JSON_ARRAY serializes the fragment itself and never
      // advertises a CHAR/VARCHAR length it does not enforce. The CharVarcharUtils helpers cannot
      // be used here -- they honor spark.sql.preserveCharVarcharTypeInfo and would leave a
      // VARCHAR(n) length in the output type when that flag is set. A non-string RETURNING is left
      // intact for checkInputDataTypes to fail.
      val returning = Option(ctx.returning).map(typedVisit[DataType]).map {
        case c: CharType => c.toStringType
        case v: VarcharType => v.toStringType
        case other => other
      }.getOrElse(StringType)
      // Default ON NULL behavior is ABSENT ON NULL (drop NULL elements).
      val nullBehavior = Option(ctx.nullBehavior)
        .map(buildJsonConstructorNullBehavior)
        .getOrElse(JsonConstructorNullBehavior.Absent)
      UnresolvedJsonArray(arrayValues, formatJson, needsValidation, nullBehavior, returning)
    }
  }

  /**
   * Create a [[JsonObjectExpr]] expression for the SQL:2016 `JSON_OBJECT` constructor function.
   * The `ON NULL` clause defaults to `NULL` when absent, per the standard.
   */
  override def visitJsonObject(ctx: JsonObjectContext): Expression = withOrigin(ctx) {
    val body = ctx.jsonObjectConstructor()
    // Parse key-value pairs, tagging each value's explicit `FORMAT JSON` flag. The standard
    // `key VALUE value` / `key : value` forms and the compatibility `key, value` form are separate
    // grammar alternatives, so only one list is populated for a single constructor. Only the
    // standard forms carry `FORMAT JSON`; the comma form never does.
    val standardMembers = body.jsonObjectMember().asScala.map { memberCtx =>
      val keyCtx = Option(memberCtx.keyExpr).getOrElse(memberCtx.colonKey.keyExpr)
      (expression(keyCtx), expression(memberCtx.valueExpr), memberCtx.FORMAT() != null)
    }.toSeq
    val taggedMembers = if (standardMembers.nonEmpty) {
      standardMembers
    } else {
      body.jsonObjectCommaMember().asScala.map { memberCtx =>
        (expression(memberCtx.keyExpr), expression(memberCtx.valueExpr), false)
      }.toSeq
    }
    val members = taggedMembers.map { case (k, v, _) => (k, v) }
    // The parser's splice flags; analysis can still add a splice for a resolved qualified or
    // routed producer (see [[StockJsonConstructor]]):
    //  - `rawJson`: spliced raw as already-JSON text -- an explicit `FORMAT JSON`, or a lexically
    //    nested built-in-owned JSON constructor (seen through a pass-through `COLLATE` but not a
    //    `CAST(... AS STRING)`, which cancels splicing). A routed one is decided after resolution.
    //  - `needsValidation`: raw text is arbitrary user input to JSON-validate at eval -- only an
    //    explicit `FORMAT JSON` on a non-constructor; a nested constructor is trusted.
    val formatArgs = taggedMembers.map { case (_, v, explicit) =>
      val implicitlyJson = ImplicitlyFormattedAsJson.isLexicallySpliced(v)
      (explicit || implicitlyJson, explicit && !implicitlyJson)
    }
    val rawJson = formatArgs.map(_._1)
    val needsValidation = formatArgs.map(_._2)
    // As in JSON_ARRAY, a clause-free call routes so a routine can shadow it, in every spelling
    // (comma, VALUE, colon). A call with a nested producer, or one that is itself a constructor's
    // value, keeps its splice flags in a wrapper.
    // Explicit FORMAT JSON stays with the built-in, since its validation flag cannot be passed as
    // an ordinary argument.
    val hasExplicitFormatJson = taggedMembers.exists(_._3)
    val routeThroughResolution =
      body.returning == null && body.nullBehavior == null && !hasExplicitFormatJson
    val mayHoldJsonProducer =
      members.exists { case (_, v) => ImplicitlyFormattedAsJson.isImplicitlyJson(v) }
    if (routeThroughResolution && !mayHoldJsonProducer && !isDirectJsonConstructorArgument(ctx)) {
      UnresolvedFunction("json_object", members.flatMap { case (k, v) => Seq(k, v) },
        isDistinct = false)
    } else if (routeThroughResolution) {
      UnresolvedRoutedJsonObject(members, rawJson)
    } else {
      // Default RETURNING is STRING (the result is JSON text). A CHAR/VARCHAR RETURNING is
      // normalized to STRING: JSON_OBJECT serializes the fragment itself and never advertises a
      // length it does not enforce (CharVarcharUtils honors preserveCharVarcharTypeInfo, so it
      // cannot be used). A non-string RETURNING is left for checkInputDataTypes to reject.
      val returning = Option(body.returning).map(typedVisit[DataType]).map {
        case c: CharType => c.toStringType
        case v: VarcharType => v.toStringType
        case other => other
      }.getOrElse(StringType)
      // JSON_OBJECT defaults to NULL ON NULL per the standard (emits keys with null values).
      val nullBehavior = Option(body.nullBehavior)
        .map(buildJsonConstructorNullBehavior).getOrElse(JsonConstructorNullBehavior.Null)
      UnresolvedJsonObject(members, rawJson, needsValidation, nullBehavior, returning)
    }
  }

  /**
   * Create a (windowed) Function expression.
   */
  override def visitFunctionCall(ctx: FunctionCallContext): Expression = withOrigin(ctx) {
    // Create the function call.
    val name = ctx.functionName.getText
    val isDistinct = Option(ctx.setQuantifier()).exists(_.DISTINCT != null)
    // Call `toSeq`, otherwise `ctx.argument.asScala.map(expression)` is `Buffer` in Scala 2.13
    val arguments = ctx.argument.asScala.map { e =>
      extractNamedArgument(e, name)
    }.toSeq match {
      case Seq(UnresolvedStar(None))
        if name.toLowerCase(Locale.ROOT) == "count" && !isDistinct =>
        // Transform COUNT(*) into COUNT(1).
        Seq(Literal(1))
      case expressions =>
        expressions
    }
    // ORDER BY in the argument list, as in array_agg(x ORDER BY y), is a shorthand for
    // WITHIN GROUP (ORDER BY ...).
    val argumentOrder = Option(ctx.functionArgumentOrder)
    val isOrderingInArguments = argumentOrder.isDefined
    if (isOrderingInArguments && !ctx.sortItem.isEmpty) {
      throw QueryParsingErrors.orderByInArgumentsAndWithinGroupError(name, ctx)
    }
    val order = argumentOrder.map(_.sortItem).getOrElse(ctx.sortItem)
      .asScala.map(visitSortItem)
    val filter = Option(ctx.where).map(expression(_))
    val ignoreNulls =
      Option(ctx.nullsOption).map(_.getType == SqlBaseParser.IGNORE)

    // Is this an IDENTIFIER clause instead of a function call? The legacy setting ignores a
    // WITHIN GROUP clause here.
    if (ctx.functionName.identFunc != null &&
      arguments.length == 1 && // One argument
      (order.isEmpty || // No ORDER BY, in the arguments or in WITHIN GROUP
        (!isOrderingInArguments &&
          conf.getConf(SQLConf.LEGACY_IDENTIFIER_CLAUSE_IGNORE_WITHIN_GROUP))) &&
      ctx.setQuantifier == null && // No other clause
      ctx.where == null &&
      ctx.nullsOption == null &&
      ctx.windowSpec == null) {
      new ExpressionWithUnresolvedIdentifier(arguments.head, UnresolvedAttribute(_))
    } else {
      // It's a function call
      val funcCtx = ctx.functionName
      val func: Expression = withFuncIdentClause(
        funcCtx,
        arguments ++ filter ++ order.toSeq,
        (ident, otherExprs) => {
          val orderings = otherExprs.takeRight(order.size).asInstanceOf[Seq[SortOrder]]
          val args = otherExprs.take(arguments.length)
          val filterExpr = if (filter.isDefined) {
            Some(otherExprs(args.length))
          } else {
            None
          }
          UnresolvedFunction(ident, args, isDistinct, filterExpr, ignoreNulls, orderings,
            isOrderingInArguments = isOrderingInArguments)
        }
      )

      // Check if the function is evaluated in a windowed context.
      ctx.windowSpec match {
        case spec: WindowRefContext =>
          UnresolvedWindowExpression(func, visitWindowRef(spec))
        case spec: WindowDefContext =>
          WindowExpression(func, visitWindowDef(spec))
        case _ => func
      }
    }
  }

  /**
   * Create a function database (optional) and name pair.
   */
  protected def visitFunctionName(ctx: QualifiedNameContext): FunctionIdentifier = {
    visitFunctionName(ctx, ctx.identifier().asScala.map(_.getText).toSeq)
  }

  /**
   * Create a function database (optional) and name pair.
   */
  private def visitFunctionName(ctx: ParserRuleContext, texts: Seq[String]): FunctionIdentifier = {
    texts match {
      case Seq(db, fn) => FunctionIdentifier(fn, Option(db))
      case Seq(fn) => FunctionIdentifier(fn, None)
      case other =>
        throw QueryParsingErrors.functionNameUnsupportedError(texts.mkString("."), ctx)
    }
  }

  protected def getFunctionMultiparts(ctx: FunctionNameContext): Seq[String] = {
    if (ctx.qualifiedName != null) {
      ctx.qualifiedName().identifier().asScala.map(_.getText).toSeq
    } else {
      Seq(ctx.getText)
    }
  }

  /**
   * Create an [[LambdaFunction]].
   */
  override def visitLambda(ctx: LambdaContext): Expression = withOrigin(ctx) {
    val arguments = ctx.identifier().asScala.map { name =>
      UnresolvedNamedLambdaVariable(UnresolvedAttribute.quoted(getIdentifierText(name)).nameParts)
    }
    val function = expression(ctx.expression).transformUp {
      case a: UnresolvedAttribute => UnresolvedNamedLambdaVariable(a.nameParts)
    }
    LambdaFunction(function, arguments.toSeq)
  }

  /**
   * Create a reference to a window frame, i.e. [[WindowSpecReference]].
   */
  override def visitWindowRef(ctx: WindowRefContext): WindowSpecReference = withOrigin(ctx) {
    // Use getIdentifierText to handle both regular identifiers and IDENTIFIER('literal')
    WindowSpecReference(getIdentifierText(ctx.name))
  }

  /**
   * Create a window definition, i.e. [[WindowSpecDefinition]].
   */
  override def visitWindowDef(ctx: WindowDefContext): WindowSpecDefinition = withOrigin(ctx) {
    // CLUSTER BY ... | PARTITION BY ... ORDER BY ...
    val partition = ctx.partition.asScala.map(expression)
    val order = ctx.sortItem.asScala.map(visitSortItem)

    // RANGE/ROWS BETWEEN ...
    val frameSpecOption = Option(ctx.windowFrame).map { frame =>
      val frameType = frame.frameType.getType match {
        case SqlBaseParser.RANGE => RangeFrame
        case SqlBaseParser.ROWS => RowFrame
      }

      SpecifiedWindowFrame(
        frameType,
        visitFrameBound(frame.start),
        Option(frame.end).map(visitFrameBound).getOrElse(CurrentRow))
    }

    WindowSpecDefinition(
      partition.toSeq,
      order.toSeq,
      frameSpecOption.getOrElse(UnspecifiedFrame))
  }

  /**
   * Create or resolve a frame boundary expressions.
   */
  override def visitFrameBound(ctx: FrameBoundContext): Expression = withOrigin(ctx) {
    def value: Expression = {
      val e = expression(ctx.expression)
      if (!(e.resolved && e.foldable || e.isInstanceOf[Parameter])) {
        throw QueryParsingErrors.invalidWindowFrameBoundError(ctx)
      }
      e
    }

    ctx.boundType.getType match {
      case SqlBaseParser.PRECEDING if ctx.UNBOUNDED != null =>
        UnboundedPreceding
      case SqlBaseParser.PRECEDING =>
        UnaryMinus(value)
      case SqlBaseParser.CURRENT =>
        CurrentRow
      case SqlBaseParser.FOLLOWING if ctx.UNBOUNDED != null =>
        UnboundedFollowing
      case SqlBaseParser.FOLLOWING =>
        value
    }
  }

  /**
   * Create a [[CreateStruct]] expression.
   */
  override def visitRowConstructor(ctx: RowConstructorContext): Expression = withOrigin(ctx) {
    CreateStruct(ctx.namedExpression().asScala.map(expression).toSeq)
  }

  /**
   * Create a [[ScalarSubquery]] expression.
   */
  override def visitSubqueryExpression(
      ctx: SubqueryExpressionContext): Expression = withOrigin(ctx) {
    ScalarSubquery(plan(ctx.query))
  }

  /**
   * Create a value based [[CaseWhen]] expression. This has the following SQL form:
   * {{{
   *   CASE [expression]
   *    WHEN [value] THEN [expression]
   *    ...
   *    ELSE [expression]
   *   END
   * }}}
   */
  override def visitSimpleCase(ctx: SimpleCaseContext): Expression = withOrigin(ctx) {
    val e = expression(ctx.value)
    CaseWhen.markSimpleCaseOperand(e)
    val branches = ctx.whenClause.asScala.map { wCtx =>
      (EqualTo(e, expression(wCtx.condition)), expression(wCtx.result))
    }
    CaseWhen(branches.toSeq, Option(ctx.elseExpression).map(expression))
  }

  /**
   * Create a condition based [[CaseWhen]] expression. This has the following SQL syntax:
   * {{{
   *   CASE
   *    WHEN [predicate] THEN [expression]
   *    ...
   *    ELSE [expression]
   *   END
   * }}}
   *
   * @param ctx the parse tree
   *    */
  override def visitSearchedCase(ctx: SearchedCaseContext): Expression = withOrigin(ctx) {
    val branches = ctx.whenClause.asScala.map { wCtx =>
      (expression(wCtx.condition), expression(wCtx.result))
    }
    CaseWhen(branches.toSeq, Option(ctx.elseExpression).map(expression))
  }

  /**
   * Currently only regex in expressions of SELECT statements are supported; in other
   * places, e.g., where `(a)?+.+` = 2, regex are not meaningful.
   */
  private def canApplyRegex(ctx: ParserRuleContext): Boolean = withOrigin(ctx) {
    var parent = ctx.getParent
    while (parent != null) {
      if (parent.isInstanceOf[NamedExpressionContext]) return true
      parent = parent.getParent
    }
    return false
  }

  /**
   * Returns whether the pattern is a regex expression (instead of a normal
   * string). Normal string is a string with all alphabets/digits and "_".
   */
  private def isRegex(pattern: String): Boolean = {
    pattern.exists(p => !Character.isLetterOrDigit(p) && p != '_')
  }

  /**
   * Create a dereference expression. The return type depends on the type of the parent.
   * If the parent is an [[UnresolvedAttribute]], it can be a [[UnresolvedAttribute]] or
   * a [[UnresolvedRegex]] for regex quoted in ``; if the parent is some other expression,
   * it can be [[UnresolvedExtractValue]].
   */
  override def visitDereference(ctx: DereferenceContext): Expression = withOrigin(ctx) {
    val optionalMarker = ctx.optionalMarker
    // Use getIdentifierText to handle both regular identifiers and IDENTIFIER('literal')
    val attr = getIdentifierText(ctx.fieldName)
    expression(ctx.base) match {
      case unresolved_attr @ UnresolvedAttribute(nameParts) =>
        // For regex check, we need the original text before identifier-lite resolution
        ctx.fieldName.getStart.getText match {
          case escapedIdentifier(columnNameRegex)
            if conf.supportQuotedRegexColumnName &&
              isRegex(columnNameRegex) && canApplyRegex(ctx) =>
            firstOptionalMarker(ctx).foreach { marker =>
              throw QueryParsingErrors.unexpectedOptionalReferenceMarkerError(ctx, marker)
            }
            UnresolvedRegex(columnNameRegex, Some(unresolved_attr.name),
              conf.caseSensitiveAnalysis)
          case _ =>
            val dereference = UnresolvedAttribute(nameParts :+ attr)
            OptionalReferences.markNamePartsOptional(
              dereference, OptionalReferences.optionalNamePartIndices(unresolved_attr))
            withOptionalNamePart(dereference, nameParts.length, optionalMarker, ctx)
        }
      case e =>
        val extractValue = UnresolvedExtractValue(e, Literal(attr))
        if (optionalMarker != null) {
          OptionalReferenceValidation.validate(ctx)
          OptionalReferences.markOptional(extractValue)
        }
        extractValue
    }
  }

  /**
   * Create a [[SemiStructuredExtract]] expression.
   */
  override def visitSemiStructuredExtract(
      ctx: SemiStructuredExtractContext): Expression = withOrigin(ctx) {
    val field = ctx.path.getText
    // When `field` starts with a bracket, do not add a `.` as the bracket already implies nesting
    // Also the bracket will imply case sensitive field extraction.
    val path = if (field.startsWith("[")) "$" + field else s"$$.$field"
    val legacyPathBackslashAsLiteral =
      conf.getConf(SQLConf.LEGACY_VARIANT_PATH_BACKSLASH_AS_LITERAL)
    val parsedPath = VariantPathParser.parse(path, legacyPathBackslashAsLiteral)
    if (parsedPath.isEmpty) {
      throw new ParseException(
        errorClass = "PARSE_SYNTAX_ERROR",
        messageParameters = Map("error" -> s"'$field'", "hint" -> ""),
        ctx = ctx)
    }
    // Before Spark 4.4, colon paths were named by the JSON path parser, which read a bracket key
    // `'*'` as a wildcard and skipped the whitespace before a key, so the legacy mode still names
    // the column after the last other key, without its leading whitespace.
    val potentialAlias = parsedPath.get.collect {
      case ObjectExtraction(name) if !(legacyPathBackslashAsLiteral && name == "*") =>
        if (legacyPathBackslashAsLiteral) name.replaceFirst("^\\s+", "") else name
    }.lastOption
    val node = SemiStructuredExtract(expression(ctx.col), path, legacyPathBackslashAsLiteral)
    potentialAlias.map { colName => Alias(node, colName)() }.getOrElse(node)
  }

  /**
   * Create an [[UnresolvedAttribute]] expression or a [[UnresolvedRegex]] if it is a regex
   * quoted in ``
   */
  override def visitColumnReference(ctx: ColumnReferenceContext): Expression = withOrigin(ctx) {
    // For regex check, we need the original text before identifier-lite resolution
    ctx.getStart.getText match {
      case escapedIdentifier(columnNameRegex)
        if conf.supportQuotedRegexColumnName &&
          isRegex(columnNameRegex) && canApplyRegex(ctx) =>
        firstOptionalMarker(ctx).foreach { marker =>
          throw QueryParsingErrors.unexpectedOptionalReferenceMarkerError(ctx, marker)
        }
        UnresolvedRegex(columnNameRegex, None, conf.caseSensitiveAnalysis)
      case _ =>
        // Use getIdentifierParts to handle IDENTIFIER('literal') correctly
        // This allows IDENTIFIER('t').c1 to work like t.c1
        val parts = getIdentifierParts(ctx.identifier)
        withOptionalNamePart(UnresolvedAttribute(parts), parts.length - 1, ctx.optionalMarker, ctx)
    }
  }

  /**
   * Create an [[ExpressionWithUnresolvedIdentifier]] for `IDENTIFIER(expression)?`, an optional
   * reference to the column that the expression names.
   */
  override def visitOptionalIdentifierClause(
      ctx: OptionalIdentifierClauseContext): Expression = withOrigin(ctx) {
    OptionalReferenceValidation.validate(ctx)
    val identifierExpr = withOrigin(ctx.expression) { expression(ctx.expression) }
    val identifierClause = new ExpressionWithUnresolvedIdentifier(
      identifierExpr,
      nameParts => {
        val attribute = UnresolvedAttribute(nameParts)
        OptionalReferences.markNamePartsOptional(attribute, Set(nameParts.length - 1))
        attribute
      })
    OptionalReferences.markOptional(identifierClause)
    identifierClause
  }

  /**
   * Returns the first `?` optional-reference marker of the multipart name `ctx`, if any. The name
   * can be written in parentheses, e.g. `(t?).c`, which `expression` looks through as well.
   */
  private def firstOptionalMarker(ctx: PrimaryExpressionContext): Option[Token] = ctx match {
    case columnReference: ColumnReferenceContext =>
      Option(columnReference.optionalMarker)
    case dereference: DereferenceContext =>
      firstOptionalMarker(dereference.base).orElse(Option(dereference.optionalMarker))
    case parenthesized: ParenthesizedExpressionContext =>
      parenthesized.expression.booleanExpression match {
        case predicated: PredicatedContext if predicated.predicate == null =>
          predicated.valueExpression match {
            case valueExpression: ValueExpressionDefaultContext =>
              firstOptionalMarker(valueExpression.primaryExpression)
            case _ => None
          }
        case _ => None
      }
    case _ =>
      None
  }

  /**
   * Marks the name part at `index` of the multipart name `expression` as optional if
   * `optionalMarker` is defined, after checking that the optional reference is allowed.
   */
  private def withOptionalNamePart[T <: Expression](
      expression: T,
      index: Int,
      optionalMarker: Token,
      ctx: ParserRuleContext): T = {
    if (optionalMarker != null) {
      OptionalReferenceValidation.validate(ctx)
      OptionalReferences.markNamePartsOptional(expression, Set(index))
    }
    expression
  }

  /**
   * Create an [[UnresolvedExtractValue]] expression, this is used for subscript access to an array.
   */
  override def visitSubscript(ctx: SubscriptContext): Expression = withOrigin(ctx) {
    UnresolvedExtractValue(expression(ctx.value), expression(ctx.index))
  }

  /**
   * Create an expression for an expression between parentheses. This is need because the ANTLR
   * visitor cannot automatically convert the nested context into an expression.
   */
  override def visitParenthesizedExpression(
     ctx: ParenthesizedExpressionContext): Expression = withOrigin(ctx) {
    expression(ctx.expression)
  }

  /**
   * Create a [[SortOrder]] expression.
   */
  override def visitSortItem(ctx: SortItemContext): SortOrder = withOrigin(ctx) {
    val direction = if (ctx.DESC != null) {
      Descending
    } else {
      Ascending
    }
    val nullOrdering = if (ctx.FIRST != null) {
      NullsFirst
    } else if (ctx.LAST != null) {
      NullsLast
    } else {
      direction.defaultNullOrdering
    }
    SortOrder(expression(ctx.expression), direction, nullOrdering, Seq.empty)
  }

  /**
   * Create a typed Literal expression. A typed literal has the following SQL syntax:
   * {{{
   *   [TYPE] '[VALUE]'
   * }}}
   */
  override def visitTypeConstructor(ctx: TypeConstructorContext): Literal = withOrigin(ctx) {
    // Type constructor uses a single string literal (no coalescing, no parameter markers)
    val value = string(visit(ctx.singleStringLitWithoutMarker).asInstanceOf[Token])
    val valueType = ctx.literalType.start.getType

    def toLiteral[T](f: UTF8String => Option[T], t: DataType): Literal = {
      f(UTF8String.fromString(value)).map(Literal(_, t)).getOrElse {
        throw QueryParsingErrors.cannotParseValueTypeError(ctx.literalType.getText, value, ctx)
      }
    }

    def constructTimestampLTZLiteral(value: String): Literal = {
      val zoneId = getZoneId(conf.sessionLocalTimeZone)
      val specialTs = convertSpecialTimestamp(value, zoneId).map(Literal(_, TimestampType))
      specialTs.getOrElse(toLiteral(stringToTimestamp(_, zoneId), TimestampType))
    }

    // ANSI SQL (ISO/IEC 9075-2, Subclause 5.3, Syntax Rule 27): the fractional-seconds precision
    // of a typed timestamp literal is the number of digits in its `<seconds fraction>`. When the
    // nanosecond preview is enabled and the literal carries 7-9 fractional digits, build a
    // nanosecond-capable literal with precision `p` equal to that digit count. Literals with <= 6
    // fractional digits keep the microsecond behavior; more than 9 digits is rejected.
    def constructTimestampNTZNanosLiteral(p: Int): Literal =
      toLiteral(stringToTimestampNTZNanos(_, p), TimestampNTZNanosType(p))

    def constructTimestampLTZNanosLiteral(p: Int): Literal = {
      val zoneId = getZoneId(conf.sessionLocalTimeZone)
      toLiteral(stringToTimestampLTZNanos(_, p, zoneId), TimestampLTZNanosType(p))
    }

    // Returns Some(literal) when the nanos preview flag is on and the literal has 7-9 fractional
    // digits; throws when there are more than 9; returns None (fall back to the micro path) when
    // the flag is off or there are <= 6 fractional digits.
    def nanosLiteralOpt(construct: Int => Literal): Option[Literal] = {
      if (!SQLConf.get.timestampNanosTypesEnabled) {
        None
      } else {
        val p = fractionalSecondsDigits(value)
        // With the flag off, >9 fractional digits silently truncate to microseconds via
        // the fall-through path. Strict validation is intentionally flag-gated.
        if (p > TimestampNTZNanosType.MAX_PRECISION) {
          throw QueryParsingErrors.timestampLiteralPrecisionExceedsMaxError(value, ctx)
        } else if (p >= TimestampNTZNanosType.MIN_PRECISION) {
          Some(construct(p))
        } else {
          None
        }
      }
    }

    valueType match {
      case DATE =>
        val zoneId = getZoneId(conf.sessionLocalTimeZone)
        val specialDate = convertSpecialDate(value, zoneId).map(Literal(_, DateType))
        specialDate.getOrElse(toLiteral(stringToDate, DateType))
      case TIME =>
        // ANSI SQL (ISO/IEC 9075-2, Subclause 5.3, Syntax Rule 26): the fractional-seconds
        // precision of a time literal is the number of digits in its seconds fraction. A literal
        // with 7-9 fractional digits becomes a nanosecond-precision literal; <= 6 digits keep the
        // default microsecond precision; more than 9 digits is rejected.
        val p = fractionalSecondsDigits(value)
        if (p > TimeType.MAX_PRECISION) {
          throw QueryParsingErrors.timeLiteralPrecisionExceedsMaxError(value, ctx)
        } else if (p > TimeType.MICROS_PRECISION) {
          toLiteral(stringToTime, TimeType(p))
        } else {
          toLiteral(stringToTime, TimeType())
        }
      case TIMESTAMP_NTZ =>
        nanosLiteralOpt(constructTimestampNTZNanosLiteral).getOrElse {
          convertSpecialTimestampNTZ(value, getZoneId(conf.sessionLocalTimeZone))
            .map(Literal(_, TimestampNTZType))
            .getOrElse(toLiteral(stringToTimestampWithoutTimeZone, TimestampNTZType))
        }
      case TIMESTAMP_LTZ =>
        nanosLiteralOpt(constructTimestampLTZNanosLiteral)
          .getOrElse(constructTimestampLTZLiteral(value))
      case TIMESTAMP =>
        SQLConf.get.timestampType match {
          case TimestampNTZType =>
            convertSpecialTimestampNTZ(value, getZoneId(conf.sessionLocalTimeZone))
              .map(Literal(_, TimestampNTZType))
              .getOrElse {
                val containsTimeZonePart =
                  DateTimeUtils.parseTimestampString(UTF8String.fromString(value))._2.isDefined
                // If the input string contains time zone part, return a timestamp with local time
                // zone literal.
                if (containsTimeZonePart) {
                  nanosLiteralOpt(constructTimestampLTZNanosLiteral)
                    .getOrElse(constructTimestampLTZLiteral(value))
                } else {
                  nanosLiteralOpt(constructTimestampNTZNanosLiteral)
                    .getOrElse(toLiteral(stringToTimestampWithoutTimeZone, TimestampNTZType))
                }
              }

          case TimestampType =>
            nanosLiteralOpt(constructTimestampLTZNanosLiteral)
              .getOrElse(constructTimestampLTZLiteral(value))
        }

      case INTERVAL =>
        val interval = try {
          IntervalUtils.stringToInterval(UTF8String.fromString(value))
        } catch {
          case e: IllegalArgumentException =>
            val ex = QueryParsingErrors.cannotParseValueTypeError(
              ctx.literalType.getText, value, ctx)
            ex.setStackTrace(e.getStackTrace)
            throw ex
        }
        if (!conf.legacyIntervalEnabled) {
          val units = value
            .split("\\s")
            .map(_.toLowerCase(Locale.ROOT).stripSuffix("s"))
            .filter(s => s != "interval" && s.matches("[a-z]+"))
          constructMultiUnitsIntervalLiteral(ctx, interval, units.toImmutableArraySeq, value)
        } else {
          Literal(interval, CalendarIntervalType)
        }
      case UUID if conf.isUuidTypeEnabled =>
        toLiteral(UuidUtils.parseOptional, UuidType)
      case BINARY_HEX =>
        try {
          Literal(Hex.unhex(value), BinaryType)
        } catch {
          case e: IllegalArgumentException =>
            val ex = QueryParsingErrors.cannotParseValueTypeError("X", value, ctx)
            ex.setStackTrace(e.getStackTrace)
            throw ex
        }
      case _ =>
        val supportedTypes =
          Seq("DATE", "TIMESTAMP_NTZ", "TIMESTAMP_LTZ", "TIMESTAMP", "INTERVAL", "X", "TIME")
        throw QueryParsingErrors.literalValueTypeUnsupportedError(
          unsupportedType = ctx.literalType.getText,
          supportedTypes = if (conf.isUuidTypeEnabled) supportedTypes :+ "UUID" else supportedTypes,
          ctx)
    }
  }

  /**
   * Create a NULL literal expression.
   */
  override def visitNullLiteral(ctx: NullLiteralContext): Literal = withOrigin(ctx) {
    Literal(null)
  }

  /**
   * Create a Boolean literal expression.
   */
  override def visitBooleanLiteral(ctx: BooleanLiteralContext): Literal = withOrigin(ctx) {
    if (ctx.getText.toBoolean) {
      Literal.TrueLiteral
    } else {
      Literal.FalseLiteral
    }
  }

  /**
   * Create an integral literal expression. The code selects the most narrow integral type
   * possible, either a BigDecimal, a Long or an Integer is returned.
   */
  override def visitIntegerLiteral(ctx: IntegerLiteralContext): Literal = withOrigin(ctx) {
    BigDecimal(ctx.getText) match {
      case v if v.isValidInt =>
        Literal(v.intValue)
      case v if v.isValidLong =>
        Literal(v.longValue)
      case v => Literal(v.underlying())
    }
  }

  /**
   * Create a decimal literal for a regular decimal number.
   */
  override def visitDecimalLiteral(ctx: DecimalLiteralContext): Literal = withOrigin(ctx) {
    Literal(BigDecimal(ctx.getText).underlying())
  }

  /**
   * Create a decimal literal for a regular decimal number or a scientific decimal number.
   */
  override def visitLegacyDecimalLiteral(
      ctx: LegacyDecimalLiteralContext): Literal = withOrigin(ctx) {
    Literal(BigDecimal(ctx.getText).underlying())
  }

  /**
   * Create a double literal for number with an exponent, e.g. 1E-30
   */
  override def visitExponentLiteral(ctx: ExponentLiteralContext): Literal = {
    numericLiteral(ctx, ctx.getText, /* exponent values don't have a suffix */
      Double.MinValue, Double.MaxValue, DoubleType.simpleString)(_.toDouble)
  }

  /** Create a numeric literal expression. */
  private def numericLiteral(
      ctx: NumberContext,
      rawStrippedQualifier: String,
      minValue: BigDecimal,
      maxValue: BigDecimal,
      typeName: String)(converter: String => Any): Literal = withOrigin(ctx) {
    try {
      val rawBigDecimal = BigDecimal(rawStrippedQualifier)
      if (rawBigDecimal < minValue || rawBigDecimal > maxValue) {
        throw QueryParsingErrors.invalidNumericLiteralRangeError(
          rawStrippedQualifier, minValue, maxValue, typeName, ctx)
      }
      Literal(converter(rawStrippedQualifier))
    } catch {
      case e: NumberFormatException =>
        throw new ParseException(
          errorClass = "_LEGACY_ERROR_TEMP_0060",
          messageParameters = Map("msg" -> e.getMessage),
          ctx)
    }
  }

  /**
   * Create a Byte Literal expression.
   */
  override def visitTinyIntLiteral(ctx: TinyIntLiteralContext): Literal = {
    val rawStrippedQualifier = ctx.getText.substring(0, ctx.getText.length - 1)
    numericLiteral(ctx, rawStrippedQualifier,
      Byte.MinValue, Byte.MaxValue, ByteType.simpleString)(_.toByte)
  }

  /**
   * Create a Short Literal expression.
   */
  override def visitSmallIntLiteral(ctx: SmallIntLiteralContext): Literal = {
    val rawStrippedQualifier = ctx.getText.substring(0, ctx.getText.length - 1)
    numericLiteral(ctx, rawStrippedQualifier,
      Short.MinValue, Short.MaxValue, ShortType.simpleString)(_.toShort)
  }

  /**
   * Create a Long Literal expression.
   */
  override def visitBigIntLiteral(ctx: BigIntLiteralContext): Literal = {
    val rawStrippedQualifier = ctx.getText.substring(0, ctx.getText.length - 1)
    numericLiteral(ctx, rawStrippedQualifier,
      Long.MinValue, Long.MaxValue, LongType.simpleString)(_.toLong)
  }

  /**
   * Create a Float Literal expression.
   */
  override def visitFloatLiteral(ctx: FloatLiteralContext): Literal = {
    val rawStrippedQualifier = ctx.getText.substring(0, ctx.getText.length - 1)
    numericLiteral(ctx, rawStrippedQualifier,
      Float.MinValue, Float.MaxValue, FloatType.simpleString)(_.toFloat)
  }

  /**
   * Create a Double Literal expression.
   */
  override def visitDoubleLiteral(ctx: DoubleLiteralContext): Literal = {
    val rawStrippedQualifier = ctx.getText.substring(0, ctx.getText.length - 1)
    numericLiteral(ctx, rawStrippedQualifier,
      Double.MinValue, Double.MaxValue, DoubleType.simpleString)(_.toDouble)
  }

  /**
   * Create a BigDecimal Literal expression.
   */
  override def visitBigDecimalLiteral(ctx: BigDecimalLiteralContext): Literal = {
    val raw = ctx.getText.substring(0, ctx.getText.length - 2)
    try {
      Literal(BigDecimal(raw).underlying())
    } catch {
      case e: SparkArithmeticException =>
        throw new ParseException(
          errorClass = e.getCondition,
          messageParameters = e.getMessageParameters.asScala.toMap,
          ctx)
    }
  }

  /**
   * Create a String literal expression.
   */
  override def visitStringLiteral(ctx: StringLiteralContext): Literal = withOrigin(ctx) {
    Literal.create(createString(ctx), StringType)
  }

  /**
   * Create a String from a dollar-quoted string literal (e.g., $$text$$).
   * This is used for code literals in features like metric views where the content
   * may contain special characters that would be difficult to escape in regular strings.
   */
  override def visitCodeLiteral(ctx: CodeLiteralContext): String = {
    assert(ctx != null)
    dollarQuotedString(ctx.DOLLAR_QUOTED_STRING_BODY())
  }

  /**
   * Create a String from a string literal context. This supports:
   *   - Consecutive string literals: `'hello' 'world'` becomes `'helloworld'`
   *   - R-strings (raw strings): `R'\n'` preserves the literal backslash
   *   - Parameter markers: `:param` or `?` can be mixed with literals
   *
   * Special characters can be escaped by using Hive/C-style escaping. The escape processing
   * behavior depends on SQL configuration:
   *   - `spark.sql.parser.escapedStringLiterals=true`: No escape processing
   *   - `spark.sql.legacy.consecutiveStringLiterals.enabled=true`: Ignore `""` and `''`
   *   - Default: Full escape processing (e.g., `\n` becomes newline)
   *
   * Each token is processed individually with the config-appropriate function,
   * then results are concatenated. This preserves R-string semantics when mixing raw and
   * regular strings.
   */
  private def createString(ctx: StringLiteralContext): String = {
    val tokens = visitStringLit(ctx.stringLit())
    if (tokens == null || tokens.isEmpty) {
      ""
    } else if (conf.escapedStringLiterals) {
      tokens.map(stringWithoutUnescape).mkString
    } else if (conf.getConf(LEGACY_CONSECUTIVE_STRING_LITERALS)) {
      tokens.map(stringIgnoreQuoteQuote).mkString
    } else {
      tokens.map(string).mkString
    }
  }

  /**
   * Create an [[UnresolvedRelation]] from an identifier reference and an options clause.
   */
  private def createUnresolvedRelation(
      ctx: IdentifierReferenceContext,
      optionsClause: Option[OptionsClauseContext] = None,
      writePrivileges: Set[TableWritePrivilege] = Set.empty): LogicalPlan = withOrigin(ctx) {
    val options = resolveOptions(optionsClause)
    withIdentClause(ctx, parts => {
      val relation = new UnresolvedRelation(parts, options, isStreaming = false)
      relation.requireWritePrivileges(writePrivileges)
    })
  }

  /**
   * Create an [[UnresolvedRelation]] from a multi-part identifier.
   */
  private def createUnresolvedRelation(
      ctx: ParserRuleContext,
      ident: Seq[String],
      optionsClause: Option[OptionsClauseContext],
      writePrivileges: Set[TableWritePrivilege],
      isStreaming: Boolean): UnresolvedRelation = withOrigin(ctx) {
    val options = resolveOptions(optionsClause)
    val relation = new UnresolvedRelation(ident, options, isStreaming)
    relation.requireWritePrivileges(writePrivileges)
  }

  private def resolveOptions(
      optionsClause: Option[OptionsClauseContext]): CaseInsensitiveStringMap = {
    optionsClause.map{ clause =>
      new CaseInsensitiveStringMap(visitPropertyKeyValues(clause.options).asJava)
    }.getOrElse(CaseInsensitiveStringMap.empty)
  }

  /**
   * Create an [[UnresolvedTable]] from an identifier reference.
   */
  protected def createUnresolvedTable(
      ctx: IdentifierReferenceContext,
      commandName: String,
      suggestAlternative: Boolean = false): LogicalPlan = withOrigin(ctx) {
    withIdentClause(ctx, UnresolvedTable(_, commandName, suggestAlternative))
  }

  /**
   * Create an [[UnresolvedView]] from a multi-part identifier.
   */
  private def createUnresolvedView(
      ctx: IdentifierReferenceContext,
      commandName: String,
      allowTemp: Boolean = true,
      suggestAlternative: Boolean = false): LogicalPlan = withOrigin(ctx) {
    withIdentClause(ctx, UnresolvedView(_, commandName, allowTemp, suggestAlternative))
  }

  /**
   * Create an [[UnresolvedTableOrView]] from a multi-part identifier.
   */
  protected def createUnresolvedTableOrView(
      ctx: IdentifierReferenceContext,
      commandName: String,
      allowTempView: Boolean = true,
      tableNotFoundSearchPathMode: UnresolvedTableOrViewSearchPathMode =
        UnresolvedTableOrViewSearchPathMode.Ddl): LogicalPlan = withOrigin(ctx) {
    withIdentClause(
      ctx,
      UnresolvedTableOrView(_, commandName, allowTempView, tableNotFoundSearchPathMode))
  }

  private def createUnresolvedTableOrView(
      ctx: ParserRuleContext,
      ident: Seq[String],
      commandName: String,
      allowTempView: Boolean): UnresolvedTableOrView = withOrigin(ctx) {
    UnresolvedTableOrView(ident, commandName, allowTempView)
  }

  /**
   * Create an [[UnresolvedFunctionName]] from a multi-part identifier with proper origin.
   */
  private def createUnresolvedFunctionName(
      ctx: ParserRuleContext,
      ident: Seq[String],
      commandName: String): UnresolvedFunctionName = withOrigin(ctx) {
    UnresolvedFunctionName(ident, commandName)
  }

  /**
   * Create an [[UnresolvedIdentifier]] from a multi-part identifier with proper origin.
   */
  protected def createUnresolvedIdentifier(
      ctx: ParserRuleContext,
      ident: Seq[String]): UnresolvedIdentifier = withOrigin(ctx) {
    UnresolvedIdentifier(ident)
  }

  /**
   * Construct an [[Literal]] from [[CalendarInterval]] and
   * units represented as a [[Seq]] of [[String]].
   * `intervalString` is the interval text without the INTERVAL keyword, used in errors.
   */
  private def constructMultiUnitsIntervalLiteral(
      ctx: ParserRuleContext,
      calendarInterval: CalendarInterval,
      units: Seq[String],
      intervalString: => String): Literal = {
    val yearMonthFields = mutable.Set.empty[Byte]
    val dayTimeFields = mutable.Set.empty[Byte]
    for (unit <- units) {
      if (YearMonthIntervalType.stringToField.contains(unit)) {
        yearMonthFields += YearMonthIntervalType.stringToField(unit)
      } else if (DayTimeIntervalType.stringToField.contains(unit)) {
        dayTimeFields += DayTimeIntervalType.stringToField(unit)
      } else if (unit == "week") {
        dayTimeFields += DayTimeIntervalType.DAY
      } else {
        assert(unit == "millisecond" || unit == "microsecond")
        dayTimeFields += DayTimeIntervalType.SECOND
      }
    }
    if (yearMonthFields.nonEmpty) {
      if (dayTimeFields.nonEmpty) {
        throw QueryParsingErrors.mixedIntervalUnitsError(intervalString, ctx)
      }
      Literal(
        calendarInterval.months,
        YearMonthIntervalType(yearMonthFields.min, yearMonthFields.max)
      )
    } else {
      Literal(
        IntervalUtils.getDuration(calendarInterval, TimeUnit.MICROSECONDS),
        DayTimeIntervalType(dayTimeFields.min, dayTimeFields.max))
    }
  }

  /**
   * Create a [[CalendarInterval]] or ANSI interval literal expression.
   * Two syntaxes are supported:
   * - multiple unit value pairs, for instance: interval 2 months 2 days.
   * - from-to unit, for instance: interval '1-2' year to month.
   */
  override def visitInterval(ctx: IntervalContext): Literal = withOrigin(ctx) {
    val calendarInterval = parseIntervalLiteral(ctx)
    if (ctx.errorCapturingUnitToUnitInterval != null && !conf.legacyIntervalEnabled) {
      // Check the `to` unit to distinguish year-month and day-time intervals because
      // `CalendarInterval` doesn't have enough info. For instance, new CalendarInterval(0, 0, 0)
      // can be derived from INTERVAL '0-0' YEAR TO MONTH as well as from
      // INTERVAL '0 00:00:00' DAY TO SECOND.
      val fromUnit =
        ctx.errorCapturingUnitToUnitInterval.body.from.getText.toLowerCase(Locale.ROOT)
      val toUnit = ctx.errorCapturingUnitToUnitInterval.body.to.getText.toLowerCase(Locale.ROOT)
      if (toUnit == "month") {
        assert(calendarInterval.days == 0 && calendarInterval.microseconds == 0)
        val start = YearMonthIntervalType.stringToField(fromUnit)
        Literal(calendarInterval.months, YearMonthIntervalType(start, YearMonthIntervalType.MONTH))
      } else {
        assert(calendarInterval.months == 0)
        val micros = IntervalUtils.getDuration(calendarInterval, TimeUnit.MICROSECONDS)
        val start = DayTimeIntervalType.stringToField(fromUnit)
        val end = DayTimeIntervalType.stringToField(toUnit)
        Literal(micros, DayTimeIntervalType(start, end))
      }
    } else if (ctx.errorCapturingMultiUnitsInterval != null && !conf.legacyIntervalEnabled) {
      val body = ctx.errorCapturingMultiUnitsInterval.body
      val units = body.unit.asScala.map(_.getText.toLowerCase(Locale.ROOT).stripSuffix("s")).toSeq
      constructMultiUnitsIntervalLiteral(
        ctx, calendarInterval, units, multiUnitsIntervalString(body).trim)
    } else {
      Literal(calendarInterval, CalendarIntervalType)
    }
  }

  /**
   * Create a [[CalendarInterval]] object
   */
  protected def parseIntervalLiteral(ctx: IntervalContext): CalendarInterval = withOrigin(ctx) {
    if (ctx.errorCapturingMultiUnitsInterval != null) {
      val innerCtx = ctx.errorCapturingMultiUnitsInterval
      if (innerCtx.unitToUnitInterval != null) {
        throw QueryParsingErrors.fromToIntervalWithOtherUnitsError(innerCtx.unitToUnitInterval)
      }
      visitMultiUnitsInterval(innerCtx.multiUnitsInterval)
    } else {
      assert(ctx.errorCapturingUnitToUnitInterval != null)
      val innerCtx = ctx.errorCapturingUnitToUnitInterval
      if (innerCtx.error1 != null || innerCtx.error2 != null) {
        val errorCtx = if (innerCtx.error1 != null) innerCtx.error1 else innerCtx.error2
        throw QueryParsingErrors.fromToIntervalWithOtherUnitsError(errorCtx)
      }
      visitUnitToUnitInterval(innerCtx.body)
    }
  }

  /**
   * Returns the interval string of multiple unit value pairs, e.g. " 1 YEAR -2 DAYS" for
   * INTERVAL 1 YEAR '-2' DAYS.
   */
  private def multiUnitsIntervalString(ctx: MultiUnitsIntervalContext): String = {
    val units = ctx.unit.asScala
    val values = ctx.intervalValue().asScala
    assert(units.length == values.length)
    units.indices.map { i =>
      val u = units(i).getText
      val v = if (values(i).stringLit() != null) {
        val value = string(visitStringLit(values(i).stringLit()))
        // SPARK-32840: For invalid cases, e.g. INTERVAL '1 day 2' hour,
        // INTERVAL 'interval 1' day, we need to check ahead before they are concatenated with
        // units and become valid ones, e.g. '1 day 2 hour'.
        // Ideally, we only ensure the value parts don't contain any units here.
        if (value.exists(Character.isLetter)) {
          throw QueryParsingErrors.invalidIntervalFormError(value, ctx)
        }
        if (values(i).MINUS() == null) {
          value
        } else if (value.startsWith("-")) {
          value.replaceFirst("-", "")
        } else {
          s"-$value"
        }
      } else {
        values(i).getText
      }
      " " + v + " " + u
    }.mkString
  }

  /**
   * Creates a [[CalendarInterval]] with multiple unit value pairs, e.g. 1 YEAR 2 DAYS.
   */
  override def visitMultiUnitsInterval(ctx: MultiUnitsIntervalContext): CalendarInterval = {
    withOrigin(ctx) {
      try {
        IntervalUtils.stringToInterval(UTF8String.fromString(multiUnitsIntervalString(ctx)))
      } catch {
        case st: SparkThrowable => throw st
        case i: IllegalArgumentException =>
          val e = new ParseException(
            errorClass = "_LEGACY_ERROR_TEMP_0062",
            messageParameters = Map("msg" -> i.getMessage),
            ctx)
          e.setStackTrace(i.getStackTrace)
          throw e
      }
    }
  }

  /**
   * Creates a [[CalendarInterval]] with from-to unit, e.g. '2-1' YEAR TO MONTH.
   */
  override def visitUnitToUnitInterval(ctx: UnitToUnitIntervalContext): CalendarInterval = {
    withOrigin(ctx) {
      val value = Option(ctx.intervalValue().stringLit()).map(s => string(visitStringLit(s)))
        .map { interval =>
        if (ctx.intervalValue().MINUS() == null) {
          interval
        } else if (interval.startsWith("-")) {
          interval.replaceFirst("-", "")
        } else {
          s"-$interval"
        }
      }.getOrElse {
        throw QueryParsingErrors.invalidFromToUnitValueError(ctx.intervalValue)
      }
      try {
        val from = ctx.from.getText.toLowerCase(Locale.ROOT)
        val to = ctx.to.getText.toLowerCase(Locale.ROOT)
        (from, to) match {
          case ("year", "month") =>
            IntervalUtils.fromYearMonthString(value)
          case ("day", "hour") | ("day", "minute") | ("day", "second") | ("hour", "minute") |
               ("hour", "second") | ("minute", "second") =>
            IntervalUtils.fromDayTimeString(value,
              DayTimeIntervalType.stringToField(from), DayTimeIntervalType.stringToField(to))
          case _ =>
            throw QueryParsingErrors.fromToIntervalUnsupportedError(from, to, ctx)
        }
      } catch {
        // Keep error class of SparkIllegalArgumentExceptions and enrich it with query context
        case se: SparkIllegalArgumentException =>
          val pe = new ParseException(
            errorClass = se.getCondition,
            messageParameters = se.getMessageParameters.asScala.toMap,
            ctx)
          pe.setStackTrace(se.getStackTrace)
          throw pe
        // Handle Exceptions thrown by CalendarInterval
        case e: IllegalArgumentException =>
          val pe = new ParseException(
            errorClass = "_LEGACY_ERROR_TEMP_0063",
            messageParameters = Map("msg" -> e.getMessage),
            ctx)
          pe.setStackTrace(e.getStackTrace)
          throw pe
      }
    }
  }

  /* ********************************************************************************************
   * DataType parsing
   * ******************************************************************************************** */

  override def visitSingleRoutineParamList(
      ctx: SingleRoutineParamListContext): StructType = withOrigin(ctx) {
    val (cols, constraints) = visitColDefinitionList(ctx.colDefinitionList())
    // Constraints and generated columns should have been rejected by the parser.
    assert(constraints.isEmpty)
    for (col <- cols) {
      assert(col.generationExpression.isEmpty)
      assert(col.identityColumnSpec.isEmpty)
    }
    // Build fields from the columns, converting comments and default values
    val fields = for (col <- cols) yield {
      val metadataBuilder = new MetadataBuilder().withMetadata(col.metadata)
      col.comment.foreach { c =>
        metadataBuilder.putString("comment", c)
      }
      col.defaultValue.foreach { default =>
        metadataBuilder.putString(
          StructType.SQL_FUNCTION_DEFAULT_METADATA_KEY, default.originalSQL)
      }
      StructField(col.name, col.dataType, col.nullable, metadataBuilder.build())
    }
    StructType(fields.toArray)
  }

  /**
   * Create top level table schema.
   */
  protected def createSchema(ctx: TableElementListContext): StructType = {
    val (cols, _) = visitTableElementList(ctx)
    StructType(cols.map(_.toV1Column))
  }

  /**
   * Get CREATE TABLE column definitions.
   */
  override def visitColDefinitionList(
      ctx: ColDefinitionListContext): TableElementList = withOrigin(ctx) {
    val (colDefs, constraints) = ctx.colDefinition().asScala.map(visitColDefinition).toSeq.unzip
    (colDefs, constraints.flatten)
  }

  /**
   * Get a CREATE TABLE column definition.
   */
  override def visitColDefinition(
      ctx: ColDefinitionContext): ColumnAndConstraint = withOrigin(ctx) {
    import ctx._

    val name: String = getIdentifierText(colName)
    // Check that no duplicates exist among any CREATE TABLE column options specified.
    var nullable = true
    var defaultExpression: Option[DefaultExpressionContext] = None
    var generationExpression: Option[GenerationExpressionContext] = None
    var commentSpec: Option[CommentSpecContext] = None
    var columnConstraint: Option[ColumnConstraintDefinitionContext] = None
    ctx.colDefinitionOption().asScala.foreach { option =>
      if (option.NULL != null) {
        blockBang(option.errorCapturingNot)
        if (!nullable) {
          throw QueryParsingErrors.duplicateTableColumnDescriptor(
            option, name, "NOT NULL")
        }
        nullable = false
      }
      Option(option.defaultExpression()).foreach { expr =>
        if (!conf.getConf(SQLConf.ENABLE_DEFAULT_COLUMNS)) {
          throw QueryParsingErrors.defaultColumnNotEnabledError(ctx)
        }
        if (defaultExpression.isDefined) {
          throw QueryParsingErrors.duplicateTableColumnDescriptor(
            option, name, "DEFAULT")
        }
        defaultExpression = Some(expr)
      }
      Option(option.generationExpression()).foreach { expr =>
        if (generationExpression.isDefined) {
          throw QueryParsingErrors.duplicateTableColumnDescriptor(
            option, name, "GENERATED ALWAYS AS")
        }
        generationExpression = Some(expr)
      }
      Option(option.commentSpec()).foreach { spec =>
        if (commentSpec.isDefined) {
          throw QueryParsingErrors.duplicateTableColumnDescriptor(
            option, name, "COMMENT")
        }
        commentSpec = Some(spec)
      }
      Option(option.columnConstraintDefinition()).foreach { definition =>
        if (columnConstraint.isDefined) {
          throw QueryParsingErrors.duplicateTableColumnDescriptor(
            option, name, "CONSTRAINT")
        }
        columnConstraint = Some(definition)
      }
    }

    val dataType = typedVisit[DataType](ctx.dataType)
    val columnDef = ColumnDefinition(
      name = name,
      dataType = dataType,
      nullable = nullable,
      comment = commentSpec.map(visitCommentSpec),
      defaultValue = defaultExpression.map(visitDefaultExpression),
      generationExpression = generationExpression.collect {
        case ctx: GeneratedColumnContext => visitGeneratedColumn(ctx)
      },
      identityColumnSpec = generationExpression.collect {
        case ctx: IdentityColumnContext => visitIdentityColumn(ctx, dataType)
      }
    )
    val constraint = columnConstraint.map(c => visitColumnConstraintDefinition(name, c))
    (columnDef, constraint)
  }

  private def visitColumnConstraintDefinition(
      columnName: String,
      ctx: ColumnConstraintDefinitionContext): TableConstraint = {
    withOrigin(ctx) {
      val name = if (ctx.name != null) {
        getIdentifierText(ctx.name)
      } else {
        null
      }
      val constraintCharacteristic =
        visitConstraintCharacteristics(ctx.constraintCharacteristic().asScala.toSeq)
      val expr = visitColumnConstraint(columnName, ctx.columnConstraint())

      expr.withUserProvidedName(name).withUserProvidedCharacteristic(constraintCharacteristic)
    }
  }

  private def visitColumnConstraint(
      columnName: String,
      ctx: ColumnConstraintContext): TableConstraint = withOrigin(ctx) {
    val columns = Seq(columnName)
    if (ctx.checkConstraint() != null) {
      visitCheckConstraint(ctx.checkConstraint())
    } else if (ctx.uniqueSpec() != null) {
      visitUniqueSpec(ctx.uniqueSpec(), columns)
    } else {
      assert(ctx.referenceSpec() != null)
      val (tableId, refColumns) = visitReferenceSpec(ctx.referenceSpec())
      ForeignKeyConstraint(
        childColumns = columns,
        parentTableId = tableId,
        parentColumns = refColumns)
    }
  }

  private def visitUniqueSpec(ctx: UniqueSpecContext, columns: Seq[String]): TableConstraint =
    withOrigin(ctx) {
      if (ctx.UNIQUE() != null) {
        UniqueConstraint(columns)
      } else {
        PrimaryKeyConstraint(columns)
      }
    }

  override def visitReferenceSpec(ctx: ReferenceSpecContext): (Seq[String], Seq[String]) =
    withOrigin(ctx) {
      val tableId = visitMultipartIdentifier(ctx.multipartIdentifier())
      val refColumns = visitIdentifierList(ctx.parentColumns)
      (tableId, refColumns)
    }

  /**
   * Create a location string.
   */
  override def visitLocationSpec(ctx: LocationSpecContext): String = withOrigin(ctx) {
    string(visitStringLit(ctx.stringLit))
  }

  /**
   * Create an optional location string.
   */
  protected def visitLocationSpecList(ctx: java.util.List[LocationSpecContext]): Option[String] = {
    ctx.asScala.headOption.map(visitLocationSpec)
  }

  private def getDefaultExpression(
      exprCtx: ExpressionContext,
      place: String): DefaultValueExpression = {
    // Make sure it can be converted to Catalyst expressions.
    val expr = expression(exprCtx)
    if (expr.containsPattern(PARAMETER)) {
      throw QueryParsingErrors.parameterMarkerNotAllowed(place, expr.origin)
    }
    DefaultValueExpression(expr, getOriginalText(exprCtx))
  }

  /**
   * Create `DefaultValueExpression` for a column.
   */
  override def visitDefaultExpression(ctx: DefaultExpressionContext): DefaultValueExpression =
    withOrigin(ctx) {
      getDefaultExpression(ctx.expression(), "DEFAULT")
    }

  /**
   * Create `DefaultValueExpression` for a SQL variable.
   */
  override def visitVariableDefaultExpression(
      ctx: VariableDefaultExpressionContext): DefaultValueExpression =
    withOrigin(ctx) {
      getDefaultExpression(ctx.expression(), "DEFAULT")
    }

  /**
   * Create a generation expression.
   */
  override def visitGeneratedColumn(ctx: GeneratedColumnContext): GeneratedColumnExpression =
    withOrigin(ctx) {
      val expr = expression(ctx.expression())
      if (expr.containsPattern(PARAMETER)) {
        throw QueryParsingErrors.parameterMarkerNotAllowed("GENERATED", expr.origin)
      }
      GeneratedColumnExpression(expr, getOriginalText(ctx.expression()))
    }

  /**
   * Create an optional comment string.
   */
  protected def visitCommentSpecList(ctx: java.util.List[CommentSpecContext]): Option[String] = {
    ctx.asScala.headOption.map(visitCommentSpec)
  }

  protected def visitCollationSpecList(
      ctx: java.util.List[CollationSpecContext]): Option[String] = {
    ctx.asScala.headOption.map(visitCollationSpec)
  }

  override def visitCollationSpec(ctx: CollationSpecContext): String = withOrigin(ctx) {
    if (!SQLConf.get.objectLevelCollationsEnabled) {
      throw QueryCompilationErrors.objectLevelCollationsNotEnabledError()
    }
    val collationName = getIdentifierText(ctx.identifier)
    CollationFactory.fetchCollation(collationName).collationName
  }

  /**
   * Create a [[BucketSpec]].
   */
  override def visitBucketSpec(ctx: BucketSpecContext): BucketSpec = withOrigin(ctx) {
    BucketSpec(
      getIntegerValue(ctx.integerValue()),
      visitIdentifierList(ctx.identifierList),
      Option(ctx.orderedIdentifierList)
          .toSeq
          .flatMap(_.orderedIdentifier.asScala)
          .map { orderedIdCtx =>
            Option(orderedIdCtx.ordering).map(_.getText).foreach { dir =>
              if (dir.toLowerCase(Locale.ROOT) != "asc") {
                operationNotAllowed(s"Column ordering must be ASC, was '$dir'", ctx)
              }
            }

            orderedIdCtx.ident.getText
          })
  }

  /**
   * Create a [[ClusterBySpec]].
   */
  override def visitClusterBySpec(ctx: ClusterBySpecContext): ClusterBySpec = withOrigin(ctx) {
    val columnNames = ctx.multipartIdentifierList.multipartIdentifier.asScala
      .map(typedVisit[Seq[String]]).map(FieldReference(_)).toSeq
    ClusterBySpec(columnNames)
  }

  /**
   * Convert a property list into a key-value map.
   * This should be called through [[visitPropertyKeyValues]] or [[visitPropertyKeys]].
   */
  override def visitPropertyList(
      ctx: PropertyListContext): Map[String, String] = withOrigin(ctx) {
    val properties = ctx.property.asScala.map { property =>
      property match {
        case p: PropertyWithKeyAndEqualsContext =>
          // Key can be identifier or coalesced string literal (via propertyKeyOrStringLit).
          val key = visitPropertyKeyOrStringLit(p.key)
          val value = visitPropertyValue(p.value)
          key -> value
        case p: PropertyWithKeyNoEqualsContext =>
          // Key is either identifier or single token that cannot coalesce with the value.
          val key = visitPropertyKeyOrStringLitNoCoalesce(p.key)
          // Value supports stringLit with coalescing.
          val value = Option(p.value).map(visitPropertyValue).orNull
          key -> value
      }
    }
    // Check for duplicate property names.
    checkDuplicateKeys(properties.toSeq, ctx)
    properties.toMap
  }

  /**
   * Parse a key-value map from a [[PropertyListContext]], assuming all values are specified.
   */
  def visitPropertyKeyValues(ctx: PropertyListContext): Map[String, String] = {
    val props = visitPropertyList(ctx)
    val badKeys = props.collect { case (key, null) => key }
    if (badKeys.nonEmpty) {
      operationNotAllowed(
        s"Values must be specified for key(s): ${badKeys.mkString("[", ",", "]")}", ctx)
    }
    props
  }

  /**
   * Parse a list of keys from a [[PropertyListContext]], assuming no values are specified.
   */
  def visitPropertyKeys(ctx: PropertyListContext): Seq[String] = {
    val props = visitPropertyList(ctx)
    val badKeys = props.filter { case (_, v) => v != null }.keys
    if (badKeys.nonEmpty) {
      operationNotAllowed(
        s"Values should not be specified for key(s): ${badKeys.mkString("[", ",", "]")}", ctx)
    }
    props.keys.toSeq
  }

  /**
   * A property key is a collection of dot separated identifiers.
   */
  override def visitPropertyKey(key: PropertyKeyContext): String = {
    key.getText
  }

  /**
   * A property key or string literal can be either:
   * - A collection of dot separated identifiers (propertyKey)
   * - A string literal (potentially coalesced, supports parameter markers)
   */
  override def visitPropertyKeyOrStringLit(key: PropertyKeyOrStringLitContext): String = {
    if (key.stringLit != null) {
      // String literal key (supports coalescing and parameter markers)
      string(visitStringLit(key.stringLit))
    } else {
      // Identifier key (dot-separated identifiers)
      visitPropertyKey(key.propertyKey)
    }
  }

  /**
   * A property key that doesn't support coalescing (used when no = sign is present).
   * Can be an identifier, a single string literal, or a parameterMarker.
   */
  override def visitPropertyKeyOrStringLitNoCoalesce(
      key: PropertyKeyOrStringLitNoCoalesceContext): String = {
    if (key.propertyKey() != null) {
      // Identifier key (e.g., compression)
      visitPropertyKey(key.propertyKey())
    } else {
      // singleStringLit which encompasses both singleStringLitWithoutMarker and parameterMarker
      string(visit(key.singleStringLit()).asInstanceOf[Token])
    }
  }

  /**
   * A property value can be String, Integer, Boolean or Decimal. This function extracts
   * the property value based on whether its a string, integer, boolean or decimal literal.
   */
  override def visitPropertyValue(value: PropertyValueContext): String = {
    if (value == null) {
      null
    } else if (value.stringLit() != null) {
      string(visitStringLit(value.stringLit()))
    } else if (value.booleanValue != null) {
      value.getText.toLowerCase(Locale.ROOT)
    } else {
      value.getText
    }
  }

  /**
   * Parse a key-value map from an [[ExpressionPropertyListContext]], assuming all values are
   * specified.
   */
  override def visitExpressionPropertyList(
      ctx: ExpressionPropertyListContext): OptionList = {
    val options = ctx.expressionProperty.asScala.map { property =>
      // Extract the key and value using the appropriate visitor based on the property context type.
      // Both cases require a value, so we can extract it once after the match.
      val (key, valueCtx) = property match {
        case p: ExpressionPropertyWithKeyAndEqualsContext =>
          (visitPropertyKeyOrStringLit(p.key), p.value)
        case p: ExpressionPropertyWithKeyNoEqualsContext =>
          (visitPropertyKeyOrStringLitNoCoalesce(p.key), p.value)
      }

      // Extract the value (same logic for both cases).
      val value = Option(valueCtx).map(expression(_)).getOrElse {
        operationNotAllowed(s"A value must be specified for the key: $key.", ctx)
      }

      key -> value
    }.toSeq
    OptionList(options)
  }

  /**
   * Type to keep track of a table header: (identifier, isTemporary, ifNotExists, isExternal).
   */
  type TableHeader = (IdentifierReferenceContext, Boolean, Boolean, Boolean)

  /**
   * Type to keep track of table clauses:
   * - partition transforms
   * - partition columns
   * - bucketSpec
   * - properties
   * - options
   * - location
   * - comment
   * - collation
   * - serde
   * - clusterBySpec
   *
   * Note: Partition transforms are based on existing table schema definition. It can be simple
   * column names, or functions like `year(date_col)`. Partition columns are column names with data
   * types like `i INT`, which should be appended to the existing table schema.
   */
  type TableClauses = (
      Seq[Transform], Seq[ColumnDefinition], Option[BucketSpec], Map[String, String], OptionList,
      Option[String], Option[String], Option[String], Option[SerdeInfo], Option[ClusterBySpec])

  type ColumnAndConstraint = (ColumnDefinition, Option[TableConstraint])

  type TableElementList = (Seq[ColumnDefinition], Seq[TableConstraint])

  /**
   * Validate a create table statement and return the [[TableIdentifier]].
   */
  override def visitCreateTableHeader(
      ctx: CreateTableHeaderContext): TableHeader = withOrigin(ctx) {
    blockBang(ctx.errorCapturingNot)
    val temporary = ctx.TEMPORARY != null
    val ifNotExists = ctx.EXISTS != null
    if (temporary && ifNotExists) {
      invalidStatement("CREATE TEMPORARY TABLE ... IF NOT EXISTS", ctx)
    }
    (ctx.identifierReference(), temporary, ifNotExists, ctx.EXTERNAL != null)
  }

  /**
   * Parse a qualified name to a multipart name.
   */
  override def visitQualifiedName(ctx: QualifiedNameContext): Seq[String] = withOrigin(ctx) {
    ctx.identifier.asScala.map(_.getText).toSeq
  }

  /**
   * Parse a list of transforms or columns.
   */
  override def visitPartitionFieldList(
      ctx: PartitionFieldListContext): (Seq[Transform], Seq[ColumnDefinition]) = withOrigin(ctx) {
    val (transforms, columns) = ctx.fields.asScala.map {
      case transform: PartitionTransformContext =>
        (Some(visitPartitionTransform(transform)), None)
      case field: PartitionColumnContext =>
        val f = visitColType(field.colType)
        // The parser rule of `visitColType` only supports basic column info with comment.
        val col = ColumnDefinition(f.name, f.dataType, f.nullable, f.getComment())
        (None, Some(col))
    }.unzip

    (transforms.flatten.toSeq, columns.flatten.toSeq)
  }

  override def visitPartitionTransform(
      ctx: PartitionTransformContext): Transform = {
    visitTransform(ctx.transform)
  }

  /**
   * Build a [[Transform]] from a transform context. Shared by partitioning (PARTITIONED BY) and by
   * the write ordering (ORDERED BY), which allow the same transform syntax.
   */
  private def visitTransform(ctx: TransformContext): Transform = withOrigin(ctx) {
    def getFieldReference(
        ctx: ApplyTransformContext,
        arg: V2Expression): FieldReference = {
      lazy val name: String = getIdentifierText(ctx.identifier)
      arg match {
        case ref: FieldReference =>
          ref
        case nonRef =>
          throw QueryParsingErrors.partitionTransformNotExpectedError(name, nonRef.describe, ctx)
      }
    }

    def getSingleFieldReference(
        ctx: ApplyTransformContext,
        arguments: Seq[V2Expression]): FieldReference = {
      lazy val name: String = getIdentifierText(ctx.identifier)
      if (arguments.size > 1) {
        throw QueryParsingErrors.wrongNumberArgumentsForTransformError(name, arguments.size, ctx)
      } else if (arguments.isEmpty) {
        throw SparkException.internalError(s"Not enough arguments for transform $name")
      } else {
        getFieldReference(ctx, arguments.head)
      }
    }

    ctx match {
      case identityCtx: IdentityTransformContext =>
        IdentityTransform(FieldReference(typedVisit[Seq[String]](identityCtx.qualifiedName)))

      case applyCtx: ApplyTransformContext =>
        val arguments = applyCtx.argument.asScala.map(visitTransformArgument).toSeq

        applyCtx.identifier.getText match {
          case "bucket" =>
            val numBuckets: Int = arguments.head match {
              case LiteralValue(shortValue, ShortType) =>
                shortValue.asInstanceOf[Short].toInt
              case LiteralValue(intValue, IntegerType) =>
                intValue.asInstanceOf[Int]
              case LiteralValue(longValue, LongType) =>
                longValue.asInstanceOf[Long].toInt
              case lit =>
                throw QueryParsingErrors.invalidBucketsNumberError(lit.describe, applyCtx)
            }

            val fields = arguments.tail.map(arg => getFieldReference(applyCtx, arg))

            BucketTransform(LiteralValue(numBuckets, IntegerType), fields)

          case "years" =>
            YearsTransform(getSingleFieldReference(applyCtx, arguments))

          case "months" =>
            MonthsTransform(getSingleFieldReference(applyCtx, arguments))

          case "days" =>
            DaysTransform(getSingleFieldReference(applyCtx, arguments))

          case "hours" =>
            HoursTransform(getSingleFieldReference(applyCtx, arguments))

          case name =>
            ApplyTransform(name, arguments)
        }
    }
  }

  /**
   * Parse an argument to a transform. An argument may be a field reference (qualified name) or
   * a value literal.
   */
  override def visitTransformArgument(ctx: TransformArgumentContext): V2Expression = {
    withOrigin(ctx) {
      val reference = Option(ctx.qualifiedName)
          .map(typedVisit[Seq[String]])
          .map(FieldReference(_))
      val literal = Option(ctx.constant)
          .map(typedVisit[Literal])
          .map(lit => LiteralValue(lit.value, lit.dataType))
      reference.orElse(literal)
          .getOrElse(throw SparkException.internalError("Invalid transform argument"))
    }
  }

  protected def cleanNamespaceProperties(
      properties: Map[String, String],
      ctx: ParserRuleContext): Map[String, String] = withOrigin(ctx) {
    import SupportsNamespaces._
    val legacyOn = conf.getConf(SQLConf.LEGACY_PROPERTY_NON_RESERVED)
    properties.filter {
      case (PROP_LOCATION, _) if !legacyOn =>
        throw QueryParsingErrors.cannotCleanReservedNamespacePropertyError(
          PROP_LOCATION, ctx, "please use the LOCATION clause to specify it")
      case (PROP_LOCATION, _) => false
      case (PROP_COLLATION, _) if !legacyOn =>
        throw QueryParsingErrors.cannotCleanReservedNamespacePropertyError(
          PROP_COLLATION, ctx, "please use the DEFAULT COLLATION clause to specify it")
      case (PROP_COLLATION, _) => false
      case (PROP_OWNER, _) if !legacyOn =>
        throw QueryParsingErrors.cannotCleanReservedNamespacePropertyError(
          PROP_OWNER, ctx, "it will be set to the current user")
      case (PROP_OWNER, _) => false
      case _ => true
    }
  }

  /**
   * Create a [[CreateNamespace]] command.
   *
   * For example:
   * {{{
   *   CREATE NAMESPACE [IF NOT EXISTS] ns1.ns2.ns3
   *     create_namespace_clauses;
   *
   *   create_namespace_clauses (order insensitive):
   *     [COMMENT namespace_comment]
   *     [LOCATION path]
   *     [WITH PROPERTIES (key1=val1, key2=val2, ...)]
   * }}}
   */
  override def visitCreateNamespace(ctx: CreateNamespaceContext): LogicalPlan = withOrigin(ctx) {
    import SupportsNamespaces._
    checkDuplicateClauses(ctx.commentSpec(), "COMMENT", ctx)
    checkDuplicateClauses(ctx.collationSpec(), "DEFAULT COLLATION", ctx)
    checkDuplicateClauses(ctx.locationSpec, "LOCATION", ctx)
    checkDuplicateClauses(ctx.PROPERTIES, "WITH PROPERTIES", ctx)
    checkDuplicateClauses(ctx.DBPROPERTIES, "WITH DBPROPERTIES", ctx)

    if (!ctx.PROPERTIES.isEmpty && !ctx.DBPROPERTIES.isEmpty) {
      throw QueryParsingErrors.propertiesAndDbPropertiesBothSpecifiedError(ctx)
    }

    var properties = ctx.propertyList.asScala.headOption
      .map(visitPropertyKeyValues)
      .getOrElse(Map.empty)

    properties = cleanNamespaceProperties(properties, ctx)

    visitCommentSpecList(ctx.commentSpec()).foreach {
      properties += PROP_COMMENT -> _
    }

    // Schema-level default collation is under development and currently not enabled.
    if (!SQLConf.get.schemaLevelCollationsEnabled && !ctx.collationSpec().isEmpty) {
      throw QueryCompilationErrors.schemaLevelCollationsNotEnabledError()
    }
    visitCollationSpecList(ctx.collationSpec()).foreach {
      properties += PROP_COLLATION -> _
    }

    visitLocationSpecList(ctx.locationSpec()).foreach {
      properties += PROP_LOCATION -> _
    }

    blockBang(ctx.errorCapturingNot)

    CreateNamespace(
      withIdentClause(ctx.identifierReference, UnresolvedNamespace(_)),
      ctx.EXISTS != null,
      properties)
  }

  /**
   * Create a [[DropNamespace]] command.
   *
   * For example:
   * {{{
   *   DROP (DATABASE|SCHEMA|NAMESPACE) [IF EXISTS] ns1.ns2 [RESTRICT|CASCADE];
   * }}}
   */
  override def visitDropNamespace(ctx: DropNamespaceContext): LogicalPlan = withOrigin(ctx) {
    DropNamespace(
      withIdentClause(ctx.identifierReference, UnresolvedNamespace(_)),
      ctx.EXISTS != null,
      ctx.CASCADE != null)
  }

  /**
   * Create an [[SetNamespaceProperties]] logical plan.
   *
   * For example:
   * {{{
   *   ALTER (DATABASE|SCHEMA|NAMESPACE) database
   *   SET (DBPROPERTIES|PROPERTIES) (property_name=property_value, ...);
   * }}}
   */
  override def visitSetNamespaceProperties(ctx: SetNamespacePropertiesContext): LogicalPlan = {
    withOrigin(ctx) {
      val properties = cleanNamespaceProperties(visitPropertyKeyValues(ctx.propertyList), ctx)
      SetNamespaceProperties(
        withIdentClause(ctx.identifierReference, UnresolvedNamespace(_)),
        properties)
    }
  }

  /**
   * Create an [[SetNamespaceLocation]] logical plan.
   *
   * For example:
   * {{{
   *   ALTER (DATABASE|SCHEMA|NAMESPACE) namespace SET LOCATION path;
   * }}}
   */
  override def visitSetNamespaceLocation(ctx: SetNamespaceLocationContext): LogicalPlan = {
    withOrigin(ctx) {
      SetNamespaceLocation(
        withIdentClause(ctx.identifierReference, UnresolvedNamespace(_)),
        visitLocationSpec(ctx.locationSpec))
    }
  }

  /**
   * Create a [[DescribeNamespace]].
   *
   * For example:
   * {{{
   *   DESCRIBE (DATABASE|SCHEMA|NAMESPACE) [EXTENDED] database;
   * }}}
   */
  override def visitDescribeNamespace(ctx: DescribeNamespaceContext): LogicalPlan =
    withOrigin(ctx) {
      DescribeNamespace(
        withIdentClause(ctx.identifierReference, UnresolvedNamespace(_)),
        ctx.EXTENDED != null)
    }

  def cleanTableProperties[ValueType](
      ctx: ParserRuleContext, properties: Map[String, ValueType]): Map[String, ValueType] = {
    import TableCatalog._
    val legacyOn = conf.getConf(SQLConf.LEGACY_PROPERTY_NON_RESERVED)
    properties.filter {
      case (PROP_PROVIDER, _) if !legacyOn =>
        throw QueryParsingErrors.cannotCleanReservedTablePropertyError(
          PROP_PROVIDER, ctx, "please use the USING clause to specify it")
      case (PROP_PROVIDER, _) => false
      case (PROP_LOCATION, _) if !legacyOn =>
        throw QueryParsingErrors.cannotCleanReservedTablePropertyError(
          PROP_LOCATION, ctx, "please use the LOCATION clause to specify it")
      case (PROP_LOCATION, _) => false
      case (PROP_OWNER, _) if !legacyOn =>
        throw QueryParsingErrors.cannotCleanReservedTablePropertyError(
          PROP_OWNER, ctx, "it will be set to the current user")
      case (PROP_OWNER, _) => false
      case (PROP_EXTERNAL, _) if !legacyOn =>
        throw QueryParsingErrors.cannotCleanReservedTablePropertyError(
          PROP_EXTERNAL, ctx, "please use CREATE EXTERNAL TABLE")
      case (PROP_EXTERNAL, _) => false
      case (PROP_COLLATION, _) if !legacyOn =>
        throw QueryParsingErrors.cannotCleanReservedTablePropertyError(
          PROP_COLLATION, ctx, "please use the DEFAULT COLLATION clause to specify it")
      case (PROP_COLLATION, _) => false
      // It's safe to set whatever table comment, so we don't make it a reserved table property.
      case (PROP_COMMENT, _) => true
      case (k, _) =>
        val isReserved = CatalogV2Util.TABLE_RESERVED_PROPERTIES.contains(k)
        if (!legacyOn && isReserved) {
          throw QueryParsingErrors.cannotCleanReservedTablePropertyError(
            k, ctx, "please remove it from the TBLPROPERTIES list.")
        }
        !isReserved
    }
  }

  def cleanTableOptions(
      ctx: ParserRuleContext,
      options: OptionList,
      location: Option[String]): (OptionList, Option[String]) = {
    var path = location
    val filtered = cleanTableProperties(ctx, options.options.toMap).filter {
      case (key, value) if key.equalsIgnoreCase("path") =>
        val newValue: String =
          if (value == null) {
            ""
          } else value match {
            case Literal(_, _: StringType) => value.toString
            case _ => throw QueryCompilationErrors.optionMustBeLiteralString(key)
          }
        if (path.nonEmpty) {
          throw QueryParsingErrors.duplicatedTablePathsFoundError(path.get, newValue, ctx)
        }
        path = Some(newValue)
        false
      case _ => true
    }
    (OptionList(filtered.toSeq), path)
  }

  /**
   * Create a [[SerdeInfo]] for creating tables.
   *
   * Format: STORED AS (name | INPUTFORMAT input_format OUTPUTFORMAT output_format)
   */
  override def visitCreateFileFormat(ctx: CreateFileFormatContext): SerdeInfo = withOrigin(ctx) {
    (ctx.fileFormat, ctx.storageHandler) match {
      // Expected format: INPUTFORMAT input_format OUTPUTFORMAT output_format
      case (c: TableFileFormatContext, null) =>
        SerdeInfo(formatClasses = Some(FormatClasses(string(visitStringLit(c.inFmt)),
          string(visitStringLit(c.outFmt)))))
      // Expected format: SEQUENCEFILE | TEXTFILE | RCFILE | ORC | PARQUET | AVRO
      case (c: GenericFileFormatContext, null) =>
        SerdeInfo(storedAs = Some(c.simpleIdentifier.getText))
      case (null, storageHandler) =>
        invalidStatement("STORED BY", ctx)
      case _ =>
        throw QueryParsingErrors.storedAsAndStoredByBothSpecifiedError()
    }
  }

  /**
   * Create a [[SerdeInfo]] used for creating tables.
   *
   * Example format:
   * {{{
   *   SERDE serde_name [WITH SERDEPROPERTIES (k1=v1, k2=v2, ...)]
   * }}}
   *
   * OR
   *
   * {{{
   *   DELIMITED [FIELDS TERMINATED BY char [ESCAPED BY char]]
   *   [COLLECTION ITEMS TERMINATED BY char]
   *   [MAP KEYS TERMINATED BY char]
   *   [LINES TERMINATED BY char]
   *   [NULL DEFINED AS char]
   * }}}
   */
  def visitRowFormat(ctx: RowFormatContext): SerdeInfo = withOrigin(ctx) {
    ctx match {
      case serde: RowFormatSerdeContext => visitRowFormatSerde(serde)
      case delimited: RowFormatDelimitedContext => visitRowFormatDelimited(delimited)
    }
  }

  /**
   * Create SERDE row format name and properties pair.
   */
  override def visitRowFormatSerde(ctx: RowFormatSerdeContext): SerdeInfo = withOrigin(ctx) {
    import ctx._
    SerdeInfo(
      serde = Some(string(visitStringLit(name))),
      serdeProperties = Option(propertyList).map(visitPropertyKeyValues).getOrElse(Map.empty))
  }

  /**
   * Create a delimited row format properties object.
   */
  override def visitRowFormatDelimited(
      ctx: RowFormatDelimitedContext): SerdeInfo = withOrigin(ctx) {
    // Collect the entries if any.
    def entry(key: String, value: StringLitContext): Seq[(String, String)] = {
      Option(value).toSeq.map(x => key -> string(visitStringLit(x)))
    }
    // TODO we need proper support for the NULL format.
    val entries =
      entry("field.delim", ctx.fieldsTerminatedBy) ++
          entry("serialization.format", ctx.fieldsTerminatedBy) ++
          entry("escape.delim", ctx.escapedBy) ++
          // The following typo is inherited from Hive...
          entry("colelction.delim", ctx.collectionItemsTerminatedBy) ++
          entry("mapkey.delim", ctx.keysTerminatedBy) ++
          Option(ctx.linesSeparatedBy).toSeq.map { token =>
            val value = string(visitStringLit(token))
            if (value != "\n") {
              throw QueryParsingErrors.unsupportedRowFormatLinesTerminatedByError(value, ctx)
            }
            "line.delim" -> value
          }
    SerdeInfo(serdeProperties = entries.toMap)
  }

  /**
   * Throw a [[ParseException]] if the user specified incompatible SerDes through ROW FORMAT
   * and STORED AS.
   *
   * The following are allowed. Anything else is not:
   *   ROW FORMAT SERDE ... STORED AS [SEQUENCEFILE | RCFILE | TEXTFILE]
   *   ROW FORMAT DELIMITED ... STORED AS TEXTFILE
   *   ROW FORMAT ... STORED AS INPUTFORMAT ... OUTPUTFORMAT ...
   */
  protected def validateRowFormatFileFormat(
      rowFormatCtx: RowFormatContext,
      createFileFormatCtx: CreateFileFormatContext,
      parentCtx: ParserRuleContext): Unit = {
    if (rowFormatCtx == null || createFileFormatCtx == null) {
      return
    }
    (rowFormatCtx, createFileFormatCtx.fileFormat) match {
      case (_, ffTable: TableFileFormatContext) => // OK
      case (rfSerde: RowFormatSerdeContext, ffGeneric: GenericFileFormatContext) =>
        ffGeneric.simpleIdentifier.getText.toLowerCase(Locale.ROOT) match {
          case ("sequencefile" | "textfile" | "rcfile") => // OK
          case fmt =>
            operationNotAllowed(
              s"ROW FORMAT SERDE is incompatible with format '$fmt', which also specifies a serde",
              parentCtx)
        }
      case (rfDelimited: RowFormatDelimitedContext, ffGeneric: GenericFileFormatContext) =>
        ffGeneric.simpleIdentifier.getText.toLowerCase(Locale.ROOT) match {
          case "textfile" => // OK
          case fmt => operationNotAllowed(
            s"ROW FORMAT DELIMITED is only compatible with 'textfile', not '$fmt'", parentCtx)
        }
      case _ =>
        // should never happen
        def str(ctx: ParserRuleContext): String = {
          (0 until ctx.getChildCount).map { i => ctx.getChild(i).getText }.mkString(" ")
        }
        operationNotAllowed(
          s"Unexpected combination of ${str(rowFormatCtx)} and ${str(createFileFormatCtx)}",
          parentCtx)
    }
  }

  protected def validateRowFormatFileFormat(
      rowFormatCtx: Seq[RowFormatContext],
      createFileFormatCtx: Seq[CreateFileFormatContext],
      parentCtx: ParserRuleContext): Unit = {
    if (rowFormatCtx.size == 1 && createFileFormatCtx.size == 1) {
      validateRowFormatFileFormat(rowFormatCtx.head, createFileFormatCtx.head, parentCtx)
    }
  }

  override def visitCreateTableClauses(ctx: CreateTableClausesContext): TableClauses = {
    checkDuplicateClauses(ctx.TBLPROPERTIES, "TBLPROPERTIES", ctx)
    checkDuplicateClauses(ctx.OPTIONS, "OPTIONS", ctx)
    checkDuplicateClauses(ctx.PARTITIONED, "PARTITIONED BY", ctx)
    checkDuplicateClauses(ctx.createFileFormat, "STORED AS/BY", ctx)
    checkDuplicateClauses(ctx.rowFormat, "ROW FORMAT", ctx)
    checkDuplicateClauses(ctx.commentSpec(), "COMMENT", ctx)
    checkDuplicateClauses(ctx.collationSpec(), "DEFAULT COLLATION", ctx)
    checkDuplicateClauses(ctx.bucketSpec(), "CLUSTERED BY", ctx)
    checkDuplicateClauses(ctx.clusterBySpec(), "CLUSTER BY", ctx)
    checkDuplicateClauses(ctx.locationSpec, "LOCATION", ctx)

    if (!ctx.skewSpec.isEmpty) {
      invalidStatement("CREATE TABLE ... SKEWED BY", ctx)
    }

    val (partTransforms, partCols) =
      Option(ctx.partitioning).map(visitPartitionFieldList).getOrElse((Nil, Nil))
    val bucketSpec = ctx.bucketSpec().asScala.headOption.map(visitBucketSpec)
    val properties = Option(ctx.tableProps).map(visitPropertyKeyValues).getOrElse(Map.empty)
    val cleanedProperties = cleanTableProperties(ctx, properties)
    val options = Option(ctx.options).map(visitExpressionPropertyList)
      .getOrElse(OptionList(Seq.empty))
    val location = visitLocationSpecList(ctx.locationSpec())
    val (cleanedOptions, newLocation) = cleanTableOptions(ctx, options, location)
    val comment = visitCommentSpecList(ctx.commentSpec())
    val collation = visitCollationSpecList(ctx.collationSpec())
    val serdeInfo =
      getSerdeInfo(ctx.rowFormat.asScala.toSeq, ctx.createFileFormat.asScala.toSeq, ctx)
    val clusterBySpec = ctx.clusterBySpec().asScala.headOption.map(visitClusterBySpec)

    if (clusterBySpec.isDefined) {
      if (partCols.nonEmpty || partTransforms.nonEmpty) {
        throw QueryParsingErrors.clusterByWithPartitionedBy(ctx)
      }
      if (bucketSpec.isDefined) {
        throw QueryParsingErrors.clusterByWithBucketing(ctx)
      }
    }

    (partTransforms, partCols, bucketSpec, cleanedProperties, cleanedOptions, newLocation, comment,
      collation, serdeInfo, clusterBySpec)
  }

  /**
   * Parse the optional write distribution and ordering clauses of a CREATE/REPLACE TABLE statement:
   * `DISTRIBUTED BY PARTITION` and `[LOCALLY] ORDERED BY ... | UNORDERED`.
   *
   * Returns the distribution mode and the ordering. The mode is null when the statement did not ask
   * for one, which leaves the choice to the catalog; `NONE` is an explicit request. An explicit
   * `DISTRIBUTED BY PARTITION` decides the mode, which leaves `LOCALLY` with no effect beside it.
   * `DISTRIBUTED BY PARTITION` is rejected beside CLUSTER BY, and when `partitioning` has no
   * partitioning by `WriteDistributionAndOrdering.hasPartitioning`.
   */
  private def writeSpecsFrom(
      ctx: CreateTableClausesContext,
      partitioning: Seq[Transform]): (WriteDistributionMode, Seq[V2SortOrder]) = {
    checkDuplicateClauses(ctx.writeDistributionSpec, "DISTRIBUTED BY PARTITION", ctx)
    checkDuplicateClauses(ctx.writeOrderingSpec, "ORDERED BY/UNORDERED", ctx)

    val distributionSpec = ctx.writeDistributionSpec.asScala.headOption.orNull
    val orderingSpec = ctx.writeOrderingSpec.asScala.headOption.orNull
    if (distributionSpec != null) {
      if (!ctx.clusterBySpec.isEmpty) {
        throw QueryParsingErrors.clusterByWithDistributedByPartition(ctx)
      }
      if (!WriteDistributionAndOrdering.hasPartitioning(partitioning)) {
        throw QueryParsingErrors.distributedByPartitionWithoutPartitioningError(ctx)
      }
    }
    val mode = if (distributionSpec != null) {
      WriteDistributionMode.HASH
    } else if (orderingSpec == null) {
      null
    } else if (orderingSpec.UNORDERED != null || orderingSpec.LOCALLY != null) {
      WriteDistributionMode.NONE
    } else {
      WriteDistributionMode.RANGE
    }
    (mode, toOrdering(orderingSpec))
  }

  private def toOrdering(orderingSpec: WriteOrderingSpecContext): Seq[V2SortOrder] = {
    if (orderingSpec != null && orderingSpec.writeOrder != null) {
      orderingSpec.writeOrder.fields.asScala.map(visitWriteOrderField).toSeq
    } else {
      Seq.empty
    }
  }

  /**
   * Create a v2 sort order for one field of a write ordering.
   */
  override def visitWriteOrderField(ctx: WriteOrderFieldContext): V2SortOrder = withOrigin(ctx) {
    val direction = if (ctx.DESC != null) {
      SortDirection.DESCENDING
    } else {
      SortDirection.ASCENDING
    }

    val nullOrdering = if (ctx.FIRST != null) {
      NullOrdering.NULLS_FIRST
    } else if (ctx.LAST != null) {
      NullOrdering.NULLS_LAST
    } else {
      direction.defaultNullOrdering
    }

    // A plain column, also when written as `identity(col)`, is passed as a bare reference.
    val key = visitTransform(ctx.transform) match {
      case IdentityTransform(ref) => ref
      case t => t
    }
    LogicalExpressions.sort(key, direction, nullOrdering)
  }

  protected def getSerdeInfo(
      rowFormatCtx: Seq[RowFormatContext],
      createFileFormatCtx: Seq[CreateFileFormatContext],
      ctx: ParserRuleContext): Option[SerdeInfo] = {
    validateRowFormatFileFormat(rowFormatCtx, createFileFormatCtx, ctx)
    val rowFormatSerdeInfo = rowFormatCtx.map(visitRowFormat)
    val fileFormatSerdeInfo = createFileFormatCtx.map(visitCreateFileFormat)
    (fileFormatSerdeInfo ++ rowFormatSerdeInfo).reduceLeftOption((l, r) => l.merge(r))
  }

  protected[sql] def partitionExpressions(
      partTransforms: Seq[Transform],
      partCols: Seq[ColumnDefinition],
      ctx: ParserRuleContext): Seq[Transform] = {
    if (partTransforms.nonEmpty) {
      if (partCols.nonEmpty) {
        val references = partTransforms.map(_.describe()).mkString(", ")
        val columns = partCols
          .map(column => s"${column.name} ${column.dataType.simpleString}")
          .mkString(", ")
        operationNotAllowed(
          s"""PARTITION BY: Cannot mix partition expressions and partition columns:
             |Expressions: $references
             |Columns: $columns""".stripMargin, ctx)

      }
      partTransforms
    } else {
      // columns were added to create the schema. convert to column references
      partCols.map { column =>
        IdentityTransform(FieldReference(Seq(column.name)))
      }
    }
  }

  override def visitTableElementList(ctx: TableElementListContext): TableElementList = {
    if (ctx == null) {
      return (Nil, Nil)
    }
    withOrigin(ctx) {
      val columnDefs = new ArrayBuffer[ColumnDefinition]()
      val constraints = new ArrayBuffer[TableConstraint]()

      ctx.tableElement().asScala.foreach { element =>
        if (element.tableConstraintDefinition() != null) {
          constraints += visitTableConstraintDefinition(element.tableConstraintDefinition())
        } else {
          val (colDef, constraintOpt) = visitColDefinition(element.colDefinition())
          columnDefs += colDef
          constraintOpt.foreach(constraints += _)
        }
      }

      // check if there are multiple primary keys
      val primaryKeys = constraints.filter(_.isInstanceOf[PrimaryKeyConstraint])
      if (primaryKeys.size > 1) {
        val primaryKeyColumns =
          primaryKeys
            .map(_.asInstanceOf[PrimaryKeyConstraint]
            .columns
            .mkString("(", ", ", ")"))
            .mkString(", ")
        throw QueryParsingErrors.multiplePrimaryKeysError(ctx, primaryKeyColumns)
      }
      // If there is a primary key constraint, all the columns in the primary key are not null.
      val updatedColumns = if (primaryKeys.nonEmpty) {
        val lowerCasePkColumns = primaryKeys.head.asInstanceOf[PrimaryKeyConstraint].columns
            .map(_.toLowerCase(Locale.ROOT))
        columnDefs.map { colDef =>
          if (colDef.nullable &&
            lowerCasePkColumns.contains(colDef.name.toLowerCase(Locale.ROOT))) {
            colDef.copy(nullable = false)
          } else {
            colDef
          }
        }
      } else {
        columnDefs
      }

      (updatedColumns.toSeq, constraints.toSeq)
    }
  }

  /**
   * Create a table, returning a [[CreateTable]] or [[CreateTableAsSelect]] logical plan.
   *
   * Expected format:
   * {{{
   *   CREATE [TEMPORARY] TABLE [IF NOT EXISTS] [db_name.]table_name
   *   [USING table_provider]
   *   create_table_clauses
   *   [[AS] select_statement];
   *
   *   create_table_clauses (order insensitive):
   *     [PARTITIONED BY (partition_fields)]
   *     [OPTIONS table_property_list]
   *     [ROW FORMAT row_format]
   *     [STORED AS file_format]
   *     [CLUSTER BY (col_name, col_name, ...)]
   *     [CLUSTERED BY (col_name, col_name, ...)
   *       [SORTED BY (col_name [ASC|DESC], ...)]
   *       INTO num_buckets BUCKETS
   *     ]
   *     [LOCATION path]
   *     [COMMENT table_comment]
   *     [DEFAULT COLLATION collation_name]
   *     [TBLPROPERTIES (property_name=property_value, ...)]
   *     [DISTRIBUTED BY PARTITION]
   *     [[LOCALLY] ORDERED BY write_order_fields | UNORDERED]
   *
   *   partition_fields:
   *     col_name, transform(col_name), transform(constant, col_name), ... |
   *     col_name data_type [NOT NULL] [COMMENT col_comment], ...
   *
   *   write_order_fields:
   *     [(] {col_name | transform(col_name | constant, ...)} [ASC|DESC] [NULLS FIRST|LAST], ...
   *     [)]
   * }}}
   */
  override def visitCreateTable(ctx: CreateTableContext): LogicalPlan = withOrigin(ctx) {
    val (identifierContext, temp, ifNotExists, external) =
      visitCreateTableHeader(ctx.createTableHeader)

    val (columns, constraints) = visitTableElementList(ctx.tableElementList())

    val provider = Option(ctx.tableProvider).map(_.multipartIdentifier.getText)
    val (partTransforms, partCols, bucketSpec, properties, options, location, comment,
      collation, serdeInfo, clusterBySpec) =
      visitCreateTableClauses(ctx.createTableClauses())

    if (provider.isDefined && serdeInfo.isDefined) {
      invalidStatement(s"CREATE TABLE ... USING ... ${serdeInfo.get.describe}", ctx)
    }

    if (temp) {
      val asSelect = if (ctx.query == null) "" else " AS ..."
      operationNotAllowed(
        s"CREATE TEMPORARY TABLE ...$asSelect, use CREATE TEMPORARY VIEW instead", ctx)
    }

    val partitioning =
      partitionExpressions(partTransforms, partCols, ctx) ++
        bucketSpec.map(_.asTransform) ++
        clusterBySpec.map(_.asTransform)

    val (writeDistributionMode, writeOrdering) =
      writeSpecsFrom(ctx.createTableClauses(), partitioning)

    Option(ctx.query).map(plan) match {
      case Some(query) =>
        // CTAS path: push the identifier placeholder into the `name` slot so that
        // `CTESubstitution` sees the `CreateTableAsSelect` (a `CTEInChildren`) directly
        // and places `WithCTE` on its children (SPARK-46625). CTAS disallows constraints /
        // user-specified columns / non-reference partition columns, so we don't need the
        // identifier parts at parse time.
        if (columns.nonEmpty) {
          operationNotAllowed(
            "Schema may not be specified in a Create Table As Select (CTAS) statement", ctx)
        }
        if (partCols.nonEmpty) {
          operationNotAllowed(
            "Partition column types may not be specified in Create Table As Select (CTAS)", ctx)
        }
        if (constraints.nonEmpty) {
          operationNotAllowed(
            "Constraints may not be specified in a Create Table As Select (CTAS) statement", ctx)
        }
        val tableSpec = UnresolvedTableSpec(properties, provider, options, location, comment,
          collation, serdeInfo, external, constraints = Nil)
        val nameSlot = withIdentClause(identifierContext, identifiers =>
          withOrigin(identifierContext) { UnresolvedIdentifier(identifiers) })
        CreateTableAsSelect(nameSlot, partitioning, query, tableSpec, Map.empty, ifNotExists,
          writeDistributionMode = writeDistributionMode, writeOrdering = writeOrdering)
      case None =>
        withIdentClause(identifierContext, identifiers => {
          val namedConstraints =
            constraints.map(c => c.withTableName(identifiers.last))
          val tableSpec = UnresolvedTableSpec(properties, provider, options, location, comment,
            collation, serdeInfo, external, namedConstraints)
          val identifier = withOrigin(identifierContext) {
            UnresolvedIdentifier(identifiers)
          }
          // Note: table schema includes both the table columns list and the partition columns
          // with data type.
          val allColumns = columns ++ partCols
          CreateTable(identifier, allColumns, partitioning, tableSpec,
            ignoreIfExists = ifNotExists,
            writeDistributionMode = writeDistributionMode, writeOrdering = writeOrdering)
        })
    }
  }

  /**
   * Replace a table, returning a [[ReplaceTable]] or [[ReplaceTableAsSelect]]
   * logical plan.
   *
   * Expected format:
   * {{{
   *   [CREATE OR] REPLACE TABLE [db_name.]table_name
   *   [USING table_provider]
   *   replace_table_clauses
   *   [[AS] select_statement];
   *
   *   replace_table_clauses (order insensitive):
   *     [OPTIONS table_property_list]
   *     [PARTITIONED BY (partition_fields)]
   *     [CLUSTER BY (col_name, col_name, ...)]
   *     [CLUSTERED BY (col_name, col_name, ...)
   *       [SORTED BY (col_name [ASC|DESC], ...)]
   *       INTO num_buckets BUCKETS
   *     ]
   *     [LOCATION path]
   *     [COMMENT table_comment]
   *     [DEFAULT COLLATION collation_name]
   *     [TBLPROPERTIES (property_name=property_value, ...)]
   *     [DISTRIBUTED BY PARTITION]
   *     [[LOCALLY] ORDERED BY write_order_fields | UNORDERED]
   *
   *   partition_fields:
   *     col_name, transform(col_name), transform(constant, col_name), ... |
   *     col_name data_type [NOT NULL] [COMMENT col_comment], ...
   *
   *   write_order_fields:
   *     [(] {col_name | transform(col_name | constant, ...)} [ASC|DESC] [NULLS FIRST|LAST], ...
   *     [)]
   * }}}
   */
  override def visitReplaceTable(ctx: ReplaceTableContext): LogicalPlan = withOrigin(ctx) {
    val orCreate = ctx.replaceTableHeader().CREATE() != null
    val (partTransforms, partCols, bucketSpec, properties, options, location, comment, collation,
      serdeInfo, clusterBySpec) = visitCreateTableClauses(ctx.createTableClauses())
    val (columns, constraints) = visitTableElementList(ctx.tableElementList())
    val provider = Option(ctx.tableProvider).map(_.multipartIdentifier.getText)

    if (provider.isDefined && serdeInfo.isDefined) {
      invalidStatement(s"REPLACE TABLE ... USING ... ${serdeInfo.get.describe}", ctx)
    }

    val partitioning =
      partitionExpressions(partTransforms, partCols, ctx) ++
        bucketSpec.map(_.asTransform) ++
        clusterBySpec.map(_.asTransform)

    val identifierContext = ctx.replaceTableHeader().identifierReference()
    val (writeDistributionMode, writeOrdering) =
      writeSpecsFrom(ctx.createTableClauses(), partitioning)

    Option(ctx.query).map(plan) match {
      case Some(query) =>
        // RTAS path: push the identifier placeholder into the `name` slot (see CTAS above).
        if (columns.nonEmpty) {
          operationNotAllowed(
            "Schema may not be specified in a Replace Table As Select (RTAS) statement", ctx)
        }
        if (partCols.nonEmpty) {
          operationNotAllowed(
            "Partition column types may not be specified in Replace Table As Select (RTAS)", ctx)
        }
        if (constraints.nonEmpty) {
          operationNotAllowed(
            "Constraints may not be specified in a Replace Table As Select (RTAS) statement", ctx)
        }
        val tableSpec = UnresolvedTableSpec(properties, provider, options, location, comment,
          collation, serdeInfo, external = false, constraints = Nil)
        val nameSlot = withIdentClause(identifierContext, identifiers =>
          withOrigin(identifierContext) { UnresolvedIdentifier(identifiers) })
        ReplaceTableAsSelect(nameSlot, partitioning, query, tableSpec,
          writeOptions = Map.empty, orCreate = orCreate,
          writeDistributionMode = writeDistributionMode, writeOrdering = writeOrdering)
      case None =>
        withIdentClause(identifierContext, identifiers => {
          val namedConstraints =
            constraints.map(c => c.withTableName(identifiers.last))
          val tableSpec = UnresolvedTableSpec(properties, provider, options, location, comment,
            collation, serdeInfo, external = false, namedConstraints)
          val identifier = withOrigin(identifierContext) {
            UnresolvedIdentifier(identifiers)
          }
          // Note: table schema includes both the table columns list and the partition columns
          // with data type.
          val allColumns = columns ++ partCols
          ReplaceTable(identifier, allColumns, partitioning, tableSpec, orCreate = orCreate,
            writeDistributionMode = writeDistributionMode, writeOrdering = writeOrdering)
        })
    }
  }

  /**
   * Create a [[DropTable]] command.
   */
  override def visitDropTable(ctx: DropTableContext): LogicalPlan = withOrigin(ctx) {
    // DROP TABLE works with either a table or a temporary view.
    DropTable(
      withIdentClause(ctx.identifierReference, UnresolvedIdentifier(_, allowTemp = true)),
      ctx.EXISTS != null,
      ctx.PURGE != null)
  }

  /**
   * Create a [[DropView]] command.
   */
  override def visitDropView(ctx: DropViewContext): AnyRef = withOrigin(ctx) {
    DropView(
      withIdentClause(ctx.identifierReference, UnresolvedIdentifier(_, allowTemp = true)),
      ctx.EXISTS != null)
  }

  /**
   * Create a [[SetCatalogAndNamespace]] command.
   */
  override def visitUse(ctx: UseContext): LogicalPlan = withOrigin(ctx) {
    SetCatalogAndNamespace(withIdentClause(ctx.identifierReference, UnresolvedNamespace(_)))
  }

  /**
   * Create a [[ShowTables]] command.
   */
  override def visitShowTables(ctx: ShowTablesContext): LogicalPlan = withOrigin(ctx) {
    val ns = if (ctx.identifierReference() != null) {
      withIdentClause(ctx.identifierReference, UnresolvedNamespace(_))
    } else {
      CurrentNamespace
    }
    ShowTables(ns, Option(ctx.pattern).map(x => string(visitStringLit(x))))
  }

  /**
   * Create a [[ShowTablesExtended]] or [[ShowTablePartition]] command.
   */
  override def visitShowTableExtended(
      ctx: ShowTableExtendedContext): LogicalPlan = withOrigin(ctx) {
    Option(ctx.partitionSpec).map { spec =>
      val table = withOrigin(ctx.pattern) {
        if (ctx.identifierReference() != null) {
          withIdentClause(ctx.identifierReference(), ns => {
            val names = ns :+ string(visitStringLit(ctx.pattern))
            UnresolvedTable(names, "SHOW TABLE EXTENDED ... PARTITION ...")
          })
        } else {
          val names = Seq.empty[String] :+ string(visitStringLit(ctx.pattern))
          UnresolvedTable(names, "SHOW TABLE EXTENDED ... PARTITION ...")
        }
      }
      ShowTablePartition(table, UnresolvedPartitionSpec(visitNonOptionalPartitionSpec(spec)))
    }.getOrElse {
      val ns = if (ctx.identifierReference() != null) {
        withIdentClause(ctx.identifierReference, UnresolvedNamespace(_))
      } else {
        CurrentNamespace
      }
      ShowTablesExtended(ns, string(visitStringLit(ctx.pattern)))
    }
  }

  /**
   * Create a [[ShowViews]] command.
   */
  override def visitShowViews(ctx: ShowViewsContext): LogicalPlan = withOrigin(ctx) {
    val ns = if (ctx.identifierReference() != null) {
      withIdentClause(ctx.identifierReference, UnresolvedNamespace(_))
    } else {
      CurrentNamespace
    }
    ShowViews(ns, Option(ctx.pattern).map(x => string(visitStringLit(x))))
  }

  override def visitColPosition(ctx: ColPositionContext): ColumnPosition = {
    ctx.position.getType match {
      case SqlBaseParser.FIRST => ColumnPosition.first()
      case SqlBaseParser.AFTER => ColumnPosition.after(ctx.afterCol.getText)
    }
  }

  /**
   * Parse new column info from ADD COLUMN into a QualifiedColType.
   */
  override def visitQualifiedColTypeWithPosition(
      ctx: QualifiedColTypeWithPositionContext): QualifiedColType = withOrigin(ctx) {
    val name = typedVisit[Seq[String]](ctx.name)
    // Check that no duplicates exist among any ALTER TABLE ADD|REPLACE column options specified.
    var nullable = true
    var defaultExpression: Option[DefaultExpressionContext] = None
    var commentSpec: Option[CommentSpecContext] = None
    var colPosition: Option[ColPositionContext] = None
    val columnName = name.last
    ctx.colDefinitionDescriptorWithPosition.asScala.foreach { option =>
      blockBang(option.errorCapturingNot)

      if (option.NULL != null) {
        blockBang(option.errorCapturingNot)
        if (!nullable) {
          throw QueryParsingErrors.duplicateTableColumnDescriptor(
            option, columnName, "NOT NULL", isCreate = false)
        }
        nullable = false
      }
      Option(option.defaultExpression()).foreach { expr =>
        if (defaultExpression.isDefined) {
          throw QueryParsingErrors.duplicateTableColumnDescriptor(
            option, columnName, "DEFAULT", isCreate = false)
        }
        defaultExpression = Some(expr)
      }
      Option(option.commentSpec()).foreach { spec =>
        if (commentSpec.isDefined) {
          throw QueryParsingErrors.duplicateTableColumnDescriptor(
            option, columnName, "COMMENT", isCreate = false)
        }
        commentSpec = Some(spec)
      }
      Option(option.colPosition()).foreach { spec =>
        if (colPosition.isDefined) {
          throw QueryParsingErrors.duplicateTableColumnDescriptor(
            option, columnName, "FIRST|AFTER", isCreate = false)
        }
        colPosition = Some(spec)
      }
    }

    // Add the 'DEFAULT expression' clause in the column definition, if any, to the column metadata.
    val defaultExpr = defaultExpression.map(visitDefaultExpression).map { field =>
      if (conf.getConf(SQLConf.ENABLE_DEFAULT_COLUMNS)) {
        field
      } else {
        throw QueryParsingErrors.defaultColumnNotEnabledError(ctx)
      }
    }

    QualifiedColType(
      path = if (name.length > 1) Some(UnresolvedFieldName(name.init)) else None,
      colName = name.last,
      dataType = typedVisit[DataType](ctx.dataType),
      nullable = nullable,
      comment = commentSpec.map(visitCommentSpec),
      position = colPosition.map( pos =>
        UnresolvedFieldPosition(typedVisit[ColumnPosition](pos))),
      default = defaultExpr)
  }

  /**
   * Parse a [[AddColumns]] command.
   *
   * For example:
   * {{{
   *   ALTER TABLE table1
   *   ADD COLUMNS (col_name data_type [COMMENT col_comment], ...);
   * }}}
   */
  override def visitAddTableColumns(ctx: AddTableColumnsContext): LogicalPlan = withOrigin(ctx) {
    val colToken = if (ctx.COLUMN() != null) "COLUMN" else "COLUMNS"
    AddColumns(
      createUnresolvedTable(ctx.identifierReference, s"ALTER TABLE ... ADD $colToken"),
      ctx.columns.qualifiedColTypeWithPosition.asScala.map(typedVisit[QualifiedColType]).toSeq
    )
  }

  /**
   * Parse a [[RenameColumn]] command.
   *
   * For example:
   * {{{
   *   ALTER TABLE table1 RENAME COLUMN a.b.c TO x
   * }}}
   */
  override def visitRenameTableColumn(
      ctx: RenameTableColumnContext): LogicalPlan = withOrigin(ctx) {
    RenameColumn(
      createUnresolvedTable(ctx.table, "ALTER TABLE ... RENAME COLUMN"),
      UnresolvedFieldName(typedVisit[Seq[String]](ctx.from)),
      ctx.to.getText)
  }

  /**
   * Parse a [[AlterColumns]] command to alter a column's property.
   *
   * For example:
   * {{{
   *   ALTER TABLE table1 ALTER COLUMN a.b.c TYPE bigint
   *   ALTER TABLE table1 ALTER COLUMN a.b.c SET NOT NULL
   *   ALTER TABLE table1 ALTER COLUMN a.b.c DROP NOT NULL
   *   ALTER TABLE table1 ALTER COLUMN a.b.c COMMENT 'new comment'
   *   ALTER TABLE table1 ALTER COLUMN a.b.c FIRST
   *   ALTER TABLE table1 ALTER COLUMN a.b.c AFTER x
   *   ALTER TABLE table1 ALTER COLUMN a.b.c TYPE bigint, x COMMENT 'new comment', y FIRST
   * }}}
   */
  override def visitAlterTableAlterColumn(
      ctx: AlterTableAlterColumnContext): LogicalPlan = withOrigin(ctx) {
    val verb = if (ctx.CHANGE != null) "CHANGE" else "ALTER"
    val specs = ctx.columns.alterColumnSpec.asScala.map { spec =>
      val action = spec.alterColumnAction
      if (action == null) {
        operationNotAllowed(
          s"ALTER TABLE table $verb COLUMN requires " +
          "a TYPE, a SET/DROP, a COMMENT, or a FIRST/AFTER",
          ctx)
      }
      val dataType = if (action.dataType != null) {
        Some(typedVisit[DataType](action.dataType))
      } else {
        None
      }
      val nullable = if (action.setOrDrop != null) {
        action.setOrDrop.getType match {
          case SqlBaseParser.SET => Some(false)
          case SqlBaseParser.DROP => Some(true)
        }
      } else {
        None
      }
      val comment = if (action.commentSpec != null) {
        Some(visitCommentSpec(action.commentSpec()))
      } else {
        None
      }
      val position = if (action.colPosition != null) {
        Some(UnresolvedFieldPosition(typedVisit[ColumnPosition](action.colPosition)))
      } else {
        None
      }
      val setDefaultExpression: Option[DefaultValueExpression] =
        Option(action.defaultExpression()).map(visitDefaultExpression)

      if (setDefaultExpression.isDefined && !conf.getConf(SQLConf.ENABLE_DEFAULT_COLUMNS)) {
        throw QueryParsingErrors.defaultColumnNotEnabledError(ctx)
      }

      val dropDefault = action.dropDefault != null

      assert(Seq(dataType, nullable, comment, position, setDefaultExpression)
        .count(_.nonEmpty) == 1 || dropDefault)

      AlterColumnSpec(
        UnresolvedFieldName(typedVisit[Seq[String]](spec.column)),
        dataType,
        nullable,
        comment,
        position,
        setDefaultExpression,
        dropDefault)
    }
    AlterColumns(
      createUnresolvedTable(ctx.table, s"ALTER TABLE ... $verb COLUMN"),
      specs.toSeq)
  }

  /**
   * Parse a [[AlterColumns]] command. This is Hive SQL syntax.
   *
   * For example:
   * {{{
   *   ALTER TABLE table [PARTITION partition_spec]
   *   CHANGE [COLUMN] column_old_name column_new_name column_dataType [COMMENT column_comment]
   *   [FIRST | AFTER column_name];
   * }}}
   */
  override def visitHiveChangeColumn(ctx: HiveChangeColumnContext): LogicalPlan = withOrigin(ctx) {
    if (ctx.partitionSpec != null) {
      invalidStatement("ALTER TABLE ... PARTITION ... CHANGE COLUMN", ctx)
    }
    val columnNameParts = typedVisit[Seq[String]](ctx.colName)
    if (!conf.resolver(columnNameParts.last,
        getIdentifierText(ctx.colType().colName))) {
      throw QueryParsingErrors.changeColumnRenameUnsupportedError(ctx)
    }
    if (ctx.colType.NULL != null) {
      throw QueryParsingErrors.changeColumnNotNullUnsupportedError(ctx)
    }

    AlterColumns(
      createUnresolvedTable(ctx.table, "ALTER TABLE ... CHANGE COLUMN"),
      Seq(AlterColumnSpec(
        UnresolvedFieldName(columnNameParts),
        newDataType = Option(ctx.colType().dataType()).map(typedVisit[DataType]),
        newNullability = None,
        newComment = Option(ctx.colType().commentSpec()).map(visitCommentSpec),
        newPosition = Option(ctx.colPosition).map(
          pos => UnresolvedFieldPosition(typedVisit[ColumnPosition](pos))),
        newDefaultExpression = None)))
  }

  override def visitHiveReplaceColumns(
      ctx: HiveReplaceColumnsContext): LogicalPlan = withOrigin(ctx) {
    if (ctx.partitionSpec != null) {
      invalidStatement("ALTER TABLE ... PARTITION ... REPLACE COLUMNS", ctx)
    }
    ReplaceColumns(
      createUnresolvedTable(ctx.table, "ALTER TABLE ... REPLACE COLUMNS"),
      ctx.columns.qualifiedColTypeWithPosition.asScala.map { colType =>
        val name = typedVisit[Seq[String]](colType.name)
        if (name.length > 1) {
          throw QueryParsingErrors.replaceColumnsNestedColumnUnsupportedError(name, ctx)
        }
        var commentSpec: Option[CommentSpecContext] = None
        colType.colDefinitionDescriptorWithPosition.asScala.foreach { opt =>
          blockBang(opt.errorCapturingNot)

          if (opt.NULL != null) {
            throw QueryParsingErrors.replaceColumnsNotNullUnsupportedError(ctx)
          }
          if (opt.colPosition != null) {
            throw QueryParsingErrors.replaceColumnsColumnPositionUnsupportedError(ctx)
          }
          if (Option(opt.defaultExpression()).map(visitDefaultExpression).isDefined) {
            throw QueryParsingErrors.defaultColumnNotImplementedYetError(ctx)
          }
          Option(opt.commentSpec()).foreach { spec =>
            if (commentSpec.isDefined) {
              throw QueryParsingErrors.duplicateTableColumnDescriptor(
                opt, name.last, "COMMENT", isCreate = false, alterType = "REPLACE")
            }
            commentSpec = Some(spec)
          }
        }
        QualifiedColType(
          path = None,
          colName = name.last,
          dataType = typedVisit[DataType](colType.dataType),
          nullable = true,
          comment = commentSpec.map(visitCommentSpec),
          position = None,
          default = None)
      }.toSeq
    )
  }

  /**
   * Parse a [[DropColumns]] command.
   *
   * For example:
   * {{{
   *   ALTER TABLE table1 DROP COLUMN a.b.c
   *   ALTER TABLE table1 DROP COLUMNS a.b.c, x, y
   * }}}
   */
  override def visitDropTableColumns(
      ctx: DropTableColumnsContext): LogicalPlan = withOrigin(ctx) {
    val ifExists = ctx.EXISTS() != null
    val columnsToDrop = ctx.columns.multipartIdentifier.asScala.map(typedVisit[Seq[String]])
    DropColumns(
      createUnresolvedTable(ctx.identifierReference, "ALTER TABLE ... DROP COLUMNS"),
      columnsToDrop.map(UnresolvedFieldName(_)).toSeq,
      ifExists)
  }

  /**
   * Parse a [[AlterTableClusterBy]] command.
   *
   * For example:
   * {{{
   *   ALTER TABLE table1 CLUSTER BY (a.b.c)
   *   ALTER TABLE table1 CLUSTER BY NONE
   * }}}
   */
  override def visitAlterClusterBy(ctx: AlterClusterByContext): LogicalPlan = withOrigin(ctx) {
    val table = createUnresolvedTable(ctx.identifierReference, "ALTER TABLE ... CLUSTER BY")
    if (ctx.NONE() != null) {
      AlterTableClusterBy(table, None)
    } else {
      assert(ctx.clusterBySpec() != null)
      AlterTableClusterBy(table, Some(visitClusterBySpec(ctx.clusterBySpec())))
    }
  }

  /**
   * Parse a [[AlterTableCollation]] command.
   *
   * For example:
   * {{{
   *   ALTER TABLE table1 DEFAULT COLLATION name
   * }}}
   */
  override def visitAlterTableCollation(ctx: AlterTableCollationContext): LogicalPlan =
    withOrigin(ctx) {
      val table = createUnresolvedTable(
        ctx.identifierReference, "ALTER TABLE ... DEFAULT COLLATION")
      AlterTableCollation(table, visitCollationSpec(ctx.collationSpec()))
    }

  override def visitTableConstraintDefinition(
      ctx: TableConstraintDefinitionContext): TableConstraint =
    withOrigin(ctx) {
      val name = if (ctx.name != null) {
        getIdentifierText(ctx.name)
      } else {
        null
      }
      val constraintCharacteristic =
        visitConstraintCharacteristics(ctx.constraintCharacteristic().asScala.toSeq)
      val expr =
        visitTableConstraint(ctx.tableConstraint()).asInstanceOf[TableConstraint]

      expr.withUserProvidedName(name).withUserProvidedCharacteristic(constraintCharacteristic)
  }

  override def visitCheckConstraint(ctx: CheckConstraintContext): CheckConstraint =
    withOrigin(ctx) {
      val condition = getOriginalText(ctx.expr)
      CheckConstraint(
        child = expression(ctx.booleanExpression()),
        condition = condition)
    }

  /**
   * Whether a write that parses the condition of a CHECK constraint again can resolve it
   * differently from the ALTER TABLE, so that the constraint keeps its predicate; see
   * `CheckConstraint.withPredicateDecision`. A keyword such as `current_date` or `user` without
   * parentheses parses as a name, or as the function under
   * `spark.sql.ansi.enforceReservedKeywords`, which is the only way the parser builds these
   * functions.
   */
  private def keepsCheckPredicate(condition: Expression): Boolean = {
    val names = condition.collect {
      case u: UnresolvedAttribute => u.nameParts
      case v: UnresolvedNamedLambdaVariable => v.nameParts
    }
    condition.containsAnyPattern(PARAMETER, UNRESOLVED_IDENTIFIER) ||
      names.exists(n => n.length > 1 || LiteralFunctionResolution.isLiteralFunction(n)) ||
      condition.exists {
        case _: CurrentDate | _: CurrentTimestamp | _: CurrentTime | _: CurrentUser => true
        case _ => false
      }
  }

  override def visitUniqueConstraint(ctx: UniqueConstraintContext): TableConstraint =
    withOrigin(ctx) {
      val columns = visitIdentifierList(ctx.identifierList())
      visitUniqueSpec(ctx.uniqueSpec(), columns)
    }

  override def visitForeignKeyConstraint(ctx: ForeignKeyConstraintContext): TableConstraint =
    withOrigin(ctx) {
      val columns = visitIdentifierList(ctx.identifierList())
      val (parentTableId, parentColumns) = visitReferenceSpec(ctx.referenceSpec())
      ForeignKeyConstraint(
        childColumns = columns,
        parentTableId = parentTableId,
        parentColumns = parentColumns)
    }

  private def visitConstraintCharacteristics(
      constraintCharacteristics: Seq[ConstraintCharacteristicContext]): ConstraintCharacteristic = {
    var enforcement: Option[String] = None
    var rely: Option[String] = None
    constraintCharacteristics.foreach {
      case e if e.enforcedCharacteristic() != null =>
        val text = getOriginalText(e.enforcedCharacteristic()).toUpperCase(Locale.ROOT)
        if (enforcement.isDefined) {
          val invalidCharacteristics = s"${enforcement.get}, $text"
          throw QueryParsingErrors.invalidConstraintCharacteristics(
            e.enforcedCharacteristic(), invalidCharacteristics)
        } else {
          enforcement = Some(text)
        }

      case r if r.relyCharacteristic() != null =>
        val text = r.relyCharacteristic().getText.toUpperCase(Locale.ROOT)
        if (rely.isDefined) {
          val invalidCharacteristics = s"${rely.get}, $text"
          throw QueryParsingErrors.invalidConstraintCharacteristics(
            r.relyCharacteristic(), invalidCharacteristics)
        } else {
          rely = Some(text)
        }
    }
    ConstraintCharacteristic(enforcement.map(_ == "ENFORCED"), rely.map(_ == "RELY"))
  }

  /**
   * Parse an [[AddConstraint]] command.
   *
   * For example:
   * {{{
   *   ALTER TABLE table1 CONSTRAINT constraint_name CHECK (a > 0)
   * }}}
   */
  override def visitAddTableConstraint(ctx: AddTableConstraintContext): LogicalPlan =
    withOrigin(ctx) {
      val tableConstraint = visitTableConstraintDefinition(ctx.tableConstraintDefinition())
      withIdentClause(ctx.identifierReference, identifiers => {
        val namedConstraint = tableConstraint.withTableName(identifiers.last)
        namedConstraint match {
          case c: CheckConstraint =>
            val relation = createUnresolvedRelation(ctx.identifierReference)
            val child = Filter(Not(c.child), relation)
            val check = if (keepsCheckPredicate(c.child)) c.copy(omitPredicate = Some(false)) else c
            AddCheckConstraint(child, check)
          case _ =>
            val child = UnresolvedTable(identifiers, "ALTER TABLE ... ADD CONSTRAINT")
            AddConstraint(child, namedConstraint)
        }
      })
    }

  /**
   * Parse a [[DropConstraint]] command.
   *
   * For example:
   * {{{
   *   ALTER TABLE table1 DROP CONSTRAINT constraint_name
   * }}}
   */
  override def visitDropTableConstraint(ctx: DropTableConstraintContext): LogicalPlan =
    withOrigin(ctx) {
      val table = createUnresolvedTable(
        ctx.identifierReference, "ALTER TABLE ... DROP CONSTRAINT")
      DropConstraint(
          table,
          getIdentifierText(ctx.name),
          ifExists = ctx.EXISTS() != null,
          cascade = ctx.CASCADE() != null)
    }

  /**
   * Parse [[SetViewProperties]] or [[SetTableProperties]] commands.
   *
   * For example:
   * {{{
   *   ALTER TABLE table SET TBLPROPERTIES ('table_property' = 'property_value');
   *   ALTER VIEW view SET TBLPROPERTIES ('table_property' = 'property_value');
   * }}}
   */
  override def visitSetTableProperties(
      ctx: SetTablePropertiesContext): LogicalPlan = withOrigin(ctx) {
    val properties = visitPropertyKeyValues(ctx.propertyList)
    val cleanedTableProperties = cleanTableProperties(ctx, properties)
    if (ctx.VIEW != null) {
      SetViewProperties(
        createUnresolvedView(
          ctx.identifierReference,
          commandName = "ALTER VIEW ... SET TBLPROPERTIES",
          allowTemp = false,
          suggestAlternative = true),
        cleanedTableProperties)
    } else {
      SetTableProperties(
        createUnresolvedTable(
          ctx.identifierReference,
          "ALTER TABLE ... SET TBLPROPERTIES",
          true),
        cleanedTableProperties)
    }
  }

  /**
   * Parse [[UnsetViewProperties]] or [[UnsetTableProperties]] commands.
   *
   * For example:
   * {{{
   *   ALTER TABLE table UNSET TBLPROPERTIES [IF EXISTS] ('comment', 'key');
   *   ALTER VIEW view UNSET TBLPROPERTIES [IF EXISTS] ('comment', 'key');
   * }}}
   */
  override def visitUnsetTableProperties(
      ctx: UnsetTablePropertiesContext): LogicalPlan = withOrigin(ctx) {
    val properties = visitPropertyKeys(ctx.propertyList)
    val cleanedProperties = cleanTableProperties(ctx, properties.map(_ -> "").toMap).keys.toSeq

    val ifExists = ctx.EXISTS != null
    if (ctx.VIEW != null) {
      UnsetViewProperties(
        createUnresolvedView(
          ctx.identifierReference,
          commandName = "ALTER VIEW ... UNSET TBLPROPERTIES",
          allowTemp = false,
          suggestAlternative = true),
        cleanedProperties,
        ifExists)
    } else {
      UnsetTableProperties(
        createUnresolvedTable(
          ctx.identifierReference,
          "ALTER TABLE ... UNSET TBLPROPERTIES",
          true),
        cleanedProperties,
        ifExists)
    }
  }

  /**
   * Create an [[SetTableLocation]] command.
   *
   * For example:
   * {{{
   *   ALTER TABLE table_name [PARTITION partition_spec] SET LOCATION "loc";
   * }}}
   */
  override def visitSetTableLocation(ctx: SetTableLocationContext): LogicalPlan = withOrigin(ctx) {
    SetTableLocation(
      createUnresolvedTable(
        ctx.identifierReference,
        "ALTER TABLE ... SET LOCATION ..."),
      Option(ctx.partitionSpec).map(visitNonOptionalPartitionSpec),
      visitLocationSpec(ctx.locationSpec))
  }

  /**
   * Create an [[AnalyzeTable]], or an [[AnalyzeColumn]].
   * Example SQL for analyzing a table or a set of partitions :
   * {{{
   *   ANALYZE TABLE multi_part_name [PARTITION (partcol1[=val1], partcol2[=val2], ...)]
   *   COMPUTE STATISTICS [NOSCAN];
   * }}}
   *
   * Example SQL for analyzing columns :
   * {{{
   *   ANALYZE TABLE multi_part_name COMPUTE STATISTICS FOR COLUMNS column1, column2;
   * }}}
   *
   * Example SQL for analyzing all columns of a table:
   * {{{
   *   ANALYZE TABLE multi_part_name COMPUTE STATISTICS FOR ALL COLUMNS;
   * }}}
   */
  override def visitAnalyze(ctx: AnalyzeContext): LogicalPlan = withOrigin(ctx) {
    def checkPartitionSpec(): Unit = {
      if (ctx.partitionSpec != null) {
        logWarning(
          log"Partition specification is ignored when collecting column statistics: " +
            log"${MDC(PARTITION_SPECIFICATION, ctx.partitionSpec.getText)}")
      }
    }
    if (ctx.simpleIdentifier != null &&
        ctx.simpleIdentifier.getText.toLowerCase(Locale.ROOT) != "noscan") {
      throw QueryParsingErrors.computeStatisticsNotExpectedError(ctx.simpleIdentifier)
    }

    if (ctx.ALL() != null) {
      checkPartitionSpec()
      AnalyzeColumn(
        createUnresolvedTableOrView(ctx.identifierReference, "ANALYZE TABLE ... FOR ALL COLUMNS"),
        None,
        allColumns = true)
    } else if (ctx.identifierSeq() == null) {
      val partitionSpec = if (ctx.partitionSpec != null) {
        visitPartitionSpec(ctx.partitionSpec)
      } else {
        Map.empty[String, Option[String]]
      }
      AnalyzeTable(
        createUnresolvedTableOrView(
          ctx.identifierReference,
          "ANALYZE TABLE",
          allowTempView = false),
        partitionSpec,
        noScan = ctx.simpleIdentifier != null)
    } else {
      checkPartitionSpec()
      AnalyzeColumn(
        createUnresolvedTableOrView(ctx.identifierReference, "ANALYZE TABLE ... FOR COLUMNS ..."),
        Option(visitIdentifierSeq(ctx.identifierSeq())),
        allColumns = false)
    }
  }

  /**
   * Create an [[AnalyzeTables]].
   * Example SQL for analyzing all tables in default database:
   * {{{
   *   ANALYZE TABLES IN default COMPUTE STATISTICS;
   * }}}
   */
  override def visitAnalyzeTables(ctx: AnalyzeTablesContext): LogicalPlan = withOrigin(ctx) {
    if (ctx.simpleIdentifier != null &&
      ctx.simpleIdentifier.getText.toLowerCase(Locale.ROOT) != "noscan") {
      throw QueryParsingErrors.computeStatisticsNotExpectedError(ctx.simpleIdentifier())
    }
    val ns = if (ctx.identifierReference() != null) {
      withIdentClause(ctx.identifierReference, UnresolvedNamespace(_))
    } else {
      CurrentNamespace
    }
    AnalyzeTables(ns, noScan = ctx.simpleIdentifier != null)
  }

  /**
   * Create a [[RepairTable]].
   *
   * For example:
   * {{{
   *   [MSCK] REPAIR TABLE multi_part_name [{ADD|DROP|SYNC} PARTITIONS]
   * }}}
   */
  override def visitRepairTable(ctx: RepairTableContext): LogicalPlan = withOrigin(ctx) {
    val (enableAddPartitions, enableDropPartitions, option) =
      if (ctx.SYNC() != null) {
        (true, true, " ... SYNC PARTITIONS")
      } else if (ctx.DROP() != null) {
        (false, true, " ... DROP PARTITIONS")
      } else if (ctx.ADD() != null) {
        (true, false, " ... ADD PARTITIONS")
      } else {
        (true, false, "")
      }
    RepairTable(
      createUnresolvedTable(ctx.identifierReference, s"MSCK REPAIR TABLE$option"),
      enableAddPartitions,
      enableDropPartitions)
  }

  /**
   * Create a [[LoadData]].
   *
   * For example:
   * {{{
   *   LOAD DATA [LOCAL] INPATH 'filepath' [OVERWRITE] INTO TABLE multi_part_name
   *   [PARTITION (partcol1=val1, partcol2=val2 ...)]
   * }}}
   */
  override def visitLoadData(ctx: LoadDataContext): LogicalPlan = withOrigin(ctx) {
    LoadData(
      child = createUnresolvedTable(ctx.identifierReference, "LOAD DATA"),
      path = string(visitStringLit(ctx.path)),
      isLocal = ctx.LOCAL != null,
      isOverwrite = ctx.OVERWRITE != null,
      partition = Option(ctx.partitionSpec).map(visitNonOptionalPartitionSpec)
    )
  }

  /**
   * Creates a [[ShowCreateTable]]
   */
  override def visitShowCreateTable(ctx: ShowCreateTableContext): LogicalPlan = withOrigin(ctx) {
    ShowCreateTable(
      createUnresolvedTableOrView(
        ctx.identifierReference,
        "SHOW CREATE TABLE",
        allowTempView = false),
      ctx.SERDE != null)
  }

  /**
   * Create a [[CacheTable]] or [[CacheTableAsSelect]].
   *
   * For example:
   * {{{
   *   CACHE [LAZY] TABLE multi_part_name
   *   [OPTIONS tablePropertyList] [[AS] query]
   * }}}
   */
  override def visitCacheTable(ctx: CacheTableContext): LogicalPlan = withOrigin(ctx) {
    val options = Option(ctx.options).map(visitPropertyKeyValues).getOrElse(Map.empty)
    val isLazy = ctx.LAZY != null
    Option(ctx.query).map(plan) match {
      case Some(query) =>
        // Disallow parameter markers in the query of the cache.
        // We need this limitation because we store the original query text, pre substitution.
        // To lift this we would need to reconstitute the query with parameter markers replaced
        // with the values given at CACHE TABLE time, or we would need to store the parameter
        // values alongside the text. The same rule can be found in CREATE VIEW builder.
        checkInvalidParameter(query, "the query of CACHE TABLE")
        // `CacheTableAsSelect.tempViewName` is an `Expression` slot: a `Literal` for direct
        // identifiers and `IDENTIFIER('literal-string')`, or an
        // `ExpressionWithUnresolvedIdentifier` for `IDENTIFIER(<non-literal>)`. Building the name
        // as an expression avoids the wrap-the-whole-command form (where the
        // `PlanWithUnresolvedIdentifier` would wrap the entire `CacheTableAsSelect`), which is the
        // last shape that motivated the `WithCTE(<command>, _)` workaround chain in SPARK-46625.
        val nameExpr = buildCacheTableAsSelectName(ctx.identifierReference, ctx)
        CacheTableAsSelect(nameExpr, query, source(ctx.query()), isLazy, options)
      case None =>
        withIdentClause(ctx.identifierReference, ident => {
          CacheTable(
            createUnresolvedRelation(
              ctx.identifierReference,
              ident,
              None,
              writePrivileges = Set.empty,
              isStreaming = false),
            ident, isLazy, options)
        })
    }
  }

  /**
   * Build the `tempViewName` expression for a `CACHE TABLE ... AS SELECT` command from an
   * `identifierReference` context.
   *
   * `CacheTableAsSelect` requires a single-part temp view name (no catalog/namespace). For direct
   * identifiers and `IDENTIFIER('literal-string')` we validate this at parse time and produce a
   * non-null string `Literal`. For `IDENTIFIER(<non-literal>)` we emit an
   * `ExpressionWithUnresolvedIdentifier` whose builder validates the single-part invariant when
   * the identifier expression is resolved.
   */
  private def buildCacheTableAsSelectName(
      ctx: IdentifierReferenceContext,
      parentCtx: CacheTableContext): Expression = {
    // Use the outer `parentCtx` for the multi-part error so the query context points at the
    // whole `CACHE TABLE ... AS ...` statement, not just the identifier reference. The caller
    // (`visitCacheTable`) already has `withOrigin(parentCtx)` in scope.
    def singlePart(parts: Seq[String]): String = {
      if (parts.length > 1) {
        throw QueryParsingErrors.addCatalogInCacheTableAsSelectNotAllowedError(
          parts, parentCtx)
      }
      parts.head
    }
    val exprCtx = ctx.expression
    if (exprCtx != null) {
      expression(exprCtx) match {
        case Literal(value, _: StringType) if value != null =>
          Literal(singlePart(parseMultipartIdentifier(value.toString)))
        case expr =>
          new ExpressionWithUnresolvedIdentifier(
            withOrigin(exprCtx) { expr },
            parts => Literal(singlePart(parts)))
      }
    } else {
      Literal(singlePart(visitMultipartIdentifier(ctx.multipartIdentifier)))
    }
  }

  /**
   * Create an [[UncacheTable]] logical plan.
   */
  override def visitUncacheTable(ctx: UncacheTableContext): LogicalPlan = withOrigin(ctx) {
    UncacheTable(createUnresolvedRelation(ctx.identifierReference), ctx.EXISTS != null)
  }

  /**
   * Create a [[TruncateTable]] command.
   *
   * For example:
   * {{{
   *   TRUNCATE TABLE multi_part_name [PARTITION (partcol1=val1, partcol2=val2 ...)]
   * }}}
   */
  override def visitTruncateTable(ctx: TruncateTableContext): LogicalPlan = withOrigin(ctx) {
    val table = createUnresolvedTable(ctx.identifierReference, "TRUNCATE TABLE")
    Option(ctx.partitionSpec).map { spec =>
      TruncatePartition(table, UnresolvedPartitionSpec(visitNonOptionalPartitionSpec(spec)))
    }.getOrElse(TruncateTable(table))
  }

  /**
   * A command for users to list the partition names of a table. If partition spec is specified,
   * partitions that match the spec are returned. Otherwise an empty result set is returned.
   *
   * This function creates a [[ShowPartitions]] logical plan
   *
   * The syntax of using this command in SQL is:
   * {{{
   *   SHOW PARTITIONS multi_part_name [partition_spec];
   * }}}
   */
  override def visitShowPartitions(ctx: ShowPartitionsContext): LogicalPlan = withOrigin(ctx) {
    val partitionKeys = Option(ctx.partitionSpec).map { specCtx =>
      UnresolvedPartitionSpec(visitNonOptionalPartitionSpec(specCtx), None)
    }
    ShowPartitions(
      createUnresolvedTable(ctx.identifierReference, "SHOW PARTITIONS"),
      partitionKeys)
  }

  /**
   * Create a [[RefreshTable]].
   *
   * For example:
   * {{{
   *   REFRESH TABLE multi_part_name
   * }}}
   */
  override def visitRefreshTable(ctx: RefreshTableContext): LogicalPlan = withOrigin(ctx) {
    RefreshTable(createUnresolvedTableOrView(ctx.identifierReference, "REFRESH TABLE"))
  }

  /**
   * A command for users to list the column names for a table.
   * This function creates a [[ShowColumns]] logical plan.
   *
   * The syntax of using this command in SQL is:
   * {{{
   *   SHOW COLUMNS (FROM | IN) tableName=multipartIdentifier
   *        ((FROM | IN) namespace=multipartIdentifier)?
   * }}}
   */
  override def visitShowColumns(ctx: ShowColumnsContext): LogicalPlan = withOrigin(ctx) {
    withIdentClause(ctx.table, ident => {
      val table = createUnresolvedTableOrView(
        ctx.table,
        ident,
        "SHOW COLUMNS",
        allowTempView = true)
      val namespace = Option(ctx.ns).map(visitMultipartIdentifier)
      // Use namespace only if table name doesn't specify it. If namespace is already specified
      // in the table name, it's checked against the given namespace after table/view is resolved.
      val tableWithNamespace = if (namespace.isDefined && table.multipartIdentifier.length == 1) {
        CurrentOrigin.withOrigin(table.origin) {
          table.copy(multipartIdentifier = namespace.get ++ table.multipartIdentifier)
        }
      } else {
        table
      }
      ShowColumns(tableWithNamespace, namespace)
    })
  }

  /**
   * Create an [[RecoverPartitions]]
   *
   * For example:
   * {{{
   *   ALTER TABLE multi_part_name RECOVER PARTITIONS;
   * }}}
   */
  override def visitRecoverPartitions(
      ctx: RecoverPartitionsContext): LogicalPlan = withOrigin(ctx) {
    RecoverPartitions(
      createUnresolvedTable(
        ctx.identifierReference,
        "ALTER TABLE ... RECOVER PARTITIONS"))
  }

  /**
   * Create an [[AddPartitions]].
   *
   * For example:
   * {{{
   *   ALTER TABLE multi_part_name ADD [IF NOT EXISTS] PARTITION spec [LOCATION 'loc1']
   *   ALTER VIEW multi_part_name ADD [IF NOT EXISTS] PARTITION spec
   * }}}
   *
   * ALTER VIEW ... ADD PARTITION ... is not supported because the concept of partitioning
   * is associated with physical tables
   */
  override def visitAddTablePartition(
      ctx: AddTablePartitionContext): LogicalPlan = withOrigin(ctx) {
    if (ctx.VIEW != null) {
      invalidStatement("ALTER VIEW ... ADD PARTITION", ctx)
    }
    // Create partition spec to location mapping.
    val specsAndLocs = ctx.partitionSpecLocation.asScala.map { splCtx =>
      val spec = visitNonOptionalPartitionSpec(splCtx.partitionSpec)
      val location = Option(splCtx.locationSpec).map(visitLocationSpec)
      UnresolvedPartitionSpec(spec, location)
    }
    blockBang(ctx.errorCapturingNot)
    AddPartitions(
      createUnresolvedTable(
        ctx.identifierReference,
        "ALTER TABLE ... ADD PARTITION ..."),
      specsAndLocs.toSeq,
      ctx.EXISTS != null)
  }

  /**
   * Create an [[RenamePartitions]]
   *
   * For example:
   * {{{
   *   ALTER TABLE multi_part_name PARTITION spec1 RENAME TO PARTITION spec2;
   * }}}
   */
  override def visitRenameTablePartition(
      ctx: RenameTablePartitionContext): LogicalPlan = withOrigin(ctx) {
    RenamePartitions(
      createUnresolvedTable(
        ctx.identifierReference,
        "ALTER TABLE ... RENAME TO PARTITION"),
      UnresolvedPartitionSpec(visitNonOptionalPartitionSpec(ctx.from)),
      UnresolvedPartitionSpec(visitNonOptionalPartitionSpec(ctx.to)))
  }

  /**
   * Create an [[DropPartitions]]
   *
   * For example:
   * {{{
   *   ALTER TABLE multi_part_name DROP [IF EXISTS] PARTITION spec1[, PARTITION spec2, ...]
   *     [PURGE];
   *   ALTER VIEW view DROP [IF EXISTS] PARTITION spec1[, PARTITION spec2, ...];
   * }}}
   *
   * ALTER VIEW ... DROP PARTITION ... is not supported because the concept of partitioning
   * is associated with physical tables
   */
  override def visitDropTablePartitions(
      ctx: DropTablePartitionsContext): LogicalPlan = withOrigin(ctx) {
    if (ctx.VIEW != null) {
      invalidStatement("ALTER VIEW ... DROP PARTITION", ctx)
    }
    val partSpecs = ctx.partitionSpec.asScala.map(visitNonOptionalPartitionSpec)
      .map(spec => UnresolvedPartitionSpec(spec))
    DropPartitions(
      createUnresolvedTable(
        ctx.identifierReference,
        "ALTER TABLE ... DROP PARTITION ..."),
      partSpecs.toSeq,
      ifExists = ctx.EXISTS != null,
      purge = ctx.PURGE != null)
  }

  /**
   * Create an [[SetTableSerDeProperties]]
   *
   * For example:
   * {{{
   *   ALTER TABLE multi_part_name [PARTITION spec] SET SERDE serde_name
   *     [WITH SERDEPROPERTIES props];
   *   ALTER TABLE multi_part_name [PARTITION spec] SET SERDEPROPERTIES serde_properties;
   * }}}
   */
  override def visitSetTableSerDe(ctx: SetTableSerDeContext): LogicalPlan = withOrigin(ctx) {
    SetTableSerDeProperties(
      createUnresolvedTable(
        ctx.identifierReference,
        "ALTER TABLE ... SET [SERDE|SERDEPROPERTIES]",
        true),
      Option(ctx.stringLit).map(x => string(visitStringLit(x))),
      Option(ctx.propertyList).map(visitPropertyKeyValues),
      // TODO a partition spec is allowed to have optional values. This is currently violated.
      Option(ctx.partitionSpec).map(visitNonOptionalPartitionSpec))
  }

  /**
   * Alter the query of a view. This creates a [[AlterViewAs]]
   *
   * For example:
   * {{{
   *   ALTER VIEW multi_part_name AS SELECT ...;
   * }}}
   */
  override def visitAlterViewQuery(ctx: AlterViewQueryContext): LogicalPlan = withOrigin(ctx) {
    AlterViewAs(
      createUnresolvedView(ctx.identifierReference, "ALTER VIEW ... AS"),
      originalText = source(ctx.query),
      query = plan(ctx.query))
  }

  /**
   * Defined the schema binding mode during CREATE or ALTER VIEW.
   * The method also accept a NULL context, in which case it will return the session default
   *
   * {{{
   *   WITH SCHEMA [ BINDING | COMPENSATION | TYPE EVOLUTION | EVOLUTION ]
   * }}}
   */
  override def visitSchemaBinding(ctx: SchemaBindingContext): ViewSchemaMode = {
    if (ctx == null) {
      // No schema binding specified, return the session default
      if (conf.viewSchemaBindingEnabled) {
        if (conf.viewSchemaCompensation) {
          SchemaCompensation
        } else {
          SchemaBinding
        }
      } else {
        SchemaUnsupported
      }
    } else if (!conf.viewSchemaBindingEnabled) {
      // If the feature is disabled, throw an exception
      withOrigin(ctx) {
        throw new ParseException(
          errorClass = "FEATURE_NOT_ENABLED",
          messageParameters = Map("featureName" -> "VIEW ... WITH SCHEMA ...",
            "configKey" -> "spark.sql.legacy.viewSchemaBindingMode",
            "configValue" -> "true"),
          ctx)
      }
    } else if (ctx.COMPENSATION != null) {
      SchemaCompensation
    } else if (ctx.TYPE != null) {
      SchemaTypeEvolution
    } else if (ctx.EVOLUTION != null) {
      SchemaEvolution
    } else {
      SchemaBinding
    }
  }

  /**
   * Alter the schema binding of a view. This creates a [[AlterViewSchemaBinding]]
   *
   * For example:
   * {{{
   *   ALTER VIEW multi_part_name WITH SCHEMA ...;
   * }}}
   */
  override def visitAlterViewSchemaBinding(ctx: AlterViewSchemaBindingContext): LogicalPlan
  = withOrigin(ctx) {
    AlterViewSchemaBinding(
      createUnresolvedView(ctx.identifierReference, "ALTER VIEW ... WITH SCHEMA ..."),
      viewSchemaMode = visitSchemaBinding(ctx.schemaBinding))
  }

  /**
   * Create a [[RenameTable]] command.
   *
   * For example:
   * {{{
   *   ALTER TABLE multi_part_name1 RENAME TO multi_part_name2;
   *   ALTER VIEW multi_part_name1 RENAME TO multi_part_name2;
   * }}}
   */
  override def visitRenameTable(ctx: RenameTableContext): LogicalPlan = withOrigin(ctx) {
    val isView = ctx.VIEW != null
    val relationStr = if (isView) "VIEW" else "TABLE"
    RenameTable(
      createUnresolvedTableOrView(ctx.from, s"ALTER $relationStr ... RENAME TO"),
      visitMultipartIdentifier(ctx.to),
      isView)
  }

  /**
   * A command for users to list the properties for a table. If propertyKey is specified, the value
   * for the propertyKey is returned. If propertyKey is not specified, all the keys and their
   * corresponding values are returned.
   * The syntax of using this command in SQL is:
   * {{{
   *   SHOW TBLPROPERTIES multi_part_name[('propertyKey')];
   * }}}
   */
  override def visitShowTblProperties(
      ctx: ShowTblPropertiesContext): LogicalPlan = withOrigin(ctx) {
    ShowTableProperties(
      createUnresolvedTableOrView(ctx.table, "SHOW TBLPROPERTIES"),
      Option(ctx.key).map(visitPropertyKeyOrStringLit))
  }

  /**
   * Create a plan for a DESCRIBE FUNCTION statement.
   */
  override def visitDescribeFunction(ctx: DescribeFunctionContext): LogicalPlan = withOrigin(ctx) {
    import ctx._

    if (describeFuncName.identifierReference() == null) {
      val functionName =
        if (describeFuncName.stringLit() != null) {
          Seq(string(visitStringLit(describeFuncName.stringLit())))
        } else {
          Seq(describeFuncName.getText)
        }
      DescribeFunction(
        createUnresolvedFunctionName(describeFuncName, functionName, "DESCRIBE FUNCTION"),
        EXTENDED != null)
    } else {
      DescribeFunction(
        withIdentClause(
          describeFuncName.identifierReference(),
          createUnresolvedFunctionName(describeFuncName.identifierReference, _, "DESCRIBE FUNCTION")
        ),
        EXTENDED != null)
    }
  }

  /**
   * Create a plan for a SHOW FUNCTIONS command.
   */
  override def visitShowFunctions(ctx: ShowFunctionsContext): LogicalPlan = withOrigin(ctx) {
    // Function scope uses simpleIdentifier, so .getText() is correct.
    val scope = Option(ctx.functionScope)
    val (userScope, systemScope) = scope.map(_.getText.toLowerCase(Locale.ROOT)) match {
        case None | Some("all") => (true, true)
        case Some("system") => (false, true)
        case Some("user") => (true, false)
        case Some(x) =>
          throw QueryParsingErrors.showFunctionsUnsupportedError(x, ctx.functionScope)
    }

    val legacy = Option(ctx.legacy).map(visitMultipartIdentifier)
    val pattern = Option(ctx.pattern).map(x => string(visitStringLit(x))).orElse(legacy.map(_.last))

    if (ctx.ns != null) {
      if (legacy.isDefined) {
        throw QueryParsingErrors.showFunctionsInvalidPatternError(ctx.legacy.getText, ctx.legacy)
      }
      ShowFunctions(
        withIdentClause(ctx.ns, UnresolvedNamespace(_)),
        userScope, systemScope, pattern)
    } else if (legacy.isDefined) {
      val ns = if (legacy.get.length > 1) {
        UnresolvedNamespace(legacy.get.dropRight(1))
      } else {
        CurrentNamespace
      }
      ShowFunctions(ns, userScope, systemScope, pattern)
    } else {
      ShowFunctions(CurrentNamespace, userScope, systemScope, pattern)
    }
  }

  override def visitRefreshFunction(ctx: RefreshFunctionContext): LogicalPlan = withOrigin(ctx) {
    val identCtx = ctx.identifierReference
    RefreshFunction(
      withIdentClause(identCtx, createUnresolvedIdentifier(identCtx, _)))
  }

  override def visitCommentNamespace(ctx: CommentNamespaceContext): LogicalPlan = withOrigin(ctx) {
    val comment = visitComment(ctx.comment)
    CommentOnNamespace(withIdentClause(ctx.identifierReference, UnresolvedNamespace(_)), comment)
  }

  override def visitCommentTable(ctx: CommentTableContext): LogicalPlan = withOrigin(ctx) {
    val comment = visitComment(ctx.comment)
    CommentOnTable(createUnresolvedTable(ctx.identifierReference, "COMMENT ON TABLE"), comment)
  }

  override def visitCommentColumn(ctx: CommentColumnContext): LogicalPlan = withOrigin(ctx) {
    // Each column comment is either a new comment value, or `IS NULL` which removes the existing
    // comment. `IS NULL` and `IS ''` are distinguished here: the former yields None (removal), the
    // latter Some("") (an empty comment). The `comment` grammar rule is `stringLit | NULL`, so a
    // missing `stringLit()` means `IS NULL`.
    def commentOf(c: CommentContext): Option[String] =
      Option(c.stringLit()).map(s => string(visitStringLit(s)))

    def alterColumnSpec(column: Seq[String], comment: Option[String]): AlterColumnSpec =
      AlterColumnSpec(
        UnresolvedFieldName(column),
        newDataType = None,
        newNullability = None,
        newComment = comment,
        newPosition = None,
        newDefaultExpression = None,
        dropComment = comment.isEmpty)

    // Only tables are supported: downstream rules (ResolveFieldNameAndPosition, CheckAnalysis,
    // DataSourceV2Strategy) all expect a ResolvedTable, so a view target must be rejected during
    // resolution. UnresolvedTable resolves only to a table and reports EXPECT_TABLE_NOT_VIEW
    // otherwise, matching COMMENT ON TABLE and ALTER TABLE ... ALTER COLUMN.
    if (ctx.columnComment != null) {
      // COMMENT ON COLUMN table.column IS 'comment'
      val identifiers = visitMultipartIdentifier(ctx.columnComment.column)
      if (identifiers.size < 2) {
        throw new ParseException("INVALID_SQL_SYNTAX.COMMENT_ON_COLUMN_INCORRECT_IDENTIFIER", ctx)
      }
      val tableId = identifiers.dropRight(1)
      val columnId = identifiers.takeRight(1)
      val spec = alterColumnSpec(columnId, commentOf(ctx.columnComment.comment))
      AlterColumns(
        UnresolvedTable(tableId, "COMMENT ON COLUMN"), Seq(spec), fromCommentOn = true)
    } else {
      // COMMENT ON TABLE table COLUMN (column1 IS 'comment1', column2 IS 'comment2', ...)
      // The table target is an identifierReference, so it also supports IDENTIFIER(...) clauses.
      val specs = ctx.columns.columnComment.asScala.map { c =>
        alterColumnSpec(visitMultipartIdentifier(c.column), commentOf(c.comment))
      }.toSeq
      withIdentClause(
        ctx.identifierReference,
        tableId =>
          AlterColumns(
            UnresolvedTable(tableId, "COMMENT ON TABLE ... COLUMN"), specs,
            fromCommentOn = true))
    }
  }

  override def visitComment (ctx: CommentContext): String = {
    Option(ctx.stringLit()).map(s => string(visitStringLit(s))).getOrElse("")
  }

  /**
   * Create an index, returning a [[CreateIndex]] logical plan.
   * For example:
   * {{{
   * CREATE INDEX index_name ON [TABLE] table_name [USING index_type] (column_index_property_list)
   *   [OPTIONS indexPropertyList]
   *   column_index_property_list: column_name [OPTIONS(indexPropertyList)]  [ ,  . . . ]
   *   indexPropertyList: index_property_name [= index_property_value] [ ,  . . . ]
   * }}}
   */
  override def visitCreateIndex(ctx: CreateIndexContext): LogicalPlan = withOrigin(ctx) {
    val (indexName, indexType) = if (ctx.identifier.size() == 1) {
      (ctx.identifier(0).getText, "")
    } else {
      (ctx.identifier(0).getText, ctx.identifier(1).getText)
    }

    val columns = ctx.columns.multipartIdentifierProperty.asScala
      .map(_.multipartIdentifier).map(typedVisit[Seq[String]]).toSeq
    val columnsProperties = ctx.columns.multipartIdentifierProperty.asScala
      .map(x => (Option(x.options).map(visitPropertyKeyValues).getOrElse(Map.empty))).toSeq
    val options = Option(ctx.options).map(visitPropertyKeyValues).getOrElse(Map.empty)

    blockBang(ctx.errorCapturingNot)

    CreateIndex(
      createUnresolvedTable(ctx.identifierReference, "CREATE INDEX"),
      indexName,
      indexType,
      ctx.EXISTS != null,
      columns.map(UnresolvedFieldName(_)).zip(columnsProperties),
      options)
  }

  /**
   * Drop an index, returning a [[DropIndex]] logical plan.
   * For example:
   * {{{
   *   DROP INDEX [IF EXISTS] index_name ON [TABLE] table_name
   * }}}
   */
  override def visitDropIndex(ctx: DropIndexContext): LogicalPlan = withOrigin(ctx) {
    val indexName = getIdentifierText(ctx.identifier)
    DropIndex(
      createUnresolvedTable(ctx.identifierReference, "DROP INDEX"),
      indexName,
      ctx.EXISTS != null)
  }

  /**
   * Creates a plan for invoking a procedure.
   *
   * For example:
   * {{{
   *   CALL multi_part_name(v1, v2, ...);
   *   CALL multi_part_name(v1, param2 => v2, ...);
   *   CALL multi_part_name(param1 => v1, param2 => v2, ...);
   * }}}
   */
  override def visitCall(ctx: CallContext): LogicalPlan = withOrigin(ctx) {
    val procedure = withIdentClause(ctx.identifierReference, UnresolvedProcedure)
    val args = ctx.functionArgument.asScala.map {
      case expr if expr.namedArgumentExpression != null =>
        val namedExpr = expr.namedArgumentExpression
        NamedArgumentExpression(namedExpr.key.getText, expression(namedExpr.value))
      case expr =>
        expression(expr)
    }.toSeq
    Call(procedure, args)
  }

  /**
   * Create a TimestampAdd expression.
   */
  override def visitTimestampadd(ctx: TimestampaddContext): Expression = withOrigin(ctx) {
    if (ctx.invalidUnit != null) {
      // ctx.name and ctx.invalidUnit are tokens, not identifier contexts.
      throw QueryParsingErrors.invalidDatetimeUnitError(
        ctx,
        ctx.name.getText,
        ctx.invalidUnit.getText)
    } else {
      // ctx.unit is a token, not an identifier context.
      TimestampAdd(ctx.unit.getText, expression(ctx.unitsAmount), expression(ctx.timestamp))
    }
  }

  /**
   * Create a TimestampDiff expression.
   */
  override def visitTimestampdiff(ctx: TimestampdiffContext): Expression = withOrigin(ctx) {
    if (ctx.invalidUnit != null) {
      // ctx.name and ctx.invalidUnit are tokens, not identifier contexts.
      throw QueryParsingErrors.invalidDatetimeUnitError(
        ctx,
        ctx.name.getText,
        ctx.invalidUnit.getText)
    } else {
      // ctx.unit is a token, not an identifier context.
      TimestampDiff(ctx.unit.getText, expression(ctx.startTimestamp), expression(ctx.endTimestamp))
    }
  }

  /**
   * Create a named parameter which represents a literal with a non-bound value and unknown type.
   * */
  override def visitNamedParameterLiteral(
      ctx: NamedParameterLiteralContext): Expression = withOrigin(ctx) {
    // Named parameters use simpleIdentifier, so .getText() is correct.
    val namedParameter = NamedParameter(ctx.namedParameterMarker().simpleIdentifier().getText)
    if (ctx.optionalMarker != null) {
      OptionalReferenceValidation.validate(ctx)
      OptionalReferences.markOptional(namedParameter)
    }
    namedParameter
  }

  /**
   * Create a positional parameter which represents a literal
   * with a non-bound value and unknown type.
   * */
  override def visitPosParameterLiteral(
      ctx: PosParameterLiteralContext): Expression = withOrigin(ctx) {
    PosParameter(ctx.getStart.getStartIndex)
  }

  /**
   * Create a [[CreateVariable]] command.
   *
   * For example:
   * {{{
   *   DECLARE [OR REPLACE] [VARIABLE] variable_name [COMMA variable_name]*
   *   [dataType] [defaultExpression];
   * }}}
   *
   * We will add CREATE VARIABLE for persisted variable definitions to this, hence the name.
   */
  override def visitCreateVariable(ctx: CreateVariableContext): LogicalPlan = withOrigin(ctx) {
    val dataTypeOpt = Option(ctx.dataType()).map(typedVisit[DataType])
    val defaultExpression = if (ctx.variableDefaultExpression() == null) {
      if (dataTypeOpt.isEmpty) {
        throw new ParseException(
          errorClass = "INVALID_SQL_SYNTAX.VARIABLE_TYPE_OR_DEFAULT_REQUIRED",
          messageParameters = Map.empty,
          ctx.identifierReferences.get(0))
      }
      DefaultValueExpression(Literal(null, dataTypeOpt.get), "null")
    } else {
      val default = visitVariableDefaultExpression(ctx.variableDefaultExpression())
      dataTypeOpt.map { dt =>
        val value = AssertNestedNotNull.assign(dt, path = Nil) { nullableType =>
          val cast = Cast(default.child, nullableType)
          // The analyzer adds the case sensitivity, see `Cast.recordCaseSensitivity`.
          cast.setTagValue(Cast.BY_VARIABLE_ASSIGNMENT, ())
          cast
        }
        default.copy(child = value)
      }.getOrElse(default)
    }
    CreateVariable(
      ctx.identifierReferences.asScala.map { identifierReference =>
        // Give each `UnresolvedIdentifier` its own origin pointing at the variable name
        // fragment so analyzer-time errors (e.g. UNRESOLVED_VARIABLE) can highlight just
        // that identifier rather than the whole `DECLARE ...` statement.
        withIdentClause(identifierReference, parts =>
          withOrigin(identifierReference) { UnresolvedIdentifier(parts) })
      }.toSeq,
      defaultExpression,
      ctx.REPLACE() != null,
      isTypeInferred = dataTypeOpt.isEmpty
    )
  }

  /**
   * Create a [[DropVariable]] command.
   *
   * For example:
   * {{{
   *   DROP TEMPORARY VARIABLE [IF EXISTS] variable;
   * }}}
   */
  override def visitDropVariable(ctx: DropVariableContext): LogicalPlan = withOrigin(ctx) {
    DropVariable(
      withIdentClause(ctx.identifierReference(), parts =>
        withOrigin(ctx.identifierReference()) { UnresolvedIdentifier(parts) }),
      ctx.EXISTS() != null
    )
  }

  /**
   * Create a [[DeclareCursor]] command wrapped in SingleStatement.
   *
   * For example:
   * {{{
   *   DECLARE cursor_name CURSOR FOR SELECT * FROM table;
   * }}}
   */
  override def visitDeclareCursorStatement(
      ctx: DeclareCursorStatementContext): LogicalPlan = withOrigin(ctx) {
    if (!conf.getConf(SQLConf.SQL_SCRIPTING_CURSOR_ENABLED)) {
      throw SqlScriptingErrors.cursorNotSupported(CurrentOrigin.get)
    }

    val cursorName = getIdentifierText(ctx.name)
    // Extract original SQL text to preserve parameter markers
    val queryText = getOriginalText(ctx.query())

    val asensitive = ctx.INSENSITIVE() == null
    DeclareCursor(cursorName, queryText, asensitive)
  }

  /**
   * Helper method to create an UnresolvedCursor with validation.
   * Validates that cursor references have at most one qualifier (label.cursor).
   *
   * @param nameParts The cursor name parts from multipartIdentifier
   * @return UnresolvedCursor instance
   * @throws ParseException if more than two name parts are provided
   */
  private def createUnresolvedCursor(nameParts: Seq[String]): UnresolvedCursor = {
    if (nameParts.length > 2) {
      throw QueryParsingErrors.cursorInvalidQualifierError(nameParts.mkString("."))
    }
    UnresolvedCursor(nameParts)
  }

  /**
   * Create an [[OpenCursor]] command.
   *
   * For example:
   * {{{
   *   OPEN cursor_name;
   *   OPEN cursor_name USING expr1, expr2;
   *   OPEN cursor_name USING (expr1 AS param1, expr2 AS param2);
   * }}}
   */
  override def visitOpenCursorStatement(
      ctx: OpenCursorStatementContext): LogicalPlan = withOrigin(ctx) {
    if (!conf.getConf(SQLConf.SQL_SCRIPTING_CURSOR_ENABLED)) {
      throw SqlScriptingErrors.cursorNotSupported(CurrentOrigin.get)
    }

    // Create UnresolvedCursor from the cursor name
    val nameParts = visitMultipartIdentifier(ctx.multipartIdentifier())
    val cursor = createUnresolvedCursor(nameParts)

    // Parse optional USING clause parameters
    // Extract names from Alias nodes at parse time since Alias nodes may not survive analysis.
    // The shared ParameterBindingUtils will use these pre-extracted names at execution time.
    val (args, paramNames) = Option(ctx.params).map { params =>
      params.namedExpression().asScala.toSeq.map(visitNamedExpression).map {
        case alias: Alias => (alias.child, alias.name)
        case expr => (expr, "")
      }.unzip
    }.getOrElse((Seq.empty, Seq.empty))

    OpenCursor(cursor, args, paramNames)
  }

  /**
   * Create a [[FetchCursor]] command.
   *
   * For example:
   * {{{
   *   FETCH cursor_name INTO var1, var2;
   * }}}
   */
  override def visitFetchCursorStatement(
      ctx: FetchCursorStatementContext): LogicalPlan = withOrigin(ctx) {
    if (!conf.getConf(SQLConf.SQL_SCRIPTING_CURSOR_ENABLED)) {
      throw SqlScriptingErrors.cursorNotSupported(CurrentOrigin.get)
    }

    // Create UnresolvedCursor from the cursor name
    val nameParts = visitMultipartIdentifier(ctx.cursorName)
    val cursor = createUnresolvedCursor(nameParts)

    val targetVariables = visitMultipartIdentifierList(ctx.targets)
    FetchCursor(cursor, targetVariables)
  }

  /**
   * Create a [[CloseCursor]] command.
   *
   * For example:
   * {{{
   *   CLOSE cursor_name;
   * }}}
   */
  override def visitCloseCursorStatement(
      ctx: CloseCursorStatementContext): LogicalPlan = withOrigin(ctx) {
    if (!conf.getConf(SQLConf.SQL_SCRIPTING_CURSOR_ENABLED)) {
      throw SqlScriptingErrors.cursorNotSupported(CurrentOrigin.get)
    }

    // Create UnresolvedCursor from the cursor name
    val nameParts = visitMultipartIdentifier(ctx.multipartIdentifier())
    val cursor = createUnresolvedCursor(nameParts)
    CloseCursor(cursor)
  }

  private def visitSetVariableImpl(
      query: QueryContext,
      targetList: AssignmentTargetListContext,
      assignmentList: AssignmentListContext): LogicalPlan = {
    if (query != null) {
      // The SET variable source is a query
      checkNoUnsetKeywordInSelectList(query)
      val variables = targetList.assignmentTarget.asScala.map { target =>
        withOrigin(target) { assignmentTarget(target, unset = false) }
      }.toSeq
      SetVariable(variables, visitQuery(query))
    } else {
      // The SET variable source is list of expressions.
      val (variables, values) = assignmentList.assignment().asScala.map { assign =>
        val target = withOrigin(assign.key) {
          assignmentTarget(assign.key, isUnsetKeyword(assign.value))
        }
        val varNamedExpr = assignmentValue(assign.value) match {
          case n: NamedExpression => n
          case e =>
            val alias = Alias(e, visitMultipartIdentifier(assign.key.name).last)()
            if (assignmentTargetsEnabled) AssignmentTargetResolution.markAssignedValue(alias)
            alias
        }
        (target, varNamedExpr)
      }.toSeq.unzip
      SetVariable(variables, Project(values, OneRowRelation()))
    }
  }

  /**
   * Create a [[SetVariable]] command.
   *
   * For example:
   * {{{
   *   SET VARIABLE var1 = v1, var2 = v2, ...
   *   SET VARIABLE (var1, var2, ...) = (SELECT ...)
   *   SET VARIABLE var1.field = v1, var2[0] = v2, var3['key'] = UNSET, ...
   * }}}
   */
  override def visitSetVariable(ctx: SetVariableContext): LogicalPlan = withOrigin(ctx) {
    visitSetVariableImpl(ctx.query(), ctx.assignmentTargetList(), ctx.assignmentList())
  }

  override def visitSetVariableInsideSqlScript(
      ctx: SetVariableInsideSqlScriptContext): LogicalPlan =
    withOrigin(ctx) {
      visitSetVariableImpl(ctx.query(), ctx.assignmentTargetList(), ctx.assignmentList())
    }

  override def visitOperatorPipeStatement(ctx: OperatorPipeStatementContext): LogicalPlan = {
    visitOperatorPipeRightSide(ctx.operatorPipeRightSide(), plan(ctx.left))
  }

  private def visitOperatorPipeRightSide(
      ctx: OperatorPipeRightSideContext, left: LogicalPlan): LogicalPlan = {
    if (!conf.getConf(SQLConf.OPERATOR_PIPE_SYNTAX_ENABLED)) {
      operationNotAllowed("Operator pipe SQL syntax using |>", ctx)
    }
    Option(ctx.selectClause).map { c =>
      withSelectQuerySpecification(
        ctx = ctx,
        selectClause = c,
        lateralView = new java.util.ArrayList[LateralViewContext](),
        whereClause = null,
        aggregationClause = ctx.aggregationClause,
        havingClause = null,
        windowClause = ctx.windowClause,
        qualifyClause = null,
        relation = left,
        isPipeOperatorSelect = true)
    }.getOrElse(Option(ctx.EXTEND).map { _ =>
      // Visit each expression in the EXTEND operator, and add a PipeExpression expression on top of
      // it to generate clear error messages if the expression contains any aggregate functions
      // (this is not allowed in the EXTEND operator).
      val extendExpressions: Seq[NamedExpression] =
        Option(ctx.extendList).map { n: NamedExpressionSeqContext =>
          visitNamedExpressionSeq(n).map {
            case (a: Alias, _) =>
              a.copy(
                child = PipeExpression(a.child, isAggregate = false, PipeOperators.extendClause))(
                a.exprId, a.qualifier, a.explicitMetadata, a.nonInheritableMetadataKeys)
            case (m: MultiAlias, _) =>
              CurrentOrigin.withOrigin(m.origin) {
                m.copy(
                  child = PipeExpression(m.child, isAggregate = false, PipeOperators.extendClause))
              }
            case (e: Expression, aliasFunc) =>
              UnresolvedAlias(
                PipeExpression(e, isAggregate = false, PipeOperators.extendClause), aliasFunc)
          }
        }.get
      val projectList: Seq[NamedExpression] = Seq(UnresolvedStar(None)) ++ extendExpressions
      Project(projectList, left)
    }.getOrElse(Option(ctx.SET).orElse(Option(ctx.EVAL)).map { _ =>
      visitOperatorPipeSetOrEval(ctx, left, appendMissingColumns = ctx.EVAL != null)
    }.getOrElse(Option(ctx.DROP).map { _ =>
      val ids: Seq[Seq[String]] = ctx.multipartIdentifierList().multipartIdentifier.asScala
        .toSeq.map(visitMultipartIdentifier)
      val projectList: Seq[NamedExpression] =
        Seq(UnresolvedStarExceptOrReplace(
          target = None, excepts = ids, replacements = None))
      Project(projectList, left)
    }.getOrElse(Option(ctx.AS).map { _ =>
      SubqueryAlias(getIdentifierText(ctx.errorCapturingIdentifier()), left)
    }.getOrElse(Option(ctx.whereClause).map { c =>
      if (ctx.windowClause() != null) {
        throw QueryParsingErrors.windowClauseInPipeOperatorWhereClauseNotAllowedError(ctx)
      }
      withWhereClause(c, PipeOperator(left))
    }.getOrElse(Option(ctx.pivotClause()).map { c =>
      if (ctx.unpivotClause() != null) {
        throw QueryParsingErrors.unpivotWithPivotInFromClauseNotAllowedError(ctx)
      }
      withPivot(c, left)
    }.getOrElse(Option(ctx.unpivotClause()).map { c =>
      if (ctx.pivotClause() != null) {
        throw QueryParsingErrors.unpivotWithPivotInFromClauseNotAllowedError(ctx)
      }
      withUnpivot(c, left)
    }.getOrElse(Option(ctx.binByClause()).map { c =>
      withBinBy(c, left)
    }.getOrElse(Option(ctx.gapFillClause()).map { c =>
      withGapFill(c, left)
    }.getOrElse(Option(ctx.sample).map { c =>
      withSample(c, left)
    }.getOrElse(Option(ctx.joinRelation()).map { c =>
      withJoinRelation(c, left)
    }.getOrElse(Option(ctx.operator).map { c =>
      val all = Option(ctx.setQuantifier()).exists(_.ALL != null)
      visitSetOperationImpl(left, plan(ctx.right), all, c.getType)
    }.getOrElse(Option(ctx.queryOrganization).map { c =>
      withQueryResultClauses(c, PipeOperator(left), forPipeOperators = true)
    }.getOrElse(
      visitOperatorPipeAggregate(ctx, left)
    ))))))))))))))
  }

  /**
   * Builds the pipe operator SET, or EVAL if `appendMissingColumns`. Both replace an assigned
   * column that exists in place. EVAL appends a column that does not exist, as EXTEND would, where
   * SET fails.
   */
  private def visitOperatorPipeSetOrEval(
      ctx: OperatorPipeRightSideContext,
      left: LogicalPlan,
      appendMissingColumns: Boolean): LogicalPlan = {
    val clause = if (appendMissingColumns) PipeOperators.evalClause else PipeOperators.setClause
    val assignments = ctx.operatorPipeSetAssignmentSeq()
    withOrigin(assignments) {
      if (!assignments.DOT.isEmpty) {
        operationNotAllowed(
          s"SQL pipe syntax |> $clause operator with multi-part assignment key " +
            s"(only single-part keys are allowed)", assignments)
      }
    }
    val (setIdentifiers: Seq[String], setTargets: Seq[Expression]) =
      visitOperatorPipeSetAssignmentSeq(assignments)
    var plan = left
    setIdentifiers.zip(setTargets).foreach {
      case (ident, target) =>
        // Add an UnresolvedStarExceptOrReplace to exclude the assigned column from the relation
        // and add the new expression to the projection list.
        // Use a PipeExpression to make sure it does not contain any aggregate functions.
        val replacement = Alias(PipeExpression(target, isAggregate = false, clause), ident)()
        val projectList: Seq[NamedExpression] =
          Seq(UnresolvedStarExceptOrReplace(
            target = None, excepts = Seq(Seq(ident)), replacements = Some(Seq(replacement)),
            appendMissingReplacements = appendMissingColumns))
        // Add a projection using the UnresolvedStarExceptOrReplace expression. We do this once per
        // assignment to allow for multiple assignments with optional lateral references to
        // previous ones.
        plan = Project(projectList, plan)
    }
    plan
  }

  override def visitOperatorPipeSetAssignmentSeq(
      ctx: OperatorPipeSetAssignmentSeqContext): (Seq[String], Seq[Expression]) = {
    withOrigin(ctx) {
      val setIdentifiers: Seq[String] =
        ctx.errorCapturingIdentifier().asScala.map(getIdentifierText).toSeq
      val setTargets: Seq[Expression] = ctx.expression().asScala.map(typedVisit[Expression]).toSeq
      (setIdentifiers, setTargets)
    }
  }

  private def visitOperatorPipeAggregate(
      ctx: OperatorPipeRightSideContext, left: LogicalPlan): LogicalPlan = {
    assert(ctx.AGGREGATE != null)
    if (ctx.namedExpressionSeq() == null && ctx.aggregationClause() == null) {
      operationNotAllowed(
        "The AGGREGATE clause requires a list of aggregate expressions " +
          "or a list of grouping expressions, or both", ctx)
    }
    // Visit each aggregate expression, and add a [[PipeExpression]] on top of it to generate
    // clear error messages if the expression does not contain at least one aggregate function.
    val aggregateExpressions: Seq[NamedExpression] =
      Option(ctx.namedExpressionSeq()).map { n: NamedExpressionSeqContext =>
        visitNamedExpressionSeq(n).map {
          case (a: Alias, _) =>
            a.copy(child =
              PipeExpression(a.child, isAggregate = true, PipeOperators.aggregateClause))(
              a.exprId, a.qualifier, a.explicitMetadata, a.nonInheritableMetadataKeys)
          case (m: MultiAlias, _) =>
            CurrentOrigin.withOrigin(m.origin) {
              m.copy(
                child = PipeExpression(m.child, isAggregate = true, PipeOperators.aggregateClause))
            }
          case (e: Expression, aliasFunc) =>
            UnresolvedAlias(
              PipeExpression(e, isAggregate = true, PipeOperators.aggregateClause), aliasFunc)
        }
      }.getOrElse(Seq.empty)
    Option(ctx.aggregationClause()).map { c: AggregationClauseContext =>
      withAggregationClause(c, aggregateExpressions, left, allowNamedGroupingExpressions = true)
      match {
        case a: Aggregate =>
          // GROUP BY ALL, GROUP BY CUBE, GROUPING_ID, GROUPING SETS, and GROUP BY ROLLUP are not
          // supported yet.
          def error(s: String): Unit =
            throw QueryParsingErrors.pipeOperatorAggregateUnsupportedCaseError(s, c)
          a.groupingExpressions match {
            case Seq(key: UnresolvedAttribute) if key.equalsIgnoreCase("ALL") =>
              error("GROUP BY ALL")
            case _ =>
          }
          // With `spark.sql.groupByOrdinal` enabled, an integer literal is a GROUP BY ordinal, so
          // an alias on it is ambiguous with grouping by the constant. Point the error at the
          // aliased grouping expression rather than the whole clause.
          if (conf.groupByOrdinal &&
              !conf.getConf(SQLConf.LEGACY_ALLOW_ALIASED_PIPE_AGGREGATE_ORDINALS)) {
            a.groupingExpressions.foreach {
              case alias @ Alias(Literal(_: Int, IntegerType), _) =>
                CurrentOrigin.withOrigin(alias.origin) { error("aliases on GROUP BY ordinals") }
              case _ =>
            }
          }
          def visit(e: Expression): Unit = {
            e match {
              case _: Cube => error("GROUP BY CUBE")
              case _: GroupingSets => error("GROUPING SETS")
              case _: Rollup => error("GROUP BY ROLLUP")
              case f: UnresolvedFunction if f.arguments.length == 1 && f.nameParts.length == 1 =>
                Seq("GROUPING", "GROUPING_ID").foreach { name =>
                  if (f.nameParts.head.equalsIgnoreCase(name)) error(name)
                }
              case _: WindowSpec => error("window functions; please update the query to move " +
                "the window functions to a subsequent |> SELECT operator instead")
              case _ =>
            }
            e.children.foreach(visit)
          }
          a.groupingExpressions.foreach(visit)
          a.aggregateExpressions.foreach(visit)
          // Prepend grouping keys to the list of aggregate functions, since operator pipe AGGREGATE
          // clause returns the GROUP BY expressions followed by the list of aggregate functions.
          val newGroupingExpressions = ArrayBuffer.empty[Expression]
          val newAggregateExpressions = ArrayBuffer.empty[NamedExpression]
          a.groupingExpressions.foreach {
            case n: NamedExpression =>
              newGroupingExpressions += n
              newAggregateExpressions += n
            // If the grouping expression is an [[UnresolvedOrdinal]], replace the ordinal value and
            // create [[UnresolvedPipeAggregateOrdinal]] expressions to represent it in the final
            // grouping and aggregate expressions, respectively. This will let the
            // [[ResolveOrdinalInOrderByAndGroupBy]] rule detect the ordinal in the aggregate list
            // and replace it with the corresponding attribute from the child operator.
            case ordinal @ UnresolvedOrdinal(v: Int) =>
              newGroupingExpressions += UnresolvedOrdinal(newAggregateExpressions.length + 1)
              // Preserve the ordinal's origin so an out-of-range error points at the position
              // itself, not the whole pipe statement (matching regular GROUP BY).
              newAggregateExpressions +=
                CurrentOrigin.withOrigin(ordinal.origin) { UnresolvedPipeAggregateOrdinal(v) }
            case e: Expression =>
              newGroupingExpressions += e
              newAggregateExpressions += UnresolvedAlias(e, None)
          }
          newAggregateExpressions.appendAll(a.aggregateExpressions)
          a.copy(
            groupingExpressions = newGroupingExpressions.toSeq,
            aggregateExpressions = newAggregateExpressions.toSeq)
      }
    }.getOrElse {
      // This is a table aggregation with no grouping expressions.
      Aggregate(
        groupingExpressions = Seq.empty,
        aggregateExpressions = aggregateExpressions,
        child = left)
    }
  }

  /**
   * Visits [[SortItemContext]] and replaces top-level [[Literal]]s with [[UnresolvedOrdinal]] in
   * resulting expression, if `orderByOrdinal` is enabled.
   */
  private def visitSortItemAndReplaceOrdinals(sortItemContext: SortItemContext) = {
    val visitedSortItem = visitSortItem(sortItemContext)
    visitedSortItem.withNewChildren(
      newChildren = Seq(replaceIntegerLiteralWithOrdinal(
        expression = visitedSortItem.child,
        canReplaceWithOrdinal = conf.orderByOrdinal
      ))
    ).asInstanceOf[SortOrder]
  }

  /**
   * Replaces top-level integer [[Literal]]s with [[UnresolvedOrdinal]] in grouping expressions, if
   * `groupByOrdinal` is enabled.
   */
  private def replaceOrdinalsInGroupingExpressions(groupingExpressions: Seq[Expression]) =
    groupingExpressions.map(groupByExpression =>
      replaceIntegerLiteralWithOrdinal(
        expression = groupByExpression,
        canReplaceWithOrdinal = conf.groupByOrdinal
      )
    ).toSeq

  /**
   * Visits grouping expressions in a [[GroupingSetContext]] and replaces top-level integer
   * [[Literal]]s with [[UnresolvedOrdinal]]s in resulting expressions, if `groupByOrdinal` is
   * enabled.
   */
  private def visitGroupingSetAndReplaceOrdinals(groupingSet: List[GroupingSetContext]) = {
    groupingSet.asScala.map(_.expression.asScala.map(e => {
      val visitedExpression = expression(e)
      replaceIntegerLiteralWithOrdinal(
        expression = visitedExpression,
        canReplaceWithOrdinal = conf.groupByOrdinal
      )
    }).toSeq).toSeq
  }

  /**
   * Replaces integer [[Literal]] with [[UnresolvedOrdinal]] if `canReplaceWithOrdinal` is true.
   */
  private def replaceIntegerLiteralWithOrdinal(
      expression: Expression,
      canReplaceWithOrdinal: Boolean = true) = expression match {
    case literal @ Literal(value: Int, IntegerType) if canReplaceWithOrdinal =>
      CurrentOrigin.withOrigin(literal.origin) { UnresolvedOrdinal(value) }
    case other => other
  }

  /**
   * Check plan for any parameters.
   * If it finds any throws UNSUPPORTED_FEATURE.PARAMETER_MARKER_IN_UNEXPECTED_STATEMENT.
   * This method is used to ban parameters in some contexts.
   */
  protected def checkInvalidParameter(plan: LogicalPlan, statement: String): Unit = {
    plan.foreach { p =>
      p.expressions.foreach { expr =>
        if (expr.containsPattern(PARAMETER)) {
          throw QueryParsingErrors.parameterMarkerNotAllowed(statement, p.origin)
        }
      }
    }
    plan.children.foreach(p => checkInvalidParameter(p, statement))
    plan.innerChildren.collect {
      case child: LogicalPlan => checkInvalidParameter(child, statement)
    }
  }
}

/**
 * Parameters parsed from an AUTO CDC clause.
 */
case class AutoCdcParams(
    source: LogicalPlan,
    keys: Seq[UnresolvedAttribute],
    deleteCondition: Option[Expression],
    sequencing: Expression,
    includeColumns: Option[Seq[UnresolvedAttribute]],
    excludeColumns: Option[Seq[UnresolvedAttribute]],
    storedAsScdType: Int,
    trackHistoryColumns: Option[Seq[UnresolvedAttribute]],
    trackHistoryExceptColumns: Option[Seq[UnresolvedAttribute]],
    ignoreNullUpdates: Boolean,
    ignoreNullUpdatesColumns: Option[Seq[UnresolvedAttribute]],
    ignoreNullUpdatesExceptColumns: Option[Seq[UnresolvedAttribute]])
