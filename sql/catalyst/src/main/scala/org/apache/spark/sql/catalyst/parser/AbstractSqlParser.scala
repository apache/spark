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

import org.antlr.v4.runtime.ParserRuleContext

import org.apache.spark.sql.catalyst.{FunctionIdentifier, TableIdentifier}
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.parser.ParserUtils.withOrigin
import org.apache.spark.sql.catalyst.plans.logical.{CompoundPlanStatement, LogicalPlan}
import org.apache.spark.sql.catalyst.trees.Origin
import org.apache.spark.sql.connector.catalog.PathElement
import org.apache.spark.sql.errors.QueryParsingErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StructType

/**
 * Base class for all ANTLR4 [[ParserInterface]] implementations.
 */
abstract class AbstractSqlParser extends AbstractParser with ParserInterface {
  override def astBuilder: AstBuilder

  /** Creates Expression for a given SQL string. */
  override def parseExpression(sqlText: String): Expression =
    parseSingleExpression(sqlText, optionalReferences = false)

  override def parseExpressionWithOptionalReferences(sqlText: String): Expression =
    parseSingleExpression(sqlText, optionalReferences = true)

  private def parseSingleExpression(sqlText: String, optionalReferences: Boolean): Expression =
    parse(sqlText, optionalReferences) { parser =>
      val ctx = parser.singleExpression()
      withErrorHandling(ctx, Some(sqlText)) {
        astBuilder.visitSingleExpression(ctx)
      }
    }

  /** Creates TableIdentifier for a given SQL string. */
  override def parseTableIdentifier(sqlText: String): TableIdentifier =
    parse(sqlText) { parser =>
      val ctx = parser.singleTableIdentifier()
      withErrorHandling(ctx, Some(sqlText)) {
        astBuilder.visitSingleTableIdentifier(ctx)
      }
    }

  /** Creates FunctionIdentifier for a given SQL string. */
  override def parseFunctionIdentifier(sqlText: String): FunctionIdentifier = {
    parse(sqlText) { parser =>
      val ctx = parser.singleFunctionIdentifier()
      withErrorHandling(ctx, Some(sqlText)) {
        astBuilder.visitSingleFunctionIdentifier(ctx)
      }
    }
  }

  /** Creates a multi-part identifier for a given SQL string */
  override def parseMultipartIdentifier(sqlText: String): Seq[String] = {
    parse(sqlText) { parser =>
      val ctx = parser.singleMultipartIdentifier()
      withErrorHandling(ctx, Some(sqlText)) {
        astBuilder.visitSingleMultipartIdentifier(ctx)
      }
    }
  }

  /** Creates a TemporalIdentifier for a given SQL string */
  override def parseTemporalTableIdentifier(sqlText: String): TemporalIdentifier = {
    parse(sqlText) { parser =>
      val ctx = parser.singleTemporalTableIdentifier()
      withErrorHandling(ctx, Some(sqlText)) {
        astBuilder.visitSingleTemporalTableIdentifier(ctx)
      }
    }
  }

  /** Creates LogicalPlan for a given SQL string of query. */
  override def parseQuery(sqlText: String): LogicalPlan =
    parse(sqlText, optionalReferences = true) { parser =>
      if (!SQLConf.get.getConf(SQLConf.LEGACY_PARSE_QUERY_WITHOUT_EOF)) {
        val ctx = parser.singleQuery()

        withErrorHandling(ctx, Some(sqlText)) {
          astBuilder.visitSingleQuery(ctx)
        }
      } else {
        val ctx = parser.query()

        withErrorHandling(ctx, Some(sqlText)) {
          astBuilder.visitQuery(ctx)
        }
      }
    }

  /** Creates LogicalPlan for a given SQL string. */
  override def parsePlan(sqlText: String): LogicalPlan =
    parse(sqlText, optionalReferences = true) { parser =>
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

  /**
   * Creates the parameters of a SQL function. The parameter list is a part of a CREATE FUNCTION
   * statement, so it is parsed like one, and its DEFAULT clauses reject optional references.
   */
  override def parseRoutineParam(sqlText: String): StructType =
    parse(sqlText, optionalReferences = true) { parser =>
      val ctx = parser.singleRoutineParamList()
      withErrorHandling(ctx, Some(sqlText)) {
        astBuilder.visitSingleRoutineParamList(ctx)
      }
    }

  /**
   * Default splitter implementation that defers directly to [[SqlStatementSplitter]].
   * Subclasses that perform additional input preprocessing (e.g. variable
   * substitution) should override this to apply that preprocessing before
   * splitting so the splitter sees the same tokens the parser would.
   */
  override def splitStatements(sqlText: String): SqlStatementSplitResult = {
    SqlStatementSplitter.split(sqlText)
  }

  /**
   * Parse the right-hand side of `SET PATH = ...` (a comma-separated list of path elements).
   * Used by [[org.apache.spark.sql.connector.catalog.CatalogManager]] to honor the
   * [[SQLConf.DEFAULT_PATH]] conf without re-implementing the SET PATH grammar.
   */
  private[sql] def parsePathElements(sqlText: String): Seq[PathElement] = parse(sqlText) { parser =>
    val ctx = parser.singlePathElementList()
    withErrorHandling(ctx, Some(sqlText)) {
      astBuilder.visitSinglePathElementList(ctx)
    }
  }

  def withErrorHandling[T](ctx: ParserRuleContext, sqlText: Option[String])(toResult: => T): T = {
    withOrigin(ctx, sqlText) {
      try {
        toResult
      } catch {
        case so: StackOverflowError =>
          throw QueryParsingErrors.parserStackOverflow(ctx)
      }
    }
  }
}
