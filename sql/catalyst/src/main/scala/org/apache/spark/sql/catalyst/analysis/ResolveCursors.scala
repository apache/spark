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

package org.apache.spark.sql.catalyst.analysis

import java.util.Locale

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.SqlScriptingContextManager
import org.apache.spark.sql.catalyst.expressions.{CursorDefinition, CursorReference, SubqueryExpression, UnresolvedCursor}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, OpenCursor}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.UNRESOLVED_CURSOR
import org.apache.spark.sql.errors.{DataTypeErrorsBase, QueryCompilationErrors}
import org.apache.spark.sql.internal.SQLConf

/**
 * Resolves [[UnresolvedCursor]] expressions to [[CursorReference]] expressions.
 * This rule:
 * 1. Normalizes cursor names based on case sensitivity configuration
 * 2. Separates qualified cursor names (label.cursor) into scope label and cursor name
 * 3. Looks up the cursor in the scripting context or the scopes supplied for analysis
 * 4. Fails early if cursor is not found
 * 5. Rejects subqueries in OPEN USING arguments
 */
class ResolveCursors extends Rule[LogicalPlan] with DataTypeErrorsBase {

  override def apply(plan: LogicalPlan): LogicalPlan = plan.resolveOperatorsWithPruning(
    _.containsPattern(UNRESOLVED_CURSOR)) {
    case p =>
      p.transformExpressionsWithPruning(_.containsPattern(UNRESOLVED_CURSOR)) {
        case uc: UnresolvedCursor =>
          val ref = resolveCursor(uc)
          rejectSubqueryInOpenArgs(p)
          ref
      }
  }

  private def rejectSubqueryInOpenArgs(plan: LogicalPlan): Unit = plan match {
    case open: OpenCursor =>
      // OPEN accepts only variables and foldable expressions. Its USING clause is
      // not a subquery host, so reject a subquery before CheckAnalysis visits it.
      open.args.find(SubqueryExpression.hasSubquery).foreach { arg =>
        throw QueryCompilationErrors.unsupportedParameterExpression(arg)
      }
    case _ =>
  }

  private def resolveCursor(uc: UnresolvedCursor): CursorReference = {
    val nameParts = uc.nameParts

    // Parser already validates this, so we can assert
    assert(nameParts.length <= 2,
      s"Cursor reference has too many parts: ${nameParts.mkString(".")}")

    val normalized = if (SQLConf.get.caseSensitiveAnalysis) {
      nameParts
    } else {
      nameParts.map(_.toLowerCase(Locale.ROOT))
    }
    val name = normalized.last
    val scopeLabel = normalized.dropRight(1).headOption
    val scriptingContext = SqlScriptingContextManager.get()
    val definition = scriptingContext match {
      case Some(manager) =>
        scopeLabel match {
          case Some(label) => manager.getContext.findCursorInScope(label, name)
          case None => manager.getContext.findCursorByName(name)
        }
      case None => SuppliedLocalScopeRegistry.lookupCursor(normalized).map { cursor =>
        // Resolving a name does not open it. Only the consumer of the body needs a unique query.
        CursorDefinition(name, cursor.queryText)
      }
    }
    definition match {
      case Some(cursor) => CursorReference(nameParts, name, scopeLabel, cursor)
      case None =>
        val inScript = scriptingContext.isDefined || SuppliedLocalScopeRegistry.inScript
        throw new AnalysisException(
          errorClass = if (inScript) "CURSOR_NOT_FOUND" else "CURSOR_OUTSIDE_SCRIPT",
          messageParameters = Map("cursorName" -> toSQLId(nameParts)))
    }
  }
}
