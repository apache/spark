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

package org.apache.spark.sql.execution.command

import scala.util.control.NonFatal

import org.apache.spark.SparkException
import org.apache.spark.sql.{AnalysisException, Row, SparkSession}
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.analysis.{ResolvedIdentifier, UnresolvedAttribute}
import org.apache.spark.sql.catalyst.catalog.{LanguageSQL, RoutineLanguage, SessionCatalog, SQLFunction, StoredProcedureDefinition}
import org.apache.spark.sql.catalyst.expressions.{Alias, Cast, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, OneRowRelation, Project}
import org.apache.spark.sql.catalyst.trees.TreePattern.UNRESOLVED_ATTRIBUTE
import org.apache.spark.sql.catalyst.types.DataTypeUtils.replaceDefaultStringCharAndVarcharTypes
import org.apache.spark.sql.catalyst.util.QuotingUtils.toSQLConf
import org.apache.spark.sql.connector.catalog.SupportsNamespaces
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution.command.CreateUserDefinedFunctionCommand._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StructType
import org.apache.spark.util.Utils

/** The DDL command that creates a procedure. */
case class CreateProcedureCommand(
    child: LogicalPlan,
    paramText: Option[String],
    paramSchema: Option[StructType],
    codeLiteral: Option[String],
    comment: Option[String],
    collation: Option[String],
    isDeterministic: Option[Boolean],
    language: RoutineLanguage,
    ignoreIfExists: Boolean,
    replace: Boolean) extends UnaryRunnableCommand {

  override def run(sparkSession: SparkSession): Seq[Row] = {
    StoredProcedureUtils.checkEnabled(sparkSession)
    if (codeLiteral.forall(_.trim.isEmpty)) {
      throw new AnalysisException("PROCEDURE_CREATION_EMPTY_ROUTINE", Map.empty)
    }
    val state = sparkSession.sessionState
    val catalog = state.catalog
    val name = StoredProcedureUtils.extractFunctionIdentifier(child, catalog, "CREATE PROCEDURE")
    val defaultCollation = collation.orElse(getNamespaceCollation())
    val finalParamSchema = paramSchema.map { schema =>
      defaultCollation.map { c =>
        replaceDefaultStringCharAndVarcharTypes(schema, c).asInstanceOf[StructType]
      }.getOrElse(schema)
    }
    finalParamSchema.foreach { schema =>
      checkParameterNameDuplication(schema, state.conf, name)
      checkDefaultsTrailing(schema, name)
      val defaults = schema.fields.flatMap { field =>
        field.getDefault().map { text =>
          val expr = SQLFunction.parseDefault(text, state.sqlParser)
          if (SubqueryExpression.hasSubquery(expr)) {
            throw new AnalysisException(
              errorClass = "USER_DEFINED_FUNCTIONS.NOT_A_VALID_DEFAULT_EXPRESSION",
              messageParameters = Map(
                "functionName" -> name.funcName, "parameterName" -> field.name))
          }
          if (expr.containsPattern(UNRESOLVED_ATTRIBUTE)) {
            expr.collect { case a: UnresolvedAttribute =>
              throw QueryCompilationErrors.unresolvedAttributeError(
                "UNRESOLVED_COLUMN", a.sql, Seq.empty, a.origin)
            }
          }
          Alias(Cast(expr, field.dataType), field.name)()
        }
      }
      if (defaults.nonEmpty) {
        val analyzed = state.analyzer.execute(Project(defaults.toSeq, OneRowRelation()))
        state.analyzer.checkAnalysis(analyzed)
      }
    }
    if (language != LanguageSQL) {
      throw SparkException.internalError(s"Unsupported language $language")
    }
    val properties = defaultCollation.map(SupportsNamespaces.PROP_COLLATION -> _).toMap
    val procedure = StoredProcedureDefinition(
      ident = name,
      inputParam = finalParamSchema,
      codeLiteral = codeLiteral.get,
      comment = comment,
      deterministic = isDeterministic,
      properties = properties,
      owner = Some(Utils.getCurrentUserName()))

    if (replace && catalog.procedureExists(name)) {
      assert(!ignoreIfExists)
      catalog.dropProcedure(name, ignoreIfNotExists = false)
    }
    // SessionCatalog.createProcedure rejects cross-kind name collisions.
    catalog.createProcedure(procedure, ignoreIfExists)
    Seq.empty
  }

  override protected def withNewChildInternal(newChild: LogicalPlan): LogicalPlan =
    copy(child = newChild)

  private def getNamespaceCollation(): Option[String] = {
    try {
      child match {
        case ResolvedIdentifier(catalog: SupportsNamespaces, identifier) =>
          Option(catalog.loadNamespaceMetadata(identifier.namespace())
            .get(SupportsNamespaces.PROP_COLLATION))
        case _ => None
      }
    } catch {
      case NonFatal(_) => None
    }
  }
}

/** The DDL command that drops a stored procedure. */
case class DropProcedureCommand(child: LogicalPlan, ifExists: Boolean)
    extends UnaryRunnableCommand {
  override def run(sparkSession: SparkSession): Seq[Row] = {
    StoredProcedureUtils.checkEnabled(sparkSession)
    val catalog = sparkSession.sessionState.catalog
    val name = StoredProcedureUtils.extractFunctionIdentifier(child, catalog, "DROP PROCEDURE")
    catalog.dropProcedure(name, ignoreIfNotExists = ifExists)
    Seq.empty
  }

  override protected def withNewChildInternal(newChild: LogicalPlan): LogicalPlan =
    copy(child = newChild)
}

object StoredProcedureUtils {
  /**
   * Fails when the SQL stored procedure flag is off. The parser checks it too, but a script can
   * turn the flag off after it was parsed, so the commands check it again when they run.
   */
  def checkEnabled(session: SparkSession): Unit = {
    if (!session.sessionState.conf.getConf(SQLConf.SQL_STORED_PROCEDURE_ENABLED)) {
      throw new AnalysisException(
        errorClass = "PROCEDURE_NOT_SUPPORTED",
        messageParameters = Map(
          "sqlStoredProcedureEnabled" -> toSQLConf(SQLConf.SQL_STORED_PROCEDURE_ENABLED.key)))
    }
  }

  def extractFunctionIdentifier(
      plan: LogicalPlan,
      sessionCatalog: SessionCatalog,
      commandName: String): FunctionIdentifier = plan match {
    case ResolvedIdentifier(catalog, ident) =>
      if (ident.namespace().length != 1) {
        throw QueryCompilationErrors.requiresSinglePartNamespaceError(
          Seq(catalog.name()) ++ ident.namespace() :+ ident.name())
      }
      FunctionIdentifier(ident.name(), Some(ident.namespace().head), Some(catalog.name()))
    case _ =>
      throw SparkException.internalError(s"Invalid function identifier: ${plan.getClass}")
  }
}
