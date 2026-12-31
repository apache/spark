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

import org.apache.spark.SparkException
import org.apache.spark.sql.{AnalysisException, Row, SparkSession}
import org.apache.spark.sql.catalyst.{CurrentUserContext, FunctionIdentifier}
import org.apache.spark.sql.catalyst.catalog.{LanguageSQL, RoutineLanguage, SQLFunction, StoredProcedureDefinition}
import org.apache.spark.sql.catalyst.expressions.{Cast, Expression, Literal, SubqueryExpression}
import org.apache.spark.sql.catalyst.types.DataTypeUtils.replaceDefaultStringCharAndVarcharTypes
import org.apache.spark.sql.catalyst.util.{ResolveDefaultColumns, TypeUtils}
import org.apache.spark.sql.connector.catalog.SupportsNamespaces
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution.command.CreateUserDefinedFunctionCommand._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StructType

/**
 * The DDL command that creates a procedure. The analyzer settled the name and, when the statement
 * has no DEFAULT COLLATION clause, the default collation of the schema, as for CREATE FUNCTION.
 */
case class CreateProcedureCommand(
    name: FunctionIdentifier,
    paramText: Option[String],
    paramSchema: Option[StructType],
    codeLiteral: Option[String],
    comment: Option[String],
    collation: Option[String],
    isDeterministic: Option[Boolean],
    language: RoutineLanguage,
    ignoreIfExists: Boolean,
    replace: Boolean) extends LeafRunnableCommand {

  override def run(sparkSession: SparkSession): Seq[Row] = {
    StoredProcedureUtils.checkEnabled(sparkSession)
    // The grammar requires the BEGIN ... END block, so a statement always has a definition.
    if (codeLiteral.forall(_.trim.isEmpty)) {
      throw SparkException.internalError("A procedure needs a definition")
    }
    val state = sparkSession.sessionState
    val catalog = state.catalog
    val finalParamSchema = paramSchema.map { schema =>
      collation.map { c =>
        replaceDefaultStringCharAndVarcharTypes(schema, c).asInstanceOf[StructType]
      }.getOrElse(schema)
    }
    finalParamSchema.foreach { schema =>
      checkParameterNameDuplication(schema, state.conf, name)
      // As for CREATE FUNCTION, a FILE in the signature of a routine is a plain FILE.
      TypeUtils.checkNoQualifierInRoutineSignature(
        schema.map(_.dataType), QueryCompilationErrors.toSQLId(name.nameParts))
      checkDefaultsTrailing(schema, name)
      schema.fields.foreach { field =>
        field.getDefault().foreach { text =>
          val expr = SQLFunction.parseDefault(text, state.sqlParser)
          if (SubqueryExpression.hasSubquery(expr)) {
            throw new AnalysisException(
              "USER_DEFINED_FUNCTIONS.NOT_A_VALID_DEFAULT_EXPRESSION",
              Map("functionName" -> name.funcName, "parameterName" -> field.name))
          }
          // CALL analyzes the default with this rule, so a default it cannot use, for example a
          // non-constant one, an aggregate or an unknown column, is rejected here with the error
          // of the rule instead of at every call.
          val folded = ResolveDefaultColumns.analyze(
            field.name, field.dataType, text, "CREATE PROCEDURE")
          // The parser rejects only the literal NULL as the default of a NOT NULL parameter. The
          // rule returns a NULL default as a NULL literal, or as a cast of one to the type of the
          // parameter, and a cast maps NULL to NULL.
          if (!field.nullable && StoredProcedureUtils.isNullDefault(folded)) {
            throw new AnalysisException(
              "PROCEDURE_CREATION_PARAMETER_NOT_NULL_DEFAULT",
              Map("parameterName" -> field.name))
          }
        }
      }
    }
    if (language != LanguageSQL) {
      throw SparkException.internalError(s"Unsupported language $language")
    }
    val properties = collation.map(SupportsNamespaces.PROP_COLLATION -> _).toMap
    val procedure = StoredProcedureDefinition(
      ident = name,
      inputParam = finalParamSchema,
      codeLiteral = codeLiteral.get,
      comment = comment,
      deterministic = isDeterministic,
      properties = properties,
      owner = Some(CurrentUserContext.getCurrentUser))

    if (replace) {
      assert(!ignoreIfExists)
      // The session catalog creates the procedure when nothing holds the name, fails with
      // ROUTINE_KIND_CONFLICT when a function holds it, and otherwise replaces it. A definition
      // that is too large to store leaves the old one in place. A failure after the old one was
      // dropped puts it back only on a best-effort basis, as the documentation of
      // replaceProcedure says, so the name can then hold what another session created, or nothing.
      catalog.replaceProcedure(procedure, createIfMissing = true)
    } else {
      // SessionCatalog.createProcedure rejects cross-kind name collisions.
      catalog.createProcedure(procedure, ignoreIfExists)
    }
    Seq.empty
  }
}

/** The DDL command that drops a stored procedure. */
case class DropProcedureCommand(name: FunctionIdentifier, ifExists: Boolean)
    extends LeafRunnableCommand {
  override def run(sparkSession: SparkSession): Seq[Row] = {
    StoredProcedureUtils.checkEnabled(sparkSession)
    sparkSession.sessionState.catalog.dropProcedure(name, ignoreIfNotExists = ifExists)
    Seq.empty
  }
}

object StoredProcedureUtils {
  /** Whether the default that `ResolveDefaultColumns.analyze` returned is NULL. */
  def isNullDefault(expr: Expression): Boolean = expr match {
    case Literal(null, _) => true
    case c: Cast => isNullDefault(c.child)
    case _ => false
  }

  /**
   * Fails when the SQL stored procedure flag is off. The parser checks it too, but a script can
   * turn the flag off after it was parsed, so the commands check it again when they run.
   */
  def checkEnabled(session: SparkSession): Unit = {
    if (!session.sessionState.conf.getConf(SQLConf.SQL_STORED_PROCEDURE_ENABLED)) {
      throw new AnalysisException(
        errorClass = "PROCEDURE_NOT_SUPPORTED",
        messageParameters = Map.empty)
    }
  }
}
