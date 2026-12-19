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

import java.util
import java.util.Locale

import scala.jdk.CollectionConverters._

import org.apache.spark.SparkException
import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.{FunctionIdentifier, InternalRow, SqlScriptingContextManager}
import org.apache.spark.sql.catalyst.analysis.ScalarProcedureArg
import org.apache.spark.sql.catalyst.catalog.{SQLStoredProcedureVariableDefinition, StoredProcedure}
import org.apache.spark.sql.catalyst.expressions.{GenericInternalRow, Literal}
import org.apache.spark.sql.catalyst.plans.logical.{CompoundBody, LocalRelation, LogicalPlan}
import org.apache.spark.sql.connector.catalog.{Identifier, SupportsNamespaces}
import org.apache.spark.sql.connector.catalog.procedures.{BoundProcedure, ProcedureParameter, UnboundProcedure}
import org.apache.spark.sql.connector.read.{LocalScan, Scan}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.scripting.{SqlScriptingExecution, SqlScriptingExecutionContext, SqlScriptingInterpreter, SqlStoredProcedureFrameSpec}
import org.apache.spark.sql.types.StructType

/** Executable SQL procedure, reconstructed from its session-catalog definition. */
case class SQLStoredProcedure(
    ident: FunctionIdentifier,
    inputParam: Option[StructType],
    codeLiteral: String,
    comment: Option[String],
    deterministic: Option[Boolean],
    properties: Map[String, String],
    owner: Option[String] = None,
    createTimeMs: Long = System.currentTimeMillis)
    extends StoredProcedure with BoundProcedure with UnboundProcedure {

  override def copyWithNewName(name: FunctionIdentifier): SQLStoredProcedure = copy(ident = name)
  override def parameters(): Array[ProcedureParameter] = inputParameters.toArray
  override def isDeterministic: Boolean = deterministic.getOrElse(false)
  override def bind(inputType: StructType): BoundProcedure = this

  /**
   * Parses the body in a wrapper that allows it to have its own label. With a default collation,
   * the rows of an inline table are not evaluated while parsing, before the body runs with its
   * collation; they are evaluated by the analysis of the statement.
   */
  private def parseBody(): LogicalPlan = {
    val session = SparkSession.getActiveSession.get
    val text = s"BEGIN $codeLiteral; END"
    if (properties.contains(SupportsNamespaces.PROP_COLLATION)) {
      val conf = session.sessionState.conf.clone()
      conf.setConf(SQLConf.EAGER_EVAL_OF_UNRESOLVED_INLINE_TABLE_ENABLED, false)
      SQLConf.withExistingConf(conf) {
        session.sessionState.sqlParser.parsePlan(text)
      }
    } else {
      session.sessionState.sqlParser.parsePlan(text)
    }
  }

  override def call(input: InternalRow): util.Iterator[Scan] = {
    val session = SparkSession.getActiveSession.get
    if (!session.sessionState.conf.getConf(SQLConf.SQL_STORED_PROCEDURE_ENABLED)) {
      throw new AnalysisException(
        errorClass = "PROCEDURE_NOT_SUPPORTED",
        messageParameters = Map.empty)
    }
    val params = parameters()
    val inputRow = input.asInstanceOf[GenericInternalRow]
    if (inputRow.numFields != params.length) {
      throw SparkException.internalError("Input args implementation does not match input params")
    }
    val conf = session.sessionState.conf
    def normalize(name: String): String = {
      if (conf.caseSensitiveAnalysis) name else name.toLowerCase(Locale.ROOT)
    }
    val scope = normalize(ident.funcName)
    val fields = inputParam.toSeq.flatMap(_.fields)
    val values = fields.zipWithIndex.map { case (field, index) =>
      val arg = inputRow.values(index).asInstanceOf[ScalarProcedureArg]
      val name = normalize(field.name)
      // The default text of a parameter is not its DEFAULT clause, which a CALL applies to an
      // omitted argument: `SET x = DEFAULT` assigns this text, coerced to the parameter type.
      val value = if (params(index).mode() == ProcedureParameter.Mode.OUT) null else arg.value
      val variable = SQLStoredProcedureVariableDefinition(
        Identifier.of(Array(scope), name), "0", Literal(value, field.dataType),
        params(index).mode(), field.nullable)
      name -> variable
    }.toMap
    val scalarCallerVariables = fields.zipWithIndex.collect {
      case (field, index) if params(index).mode() != ProcedureParameter.Mode.IN =>
        val arg = inputRow.values(index).asInstanceOf[ScalarProcedureArg]
        val callerVariable = arg.callerVariable.getOrElse {
          throw SparkException.internalError(
            s"Missing resolved caller variable for output parameter ${field.name}")
        }
        normalize(field.name) -> callerVariable
    }.toMap
    // A wrapper allows the procedure body to have its own label.
    val parsed = parseBody()
    val body = parsed match {
      case compound: CompoundBody => compound.collection match {
        case Seq(body: CompoundBody) => body
        case _ => throw SparkException.internalError("Expected a single SQL procedure body")
      }
      case other => throw SparkException.internalError(
        s"Expected a SQL procedure body, but got ${other.nodeName}")
    }
    val classic = session.asInstanceOf[org.apache.spark.sql.classic.SparkSession]
    val spec = SqlStoredProcedureFrameSpec(
      ident, scope, values, scalarCallerVariables,
      collation = properties.get(SupportsNamespaces.PROP_COLLATION))
    SqlScriptingContextManager.get().map(_.getContext) match {
      case Some(context: SqlScriptingExecutionContext) =>
        val plan = SqlScriptingInterpreter(classic).buildExecutionPlan(body, Map.empty, context)
        SqlScriptingExecution.appendStoredProcedureFrame(classic, context, plan, spec)
        Iterator.empty.asJava
      case _ =>
        val result = SqlScriptingExecution.executeSqlStoredProcedure(classic, body, spec)
        result match {
          case relation: LocalRelation if relation.output.nonEmpty =>
            Iterator(SQLStoredProcedureResult(relation.schema, relation.data.toArray): Scan).asJava
          case _: LocalRelation => Iterator.empty.asJava
          case other => throw SparkException.internalError(
            s"Unexpected SQL procedure result: ${other.nodeName}")
        }
    }
  }
}

object SQLStoredProcedure {
  def fromStoredProcedure(procedure: StoredProcedure): SQLStoredProcedure = {
    SQLStoredProcedure(procedure.ident, procedure.inputParam, procedure.codeLiteral,
      procedure.comment, procedure.deterministic, procedure.properties, procedure.owner,
      procedure.createTimeMs)
  }
}

case class SQLStoredProcedureResult(readSchema: StructType, rows: Array[InternalRow])
    extends LocalScan
