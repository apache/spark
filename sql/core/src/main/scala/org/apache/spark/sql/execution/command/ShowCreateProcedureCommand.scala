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
import org.apache.spark.sql.catalyst.analysis.{ResolvedProcedure, ResolvedSQLProcedure}
import org.apache.spark.sql.catalyst.catalog.{StoredProcedure, StoredProcedureArg}
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.util.{escapeSingleQuotedString, quoteIfNeeded}
import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._
import org.apache.spark.sql.types.StringType

/** Returns the CREATE PROCEDURE statement for a persisted SQL procedure. */
case class ShowCreateProcedureCommand(
    child: LogicalPlan,
    override val output: Seq[Attribute] = Seq(
      AttributeReference("createproc_stmt", StringType, nullable = false)()
    )) extends UnaryRunnableCommand {

  override def run(sparkSession: SparkSession): Seq[Row] = child match {
    case ResolvedSQLProcedure(_, ident) =>
      val p = sparkSession.sessionState.catalog.getProcedure(ident.asFunctionIdentifier)
      Seq(Row(showCreateSQLProcedure(p)))
    case _: ResolvedProcedure =>
      throw new AnalysisException("UNSUPPORTED_PROCEDURE_SHOW_CREATE", Map.empty)
    case _ =>
      throw SparkException.internalError(s"Invalid procedure identifier: ${child.getClass}")
  }

  private def showCreateSQLProcedure(p: StoredProcedure): String = {
    val builder = new StringBuilder
    builder ++= s"CREATE PROCEDURE ${p.ident.quotedString}"
    val params = p.inputParam.toSeq.flatMap(_.fields).map { field =>
      val StoredProcedureArg(name, dataType, _, mode, default, comment) = field
      val modeStr = mode.map(_.toString).getOrElse("IN")
      val notNullStr = if (field.nullable) "" else " NOT NULL"
      val defaultStr = default.map(d => s" DEFAULT $d").getOrElse("")
      val commentStr = comment.map(c => s" COMMENT '${escapeSingleQuotedString(c)}'")
        .getOrElse("")
      s"$modeStr ${quoteIfNeeded(name)} ${dataType.sql}$notNullStr$defaultStr$commentStr"
    }
    builder ++= s"(${params.mkString(", ")})\n"
    builder ++= "LANGUAGE SQL\n"
    builder ++= "SQL SECURITY INVOKER\n"
    p.comment.foreach(c => builder ++= s"COMMENT '${escapeSingleQuotedString(c)}'\n")
    p.deterministic.foreach { d =>
      builder ++= (if (d) "DETERMINISTIC\n" else "NOT DETERMINISTIC\n")
    }
    builder ++= s"AS ${p.codeLiteral}"
    builder.toString()
  }

  override protected def withNewChildInternal(newChild: LogicalPlan): LogicalPlan = {
    copy(child = newChild)
  }
}
