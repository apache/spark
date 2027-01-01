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
package org.apache.spark.sql.execution.fileref

import java.util.{Collections, IdentityHashMap}

import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.expressions.fileref.FileCreatingExpression
import org.apache.spark.sql.catalyst.plans.logical.{AlterViewAs, CacheTableAsSelect, CommandResult, CreateView, DeleteFromTable, ExecuteImmediateCommand, LogicalPlan, Union, UpdateTable, V2CreateTableAsSelectPlan, V2WriteCommand, WithCTE}
import org.apache.spark.sql.catalyst.trees.TreePattern.{COPY_FILE, CREATE_FILE}
import org.apache.spark.sql.errors.{QueryErrorsBase, QueryExecutionErrors}
import org.apache.spark.sql.execution.{QueryExecution, SQLExecution}
import org.apache.spark.sql.execution.command.{AlterViewAsCommand, CreateViewCommand, DataWritingCommand, InsertIntoDataSourceDirCommand, V1CreateTableAsSelectCommand}
import org.apache.spark.sql.execution.datasources.{InsertIntoDataSourceCommand, SaveIntoDataSourceCommand}
import org.apache.spark.sql.internal.SQLConf

/**
 * Keeps CREATE_FILE, COPY_FILE and TRY_COPY_FILE out of a query whose result no statement stores.
 * Each of them writes a file and returns the reference to it, so in such a query the file is
 * written and the reference is lost, or a reader of the result writes files on behalf of the
 * caller. The check runs when the query starts to run, which is the first point that knows
 * whether a statement stores the result: the same DataFrame can be collected or written.
 *
 * INSERT, CREATE TABLE AS SELECT and other write commands are admitted, as are the executions
 * they launch to produce their input. MERGE accepts these non-deterministic expressions only in
 * the values of a sole WHEN NOT MATCHED THEN INSERT clause. A streaming query is admitted
 * regardless of its sink. A replayed micro-batch or repeated actions in foreachBatch can write
 * the same files again.
 * SELECT, view definitions and CACHE TABLE are not admitted. EXPLAIN does not evaluate the plan
 * it displays, and the check does not walk that plan.
 *
 * The check is made for the query as analyzed, with its subqueries and the queries of its commands.
 * It is controlled by `spark.sql.fileType.restrictWriteFunctionsToDml.enabled`.
 */
object FileWriteFunctionsOutsideDml extends QueryErrorsBase {

  /**
   * Fails if `queryExecution`, which is about to run, has a function that writes a file and its
   * statement does not store the result.
   */
  def check(queryExecution: QueryExecution): Unit = {
    val conf = queryExecution.sparkSession.sessionState.conf
    // An analyzed plan may still contain a writer after the FILE type setting is turned off.
    if (conf.getConf(SQLConf.FILE_TYPE_RESTRICT_WRITE_FUNCTIONS_TO_DML)) {
      findWriter(queryExecution.analyzed).foreach { writer =>
        if (!admits(queryExecution)) {
          throw QueryExecutionErrors.fileCreatingExpressionNotAllowedError(
            toSQLId(writer.prettyName), writer.origin)
        }
      }
    }
  }

  // Whether the statement of `queryExecution` may write a file.
  private def admits(queryExecution: QueryExecution): Boolean = {
    val plan = queryExecution.analyzed
    storesResult(plan) || plan.isStreaming || inStoringExecution(queryExecution)
  }

  // Whether the execution runs for the statement of an outer execution that stores its result.
  private def inStoringExecution(queryExecution: QueryExecution): Boolean = {
    val rootId = queryExecution.sparkSession.sparkContext
      .getLocalProperty(SQLExecution.EXECUTION_ROOT_ID_KEY)
    if (rootId == null) {
      false
    } else {
      val root = SQLExecution.getQueryExecution(rootId.toLong)
      root != null && !(root eq queryExecution) && storesResult(root.analyzed)
    }
  }

  // Whether `plan` is a statement that stores its result.
  private def storesResult(plan: LogicalPlan): Boolean = plan match {
    case ExecuteImmediateCommand(statement) => storesResult(statement)
    case Union(children, _, _) => children.nonEmpty && children.forall(storesResult)
    case WithCTE(statement, _) => storesResult(statement)
    case _: DataWritingCommand | _: V1CreateTableAsSelectCommand | _: V2WriteCommand |
        _: V2CreateTableAsSelectPlan | _: SaveIntoDataSourceCommand |
        _: InsertIntoDataSourceCommand | _: InsertIntoDataSourceDirCommand |
        _: DeleteFromTable | _: UpdateTable => true
    case _ => false
  }

  // The first function that writes a file in `plan`, in its subqueries and in the queries of its
  // commands, which the tree walk does not reach through the children.
  private def findWriter(plan: LogicalPlan): Option[Expression] = {
    var found: Option[Expression] = None
    val visited = Collections.newSetFromMap(new IdentityHashMap[LogicalPlan, java.lang.Boolean]())
    def visit(node: LogicalPlan): Unit = {
      // CommandResult retains its already-executed command only for display. Do not descend
      // into it, but still check new expressions in the plan that consumes the result.
      if (found.isEmpty && !node.isInstanceOf[CommandResult] && visited.add(node)) {
        node.expressions.filter(_.containsAnyPattern(CREATE_FILE, COPY_FILE)).foreach(_.foreach {
          case writer: FileCreatingExpression if found.isEmpty => found = Some(writer)
          case _ =>
        })
        node.subqueries.foreach(visit)
        node.children.foreach(visit)
        // Subqueries also appear in innerChildren; commands may expose other queries there or in
        // keptQueries. Deduplicate by identity before descending, not with a structural plan hash.
        node.innerChildren.foreach {
          case inner: LogicalPlan => visit(inner)
          case _ =>
        }
        keptQueries(node).foreach(visit)
      }
    }
    visit(plan)
    found
  }

  // The queries that a command keeps in a field rather than as a child, so that the tree walk
  // does not reach them.
  private def keptQueries(node: LogicalPlan): Seq[LogicalPlan] = node match {
    case view: CreateViewCommand => Seq(view.plan)
    case view: CreateView => Seq(view.query)
    case view: AlterViewAs => Seq(view.query)
    case view: AlterViewAsCommand => Seq(view.query)
    case cache: CacheTableAsSelect => Seq(cache.plan)
    case _ => Nil
  }
}
