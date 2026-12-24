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
import org.apache.spark.sql.catalyst.plans.logical.{AlterViewAs, CacheTableAsSelect, CreateFunction, CreateView, DeleteFromTable, ExecuteImmediateCommand, LogicalPlan, UpdateTable, V2CreateTableAsSelectPlan, V2WriteCommand}
import org.apache.spark.sql.errors.{QueryErrorsBase, QueryExecutionErrors}
import org.apache.spark.sql.execution.{QueryExecution, SQLExecution}
import org.apache.spark.sql.execution.command.{AlterViewAsCommand, CreateFunctionCommand, CreateViewCommand, DataWritingCommand, ExplainCommand, InsertIntoDataSourceDirCommand, V1CreateTableAsSelectCommand}
import org.apache.spark.sql.execution.datasources.SaveIntoDataSourceCommand
import org.apache.spark.sql.internal.SQLConf

/**
 * Keeps CREATE_FILE, COPY_FILE and TRY_COPY_FILE out of a query whose result no statement stores.
 * Each of them writes a file and returns the reference to it, so in such a query the file is
 * written and the reference is lost, or a reader of the result writes files on behalf of the
 * caller. The check runs when the query starts to run, which is the first point that knows
 * whether a statement stores the result: the same DataFrame can be collected or written.
 *
 * A statement stores its result when it is a write: an INSERT, a CREATE TABLE AS SELECT, a
 * MERGE, an UPDATE or a DELETE, an INSERT OVERWRITE DIRECTORY, or a DataFrame write. A streaming
 * query is admitted, as its sink stores the result. An EXPLAIN or a function definition does not
 * evaluate its query, so it is admitted. Any other statement is rejected, including a view
 * definition and a CACHE TABLE. An execution that runs for another one, such as the query of a
 * CREATE TABLE AS SELECT, is admitted when the statement it runs for stores its result.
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
    // The functions exist only with the FILE type on, so other queries skip the walk of the plan.
    if (conf.isFileTypeEnabled && conf.getConf(SQLConf.FILE_TYPE_RESTRICT_WRITE_FUNCTIONS_TO_DML)) {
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
    storesOrDefers(plan) || plan.isStreaming || inStoringExecution(queryExecution)
  }

  // Whether the execution runs for the statement of an outer execution that stores its result.
  private def inStoringExecution(queryExecution: QueryExecution): Boolean = {
    val rootId = queryExecution.sparkSession.sparkContext
      .getLocalProperty(SQLExecution.EXECUTION_ROOT_ID_KEY)
    if (rootId == null) {
      false
    } else {
      val root = SQLExecution.getQueryExecution(rootId.toLong)
      root != null && !(root eq queryExecution) && storesOrDefers(root.analyzed)
    }
  }

  // Whether `plan` is a statement that stores its result, or one that does not evaluate its query.
  private def storesOrDefers(plan: LogicalPlan): Boolean = plan match {
    case ExecuteImmediateCommand(statement) => storesOrDefers(statement)
    case _: DataWritingCommand | _: V1CreateTableAsSelectCommand | _: V2WriteCommand |
        _: V2CreateTableAsSelectPlan | _: SaveIntoDataSourceCommand |
        _: InsertIntoDataSourceDirCommand | _: DeleteFromTable | _: UpdateTable => true
    case _: ExplainCommand | _: CreateFunction | _: CreateFunctionCommand => true
    case _ => false
  }

  // The first function that writes a file in `plan`, in its subqueries and in the queries of its
  // commands, which the tree walk does not reach through the children.
  private def findWriter(plan: LogicalPlan): Option[Expression] = {
    var found: Option[Expression] = None
    val visited = Collections.newSetFromMap(new IdentityHashMap[LogicalPlan, java.lang.Boolean]())
    def visit(node: LogicalPlan): Unit = {
      if (found.isEmpty && visited.add(node)) {
        node.expressions.foreach(_.foreach {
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
