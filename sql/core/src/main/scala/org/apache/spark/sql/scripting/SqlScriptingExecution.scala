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

package org.apache.spark.sql.scripting

import scala.util.control.NonFatal

import org.apache.spark.{SparkException, SparkThrowable}
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.{FunctionIdentifier, SqlScriptingContextManager}
import org.apache.spark.sql.catalyst.catalog.{SQLStoredProcedureVariableDefinition, VariableDefinitionBase}
import org.apache.spark.sql.catalyst.expressions.{Alias, Expression, VariableReference}
import org.apache.spark.sql.catalyst.plans.logical.{CommandResult, CompoundBody, ExceptionHandlerType, LocalRelation, LogicalPlan, OneRowRelation, Project, SetVariable}
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.classic.{DataFrame, Dataset, SparkSession}
import org.apache.spark.sql.connector.catalog.procedures.ProcedureParameter.Mode
import org.apache.spark.sql.errors.DataTypeErrors.toSQLId
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StructType

case class SqlStoredProcedureFrameSpec(
    identifier: FunctionIdentifier,
    scopeLabel: String,
    variables: Map[String, VariableDefinitionBase],
    scalarCallerVariables: Map[String, VariableReference] = Map.empty,
    collation: Option[String] = None)

/**
 * SQL scripting executor - executes script and returns result statements.
 * This supports returning multiple result statements from a single script.
 * The caller of the SqlScriptingExecution API must wrap the interpretation and execution of
 * statements with the [[withContextManager]] method, and adhere to the contract of executing
 * the returned statement before continuing iteration. Executing the statement needs to be done
 * inside withErrorHandling block.
 *
 * @param sqlScript CompoundBody which need to be executed.
 * @param session Spark session that SQL script is executed within.
 * @param args A map of parameter names to SQL literal expressions.
 * @param initialProcedure If defined, sqlScript is the body of this stored procedure and runs in
 *                         a SQL_STORED_PROCEDURE frame instead of a SQL_SCRIPT frame. The
 *                         outermost scope of the frame carries the procedure's scope label and
 *                         holds its parameters. When the body completes, also after one of its
 *                         own handlers ran, the current values of the OUT and INOUT parameters
 *                         are written to the caller variables bound to them; a body that fails
 *                         with an error it does not handle writes back nothing.
 */
class SqlScriptingExecution(
    sqlScript: CompoundBody,
    session: SparkSession,
    args: Map[String, Expression],
    initialProcedure: Option[SqlStoredProcedureFrameSpec] = None) {

  private val interpreter = SqlScriptingInterpreter(session)

  // Frames to keep what is being executed.
  private val context: SqlScriptingExecutionContext = {
    val ctx = new SqlScriptingExecutionContext()
    val executionPlan = interpreter.buildExecutionPlan(sqlScript, args, ctx)
    initialProcedure match {
      case Some(procedure) =>
        SqlScriptingExecution.appendStoredProcedureFrame(session, ctx, executionPlan, procedure)
      case None =>
        ctx.frames.append(
          new SqlScriptingExecutionFrame(executionPlan, SqlScriptingFrameType.SQL_SCRIPT))
        executionPlan.enterScope()
    }
    ctx
  }

  private val contextManager = new SqlScriptingContextManagerImpl(context)
  private val contextManagerHandle = SqlScriptingContextManager.create(contextManager)

  /**
   * Handles scripting context creation/access/deletion. Calls to execution API must be wrapped
   * with this method.
   */
  def withContextManager[R](f: => R): R = {
    contextManagerHandle.runWith(f)
  }

  /**
   * Helper method to inject leave statement into the execution plan.
   * @param executionPlan Execution plan to inject leave statement into.
   * @param label Label of the leave statement.
   */
  private def injectLeaveStatement(executionPlan: NonLeafStatementExec, label: String): Unit = {
    // Go as deep as possible, to find a leaf node. Instead of a statement that
    // should be executed next, inject LEAVE statement in its place.
    var currExecPlan = executionPlan
    while (currExecPlan.curr.exists(_.isInstanceOf[NonLeafStatementExec])) {
      currExecPlan = currExecPlan.curr.get.asInstanceOf[NonLeafStatementExec]
    }
    currExecPlan.curr = Some(new LeaveStatementExec(label))
  }

  /**
   * Helper method to execute interrupts to ConditionalStatements.
   * This method should only interrupt when the exception was thrown during evaluation of
   * the conditional statement's condition.
   * @param executionPlan Execution plan.
   */
  private def interruptConditionalStatements(executionPlan: NonLeafStatementExec): Unit = {
    // Go as deep as possible into the execution plan children nodes, to find a leaf node.
    // That leaf node is the next statement that is to be executed. If the parent node of that
    // leaf node is a conditional statement, skip the conditional statement entirely.
    var currExecPlan = executionPlan
    while (currExecPlan.curr.exists(_.isInstanceOf[NonLeafStatementExec])) {
      currExecPlan = currExecPlan.curr.get.asInstanceOf[NonLeafStatementExec]
    }

    currExecPlan match {
      case exec: ConditionalStatementExec if exec.isInCondition =>
        // Only interrupt the conditional if its condition/query was being evaluated when the
        // exception occurred. This distinguishes between two scenarios:
        //   1. Exception during condition evaluation -> interrupt (skip the conditional)
        //   2. Exception before reaching the conditional -> don't interrupt (execute normally)
        //
        // Different conditional statements track evaluation state differently:
        //   - SimpleCaseStatementExec: hasStartedCaseVariableEvaluation flag is set when
        //     validateCache() begins evaluating the case variable expression.
        //   - ForStatementExec: hasStartedQueryEvaluation flag is set when cachedQueryResult()
        //     begins evaluating the FOR loop's query.
        //   - IF/ELSEIF, WHILE, REPEAT, SEARCHED CASE: curr.isExecuted flag is set by
        //     evaluateBooleanCondition() before evaluating each condition.
        val shouldInterrupt =
          exec match {
            case simpleCaseStmt: SimpleCaseStatementExec
              if simpleCaseStmt.hasStartedCaseVariableEvaluation =>
              // Only interrupt if case variable evaluation was attempted.
              true
            case forStmt: ForStatementExec =>
              // Only interrupt if query evaluation was attempted.
              forStmt.hasStartedQueryEvaluation
            case _ =>
              // For IF, WHILE, REPEAT, SEARCHED/SIMPLE CASE: check if condition was executed.
              // evaluateBooleanCondition sets isExecuted=true before evaluation, so if an
              // exception occurs during evaluation, isExecuted will be true. If the exception
              // happened before reaching the conditional, isExecuted will still be false.
              exec.curr match {
                case Some(stmt: SingleStatementExec) => stmt.isExecuted
                case _ => false
              }
          }

        if (shouldInterrupt) {
          exec.interrupted = true
        }
      case _ =>
    }
  }

  private def injectLeaveStatementFromHandler(
      frame: SqlScriptingExecutionFrame,
      label: String): Unit = {
    if (!frame.leaveStatementInjected) {
      injectLeaveStatement(frame.executionPlan, label)
      frame.leaveStatementInjected = true
    }
  }

  /** Helper method to iterate get next statements from the first available frame. */
  private def getNextStatement: Option[CompoundStatementExec] = {
    // Remove frames that are already executed.
    while (context.frames.nonEmpty && !context.frames.last.hasNext) {
      val lastFrame = context.frames.last

      lastFrame.executionPlan.exitScope()
      context.frames.remove(context.frames.size - 1)

      if (lastFrame.frameType == SqlScriptingFrameType.SQL_STORED_PROCEDURE) {
        try {
          if (lastFrame.setOutputParameters) {
            val variables = lastFrame.scopes.head.variables.toSeq
            variables.foreach {
              case (_, parameter: SQLStoredProcedureVariableDefinition)
                  if parameter.paramType != Mode.IN => parameter.validateCurrentValue()
              case _ =>
            }
            val outputs = variables.collect {
              case (name, parameter: SQLStoredProcedureVariableDefinition)
                  if parameter.paramType != Mode.IN =>
                val target = lastFrame.scalarCallerVariables.getOrElse(name, {
                  throw SparkException.internalError(
                    s"Missing caller variable for output parameter $name")
                })
                target -> Alias(parameter.currentValue, name)()
            }
            if (outputs.nonEmpty) {
              val values = Project(outputs.map(_._2), OneRowRelation())
              Dataset.ofRows(session, SetVariable(outputs.map(_._1), values)).collect()
            }
          }
        } finally {
          lastFrame.scopes.foreach(_.cleanup())
        }
      }

      if (lastFrame.frameType == SqlScriptingFrameType.EXIT_HANDLER && context.frames.nonEmpty) {
        val invoker = lastFrame.invokedFrom.get
        val frames = context.frames.reverseIterator
        var done = false
        while (frames.hasNext && !done) {
          val frame = frames.next()
          if (frame eq invoker) {
            if (frame.firstHandlerScopeLabel == lastFrame.scopeLabel) {
              frame.firstHandlerScopeLabel = None
            }
            injectLeaveStatementFromHandler(frame, lastFrame.scopeLabel.get)
            done = true
          } else {
            if (frame.frameType == SqlScriptingFrameType.SQL_STORED_PROCEDURE) {
              frame.setOutputParameters = false
            }
            // A crossed frame is abandoned: leave it through its own outermost label. The label of
            // the completed handler is not visible there, and a block in that frame may reuse it.
            frame.abandoned = true
            injectLeaveStatementFromHandler(frame, frame.executionPlan.outerLabel.get)
          }
        }
      }

      if (lastFrame.frameType == SqlScriptingFrameType.CONTINUE_HANDLER &&
          context.frames.nonEmpty) {
        // Restore the handler scope that was active in the invoker before this handler was found:
        // a handler of the same frame, which is still running below, keeps hiding its own scopes
        // from the errors it raises.
        val invoker = lastFrame.invokedFrom.get
        if (invoker.firstHandlerScopeLabel == lastFrame.scopeLabel) {
          invoker.firstHandlerScopeLabel = lastFrame.invokerHandlerScopeLabel
        }
        // Only the frame directly below the handler raised the handled condition: it resumes after
        // the failed statement, skipping the conditional statement whose condition or query
        // raised it. The frames in between are suspended under other handlers, which resume or
        // leave them when they complete. A handler frame that an EXIT handler abandoned has
        // nothing to resume, and interrupting would drop the LEAVE that the EXIT handler injected.
        if (!lastFrame.abandoned) {
          interruptConditionalStatements(context.frames.last.executionPlan)
        }
      }
    }
    // If there are still frames available, get the next statement.
    if (context.frames.nonEmpty) {
      val frame = context.frames.last
      val statement = try frame.next() finally frame.leaveStatementInjected = false
      return Some(statement)
    }
    None
  }

  /** Helper method to get the next result statement from the script. */
  private def getNextResultInternal: Option[DataFrame] = {
    var currentStatement = getNextStatement
    // While we don't have a result statement, execute the statements.
    while (currentStatement.isDefined) {
      currentStatement match {
        case Some(stmt: SingleStatementExec) if !stmt.isExecuted =>
          withErrorHandling {
            val df = stmt.buildDataFrame(session)
            df.logicalPlan match {
              case _: CommandResult => // pass
              case _ => return Some(df) // If the statement is a result, return it to the caller.
            }
          }
        case _ => // pass
      }
      currentStatement = getNextStatement
    }
    None
  }

  /**
   * Advances through the script and executes statements until a result statement or
   * end of script is encountered.
   *
   * To know if there is result statement available, the method has to advance through script and
   * execute statements until the result statement or end of script is encountered. For that reason
   * the returned result must be executed before subsequent calls. Multiple calls without executing
   * the intermediate results will lead to incorrect behavior.
   *
   * @return Result DataFrame if it is available, otherwise None.
   */
  def getNextResult: Option[DataFrame] = {
    try {
      getNextResultInternal
    } catch {
      case e: SparkThrowable =>
        handleException(e)
        getNextResult // After setup for exception handling, try to get the next result again.
      case NonFatal(throwable) =>
        markProcedureFramesFailed()
        throw throwable
    }
  }

  private def handleException(e: SparkThrowable): Unit = {
    // The lookup replaces the handler scope of the frame whose handler it finds.
    val handlerScopeLabels = context.frames.map(frame => frame -> frame.firstHandlerScopeLabel)
    context.findHandler(e.getCondition, e.getSqlState) match {
      case Some((handler, invoker)) =>
        val handlerFrame = new SqlScriptingExecutionFrame(
          handler.body,
          if (handler.handlerType == ExceptionHandlerType.CONTINUE) {
            SqlScriptingFrameType.CONTINUE_HANDLER
          } else {
            SqlScriptingFrameType.EXIT_HANDLER
          },
          handler.scopeLabel
        )
        handlerFrame.invokedFrom = Some(invoker)
        handlerFrame.invokerHandlerScopeLabel =
          handlerScopeLabels.find(_._1 eq invoker).flatMap(_._2)
        context.frames.append(handlerFrame)
        handler.reset()
        handlerFrame.executionPlan.enterScope()
      case None =>
        // SQL Standard: Unhandled completion conditions (SQLSTATE class '02' - no data)
        // continue execution after the statement that caused the condition.
        // Unhandled exception conditions (all other classes) are resignaled (thrown).
        // Note: SQLSTATE class '01' (warnings) are not currently raised by Spark.
        val sqlState = e.getSqlState
        val isCompletionCondition = sqlState != null && sqlState.startsWith("02")

        if (!isCompletionCondition) {
          // Exception condition - resignal (throw)
          throw e.asInstanceOf[Throwable]
        }
        // Otherwise: Completion condition (no data) - continue execution without throwing
        // This allows statements like FETCH to return "no data" without causing script failure
    }
  }

  private def markProcedureFramesFailed(): Unit = {
    context.frames.foreach { frame =>
      if (frame.frameType == SqlScriptingFrameType.SQL_STORED_PROCEDURE) {
        frame.setOutputParameters = false
      }
    }
  }

  def withErrorHandling(f: => Unit): Unit = {
    try {
      f
    } catch {
      case sparkThrowable: SparkThrowable =>
        handleException(sparkThrowable)
      case NonFatal(throwable) =>
        markProcedureFramesFailed()
        throw throwable
    }
  }
}

object SqlScriptingExecution {

  private val MaxNestedProcedureCalls = 64

  def appendStoredProcedureFrame(
      session: SparkSession,
      context: SqlScriptingExecutionContext,
      executionPlan: CompoundBodyExec,
      procedure: SqlStoredProcedureFrameSpec): SqlScriptingExecutionFrame = {
    val configured = session.sessionState.conf
      .getConf(SQLConf.SQL_STORED_PROCEDURES_NESTED_CALLS_LIMIT)
    val limit = if (configured <= 0) MaxNestedProcedureCalls else {
      math.min(configured, MaxNestedProcedureCalls)
    }
    val depth = context.frames.count(_.frameType == SqlScriptingFrameType.SQL_STORED_PROCEDURE) + 1
    if (depth > limit) {
      throw new SparkException(
        errorClass = "SQL_STORED_PROCEDURES_NESTED_CALLS_LIMIT_EXCEEDED",
        messageParameters = Map(
          "procedureName" -> toSQLId(procedure.identifier.nameParts),
          "limit" -> limit.toString),
        cause = null)
    }
    val frame = new SqlScriptingExecutionFrame(
      executionPlan,
      SqlScriptingFrameType.SQL_STORED_PROCEDURE,
      Some(procedure.scopeLabel))
    frame.scalarCallerVariables = procedure.scalarCallerVariables
    frame.procedureCollation = procedure.collation
    context.frames.append(frame)
    frame.enterScope(procedure.scopeLabel, TriggerToExceptionHandlerMap.createEmptyMap())
    frame.currentScope.variables ++= procedure.variables
    executionPlan.enterScope()
    frame
  }

  def executeSqlStoredProcedure(
      session: SparkSession,
      script: CompoundBody,
      procedure: SqlStoredProcedureFrameSpec,
      args: Map[String, Expression] = Map.empty): LogicalPlan = {
    execute(new SqlScriptingExecution(script, session, args, Some(procedure)))
  }

  /**
   * Executes given script and return the result of the last statement.
   * If script contains no queries, an empty `DataFrame` is returned.
   *
   * @param script A SQL script to execute.
   * @param args   A map of parameter names to SQL literal expressions.
   * @return The result as a `DataFrame`.
   */
  def executeSqlScript(
      session: SparkSession,
      script: CompoundBody,
      args: Map[String, Expression] = Map.empty): LogicalPlan = {
    execute(new SqlScriptingExecution(script, session, args))
  }

  private def execute(sse: SqlScriptingExecution): LogicalPlan = {
    sse.withContextManager {
      var result: Option[Seq[Row]] = None

      // We must execute returned df before calling sse.getNextResult again because sse.hasNext
      // advances the script execution and executes all statements until the next result. We must
      // collect results immediately to maintain execution order.
      // This ensures we respect the contract of SqlScriptingExecution API.
      var df: Option[DataFrame] = sse.getNextResult
      var resultSchema: Option[StructType] = None
      while (df.isDefined) {
        sse.withErrorHandling {
          // Collect results from the current DataFrame.
          result = Some(df.get.collect().toSeq)
          resultSchema = Some(df.get.schema)
        }
        df = sse.getNextResult
      }

      if (result.isEmpty) {
        // Return empty LocalRelation.
        LocalRelation.fromExternalRows(Seq.empty, Seq.empty)
      } else {
        // If `result` is defined, then `resultSchema` must be defined as well.
        assert(resultSchema.isDefined)

        val attributes = DataTypeUtils.toAttributes(resultSchema.get)
        LocalRelation.fromExternalRows(attributes, result.get)
      }
    }
  }
}
