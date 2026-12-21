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

import scala.util.Try

import org.apache.spark.sql.catalyst.plans.logical.{Call, CommandResult, CompoundBody, CompoundPlanStatement, ExecuteImmediateCommand, LogicalPlan, SimpleCaseStatement, SingleStatement, SubqueryAlias, UnresolvedWith}
import org.apache.spark.sql.catalyst.trees.{CurrentOrigin, TreePatternBits}
import org.apache.spark.sql.catalyst.trees.TreePattern.{CALL, PLAN_EXPRESSION, UNRESOLVED_WITH}
import org.apache.spark.sql.errors.QueryCompilationErrors

/**
 * How CALLs are handled on a thread: whether they run, whether a CALL is rejected where it would
 * be staged, whether a CALL at the root of a DataFrame is nested in another plan, and whether a
 * CALL was staged. Each scope of [[CallAnalysis]] sets one of the first three for the code it
 * runs and restores the outer context when it ends, keeping a CALL that it staged recorded.
 *
 * @param executionSuppressed Set by [[CallAnalysis.withoutExecution]]: no CALL runs, and command
 *                            execution stages a CALL instead.
 * @param rejectsCalls Set by [[CallAnalysis.rejectingCalls]]: staging a CALL fails.
 * @param nestedInput Set by [[CallAnalysis.asNestedInput]]: a CALL at the root of a DataFrame
 *                    fails with NESTED_CALL.
 * @param stagedCall Whether a CALL was staged, as reported by
 *                   [[CallAnalysis.trackingStagedCalls]].
 */
private[sql] case class CallAnalysisContext(
    executionSuppressed: Boolean = false,
    rejectsCalls: Boolean = false,
    nestedInput: Boolean = false,
    stagedCall: Boolean = false)

object CallAnalysis {
  private val context: ThreadLocal[CallAnalysisContext] =
    ThreadLocal.withInitial(() => CallAnalysisContext())

  // Runs `f` in the context that `update` makes of the current one. When `f` ends, the outer
  // context is restored, and records a CALL that was staged in `f`.
  private def withContext[T](update: CallAnalysisContext => CallAnalysisContext)(f: => T): T = {
    val outer = context.get()
    context.set(update(outer))
    try f finally {
      context.set(outer.copy(stagedCall = outer.stagedCall || context.get().stagedCall))
    }
  }

  // Thrown where a CALL is rejected, or where a command would read the result of a staged CALL.
  // Neither is a `SparkThrowable`, so the exception handler of a SQL script does not catch them
  // and run its own statements. The caller of `rejectingCalls` reports a rejected CALL with its
  // own error, and `withoutExecution` reports the read of a staged CALL.
  private class RejectedCallSignal extends RuntimeException(null, null, false, false)
  private class StagedCallReadSignal extends RuntimeException(null, null, false, false)

  private[sql] def inNestedInput: Boolean = context.get().nestedInput

  /**
   * Run `f`, which builds a DataFrame of the plan of an input of another plan, to compute that
   * other plan: a CALL that the command execution of the DataFrame would run as its root is
   * nested under the other plan, so it fails with NESTED_CALL instead, as a CALL under another
   * operator does.
   */
  private[sql] def asNestedInput[T](f: => T): T = withContext(_.copy(nestedInput = true))(f)

  /**
   * Run `f`, a SQL script, whose statements are not nested in the plan that runs the script: a
   * script does not return the result of a CALL statement, so its CALLs run as roots.
   */
  private[sql] def asScriptStatements[T](f: => T): T = withContext(_.copy(nestedInput = false))(f)

  private[sql] def executionSuppressed: Boolean = context.get().executionSuppressed

  /**
   * Run `f` with every CALL left unexecuted on this thread, including a CALL inside EXECUTE
   * IMMEDIATE and one that a SQL script or a DataFrame built during `f` would run: the analysis
   * does not run it, and command execution stages it instead. For callers that analyze or
   * explain statements without running them. A command that would read the result of a staged
   * CALL, as the command of SQL with references can, does not run either, as it would compute
   * its result from no rows: `f` fails with UNSUPPORTED_FEATURE.READ_UNEXECUTED_CALL.
   */
  private[sql] def withoutExecution[T](f: => T): T = {
    val outermost = !executionSuppressed
    try withContext(_.copy(executionSuppressed = true))(f) catch {
      case _: StagedCallReadSignal if outermost =>
        throw QueryCompilationErrors.readUnexecutedCallError()
    }
  }

  /**
   * Fails, under [[withoutExecution]], if `command`, which is about to run, reads the result of
   * a staged CALL, so that it does not run.
   */
  private[sql] def checkNoStagedCallRead(command: LogicalPlan): Unit = {
    if (executionSuppressed && readsStagedCall(command)) {
      throw new StagedCallReadSignal
    }
  }

  // A staged CALL that the command reads is the result of a DataFrame of the CALL, such as a
  // temporary view of a reference of SQL with references. The command that an EXECUTE IMMEDIATE
  // runs is not a child, so it is searched too.
  private def readsStagedCall(plan: LogicalPlan): Boolean = {
    var found = false
    plan.foreachWithSubqueries {
      case CommandResult(_, call: Call, _, _) if !call.execute => found = true
      case ExecuteImmediateCommand(command) => found ||= readsStagedCall(command)
      case _ =>
    }
    found
  }

  /**
   * Run `f` as [[withoutExecution]] does, but fail where a CALL would be staged. So nothing that
   * would run after the CALL or read its result does: the statements that follow it in a SQL
   * script, or the command of SQL with references that reads it. The failure is not one that a
   * SQL script can handle. The caller, such as Spark Connect PERSIST, runs this inside
   * [[trackingStagedCalls]], which reports the CALL, and rejects the plan with its own error.
   */
  private[sql] def rejectingCalls[T](f: => T): T = withoutExecution {
    withContext(_.copy(rejectsCalls = true))(f)
  }

  /**
   * Returns a copy of `call` that does not run, with its origin and tags, and records that a CALL
   * was staged. Under [[rejectingCalls]], fails instead, after recording it.
   */
  private[sql] def stage(call: Call): Call = {
    context.set(context.get().copy(stagedCall = true))
    if (context.get().rejectsCalls) throw new RejectedCallSignal
    val stagedCall = CurrentOrigin.withOrigin(call.origin)(call.copy(execute = false))
    stagedCall.copyTagsFrom(call)
    stagedCall
  }

  /**
   * Stages every CALL in `plan`, including those in subqueries, in CTE definitions and in the
   * statements, ELSE bodies and exception handlers of a SQL script.
   */
  private[sql] def stageCalls(plan: LogicalPlan): LogicalPlan =
    plan.transformDownWithSubqueriesAndPruning(mayHoldCall)(stageNode)

  // A CALL in a subquery, in a CTE definition, in the plan of a script statement, in the ELSE
  // body of a simple CASE or in an exception handler is not under a child, so its pattern does
  // not reach the nodes above it: such wrappers are always visited.
  private def mayHoldCall(plan: TreePatternBits): Boolean =
    plan.containsAnyPattern(CALL, UNRESOLVED_WITH, PLAN_EXPRESSION) ||
      plan.isInstanceOf[CompoundPlanStatement]

  // Stages the CALLs that `plan` holds outside of its children, which the traversal visits.
  private val stageNode: PartialFunction[LogicalPlan, LogicalPlan] = {
    case c: Call if c.execute => stage(c)
    case w: UnresolvedWith =>
      w.copy(cteRelations = w.cteRelations.map { cte =>
        cte.copy(plan = stageCalls(cte.plan).asInstanceOf[SubqueryAlias])
      })
    // The children of a statement are those of its plan, so only the root of the plan is staged
    // here.
    case s: SingleStatement if stageNode.isDefinedAt(s.parsedPlan) =>
      val root = s.parsedPlan
      val stagedRoot = CurrentOrigin.withOrigin(root.origin)(stageNode(root))
      stagedRoot.copyTagsFrom(root)
      CurrentOrigin.withOrigin(s.origin)(s.copy(parsedPlan = stagedRoot))
    case c: SimpleCaseStatement if c.elseBody.isDefined =>
      c.copy(elseBody = c.elseBody.map(stageCalls(_).asInstanceOf[CompoundBody]))
    case b: CompoundBody if b.handlers.nonEmpty =>
      b.copy(handlers = b.handlers.map { handler =>
        handler.copy(body = stageCalls(handler.body).asInstanceOf[CompoundBody])
      })
  }

  /**
   * Returns the outcome of `f` and whether a CALL was staged on this thread while it ran. A
   * caller can then tell that `f` met a CALL even if `f` failed on the staged CALL or dropped it.
   */
  private[sql] def trackingStagedCalls[T](f: => T): (Try[T], Boolean) = {
    var stagedCall = false
    val result = withContext(_.copy(stagedCall = false)) {
      val result = Try(f)
      stagedCall = context.get().stagedCall
      result
    }
    (result, stagedCall)
  }
}
