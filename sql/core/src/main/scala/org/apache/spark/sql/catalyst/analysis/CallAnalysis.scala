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

import org.apache.spark.sql.catalyst.plans.logical.{Call, CompoundBody, CompoundPlanStatement, LogicalPlan, SimpleCaseStatement, SingleStatement, SubqueryAlias, UnresolvedWith}
import org.apache.spark.sql.catalyst.trees.{CurrentOrigin, TreePatternBits}
import org.apache.spark.sql.catalyst.trees.TreePattern.{CALL, PLAN_EXPRESSION, UNRESOLVED_WITH}

/**
 * How CALLs are handled on a thread: whether they run, whether a CALL is rejected where it would
 * be staged, whether a CALL at the root of a DataFrame is nested in another plan, whether a
 * command may run, whether a SQL script runs, and whether a CALL was staged. Each scope of
 * [[CallAnalysis]] sets some of the others for the code it runs and restores the outer context
 * when it ends, keeping a CALL that it staged recorded.
 *
 * @param executionSuppressed Set by [[CallAnalysis.withoutExecution]]: no CALL runs, and command
 *                            execution stages a CALL instead.
 * @param rejectsCalls Set by [[CallAnalysis.rejectingCalls]], always with `executionSuppressed`:
 *                     staging a CALL fails.
 * @param nestedInput Set by [[CallAnalysis.asNestedInput]]: a CALL at the root of a DataFrame
 *                    fails with NESTED_CALL.
 * @param defersCommands Set by [[CallAnalysis.stagingUnlessCommandRuns]]: a command or a SQL
 *                       script stops the code before it runs.
 * @param inScript Set by [[CallAnalysis.asScriptStatements]]: a SQL script runs.
 * @param stagedCall Whether a CALL was staged, as reported by
 *                   [[CallAnalysis.trackingStagedCalls]].
 */
private[sql] case class CallAnalysisContext(
    executionSuppressed: Boolean = false,
    rejectsCalls: Boolean = false,
    nestedInput: Boolean = false,
    defersCommands: Boolean = false,
    inScript: Boolean = false,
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

  // Thrown where a CALL is rejected, or where a command would run while commands are deferred.
  // Neither is a `SparkThrowable`, so the exception handler of a SQL script does not catch them
  // and run its own statements. The caller of `rejectingCalls` reports a rejected CALL with its
  // own error, and `stagingUnlessCommandRuns` runs its code again.
  private class RejectedCallSignal extends RuntimeException(null, null, false, false)
  private class DeferredCommandSignal extends RuntimeException(null, null, false, false)

  private[sql] def inNestedInput: Boolean = context.get().nestedInput

  /**
   * Run `f`, which builds a DataFrame of the plan of an input of another plan, to compute that
   * other plan: a CALL that the command execution of the DataFrame would run as its root is
   * nested under the other plan, so it fails with NESTED_CALL instead, as a CALL under another
   * operator does. Spark Connect relation transforms are the code that builds such DataFrames.
   */
  private[sql] def asNestedInput[T](f: => T): T = withContext(_.copy(nestedInput = true))(f)

  /**
   * Run `f`, a SQL script, whose statements are not nested in the plan that runs the script: a
   * script does not return the result of a CALL statement, so its CALLs run as roots. A script
   * runs commands, so it does not start where commands are deferred.
   */
  private[sql] def asScriptStatements[T](f: => T): T = {
    beforeCommandRuns()
    withContext(_.copy(nestedInput = false, inScript = true))(f)
  }

  /**
   * Whether a CALL that EXECUTE IMMEDIATE assigns INTO variables runs under
   * [[withoutExecution]]: in a SQL script that runs, as for a Spark Connect EXPLAIN request, the
   * statements after it act on the variables, so it runs through [[withExecution]], as the script
   * does when it is executed. Elsewhere, as for EXPLAIN of the statement, it is staged.
   */
  private[sql] def runsAssignedCall: Boolean = {
    val current = context.get()
    current.executionSuppressed && current.inScript && !current.rejectsCalls
  }

  /** Run `f` with CALLs executed, under [[withoutExecution]] too. */
  private[sql] def withExecution[T](f: => T): T =
    withContext(_.copy(executionSuppressed = false))(f)

  private[sql] def executionSuppressed: Boolean = context.get().executionSuppressed

  /**
   * Run `f` with CALLs left unexecuted on this thread, including a CALL inside EXECUTE IMMEDIATE
   * and one that a DataFrame built during `f` would run: the analysis does not run it, and
   * command execution stages it instead. For callers that analyze or explain statements without
   * running them. A SQL script that runs `f`, as for EXPLAIN in a script, does not run what `f`
   * analyzes, so `f` is not in that script.
   *
   * Two cases inside `f` still run CALLs, as they do when the statement is executed: a SQL
   * script that runs during `f`, through [[asScriptStatements]], runs a CALL that EXECUTE
   * IMMEDIATE assigns INTO variables ([[runsAssignedCall]]), unless [[rejectingCalls]] rejects
   * it; and the body of [[stagingUnlessCommandRuns]] runs again with execution, CALLs included,
   * when it would run a command or a SQL script.
   */
  private[sql] def withoutExecution[T](f: => T): T =
    withContext(_.copy(executionSuppressed = true, inScript = false))(f)

  /** Runs code with commands deferred or not, as [[stagingUnlessCommandRuns]] decides. */
  private[sql] trait CommandDeferral {
    def apply[T](f: => T): T
  }

  /**
   * Run `body`, which may run commands even under [[withoutExecution]], such as the command or
   * SQL script of SQL with references, which a Spark Connect EXPLAIN request runs. There, a
   * command would read a staged CALL as a result without rows or columns, and the result of
   * `body` would not be reused, as a CALL was staged for it. So `body` runs first with its CALLs
   * staged, and the code that it runs through the deferral it gets stops before a command or a
   * SQL script runs; then `body` runs again with execution, CALLs included, so that the command
   * writes and returns what it does when `body` is executed. If that code runs no command, as for
   * a query or a CALL at its root, no CALL runs. Outside [[withoutExecution]], under
   * [[rejectingCalls]] and inside an outer `stagingUnlessCommandRuns`, which decides for it,
   * `body` just runs.
   */
  private[sql] def stagingUnlessCommandRuns[T](body: CommandDeferral => T): T = {
    val outer = context.get()
    if (!outer.executionSuppressed || outer.rejectsCalls || outer.defersCommands) {
      body(noDeferral)
    } else {
      try body(deferral) catch {
        case _: DeferredCommandSignal =>
          // Nothing ran: forget the CALLs that were staged, as they now run.
          context.set(outer)
          withContext(_.copy(executionSuppressed = false))(body(noDeferral))
      }
    }
  }

  private val deferral = new CommandDeferral {
    override def apply[T](f: => T): T = withContext(_.copy(defersCommands = true))(f)
  }

  private val noDeferral = new CommandDeferral {
    override def apply[T](f: => T): T = f
  }

  /** Stops the code that defers commands before a command runs. */
  private[sql] def beforeCommandRuns(): Unit = {
    if (context.get().defersCommands) throw new DeferredCommandSignal
  }

  /**
   * Run `f`, a command that the code deferring commands runs for itself rather than for the
   * statement it runs, such as registering the temporary view of a reference of SQL with
   * references: it runs even where commands are deferred.
   */
  private[sql] def allowingCommands[T](f: => T): T =
    withContext(_.copy(defersCommands = false))(f)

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
