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

object CallAnalysis {
  private val suppressed: ThreadLocal[Boolean] = ThreadLocal.withInitial(() => false)
  private val staged: ThreadLocal[Boolean] = ThreadLocal.withInitial(() => false)
  private val rejection: ThreadLocal[Option[() => Throwable]] =
    ThreadLocal.withInitial(() => None)
  private val nestedInput: ThreadLocal[Boolean] = ThreadLocal.withInitial(() => false)

  private[sql] def inNestedInput: Boolean = nestedInput.get()

  /**
   * Run `f`, which builds a DataFrame of the plan of an input of another plan, to compute that
   * other plan: a CALL that the command execution of the DataFrame would run as its root is
   * nested under the other plan, so it fails with NESTED_CALL instead, as a CALL under another
   * operator does.
   */
  private[sql] def asNestedInput[T](f: => T): T = {
    val previous = nestedInput.get()
    nestedInput.set(true)
    try f finally nestedInput.set(previous)
  }

  private[sql] def executionSuppressed: Boolean = suppressed.get()

  /**
   * Run `f` with every CALL left unexecuted on this thread, including a CALL inside EXECUTE
   * IMMEDIATE and one that a SQL script or a DataFrame built during `f` would run: the analysis
   * does not run it, and command execution stages it instead. For callers that analyze or
   * explain statements without running them.
   */
  private[sql] def withoutExecution[T](f: => T): T = {
    val previous = suppressed.get()
    suppressed.set(true)
    try f finally suppressed.set(previous)
  }

  /**
   * Run `f` as [[withoutExecution]] does, but fail with `error` where a CALL would be staged. So
   * nothing that would run after the CALL or read its result does: the statements that follow it
   * in a SQL script, or the command of SQL with references that reads it. For callers that reject
   * a plan with a CALL, such as Spark Connect PERSIST.
   */
  private[sql] def rejectingCalls[T](error: => Throwable)(f: => T): T = withoutExecution {
    val previous = rejection.get()
    rejection.set(Some(() => error))
    try f finally rejection.set(previous)
  }

  /**
   * Returns a copy of `call` that does not run, with its origin and tags, and records that a CALL
   * was staged. Under [[rejectingCalls]], fails instead.
   */
  private[sql] def stage(call: Call): Call = {
    staged.set(true)
    rejection.get().foreach(error => throw error())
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
    val previous = staged.get()
    staged.set(false)
    try {
      val result = Try(f)
      (result, staged.get())
    } finally {
      staged.set(previous || staged.get())
    }
  }
}
