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

import org.apache.spark.SparkException
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.plans.logical.{AnalysisHelper, Call, LogicalPlan}
import org.apache.spark.sql.connector.catalog.procedures.BoundProcedure
import org.apache.spark.sql.errors.QueryCompilationErrors

/**
 * Checks a runnable CALL without executing the procedure:
 *  - It must be the root of its plan. A CALL's columns are known only after it runs, so an
 *    operator above it would be resolved against no columns. A staged CALL, as under EXPLAIN,
 *    does not run and may be nested.
 *  - Its optimized arguments must fold. A CALL analyzed only to be explained or validated, under
 *    `CallAnalysis.withoutExecution`, will not run, so this is not checked there, as for
 *    `EXPLAIN CALL`.
 *
 * With the legacy config `spark.sql.legacy.runCallDuringAnalysis`, `InvokeProcedures` runs a CALL
 * during analysis and checks its arguments, so this checks nothing.
 */
class CheckProcedureArguments(session: SparkSession) extends (LogicalPlan => Unit) {
  override def apply(plan: LogicalPlan): Unit = if (!InvokeProcedures.enabled) check(plan)

  // An analyzed operator and its descendants were checked when they were analyzed. The children of
  // an operator that is not analyzed yet are tested even when analyzed themselves, which a CALL
  // that EXECUTE IMMEDIATE spliced in is.
  private def check(plan: LogicalPlan): Unit = if (!plan.analyzed) {
    plan.children.foreach {
      case c: Call if c.execute => throw QueryCompilationErrors.nestedCallError(c.origin)
      case _ =>
    }
    plan.children.foreach(check)
    if (!CallAnalysis.executionSuppressed) checkCall(plan)
  }

  private def checkCall(plan: LogicalPlan): Unit = plan match {
    case c: Call if c.resolved && c.bound && c.execute =>
      val ResolvedBoundProcedure(_, _, procedure) = c.procedure: @unchecked
      // The optimizer uses general tree transforms; analyze the copy without mutating the CALL.
      val optimized = AnalysisHelper.allowInvokingTransformsInAnalyzer {
        session.sessionState.optimizer.execute(c.clone())
      }
      optimized match {
        case Call(_: ResolvedBoundProcedure, args, _) => checkFoldable(procedure, args)
        case Call(_, args, _) =>
          checkFoldable(procedure, args)
          throw SparkException.internalError("Unexpected plan for optimized CALL statement")
        case _ =>
          throw SparkException.internalError("Unexpected plan for optimized CALL statement")
      }
    case _ =>
  }

  private def checkFoldable(procedure: BoundProcedure, args: Seq[Expression]): Unit = {
    args.zip(procedure.parameters).foreach { case (arg, param) =>
      if (!arg.foldable) {
        throw QueryCompilationErrors.nonFoldableArgumentError(
          procedure.name, param.name, param.dataType)
      }
    }
  }
}
