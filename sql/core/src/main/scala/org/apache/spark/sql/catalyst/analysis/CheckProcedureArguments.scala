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

/** Validates optimized CALL arguments without executing the procedure. */
class CheckProcedureArguments(session: SparkSession) extends (LogicalPlan => Unit) {
  override def apply(plan: LogicalPlan): Unit = plan.foreachUp {
    case c: Call if !c.analyzed && c.resolved && c.bound && c.execute =>
      val ResolvedBoundProcedure(_, _, procedure) = c.procedure: @unchecked
      // The optimizer uses general tree transforms; analyze the copy without mutating the CALL.
      val optimized = AnalysisHelper.allowInvokingTransformsInAnalyzer {
        session.sessionState.optimizer.execute(c.clone())
      }
      optimized match {
        case Call(_: ResolvedBoundProcedure, args, _) => checkFoldable(procedure, args)
        case optimized =>
          optimized match {
            case Call(_, args, _) => checkFoldable(procedure, args)
            case _ =>
          }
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

object CallAnalysis {
  private val suppressed: ThreadLocal[Boolean] = ThreadLocal.withInitial(() => false)

  private[sql] def executionSuppressed: Boolean = suppressed.get()

  /**
   * Run `f` with CALL left unexecuted by analysis on this thread, including
   * CALL inside EXECUTE IMMEDIATE. For callers that analyze statements without
   * running them.
   */
  private[sql] def withoutExecution[T](f: => T): T = {
    val previous = suppressed.get()
    suppressed.set(true)
    try f finally suppressed.set(previous)
  }
}
