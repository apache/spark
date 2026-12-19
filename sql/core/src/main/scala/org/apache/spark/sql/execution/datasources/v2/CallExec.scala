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

package org.apache.spark.sql.execution.datasources.v2

import scala.jdk.CollectionConverters.IteratorHasAsScala

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.ScalarProcedureArg
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression, GenericInternalRow}
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, ScalarWritebackTarget}
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.connector.catalog.procedures.{BoundProcedure, ProcedureParameter}
import org.apache.spark.sql.connector.read.{LocalScan, Scan}
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.command.SQLStoredProcedure
import org.apache.spark.util.ArrayImplicits._
import org.apache.spark.util.LazyTry

/** The result of a CALL, shared by the copies of its [[CallExec]]. */
private[sql] class CallExecutionResult {
  private var cached: Option[LazyTry[Seq[LocalRelation]]] = None

  def get(compute: => Seq[LocalRelation]): Seq[LocalRelation] = {
    val result = synchronized {
      cached.getOrElse {
        val value = LazyTry(compute)
        cached = Some(value)
        value
      }
    }
    result.get
  }

  /** The result if the procedure ran, without running it. */
  def materialized: Option[Seq[LocalRelation]] = synchronized(cached).map(_.get)
}

/**
 * Physical plan node for the CALL statement. The planner creates its result cell, and all copies
 * of this node share it as a constructor argument, so they run the procedure at most once. A
 * QueryExecution plans a CALL once; the parent QueryExecution, whose command execution ran this
 * plan, then replaces the CALL in its own plan with a CallResult built from its result.
 *
 * `run()`, which runs inside the CALL's SQL execution, is the only place that runs the procedure.
 * It materializes the procedure's columns and rows together, as the columns are known only after
 * the procedure runs. So `output` is empty, like that of the logical `Call`, and reading the
 * schema of the plan does not run the procedure; [[resultOutput]] has the columns once it ran.
 *
 * @param procedureName The qualified name of the procedure, which the node renders.
 */
private[sql] case class CallExec(
    procedureName: String,
    procedure: BoundProcedure,
    args: Seq[Expression],
    executionResult: CallExecutionResult,
    writebackTargets: Seq[Option[ScalarWritebackTarget]] = Nil) extends LeafV2CommandExec {

  override protected def stringArgs: Iterator[Any] = Iterator(procedureName, args)

  override def output: Seq[Attribute] = Nil

  // The rows of a CALL have columns, which `output` does not list.
  override protected def outputKnownOnlyAfterRun: Boolean = true

  override protected def run(): Seq[InternalRow] = {
    val relations = executionResult.get {
      procedure.call(toInternalRow(args)).asScala.map(toRelation).toSeq
    }
    single(relations).map(_.data).getOrElse(Seq.empty)
  }

  /** The columns of the procedure's result. Valid only after the procedure ran. */
  def resultOutput: Seq[Attribute] = executionResult.materialized match {
    case Some(relations) => single(relations).map(_.output).getOrElse(Nil)
    case None => throw SparkException.internalError("The result of a CALL is read before it ran")
  }

  private def single(relations: Seq[LocalRelation]): Option[LocalRelation] = relations match {
    case Nil => None
    case Seq(relation) => Some(relation)
    case _ =>
      throw SparkException.internalError("Multi-result procedures are temporarily not supported")
  }

  private def toRelation(scan: Scan): LocalRelation = scan match {
    case s: LocalScan =>
      val attrs = DataTypeUtils.toAttributes(s.readSchema)
      LocalRelation(attrs, s.rows.toImmutableArraySeq)
    case _ =>
      throw SparkException.internalError(
        s"Only local scans are temporarily supported as procedure output: ${scan.getClass.getName}")
  }

  // The planner checked that the arguments fold (`checkFoldable`) before it built this node. A SQL
  // procedure takes its arguments wrapped, as the same node also runs the procedures of
  // connectors.
  private def toInternalRow(args: Seq[Expression]): InternalRow = procedure match {
    case _: SQLStoredProcedure =>
      val parameters = procedure.parameters
      new GenericInternalRow(args.zipWithIndex.map { case (arg, index) =>
        // An OUT parameter starts as NULL, and its argument is the variable of the caller that
        // the procedure writes when it completes: it is not an input, so it is not evaluated.
        val isOut = parameters(index).mode() == ProcedureParameter.Mode.OUT
        val value = if (isOut) null else arg.eval()
        ScalarProcedureArg(value, writebackTargets.lift(index).flatten.map(_.variable))
      }.toArray[Any])
    case _ =>
      new GenericInternalRow(args.map(_.eval()).toArray)
  }
}

private[sql] object CallExec {
  /** The columns of the result of the CALL that `plan`, which ran, planned. */
  def resultOutput(plan: SparkPlan): Seq[Attribute] = plan.collectFirst {
    case call: CallExec => call.resultOutput
  }.getOrElse(throw SparkException.internalError(s"No CALL in the executed plan:\n$plan"))

  /**
   * Checks that the optimized arguments of a CALL fold, as the procedure gets their values. An
   * argument that does not fold even after optimization, such as a nondeterministic expression
   * or a scalar subquery that the optimizer cannot inline, cannot be evaluated. The planner
   * checks this when it plans a runnable CALL. Command execution plans a root CALL inside the
   * CALL's own SQL execution, so the CALL fails before `run()` invokes the procedure, and that
   * SQL execution ends with the failure. Without `spark.sql.legacy.runCallDuringAnalysis` the
   * analysis does not check this, as it does not optimize the arguments; with it,
   * `InvokeProcedures` optimizes the arguments and checks that they fold before it invokes the
   * procedure.
   */
  def checkFoldable(procedure: BoundProcedure, args: Seq[Expression]): Unit = {
    checkFoldable(procedure.name, procedure.parameters.toSeq, args)
  }

  def checkFoldable(
      procedureName: String,
      parameters: Seq[ProcedureParameter],
      args: Seq[Expression],
      skipOutParameters: Boolean = false): Unit = {
    args.zip(parameters).foreach { case (arg, param) =>
      // The argument of an OUT parameter of a SQL procedure is a variable that is written, not
      // an input.
      val isInput = !(skipOutParameters && param.mode() == ProcedureParameter.Mode.OUT)
      if (isInput && !arg.foldable) {
        throw QueryCompilationErrors.nonFoldableArgumentError(
          procedureName, param.name, param.dataType)
      }
    }
  }
}
