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
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeSet, Expression, GenericInternalRow}
import org.apache.spark.sql.catalyst.plans.logical.LocalRelation
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.connector.catalog.procedures.BoundProcedure
import org.apache.spark.sql.connector.read.{LocalScan, Scan}
import org.apache.spark.sql.errors.QueryCompilationErrors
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
}

/**
 * Physical plan node for the CALL statement. The planner creates its result cell, and all copies
 * of this node share it as a constructor argument, so they run the procedure at most once. A
 * QueryExecution plans a CALL once; the parent QueryExecution, whose command execution ran this
 * plan, then replaces the CALL in its own plan with a CallResult built from its output and rows.
 *
 * Reading `output` runs the procedure, as its columns are known only after it runs. So nothing
 * may read it before `run()`, which runs inside the CALL's SQL execution: `producedAttributes` is
 * empty, unlike other commands, and whole-stage codegen skips this node. A preparation rule,
 * including one that an extension injects, must not read the `output` or `schema` of a
 * `CallExec`, or it runs the procedure during planning, outside the CALL's SQL execution. The
 * `output` is the procedure's columns rather than `Nil`, like the logical `Call`, because
 * `QueryExecution.eagerlyExecute` builds the `CallResult` from it, `V2CommandExec.result` reads
 * it to apply `spark.sql.legacy.emptyV2WriteCommandOutput`, and `HiveResult` formats the rows of
 * the `CallExec` under a `CommandResultExec`.
 */
private[sql] case class CallExec(
    procedure: BoundProcedure,
    args: Seq[Expression],
    executionResult: CallExecutionResult) extends LeafV2CommandExec {

  override protected def stringArgs: Iterator[Any] = Iterator(procedure, args)

  // `references` and `missingInput` subtract this, so they would read `output`; a leaf with only
  // foldable arguments produces nothing that an expression could reference.
  override def producedAttributes: AttributeSet = AttributeSet.empty

  private def relations: Seq[LocalRelation] = executionResult.get {
    procedure.call(toInternalRow(args)).asScala.map(toRelation).toSeq
  }

  override def output: Seq[Attribute] = relations match {
    case Nil => Nil
    case Seq(relation) => relation.output
    case _ =>
      throw SparkException.internalError("Multi-result procedures are temporarily not supported")
  }

  override protected def run(): Seq[InternalRow] = relations match {
    case Nil => Seq.empty
    case Seq(relation) => relation.data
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

  private def toInternalRow(args: Seq[Expression]): InternalRow = {
    CallExec.checkFoldable(procedure, args)
    new GenericInternalRow(args.map(_.eval()).toArray)
  }
}

private[sql] object CallExec {
  /**
   * Checks that the optimized arguments of a CALL fold, as the procedure gets their values. An
   * argument that does not fold even after optimization, such as a nondeterministic expression
   * or a scalar subquery that the optimizer cannot inline, cannot be evaluated. The planner
   * checks this, so the CALL fails before its SQL execution starts and the procedure does not
   * run. It is not checked during analysis, which does not optimize the arguments.
   */
  def checkFoldable(procedure: BoundProcedure, args: Seq[Expression]): Unit = {
    args.zip(procedure.parameters).foreach { case (arg, param) =>
      if (!arg.foldable) {
        throw QueryCompilationErrors.nonFoldableArgumentError(
          procedure.name, param.name, param.dataType)
      }
    }
  }
}
