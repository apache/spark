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

/** A result cell owned by the QueryExecution that plans a CALL. */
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

private[sql] object CallExec {
  private val currentResult = new ThreadLocal[CallExecutionResult]

  def withResult[T](result: CallExecutionResult)(f: => T): T = {
    val previous = currentResult.get()
    currentResult.set(result)
    try f finally {
      if (previous == null) currentResult.remove() else currentResult.set(previous)
    }
  }

  def resultForPlanning(): CallExecutionResult = {
    Option(currentResult.get()).getOrElse(new CallExecutionResult)
  }
}

/**
 * Physical plan node for the CALL statement. The QueryExecution that plans the CALL owns the
 * result cell, which all copies of this node share, so the copies run the procedure at most
 * once; the parent QueryExecution, whose command execution ran this plan, then replaces the
 * CALL in its own plan with a CallResult built from this plan's output and rows.
 *
 * Reading `output` runs the procedure, as its columns are known only after it runs. So nothing
 * may read it before `run()`, which runs inside the CALL's SQL execution: `producedAttributes` is
 * empty, unlike other commands, and whole-stage codegen skips this node.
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
    args.zip(procedure.parameters).foreach { case (arg, param) =>
      if (!arg.foldable) {
        throw QueryCompilationErrors.nonFoldableArgumentError(
          procedure.name, param.name, param.dataType)
      }
    }
    new GenericInternalRow(args.map(_.eval()).toArray)
  }
}
