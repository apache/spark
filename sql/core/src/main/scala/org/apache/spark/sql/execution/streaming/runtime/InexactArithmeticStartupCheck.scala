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

package org.apache.spark.sql.execution.streaming.runtime

import scala.collection.mutable

import org.apache.spark.sql.catalyst.expressions.{Add, BinaryArithmetic, Expression, Multiply}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.types.{DataType, DecimalType}

/**
 * Rejects a streaming query whose analysis may have matched other chains of inexact `Add` or
 * `Multiply` than an analysis with the re-association setting that its state requires.
 *
 * The analyzer replaces an expression that is semantically equal to a grouping or selected
 * expression by a reference to it. Changing the setting in the analyzed operators, as
 * [[MicroBatchExecution]] does for the later phases, does not undo that choice. The two settings
 * match different expressions only if one of them is a chain of three or more operands:
 *  - An analysis that re-associated chains may have replaced a chain by a differently associated
 *    one, which is then the only one left in the plan, so any such chain is rejected.
 *  - An analysis that did not leaves both in the plan, so a chain that is the only inexact
 *    expression of its operator is accepted. The other one can have fewer than three operands,
 *    as a part of it can be replaced on its own.
 *
 * A capped decimal sum and an exact one can also be differently associated forms of one sum. They
 * then have the same type, so the exact one has the maximum precision too. An exact product has no
 * capped form, as the uncapped precision of a product does not depend on how it is associated.
 */
private[runtime] object InexactArithmeticStartupCheck {

  def apply(plan: LogicalPlan, reassociate: Boolean): Unit = {
    val roots = mutable.ArrayBuffer[BinaryArithmetic]()
    val exactSums = mutable.ArrayBuffer[BinaryArithmetic]()

    def visit(e: Expression): Unit = e match {
      case op @ (_: Add | _: Multiply)
          if BinaryArithmetic.isNonAssociative(op.asInstanceOf[BinaryArithmetic]) =>
        roots += op.asInstanceOf[BinaryArithmetic]
        operands(op).foreach(visit)
      case add: Add if isMaxPrecisionDecimal(add.dataType) =>
        exactSums += add
        operands(add).foreach(visit)
      case _ => e.children.foreach(visit)
    }

    plan.foreachWithSubqueries(_.expressions.foreach(visit))
    // If the analysis did not re-associate chains, the capped form is still in the plan.
    val cappedTypes = roots.collect { case add: Add => add.dataType }.toSet
    roots ++= exactSums.filter(add => !reassociate || cappedTypes.contains(add.dataType))
    roots.groupBy(_.getClass).values.foreach { sameOp =>
      val distinctRoots = sameOp.distinctBy(_.canonicalized).toSeq
      val mismatched = distinctRoots.filter { root =>
        val chain = operands(root)
        root.evalContext.reassociateInexactArithmetic != reassociate && chain.size > 2 &&
          (BinaryArithmetic.isNonAssociative(root) || BinaryArithmetic.canCapDecimalSum(chain))
      }
      if (mismatched.nonEmpty && (!reassociate || distinctRoots.size > 1)) {
        throw QueryExecutionErrors.streamingInexactArithmeticReassociationMismatchError(
          mismatched, reassociate)
      }
    }
  }

  private def isMaxPrecisionDecimal(dataType: DataType): Boolean = dataType match {
    case d: DecimalType => d.precision == DecimalType.MAX_PRECISION
    case _ => false
  }

  /** The operands of the chain of operators of the class of `root` that starts at `root`. */
  private def operands(root: Expression): Seq[Expression] = {
    val result = mutable.ArrayBuffer[Expression]()
    val stack = mutable.Stack(root)
    while (stack.nonEmpty) {
      val current = stack.pop()
      if (current.getClass == root.getClass) {
        current.children.foreach(stack.push)
      } else {
        result += current
      }
    }
    result.toSeq
  }
}
