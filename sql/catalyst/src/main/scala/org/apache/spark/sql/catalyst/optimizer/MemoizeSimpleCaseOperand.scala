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

package org.apache.spark.sql.catalyst.optimizer

import org.apache.spark.sql.catalyst.expressions.{CaseWhen, Expression, ExternalUserDefinedFunction, LambdaFunction, PythonUDF, With}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.catalyst.trees.TreePattern.CASE_WHEN
import org.apache.spark.sql.internal.SQLConf

/**
 * Reads a nondeterministic operand of a simple CASE once. The parser copies the operand into the
 * condition of every WHEN (see [[CaseWhen.SIMPLE_CASE_OPERAND]]), so each WHEN would read it again
 * and the CASE could match none of them, e.g. `CASE CAST(rand() * 3 AS INT) WHEN 0 ... WHEN 1 ...
 * WHEN 2 ... END` could return NULL. This puts the operand in a [[With]] around the CASE instead.
 *
 * It is the last batch that [[Optimizer]] defines, so the rules that simplify a CASE see it as it
 * was written, and it runs after [[RewriteWithExpression]], which leaves a `With` marked with
 * [[READ_IN_PLACE]] where it is when a plan is optimized again, as `UnionLoopExec` does with the
 * anchor and the recursive step of a recursive CTE. So the `With` is never hoisted into a
 * `Project`, and the operand is still read where the CASE reads it, at its first WHEN, only for the
 * rows an `AND` reaches, inside a `TryEval`, and per element in a lambda function. Subqueries are
 * left to `OptimizeSubqueries`, which runs the whole optimizer on them. A deterministic operand
 * reads the same value every time, so it is left as it is.
 *
 * The rules before it may have copied a CASE whole: `PushFoldableIntoBranches` turns
 * `CASE (CASE op WHEN ...) WHEN 'a' ... WHEN 'b' ... END` into a CASE with a copy of the inner CASE
 * in each condition, but keeps the inner CASE whole in a condition that compares it with a column.
 * So the copies of one operand found in two conditions or more are read once, whatever CASE or copy
 * of another operand they sit in, by the outermost CASE that holds them, which is the first one a
 * top-down transform meets. Copies that all sit in copies of another operand read once are read
 * with that one, and an operand whose copies hold copies of another is read in a `With` inside the
 * other's.
 */
object MemoizeSimpleCaseOperand extends Rule[LogicalPlan] {
  /**
   * Marks each `With` this rule builds, and the `With` that replaces a row value ordering whose
   * leading field is nondeterministic (see `RowValueComparison`).
   */
  val READ_IN_PLACE = TreeNodeTag[Unit]("read_in_place")

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (conf.getConf(SQLConf.ALWAYS_INLINE_COMMON_EXPR)) {
      plan
    } else {
      plan.transformAllExpressionsWithPruning(_.containsPattern(CASE_WHEN)) {
        // A condition that holds a copy of a nondeterministic operand is nondeterministic too.
        case c: CaseWhen if c.branches.exists(!_._1.deterministic) => memoizeOperands(c)
      }
    }
  }

  private def operandId(e: Expression): Option[Long] =
    e.getTagValue(CaseWhen.SIMPLE_CASE_OPERAND)

  // A lambda function reads its copies per element, and a later batch moves a UDF call out of
  // the CASE, so the copies in either are left to a CASE inside them.
  private def readApart(e: Expression): Boolean = e match {
    case _: LambdaFunction | _: PythonUDF | _: ExternalUserDefinedFunction => true
    case _ => false
  }

  // Each copy, with the ids of the copies around it.
  private def copies(e: Expression, around: Set[Long] = Set.empty): Seq[(Expression, Set[Long])] =
    operandId(e).filterNot(around) match {
      case Some(id) =>
        (e, around) +: (if (readApart(e)) Nil else e.children.flatMap(copies(_, around + id)))
      case None if readApart(e) => Nil
      case None => e.children.flatMap(copies(_, around))
    }

  private def memoizeOperands(caseWhen: CaseWhen): Expression = {
    val copiesPerCondition = caseWhen.branches.map { case (condition, _) => copies(condition) }
    val candidates = copiesPerCondition.flatten.groupBy(c => operandId(c._1).get).filter {
      case (id, sameOperand) => !sameOperand.head._1.deterministic &&
        copiesPerCondition.count(_.exists(c => operandId(c._1).contains(id))) > 1 &&
        sameOperand.map(_._1.dataType).distinct.length == 1
    }
    // Copies that all sit in copies of another operand read once are read once with that one.
    def readOnce(id: Long): Boolean = !candidates.keys.exists { other =>
      other != id && candidates(id).forall(_._2.contains(other)) && readOnce(other)
    }
    val toMemoize = candidates.toSeq.sortBy(_._1).filter { case (id, _) => readOnce(id) }
    if (toMemoize.isEmpty) caseWhen else memoize(toMemoize, Map.empty, caseWhen)
  }

  // Reads the operands whose copies hold no copy of the others in a `With`, around a `With` for the
  // others, whose definitions read the first ones through their references.
  private def memoize(
      operands: Seq[(Long, Seq[(Expression, Set[Long])])],
      refOf: Map[Long, Expression],
      caseWhen: CaseWhen): Expression = {
    def replace(e: Expression): Expression = e match {
      case _ if operandId(e).exists(refOf.contains) => refOf(operandId(e).get)
      case _ if readApart(e) => e
      case _ => e.mapChildren(replace)
    }
    if (operands.isEmpty) {
      caseWhen.copy(branches = caseWhen.branches.map { case (c, v) => (replace(c), v) })
    } else {
      val (holding, first) = operands.partition { case (id, _) =>
        operands.exists { case (other, otherCopies) =>
          other != id && otherCopies.exists(_._2.contains(id))
        }
      }
      val defs = first.map { case (_, sameOperand) => replace(sameOperand.head._1) }
      val w = With(defs: _*) { refs =>
        memoize(holding, refOf ++ first.map(_._1).zip(refs), caseWhen)
      }
      w.setTagValue(READ_IN_PLACE, ())
      w
    }
  }
}
