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

import org.apache.spark.sql.catalyst.expressions.{CaseWhen, Expression, LambdaFunction, With}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.CASE_WHEN
import org.apache.spark.sql.internal.SQLConf

/**
 * Reads a nondeterministic operand of a simple CASE once. The parser copies the operand into the
 * condition of every WHEN (see [[CaseWhen.SIMPLE_CASE_OPERAND]]), so each WHEN would read it again
 * and the CASE could match none of them, e.g. `CASE CAST(rand() * 3 AS INT) WHEN 0 ... WHEN 1 ...
 * WHEN 2 ... END` could return NULL. This puts the operand in a [[With]] around the CASE instead.
 *
 * It is the last batch that [[Optimizer]] defines, so the rules that simplify a CASE see it as it
 * was written, and it runs after [[RewriteWithExpression]]: the `With` is never hoisted into a
 * `Project`, and the operand is still read where the CASE reads it, at its first WHEN, only for the
 * rows an `AND` reaches, inside a `TryEval`, and per element in a lambda function. Subqueries are
 * left to `OptimizeSubqueries`, which runs the whole optimizer on them. A deterministic operand
 * reads the same value every time, so it is left as it is.
 *
 * The rules before it may have copied a CASE whole: `PushFoldableIntoBranches` turns
 * `CASE (CASE op WHEN ...) WHEN 'a' ... WHEN 'b' ... END` into a CASE with a copy of the inner CASE
 * in each condition. So the copies of one operand found in two conditions or more are read once,
 * whatever CASE they sit in, by the outermost CASE that holds them, which is the first one a
 * top-down transform meets.
 */
object MemoizeSimpleCaseOperand extends Rule[LogicalPlan] {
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

  // The copies that no other copy encloses. A copy in a lambda function is read per element, so it
  // is left to a CASE in that lambda function.
  private def copies(e: Expression): Seq[Expression] = e match {
    case _ if operandId(e).isDefined => Seq(e)
    case _: LambdaFunction => Nil
    case _ => e.children.flatMap(copies)
  }

  private def memoizeOperands(caseWhen: CaseWhen): Expression = {
    val copiesPerCondition = caseWhen.branches.map { case (condition, _) => copies(condition) }
    val toMemoize = copiesPerCondition.flatten.groupBy(operandId(_).get).toSeq.sortBy(_._1)
      .collect {
        case (id, sameOperand) if !sameOperand.head.deterministic &&
            copiesPerCondition.count(_.exists(operandId(_).contains(id))) > 1 &&
            sameOperand.map(_.dataType).distinct.length == 1 =>
          id -> sameOperand.head
      }
    if (toMemoize.isEmpty) {
      caseWhen
    } else {
      val (ids, operands) = toMemoize.unzip
      With(operands: _*) { refs =>
        val refOf = ids.zip(refs).toMap
        def replace(e: Expression): Expression = e match {
          case _ if operandId(e).isDefined => refOf.getOrElse(operandId(e).get, e)
          case _: LambdaFunction => e
          case _ => e.mapChildren(replace)
        }
        caseWhen.copy(branches = caseWhen.branches.map { case (c, v) => (replace(c), v) })
      }
    }
  }
}
