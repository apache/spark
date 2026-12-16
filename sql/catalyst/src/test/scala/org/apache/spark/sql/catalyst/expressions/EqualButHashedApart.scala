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

package org.apache.spark.sql.catalyst.expressions

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, EmptyBlock, ExprCode, FalseLiteral, JavaCode}
import org.apache.spark.sql.types.{DataType, IntegerType}

/**
 * A leaf that is equal to every other instance, so `semanticEquals` to it, but hashes by `value`
 * and evaluates to it: its `equals` and `hashCode` disagree, as SPARK-62196 reports for a
 * `Literal` of 0.0 and one of -0.0. Unlike a `Literal`, it is not foldable, so the optimizer
 * keeps it, though it can still rewrite the expressions around it, e.g. fold `(x + 10) + 1` into
 * `x + 11`. As instances are equal, `fastEquals` takes one for any other, so a tree
 * transformation that replaces one with another keeps the old one.
 */
case class EqualButHashedApart(value: Int) extends LeafExpression {
  override def equals(other: Any): Boolean = other.isInstanceOf[EqualButHashedApart]
  override def hashCode(): Int = value
  override def nullable: Boolean = false
  override def dataType: DataType = IntegerType
  override def eval(input: InternalRow): Any = value
  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val literal = JavaCode.literal(value.toString, IntegerType)
    ev.copy(code = EmptyBlock, isNull = FalseLiteral, value = literal)
  }
}

object EqualButHashedApart {
  /**
   * `1 + 10` and `2 + 10` over `EqualButHashedApart`: `semanticEquals`, but hashed differently,
   * and evaluated to 11 and 12. Checks both, so that a test built on them cannot pass because
   * the two are not common subexpressions of each other.
   */
  def twoSums: (Expression, Expression) = {
    val (one, two) =
      (Add(EqualButHashedApart(1), Literal(10)), Add(EqualButHashedApart(2), Literal(10)))
    assert(one.semanticEquals(two), s"$one and $two must be semanticEquals")
    assert(one.semanticHash() != two.semanticHash(), s"$one and $two must hash differently")
    (one, two)
  }

  /**
   * Checks that the common subexpressions of `exprs` are exactly the two of `twoSums`, each used
   * twice, so that a test built on them cannot pass because they are not eliminated. They are
   * told apart by the values they evaluate to, since they are equal as expressions.
   */
  def checkTwoCommonSubexpressions(exprs: Seq[Expression]): Unit = {
    val equivalence = new EquivalentExpressions
    exprs.foreach(equivalence.addExprTree(_))
    val states = equivalence.getAllExprStates(1)
    assert(states.map(_.expr.eval().asInstanceOf[Int]).sorted == Seq(11, 12), states)
    assert(states.map(_.useCount) == Seq(2, 2), states)
  }
}
