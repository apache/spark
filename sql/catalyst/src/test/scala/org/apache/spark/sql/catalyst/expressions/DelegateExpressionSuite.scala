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

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.types.{BooleanType, StringType}
import org.apache.spark.unsafe.types.UTF8String

class DelegateExpressionSuite extends SparkFunSuite with ExpressionEvalHelper {

  private val a = AttributeReference("a", StringType)()

  test("luhn_check has only its input as a child and evaluates through its hidden replacement") {
    val e = Luhncheck(a)
    assert(e.children == Seq(a))
    assert(!e.exists(_.isInstanceOf[StaticInvoke]), e)
    assert(e.dataType == BooleanType)
    assert(e.sql == "luhn_check(a)")

    // `checkEvaluation` runs the interpreted path and the generated code.
    checkEvaluation(Luhncheck(Literal("79927398713")), true)
    checkEvaluation(Luhncheck(Literal("79927398714")), false)
    checkEvaluation(Luhncheck(Literal.create(null, StringType)), null)
    val input = BoundReference(0, StringType, nullable = true)
    checkEvaluation(Luhncheck(input), true, InternalRow(UTF8String.fromString("8112189876")))
    checkEvaluation(Luhncheck(input), null, InternalRow(null))
  }

  test("a rewritten input rebuilds the replacement") {
    val e = Luhncheck(a)
    assert(!e.foldable)
    val rewritten = e.transform { case `a` => Literal("79927398713") }
    assert(rewritten.foldable)
    assert(rewritten.eval() == true)
  }

  test("properties come from the replacement and the inputs") {
    val e = Luhncheck(a)
    assert(e.nullable)
    assert(e.deterministic)
    assert(!e.throwable)
    // `StaticInvoke` holds a buffer for its arguments.
    assert(e.stateful)
    assert(Luhncheck(Literal("79927398713")).foldable)

    val nondeterministic = Luhncheck(Cast(Rand(Literal(1L)), StringType))
    assert(!nondeterministic.deterministic)
    assert(!nondeterministic.foldable)

    val throwing = TestDelegate(Seq(a), cs => Coalesce(Seq(cs.head, RaiseError(Literal("boom")))))
    assert(throwing.throwable)
    assert(!TestDelegate(Seq(a), cs => Upper(cs.head)).stateful)
  }

  test("nullIntolerant needs a path of null-intolerant nodes from every input to the root") {
    assert(Luhncheck(a).nullIntolerant)
    assert(TestDelegate(Seq(a), cs => Upper(cs.head)).nullIntolerant)
    assert(!TestDelegate(Seq(a), cs => Coalesce(Seq(cs.head, Literal("x")))).nullIntolerant)
  }

  test("an input used twice in the replacement is rejected") {
    val twice = TestDelegate(Seq(a), cs => Concat(Seq(cs.head, cs.head)))
    val e = intercept[AssertionError](twice.dataType)
    assert(e.getMessage.contains("uses an input more than once"), e.getMessage)

    // The same instance passed as two inputs is used once for each.
    val x = Literal("ab")
    checkEvaluation(TestDelegate(Seq(x, x), cs => Concat(cs)), "abab")
    // An input that appears inside another input is not a second use.
    val nested = Upper(x)
    checkEvaluation(TestDelegate(Seq(x, nested), cs => Concat(cs)), "abAB")
  }

  test("a fresh copy builds its own replacement") {
    val e = Luhncheck(Literal("79927398713"))
    val copy = e.freshCopyIfContainsStatefulExpression()
    assert(copy ne e)
    assert(copy == e)
    assert(copy.eval() == true)
  }
}

/** A delegate whose replacement `build` makes from its inputs, to test the trait on its own. */
case class TestDelegate(
    override val children: Seq[Expression],
    build: Seq[Expression] => Expression) extends DelegateExpression {
  override protected lazy val replacement: Expression = build(children)
  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): TestDelegate = copy(children = newChildren)
}
