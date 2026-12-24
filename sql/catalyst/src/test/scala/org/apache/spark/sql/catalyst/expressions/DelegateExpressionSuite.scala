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
import org.apache.spark.sql.catalyst.expressions.objects.{Invoke, StaticInvoke}
import org.apache.spark.sql.types.{BooleanType, StringType, TimestampType}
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

    assert(Luhncheck(new RaiseError(Literal("boom"))).throwable)
    // A replacement that is its input holds no state of its own.
    assert(!TestDelegate(Seq(a), cs => cs.head).stateful)
  }

  test("nullIntolerant needs a path of null-intolerant nodes from every input to the root") {
    assert(Luhncheck(a).nullIntolerant)
    assert(TestDelegate(Seq(a), cs => Invoke(cs.head, "toUpperCase", StringType)).nullIntolerant)
    // Without `propagateNull`, a null input reaches the method.
    val nullTolerant = TestDelegate(Seq(a), cs => StaticInvoke(
      classOf[ExpressionImplUtils], BooleanType, "isLuhnNumber", cs, propagateNull = false))
    assert(!nullTolerant.nullIntolerant)
  }

  test("the replacement hides only StaticInvoke, Invoke and literals around its inputs") {
    val b = AttributeReference("b", StringType)()
    Seq[(Expression => Expression, String)](
      // An expression that is not allowed, here or under an allowed one.
      (input => Upper(input), "Upper"),
      (input => Invoke(Upper(input), "trim", StringType), "Upper"),
      // The analyzer sets the time zone of a visible cast only.
      (input => Cast(input, TimestampType), "Cast"),
      // A column read but through an input.
      (input => Invoke(input, "contains", BooleanType, Seq(b)), "AttributeReference"),
      // Only a visible nondeterministic expression is initialized before evaluation.
      (_ => Rand(Literal(1L)), "Rand")
    ).foreach { case (build, rejected) =>
      val e = intercept[AssertionError](TestDelegate(Seq(a), cs => build(cs.head)).dataType)
      assert(e.getMessage.contains(s"cannot hide $rejected:"), e.getMessage)
    }
  }

  test("an input used twice in the replacement is rejected") {
    def contains(cs: Seq[Expression]): Expression =
      Invoke(cs(0), "contains", BooleanType, Seq(cs(1)))
    val twice = TestDelegate(Seq(a), cs => contains(Seq(cs.head, cs.head)))
    val e = intercept[AssertionError](twice.dataType)
    assert(e.getMessage.contains("uses an input more than once"), e.getMessage)

    // The same instance passed as two inputs is used once for each.
    val x = Literal("b")
    checkEvaluation(TestDelegate(Seq(x, x), contains), true)
    // An input that appears inside another input is not a second use, and an input can be any
    // expression.
    checkEvaluation(TestDelegate(Seq(Concat(Seq(Literal("a"), x)), x), contains), true)
  }

  test("a replacement that does not type-check fails when evaluated") {
    // The analyzer casts no input of a hidden node, so an integer reaches a method for a string.
    val e = TestDelegate(Seq(Literal(1)), cs => StaticInvoke(
      classOf[ExpressionImplUtils], BooleanType, "isLuhnNumber", cs, Seq(StringType)))
    assert(e.dataType == BooleanType)
    val error = intercept[AssertionError](e.eval())
    assert(error.getMessage.contains("does not type-check"), error.getMessage)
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
