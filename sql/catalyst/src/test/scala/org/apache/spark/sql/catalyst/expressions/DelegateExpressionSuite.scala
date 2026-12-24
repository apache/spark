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
import org.apache.spark.sql.catalyst.trees.UnaryLike
import org.apache.spark.sql.types.{AbstractDataType, BooleanType, IntegerType, StringType, TimestampType}
import org.apache.spark.unsafe.types.UTF8String

class DelegateExpressionSuite extends SparkFunSuite with ExpressionEvalHelper {

  private val a = AttributeReference("a", StringType)()

  test("a delegate has only its inputs as children and evaluates through its replacement") {
    val e = TestUpper(a)
    assert(e.children == Seq(a))
    assert(!e.exists(_.isInstanceOf[Invoke]), e)
    assert(e.dataType == StringType)
    assert(e.sql == "test_upper(a)")

    // `checkEvaluation` runs the interpreted path and the generated code.
    checkEvaluation(TestUpper(Literal("abc")), "ABC")
    checkEvaluation(TestUpper(Literal.create(null, StringType)), null)
    val input = BoundReference(0, StringType, nullable = true)
    checkEvaluation(TestUpper(input), "XYZ", InternalRow(UTF8String.fromString("xyz")))
    checkEvaluation(TestUpper(input), null, InternalRow(null))
  }

  test("a rewritten input rebuilds the replacement") {
    val e = TestUpper(a)
    assert(!e.foldable)
    val rewritten = e.transform { case `a` => Literal("abc") }
    assert(rewritten.foldable)
    assert(rewritten.eval() == UTF8String.fromString("ABC"))
  }

  test("properties come from the replacement and the inputs") {
    val e = TestUpper(a)
    assert(e.nullable)
    assert(e.deterministic)
    assert(!e.throwable)
    // `Invoke` holds a buffer for its arguments.
    assert(e.stateful)
    assert(TestUpper(Literal("abc")).foldable)

    val nondeterministic = TestUpper(Cast(Rand(Literal(1L)), StringType))
    assert(!nondeterministic.deterministic)
    assert(!nondeterministic.foldable)

    assert(TestUpper(new RaiseError(Literal("boom"))).throwable)
    // A replacement that is its input holds no state of its own.
    assert(!TestDelegate(Seq(a), cs => cs.head).stateful)
  }

  test("nullIntolerant needs a path of null-intolerant nodes from every input to the root") {
    assert(TestUpper(a).nullIntolerant)
    val i = AttributeReference("i", IntegerType)()
    def abs(propagateNull: Boolean): Expression = TestDelegate(Seq(i), cs => StaticInvoke(
      classOf[java.lang.Math], IntegerType, "abs", cs, propagateNull = propagateNull))
    assert(abs(propagateNull = true).nullIntolerant)
    // Without `propagateNull`, a null input reaches the method.
    assert(!abs(propagateNull = false).nullIntolerant)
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
    // The analyzer casts no input of a hidden node, so a string reaches a method for an integer.
    val e = TestDelegate(Seq(Literal("-1")), cs => StaticInvoke(
      classOf[java.lang.Math], IntegerType, "abs", cs, Seq(IntegerType)))
    assert(e.dataType == IntegerType)
    val error = intercept[AssertionError](e.eval())
    assert(error.getMessage.contains("does not type-check"), error.getMessage)
  }

  test("a fresh copy builds its own replacement") {
    val e = TestUpper(Literal("abc"))
    val copy = e.freshCopyIfContainsStatefulExpression()
    assert(copy ne e)
    assert(copy == e)
    assert(copy.eval() == UTF8String.fromString("ABC"))
  }
}

/**
 * A test-only `upper` that is a delegate: its replacement is an `Invoke` of a Java method on its
 * input, the use the trait is for.
 */
case class TestUpper(input: Expression)
  extends DelegateExpression with UnaryLike[Expression] with ImplicitCastInputTypes {
  override def child: Expression = input
  override def inputTypes: Seq[AbstractDataType] = Seq(StringType)
  override def prettyName: String = "test_upper"
  override protected lazy val replacement: Expression = Invoke(input, "toUpperCase", StringType)
  override protected def withNewChildInternal(newChild: Expression): TestUpper =
    copy(input = newChild)
}

/** A delegate whose replacement `build` makes from its inputs, to test the trait on its own. */
case class TestDelegate(
    override val children: Seq[Expression],
    build: Seq[Expression] => Expression) extends DelegateExpression {
  override protected lazy val replacement: Expression = build(children)
  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): TestDelegate = copy(children = newChildren)
}
