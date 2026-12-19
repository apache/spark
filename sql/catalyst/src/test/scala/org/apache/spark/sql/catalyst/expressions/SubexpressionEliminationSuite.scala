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

import java.util.Properties

import org.apache.spark.{SparkFunSuite, TaskContext, TaskContextImpl}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.codegen._
import org.apache.spark.sql.catalyst.plans.logical.LocalRelation
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BinaryType, DataType, IntegerType, MapType, ObjectType,
  StringType}

class SubexpressionEliminationSuite extends SparkFunSuite with ExpressionEvalHelper {
  test("Semantic equals and hash") {
    val a: AttributeReference = AttributeReference("name", IntegerType)()
    val id = {
      // Make sure we use a "ExprId" different from "a.exprId"
      val _id = ExprId(1)
      if (a.exprId == _id) ExprId(2) else _id
    }
    val b1 = a.withName("name2").withExprId(id)
    val b2 = a.withExprId(id)
    val b3 = a.withQualifier(Seq("qualifierName"))

    assert(b1 != b2)
    assert(a != b1)
    assert(b1.semanticEquals(b2))
    assert(!b1.semanticEquals(a))
    assert(a.hashCode != b1.hashCode)
    assert(b1.hashCode != b2.hashCode)
    assert(b1.semanticHash() == b2.semanticHash())
    assert(a != b3)
    assert(a.hashCode != b3.hashCode)
    assert(a.semanticEquals(b3))
  }

  test("Expression Equivalence - basic") {
    val equivalence = new EquivalentExpressions
    assert(equivalence.getAllExprStates().isEmpty)

    val oneA = Literal(1)
    val oneB = Literal(1)
    val twoA = Literal(2)
    var twoB = Literal(2)

    assert(equivalence.getExprState(oneA).isEmpty)
    assert(equivalence.getExprState(twoA).isEmpty)

    // Add oneA and test if it is returned. Since it is a group of one, it does not.
    assert(!equivalence.addExpr(oneA))
    assert(equivalence.getExprState(oneA).get.useCount == 1)
    assert(equivalence.getExprState(twoA).isEmpty)
    assert(equivalence.addExpr(oneA))
    assert(equivalence.getExprState(oneA).get.useCount == 2)

    // Add B and make sure they can see each other.
    assert(equivalence.addExpr(oneB))
    // Use exists and reference equality because of how equals is defined.
    assert(equivalence.getExprState(oneA).exists(_.expr eq oneA))
    assert(equivalence.getExprState(oneB).exists(_.expr eq oneA))
    assert(equivalence.getExprState(twoA).isEmpty)
    assert(equivalence.getAllExprStates().size == 1)
    assert(equivalence.getAllExprStates().head.useCount == 3)
    assert(equivalence.getAllExprStates().head.expr eq oneA)

    val add1 = Add(oneA, oneB)
    val add2 = Add(oneA, oneB)

    equivalence.addExpr(add1)
    equivalence.addExpr(add2)

    assert(equivalence.getAllExprStates().size == 2)
    assert(equivalence.getExprState(add1).exists(_.expr eq add1))
    assert(equivalence.getExprState(add2).get.useCount == 2)
    assert(equivalence.getExprState(add2).exists(_.expr eq add1))
  }

  test("Expression Equivalence - Trees") {
    val one = Literal(1)
    val two = Literal(2)

    val add = Add(one, two)
    val abs = Abs(add)
    val add2 = Add(add, add)

    var equivalence = new EquivalentExpressions
    equivalence.addExprTree(add)
    equivalence.addExprTree(abs)
    equivalence.addExprTree(add2)

    // Should only have one equivalence for `one + two`
    assert(equivalence.getAllExprStates(1).size == 1)
    assert(equivalence.getAllExprStates(1).head.useCount == 4)

    // Set up the expressions
    //   one * two,
    //   (one * two) * (one * two)
    //   sqrt( (one * two) * (one * two) )
    //   (one * two) + sqrt( (one * two) * (one * two) )
    equivalence = new EquivalentExpressions
    val mul = Multiply(one, two)
    val mul2 = Multiply(mul, mul)
    val sqrt = Sqrt(mul2)
    val sum = Add(mul2, sqrt)
    equivalence.addExprTree(mul)
    equivalence.addExprTree(mul2)
    equivalence.addExprTree(sqrt)
    equivalence.addExprTree(sum)

    // (one * two), (one * two) * (one * two) and sqrt( (one * two) * (one * two) ) should be found
    assert(equivalence.getAllExprStates(1).size == 3)
    assert(equivalence.getExprState(mul).get.useCount == 3)
    assert(equivalence.getExprState(mul2).get.useCount == 3)
    assert(equivalence.getExprState(sqrt).get.useCount == 2)
    assert(equivalence.getExprState(sum).get.useCount == 1)
  }

  test("Expression equivalence - non deterministic") {
    val sum = Add(Rand(0), Rand(0))
    val equivalence = new EquivalentExpressions
    equivalence.addExpr(sum)
    equivalence.addExpr(sum)
    assert(equivalence.getAllExprStates().isEmpty)
  }

  test("Children of CodegenFallback") {
    val one = Literal(1)
    val two = Add(one, one)
    val fallback = CodegenFallbackExpression(two)
    val add = Add(two, fallback)

    val equivalence = new EquivalentExpressions
    equivalence.addExprTree(add)
    // the `two` inside `fallback` should not be added
    assert(equivalence.getAllExprStates(1).isEmpty)
    assert(equivalence.getAllExprStates().count(_.useCount == 1) == 3) // add, two, explode
  }

  test("Children of conditional expressions: If") {
    val add = Add(Literal(1), Literal(2))
    val condition = GreaterThan(add, Literal(3))

    val ifExpr1 = If(condition, add, add)
    val equivalence1 = new EquivalentExpressions
    equivalence1.addExprTree(ifExpr1)

    // `add` is in both two branches of `If` and predicate.
    assert(equivalence1.getAllExprStates().count(_.useCount == 2) == 1)
    assert(equivalence1.getAllExprStates().filter(_.useCount == 2).head.expr eq add)
    // one-time expressions: only ifExpr and its predicate expression
    assert(equivalence1.getAllExprStates().count(_.useCount == 1) == 2)
    assert(equivalence1.getAllExprStates().filter(_.useCount == 1).exists(_.expr eq ifExpr1))
    assert(equivalence1.getAllExprStates().filter(_.useCount == 1).exists(_.expr eq condition))

    // Repeated `add` is only in one branch, so we don't count it.
    val ifExpr2 = If(condition, Add(Literal(1), Literal(3)), Add(add, add))
    val equivalence2 = new EquivalentExpressions
    equivalence2.addExprTree(ifExpr2)

    assert(equivalence2.getAllExprStates(1).isEmpty)
    assert(equivalence2.getAllExprStates().count(_.useCount == 1) == 3)

    val ifExpr3 = If(condition, ifExpr1, ifExpr1)
    val equivalence3 = new EquivalentExpressions
    equivalence3.addExprTree(ifExpr3)

    // `add`: 2, `condition`: 2
    assert(equivalence3.getAllExprStates().count(_.useCount == 2) == 2)
    assert(equivalence3.getAllExprStates().filter(_.useCount == 2).exists(_.expr eq condition))
    assert(equivalence3.getAllExprStates().filter(_.useCount == 2).exists(_.expr eq add))

    // `ifExpr1`, `ifExpr3`
    assert(equivalence3.getAllExprStates().count(_.useCount == 1) == 2)
    assert(equivalence3.getAllExprStates().filter(_.useCount == 1).exists(_.expr eq ifExpr1))
    assert(equivalence3.getAllExprStates().filter(_.useCount == 1).exists(_.expr eq ifExpr3))
  }

  test("Children of conditional expressions: CaseWhen") {
    val add1 = Add(Literal(1), Literal(2))
    val add2 = Add(Literal(2), Literal(3))
    val conditions1 = (GreaterThan(add2, Literal(3)), add1) ::
      (GreaterThan(add2, Literal(4)), add1) ::
      (GreaterThan(add2, Literal(5)), add1) :: Nil

    val caseWhenExpr1 = CaseWhen(conditions1, None)
    val equivalence1 = new EquivalentExpressions
    equivalence1.addExprTree(caseWhenExpr1)

    // `add2` is repeatedly in all conditions.
    assert(equivalence1.getAllExprStates().count(_.useCount == 2) == 1)
    assert(equivalence1.getAllExprStates().filter(_.useCount == 2).head.expr eq add2)

    val conditions2 = (GreaterThan(add1, Literal(3)), add1) ::
      (GreaterThan(add2, Literal(4)), add1) ::
      (GreaterThan(add2, Literal(5)), add1) :: Nil

    val caseWhenExpr2 = CaseWhen(conditions2, add1)
    val equivalence2 = new EquivalentExpressions
    equivalence2.addExprTree(caseWhenExpr2)

    // `add1` is repeatedly in all branch values, and first predicate.
    assert(equivalence2.getAllExprStates().count(_.useCount == 2) == 1)
    assert(equivalence2.getAllExprStates().filter(_.useCount == 2).head.expr eq add1)

    // Negative case. `add1` or `add2` is not commonly used in all predicates/branch values.
    val conditions3 = (GreaterThan(add1, Literal(3)), add2) ::
      (GreaterThan(add2, Literal(4)), add1) ::
      (GreaterThan(add2, Literal(5)), add1) :: Nil

    val caseWhenExpr3 = CaseWhen(conditions3, None)
    val equivalence3 = new EquivalentExpressions
    equivalence3.addExprTree(caseWhenExpr3)
    assert(equivalence3.getAllExprStates().count(_.useCount == 2) == 0)
  }

  test("Children of conditional expressions: Coalesce") {
    val add1 = Add(Literal(1), Literal(2))
    val add2 = Add(Literal(2), Literal(3))
    val conditions1 = GreaterThan(add2, Literal(3)) ::
      GreaterThan(add2, Literal(4)) ::
      GreaterThan(add2, Literal(5)) :: Nil

    val coalesceExpr1 = Coalesce(conditions1)
    val equivalence1 = new EquivalentExpressions
    equivalence1.addExprTree(coalesceExpr1)

    // `add2` is repeatedly in all conditions.
    assert(equivalence1.getAllExprStates().count(_.useCount == 2) == 1)
    assert(equivalence1.getAllExprStates().filter(_.useCount == 2).head.expr eq add2)

    // Negative case. `add1` and `add2` both are not used in all branches.
    val conditions2 = GreaterThan(add1, Literal(3)) ::
      GreaterThan(add2, Literal(4)) ::
      GreaterThan(add2, Literal(5)) :: Nil

    val coalesceExpr2 = Coalesce(conditions2)
    val equivalence2 = new EquivalentExpressions
    equivalence2.addExprTree(coalesceExpr2)

    assert(equivalence2.getAllExprStates().count(_.useCount == 2) == 0)
  }

  test("SPARK-62644: Child after a nullable child is conditional") {
    val m = AttributeReference("m", MapType(IntegerType, IntegerType))()
    val m2 = AttributeReference("m2", MapType(IntegerType, IntegerType))()
    val s = AttributeReference("s", StringType)()
    // In ANSI mode the cast can fail, so it must not be evaluated ahead of its guard.
    val cast = Cast(s, IntegerType, ansiEnabled = true)
    val get1 = GetMapValue(m, cast)
    val get2 = GetMapValue(m2, cast)
    val equivalence = new EquivalentExpressions
    equivalence.addExprTree(get1)
    equivalence.addExprTree(get2)

    // `cast` is evaluated only when the map is not NULL, so it is not a common
    // subexpression of the two lookups.
    assert(equivalence.getCommonSubexpressions.isEmpty)

    // When the maps are not nullable, `cast` is always evaluated and is common.
    val mFixed = AttributeReference("m", MapType(IntegerType, IntegerType), nullable = false)()
    val m2Fixed = AttributeReference("m2", MapType(IntegerType, IntegerType), nullable = false)()
    val getFixed1 = GetMapValue(mFixed, cast)
    val getFixed2 = GetMapValue(m2Fixed, cast)
    val equivalenceFixed = new EquivalentExpressions
    equivalenceFixed.addExprTree(getFixed1)
    equivalenceFixed.addExprTree(getFixed2)

    assert(equivalenceFixed.getCommonSubexpressions.length == 1)
    assert(equivalenceFixed.getCommonSubexpressions.head eq cast)
  }

  test("SPARK-62644: Conditional child that is total or equals an earlier child is collected") {
    // A total child can be evaluated unconditionally, so it is still collected.
    val a1 = AttributeReference("a1", IntegerType)()
    val a2 = AttributeReference("a2", IntegerType)()
    val b = AttributeReference("b", StringType)()
    val isNull = IsNull(b)
    val add1 = Add(a1, isNull)
    val add2 = Add(a2, isNull)
    val equivalence1 = new EquivalentExpressions
    equivalence1.addExprTree(add1)
    equivalence1.addExprTree(add2)

    assert(equivalence1.getCommonSubexpressions.length == 1)
    assert(equivalence1.getCommonSubexpressions.head eq isNull)

    // A child that equals an earlier, always evaluated child is evaluated anyway.
    val f = Add(a1, Literal(1))
    val addDup = Add(f, f)
    val equivalence2 = new EquivalentExpressions
    equivalence2.addExprTree(addDup)

    assert(equivalence2.getCommonSubexpressions.length == 1)
    assert(equivalence2.getCommonSubexpressions.head eq f)
  }

  test("SPARK-34723: Correct parameter type for subexpression elimination under whole-stage") {
    withSQLConf(SQLConf.CODEGEN_METHOD_SPLIT_THRESHOLD.key -> "1") {
      val str = BoundReference(0, BinaryType, false)
      val pos = BoundReference(1, IntegerType, false)

      val substr = new Substring(str, pos)

      val add = Add(Length(substr), Literal(1))
      val add2 = Add(Length(substr), Literal(2))

      val ctx = new CodegenContext()
      val exprs = Seq(add, add2)

      val oneVar = ctx.freshVariable("str", BinaryType)
      val twoVar = ctx.freshVariable("pos", IntegerType)
      ctx.addMutableState("byte[]", oneVar, forceInline = true, useFreshName = false)
      ctx.addMutableState("int", twoVar, useFreshName = false)

      ctx.INPUT_ROW = null
      ctx.currentVars = Seq(
        ExprCode(TrueLiteral, oneVar),
        ExprCode(TrueLiteral, twoVar))

      val subExprs = ctx.subexpressionEliminationForWholeStageCodegen(exprs)
      ctx.withSubExprEliminationExprs(subExprs.states) {
        exprs.map(_.genCode(ctx))
      }
      val subExprsCode = ctx.evaluateSubExprEliminationState(subExprs.states.values)

      val codeBody = s"""
        public java.lang.Object generate(Object[] references) {
          return new TestCode(references);
        }

        class TestCode {
          ${ctx.declareMutableStates()}

          public TestCode(Object[] references) {
          }

          public void initialize(int partitionIndex) {
            ${subExprsCode}
          }

          ${ctx.declareAddedFunctions()}
        }
      """

      val code = CodeFormatter.stripOverlappingComments(
        new CodeAndComment(codeBody, ctx.getPlaceHolderToComments()))

      CodeGenerator.compile(code)
    }
  }

  test("SPARK-35410: SubExpr elimination should not include redundant child exprs " +
    "for conditional expressions") {
    val add1 = Add(Literal(1), Literal(2))
    val add2 = Add(Literal(2), Literal(3))
    val add3 = Add(add1, add2)
    val condition = (GreaterThan(add3, Literal(3)), add3) :: Nil

    val caseWhenExpr = CaseWhen(condition, Add(add3, Literal(1)))
    val equivalence = new EquivalentExpressions
    equivalence.addExprTree(caseWhenExpr)

    val commonExprs = equivalence.getAllExprStates(1)
    assert(commonExprs.size == 1)
    assert(commonExprs.head.useCount == 2)
    assert(commonExprs.head.expr eq add3)
  }

  test("SPARK-36073: SubExpr elimination should include common child exprs of conditional " +
    "expressions") {
    val add = Add(Literal(1), Literal(2))
    val ifExpr1 = If(Literal(true), add, Literal(3))
    val ifExpr3 = If(GreaterThan(add, Literal(4)), Add(ifExpr1, add), Multiply(ifExpr1, add))

    val equivalence = new EquivalentExpressions
    equivalence.addExprTree(ifExpr3)

    val commonExprs = equivalence.getAllExprStates(1)
    assert(commonExprs.size == 1)
    assert(commonExprs.head.useCount == 2)
    assert(commonExprs.head.expr eq add)
  }

  test("SPARK-36073: Transparently canonicalized expressions are not necessary subexpressions") {
    val add = Add(Literal(1), Literal(2))
    val transparent = ProxyExpression(add)

    val equivalence = new EquivalentExpressions
    equivalence.addExprTree(transparent)

    val commonExprs = equivalence.getAllExprStates()
    assert(commonExprs.size == 2)
    assert(commonExprs.map(_.useCount) === Seq(1, 1))
    assert(commonExprs.map(_.expr) === Seq(add, transparent))
  }

  test("SPARK-35439: Children subexpr should come first than parent subexpr") {
    val add = Add(Literal(1), Literal(2))

    val equivalence1 = new EquivalentExpressions

    equivalence1.addExprTree(add)
    assert(equivalence1.getAllExprStates().head.expr eq add)

    equivalence1.addExprTree(Add(Literal(3), add))
    assert(equivalence1.getAllExprStates().map(_.useCount) === Seq(2, 1))
    assert(equivalence1.getAllExprStates().map(_.expr) === Seq(add, Add(Literal(3), add)))

    equivalence1.addExprTree(Add(Literal(3), add))
    assert(equivalence1.getAllExprStates().map(_.useCount) === Seq(2, 2))
    assert(equivalence1.getAllExprStates().map(_.expr) === Seq(add, Add(Literal(3), add)))

    val equivalence2 = new EquivalentExpressions

    equivalence2.addExprTree(Add(Literal(3), add))
    assert(equivalence2.getAllExprStates().map(_.useCount) === Seq(1, 1))
    assert(equivalence2.getAllExprStates().map(_.expr) === Seq(add, Add(Literal(3), add)))

    equivalence2.addExprTree(add)
    assert(equivalence2.getAllExprStates().map(_.useCount) === Seq(2, 1))
    assert(equivalence2.getAllExprStates().map(_.expr) === Seq(add, Add(Literal(3), add)))

    equivalence2.addExprTree(Add(Literal(3), add))
    assert(equivalence2.getAllExprStates().map(_.useCount) === Seq(2, 2))
    assert(equivalence2.getAllExprStates().map(_.expr) === Seq(add, Add(Literal(3), add)))
  }

  test("SPARK-35499: Subexpressions should only be extracted from CaseWhen values with an "
    + "elseValue") {
    val add1 = Add(Literal(1), Literal(2))
    val add2 = Add(Literal(2), Literal(3))
    val conditions = (GreaterThan(add1, Literal(3)), add1) ::
      (GreaterThan(add2, Literal(4)), add1) ::
      (GreaterThan(add2, Literal(5)), add1) :: Nil

    val caseWhenExpr = CaseWhen(conditions, None)
    val equivalence = new EquivalentExpressions
    equivalence.addExprTree(caseWhenExpr)

    // `add1` is not in the elseValue, so we can't extract it from the branches
    assert(equivalence.getAllExprStates().count(_.useCount == 2) == 0)
  }

  test("SPARK-35829: SubExprEliminationState keeps children sub exprs") {
    val add1 = Add(Literal(1), Literal(2))
    val add2 = Add(add1, add1)

    val exprs = Seq(add1, add1, add2, add2)
    val ctx = new CodegenContext()
    val subExprs = ctx.subexpressionEliminationForWholeStageCodegen(exprs)

    val add2State = subExprs.states(ExpressionEquals(add2))
    val add1State = subExprs.states(ExpressionEquals(add1))
    assert(add2State.children.contains(add1State))

    subExprs.states.values.foreach { state =>
      assert(state.eval.code != EmptyBlock)
    }
    ctx.evaluateSubExprEliminationState(subExprs.states.values)
    subExprs.states.values.foreach { state =>
      assert(state.eval.code == EmptyBlock)
    }
  }

  test("SPARK-38333: PlanExpression expression should skip addExprTree function in Executor") {
    try {
      // suppose we are in executor
      val context1 =
        new TaskContextImpl(0, 0, 0, 0, 0, 1, null, new Properties, null, cpuAmount = 0)
      TaskContext.setTaskContext(context1)

      val equivalence = new EquivalentExpressions
      val expression = DynamicPruningExpression(Exists(LocalRelation()))
      equivalence.addExprTree(expression)
      assert(equivalence.getExprState(expression).isEmpty)
    } finally {
      TaskContext.unset()
    }
  }

  test("SPARK-39040: Respect NaNvl in EquivalentExpressions for expression elimination") {
    val add = Add(Literal(1), Literal(0))
    val n1 = NaNvl(Literal(1.0d), Add(add, add))
    val e1 = new EquivalentExpressions
    e1.addExprTree(n1)
    assert(e1.getCommonSubexpressions.isEmpty)

    val n2 = NaNvl(add, add)
    val e2 = new EquivalentExpressions
    e2.addExprTree(n2)
    assert(e2.getCommonSubexpressions.size == 1)
    assert(e2.getCommonSubexpressions.head == add)
  }

  test("SPARK-42851: Handle supportExpression consistently across add and get") {
    val expr = {
      val function = (lambda: Expression) => Add(lambda, Literal(1))
      val elementType = IntegerType
      val colClass = classOf[Array[Int]]
      val inputType = ObjectType(colClass)
      val inputObject = BoundReference(0, inputType, nullable = true)
      objects.MapObjects(function, inputObject, elementType, true, Option(colClass))
    }
    val equivalence = new EquivalentExpressions
    equivalence.addExpr(expr)
    val hasMatching = equivalence.addExpr(expr)
    val cseState = equivalence.getExprState(expr)
    assert(hasMatching == cseState.isDefined)
  }

  test("SPARK-42815: Subexpression elimination support shortcut conditional expression") {
    val add = Add(Literal(1), Literal(0))
    val equal = EqualTo(add, add)

    def checkShortcut(expr: Expression, numCommonExpr: Int): Unit = {
      val e1 = If(expr, Literal(1), Literal(2))
      val ee1 = new EquivalentExpressions(true)
      ee1.addExprTree(e1)
      assert(ee1.getCommonSubexpressions.size == numCommonExpr)

      val e2 = expr
      val ee2 = new EquivalentExpressions(true)
      ee2.addExprTree(e2)
      assert(ee2.getCommonSubexpressions.size == numCommonExpr)
    }

    // shortcut right child
    checkShortcut(And(Literal(false), equal), 0)
    checkShortcut(Or(Literal(true), equal), 0)
    checkShortcut(Not(And(Literal(true), equal)), 0)

    // always eliminate subexpression for left child
    checkShortcut((And(equal, Literal(false))), 1)
    checkShortcut(Or(equal, Literal(true)), 1)
    checkShortcut(Not(And(equal, Literal(false))), 1)
  }

  test("SPARK-60418: shortcut eliminate a conditional IN list element") {
    val add = Add(Literal(1), Literal(0))
    val equal = EqualTo(add, add)

    def checkShortcut(expr: Expression, numCommonExpr: Int): Unit = {
      val e1 = If(expr, Literal(1), Literal(2))
      val ee1 = new EquivalentExpressions(true)
      ee1.addExprTree(e1)
      assert(ee1.getCommonSubexpressions.size == numCommonExpr)

      val e2 = expr
      val ee2 = new EquivalentExpressions(true)
      ee2.addExprTree(e2)
      assert(ee2.getCommonSubexpressions.size == numCommonExpr)
    }

    // `In` evaluates the list elements until one matches, so an element is conditional: it is
    // not evaluated when an earlier one matches, nor at all when `value` is NULL. A subexpression
    // inside one must not be eliminated, whichever position it is in.
    checkShortcut(In(Literal(1), Seq(Literal(1), equal)), 0)
    checkShortcut(In(Literal(1), Seq(equal, Literal(1))), 0)
    checkShortcut(In(Literal(1), Seq(Literal(1), Literal(2), equal)), 0)

    // `value` is always evaluated, so its subexpressions are still eligible.
    checkShortcut(In(equal, Seq(Literal(true), Literal(false))), 1)

    // The peel reaches `value` through an `And`/`Or` chain and vice versa.
    checkShortcut(In(And(equal, Literal(true)), Seq(Literal(true))), 1)
    checkShortcut(And(In(Literal(1), Seq(Literal(1), equal)), Literal(true)), 0)

    // Two `In`s that share a conditional element: the element stays out, and this is the shape
    // SPARK-60418 reported, where the shared element raised on a row that neither `In` reached.
    val in1 = In(Literal(1), Seq(Literal(1), equal))
    val in2 = In(Literal(1), Seq(Literal(1), equal, Literal(2)))
    val ee = new EquivalentExpressions(true)
    ee.addExprTree(in1)
    ee.addExprTree(in2)
    assert(ee.getCommonSubexpressions.isEmpty)

    // An identical `In` is still eliminated as a whole: it carries its own short-circuit.
    val eeWhole = new EquivalentExpressions(true)
    eeWhole.addExprTree(in1)
    eeWhole.addExprTree(in1)
    assert(eeWhole.getCommonSubexpressions == Seq(in1))
  }

  test("SPARK-60418: the operand the short-circuit peel lands on is a candidate itself") {
    // The peel lands on the one operand that is always evaluated: the `value` of an `In`, or the
    // leftmost operand of an `And`/`Or` chain. Being always evaluated, that operand is a common
    // subexpression in its own right when it occurs elsewhere too, not only through its
    // children. Recursing straight into its children left it out, so that in
    // `SELECT a + 1 IN (1, 2), a + 1 FROM t` the generated code evaluated `a + 1` twice.
    val a = AttributeReference("a", IntegerType)()
    val add = Add(a, Literal(1))
    val inAdd = In(add, Seq(Literal(1), Literal(2)))
    val equal = EqualTo(add, Literal(0))

    def commonOf(exprs: Expression*): Seq[Expression] = {
      val equivalence = new EquivalentExpressions(skipForShortcutEnable = true)
      exprs.foreach(equivalence.addExprTree(_))
      equivalence.getCommonSubexpressions
    }

    // `value` shared with an expression outside the `In`, directly and behind an `And`, and two
    // `In`s that share only their `value`.
    assert(commonOf(inAdd, add) == Seq(add))
    assert(commonOf(And(inAdd, Literal(true)), add) == Seq(add))
    assert(commonOf(inAdd, In(add, Seq(Literal(3)))) == Seq(add))
    // The leftmost operand of an `And`/`Or` chain shared with an expression outside the chain.
    assert(commonOf(And(equal, Literal(true)), equal) == Seq(equal))
    assert(commonOf(Or(Or(equal, Literal(true)), Literal(false)), equal) == Seq(equal))
  }

  test("SPARK-58211: shortcut eliminate operand past the first in a chained AND/OR") {
    val add = Add(Literal(1), Literal(0))
    val equal = EqualTo(add, add)

    def checkShortcut(expr: Expression, numCommonExpr: Int): Unit = {
      val e1 = If(expr, Literal(1), Literal(2))
      val ee1 = new EquivalentExpressions(true)
      ee1.addExprTree(e1)
      assert(ee1.getCommonSubexpressions.size == numCommonExpr)

      val e2 = expr
      val ee2 = new EquivalentExpressions(true)
      ee2.addExprTree(e2)
      assert(ee2.getCommonSubexpressions.size == numCommonExpr)
    }

    // A left-deep chain `a AND b AND c` is `And(And(a, b), c)`. Only `a` is always evaluated;
    // `b` and `c` are short-circuited, so their subexpressions must not be eliminated. Peeling
    // a single operand would wrongly recurse into `b` and eliminate its inner subexpression.
    checkShortcut(And(And(Literal(false), equal), Literal(true)), 0)
    checkShortcut(Or(Or(Literal(true), equal), Literal(false)), 0)
    checkShortcut(And(And(Literal(false), Literal(true)), equal), 0)
    checkShortcut(Or(Or(Literal(true), Literal(false)), equal), 0)

    // The always-evaluated leftmost operand is still eligible for elimination.
    checkShortcut(And(And(equal, Literal(false)), Literal(true)), 1)
    checkShortcut(Or(Or(equal, Literal(true)), Literal(false)), 1)

    // Deeper chain `a AND b AND c AND d` = `And(And(And(a, b), c), d)`. The subexpression lives
    // in a conditional operand (`c`), so it must not be eliminated no matter the nesting depth.
    checkShortcut(And(And(And(Literal(false), Literal(true)), equal), Literal(true)), 0)

    // Mixed nesting: the always-evaluated leaf `equal` is reached through a left spine of both
    // `And` and `Or`. Its internal subexpression (`add`, which appears twice inside `equal`) is
    // still eliminated, so the recursive peel is not over-conservative on the leaf.
    checkShortcut(And(Or(equal, Literal(true)), equal), 1)
  }

  test("Equivalent ternary expressions have different children") {
    val add1 = Add(Add(Literal(1), Literal(2)), Literal(3))
    val add2 = Add(Add(Literal(3), Literal(1)), Literal(2))
    val conditions1 = (GreaterThan(add1, Literal(3)), Literal(1)) ::
      (GreaterThan(add2, Literal(0)), Literal(2)) :: Nil

    val caseWhenExpr1 = CaseWhen(conditions1, Literal(0))
    val equivalence1 = new EquivalentExpressions
    equivalence1.addExprTree(caseWhenExpr1)
    assert(equivalence1.getCommonSubexpressions.size == 1)
  }

  test("With exposes always-evaluated definitions through nested scopes") {
    val input = AttributeReference("input", IntegerType)()
    val shared = Add(input, Literal(1))
    val direct = With(shared) { case Seq(ref) => Add(ref, Literal(2)) }
    val nested = With(shared) { case Seq(outerRef) =>
      With(Add(outerRef, Literal(2))) { case Seq(innerRef) => Add(innerRef, input) }
    }
    Seq(direct, nested).foreach { expression =>
      val equivalence = new EquivalentExpressions
      equivalence.addExprTree(expression)
      equivalence.addExprTree(Multiply(shared, input))
      assert(equivalence.getCommonSubexpressions == Seq(shared))
      assert(equivalence.getAllExprStates().forall { state =>
        state.expr == expression || !state.expr.exists(_.isInstanceOf[CommonExpressionRef])
      })
    }
  }

  test("With definition traversal is bounded for deeply nested scopes") {
    val input = AttributeReference("input", IntegerType, nullable = false)()
    val shared = Add(input, Literal(1))
    Seq(10, 30).foreach { depth =>
      var visits = 0
      def nested(value: Expression, remaining: Int): Expression = {
        With(value) { case Seq(ref) =>
          if (remaining == 0) {
            new If(GreaterThan(ref, Literal(0)), shared, Literal(0)) {
              override def alwaysEvaluatedInputs: Seq[Expression] = {
                visits += 1
                assert(visits <= 4 * depth * depth, s"depth=$depth visits=$visits")
                super.alwaysEvaluatedInputs
              }
            }
          } else {
            Add(nested(Add(ref, Literal(1)), remaining - 1), shared)
          }
        }
      }
      val equivalence = new EquivalentExpressions
      equivalence.addExprTree(nested(shared, depth))
      equivalence.addExprTree(Multiply(shared, input))
      assert(visits > 0)
      assert(equivalence.getCommonSubexpressions == Seq(shared))
    }
  }

  test("With definitions stay lazy behind guards, fallback and shadowing") {
    val input = AttributeReference("input", IntegerType)()
    val shared = Add(input, Literal(1))
    val unused = With(shared) { case Seq(_) => input }
    val guarded = With(shared) { case Seq(ref) =>
      If(GreaterThan(input, Literal(0)), ref, input)
    }
    val shortcut = With(shared) { case Seq(ref) =>
      And(GreaterThan(input, Literal(0)), GreaterThan(ref, Literal(0)))
    }
    val fallback = With(shared) { case Seq(ref) => CodegenFallbackExpression(ref) }
    val lambdaVar = NamedLambdaVariable("x", IntegerType, nullable = false)
    val higherOrder = With(shared) { case Seq(ref) =>
      ArrayExists(CreateArray(Seq(input)),
        LambdaFunction(GreaterThan(ref, lambdaVar), Seq(lambdaVar)),
        followThreeValuedLogic = true)
    }
    val outerDef = CommonExpressionDef(shared)
    val innerDef = CommonExpressionDef(Add(input, Literal(2)), outerDef.id)
    val shadowed = With(With(new CommonExpressionRef(innerDef), Seq(innerDef)), Seq(outerDef))
    Seq(unused, guarded, shortcut, fallback, higherOrder, shadowed).foreach { expression =>
      val equivalence = new EquivalentExpressions(skipForShortcutEnable = true)
      equivalence.addExprTree(expression)
      equivalence.addExprTree(Multiply(shared, input))
      assert(equivalence.getCommonSubexpressions.isEmpty, s"$expression")
    }
  }

  test("With exposes independent subexpressions but not unbound references") {
    // Non-nullable on purpose: this test is about what `With` exposes, and a nullable
    // input would let the SPARK-62644 rule hide `shared` behind the nullable `ref`.
    val input = AttributeReference("input", IntegerType, nullable = false)()
    val shared = Add(input, Literal(1))
    val expression = With(input) { case Seq(ref) =>
      Add(ref, Multiply(shared, shared))
    }
    val equivalence = new EquivalentExpressions
    equivalence.addExprTree(expression)
    assert(equivalence.getCommonSubexpressions == Seq(shared))
    assert(equivalence.getAllExprStates().forall { state =>
      state.expr == expression || !state.expr.exists(_.isInstanceOf[CommonExpressionRef])
    })
  }

  test("With candidates must bind references in their lexical scope") {
    // Non-nullable on purpose: this test is about where `With` binds references, and a
    // nullable input would let the SPARK-62644 rule hide `shared` behind the nullable refs.
    val input = AttributeReference("input", IntegerType, nullable = false)()
    val shared = Add(input, Literal(1))
    var inner: Expression = null
    val outer = With(input) { case Seq(outerRef) =>
      inner = With(input) { case Seq(innerRef) =>
        Add(Add(outerRef, innerRef), shared)
      }
      Add(inner, shared)
    }
    val equivalence = new EquivalentExpressions
    equivalence.addExprTree(outer)
    assert(equivalence.getExprState(outer).nonEmpty)
    assert(equivalence.getExprState(inner).isEmpty)
    assert(equivalence.getCommonSubexpressions == Seq(shared))
    assert(!equivalence.addExpr(inner))
    val closed = With(input) { case Seq(ref) => Add(ref, Literal(1)) }
    val sibling = new CommonExpressionRef(closed.defs.head)
    assert(!equivalence.addExpr(Add(closed, sibling)))
  }

  test("With does not expose lazy definitions or interpreted children") {
    val input = AttributeReference("input", IntegerType)()
    val shared = Add(input, Literal(1))
    val lazyDefinition = With(Multiply(shared, shared)) { case Seq(ref) =>
      If(Literal(false), ref, input)
    }
    val fallback = With(input) { case Seq(ref) =>
      Add(CodegenFallbackExpression(ref), Multiply(shared, shared))
    }
    val guarded = With(input) { case Seq(ref) =>
      If(GreaterThan(ref, Literal(0)), Multiply(shared, shared), Literal(0))
    }
    Seq(lazyDefinition, fallback, guarded).foreach { expression =>
      val equivalence = new EquivalentExpressions
      equivalence.addExprTree(expression)
      assert(equivalence.getCommonSubexpressions.isEmpty)
    }
  }

  test("SPARK-58902: candidates below a With cannot hold unbound references") {
    // A `CommonExpressionRef` can only be evaluated inside the `With` that binds it: the codegen
    // slots exist only while that `With` is being generated, and `getCommonExpr` throws otherwise.
    // Subexpression elimination generates its candidates outside every `With` scope, so a candidate
    // holding an unbound reference would fail the query.
    val a = AttributeReference("a", IntegerType)()
    val memoized = With(Add(a, a)) { case Seq(ref) =>
      And(GreaterThan(ref, Literal(0)), LessThan(ref, Literal(10)))
    }
    // The bare `With`; one behind an `And`, which is where the peel lands on it; and one in every
    // branch of a `CaseWhen`, which reaches the map through `commonChildrenToRecurse` instead.
    val shapes = Seq[Expression](
      memoized,
      And(memoized, GreaterThan(a, Literal(0))),
      CaseWhen(Seq((GreaterThan(a, Literal(0)), memoized)), memoized))
    Seq(false, true).foreach { peel =>
      shapes.foreach { expr =>
        val equivalence = new EquivalentExpressions(skipForShortcutEnable = peel)
        equivalence.addExprTree(expr)
        val states = equivalence.getAllExprStates()
        // Without this, an implementation that recorded nothing at all would satisfy every
        // assertion below by iterating over an empty list.
        assert(states.nonEmpty, s"nothing was recorded for $expr (peel = $peel)")
        // The `With` itself stays a candidate wherever it is reached: deduplicating it as a whole
        // is safe, since it carries its own definitions and brings their slots into scope wherever
        // it is generated. With an `And` root and the peel on, the `With` itself is skipped; its
        // child is still traversed, but candidates with unbound references are rejected.
        if (!(peel && expr.isInstanceOf[And])) {
          assert(states.exists(_.expr.isInstanceOf[With]),
            s"the With itself stopped being a candidate for $expr (peel = $peel)")
        }
        states.foreach { state =>
          // A candidate may hold a reference only if it also holds the `With` that binds it.
          // Reference-free candidates below a `With` are legal too.
          // The ids are collected over the whole candidate rather than per reference, so a
          // reference sitting beside its binder rather than under it would pass; `With.apply`
          // cannot build that shape.
          val refIds = state.expr.collect { case r: CommonExpressionRef => r.id }.toSet
          val boundIds =
            state.expr.collect { case inScope: With => inScope.defs.map(_.id) }.flatten.toSet
          assert(refIds.subsetOf(boundIds),
            s"an unbound reference was added for $expr (peel = $peel): ${state.expr}")
          assert(!state.expr.isInstanceOf[CommonExpressionDef],
            s"an unevaluable definition was added for $expr (peel = $peel): ${state.expr}")
        }
      }
    }
  }

  test("SPARK-59579: the short-circuit peel keeps the guards of the operand it lands on") {
    // `skipForShortcut` peels the leading `And`/`Or` operands down to the one operand that is
    // always evaluated. That operand can be an expression whose children must not be recursed
    // into, and `And`/`Or` are not `ConditionalExpression`s, so the peel walks right past the
    // cases that stop the descent. What may be recursed into has to be asked about the operand
    // the peel lands on, not about the `And`/`Or` chain it started from.
    val a = AttributeReference("a", IntegerType)()
    val add = Add(a, Literal(1))
    // `add` occurs twice in one branch body and nowhere else, so no group of branches shares it:
    // `branchGroups` intersects the branches of a group, so a body that shares nothing with the
    // other branches contributes nothing. That is what makes the assertions below hold for the
    // right reason rather than because nothing was recorded at all.
    val body = GreaterThan(Multiply(add, add), Literal(0))
    val otherBody = GreaterThan(a, Literal(1))
    val lambdaVar = NamedLambdaVariable("x", IntegerType, nullable = false)
    val lambdaAdd = Add(lambdaVar, Literal(1))
    val guarded = Seq[Expression](
      If(GreaterThan(a, Literal(0)), body, otherBody),
      CaseWhen(Seq((GreaterThan(a, Literal(0)), body)), otherBody),
      // Two branches, so that the conditions group is not empty either.
      CaseWhen(
        Seq((GreaterThan(a, Literal(0)), body), (LessThan(a, Literal(0)), otherBody)),
        otherBody),
      CodegenFallbackExpression(body),
      // A candidate from a lambda body is a worse outcome than one evaluated too eagerly:
      // generating it outside the lambda leaves `getLambdaVar` with no variable to bind, which
      // throws. Nothing else stops it -- `supportedExpression` looks for the `LAMBDA_VARIABLE`
      // pattern, which `NamedLambdaVariable` does not carry.
      ArrayExists(
        CreateArray(Seq(a)),
        LambdaFunction(
          GreaterThan(Multiply(lambdaAdd, lambdaAdd), Literal(0)),
          Seq(lambdaVar)),
        followThreeValuedLogic = true))

    def statesOf(expr: Expression): Seq[ExpressionStats] = {
      val equivalence = new EquivalentExpressions(skipForShortcutEnable = true)
      equivalence.addExprTree(expr)
      equivalence.getAllExprStates()
    }

    def assertNoneEliminated(expr: Expression, hint: String): Unit = {
      val states = statesOf(expr)
      // Guards the next assert against passing vacuously: `supportedExpression` would refuse the
      // whole tree if `NamedLambdaVariable` ever carried the `LAMBDA_VARIABLE` pattern, and then
      // nothing at all would be recorded.
      assert(states.nonEmpty, s"nothing was recorded, $hint: $expr")
      assert(states.forall(_.useCount == 1),
        s"eliminated ${states.filter(_.useCount > 1).map(_.expr)}, $hint: $expr")
    }

    guarded.foreach { expr =>
      // Met directly, the guards are the ones that were already there: `skipForShortcut` returns a
      // node that is not an `And`/`Or` unchanged, so this line behaves as it did before. It is here
      // so that a future change to the guards has to keep both cases in step.
      assertNoneEliminated(expr, "met directly")
      // Behind one, behind a chain of, and behind a mix of short-circuit operands is where the peel
      // used to walk past the guards.
      assertNoneEliminated(And(expr, otherBody), "behind an And")
      assertNoneEliminated(Or(Or(expr, otherBody), otherBody), "behind an Or chain")
      assertNoneEliminated(And(Or(expr, otherBody), otherBody), "behind a mixed chain")
    }

    def eliminated(expr: Expression): Seq[ExpressionStats] =
      statesOf(expr).filter(_.useCount > 1)

    // The operand the peel lands on is not treated as opaque: it still contributes its own
    // duplicates when nothing guards it.
    assert(eliminated(And(body, otherBody)).map(_.expr) == Seq(add))
    // A duplicate shared by every branch of a group is still eliminated, one evaluation standing
    // for whichever branch runs, as long as it occurs once more outside the group -- here in the
    // condition, which is always evaluated. The use count is what pins this down: asking
    // `branchGroups` about the `And` instead of about the operand the peel lands on leaves 1 and
    // no elimination, and recursing into every branch as if it always ran gives 3. The `If` shape
    // is here because `branchGroups` groups its two values, where `CaseWhen` groups conditions and
    // values separately.
    val shared = CaseWhen(
      Seq((GreaterThan(add, Literal(0)), GreaterThan(add, Literal(1)))),
      GreaterThan(add, Literal(2)))
    val sharedIf =
      If(GreaterThan(add, Literal(0)), GreaterThan(add, Literal(1)), GreaterThan(add, Literal(2)))
    Seq[Expression](shared, And(shared, otherBody), sharedIf, And(sharedIf, otherBody))
        .foreach { expr =>
      val states = eliminated(expr)
      assert(states.map(_.expr) == Seq(add), s"$expr")
      assert(states.head.useCount == 2, s"$expr")
    }
  }

  test("SPARK-59426: ExpressionEquals.hashCode matches the previous Objects.hash implementation") {
    Seq[Expression](
      Literal(1),
      Literal("abc"),
      Add(Literal(1), Literal(2)),
      Coalesce(Seq(Literal(1), Literal(2), Literal(3)))
    ).foreach { e =>
      val wrapper = ExpressionEquals(e)
      val expected = java.util.Objects.hash(e.semanticHash(): Integer, wrapper.height: Integer)
      assert(wrapper.hashCode == expected, s"hashCode mismatch for $e")
    }
  }
}

case class CodegenFallbackExpression(child: Expression)
  extends UnaryExpression with CodegenFallback {
  override def dataType: DataType = child.dataType
  override protected def withNewChildInternal(newChild: Expression): CodegenFallbackExpression =
    copy(child = newChild)
}

case class ProxyExpression(child: Expression) extends UnaryExpression {
  override lazy val canonicalized: Expression = child.canonicalized
  override def dataType: DataType = child.dataType
  override def eval(input: InternalRow): Any = child.eval(input)
  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode =
    child.genCode(ctx)
  override protected def withNewChildInternal(newChild: Expression): Expression =
    copy(child = newChild)
}
