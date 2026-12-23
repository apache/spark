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

package org.apache.spark.sql.catalyst.expressions.codegen

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BooleanType, DataType, IntegerType}

/**
 * A test suite that makes sure code generation handles sub-expression elimination correctly.
 */
class CodegenSubexpressionEliminationSuite extends SparkFunSuite with SQLHelper {

  test("SPARK-32903: GeneratePredicate should eliminate sub-expressions") {
    Seq(true, false).foreach { useSubexprElimination =>
      val leaf1 = ExprWithEvaluatedState()
      val leaf2 = ExprWithEvaluatedState()
      val leaf3 = ExprWithEvaluatedState()
      val leaf4 = ExprWithEvaluatedState()

      val cond = Or(And(leaf1, leaf2), And(leaf3, leaf4))
      val instance = GeneratePredicate.generate(cond, useSubexprElimination = useSubexprElimination)
      instance.initialize(0)
      assert(instance.eval(null) === false)

      if (useSubexprElimination) {
        // When we do sub-expression elimination, Spark thought left and right side of
        // the `Or` expression are the same. So only left side was evaluated, and Spark
        // reused the evaluation for right side.
        assert(leaf1.evaluated == true)
        assert(leaf2.evaluated == false)
        assert(leaf3.evaluated == false)
        assert(leaf4.evaluated == false)
      } else {
        assert(leaf1.evaluated == true)
        assert(leaf2.evaluated == false)
        assert(leaf3.evaluated == true)
        assert(leaf4.evaluated == false)
      }
    }
  }

  test("SPARK-60332: GeneratePredicate evaluates a common subexpression of later conjuncts " +
      "after the conjuncts before it") {
    // `Not(leaf)` is common to the last two conjuncts, and evaluated just before the first of
    // them, so the first conjunct decides whether `leaf` is evaluated at all: a FALSE one stops
    // the evaluation, while a TRUE or a NULL one does not, as `And.eval` does. With the
    // elimination, `leaf` is evaluated once for both conjuncts, otherwise once per conjunct.
    Seq(true, false).foreach { useSubexprElimination =>
      Seq((false, 0, false), (true, 1, true), (null, 1, false)).foreach {
        case (first, leafEvaluations, result) =>
          // Distinct `id`s, so that the first conjunct and the leaf are not the same expression.
          val leaf = ExprWithEvaluatedState(id = 1)
          val cond = And(And(ExprWithEvaluatedState(first, isNullable = first == null),
            Not(leaf)), Not(leaf))
          val instance = GeneratePredicate.generate(cond, useSubexprElimination)
          instance.initialize(0)
          withClue(s"useSubexprElimination = $useSubexprElimination, first = $first: ") {
            assert(instance.eval(null) === result)
            val expected = if (useSubexprElimination) leafEvaluations else 2 * leafEvaluations
            assert(leaf.evaluations === expected)
          }
      }
    }
  }

  test("SPARK-60332: GeneratePredicate evaluates a common subexpression that one conjunct " +
      "repeats after the conjuncts before it") {
    // `Not(leaf)` is repeated only by the second conjunct, and evaluated just before it, so a
    // FALSE first conjunct stops the evaluation of `leaf`, as `And.eval` does.
    Seq(true, false).foreach { useSubexprElimination =>
      Seq((false, 0, false), (true, 1, true), (null, 1, false)).foreach {
        case (first, leafEvaluations, result) =>
          val leaf = ExprWithEvaluatedState(id = 1)
          val cond = And(ExprWithEvaluatedState(first, isNullable = first == null),
            EqualTo(Not(leaf), Not(leaf)))
          val instance = GeneratePredicate.generate(cond, useSubexprElimination)
          instance.initialize(0)
          withClue(s"useSubexprElimination = $useSubexprElimination, first = $first: ") {
            assert(instance.eval(null) === result)
            val expected = if (useSubexprElimination) leafEvaluations else 2 * leafEvaluations
            assert(leaf.evaluations === expected)
          }
      }
    }
  }

  test("SPARK-60332: GeneratePredicate evaluates nested common subexpressions in the order of " +
      "the conjuncts that first reference them") {
    // The nested ANDs flatten into the conjuncts `first, inner, inner, outer, outer`, so
    // `inner = Not(leaf)` is first referenced by the second conjunct and `outer`, which contains
    // it, by the fourth. Each is evaluated once, just before its conjunct, the inner one first, so
    // the outer one reads the evaluated inner one, not its default. A FALSE first conjunct
    // evaluates neither.
    Seq((false, 0, false), (true, 1, true)).foreach { case (first, leafEvaluations, result) =>
      val leaf = ExprWithEvaluatedState(id = 1)
      val leaf2 = ExprWithEvaluatedState(id = 2)
      val inner = Not(leaf)
      val outer = Or(inner, leaf2)
      val cond = And(And(And(ExprWithEvaluatedState(first), inner), And(inner, outer)), outer)
      val instance = GeneratePredicate.generate(cond, useSubexprElimination = true)
      instance.initialize(0)
      withClue(s"first = $first: ") {
        assert(instance.eval(null) === result)
        assert(leaf.evaluations === leafEvaluations)
        // `Or(TRUE, leaf2)` never evaluates `leaf2`.
        assert(leaf2.evaluations === 0)
      }
    }
  }

  test("SPARK-60332: GeneratePredicate evaluates a contained common subexpression before the " +
      "conjunct that first references the containing one") {
    // `(a + b) + c` is common to the first conjunct, which holds it on the right side of an OR,
    // and to the second and the third, which hold `(a + c) + b`, equal to it under the
    // canonicalization of `+`, but without `a + b`. `EquivalentExpressions` keeps the first copy,
    // which holds `a + b`, so `a + b` is common to it and the last two conjuncts, which are the
    // first to hold it themselves. The function of `(a + b) + c` reads the state of `a + b`, so
    // `a + b` is evaluated before the second conjunct, which is the first to always evaluate
    // `(a + b) + c`, not before the fourth: otherwise `(a + b) + c` would read the default or the
    // previous row's `a + b`.
    val Seq(a, b, c, d) = (0 to 3).map(i => BoundReference(i, IntegerType, nullable = true))
    val cond = And(And(And(And(
      Or(GreaterThan(d, Literal(100)), GreaterThan(Add(Add(a, b), c), Literal(0))),
      GreaterThan(Add(Add(a, c), b), Literal(1))),
      LessThan(Add(Add(a, c), b), Literal(10))),
      GreaterThan(Add(a, b), Literal(5))),
      LessThan(Add(a, b), Literal(100)))
    val instance = GeneratePredicate.generate(cond, useSubexprElimination = true)
    instance.initialize(0)
    // Rows with different values, in both orders, so that a stale state shows. The fourth one
    // passes the first conjunct on `d > 100`, without evaluating `(a + b) + c` there, and is
    // dropped at the second, after the states hold -5 for `a + b` and -4 for `(a + b) + c`. The
    // last one passes every conjunct, so reading either state from the row before it, as with
    // `a + b` evaluated before the fourth conjunct, would drop it.
    val rows = Seq(InternalRow(3, 3, 1, 1), InternalRow(1, 1, 1, 1),
      InternalRow(3, 3, 1, 1), InternalRow(-5, 0, 1, 101), InternalRow(3, 3, 1, 1))
    rows.foreach { row =>
      assert(instance.eval(row) === cond.eval(row), row)
    }
  }

  test("SPARK-60774: GeneratePredicate does not evaluate a common subexpression before a " +
      "conjunct that holds it only where it may not be evaluated") {
    // `Not(leaf)` is common to the last two conjuncts, and the first one holds it only in a part
    // that it may not evaluate: a branch of IF or CASE WHEN, a later argument of COALESCE, the
    // right side of AND or OR, or an element of the list of IN. So `Not(leaf)` is evaluated just
    // before the second conjunct, and here, where the first one is FALSE without evaluating it,
    // `leaf` is not evaluated at all, as `And.eval` does.
    def first(c: Expression, leaf: Expression): Seq[(String, Expression)] = Seq(
      "IF" -> If(c, Not(leaf), Literal(false)),
      "CASE WHEN" -> CaseWhen(Seq(c -> Not(leaf)), Literal(false)),
      "COALESCE" -> Coalesce(Seq(c, Not(leaf))),
      "AND" -> EqualTo(And(c, Not(leaf)), Literal(true)),
      "OR" -> Not(Or(Not(c), Not(leaf))),
      "IN" -> Not(In(Not(c), Seq(Literal(true), Not(leaf)))))
    first(Literal(false), Literal(false)).indices.foreach { i =>
      val c = ExprWithEvaluatedState(id = 2)
      val leaf = ExprWithEvaluatedState(id = 1)
      val (name, firstConjunct) = first(c, leaf)(i)
      val cond = And(And(firstConjunct, Not(leaf)), Not(leaf))
      val instance = GeneratePredicate.generate(cond, useSubexprElimination = true)
      instance.initialize(0)
      withClue(s"$name: ") {
        assert(instance.eval(null) === false)
        assert(c.evaluations === 1)
        assert(leaf.evaluations === 0)
      }
    }
  }

  test("SPARK-60774: GeneratePredicate evaluates a conditional occurrence of a common " +
      "subexpression in a conjunct before its state") {
    // The first conjunct takes the IF branch that holds `Not(leaf)`, before `Not(leaf)` is
    // evaluated for the next two conjuncts, so the branch evaluates it itself instead of reading
    // its state, whose default is FALSE. `leaf` is evaluated once by the branch and once for the
    // other two conjuncts.
    val leaf = ExprWithEvaluatedState(id = 1)
    val cond = And(And(If(ExprWithEvaluatedState(true, id = 2), Not(leaf), Literal(false)),
      Not(leaf)), Not(leaf))
    val instance = GeneratePredicate.generate(cond, useSubexprElimination = true)
    instance.initialize(0)
    assert(instance.eval(null) === true)
    assert(leaf.evaluations === 2)
  }

  test("SPARK-60774: GeneratePredicate evaluates a common subexpression that every branch of " +
      "a conjunct holds before that conjunct") {
    // `Not(leaf)` is the value of every branch of the IF or CASE WHEN of the first conjunct, and
    // is held by the second one too. `EquivalentExpressions` counts it as always evaluated by the
    // first conjunct, whichever branch is taken, so it is evaluated once, before that conjunct,
    // and each branch reads its state instead of evaluating it again.
    Seq(true, false).foreach { taken =>
      Seq[(String, (Expression, Expression) => Expression)](
        "IF" -> ((c, e) => If(c, e, e)),
        "CASE WHEN" -> ((c, e) => CaseWhen(Seq(c -> e), e))).foreach { case (name, branches) =>
        val leaf = ExprWithEvaluatedState(id = 1)
        val c = ExprWithEvaluatedState(taken, id = 2)
        val cond = And(branches(c, Not(leaf)), Not(leaf))
        val instance = GeneratePredicate.generate(cond, useSubexprElimination = true)
        instance.initialize(0)
        withClue(s"$name, taken = $taken: ") {
          assert(instance.eval(null) === true)
          assert(leaf.evaluations === 1)
        }
      }
    }
  }

  test("SPARK-60774: GeneratePredicate does not evaluate a common subexpression that a " +
      "conjunct holds only inside TryEval before that conjunct") {
    // `a + 1` raises an error on `Int.MaxValue` in ANSI mode, and is common to the last two
    // conjuncts. The first one holds it only inside a TryEval, which catches the error and gives
    // NULL, which the Coalesce turns into FALSE, so `a + 1` is not evaluated before the first
    // conjunct, outside of the TryEval, which would raise the error on a row that the first
    // conjunct drops.
    val a = BoundReference(0, IntegerType, nullable = true)
    def plusOne: Expression = Add(a, Literal(1), EvalMode.ANSI)
    val cond = And(And(
      Coalesce(Seq(TryEval(GreaterThan(plusOne, Literal(0))), Literal(false))),
      GreaterThan(plusOne, Literal(0))),
      GreaterThan(plusOne, Literal(-1)))
    val instance = GeneratePredicate.generate(cond, useSubexprElimination = true)
    instance.initialize(0)
    Seq(InternalRow(Int.MaxValue), InternalRow(5), InternalRow(Int.MaxValue)).foreach { row =>
      assert(instance.eval(row) === cond.eval(row), row)
    }
    assert(!instance.eval(InternalRow(Int.MaxValue)))
    assert(instance.eval(InternalRow(5)))
  }

  test("SPARK-60774: GeneratePredicate does not evaluate a common subexpression that another " +
      "one holds only where it may not be evaluated before the conjunct that evaluates it") {
    // `s`, an IF whose branch holds `Not(leaf)`, is common to the first and the last conjuncts,
    // and `Not(leaf)` to the second and the third. The function of `s` would read the state of
    // `Not(leaf)`, which would then be evaluated before the first conjunct, so `Not(leaf)` is not
    // eliminated: the FALSE first conjunct stops the evaluation without evaluating `leaf`, as
    // `And.eval` does. The same with an empty IN or INSET, which does not evaluate its value
    // unless the legacy behavior is on.
    withSQLConf(SQLConf.LEGACY_NULL_IN_EMPTY_LIST_BEHAVIOR.key -> "false") {
      Seq(
        "IF" -> ((c: Expression, e: Expression) => If(c, e, Literal(false))),
        "IN" -> ((_: Expression, e: Expression) => In(e, Nil)),
        "INSET" -> ((_: Expression, e: Expression) => InSet(e, Set.empty))).foreach {
        case (name, holder) =>
          val leaf = ExprWithEvaluatedState(id = 1)
          val s = holder(ExprWithEvaluatedState(id = 2), Not(leaf))
          val cond = And(And(And(s, Not(leaf)), Not(leaf)), Not(s))
          val instance = GeneratePredicate.generate(cond, useSubexprElimination = true)
          instance.initialize(0)
          withClue(s"$name: ") {
            assert(instance.eval(null) === false)
            assert(leaf.evaluations === 0)
          }
      }
    }
  }

  test("SPARK-60774: GeneratePredicate does not eliminate a common subexpression that no " +
      "conjunct always evaluates") {
    // `Not(leaf)` is common to the right sides of the ORs of both conjuncts, so neither of them
    // always evaluates it, and it is not evaluated ahead of them. The FALSE first conjunct stops
    // the evaluation without evaluating `leaf`.
    val leaf = ExprWithEvaluatedState(id = 1)
    val Seq(c1, c2) = Seq(2, 3).map(id => ExprWithEvaluatedState(true, id = id))
    val cond = And(Not(Or(c1, Not(leaf))), Not(Or(c2, Not(leaf))))
    val instance = GeneratePredicate.generate(cond, useSubexprElimination = true)
    instance.initialize(0)
    assert(instance.eval(null) === false)
    assert(leaf.evaluations === 0)
  }

  test("SPARK-60332: GeneratePredicate eliminates the subexpressions of the whole predicate") {
    // The common subexpressions are found in the whole predicate, so that the same ones are
    // eliminated as before: with `skipForShortcutExpr`, only those of the first conjunct. Here
    // `Not(leaf)` is common to the last two conjuncts only, so it is not eliminated, and a FALSE
    // first conjunct still evaluates neither.
    withSQLConf(SQLConf.SUBEXPRESSION_ELIMINATION_SKIP_FOR_SHORTCUT_EXPR.key -> "true") {
      Seq((false, 0, false), (true, 2, true)).foreach { case (first, leafEvaluations, result) =>
        val leaf = ExprWithEvaluatedState(id = 1)
        val cond = And(And(ExprWithEvaluatedState(first), Not(leaf)), Not(leaf))
        val instance = GeneratePredicate.generate(cond, useSubexprElimination = true)
        instance.initialize(0)
        withClue(s"first = $first: ") {
          assert(instance.eval(null) === result)
          assert(leaf.evaluations === leafEvaluations)
        }
      }
    }
  }

  test("SPARK-60332: GeneratePredicate splits the checks of many conjuncts into functions") {
    // Several hundred conjuncts, with a common `a + 1` in two of them, whose checks exceed the
    // length at which they are split into functions, each returning false at a FALSE conjunct.
    val a = BoundReference(0, IntegerType, nullable = true)
    val conjuncts = (0 until 400).map(k => GreaterThan(Add(a, Literal(k)), Literal(0))) :+
      GreaterThan(Add(a, Literal(1)), Literal(-1))
    val cond = conjuncts.reduce[Expression](And)
    withSQLConf(SQLConf.CODEGEN_METHOD_SPLIT_THRESHOLD.key -> "1000") {
      val instance = GeneratePredicate.generate(cond, useSubexprElimination = true)
      instance.initialize(0)
      // All TRUE, a FALSE one, and NULL ones, then all TRUE again, which the NULL conjuncts of
      // the row before it must not affect.
      Seq(InternalRow(1), InternalRow(-1000), InternalRow(null), InternalRow(1)).foreach { row =>
        val expected = cond.eval(row)
        assert(instance.eval(row) === (expected != null && expected.asInstanceOf[Boolean]), row)
      }
    }
  }

  test("SPARK-60332: GeneratePredicate splits the evaluation of many common subexpressions " +
      "into functions") {
    // The second conjunct, a GREATEST of the 100 `Not(leaf)`, always evaluates every one of them,
    // so it is the first to reference each, and the 100 conjuncts after it, the ANDs of the same
    // `Not(leaf)` flattened, reference them again. The calls of the functions of all of them,
    // before the second conjunct, exceed the length at which they are split into functions of
    // their own. Each leaf is evaluated once.
    Seq((false, 0, false), (true, 1, true)).foreach { case (first, leafEvaluations, result) =>
      val leaves = (1 to 100).map(i => ExprWithEvaluatedState(id = i))
      val nots = leaves.map(leaf => Not(leaf): Expression)
      val cond = And(And(ExprWithEvaluatedState(first), Greatest(nots)), nots.reduce(And))
      val instance = GeneratePredicate.generate(cond, useSubexprElimination = true)
      instance.initialize(0)
      withClue(s"first = $first: ") {
        assert(instance.eval(null) === result)
        assert(leaves.forall(_.evaluations == leafEvaluations))
      }
    }
  }

  test("SPARK-60332: GeneratePredicate keeps an AND of the top-level chain that is a common " +
      "subexpression as one conjunct") {
    // `common`, an AND of 3 `Not(leaf)`, is repeated under NOT in the second conjunct, so it is
    // eliminated as a whole, as before, and its own occurrence in the chain stays one conjunct
    // that reads the state instead of being split into conjuncts that recompute the `Not(leaf)`.
    Seq((false, 0, false), (true, 1, true)).foreach { case (first, leafEvaluations, result) =>
      val leaves = (1 to 3).map(i => ExprWithEvaluatedState(id = i))
      val common = leaves.map(leaf => Not(leaf): Expression).reduce(And)
      val cond = And(And(ExprWithEvaluatedState(first), Not(Not(common))), common)
      val instance = GeneratePredicate.generate(cond, useSubexprElimination = true)
      instance.initialize(0)
      withClue(s"first = $first: ") {
        assert(instance.eval(null) === result)
        assert(leaves.forall(_.evaluations == leafEvaluations))
      }
    }
  }
}

/**
 * An expression with evaluated state so we can know whether it is evaluated.
 */
case class ExprWithEvaluatedState(value: Any = false, isNullable: Boolean = false, id: Int = 0)
  extends LeafExpression with CodegenFallback {
  var evaluations: Int = 0
  def evaluated: Boolean = evaluations > 0
  override def eval(input: InternalRow): Any = {
    evaluations += 1
    value
  }

  override def nullable: Boolean = isNullable
  override def dataType: DataType = BooleanType
}
