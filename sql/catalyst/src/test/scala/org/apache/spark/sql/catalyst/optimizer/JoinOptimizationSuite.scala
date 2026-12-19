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

import org.apache.spark.sql.catalyst.analysis.EliminateSubqueryAliases
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions.{Divide, EvalMode, Expression, If, IsNull, Literal, NumericEvalContext, RaiseError, Rand}
import org.apache.spark.sql.catalyst.planning.ExtractFiltersAndInnerJoins
import org.apache.spark.sql.catalyst.plans.{Cross, Inner, InnerLike, PlanTest}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.RuleExecutor
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.LongType

class JoinOptimizationSuite extends PlanTest {

  object Optimize extends RuleExecutor[LogicalPlan] {
    val batches =
      Batch("Subqueries", Once,
        EliminateSubqueryAliases) ::
      Batch("Filter Pushdown", FixedPoint(100),
        CombineFilters,
        PushPredicateThroughNonJoin,
        BooleanSimplification,
        ReorderJoin,
        PushPredicateThroughJoin,
        ColumnPruning,
        RemoveNoopOperators,
        CollapseProject) :: Nil

  }

  val testRelation = LocalRelation($"a".int, $"b".int, $"c".int)
  val testRelation1 = LocalRelation($"d".int)

  test("extract filters and joins") {
    val x = testRelation.subquery("x")
    val y = testRelation1.subquery("y")
    val z = testRelation.subquery("z")

    def testExtract(plan: LogicalPlan,
        expected: Option[(Seq[LogicalPlan], Seq[Expression])]): Unit = {
      val expectedNoCross = expected map {
        seq_pair => {
          val plans = seq_pair._1
          val noCartesian = plans map { plan => (plan, Inner) }
          (noCartesian, seq_pair._2)
        }
      }
      testExtractCheckCross(plan, expectedNoCross)
    }

    def testExtractCheckCross(plan: LogicalPlan,
        expected: Option[(Seq[(LogicalPlan, InnerLike)], Seq[Expression])]): Unit = {
      assert(
        ExtractFiltersAndInnerJoins.unapply(plan) === expected.map(e => (e._1, e._2)))
    }

    testExtract(x, None)
    testExtract(x.where("x.b".attr === 1), None)
    testExtract(x.join(y), Some((Seq(x, y), Seq())))
    testExtract(x.join(y, condition = Some("x.b".attr === "y.d".attr)),
      Some((Seq(x, y), Seq("x.b".attr === "y.d".attr))))
    testExtract(x.join(y).where("x.b".attr === "y.d".attr),
      Some((Seq(x, y), Seq("x.b".attr === "y.d".attr))))
    testExtract(x.join(y).join(z), Some((Seq(x, y, z), Seq())))
    testExtract(x.join(y).where("x.b".attr === "y.d".attr).join(z),
      Some((Seq(x, y, z), Seq("x.b".attr === "y.d".attr))))
    testExtract(x.join(y).join(x.join(z)), Some((Seq(x, y, x.join(z)), Seq())))
    testExtract(x.join(y).join(x.join(z)).where("x.b".attr === "y.d".attr),
      Some((Seq(x, y, x.join(z)), Seq("x.b".attr === "y.d".attr))))

    testExtractCheckCross(x.join(y, Cross), Some((Seq((x, Cross), (y, Cross)), Seq())))
    testExtractCheckCross(x.join(y, Cross).join(z, Cross),
      Some((Seq((x, Cross), (y, Cross), (z, Cross)), Seq())))
    testExtractCheckCross(x.join(y, Cross, Some("x.b".attr === "y.d".attr)).join(z, Cross),
      Some((Seq((x, Cross), (y, Cross), (z, Cross)), Seq("x.b".attr === "y.d".attr))))
    testExtractCheckCross(x.join(y, Inner, Some("x.b".attr === "y.d".attr)).join(z, Cross),
      Some((Seq((x, Inner), (y, Inner), (z, Cross)), Seq("x.b".attr === "y.d".attr))))
    testExtractCheckCross(x.join(y, Cross, Some("x.b".attr === "y.d".attr)).join(z, Inner),
      Some((Seq((x, Cross), (y, Cross), (z, Inner)), Seq("x.b".attr === "y.d".attr))))
  }

  test("reorder inner joins") {
    val x = testRelation.subquery("x")
    val y = testRelation1.subquery("y")
    val z = testRelation.subquery("z")

    val queryAnswers = Seq(
      (
        x.join(y).join(z).where(("x.b".attr === "z.b".attr) && ("y.d".attr === "z.a".attr)),
        x.join(z, condition = Some("x.b".attr === "z.b".attr))
          .join(y, condition = Some("y.d".attr === "z.a".attr))
          .select(Seq("x.a", "x.b", "x.c", "y.d", "z.a", "z.b", "z.c").map(_.attr): _*)
      ),
      (
        x.join(y, Cross).join(z, Cross)
          .where(("x.b".attr === "z.b".attr) && ("y.d".attr === "z.a".attr)),
        x.join(z, Cross, Some("x.b".attr === "z.b".attr))
          .join(y, Cross, Some("y.d".attr === "z.a".attr))
          .select(Seq("x.a", "x.b", "x.c", "y.d", "z.a", "z.b", "z.c").map(_.attr): _*)
      ),
      (
        x.join(y, Inner).join(z, Cross).where("x.b".attr === "z.a".attr),
        x.join(z, Cross, Some("x.b".attr === "z.a".attr)).join(y, Inner)
          .select(Seq("x.a", "x.b", "x.c", "y.d", "z.a", "z.b", "z.c").map(_.attr): _*)
      )
    )

    queryAnswers foreach { queryAnswerPair =>
      val optimized = Optimize.execute(queryAnswerPair._1.analyze)
      comparePlans(optimized, queryAnswerPair._2.analyze)
    }
  }

  // The conjuncts of the top filter in their written order, which `comparePlans` does not check.
  private def topFilterConjuncts(plan: LogicalPlan): Seq[Expression] =
    normalizeExprIds(plan).collectFirst { case Filter(condition, _) => condition }
      .map(splitConjunctivePredicates(_).map(_.canonicalized)).getOrElse(Nil)

  test("SPARK-61930: reorder inner joins without moving a throwable condition into a join") {
    val x = testRelation.subquery("x")
    val y = testRelation1.subquery("y")
    val z = testRelation.subquery("z")

    // A throwable condition stays above the joins, so that it is not evaluated on the rows that
    // a join removes. The first one could go into the condition of the first join, and the
    // second one into that of the last join.
    def raiseUnless(cond: Expression): Expression =
      If(cond, Literal(true), IsNull(RaiseError(Literal("boom"))))
    val throwables = raiseUnless("x.a".attr > 0) && raiseUnless("y.d".attr === "z.c".attr)
    val query = x.join(y).join(z)
      .where(("x.b".attr === "z.b".attr) && ("y.d".attr === "z.a".attr) && throwables)
    val answer = x.join(z, condition = Some("x.b".attr === "z.b".attr))
      .join(y, condition = Some("y.d".attr === "z.a".attr))
      .where(throwables)
      .select(Seq("x.a", "x.b", "x.c", "y.d", "z.a", "z.b", "z.c").map(_.attr): _*)

    val optimized = Optimize.execute(query.analyze)
    comparePlans(optimized, answer.analyze)
    assert(topFilterConjuncts(optimized) === topFilterConjuncts(answer.analyze))
  }

  test("SPARK-61930: reorder inner joins without moving a condition that can fail ahead of a " +
    "non-deterministic one") {
    // The divisions are built in ANSI mode, where they can fail, and so can `q`, which one of them
    // computes. After `rand(0) > 0.1`, a condition that can fail by itself or reads `q` stays above
    // the joins, while one that can not fail goes into a join. So does a division written before
    // `rand(0) > 0.1`. Only ReorderJoin runs, so that this does not depend on
    // PushPredicateThroughJoin.
    def divide(l: Expression, r: Expression): Expression =
      Divide(l, r, NumericEvalContext(EvalMode.ANSI))
    val x = testRelation.select($"a", $"b", divide($"a", $"b").as("q"))
    val z = LocalRelation($"e".int, $"f".int)
    val query = x.join(testRelation1).join(z).where($"a" === $"d" && $"d" === $"e" &&
      divide($"b", $"d") > 1 && Rand(0) > 0.1 && divide($"b", $"f") > 1 && $"q" > 0 &&
      $"b" > $"f")
    val answer = x.join(testRelation1, condition = Some($"a" === $"d" && divide($"b", $"d") > 1))
      .join(z, condition = Some($"d" === $"e" && $"b" > $"f"))
      .where(Rand(0) > 0.1 && divide($"b", $"f") > 1 && $"q" > 0)

    val reordered = ReorderJoin(query.analyze)
    comparePlans(reordered, answer.analyze)
    assert(topFilterConjuncts(reordered) === topFilterConjuncts(answer.analyze))
  }

  test("SPARK-62069: reorder inner joins with a lower join or filter that has a condition that " +
    "may not move as one of the joined plans") {
    // A lower join or filter removes a row on which its condition is NULL, so no condition above
    // it is evaluated on the row. It is joined as one plan, with its condition. Only ReorderJoin
    // runs.
    val z = LocalRelation($"e".int, $"f".int)
    val w = LocalRelation($"g".int, $"h".int)
    val throwing = If($"a" > 0, $"b" > $"d", IsNull(RaiseError(Literal("boom"))))
    Seq(
      testRelation.join(testRelation1, condition = Some($"a" === $"d" && throwing)),
      testRelation.join(testRelation1, condition = Some($"a" === $"d")).where(Rand(0) > 0.5)
    ).foreach { lower =>
      val query = lower.join(w).join(z).where($"e" === $"c" && $"g" === $"e")
      val answer = lower.join(z, condition = Some($"e" === $"c"))
        .join(w, condition = Some($"g" === $"e"))
        .select($"a", $"b", $"c", $"d", $"g", $"h", $"e", $"f")
      comparePlans(ReorderJoin(query.analyze), answer.analyze)
      // It is an `Inner` plan also under a cross join, so that StarSchemaDetection, which only
      // reorders `Inner` base tables, does not join it after them.
      assert(ExtractFiltersAndInnerJoins.unapply(lower.join(w, Cross).join(z)).map(_._1.map(_._2))
        === Some(Seq(Inner, Cross, Inner)))
    }
  }

  test("SPARK-62069: reorder inner joins with a condition of the top join that may not move in " +
    "a filter above them") {
    // The filter takes the place of the top join. Only ReorderJoin runs.
    val z = LocalRelation($"e".int, $"f".int)
    val throwing = If($"a" > 0, $"b" > $"d", IsNull(RaiseError(Literal("boom"))))
    val query = testRelation.join(testRelation1)
      .join(z, condition = Some($"e" === $"a" && $"f" === $"d" && throwing))
    val answer = testRelation.join(z, condition = Some($"e" === $"a"))
      .join(testRelation1, condition = Some($"f" === $"d"))
      .where(throwing)
      .select($"a", $"b", $"c", $"d", $"e", $"f")
    comparePlans(ReorderJoin(query.analyze), answer.analyze)
  }

  // Generic join graph used by the SPARK-62558 tests. All attributes have distinct names.
  private val t0 = LocalRelation($"a".int)
  private val t1 = LocalRelation($"b".int, $"c".int, $"d".int)
  private val t2 = LocalRelation($"e".int, $"f".int)
  private val t3 = LocalRelation($"g".int, $"h".int)
  private val t4 = LocalRelation($"i".int, $"j".int, $"k".int, $"l".int)

  // After `t0 JOIN t1`, `t2` and `t3` are linked to the prefix only by `f = d` and `h = d`.
  // With `d = 1`, these links derive the new candidate-local bindings `f = 1` and `h = 1`.
  // By contrast, `c = i` effectively joins `t4` to the prefix. `t2` and `t3` precede `t4` in
  // the written order, and have effective links `e = j` and `g = k` once `t4` is joined.
  private def constantBoundLinksQuery(
      t2ToT1: (Expression, Expression) => Expression,
      t3ToT1: (Expression, Expression) => Expression,
      t4ToT1: (Expression, Expression) => Expression): LogicalPlan =
    t0.join(t1, Cross).join(t2, Cross).join(t3, Cross).join(t4, Cross)
      .where($"a" === $"b" && $"d" === 1 && $"c" === $"i" &&
        t2ToT1($"f", $"d") && t3ToT1($"h", $"d") && t4ToT1($"l", $"d") &&
        $"e" === $"j" && $"g" === $"k")

  private val originalOutput = Seq($"a", $"b", $"c", $"d", $"e", $"f", $"g", $"h", $"i",
    $"j", $"k", $"l")

  test("SPARK-62558: prefer an effective join condition over a candidate-literal binding") {
    val query = constantBoundLinksQuery(_ === _, _ === _, _ === _)
    val answer = t0.join(t1, Cross, Some($"a" === $"b" && $"d" === 1))
      .join(t4, Cross, Some($"c" === $"i" && $"l" === $"d"))
      .join(t2, Cross, Some($"f" === $"d" && $"e" === $"j"))
      .join(t3, Cross, Some($"h" === $"d" && $"g" === $"k"))
      .select(originalOutput: _*)
    comparePlans(ReorderJoin(query.analyze), answer.analyze)
  }

  test("SPARK-62558: fall back when every candidate only has a candidate-literal binding") {
    // Both remaining candidates have only filter-like links, so their written order is kept.
    val query = t0.join(t1, Cross).join(t2, Cross).join(t3, Cross)
      .where($"a" === $"b" && $"d" === 1 && $"f" === $"d" && $"h" === $"d")
    val answer = t0.join(t1, Cross, Some($"a" === $"b" && $"d" === 1))
      .join(t2, Cross, Some($"f" === $"d"))
      .join(t3, Cross, Some($"h" === $"d"))
    comparePlans(ReorderJoin(query.analyze), answer.analyze)
  }

  test("SPARK-62558: keep the written order when constraint propagation is disabled") {
    val query = constantBoundLinksQuery(_ === _, _ === _, _ === _)
    val answer = t0.join(t1, Cross, Some($"a" === $"b" && $"d" === 1))
      .join(t2, Cross, Some($"f" === $"d"))
      .join(t3, Cross, Some($"h" === $"d"))
      .join(t4, Cross, Some($"c" === $"i" && $"l" === $"d" && $"e" === $"j" && $"g" === $"k"))
    withSQLConf(SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false") {
      comparePlans(ReorderJoin(query.analyze), answer.analyze)
    }
  }

  test("SPARK-62558: keep a null-safe join condition in its written position") {
    // EqualNullSafe is outside the existing inference, so `t2` remains effective here.
    val query = constantBoundLinksQuery(_ <=> _, _ === _, _ === _)
    val answer = t0.join(t1, Cross, Some($"a" === $"b" && $"d" === 1))
      .join(t2, Cross, Some($"f" <=> $"d"))
      .join(t4, Cross, Some($"c" === $"i" && $"l" === $"d" && $"e" === $"j"))
      .join(t3, Cross, Some($"h" === $"d" && $"g" === $"k"))
      .select(originalOutput: _*)
    comparePlans(ReorderJoin(query.analyze), answer.analyze)
  }

  test("SPARK-62558: keep a cast-wrapped join condition in its written position") {
    // An equality over two casts is outside the existing inference, so `t2` remains effective.
    val query = constantBoundLinksQuery(
      (l, r) => l.cast(LongType) === r.cast(LongType), _ === _, _ === _)
    val answer = t0.join(t1, Cross, Some($"a" === $"b" && $"d" === 1))
      .join(t2, Cross, Some($"f".cast(LongType) === $"d".cast(LongType)))
      .join(t4, Cross, Some($"c" === $"i" && $"l" === $"d" && $"e" === $"j"))
      .join(t3, Cross, Some($"h" === $"d" && $"g" === $"k"))
      .select(originalOutput: _*)
    comparePlans(ReorderJoin(query.analyze), answer.analyze)
  }

  test("SPARK-62558: keep a non-equality join condition in its written position") {
    // The equality-constraint inference does not classify `f > d` as a constant binding.
    val query = constantBoundLinksQuery(_ > _, _ === _, _ === _)
    val answer = t0.join(t1, Cross, Some($"a" === $"b" && $"d" === 1))
      .join(t2, Cross, Some($"f" > $"d"))
      .join(t4, Cross, Some($"c" === $"i" && $"l" === $"d" && $"e" === $"j"))
      .join(t3, Cross, Some($"h" === $"d" && $"g" === $"k"))
      .select(originalOutput: _*)
    comparePlans(ReorderJoin(query.analyze), answer.analyze)
  }

  test("SPARK-62558: keep an already filtered candidate in place") {
    // `f = d` adds no new candidate-local binding because `t2` already has `f = 1`.
    val filteredT2 = t2.where($"f" === 1)
    val query = t0.join(t1, Cross).join(filteredT2, Cross).join(t4, Cross)
      .where($"a" === $"b" && $"d" === 1 && $"f" === $"d" &&
        $"c" === $"i" && $"l" === $"d" && $"e" === $"j")
    val answer = t0.join(t1, Cross, Some($"a" === $"b" && $"d" === 1))
      .join(filteredT2, Cross, Some($"f" === $"d"))
      .join(t4, Cross, Some($"c" === $"i" && $"l" === $"d" && $"e" === $"j"))
    comparePlans(ReorderJoin(query.analyze), answer.analyze)
  }

  test("SPARK-62558: keep a condition that infers a predicate on the joined prefix") {
    // Only `t2` has a literal binding. `f = d` can infer `d = 1` on the joined prefix, but no
    // new binding on `t2`, so it remains effective and keeps its position.
    val filteredT2 = t2.where($"f" === 1)
    val query = t0.join(t1, Cross).join(filteredT2, Cross).join(t4, Cross)
      .where($"a" === $"b" && $"f" === $"d" && $"c" === $"i" && $"l" === $"d" && $"e" === $"j")
    val answer = t0.join(t1, Cross, Some($"a" === $"b"))
      .join(filteredT2, Cross, Some($"f" === $"d"))
      .join(t4, Cross, Some($"c" === $"i" && $"l" === $"d" && $"e" === $"j"))
    comparePlans(ReorderJoin(query.analyze), answer.analyze)
  }

  test("SPARK-62558: ignore local conditions when constraint propagation is disabled") {
    // The literal predicate on the first input is still in `conditions`. It must not enable
    // constraint inference when constraint propagation is disabled.
    val query = t0.join(t1, Cross).join(t4, Cross)
      .where($"a" === 1 && $"a" === $"b" && $"c" === $"i")
    val answer = t0.join(t1, Cross, Some($"a" === 1 && $"a" === $"b"))
      .join(t4, Cross, Some($"c" === $"i"))
    withSQLConf(SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false") {
      comparePlans(ReorderJoin(query.analyze), answer.analyze)
    }
  }

  test("SPARK-62558: keep a wide join without literal bindings unchanged") {
    // This also guards the planning-time fast path: without any literal binding, the rule must
    // not run equality-constraint inference for every candidate.
    val relations = (0 until 28).map(i => LocalRelation($"k$i".int))
    val links = (1 until 28).map(i => $"k0" === $"k$i")
    val query = relations.tail.foldLeft[LogicalPlan](relations.head) {
      case (plan, relation) => plan.join(relation, Cross)
    }.where(links.reduce(_ && _))
    val joins = ReorderJoin(query.analyze).collect { case j: Join => j }
    assert(joins.size == relations.size - 1)
    assert(joins.map(_.right) == relations.tail.reverse)
    assert(joins.forall(_.condition.nonEmpty))
  }

  test("SPARK-62558: use a literal binding inferred through an equality chain") {
    // `d = 1` and `c = d` make `c = 1` visible in the constraints of `t0 JOIN t1`. Both
    // `f = c` and `l = c` are therefore filter-like, while `b = i` is effective.
    val query = t0.join(t1, Cross).join(t2, Cross).join(t4, Cross)
      .where($"a" === $"b" && $"d" === 1 && $"c" === $"d" && $"f" === $"c" &&
        $"b" === $"i" && $"l" === $"c" && $"e" === $"j")
    val answer = t0.join(t1, Cross, Some($"a" === $"b" && $"d" === 1 && $"c" === $"d"))
      .join(t4, Cross, Some($"b" === $"i" && $"l" === $"c"))
      .join(t2, Cross, Some($"f" === $"c" && $"e" === $"j"))
      .select($"a", $"b", $"c", $"d", $"e", $"f", $"i", $"j", $"k", $"l")
    comparePlans(ReorderJoin(query.analyze), answer.analyze)
  }

  test("SPARK-62558: keep a wide join with a literal binding in fallback order") {
    // Every link only binds its candidate to the same literal. The written order is retained,
    // and the binding lookup avoids full constraint inference on every candidate.
    val relations = (0 until 28).map(i => LocalRelation($"k$i".int))
    val predicates = Seq($"k0" === 1) ++ (1 until 28).map(i => $"k0" === $"k$i")
    val query = relations.tail.foldLeft[LogicalPlan](relations.head) {
      case (plan, relation) => plan.join(relation, Cross)
    }.where(predicates.reduce(_ && _))
    val joins = ReorderJoin(query.analyze).collect { case j: Join => j }
    assert(joins.size == relations.size - 1)
    assert(joins.map(_.right) == relations.tail.reverse)
    assert(joins.forall(_.condition.nonEmpty))
  }
}
